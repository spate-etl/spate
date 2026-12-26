//! The backpressure bench rig: a fixed script of poll-loop iterations, each
//! one a movement of the in-flight budget plus the watermark controller's
//! `tick` over it.
//!
//! The script is a corpus, not a repeat count. Every entry carries its own
//! budget movement, its own queue reading and its own clock step, and the
//! controller's state after an entry differs from its state before it. The
//! unit of work being counted is a poll iteration, which a pipeline thread
//! runs millions of.
//!
//! A single `tick` is tens of instructions, well under the resolution of any
//! timer that could be pointed at it, so the wall tier measures a whole drive
//! (all [`ITERATIONS`] of them folded into one iteration) rather than a call.
//! What it adds over the instruction count is [`Rig::reset`]-anchored
//! allocation totals, which the poll loop must report as a flat zero, at a
//! floor of 1% and on any machine rather than only where valgrind runs.
//!
//! Included with `#[path]` by `backpressure_gungraun.rs`,
//! `control_plane_wall.rs` and `tests/bench_fixtures.rs`.

#![allow(dead_code, reason = "each target uses a different subset")]

use spate_core::backpressure::{BackpressureParams, InflightBudget, WatermarkController};
use spate_core::bench_seams::{gate_shard, ungate_shard};
use spate_core::clock::{Clock, SystemClock};
use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Poll iterations one case drives.
pub(crate) const ITERATIONS: usize = 32_768;

/// The in-flight budget the watermarks are derived from. Small enough that a
/// realistic chunk moves the reading appreciably, so the script crosses a
/// watermark on a schedule the fixture can state.
const MAX_INFLIGHT: usize = 8 * 1024 * 1024;

/// Bytes one sealed chunk contributes, matching
/// [`ChunkConfig`](spate_core::ops::ChunkConfig)'s default target.
const CHUNK: usize = 64 * 1024;

/// Virtual time one poll iteration takes. Ten iterations therefore span
/// [`MIN_PAUSE`], which puts the flapping script's resume where the fixture
/// says it lands.
///
/// A whole number of seconds. The clock's origin is a real [`Instant`], whose
/// sub-second part differs every run; adding a step with a nonzero
/// nanosecond part carries into the seconds field for some origins and not
/// others, and the carry is a branch. Measured at a 50-millisecond step, that
/// alone moved the flapping case by 0.1% between two runs of one binary.
/// Advancing whole seconds leaves the origin's nanoseconds untouched by every
/// addition and every difference the controller takes, and the case becomes
/// bit-identical run to run.
const STEP: Duration = Duration::from_secs(1);

/// Minimum time the controller holds a pause.
///
/// Ten seconds where the configuration default is 500 milliseconds, and the
/// difference is a consequence of [`STEP`] rather than a claim about
/// production. Virtual time has to advance in whole seconds to stay
/// deterministic, so the pause floor can only be a whole number of steps; ten
/// of them is the same *ratio* to the step that the shipped default has to a
/// realistic poll interval, which decides how many iterations a pause lasts
/// and so what the script measures.
///
/// The value cannot move the count on its own in any case. `tick` compares
/// against it (`duration_since(since) >= min_pause`), so what a different
/// floor changes is which arm the comparison selects, not the work the
/// comparison does, and the five profiles put every arm under measurement
/// regardless.
const MIN_PAUSE: Duration = Duration::from_secs(10);

/// Iterations one phase of the flapping script holds its side of the
/// hysteresis band. Longer than [`MIN_PAUSE`] in virtual time, so a resume is
/// never blocked by the pause floor. The script is adversarial about the
/// watermarks, not about the timer.
const PHASE: usize = 16;

/// Iterations between rejections in the congested script.
const REJECT_EVERY: usize = 64;

/// Iterations in one cycle of the contended script.
const CONTENDED_CYCLE: usize = 64;

/// Queue rejections in the contended script's short run, which spans less
/// than [`MIN_PAUSE`] and so never pauses.
const SHORT_RUN: usize = 4;

/// Queue rejections in the contended script's long run, which spans
/// [`MIN_PAUSE`] and so pauses.
const LONG_RUN: usize = 12;

/// Where the long run starts in each contended cycle.
const LONG_RUN_AT: usize = 32;

/// Iterations in one cycle of the gated script.
const GATED_CYCLE: usize = 64;

/// Queue rejections at the start of each gated cycle, the first of which
/// gates a shard.
const GATED_REJECTIONS: usize = 4;

/// Where the gated shard gets its permit in each gated cycle. Two quiet
/// iterations after the last rejection, so the controller ticks while paused
/// with a shard still waiting and no rejection to record.
const UNGATE_AT: usize = GATED_REJECTIONS + 2;

/// Injected clock. The controller reads time through a
/// [`Clock`](spate_core::clock::Clock) so it can be driven without sleeping,
/// and the bench takes that seam rather than the `SystemClock` default.
/// `Instant::now` is a libc read costing more than the state machine it would
/// be timing, and counting it would put the case under the C library instead
/// of under this crate. Virtual time advances explicitly, once per iteration,
/// inside the measured loop.
#[derive(Clone)]
struct BenchClock {
    base: Instant,
    offset: Rc<Cell<Duration>>,
}

impl BenchClock {
    fn new() -> Self {
        BenchClock {
            base: SystemClock.now(),
            offset: Rc::new(Cell::new(Duration::ZERO)),
        }
    }

    fn advance(&self, d: Duration) {
        self.offset.set(self.offset.get() + d);
    }

    /// Back to the origin, so a second drive advances through exactly the
    /// instants the first one did.
    fn reset(&self) {
        self.offset.set(Duration::ZERO);
    }
}

impl Clock for BenchClock {
    fn now(&self) -> Instant {
        self.base + self.offset.get()
    }
}

/// One poll iteration's traffic: what the terminal stage handed the budget,
/// what the sink workers gave back, how its `try_send` went, and what the
/// driver saw of its queues.
struct Step {
    add: usize,
    sub: usize,
    send: Send,
    queues_below_low: bool,
}

/// How one iteration's `try_send` went, and whether a shard's wait for a write
/// permit began or ended with it. The discriminant is the corpus byte, so the
/// profiles from before each variant keep their bytes.
#[derive(Clone, Copy)]
#[repr(u8)]
enum Send {
    /// Nothing for the controller to record.
    Clear = 0,
    /// Rejected under sink pressure, through `on_send_rejected`.
    Pressure = 1,
    /// Rejected by a shard queue, through `on_queue_rejected`.
    Queue = 2,
    /// A push completed, through `on_push_done`.
    Done = 3,
    /// A shard starts waiting for a write permit, and a shard queue rejects
    /// through `on_queue_rejected`.
    Gate = 4,
    /// The waiting shard gets its permit. Nothing for the controller to
    /// record.
    Ungate = 5,
}

/// Which pressure a script puts the controller under.
#[derive(Clone, Copy)]
pub(crate) enum Profile {
    /// In-flight bytes ride well below the low watermark, queues stay
    /// drained, nothing bounces. Every `tick` takes the `Normal` arm and
    /// returns no transition, the iteration a healthy pipeline runs for
    /// hours at a time.
    Quiet,
    /// In-flight bytes climb past the high watermark and stay there, the
    /// queues never report themselves drained, and a `try_send` bounces
    /// periodically. One transition at the top, then every later `tick`
    /// takes the `Paused` arm and finds a reason not to resume.
    Congested,
    /// Usage slams from above the high watermark to below the low one and
    /// back, on a phase long enough that the minimum-pause floor never blocks
    /// a resume. Both arms run, and the controller transitions as often as
    /// its hysteresis allows.
    Flapping,
    /// Usage rides as in [`Profile::Quiet`] while shard queues reject with no
    /// shard waiting for a permit. Each cycle has a short run of rejections
    /// that a completed push ends before it spans the minimum pause, and a
    /// long run that spans it, pauses, and resumes once the queues drain.
    Contended,
    /// Usage rides as in [`Profile::Quiet`] while shard queues reject with a
    /// shard waiting for a permit. Each cycle opens with a run of rejections
    /// that pauses at once. The shard waits through two more iterations whose
    /// queues read drained, and gets its permit on the one iteration whose
    /// queues read not drained. The controller then resumes once its resume
    /// conditions hold.
    Gated,
}

impl Profile {
    /// In-flight bytes the script holds at iteration `i`.
    fn usage(self, params: &BackpressureParams, i: usize) -> usize {
        match self {
            // A plateau a megabyte up, climbing a chunk at a time for fifteen
            // iterations, then dropping the whole run back. Always far below
            // the low watermark, so no tick has a reason to pause.
            Profile::Quiet | Profile::Contended | Profile::Gated => 1024 * 1024 + (i % 16) * CHUNK,
            Profile::Congested => params.high_bytes + (i % 8 + 1) * CHUNK,
            Profile::Flapping => {
                if high_phase(i) {
                    params.high_bytes + CHUNK
                } else {
                    params.low_bytes / 2
                }
            }
        }
    }

    /// Whether the driver saw every queue below its low-watermark fill.
    fn queues_below_low(self, i: usize) -> bool {
        match self {
            Profile::Quiet | Profile::Contended => true,
            Profile::Congested => false,
            Profile::Flapping => !high_phase(i),
            Profile::Gated => i % GATED_CYCLE != UNGATE_AT,
        }
    }

    /// How the `try_send` of iteration `i` went.
    fn send(self, i: usize) -> Send {
        let pressure = |bounced: bool| if bounced { Send::Pressure } else { Send::Clear };
        match self {
            Profile::Quiet => Send::Clear,
            Profile::Congested => pressure(i.is_multiple_of(REJECT_EVERY)),
            Profile::Flapping => pressure(high_phase(i) && i.is_multiple_of(PHASE)),
            Profile::Contended => match i % CONTENDED_CYCLE {
                at if at < SHORT_RUN => Send::Queue,
                SHORT_RUN => Send::Done,
                at if (LONG_RUN_AT..LONG_RUN_AT + LONG_RUN).contains(&at) => Send::Queue,
                at if at == LONG_RUN_AT + LONG_RUN => Send::Done,
                _ => Send::Clear,
            },
            Profile::Gated => match i % GATED_CYCLE {
                0 => Send::Gate,
                at if at < GATED_REJECTIONS => Send::Queue,
                UNGATE_AT => Send::Ungate,
                _ => Send::Clear,
            },
        }
    }
}

/// Whether iteration `i` falls in a flapping script's congested phase.
fn high_phase(i: usize) -> bool {
    (i / PHASE).is_multiple_of(2)
}

/// The controller, its budget, and the script that drives them.
pub(crate) struct Rig {
    controller: WatermarkController<BenchClock>,
    budget: InflightBudget,
    clock: BenchClock,
    script: Vec<Step>,
    /// Transitions the script must produce. Asserted rather than returned
    /// unchecked, so a script that stopped crossing a watermark (and so
    /// stopped exercising the arm its name claims) could not pass as a fast
    /// one.
    pub(crate) expect_transitions: usize,
}

impl Rig {
    /// The bytes this rig drives, for a caller that has to prove two builds
    /// measured the same ones. The wall tier folds these into its corpus
    /// digest, which demotes a pair of legs whose corpora drifted.
    ///
    /// The script *is* the corpus. Each entry carries its own budget
    /// movement, its own queue reading and its own rejection, and a change to
    /// any profile's trajectory changes these bytes.
    pub(crate) fn corpus(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.script.len() * (8 + 8 + 1 + 1));
        for step in &self.script {
            out.extend_from_slice(&(step.add as u64).to_le_bytes());
            out.extend_from_slice(&(step.sub as u64).to_le_bytes());
            out.push(step.send as u8);
            out.push(u8::from(step.queues_below_low));
        }
        out
    }

    /// In-flight bytes the budget currently holds.
    ///
    /// The one piece of this rig's state a test can see. Without it the claim
    /// that [`Rig::reset`] restores a profile whose expected transition count
    /// is zero cannot be checked. A drive that did nothing also reports zero.
    pub(crate) fn usage(&self) -> usize {
        self.budget.usage()
    }

    /// Returns the rig to the state [`rig`] built it in, so a second drive is
    /// the same work as the first.
    ///
    /// A drive is not idempotent on its own. The script's `add`/`sub` pairs
    /// are *relative* movements baked against a level trajectory that starts
    /// at zero, so re-running them against a budget the previous drive left
    /// populated walks the reading upward. [`Profile::Quiet`] nets 2,031,616
    /// bytes per drive, and its fourth drive opens above the high watermark of
    /// 6,710,886 and pauses on its first iteration, which is not the profile
    /// that never has a reason to pause. [`assert_in_band`] runs in the builder
    /// and cannot see any of it.
    ///
    /// All three pieces of state move. Zeroing the budget alone leaves
    /// [`Profile::Congested`] paused from the previous drive, reporting its
    /// single transition once and zero every time after; rebuilding the
    /// controller from its own parameters restores the `Normal` arm without
    /// restating them here. Zeroing the clock rather than letting it run on
    /// keeps every drive bit-identical, for the reason [`STEP`] gives. An
    /// offset that grew without bound would eventually change the carries.
    /// The budget's count of shards waiting for a permit needs no reset,
    /// because [`rig`] refuses a script that leaves a shard waiting.
    ///
    /// The whole thing is one saturating subtraction, one `Cell` write and
    /// one struct write against [`ITERATIONS`] iterations of work, and both
    /// legs of a comparison pay it identically.
    pub(crate) fn reset(&mut self) {
        self.budget.sub(usize::MAX);
        self.clock.reset();
        self.controller =
            WatermarkController::new_with_clock(*self.controller.params(), self.clock.clone());
    }

    /// One drive: every iteration of the script, in order. Returns the number
    /// of transitions the controller reported so a caller can keep the work
    /// observable.
    ///
    /// The shape mirrors a pipeline thread's poll loop: bytes enter the
    /// budget as chunks seal, leave it as sink workers acknowledge, a
    /// rejected `try_send` is recorded rather than waited on, and `tick` is
    /// consulted once per iteration for a pause or resume to apply.
    pub(crate) fn drive(&mut self) -> usize {
        let Rig {
            controller,
            budget,
            clock,
            script,
            ..
        } = self;
        let mut transitions = 0;
        for step in script.iter() {
            budget.add(step.add);
            budget.sub(step.sub);
            match step.send {
                Send::Clear => {}
                Send::Pressure => controller.on_send_rejected(),
                Send::Queue => controller.on_queue_rejected(budget),
                Send::Done => controller.on_push_done(),
                Send::Gate => {
                    gate_shard(budget);
                    controller.on_queue_rejected(budget);
                }
                Send::Ungate => ungate_shard(budget),
            }
            clock.advance(STEP);
            if controller.tick(budget, || step.queues_below_low).is_some() {
                transitions += 1;
            }
        }
        transitions
    }
}

/// Each profile's script must stay inside the watermark band its name claims,
/// or the case silently stops exercising the arm the bench header attributes
/// to it. The reading, not the transition count, selects the branches inside
/// `tick`, and a script that drifted across a watermark would still produce a
/// plausible number.
///
/// Checked in the builder, which gungraun evaluates before it starts
/// collecting, so a drifted script fails loudly instead.
///
/// [`Profile::Flapping`] has no band by construction, being defined by
/// crossing both watermarks, and asserting one would only restate
/// [`Profile::usage`]. The transition count the bench asserts pins that
/// profile instead. A script that stopped crossing could not produce it.
fn assert_in_band(profile: Profile, params: &BackpressureParams, level: usize) {
    match profile {
        Profile::Quiet | Profile::Contended | Profile::Gated => assert!(
            level < params.low_bytes,
            "the quiet script reached {level} bytes, at or above the low \
             watermark of {}, so it is no longer the profile that never has a \
             reason to pause",
            params.low_bytes
        ),
        Profile::Congested => assert!(
            level > params.high_bytes,
            "the congested script fell to {level} bytes, at or below the high \
             watermark of {}, so a tick could reach the drained test's second \
             conjunct — which the bench header says it never does",
            params.high_bytes
        ),
        Profile::Flapping => {}
    }
}

/// A rig driving [`ITERATIONS`] poll iterations under `profile`.
///
/// The script is built here, outside anything measured, from the usage
/// trajectory the profile declares. Each entry's `add`/`sub` is whatever
/// moves the budget from the previous iteration's level to this one's, so the
/// budget sees movements of varying size rather than a constant rewritten
/// every step. Both are handed to the budget on every iteration (one of them
/// zero), so the count carries two saturating read-modify-writes per
/// iteration whichever way the reading moved.
pub(crate) fn rig(profile: Profile, expect_transitions: usize) -> Rig {
    let params = BackpressureParams::from_budget(MAX_INFLIGHT, 0.8, 0.5, MIN_PAUSE);
    let mut level = 0usize;
    let script: Vec<Step> = (0..ITERATIONS)
        .map(|i| {
            let target = profile.usage(&params, i);
            assert_in_band(profile, &params, target);
            let (add, sub) = if target >= level {
                (target - level, 0)
            } else {
                (0, level - target)
            };
            level = target;
            Step {
                add,
                sub,
                send: profile.send(i),
                queues_below_low: profile.queues_below_low(i),
            }
        })
        .collect();
    let count = |send: Send| {
        script
            .iter()
            .filter(|step| step.send as u8 == send as u8)
            .count()
    };
    assert_eq!(
        count(Send::Gate),
        count(Send::Ungate),
        "the script leaves a shard waiting for a permit, so a second drive \
         would open with it still counted"
    );
    let clock = BenchClock::new();
    Rig {
        controller: WatermarkController::new_with_clock(params, clock.clone()),
        budget: InflightBudget::new(),
        clock,
        script,
        expect_transitions,
    }
}
