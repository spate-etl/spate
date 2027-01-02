//! The feed's gate thread: it records each delivered unit's attempt on the
//! attempt topic before the unit reaches the reader, and moves a unit whose
//! recorded attempts have reached the attempt cap to the dead-letter topic
//! without reading it.
//!
//! A pass takes every delivery waiting at the gate, reads the high
//! watermark of each attempt partition they hash to, and waits until the
//! follower has read those partitions up to it. The ledger then holds every
//! attempt recorded before the pass began, and each delivery is written
//! with its recorded count plus one, or moved at the cap. A delivery whose
//! attempt partition's watermark read fails, that the pass reaches its
//! bound before reading, or that the follower has not caught up on by the
//! bound, goes back to the gate, and the rest of the pass goes on without
//! it; the gate then waits one step before its next pass.
//!
//! A partition the follower has not caught up on by the bound keeps the
//! watermarks that pass read, and the receipt of the last delivery before
//! the read. Later passes do not wait for it: they admit its deliveries up
//! to that receipt once the follower reaches the kept mark, and the other
//! partitions' deliveries in the meantime. A mark does not
//! move while the follower chases it, so a follower behind on a busy
//! partition still reaches it. Once it does, or once no delivery it covers
//! is left, the pass reads the partition again for the newer deliveries.
//! Every `delivery_timeout` the gate reads a lagging partition again: it
//! warns, writes another fence if the follower is stalled, and reads the
//! partition fresh if its high watermark fell below the kept one.
//!
//! A delivery put back counts against the reader's buffer, so an attempt
//! partition the follower stays behind on pauses every work partition once
//! its deliveries fill that buffer. Once that buffer is full, the gate parks
//! the deliveries of each partition whose read failed: it drops their
//! bodies and keeps their receipts, so their offsets stay unfinished, up to
//! [`PARKED_CAPACITY`](super::park::PARKED_CAPACITY). Every later pass
//! reads each partition with parked units after its own work, and a read
//! that succeeds makes those units due for the refetch thread. The gate
//! never runs on the consumer's poll
//! thread (INV-2), and it sends nothing under the state lock: a refused
//! enqueue settles inline, and settling takes that lock.
//!
//! When the follower stays on the same offset below a partition's high
//! watermark for a step at any point in the wait, the pass writes a fence to
//! that partition, once, and keeps waiting for the watermark it read. A
//! lagging partition is fenced the same way across passes: once more after
//! it starts lagging, after each read every `delivery_timeout`, and after
//! each move to a newer mark, so a fence whose write failed is written
//! again. A broker can remove a
//! partition's last records and keep its watermark, and the follower reads
//! past the end only once the fence lands there.

use super::attempt::{self, Lister, partition_of};
use super::events::Cause;
use super::write::{self, Attempt, Destination, Finish, Move, Outgoing, Producer, Write};
use super::{Core, Gating, LatchOnPanic};
use crate::client::named_partitions;
use rdkafka::Offset;
use rdkafka::consumer::Consumer as _;
use rdkafka::error::{KafkaError, KafkaResult};
use spate_core::clock::{Clock as _, Stopwatch, SystemClock};
use spate_core::error::{ErrorClass, with_hint};
use spate_core::feed::{FeedError, FeedErrorKind, Receipt};
use spate_core::task::{ThreadHandle, spawn_thread};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// The bound on each of the gate's waits and watermark requests.
pub(crate) const GATE_STEP: Duration = Duration::from_secs(1);

/// A test gate's bound on each watermark request, far past
/// [`HANG`](spate_test::HANG). A reply held past `HANG` then fails the
/// test's wait while the read still waits, and never ends with it.
#[cfg(any(test, feature = "testing"))]
pub(crate) const REQUEST_OUT_OF_REACH: Duration = Duration::from_hours(1);

/// A test's [`Gate::pass`] on a thread of its own. Dropping it never waits
/// for the thread: a pass held in a watermark read outlives the wait that
/// gave up on it, and the test fails at once.
#[cfg(test)]
pub(crate) struct PassThread(Option<ThreadHandle<()>>);

#[cfg(test)]
impl PassThread {
    /// Whether the pass has returned, waiting up to `limit` for it.
    pub(crate) fn returned_within(&self, limit: Duration) -> bool {
        let thread = self.0.as_ref().expect("a pass not yet joined");
        let deadline = SystemClock.now() + limit;
        loop {
            if thread.is_finished() {
                return true;
            }
            if SystemClock.now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Wait up to [`HANG`](spate_test::HANG) for the pass to return, naming
    /// `what` when it has not, and resume a panic the pass raised.
    pub(crate) fn join(mut self, what: &str) {
        spate_test::wait_until(spate_test::HANG, what, || {
            self.returned_within(Duration::ZERO)
        });
        let thread = self.0.take().expect("a pass not yet joined");
        if let Err(panic) = thread.join() {
            std::panic::resume_unwind(panic);
        }
    }
}

#[cfg(test)]
impl Drop for PassThread {
    fn drop(&mut self) {
        if let Some(thread) = self.0.take() {
            // `join_by` leaves a thread still running at its deadline with
            // no owner, where a `ThreadHandle`'s own drop would join it.
            drop(thread.join_by(SystemClock.now(), &SystemClock));
        }
    }
}

/// The gate thread's state.
pub(crate) struct Gate {
    core: Arc<Core>,
    producer: Producer,
    /// The client the gate reads the attempt partitions' ends through, at
    /// the follower's isolation level.
    lister: Lister,
    step: Duration,
    /// The bound on each watermark request.
    request: Duration,
    /// The bound on a pass's wait for the follower, from the moment it takes
    /// its deliveries. The wait can run up to two steps past it. The reads
    /// of lagging partitions, up to three requests each, and of attempt
    /// partitions with parked units run outside it.
    delivery_timeout: Duration,
    /// The attempt partitions the follower is behind on, with the marks
    /// their deliveries wait for. Only the gate thread takes it, and a pass
    /// holds it out of the lock while it runs.
    lags: Mutex<BTreeMap<i32, Lag>>,
}

/// Where the follower stood on a partition the gate waits for, and since
/// when.
#[derive(Clone, Copy)]
struct Stall {
    at: Option<i64>,
    since: Instant,
    fenced: bool,
}

/// An attempt partition the follower had not caught up on by a pass's
/// bound, and the mark its deliveries wait for.
struct Lag {
    lwm: i64,
    hwm: i64,
    /// The last receipt minted before the mark was read: a delivery at or
    /// below it was delivered before the read.
    covers: Receipt,
    stall: Stall,
    /// When the partition was last read every `delivery_timeout`, or began
    /// to lag.
    checked: Instant,
}

/// How a pass holds back the deliveries of a lagging partition, which go
/// back to the gate with no warning.
#[derive(Clone, Copy)]
enum Hold {
    /// Every delivery of the partition.
    All,
    /// Each delivery with a receipt above this one.
    Above(Receipt),
}

/// Why a pass ended without admitting what it took.
enum Halt {
    /// The feed stopped or latched.
    Ended,
    /// Attempt partitions the pass could not read, or that the follower had
    /// not caught up on within the pass's bound; the text says which.
    Behind(String),
}

/// What reading one attempt partition's watermarks gave a pass.
enum Read {
    /// The partition's low and high watermarks.
    Marks(i64, i64),
    /// The read failed in a way retrying can fix, with this error's text.
    Failed(String),
    /// The pass reached its bound before the read finished.
    Late,
}

/// The attempt partitions a pass did not read, or that the follower had not
/// caught up on by the pass's bound, and why, and those it read.
#[derive(Default)]
struct Unread {
    partitions: Vec<i32>,
    /// The partitions whose watermark read failed, under the error's text.
    errors: BTreeMap<String, BTreeSet<i32>>,
    /// Why the others go back: the pass reached its bound before it read
    /// them, or before the follower caught up on them.
    reasons: Vec<String>,
    /// The partitions whose watermark read failed, as opposed to the pass
    /// reaching its bound before it read them or the follower not catching
    /// up on them. A lagging partition read again for its newer deliveries
    /// can be here and not in `partitions`.
    failed: Vec<i32>,
    /// The partitions whose watermarks the pass read.
    read: Vec<i32>,
    /// The lagging partitions whose deliveries go back with no warning.
    hold: BTreeMap<i32, Hold>,
}

impl Unread {
    /// Record that the watermark read of `partition` failed with `error`.
    fn fail(&mut self, partition: i32, error: String) {
        self.partitions.push(partition);
        self.failed.push(partition);
        self.errors.entry(error).or_default().insert(partition);
    }

    /// Why the pass puts deliveries back, for attempt topic `topic`: one
    /// reason per distinct error, then the others.
    fn reason(&self, topic: &str) -> String {
        self.errors
            .iter()
            .map(|(error, partitions)| failed_reason(topic, partitions, error))
            .chain(self.reasons.iter().cloned())
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// Whether the pass holds back the delivery of `partition` with
    /// `receipt` for a lag.
    fn holds(&self, partition: i32, receipt: Receipt) -> bool {
        match self.hold.get(&partition) {
            Some(Hold::All) => true,
            Some(Hold::Above(covers)) => receipt > *covers,
            None => false,
        }
    }
}

impl Gate {
    pub(crate) fn new(
        core: Arc<Core>,
        producer: Producer,
        lister: Lister,
        delivery_timeout: Duration,
    ) -> Gate {
        Gate {
            core,
            producer,
            lister,
            step: GATE_STEP,
            request: GATE_STEP,
            delivery_timeout,
            lags: Mutex::default(),
        }
    }

    /// The lagging partitions, for a pass to take out and put back.
    fn lags(&self) -> MutexGuard<'_, BTreeMap<i32, Lag>> {
        self.lags.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep `(lwm, hwm)` as the mark attempt `partition` waits for, as a
    /// pass does when the follower is behind it, covering every delivery so
    /// far.
    #[cfg(test)]
    pub(crate) fn keep_mark(&self, partition: i32, lwm: i64, hwm: i64) {
        let covers = self.core.lock().tracker.last_receipt();
        let now = self.core.clock().now();
        let at = attempt::lock(&self.core.ledger).read_to(partition);
        self.lags().insert(
            partition,
            Lag {
                lwm,
                hwm,
                covers,
                stall: Stall {
                    at,
                    since: now,
                    fenced: false,
                },
                checked: now,
            },
        );
    }

    /// The attempt partitions the gate keeps a mark for.
    #[cfg(test)]
    pub(crate) fn lagging(&self) -> Vec<i32> {
        self.lags().keys().copied().collect()
    }

    /// The gate with `step` as the bound on each wait. Each watermark request
    /// waits up to `step` or [`REQUEST_OUT_OF_REACH`], whichever is longer,
    /// so a slow broker reply under a fast step is not a failed read.
    #[cfg(test)]
    pub(crate) fn with_step(mut self, step: Duration) -> Gate {
        self.step = step;
        self.request = step.max(REQUEST_OUT_OF_REACH);
        self
    }

    /// The gate with `bound` on each watermark request, for a test of what a
    /// pass does when a read reaches it. Call it after
    /// [`with_step`](Self::with_step), which sets its own bound.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn with_request_bound(mut self, bound: Duration) -> Gate {
        self.request = bound;
        self
    }

    /// Start one [`pass`](Self::pass) on a thread of its own, for a test to
    /// wait on. The thread logs where the call is made.
    #[cfg(test)]
    pub(crate) fn start_pass(self: &Arc<Self>) -> PassThread {
        let gate = Arc::clone(self);
        PassThread(Some(
            spawn_thread("spate-kafka-feed-gate-pass", move || gate.pass())
                .expect("the pass thread starts"),
        ))
    }

    /// Run one [`pass`](Self::pass) on a thread of its own, failing the test
    /// when it has not returned within [`HANG`](spate_test::HANG).
    #[cfg(test)]
    pub(crate) fn run_pass(self: &Arc<Self>) {
        self.start_pass().join("the pass returns");
    }

    /// Start the gate on a thread of its own, which runs until the feed
    /// stops or latches.
    ///
    /// # Errors
    ///
    /// When the thread cannot be started.
    pub(crate) fn spawn(self) -> std::io::Result<ThreadHandle<()>> {
        spawn_thread("spate-kafka-feed-gate", move || self.run())
    }

    fn run(self) {
        let _guard = LatchOnPanic {
            core: Arc::clone(&self.core),
            thread: "gate",
        };
        while !self.core.stopped() && !self.core.latched() {
            self.pass();
        }
    }

    /// Run one pass: take the deliveries waiting, wait for the follower to
    /// catch up on their attempt partitions, and admit them. The deliveries
    /// of a partition whose watermark read failed, that the pass reached its
    /// bound before reading, or that the follower had not caught up on by
    /// the bound, go back for the next pass, which starts after one step,
    /// and count against the reader's buffer while they wait, unless the
    /// buffer is full and their read failed, which parks them. The
    /// deliveries of a lagging partition that its kept mark does not yet
    /// admit go back the same way, with no warning. Then the pass reads each
    /// attempt partition with parked units that are not due yet, outside
    /// the bound on its own deliveries.
    pub(crate) fn pass(&self) {
        // The lister carries a `group.id`, so librdkafka queues its log lines
        // and errors where only a poll drains them. It is never assigned, so
        // no rebalance waits behind those lines, and one read of its queue is
        // enough.
        crate::client::serve_passes(&self.lister, 1, || {});
        let entries = self.take();
        let tried: BTreeSet<i32> = entries.iter().map(|e| self.partition(e)).collect();
        let mut rest = None;
        let mut read = Vec::new();
        if !entries.is_empty() {
            let started = self.core.clock().now();
            // Taken before any watermark read of the pass.
            let covers = self.core.lock().tracker.last_receipt();
            let mut lags = std::mem::take(&mut *self.lags());
            let caught = self.catch_up(&entries, started, covers, &mut lags);
            *self.lags() = lags;
            match caught {
                Ok(unread) => {
                    let (back, kept): (Vec<Gating>, Vec<Gating>) = entries
                        .into_iter()
                        .partition(|e| unread.partitions.contains(&self.partition(e)));
                    let (held, taken): (Vec<Gating>, Vec<Gating>) = kept
                        .into_iter()
                        .partition(|e| unread.holds(self.partition(e), e.receipt));
                    if !back.is_empty() || !held.is_empty() {
                        rest = Some(!unread.failed.is_empty());
                    }
                    if !back.is_empty() {
                        let reason = unread.reason(&self.core.topics.attempt);
                        self.put_back(back, Halt::Behind(reason));
                    }
                    if !held.is_empty() {
                        self.restore(held);
                    }
                    self.park(&unread.failed);
                    self.admit(taken);
                    read = unread.read;
                }
                Err(halt) => {
                    self.lags().clear();
                    self.put_back(entries, halt);
                    return;
                }
            }
        }
        self.due(&read);
        match self.probe(&tried) {
            Ok(false) => {}
            Ok(true) => rest = Some(true),
            Err(Halt::Ended | Halt::Behind(_)) => return,
        }
        if let Some(refresh) = rest {
            self.rest(refresh);
        }
    }

    /// The attempt partitions with parked units that are not due, none
    /// once the feed stops receiving.
    fn waiting(&self) -> BTreeSet<i32> {
        let st = self.core.lock();
        if st.stopping {
            return BTreeSet::new();
        }
        st.parked.waiting()
    }

    /// Read each attempt partition with parked units that are not due and
    /// that the pass did not try for its own deliveries, `tried`, and make
    /// the units of each one read due. Each read is bounded by the request
    /// bound and begun outside the bound on a pass's own deliveries. Returns
    /// whether a read failed.
    fn probe(&self, tried: &BTreeSet<i32>) -> Result<bool, Halt> {
        let mut failed = false;
        for partition in self.waiting() {
            if tried.contains(&partition) {
                continue;
            }
            match self.read(self.core.clock().now(), partition)? {
                Read::Marks(..) => self.due(&[partition]),
                Read::Failed(error) => {
                    tracing::debug!(
                        partition,
                        reason = failed_reason(&self.core.topics.attempt, &[partition], &error),
                        "an attempt partition with parked units still cannot be read"
                    );
                    failed = true;
                }
                Read::Late => {}
            }
        }
        Ok(failed)
    }

    /// Make the parked units of each of `partitions` due, and wake the
    /// refetch thread.
    fn due(&self, partitions: &[i32]) {
        if partitions.is_empty() {
            return;
        }
        let read: BTreeSet<i32> = partitions.iter().copied().collect();
        self.core.lock().parked.mark_due(&read);
        self.core.refetch_wake.notify_all();
    }

    /// Park the deliveries at the gate whose attempt partition is in
    /// `failed` while the reader's buffer is full, up to the core's parked
    /// capacity. A parked delivery keeps its receipt, so its offset stays
    /// unfinished, and drops its body. One whose receipt is no longer held
    /// is dropped, as `put_back` drops it.
    fn park(&self, failed: &[i32]) {
        if failed.is_empty() {
            return;
        }
        let (counts, total) = {
            let mut guard = self.core.lock();
            let st = &mut *guard;
            if !st.buffer_full() {
                return;
            }
            let mut room = self.core.parked_capacity.saturating_sub(st.parked.len());
            let mut counts: BTreeMap<i32, usize> = BTreeMap::new();
            for entry in std::mem::take(&mut st.gating) {
                let partition = self.partition(&entry);
                if room == 0 || !failed.contains(&partition) {
                    st.gating.push_back(entry);
                    continue;
                }
                if let Some(position) = st.tracker.held(entry.receipt) {
                    st.parked
                        .park(position.tp, position.offset, entry.receipt, partition);
                    room -= 1;
                    *counts.entry(partition).or_default() += 1;
                }
            }
            (counts, st.parked.len())
        };
        for (partition, units) in counts {
            tracing::warn!(
                partition,
                units,
                parked = total,
                "the reader's buffer is full of units whose `{}` partition cannot be read; \
                 parked them without their bodies until it can be read",
                self.core.topics.attempt
            );
        }
    }

    /// The attempt partition of `entry`.
    fn partition(&self, entry: &Gating) -> i32 {
        partition_of(entry.identity.as_bytes(), self.core.attempt_partitions)
    }

    /// Wait one step before the pass after one that put deliveries back, so
    /// a watermark read that fails at once is not repeated in a busy loop. When `refresh` is set, the
    /// step begins with a metadata request for the attempt topic on the
    /// lister, bounded by the step, and the wait takes what is left of it. A
    /// feed that stopped or latched skips both, and a stop or a delivery that
    /// arrives during the wait ends it early.
    fn rest(&self, refresh: bool) {
        // A refresh on an ended feed would hold its teardown for a step.
        if self.ended().is_err() {
            return;
        }
        // On the system clock: the metadata request and the condvar wait below
        // both take real time.
        let begun = Stopwatch::start(&SystemClock);
        if refresh {
            #[cfg(test)]
            self.core.gate_refreshes.fetch_add(1, Ordering::SeqCst);
            // librdkafka answers a partition its cache holds with no leader
            // from that cache, without asking the broker again.
            let _ = self
                .lister
                .fetch_metadata(Some(&self.core.topics.attempt), self.step);
        }
        let left = self.step.saturating_sub(begun.elapsed(&SystemClock));
        let st = self.core.lock();
        // Checked under the state lock, as in `take`.
        if st.signal.latched().is_none() && !self.core.stopped() {
            #[cfg(test)]
            let st = {
                let mut st = st;
                st.step_waits += 1;
                st.step_left = Some(left);
                st
            };
            drop(
                self.core
                    .gate_wake
                    .wait_timeout(st, left)
                    .unwrap_or_else(PoisonError::into_inner),
            );
        }
    }

    /// Every delivery waiting at the gate, counted into `admitting`, after
    /// waiting up to one step for one to arrive. None once the feed stops
    /// receiving, stops or latches: a delivery left at the gate gets no
    /// attempt record, and the next owner of its partition reads it.
    fn take(&self) -> Vec<Gating> {
        let mut st = self.core.lock();
        // Checked under the state lock that `on_message` pushes under and
        // `stop` stores the stop flag under, so neither wake is missed. A
        // stopping feed waits too, so the loop does not spin over
        // deliveries it will not take.
        if (st.gating.is_empty() || st.stopping)
            && st.signal.latched().is_none()
            && !self.core.stopped()
        {
            #[cfg(test)]
            {
                st.step_waits += 1;
            }
            st = self
                .core
                .gate_wake
                .wait_timeout(st, self.step)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        if st.stopping || self.core.stopped() || st.signal.latched().is_some() {
            return Vec::new();
        }
        let entries: Vec<Gating> = st.gating.drain(..).collect();
        st.admitting += entries.len();
        entries
    }

    /// Wait until the ledger holds every record written to the attempt
    /// partitions of `entries` before the pass's watermark reads, waiting on
    /// every partition against the one bound. A partition in `lags` is
    /// neither read nor waited for: the pass judges its deliveries against
    /// its kept mark once the wait ends. A partition the follower has not
    /// caught up on by the bound joins `lags`, with a mark that covers the
    /// deliveries up to `covers`. Returns each partition whose watermark read
    /// failed in a way retrying can fix, that the pass reached its bound
    /// before reading, or that the follower had not caught up on by the
    /// bound, with the reasons, and the deliveries the lags hold back; the
    /// others are caught up.
    fn catch_up(
        &self,
        entries: &[Gating],
        started: Instant,
        covers: Receipt,
        lags: &mut BTreeMap<i32, Lag>,
    ) -> Result<Unread, Halt> {
        let partitions: BTreeSet<i32> = entries.iter().map(|e| self.partition(e)).collect();
        // A lag with no delivery at the gate holds nothing back.
        lags.retain(|p, _| partitions.contains(p));
        let mut marks = Vec::with_capacity(partitions.len());
        let mut unread = Unread::default();
        let mut late = Vec::new();
        let left = self.recheck(lags, &mut marks, &mut unread, &mut late)?;
        let mut slowest: Option<(i32, Duration)> = None;
        for &partition in &partitions {
            if lags.contains_key(&partition) || left.contains(&partition) {
                continue;
            }
            let begun = Stopwatch::start(&**self.core.clock());
            match self.read(started, partition)? {
                Read::Marks(lwm, hwm) => {
                    marks.push((partition, lwm, hwm));
                    unread.read.push(partition);
                }
                Read::Failed(error) => unread.fail(partition, error),
                Read::Late => late.push(partition),
            }
            let took = begun.elapsed(&**self.core.clock());
            if slowest.is_none_or(|(_, longest)| took > longest) {
                slowest = Some((partition, took));
            }
        }
        if !late.is_empty() {
            unread.reasons.push(late_reason(
                &self.core.topics.attempt,
                self.delivery_timeout,
                &late,
                slowest,
            ));
            unread.partitions.extend(late);
        }
        // The partitions read fresh come first in `marks`, then the kept
        // marks in the order of `lags`.
        let fresh = marks.len();
        marks.extend(lags.iter().map(|(&p, lag)| (p, lag.lwm, lag.hwm)));
        let waited_from = self.core.clock().now();
        let mut stalls: Vec<Stall> = {
            let ledger = attempt::lock(&self.core.ledger);
            marks[..fresh]
                .iter()
                .map(|&(p, _, _)| Stall {
                    at: ledger.read_to(p),
                    since: waited_from,
                    fenced: false,
                })
                .chain(lags.values().map(|lag| lag.stall))
                .collect()
        };
        let mut waiting = marks[..fresh].to_vec();
        let mut behind = Vec::new();
        loop {
            {
                let ledger = attempt::lock(&self.core.ledger);
                // Checked under the ledger's lock, which `Drop` takes
                // after the stop flag is stored and before it notifies.
                if self.core.stopped() {
                    return Err(Halt::Ended);
                }
                waiting.retain(|&(p, lwm, hwm)| !ledger.caught_up(p, lwm, hwm));
                if waiting.is_empty() {
                    break;
                }
                // The clock alone: `late` reads the latch, under the state
                // lock, which is never taken under the ledger's.
                if self.past_bound(started, self.core.clock().now()) {
                    let read_to: Vec<(i32, Option<i64>)> = waiting
                        .iter()
                        .map(|&(p, _, _)| (p, ledger.read_to(p)))
                        .collect();
                    unread.reasons.push(behind_reason(
                        &self.core.topics.attempt,
                        self.delivery_timeout,
                        &read_to,
                    ));
                    unread.partitions.extend(read_to.iter().map(|&(p, _)| p));
                    behind = waiting;
                    break;
                }
                #[cfg(test)]
                let ledger = {
                    let mut ledger = ledger;
                    ledger.gate_waits += 1;
                    ledger
                };
                drop(
                    self.core
                        .ledger
                        .1
                        .wait_timeout(ledger, self.step)
                        .unwrap_or_else(PoisonError::into_inner),
                );
            }
            // With the ledger's lock released: `latched` takes the state
            // lock, which is never taken under it.
            self.ended()?;
            // A pass at its bound puts back what it still waits for, so it
            // fences none of it. One reading decides both, so the clock
            // cannot pass the bound between them.
            let now = self.core.clock().now();
            if !self.past_bound(started, now) {
                self.fence(now, &marks, &mut stalls);
            }
        }
        // A pass that waited on no fresh partition still watches the lags.
        self.fence(
            self.core.clock().now(),
            &marks[fresh..],
            &mut stalls[fresh..],
        );
        for (lag, stall) in lags.values_mut().zip(&stalls[fresh..]) {
            lag.stall = *stall;
        }
        self.judge(entries, lags, &mut unread)?;
        self.start_lags(&behind, covers, lags);
        Ok(unread)
    }

    /// Read again each partition of `lags` last read `delivery_timeout` ago
    /// that the follower has not caught up on, outside the pass's bound. One whose high watermark is at or past its
    /// kept mark keeps that mark and the larger low watermark, may be fenced
    /// once more, and is warned about. One whose high watermark fell below it
    /// leaves `lags` and is read fresh with the marks just read, into
    /// `marks`. A failed or late read ends the lag the way a fresh one would
    /// end a pass, into `unread` or `late`. Returns the partitions that left
    /// `lags`.
    fn recheck(
        &self,
        lags: &mut BTreeMap<i32, Lag>,
        marks: &mut Vec<(i32, i64, i64)>,
        unread: &mut Unread,
        late: &mut Vec<i32>,
    ) -> Result<BTreeSet<i32>, Halt> {
        let now = self.core.clock().now();
        let due: Vec<i32> = {
            let ledger = attempt::lock(&self.core.ledger);
            lags.iter()
                .filter(|&(&p, lag)| {
                    now.saturating_duration_since(lag.checked) >= self.delivery_timeout
                        && !ledger.caught_up(p, lag.lwm, lag.hwm)
                })
                .map(|(&p, _)| p)
                .collect()
        };
        let mut left = BTreeSet::new();
        for partition in due {
            let read = self.read(self.core.clock().now(), partition)?;
            let Some(lag) = lags.get_mut(&partition) else {
                continue;
            };
            match read {
                Read::Marks(lwm, hwm) if hwm >= lag.hwm => {
                    lag.lwm = lag.lwm.max(lwm);
                    lag.stall.fenced = false;
                    lag.checked = self.core.clock().now();
                    unread.read.push(partition);
                    let read_to = attempt::lock(&self.core.ledger).read_to(partition);
                    tracing::warn!(
                        partition,
                        ?read_to,
                        hwm = lag.hwm,
                        "the attempt follower is still behind on `{}` partition {partition}; \
                         its units wait at the gate until it reaches the high watermark",
                        self.core.topics.attempt
                    );
                    continue;
                }
                Read::Marks(lwm, hwm) => {
                    tracing::debug!(
                        partition,
                        hwm,
                        kept = lag.hwm,
                        "an attempt partition's high watermark fell below the one the gate \
                         waits for; reading it fresh"
                    );
                    marks.push((partition, lwm, hwm));
                    unread.read.push(partition);
                }
                Read::Failed(error) => unread.fail(partition, error),
                Read::Late => late.push(partition),
            }
            lags.remove(&partition);
            left.insert(partition);
        }
        Ok(left)
    }

    /// Judge each partition of `lags` against its kept mark, into `unread`.
    /// While the follower is behind it, every delivery of the partition is
    /// held back. Once the follower reaches it, or no delivery it covers is
    /// left, the deliveries it covers are admitted, and the partition is
    /// read again for the newer ones: they are admitted at once if the
    /// follower has caught up on the new mark, wait on it if not, and wait
    /// for a fresh read if the read fails.
    fn judge(
        &self,
        entries: &[Gating],
        lags: &mut BTreeMap<i32, Lag>,
        unread: &mut Unread,
    ) -> Result<(), Halt> {
        let partitions: Vec<i32> = lags.keys().copied().collect();
        for partition in partitions {
            let Some(&Lag {
                lwm, hwm, covers, ..
            }) = lags.get(&partition)
            else {
                continue;
            };
            let mut covered = false;
            let mut newer = 0;
            for entry in entries.iter().filter(|e| self.partition(e) == partition) {
                if entry.receipt <= covers {
                    covered = true;
                } else {
                    newer += 1;
                }
            }
            let caught = attempt::lock(&self.core.ledger).caught_up(partition, lwm, hwm);
            if covered && !caught {
                unread.hold.insert(partition, Hold::All);
                continue;
            }
            if newer == 0 {
                lags.remove(&partition);
                continue;
            }
            // Taken before the read, as in `pass`.
            let next = self.core.lock().tracker.last_receipt();
            match self.read(self.core.clock().now(), partition)? {
                Read::Marks(lwm, hwm) => {
                    unread.read.push(partition);
                    let (caught, at) = {
                        let ledger = attempt::lock(&self.core.ledger);
                        (
                            ledger.caught_up(partition, lwm, hwm),
                            ledger.read_to(partition),
                        )
                    };
                    if caught {
                        lags.remove(&partition);
                        continue;
                    }
                    if let Some(lag) = lags.get_mut(&partition) {
                        lag.lwm = lwm;
                        lag.hwm = hwm;
                        lag.covers = next;
                        // Watched from here, as a pass that read the
                        // partition fresh would.
                        lag.stall = Stall {
                            at,
                            since: self.core.clock().now(),
                            fenced: false,
                        };
                    }
                }
                Read::Failed(error) => {
                    let topic = &self.core.topics.attempt;
                    warn_back(newer, &failed_reason(topic, &[partition], &error));
                    unread.failed.push(partition);
                    lags.remove(&partition);
                }
                Read::Late => {
                    lags.remove(&partition);
                }
            }
            unread.hold.insert(partition, Hold::Above(covers));
        }
        Ok(())
    }

    /// Keep the marks of `behind`, which the follower had not caught up on by
    /// the pass's bound, in `lags`, each covering the deliveries up to
    /// `covers`.
    fn start_lags(
        &self,
        behind: &[(i32, i64, i64)],
        covers: Receipt,
        lags: &mut BTreeMap<i32, Lag>,
    ) {
        if behind.is_empty() {
            return;
        }
        let now = self.core.clock().now();
        let ledger = attempt::lock(&self.core.ledger);
        for &(partition, lwm, hwm) in behind {
            lags.insert(
                partition,
                Lag {
                    lwm,
                    hwm,
                    covers,
                    // A fence this pass wrote and lost is written again
                    // after another step without moving.
                    stall: Stall {
                        at: ledger.read_to(partition),
                        since: now,
                        fenced: false,
                    },
                    checked: now,
                },
            );
        }
    }

    /// Note where the follower stands on each partition of `marks` at
    /// `now`, and write a fence to each one it has stood on, below the high
    /// watermark, for a step. A partition is fenced once until its stall's
    /// `fenced` is cleared, and a stopping feed writes none.
    fn fence(&self, now: Instant, marks: &[(i32, i64, i64)], stalls: &mut [Stall]) {
        let stalled: Vec<(i32, Option<i64>, i64)> = {
            let ledger = attempt::lock(&self.core.ledger);
            marks
                .iter()
                .zip(stalls.iter_mut())
                .filter_map(|(&(p, lwm, hwm), stall)| {
                    if stall.fenced || ledger.caught_up(p, lwm, hwm) {
                        return None;
                    }
                    let at = ledger.read_to(p);
                    if at != stall.at {
                        stall.at = at;
                        stall.since = now;
                        return None;
                    }
                    if now.saturating_duration_since(stall.since) < self.step {
                        return None;
                    }
                    stall.fenced = true;
                    Some((p, at, hwm))
                })
                .collect()
        };
        if stalled.is_empty() {
            return;
        }
        {
            // Counted under the state lock that `close` sets `stopping`
            // under, so a close sees every fence it does not wait for.
            if self.core.lock().stopping {
                return;
            }
            self.core.fences.fetch_add(stalled.len(), Ordering::AcqRel);
        }
        for (partition, read_to, hwm) in stalled {
            tracing::debug!(
                partition,
                ?read_to,
                hwm,
                "the attempt follower has not moved below the high watermark for a step; \
                 writing a fence"
            );
            write::send(
                &self.core,
                &self.producer,
                Box::new(Write::fence(&self.core.topics.attempt, partition)),
            );
        }
    }

    /// Read the low and high watermarks of attempt `partition` for the
    /// pass begun at `started`, each request bounded by `request` and begun
    /// only before the pass's bound.
    ///
    /// librdkafka reads the two with one ListOffsets request each, and when
    /// a refused reply is served together with the other's success it
    /// returns that success's offset as both watermarks. An empty partition
    /// also reads as two equal watermarks, so equal watermarks are read
    /// again, each offset on a request of its own.
    fn read(&self, started: Instant, partition: i32) -> Result<Read, Halt> {
        if self.late(started)? {
            return Ok(Read::Late);
        }
        #[cfg(test)]
        self.core.gate_reads.fetch_add(1, Ordering::SeqCst);
        let (lwm, hwm) = match self.lister.client().fetch_watermarks(
            &self.core.topics.attempt,
            partition,
            self.request,
        ) {
            Ok(marks) => marks,
            Err(e) => return self.failed(partition, &e),
        };
        if lwm != hwm {
            return Ok(Read::Marks(lwm, hwm));
        }
        let mut marks = [0; 2];
        for (mark, at) in marks.iter_mut().zip([Offset::Beginning, Offset::End]) {
            if self.late(started)? {
                return Ok(Read::Late);
            }
            #[cfg(test)]
            self.core.gate_reads.fetch_add(1, Ordering::SeqCst);
            *mark = match self.list_offset(partition, at) {
                Ok(offset) => offset,
                Err(e) => return self.failed(partition, &e),
            };
        }
        Ok(Read::Marks(marks[0], marks[1]))
    }

    /// Whether the pass begun at `started` has reached its bound. `Err`
    /// once the feed stopped or latched.
    fn late(&self, started: Instant) -> Result<bool, Halt> {
        self.ended()?;
        Ok(self.past_bound(started, self.core.clock().now()))
    }

    /// Whether the pass begun at `started` has reached its bound at `now`, a
    /// reading of the feed's clock.
    fn past_bound(&self, started: Instant, now: Instant) -> bool {
        now.saturating_duration_since(started) >= self.delivery_timeout
    }

    /// `Err` once the feed stopped or latched.
    fn ended(&self) -> Result<(), Halt> {
        if self.core.stopped() || self.core.latched() {
            return Err(Halt::Ended);
        }
        Ok(())
    }

    /// The read of `partition` that failed with `error`. `Err`, latching
    /// the feed, on a Fatal error. An unknown topic is a failed read, and is
    /// left for the depth thread to ask the cluster about.
    fn failed(&self, partition: i32, error: &KafkaError) -> Result<Read, Halt> {
        let failed = |kind| {
            FeedError::new(kind, reading(&self.core.topics.attempt, &[partition]))
                .with_source(error.clone())
        };
        if super::unknown_topic(error) {
            self.core
                .unknown_topic(failed(FeedErrorKind::Retryable), &[]);
        } else if crate::error::classify_kafka_error(error, true) == ErrorClass::Fatal {
            self.core.latch_error(failed(FeedErrorKind::Fatal));
            return Err(Halt::Ended);
        }
        Ok(Read::Failed(error.to_string()))
    }

    /// The offset `at` names on attempt `partition`, `Beginning` for the
    /// low watermark and `End` for the high, read with one ListOffsets
    /// request, so a refusal is reported as an error.
    fn list_offset(&self, partition: i32, at: Offset) -> KafkaResult<i64> {
        crate::client::list_offset(
            self.lister.client(),
            &self.core.topics.attempt,
            partition,
            at,
            self.request,
        )
    }

    /// Return `entries` to the front of the gate's queue, in their order,
    /// and give back their share of `admitting`. An entry whose partition
    /// was given up during the pass is dropped.
    fn put_back(&self, entries: Vec<Gating>, halt: Halt) {
        if let Halt::Behind(reason) = &halt {
            warn_back(entries.len(), reason);
        }
        self.restore(entries);
    }

    /// [`put_back`](Self::put_back) with no warning, for the deliveries a
    /// lag holds back.
    fn restore(&self, entries: Vec<Gating>) {
        let mut st = self.core.lock();
        st.admitting = st.admitting.saturating_sub(entries.len());
        for entry in entries.into_iter().rev() {
            if st.tracker.held(entry.receipt).is_some() {
                st.gating.push_front(entry);
            }
        }
    }

    /// Send each delivery's admission, with the state lock released.
    pub(crate) fn admit(&self, entries: Vec<Gating>) {
        for entry in entries {
            if let Some(write) = admission(&self.core, entry) {
                write::send(&self.core, &self.producer, Box::new(write));
            }
        }
    }
}

/// What the gate was doing when it read the watermarks of `partitions` of
/// attempt topic `topic`.
fn reading<'a, I>(topic: &str, partitions: I) -> String
where
    I: IntoIterator<Item = &'a i32, IntoIter: ExactSizeIterator>,
{
    format!(
        "reading the watermarks of {}",
        named_partitions(topic, partitions)
    )
}

/// The reason for `partitions` of attempt topic `topic` whose watermark read
/// failed with `error`.
fn failed_reason<'a, I>(topic: &str, partitions: I, error: &str) -> String
where
    I: IntoIterator<Item = &'a i32, IntoIter: ExactSizeIterator>,
{
    format!("{}: {error}", reading(topic, partitions))
}

/// The reason for the partitions `late` of attempt topic `topic` that a pass
/// did not read within `bound`, with its slowest read when it timed one.
fn late_reason(
    topic: &str,
    bound: Duration,
    late: &[i32],
    slowest: Option<(i32, Duration)>,
) -> String {
    let reason = format!(
        "the pass reached its bound of {bound:?} before reading {}",
        named_partitions(topic, late)
    );
    let detail = slowest.map(|(partition, took)| {
        format!("its slowest read, of partition {partition}, took {took:?}")
    });
    with_hint(reason, detail)
}

/// The reason for the partitions of attempt topic `topic` the follower had
/// not caught up on within `bound`, each with the offset it has read up to.
fn behind_reason(topic: &str, bound: Duration, read_to: &[(i32, Option<i64>)]) -> String {
    let partitions = read_to.iter().map(|(partition, offset)| match offset {
        Some(offset) => format!("{partition} (read to {offset})"),
        None => format!("{partition} (read to none)"),
    });
    format!(
        "the attempt follower did not catch up within {bound:?} on {}",
        named_partitions(topic, partitions)
    )
}

/// Warn that `units` deliveries go back to the gate, for `reason`.
fn warn_back(units: usize, reason: &str) {
    tracing::warn!(
        units,
        "{reason}; the units wait at the gate and are tried again"
    );
}

/// The write that admits `entry`, taken by the gate: its attempt record
/// below the attempt cap, with its receipt still held, or its move to the
/// dead-letter topic at the cap, with its receipt released. `None`, giving
/// back its share of `admitting`, when its partition was given up or the
/// copy was replaced since, and when the feed has stopped receiving, which
/// puts `entry` back at the gate with no attempt recorded.
pub(crate) fn admission(core: &Core, entry: Gating) -> Option<Write> {
    let mut st = core.lock();
    // A pass that took its deliveries before the stop admits none of them.
    if st.stopping {
        st.admitting = st.admitting.saturating_sub(1);
        if st.tracker.held(entry.receipt).is_some() {
            st.gating.push_back(entry);
        }
        return None;
    }
    // The state lock first, then the ledger's.
    let count = attempt::lock(&core.ledger).count(entry.identity.as_bytes());
    let partition = partition_of(entry.identity.as_bytes(), core.attempt_partitions);
    if count < core.attempt_cap.get() {
        if st.tracker.held(entry.receipt).is_none() {
            st.admitting = st.admitting.saturating_sub(1);
            return None;
        }
        return Some(Write::Attempt(Attempt::new(
            &core.topics.attempt,
            entry.identity,
            partition,
            count + 1,
            entry.receipt,
            entry.unit,
            &**core.clock(),
        )));
    }
    st.admitting = st.admitting.saturating_sub(1);
    let position = st.tracker.release(entry.receipt)?;
    drop(st);
    tracing::warn!(
        unit = write::shown_id(&entry.unit.id),
        attempts = count,
        "a unit's recorded attempts reached the attempt cap; writing it to the dead-letter \
         topic unread"
    );
    Some(Write::Move(Move::new(
        Outgoing::unit(
            Arc::clone(&core.topics.dead_letter),
            &entry.unit,
            count,
            Some(&entry.identity),
        ),
        position,
        Destination::DeadLetter(Cause::AttemptCap),
        Some(entry.unit.id.clone()),
        count,
        Finish::Tombstone(entry.identity),
        &**core.clock(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feed::FeedRole;
    use crate::feed::attempt::test_lister;
    use crate::feed::config::Trusted;
    use crate::feed::producer::FeedProducerHooks;
    use crate::feed::tests::{gated, tp};
    use crate::testutil::mock::MockKafka;
    use rdkafka::error::RDKafkaErrorCode as C;
    use spate_core::clock::SyncClock;
    use spate_test::HANG;
    use std::num::NonZeroU32;
    use std::sync::mpsc;

    /// Pins that the refresh and the wait after a pass that put units back
    /// are skipped on a feed that stopped or latched before the wait began,
    /// whose notify has already fired or never fires: with a step of an hour
    /// and a broker that never answers, `rest` returns.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the thread ends when `rest` returns"
    )]
    fn the_wait_after_a_partial_pass_is_skipped_once_the_feed_ends() {
        let section: spate_core::config::FeedSection = serde_yaml::from_str(
            "kafka:\n  group_id: workers\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: units-attempts\n  statistics_interval: 0s\n",
        )
        .unwrap();
        let config = Trusted::from_section(&section, "127.0.0.1:1").unwrap();
        for how in ["stopped", "latched"] {
            let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
            let producer = config
                .base(false)
                .create::<Producer, _>(
                    &config.client(FeedRole::Producer),
                    FeedProducerHooks::new(Arc::clone(&core)),
                )
                .unwrap();
            let gate = Gate::new(
                Arc::clone(&core),
                producer,
                test_lister(&config),
                config.delivery_timeout,
            )
            .with_step(Duration::from_secs(3600));
            if how == "stopped" {
                crate::feed::stop(&core);
            } else {
                drop(core.latch("probe"));
            }
            let (tx, rx) = mpsc::channel();
            std::thread::spawn(move || {
                gate.rest(true);
                let _ = tx.send(());
            });
            assert!(
                rx.recv_timeout(HANG).is_ok(),
                "the gate of a {how} feed waited a step"
            );
        }
    }

    /// Pins that a pass drains the lister's queue: with a `debug` category
    /// set, librdkafka queues log lines for each listing where only a poll
    /// drains them. Its broker threads go on queueing lines after the pass,
    /// so the queue only has to shrink.
    #[test]
    fn a_pass_drains_what_the_listings_queued() {
        let cluster = MockKafka::new();
        cluster.create_topic("units-attempts", 1, 1).unwrap();
        let section: spate_core::config::FeedSection = serde_yaml::from_str(
            "kafka:\n  group_id: workers\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: units-attempts\n  statistics_interval: 0s\n  \
             rdkafka:\n    debug: broker,topic\n",
        )
        .unwrap();
        let config = Trusted::from_section(&section, &cluster.bootstrap_servers()).unwrap();
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let producer = config
            .base(false)
            .create::<Producer, _>(
                &config.client(FeedRole::Producer),
                FeedProducerHooks::new(Arc::clone(&core)),
            )
            .unwrap();
        let gate = Arc::new(
            Gate::new(
                Arc::clone(&core),
                producer,
                test_lister(&config),
                config.delivery_timeout,
            )
            .with_step(Duration::from_millis(1)),
        );
        for _ in 0..20 {
            spate_test::wait_for_value(
                HANG,
                "a watermark read of units-attempts/0",
                || {
                    gate.lister.client().fetch_watermarks(
                        "units-attempts",
                        0,
                        Duration::from_secs(10),
                    )
                },
                Result::is_ok,
            )
            .expect("the wait ends on a read");
        }
        let before = crate::client::queued_events(&gate.lister);
        gate.run_pass();
        let after = crate::client::queued_events(&gate.lister);
        assert!(after < before, "{after} of {before} queued lines left");
    }

    /// Pins that a latched feed's gate takes none of the deliveries waiting
    /// for it, so none gets an attempt record.
    #[test]
    fn a_latched_feeds_gate_takes_nothing() {
        let section: spate_core::config::FeedSection = serde_yaml::from_str(
            "kafka:\n  group_id: workers\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: units-attempts\n  statistics_interval: 0s\n",
        )
        .unwrap();
        let config = Trusted::from_section(&section, "127.0.0.1:1").unwrap();
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let producer = config
            .base(false)
            .create::<Producer, _>(
                &config.client(FeedRole::Producer),
                FeedProducerHooks::new(Arc::clone(&core)),
            )
            .unwrap();
        let gate = Gate::new(
            Arc::clone(&core),
            producer,
            test_lister(&config),
            config.delivery_timeout,
        );
        core.lock().tracker.assign([tp(0)]);
        let entry = gated(&core, 0);
        core.lock().gating.push_back(entry);
        drop(core.latch("probe"));

        assert!(
            gate.take().is_empty(),
            "a latched feed's gate took a delivery"
        );
        assert_eq!(core.lock().gating.len(), 1);
    }

    /// Pins that failed reads are reported once per distinct error, each with
    /// its own partitions, ahead of the pass's other reasons, and that every
    /// one of them is put back and counts as failed.
    #[test]
    fn failed_reads_are_grouped_by_their_error() {
        let mut unread = Unread::default();
        unread.fail(2, "timed out".to_owned());
        unread.fail(1, "no leader".to_owned());
        unread.fail(0, "timed out".to_owned());
        unread.reasons.push("another reason".to_owned());
        assert_eq!(
            unread.reason("attempts"),
            "reading the watermarks of `attempts` partition 1: no leader; \
             reading the watermarks of `attempts` partitions 0, 2: timed out; \
             another reason"
        );
        assert_eq!(unread.partitions, [2, 1, 0]);
        assert_eq!(unread.failed, [2, 1, 0]);
    }

    /// Pins the reason for partitions a pass did not read in time, with and
    /// without a read it timed.
    #[test]
    fn the_late_reason_names_the_slowest_read_when_there_is_one() {
        let bound = Duration::from_secs(30);
        let reason = "the pass reached its bound of 30s before reading `attempts` partition 4";
        assert_eq!(late_reason("attempts", bound, &[4], None), reason);
        assert_eq!(
            late_reason("attempts", bound, &[4], Some((2, Duration::from_secs(29)))),
            format!("{reason}; its slowest read, of partition 2, took 29s")
        );
    }

    /// Pins that each partition the follower is behind on is listed with its
    /// own offset, up to the cap.
    #[test]
    fn the_follower_reason_pairs_each_partition_with_its_offset() {
        let bound = Duration::from_secs(30);
        assert_eq!(
            behind_reason("attempts", bound, &[(3, None)]),
            "the attempt follower did not catch up within 30s on `attempts` partition 3 \
             (read to none)"
        );
        assert_eq!(
            behind_reason("attempts", bound, &[(1, None), (2, Some(41))]),
            "the attempt follower did not catch up within 30s on `attempts` partitions 1 \
             (read to none), 2 (read to 41)"
        );
        let many: Vec<(i32, Option<i64>)> = (0..65).map(|p| (p, Some(7))).collect();
        let reason = behind_reason("attempts", bound, &many);
        assert!(reason.ends_with(", 63 (read to 7) and 1 more"), "{reason}");
    }

    /// Pins how a failed watermark read ends a pass: a refusal retrying
    /// cannot fix stops the feed, naming the read, and a timeout or an unknown
    /// topic leaves the feed running for the next pass. Only the unknown topic
    /// is reported.
    #[test]
    fn only_a_refused_watermark_read_stops_the_feed() {
        let section: spate_core::config::FeedSection = serde_yaml::from_str(
            "kafka:\n  group_id: workers\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: units-attempts\n  statistics_interval: 0s\n",
        )
        .unwrap();
        let config = Trusted::from_section(&section, "127.0.0.1:1").unwrap();
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let producer = config
            .base(false)
            .create::<Producer, _>(
                &config.client(FeedRole::Producer),
                FeedProducerHooks::new(Arc::clone(&core)),
            )
            .unwrap();
        let gate = Gate::new(
            Arc::clone(&core),
            producer,
            test_lister(&config),
            config.delivery_timeout,
        );

        let read = gate.failed(0, &KafkaError::MetadataFetch(C::OperationTimedOut));
        assert!(matches!(read, Ok(Read::Failed(_))));
        assert!(!core.latched());
        assert!(core.lock().missing.is_none());

        let read = gate.failed(0, &KafkaError::MetadataFetch(C::UnknownTopicOrPartition));
        assert!(matches!(read, Ok(Read::Failed(_))));
        assert!(!core.latched());
        assert!(core.lock().missing.is_some());

        let read = gate.failed(1, &KafkaError::MetadataFetch(C::TopicAuthorizationFailed));
        assert!(matches!(read, Err(Halt::Ended)));
        let reason = core
            .lock()
            .signal
            .latched()
            .cloned()
            .expect("the feed stopped")
            .reason()
            .to_owned();
        assert!(
            reason.contains("reading the watermarks of `units-attempts` partition 1"),
            "{reason}"
        );
    }
}
