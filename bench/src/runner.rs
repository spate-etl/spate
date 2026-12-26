//! Driving a compiled bench binary over the runner protocol.
//!
//! One process per (case, replicate). That is not an efficiency choice: the
//! peak resident set is a process-wide high-water mark and cannot be reset, so
//! a second case in the same process would inherit the first one's mark, and a
//! second replicate would report a maximum over both. One record per process is
//! what makes the figure attributable.
//!
//! Stdout is captured and parsed; stderr is inherited, so a panic inside a case
//! reaches the terminal as it happens rather than being reassembled afterwards.
//!
//! A call that has not returned after [`slow_period`] is reported on stderr, and
//! reported again at every period after that. Nothing is killed: the driver names
//! the child so an operator, or the log of a run bounded from outside, says
//! which leg and which case is still running, and stopping it stays the
//! operator's decision.
//!
//! A child is started under its target's name, so `argv[0]` is the same on both
//! legs. An error still names the binary by its path.
//!
//! The build fingerprint travels *down* to the child through the environment so
//! a record is self-describing wherever it is written, and is stamped back onto
//! every record the driver collects with the SIMD features the driver detected;
//! the private `Runner::stamp` says why the round trip cannot be trusted across
//! two checkouts.

use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use serde::de::DeserializeOwned;

use crate::cargo::BenchTarget;
use crate::fingerprint::{BuildFingerprint, FINGERPRINT_ENV, detected_simd};
use crate::note;
use crate::protocol::{Calibration, Listing, PROTOCOL_VERSION, ProtocolVersion};
use crate::record::Record;

/// The shortest interval between reports of an outstanding call, and the floor
/// [`slow_period`] derives against.
const SLOW_PERIOD: Duration = Duration::from_secs(30);

/// How much of a case's own budget a child may spend before it is reported.
const PERIOD_MULTIPLE: u64 = 20;

/// How long a protocol call runs before the driver reports it, and the interval
/// between reports after that.
///
/// Twenty times `target_ms` + `warmup_ms`, what a child was asked to spend
/// inside its timed region and warming up for it, and never less than thirty
/// seconds. The multiple is the headroom for everything the child does outside
/// that: process start, the pass that counts allocations, and building the
/// corpus, which nothing bounds.
#[must_use]
pub fn slow_period(target_ms: u64, warmup_ms: u64) -> Duration {
    Duration::from_millis(
        target_ms
            .saturating_add(warmup_ms)
            .saturating_mul(PERIOD_MULTIPLE),
    )
    .max(SLOW_PERIOD)
}

/// A compiled bench binary, checked to speak this protocol.
#[derive(Debug, Clone)]
pub struct Runner {
    binary: PathBuf,
    target: BenchTarget,
    dir: PathBuf,
    fingerprint: BuildFingerprint,
    fingerprint_json: String,
    simd: Vec<String>,
    period: Duration,
}

impl Runner {
    /// Wraps a binary and checks its protocol version.
    ///
    /// `dir` is the leg's own tree, which every child runs in. `period` is how
    /// long one of this binary's calls runs before the driver reports it, from
    /// [`slow_period`].
    ///
    /// The version check happens once, before anything is measured, because the
    /// two legs of an A/B run are compiled from different checkouts and a
    /// mismatch is the one failure that would otherwise show up as a parse
    /// error halfway through a ten-minute run.
    ///
    /// # Errors
    ///
    /// When the binary cannot be run, does not answer with JSON, or answers
    /// with a protocol this driver does not speak.
    pub fn open(
        binary: &Path,
        target: &BenchTarget,
        dir: &Path,
        fingerprint: &BuildFingerprint,
        period: Duration,
    ) -> Result<Self, String> {
        let fingerprint_json = serde_json::to_string(fingerprint)
            .map_err(|e| format!("the build fingerprint does not serialize: {e}"))?;
        let runner = Self {
            binary: binary.to_owned(),
            target: target.clone(),
            dir: dir.to_owned(),
            fingerprint: fingerprint.clone(),
            fingerprint_json,
            simd: detected_simd(),
            period,
        };
        let version: ProtocolVersion = runner.ask(&["--protocol-version".to_owned()])?;
        if version.protocol != PROTOCOL_VERSION {
            return Err(format!(
                "{target} ({}) speaks protocol {} and this driver speaks {PROTOCOL_VERSION}",
                binary.display(),
                version.protocol
            ));
        }
        Ok(runner)
    }

    /// The binary's cases.
    ///
    /// # Errors
    ///
    /// As [`Runner::open`].
    pub fn list(&self) -> Result<Listing, String> {
        self.ask(&["--list-cases".to_owned()])
    }

    /// The iteration count this case needs to run for about `target_ms`.
    ///
    /// # Errors
    ///
    /// As [`Runner::open`].
    pub fn calibrate(&self, case: &str, seed: u64, target_ms: u64) -> Result<u64, String> {
        let answer: Calibration = self.ask(&[
            "--calibrate".to_owned(),
            case.to_owned(),
            "--seed".to_owned(),
            seed.to_string(),
            "--target-ms".to_owned(),
            target_ms.to_string(),
        ])?;
        Ok(answer.iters)
    }

    /// One measured replicate.
    ///
    /// # Errors
    ///
    /// As [`Runner::open`].
    pub fn measure(&self, request: &Measurement<'_>) -> Result<Record, String> {
        let mut args = vec![
            "--run".to_owned(),
            request.case.to_owned(),
            "--seed".to_owned(),
            request.seed.to_string(),
            "--iters".to_owned(),
            request.iters.to_string(),
            "--replicate".to_owned(),
            request.replicate.to_string(),
            "--warmup-ms".to_owned(),
            request.warmup_ms.to_string(),
        ];
        if request.priming {
            args.push("--priming".to_owned());
        }
        let record: Record = self.ask(&args)?;
        Ok(self.stamp(record))
    }

    /// Writes the driver's own values over the ones a child sent back.
    ///
    /// The fingerprint that came back is the driver's, round-tripped through
    /// the child. The round trip is not lossless across checkouts: a base leg
    /// compiled from an older commit deserialises the fingerprint with *its*
    /// struct definition, drops any field it does not know, and emits a record
    /// missing it, which the comparator then reads as the two legs disagreeing
    /// about a guarded field. The driver knows what it built; the binary is only
    /// carrying the value back.
    ///
    /// The SIMD features take the same path for the same reason: a child
    /// compiled before the host recorded them reports none. Both legs run on the
    /// driver's machine, so its detection is the child's.
    fn stamp(&self, mut record: Record) -> Record {
        record.build = self.fingerprint.clone();
        record.host.simd.clone_from(&self.simd);
        record
    }

    /// How a child is named while it is still running: its leg, its target, and
    /// the call in full.
    fn label(&self, args: &[String]) -> String {
        format!(
            "{} {} {}",
            self.fingerprint.leg,
            self.target,
            args.join(" ")
        )
    }

    /// Runs the binary and parses its single line of stdout.
    ///
    /// A call outstanding longer than this runner's period is reported on
    /// stderr, once per period, until it returns.
    fn ask<T: DeserializeOwned>(&self, args: &[String]) -> Result<T, String> {
        // Bound to a name, not to `_`. A `let _ =` drops the guard here rather
        // than at the end of the call, which stops the thread before it can
        // report anything and leaves no trace that it did.
        let _watchdog = Watchdog::start(self.period, self.label(args), note);

        let output = Command::new(&self.binary)
            // The two binaries of an `ab` sit at paths of different lengths,
            // and the length of `argv[0]` alone has moved a case by 6% on
            // identical code.
            .arg0(&self.target.target)
            .args(args)
            // In its own leg's tree. No case reads a file today, but the day
            // one does, both legs inheriting the driver's directory would read
            // the *head* tree's fixture, and the corpus digests would agree,
            // so the report would be clean, tight and entirely wrong.
            .current_dir(&self.dir)
            .env(FINGERPRINT_ENV, &self.fingerprint_json)
            .stderr(Stdio::inherit())
            .output()
            .map_err(|e| {
                format!(
                    "could not run {} ({}): {e}",
                    self.target,
                    self.binary.display()
                )
            })?;

        let stdout = String::from_utf8(output.stdout).map_err(|e| {
            format!(
                "{} ({}) printed invalid UTF-8: {e}",
                self.target,
                self.binary.display()
            )
        })?;

        // The *last* non-empty line, not the whole of stdout. A `println!` left
        // in a benched routine would otherwise take the whole run down with a
        // parse error, and stdout belongs to the protocol by convention rather
        // than by anything that can enforce it.
        let line = stdout.lines().map(str::trim).rfind(|l| !l.is_empty());

        match line {
            // A protocol answer is a protocol answer whatever the exit status,
            // but a non-zero status alongside one is still a failure.
            Some(text) if output.status.success() => {
                serde_json::from_str(text).map_err(|e| self.hint(args, &e.to_string()))
            }
            // An interrupt reaches the whole process group, so the child dies
            // non-zero and would otherwise earn a manifest hint that has
            // nothing to do with what happened.
            _ if crate::worktree::interrupted() => {
                Err("interrupted; the run is unwinding".to_owned())
            }
            // The target spoke the protocol and refused the call. Its reason is
            // already on the terminal, since stderr is inherited, so the manifest
            // advice below would only point somewhere the reader has no reason
            // to look, about a binary that has just demonstrated it parses these
            // arguments fine.
            _ if output.status.code() == Some(crate::protocol::ERROR_EXIT) => Err(format!(
                "{} refused '{}': its reason is on stderr, above.",
                self.target,
                args.join(" ")
            )),
            _ => Err(self.hint(
                args,
                &format!(
                    "it exited with {} and its last line of stdout was {}",
                    output.status,
                    line.map_or_else(|| "absent".to_owned(), |l| format!("{l:?}"))
                ),
            )),
        }
    }
}

/// One replicate to measure.
#[derive(Debug, Clone, Copy)]
pub struct Measurement<'a> {
    /// The case id.
    pub case: &'a str,
    /// The corpus seed, identical on both legs and across replicates.
    pub seed: u64,
    /// The iteration count, calibrated once on the base leg and pinned for
    /// both.
    pub iters: u64,
    /// The replicate index, the key the comparator pairs on.
    pub replicate: u32,
    /// Whether this is the discarded priming pass.
    pub priming: bool,
    /// Milliseconds of unmeasured warm-up.
    pub warmup_ms: u64,
}

/// Reports a call that is still running, once per period, until it is dropped.
///
/// The reporting thread stops when the guard drops, which is what makes the
/// guard's scope the call's lifetime.
struct Watchdog {
    // Both fields are `Option` so `Drop` can drop the sender before joining the
    // thread. Joining first waits for a thread whose exit condition is that
    // drop, which never comes.
    done: Option<mpsc::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Watchdog {
    /// Starts reporting `label` every `period` of real time until the guard is
    /// dropped.
    ///
    /// Nothing is sent on the channel. The sender's lifetime is the signal:
    /// dropping it disconnects the receiver, which ends the loop at once rather
    /// than at the end of the period it is sitting in.
    fn start<R>(period: Duration, label: String, report: R) -> Self
    where
        R: Fn(&str) + Send + 'static,
    {
        Self::start_on(period, label, report, wait_out_period)
    }

    /// Starts the reporting thread, with `wait` deciding when a period has
    /// passed.
    ///
    /// `wait` returns `true` for each period that passed and `false` once the
    /// receiver disconnects. `Drop` joins the thread after dropping the sender,
    /// so a `wait` that ignores the disconnect hangs the drop.
    fn start_on<R>(
        period: Duration,
        label: String,
        report: R,
        wait: fn(&mpsc::Receiver<()>, Duration) -> bool,
    ) -> Self
    where
        R: Fn(&str) + Send + 'static,
    {
        let (done, idle) = mpsc::channel::<()>();
        #[expect(
            clippy::disallowed_methods,
            reason = "the watchdog's drop disconnects the loop and joins the thread"
        )]
        let thread = thread::spawn(move || {
            let mut periods: u32 = 0;
            while wait(&idle, period) {
                periods = periods.saturating_add(1);
                report(&slow_line(&label, period.saturating_mul(periods)));
            }
        });
        Self {
            done: Some(done),
            thread: Some(thread),
        }
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        drop(self.done.take());
        if let Some(thread) = self.thread.take() {
            // A watchdog that panicked has already lost its thread; taking its
            // payload here would panic a second time, and during an unwind that
            // aborts.
            let _ = thread.join();
        }
    }
}

/// Waits one `period` of real time and says whether it passed; `false` once the
/// sender is dropped.
fn wait_out_period(idle: &mpsc::Receiver<()>, period: Duration) -> bool {
    matches!(
        idle.recv_timeout(period),
        Err(mpsc::RecvTimeoutError::Timeout)
    )
}

/// The line an outstanding call earns.
///
/// `elapsed` is the period times the number of them that have passed, so the
/// figure is always a threshold the call has crossed rather than a measurement
/// of it, so a reader can tell the reporting interval from any single line.
fn slow_line(label: &str, elapsed: Duration) -> String {
    format!("SLOW [> {:.3}s] {label}", elapsed.as_secs_f64())
}

impl Runner {
    /// The error any binary that did not answer the protocol earns, naming the
    /// likeliest cause.
    ///
    /// This covers a non-zero exit as well as unparseable output: both are "no
    /// record came back", and the manifest stanza is the one cause a message can
    /// do something about. The binary's own diagnostics have already reached the
    /// terminal, since stderr is inherited, so this adds the part they cannot
    /// know.
    fn hint(&self, args: &[String], why: &str) -> String {
        format!(
            "{} ({}) {} did not answer the runner protocol ({why}).\n\
             If this target is a `*_wall.rs`, check that '{}' declares\n\
             \n    [[bench]]\n    name = \"{}\"\n    harness = false\n\n\
             Without it cargo runs the target under libtest, which rejects these arguments.",
            self.target,
            self.binary.display(),
            args.join(" "),
            self.target.package,
            self.target.target
        )
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use super::{PERIOD_MULTIPLE, Runner, SLOW_PERIOD, Watchdog, slow_line, slow_period};
    use crate::cargo::BenchTarget;
    use crate::fingerprint::BuildFingerprint;
    use crate::protocol::{PROTOCOL_VERSION, ProtocolVersion};

    /// A runner over a stand-in binary, built by struct literal.
    ///
    /// [`Runner::open`] asks the binary for its protocol version, which nothing
    /// a test can point at answers, so a test that needs a runner rather than a
    /// protocol builds one directly.
    fn stub(period: Duration) -> Runner {
        let mut fingerprint = BuildFingerprint::local();
        fingerprint.leg = "base".to_owned();
        Runner {
            binary: PathBuf::from("/bin/sh"),
            target: BenchTarget {
                package: "spate-json".to_owned(),
                target: "decode_wall".to_owned(),
            },
            dir: std::env::temp_dir(),
            fingerprint,
            fingerprint_json: "{}".to_owned(),
            simd: vec!["neon".to_owned(), "crc".to_owned()],
            period,
        }
    }

    /// A child built before the host recorded its SIMD features sends a record
    /// with none, and a base leg built from such a commit would otherwise
    /// refuse to compare with a head leg run on the same machine.
    #[test]
    fn the_driver_stamps_its_simd_features_over_a_child_that_sent_none() {
        const OLDER_CHILD: &str = concat!(
            r#"{"schema":1,"#,
            r#""case":{"crate":"spate-bench","target":"selftest_wall","case":"sort_u64_16k"},"#,
            r#""replicate":0,"priming":false,"iters":1,"erratic":false,"seed":1,"#,
            r#""corpus_digest":"0","build_digest":"0","metrics":{},"#,
            r#""build":{"protocol":1,"leg":"base","dirty":false},"#,
            r#""host":{"os":"macos/aarch64","cpu":"Apple M5 Max","cores":16,"label":"local"},"#,
            r#""ts_ms":0}"#,
        );
        let record = serde_json::from_str(OLDER_CHILD).expect("an older child's record loads");

        let stamped = stub(SLOW_PERIOD).stamp(record);

        assert_eq!(stamped.host.simd, ["neon", "crc"]);
    }

    #[test]
    fn the_hint_names_the_package_and_the_manifest_stanza() {
        let mut runner = stub(SLOW_PERIOD);
        runner.binary = PathBuf::from("/t/bench/decode_wall-9f3c1a");
        let message = runner.hint(&["--list-cases".to_owned()], "expected value at line 1");
        assert!(
            message
                .starts_with("spate-json/decode_wall (/t/bench/decode_wall-9f3c1a) --list-cases"),
            "{message}"
        );
        assert!(
            message.contains("check that 'spate-json' declares"),
            "{message}"
        );
        assert!(message.contains("name = \"decode_wall\""), "{message}");
        assert!(message.contains("harness = false"), "{message}");
    }

    /// How long a test waits for a report it has released before failing.
    const DEADLINE: Duration = Duration::from_secs(10);

    /// A wait that passes one period for each `()` a test sends with
    /// [`release`], and returns `false` once the guard drops its sender.
    fn released(idle: &mpsc::Receiver<()>, _: Duration) -> bool {
        idle.recv().is_ok()
    }

    /// Lets one period pass on a watchdog started with [`released`].
    fn release(watchdog: &Watchdog) {
        watchdog
            .done
            .as_ref()
            .expect("a live watchdog holds its sender")
            .send(())
            .expect("the watchdog thread is waiting");
    }

    /// A watchdog on [`released`] whose reports arrive on the returned
    /// receiver.
    fn watched(label: &str) -> (Watchdog, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel();
        let watchdog = Watchdog::start_on(
            Duration::from_millis(20),
            label.to_owned(),
            move |line: &str| {
                let _ = tx.send(line.to_owned());
            },
            released,
        );
        (watchdog, rx)
    }

    /// Each period that passes earns one report, and its figure is the period
    /// times the count so far.
    #[test]
    fn a_call_that_outlives_a_period_is_reported_once_per_period() {
        let (watchdog, rx) = watched("base decode_wall --run decode/small");

        release(&watchdog);
        assert_eq!(
            rx.recv_timeout(DEADLINE).as_deref(),
            Ok("SLOW [> 0.020s] base decode_wall --run decode/small")
        );
        release(&watchdog);
        release(&watchdog);
        assert_eq!(
            rx.recv_timeout(DEADLINE).as_deref(),
            Ok("SLOW [> 0.040s] base decode_wall --run decode/small")
        );
        assert_eq!(
            rx.recv_timeout(DEADLINE).as_deref(),
            Ok("SLOW [> 0.060s] base decode_wall --run decode/small")
        );
        drop(watchdog);

        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }

    /// What makes the watchdog safe to arm on every call: a child that answers
    /// promptly is never mentioned.
    #[test]
    fn a_call_that_returns_before_the_first_period_is_never_reported() {
        let (watchdog, rx) = watched("base decode_wall --list-cases");
        drop(watchdog);

        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }

    /// A `Drop` that joined before dropping the sender would wait for a thread
    /// whose exit condition is that drop, so this hangs rather than fails if the
    /// order is ever reversed.
    #[test]
    fn dropping_the_watchdog_stops_and_joins_its_thread() {
        let marker = Arc::new(());
        let held = Arc::clone(&marker);
        let (tx, rx) = mpsc::channel();
        let watchdog = Watchdog::start_on(
            Duration::from_millis(5),
            "base t --run c".to_owned(),
            move |line: &str| {
                let _ = &held;
                let _ = tx.send(line.to_owned());
            },
            released,
        );
        release(&watchdog);
        assert!(rx.recv_timeout(DEADLINE).is_ok());
        drop(watchdog);

        assert_eq!(Arc::strong_count(&marker), 1);
    }

    /// The production wait reports a call once a real period has passed.
    #[test]
    fn the_real_wait_reports_a_call_that_outlives_its_period() {
        let (tx, rx) = mpsc::channel();
        let watchdog = Watchdog::start(
            Duration::from_millis(1),
            "base t --run c".to_owned(),
            move |line: &str| {
                let _ = tx.send(line.to_owned());
            },
        );

        assert_eq!(
            rx.recv_timeout(DEADLINE).as_deref(),
            Ok("SLOW [> 0.001s] base t --run c")
        );
        drop(watchdog);
    }

    /// The watchdog wraps the call rather than changing it: an answer parses as
    /// it did before, and the guard ends when the call returns, however long its
    /// period.
    #[test]
    fn a_prompt_answer_parses_exactly_as_it_did_unwatched() {
        let runner = stub(Duration::from_secs(3600));
        let answer: ProtocolVersion = runner
            .ask(&[
                "-c".to_owned(),
                format!("echo '{{\"protocol\":{PROTOCOL_VERSION}}}'"),
            ])
            .expect("the stub answers the protocol");

        assert_eq!(answer.protocol, PROTOCOL_VERSION);
    }

    #[test]
    fn a_child_is_started_under_its_target_name() {
        for leg in ["base", "head"] {
            let mut runner = stub(SLOW_PERIOD);
            runner.fingerprint.leg = leg.to_owned();
            let name: String = runner
                .ask(&["-c".to_owned(), r#"printf '"%s"' "$0""#.to_owned()])
                .expect("the stub prints a JSON string");
            assert_eq!(name, "decode_wall", "on the {leg} leg");
        }
    }

    /// A protocol line followed by a failing exit is still a failure.
    #[test]
    fn an_answer_from_a_child_that_then_fails_is_refused() {
        let runner = stub(SLOW_PERIOD);
        let err = runner
            .ask::<ProtocolVersion>(&[
                "-c".to_owned(),
                format!("echo '{{\"protocol\":{PROTOCOL_VERSION}}}'; exit 3"),
            ])
            .expect_err("a failing child's answer is refused");
        assert!(err.contains("exit status: 3"), "{err}");
    }

    #[test]
    fn a_child_that_cannot_start_is_named_by_package_and_target() {
        let mut runner = stub(SLOW_PERIOD);
        runner.binary = PathBuf::from("/nonexistent/decode_wall-0");
        let err = runner
            .ask::<ProtocolVersion>(&[])
            .expect_err("a missing binary cannot run");
        assert!(
            err.starts_with("could not run spate-json/decode_wall (/nonexistent/decode_wall-0): "),
            "{err}"
        );
    }

    #[test]
    fn a_child_that_prints_invalid_utf8_is_named_by_package_and_target() {
        let runner = stub(SLOW_PERIOD);
        let err = runner
            .ask::<ProtocolVersion>(&["-c".to_owned(), r"printf '\377'".to_owned()])
            .expect_err("invalid UTF-8 is refused");
        assert!(
            err.starts_with("spate-json/decode_wall (/bin/sh) printed invalid UTF-8: "),
            "{err}"
        );
    }

    #[test]
    fn the_slow_line_names_the_leg_the_target_and_the_call() {
        let runner = stub(SLOW_PERIOD);
        let label = runner.label(&["--run".to_owned(), "decode/small".to_owned()]);

        assert_eq!(label, "base spate-json/decode_wall --run decode/small");
        assert_eq!(
            slow_line(&label, Duration::from_secs(30)),
            "SLOW [> 30.000s] base spate-json/decode_wall --run decode/small"
        );
    }

    /// The floor, the multiple, and the saturation the multiple could otherwise
    /// overflow through.
    #[test]
    fn the_period_is_the_larger_of_the_floor_and_the_case_budget() {
        assert_eq!(slow_period(50, 50), SLOW_PERIOD);
        assert_eq!(slow_period(1, 0), SLOW_PERIOD);
        assert_eq!(slow_period(5_000, 1_000), Duration::from_secs(120));
        assert_eq!(
            slow_period(u64::MAX, u64::MAX),
            Duration::from_millis(u64::MAX)
        );
        assert_eq!(PERIOD_MULTIPLE, 20);
        assert_eq!(SLOW_PERIOD, Duration::from_secs(30));
    }
}
