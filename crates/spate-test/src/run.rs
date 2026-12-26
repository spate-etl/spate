//! Test-wait helpers: bounded pipeline-exit waits, and condition polls for
//! blocking and async tests. Tests use these in place of hand-rolled
//! deadline loops.

use spate_core::clock::{Clock as _, SystemClock};
use spate_core::pipeline::{ExitReport, StartError};
use std::fmt::Debug;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// A pipeline running on its own OS thread, with its exit result delivered
/// over a channel so tests can wait with a bounded [`recv_timeout`].
///
/// [`recv_timeout`]: crossbeam_channel::Receiver::recv_timeout
#[derive(Debug)]
pub struct PipelineRun {
    rx: crossbeam_channel::Receiver<Result<ExitReport, StartError>>,
    join: JoinHandle<()>,
}

impl PipelineRun {
    /// Spawn `run` (typically `move || runtime.run()`) on a new thread; its
    /// result is sent over the channel when it returns.
    pub fn spawn(run: impl FnOnce() -> Result<ExitReport, StartError> + Send + 'static) -> Self {
        let (tx, rx) = crossbeam_channel::bounded(1);
        #[expect(
            clippy::disallowed_methods,
            reason = "the thread ends when `run` returns; `PipelineRun::join` joins it, and dropping a run never blocks"
        )]
        let join = std::thread::spawn(move || {
            // The receiver may already be gone (test dropped early); that's fine.
            let _ = tx.send(run());
        });
        Self { rx, join }
    }

    /// Block until the pipeline exits or `timeout` elapses; `None` on timeout.
    ///
    /// Use this to wait for a pipeline that stops on its own (e.g. a
    /// `Fail`-policy fatal) without a manual shutdown trigger.
    ///
    /// # Errors
    ///
    /// `Some(Err)` holding the [`StartError`] the closure given to
    /// [`spawn`](Self::spawn) returned.
    pub fn wait_exit(&self, timeout: Duration) -> Option<Result<ExitReport, StartError>> {
        self.rx.recv_timeout(timeout).ok()
    }

    /// Block until the pipeline exits and join its thread, returning the run
    /// result. Panics if the thread panicked.
    ///
    /// # Errors
    ///
    /// The [`StartError`] the closure given to [`spawn`](Self::spawn)
    /// returned. When that closure is `runtime.run()`, a run that started and
    /// then failed returns `Ok` with a failed [`ExitReport`].
    pub fn join(self) -> Result<ExitReport, StartError> {
        let report = self.rx.recv().expect("pipeline thread dropped its result");
        self.join.join().expect("pipeline thread panicked");
        report
    }
}

/// How often [`wait_until`] re-checks its predicate. Small enough that the
/// cadence is not itself the latency a test measures, coarse enough not to spin
/// a core.
const POLL_INTERVAL: Duration = Duration::from_millis(5);

/// The bound to pass a wait for a condition a working test always reaches:
/// one minute, far above the time any such condition takes on a loaded
/// machine, so a wait that reaches it means the test hung.
// Under the 120 s kill in this repository's `.config/nextest.toml`, so a hung
// wait fails with its own message, naming the condition.
pub const HANG: Duration = Duration::from_secs(60);

/// Poll `check` until it returns `true`; panics naming `what` if `timeout`
/// passes first.
///
/// `timeout` catches a hang and never decides a result: pass [`HANG`], or a
/// bound as far above the latency a loaded machine shows. A test of how long
/// something takes runs on a test clock or paused tokio time instead. A
/// `timeout` past what [`Instant`] can represent waits as long as `check`
/// takes.
///
/// When the value the check reads would explain a hang, use
/// [`wait_for_value`], whose panic carries the last value read.
///
/// # Panics
///
/// When `timeout` passes before `check` returns `true`, saying the test hung
/// waiting for `what`.
///
/// # Examples
///
/// ```
/// let mut polls = 0;
/// spate_test::wait_until(spate_test::HANG, "the third poll", || {
///     polls += 1;
///     polls == 3
/// });
/// ```
#[track_caller]
pub fn wait_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    if poll_until(timeout, || check().then_some(())).is_none() {
        panic!("{}", hung(timeout, what));
    }
}

/// Poll `read` until `done` holds for the value it returns, and return that
/// value; panics naming `what` and the last value read if `timeout` passes
/// first.
///
/// `timeout` catches a hang and never decides a result, as in
/// [`wait_until`]: pass [`HANG`].
///
/// # Panics
///
/// When `timeout` passes before `done` holds, saying the test hung waiting
/// for `what` and carrying the last value `read` returned, pretty-printed.
///
/// # Examples
///
/// ```
/// let mut polls = 0;
/// let polls = spate_test::wait_for_value(
///     spate_test::HANG,
///     "the third poll",
///     || {
///         polls += 1;
///         polls
///     },
///     |polls| *polls == 3,
/// );
/// assert_eq!(polls, 3);
/// ```
#[track_caller]
pub fn wait_for_value<T: Debug>(
    timeout: Duration,
    what: &str,
    mut read: impl FnMut() -> T,
    mut done: impl FnMut(&T) -> bool,
) -> T {
    let mut last = None;
    let value = poll_until(timeout, || {
        let value = read();
        if done(&value) {
            return Some(value);
        }
        last = Some(value);
        None
    });
    // A closure here would be the panic's location in place of the caller.
    match value {
        Some(value) => value,
        None => hung_with(timeout, what, last),
    }
}

/// Poll the async `check` until it returns `true`, sleeping on tokio time
/// between checks; panics naming `what` if `timeout` passes first.
///
/// The async counterpart of [`wait_until`]. `timeout` catches a hang and
/// never decides a result: pass [`HANG`]. The bound covers each check as
/// well, so a check that never resolves also ends at it. A `timeout` past
/// what tokio's clock can represent waits as long as `check` takes.
///
/// The sleeps and the bound run on tokio time. Under paused time, each sleep
/// moves the clock forward when the runtime has nothing else to do, and the
/// bound passes on that clock. To wait without moving paused time, use
/// [`yield_until`].
///
/// When the value the check reads would explain a hang, use
/// [`wait_for_value_async`].
///
/// # Panics
///
/// When `timeout` passes before `check` returns `true`, saying the test hung
/// waiting for `what`.
///
/// # Examples
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
/// let mut checks = 0;
/// spate_test::wait_until_async(spate_test::HANG, "the third check", async || {
///     checks += 1;
///     checks == 3
/// })
/// .await;
/// # });
/// ```
pub async fn wait_until_async(timeout: Duration, what: &str, mut check: impl AsyncFnMut() -> bool) {
    if poll_until_async(timeout, async || check().await.then_some(()))
        .await
        .is_none()
    {
        panic!("{}", hung(timeout, what));
    }
}

/// Poll the async `read` until `done` holds for the value it returns, and
/// return that value; panics naming `what` and the last value read if
/// `timeout` passes first.
///
/// The async counterpart of [`wait_for_value`], with the bound and the clock
/// of [`wait_until_async`].
///
/// # Panics
///
/// When `timeout` passes before `done` holds, saying the test hung waiting
/// for `what`. The message carries the last value `read` returned,
/// pretty-printed, or says that no read finished.
///
/// # Examples
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
/// let mut reads = 0;
/// let reads = spate_test::wait_for_value_async(
///     spate_test::HANG,
///     "the third read",
///     async || {
///         reads += 1;
///         reads
///     },
///     |reads| *reads == 3,
/// )
/// .await;
/// assert_eq!(reads, 3);
/// # });
/// ```
pub async fn wait_for_value_async<T: Debug>(
    timeout: Duration,
    what: &str,
    mut read: impl AsyncFnMut() -> T,
    mut done: impl FnMut(&T) -> bool,
) -> T {
    let mut last = None;
    let value = poll_until_async(timeout, async || {
        let value = read().await;
        if done(&value) {
            return Some(value);
        }
        last = Some(value);
        None
    })
    .await;
    value.unwrap_or_else(|| hung_with(timeout, what, last))
}

/// Yield to the tokio runtime until `check` returns `true`; panics naming
/// `what` if `timeout` of real time passes first.
///
/// Yielding never moves tokio time, so this waits on tasks of the same
/// runtime without moving a paused clock, as well as on another thread. It
/// spins its thread while it waits. `timeout` catches a hang and never
/// decides a result: pass [`HANG`]. It is checked between checks, as in
/// [`wait_until`], and a `timeout` past what [`Instant`] can represent waits
/// as long as `check` takes.
///
/// When the value the check reads would explain a hang, use
/// [`yield_for_value`].
///
/// # Panics
///
/// When `timeout` passes before `check` returns `true`, saying the test hung
/// waiting for `what`.
///
/// # Examples
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let mut checks = 0;
/// spate_test::yield_until(spate_test::HANG, "the third check", || {
///     checks += 1;
///     checks == 3
/// })
/// .await;
/// # });
/// ```
pub async fn yield_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    if yield_until_some(timeout, || check().then_some(()))
        .await
        .is_none()
    {
        panic!("{}", hung(timeout, what));
    }
}

/// Yield to the tokio runtime until `done` holds for the value `read`
/// returns, and return that value; panics naming `what` and the last value
/// read if `timeout` of real time passes first.
///
/// The value form of [`yield_until`], with its bound and its clock.
///
/// # Panics
///
/// When `timeout` passes before `done` holds, saying the test hung waiting
/// for `what` and carrying the last value `read` returned, pretty-printed.
///
/// # Examples
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let mut reads = 0;
/// let reads = spate_test::yield_for_value(
///     spate_test::HANG,
///     "the third read",
///     || {
///         reads += 1;
///         reads
///     },
///     |reads| *reads == 3,
/// )
/// .await;
/// assert_eq!(reads, 3);
/// # });
/// ```
pub async fn yield_for_value<T: Debug>(
    timeout: Duration,
    what: &str,
    mut read: impl FnMut() -> T,
    mut done: impl FnMut(&T) -> bool,
) -> T {
    let mut last = None;
    let value = yield_until_some(timeout, || {
        let value = read();
        if done(&value) {
            return Some(value);
        }
        last = Some(value);
        None
    })
    .await;
    value.unwrap_or_else(|| hung_with(timeout, what, last))
}

/// The panic message of a wait that reached its bound.
pub(crate) fn hung(timeout: Duration, what: &str) -> String {
    format!("hung after {timeout:?} waiting for: {what}")
}

/// Panics for a value wait that reached `timeout`: it hung waiting for
/// `what`, with the `last` value read, or with none when no read finished.
#[track_caller]
fn hung_with<T: Debug>(timeout: Duration, what: &str, last: Option<T>) -> ! {
    match last {
        Some(last) => panic!("{}\n--- last read ---\n{last:#?}", hung(timeout, what)),
        None => panic!("{}\n--- no read finished ---", hung(timeout, what)),
    }
}

/// Poll `check` until it returns a value, or `None` once `timeout` elapses.
/// `check` runs at least once.
pub(crate) fn poll_until<T>(timeout: Duration, mut check: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = deadline(timeout);
    loop {
        if let Some(value) = check() {
            return Some(value);
        }
        left(deadline)?;
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// Run `check`, sleeping [`POLL_INTERVAL`] of tokio time between runs, until
/// it returns a value, or `None` once `timeout` of tokio time elapses. The
/// bound covers a run that never resolves.
async fn poll_until_async<T>(
    timeout: Duration,
    mut check: impl AsyncFnMut() -> Option<T>,
) -> Option<T> {
    let poll = async {
        loop {
            if let Some(value) = check().await {
                return value;
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    };
    tokio::time::timeout(timeout, poll).await.ok()
}

/// Run `check`, yielding to the tokio runtime between runs, until it returns
/// a value, or `None` once `timeout` of real time elapses. `check` runs at
/// least once.
async fn yield_until_some<T>(timeout: Duration, mut check: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = deadline(timeout);
    loop {
        if let Some(value) = check() {
            return Some(value);
        }
        left(deadline)?;
        tokio::task::yield_now().await;
    }
}

/// The instant `timeout` from now, or `None` for no deadline when it lies past
/// what [`Instant`] can represent.
pub(crate) fn deadline(timeout: Duration) -> Option<Instant> {
    // On the system clock: the bound ends a test that hangs in real time.
    SystemClock.now().checked_add(timeout)
}

/// What is left of `deadline`: `None` once it has passed, and
/// [`Duration::MAX`] when there is none.
pub(crate) fn left(deadline: Option<Instant>) -> Option<Duration> {
    match deadline {
        None => Some(Duration::MAX),
        // On the system clock, as `deadline` is.
        Some(at) => at
            .checked_duration_since(SystemClock.now())
            .filter(|left| !left.is_zero()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::clock::tokio::{
        Clock as _, Stopwatch as IoStopwatch, SystemClock as IoSystemClock,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// A bound past what `Instant` can represent waits for the condition.
    /// Regression for #1844.
    #[test]
    fn wait_until_takes_a_bound_past_the_clock_range() {
        wait_until(Duration::MAX, "a condition that holds", || true);
    }

    /// A bound past the clock's range is no deadline, and has no end; a
    /// deadline that has passed has nothing left.
    #[test]
    fn no_deadline_never_ends_and_a_passed_one_has_nothing_left() {
        assert_eq!(deadline(Duration::MAX), None);
        assert_eq!(left(None), Some(Duration::MAX));
        assert_eq!(left(deadline(Duration::ZERO)), None);
        assert!(left(deadline(HANG)).is_some_and(|left| left <= HANG));
    }

    /// A condition that already holds passes on a zero bound.
    #[test]
    fn a_condition_that_holds_passes_on_a_zero_bound() {
        wait_until(Duration::ZERO, "a condition that holds", || true);
    }

    /// A wait that reaches its bound says the test hung, naming the condition.
    #[test]
    #[should_panic(expected = "hung after 0ns waiting for: the flag")]
    fn a_wait_that_reaches_its_bound_says_the_test_hung() {
        wait_until(Duration::ZERO, "the flag", || false);
    }

    /// A value wait returns the first value `done` holds for.
    #[test]
    fn wait_for_value_returns_the_value_done_holds_for() {
        let mut reads = 0;
        let value = wait_for_value(
            HANG,
            "the third read",
            || {
                reads += 1;
                reads
            },
            |reads| *reads == 3,
        );
        assert_eq!(value, 3);
    }

    /// A value that already holds passes on a zero bound.
    #[test]
    fn a_value_that_holds_passes_on_a_zero_bound() {
        let value = wait_for_value(Duration::ZERO, "a value that holds", || 7, |v| *v == 7);
        assert_eq!(value, 7);
    }

    /// A value wait that reaches its bound says the test hung, naming the
    /// condition and the last value read.
    #[test]
    fn a_value_wait_that_reaches_its_bound_carries_the_last_read() {
        let panic = std::panic::catch_unwind(|| {
            wait_for_value(Duration::ZERO, "the offsets", || vec![4, 9], |_| false)
        })
        .expect_err("the wait reaches its bound");
        let message = panic.downcast_ref::<String>().expect("a formatted panic");
        assert_eq!(
            message,
            "hung after 0ns waiting for: the offsets\n--- last read ---\n[\n    4,\n    9,\n]"
        );
    }

    /// The panic carries the final read, however many reads the bound
    /// allowed: each read returns its own count, so the message must end
    /// with the count after the wait.
    #[test]
    fn a_value_wait_that_reaches_its_bound_carries_the_final_read() {
        let mut reads = 0_u32;
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            wait_for_value(
                Duration::from_millis(20),
                "a count",
                || {
                    reads += 1;
                    reads
                },
                |_| false,
            )
        }))
        .expect_err("the wait reaches its bound");
        let message = panic.downcast_ref::<String>().expect("a formatted panic");
        assert_eq!(
            message,
            &format!("hung after 20ms waiting for: a count\n--- last read ---\n{reads}")
        );
    }

    /// A current-thread runtime with tokio time paused.
    fn paused() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("a runtime")
    }

    /// An async wait sleeps on tokio time between checks, so paused time
    /// moves by a poll interval for each check that does not hold.
    #[tokio::test(start_paused = true)]
    async fn an_async_wait_sleeps_on_tokio_time_between_checks() {
        let start = IoStopwatch::start(&IoSystemClock);
        let mut checks = 0;
        wait_until_async(HANG, "the third check", async || {
            checks += 1;
            checks == 3
        })
        .await;
        assert!(
            start.elapsed(&IoSystemClock) >= 2 * POLL_INTERVAL,
            "{:?}",
            start.elapsed(&IoSystemClock)
        );
    }

    /// An async wait that reaches its bound says the test hung, naming the
    /// condition.
    #[tokio::test(start_paused = true)]
    #[should_panic(expected = "hung after 0ns waiting for: the flag")]
    async fn an_async_wait_that_reaches_its_bound_says_the_test_hung() {
        wait_until_async(Duration::ZERO, "the flag", async || false).await;
    }

    /// A condition that already holds passes an async wait on a zero bound.
    #[tokio::test(start_paused = true)]
    async fn a_condition_that_holds_passes_an_async_wait_on_a_zero_bound() {
        wait_until_async(Duration::ZERO, "a condition that holds", async || true).await;
    }

    /// The bound of an async wait covers a check that never resolves.
    #[tokio::test(start_paused = true)]
    #[should_panic(expected = "hung after 1s waiting for: a check that never ends")]
    async fn an_async_wait_ends_a_check_that_never_resolves() {
        wait_until_async(
            Duration::from_secs(1),
            "a check that never ends",
            async || std::future::pending::<bool>().await,
        )
        .await;
    }

    /// An async wait with a bound past the clock's range waits across its
    /// sleeps for the condition.
    #[tokio::test(start_paused = true)]
    async fn an_async_wait_takes_a_bound_past_the_clock_range() {
        let mut checks = 0;
        wait_until_async(Duration::MAX, "the third check", async || {
            checks += 1;
            checks == 3
        })
        .await;
    }

    /// The async value wait's panic carries the final read, however many
    /// reads the bound allowed.
    #[test]
    fn an_async_value_wait_that_reaches_its_bound_carries_the_final_read() {
        let mut reads = 0_u32;
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            paused().block_on(wait_for_value_async(
                Duration::from_millis(20),
                "a count",
                async || {
                    reads += 1;
                    reads
                },
                |_| false,
            ))
        }))
        .expect_err("the wait reaches its bound");
        let message = panic.downcast_ref::<String>().expect("a formatted panic");
        assert!(reads > 1, "the bound allowed {reads} reads");
        assert_eq!(
            message,
            &format!("hung after 20ms waiting for: a count\n--- last read ---\n{reads}")
        );
    }

    /// An async value wait whose first read never resolves says that no read
    /// finished.
    #[test]
    fn an_async_value_wait_with_no_finished_read_says_so() {
        let panic = std::panic::catch_unwind(|| {
            paused().block_on(wait_for_value_async(
                Duration::from_secs(1),
                "a read",
                async || std::future::pending::<u32>().await,
                |_| true,
            ))
        })
        .expect_err("the wait reaches its bound");
        let message = panic.downcast_ref::<String>().expect("a formatted panic");
        assert_eq!(
            message,
            "hung after 1s waiting for: a read\n--- no read finished ---"
        );
    }

    /// A yield wait sees what another task does and moves no paused time.
    #[tokio::test(start_paused = true)]
    async fn a_yield_wait_moves_no_paused_time() {
        let set = Arc::new(AtomicBool::new(false));
        let setter = Arc::clone(&set);
        let _task = spate_core::task::spawn("set-after-yields", async move {
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
            setter.store(true, Ordering::SeqCst);
        });
        let start = IoSystemClock.now();
        yield_until(HANG, "the flag", || set.load(Ordering::SeqCst)).await;
        assert_eq!(IoSystemClock.now(), start);
    }

    /// A condition that already holds passes a yield wait on a zero bound.
    #[tokio::test]
    async fn a_condition_that_holds_passes_a_yield_wait_on_a_zero_bound() {
        yield_until(Duration::ZERO, "a condition that holds", || true).await;
    }

    /// A yield wait that reaches its bound says the test hung, naming the
    /// condition.
    #[tokio::test]
    #[should_panic(expected = "hung after 0ns waiting for: the flag")]
    async fn a_yield_wait_that_reaches_its_bound_says_the_test_hung() {
        yield_until(Duration::ZERO, "the flag", || false).await;
    }

    /// A yield wait with a bound past the clock's range waits for the
    /// condition.
    #[tokio::test]
    async fn a_yield_wait_takes_a_bound_past_the_clock_range() {
        let mut checks = 0;
        yield_until(Duration::MAX, "the third check", || {
            checks += 1;
            checks == 3
        })
        .await;
    }

    /// The yield value wait's panic carries the final read, however many
    /// reads the bound allowed.
    #[test]
    fn a_yield_value_wait_that_reaches_its_bound_carries_the_final_read() {
        let mut reads = 0_u32;
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            paused().block_on(yield_for_value(
                Duration::from_millis(20),
                "a count",
                || {
                    reads += 1;
                    reads
                },
                |_| false,
            ))
        }))
        .expect_err("the wait reaches its bound");
        let message = panic.downcast_ref::<String>().expect("a formatted panic");
        assert_eq!(
            message,
            &format!("hung after 20ms waiting for: a count\n--- last read ---\n{reads}")
        );
    }
}
