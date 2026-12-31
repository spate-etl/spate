//! The run's first failure, shared by everything that can fail a run.

use crate::clock::{Clock, SystemClock};
use crate::error::FatalError;
use crate::telemetry::{Decision, RateLimit};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

/// Keeps the first failure of a run and logs each one when it is recorded.
///
/// The controller, the pipeline threads, the sinks' checks and `run` share one
/// register through clones. `run` can then report a failure that the
/// controller took before a source call held it.
#[derive(Clone, Debug)]
pub(crate) struct RunFailure(Arc<Register>);

#[derive(Debug)]
struct Register {
    first: OnceLock<FatalError>,
    /// Limits what the pipeline threads log after the first failure. A chain
    /// that fails in a flush can fail again on each pass until the drain.
    repeats: RateLimit,
}

impl Default for RunFailure {
    fn default() -> Self {
        RunFailure(Arc::new(Register {
            first: OnceLock::new(),
            repeats: RateLimit::hot_path(),
        }))
    }
}

impl RunFailure {
    /// Fail the run with `error`, unless it has failed already, and log it.
    #[cold]
    pub(crate) fn record(&self, error: FatalError) {
        self.record_from(None, error, 0);
    }

    /// [`record`](Self::record) for a failure of the pipeline thread `thread`.
    /// After the first failure the lines are rate-limited.
    #[cold]
    pub(crate) fn record_on_thread(&self, thread: usize, error: FatalError) {
        self.record_on_thread_at(thread, error, SystemClock.now());
    }

    fn record_on_thread_at(&self, thread: usize, error: FatalError, now: Instant) {
        let mut suppressed = 0;
        if self.is_set() {
            match self.0.repeats.check_at(now) {
                Decision::Allow { suppressed_before } => suppressed = suppressed_before,
                Decision::Suppress => return,
            }
        }
        self.record_from(Some(thread), error, suppressed);
    }

    fn record_from(&self, thread: Option<usize>, error: FatalError, suppressed: u64) {
        let suppressed = (suppressed > 0).then_some(suppressed);
        // Kept before it is logged, so whoever reads the line finds the failure.
        if self.keep(error.clone()) {
            tracing::error!(
                thread,
                component = %error.component,
                reason = %error.reason,
                "the run failed"
            );
        } else {
            tracing::error!(
                thread,
                suppressed,
                component = %error.component,
                reason = %error.reason,
                "another failure after the run failed"
            );
        }
    }

    /// Fail the run with `error`, unless it has failed already, for a caller
    /// that logs the failure itself. Returns whether `error` is the first.
    pub(crate) fn keep(&self, error: FatalError) -> bool {
        self.0.first.set(error).is_ok()
    }

    /// The run's first failure, which is `error` when nothing failed before.
    /// The caller logs `error` itself.
    pub(crate) fn first_or(&self, error: FatalError) -> FatalError {
        self.0.first.get_or_init(|| error).clone()
    }

    /// The run's first failure, if it has failed.
    pub(crate) fn get(&self) -> Option<FatalError> {
        self.0.first.get().cloned()
    }

    /// Whether the run has failed.
    pub(crate) fn is_set(&self) -> bool {
        self.0.first.get().is_some()
    }
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::*;
    use spate_test::capture_logs;
    use std::time::Duration;

    fn failure(reason: &str) -> FatalError {
        FatalError::new("source", reason)
    }

    /// The register keeps the first failure whichever method each one came
    /// through, and hands it to every clone.
    #[test]
    fn the_first_failure_is_kept() {
        let run = RunFailure::default();
        let shared = run.clone();
        assert!(!run.is_set());
        assert_eq!(run.get(), None);
        run.record(failure("first"));
        run.record(failure("second"));
        run.record_on_thread(0, failure("third"));
        assert!(!run.keep(failure("fourth")));
        assert_eq!(run.first_or(failure("fifth")), failure("first"));
        assert!(shared.is_set());
        assert_eq!(shared.get(), Some(failure("first")));
    }

    /// With no failure before it, the one a caller brings is kept and returned.
    #[test]
    fn first_or_keeps_its_own_failure_when_none_came_before() {
        let run = RunFailure::default();
        assert_eq!(run.first_or(failure("held")), failure("held"));
        assert_eq!(run.get(), Some(failure("held")));
        assert!(RunFailure::default().keep(failure("kept")));
    }

    /// Each recorded failure is one `ERROR` line with its component and
    /// reason. A kept one has no line, because its caller logs it.
    #[test]
    fn a_recorded_failure_is_logged_and_a_kept_one_is_not() {
        let run = RunFailure::default();
        let lines = capture_logs(tracing::Level::INFO, || {
            run.record(failure("first"));
            assert!(!run.keep(failure("kept")));
            run.record(failure("second"));
        });
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].trim_start().starts_with("ERROR"), "{lines:?}");
        assert!(lines[0].ends_with("the run failed component=source reason=first"));
        assert!(lines[1].trim_start().starts_with("ERROR"), "{lines:?}");
        assert!(
            lines[1]
                .ends_with("another failure after the run failed component=source reason=second")
        );
    }

    /// A thread that fails on every pass logs its first failure and five more
    /// in ten seconds, then the count it left out. The controller's failures
    /// are logged meanwhile.
    #[test]
    fn only_repeats_from_the_threads_are_limited() {
        let run = RunFailure::default();
        let start = SystemClock.now();
        let lines = capture_logs(tracing::Level::INFO, || {
            for _ in 0..10 {
                run.record_on_thread_at(3, failure("flush"), start);
            }
            run.record(failure("commit"));
            run.record_on_thread_at(3, failure("flush"), start + Duration::from_secs(10));
        });
        assert_eq!(lines.len(), 8, "{lines:?}");
        assert!(lines[0].contains("the run failed thread=3"), "{lines:?}");
        assert!(
            lines[1].contains("run failed thread=3 component"),
            "{lines:?}"
        );
        assert!(lines[6].contains("reason=commit"), "{lines:?}");
        assert!(lines[7].contains("thread=3 suppressed=4 "), "{lines:?}");
    }
}
