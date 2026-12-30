//! What the sinks report to the pipeline controller: the reason each sink
//! last abandoned a batch, each sink's refusal to write, and the failure a
//! sink's check raised.

use crate::error::FatalError;
use crate::pipeline::RunFailure;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// A sink's refusal to write, with its reason. Once set it holds for the run.
pub(crate) type SinkRefusal = Arc<OnceLock<String>>;

/// The register the sink pools, the sink checks and the controller share.
///
/// One instance serves a whole pipeline: pass a clone to every
/// [`SinkPool::spawn`](super::SinkPool::spawn) and to
/// [`SinkRuntime`](crate::pipeline::SinkRuntime). A pipeline that fails behind
/// an abandoned batch names each sink recorded here and its reason.
#[derive(Clone, Debug, Default)]
pub(crate) struct SinkFailures {
    abandoned: Arc<Mutex<Vec<(String, String)>>>,
    refusals: Arc<Mutex<Vec<(String, SinkRefusal)>>>,
    run: RunFailure,
}

impl SinkFailures {
    /// An empty register.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Record `reason` as `sink`'s latest, replacing any earlier one.
    pub(crate) fn record(&self, sink: &str, reason: String) {
        let mut entries = self.abandoned.lock().expect("sink failures lock");
        match entries.iter_mut().find(|(name, _)| name == sink) {
            Some(entry) => entry.1 = reason,
            None => entries.push((sink.to_owned(), reason)),
        }
    }

    /// Each recorded sink and its reason, in the order the sinks first
    /// abandoned a batch, or `None` when none has.
    pub(crate) fn describe(&self) -> Option<String> {
        let entries = self.abandoned.lock().expect("sink failures lock");
        (!entries.is_empty()).then(|| {
            entries
                .iter()
                .map(|(sink, reason)| format!("sink `{sink}` abandoned a batch: {reason}"))
                .collect::<Vec<_>>()
                .join("; ")
        })
    }

    /// `sink`'s refusal, one handle per sink name however often it is asked
    /// for. Its pool reads it before each write attempt.
    pub(crate) fn refusal(&self, sink: &str) -> SinkRefusal {
        let mut refusals = self.refusals.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, refusal)) = refusals.iter().find(|(name, _)| name == sink) {
            return Arc::clone(refusal);
        }
        let refusal = SinkRefusal::default();
        refusals.push((sink.to_owned(), Arc::clone(&refusal)));
        refusal
    }

    /// Fail the run on `sink`'s behalf and stop `sink` writing, for `reason`.
    ///
    /// The run's failure is set before the refusal, so a controller that
    /// sees a batch the refusal abandoned also finds the failure. Only the
    /// run's first failure and the first refusal are kept. The caller logs the
    /// refusal.
    pub(crate) fn refuse(&self, sink: &str, reason: &str) {
        self.run
            .keep(FatalError::new("sink", format!("sink `{sink}`: {reason}")));
        let _ = self.refusal(sink).set(reason.to_owned());
    }

    /// The register of the run's first failure, which a refusal is kept in.
    pub(crate) fn run_failure(&self) -> &RunFailure {
        &self.run
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describe_keeps_the_latest_reason_per_sink() {
        let failures = SinkFailures::new();
        assert_eq!(failures.describe(), None);
        failures.record("a", "first".into());
        failures.record("b", "other".into());
        failures.record("a", "second".into());
        assert_eq!(
            failures.describe().as_deref(),
            Some("sink `a` abandoned a batch: second; sink `b` abandoned a batch: other")
        );
    }

    #[test]
    fn a_refusal_is_one_handle_per_sink() {
        let failures = SinkFailures::new();
        let a = failures.refusal("a");
        assert!(Arc::ptr_eq(&a, &failures.clone().refusal("a")));
        assert!(!Arc::ptr_eq(&a, &failures.refusal("b")));
    }

    #[test]
    fn refusing_keeps_the_first_failure_and_stops_only_that_sink() {
        let failures = SinkFailures::new();
        assert_eq!(failures.run_failure().get(), None);
        failures.refuse("a", "first");
        failures.refuse("b", "second");
        failures.refuse("a", "again");
        assert_eq!(
            failures.run_failure().get(),
            Some(FatalError::new("sink", "sink `a`: first"))
        );
        assert_eq!(
            failures.refusal("a").get().map(String::as_str),
            Some("first")
        );
        assert_eq!(
            failures.refusal("b").get().map(String::as_str),
            Some("second")
        );
        assert_eq!(failures.refusal("c").get(), None);
    }
}
