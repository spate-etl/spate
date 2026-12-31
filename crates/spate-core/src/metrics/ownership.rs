//! Series ownership: one live owner per gauge series, process-wide.
//!
//! A handle struct addresses its series by label tuple, but the state that
//! decides what to publish (a cached health bool, a backoff map, a partition
//! set) is held per instance. Two instances resolving the same series both
//! write to it, and because the gauge writers here are edge-triggered, the
//! loser's stale reading is never republished. Counters sum under that
//! collision; gauge readings become wrong.
//!
//! Gauge series are therefore claimed. The first handle set to resolve a given
//! `(root, pipeline, component, component_type, …)` key owns it and publishes
//! normally; a later one becomes a **shadow** whose counters and histograms
//! still record (they aggregate correctly) while its gauge writes are dropped
//! (see [`OwnedGauge`](super::labels::OwnedGauge)). Ownership is checked once,
//! at construction, and no check runs on the write path.
//!
//! A connector crate claims one gauge at a time through
//! [`Meter::try_claim_gauge`](super::Meter::try_claim_gauge), keyed by the
//! gauge's own series (see [`gauge_key`]).
//!
//! The registry is process-global and cannot see recorder scope. Two handle
//! sets built under separate [`metrics::with_local_recorder`] recorders still
//! collide here, so test helpers must carry per-test labels rather than
//! relying on recorder isolation for independence.

use super::MetricsError;
use super::labels::ComponentLabels;
use crate::hash::FastSet;
use metrics::SharedString;
use std::cell::RefCell;
use std::sync::{LazyLock, Mutex, PoisonError};

/// Series keys with a live owner. Touched at build time only.
static CLAIMS: LazyLock<Mutex<FastSet<String>>> = LazyLock::new(|| Mutex::new(FastSet::default()));

/// Ownership of one handle set's gauge series, or of one claimed gauge's,
/// held for as long as the owning struct lives.
///
/// Dropping the claim frees the key, so a pipeline rebuilt **sequentially** in
/// one process re-claims cleanly, but only once the previous owner is gone.
/// `SinkShardMetrics` in particular sits behind `Arc`s held by the shard's
/// `BreakerSet` and its in-flight write tasks, so the claim frees when the
/// *last* clone drops, after the drain rather than when `SinkPool` is handed
/// off. Overlapping lifetimes collide, and a shadow is never promoted, so an
/// overlapping rebuild leaves the new instance gauge-silent for its whole
/// life. Drop, then build.
#[derive(Debug)]
pub(crate) struct SeriesClaim {
    key: String,
}

impl SeriesClaim {
    /// Claim `key`, or fail because another live owner holds it. The
    /// fallible path, for the pipeline builder, the runtime and any caller
    /// that can still refuse to start on a wiring mistake.
    pub(crate) fn try_claim(key: String) -> Result<Self, MetricsError> {
        if Self::insert(&key) {
            Ok(SeriesClaim { key })
        } else {
            Err(MetricsError::DuplicateSeries(key))
        }
    }

    /// Claim `key`, or log and return `None` so the caller becomes a shadow.
    /// The infallible path, for direct construction (hand assembly, tests),
    /// where a label collision must not take down a process whose data path is
    /// fine, and for a caller that cannot return an error, such as a
    /// connector's `attach_metrics` hook, which [`refusing_shadows`] turns
    /// into a refused build or start.
    pub(crate) fn claim_or_shadow(key: String) -> Option<Self> {
        if Self::insert(&key) {
            return Some(SeriesClaim { key });
        }
        tracing::error!(
            series = %key,
            "another live owner already holds this metric series. A gauge claimed \
             in a pipeline's source, feed or sink hook refuses the build or start. \
             Elsewhere this instance publishes no gauge writes, so the owner's \
             readings stay truthful, and any counters it has still sum. The usual \
             cause is two pipelines or two components sharing a name in one \
             process, or two Meter namespaces that spell one gauge name."
        );
        None
    }

    fn insert(key: &str) -> bool {
        Self::registry().insert(key.to_owned())
    }

    /// Poison-tolerant because `Drop` runs during unwinding, where a panicking
    /// `expect` would abort the process. The critical section only inserts and
    /// removes, so a poisoned set is not a corrupt one.
    fn registry() -> std::sync::MutexGuard<'static, FastSet<String>> {
        CLAIMS.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for SeriesClaim {
    fn drop(&mut self) {
        Self::registry().remove(&self.key);
    }
}

thread_local! {
    /// The open [`refusing_shadows`] scope on this thread: `None` when no
    /// scope is open, else the first key a claimed gauge shadowed inside it.
    static SHADOWED: RefCell<Option<Option<String>>> = const { RefCell::new(None) };
}

/// Run `f`, then fail with the first series a
/// [`Meter::claim_gauge_or_shadow`](super::Meter::claim_gauge_or_shadow) call
/// inside it shadowed.
///
/// A hook such as `attach_metrics` returns `()`, so a connector claims there
/// through the shadowing path. The builder wraps the sink's hook in this
/// scope and the runtime wraps the source's and the feed's, so a collision
/// there stops the build or the start as a collision between the framework's
/// own handle sets does.
pub(crate) fn refusing_shadows<R>(f: impl FnOnce() -> R) -> Result<R, MetricsError> {
    /// Restores the enclosing scope, on unwinding too.
    struct Restore(Option<Option<String>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            SHADOWED.with(|s| *s.borrow_mut() = self.0.take());
        }
    }
    let outer = Restore(SHADOWED.with(|s| s.borrow_mut().replace(None)));
    let out = f();
    let shadowed = SHADOWED.with(|s| s.borrow_mut().take().flatten());
    drop(outer);
    match shadowed {
        Some(key) => Err(MetricsError::DuplicateSeries(key)),
        None => Ok(out),
    }
}

/// Record that a claimed gauge shadowed `key`, for the open
/// [`refusing_shadows`] scope. Does nothing outside one.
pub(crate) fn note_shadowed(key: &str) {
    SHADOWED.with(|s| {
        if let Some(first @ None) = s.borrow_mut().as_mut() {
            *first = Some(key.to_owned());
        }
    });
}

/// The claim key: a root, the three standard labels, and whatever extra pins
/// the instance down (`shard=3`, a queue name), or `""` when the labels alone
/// identify it.
///
/// A handle set passes its stage root, a
/// [`RESERVED_ROOTS`](super::names::RESERVED_ROOTS) segment, so two different
/// stages on identical labels do not collide. A claimed gauge passes its
/// qualified name (see [`gauge_key`]). No reserved root contains `_` and every
/// gauge name does, so the two kinds of key never meet.
pub(crate) fn series_key(root: &str, labels: &ComponentLabels, extra: &str) -> String {
    format!(
        "spate_{root}_|{}|{}|{}|{extra}",
        labels.pipeline, labels.component, labels.component_type
    )
}

/// The claim key for one gauge series: its qualified name, the three standard
/// labels and its `extra` labels sorted by key.
///
/// The `metrics` facade treats labels in any order as one series, so the key
/// sorts them, and its `Debug` form quotes each value so no value can spell
/// another label. Two namespaces that spell one name (`a` with `b_c`, `a_b`
/// with `c`) share one key.
pub(crate) fn gauge_key(
    qualified: &str,
    labels: &ComponentLabels,
    extra: &[(&'static str, SharedString)],
) -> String {
    let mut sorted: Vec<(&str, &str)> = extra.iter().map(|(k, v)| (*k, v.as_ref())).collect();
    sorted.sort_unstable_by_key(|(k, _)| *k);
    let root = qualified
        .strip_prefix(super::names::PREFIX)
        .unwrap_or(qualified);
    series_key(root, labels, &format!("{sorted:?}"))
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::*;

    fn labels(component: &str) -> ComponentLabels {
        ComponentLabels::new("orders", component.to_owned(), "kafka")
    }

    #[test]
    fn the_first_claim_wins_and_the_second_shadows() {
        let key = series_key("sink", &labels("first-wins"), "shard=0");
        let owner = SeriesClaim::try_claim(key.clone()).expect("free series");
        assert!(
            SeriesClaim::claim_or_shadow(key.clone()).is_none(),
            "a second claim on a live series must shadow"
        );
        assert!(matches!(
            SeriesClaim::try_claim(key.clone()),
            Err(MetricsError::DuplicateSeries(_))
        ));
        drop(owner);
    }

    /// A sequential rebuild, the supported way to replace a pipeline in one
    /// process, must re-claim and publish rather than inherit the shadow.
    #[test]
    fn dropping_the_owner_frees_the_key() {
        let key = series_key("sink", &labels("drop-frees"), "shard=0");
        drop(SeriesClaim::try_claim(key.clone()).expect("free series"));
        let second = SeriesClaim::try_claim(key.clone()).expect("freed by the drop");
        drop(second);
    }

    #[test]
    fn keys_separate_stages_shards_and_components() {
        let a = series_key("sink", &labels("keys"), "shard=0");
        for other in [
            series_key("source", &labels("keys"), "shard=0"),
            series_key("sink", &labels("keys"), "shard=1"),
            series_key("sink", &labels("keys-other"), "shard=0"),
        ] {
            assert_ne!(a, other);
        }
    }
}
