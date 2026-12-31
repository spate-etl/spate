//! A ready-to-run sink, decomposed: what a connector's config factory
//! hands the pipeline builder.
//!
//! Connector crates implement [`SinkBundle`] on their config-built sink
//! type (e.g. a ClickHouse sink, a capturing test sink); hand-rolled sinks
//! construct [`SinkParts`] directly; it implements the trait itself, so
//! `Pipeline::sink` accepts either. The only bound is [`ShardWriter`]:
//! connector-specific types appear solely as the implementor's associated
//! types, keeping 0.x dependencies out of this crate's public bounds
//! (INV-6; ADR-0011).

use super::{FrameCodecFactory, ShardWriter, SinkCheckFn, SinkPoolConfig, SinkProbeFn};

/// A sink ready for assembly: the writer, the shard/replica topology, pool
/// tuning, and optional metadata (metric labels, readiness probe, check).
///
/// Consumed once by the pipeline builder, which turns it into shard
/// queues, per-shard metrics, and one worker per shard.
pub trait SinkBundle {
    /// The connector's [`ShardWriter`] implementation.
    type Writer: ShardWriter;

    /// Decompose into the parts the builder wires up. Consuming: the
    /// endpoints move into the sink pool.
    fn into_parts(self) -> SinkParts<Self::Writer>;
}

/// The decomposed sink. Construct with [`SinkParts::new`] and refine with
/// the `with_*` methods (the struct is `#[non_exhaustive]`; fields may be
/// added without breaking implementors).
///
/// `shard_endpoints` is indexed `[shard][replica]` and must be non-empty
/// with every shard holding at least one replica. The builder rejects
/// ragged or empty topologies before anything spawns. `pool` is the base
/// the sink section's pool blocks overlay, and the builder rejects a
/// resolved pool that fails [`SinkPoolConfig::validate`].
#[non_exhaustive]
pub struct SinkParts<W: ShardWriter> {
    /// The connector's writer, shared by every shard worker.
    pub writer: W,
    /// Per-shard replica endpoints, `[shard][replica]`.
    pub shard_endpoints: Vec<Vec<W::Endpoint>>,
    /// The connector's base pool tuning (batching, inflight, retry,
    /// breaker). A YAML pool block beside the backend key overlays it field
    /// by field, and one set with
    /// [`SinkOptions`](crate::pipeline::SinkOptions) replaces it.
    pub pool: SinkPoolConfig,
    /// The key this sink registers under (e.g. `"clickhouse"`): the
    /// `component_type` label on its series and the namespace of its
    /// custom-metrics `Meter`.
    pub component_type: String,
    /// Per-replica display labels, same shape as `shard_endpoints`. A label
    /// names its replica in the shard and probe metrics, and in the warnings
    /// for a failed write and a failed probe, so it never carries a
    /// credential. Defaults to `"{component_type}-{shard}-{replica}"`.
    pub replica_labels: Vec<Vec<String>>,
    /// Optional readiness probe, which the runtime calls once per round with a
    /// [`ProbeRound`](super::ProbeRound) and ends at
    /// [`CHECK_TIMEOUT`](super::CHECK_TIMEOUT). It answers for a shard that
    /// no write has reached for 30 seconds. With none, each shard reads its
    /// breakers while it writes and reads ready while idle. Probes should use
    /// their own client set. Sharing the writer's connections would report the insert
    /// path healthy because probing keeps it warm.
    pub probe: Option<SinkProbeFn>,
    /// Optional check that the sink can still write correctly without a restart.
    /// See [`SinkCheckFn`] for what each answer does.
    pub check: Option<SinkCheckFn>,
    /// Optional [`FrameCodec`](crate::sink::FrameCodec), run on each chunk
    /// when it seals. The builder attaches it to the sink's queues.
    pub frame_codec: Option<FrameCodecFactory>,
}

impl<W: ShardWriter> SinkParts<W> {
    /// Minimal parts: replica labels default to
    /// `"{component_type}-{shard}-{replica}"`, no probe and no check.
    pub fn new(
        component_type: impl Into<String>,
        writer: W,
        shard_endpoints: Vec<Vec<W::Endpoint>>,
        pool: SinkPoolConfig,
    ) -> Self {
        SinkParts {
            writer,
            shard_endpoints,
            pool,
            component_type: component_type.into(),
            replica_labels: Vec::new(),
            probe: None,
            check: None,
            frame_codec: None,
        }
    }

    /// Set per-replica display labels (same `[shard][replica]` shape as
    /// the endpoints). See [`SinkParts::replica_labels`].
    #[must_use]
    pub fn with_replica_labels(mut self, labels: Vec<Vec<String>>) -> Self {
        self.replica_labels = labels;
        self
    }

    /// Attach a readiness probe. See [`SinkParts::probe`].
    #[must_use]
    pub fn with_probe(mut self, probe: SinkProbeFn) -> Self {
        self.probe = Some(probe);
        self
    }

    /// Attach a check that the sink can still write correctly without a
    /// restart. See [`SinkParts::check`].
    #[must_use]
    pub fn with_check(mut self, check: SinkCheckFn) -> Self {
        self.check = Some(check);
        self
    }

    /// Attach a frame codec, run on each chunk when it seals.
    #[must_use]
    pub fn with_frame_codec(mut self, codec: FrameCodecFactory) -> Self {
        self.frame_codec = Some(codec);
        self
    }

    /// The replica labels to use: the configured ones, or the
    /// `"{component_type}-{shard}-{replica}"` defaults.
    pub(crate) fn effective_replica_labels(&self) -> Vec<Vec<String>> {
        if self.replica_labels.is_empty() {
            default_replica_labels(&self.component_type, &self.shard_endpoints)
        } else {
            self.replica_labels.clone()
        }
    }
}

/// A label for each replica of `endpoints`, `[shard][replica]`, as
/// `"{component_type}-{shard}-{replica}"`. These are the replica labels of a
/// [`SinkParts`] that sets none. A sink that also builds a probe with
/// [`endpoint_probe`](super::endpoint_probe) passes them to both.
#[must_use]
pub fn default_replica_labels<E>(component_type: &str, endpoints: &[Vec<E>]) -> Vec<Vec<String>> {
    endpoints
        .iter()
        .enumerate()
        .map(|(shard, replicas)| {
            (0..replicas.len())
                .map(|replica| format!("{component_type}-{shard}-{replica}"))
                .collect()
        })
        .collect()
}

/// Why `labels`, named `what`, cannot label `endpoints`: its
/// `[shard][replica]` shape differs. `None` when the shapes match.
pub(crate) fn label_shape_mismatch<E>(
    what: &str,
    labels: &[Vec<String>],
    endpoints: &[Vec<E>],
) -> Option<String> {
    let label_shape: Vec<usize> = labels.iter().map(Vec::len).collect();
    let endpoint_shape: Vec<usize> = endpoints.iter().map(Vec::len).collect();
    (label_shape != endpoint_shape).then(|| {
        format!(
            "{what} shape {label_shape:?} does not match the endpoint topology {endpoint_shape:?}"
        )
    })
}

impl<W: ShardWriter> std::fmt::Debug for SinkParts<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkParts")
            .field("component_type", &self.component_type)
            .field(
                "shards",
                &self
                    .shard_endpoints
                    .iter()
                    .map(Vec::len)
                    .collect::<Vec<_>>(),
            )
            .field("pool", &self.pool)
            .field("probe", &self.probe.is_some())
            .field("check", &self.check.is_some())
            .field("frame_codec", &self.frame_codec.is_some())
            .finish_non_exhaustive()
    }
}

impl<W: ShardWriter> SinkBundle for SinkParts<W> {
    type Writer = W;

    fn into_parts(self) -> SinkParts<W> {
        self
    }
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::NullWriter;

    /// A sink that sets no labels gets the ones `default_replica_labels`
    /// builds for its topology.
    #[test]
    fn default_replica_labels_follow_topology_shape() {
        let parts = SinkParts::new(
            "stdout",
            NullWriter,
            vec![vec![(), ()], vec![()]],
            SinkPoolConfig::default(),
        );
        let expected = vec![
            vec!["stdout-0-0".to_string(), "stdout-0-1".to_string()],
            vec!["stdout-1-0".to_string()],
        ];
        assert_eq!(
            default_replica_labels("stdout", &parts.shard_endpoints),
            expected
        );
        assert_eq!(parts.effective_replica_labels(), expected);
    }

    #[test]
    fn explicit_replica_labels_win() {
        let parts = SinkParts::new(
            "null",
            NullWriter,
            vec![vec![()]],
            SinkPoolConfig::default(),
        )
        .with_replica_labels(vec![vec!["primary".to_string()]]);
        assert_eq!(
            parts.effective_replica_labels(),
            vec![vec!["primary".to_string()]]
        );
    }

    #[test]
    fn sink_parts_round_trips_through_the_trait() {
        let parts = SinkParts::new(
            "capture",
            NullWriter,
            vec![vec![()]],
            SinkPoolConfig::default(),
        );
        let parts = SinkBundle::into_parts(parts);
        assert_eq!(parts.component_type, "capture");
        assert_eq!(parts.shard_endpoints.len(), 1);
    }

    /// `Debug` says which optional hooks a sink carries.
    #[test]
    fn debug_names_the_hooks_a_sink_carries() {
        let check: SinkCheckFn = Box::new(|| Box::pin(async { Ok(()) }));
        let parts = SinkParts::new(
            "null",
            NullWriter,
            vec![vec![()]],
            SinkPoolConfig::default(),
        )
        .with_check(check);
        let shown = format!("{parts:?}");
        assert!(shown.contains("probe: false, check: true"), "{shown}");
    }
}
