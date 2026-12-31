//! Bounded per-shard chunk queues: the pipeline→sink handoff.
//!
//! Senders live on pipeline threads and only ever `try_send`, so a poll loop
//! never blocks; receivers live in shard worker tasks on the I/O runtime.

use super::{EncodedChunk, FrameCodec, FrameCodecFactory};
use crate::metrics::{ComponentLabels, MetricsError, QueueMetrics};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A rejected chunk, handed back so the terminal stage can park it and
/// report `Blocked` upstream.
#[derive(Debug, thiserror::Error)]
#[error("the shard queue is full or closed; the chunk is handed back")]
#[non_exhaustive]
pub struct ChunkSendError(pub EncodedChunk);

/// Sending side of every shard queue, shared by pipeline threads.
#[derive(Clone, Debug)]
pub struct ShardQueues {
    senders: Vec<mpsc::Sender<EncodedChunk>>,
    capacity: usize,
    /// Per-shard `spate_queue_*` handles, shared across every producer clone of
    /// this queue. `None` until `attach_metrics` runs (and in bare transport
    /// tests), so the no-metrics path stays untouched.
    metrics: Option<Arc<Vec<QueueMetrics>>>,
    /// The sink's frame codec, if it has one. Each terminal stage built on
    /// these queues makes its own instance.
    codec: Option<FrameCodecFactory>,
}

impl ShardQueues {
    /// Attach the sink's [`FrameCodec`]: every terminal stage built on these
    /// queues, or on a clone made afterwards, codes each chunk it seals with
    /// its own instance from `codec`. Call it before handing the queues to
    /// chains. The builder does this from
    /// [`SinkParts::frame_codec`](crate::sink::SinkParts::frame_codec).
    #[must_use]
    pub fn with_frame_codec(mut self, codec: FrameCodecFactory) -> Self {
        self.codec = Some(codec);
        self
    }

    /// A fresh codec instance for one terminal stage, if the sink has a
    /// codec.
    pub(crate) fn new_frame_codec(&self) -> Option<Box<dyn FrameCodec>> {
        self.codec.as_ref().map(FrameCodecFactory::make)
    }

    /// Number of shards.
    #[must_use]
    pub fn num_shards(&self) -> usize {
        self.senders.len()
    }

    /// Configured per-shard capacity (in chunks).
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Non-blocking send to `shard`. On `Err` the chunk comes back and the
    /// caller applies backpressure. A closed queue (sink shut down) also
    /// returns the chunk; the driver observes shutdown separately.
    ///
    /// # Errors
    ///
    /// [`ChunkSendError`] holding the chunk when the shard's queue is full or
    /// closed.
    ///
    /// # Panics
    ///
    /// When `shard` is not below [`num_shards`](Self::num_shards).
    pub fn try_send(&self, shard: usize, chunk: EncodedChunk) -> Result<(), ChunkSendError> {
        let (result, live) = match self.senders[shard].try_send(chunk) {
            Ok(()) => (Ok(()), true),
            Err(mpsc::error::TrySendError::Full(c)) => {
                // A full queue is a backpressure signal; count it. The queue is
                // still live, so its depth is meaningful (and reads as full).
                if let Some(m) = &self.metrics {
                    m[shard].full_events(1);
                }
                (Err(ChunkSendError(c)), true)
            }
            // A closed queue is shutdown rather than backpressure. Don't count
            // it, and don't sample a depth from a torn-down channel.
            Err(mpsc::error::TrySendError::Closed(c)) => (Err(ChunkSendError(c)), false),
        };
        // Sample depth from the live channel, mirroring the `all_below` fill
        // calculation. `capacity()` is the free slots remaining.
        if let Some(m) = self.metrics.as_ref().filter(|_| live) {
            m[shard].set_depth(self.capacity - self.senders[shard].capacity());
        }
        result
    }

    /// The per-shard queue handles, if `attach_metrics` has run, for the shard
    /// workers to sample depth as they drain.
    pub(crate) fn metrics(&self) -> Option<Arc<Vec<QueueMetrics>>> {
        self.metrics.clone()
    }

    /// Pre-register one `QueueMetrics` per shard, resolved through `labels` so
    /// the `spate_queue_*` series inherit the standard component labels. Call
    /// once, before this handle is cloned into pipeline terminals, so every
    /// producer clone shares the same handles.
    ///
    /// Fails when another live handle set already owns one of these queue
    /// edges, meaning two pipelines with the same names in one process. The
    /// depth gauge cannot be shared, so the caller refuses to build rather
    /// than letting two writers alternate readings.
    pub(crate) fn attach_metrics(&mut self, labels: &ComponentLabels) -> Result<(), MetricsError> {
        let metrics = (0..self.senders.len())
            .map(|i| {
                QueueMetrics::try_new(labels, &format!("chain->sink/shard-{i}"), self.capacity)
            })
            .collect::<Result<_, _>>()?;
        self.metrics = Some(Arc::new(metrics));
        Ok(())
    }

    /// Whether every shard queue is at or below `ratio` of its capacity, the
    /// resume condition the backpressure controller asks about.
    #[must_use]
    pub fn all_below(&self, ratio: f64) -> bool {
        let threshold = (self.capacity as f64 * ratio) as usize;
        self.senders
            .iter()
            .all(|s| self.capacity - s.capacity() <= threshold)
    }
}

/// Build the queues: one bounded channel per shard. Returns the shared
/// sender handle and the per-shard receivers for the workers.
#[must_use]
pub fn shard_queues(
    num_shards: usize,
    capacity: usize,
) -> (ShardQueues, Vec<mpsc::Receiver<EncodedChunk>>) {
    assert!(num_shards > 0, "a sink needs at least one shard");
    assert!(capacity > 0, "shard queues need non-zero capacity");
    let (senders, receivers): (Vec<_>, Vec<_>) =
        (0..num_shards).map(|_| mpsc::channel(capacity)).unzip();
    (
        ShardQueues {
            senders,
            capacity,
            metrics: None,
            codec: None,
        },
        receivers,
    )
}

/// A one-row chunk with no acknowledgments, for tests that fill a queue.
#[cfg(all(test, not(loom)))]
#[cfg(test)]
pub(crate) fn test_chunk() -> EncodedChunk {
    EncodedChunk {
        oldest_ingest: crate::clock::Clock::now(&crate::clock::SystemClock),
        oldest_event_ms: 0,
        frame: bytes::Bytes::from_static(b"x"),
        raw_len: 1,
        rows: 1,
        acks: crate::checkpoint::AckSet::new(),
    }
}

/// The rendered `spate_queue_depth` of one shard's queue; panics when none
/// renders.
#[cfg(all(test, not(loom)))]
#[cfg(test)]
pub(crate) fn queue_depth(rendered: &str, shard: usize) -> u64 {
    let queue = format!("chain->sink/shard-{shard}");
    let value = spate_test::metric_value(rendered, "spate_queue_depth", &[("queue", &queue)])
        .unwrap_or_else(|| panic!("no depth for `{queue}`:\n{rendered}"));
    assert!(
        value >= 0.0 && value.fract() == 0.0,
        "a depth is a count, got {value}"
    );
    value as u64
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::test_chunk as chunk;
    use super::*;

    /// A chunk's `Debug`, alone or inside a `ChunkSendError`, gives the
    /// frame's length and never its bytes, so a logged error carries no
    /// record content.
    #[test]
    fn a_rejected_chunk_formats_without_its_frame() {
        let marker = "record-content-marker";
        let mut c = chunk();
        c.frame = bytes::Bytes::from_static(b"record-content-marker");
        c.raw_len = marker.len();
        let alone = format!("{c:?}");
        let err = ChunkSendError(c);
        let wrapped = format!("{err:?}");
        for shown in [&alone, &wrapped, &err.to_string()] {
            assert!(!shown.contains(marker), "{shown}");
        }
        assert!(
            alone.starts_with("EncodedChunk { frame_len: 21, raw_len: 21, rows: 1, acks: "),
            "{alone}"
        );
        assert!(
            wrapped.starts_with("ChunkSendError(EncodedChunk { frame_len: 21, "),
            "{wrapped}"
        );
        assert_eq!(
            err.to_string(),
            "the shard queue is full or closed; the chunk is handed back"
        );
    }

    #[test]
    fn try_send_never_blocks_and_returns_the_chunk_when_full() {
        let (q, mut rx) = shard_queues(1, 2);
        assert!(q.try_send(0, chunk()).is_ok());
        assert!(q.try_send(0, chunk()).is_ok());
        let ChunkSendError(returned) = q.try_send(0, chunk()).unwrap_err();
        assert_eq!(returned.rows, 1);
        assert!(rx[0].try_recv().is_ok());
        assert!(q.try_send(0, chunk()).is_ok(), "capacity freed");
        let _ = rx;
    }

    #[test]
    fn dropping_a_receiver_with_queued_chunks_fails_their_acks() {
        use crate::checkpoint::{AckRef, AckStatus};
        let (q, rx) = shard_queues(1, 4);
        let (ack, ack_rx) = AckRef::test_pair();
        let mut c = chunk();
        c.acks = vec![ack.clone()].into();
        drop(ack);
        q.try_send(0, c).expect("queued");
        drop(rx); // sink torn down with the chunk still queued
        assert_eq!(
            ack_rx.try_recv().expect("resolved").status,
            AckStatus::Failed,
            "chunks lost in a dropped queue must fail their batches"
        );
    }

    #[test]
    fn closed_queue_hands_the_chunk_back() {
        let (q, rx) = shard_queues(1, 1);
        drop(rx);
        assert!(q.try_send(0, chunk()).is_err());
    }

    #[test]
    fn all_below_reflects_fill_ratio() {
        let (q, _rx) = shard_queues(2, 4);
        assert!(q.all_below(0.5));
        q.try_send(0, chunk()).unwrap();
        q.try_send(0, chunk()).unwrap();
        q.try_send(0, chunk()).unwrap();
        assert!(!q.all_below(0.5), "shard 0 is 75% full");
    }

    #[test]
    fn attached_metrics_emit_the_documented_queue_family() {
        use metrics_exporter_prometheus::PrometheusBuilder;

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let (mut q, rx) = shard_queues(1, 2);
            q.attach_metrics(&ComponentLabels::new(
                "orders",
                "queue-family-test",
                "clickhouse",
            ))
            .expect("free series");
            q.try_send(0, chunk()).expect("first send fits"); // depth -> 1
            q.try_send(0, chunk()).expect("second send fills"); // depth -> 2
            q.try_send(0, chunk()).expect_err("full"); // Full: full_events -> 1, depth -> 2
            drop(rx); // tear the sink down
            q.try_send(0, chunk()).expect_err("closed"); // Closed: must NOT count, no resample
        });
        let rendered = handle.render();

        let series = r#"{pipeline="orders",component="queue-family-test",component_type="clickhouse",queue="chain->sink/shard-0"}"#;
        for needle in [
            format!("spate_queue_capacity{series} 2"),
            // A single Full rejection; the following Closed rejection is excluded.
            format!("spate_queue_full_events_total{series} 1"),
            // Depth was last sampled on the Full send, reading the full queue.
            format!("spate_queue_depth{series} 2"),
        ] {
            assert!(
                rendered.contains(&needle),
                "rendered output missing `{needle}`:\n{rendered}"
            );
        }
    }
}
