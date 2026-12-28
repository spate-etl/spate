//! The clients spate-kafka's tests run against a broker: a sink's sealed
//! batch, a source's lane drain, and the TLS round trip of both.
//!
//! This is a crate of its own because it depends on spate-kafka, and because
//! `tls_system_ca` builds its client inside a container. That build compiles
//! this crate's dependencies alone, without testcontainers and the rest of
//! what spate-kafka's tests use.

use bytes::BytesMut;
use spate_core::deser::Owned;
use spate_core::error::{ErrorClass, SourceError};
use spate_core::record::RawPayload;
use spate_core::sink::{ChunkEncoder, SealedBatch};
use spate_core::source::{PayloadBatch as _, Source, SourceEvent, SourceLane as _};
use spate_kafka::KafkaSource;
use std::time::Duration;

#[cfg(feature = "tls")]
pub mod tls;

/// A batch of `payloads`, each encoded by `encoder` into a frame of its own.
pub fn sealed<P: Into<Vec<u8>>>(
    encoder: &mut impl ChunkEncoder<Owned<Vec<u8>>>,
    payloads: impl IntoIterator<Item = P>,
) -> SealedBatch {
    let frames: Vec<_> = payloads
        .into_iter()
        .map(|payload| {
            let mut frame = BytesMut::new();
            encoder
                .encode(&spate_test::record(payload.into()), &mut frame)
                .expect("encode");
            frame.freeze()
        })
        .collect();
    SealedBatch {
        rows: frames.len() as u64,
        bytes: frames.iter().map(|f| f.len() as u64).sum(),
        frames,
        dedup_token: "unused-by-kafka".to_string(),
    }
}

/// The value of `outcome`, or the reason it failed retryably, which the
/// runtime logs and carries on from.
///
/// # Errors
///
/// Returns a retryable error's text, with its causes.
///
/// # Panics
///
/// On any other error, naming `call`.
pub fn retryable<T>(call: &str, outcome: Result<T, SourceError>) -> Result<T, String> {
    match outcome {
        Ok(value) => Ok(value),
        Err(e) if e.class() == ErrorClass::Retryable => Err(spate_core::error::chain(&e)),
        Err(e) => panic!("{call}: {e}"),
    }
}

/// Serve the source's control plane once. Panics on any event but `Idle` and
/// on a non-retryable error; retryable errors are appended to `errors`.
pub fn serve_events(source: &mut KafkaSource, errors: &mut Vec<String>) {
    match retryable("poll_events", source.poll_events(Duration::from_millis(50))) {
        Ok(SourceEvent::Idle) => {}
        Ok(other) => panic!("unexpected source event: {other:?}"),
        Err(reason) => errors.push(reason),
    }
}

/// Poll a lane until `want` payloads arrive, serving the source between
/// polls; returns (payload, key, offset). Panics if they do not arrive within
/// `timeout`.
pub fn drain_lane(
    source: &mut KafkaSource,
    lane: &mut <KafkaSource as Source>::Lane,
    want: usize,
    timeout: Duration,
) -> Vec<(Vec<u8>, Vec<u8>, i64)> {
    drain_lane_with(source, lane, want, timeout, |raw| {
        (
            raw.bytes.to_vec(),
            raw.key.unwrap_or(&[]).to_vec(),
            raw.offset,
        )
    })
}

/// [`drain_lane`], keeping what `keep` takes from each payload.
pub fn drain_lane_with<T>(
    source: &mut KafkaSource,
    lane: &mut <KafkaSource as Source>::Lane,
    want: usize,
    timeout: Duration,
    mut keep: impl FnMut(&RawPayload<'_>) -> T,
) -> Vec<T> {
    let mut got = Vec::new();
    let mut errors = Vec::new();
    spate_test::wait_for_value(
        timeout,
        &format!("{want} payloads from the lane"),
        || {
            serve_events(source, &mut errors);
            if let Some(mut batch) = lane
                .poll(64, Duration::from_millis(500))
                .expect("lane poll")
            {
                batch.ack().accept_for_test();
                for raw in spate_test::drain_batch(&mut batch, 64) {
                    got.push(keep(&raw));
                }
            }
            (got.len(), errors.clone())
        },
        |(delivered, _)| *delivered >= want,
    );
    got
}
