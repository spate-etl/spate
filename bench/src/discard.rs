//! A sink writer that counts what it is handed and keeps nothing.
//!
//! A bench that drives a whole pipeline needs a sink that costs nothing, so
//! the figures describe the source, the decoder and the encoder. It also needs
//! to know how much arrived, to check the run delivered every row.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use spate_core::error::SinkError;
use spate_core::sink::{SealedBatch, ShardWriter};

/// What a [`CountWriter`] and its clones have been handed so far.
#[derive(Debug, Default)]
pub struct Written {
    rows: AtomicU64,
    bytes: AtomicU64,
}

impl Written {
    /// Rows written.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows.load(Ordering::Relaxed)
    }

    /// Encoded bytes written, as [`SealedBatch::bytes`] counts them.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

/// A sink writer that adds each batch's rows and bytes to a shared
/// [`Written`] and discards the batch.
#[derive(Debug, Clone, Default)]
pub struct CountWriter {
    written: Arc<Written>,
}

impl CountWriter {
    /// A writer with nothing written yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The totals this writer and its clones add to.
    #[must_use]
    pub fn written(&self) -> Arc<Written> {
        Arc::clone(&self.written)
    }
}

impl ShardWriter for CountWriter {
    type Endpoint = ();

    async fn write_batch(&self, (): &(), batch: &SealedBatch) -> Result<(), SinkError> {
        self.written.rows.fetch_add(batch.rows, Ordering::Relaxed);
        self.written.bytes.fetch_add(batch.bytes, Ordering::Relaxed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future as _;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use spate_core::sink::{SealedBatch, ShardWriter as _};

    use super::CountWriter;

    fn batch(rows: u64, bytes: u64) -> SealedBatch {
        SealedBatch {
            frames: Vec::new(),
            rows,
            bytes,
            dedup_token: String::new(),
        }
    }

    /// Writes `batch` and returns its result. The write never waits, so one
    /// poll finishes it.
    fn write(writer: &CountWriter, batch: &SealedBatch) {
        let mut future = pin!(writer.write_batch(&(), batch));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            matches!(future.as_mut().poll(&mut cx), Poll::Ready(Ok(()))),
            "the write finishes on its first poll"
        );
    }

    /// Each batch adds its rows and bytes, and a clone adds to the same
    /// totals.
    #[test]
    fn a_writer_and_its_clones_sum_what_they_are_handed() {
        let writer = CountWriter::new();
        let clone = writer.clone();
        write(&writer, &batch(3, 100));
        write(&clone, &batch(5, 40));
        let written = writer.written();
        assert_eq!((written.rows(), written.bytes()), (8, 140));
    }
}
