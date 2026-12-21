//! A sink encoder that cannot finalize a block fails the run, through the
//! `Pipeline` builder over this crate's mocks. Regression for #351.

use bytes::BytesMut;
use spate_core::config::PipelineConfig;
use spate_core::deser::Owned;
use spate_core::error::SinkError;
use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
use spate_core::record::{PartitionId, Record};
use spate_core::sink::ChunkEncoder;
use spate_core::source::LaneId;
use spate_test::{PipelineRun, capture_sink, passthrough_runtime, scripted_source, wait_until};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Accepts every row and holds it, then fails to finalize the block. The
/// shape of a columnar encoder whose schema cannot take the rows it buffered.
#[derive(Clone, Default)]
struct BrokenFinishEncoder {
    /// Rows accepted, across every clone.
    encoded: Arc<AtomicUsize>,
}

impl ChunkEncoder<Owned<Vec<u8>>> for BrokenFinishEncoder {
    fn encode<'buf>(
        &mut self,
        _rec: &Record<Vec<u8>>,
        _buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        self.encoded.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn buffered_bytes(&self) -> usize {
        1
    }
    fn finish_chunk(&mut self, _buf: &mut BytesMut) -> Result<(), SinkError> {
        Err(SinkError::fatal("cannot finalize the block"))
    }
}

/// The intervals put the only finalize on the shutdown drain: no commit tick
/// and no idle lull arrives before the signal, so a run that reports the fatal
/// only on a later flush reports nothing at all.
const CONFIG: &str = r#"
pipeline: { name: broken-finish, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
checkpoint: { interval: 1h, drain_timeout: 1h, stalled_fail_after: 1h }
source: { scripted: {} }
sink: { capture: {} }
"#;

#[test]
fn a_finalize_failure_on_the_shutdown_drain_fails_the_run() {
    let (source, handle) = scripted_source();
    let (sink_a, _script) = capture_sink(1, 1);
    let encoder = BrokenFinishEncoder::default();
    let encoded = Arc::clone(&encoder.encoded);

    let pipeline =
        Pipeline::from_config(PipelineConfig::from_str(CONFIG).expect("config")).expect("builder");
    let runtime = passthrough_runtime(
        pipeline,
        source,
        sink_a,
        encoder,
        RuntimeOptions {
            idle_flush: Duration::from_secs(3600),
            ..RuntimeOptions::default()
        },
    );

    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());

    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);
    handle.push(p, None, b"row");

    // Out of real time's reach: a commit tick finalizes the chunk too, and a
    // driver held past the drain deadline also fails the run, so only the
    // shutdown drain's finalize may.
    wait_until(spate_test::HANG, "the row is buffered", || {
        encoded.load(Ordering::SeqCst) == 1
    });
    shutdown.trigger();

    let report = run
        .wait_exit(spate_test::HANG)
        .expect("pipeline did not exit")
        .expect("run");
    assert!(
        matches!(report.state, ExitState::Failed(_)),
        "a batch abandoned by a broken finalize must fail the run (got {:?})",
        report.state
    );
    assert_eq!(report.exit_code(), 1);
}
