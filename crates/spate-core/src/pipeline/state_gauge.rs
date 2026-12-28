//! The pipeline's state gauge, shared by the controller and `run`.

use crate::metrics::{PipelineMetrics, PipelineState};
use std::sync::Mutex;

/// Publishes the pipeline's state. [`Failed`](PipelineState::Failed) is final:
/// a controller that `run` gave up on can wake after `run` reported the
/// failure, and it still publishes the states it passes through.
pub(crate) struct StateGauge {
    metrics: PipelineMetrics,
    failed: Mutex<bool>,
}

impl StateGauge {
    pub(crate) fn new(metrics: PipelineMetrics) -> Self {
        StateGauge {
            metrics,
            failed: Mutex::new(false),
        }
    }

    /// Publish `state`, unless the pipeline has failed.
    pub(crate) fn set(&self, state: PipelineState) {
        // Held over the write, so no other state lands after a failure.
        let mut failed = self.failed.lock().expect("state gauge lock");
        if !*failed {
            *failed = state == PipelineState::Failed;
            self.metrics.set_state(state);
        }
    }
}
