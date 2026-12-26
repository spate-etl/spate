//! Whole-pipeline assemblies for tests: one source, one chain and one sink,
//! with signal handling off.

use spate_core::deser::{BytesPassthrough, Owned};
use spate_core::ops::{RunnableChain, chain_owned};
use spate_core::pipeline::{ChainCtx, Pipeline, PipelineRuntime, RuntimeOptions};
use spate_core::sink::{ChunkEncoder, KeyHashRouter, SinkBundle};
use spate_core::source::Source;

/// Assembles `pipeline`, which holds no sink yet, into a runtime that runs the
/// chain `chain` builds from `source` to `sink`.
///
/// `chain` is the factory [`Pipeline::chains`] takes: the runtime calls it once
/// per pipeline thread. For a chain that passes payloads through unchanged, use
/// [`passthrough_runtime`].
///
/// Signal handling is off whatever `options` says, since a test stops the run
/// through [`PipelineRuntime::shutdown_handle`]. Everything else in `options`
/// applies, so start from [`RuntimeOptions::default`].
///
/// # Panics
///
/// If the sink cannot be installed or the runtime cannot be built.
///
/// # Examples
///
/// A payload the deserializer refuses ends the run:
///
/// ```
/// use spate_core::config::PipelineConfig;
/// use spate_core::error::ErrorPolicy;
/// use spate_core::ops::chain_owned;
/// use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
/// use spate_core::record::PartitionId;
/// use spate_core::sink::KeyHashRouter;
/// use spate_core::source::LaneId;
/// use spate_test::{
///     HANG, PipelineRun, TestDeserializer, TestEncoder, capture_sink, chain_runtime,
///     scripted_source, unique_name,
/// };
///
/// let config = PipelineConfig::from_str(&format!(
///     r#"
/// pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}
/// admin: {{ listen: none }}
/// metrics: {{ exporter: none }}
/// source: {{ scripted: {{}} }}
/// sink: {{ capture: {{}} }}
/// "#,
///     name = unique_name("docs"),
/// ))
/// .expect("config");
/// let (source, handle) = scripted_source();
/// let (sink, _script) = capture_sink(1, 1);
/// let deser = TestDeserializer::fail_on_prefix(&b"bad"[..]);
/// let pipeline = Pipeline::from_config(config).expect("builder");
/// let runtime = chain_runtime(
///     pipeline,
///     source,
///     sink,
///     RuntimeOptions::default(),
///     move |ctx| {
///         let chunk = ctx.chunk();
///         chain_owned::<Vec<u8>, _>(deser.clone(), &ctx.pipeline, "main")
///             .with_deser_error_policy(ErrorPolicy::Fail)
///             .map(|row: Vec<u8>| row.to_ascii_uppercase())
///             .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
///             .build()
///     },
/// );
/// let run = PipelineRun::spawn(move || runtime.run());
/// handle.assign_lanes(&[(LaneId(0), PartitionId(0))]);
/// handle.push(PartitionId(0), None, b"bad row");
/// let report = run.wait_exit(HANG).expect("the run exits").expect("run");
/// assert!(matches!(report.state, ExitState::Failed(_)));
/// ```
#[must_use]
pub fn chain_runtime<S, B, F>(
    pipeline: Pipeline,
    source: S,
    sink: B,
    options: RuntimeOptions,
    chain: F,
) -> PipelineRuntime<S>
where
    S: Source + 'static,
    B: SinkBundle,
    F: FnMut(ChainCtx) -> Box<dyn RunnableChain> + Send + 'static,
{
    pipeline
        .sink(sink)
        .expect("install the sink")
        .chains(chain)
        .with_options(without_signals(options))
        .into_runtime(source)
        .expect("build the runtime")
}

/// Assembles `pipeline`, which holds no sink yet, into a runtime that passes
/// `source`'s payloads through `encoder` to `sink`, with one chain named `main`.
/// For any other chain, use [`chain_runtime`].
///
/// Signal handling is off whatever `options` says, since a test stops the run
/// through [`PipelineRuntime::shutdown_handle`]. Everything else in `options`
/// applies, so start from [`RuntimeOptions::default`].
///
/// # Panics
///
/// If the sink cannot be installed or the runtime cannot be built.
///
/// # Examples
///
/// ```
/// use spate_core::config::PipelineConfig;
/// use spate_core::pipeline::{Pipeline, RuntimeOptions};
/// use spate_test::{
///     HANG, PipelineRun, TestEncoder, capture_sink, scripted_source, passthrough_runtime,
///     unique_name,
/// };
///
/// let config = PipelineConfig::from_str(&format!(
///     r#"
/// pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}
/// admin: {{ listen: none }}
/// metrics: {{ exporter: none }}
/// source: {{ scripted: {{}} }}
/// sink: {{ capture: {{}} }}
/// "#,
///     name = unique_name("docs"),
/// ))
/// .expect("config");
/// let (source, _handle) = scripted_source();
/// let (sink, _script) = capture_sink(1, 1);
/// let pipeline = Pipeline::from_config(config).expect("builder");
/// let runtime =
///     passthrough_runtime(pipeline, source, sink, TestEncoder, RuntimeOptions::default());
/// let shutdown = runtime.shutdown_handle();
/// let run = PipelineRun::spawn(move || runtime.run());
/// shutdown.trigger();
/// run.wait_exit(HANG).expect("the run exits").expect("clean exit");
/// ```
#[must_use]
pub fn passthrough_runtime<S, B, E>(
    pipeline: Pipeline,
    source: S,
    sink: B,
    encoder: E,
    options: RuntimeOptions,
) -> PipelineRuntime<S>
where
    S: Source + 'static,
    B: SinkBundle,
    E: ChunkEncoder<Owned<Vec<u8>>> + Clone + Send + 'static,
{
    chain_runtime(pipeline, source, sink, options, move |ctx| {
        let chunk = ctx.chunk();
        chain_owned::<Vec<u8>, _>(BytesPassthrough, &ctx.pipeline, "main")
            .sink(
                encoder.clone(),
                KeyHashRouter,
                chunk,
                ctx.queues,
                ctx.budget,
            )
            .build()
    })
}

/// `options` with signal handling off, so a signal stays the test process's.
fn without_signals(options: RuntimeOptions) -> RuntimeOptions {
    RuntimeOptions {
        handle_signals: false,
        ..options
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A test stops its run through the shutdown handle, whatever the options
    /// it started from say about signals, and the rest of them still apply.
    #[test]
    fn only_signal_handling_is_overridden() {
        let options = without_signals(RuntimeOptions {
            handle_signals: true,
            max_records: 7,
            ..RuntimeOptions::default()
        });
        assert!(!options.handle_signals);
        assert_eq!(options.max_records, 7);
    }
}
