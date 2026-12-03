**Breaking:** **`Pipeline` is the only public way to assemble a pipeline** (`spate-core`, `spate`)

A pipeline is assembled with the `Pipeline` builder, and a custom sink plugs into it through `SinkBundle`. In previous versions the layer the builder composes was public too, so a program could assemble a pipeline from its parts. These items are no longer public, under `spate_core` or under `spate`, which re-exports it:

- `PipelineRuntime::new`, `with_options`, `with_io_runtime`, `with_feed` and `with_seeded_feed`. `PipelineRuntime` itself stays public as the type `Pipeline::into_runtime` returns, with `shutdown_handle` and `run`. `Pipeline` has `with_options`, `with_feed` and `with_seeded_feed` of its own.
- `pipeline::metrics_settings`, `pipeline::SinkRuntime` and `pipeline::SinkDrainFn`.
- `sink::SinkPool`, `sink::SinkFailures`, `sink::SinkDrainFn` and `SinkParts::effective_replica_labels`.
- `metrics::SinkShardMetrics`, `metrics::FlushReason` and `metrics::BackoffGuard`.

The builder covers what these did, with five exceptions. It builds its own tokio runtime with `pipeline.io_threads` workers, so a program cannot hand it a runtime it configured. It drains each sink through its own sink workers, so a drain that is not a sink pool cannot be used. It builds the in-flight budget itself. It refuses sink pool values that `SinkPoolConfig::validate` refuses. It always calls `telemetry::init`, which installs Spate's JSON subscriber process-wide when no global subscriber is installed. Open an issue for a builder option if your program needs one of these.

A host program keeps its own logging and metrics. A global `tracing` subscriber installed before `Pipeline::from_config` stays installed. A metrics recorder installed before it stays installed too: the builder logs a warning, Spate's series go to that recorder, and the admin server's `/metrics` renders nothing.
