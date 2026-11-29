**Breaking:** **Core setters are named `with_*`, and `ChainCtx` has a constructor** (`spate-core`, `spate-s3`)

Each rename keeps what the method does:

- `Pipeline::feed` is `Pipeline::with_feed`, `Pipeline::seeded_feed` is `Pipeline::with_seeded_feed`, and `Pipeline::runtime_options` is `Pipeline::with_options`, the names `PipelineRuntime` uses. Startup errors that name these methods name the new ones.
- `ChainBuilder::deser_error_policy` is `ChainBuilder::with_deser_error_policy`.
- `MemoryFeed::with_attempt_cap(cap)` is `MemoryFeed::new_with_attempt_cap(cap)`.
- `WatermarkController::with_clock(params, clock)` is `WatermarkController::new_with_clock(params, clock)`.
- `Meter::with_namespace(namespace, pipeline, component, component_type)` is a setter: `Meter::new(pipeline, component, component_type).with_namespace(namespace)`.

`ChainCtx::new(thread, pipeline, sink)` builds the context the chain factory receives, from a `SplitTarget` for its first sink, and `ChainCtx::with_sink` adds each further sink. An assembly that calls `PipelineRuntime::new` can wrap the factory it gives `Pipeline::chains` with them.
