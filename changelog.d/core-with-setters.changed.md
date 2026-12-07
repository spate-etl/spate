**Breaking:** **Core setters are named `with_*`** (`spate-core`, `spate-object-store`)

Each rename keeps what the method does:

- `Pipeline::feed` is `Pipeline::with_feed`, `Pipeline::seeded_feed` is `Pipeline::with_seeded_feed`, and `Pipeline::runtime_options` is `Pipeline::with_options`. Startup errors that name these methods name the new ones.
- `ChainBuilder::deser_error_policy` is `ChainBuilder::with_deser_error_policy`.
- `MemoryFeed::with_attempt_cap(cap)` is `MemoryFeed::new_with_attempt_cap(cap)`.
- `WatermarkController::with_clock(params, clock)` is `WatermarkController::new_with_clock(params, clock)`.
- `Meter::with_namespace(namespace, pipeline, component, component_type)` is a setter: `Meter::new(pipeline, component, component_type).with_namespace(namespace)`.
