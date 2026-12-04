**Breaking:** **`StartError::AdminBind` is removed** (`spate-core`, `spate`)

`Pipeline::from_config` binds the admin server, and an address the process cannot take fails the build with `BuildError::AdminBind`. In previous versions `PipelineRuntime::run` could also return `StartError::AdminBind`, for a runtime assembled by hand. A `match` on `StartError` that names the variant no longer compiles: remove that arm, and handle the bind failure on `BuildError::AdminBind`.
