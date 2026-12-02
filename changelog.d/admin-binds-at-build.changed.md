**Breaking:** **The admin server binds when the pipeline is built** (`spate-core`)

`Pipeline::from_config` binds `admin.listen` and starts serving `/healthz`, `/readyz` and `/metrics`, so the probes answer during work done before `run`. In previous versions the server bound inside `PipelineRuntime::run`, after the pipeline threads started. An address the process cannot take now fails the build with `BuildError::AdminBind`, where it failed `run` with `StartError::AdminBind` before.

`/healthz` answers 200 from the build until the pipeline threads start, and then checks their heartbeats as before. A liveness probe no longer restarts a pod whose startup work runs long.

A 503 from `/readyz` lists each condition it waits on, one per line, such as `awaiting sink connection`. It answered `unavailable` before. This applies under manual assembly too.

A program that builds a pipeline and never runs it, such as an S3 lister, now holds the admin address until the pipeline is dropped. Set `admin.listen: none` in such a program so it does not take the address its workers use. Manual assembly with `PipelineRuntime::new` still binds the server in `run`.
