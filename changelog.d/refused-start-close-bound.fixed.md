**A start that `run` refuses no longer waits without limit for the source and the feed to close** (`spate-core`)

`Pipeline::run` now returns its `StartError` at most three seconds after it starts to close the source and the feed. In previous versions a source or feed that blocked in its `Drop` kept `run` from returning the error. A close still running after three seconds is logged at `WARN` and goes on in the background. The limit does not apply when the system refuses the thread for the close. If the process stays up, a pipeline with the same name can fail to start until that close ends.

The controller thread now logs to the `tracing` subscriber that is the default on the thread that calls `run`, as the pipeline threads do. A panic on it also logs `background thread panicked` at `ERROR`.
