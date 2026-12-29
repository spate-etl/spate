**A build error no longer waits without limit for the source and the feed to close** (`spate-core`)

`Pipeline::into_runtime` now returns its `BuildError` at most three seconds after it starts to close the source and the feed, and so does `Pipeline::run`. In previous versions a source or feed that blocked in its `Drop` kept the caller from getting the error. A close still running after three seconds is logged at `WARN` and goes on in the background. The limit does not apply when the system refuses the thread for the close, or to an error from an earlier step such as `add_sink`.

If a source or feed panics in its `Drop` after such an error, the panic is logged at `ERROR` and the caller still gets the `BuildError`. In previous versions the panic reached the caller instead.

A feed now drops before the I/O runtime stops when the pipeline is dropped without running. In previous versions the runtime stopped first, so work that the feed's `Drop` spawned on it did not run.
