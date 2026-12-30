**The exit report names the first failure of a run** (`spate-core`)

When more than one thing fails a run, `ExitState::Failed` now carries the failure that happened first. In previous versions a source that panicked after another failure hid that failure, and the report said only `controller thread panicked`. When a bounded source finished its input and a pipeline thread did not stop, the report named the unacknowledged batches. It now names the thread, and `unacknowledged_batches` still has the count.

The pipeline now logs a failure at `ERROR` when it happens, as `the run failed` with the `component` and the `reason`. A failed commit, poll or open was only in the exit line in previous versions, so it was lost if the process was killed during the drain. This line replaces `pipeline thread reported fatal`.
