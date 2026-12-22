**Metrics for source errors and revocation timeouts, and what a stop leaves in the exit report** (`spate-core`)

`spate_source_errors_total` now counts each error a source returns. The label `op` is `poll` for a lane's read and `poll_events` for the source's control plane, and `error_type` is `retryable`, `record_level` or `fatal`. In previous versions an error that did not stop the pipeline appeared only in the log, so a source that failed on every poll could keep both health probes green.

`spate_source_revocation_timeouts_total` now counts each drain of live lanes that reaches `checkpoint.drain_timeout`. The records it did not flush replay on the partitions' next owner. The log line `lane drain did not finish before the deadline` now appears for each of these drains. Previously it was missing when the pipeline threads gave up their flush at the deadline and answered in time.

`ExitReport` has two new fields, and `ExitReport::log` writes both. `unacknowledged_batches` counts the batches past the last acknowledged position of each partition the source still held, and their records replay on the next start. `hand_back_error` holds the error that `Source::stop_reading` returned, which was previously only in the log. The exit code is unchanged: a run that a signal stopped can still exit with `0` when either field reports something.
