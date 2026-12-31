**Process metrics have their standard names** (`spate-core`)

The process metrics on `/metrics` now have the standard names, such as `process_cpu_seconds_total` and `process_resident_memory_bytes`. Previous versions repeated the prefix, as in `process_process_cpu_seconds_total`, so a dashboard or alert written for the standard names found no series. The values and types are unchanged.

If a dashboard, alert or recording rule selects a `process_process_*` name, change it to the `process_*` name.
