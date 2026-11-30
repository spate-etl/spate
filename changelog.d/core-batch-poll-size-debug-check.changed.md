**A debug build stops a batch that yields more than its poll asked for** (`spate-core`)

`SourceLane::poll` returns up to `max_records` payloads. In a debug build the pipeline now fails with a fatal error when a lane's batch yields more than that, so a source whose batch never ends fails a test at once instead of filling memory. Release builds are unchanged.
