**The Kafka feed logs a warning for each committed-offset lookup that fails** (`spate-kafka`)

When a worker gets partitions, it reads the group's committed offsets. If the read failed for some of the partitions, or no time was left for it, the feed logged nothing. It now logs a warning with the partitions, and with the error if the read returned one. If deleted messages then hold a bounded job open, restart a worker.

The feed and the source log one warning per distinct error, and the `partitions` field lists the partitions, such as `` `units` partitions 0, 1 ``. Previously the source logged a warning for each partition, with a `partition` field. When the whole lookup failed or no time was left for it, the source's warning had a `topic` field. The feed's warning for a whole lookup that failed named no partitions. The source's `consumer` field is now on the log span `consumer`.
