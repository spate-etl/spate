**A panic on a pipeline thread ends the run** (`spate-core`)

A panic in a source lane, or in an operator or encoder while the pipeline flushes between batches, now ends the run as failed. The exit reason is `pipeline thread panicked: <message>` for a lane and `operator chain panicked: <message>` for an operator or encoder. In previous versions the thread died and the run went on, so the partitions it read stalled. A panic during the flush of a graceful stop held the stop until its drain deadline.
