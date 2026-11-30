**Drain a polled batch without running past its size** (`spate-test`)

`spate_test::drain_batch` collects every payload of a batch and panics once the batch yields more than the poll asked for. A test that drains a lane's batches through it fails on a batch that never ends, where a plain loop over `next_payload` would grow until the machine runs out of memory.
