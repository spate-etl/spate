**Breaking:** **A sink reads ready while every shard has a replica that answers its probe** (`spate-core`)

`/readyz` now reports a sink connected while every shard of the sink has at least one replica that answers its readiness probe. A replica that fails, or has no answer within 10 seconds, holds no readiness while another replica of its shard answers. This matches the write path, which writes to a shard through any replica that takes writes. In previous versions one replica that failed its probe reported the sink not connected, which held a rollout or a node drain while the sink still wrote through the other replicas.

The pipeline logs `sink replica failed its readiness probe` at `WARN`, with the sink, the shard and the replica's label, when a replica starts failing, and `sink replica answers its readiness probe again` at `INFO` when it answers. A probe round marks the sink ready as soon as every shard has a replica that answered, and not ready as soon as a shard has none left. A round ends 30 seconds after it starts, so one round gets past at most 96 replicas that never answer. The next round asks first the replicas that answered. The sinks' probes now run at the same time, each with up to 32 requests in flight; in previous versions the sinks were probed one after another.

A ClickHouse sink with a `distributed` block still reads not ready while any replica is down, because its placement re-read cannot tell when a replica does not answer it.

`spate_core::sink::SinkProbeFn` now takes a `spate_core::sink::ProbeRound`, and a probe reports its progress through it. A probe that does not use it counts as covered when it returns `Ok`, and as not covered when it returns `Err`. Call a probe outside a pipeline with `ProbeRound::unreported()`.
