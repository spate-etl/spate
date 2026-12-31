---
description: "Core names the replica in every failure of a sink probe built by endpoint_probe, from labels the connector passes, and ends each replica's probe at 10 seconds."
---

# ADR-0133 — A sink's probe names each failed replica and ends each replica's probe at 10 seconds

- **Status:** accepted
- **Date:** 2026-12-19
- **Supersedes:** —
- **Superseded by:**
  [ADR-0134](0134-a-sink-reads-ready-by-shard-and-its-check-fails-the-run-when-only-a-restart-helps.md)
  (in part: a silent replica failing the probe at 10 seconds, and the
  `sink probe failed` warning naming a failed replica each round)

## Context and problem statement

`spate_core::sink::endpoint_probe` builds the readiness probe of every sink
that has one. It probes each replica through `ShardWriter::probe`, up to 32 at
a time, and the first failure ends the probe. The `sink probe failed` warning
named the sink and never the replica, so an operator of a store with many
replicas could not tell which one failed. A replica that never answered held
its slot until the whole probe ended at `CHECK_TIMEOUT`, 30 seconds, with an
error that also named only the sink. `ShardWriter::Endpoint` carries no bound
that core can print, and each connector already builds a label per replica for
its metrics.

## Considered options

- Each connector writes the replica into its own probe error.
- A provided `ShardWriter` method that names an endpoint, which core calls.
- A `Display` bound on `ShardWriter::Endpoint`.
- The pipeline builder builds the probe from `SinkParts`, which holds the
  writer, the endpoints and the replica labels.
- `endpoint_probe` takes the replica labels, names the replica in every
  failure, and bounds each replica's probe with the runtime's timer.
- Bound each replica's probe with a timing thread, `ThreadBound`, as the
  ClickHouse sink bounds each request it sends at startup and in its
  re-read.

## Decision outcome

Chosen option: "`endpoint_probe` takes the replica labels", because every sink
with a probe then names its replicas the same way, from the labels its metrics
already use, with one mechanism in core.

A replica's error keeps its class and source, and its reason gains
`replica <label>: `. A replica with no answer within
`REPLICA_PROBE_TIMEOUT`, 10 seconds from that replica's own start, fails the
probe `Retryable` as `replica <label> did not answer within 10s`. The bound
uses the runtime's timer, so a probe of many replicas starts no thread per
replica. A connector builds the probe's labels with the same function as its
replica labels, so a replica has one name in both, or uses core's
`default_replica_labels` when it sets none. Labels of another shape panic when
the probe is built, through the same check the builder applies to the
replica labels.

Per-connector text names a replica only where the connector remembers to, and it
cannot name one that never answers. A trait method or a `Display` bound adds a
second way to name a replica beside the labels, and a `Display` bound breaks
every endpoint type. A probe built by the builder leaves the connector no way to
build its own. `ThreadBound` times a step that may run on a runtime whose timer
nothing drives, such as a `connect` under `Handle::block_on`. The probe has no
such case: the runtime already bounds each sink's probe with its own timer,
`CHECK_TIMEOUT`, so a thread per replica would add up to 32 threads for no bound
the timer cannot give.
[ADR-0134](0134-a-sink-reads-ready-by-shard-and-its-check-fails-the-run-when-only-a-restart-helps.md)
keeps the timing thread for the ClickHouse requests, which also run at startup.

### Consequences

- Good, because the `sink probe failed` warning names the replica for every
  failure of a probe built by `endpoint_probe`, and for a replica that never
  answers.
- Good, because one silent replica ends the probe at 10 seconds, where it
  held its slot until the sink's 30-second bound.
- Good, because a log line and a metric name a replica the same way.
- Bad, because `endpoint_probe` takes a third argument, which breaks a
  connector that calls it.
- Bad, because a replica that answers after 10 seconds now fails the probe.
- Bad, because a label prints in a log line, so a label must never carry a
  credential. The Kafka store now refuses a `brokers` entry with userinfo for
  this reason.
- Neutral, because replicas that each answer slowly, within 10 seconds, can
  still take a probe of a large store past 30 seconds, and that error names
  only the sink.

### Confirmation

`crates/spate-core/src/sink/mod.rs`:
`a_failed_replica_is_named`, `a_silent_replica_fails_the_probe_at_its_bound`
and `probe_labels_of_another_shape_are_refused`.
`crates/spate-core/src/pipeline/tests/sink_checks.rs`:
`the_probe_warning_names_a_silent_replica`.
`crates/spate-clickhouse/tests/mock.rs`: `a_failed_probe_names_its_replica`.
`crates/spate-kafka/tests/sink_mock_cluster.rs`:
`a_failed_probe_names_its_endpoint`.
A const assert in `crates/spate-core/src/sink/mod.rs` holds
`REPLICA_PROBE_TIMEOUT` under `CHECK_TIMEOUT`, and one in
`crates/spate-kafka/src/sink/writer.rs` holds Kafka's own probe bound under
`REPLICA_PROBE_TIMEOUT`.

## More information

- Landed in the pull request that is part of
  [#2806](https://github.com/spate-etl/spate/issues/2806).
- [ADR-0134](0134-a-sink-reads-ready-by-shard-and-its-check-fails-the-run-when-only-a-restart-helps.md)
  bounds the ClickHouse re-read, which this probe does not run.
- [Custom sinks](../user/06-extending/custom-sink.mdx)
  describes `endpoint_probe` and its labels.
