---
description: "A sink reads ready while every shard has a replica that answers its probe, reported mid-round through a ProbeRound. ADR-0140 narrows it."
---

# ADR-0139 — A sink reads ready while every shard has a replica that answers

- **Status:** accepted
- **Date:** 2026-12-19
- **Supersedes:**
  [ADR-0138](0138-a-sinks-probe-names-and-bounds-each-replica.md)
  (in part: a silent replica failing the probe at 10 seconds, and the
  `sink probe failed` warning naming a failed replica each round)
- **Superseded by:**
  [ADR-0140](0140-a-sink-check-that-cannot-tell-leaves-readyz-alone.md)
  (in part: the placement re-read holds `/readyz` on its own condition)

## Context and problem statement

A sink's readiness probe, built by `spate_core::sink::endpoint_probe`, passed
only while every replica of every shard answered, and its first failure ended
the probe. The sink's write path asks less: a shard counts as healthy while one
of its replicas has a closed breaker. One replica down out of three in a shard
therefore held `/readyz` at 503 while the store took every write. For a
pipeline pod, readiness gates a rolling update's count of available pods and a
disruption budget's count of healthy pods, so one replica down stalled deploys
and node drains. The pipeline runtime probed the sinks one after another, and
set readiness once per round, when the last sink's probe ended.

## Considered options

- Keep every replica, as before, with each replica named and bounded.
- Every shard has a replica that answers, with the failed replicas logged.
- The same rule, with a degraded `/readyz` body naming each failed replica
  while it answers 200.
- Readiness from the breakers' shard health, with the probe only before the
  first write and while the source is idle.

For the rule chosen, how a probe tells the runtime it has covered every shard
before its last replica answers:

- The probe keeps its `Fn() -> Result` shape, and the runtime reads coverage
  only when the round ends.
- The probe returns once every shard is covered, and asks the rest in a task
  it leaves behind.
- The runtime hands each round a handle, `ProbeRound`, which the probe calls
  as it covers every shard, loses a shard, or hears from a replica.

## Decision outcome

Chosen option: "every shard has a replica that answers", because it is the
rule the write path already follows, so `/readyz` reads not ready exactly when
some shard's rows cannot be written. The handle carries it, because readiness
then changes as soon as a round knows the answer, and the round still ends
inside the probe task.

`endpoint_probe` asks every replica each round, up to `REPLICAS_AT_ONCE` (32)
at a time, and keeps every answer. It calls `ProbeRound::covered` once every
shard has a replica that answered, and `ProbeRound::uncovered` once a shard has
no replica left. The round ends `Ok` when every shard is covered. Otherwise it
ends with the error of the last replica to fail in the first shard with no
answer, its class and source kept. A shard with no replica fails the round
`Fatal`, since the builder refuses such a topology only after `into_parts` has
built the probe.

The runtime runs every sink's round at once, each under `CHECK_TIMEOUT` (30
seconds). The sinks read connected once every sink has covered, and not
connected once any sink loses a shard. At the round's end they read connected
when every sink ended `Ok` or had covered before its bound. A probe that never
calls the handle counts as covered when it ends `Ok`, so a hand-written probe
keeps its meaning. `ProbeRound::unreported` runs a probe outside a pipeline.

Each replica's probe ends at 10 seconds, so a silent replica holds its place for
10 seconds at most. A round fits three of those waits in each of its 32 places,
so one round gets past at most 96 replicas that never answer. The probe
remembers each replica's last answer and asks first the replicas that answered,
then those not yet asked, then those that failed from where the last round
stopped. Each shard starts at the replica that answered first for it in the last
round, and a shard with no answer starts one replica further on. An outage of
more than 96 replicas that takes the same replica index in every shard costs a
round for each index it takes, on a running pod and a starting pod alike,
however many shards the store has. One that takes a different index in
different shards can cost more rounds, since a shard the cut-off round never
reached also moves one replica on, and that can be its own silent replica.

The runtime logs a replica at `WARN` when it starts failing and at `INFO` when
it answers again, with the sink, the shard and the replica's label. The probe
does not write `spate_sink_replica_healthy`: INV-10 gives each gauge series one
owner, and that owner is the breaker. The degraded body adds a second state an
orchestrator does not read. The breakers' state says nothing before the first
write or while the source is idle, so the probe is still needed there. A probe
that returns early leaves requests running into the next round and into a test
that has moved on.

### Consequences

- Good, because one replica down keeps the pod ready while its shard has
  another replica, so deploys and drains proceed while the sink writes.
- Good, because readiness turns on as soon as every shard has an answer,
  without waiting on a silent replica.
- Good, because a lost shard turns readiness off at once, before the round
  ends.
- Good, because a failed replica of a shard that another replica covers is
  named once when it starts failing, where `sink probe failed` named it every
  round. A shard with no replica that answers still fails the round, and
  `sink probe failed` logs each such round. It names the shard when the round
  ends before its 30-second bound, and only the sink when the bound cuts it
  off.
- Bad, because `SinkProbeFn` takes a `ProbeRound`, which breaks every probe
  closure and every caller.
- Bad, because the sinks' probes run at once, so a pipeline with `n` sinks
  holds up to `32 × n` probe requests in flight, and one blocking thread per
  Kafka sink, where it held 32 in total.
- Bad, because `spate_sink_replica_healthy` follows writes only, so a replica
  that no write reaches shows its failure in a log line and nowhere else.
- Bad, because the rule does not consider `insert_quorum`: a shard with one
  replica that answers reads ready whatever quorum its inserts ask for.
- Neutral, because a ClickHouse sink with a `distributed` block still needs
  every replica for its placement re-read, which holds `/readyz` on its own
  condition until that re-read changes.

### Confirmation

`crates/spate-core/src/sink/probe/tests.rs`:
`a_failing_replica_of_a_covered_shard_passes`,
`a_shard_with_no_replica_that_answers_fails_the_round`,
`a_lost_shard_is_told_before_the_round_ends`,
`a_silent_replica_holds_no_readiness`,
`a_shard_with_no_replica_fails_the_round`,
`a_round_asks_past_a_silent_replica_index`,
`a_shard_starts_at_its_first_answer`,
`a_round_resumes_the_failed_replicas_where_the_last_stopped` and
`a_round_that_reaches_no_failed_replica_keeps_the_resume_point`.
`a_failing_replica_of_a_covered_shard_passes` and
`a_silent_replica_fails_at_its_bound` replace ADR-0138's
`a_failed_replica_is_named` and `a_silent_replica_fails_the_probe_at_its_bound`,
and `probe_labels_of_another_shape_are_refused` moves to this file.
`crates/spate-core/src/pipeline/tests.rs`:
`the_sinks_are_ready_once_every_sink_is_covered`,
`a_lost_shard_clears_readiness_at_once`,
`a_covered_round_cut_off_at_its_bound_stays_ready`,
`a_covered_round_that_ends_in_error_is_not_ready`,
`a_failing_replica_logs_on_change`,
`a_replica_a_round_does_not_reach_keeps_its_state`,
`a_zone_of_answering_replicas_going_silent_costs_one_round` and
`a_probe_that_panics_after_covering_is_not_ready`.

## More information

- Landed in the pull request that is part of
  [#2807](https://github.com/spate-etl/spate/issues/2807).
- [ADR-0138](0138-a-sinks-probe-names-and-bounds-each-replica.md) names and
  bounds each replica, which this record keeps.
- [ADR-0137](0137-a-clickhouse-sink-asks-its-replicas-up-to-32-at-once.md)
  sets the cap of 32 at a time.
- [Docker, probes and the admin server](../user-guide/05-deployment/docker.mdx#probes-and-the-admin-server)
  describes what `/readyz` reports.
