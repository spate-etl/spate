---
description: "A ClickHouse re-read asks every replica at once within the 30-second check round, and a moved replica holds readiness for 5 minutes while the endpoint is down."
---

# ADR-0136 — A ClickHouse re-read ends within the check round, and a moved replica waits for the endpoint

- **Status:** accepted
- **Date:** 2026-12-17
- **Supersedes:**
  [ADR-0134](0134-a-moved-clickhouse-replica-fails-the-run-while-another-fails.md)
  (in part: replicas asked one at a time, and a replica that names another
  shard while the endpoint does not answer failing the run at once)
- **Superseded by:**
  [ADR-0137](0137-a-clickhouse-sink-asks-its-replicas-up-to-32-at-once.md)
  (in part: one request and one timing thread per replica at once with no
  cap, `connect` and a short round asking one at a time, and a swap behind a
  silent node failing the run in its first round),
  [ADR-0140](0140-a-clickhouse-re-read-reads-ready-while-every-shard-has-a-replica-that-answers.md)
  (in part: an endpoint request that needs more than its share holding
  readiness)

## Context and problem statement

The ClickHouse sink's check reads the `Distributed` placement again from the
block's endpoint, then asks each replica of the store which shard it is
([ADR-0134](0134-a-moved-clickhouse-replica-fails-the-run-while-another-fails.md)).
The core ends each check round at `spate_core::sink::CHECK_TIMEOUT`, 30
seconds. Each request of a re-read took up to `startup_timeout`, also 30
seconds by default, and the replicas were asked one at a time. A node that
left behind an address that takes requests and never answers spent the whole
round, so a swap behind it was never judged. While the endpoint does not
answer, a replica that names another shard failed the run on its own listing,
which the endpoint never confirmed. A replica can list the cluster as it was
while the endpoint restarts.

## Considered options

- Bound each request by `startup_timeout` only, and say in the user guide that
  a silent node holds readiness.
- Bound each request by the sooner of `startup_timeout` and its share of the
  round, and keep asking the replicas one at a time.
- Bound each request by the sooner of `startup_timeout` and its share of the
  round, and ask the replicas at once.
- For a replica that names another shard while the endpoint does not answer:
  fail the run at once, as ADR-0134 decided.
- For that replica: hold readiness, and fail the run once it has lasted longer
  than the 5 minutes a restarting node is given.
- For that replica: hold readiness until another replica confirms it.

## Decision outcome

Chosen options: "the sooner of `startup_timeout` and its share, asked at
once", and "hold readiness, then fail after 5 minutes".

A re-read splits the round into thirds from its start. Requests to the
endpoint end by 10 seconds, and requests to the replicas by 20 seconds. The
last third leaves room for the judgement and the lateness of the timing
thread. Each share applies with `startup_timeout` off too. A replicated shard
that leaves has two or more silent hosts, so one at a time, even with shares,
would spend the replicas' share on the first and never ask the rest.

`connect` keeps asking one at a time and stopping at the first failure, since
it refuses the store on any failure. A round that finds fewer shards than the
store also asks one at a time, as
[ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md)
bounds it, within the replicas' share.

The hold reuses the 5 minutes of ADR-0133. Only a round where the endpoint
answers starts the count again. The round that starts a hold logs one
warning, since the core logs only the first round of a failing streak, and
that round is usually the endpoint's plain failure. Waiting for a second
replica to confirm would never end in a store with one replica per shard.

### Consequences

- Good, because a swap behind a node that never answers fails the run in its
  first round when the endpoint answers.
- Good, because each re-read ends within the core's round whatever
  `startup_timeout` is set to, so the check keeps running.
- Good, because a replica that lists the cluster as it was while the
  endpoint restarts no longer fails the run.
- Bad, because a real swap behind a departed or silent endpoint goes on
  writing by the old placement for up to 5 minutes, where ADR-0134 failed the
  run in one round.
- Bad, because a request that needs more than its share, such as a slow
  endpoint chain, now cannot tell where a `startup_timeout` above 10 seconds
  would have let it finish.
- Bad, because a round starts one request and one timing thread per replica
  at once, with no cap but the store's own size.
- Neutral, because a node that takes the departed endpoint's address without
  the table answers that the table is gone, which starts the count again each
  round, so that hold does not end until the store is updated.

### Confirmation

`crates/spate-clickhouse/src/http.rs`:
`a_reread_request_ends_at_the_sooner_bound`.
`crates/spate-clickhouse/src/config.rs`:
`a_silent_replica_holds_no_other_from_the_round`,
`a_silent_replica_holds_no_other_without_the_endpoint`,
`a_silent_endpoint_ends_at_its_share` and
`a_silent_replica_ends_at_its_share_while_shards_are_missing`.
`crates/spate-clickhouse/tests/mock.rs`:
`a_moved_replica_holds_while_the_endpoint_does_not_answer`,
`a_moved_replica_fails_the_run_once_held_past_five_minutes`,
`rounds_without_the_endpoint_keep_the_count`,
`a_round_the_endpoint_answers_clears_the_count`,
`a_short_round_the_endpoint_answers_clears_the_count` and
`a_moved_replica_warns_when_it_is_found`.
`crates/spate-clickhouse/tests/container/distributed_discovery.rs`:
`a_swap_behind_a_silent_node_fails_the_run`,
`a_swap_behind_a_silent_endpoint_holds` and
`a_swap_behind_a_departed_endpoint_fails_the_run`, run on each ClickHouse
release lane.

## Evidence

Before this change, the two swaps of ADR-0134 with the node that left behind
an address that takes requests and never answers, each round ended at 30
seconds as the core ends it, ended every round with the check not answering,
until `spate_test::HANG`. Each ran once on the `lts` lane, by a probe the
repository does not carry. With `startup_timeout: 10s`, each failed the run in
its first round.

## More information

- Landed in the pull request that closes
  [#2790](https://github.com/spate-etl/spate/issues/2790).
- [ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)
  still decides every other change the check reads,
  [ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md)
  a cluster that lists fewer shards, and ADR-0134 that every replica is asked
  after one fails and the endpoint's fallback.
- [ClickHouse Distributed parity](../user-guide/04-connectors/sinks/clickhouse/distributed-parity.mdx)
  describes what the check reads and what fails the run.
