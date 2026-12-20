---
description: "A ClickHouse replica that answers it is another shard fails the run while another replica or the endpoint does not answer."
---

# ADR-0134 — A moved ClickHouse replica fails the run while another fails

- **Status:** accepted
- **Date:** 2026-12-17
- **Supersedes:**
  [ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)
  (in part: a failed request holds readiness whatever else a round reads, and
  the requests a round sends)
- **Superseded by:**
  [ADR-0136](0136-a-clickhouse-re-read-ends-within-the-check-round.md) (in
  part: replicas asked one at a time, and a replica that names another shard
  while the endpoint does not answer failing the run at once),
  [ADR-0137](0137-a-clickhouse-sink-asks-its-replicas-up-to-32-at-once.md)
  (in part: a replica that names another shard failing the run while any
  number of others do not answer, and `connect` and a short round stopping at
  the first failed replica with no other asked),
  [ADR-0140](0140-a-clickhouse-re-read-reads-ready-while-every-shard-has-a-replica-that-answers.md)
  (in part: a failed request with no moved replica holding readiness)

## Context and problem statement

The ClickHouse sink's check reads the `Distributed` placement again from the
block's endpoint, then asks each replica of the store which shard it is
([ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)).
A failed request held readiness and ended the round. Under cluster discovery,
a shard whose only node leaves while a node joins with another `<shard>` can
leave the cluster listing as many shards as the store, numbered in a new
order. The node that left fails every request, so no round read the replica
that moved, and rows went on following the old placement with no bound. When
the node that left was the endpoint, the round ended at its first request. The
`Distributed` table may live on a front node outside the store, so a replica
may hold no such table.

## Considered options

- A failed request holds readiness, as ADR-0132 decided, and the user guide
  says so.
- Ask every replica even after one fails, one at a time, and fail the run on
  a replica that answers it is another shard.
- Ask every replica at once, and judge each answer as it lands.
- The second option, and while the endpoint does not answer, read the whole
  block again from the next replica of the store.
- The second option, and while the endpoint does not answer, ask each replica
  for its own listing of the cluster `connect` read, and fail the run on one
  that lists the same weights and names another shard than its place.

## Decision outcome

Chosen option: "The second option, and while the endpoint does not answer, ask
each replica for its own listing", because it fails the run on a renumbered
replica whichever node left, and it reads from a replica only what `connect`
already asked each replica for.

Asking at once would also reach a replica behind one that never answers, but
it adds a pattern the crate's other replica loops do not use. Reading the
whole block from a replica would fail the run on a routine restart of a front
node endpoint, where a replica's table is missing or defined differently, and
a replica listing fewer shards would start the 5-minute bound of
[ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md)
for an endpoint that is only down.

`connect` keeps stopping at the first replica that fails, since it refuses
the store on any failure, and so does a round that finds fewer shards than
the store, since ADR-0133 bounds it.

### Consequences

- Good, because a renumbered replica fails the run while the node that left
  refuses requests, including when that node was the endpoint.
- Good, because a failed request with no moved replica still holds readiness,
  and its error stays the round's source.
- Good, because the endpoint's fallback needs no grant beyond `SELECT ON
  system.clusters`, which every replica already has.
- Bad, because a request that goes unanswered waits up to `startup_timeout`,
  30 seconds by default, which is the whole round. A node that left behind an
  address that drops requests still holds readiness until the store is
  updated.
- Bad, because a replica whose own `remote_servers` drifts after the last
  read that completed, `connect` included, can fail the run while the
  endpoint does not answer.
- Bad, because a round with a failed request now asks every replica of the
  store, where ADR-0132's round ended at its first failure.
- Neutral, because a swap that moves no remaining replica, such as a new
  `<shard>` that sorts into the place of the node that left, holds readiness
  as any shard with no replica answering does.

### Confirmation

`crates/spate-clickhouse/tests/mock.rs`:
`a_moved_replica_fails_the_check_beside_a_failed_one`,
`a_moved_replica_after_a_failed_one_fails_the_check`,
`a_moved_replica_fails_the_check_while_the_endpoint_does_not_answer`,
`a_drifted_replica_is_not_asked_without_the_endpoint`,
`connect_stops_at_the_first_failed_replica` and
`fewer_shards_stop_at_the_first_failed_replica`.
`crates/spate-clickhouse/tests/container/distributed_discovery.rs`:
`a_shard_swapped_under_the_store_fails_the_run` and
`a_swap_behind_a_departed_endpoint_fails_the_run`, run on each ClickHouse
release lane.

## Evidence

Before this change, a container test with a discovery shard swapped under the
store held readiness for every round of 20 seconds, between 1,330 and 3,327
rounds, on the `lts`, `lts-previous` and `stable` ClickHouse lanes: once with
the replica that moved first in the store, once with the node that left as the
endpoint. Each ran once per lane, by a probe the repository does not carry. In
each run the node that left refused its requests through a relay; no run
covered an address that drops them. The two container tests above fail on the
`lts` lane without this change, each holding readiness until
`spate_test::HANG`.

## More information

- Landed in the pull request that closes
  [#2784](https://github.com/spate-etl/spate/issues/2784).
- [ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)
  still decides every other change the check reads, and
  [ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md)
  a cluster that lists fewer shards.
- [ClickHouse Distributed parity](../user-guide/04-connectors/sinks/clickhouse/distributed-parity.mdx)
  describes what the check reads and what fails the run.
