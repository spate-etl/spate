---
description: "A ClickHouse cluster listing fewer shards than the store fails the run when every replica agrees, else after 5 minutes. ADR-0140 drops the readiness hold."
---

# ADR-0133 — A ClickHouse cluster listing fewer shards holds readiness for a bound

- **Status:** accepted
- **Date:** 2026-12-16
- **Supersedes:**
  [ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)
  (in part: a cluster that lists fewer shards than the store)
- **Superseded by:**
  [ADR-0140](0140-a-sink-check-that-cannot-tell-leaves-readyz-alone.md)
  (in part: a cluster listing fewer shards holds readiness within its bound)

## Context and problem statement

ADR-0132 makes a changed shard count fail the run when the ClickHouse sink's
check reads its `distributed` block again. Under ClickHouse cluster discovery,
each node registers itself in Keeper with an ephemeral node, and
`system.clusters` numbers the shards from the nodes registered. A shard whose
only node stops or restarts therefore drops out of the listing until the node
registers again, and a restarted node can answer HTTP before it registers. A
routine restart of such a node failed the run. `system.clusters` has no column
that marks a discovery cluster, so the check cannot treat discovery clusters
apart from static ones.

## Considered options

- A restart fails the run, as ADR-0132 decided, and the user guide says so.
- Any re-read that lists fewer shards than the store holds readiness.
- Fewer shards fail the run only when every replica of the store lists that
  same count. Otherwise the re-read holds readiness.
- The same, and the run fails once the lower count has lasted past a fixed
  bound.
- Only a replica that fails or lists no rows holds readiness. A replica that
  lists another count fails the run at once.

## Decision outcome

Chosen option: "The same, and the run fails once the lower count has lasted
past a fixed bound", because it is the only option that both lets a restart
pass and fails the run for every shape of a removed shard.

Agreement alone leaves one removal holding readiness indefinitely: a shard
removed from `remote_servers` on the other nodes while its own server stays up
with its old config. That server lists the old count, so the replicas never
agree. Writes to that server still succeed, so nothing stalls, and the sink
places rows by the old count. The bound ends that case. Failing the run on any
non-zero count that differs would fail it in the moment between a restarted
node registering and the endpoint listing it again.

The bound is 5 minutes, a constant with no configuration key. A re-read that
finds as many shards as the store clears the time the lower count was first
seen, so each step of a rolling restart has its own bound when a re-read lands
between two steps. The time starts before the replicas are asked, and a
re-read past the bound fails the run without asking them, so a replica that
never answers cannot keep the bound from ending.

### Consequences

- Good, because a discovery node that restarts within 5 minutes holds
  readiness and fails nothing.
- Good, because every lower count still fails the run, within 5 minutes and
  one probe round.
- Good, because the check needs no way to tell a discovery cluster from a
  static one, and adds no configuration key.
- Bad, because rows written while a removed shard is held follow the old
  placement, for up to 5 minutes and one round.
- Bad, because a restart that takes longer than 5 minutes fails the run, and
  the next run's `connect` refuses the store until the node is back.
- Bad, because restarts with no re-read between them that finds every shard
  count as one restart toward the bound.
- Bad, because the check keeps state from one round to the next.
- Bad, because a round that finds fewer shards within the bound asks each
  replica of the store before it decides.

### Confirmation

`crates/spate-clickhouse/tests/mock.rs`: one test per answer a replica can
give while the cluster lists fewer shards, and
`fewer_shards_are_refused_at_connect`.
`crates/spate-clickhouse/src/config.rs`:
`fewer_shards_fail_the_check_once_past_the_bound`,
`a_passing_round_restarts_the_bound`,
`a_rolling_restart_holds_each_node_to_its_own_bound`,
`the_bound_starts_before_a_silent_replica_is_asked`,
`a_round_that_reads_no_count_keeps_the_bound` and
`only_fewer_shards_start_the_bound`.
`crates/spate-clickhouse/tests/container/distributed_discovery.rs`:
`a_restarted_discovery_node_holds_readiness` and
`a_rolling_restart_holds_each_discovery_node_to_its_own_bound`, run on each
ClickHouse release lane.

## Evidence

A restarted discovery node refused HTTP for 0.4 to 0.7 seconds after its
container's start returned. In 4 of 9 restarts it then answered with no rows for
the cluster for 26 to 46 milliseconds, while the other node still listed one
shard. In every restart both nodes then listed both shards at the same poll,
0.43 to 0.74 seconds after the container's start returned. Spike-measured on the
`lts`, `lts-previous` and `stable` ClickHouse lanes, three restarts each, by a
probe the repository does not carry. It polled `system.clusters` about every 20
milliseconds, so a shorter state can be missed. It restarted only the node that
was not the check's endpoint, and stopped each node gracefully.

## More information

- Landed in the pull request that closes
  [#2781](https://github.com/spate-etl/spate/issues/2781).
- [ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)
  still decides every other change the check reads.
- [ClickHouse Distributed parity](../user-guide/04-connectors/sinks/clickhouse/distributed-parity.mdx)
  describes what the check reads and what fails the run.
