---
description: "A sink check reads the ClickHouse sink's Distributed placement again while it runs, and a changed placement stops the sink and fails the run."
---

# ADR-0132 — A changed ClickHouse placement fails the run through a sink check

- **Status:** accepted
- **Date:** 2026-12-16
- **Supersedes:**
  [ADR-0096](0096-a-seeded-run-fails-back-a-unit-the-sink-abandoned.md) (in
  part: a batch a sink check abandons on a seeded feed)
- **Superseded by:**
  [ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md),
  for a cluster that lists fewer shards than the store;
  [ADR-0134](0134-a-moved-clickhouse-replica-fails-the-run-while-another-fails.md),
  for a failed request beside a replica that answers it is another shard;
  [ADR-0140](0140-a-clickhouse-re-read-reads-ready-while-every-shard-has-a-replica-that-answers.md),
  for a failed request while every shard has a replica that answers

## Context and problem statement

The ClickHouse sink reads its `Distributed` table's placement once, at
`connect`
([ADR-0131](0131-the-distributed-tables-ddl-declares-the-sinks-placement.md)).
ClickHouse reloads `remote_servers` without a restart, and a table can be
dropped and recreated while the pipeline runs. The sink then places new rows
by a placement the table no longer has, and a read pruned with
`optimize_skip_unused_shards` misses them. The store lists each replica's HTTP
URL because the cluster's native `host:port` entries are often unreachable
from the pipeline, so the sink cannot take a new shard, or a replica moved to
another shard, from the server. The question is where the sink notices a
change while it runs, and what a change does.

## Considered options

- A sink check in `spate-core`, run beside the readiness probe: a Fatal error
  stops the sink and fails the run, and any other error holds `/readyz` not
  ready. The ClickHouse sink attaches one that reads its `distributed` block
  again.
- The ClickHouse readiness probe reads the block again, and a change reports
  the sink not ready while it goes on writing.
- The ClickHouse sink reads the block on a timer of its own.
- The sink follows a weight change in place, swapping the weights the router
  holds, and reports a change to the shard count or to a replica's shard.
- Nothing changes, and the user guide says to restart after a change.

## Decision outcome

Chosen option: "A sink check in `spate-core`, run beside the readiness probe",
because a changed layout cannot be written correctly by the old one, so the
sink has to stop writing. A sink only reported not ready goes on placing rows
on the wrong shards. The probe loop already runs every sink's probe on a
cadence and owns `/readyz`, so the check runs there, with a 30-second bound of
its own, and a connector other than ClickHouse can attach one. A timer in the
sink would repeat that loop in each connector.

Every change counts: the shard count, a replica's shard, the weights, the
sharding expression, a key column's type, the table's engine, its local table
and database, and its cluster. The weights are reported too, although a
restart follows them, because a weight change re-homes keys, and following it
in place would put a swap of the router's weights on the per-record path. A
read that cannot tell, such as a failed request, a revoked grant or a cluster
the endpoint no longer lists, holds readiness, and the sink goes on writing by
the placement it has.

On a seeded feed
([ADR-0096](0096-a-seeded-run-fails-back-a-unit-the-sink-abandoned.md)), a
batch the check abandons fails the run, and no unit fails back. Each later
batch of the run would be abandoned too, so failing back its units would read
each one again into the same refusal before dead-lettering it.

### Consequences

- Good, because a sink stops misplacing rows within one probe round and the
  write in progress, and the error names what changed, with the old and new
  values.
- Good, because the router's per-record path is unchanged.
- Good, because a revoked grant or an unreachable endpoint holds readiness
  without stopping the sink.
- Bad, because each round sends up to 11 queries to the endpoint and one to
  each replica of the store, each one under `startup_timeout`. A round runs
  every 30 seconds, and every 5 seconds while the probe fails or the check
  cannot tell.
- Bad, because a weight change, which a restart follows, still fails the run.
- Bad, because rows written between a change and the round that reads it
  follow the old placement.
- Bad, because a server upgrade that prints `engine_full` or a column type
  differently reads as a change.
- Bad, because a seeded run that a check stops ends `Failed`, and the code
  that seeded the feed reads every unit as failed, including those the sink
  wrote.

### Confirmation

`crates/spate-core/src/pipeline/tests.rs`:
`a_fatal_check_refuses_its_sink_for_the_rest_of_the_run`,
`a_check_that_cannot_tell_holds_readiness_until_it_passes` and
`a_check_that_never_answers_holds_its_sink_and_not_the_probe`.
`crates/spate-clickhouse/tests/mock.rs` holds one test per change and per read
that cannot tell.
`crates/spate-clickhouse/tests/container/distributed_placement.rs`:
`a_reloaded_weight_change_fails_the_check`,
`a_recreated_table_with_another_expression_fails_the_check` and
`a_revoked_key_column_grant_cannot_tell`, run on each ClickHouse release
lane.

## More information

- Landed in the pull requests that close
  [#2761](https://github.com/spate-etl/spate/issues/2761), the first of which
  adds the sink check to `spate-core`.
- [ADR-0131](0131-the-distributed-tables-ddl-declares-the-sinks-placement.md)
  still declares the placement. Its consequence that the sink reads the
  cluster once no longer holds: a change fails the run, and the restart reads
  the new placement.
- [ADR-0096](0096-a-seeded-run-fails-back-a-unit-the-sink-abandoned.md) still
  holds for a batch abandoned after a write error.
- [ClickHouse Distributed parity](../user-guide/04-connectors/sinks/clickhouse/distributed-parity.mdx)
  describes what the check reads and what counts as a change.
