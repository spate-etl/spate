---
description: "The ClickHouse sink reads shard placement from the Distributed table's DDL and cluster at connect, and the router reads keys through Serialize."
---

# ADR-0131 — The `Distributed` table's DDL declares the ClickHouse sink's shard placement, and the router reads keys through `Serialize`

- **Status:** accepted
- **Date:** 2026-12-14
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

The ClickHouse sink's `ClickHouseDistributedRouter` places each row on the
shard a `Distributed` table would, so a read through that table can prune
shards. The placement was declared in three places that nothing kept equal: a
Rust key extractor that chose the key's width by hand, the store's per-shard
`weight`, and an opt-in `distributed_check` block that compared the table's
sharding expression with configured text. The router always hashed with
`xxHash64`, so a table sharded by `cityHash64(name)` passed the check while
its rows went to the wrong shards. The question is where the placement is
declared, and how the router gets each key's value from a row.

## Considered options

- The table's DDL and its cluster declare the placement, read at `connect`,
  and the router writes each key with the encoder's writer for its column
  while it walks the row's `Serialize` output
- The configuration declares the key, the hash and the weights, and `connect`
  checks them against the DDL
- A derive-generated accessor per field returns each key value, typed by the
  DDL
- The router checks each key value's shape with the schema probe the first
  record uses, then hashes it

## Decision outcome

Chosen option: "the table's DDL and its cluster declare the placement",
because the server already holds the one declaration that decides where
ClickHouse puts a row, and reading it leaves nothing to drift. `connect` reads
the sharding expression from `system.tables`, each shard's weight from
`system.clusters`, and each key column's type from the table's
`system.columns`. It refuses an expression, a column type or a cluster the
router cannot reproduce.

The router writes each key with the serializer that writes the insert, so
the bytes it hashes are the bytes ClickHouse hashes, written in one place.
Fields that are not keys are skipped unserialized. A key whose bytes do not
fit its column's width goes to shard 0, and the encoder handles the record as
it would without the router.

Configured placement with a check was set aside because it keeps two
declarations of one fact and asks every deployment to write the second. A
derive-generated accessor would add a public type per key kind to the derive
and a second statement of each column's byte layout. The schema probe builds a
heap-allocated shape for a newtype, a tuple or a fixed array on every call, and
the route runs for every record.

The weights move off the store. No other connector's shard configuration
carries a weight, so the change stays inside `spate-clickhouse`.

### Consequences

- Good, because a sink whose router would misplace rows fails `connect`, with
  an error that names the table, column, type, macro or grant.
- Good, because `intHash64`, `cityHash64`, several key columns, a bare integer
  column and `rand()` place as ClickHouse places them.
- Good, because any field type the encoder accepts for a key column works as
  a key, a newtype or a `uuid::Uuid` included, with no extractor to write.
- Bad, because `connect` sends up to 11 queries for the block and needs
  `SELECT ON system.clusters`, `SHOW COLUMNS` on the table, and on ClickHouse
  26.11 `SELECT ON system.macros` for a cluster named by a macro.
- Bad, because the sink reads the cluster once. A shard or weight change takes
  a restart, and until then new rows follow the old weights.
- Bad, because the crate carries a port of CityHash64 v1.0.2, held to
  ClickHouse's output by a container suite on each supported release.
- Bad, because a bare `Int8` or `Int16` sharding column is refused although
  ClickHouse accepts one, since ClickHouse places a negative value of these
  types on a shard its pruned reads do not look at.
- Bad, because the store's `weight` key, the `distributed_check` block,
  `ShardKey` and the extractor API are removed, a break for every user of the
  router.

### Confirmation

`crates/spate-clickhouse/tests/container/hash_oracle.rs` checks the router's
`xxHash64`, `cityHash64` and `intHash64` against the server for every accepted
key type, under both wire formats.
`crates/spate-clickhouse/tests/container/distributed_placement.rs` checks
every row's `_shard_num` against the router at three weight splits. CI runs
both on each ClickHouse release lane. `crates/spate-clickhouse/tests/mock.rs`
holds the refusals and the encoder's handling of a key the router cannot read.

## Evidence

A negative bare `Int8` key inserted through a `Distributed` table on
ClickHouse 26.8.51.4 landed on one shard, while a read pruned with
`optimize_skip_unused_shards = 1` looked on another and counted 0 rows; the
same read without pruning counted 1. Probe run by hand; no committed rig.

## More information

- Landed in the pull request that closes
  [#2746](https://github.com/spate-etl/spate/issues/2746) and
  [#2745](https://github.com/spate-etl/spate/issues/2745).
- [ADR-0006](0006-per-shard-sink-workers.md) chose the routing seam the router
  plugs into.
- [ClickHouse Distributed parity](../user/04-connectors/sinks/clickhouse/distributed-parity.mdx)
  describes the `distributed` block and the expressions and types the router
  reproduces, and
  [Permissions](../user/04-connectors/sinks/clickhouse/README.mdx#permissions)
  lists the grants.
