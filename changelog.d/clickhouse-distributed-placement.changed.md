**Breaking:** **The ClickHouse shard router places rows by the Distributed table's sharding expression** (`spate-clickhouse`)

The ClickHouse sink section takes a `distributed` block that names a `Distributed` table, with an optional `endpoint`. `ClickHouseSinkBuilder::connect` reads the table's sharding expression, its cluster's shard weights and its key columns' types from the server. `ClickHouseSink::router::<F>()` then places each row on the shard that the table places it on. The router reads the key columns from the row's `Serialize` output, so it needs no key extractor. In previous versions the router always hashed one extracted key with `xxHash64`, and the opt-in `distributed_check` block compared the table's sharding expression with configured text. A table sharded by any other expression, such as `cityHash64(name)`, passed that check while its rows went to the wrong shards, so a read with `optimize_skip_unused_shards` could miss rows.

The router reproduces a bare integer column, `intHash64`, `xxHash64` and `cityHash64` over up to 8 columns, and `rand()`. `connect` refuses any other expression, a key column of a type the expression form does not take, a `Nullable` key column, and a bare `Int8` or `Int16` column. It also refuses a `Distributed` table over a table other than the sink's.

To migrate:

- Replace the `distributed_check` block with `distributed: { table: <Distributed table> }`. Its `cluster`, `sharding_key` and `sharding_expr` keys are gone, because the sink reads them from the table. `distributed_check.endpoint` becomes `distributed.endpoint`.
- Remove `weight` from each of the store's `shards`. The sink reads each shard's weight from `system.clusters`, where a weight of 0 is accepted.
- Replace `sink.router(extractor)` with `sink.router::<F>()`, which returns a `Result`. `ShardKey`, `KeyExtractor`, `ClickHouseDistributedRouter::new`, `ClickHouseDistributedRouter::hash_key`, `ClickHouseSinkBuilder::router`, `ClickHouseShardSection::weight` and `ClickHouseDistributedCheckSection` are removed. A sink that has no `Distributed` table routes with `KeyHashRouter`.
- `DistributedCheckError` is renamed `DistributedError`.
- Grant `SELECT ON system.clusters` and `SHOW COLUMNS` on the `Distributed` table. When the table's cluster argument holds a macro such as `'{cluster}'`, ClickHouse 26.11 also needs `SELECT ON system.macros`.

A change to the cluster's shards or weights takes effect when the pipeline restarts.
