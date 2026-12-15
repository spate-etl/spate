**Breaking:** **The ClickHouse sink refuses a store listed out of the cluster's shard order** (`spate-clickhouse`)

With a `distributed` block, `ClickHouseSinkBuilder::connect` asks each replica of the store which shard of the cluster it is. Each replica reads `system.clusters` on its own server, where ClickHouse marks the server's own entries with `is_local`. A replica that names only other shards than its place in the store's `shards` fails `connect` with an error of kind `Refused`, naming the store shard, the replica and the `shard_num` it answered. In previous versions the sink compared replica hostnames with the cluster and only logged a warning, so a store listed out of order started and placed rows on shards other than the ones a pruned read looks at.

Some replicas cannot tell which shard they are, such as a replica behind a virtual IP or a port mapping, or one whose own cluster entry carries a `default_database`. For a shard that no replica confirms, the sink still compares hostnames and logs the warning, which quotes at most four shard numbers. A replica whose server lists the cluster differently from the `distributed.endpoint` server logs a warning of its own.

To migrate:

- Grant `SELECT ON system.clusters` on every replica of the store, as well as on the `distributed.endpoint` server. Without the grant, `connect` fails with an error of kind `Refused` that names it.
- List the store's `shards` in the cluster's `remote_servers` order.
