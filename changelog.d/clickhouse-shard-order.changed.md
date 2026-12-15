**Breaking:** **The ClickHouse sink refuses a store listed out of the cluster's shard order** (`spate-clickhouse`)

With a `distributed` block, `ClickHouseSinkBuilder::connect` asks each replica of the store which shard of the cluster it is. Each replica reads `system.clusters` on its own server, where ClickHouse marks the server's own entries with `is_local`. A replica that names only other shards than its place in the store's `shards` fails `connect` with an error of kind `Refused`, naming the store shard, the replica and the `shard_num` it answered. This refusal applies only to a cluster with no `default_database` on any entry. In previous versions the sink compared replica hostnames with the cluster and only logged a warning, so a store listed out of order started and placed rows on shards other than the ones a pruned read looks at.

ClickHouse marks a cluster entry as the server's own only when the entry's host resolves to an address on that server, its port is the server's TCP port, and it has no `default_database`. A replica whose entry fails any of these cannot tell which shard it is. In a cluster with any `default_database` entry, a replica can miss its own entry, so a replica there that names another shard leaves its shard unconfirmed. For a shard that no replica confirms, the sink still compares hostnames and logs the warning, which quotes at most four shard numbers. A replica whose server lists the cluster differently from the `distributed.endpoint` server logs a warning of its own.

To migrate:

- Grant `SELECT ON system.clusters` on every replica of the store, as well as on the `distributed.endpoint` server. Without the grant, `connect` fails with an error of kind `Refused` that names it.
- List the store's `shards` in the cluster's `remote_servers` order.
