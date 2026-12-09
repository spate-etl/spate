**Breaking:** **The ClickHouse sink reads its cluster and login from a `clickhouse` store** (`spate-clickhouse`)

A `clickhouse` store under `stores:` holds a ClickHouse cluster's connection: `shards`, `username`, `password` and `tls`. The ClickHouse sink section names the store with `store:` beside `clickhouse:`, and several sinks can name one store. A section that names no store, or a store of another kind, fails with an error at `<section>.store`. `shards`, `username`, `password` and `tls` are no longer keys of the `clickhouse:` body, and a body that keeps one fails at load as an unknown field. Move the connection into a store:

```yaml
# before
sink:
  clickhouse:
    table: orders
    database: analytics
    shards:
      - replicas: ["https://ch-0-0:8443", "https://ch-0-1:8443"]
    username: spate
    password: "${CLICKHOUSE_PASSWORD}"
    tls: { root_ca: /etc/spate/clickhouse-ca.pem }

# after
stores:
  warehouse:
    clickhouse:
      shards:
        - replicas: ["https://ch-0-0:8443", "https://ch-0-1:8443"]
      username: spate
      password: "${CLICKHOUSE_PASSWORD}"
      tls: { root_ca: /etc/spate/clickhouse-ca.pem }
sink:
  store: warehouse
  clickhouse:
    table: orders
    database: analytics
```

`database` stays in the sink's body. The sink's `settings` refuses `user` and `password` in any case, such as `USER`, at `<section>.clickhouse`, because ClickHouse reads either as a login. In previous versions `settings` passed them to the server, and a `settings.password` with an `http://` replica logged a warning.

A store's errors start at `stores.<name>.clickhouse`, such as `stores.warehouse.clickhouse.shards: must not be empty`. `tls.root_ca` is refused when no replica in the store is `https://`, whatever a sink's `distributed_check.endpoint` is. In previous versions an `https://` endpoint was enough. The warning for a `password` sent over `http://` names the store's position, such as `stores.warehouse.clickhouse.password`, and each sink that reads the store logs its own. A `distributed_check` whose cluster has another number of shards than the store fails with ``the store has 2 shard(s) but cluster `prod` has 3``, where it read `the sink config has`. A weight mismatch names the `store shard`, where it named the `config shard`.

In code, `ClickHouseStoreConfig` is exported from the crate root and from `spate::clickhouse`. Build one with `ClickHouseStoreConfig::new(shards)`, or read a `stores:` entry with `ClickHouseStoreConfig::from_component_config`. `ClickHouseSinkBuilder::new(config, store)` takes the store, and reports its errors under `clickhouse`, such as `clickhouse.shards`. `ClickHouseSinkConfig::new(table)` no longer takes the shards, and `ClickHouseSinkConfig` no longer has the `shards`, `username`, `password` and `tls` fields. `ClickHouseSinkBuilder::from_component_config` reads the store its section names.
