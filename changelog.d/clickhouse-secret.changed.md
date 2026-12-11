**Breaking:** **The ClickHouse login password and `settings` values are held as `Secret`** (`spate-clickhouse`)

`ClickHouseStoreConfig::password` is now an `Option<Secret>`, and `ClickHouseSinkConfig::settings` is a `BTreeMap<String, Secret>`. YAML configs load as before. Code that reads a value calls `Secret::expose`. Code that assigns a `&str` with `.into()` compiles as before, and code that assigns a `String` converts it with `.into()` or `Secret::from`:

```rust
store.password = std::env::var("CLICKHOUSE_PASSWORD").ok().map(Secret::from);
```
