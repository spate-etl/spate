# spate-clickhouse

The ClickHouse sink (`spate-clickhouse`, feature `clickhouse` on the `spate`
facade) writes rows directly to shard-local tables over HTTP. Each sealed batch
is one `INSERT` with a deduplication token that every retry of that batch
reuses. Rows are encoded on the pipeline threads, to RowBinary by default or to
columnar Native blocks with `format: native`.

## Enable

Turn on feature `clickhouse` on the [`spate`](https://crates.io/crates/spate)
facade. The facade README has the Cargo snippet.

`clickhouse-uuid`, `clickhouse-chrono` and `clickhouse-time` accept fields of
those crates' types for UUID, date and time columns. `clickhouse-rust-decimal`
adds checked conversions between `rust_decimal::Decimal` and the sink's decimal
wrappers. Each of the four turns on `clickhouse`.

## Configuration

The sink reads the pipeline's `sink: { clickhouse: ... }` section into
`ClickHouseSinkConfig`, and the `clickhouse` store the section names with
`store:` into `ClickHouseStoreConfig`. The store holds the cluster, the login
and the trust roots, and the section holds the rest. `table` and the store's
`shards` are required, and an unknown key is rejected in either.

```yaml
stores:
  warehouse:
    clickhouse:
      shards:                      # one entry per shard
        - replicas: ["https://ch-0-0:8443", "https://ch-0-1:8443"]
        - replicas: ["https://ch-1-0:8443", "https://ch-1-1:8443"]
      username: spate
      password: ${CLICKHOUSE_PASSWORD}
sink:
  store: warehouse
  clickhouse:
    table: orders_local            # or analytics.orders_local
    database: analytics            # for an unqualified table
    compression: lz4               # none | lz4 | zstd | zstd:<1-22>
    format: rowbinary              # rowbinary | native
    send_timeout: 30s              # 0s turns a timeout off
    end_timeout: 180s
    startup_timeout: 30s
    settings: { insert_quorum: "auto" }   # extra per-insert settings
```

`compression`, `format` and the three timeouts show their defaults.
The framework's sink keys, such as `batch` and `queue`, sit beside `clickhouse:`
in the sink section, and the
[sink section reference](https://spate.kainth.dev/docs/user/reference/configuration#sink-section)
lists them.

Loading the store fails when it lists no shards, a shard has no replicas, a
replica URL does not parse, has a scheme other than `http` or `https` in any
case, or carries credentials, a query or a fragment. It also fails when
`tls.root_ca` is set and no replica is `https://`. Its errors name the store's
keys, such as `stores.warehouse.clickhouse.shards`. `tls.root_ca` names a PEM
bundle of CAs trusted beside the system store.

Loading the section fails when `table` or `database` is not a plain identifier,
or when a `distributed.endpoint` URL breaks a replica URL's rules. It also
fails when `settings` names a setting the sink manages (listed under
[Writes and retries](#writes-and-retries)), or names `user` or `password` in any
case. Building the sink fails when a URL is `https://` and neither the system
trust store nor the store's `tls.root_ca` holds a usable certificate.

The queries to `distributed.endpoint` use the login and the trust roots of the
store. With a `distributed` block, the sink reads the `Distributed` table and
the cluster again while it runs, and `startup_timeout` also bounds each of those
requests. Each such read ends within 30 seconds, and `0s` does not turn that
bound off.

A non-empty store `password` with an `http://` replica or
`distributed.endpoint` loads, and logs one warning that the credential is
sent without TLS. The warning names the store's `password`, and each sink that
reads the store logs its own.

`compression` applies to the wire only. The sink compresses insert bodies on the
pipeline threads as each chunk seals, and the table's column `CODEC`s are
separate. `zstd` alone means level 3.

The insert column list is not a key. `#[derive(ClickHouseRow)]` generates it
from the row struct, as [Column contract](#column-contract) describes.
`ClickHouseSinkBuilder::from_component_config` turns the section and its store
into a builder, and its `connect` supplies the row type and fetches the table's
schema.
[`kafka_avro_to_clickhouse.rs`](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/kafka_avro_to_clickhouse.rs)
wires the sink into a whole pipeline.

The
[Configuration section of the ClickHouse sink page](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#configuration)
has the full key table. The `distributed` block, which names the `Distributed`
table the router places rows by, is on
[Distributed parity](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse/distributed-parity).

## Delivery

- A batch counts as written once the server answers its `INSERT`. The sink sets
  `wait_end_of_query=1`, so that answer comes after the server has processed
  the insert, materialized views included. Only then are the batch's records
  acknowledged.
- A restart or a crash replays the records the source had not committed. The
  replay seals new batches with new tokens, so rows already written land a
  second time. Design target tables to tolerate duplicates. `ReplacingMergeTree`
  with a version column collapses them within one shard.
- A batch the sink abandons fails its records' acknowledgements. The watermark
  stops there, and the records replay after a restart. A fatal error abandons a
  batch at once. A retryable one abandons it when `retry.max_attempts` is
  reached, and the default `0` retries until the drain deadline.

[Delivery guarantees](https://spate.kainth.dev/docs/user/concepts/delivery-guarantees)
covers the framework's side.

## Writes and retries

Each sealed batch is one `INSERT ... FORMAT RowBinaryWithNamesAndTypes`, or
`FORMAT Native`, carrying an `insert_deduplication_token`. The token names the
pipeline, the process run, the shard and the batch's sequence number. A retry
goes to the next healthy replica of the same shard and sends the same bytes
under the same token, so a server that keeps a deduplication window drops the
second copy.

**Plain `MergeTree` keeps no deduplication window by default, and the token
does nothing there.** There is no error, and a retried batch lands twice.
`Replicated*MergeTree` keeps a window by default. On a plain `MergeTree`, set
one on the table:

```sql
CREATE TABLE orders (...) ENGINE = MergeTree ORDER BY id
SETTINGS non_replicated_deduplication_window = 100;
```

A network error, a timeout and most server exceptions, such as too many parts,
are retried. A server exception for a schema mismatch, unparseable data, a
missing table or database, a setting the server does not know, a value or block
header over the server's size limits, a rejected login or grant, or a compressed
body the server cannot decode is fatal, and so is a
rejected TLS handshake. A fatal error abandons the batch without a retry.

When no replica of a shard is healthy, writes to that shard wait for the
circuit breaker's next probe, and backpressure reaches the source. Records never
move to another shard.

The sink sets `deduplicate_insert`, `insert_deduplicate`,
`insert_deduplication_token`, `wait_end_of_query`,
`input_format_with_names_use_header` and `input_format_with_types_use_header`
on every insert, and `decompress` on a compressed one. `settings` cannot
override them, and cannot name `database`, which the typed `database` field
owns. It also refuses `user` and `password` in any case, because ClickHouse
reads either as a login whatever its case, and the store's `username` and
`password` are the sink's one login. A replica that refuses `deduplicate_insert = 'enable'`, such as a server
older than ClickHouse 26.2, fails the sink's startup.

[Delivery](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#delivery)
says when a row can repeat or be lost, and what to set.

## Column contract

RowBinary rows carry no column names. Each row's bytes follow the order in which
the struct's `Serialize` emits its fields, and the `INSERT` lists the columns
in the struct's field declaration order. `#[derive(ClickHouseRow)]` generates
that list. It honours `#[serde(rename = "...")]` for a name no Rust identifier
can spell, such as a flattened `Nested` column's `outer.inner`. The table's own
column order does not matter, because the column list maps by name.

Three checks hold the struct to the table:

- `connect` reads `system.columns` from every replica of every shard before
  the pipeline starts. It fails on a column the table lacks, a column that
  cannot be inserted into, or replicas that disagree. Under `format: native`
  it also fails on a column whose type the Native format does not write.
- Each request body opens with a header naming every column and the type
  `system.columns` reported for it, and the sink sets the two settings that
  make the server check it. An `ALTER` that changes a column's type fails the
  next insert as fatal, even when the new type has the same width. Under
  `format: native`, each block carries the same names and types.
- On the first record each pipeline thread encodes, the encoder compares the
  struct's field names, order and type classes with the fetched schema. The
  names of a nested struct are compared with its named `Tuple` column. What is
  inside a `None` or an empty array or map is compared on the first record that
  has a value there. A mismatch is fatal before that row is sent.

[Columns](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#columns)
says what each check finds, and
[ClickHouse column types](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse/column-types)
lists the column types each format writes.

## Sharp edges

- **Re-homing.** Changing shard weights, the sharding key or the shard count
  sends some keys to a different shard, and their rows already written stay on
  the old one. Plan the change as a migration. See
  [Distributed parity](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse/distributed-parity#changes-to-the-cluster).
- **One confirming replica.** The sink writes each batch to one replica and
  relies on replication for the rest, so a shard with more than one replica
  needs a `Replicated*MergeTree` table. A batch acknowledged by a replica that is
  lost before the part replicates is lost. `insert_quorum` in `settings`
  requires more replicas. A retry that the server drops as a duplicate still
  waits for the quorum of the first insert. See
  [Replicas](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#replicas).

## Metrics

The sink registers no metric families of its own. The framework's sink families
carry `component_type="clickhouse"`, and the replica-level ones a redacted
replica URL. The
[Metrics section of the ClickHouse sink page](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#metrics)
says which ones to watch.

## Related

- [`spate`](https://crates.io/crates/spate) — the facade an application depends
  on, with the Cargo snippet.
- [ClickHouse sink page](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse)
  — every key, the `settings` passthrough, TLS and the supported server
  versions.
- [API documentation on docs.rs](https://docs.rs/spate-clickhouse) — the
  configuration types, the sink's encoder, the writer and the RowBinary type
  mapping.
- [Native format](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#native-format)
  — when the columnar format pays for its client CPU.
- [Several tables](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#several-tables)
  — one table per record kind from one pipeline.
- [Tuning](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#tuning)
  — batch size, writer parallelism and compression.
- [`kafka_avro_to_clickhouse.rs`](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/kafka_avro_to_clickhouse.rs)
  — an Avro order stream from Kafka into ClickHouse.
- [`clickhouse_aggregating_mv.rs`](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/clickhouse_aggregating_mv.rs)
  — orders rolled up through a Null landing table into an
  `AggregatingMergeTree`.
- [Examples index](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/README.md)
  — every example, with the features and infrastructure each needs.
- [`spate-test`](https://crates.io/crates/spate-test) — an in-memory sink whose
  writes a test scripts per replica, for testing a pipeline with no ClickHouse
  server.
