# Changelog

All notable changes are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/2.0.0/), and versions follow
[semantic versioning](https://semver.org/) — with the pre-1.0 caveat that a
breaking change ships in a **minor** bump, not a major one.

All crate versions in lockstep, so one entry covers the whole release.
There is a single supported version at a time: the newest `0.x` minor.

Entries are written by hand, one per change, as fragments under
[`changelog.d/`](changelog.d) and assembled here at release time. Commit
subjects say what changed; a release note says what it means for somebody
upgrading, and the second is what belongs here.

## [Unreleased]

## [0.6.0] — 2026-12-14

### Added

- **A connector can hold `/readyz` until its startup work is done** (`spate-core`)

  `Pipeline::readiness_input` registers a named condition, and `/readyz` answers 503 until the returned `ReadinessInput` is marked ready with `mark_ready`. Use it for work such as a lookup table's first load. `Pipeline::admin_addr` returns the address the admin server bound, which is useful when `admin.listen` names port 0.
  ([#2520])
- **A payload's attributes can report the bucket its object is in** (`spate-core`, `spate`)

  `Attributes::bucket` returns the bucket or container holding the object a payload was read from. A source reports it by implementing `AttributeSource::bucket`, which defaults to none like the other attribute methods. `OwnedAttributes::with_bucket` sets it on an owned copy, and copying attributes into `OwnedAttributes` keeps it. The S3 source reports one, and the other sources shipped with Spate report none.
  ([#2552])
- **A connector can claim a gauge series as its own** (`spate-core`)

  `Meter::try_claim_gauge` and `Meter::claim_gauge_or_shadow` resolve a gauge and claim its series for as long as the returned `ClaimedGauge` lives, as the framework's own handle structs claim theirs. While another live claim holds the series, `try_claim_gauge` returns `MetricsError::DuplicateSeries`, and `claim_gauge_or_shadow` logs an error and returns a gauge whose writes are dropped. A collision through `claim_gauge_or_shadow` inside the `attach_metrics` hook of a pipeline's source, feed or sink also fails the build or the start with `DuplicateSeries`, as a collision between the framework's own series does. The claim is keyed by the gauge's full name, its labels and its extra labels in any order, so two `Meter` namespaces that spell one series share it. `Meter::gauge` is unchanged and holds no claim.

  The `DuplicateSeries` message suggests renaming the gauge as well as the component or the pipeline, and the error logged by a shadowed handle set names a shared gauge name as a cause.
  ([#2526])
- **A `Secret` type holds a credential from a configuration** (`spate-core`)

  `spate::config::Secret` holds a password, a token or a passthrough value that may carry one. It decodes from a YAML string. Its `Debug` prints `<redacted>`, it implements neither `Display` nor `Serialize`, and `Secret::expose` returns the value. A config type that holds a credential as `Option<Secret>`, or a passthrough map as `BTreeMap<String, Secret>`, can derive `Debug` and keep the value out of its output. A `Secret` does not clear its memory when dropped.
  ([#2695])
- **A URL rule can refuse a query** (`spate-core`)

  `spate::config::UrlRule::refuse_query` makes a rule refuse a URL that carries a query, even a bare `?`, for a client that drops the query. The refusal reads `carries a query; ` followed by the hint the connector gives, and names no parameter or value.
  ([#2709])
- **A feed backend can refuse `feed:` keys it cannot honor on a feed built in code** (`spate-core`)

  `Feed` has a new method with a default, `check_section`. The runtime hands it the pipeline's `feed:` section before the source opens, for a feed built from the section and for one passed to `Pipeline::with_feed` or `Pipeline::with_seeded_feed`, and fails startup with the refusal. The default accepts every section. A feed that wraps another should forward it to the inner one.

  `MemoryFeed` refuses a `location` and a `settling_window` there. A passed feed that names the `memory` backend but is not a `MemoryFeed` is checked by its own `check_section`. So a `location` beside `memory` in a section built in code is refused only when that feed refuses it. A YAML file with that section is still refused when it loads.
  ([#2438])
- **`TlsSection` builds without the `tls-roots` feature** (`spate-core`)

  `spate_core::tls::TlsSection`, also reachable as `spate::tls::TlsSection`, is available in every build. A connector can now take the `tls:` key without compiling the trust-root loader, which still needs `tls-roots`. `TlsSection` also derives `Eq`.
  ([#2386])
- **The CSV and TSV formats refuse a store** (`spate-csv`)

  `from_component_config` on `CsvFormat`, `TsvFormat`, `CsvFormatConfig` and `TsvFormatConfig` refuses a section that names a store, with an error at the section's `store` key. Neither format reads a remote system, so neither has settings to take from a store.
  ([#2697])
- **CSV and TSV records decode into serde types or untyped rows** (`spate-csv`, `spate`)

  The new `spate-csv` crate, feature `csv` on the `spate` facade, reads `deserializer: { csv: ... }` and `deserializer: { tsv: ... }` sections. `CsvFormat` and `TsvFormat` hand out a deserializer into your own serde type (`serde_deserializer::<T>()`) or into an untyped `CsvRow` (`row_deserializer()`). Each refuses a section under another format's key. Under the default `CsvFraming::Single` one payload is one record. Under `CsvFraming::Document` one payload holds many records, with an optional header. Each format's `framer_factory(max_record_bytes)` returns the factory the S3 source takes. The factory opens one framer per object, and the framer cuts the object into records.

  TSV fields read backslash escapes, and an unquoted `\N` is null in both sections by default. A bad record is skipped and counted in `spate_csv_deser_records_dropped_total` or `spate_tsv_deser_records_dropped_total` under `on_error: skip`, the default, or fails its payload under `on_error: fail`. A section is refused at startup when its `null_marker` could not equal some unquoted field, such as one holding the delimiter, and when `trim` is set with a space or tab quote.

  A CSV or TSV framer declares `\n` as its resync byte when every line feed ends a record and there is no header, so the S3 source can cut a large object into byte ranges under those settings. Under the default `quoted_newlines: true`, objects are read whole.
  ([#2633])
- **CSV and TSV payloads are written from serde types** (`spate-csv`)

  `CsvFormat::encoder::<F>()` and `TsvFormat::encoder::<F>()` return a `CsvEncoder<F>`, a payload encoder that a message sink such as Kafka's takes through `KafkaSink::encoder`. Its options come from the sink's `encoder: { csv: ... }` or `encoder: { tsv: ... }` block. Each record is one line with no line feed and no header, and the same section's deserializer reads it back. CSV quotes a field only where it must, and also quotes text with outer spaces or tabs. TSV escapes as it reads. `None` is written as `null_marker`, `\N` by default. Floats are written in their shortest exact form.

  `encoder()` refuses at startup a key only reading uses (`header`, `columns`, `ragged`, `on_error`, and `lazy_quotes` or `escaped_newlines`) set away from its default. A record that serializes as a map, holds a nested value or is an enum variant with data stops the pipeline when it is the first record an encoder sees, and fails that record alone after. A field that cannot be written so it reads back fails its record.
  ([#2693])
- **A pipeline config can hold settings for your own code under `custom:`** (`spate-core`)

  The new `custom:` section maps a name to any YAML value. It holds settings for your own operators and other code that is not a connector, such as values to mask or a routing table. The framework interpolates the section with the rest of the file and reads none of it. `Pipeline::claim_custom::<T>(name)` decodes an entry into your own type `T`, and fails on a name the config does not declare. A body that does not decode fails with an error under `custom.<name>`, and one entry can be claimed any number of times. A misspelled key is refused only when `T` sets `#[serde(deny_unknown_fields)]`. A pipeline whose config declares an entry that no code claimed refuses to start, with a `BuildError::Config` at `custom.<name>`. A config's `Debug` output shows an entry's keys and hides its values. An empty name is rejected at load. `PipelineConfig::with_custom` adds an entry to a config built in code.
  ([#2744])
- **The datagen source refuses a `store:`** (`spate-datagen`)

  A `store:` beside `datagen:` fails with an error at `source.store` when the source is built from its section, before the pipeline starts. The datagen source connects to nothing, so it has no settings to read from a store. Keep its settings in the `datagen:` body.
  ([#2622])
- **`PipelineConfig::deserializer_config` returns the `deserializer:` section** (`spate-core`)

  `PipelineConfig::deserializer_config()` returns the `deserializer:` section as a `&ComponentConfig`, and `ConfigError::Validation` when the config has none, as `sink_config` does for a missing sink. A program that builds its format from the section passes the result to the format's `from_component_config`.
  ([#2721])
- **Breaking:** **A deserializer receives a `Meter` from its chain** (`spate-core`)

  `Deserializer` has two new methods. `component_type` is required and names the deserializer. A chain uses it as the `component_type` label on its `spate_deser_*` series. `attach_metrics` has a default and receives a `DeserMetricsCtx`, whose `meter` is a `Meter` for the deserializer's own families under `spate_<component_type>_deser_*`, labeled `component="<component>.deserializer"` like the stage, so the two join. A deserializer whose `component_type` is `custom` or a reserved root such as `deser` gets no `Meter`. In previous versions every chain labeled its deserializer stage `component_type="deserializer"`. A deserializer written for previous versions must add `component_type` and return the key it is configured under, and dashboards that select its stage series by `component_type` need that value. A deserializer that wraps another should forward both methods to the inner one.

  `deser` joins `ROLE_SEGMENTS`, so a `Meter` local name that starts with `deser_` panics, as one that starts with `source_`, `sink_` or `feed_` does. The rule holds in every namespace, including the `spate_custom_*` names `ChainCtx::meter` registers. v0.5.0 accepted such names, so a connector or pipeline author who registered one must rename it.

  Two cases may need a code change. A type that implements both `Deserializer` and `Source` and calls `component_type()` with method syntax must name the trait, as in `Source::component_type(&x)`. A type that implements both `Deserializer` and `ShardWriter` and calls `attach_metrics()` with method syntax must do the same, as in `ShardWriter::attach_metrics(&mut x, cx)`.
  ([#2292])
- **`DurationBounds` can state an exclusive floor and whole seconds** (`spate-core`)

  `DurationBounds::above(floor)` accepts anything longer than `floor` and refuses `floor` itself. `whole_seconds()` also refuses a value with a part below one second. `check_duration` states each rule in its refusal, such as `must be more than 5s and at most 1day; found 5s` or `must be from 3s to 12h in whole seconds; found 2s 500ms`. Bounds that already exist accept and refuse the same values as before.
  ([#2424])
- **A deserializer can emit all of a payload's records or none of them** (`spate-core`, `spate`)

  `spate_core::deser::emit_all_or_none` takes the decoded records of one payload and emits them only when none failed. On the first error it returns that error at once, with no record of the payload emitted and no later record read. A deserializer that splits a payload into records uses it to fail the whole payload: a payload that fails after emitting some records loses the rest under the chain's `Skip` policy.
  ([#2732])
- **One shared config type for a `skip | fail` key** (`spate-core`, `spate`)

  `spate_core::config::ErrorPolicyWire` is the config form of `ErrorPolicy`, spelled `skip` or `fail`. A connector's config type can read its own `skip | fail` key into it, in place of an enum of its own, and convert it with `ErrorPolicy::from`. The stage that reads the key says what `skip` and `fail` do there. The type has no default, so each field states its own. The `chunk.encode_policy` key reads it, and its spelling and default are unchanged.
  ([#2630])
- **`spate_core::clock::tokio::SharedClock` names a shared clock on the tokio runtime** (`spate-core`)

  `spate_core::clock::tokio::SharedClock` is an `Arc` of the tokio `Clock` trait that is also `RefUnwindSafe`. It does for a clock on the tokio runtime what `spate_core::clock::SharedClock` does for a clock on OS threads. A public type that holds one stays `UnwindSafe` and `RefUnwindSafe`. In previous versions a type that held a tokio clock spelled out the `Arc<dyn Clock>` itself.
  ([#2470])
- **The JSON format refuses a store** (`spate-json`)

  `JsonFormatConfig::from_component_config` and `JsonFormat::from_component_config` refuse a section that names a store, with an error at the section's `store` key. The format reads no remote system, so it has no settings to take from a store.
  ([#2696])
- **The Kafka source reports each payload's topic and headers** (`spate-kafka`)

  Each payload's attributes report the topic it was read from. With `headers: true` in the source section, they also report the message's headers in the order produced, repeated names and null values included. A header name is read as bytes, up to its first NUL. A message whose header block librdkafka refuses reports no headers, and its payload is delivered. Parsed headers stay in memory until the lane's batch is released, about 5 MB for a message at librdkafka's cap of 100,000 headers, so `headers` is off by default.
  ([#2504])
- **A `kafka` store takes a private CA in `tls.root_ca`** (`spate-kafka`)

  The `kafka` store that the Kafka source, sink and feed read accepts core's `tls: { root_ca }` key, as the `s3`, `sqs` and `clickhouse` stores do. The file's certificates are trusted in addition to the system roots. The key needs the `kafka-tls` feature and `security.protocol` set to `ssl` or `sasl_ssl` in the store's `rdkafka`, and while it is set the store's `rdkafka` refuses `ssl.ca.location`, `ssl.ca.pem`, `ssl.ca.certificate.stores` and `enable.ssl.certificate.verification`.

  A `security.protocol` with leading whitespace is now read as librdkafka reads it, for the plaintext-credential warning and the `kafka-tls` check.
  ([#2393])
- **A pipeline config can declare lookup tables under `lookups:`** (`spate-core`)

  The new `lookups:` section maps a name to a component section, one key naming the table kind. The code that builds a table claims its entry with `Pipeline::claim_lookup`, which returns the section once and fails a second claim of the same name with `BuildError::DuplicateLookup`. A pipeline whose config declares an entry that no code claimed refuses to start, with a `BuildError::Config` at `lookups.<name>`. An empty name and a `chunk:` key inside an entry's body are rejected at load. `PipelineConfig::with_lookup` adds an entry to a config built in code.
  ([#2590])
- **`PayloadEncoder` writes one record as one self-contained payload** (`spate-core`)

  `sink::PayloadEncoder` encodes one record as a payload that a reader decodes on its own, such as a message body, with no delimiter, key or headers. A message sink can wrap it to write any format that implements it. Its errors are classed as `ChunkEncoder`'s are. `BytesPassthrough` implements it and writes each payload as it came.
  ([#2650])
- **`PayloadWriter` lets a serializer write into an encoder's buffer** (`spate-core`)

  `sink::PayloadWriter` is an `io::Write` that appends to the `BytesMut` a `PayloadEncoder` or `ChunkEncoder` writes into, for a serializer such as `serde_json::to_writer`. Every write appends the whole slice and succeeds.
  ([#2683])
- **`WatermarkController::on_queue_rejected` and `on_push_done`** (`spate-core`)

  `WatermarkController::on_queue_rejected` records a shard-queue rejection and reads the `InflightBudget` it is given to class it. While a shard worker sharing that budget waits for a write permit, the rejection is sink pressure and pauses on the next `tick`, as `on_send_rejected` does. That pause ends once no worker waits, without `min_pause`, unless usage had reached the high watermark or a run of rejections with no worker waiting had already spanned `min_pause`. Otherwise it pauses only once rejections have lasted `min_pause`, and `WatermarkController::on_push_done` ends the run. A custom poll loop that calls `on_send_rejected` keeps the previous behavior.
  ([#2397])
- **The S3 source reports each record's bucket** (`spate-object-store`)

  Each record's attributes report the bucket it was read from, through `Attributes::bucket`. It is the bucket the source's `url` names, so it is the same for every record of the source. When the source sends virtual-hosted requests to an endpoint that the `s3` store or the environment sets, the endpoint picks the bucket the source reads. Records still report the name in `url`. A source over a `file://` URL reports no bucket.
  ([#2553])
- **The S3 source reports each record's object key** (`spate-object-store`)

  Each record's attributes report the key of the object it was read from, through `Attributes::object`. The key is the one the source read the object under: as listed, as a work unit names it, form-decoded from a storage notification, or as written for a Ceph RGW notification. For a `file://` URL it is the file's path from the filesystem root.
  ([#2505])
- **`SectionPath::read_only` refuses a key only reading uses** (`spate-core`)

  A format's `encoder()` returns `SectionPath::read_only(field)` for a key only its deserializers read, when the key is set away from its default. The error sits at `<path>.<field>` and its text holds for any section the encoder was built from.
  ([#2691])
- **The test deserializer can answer `NotReady` and `Fatal`** (`spate-test`)

  `TestDeserializer::fatal_on_prefix` fails each payload that starts with a marker with `DeserErrorKind::Fatal`, which stops the pipeline whatever the error policy. `TestDeserializer::not_ready_on_prefix` answers `DeserErrorKind::NotReady` to the first calls on payloads that start with a marker, so the pipeline replays them, and then passes them through. A test can use them to check how a pipeline behaves when a deserializer is still waiting on a dependency, such as a schema registry, or has failed for good. Both modes return their error before emitting any record of the payload.
  ([#2736])
- **Drain a polled batch without running past its size** (`spate-test`)

  `spate_test::drain_batch` collects every payload of a batch and panics once the batch yields more than the poll asked for. A test that drains a lane's batches through it fails on a batch that never ends, where a plain loop over `next_payload` would grow until the machine runs out of memory.
  ([#2496])
- **A raw payload at a chosen offset for deserializer tests** (`spate-test`)

  `spate_test::raw_payload_at` builds the same keyless payload as `raw_payload`, with the offset you pass. A test can use it to check that a deserializer copies the source offset onto each record it emits.
  ([#2477])
- **The scripted source can refuse a call** (`spate-test`)

  `SourceScript` can make the next `open`, `poll_events` or `commit`, or the next poll of a partition's lane, return an error of a chosen `SourceErrorKind`. A test can use it to check how a pipeline handles a failing source. The refused call changes nothing in the source, and `refusals_left` counts the refusals not yet served.
  ([#2485])
- **A connector can read a store only when its section names one** (`spate-core`)

  `ComponentConfig::store_if_named(kind)` returns no store when the section names none, and otherwise returns the store or refuses it as `store_of` does, at `<section>.store`. It serves a component that needs a connection for some inputs only, such as a source that also reads a local path. `SectionPath` implements `Display`, which prints the path as its errors name it, such as `stores.exports.s3`.
  ([#2627])
- **A pipeline config can declare named connections under `stores:`** (`spate-core`)

  The new `stores:` section maps a name to a store: one key naming the store kind, and a body holding that system's connection settings, such as endpoints, credentials and TLS. The `source`, a sink section and `feed` name a store with `store:` beside their component key, and several sections may name one store. A connector reads its section's store with `ComponentConfig::store_of`, which refuses a section that names no store, names one the config has not attached, or names a store of another kind. A component that reaches no remote system refuses a named store with `ComponentConfig::refuse_store`, and the in-process `memory` feed refuses `feed.store` this way. Code that reads a store from a place the framework does not read, such as a lookup table's source, claims it with `Pipeline::claim_store`. A `store:` naming no declared store fails at load, at that section's `store` key. A pipeline whose config declares a store that no section names and no code claimed refuses to start, with a `BuildError::Config` at `stores.<name>`. An empty name and a `chunk:` key inside a store's body are rejected at load. `PipelineConfig::with_store` adds a store to a config built in code, and `ComponentConfig::with_store_name` names one on a component. `SectionPath::unplaced(kind)` is the position of a section no config holds, such as a store built in code, where the store's errors start at `<kind>`.
  ([#2620])
- **An operator can be written as a `Stage` and added with `ChainBuilder::stage`** (`spate-core`)

  `Stage` is a trait for an operator a closure cannot express: one with a hook at the end of each batch, one whose output borrows from state it holds, or a fallible step that emits zero or several records. `ChainBuilder::stage(stage, policy)` adds it to a chain. The stage receives each record's payload and writes to a `StageOutput`. `emit` forwards a payload with the record's metadata and acknowledgment, `error` reports a record-level error under the stage's `ErrorPolicy`, and `fail` stops the pipeline. The stage reports the `spate_operator_*` families under `component="<component>.<idx>_<COMPONENT_TYPE>"`, as the built-in combinators do.

  The custom operators guide described implementing `Collector` and `StageLifecycle` directly, which no public API could add to a chain. It now describes `Stage`.
  ([#2541])

### Changed

- **Breaking:** **The admin server binds when the pipeline is built** (`spate-core`)

  `Pipeline::from_config` binds `admin.listen` and starts serving `/healthz`, `/readyz` and `/metrics`, so the probes answer during work done before `run`. In previous versions the server bound inside `PipelineRuntime::run`, after the pipeline threads started. An address the process cannot take now fails the build with `BuildError::AdminBind`, where it failed `run` with `StartError::AdminBind` before.

  `/healthz` answers 200 from the build until the pipeline threads start, and then checks their heartbeats as before. A liveness probe no longer restarts a pod whose startup work runs long.

  A 503 from `/readyz` lists each condition it waits on, one per line, such as `awaiting sink connection`. It answered `unavailable` before.

  A program that builds a pipeline and never runs it, such as an S3 lister, now holds the admin address until the pipeline is dropped. Set `admin.listen: none` in such a program so it does not take the address its workers use.
  ([#2520])
- **Breaking:** **Avro decoding moves to apache-avro 0.23** (`spate-avro`)

  `AvroValue` is apache-avro 0.23's `types::Value`. Code that builds a `Value::Decimal` uses `Decimal::new(bytes)`, which refuses empty bytes, in place of `Decimal::from(Vec<u8>)`.

  Decoding changes with it:

  - In `single_object` mode, the schema fingerprint leaves out a field's `order` attribute, as the Avro specification's Parsing Canonical Form asks. For a schema that sets `order`, the fingerprint changes. Frames written by apache-avro 0.22 or earlier with that schema are refused, and frames from producers that follow the specification are accepted.
  - With a `reader_schema`, a decimal is checked against its precision by its number of digits. A decimal whose digits fit the precision is accepted however few bytes it takes, and one with more digits than the precision is refused. In previous versions the check refused a decimal with too few bytes to hold every value of its precision, and accepted one with too many digits.
  - With a `reader_schema`, resolution allows 32 levels of nesting and counts each union the reader schema adds. A datum the writer schema decodes can exceed it, and is refused. Spate refuses most such datums before resolving them. A small one meets the resolution limit first, and the reason names that limit. One large enough to pass it is refused with a reason that names the depth limit. The Avro format page lists the shapes it leaves to apache-avro, whose reason names the limit only when apache-avro reports it.
  - On the value and serde paths, a zero-length decimal is refused as `avro datum decode failed`. In previous versions the value path decoded one when there was no `reader_schema`, and the serde path decoded one in a field the `reader_schema` leaves out.
  - On the value and serde paths, a datum is refused with a reason that names the budget when its collections, strings and field names claim more than 512 MiB in total, counting each collection item at the size of the value it decodes to. In previous versions each collection was checked on its own.
  - A schema whose `doc` or `namespace` is not a string, whose `aliases` is not an array of strings, or that has an entry of `fields` that is not an object, is refused when it is parsed. In previous versions the value was ignored, or the entry dropped.
  - A schema with a `fixed` field whose default has the wrong length, or a decimal field whose default is empty, is refused when it is parsed. In previous versions it was accepted.
  - In `confluent` mode, a registry schema refused by either of those two rules makes every record with its id fail as schema unavailable.
  ([#2613])
- **Breaking:** **Avro chains label their deserializer stage `avro`** (`spate-avro`)

  The Avro deserializers report `component_type` `"avro"`, so a chain labels its `spate_deser_*` series `component_type="avro"`. In previous versions those series carried `component_type="deserializer"`. Dashboards and alerts that select an Avro chain's deserializer series by `component_type` need the new value.
  ([#2301])
- **Breaking:** **The Avro format is `AvroFormat`, configured by `AvroFormatConfig`, following the source and sink config shape** (`spate-avro`)

  The `deserializer: { avro: ... }` section deserializes into `AvroFormatConfig`, which `AvroFormatConfig::from_component_config` builds and `validate` checks. In previous versions the type was `AvroSettings`. `AvroDeserializerBuilder` is renamed `AvroFormat`. `AvroFormat::from_component_config(section, runtime)` and `AvroFormat::new(config, registry, runtime)` replace `from_component` and `from_settings`, and `new` takes the config by value. Apart from the registry's settings, which move to a `schema_registry` store, the YAML keys and their defaults are unchanged.

  `AvroFormat` hands out each deserializer through a method named for what it returns. `value_deserializer()` replaces `build_value()`, `serde_deserializer::<T>()` replaces `build_serde::<T>()`, `datum_deserializer::<F>()` replaces `build_datum::<F>()`, and `serde_datum_deserializer::<T>()` replaces `build_serde_datum::<T>()`. `value_deserializer` and `serde_deserializer` return the deserializer directly. Every schema they could refuse is already refused by `new`, so callers drop the `?` or `unwrap`. `datum_deserializer` and `serde_datum_deserializer` still return a `Result`, now with `ConfigError`.

  `AvroFormatConfig`, `AvroMode` and `AvroSchemaSection` are `#[non_exhaustive]`. Code outside the crate can no longer build the config with a struct literal. Start from `AvroFormatConfig::confluent()`, `raw(schema)` or `single_object(schema)` and set the optional fields instead. A `match` on `AvroMode` needs a wildcard arm.

  `validate` runs every check that reads no file, parses no schema and makes no network call, and `AvroFormat::new` runs it before it loads and parses a schema or builds the registry client. Three refusals now come earlier than they did:

  - In every mode, the mode checks run before `reader_schema` is read.
  - In `raw` and `single_object`, a `prewarm_subjects` list and a `single_object` `reader_schema` are refused before `schema` is read.
  - A `schema` or `reader_schema` with both `inline` and `path`, or neither, is refused before either is read, and the refusal names the key.

  The same configurations are refused, and one more: `from_component_config` refuses a section written under another format's key. A `deserializer: { json: ... }` section reads ``deserializer.json: names `json`, but the component reading it takes `avro`; name it `avro:` ``. In previous versions its body was read as Avro.

  `AvroConfigError` is removed, and every refusal is a `spate_core::config::ConfigError` that leads with the key's path under the section. In a `deserializer:` section, a `negative_cache_ttl` of `0s` reads `deserializer.avro.negative_cache_ttl: must be at least 100ms; found 0s: a shorter entry can expire before the blocked record is replayed, and each replay then fetches the schema id again`. In previous versions it read ``avro configuration: `negative_cache_ttl` must be at least 100ms; found 0s: …``. The `avro schema:` and `avro schema registry client:` prefixes go the same way, so a trust store with no certificates reads `stores.registry.schema_registry.tls.root_ca: the system trust store has no certificates; …`, at the registry's store.

  A config built in code has no section, so its refusals name the key under `avro`, such as `avro.negative_cache_ttl: …`.
  ([#2313])
- **Breaking:** **The Avro nested config types carry the connector's name** (`spate-avro`)

  `SchemaSource` is renamed `AvroSchemaSection`. Its fields, constructors and YAML keys are unchanged. A refusal or `Debug` output that names the type names the new one.
  ([#2374])
- **Breaking:** **A reader schema whose unions nest in one another limits how deep a datum may nest** (`spate-avro`)

  With a `reader_schema`, each union below the outermost one on a datum's path doubles the weight of the record, array or map it tries against its branches, whether or not the reader schema recurses. In previous versions only a union the path had already passed through did, so a reader that makes nested records optional weighed every datum once. apache-avro's cost doubles at every one of those unions: a 16-level datum of a few dozen bytes took about 460,000 allocations to resolve, and one with two record branches per level took 1.1 seconds at 14 levels and over 25 seconds at 16.

  - Under a reader that makes each nested record optional, a datum of plain records with one field each nested more than 10 deep is refused as a malformed record. A datum that holds more may nest deeper.
  - A record branch with a required field the value lacks weighs one copy of the value, and below another union the fields before that one weigh double, because apache-avro's trial of it fails at that field and resolves those fields again when every trial fails. So a union of record types that each start with a required field of their own weighs little more than the branch the value takes. Below an optional record, a union of six or more record types that share a large leading field is refused.
  - The doubling a datum may add is 15 times its size, or its encoded length where that is less, and at least 1,024. In previous versions it was 3 times. A recursive datum that holds more than its nesting resolves deeper: a linked list of 40-field nodes resolves up to 7 nodes, up from 5.
  - The refusal reason reads `avro datum refused: resolving its nesting against the reader schema's unions exceeds the resolution limit`.
  ([#2652])
- **The Avro deserializer's refusals put other keys in backticks** (`spate-avro`)

  A missing `schema` in mode `raw` or `single_object` now names the other keys in backticks, and reads ``deserializer.avro.schema: is required in mode `raw` (`inline` or `path`)``. The same values are refused as before.
  ([#2421])
- **Breaking:** **A schema registry's TLS rejection carries the client's error as its source** (`spate-avro`)

  When the registry's TLS handshake rejects the client, the fatal `DeserError` holds the `reqwest` error as its `source()`, with the request URL removed. Its `reason()` names the registry and, for a certificate from an unknown issuer, the hint to add the issuing CA. In previous versions the reason held the TLS error's text. Logs and the pipeline's failure reason print the TLS error after the reason, as `spate::error::chain` renders it. A `401` or `403` from the registry, and a refused record, carry no source.
  ([#2465])
- **Avro registry errors carry at most 512 characters of the registry's text** (`spate-avro`)

  When the schema registry answers with an error status, the deserializer's error and log lines show at most 512 characters of the response body, with `…` where it was cut or where the body was not read to its end. In previous versions they showed at most 256 bytes of it, with no mark of the cut. The same bound now applies to the text the registry's reply puts in three other errors: a success response that does not parse, a `schemaType` that is not Avro, and a schema that does not compile or resolve. In previous versions those errors quoted the text whole, so a long reply reached every log line that reported them and every negative-cache entry that held them.
  ([#2566])
- **Breaking:** **A schema registry `url` with a query fails at load** (`spate-avro`)

  The registry client never sent a query from the store's `url`, so a `?token=` or any other parameter there was dropped on every request. Such a URL, and one ending in a bare `?`, now fails at load with `carries a query; …`, naming the store's `username` and `password`. Remove the query, and move a login to those keys.
  ([#2713])
- **Breaking:** **The Avro format reads its schema registry from a `schema_registry` store** (`spate-avro`)

  A `schema_registry` store under `stores:` holds a schema registry's connection: `url`, `username`, `password` and `tls`. An Avro section in mode `confluent` names the store with `store:` beside `avro:`. A `confluent` section that names no store, or a store of another kind, fails with an error at `deserializer.store`. A `raw` or `single_object` section that names a store fails at the same key, since those modes read no remote system. `registry` is no longer a key of the `avro:` body, and a body that keeps it fails at startup as an unknown field. Move the registry into a store:

  ```yaml
  # before
  deserializer:
    avro:
      mode: confluent
      registry:
        url: https://registry.internal:8081
        username: spate
        password: "${SR_PASSWORD}"
        tls: { root_ca: /etc/spate/registry-ca.pem }

  # after
  stores:
    registry:
      schema_registry:
        url: https://registry.internal:8081
        username: spate
        password: "${SR_PASSWORD}"
        tls: { root_ca: /etc/spate/registry-ca.pem }
  deserializer:
    store: registry
    avro:
      mode: confluent
  ```

  A store's errors start at `stores.<name>.schema_registry`, such as ``stores.registry.schema_registry.url: carries userinfo; set them in the store's `username` and `password` ``. The warning for a `password` sent over `http://` names the store's position, such as `stores.registry.schema_registry.password: url uses http://; the credential is sent without TLS`, and so does a registry client that cannot be built, such as `stores.registry.schema_registry.tls.root_ca`. The hint on a registry certificate the client rejects names `tls.root_ca`. A section whose own keys are refused, such as a `negative_cache_ttl` under `100ms`, reports that before any refusal of its store.

  In code, `SchemaRegistryStoreConfig` replaces `RegistrySection`, and is exported from the crate root and from `spate::avro`. Its `password` is a `spate_core::config::Secret`. Build one with `SchemaRegistryStoreConfig::new(url)`, or read a `stores:` entry with `SchemaRegistryStoreConfig::from_component_config`. `AvroFormat::new(config, registry, runtime)` takes the store, `Some` in mode `confluent` and `None` in the others, and refuses a mismatch at `avro.store`. A store built in code reports its errors under `schema_registry`, such as `schema_registry.url`. `AvroFormatConfig::confluent()` takes no argument, and `AvroFormatConfig` no longer has the `registry` field. `SchemaRegistryStoreConfig::validate` checks the registry's settings, which `AvroFormatConfig::validate` no longer reads. `AvroFormat::from_component_config` reads the store its section names.
  ([#2706])
- **A pipeline thread retries a full shard queue sooner** (`spate-core`)

  A push or drain flush that a full shard queue refused now waits 200 µs before its first retry, and the wait doubles on each further refusal up to `RuntimeOptions::blocked_retry`, 2 ms by default. A fixed 2 ms wait held a contended thread to one retry per 2 ms, so with many pipeline threads on few shards the source could fall behind while the queue had room. Each retry that still finds the queue full counts in `spate_queue_full_events_total`, so the counter rises faster under the same contention, and an alert on its rate may need a higher threshold. A not-ready payload still replays after `blocked_retry`.
  ([#2412])
- **Breaking:** **A chain takes its metric labels when it starts** (`spate-core`)

  `chain` and `chain_owned` take the `pipeline` and `component` labels after the deserializer, as in `chain_owned::<Row, _>(deserializer, &ctx.pipeline, "main")`. Every chain registers its stage and deserializer metrics, so a record that a `Skip` policy drops is always counted. In previous versions only `ChainBuilder::with_metrics` registered them, and a chain built without it dropped a skipped record with only a rate-limited `WARN` log.

  `ChainBuilder::with_metrics` is removed. To migrate, move its two arguments into the `chain` or `chain_owned` call. A chain that did not call `with_metrics` now publishes `spate_operator_*` and `spate_deser_*` series, and its deserializer's own families such as `spate_json_deser_*`. Under `metrics: { exporter: none }` they record nothing, unless the application installed a recorder of its own. An application that does, such as the Lambda example, receives these series through that recorder.
  ([#2743])
- **Breaking:** **The sink encoder trait is named `ChunkEncoder`** (`spate-core`)

  `spate_core::sink::RowEncoder` is renamed `ChunkEncoder`. Its methods and their contract are unchanged: `encode`, `buffered_bytes` and `finish_chunk`. A custom sink renames each place its code names the trait: its `impl`, its imports, and any generic bound, `impl ChunkEncoder` argument or `dyn ChunkEncoder` type. The name says where the bytes go: a chunk encoder appends each record to the chunk that shard workers batch and write, and a `PayloadEncoder` writes one message body. Encoders that ship with Spate keep their names, such as `ClickHouseFormatEncoder` and `KafkaEncoder`.
  ([#2655])
- **Breaking:** **The ClickHouse sink's `connect` returns `ConnectError` and runs the `distributed_check`** (`spate-clickhouse`)

  `ClickHouseSinkBuilder::connect` returns `spate_core::error::ConnectError`, where it returned `SchemaError`. Its `source()` is the `SchemaError` or `DistributedCheckError` that failed, which `spate_core::error::find_source` reaches, and its reason is that error's text. The error reads "the ClickHouse sink cannot start: …" for a refusal and "the ClickHouse sink is unavailable: …" for a failure that may pass.

  A mismatch is `Refused`. A failed request classes as an insert does: a rejected TLS certificate or a fatal server code is `Refused`, and a connection that fails, a timeout, the `startup_timeout` bound or any other server answer is `Unavailable`. A reply that does not decode is `Refused` at startup, where an insert retries it.

  `connect` now runs the `distributed_check` after the settings check, and `ClickHouseSink::validate_distributed` is removed. An application that has the block in its config and never called `validate_distributed` now runs the check, and the sink's account needs the grants it reads with: `SELECT ON system.clusters` and `SHOW COLUMNS` on the `Distributed` table.

  The server codes 452 (`SETTING_CONSTRAINT_VIOLATION`) and 467 (`CANNOT_PARSE_BOOL`) are fatal, at startup and at insert. An insert that hit either was retried before.
  ([#2434])
- **Breaking:** **The ClickHouse router carries the connector's name** (`spate-clickhouse`)

  `DistributedRouter` is renamed `ClickHouseDistributedRouter`. What it does is unchanged. Its configuration errors and its topology panic name the new type.
  ([#2338])
- **Breaking:** **ClickHouse sink errors carry the client's error text as their source** (`spate-clickhouse`)

  A `SinkError` from a failed insert or probe now holds the ClickHouse client's error text as its `source()`, and its `reason()` says what the sink was doing: `inserting a batch` or `probing the replica`. In previous versions the reason held the client's text. `SchemaError::Fetch`, `SchemaError::Settings` and `DistributedCheckError::Fetch` replace their `reason` field with a `source` field holding the client's error text, or the `startup_timeout` bound when it passes or its timing thread does not start. Their `Display` names the check and the replica. Logs and the pipeline's failure reason print the client's text after it, as `spate::error::chain` renders it. The attached error's `Display` and `Debug` print the same text. Code that read the client's text from `reason()` or from `Display`, including the error `connect` returns, reads it with `spate::error::chain` instead. The source is for logging, and its type can change when Spate updates its ClickHouse client.

  For a certificate from an unknown issuer, the reason or the check's `Display` ends with the hint to add the issuing CA, and the TLS error follows in the source.
  ([#2464])
- **ClickHouse sink errors carry at most 512 characters of the client's text** (`spate-clickhouse`)

  When an insert, a probe or a startup read fails, the sink's error carries at most 512 characters of the ClickHouse client's error text, with `…` where the text was cut. Logs and the pipeline's failure reason show the same bounded text. In previous versions the error carried the whole text, which holds the server's reply body, so a large reply from the server or a proxy in front of it reached every log line that reported the error.

  When startup refuses a column type, the refusal shows at most 256 characters of it, with `…` where it was cut. In previous versions three refusals showed the type whole: an `AggregateFunction` column, a type name the Native format does not know, and the inner type of a `LowCardinality` column it cannot write.
  ([#2562])
- **A Native first-record mismatch reads as RowBinary's** (`spate-clickhouse`)

  When the first record's row struct does not match the declared columns, the sink's fatal error reason under `format: native` now starts with `row struct does not match declared columns for` and the table name, as under `format: rowbinary`. In previous versions the Native reason began with `native encoding failed: `. The diff that follows and the error's class are unchanged.
  ([#2446])
- **Breaking:** **The ClickHouse sink's timeouts are flat keys, and its login key is `username`** (`spate-clickhouse`)

  The `timeouts:` block is replaced by three keys at the level of `clickhouse:`, and `user` is renamed `username`, the key every connector uses for a login. A section that still sets `timeouts:` or `user:` fails at load as an unknown field:

  ```yaml
  stores:
    warehouse:
      clickhouse:
        username: default          # was user, in the sink's body
  sink:
    store: warehouse
    clickhouse:
      send_timeout: 30s            # was timeouts.send
      end_timeout: 180s            # was timeouts.end
      startup_timeout: 30s         # was timeouts.startup
  ```

  The defaults are unchanged. `0s` turns a timeout off, where in previous versions `null` did. With `end_timeout: 0s` an insert is bounded only by `checkpoint.drain_timeout` at shutdown.

  `TimeoutSection` is removed. `ClickHouseSinkConfig` has `send_timeout`, `end_timeout` and `startup_timeout` fields of type `Duration`. Its `user` field is removed, and the login is the `clickhouse` store's `username`.

  The sink's refusals now name other keys in backticks, and an empty `shards` list in the store reads `shards: must not be empty`, where it read `at least one shard is required`.
  ([#2418])
- **Breaking:** **The ClickHouse sink hands out an encoder that writes its configured `format`** (`spate-clickhouse`)

  `ClickHouseSink::encoder::<F>()` returns a `ClickHouseFormatEncoder<F>`, which writes RowBinary or Native as the sink's `format` names. It replaces `ClickHouseEncoder::with_schema(sink.schema())` and `NativeEncoder::new(sink.native_schema()?)`. An encoder that did not match `format` could insert garbage rows, acknowledge a batch with nothing inserted, or fail every retry. Switching `format` needs no code change.

  These leave the public API: `ClickHouseEncoder`, `NativeEncoder`, `NativeSchema`, `NativeError`, `RowSchema`, `serialize_row`, `RowBinaryError`, the `native` and `rowbinary` modules, `ClickHouseSink::schema()` and `ClickHouseSink::native_schema()`. `PreEncodedRows` is removed; a pipeline of pre-encoded RowBinary rows writes a `ChunkEncoder` that appends each record's bytes. The type mapping the `rowbinary` module documented is in the crate docs, under Row types.

  Under `format: native`, `ClickHouseSinkBuilder::connect` refuses a declared column whose type the Native format does not write, with a `ConnectError` of kind `Refused` whose source is a `SchemaError::Mismatch` holding the full schema diff. In 0.5, `native_schema()` refused it, one column at a time.
  ([#2342])
- **Breaking:** **The ClickHouse nested config types carry the connector's name** (`spate-clickhouse`)

  `Format` is renamed `ClickHouseFormat`, `Compression` is renamed `ClickHouseCompression`, `config::ShardConfig` is renamed `ClickHouseShardSection`, and `DistributedCheckSection` is renamed `ClickHouseDistributedCheckSection`. Variants, fields, constructors and YAML keys are unchanged. A refusal or `Debug` output that names a shard or `distributed_check` block names the new type.
  ([#2378])
- **Breaking:** **The ClickHouse login password and `settings` values are held as `Secret`** (`spate-clickhouse`)

  `ClickHouseStoreConfig::password` is now an `Option<Secret>`, and `ClickHouseSinkConfig::settings` is a `BTreeMap<String, Secret>`. YAML configs load as before. Code that reads a value calls `Secret::expose`. Code that assigns a `&str` with `.into()` compiles as before, and code that assigns a `String` converts it with `.into()` or `Secret::from`:

  ```rust
  store.password = std::env::var("CLICKHOUSE_PASSWORD").ok().map(Secret::from);
  ```
  ([#2704])
- **Breaking:** **The ClickHouse sink refuses a section for another component** (`spate-clickhouse`)

  `ClickHouseSinkBuilder::from_component_config` and `ClickHouseSinkConfig::from_component_config` read only a section that names `clickhouse`. A section that names another component, such as `kafka:`, fails at its path with ``names `kafka`, but the component reading it takes `clickhouse`; name it `clickhouse:` ``. In previous versions `spate_clickhouse::from_component_config` loaded a section for another component when its body fitted the ClickHouse sink's keys.
  ([#2674])
- **ClickHouse sink startup messages cut the names and definitions the server reports** (`spate-clickhouse`)

  The schema refusals show each column's name and default kind from `system.columns` cut to 256 characters, with `…` where they were cut. The startup warning for a table column the row does not declare shows its name the same way. The `distributed_check` refusals show the table's engine, its definition, and the cluster and sharding expression read from it cut to 512 characters. The checks still compare the whole values. In previous versions these messages quoted the values whole, however long the server reported them.
  ([#2588])
- **Breaking:** **The ClickHouse sink builds through `ClickHouseSinkBuilder::new` and `ClickHouseSinkBuilder::from_component_config`** (`spate-clickhouse`)

  `ClickHouseSinkBuilder::from_component_config(section)` and `ClickHouseSinkBuilder::new(config, store)` replace the free functions `spate_clickhouse::from_component_config` (also at `spate_clickhouse::config::from_component_config`) and `spate_clickhouse::config::build`, which are removed. `ClickHouseSinkBuilder` is exported at the crate root. The builder's `with_row::<F>()` is renamed `connect::<F>()`, because it reads the table's schema from every replica. The schema read and the settings check are unchanged, except that under `format: native` it also refuses a column whose type the Native format does not write.

  `ClickHouseSinkConfig` gains two public methods. `validate()` checks the configuration rules without creating a client, and its errors start at `sink.clickhouse`. `from_component_config(section)` deserializes and validates a section, and its errors start at the section's path, such as ``sinks.eu.clickhouse.table: `a.b.c` is not a valid (optionally database-qualified) identifier``.
  ([#2333])
- **Breaking:** **The ClickHouse sink's `batch`, `inflight`, `retry` and `breaker` blocks move beside `clickhouse:`** (`spate-clickhouse`)

  These four blocks tune the framework's sink pool, so they now sit in the sink section beside `clickhouse:`, with the other framework sink keys. A block left inside `clickhouse:` fails at load as an unknown field. Move it up one level:

  ```yaml
  # before
  sink:
    clickhouse:
      table: orders
      shards: [{ replicas: ["http://clickhouse:8123"] }]
      batch: { max_rows: 500000, linger: 1s }

  # after
  sink:
    batch: { max_rows: 500000, linger: 1s }
    store: warehouse
    clickhouse:
      table: orders
  ```

  The `shards` list moves to the `clickhouse` store the section names.

  `ClickHouseSinkConfig` no longer has the `batch`, `inflight`, `retry` and `breaker` fields, and `ClickHouseSink` no longer has `pool`. In code, set a block per sink with `SinkOptions::with_batch`, `with_inflight`, `with_retry` or `with_breaker`. The pool's bounds are checked when the pipeline installs the sink, and an error starts at `sink` or `sinks.<name>` in place of `sink.clickhouse` or `sinks.<name>.clickhouse`. Pool values are unchanged for a config that set none of the four blocks.
  ([#2368])
- **Breaking:** **The ClickHouse sink reads its cluster and login from a `clickhouse` store** (`spate-clickhouse`)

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
  ([#2687])
- **Breaking:** **A ClickHouse replica or `distributed_check.endpoint` URL with a query fails at load** (`spate-clickhouse`)

  The client replaces a URL's query on every request, so a `?user=`, `?password=` or any other parameter in these URLs was never sent. A `?database=` set the database only when the sink set none. Such a URL, and one ending in a bare `?`, now fails at load with `carries a query; …`, naming the store's `username` and `password` and the sink's `database` and `settings`. Move each parameter to the key that refusal names.
  ([#2711])
- **Breaking:** **Every component reports its type through a required `component_type`** (`spate-core`, `spate-test`)

  The key a component registers under has one name on every role, `component_type`. `ComponentConfig::type_tag` is now `ComponentConfig::component_type`, `Feed::backend` is now `Feed::component_type`, and `spate_core::feed::memory::BACKEND` is now `memory::COMPONENT_TYPE`. `FeedSection::backend` and `SinkSection::backend` keep their names and still return the section. The YAML is unchanged.

  `Source::component_type` has no default. In previous versions a source that did not implement it reported `"source"`. Implement it and return the key the source is configured under. A source that returns `"source"` keeps its previous label and still gets no `Meter`.

  `SinkParts::new` takes the sink's `component_type` as its first argument, and `SinkParts::with_component_type` is removed. In previous versions a sink that never called `with_component_type` reported `"custom"`. Pass the type to `new` instead. A sink that passes `"custom"` keeps its previous label and still gets no `Meter`.

  A chain over `BytesPassthrough` labels its `spate_deser_*` series `component_type="passthrough"`, and a chain over `spate_test::TestDeserializer` labels them `component_type="test"`. In previous versions both carried `component_type="deserializer"`. Dashboards and alerts that select these series by `component_type` need the new value.
  ([#2440])
- **Breaking:** **The value that turns pinning or ClickHouse compression off is `none`** (`spate-core`, `spate-clickhouse`)

  `pipeline.pinning` takes `none` or `compact`, and `none` is the default. In previous versions the value that turned pinning off was `off`, which is now refused. `PinningMode::Off` is renamed `PinningMode::None`.

  The ClickHouse sink's `compression` key no longer takes `off`. `none` sends insert bodies uncompressed, as before, and the same applies to parsing a `ClickHouseCompression` from a string.

  To migrate, replace `pinning: off` and `compression: off` with `none`. No other configuration value changes spelling.
  ([#2385])
- **Breaking:** **Every connector type is reached from its crate root, and spate-datagen's Avro feature is named after its dependency** (`spate-kafka`, `spate-clickhouse`, `spate-datagen`, `spate`)

  The modules `spate_kafka::sink`, `spate_kafka::feed`, `spate_clickhouse::config`, `spate_clickhouse::router` and `spate_datagen::storefront` are no longer public. Every type they held is exported from its crate root. Change an import such as `spate_kafka::feed::KafkaFeed` to `spate_kafka::KafkaFeed`, or `spate::kafka::sink::KafkaEncoder` to `spate::kafka::KafkaEncoder`. The types that were reachable only through those modules are now at the root: `KafkaFeed`, `KafkaFeedPublisher`, `KafkaCompression`, `KafkaEndpoint`, `KeyFn`, `BytesKeyFn` and `ClickHouseShardSection`.

  spate-datagen's `avro` feature is renamed `apache-avro`, and the `datagen-avro` feature of the `spate` facade is renamed `datagen-apache-avro`. Avro payloads still need `encoding: avro` in the source's config.
  ([#2467])
- **A debug build stops a batch that yields more than its poll asked for** (`spate-core`)

  `SourceLane::poll` returns up to `max_records` payloads. In a debug build the pipeline now fails with a fatal error when a lane's batch yields more than that, so a source whose batch never ends fails a test at once instead of filling memory. Release builds are unchanged.
  ([#2496])
- **Breaking:** **A pipeline built in code is refused on the rules the loader applies** (`spate-core`)

  `Pipeline::from_config` refuses a config built in code that `PipelineConfig::validate` refuses, with the same text, before it binds the admin server or installs the metrics exporter. It returns `BuildError::Config`. Two rules are left out. A `checkpoint.interval` under 100ms still runs. A `feed.location` beside `memory`, or a `feed.settling_window` within its range, is left to the feed the pipeline is given, and the in-process `MemoryFeed` refuses both. A `feed.settling_window` out of its range gets the range text.

  In previous versions these values ran: a zero `checkpoint.max_pending_batches`, which polled no lane; a zero `checkpoint.drain_timeout` or `checkpoint.stalled_fail_after`; an empty `pipeline.name`; both `sink:` and `sinks:`, neither, or an empty `sinks:` map; an empty sink name or the reserved name `sink`; and a malformed `chunk`, `queue`, `batch`, `inflight`, `retry` or `breaker` block on a sink section no sink was installed from. Set each to a value the loader accepts.

  A zero `pipeline.threads` set in code reads `pipeline.threads: must be at least 1 when set`, as at load. A zero `checkpoint.drain_timeout` with a feed that hands back reports the timeout's range before the feed's read reserve. Loading a config from YAML refuses the same values. A file that breaks more than one rule can name a different rule first: the `checkpoint.interval` floor and the keys beside a `memory` feed are now checked before the others.
  ([#2525])
- **Breaking:** **`ConnectError` moves to `spate_core::error` and is a struct** (`spate-core`, `spate-kafka`, `spate-sqs`)

  `spate_core::feed::ConnectError` is now `spate_core::error::ConnectError`. It has private fields and the methods every role error has: `kind()`, `class()`, `reason()` and `with_source`. Match on `e.kind()` against the new `ConnectErrorKind`, which has the three former variant names: `Config`, `Refused` and `Unavailable`. `class()` gives `Retryable` for `Unavailable` and `Fatal` for the other two.

  `refused`, `unavailable` and `from_class` build one, and `From<ConfigError>` converts a configuration error. The first argument of the three is now the full name of the component that could not start, such as `"Kafka feed"`, and `component()` returns it. It used to be the backend's name, such as `"Kafka"`, and the text added " feed". A backend that still passes `"Kafka"` compiles, but its error reads "the Kafka cannot start: …". A `Config` error has no component. It renders as its `ConfigError`, and `config_error()` returns that error.

  An `Unavailable` error now reads "the Kafka feed is unavailable: …" where it read "Kafka is unavailable: …". The `Refused` text of the Kafka and SQS feeds is unchanged.
  ([#2433])
- **Breaking:** **Startup errors keep the configuration or metrics error they report, and core's error types share one shape** (`spate-core`)

  `StartError::Config` and `BuildError::Config` hold the `ConfigError`, and `StartError::Metrics` and `BuildError::Metrics` hold the `MetricsError`. In previous versions `StartError::Config` and both `Metrics` variants held its text as a `String`. `BuildError::DuplicateSeries` is removed: a metric series another live pipeline owns is `BuildError::Metrics(MetricsError::DuplicateSeries(_))`, the same variant `PipelineRuntime::run` returns it under.

  Each of these variants prints the wrapped error's text with no prefix of its own. A configuration `run` refuses reads ``invalid configuration: `RuntimeOptions::max_records` must be at least 1``, where it read ``invalid runtime configuration: `RuntimeOptions::max_records` must be at least 1``. A refusal that already carried `invalid configuration:` loses the doubled prefix, and one that names its section, such as `deserializer.json: …`, now starts with the section. A metrics failure no longer starts with `metrics: `. `BuildError::Io` reads `io: …`, as `StartError::Io` does, where it read `io runtime: …`.

  `FatalErrorReport` is removed. `ExitState::Failed` holds the `FatalError` that stopped the run, and `ExitReport::ok` returns it, with the same `component` and `reason` fields. It prints `fatal error in <component>: <reason>`, where it printed `pipeline failed in <component>: <reason>`.

  `FatalError`, `ChunkSendError`, `ReservedKeyError`, `UrlRuleError` and `DurationBoundsError` are `#[non_exhaustive]`. Code outside `spate-core` builds a `FatalError` with the new `FatalError::new`, and takes the chunk back from a `ChunkSendError` as `err.0`, since the tuple pattern `ChunkSendError(chunk)` no longer compiles there. `ChunkSendError` implements `std::error::Error`. The `Debug` of an `EncodedChunk`, and of anything holding one, shows the frame as its length, so it prints no record content.

  `RetrySectionError::Multiplier` and `RetrySectionError::Jitter` are renamed `MultiplierOutOfRange` and `JitterOutOfRange`. Their messages are unchanged.
  ([#2429])
- **Breaking:** **Logs and failure reasons carry an error's source, and `ReaderSignal` takes the error to report** (`spate-core`)

  `ReaderSignal::latch` and `ReaderSignal::fail_soon` take a `FeedError`, where they took the reason as text. The signal keeps the error's reason and source and sets its kind to `Fatal` or `Retryable`. A feed backend that called `latch("…")` now passes `FeedError::new(FeedErrorKind::Fatal, "…")`, and can attach the client's error with `with_source`.

  The pipeline's log lines and failure reasons now render a role error with `spate_core::error::chain`, so an error's source follows its reason. In previous versions they printed the kind and the reason only. A fatal deserializer error's reason is its own reason followed by its source.

  `chain` leaves out a link whose text the link before it already ends with. A client error that prints its source in its own text, as many do, now appears once.

  `spate::tls_hint!` is new. It returns how to trust the issuer of a rejected certificate, for a connector that attaches the TLS error as the source and puts only the hint in its reason. `tls_reason!` is unchanged.
  ([#2457])
- **Breaking:** **Three engine metrics are renamed to follow the naming rules** (`spate-core`)

  The engine now exports `spate_sink_drain_overruns_total`, `spate_deser_not_ready_replays_total` and `spate_source_active_lanes`. In previous versions they were `spate_sink_drain_overrun_total`, `spate_deser_not_ready_total` and `spate_source_lanes_active`. Their labels and values are unchanged. Dashboards, alerts and recording rules that select these series need the new names.

  In `spate_core::metrics::names`, `SINK_DRAIN_OVERRUN_TOTAL`, `DESER_NOT_READY_TOTAL` and `SOURCE_LANES_ACTIVE` are now `SINK_DRAIN_OVERRUNS_TOTAL`, `DESER_NOT_READY_REPLAYS_TOTAL` and `SOURCE_ACTIVE_LANES`. `SourceMetrics::set_lanes_active` is now `set_active_lanes`.
  ([#2305])
- **Breaking:** **`SourceError`, `SinkError`, `DeserError` and `FeedError` are structs with one set of methods** (`spate-core`)

  Each of the four types has private fields and the same methods: `kind()`, `class()`, `reason()`, `new(kind, reason)` and `with_source`. `std::error::Error::source` returns the error given to `with_source`. Their text is unchanged.

  `SourceError` and `SinkError` have no `Client` variant. Their kind is the new `SourceErrorKind` or `SinkErrorKind`, with `Retryable`, `RecordLevel` and `Fatal`. `fatal`, `retryable`, `record_level`, `with_class` and `map_reason` are unchanged. `new(class, reason)` is now `from_class(class, reason)`, and `new` takes the kind.

  `DeserError` has no variants. Build one with `DeserError::malformed`, `schema_unavailable`, `not_ready` or `fatal`, and match on `e.kind()` against the new `DeserErrorKind`, which has the four former variant names. `class()` gives `RecordLevel` for `Malformed` and `SchemaUnavailable`, `Retryable` for `NotReady` and `Fatal` for `Fatal`. The chain acts on the kind as before.

  `FeedError`'s `kind` and `reason` fields are private; read them with `kind()` and `reason()`. Two `FeedError`s are equal when their kind and reason match and they hold the same source: both none, or clones of one error.
  ([#2432])
- **Breaking:** **The sink pool blocks are named `*Section`, and a core refusal of one key leads with it** (`spate-core`)

  `BatchConfig`, `InflightConfig`, `RetryConfig` and `BreakerConfig` are renamed `BatchSection`, `InflightSection`, `RetrySection` and `BreakerSection`, and `RetryConfigError` and `BreakerConfigError` are renamed `RetrySectionError` and `BreakerSectionError`. `SinkPoolConfig` and `SinkPoolConfigError` keep their names. The YAML keys are unchanged.

  `BatchSection::max_bytes` is a `ByteSize`. In previous versions it was a `u64`. Code that sets it writes `ByteSize::mib(64)` or `ByteSize::b(n)`, and code that reads it calls `as_u64()`. It still serializes as a plain byte count.

  `RetrySectionError::ZeroDelay` is replaced by `ZeroInitial` and `ZeroMax`, one for each key. `BreakerSectionError::ZeroOpenFor` and `OpenForTooLong` are replaced by `OpenForOutOfRange`, which holds the `DurationBoundsError`. The accepted values are unchanged: `breaker.open_for` still takes 1ns to a year.

  A refusal of one key from `PipelineConfig::validate`, `SinkPoolConfig::validate` and the pipeline's startup checks leads with the key, a colon, then the rule, such as `sinks.eu: batch.max_rows: must be at least 1`. In previous versions it read `sinks.eu: batch.max_rows must be at least 1`. A zero byte size or a zero duration with no upper bound reads `must be greater than zero`, so `batch.max_bytes: 0` reads `batch.max_bytes: must be greater than zero`, where it read `must be at least 1`. A zero `breaker.open_for` reads `breaker.open_for: must be from 1ns to 1year; found 0s`. An empty `sinks:` map reads `sinks: must not be empty`. A zero `pipeline.threads` or `pipeline.io_threads` in a config built in code names its key, where both read `thread counts must be non-zero`. The backpressure ratio refusal, a rule about two keys, keeps its sentence and puts `low_ratio` and `high_ratio` in backticks.
  ([#2416])
- **Breaking:** **A source receives its metrics through `attach_metrics`** (`spate-core`)

  `Source` has a new method with a default, `attach_metrics`, which receives a `SourceMetricsCtx`. It carries the source's own `Meter`, the framework's `SourceMetrics` stage handles and the pipeline's `per_partition_detail`, the three things `SourceCtx` used to carry. The runtime calls it once, before `configure_feed` and `open`. `SourceCtx` loses its `meter`, `stage_metrics` and `per_partition_detail` fields and its `with_meter`, `with_stage_metrics` and `with_partition_detail` methods. A source that read them in `open` resolves its handles in `attach_metrics` instead. A test that drives a source directly calls `attach_metrics` before `open` to give it a `Meter` or stage handles. A source that wraps another should forward the call to the inner one.

  A type that implements `Source` beside `ShardWriter` or `Deserializer` and calls `attach_metrics()` with method syntax must name the trait, as in `Source::attach_metrics(&mut x, cx)`.
  ([#2436])
- **Breaking:** **Core setters are named `with_*`** (`spate-core`, `spate-object-store`)

  Each rename keeps what the method does:

  - `Pipeline::feed` is `Pipeline::with_feed`, `Pipeline::seeded_feed` is `Pipeline::with_seeded_feed`, and `Pipeline::runtime_options` is `Pipeline::with_options`. Startup errors that name these methods name the new ones.
  - `ChainBuilder::deser_error_policy` is `ChainBuilder::with_deser_error_policy`.
  - `MemoryFeed::with_attempt_cap(cap)` is `MemoryFeed::new_with_attempt_cap(cap)`.
  - `WatermarkController::with_clock(params, clock)` is `WatermarkController::new_with_clock(params, clock)`.
  - `Meter::with_namespace(namespace, pipeline, component, component_type)` is a setter: `Meter::new(pipeline, component, component_type).with_namespace(namespace)`.
  ([#2472])
- **Breaking:** **`DatagenSource::new` validates its config** (`spate-datagen`)

  `DatagenSource::new(config)` returns `Result<DatagenSource, ConfigError>` and refuses what `DatagenSourceConfig::validate` refuses. In previous versions it returned the source, and an invalid config was refused only when the pipeline opened the source, as a fatal error whose reason held the config error's text. `DatagenSource::from_component_config` returns the same errors as before.
  ([#2358])
- **Breaking:** **Two Datagen source metrics and one label are renamed to follow the naming rules** (`spate-datagen`)

  The Datagen source now exports `spate_datagen_source_tick_overruns_total` and `spate_datagen_source_remaining_events`, and labels `spate_datagen_source_events_generated_total` by `event_type`. In previous versions these were `spate_datagen_source_tick_overrun_total`, `spate_datagen_source_events_remaining` and the `event` label. The `event_type` values are unchanged: `order_placed`, `payment_captured` and `refund_issued`. The `event` label now has one meaning across the framework, the rebalance event on `spate_source_rebalances_total`. Dashboards and alerts that select these series need the new names.
  ([#2306])
- **Breaking:** **The datagen config enums carry the connector's name** (`spate-datagen`)

  `Dataset`, `Encoding` and `Clock` are renamed `DatagenDataset`, `DatagenEncoding` and `DatagenClock`, so the clock enum no longer shares its name with core's `Clock` trait. Their variants and the `dataset`, `encoding` and `clock` keys are unchanged.
  ([#2375])
- **Two datagen source refusals put other keys in backticks** (`spate-datagen`)

  A zero `events_per_tick` now suggests setting `` `tick_interval` `` to 0s, and a `count` below `partitions` names `partitions` and `count` in backticks, where it named `source.datagen.partitions` in full. The same values are refused as before.
  ([#2422])
- **Breaking:** **The datagen source refuses a section for another component** (`spate-datagen`)

  `DatagenSource::from_component_config` and `DatagenSourceConfig::from_component_config` read only a section that names `datagen`. A section that names another component, such as `kafka:`, fails at its path with ``names `kafka`, but the component reading it takes `datagen`; name it `datagen:` ``, ahead of any `store:` refusal. In previous versions a section for another component loaded when its body fitted the datagen source's keys, and an empty body gave a datagen source with every default.
  ([#2677])
- **Breaking:** **The `deserializer:` section may name a store** (`spate-core`)

  `store: <name>` may sit beside the format key of the `deserializer:` section, as it does on `source`, a sink section and `feed`. The named store is attached to the section, counts as used, and a name no `stores:` entry declares fails at load at `deserializer.store`. A format that reads a remote system reads the store with `ComponentConfig::store_of`. The Avro format reads a `schema_registry` store in mode `confluent` and refuses a store in the others. The JSON, CSV and TSV formats read none and refuse it.

  `store` beside the format key is now a store name, so a deserializer whose only key is a kind named `store` fails at load with "`deserializer:` names no format". In previous versions it loaded. Rename the format kind. A store named on the deserializer in code with `with_store_name` is no longer refused by `PipelineConfig::validate`.
  ([#2703])
- **The `checkpoint.drain_timeout` stop reserve refusal states its range as other durations do** (`spate-core`)

  With a feed that hands its units back, a `checkpoint.drain_timeout` of 5s or less now reads ``checkpoint.drain_timeout: must be more than 5s and at most 1day; found 5s: the `sqs` feed stops reading 5s before the drain deadline to hand its units back``. In previous versions it read ``checkpoint.drain_timeout must be more than 5s, the stop reserve of the `sqs` feed; found 5s``. The same values are refused as before.
  ([#2424])
- **Breaking:** **A deserializer emits every record of a payload after `Flow::Blocked`** (`spate-core`, `spate-test`)

  The `EmitRecord::emit` documentation asks a deserializer to emit every record of its payload, whatever `emit` returns. The chain parks what the sink cannot take yet and moves past the payload, so a record the deserializer holds back is never replayed. In previous versions the documentation said the opposite: stop emitting at `Flow::Blocked`, and the driver retries from the payload. The built-in chain never returns `Flow::Blocked` to a deserializer, in this version or previous ones, so no pipeline lost or replayed records under either rule. A custom deserializer written to the old rule should keep emitting after `Flow::Blocked`.

  `TestDeserializer::split_on` now emits every segment of a payload whatever `emit` returns. In previous versions it stopped at the first `Flow::Blocked`. A test that drives it with `EmitCollector::blocking_after` now sees every segment past the limit counted in `rejected`.
  ([#2546])
- **Breaking:** **An `encoder:` block beside a sink's component key holds the options of the format the sink writes** (`spate-core`, `spate-kafka`, `spate-sqs`)

  A sink section, under `sink:` or a `sinks:` entry, takes an `encoder:` block beside its component key: one key naming the format, with the format's options as its body, in the shape of `deserializer:`. The program's code chooses the format and reads the block with the new `Pipeline::claim_encoder(sink)`, which returns `None` for a sink with no block and an error for a sink name the config does not declare. `PipelineConfig::with_encoder(sink, section)` sets the block in code. Errors inside the body start at `sinks.<name>.encoder.<format>` or `sink.encoder.<format>`.

  The pipeline refuses to start when an installed sink has a block that no code claimed. A sink with a wire format of its own, such as the ClickHouse sink with `format:`, claims none, so a block on it fails startup. A block on a sink the program never installs is named in the startup warning. A component whose kind is named `encoder` can no longer be the only key of a sink section, and such a section fails at load with "names no backend". In previous versions it loaded. Rename the component kind.

  The new `ComponentConfig::deserialize_kind(kind)` decodes a section's body after refusing a section that names another component, at the section's path. `FeedSection::backend_body` now goes through it and takes only the backend's key: drop its second argument. Its refusal is now at `feed.<backend>`, and reads "names `<backend>`, but the component reading it takes `<key>`". The Kafka and SQS feeds refuse a section naming another backend with this text.
  ([#2658])
- **A pause raised while the sink is the limit ends when a write permit frees** (`spate-core`)

  A queue rejection while a shard worker waits for an `inflight.max_per_shard` slot pauses the pipeline thread's lanes. With usage under the high watermark, that pause now ends once no worker waits and the budget and queues are below their low marks, without waiting out `backpressure.min_pause`. In previous versions it lasted at least `min_pause` after the last rejection, so a sink with a slow-write tail kept the source paused after its permits had freed, and the source fell behind. A pause raised over the high watermark, and every other pause, still lasts at least `min_pause`. Under a sink at its limit with many write permits, `spate_backpressure_pause_events_total` rises.
  ([#2408])
- **Breaking:** **The JSON deserializer takes its metrics scope from the chain** (`spate-json`)

  The JSON deserializers count skipped records through the `Meter` the chain hands them. `spate_json_deser_records_dropped_total` now carries `component="<component>.deserializer"` and `component_type="json"`, the same values as the chain's `spate_deser_*` series, so the two join. The chain's `spate_deser_*` series for a JSON deserializer also carry `component_type="json"`, where they carried `"deserializer"`. In previous versions the family was scoped by `JsonDeserializerBuilder::with_metrics` and carried `component="<component>"` and `component_type="deserializer"`, so it did not join the stage series.

  `JsonDeserializerBuilder::with_metrics` is removed. Drop the call: the chain counts the drops. Dashboards and alerts that select these series by `component` or `component_type` need the new values.
  ([#2300])
- **Breaking:** **The JSON format has one config and one hub that hands out each part** (`spate-json`)

  `JsonFormat` hands out the typed deserializer (`serde_deserializer::<T>()`), the untyped one (`value_deserializer()`) and the stream framer factory (`framer_factory(max_record_bytes)`). The `deserializer: { json: ... }` section deserializes into `JsonFormatConfig`, which `JsonFormatConfig::from_component_config` builds and `validate` checks. `JsonFormat::from_component_config` builds the hub from the section, `JsonFormat::new` from a config, and `JsonFormat::default()` from the default config. In previous versions the hub was `JsonDeserializerBuilder` and the config was `JsonSettings`. `from_component_config` and `new` replace `from_component` and `from_settings`, and `serde_deserializer` and `value_deserializer` replace `build_serde` and `build_value`. `new` returns a `Result` and runs `validate`, where `from_settings` returned the builder. The `on_error` and `reject_duplicate_keys` keys and their defaults are unchanged.

  `JsonFormatConfig` and `JsonFraming` are `#[non_exhaustive]`. Code outside the crate can no longer build the config with a struct literal. Start from `JsonFormatConfig::default()` and set the fields instead. A `match` on `JsonFraming` needs a wildcard arm.

  `JsonConfigError` is removed, and every refusal is a `spate_core::config::ConfigError`.
  ([#2311])
- **Breaking:** **JSON encoding moves from the Kafka sink to the JSON format** (`spate-json`, `spate-kafka`, `spate`)

  `JsonFormat::encoder` hands out a `JsonEncoder`, which writes each record as one JSON document. It is a `PayloadEncoder`, so any message sink takes it, and the sink adds the key and headers. It writes with `serde_json`, or with `simd-json` from a format that called `with_simd_json`. `KafkaJsonEncoder`, `KafkaSink::encoder_json`, the `json-simd` feature of `spate-kafka` and the `kafka-json-simd` feature of the `spate` facade are removed.

  `encoder` returns a `Result`. It refuses `on_error` set to `fail` and `reject_duplicate_keys` set to `true`, which only reading uses, with an error at `<path>.on_error` or `<path>.reject_duplicate_keys`. A pipeline that reads JSON with either key set and also writes JSON builds a second `JsonFormat` for writing.

  To migrate, with `json` a `JsonFormat`:

  - `sink.encoder_json::<F>()` is `sink.encoder(json.encoder::<F>()?)`.
  - `KafkaJsonEncoder::new()` is `KafkaFormatEncoder::new(json.encoder::<F>()?)`.
  - `KafkaJsonEncoder::with_key_fn(f)`, a constructor in 0.5, is `KafkaFormatEncoder::new(json.encoder::<F>()?).with_key_fn(f)`.
  - `KafkaJsonEncoder::new().with_simd_json()` is an encoder from `JsonFormat::default().with_simd_json()`.
  - The `json-simd` feature of `spate-kafka` is the `simd-json` feature of `spate-json`. The `kafka-json-simd` feature of the facade is `kafka` and `json-simd`.
  ([#2698])
- **Breaking:** **The JSON format hands a streaming source a framer factory** (`spate-json`)

  `JsonFormat::framer_factory(max_record_bytes)` returns the factory a streaming source takes, such as `S3Source::new`. Each call opens a fresh JSON Lines framer that holds every line to `max_record_bytes` bytes. It frames the same records at the same indexes as `NdjsonFramer` did. `NdjsonFramer` and `NdjsonFramer::new` have no public counterpart: code that passed `|| Box::new(NdjsonFramer::new(n))` passes `JsonFormat::default().framer_factory(n)`, or `framer_factory` on the `JsonFormat` its deserializer comes from. Code that needs one framer calls the factory once.
  ([#2725])
- **Breaking:** **JSON framing is set in code, and a double split stops the pipeline at start** (`spate-json`, `spate-core`)

  `JsonFormat::with_framing` sets how each payload splits into documents, and the default is `JsonFraming::Single`. The `deserializer: { json: ... }` section has no `framing` key now, and a section that has one is refused as an unknown field. In previous versions `framing: ndjson` and `framing: array` set the split in YAML. `JsonSettings::framing` has no counterpart on `JsonFormatConfig`, and `JsonFraming` no longer implements `serde::Deserialize`. `JsonFraming::Ndjson` is renamed `JsonFraming::Lines`.

  The JSON deserializer refuses `JsonFraming::Lines` and `JsonFraming::Array` under a source that frames one record per payload, such as the S3 source with the JSON format's framer factory. `run` then returns `StartError::Config` before the source opens. In previous versions only a chain that called `JsonDeserializerBuilder::for_source_framing` was refused, and a chain that did not call it split each record again. `for_source_framing` and `ChainCtx::source_framing` are removed.

  To migrate, remove `framing` from the pipeline file, and move any code that set `JsonSettings::framing` to the `with_framing` method of `JsonFormat`. For a source that hands over whole payloads, such as the Kafka source, call `.with_framing(JsonFraming::Lines)` or `.with_framing(JsonFraming::Array)` on the `JsonFormat`. Remove any call to `for_source_framing`, because the check now runs when the pipeline starts.
  ([#2349])
- **Breaking:** **The JSON `on_error` field takes the shared `ErrorPolicyWire`** (`spate-json`)

  `JsonFormatConfig::on_error` is a `spate_core::config::ErrorPolicyWire`, also reachable as `spate::config::ErrorPolicyWire`. It replaces `spate_json::OnError`, which is removed. The `on_error` key, its values `skip` and `fail`, and its `skip` default are unchanged, so no pipeline YAML changes. Code that sets the field writes `ErrorPolicyWire::Fail` in place of `OnError::Fail`. `ErrorPolicyWire` is `#[non_exhaustive]`, so a `match` on it needs a wildcard arm. It has no `Default`: code that called `OnError::default()` writes `ErrorPolicyWire::Skip`.
  ([#2664])
- **Breaking:** **The JSON format refuses a section for another component** (`spate-json`)

  `JsonFormat::from_component_config` and `JsonFormatConfig::from_component_config` read only a section that names `json`. A section that names another component, such as `csv:`, fails at its path with ``names `csv`, but the component reading it takes `json`; name it `json:` ``. In previous versions a section for another component loaded as a JSON section when its body was empty or held only JSON keys.
  ([#2675])
- **Breaking:** **A JSON deserializer decodes with simd-json only when its format asks for it** (`spate-json`, `spate`)

  `JsonFormat::with_simd_json` makes the deserializers that format hands out decode with `simd-json`. Every other deserializer decodes with `serde_json`, in any build. The method needs the `simd-json` feature of `spate-json`, which the `json-simd` feature of the `spate` facade turns on. In previous versions that feature was named `simd` on `spate-json`, and it switched every JSON deserializer in the build to `simd-json`.

  To keep decoding with `simd-json`, call `.with_simd_json()` on the `JsonFormat` of each deserializer that should use it. A build that turns on `json-simd` and makes no call decodes with `serde_json`, which is faster than `simd-json` on number-heavy documents. The JSON connector guide's Backends section compares the two parsers.

  `spate_json::BACKEND_ID` and `spate::json::BACKEND_ID` are removed, because a build no longer has one parser.
  ([#2452])
- **Breaking:** **The Kafka sink's compression codec carries the connector's name** (`spate-kafka`)

  `spate_kafka::sink::Compression` is renamed `spate_kafka::KafkaCompression`. Its variants and the `compression` key are unchanged.
  ([#2376])
- **Breaking:** **The Kafka encoder's message size limit is set with a `with_*` setter** (`spate-kafka`)

  `KafkaEncoder::with_max_message_bytes` is a setter on an encoder from `new`. In previous versions it was a constructor.

  To migrate, `KafkaEncoder::with_max_message_bytes(inner, n)` is `KafkaEncoder::new(inner).with_max_message_bytes(n)`.
  ([#2479])
- **Kafka clients quote at most 512 characters of librdkafka's error text** (`spate-kafka`)

  The `librdkafka` warning for an error event, the Kafka feed's stop and rejection errors and its startup refusal, the Kafka sink's rejection reason, and the reasons the Kafka source and feed give for a failed poll show librdkafka's error text cut to 512 characters, with `…` where it was cut. A rejection is still recognized from the whole text. In previous versions they quoted the text whole, up to the 2,047 bytes librdkafka allows, cut on a byte with no mark.
  ([#2585])
- **Breaking:** **Kafka errors carry librdkafka's error as their source** (`spate-kafka`)

  The source's `SourceError`, the sink's `SinkError`, and the feed's `FeedError` and `ConnectError` hold librdkafka's `KafkaError`, or its error code, in their `source()` chain. Their `reason()` says what failed, such as `consumer poll` or `sync commit`, followed by librdkafka's error callback text where the client gave one, such as a rejected login or a failed TLS handshake. In previous versions the reason also held the `KafkaError`'s text. Logs and the pipeline's failure reason print it after the reason, as `spate::error::chain` renders it. Code that read librdkafka's text from `reason()` or from `Display` reads it with `spate::error::chain` instead. The source is for logging, and its type can change when Spate updates its Kafka client.

  The source's `no partition assignment` error carries the last consumer error as its source, and its reason ends with how long ago that error arrived. A start position that could not be settled, and a rebalance error that gave up every partition, count as the last consumer error.

  A client configuration or creation error is never attached: librdkafka quotes the rejected value in it, so the reason keeps naming the key alone.
  ([#2468])
- **The Kafka feed quotes at most 512 characters of a topic setting** (`spate-kafka`)

  The Kafka feed's startup refusals, and the lines the feed and its publisher log at connect, show a topic's `cleanup.policy` and `message.timestamp.type` cut to 512 characters, with `…` where they were cut. The checks still read the whole value. In previous versions the refusals and log lines quoted the value whole, however long the broker reported it.
  ([#2577])
- **A Kafka feed no longer waits out a lagging attempt partition on every gate pass** (`spate-kafka`)

  When the attempt follower stays behind on one attempt partition, only the gate pass that finds it behind now waits the full `delivery_timeout`. That partition keeps the high watermark the pass read, and its units are admitted once the follower reaches it. Later passes do not wait for the partition, so units on the other attempt partitions reach the reader without delay. In previous versions every pass read the lagging partition again and waited the full `delivery_timeout` for it. While the follower stays behind, the warning that names the partition repeats once each `delivery_timeout`.
  ([#2581])
- **A Kafka feed admits the units of the attempt partitions its follower has caught up on** (`spate-kafka`)

  When a gate pass reaches `delivery_timeout` while the attempt follower is still behind on some attempt partitions, the Kafka feed now keeps only the units of those partitions at the gate and admits the rest. The warning names each partition the follower is behind on and the offset it has read up to. In previous versions the pass put every unit it had taken back at the gate. Those units counted against the feed's 128-unit buffer, so a follower that stayed behind on one attempt partition could pause every work partition.
  ([#2572])
- **A Kafka feed keeps reading while one attempt partition cannot be read** (`spate-kafka`)

  Once its 128-unit buffer is full, the Kafka feed parks the units whose attempt partition it cannot read. A parked unit keeps its offset unfinished and drops its body, so the units of the other attempt partitions keep reaching the reader. When the partition can be read again, a new refetch thread reads the parked units back from the work or retry topic on a client of its own, and they reach the reader with their attempt recorded once. In previous versions those units waited at the gate, and once they filled the buffer the feed paused every work partition until that attempt partition returned. The feed parks at most 65,536 units, and past that it pauses as before.

  An attempt write that fails and waits to be sent again counts against a bound of its own, 128 writes, and no longer against the buffer.

  A parked unit whose message retention deletes before the feed reads it back is never read. The feed logs a `warn` line and counts its offset in `spate_kafka_feed_offsets_skipped_total`.

  The feed runs one more client, with `client.id` `spate-feed-refetch` unless the store's or the feed's `rdkafka` map sets one, and one more thread, `spate-kafka-feed-refetch`.
  ([#2573])
- **Breaking:** **The Kafka sink writes any format through `KafkaFormatEncoder`** (`spate-kafka`)

  `KafkaFormatEncoder` writes each message's payload with any `PayloadEncoder`, and keys it with `with_key_fn` over the record or `with_bytes_key_fn` over a record that is bytes. `KafkaSink::encoder(payload)` hands out a keyless one with the sink's `max_message_bytes` guard. `KafkaBytesEncoder` and `KafkaSink::encoder_bytes` are removed.

  `KafkaMessage::payload_mut` returns `&mut BytesMut`, so a payload encoder writes into the message with no copy. `BytesMut` does not implement `io::Write`; wrap it in `spate_core::sink::PayloadWriter`.

  `{:?}` of a `KafkaMessage`, and of the `KafkaEncoder` that holds one, shows the key and payload sizes and the header count, and no record bytes.

  To migrate:

  - `sink.encoder_bytes()` is `sink.encoder(BytesPassthrough)`.
  - `KafkaBytesEncoder::new()` is `KafkaFormatEncoder::new(BytesPassthrough)`.
  - `KafkaBytesEncoder::with_key_fn(f)`, a constructor in 0.5, is `KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(f)`.
  - `serde_json::to_writer(msg.payload_mut(), &value)` is `serde_json::to_writer(PayloadWriter::new(msg.payload_mut()), &value)`.
  ([#2686])
- **An application's own Kafka client can register OpenSSL's exit handler** (`spate-kafka`)

  With the `kafka-tls` feature, librdkafka 2.16.0 calls OpenSSL in the first Kafka client a process builds, whatever that client's security protocol. Spate's own clients initialise OpenSSL first, so OpenSSL registers no exit handler. An `rdkafka` client that the application builds itself before its first Spate client registers that handler. A process that then exits while a Kafka client is still running can end with SIGSEGV or SIGABRT. To avoid this, call `openssl_sys::init()` before building the application's own client. In previous versions, a client without TLS or SASL made no OpenSSL call.
  ([#2355])
- **Breaking:** **The Kafka feed builds from a public `KafkaFeedConfig`** (`spate-kafka`)

  `KafkaFeed::connect` and `KafkaFeedPublisher::connect` take a `KafkaFeedConfig` in place of the `feed:` section, beside the `KafkaStoreConfig` that holds the connection. Code that passed the section calls `KafkaFeed::from_section(&section, io)` or `KafkaFeedPublisher::from_section(&section, io)` instead. Code that builds its pipeline without a file starts from `KafkaFeedConfig::new(group_id, topic, retry_topic, dead_letter_topic, attempt_topic)` and sets the public fields it needs, `attempt_cap` among them. Both `connect`s run `KafkaFeedConfig::validate` before they create a client, and refuse each value it refuses as a configuration error.

  `KafkaFeedConfig` is exported at the crate root and is `#[non_exhaustive]`, so code outside the crate builds it through `new` or `from_section`. The YAML keys and their defaults are unchanged, apart from `brokers`, which the `kafka` store holds.
  ([#2455])
- **Two Kafka source refusals put the keys they name in backticks** (`spate-kafka`)

  `consumers` above 1 with a static member id in the source's `rdkafka` now reads ``source.kafka.consumers: above 1 cannot be combined with `rdkafka."group.instance.id"`: …; set `consumers` to 1 or remove the static member id``. A source `rdkafka` that sets both `auto.offset.reset` and `topic.auto.offset.reset` reads ``source.kafka.rdkafka: sets both `auto.offset.reset` and `topic.auto.offset.reset`: …``, where it put the two keys in double quotes. The same values are refused as before.
  ([#2419])
- **A Kafka source keeps its prefetch through a short pause** (`spate-kafka`)

  When the runtime pauses a lane, the Kafka source now pauses the partition at the consumer only once 2 seconds have passed since the lane was paused with no poll of the lane in that time, across pauses lifted in between. A pause lifted sooner, with a poll before the next, keeps the messages the consumer had prefetched, and the partition is not fetched again. In previous versions every pause purged the prefetch, so under a sink that paused and resumed the source several times a second the consumer could receive each message about twice. Until a pause reaches the consumer, the partition keeps fetching up to `queued.min.messages` and `queued.max.messages.kbytes`, and on a topic with aborted transactions those limits do not count the aborted records. A partition held at `checkpoint.max_pending_batches` now stops fetching about 2 seconds after the runtime pauses it, which it does `backpressure.min_pause` after the partition reaches the limit.
  ([#2417])
- **Breaking:** **The Kafka sink builds through `KafkaSink::new` and `KafkaSink::from_component_config`** (`spate-kafka`)

  `KafkaSink::from_component_config(section)` and `KafkaSink::new(config, store)` replace the free functions `spate_kafka::sink::from_component_config` and `spate_kafka::sink::build`, which are removed. The sources build the same way, and both are reachable from the crate root through `spate_kafka::KafkaSink`. The producers they create are unchanged.

  `KafkaSinkConfig::from_component_config(section)` is new. It deserializes and validates the section without creating a producer, and its errors start at the section's path, such as `sinks.eu.kafka.topic: must not be empty`. It refuses a section that names another component, such as ``sinks.eu.s3: names `s3`, but the component reading it takes `kafka`; name it `kafka:` ``.
  ([#2315])
- **Breaking:** **The Kafka sink's `batch`, `inflight`, `retry` and `breaker` blocks move beside `kafka:`** (`spate-kafka`)

  These four blocks tune the framework's sink pool, so they now sit in the sink section beside `kafka:`, with the other framework sink keys. A block left inside `kafka:` fails at load as an unknown field. Move it up one level:

  ```yaml
  # before
  sink:
    kafka:
      topic: orders
      batch: { linger: 250ms }

  # after
  sink:
    batch: { linger: 250ms }
    kafka:
      topic: orders
  ```

  `KafkaSinkConfig` no longer has the `batch`, `inflight`, `retry` and `breaker` fields, and `KafkaSink` no longer has `pool`. In code, set a block per sink with `SinkOptions::with_batch`, `with_inflight`, `with_retry` or `with_breaker`. The pool's bounds are checked when the pipeline installs the sink, and an error starts at `sink` or `sinks.<name>` in place of `sink.kafka` or `sinks.<name>.kafka`. Pool values are unchanged for a config that set none of the four blocks.
  ([#2365])
- **Breaking:** **`KafkaSource::new` validates its config** (`spate-kafka`)

  `KafkaSource::new` returns `Result<KafkaSource, ConfigError>` and refuses what `KafkaSourceConfig::validate` and `KafkaStoreConfig::validate` refuse, including a TLS or SASL passthrough on a build without the `tls` feature. In previous versions it returned the source, and an invalid config was refused only when the pipeline opened the source, as a fatal error whose reason held the config error's text. `KafkaSource::from_component_config` already refused an invalid config when it built the source.
  ([#2359])
- **Breaking:** **The Kafka source, sink and feed read their connection from a `kafka` store** (`spate-kafka`)

  A `kafka` store under `stores:` holds a Kafka cluster's connection: `brokers`, an `rdkafka` map of librdkafka properties that every client of the store sets, and `tls`. The Kafka source, sink and feed sections name the store with `store:` beside `kafka:`, and several sections can name one store. A section that names no store, or a store of another kind, fails with an error at `<section>.store`. `brokers` is no longer a key of the `kafka:` body, and a body that keeps it fails at load as an unknown field. Move the connection into a store:

  ```yaml
  # before
  source:
    kafka:
      brokers: kafka-1:9093
      topic: orders
      group_id: orders-etl
      rdkafka:
        security.protocol: sasl_ssl
        sasl.mechanism: SCRAM-SHA-256
        sasl.username: "${KAFKA_USER}"
        sasl.password: "${KAFKA_PASSWORD}"
  sink:
    kafka:
      brokers: kafka-1:9093
      topic: orders-enriched
      rdkafka:
        security.protocol: sasl_ssl
        sasl.mechanism: SCRAM-SHA-256
        sasl.username: "${KAFKA_USER}"
        sasl.password: "${KAFKA_PASSWORD}"
        linger.ms: "20"

  # after
  stores:
    cluster:
      kafka:
        brokers: kafka-1:9093
        rdkafka:
          security.protocol: sasl_ssl
          sasl.mechanism: SCRAM-SHA-256
          sasl.username: "${KAFKA_USER}"
          sasl.password: "${KAFKA_PASSWORD}"
  source:
    store: cluster
    kafka:
      topic: orders
      group_id: orders-etl
  sink:
    store: cluster
    kafka:
      topic: orders-enriched
      rdkafka:
        linger.ms: "20"
  ```

  Connection properties are read only from the store's `rdkafka`: `security.protocol`, `ssl.*`, `sasl.*`, `enable.ssl.*`, `enable.sasl.*`, `https.ca.*` and `enable_sasl_queue`, also under a `topic.` prefix. A component's own `rdkafka` refuses them at `<section>.rdkafka."<key>"`. In previous versions each section's `rdkafka` held them. Any other property can go in either map. The store's map is applied first, and a property that both maps set is refused at the component's key, also when the two maps spell it with two names librdkafka reads as one property. A property in the store that only one client role reads, such as the producer property `queue.buffering.max.messages` in a store a source also names, is ignored by clients of the other role, and each of those clients logs a librdkafka warning naming it. For an alias the warning names the property librdkafka maps it to, such as `queue.buffering.max.ms` for `linger.ms`.

  A store's errors start at `stores.<name>.kafka`, such as `stores.cluster.kafka.brokers: must not be empty`. The store refuses a property that a component reading it owns, such as the source's `group.id`, at that position. The warning for a `sasl.password` sent over `sasl_plaintext` names the store's position, such as `stores.cluster.kafka.rdkafka."sasl.password"`, where it named the component's.

  In code, `KafkaStoreConfig` is exported from the crate root and from `spate::kafka`. Build one with `KafkaStoreConfig::new(brokers)`, or read a `stores:` entry with `KafkaStoreConfig::from_component_config`. Its `rdkafka` map holds `Secret` values, which print as `<redacted>`: read one with `Secret::expose`, and set one from a `&str` or a `String` with `.into()`. `KafkaSource::new(config, store)`, `KafkaSink::new(config, store)`, `KafkaFeed::connect(config, store, io)` and `KafkaFeedPublisher::connect(config, store, io)` take the store, and report its errors under `kafka`, such as `kafka.brokers`. `KafkaSourceConfig::new(topic, group_id)` and `KafkaSinkConfig::new(topic)` no longer take the brokers, and `KafkaSourceConfig` and `KafkaSinkConfig` no longer have a `brokers` field. `KafkaSource::from_component_config` and `KafkaSink::from_component_config` read the store their section names. The new `KafkaFeed::from_section(section, io)` and `KafkaFeedPublisher::from_section(section, io)` build from the `feed:` section and the store it names.

  `KafkaSourceConfig::from_component_config` refuses a section that names another component, at the section's path, such as ``source.s3: names `s3`, but the component reading it takes `kafka`; name it `kafka:` ``. In previous versions it read the body whatever component the section named.
  ([#2670])
- **Breaking:** **Kafka topic names the brokers refuse fail at load** (`spate-kafka`)

  Loading a Kafka source, sink or feed refuses a topic name that Apache Kafka and Redpanda refuse: a name of more than 249 characters, the names `.` and `..`, and a name holding a character other than an ASCII letter, a digit, `.`, `_` or `-`. In previous versions such a name loaded, and the sink checked only librdkafka's 512-byte limit. A config with such a name never delivered a record, and now fails at load with the topic key in its error.

  A sink or feed write the broker refuses as an invalid topic now fails as fatal, and the sink's error names its `topic` field. In previous versions the sink retried such a write until the drain deadline, and the feed sent it again.
  ([#2742])
- **Kafka source, sink and feed run on librdkafka 2.16.0** (`spate-kafka`)

  The Kafka connectors now build on `rdkafka` 0.40.0, which bundles librdkafka 2.16.0. In previous versions they built on `rdkafka` 0.39.0 and librdkafka 2.12.1. Three changes in librdkafka are visible to a pipeline.

  When the brokers a Kafka client has learned report its metadata as stale, or a bootstrap broker's address has changed, the client goes back to the bootstrap servers and resolves their addresses again. Messages waiting to be sent go back to their partitions and are sent once the client knows the new leaders. In previous versions the client could keep asking the brokers that reported its metadata as stale, and keep a connected bootstrap broker at its old address.

  The Kafka source no longer commits offsets for an assignment that librdkafka has marked lost, as it does when the consumer's session times out on the client or `max.poll.interval.ms` is exceeded. In previous versions librdkafka sent that commit as it revoked the partitions. With `group.instance.id` set in the source's `rdkafka` map, the broker could answer it with `FENCED_INSTANCE_ID`, which librdkafka treats as fatal, and the run failed. The Kafka feed commits its offsets itself and is unaffected.

  While no broker is reachable, each Kafka client reports `AllBrokersDown` once when the outage starts, then at most once per `reconnect.backoff.max.ms`, which is 10 seconds by default. Each report is a warning under the `librdkafka` target, such as `1/1 brokers are down`. In previous versions librdkafka could report it again each time it went back to the bootstrap servers during the outage.
  ([#2334])
- **Breaking:** **The S3 source refuses a section for another component** (`spate-object-store`)

  `S3Source::from_component_config` and `ObjectSourceConfig::from_component_config` read only a section that names `s3`. A section that names another component, such as `kafka:`, fails at its path with ``names `kafka`, but the component reading it takes `s3`; name it `s3:` ``. In previous versions a section for another component loaded when its body fitted the S3 source's keys.
  ([#2667])
- **Breaking:** **A credential service refusing the S3 source stops it** (`spate-object-store`)

  A `401` or `403` from a service the S3 source gets credentials from fails the pipeline at once. The services are instance metadata, STS for a web identity role, and the container credentials endpoint that ECS task roles and EKS Pod Identity use. An S3 Express session the store refuses with `401` or `403` fails it the same way. The error names the status. In previous versions each of these was retried: a listing failed the lister run after retries, and each read was retried and its unit dead-lettered at the feed's cap.

  `object_store` fetches new credentials 5 minutes before the old ones expire, or 1 minute before for an S3 Express session, so a refusal at that fetch stops the source while the old credentials are still valid. Fix the refusal on the credential service's side: the role, its trust policy, the pod's assignment, or the instance metadata setting.
  ([#2737])
- **Breaking:** **The S3 source ships in `spate-object-store`** (`spate-object-store`)

  The S3 source moves from `spate-s3` into `spate-object-store`, which holds Spate's object-storage sources behind a feature per backend. An application on the `spate` facade with feature `s3` changes no import for this move, and pipeline files read the same. A crate that depends on `spate-s3` directly depends on `spate-object-store` with features `s3` and `source`. It imports `S3Source` from `spate_object_store::s3`, and the types every object-storage source shares from the crate root, as the entry on their neutral names describes. `spate-s3` gets no further release.

  The source's log events move from the `spate_s3::…` targets to `spate_object_store::source::…`, so a `RUST_LOG` filter such as `spate_s3=debug` stops matching them. The move changes no metric name, unit id or job fingerprint.
  ([#2611])
- **Breaking:** **The types every object-storage source shares take neutral names and are exported from the crate root** (`spate-object-store`, `spate`)

  `S3SourceConfig` is renamed `ObjectSourceConfig`, `S3Lane` is renamed `ObjectLane`, `S3Batch` is renamed `ObjectBatch` and `Compression` is renamed `ObjectCompression`. Their fields, variants and methods are unchanged. They are exported from the crate root, `spate_object_store::`, which the `spate` facade re-exports as `spate::object_store`. `SplitDescriptor`, `DescriptorObject`, `SplitRange`, `SplitError`, `DESCRIPTOR_VERSION` and `MAX_UNIT_MEMBERS` keep their names and move there too. In previous versions all of these were exported from `spate::s3`. `S3Source`, `split_id_for` and `split_id_for_range` stay in `spate::s3`.

  To migrate, rename each type and import it from `spate::object_store`. Pipeline files read the same, and no metric name, unit id or job fingerprint changes. The `Debug` output of the config, the lane and the batch prints the new type names.
  ([#2614])
- **Breaking:** **`Assemble`, `StageLifecycle` and `Collector` are sealed, and `TypedChain` and `CollectorFor` are no longer public** (`spate-core`, `spate`)

  Code outside Spate cannot implement `spate_core::ops::Assemble`, `spate_core::ops::StageLifecycle` or `spate_core::ops::Collector`. In previous versions it could, but no public API could add such a type to a chain. To write an operator, implement `Stage` and add it to a chain with `ChainBuilder::stage`. A bound that names one of these traits, such as `N: Collector<…>` in `Stage::push`, still compiles.

  `TypedChain` and `CollectorFor` are no longer exported from `spate_core::ops`, or from `spate`, which re-exports it. No public API took or returned either: a built chain is a `Box<dyn RunnableChain>`, and a `Stage` bounds its output by `Collector`.

  The builder's stage types, such as `Root`, `MapPart` and `Map`, stay public, so code that writes out a builder's type still compiles.
  ([#2551])
- **A queue the sink keeps up with no longer pauses the source** (`spate-core`)

  A rejected `try_send` to a shard queue pauses the pipeline thread's lanes at once only while a shard worker waits for an `inflight.max_per_shard` slot, which means the sink is the limit. While every worker can take work, the thread retries the push and keeps reading, and pauses only once rejections have lasted `backpressure.min_pause` with no push or flush completing. In previous versions every rejection paused the lanes for at least `min_pause`, so a small queue filled by many threads duty-cycled the source while write permits sat idle. The queue still fills, and `spate_queue_full_events_total` counts each retry, so it rises under contention where `spate_backpressure_pause_events_total` falls. A saturated sink still pauses the source at once.
  ([#2397])
- **Breaking:** **A raw payload carries its source's attributes, and is built with a constructor** (`spate-core`, `spate`)

  `RawPayload` has an `attributes` field: the payload's headers, the topic it was read from, and the object it came from, read through `Attributes::headers`, `Attributes::last`, `Attributes::topic` and `Attributes::object`. A header name is bytes, and a value is `None` for a null. A source reports attributes by implementing `AttributeSource`, whose methods all default to none, and setting them with `RawPayload::with_attributes`. `OwnedAttributes` builds attributes for a test and keeps a copy past a batch. The Kafka and S3 sources report attributes, and the other sources shipped with Spate report none.

  `RawPayload` is `#[non_exhaustive]`. Code outside `spate-core` can no longer build one with a struct literal. Build it with `RawPayload::new(bytes, partition, offset, timestamp_ms)`, then `with_key` and `with_attributes`. A field of an existing payload can still be read and assigned.

  `spate_core::deser::WithAttributes` wraps a deserializer so each record it emits carries its payload's attributes, as `Attributed { attributes, value }`, for the operators after it. That record borrows the payload, so a chain over it offers `map_rec` and `try_map_rec`, and `map` and `try_map` return after a `map_rec` maps each record to an owned value. A deserializer that returns `NotReady` replays its payload with the attributes it was polled with.
  ([#2500])
- **Breaking:** **`RunnableChain` is sealed** (`spate-core`, `spate`)

  Code outside Spate cannot implement `spate_core::ops::RunnableChain`. A chain comes from the chain builder, through `SinkedChain::build`, `ChainFactory::make` or `RoutedSplit::build`. In previous versions any type could implement the trait and be returned from the `Pipeline::chains` factory, but such a chain had none of the builder's handling: the deserializer error policy and metrics, and each stage's batch-end, flush and fatal-error steps. To write an operator, implement `Stage` and add it with `ChainBuilder::stage`.

  Code that names `Box<dyn RunnableChain>` or calls a built chain's methods, such as `push_batch` and `flush` in a test, still compiles.
  ([#2554])
- **Breaking:** **The S3 source names itself in each request's `User-Agent`** (`spate-object-store`)

  Each request the S3 source sends carries `User-Agent: spate-object-store/<version>`, so a store's access logs tell Spate's requests apart. In previous versions it carried `object_store/<version>`. A bucket or IAM policy that allows requests on `aws:UserAgent` matching the old value stops matching them. The source's default replaces `AWS_USER_AGENT` from the environment, as its timeout defaults already replace `AWS_CONNECT_TIMEOUT`, `AWS_READ_TIMEOUT` and `AWS_POOL_IDLE_TIMEOUT`. Set `user_agent` in the `s3` store's `object_store` to send another value.

  The `Debug` output of `ObjectSourceConfig` and `S3Source`, and the error from a store that cannot be built, print the source `url` with its userinfo, query and fragment redacted.
  ([#2528])
- **Breaking:** **An `s3` store endpoint with a query fails at load** (`spate-object-store`)

  An `endpoint` or `aws_endpoint_url_s3` in an `s3` store's `object_store` that carries a query, even a bare `?`, now fails at load under any spelling of the key. The client appends each object's path to the endpoint, so the path landed inside the query, and its errors quoted that URI with the query in it. In previous versions an endpoint with a query loaded in the S3 source's `store` map. Remove the query from the endpoint.

  The S3 source's `url` and a job `location` still refuse a query, with new text. The `url` refusal no longer prints the redacted URL:

  ```text
  source.s3.url: carries a query; the store does not read it; set credentials under the `s3` store's `object_store` or the environment
  feed: `location` s3://ops/jobs/a/?<redacted>: carries a query; the store does not read it; set credentials under the `s3` store's `object_store` or the environment
  ```
  ([#2714])
- **Breaking:** **S3 source errors carry the store's error as their source** (`spate-object-store`)

  A `SourceError` from a failed store request, a failed object read or a feed request now holds the store's or the feed's error as its `source()`, and its `reason()` says what the source was doing, such as `listing data`. In previous versions the reason held the store's text after a colon. Logs and the pipeline's failure reason print the store's text after the reason, cut to the same 512-character bound. Code that read the store's text from `reason()` or from `Display` reads it with `spate::error::chain` instead.

  For a certificate from an unknown issuer, the reason ends with the hint to add the issuing CA, and the TLS error follows in the source.
  ([#2458])
- **A lister run asks its feed to check the `feed:` section** (`spate-object-store`)

  `S3Source::list_once` hands the section to the feed's `check_section` before it sends any request, and fails with the feed's refusal, as a worker's run does at startup.
  ([#2447])
- **Two S3 source refusals follow the wording other connectors use** (`spate-object-store`)

  `chunk_bytes: 0` now reads `source.s3.chunk_bytes: must be greater than zero`, where it read `must not be zero`, and the `prefetch_bytes` refusal names `chunk_bytes` in backticks. The same values are refused as before.
  ([#2420])
- **Breaking:** **An S3 source metric is renamed to follow the naming rules** (`spate-object-store`)

  The S3 source now exports `spate_s3_source_remaining_objects`. In previous versions it was `spate_s3_source_objects_remaining`. Its value is unchanged. Dashboards and alerts that select this series need the new name.

  The naming rules for metric families and label keys are written in full under Instrumenting connectors § Contracts.
  ([#2307])
- **Breaking:** **`S3Source::new` takes the framer and a borrowed handle, and validates its config** (`spate-object-store`)

  `S3Source::new(config, store, &io, framer)` and `S3Source::from_component_config(section, &io, framer)` borrow the I/O runtime handle, take the framer factory as an argument, and return `Result<S3Source, ConfigError>`. `new` takes the source's `s3` store as an `S3StoreConfig`, and refuses what `ObjectSourceConfig::validate` and `S3StoreConfig::validate` refuse. `S3Source::with_framer` is removed: pass its factory to the constructor instead.

  In previous versions `new` took the handle by value and returned the source, and the framer came from `with_framer`. A source built in code with an invalid config or no framer was refused only when the pipeline opened it or `list_once` ran.
  ([#2360])
- **Breaking:** **`SplitDescriptor::with_range` is `SplitDescriptor::new_with_range`** (`spate-object-store`)

  The constructor that builds a descriptor over one byte range of an object keeps its arguments and behaviour. To migrate, rename each call.
  ([#2481])
- **Breaking:** **The S3 source reads its connection from an `s3` store** (`spate-object-store`)

  An `s3` store under `stores:` holds the S3 client's settings: `object_store`, the map of `object_store` options the source's `store` key held, and `tls`. The `s3` source section names the store with `store:` beside `s3:`. A source over an `s3://`, `s3a://`, or AWS or R2 `https://` URL must name one, and an empty store, `s3: {}`, takes its credentials and region from the environment. A source over a `file://` URL may name one, which then builds the store of an `s3://` job location.

  ```yaml
  stores:
    exports:
      s3:
        object_store: { region: eu-west-2 }
  source:
    s3: { url: "s3://my-bucket/exports/" }
    store: exports
  ```

  `store` and `tls` inside the `s3:` body fail at load as unknown fields. A store's errors name its keys, such as `stores.exports.s3.object_store."endpont"`. An `object_store` key the S3 client does not know fails at load whatever URL the source reads; in previous versions it was checked only under an S3 URL. `tls.root_ca` beside a `file://` URL now loads; in previous versions it was refused.

  `S3StoreConfig` is exported from `spate::s3`, and from `spate_object_store::s3` with the `s3` feature alone. Its `object_store` map holds `Secret` values, which print as `<redacted>`: read one with `Secret::expose`, and set one from a `&str` or a `String` with `.into()`. `ObjectSourceConfig` no longer has the `store` and `tls` fields.
  ([#2632])
- **Breaking:** **Every URL an `s3` store's client reads meets a rule** (`spate-object-store`)

  Three more options in an `s3` store's `object_store` now fail at load. A `metadata_endpoint` or `endpoint_url_sts` fails when it is not a URL or carries userinfo or a query. A `container_credentials_full_uri` fails when it is not a URL or carries userinfo. In previous versions these loaded as written, and the client quoted a metadata or container URI whole in its errors.

  The endpoint and these three options now meet the same rules when the `AWS_` environment sets them, such as `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3` or `AWS_METADATA_ENDPOINT`. That check runs when the source builds its client at connect. It refuses every value set, including one that run's credentials would not read and an empty one. The refusal names the store and the variable and quotes no part of the value:

  ```text
  building the object store for s3://exports/data/: stores.exports.s3: the value AWS_ENDPOINT_URL sets carries a query; the store does not read it; set credentials under the `s3` store's `object_store` or the environment
  ```

  Fix or unset the option or the variable. `proxy_url` and `container_credentials_relative_uri` are not checked.
  ([#2720])
- **Breaking:** **Framework sink keys sit beside the sink's component key, and `queue.max_bytes` sizes the shard queues from YAML** (`spate-core`)

  A sink section, under `sink:` or a `sinks:` entry, holds one key naming the sink and the framework's sink keys beside it: `queue`, `chunk`, `batch`, `inflight`, `retry` and `breaker`. The `store` and `encoder` keys sit there too, as their own entries describe. Any other key beside the component key fails at load as a second component, so a misspelled key is caught at startup.

  `queue: { max_bytes: 8MiB }` sets the size of each shard's chunk queue. The pipeline divides it by the sink's `chunk.target_bytes` once at startup, rounding up, to get a number of chunk slots. Unset, each queue holds 8 chunks, as before. Zero is refused, and so is a size that makes more slots than a queue can hold. `SinkOptions::with_queue(QueueSection::new(bytes))` is the code equivalent. `SinkOptions::queue_capacity` and `SinkOptions::with_queue_capacity` are removed. To keep a slot count `n` set in code, pass `n × chunk.target_bytes` bytes.

  `chunk` moves out of the component body to sit beside the component key. A `chunk` key inside any component body, a source, deserializer, feed or sink body or a sink's `encoder:` block, is now refused at load, such as `sink.clickhouse.chunk: is reserved, and no component reads it from its body`. Move the block up one level: `sink: { clickhouse: { chunk: {...} } }` becomes `sink: { chunk: {...}, clickhouse: {...} }`. Errors in the block start at `sink.chunk` or `sinks.<name>.chunk`, without the component key.

  `batch`, `inflight`, `retry` and `breaker` beside the component key overlay the connector's base pool field by field, so `batch: { linger: 2s }` keeps the base's row and byte limits. A block set in code with the new `SinkOptions::with_batch`, `with_inflight`, `with_retry` or `with_breaker` replaces the base block whole. A key set both in YAML and in `SinkOptions` on one sink fails at install. The pool bounds run on the resolved pool when the pipeline installs the sink.

  `PipelineConfig::sink` and `PipelineConfig::sinks` now hold a `SinkSection`; `PipelineConfig::new`, `PipelineConfig::new_multi_sink` and `PipelineConfig::sink_config` keep their signatures. `BatchSection`, `InflightSection`, `RetrySection` and `BreakerSection` implement `Serialize`.
  ([#2356])
- **Breaking:** **A pipeline does not start when a deserializer refuses the source's framing** (`spate-core`, `spate-test`)

  `Deserializer` and `RunnableChain` have a new method with a default, `check_source_framing`. The runtime calls it once per chain when the pipeline starts, with the source's `FramingContract`. When it refuses, `run` returns `StartError::Config` with the refusal, before the source opens. The default accepts every contract, so a deserializer that keeps it starts as in previous versions. A deserializer that splits one payload into several records should refuse `FramingContract::PerRecord`, and a deserializer that wraps another should forward the method to the inner one.

  `TestDeserializer::split_on` now refuses a `PerRecord` source, such as the S3 or datagen source, so a pipeline that pairs them fails at start. In previous versions it split each payload the source had already framed. Use `TestDeserializer::passthrough` under such a source.
  ([#2348])
- **Breaking:** **The spate-test doubles and their handles follow one set of names** (`spate-test`)

  The source double is `ScriptedSource`, built by `scripted_source()`, with its lanes `ScriptedLane` and batches `ScriptedBatch`. Its handle is `SourceScript`. In previous versions these were `MemorySource`, `memory_source()`, `MemoryLane`, `MemoryBatch` and `SourceHandle`. The source reports the component type `scripted`, so its own metric family is `spate_scripted_source_opens_total`, and a pipeline config names it `source: { scripted: {} }`. In previous versions it reported `memory`.

  `SourceScript::wait_committed` takes the timeout first, `wait_committed(timeout, partition, offset)`, and panics when the timeout passes, naming the partition and the last offset it committed. In previous versions it took the timeout last and returned a `bool`. Replace `assert!(handle.wait_committed(p, offset, timeout), …)` with `handle.wait_committed(timeout, p, offset)`. `DrainBarrierProbe::wait` also panics when its timeout passes, and returns nothing. In previous versions it returned a `bool`.

  These methods are renamed, with the same behavior: `FeedScript::stopped_receiving` is `stop_receiving_calls`, `FeedScript::depth_reads` is `read_depth_calls`, `FeedScript::confirm_held_publishes` is `release_publishes`, `SinkScript::release_held` is `release_writes`, `WriteOutcome::after` is `with_delay`, and the fixture `test_ack` is `ack_ref`.
  ([#2473])
- **Breaking:** **A failed SQS call carries the AWS SDK's error text as its source** (`spate-sqs`)

  When an SQS call fails, the feed's `FeedError` and `connect`'s `ConnectError` hold the AWS SDK's error text in their `source()` chain. Their `reason()` says what the feed was doing, such as `SQS ReceiveMessage`, and for a certificate from an unknown issuer the hint to add the issuing CA. In previous versions the reason held the SDK's error text. Logs and the pipeline's failure reason print the SDK's error text after the reason, as `spate::error::chain` renders it. The attached error's `Display` and `Debug` print the same text and leave out the HTTP response. The source is for logging, and its type can change when Spate updates its AWS client.
  ([#2466])
- **A failed AWS credentials load no longer repeats its text** (`spate-sqs`)

  When loading AWS credentials fails, the error spate-sqs hands to the AWS SDK now prints "an error occurred while loading credentials" once in its source chain. In previous versions the phrase appeared twice, because spate-sqs wrapped the load's error in a type that printed the same text.
  ([#2457])
- **Breaking:** **An `sqs` store `endpoint` with a query fails at load** (`spate-sqs`)

  An `sqs` store `endpoint` that carries a query, even a bare `?`, now fails at load. The AWS SDK never sent that query, and it logged the query at WARN on every request. The refusal names no parameter or value:

  ```text
  stores.work-queue.sqs.endpoint: carries a query; credentials come from the store's identity keys or the AWS SDK's default provider chain
  ```

  In previous versions `feed.sqs.endpoint` loaded with a query. Remove the query from the endpoint.
  ([#2712])
- **Breaking:** **An SQS endpoint from the AWS configuration meets the store endpoint's rule** (`spate-sqs`)

  When an `sqs` store sets no `endpoint`, the endpoint that `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL` or the shared config file's `endpoint_url` sets now meets the rule the store's `endpoint` meets. Connecting fails at the store when that endpoint is empty, is not an `http` or `https` URL, or carries userinfo or a query. The refusal names the variable that holds the endpoint, or else the shared config files and the store's `profile` when it names one. It quotes no part of the value except a refused scheme:

  ```text
  stores.work-queue.sqs: the SQS endpoint AWS_ENDPOINT_URL_SQS sets carries a query; credentials come from the store's identity keys or the AWS SDK's default provider chain
  ```

  In previous versions the client was built with that endpoint, and the AWS SDK dropped a query from it with a WARN on every request. Fix the variable or the shared config files.
  ([#2719])
- **SQS call errors carry at most 512 characters of the AWS SDK's text** (`spate-sqs`)

  When an SQS call fails, its error carries at most 512 characters of the AWS SDK's error text, with `…` where the text was cut. Logs and the pipeline's failure reason show the same bounded text. In previous versions the error carried the whole text, so a long error message from the service reached every log line that reported the call. When a message is that long, the text after the cut is lost, including the AWS request ID. A queue count that is not a number is quoted to 32 characters with `…` where it is cut, where previous versions cut it with no marker.
  ([#2560])
- **Breaking:** **Instance metadata refusing credentials stops the SQS feed** (`spate-sqs`)

  Instance metadata answering 403 to a credentials load is fatal in the SQS feed: connecting fails as refused, the kind of failure that starting again does not fix. Instance metadata gives this answer when it is turned off for the instance or does not allow the request. In previous versions connecting failed as unavailable, the kind of failure that may pass. Turn instance metadata on for the instance, or give the feed credentials from another source.

  Once a load has succeeded, the AWS SDK answers a failed load with the last credentials instance metadata gave, so a refusal after startup does not stop the feed until those credentials expire. Instance metadata answering 401, which it gives to a session token that is no longer valid, and an instance role that does not trust EC2 are still retried.
  ([#2734])
- **Breaking:** **The SQS feed builds from a public `SqsFeedConfig`** (`spate-sqs`)

  `SqsFeed::connect` takes an `SqsFeedConfig` in place of the `feed:` section, beside the `SqsStoreConfig` that holds the connection. Code that passed the section calls `SqsFeed::from_section(&section, io)` instead. Code that builds its pipeline without a file starts from `SqsFeedConfig::new(queue_url)` and sets the public fields it needs. `connect` runs `SqsFeedConfig::validate` before it calls SQS, so a value in the `sqs:` body that `from_section` refuses is refused there too, as a configuration error.

  `SqsFeedConfig` is `#[non_exhaustive]`, so code outside the crate builds it through `new` or `from_section`. The YAML keys and their defaults are unchanged, apart from `region`, `endpoint` and `tls`, which the `sqs` store holds.

  The feed refuses an `attempt_cap` and a `settling_window` under a minute when the runtime or a lister run hands it the section, so a feed built from a config in code meets the same refusals as one built from the section.
  ([#2454])
- **The SQS feed's client retries sooner and charges most retries more of its per-region quota** (`spate-sqs`)

  The SQS feed now builds on the AWS SDK's current retry behavior. Inside one call, a retry after an error other than throttling waits up to 50 milliseconds at first. In previous versions it waited up to 1 second. Retries after throttling still start at up to 1 second.

  The SDK's retries draw on a quota that every SQS client in the process shares for one region. A retry after an error other than throttling now costs more of it, and a retry after throttling costs the same. Under a burst of failures the SDK stops retrying sooner and hands the error to the feed, which retries the call itself. `spate_sqs_feed_retries_total` can read higher than before for the same failures. A receive that fails this way returns only after the wait its retry would have taken.

  An `x-amz-retry-after` header from SQS is now followed for at most 5 seconds beyond the SDK's own wait. In previous versions it was followed for up to 20 seconds.

  The feed's timeouts, the number of attempts per call and the new connection after a 5xx answer are unchanged.
  ([#2499])
- **SQS feed messages cut the queue attributes and entry errors SQS reports** (`spate-sqs`)

  The startup refusals, the warning for a missing retention and the connect line show the queue's ARN and the dead-letter queue's ARN cut to 512 characters, with `…` where they were cut. A refusal for a redrive policy the feed cannot read shows the policy and the parse error cut the same way. The connect line shows the queue's visibility timeout as seconds, or `unreported` when the queue does not report it as a number. A failed batch entry's code and message, in a publish error and in the debug lines, and the dead-letter queue's URL in a depth reading, are cut to 512 characters too. The checks still read the whole values. In previous versions these messages quoted the values whole, however long SQS reported them, and the connect line showed the visibility timeout as the queue reported it.
  ([#2591])
- **The SQS feed's `settling_window` refusal states its bound as other durations do** (`spate-sqs`)

  A `settling_window` under one minute on an SQS feed now reads ``feed.sqs: `settling_window` must be at least 1m; found 59s: `sqs` message counts take at least a minute to settle``. In previous versions it read ``… must be at least 1m on `sqs`, whose message counts take at least a minute to settle; got 59s``. The same values are refused as before.
  ([#2423])
- **Breaking:** **SSO refusing a profile's role stops the SQS feed** (`spate-sqs`)

  SSO answering 403 to the role an AWS profile names is fatal in the SQS feed: connecting fails as refused, and after startup the feed returns the error to every call and the pipeline stops. SSO gives this answer when the login holds no permission set for the profile's `sso_role_name` and `sso_account_id`. In previous versions the feed retried such a load on every call. Assign the permission set or correct the profile, and restart the pipeline.

  These credential failures are still retried: SSO answering 401, which it gives to an expired or revoked login; an SSO login that has expired and cannot be refreshed; a `credential_process` that fails or prints output the SDK cannot read; and a refusal from the container credentials endpoint.
  ([#2728])
- **Breaking:** **STS refusing a role stops the SQS feed, and an `sqs` store names its AWS identity** (`spate-sqs`)

  STS answering 401 or 403 to a role a credentials load assumes is fatal in the SQS feed: connecting fails as refused, and after startup the feed returns the error to every call and the pipeline stops. This covers a role the store's `role_arn` names, a role a shared config profile names, and a web identity role (IRSA). In previous versions the feed retried such a load on every call. Throttling, any other STS answer and an STS endpoint that does not answer are still retried. Fix the role's trust policy or the caller's permissions, and restart the pipeline.

  An `sqs` store takes four keys for the identity it calls SQS as:

  ```yaml
  stores:
    work-queue:
      sqs:
        profile: queue-reader
        role_arn: "arn:aws:iam::111122223333:role/spate-queue-reader"
        external_id: "${QUEUE_EXTERNAL_ID}"
        role_session_name: spate-feed
  ```

  `profile` names a profile in the AWS shared config and credentials files, and is the store's only credentials source. `role_arn` names an IAM role the store assumes through STS, from the profile's credentials or the default provider chain's. `external_id` and `role_session_name` go with the `AssumeRole` call, require `role_arn`, and are refused at load when their length or characters are ones STS refuses. With none of them set, credentials come from the default provider chain as before. `tls.root_ca` loads beside an `http://` `endpoint` when `role_arn` is set, since STS is called over TLS. In code, `SqsStoreConfig` has the matching fields, with `external_id` as a `Secret`.

  With `role_arn` set, the STS endpoint that `AWS_ENDPOINT_URL_STS`, `AWS_ENDPOINT_URL` or the shared config files set meets the rule the store's `endpoint` meets, and connecting fails at the store when it does not. An `http://` STS endpoint connects and logs one warning at the store's `role_arn` that names where the endpoint came from, since the `AssumeRole` call and the credentials in its reply cross it in the clear:

  ```text
  stores.work-queue.sqs.role_arn: the STS endpoint AWS_ENDPOINT_URL_STS sets uses http://; the credential is sent without TLS
  ```
  ([#2724])
- **Breaking:** **The SQS feed reads its connection from an `sqs` store** (`spate-sqs`)

  An `sqs` store under `stores:` holds the SQS feed's connection: `region`, `endpoint` and `tls`, with the meanings and defaults they had in the feed's body. Every key is optional, so on AWS with the region in the queue URL the store is `sqs: {}`. With none of the store's identity keys set, credentials still come from the AWS SDK's default provider chain. The `feed:` section names the store with `store:` beside `sqs:`. A section that names no store, or a store of another kind, fails with an error at `feed.store`. `region`, `endpoint` and `tls` are no longer keys of the `sqs:` body, and a body that keeps one fails as an unknown field. Move them into a store:

  ```yaml
  # before
  feed:
    sqs:
      queue_url: "http://127.0.0.1:9324/000000000000/jobs"
      region: eu-west-2
      endpoint: "http://127.0.0.1:9324"

  # after
  stores:
    work-queue:
      sqs:
        region: eu-west-2
        endpoint: "http://127.0.0.1:9324"
  feed:
    store: work-queue
    sqs:
      queue_url: "http://127.0.0.1:9324/000000000000/jobs"
  ```

  A store's errors start at `stores.<name>.sqs`, such as `stores.work-queue.sqs.endpoint` for an endpoint that is not an `http` or `https` URL. A missing region and an unusable `tls.root_ca` fail connecting at the store's `region` and `tls.root_ca`, where they named `feed.sqs.region` and `feed.sqs.tls.root_ca`.

  In code, `SqsStoreConfig` is exported from the crate root and from `spate::sqs`. Build one with `SqsStoreConfig::new()` and set its fields, or read a `stores:` entry with `SqsStoreConfig::from_component_config`. `SqsFeed::connect(config, store, io)` takes the store and reports its errors under `sqs`, such as `sqs.endpoint`. `SqsFeedConfig` no longer has `region`, `endpoint` or `tls` fields. The new `SqsFeed::from_section(section, io)` builds from the `feed:` section and the store it names.
  ([#2685])
- **The SQS feed's `visibility` refusal states its bound as other durations do** (`spate-sqs`)

  A `visibility` outside 3s to 12h, or with a part below one second, now reads `feed.sqs.visibility: must be from 3s to 12h in whole seconds; found 2s 500ms`. In previous versions it read `feed.sqs.visibility: must be whole seconds from 3s to 12h; got 2.5s`. The same values are refused as before.
  ([#2425])
- **Breaking:** **`store` beside a component key names a store** (`spate-core`)

  In `source:`, a sink section and `feed:`, a `store` key beside the component key names a `stores:` entry. A component whose kind is named `store` can no longer be the only key of one of those sections, and such a section fails at load with "names no backend". In previous versions it loaded. Rename the component kind.
  ([#2620])
- **Dependency requirements** (`spate-avro`, `spate-clickhouse`, `spate-clickhouse-derive`, `spate-core`, `spate-csv`, `spate-datagen`, `spate-json`, `spate-kafka`, `spate-sqs`)

  The published manifests of these crates carry new requirements for the
  dependencies listed below. Cargo resolves your lockfile against these
  requirements, so a raised requirement can raise the version your project builds
  with. Each line shows the requirement in this release first, then the
  requirement in the previous release. A crate can enable more features than a
  line shows.

  - `apache-avro` (`spate-avro`, `spate-datagen`): `0.23`. Previously `0.22`.
  - `aws-config` (`spate-sqs`): `1.13.3` without default features, with features `credentials-process`, `default-https-client`, `rt-tokio`, `sso`. Previously `1.13` without default features, with features `credentials-process`, `default-https-client`, `rt-tokio`, `sso`.
  - `aws-sdk-sqs` (`spate-sqs`): `1.122` without default features, with features `default-https-client`, `rt-tokio`. Previously `1.114` without default features, with features `default-https-client`, `rt-tokio`.
  - `aws-sdk-sso` (`spate-sqs`): `1.122` without default features. New in this release.
  - `aws-sdk-sts` (`spate-sqs`): `1.127` without default features. New in this release.
  - `aws-smithy-http-client` (`spate-sqs`): `1.5.3` without default features, with features `rustls-aws-lc`. Previously `1.5.1` without default features, with features `rustls-aws-lc`.
  - `itoa` (`spate-csv`): `1.0.18`. New in this release.
  - `rdkafka` (`spate-kafka`): `0.40` with features `zstd`. Previously `0.39` with features `zstd`.
  - `ryu` (`spate-csv`): `1.0.23`. New in this release.
  - `serde` (`spate-avro`, `spate-clickhouse`, `spate-core`, `spate-datagen`, `spate-json`, `spate-kafka`, `spate-sqs`): `1.0.229` with features `derive`. Previously `1.0.228` with features `derive`.
  - `serde_json` (`spate-avro`, `spate-datagen`, `spate-json`, `spate-kafka`, `spate-sqs`): `1.0.157`. Previously `1.0.150`.
  - `syn` (`spate-clickhouse-derive`): `3.0.3` with features `full`. Previously `3` with features `full`.
  - `thiserror` (`spate-avro`, `spate-clickhouse`, `spate-core`, `spate-json`, `spate-kafka`): `2.0.21`. Previously `2.0.18`.
  - `uuid` (`spate-clickhouse`): `1.29.0` without default features. Previously `1.23.3` without default features.

### Removed

- **Breaking:** **`Pipeline` is the only public way to assemble a pipeline** (`spate-core`, `spate`)

  A pipeline is assembled with the `Pipeline` builder, and a custom sink plugs into it through `SinkBundle`. In previous versions the layer the builder composes was public too, so a program could assemble a pipeline from its parts. These items are no longer public, under `spate_core` or under `spate`, which re-exports it:

  - `PipelineRuntime::new`, `with_options`, `with_io_runtime`, `with_feed` and `with_seeded_feed`. `PipelineRuntime` itself stays public as the type `Pipeline::into_runtime` returns, with `shutdown_handle` and `run`. `Pipeline` has `with_options`, `with_feed` and `with_seeded_feed` of its own.
  - `pipeline::metrics_settings`, `pipeline::SinkRuntime` and `pipeline::SinkDrainFn`.
  - `sink::SinkPool`, `sink::SinkFailures`, `sink::SinkDrainFn` and `SinkParts::effective_replica_labels`.
  - `metrics::SinkShardMetrics`, `metrics::FlushReason` and `metrics::BackoffGuard`.

  The builder covers what these did, with five exceptions. It builds its own tokio runtime with `pipeline.io_threads` workers, so a program cannot hand it a runtime it configured. It drains each sink through its own sink workers, so a drain that is not a sink pool cannot be used. It builds the in-flight budget itself. It refuses sink pool values that `SinkPoolConfig::validate` refuses. It always calls `telemetry::init`, which installs Spate's JSON subscriber process-wide when no global subscriber is installed. Open an issue for a builder option if your program needs one of these.

  A host program keeps its own logging and metrics. A global `tracing` subscriber installed before `Pipeline::from_config` stays installed. A metrics recorder installed before it stays installed too: the builder logs a warning, Spate's series go to that recorder, and the admin server's `/metrics` answers 404.
  ([#2534])
- **Breaking:** **The Avro and ClickHouse crates no longer re-export `TlsSection`** (`spate-avro`, `spate-clickhouse`)

  `TlsSection` is reached only at `spate::tls::TlsSection`, or at `spate_core::tls::TlsSection` in code that depends on `spate-core` directly. The paths `spate::avro::TlsSection`, `spate::clickhouse::TlsSection` and `spate::clickhouse::config::TlsSection` are removed, and so are `spate_avro::TlsSection`, `spate_clickhouse::TlsSection` and `spate_clickhouse::config::TlsSection`. They named the same type, so code that imported it from both connectors did not compile. Change each such import to `spate::tls::TlsSection`. The `tls:` YAML blocks and their behaviour are unchanged.
  ([#2373])
- **Breaking:** **`StartError::AdminBind` is removed** (`spate-core`, `spate`)

  `Pipeline::from_config` binds the admin server, and an address the process cannot take fails the build with `BuildError::AdminBind`. In previous versions `PipelineRuntime::run` could also return `StartError::AdminBind`, for a runtime assembled by hand. A `match` on `StartError` that names the variant no longer compiles: remove that arm, and handle the bind failure on `BuildError::AdminBind`.
  ([#2536])

### Fixed

- **The Avro deserializer refuses a schema whose named types do not resolve** (`spate-avro`)

  A `raw` or `single_object` schema that parses but whose named types do not resolve, such as one that defines a name twice, fails the build for every deserializer. In previous versions `build_value` and `build_serde` accepted it, and every record then failed as `SchemaUnavailable`: dropped under Skip, or stopping the run on the first record under Fail. Such a schema from the registry is negatively cached for `negative_cache_ttl`, as a schema the parser rejects is, and its records follow the error policy.
  ([#2574])
- **Breaking:** **`#[derive(ClickHouseRow)]` refuses `#[clickhouse(...)]` input it does not read** (`spate-clickhouse-derive`)

  A struct-level `#[clickhouse(...)]` now fails to compile when it holds a key other than `crate`, gives `crate` twice, or gives `crate` with no value. `#[clickhouse(...)]` on a field fails to compile too. In previous versions the derive ignored all of these. A misspelled key such as `krate` fell back to the automatic crate path, and a field attribute such as `#[clickhouse(rename = "...")]` renamed nothing.

  To fix a struct that no longer compiles, spell the key `crate` and give it once. To name a column, replace a field's `#[clickhouse(...)]` with `#[serde(rename = "...")]`.
  ([#2741])
- **Breaking:** **`#[derive(ClickHouseRow)]` refuses a struct-level serde `tag`, `transparent` or `into`** (`spate-clickhouse-derive`)

  A row struct that carries `#[serde(tag = "...")]`, `#[serde(transparent)]` or `#[serde(into = "...")]` now fails to compile, with an error that names the attribute. Each one makes serde write something other than the struct's declared fields. In previous versions the derive accepted them. The generated `COLUMNS` then disagreed with the row, and only the sink's run-time checks could catch it. An `into` type that writes the same field names in the same order did work.

  To keep that `into` case, pass the `into` type to the sink with `connect::<Owned<YourIntoType>>()` and derive `ClickHouseRow` on it, or implement `ClickHouseRow` by hand on the original struct. For `tag`, declare the tag as a field. Remove `transparent`.
  ([#2740])
- **The ClickHouse sink fails an insert the server answers with `TOO_LARGE_ARRAY_SIZE` or `TOO_LARGE_STRING_SIZE`** (`spate-clickhouse`)

  An insert whose body is over one of the server's size limits is now a fatal error, handled as any fatal sink write is. In previous versions the batch retried until the drain deadline. Under `format: rowbinary` the sink's own encoder reaches these answers when a record's String value is over `format_binary_max_string_size`, or an Array or Map value is over `format_binary_max_array_size`. A caller's own `ChunkEncoder`, or frames passed to `write_batch` directly, can also write a block header over the server's limits. A function a materialized view runs on the rows, a damaged stored part, or a replica whose profile sets a lower cap also answers these codes and now stops the sink, where a retry could have reached another replica.
  ([#2370])
- **The ClickHouse sink fails an insert the server answers with `SYNTAX_ERROR` or `UNKNOWN_TYPE`** (`spate-clickhouse`)

  An insert whose body carries a type name the server cannot parse, or one that names no type, is now a fatal error, handled as any fatal sink write is. In previous versions the batch retried until the drain deadline. The sink's own encoders do not write such a body; a caller's own `ChunkEncoder`, or frames passed to `write_batch` directly, can. A stored `Dynamic` or `JSON` part with a bad type name, read by a materialized view during the insert, also answers these codes and now stops the sink, where a retry could have reached another replica.
  ([#2363])
- **Breaking:** **A pipeline built in code is held to the backpressure bounds the loader enforces** (`spate-core`)

  `Pipeline::from_config` refuses a config built in code whose `backpressure.max_inflight_bytes` is zero, or whose ratios fall outside `0 < low_ratio < high_ratio <= 1`. It returns `BuildError::Config` with the text loading the same values from YAML gives. In previous versions equal ratios ran, and the other values panicked the thread that called `run`. `BackpressureParams::from_budget` holds the same rule: it now panics on equal ratios, and its panic messages read as the loader's errors. Loading a config refuses the same values.
  ([#2487])
- **Breaking:** **A hand-built `Meter` refuses a name that could land in a framework or component series** (`spate-core`)

  `Meter::with_namespace` panics when the namespace begins with a reserved root, such as `source_active`, or holds a role segment (`source`, `sink`, `feed`, `deser`) at any position, such as `kafka_feed`. A `Meter` built with `Meter::new`, `ChainCtx::meter` or `with_namespace` also panics on a local name that holds a role segment at any position, such as `http_sink_errors_total`. Every `Meter` panics on a local name that holds a character outside lowercase `[a-z0-9_]`, such as `feed-units_total`, because the Prometheus exporter rewrites any other character to `_`. In previous versions these names were accepted. Such a name could match a framework series, such as `spate_source_active_lanes`, or the series the runtime scopes for a component as `spate_<component_type>_<role>_*`, with the same labels. A counter then summed into that series, and a gauge overwrote it.

  A source, sink, feed or deserializer whose `component_type` begins with a reserved root, such as `queue_reader`, receives no `Meter` from the runtime and logs a warning that names the root. Its framework stage metrics are unaffected. In previous versions it received a `Meter`, and its families rendered under the framework's `spate_<root>_*` names.

  A `Meter` the runtime hands a component needs no change. A namespace built by hand drops its role segment, and its families render under that namespace: `with_namespace("kafka_feed")` becomes `with_namespace("kafka")`, and a family renders as `spate_kafka_*`. A test therefore no longer reproduces the runtime's role-scoped names.
  ([#2531])
- **The `distributed_check` guard names the `SHOW COLUMNS` grant it needs** (`spate-clickhouse`)

  The sink account needs `SHOW COLUMNS` on the `Distributed` table that `distributed_check.table` names. From ClickHouse 26.11, an account without it sees the table's row in `system.tables` with an empty definition. `ClickHouseSinkBuilder::connect` then fails with an error of kind `Refused` that names the missing grant. In previous versions the permissions page named `SHOW TABLES`, which is not enough on ClickHouse 26.11, and the guard reported a definition it could not parse. Replace `SHOW TABLES` with `SHOW COLUMNS` on the `Distributed` table; it works on every supported ClickHouse version.
  ([#2549])
- **`run` returns when a pipeline thread does not stop** (`spate-core`)

  `run` waits for each pipeline thread until 500 ms past the deadline the drain set for them. It then logs each thread still running at `ERROR` with the time since it last went round its loop, and returns while that thread runs on. A run that had otherwise completed exits `Failed` with the component `driver-N` for the first such thread; a run that had already failed keeps its own report. In previous versions `run` waited for the thread with no bound, so a lane whose `poll` blocked past its timeout during a shutdown kept `run` from returning. A thread held in a call ends once the call returns, and one that loops without taking its shutdown message runs until the process exits. Pipeline threads also log to the `tracing` subscriber that is the default on the thread that calls `run`.
  ([#2413])
- **Kafka source and feed: a drop reaches a revocation behind log or statistics events** (`spate-kafka`)

  Dropping the Kafka source or the Kafka feed now reads the consumer's queue length up to four times, and serves what each read finds. A log or statistics event that arrives during one read's serve no longer leaves a queued revocation for the consumer's close. In previous versions the drop read the length once, and such an event left the revocation to the close. For a feed member that held no partitions, with the group coordinator lost, the drop then did not return. A revocation that queues after the last read, or stays behind a new event at each read, is still left to the close.
  ([#2304])
- **A Kafka feed reads an attempt partition again once its leader returns** (`spate-kafka`)

  When a watermark read of an attempt partition fails, the Kafka feed's gate now asks the broker for the attempt topic's metadata before its next pass. Once the partition has a leader again, the gate reads it within a few passes and admits its units. In previous versions librdkafka kept the answer that the partition had no leader, and every later read failed with `UnknownPartition` until that cache entry expired after `metadata.max.age.ms`, 15 minutes by default. The partition's units waited at the gate meanwhile, and once 128 units waited the feed paused every work partition. A pass whose reads all succeed sends no extra request.
  ([#2451])
- **Kafka source lag reads 0 on a partition that returns to a consumer committed to its end** (`spate-kafka`)

  When a rebalance gave a partition back to a consumer that had committed it during an earlier assignment, `spate_source_lag_records` measured from that consumer's old commit. Another member had since committed the partition further, so the gauge read above 0 on a partition with nothing left to read. The figure held until the consumer committed the partition again, which needs a new record. The source now measures lag from the later of librdkafka's committed offset and the offset the assignment started at. A partition whose committed offset is above its end when assigned can hold its last lag figure, or one measured from an older commit, until the consumer commits a record read from below that offset.
  ([#2621])
- **A Kafka source or feed fetches each partition once when it takes an assignment** (`spate-kafka`)

  The Kafka source now pauses each partition at the consumer before it accepts the assignment, so no fetch completes before the source sets up the partition's lane. The Kafka feed does the same for each partition it seeks to its committed offset, and for every partition when it is stopping or holds as many units as it buffers. In previous versions a fetch that completed just after the assignment was discarded and the same records were fetched again, so `spate_kafka_source_rx_messages_total` or `spate_kafka_feed_rx_messages_total` could count a partition's first batch twice. Each record still reached the pipeline once.
  ([#2430])
- **The Kafka source's fatal error for an offset reset under `auto.offset.reset: error` names the partition** (`spate-kafka`)

  A partition whose committed offset is past the log end, or below its start, or missing, fails the run with an error that names the partition, such as `partition 0 poll: …`. In previous versions a reset librdkafka reported while the source was still accepting the assignment arrived as `consumer poll: …` without the partition. The run stopped with a fatal error in both cases, and the error class is unchanged.
  ([#2569])
- **Kafka message, message byte and rebalance counters advance after a pipeline is rebuilt in the same process** (`spate-kafka`)

  A Kafka source, sink or feed dropped and rebuilt under the same name gets a new librdkafka client whose totals start from zero. `spate_kafka_source_rx_messages_total`, `spate_kafka_source_rx_message_bytes_total`, `spate_kafka_source_group_rebalances_total`, `spate_kafka_sink_tx_messages_total`, `spate_kafka_sink_tx_message_bytes_total` and their `spate_kafka_feed_*` counterparts stayed flat until the new client's total passed the old one, so `rate()` read 0 for that time. They now add what each total grew by between snapshots and carry on from their last values. A total that falls within one client, as when librdkafka reports a topic as missing and drops its partitions, no longer holds the counter flat: the snapshot in which it falls adds nothing, and counting resumes from the lower total. A Kafka feed run by a second pipeline also counts only what its clients' statistics totals grew by after the last snapshot the earlier pipeline counted. In previous versions the second pipeline's request, byte, retry, timeout, connect, disconnect and broker error counters started from the clients' whole totals, which counted them twice when both pipelines had the same name.
  ([#2631])
- **The SQS feed gives up a fail or hand-back retry that wakes at its unit's deadline** (`spate-sqs`)

  When a fail or hand-back call fails transiently, the feed waits and sends it again, until the earliest deadline among the units in the batch or a close's bound. The feed now checks that limit again when the wait ends. If the wait ended at or past it, the batch is given up unsent. A fail given up at its unit's deadline counts in `spate_sqs_feed_fails_dropped_total`, and one given up at a close's bound is reported by the close. In previous versions the retry was sent anyway, so a visibility change could reach SQS after the message was visible to other readers again. A timer can end its wait up to a millisecond late, and later on a busy runtime. A delete retry is still sent when its wait ends late, because a delete still applies past the deadline.
  ([#2663])

### Security

- **The Kafka feed reads a message whose header name is not UTF-8** (`spate-kafka`)

  The Kafka feed reads a work-topic or retry-topic message whatever bytes its header names hold. A message that names a unit is delivered as that unit. A message whose key is not UTF-8 goes to the dead-letter topic with every header name and value as it was sent. One case is as it was: a message whose header block the Kafka client cannot parse is read as a message with no headers, so its dead-letter copy has none. Redpanda stores such a record and Apache Kafka refuses it. In previous versions, from 0.4.0, one message with a header name that was not valid UTF-8 stopped the pipeline with a fatal error (`the Kafka feed's consumer thread panicked`). Its offset was never committed, so every restart of the group read the same message and stopped again, until an operator moved the group's committed offset past it. Any client that could produce to the work topic could send such a message. Two smaller behaviors change with this. A dead-letter copy keeps a header name that holds a NUL byte whole; in previous versions the copy's name ended at the NUL. A header on a retry-topic message is read as `spate.origin` when its name is exactly those bytes; in previous versions a name that continued after a NUL was read as `spate.origin` too.
  ([#2750])
- **The workspace requires `serde_json` 1.0.157** (`spate-json`)

  Every crate that depends on `serde_json` requires 1.0.157 or later, which fixes RUSTSEC-2026-0649 and RUSTSEC-2026-0650. Both apply when `serde_json`'s `raw_value` feature is on, which `spate-json`'s `raw-value` feature turns on, and so does any other crate in the build that enables it. With 1.0.154, a record holding deeply nested `$serde_json::private::RawValue` objects overflowed the stack and aborted the process when the untyped JSON deserializer decoded it. With 1.0.157 the record is refused under the deserializer's error policy. RUSTSEC-2026-0649 let a `RawValue` read from a `serde_json::Map` hold text that is not one JSON value.
  ([#2617])

### Contributors

- Marcus Kainth
- D.r.e.A.m.e.R

[#2292]: https://github.com/spate-etl/spate/pull/2292
[#2300]: https://github.com/spate-etl/spate/pull/2300
[#2301]: https://github.com/spate-etl/spate/pull/2301
[#2304]: https://github.com/spate-etl/spate/pull/2304
[#2305]: https://github.com/spate-etl/spate/pull/2305
[#2306]: https://github.com/spate-etl/spate/pull/2306
[#2307]: https://github.com/spate-etl/spate/pull/2307
[#2311]: https://github.com/spate-etl/spate/pull/2311
[#2313]: https://github.com/spate-etl/spate/pull/2313
[#2315]: https://github.com/spate-etl/spate/pull/2315
[#2333]: https://github.com/spate-etl/spate/pull/2333
[#2334]: https://github.com/spate-etl/spate/pull/2334
[#2338]: https://github.com/spate-etl/spate/pull/2338
[#2342]: https://github.com/spate-etl/spate/pull/2342
[#2348]: https://github.com/spate-etl/spate/pull/2348
[#2349]: https://github.com/spate-etl/spate/pull/2349
[#2355]: https://github.com/spate-etl/spate/pull/2355
[#2356]: https://github.com/spate-etl/spate/pull/2356
[#2358]: https://github.com/spate-etl/spate/pull/2358
[#2359]: https://github.com/spate-etl/spate/pull/2359
[#2360]: https://github.com/spate-etl/spate/pull/2360
[#2363]: https://github.com/spate-etl/spate/pull/2363
[#2365]: https://github.com/spate-etl/spate/pull/2365
[#2368]: https://github.com/spate-etl/spate/pull/2368
[#2370]: https://github.com/spate-etl/spate/pull/2370
[#2373]: https://github.com/spate-etl/spate/pull/2373
[#2374]: https://github.com/spate-etl/spate/pull/2374
[#2375]: https://github.com/spate-etl/spate/pull/2375
[#2376]: https://github.com/spate-etl/spate/pull/2376
[#2378]: https://github.com/spate-etl/spate/pull/2378
[#2385]: https://github.com/spate-etl/spate/pull/2385
[#2386]: https://github.com/spate-etl/spate/pull/2386
[#2393]: https://github.com/spate-etl/spate/pull/2393
[#2397]: https://github.com/spate-etl/spate/pull/2397
[#2408]: https://github.com/spate-etl/spate/pull/2408
[#2412]: https://github.com/spate-etl/spate/pull/2412
[#2413]: https://github.com/spate-etl/spate/pull/2413
[#2416]: https://github.com/spate-etl/spate/pull/2416
[#2417]: https://github.com/spate-etl/spate/pull/2417
[#2418]: https://github.com/spate-etl/spate/pull/2418
[#2419]: https://github.com/spate-etl/spate/pull/2419
[#2420]: https://github.com/spate-etl/spate/pull/2420
[#2421]: https://github.com/spate-etl/spate/pull/2421
[#2422]: https://github.com/spate-etl/spate/pull/2422
[#2423]: https://github.com/spate-etl/spate/pull/2423
[#2424]: https://github.com/spate-etl/spate/pull/2424
[#2425]: https://github.com/spate-etl/spate/pull/2425
[#2429]: https://github.com/spate-etl/spate/pull/2429
[#2430]: https://github.com/spate-etl/spate/pull/2430
[#2432]: https://github.com/spate-etl/spate/pull/2432
[#2433]: https://github.com/spate-etl/spate/pull/2433
[#2434]: https://github.com/spate-etl/spate/pull/2434
[#2436]: https://github.com/spate-etl/spate/pull/2436
[#2438]: https://github.com/spate-etl/spate/pull/2438
[#2440]: https://github.com/spate-etl/spate/pull/2440
[#2446]: https://github.com/spate-etl/spate/pull/2446
[#2447]: https://github.com/spate-etl/spate/pull/2447
[#2451]: https://github.com/spate-etl/spate/pull/2451
[#2452]: https://github.com/spate-etl/spate/pull/2452
[#2454]: https://github.com/spate-etl/spate/pull/2454
[#2455]: https://github.com/spate-etl/spate/pull/2455
[#2457]: https://github.com/spate-etl/spate/pull/2457
[#2458]: https://github.com/spate-etl/spate/pull/2458
[#2464]: https://github.com/spate-etl/spate/pull/2464
[#2465]: https://github.com/spate-etl/spate/pull/2465
[#2466]: https://github.com/spate-etl/spate/pull/2466
[#2467]: https://github.com/spate-etl/spate/pull/2467
[#2468]: https://github.com/spate-etl/spate/pull/2468
[#2470]: https://github.com/spate-etl/spate/pull/2470
[#2472]: https://github.com/spate-etl/spate/pull/2472
[#2473]: https://github.com/spate-etl/spate/pull/2473
[#2477]: https://github.com/spate-etl/spate/pull/2477
[#2479]: https://github.com/spate-etl/spate/pull/2479
[#2481]: https://github.com/spate-etl/spate/pull/2481
[#2485]: https://github.com/spate-etl/spate/pull/2485
[#2487]: https://github.com/spate-etl/spate/pull/2487
[#2496]: https://github.com/spate-etl/spate/pull/2496
[#2499]: https://github.com/spate-etl/spate/pull/2499
[#2500]: https://github.com/spate-etl/spate/pull/2500
[#2504]: https://github.com/spate-etl/spate/pull/2504
[#2505]: https://github.com/spate-etl/spate/pull/2505
[#2520]: https://github.com/spate-etl/spate/pull/2520
[#2525]: https://github.com/spate-etl/spate/pull/2525
[#2526]: https://github.com/spate-etl/spate/pull/2526
[#2528]: https://github.com/spate-etl/spate/pull/2528
[#2531]: https://github.com/spate-etl/spate/pull/2531
[#2534]: https://github.com/spate-etl/spate/pull/2534
[#2536]: https://github.com/spate-etl/spate/pull/2536
[#2541]: https://github.com/spate-etl/spate/pull/2541
[#2546]: https://github.com/spate-etl/spate/pull/2546
[#2549]: https://github.com/spate-etl/spate/pull/2549
[#2551]: https://github.com/spate-etl/spate/pull/2551
[#2552]: https://github.com/spate-etl/spate/pull/2552
[#2553]: https://github.com/spate-etl/spate/pull/2553
[#2554]: https://github.com/spate-etl/spate/pull/2554
[#2560]: https://github.com/spate-etl/spate/pull/2560
[#2562]: https://github.com/spate-etl/spate/pull/2562
[#2566]: https://github.com/spate-etl/spate/pull/2566
[#2569]: https://github.com/spate-etl/spate/pull/2569
[#2572]: https://github.com/spate-etl/spate/pull/2572
[#2573]: https://github.com/spate-etl/spate/pull/2573
[#2574]: https://github.com/spate-etl/spate/pull/2574
[#2577]: https://github.com/spate-etl/spate/pull/2577
[#2581]: https://github.com/spate-etl/spate/pull/2581
[#2585]: https://github.com/spate-etl/spate/pull/2585
[#2588]: https://github.com/spate-etl/spate/pull/2588
[#2590]: https://github.com/spate-etl/spate/pull/2590
[#2591]: https://github.com/spate-etl/spate/pull/2591
[#2611]: https://github.com/spate-etl/spate/pull/2611
[#2613]: https://github.com/spate-etl/spate/pull/2613
[#2614]: https://github.com/spate-etl/spate/pull/2614
[#2617]: https://github.com/spate-etl/spate/pull/2617
[#2620]: https://github.com/spate-etl/spate/pull/2620
[#2621]: https://github.com/spate-etl/spate/pull/2621
[#2622]: https://github.com/spate-etl/spate/pull/2622
[#2627]: https://github.com/spate-etl/spate/pull/2627
[#2630]: https://github.com/spate-etl/spate/pull/2630
[#2631]: https://github.com/spate-etl/spate/pull/2631
[#2632]: https://github.com/spate-etl/spate/pull/2632
[#2633]: https://github.com/spate-etl/spate/pull/2633
[#2650]: https://github.com/spate-etl/spate/pull/2650
[#2652]: https://github.com/spate-etl/spate/pull/2652
[#2655]: https://github.com/spate-etl/spate/pull/2655
[#2658]: https://github.com/spate-etl/spate/pull/2658
[#2663]: https://github.com/spate-etl/spate/pull/2663
[#2664]: https://github.com/spate-etl/spate/pull/2664
[#2667]: https://github.com/spate-etl/spate/pull/2667
[#2670]: https://github.com/spate-etl/spate/pull/2670
[#2674]: https://github.com/spate-etl/spate/pull/2674
[#2675]: https://github.com/spate-etl/spate/pull/2675
[#2677]: https://github.com/spate-etl/spate/pull/2677
[#2683]: https://github.com/spate-etl/spate/pull/2683
[#2685]: https://github.com/spate-etl/spate/pull/2685
[#2686]: https://github.com/spate-etl/spate/pull/2686
[#2687]: https://github.com/spate-etl/spate/pull/2687
[#2691]: https://github.com/spate-etl/spate/pull/2691
[#2693]: https://github.com/spate-etl/spate/pull/2693
[#2695]: https://github.com/spate-etl/spate/pull/2695
[#2696]: https://github.com/spate-etl/spate/pull/2696
[#2697]: https://github.com/spate-etl/spate/pull/2697
[#2698]: https://github.com/spate-etl/spate/pull/2698
[#2703]: https://github.com/spate-etl/spate/pull/2703
[#2704]: https://github.com/spate-etl/spate/pull/2704
[#2706]: https://github.com/spate-etl/spate/pull/2706
[#2709]: https://github.com/spate-etl/spate/pull/2709
[#2711]: https://github.com/spate-etl/spate/pull/2711
[#2712]: https://github.com/spate-etl/spate/pull/2712
[#2713]: https://github.com/spate-etl/spate/pull/2713
[#2714]: https://github.com/spate-etl/spate/pull/2714
[#2719]: https://github.com/spate-etl/spate/pull/2719
[#2720]: https://github.com/spate-etl/spate/pull/2720
[#2721]: https://github.com/spate-etl/spate/pull/2721
[#2724]: https://github.com/spate-etl/spate/pull/2724
[#2725]: https://github.com/spate-etl/spate/pull/2725
[#2728]: https://github.com/spate-etl/spate/pull/2728
[#2732]: https://github.com/spate-etl/spate/pull/2732
[#2734]: https://github.com/spate-etl/spate/pull/2734
[#2736]: https://github.com/spate-etl/spate/pull/2736
[#2737]: https://github.com/spate-etl/spate/pull/2737
[#2740]: https://github.com/spate-etl/spate/pull/2740
[#2741]: https://github.com/spate-etl/spate/pull/2741
[#2742]: https://github.com/spate-etl/spate/pull/2742
[#2743]: https://github.com/spate-etl/spate/pull/2743
[#2744]: https://github.com/spate-etl/spate/pull/2744
[#2750]: https://github.com/spate-etl/spate/pull/2750

## [0.5.0] — 2026-11-20

### Added

- **Cleartext registry password warning** (`spate-avro`)

  A non-empty `registry.password` with an `http://` registry URL now logs one warning when the deserializer is built, naming `deserializer.avro.registry.password`. The pipeline keeps running.
  ([#2201])
- **Cleartext password warning** (`spate-clickhouse`)

  A non-empty `password` with an `http://` replica or `distributed_check.endpoint` now logs one warning when the sink is built, and so does a non-empty `password` under `settings` with an `http://` replica. Each warning names its key. The pipeline keeps running.
  ([#2217])
- **ClickHouse startup timeout** (`spate-clickhouse`)

  The ClickHouse sink has a new setting, `timeouts.startup`, with a default of `30s`. It bounds each request the sink sends a replica while it is built: the schema read, the settings check and the `distributed_check` queries. A replica that accepts the connection and gives no answer within the bound fails startup with an error naming the replica and the setting. In previous versions the schema read had no bound, so such a replica left the pipeline waiting in startup with no log line. Raise the value if a replica takes longer than 30 seconds to answer `system.columns`.
  ([#2014])
- **`spate_core::clock::tokio::before` races a future against a deadline on an injected clock** (`spate-core`)

  `before(clock, at, fut)` returns `Some` with the future's output, or `None` once `clock` reaches `at`. The future is polled first, so an output that is ready as the deadline passes is returned. The deadline still fires when the future spends tokio's cooperative scheduling budget on every poll.
  ([#1958])
- **`spate_core::config::Denylist` refuses a passthrough key the connector owns** (`spate-core`)

  A `Denylist` holds the keys a connector owns in one passthrough map, each with the reason it is owned. `Denylist::new` compares keys by exact spelling. `normalized_by` adds the library's mapping of a key to one spelling per setting, applied to both the written key and the owned one, so every spelling the library accepts is refused. `Denylist::check` takes the passthrough's path and its keys and returns a `ReservedKeyError` for the first key that names an owned one. Its message reads `<path>."<key>" cannot be overridden: <why>`, adds which owned key it sets when the key was written another way, and never holds the value. A connector puts its section in front of that message. The items are also available as `spate::config::Denylist` and `spate::config::ReservedKeyError`.
  ([#1915])
- **`spate_core::config::SectionPath` builds a config error from a component's section path** (`spate-core`)

  `SectionPath` builds a config error that starts where a component section sits in the file. `SectionPath::source`, `SectionPath::sink` and `SectionPath::feed` give the path for a config built in code, and `ComponentConfig::path` gives the path of a loaded section. `SectionPath::invalid(field, message)` returns `ConfigError::Component` with context `<path>.<field>`, such as `source.kafka.brokers: must not be empty`. `SectionPath::error(message)` returns one with context `<path>`, for an error about the whole section. The type is also available as `spate::config::SectionPath`.

  An error decoding a `sinks:` entry's body with `ComponentConfig::deserialize_into` now starts at the entry's name, such as `sinks.eu.clickhouse.table`. Errors a connector's own validation writes keep their current form. Config load and the pipeline builder report a `chunk:` mistake in the same form, `sinks.eu.clickhouse.chunk.target_bytes: must be greater than zero`, as `ConfigError::Component`. The single `sink:` form reads `sink.clickhouse.chunk.target_bytes: …`. The builder's own sink errors start with `sink` or `sinks.<name>`, such as `sinks.eu: batch.max_rows must be at least 1`.

  In previous versions an error from `ComponentConfig::deserialize_into` on an entry started at `sink.<type>`, with no name. A `chunk.target_bytes` error was a `ConfigError::Validation` that read `sinks.eu: chunk.target_bytes …` at load and `sink "eu": chunk.target_bytes …` at the builder. On the single `sink:` form it named no section. Code that matches these errors by variant or by text needs updating.
  ([#1930])
- **`spate_core::config::UrlRule` checks a URL key at load** (`spate-core`)

  A `UrlRule` holds the schemes a URL key accepts and where credentials go instead of the URL. `UrlRule::new` accepts any scheme, and `schemes` limits the rule to a list, compared without regard to ASCII case. `UrlRule::check` returns the parsed `url::Url`, or a `UrlRuleError` for a value that is not a URL, one with no `//` after its scheme, a scheme off the list, or a URL that names a user or a password, checked in that order. A value such as `user:pass@host` parses with the user name as its scheme, so it is refused for having no `//` before the scheme is named. The error message states the problem without the key or the value, such as `must be a URL with scheme http or https; found ftp` or `carries userinfo; set them in user and password`, and a connector puts its key in front of it. The items are also available as `spate::config::UrlRule` and `spate::config::UrlRuleError`.
  ([#1984])
- **Cleartext credential warning** (`spate-core`)

  `SectionPath::warn_cleartext_credential` logs one warning when a configured credential is sent without TLS. The line names the credential's key and the setting that leaves the connection unencrypted. Both arguments are `'static` strings, so no value read from the config reaches the line. `SectionPath::deserializer` gives the path of a `deserializer:` section, beside `source`, `sink` and `feed`.
  ([#2189])
- **`spate_core::error::chain`, `RateLimit::hot_path` and `spate_core::rng::SplitMix64` for connectors** (`spate-core`)

  `chain(err)` renders an error and each error in its source chain, joined by `": "`. `RateLimit::hot_path()` is the limiter for a warning on the record path, five events per ten seconds, and is `const` so it can initialize a `static`. `SplitMix64::new(seed)` is a seeded generator whose `next_u64` yields the same stream for the same seed on every platform. It is not cryptographic. All three are also available under `spate::`.
  ([#1985])
- **Shared TLS trust roots for connectors** (`spate-core`, `spate`)

  A new `tls-roots` feature adds `spate::tls`, which loads the roots a connector's TLS client verifies servers against. It keeps the system certificates that rustls accepts and adds the certificates in a `root_ca` file. It never falls back to a bundled root set: a connector with an `https://` endpoint calls `TrustRoots::require_any`, which fails at load when no usable root remains and names the fixes. `spate::tls::TlsSection` is the `tls:` section with its `root_ca` key. The new `spate::tls_reason!` macro gives the reason text for a rustls error and, for a certificate from an unknown issuer, says where to install its CA. The ClickHouse sink, the Avro registry client, the SQS feed and the S3 source load their roots through it.
  ([#2181])
- **The CPU features line at start** (`spate-core`)

  The first pipeline to start in a process logs one `INFO` line under the message `cpu features`. It names the CPU architecture, the SIMD features the build compiles in, and the SIMD features the process can use on the host. In a default x86_64 build, the parsing and decompression libraries a pipeline uses choose their SIMD code from those features at run time. On aarch64, NEON is part of the target's baseline, so the build compiles the NEON code in. A virtual machine can hide features that its CPU has. A feature the build compiles in is always reported as usable, without asking the CPU.
  ([#2074])
- **`spate_core::config::check_duration` refuses a duration outside a range** (`spate-core`)

  `check_duration` takes a `Duration` and a `DurationBounds`, which hold a floor, an optional ceiling, and whether `0s` is allowed. Both ends are inclusive. It returns a `DurationBoundsError` whose message states the bounds and the value found, without the key, such as `must be from 20s to 1day; found 5s`. A connector puts its key and the reason for the bound around that message. The items are also available as `spate::config::check_duration`.

  The `checkpoint.interval` refusal uses it. Its message reads `checkpoint.interval must be at least 100ms; found 50ms: …`, and the value is written in configuration form, such as `99ms 500us`. In previous versions it read `checkpoint.interval must be at least 100ms (got 50ms): …`, and a value such as 99.5 milliseconds was written as `99.5ms` in place of `99ms 500us`. The bounds of `checkpoint.interval` and `feed.settling_window` are unchanged, and so is the `feed.settling_window` message.
  ([#1668])
- **`spate_core::feed::ConnectError` for a feed backend that cannot connect** (`spate-core`)

  A feed backend's `connect` can return `ConnectError`. `Config` carries a `feed:` section the backend cannot read. `Refused` means starting again fails the same way, and `Unavailable` means a later start may succeed. `Refused` and `Unavailable` name the backend in their text, such as `the Kafka feed cannot start: …` or `Kafka is unavailable: …`. A backend builds one with `ConnectError::refused`, `ConnectError::unavailable`, or `ConnectError::from_class`, which maps `ErrorClass::Retryable` to `Unavailable` and `Fatal` or `RecordLevel` to `Refused`.
  ([#1904])
- **Shared helpers for a feed backend's `feed:` section** (`spate-core`)

  A feed backend outside spate-core can read its section with the same rules as the in-process feed. `FeedSection::backend_body` decodes the backend's body and refuses a section that names another backend, with context `feed`. `FeedSection::attempt_cap_or_default` returns the section's `attempt_cap`, or `spate_core::feed::DEFAULT_ATTEMPT_CAP`, which is 10. `FeedError::gone` builds the Gone error for a receipt the feed no longer holds, and `spate_core::feed::memory::BACKEND` is the in-process feed's key, `memory`.

  `MemoryFeed::from_section` refuses `location` and `settling_window` with `ConfigError::Validation`, using the same message as loading a file. In previous versions it returned `ConfigError::Component` with context `feed` and a different message.
  ([#1866])
- **Cleartext SASL password warning** (`spate-kafka`)

  A Kafka source, sink, feed or feed publisher whose `rdkafka` passthrough sends a non-empty `sasl.password` with `security.protocol` set to `sasl_plaintext`, in any case, now logs one warning naming `rdkafka."sasl.password"` when its client is built. The pipeline keeps running.
  ([#2239])
- **Opt-in `simd-json` encoding for the Kafka sink** (`spate-kafka`)

  With feature `kafka-json-simd` on the `spate` facade, `KafkaJsonEncoder::with_simd_json` serializes a sink's records with `simd-json`, which checks string bytes 16 or 32 at a time. It spends fewer instructions than `serde_json` on records that carry long text, and more on records of short strings and numbers. Only a sink whose encoder calls it changes; every other sink keeps `serde_json`.

  The output is valid JSON that decodes to the same value, with these differences: an `f32` is written as the `f64` it widens to, an exponent carries no `+`, a map with `bool`, `f32`, `f64` or `Option` keys fails the record, and an error carries `simd-json`'s message. A record type that holds `serde_json::value::RawValue`, or a `serde_json::Value` while `serde_json`'s `arbitrary_precision` feature is on, is written wrong with no error, so such a type stays on the default encoder.
  ([#1927])
- **Kafka source fails on a partition left off its leader** (`spate-kafka`)

  The Kafka source has a new setting, `misplaced_partition_timeout`, with a default of `60s`. A partition leader move can leave librdkafka fetching an owned partition from a broker that no longer leads it, and the client never moves it back, so the partition stops being consumed with no error. The source now reads each partition's broker and leader from the statistics snapshots. When they differ for longer than the timeout, across at least three snapshots, the source reports a fatal error naming the partition and both brokers, and a restart resumes the partition from its committed offset. The check is off when `statistics_interval` is `0s` or the `rdkafka` map sets a non-empty `client.rack`. Set it to `0s` to turn it off.
  ([#2250])
- **The Kafka source can run several consumers per process** (`spate-kafka`)

  `source.kafka.consumers` sets how many consumers the source runs, default `1`. Each consumer is a separate member of the consumer group with its own share of the partitions, and each adds one fetch in flight per broker it reads from. Previously the source always ran one consumer, so every partition was fetched through one connection per broker. Raise the count when the source is bound by fetching, as the Kafka source tuning page describes; on one measured setup with the sink's storage removed, two consumers raised steady-state throughput by 38%, and four and eight by 27–28% at the process's CPU limit. With more than one consumer, consumer `k` sends `client.id` with a `-k` suffix, so a broker quota keyed on the unsuffixed id does not apply to it, and the `spate_kafka_source_*` series carry a `client="consumer-k"` label. Consumer `k`'s lines under the `librdkafka` target carry a `consumer=k` field. `group.instance.id` requires `consumers: 1`. With the default of `1`, the client id, every metric series and every line under the `librdkafka` target are unchanged. At every consumer count, the source sets librdkafka's `fetch.queue.backoff.ms` to 10 ms unless the `rdkafka` map sets it. At librdkafka's 1000 ms, a partition whose queue filled was not fetched again for a second, which left pipeline threads idle once several consumers kept the queues full; at one consumer the change measured no difference in throughput or CPU.
  ([#1653])
- **A named value for a record with no event time** (`spate-core`)

  `NO_EVENT_TIME_MS` is `i64::MAX`, and a source reports it as `RecordMeta::event_time_ms` or `RawPayload::timestamp_ms` for a record that has no event time. The event basis of `metrics.e2e_basis` ages a batch from ingest when no record in it has an event time, and a record carrying this value does not change the minimum of the others. A custom source that reports 0 for a record with no event time is still read as an event at the epoch, so it should report `NO_EVENT_TIME_MS` instead.
  ([#2179])
- **`rate_limited_warn!` takes the event's instant** (`spate-core`)

  `rate_limited_warn!(limit, at: now, ...)` decides whether to log on the `Instant` it is given, the way `RateLimit::check_at` does. A connector that reads time through an injected clock passes that clock's reading, so a test clock decides when the window rolls. In previous versions the macro always read the system clock. The form without `at:` is unchanged.
  ([#2183])
- **`spate_core::feed::ReaderSignal` holds a feed's reader-side state** (`spate-core`)

  A feed implementation keeps `ReaderSignal` inside the state its own lock guards. `set_waker(waker, ready)` holds the reader's waker and wakes it at once when units are ready. `latch(reason)` records a fatal error, keeps the first one, wakes the reader and reports whether this call latched it. `fail_soon(reason)` holds a retryable error for the next `receive`. `check` is the guard at the top of `receive`: it returns the latched error on every call, otherwise the retryable error once. The holder takes no lock of its own, and each wake never blocks, so all of these are safe to call under the feed's lock.
  ([#1848])
- **S3 events through EventBridge** (`spate-s3`)

  The S3 source reads the AWS S3 events an EventBridge rule sends to its feed, besides the notifications a bucket sends straight to the queue. An `Object Created` event is read at its key as written, since EventBridge sends the key unencoded, and its object meets the same bucket, prefix, size, key and ETag checks as a notification record's. An event is read only when its `detail.event-version` is `1.` followed by digits. The other types S3 sends to EventBridge, such as `Object Deleted`, are acknowledged with nothing read, and any other type, such as `AWS API Call via CloudTrail`, is failed back to the feed. In previous versions the source failed every EventBridge event back, and the feed dead-lettered it at its cap.

  The reasons the source gives for failing a notification back are reworded. A record for another bucket reads `the object is in the bucket "<bucket>", which this source does not read`, where it read `the record names the bucket`. A record with no size, an ETag `If-Match` cannot carry, or a version the source refuses reads `the object "<key>"`, where it read `the record for "<key>"`, and names a `version id` where it named `versionId`. These reasons appear in the warning `failing an unreadable unit` and in the reason sent with the feed's fail. Update any log search or alert that matches the old text.
  ([#2180])
- **The S3 source reads a seeded in-process feed without listing, and ends the run once the feed settles** (`spate-s3`)

  On a `MemoryFeed` passed with `Pipeline::seeded_feed` the source lists nothing. The run ends by itself once every unit is acknowledged or dead-lettered, with no settling window. A dead-lettered unit does not fail the run: the source logs the count at `WARN` and the run exits `ExitState::Completed`, so the code that seeded the feed reads `MemoryFeed::dead_letters` and `MemoryFeed::unsettled` to learn which units were not read. A unit whose batch the sink abandons is failed back to the feed, which delivers it again or dead-letters it at its cap. The source refuses a seeded feed on any other backend at startup. A feed passed with `Pipeline::feed` behaves as before.
  ([#1959])
- **The S3 source trusts a private CA through `tls.root_ca`** (`spate-s3`)

  `source: { s3: { tls: { root_ca: <path> } } }` names a PEM bundle whose certificates the source trusts in addition to the system trust store, for its store and credential calls. A file that cannot be read, holds no certificate or holds one that does not parse fails opening the source at `source.s3.tls.root_ca`. The key is refused at load when `url` is not an S3 store, or when `store` sets an endpoint that is not `https://`. With `disable_system_certificates: "true"` under `store`, the source trusts the `tls.root_ca` certificates alone. A certificate from an unknown issuer now fails with a hint to add the issuing CA to the system trust store, or to `tls.root_ca` when the source accepts that key, naming `tls.root_ca` alone with `disable_system_certificates`.
  ([#2233])
- **A feed filled in code can be passed as seeded, and `MemoryFeed` names its unsettled units** (`spate-core`)

  `Pipeline::seeded_feed` and `PipelineRuntime::with_seeded_feed` pass a feed that code filled before the run and does not publish into afterwards. The source receives it as the new `FeedOrigin::Seeded`, which tells it that the feed holds the run's whole input. A feed passed to `Pipeline::feed` still arrives as `FeedOrigin::Given`.

  `MemoryFeed::unsettled` returns the units that are neither acknowledged nor dead-lettered. Together with `MemoryFeed::dead_letters`, it names every unit a run did not finish. A run stopped by a shutdown still exits `ExitState::Completed`, so a caller that reports each unit as done or not reads these two lists. An id can appear more than once, because a source may re-enqueue a unit under its own id.
  ([#1950])
- **`spate_core::backoff::Backoff` computes a capped exponential retry delay** (`spate-core`)

  `Backoff::new(initial, max)` doubles from `initial` up to `max`. `with_multiplier` sets the growth factor, `with_jitter` the fraction of each delay randomized away, and `with_seed` the seed of that draw. `next_delay` returns the next wait, and `reset` starts the schedule again from `initial`. A delay never exceeds `max`, jitter only shortens it, and it is zero only when `initial` or `max` is. Every method accepts any input without panicking. The constructor and the `with_*` methods are `const`, so a schedule can be declared as a `const` item. The type is also available as `spate::backoff::Backoff`. A sink's `retry` settings behave as before.
  ([#1693])
- **`SourceError` and `SinkError` gain constructors and a `class()` accessor** (`spate-core`)

  `new(class, reason)` builds an error of any class, and `fatal`, `retryable` and `record_level` build one of that class. `class()` returns the class of any variant, so a connector reads it without matching on the non-exhaustive enum, and `reason()` returns the cause. `with_class` and `map_reason` return the error with one field replaced. The methods are also available on `spate::error::SourceError` and `spate::error::SinkError`. Error messages are unchanged.
  ([#1731])
- **`Source::stalled` tells a source which partitions are stalled behind a failed batch** (`spate-core`)

  The runtime calls `Source::stalled` on each commit tick while a partition's watermark is stalled behind a failed batch, such as one the sink abandoned, and names every stalled partition. A source can revoke the partition's lanes to end the stall and give its input back for another read. A source that does nothing keeps the existing behaviour: `checkpoint.stalled_fail_after` fails the run, and the input replays after a restart. The default implementation does nothing, so existing sources need no change.
  ([#1974])
- **A Confluent-framed payload for deserializer tests** (`spate-test`)

  `spate_test::confluent_frame` writes a payload in the Confluent wire format: the magic byte `0x00`, the schema id big-endian, then the payload. It builds the input a schema-registry deserializer reads, such as one in the `avro` feature's `confluent` mode.
  ([#2128])
- **A helper that replays a payload until the deserializer is ready** (`spate-test`)

  `deserialize_until_ready` replays a payload through a deserializer until it answers something other than `NotReady`, as the pipeline does, and returns that answer. A closure runs before each replay, so a test can move a test clock or drive the runtime a fetch runs on. Its timeout only catches a hang: past it, the panic says the test hung and carries the last `NotReady` reason.
  ([#2175])
- **A log capture for the whole process** (`spate-test`)

  `LogCapture::install_global` installs a `tracing` subscriber at a chosen level as the process's global default and returns its capture. Lines from every thread without a subscriber of its own reach it, including threads a client library starts, which the thread-scoped `capture_logs` does not see. A process has one global subscriber, so a test that calls it needs a test binary of its own, and a second call panics. The lines it captures, and those `capture_logs` and `show_logs` write, carry no ANSI color codes. Before, they carried them when another crate in the build turned on `tracing-subscriber`'s `ansi` feature and `NO_COLOR` was unset or empty, so an assertion on a line's text could fail.
  ([#2110])
- **A thread-scoped log capture read during the call** (`spate-test`)

  `LogCapture::during` runs a closure under the subscriber `capture_logs` uses, writing to a capture the test holds, and returns what the closure returns. The test can read that capture from another thread while the closure still runs, for example to wait for the line that names the admin server's address before it stops a pipeline. `capture_logs` returns its lines only once its closure ends. The subscriber is scoped to the calling thread, so the test needs no binary of its own.
  ([#2113])
- **`passthrough_runtime` assembles the usual test pipeline** (`spate-test`)

  `spate_test::passthrough_runtime` builds a runtime from a pipeline, a source, a sink and an encoder, with one chain from the source through the encoder to the sink and signal handling off.
  ([#1715])
- **A wait that reports the last value it read** (`spate-test`)

  `wait_for_value` polls a read until a predicate holds for its value, and returns that value. When it reaches its bound, the panic says the test hung, as `wait_until`'s does, and adds the last value read, so a hang shows the state the test was stuck on.
  ([#1931])
- **The SQS feed trusts a private CA through `tls.root_ca`** (`spate-sqs`)

  `feed: { sqs: { tls: { root_ca: <path> } } }` names a PEM bundle whose certificates the feed trusts in addition to the system trust store, for its SQS, region and credential calls. A file that cannot be read, holds no certificate or holds one that does not parse fails connecting at `feed.sqs.tls.root_ca`, before any certificate reaches the AWS SDK. The key is refused when `endpoint` is set and is not `https://`.
  ([#2227])
- **`spate_core::task::ThreadBound` bounds a future on a thread of its own** (`spate-core`)

  `ThreadBound::new(name, limit)` holds a future to a limit that fires on any runtime, including one whose timer nothing drives. `with_clock` times it on an injected clock, and `with_rejection` adds a check that ends the work early. `run` returns the output, or a `BoundError` saying why it ended.
  ([#1819])
- **`spate::tls::client_roots` gives a reqwest-based client its trust roots** (`spate-core`, `spate`)

  `client_roots` returns `ClientRoots::Add` on Apple platforms, Windows and Android, where the client keeps reqwest's platform verifier and adds the certificates in a `root_ca` file. Elsewhere it returns `ClientRoots::Only`, the system certificates and the `root_ca` ones, for the client to verify against alone. On those other platforms, with its `needs_root` argument set, an empty set fails at load with `TrustError::NoRoots`. On Android a `root_ca` file fails with the new `TrustError::Unsupported`, because the platform verifier there takes no added roots. `PLATFORM_VERIFIER` says which case applies on the current platform, `is_https` says whether an endpoint string is an `https://` URL, and `SystemRoots::default()` is an empty store for a client whose operator turned the system store off.
  ([#2245])

### Changed

- **On Android, `registry.tls.root_ca` is refused as a registry client error** (`spate-avro`)

  On Android, a deserializer with `registry.tls.root_ca` set fails to build with `AvroConfigError::Registry` and the text `avro schema registry client: registry.tls.root_ca: is not supported on Android`. In previous versions it failed with `AvroConfigError::Invalid` and the text `avro configuration: registry.tls.root_ca is not supported on Android`. The setting is still refused, so only code that matches on the variant or the text needs updating. Other platforms are not affected.
  ([#2251])
- **The Avro deserializer's schema fetch backoff is jittered** (`spate-avro`)

  After a transient registry failure, each later fetch of a schema id waits a random 80% to 100% of its step. The steps still start at 200 ms and double up to 5 s. In previous versions every id waited the exact step, so replicas whose fetches failed together fetched again at the same instants.
  ([#2202])
- **Breaking:** **The Avro registry client no longer falls back to the Mozilla root bundle** (`spate-avro`)

  On Linux and other Unix systems other than macOS, an `https://` registry fails the deserializer at startup when the system trust store yields no usable certificate and `registry.tls.root_ca` is not set. The error is at `registry.tls.root_ca` and names the fixes: install a CA bundle, point `SSL_CERT_FILE` at one, or set `registry.tls.root_ca` to the CA that signs the registry. In previous versions the client logged a warning and verified the registry against the Mozilla root bundle compiled into the binary. Errors reading the system trust store no longer log at warn: a read that still yields usable certificates logs them at debug, and on an `http://` registry a store that yields none logs nothing. An `http://` registry still starts with an empty store, and a redirect or proxy that takes it to `https://` now fails the handshake with a reason that names the system trust store. macOS, Windows and Android keep the operating system's verifier and are unaffected. `spate_avro::TlsSection` is now `spate::tls::TlsSection`, re-exported under the same path with the same field.
  ([#2207])
- **The Avro deserializer's `registry.url` refusals are reworded** (`spate-avro`)

  A `registry.url` carrying a user or password reads `avro configuration: registry.url carries userinfo; set them in registry.username and registry.password`, and one with another scheme reads `registry.url must be a URL with scheme http or https; found ftp`. A value written without `//` after its scheme, such as `localhost:8081`, reads ``registry.url has no `//` after its scheme``. In previous versions they read `registry.url contains credentials; …` and `registry.url must be an http:// or https:// URL`. The set of values refused is unchanged.
  ([#1991])
- **The datum Avro deserializer validates long strings with SIMD** (`spate-avro`)

  `AvroDatumDeserializer` checks that strings are valid UTF-8 with the `simdutf8` crate, which uses SIMD on x86_64 and aarch64. A string of 64 bytes or more now takes fewer instructions to validate, and the drop is largest on non-ASCII text. This also covers `bytes` and `fixed` fields decoded into a string. Previously every string was validated by the standard library, which has no SIMD path. A string shorter than 64 bytes goes through a length test and then the standard library's check, so records whose strings are all short take slightly more instructions to decode, under 1% in the crate's decode benchmarks. The value and serde deserializers are unchanged. The same input is accepted and rejected as before, with the same error messages.
  ([#2246])
- **The unknown-schema-id warning is limited per Avro deserializer builder** (`spate-avro`)

  The `registry reports schema id unknown` warning is logged at most five times per ten seconds for each builder that `AvroDeserializerBuilder::from_settings` or `from_component` returns. Its clones and every deserializer built from them share that limit. In previous versions the limit covered the whole process, so a process that built two builders logged at most five of these warnings between them. Such a process can now log up to five for each.
  ([#2184])
- **Breaking:** **`WatermarkController::tick` takes the queue reading as a closure** (`spate-core`)

  The second argument of `tick` is `impl FnOnce() -> bool`. The controller calls it only while paused, with no rejected send since the last tick and in-flight usage at or below the low watermark. In previous versions the argument was a `bool`, and a pipeline thread read every shard queue of its sinks on each poll to compute it, even while running unpaused. A caller that passed a `bool` now passes `|| value`. Pause and resume decisions are unchanged.
  ([#2266])
- **Spate requires `bytes` 1.12.2** (`spate-core`, `spate-clickhouse`)

  Spate now requires `bytes` 1.12.2 or later, which marks `BytesMut::put_slice` as `#[inline]`. The ClickHouse encoders write most values through it, directly or through methods such as `put_u32_le`, so a build without link-time optimization (LTO) now inlines those writes. Previously a build could resolve `bytes` 1.11.1 or 1.12.1, where each of those writes made an out-of-line call unless the binary enabled LTO across crates. Code that uses `bytes` through the `spate_core::bytes` re-export now gets 1.12.2 as well.
  ([#2276])
- **ClickHouse configuration errors start at the path of the key they refuse** (`spate-clickhouse`)

  An error from the ClickHouse sink's configuration starts with the path of the key it refuses, then a colon, such as `sink.clickhouse.table: …` or `sink.clickhouse.distributed_check.sharding_key: …`. A rule on one shard or replica names it by index, in the form decode errors already use, such as `sink.clickhouse.shards[0].replicas[1]: must be a URL with scheme http or https; found ftp` or `sink.clickhouse.shards[1].weight: must be at least 1`. A sink built from a `sinks:` entry with `spate_clickhouse::from_component_config` names the entry, such as `sinks.eu.clickhouse.table: …`. An error whose text already names its key starts at the section, such as `sinks.eu.clickhouse: settings."insert_deduplicate" cannot be overridden: …`. A sink built in code with `spate_clickhouse::config::build` reports at `sink.clickhouse`. A section built with `ComponentConfig::new` and never placed in a pipeline config reports at its tag alone, such as `clickhouse.table: …`, as its decode errors already did. These errors are now `ConfigError::Component`. A `SchemaError::Columns` from `with_row` reads ``sink.clickhouse: column `id` is listed more than once``.

  In previous versions these errors were `ConfigError::Validation` and read `invalid configuration: sink.clickhouse: …`, and a sink built from a `sinks:` entry did not name the entry. A `SchemaError::Columns` carried the same `invalid configuration: ` prefix. Two messages also changed their words: `shard 0 has no replicas` now reads `sink.clickhouse.shards[0].replicas: must not be empty`, and `shard 0 weight must be at least 1` reads `sink.clickhouse.shards[0].weight: must be at least 1`. Code that matches these errors by variant or by text needs updating.
  ([#1935])
- **The ClickHouse sink's Native encoder no longer allocates for each new `LowCardinality` value** (`spate-clickhouse`)

  A `LowCardinality(String)` or `LowCardinality(Nullable(String))` column looks up each value against the block's dictionary bytes. Previously each value new to a block was also copied into a heap allocation of its own, once per block it appeared in. The bytes sent to ClickHouse are unchanged.
  ([#2083])
- **The ClickHouse sink writes LowCardinality keys with fewer instructions** (`spate-clickhouse`)

  The Native encoder writes all of a block's LowCardinality keys in one pass into space it sets aside once, and holds each key in four bytes while the block fills. In previous versions it wrote each key with a separate buffer call and held each key in eight bytes. Tables with LowCardinality columns take fewer instructions to encode, and the bytes sent to ClickHouse are unchanged. A block in which one LowCardinality column reaches 2^32 distinct values, which takes at least 24 GiB, now fails the pipeline with an error that names `chunk.target_bytes`. A smaller `chunk.target_bytes` avoids it.
  ([#2082])
- **The ClickHouse sink's lz4 codec reuses its hash tables** (`spate-clickhouse`)

  An lz4 frame allocates no hash table once the codec has coded a chunk of its size: the codec keeps one table for chunks under 64 KiB and one for larger chunks. Compressed bytes are unchanged. Previously every frame allocated a new 8 or 16 KiB table.
  ([#1816])
- **Breaking:** **The ClickHouse sink no longer falls back to the Mozilla root bundle** (`spate-clickhouse`)

  A sink with an `https://` replica or `distributed_check.endpoint` fails at startup when the system trust store yields no usable certificate and `tls.root_ca` is not set. The error is at `sink.clickhouse.tls.root_ca` and names the fixes: install a CA bundle, point `SSL_CERT_FILE` at one, or set `tls.root_ca` to the CA that signs the replicas. In previous versions the sink logged a warning and verified replicas against the Mozilla root bundle compiled into the binary. A sink with only `http://` URLs reads no trust store and is unaffected. `spate_clickhouse::TlsSection` is now `spate::tls::TlsSection`, re-exported under the same path with the same field.
  ([#2194])
- **The ClickHouse sink names the reason a reserved setting is refused** (`spate-clickhouse`)

  A reserved setting in the sink's `settings` map fails at load with the message every connector uses for an owned key, and the reason the sink owns it, such as ``sink.clickhouse: settings."wait_end_of_query" cannot be overridden: forced to `1`: the server answers once the insert and its materialized views are done, and the checkpoint commits behind that answer``. In previous versions it read ``sink.clickhouse: setting `insert_deduplicate` is managed by the sink and cannot be overridden``, with no reason. Only the exact names are refused, because ClickHouse has no alias of them and fails a request that spells one otherwise.
  ([#1921])
- **The ClickHouse sink names the batch key it refuses** (`spate-clickhouse`)

  A `sink.clickhouse` section with `batch.max_rows: 0` fails at load with `sink.clickhouse: batch.max_rows must be at least 1`, and one with `batch.max_bytes: 0` fails with `sink.clickhouse: batch.max_bytes must be at least 1`. When both are `0`, the error names `batch.max_rows`. In previous versions both read `sink.clickhouse: batch thresholds must be non-zero`. The values the sink refuses are unchanged, and so are its messages for the `inflight`, `retry` and `breaker` sections. A configuration built in code with an out-of-range `Compression::Zstd` level and a refused `breaker` value reports the `breaker` key, where previous versions reported the zstd level.
  ([#1725])
- **The ClickHouse sink writes strings with fewer instructions** (`spate-clickhouse`)

  The RowBinary and Native encoders reserve space once for a string shorter than 128 bytes and its one-byte length, and copy a string of up to 32 bytes without calling libc's `memcpy`. Previously each string made an out-of-line call to write its length and a `memcpy` call to copy its bytes. Rows with many short strings take fewer instructions to encode under either format. The bytes sent to ClickHouse are unchanged.
  ([#2037])
- **Datagen source configuration errors start at the path of the key they refuse** (`spate-datagen`)

  An error from the datagen source's configuration starts with the path of the key it refuses, then a colon, such as `source.datagen.partitions: must be at least 1` or `source.datagen.count: (4) is below source.datagen.partitions (8): …`. These errors, from `DatagenSourceConfig::from_component_config` and `DatagenSourceConfig::validate`, are now `ConfigError::Component`. The same text reaches the fatal error `open` returns for a config built in code.

  In previous versions they were `ConfigError::Validation` and read `invalid configuration: source.datagen.partitions must be at least 1`. Code that matches these errors by variant or by text needs updating.
  ([#1945])
- **A pipeline thread no longer allocates a list of its lanes on each poll** (`spate-core`)

  A pipeline thread lists the IDs of its lanes only when it asks the source to pause or resume them. Previously it built that list before every poll, including polls that returned nothing, and a pause or resume then copied it again. The saving per poll grows with the number of lanes a thread holds. The lanes a pause or resume names are unchanged.
  ([#2258])
- **The JSON deserializer hashes a payload's key once** (`spate-json`)

  A payload that decodes to several records under `ndjson` or `array` framing now computes its record metadata, including the hash of the source key, once and copies it into each record. Previously it hashed the key again for every record. The records are unchanged. Keyed payloads that carry many records take fewer instructions per record.
  ([#2096])
- **NDJSON line splitting uses a vectorised search** (`spate-json`)

  `NdjsonFramer` and the deserializer's `ndjson` framing find each line end with the `memchr` crate, which uses SIMD on x86_64 and aarch64. Previously both checked one byte at a time. Records, blank-line handling and record indexes are unchanged, so a source that resumes by record index resumes at the same record. Framing an S3 object takes fewer instructions per byte, most on uncompressed objects.
  ([#2034])
- **Kafka configuration errors start at the path of the key they refuse** (`spate-kafka`)

  An error from the Kafka source, sink or feed configuration starts with the path of the key it refuses, then a colon, such as `source.kafka.topic: must not be empty`, `sink.kafka.topic: must not be empty` or `feed.kafka.topic: must not be empty`. A sink built from a `sinks:` entry with `spate_kafka::sink::from_component_config` names the entry, such as `sinks.eu.kafka.topic: must not be empty`. An error that names no single key, or whose text already names its key, starts at the section, such as `sinks.eu.kafka: rdkafka."acks" cannot be overridden: …` or `sink.kafka: producer creation failed: …`. A sink built in code with `spate_kafka::sink::build` reports at `sink.kafka`. A section built with `ComponentConfig::new` and never placed in a pipeline config reports at its tag alone, such as `kafka.topic: must not be empty`, as its decode errors already did. The source's and the sink's errors are now `ConfigError::Component`.

  In previous versions the source wrote `invalid configuration: source.kafka.topic must not be empty` and the sink wrote `invalid configuration: sink.kafka: topic must not be empty`, both as `ConfigError::Validation`, and a sink built from a `sinks:` entry did not name the entry. The feed wrote ``feed.kafka: `topic` must not be empty``. Code that matches these errors by variant or by text needs updating.
  ([#1933])
- **Breaking:** **The Kafka feed's `connect` returns `spate_core::feed::ConnectError`** (`spate-kafka`)

  `KafkaFeed::connect` and `KafkaFeedPublisher::connect` return `spate_core::feed::ConnectError`, and `spate_kafka::feed::KafkaFeedError` is removed. The three variants keep their meaning and their text. A match on `KafkaFeedError::Refused(reason)` becomes `ConnectError::Refused { reason, .. }`, and the same for `Unavailable`.
  ([#1908])
- **The Kafka feed's write resend backoff is jittered** (`spate-kafka`)

  An attempt, tombstone, retry or dead-letter write that fails transiently now waits a random 80% to 100% of each step before it is sent again. The steps still start at 200 ms and double up to 5 s, and the warn line's `retry_in` field carries the wait drawn. In previous versions every write waited the exact step, so feeds whose writes failed together sent them again at the same instants.
  ([#2205])
- **Kafka feed resend warning** (`spate-kafka`)

  The Kafka feed's warning for a write that failed with a retryable error now reads `writing <what> failed; queued to send again after the backoff`. In previous versions it read `sending it again`. A write queued this way is not sent when its partition is revoked, the feed stops or a fatal error is recorded during the backoff, so the old text reported a resend that did not always happen. No unit is lost in those cases: its offset stays unfinished and the unit is read again. Update any log search or alert that matches the old text.
  ([#2000])
- **The Kafka sink names the batch key it refuses** (`spate-kafka`)

  A `sink.kafka` section with `batch.max_rows: 0` fails at load with `sink.kafka: batch.max_rows must be at least 1`, and one with `batch.max_bytes: 0` fails with `sink.kafka: batch.max_bytes must be at least 1`. When both are `0`, the error names `batch.max_rows`. In previous versions both read `sink.kafka: batch thresholds must be non-zero`. The values the sink refuses are unchanged, and so are its messages for the `inflight`, `retry` and `breaker` sections.
  ([#1719])
- **The Kafka sink no longer allocates a header list per message** (`spate-kafka`)

  The Kafka sink now reads each message's headers directly from the batch it is writing. In previous versions it allocated a list of a message's headers for every message that had any, read the list once and dropped it. Messages without headers are unaffected. What the sink produces is unchanged, and librdkafka still allocates its own copy of each message's headers.
  ([#1876])
- **`Pipeline::run` stops waiting for a source or feed to close 3 seconds past the drain deadline** (`spate-core`)

  After the final commit, `run` waits for the source and the feed to close until 3 seconds past `checkpoint.drain_timeout`, or 3 seconds after the close starts when that is later, as after a final commit that ends late or a controller panic. A close still running then is logged at `WARN`, and `run` returns its `ExitReport` while the close goes on in the background with the I/O runtime. In previous versions `run` waited for the close with no limit, so a source or feed whose `Drop` never returned kept `run` from returning. A process that exits once `run` returns stops such a close part way, and a consumer group it was leaving waits out its session timeout. `spate_core::task::ThreadHandle` gains `join_by`, which waits for the thread until a deadline on a given clock, and `is_finished`.
  ([#2196])
- **The S3 source refuses the bucket option under `object_store`'s own spellings** (`spate-s3`)

  A bucket key in the `store` passthrough is matched through `object_store`'s parser for S3 options, so every spelling and case it accepts for the bucket option is refused, including one a later `object_store` adds. When the key is written another way than `bucket`, the error also names `bucket`, such as ``source.s3: store."Bucket" cannot be overridden: owned by the typed `url` field (`Bucket` sets the same object_store option as `bucket`)``. In previous versions the error ended after the reason, and the refused spellings were a fixed list of `bucket`, `bucket_name`, `aws_bucket` and `aws_bucket_name`, in any case.
  ([#1918])
- **S3 source configuration errors start at the path of the key they refuse** (`spate-s3`)

  An error from the S3 source's configuration starts with the path of the key it refuses, then a colon, such as `source.s3.url: must not be empty`, `source.s3.prefetch_bytes: (1.0 MiB) must be at least chunk_bytes (2.0 MiB)` or `source.s3.store."endpont": is not an object_store S3 option`. A refused bucket key, whose text already names it, starts at the section, such as `source.s3: store."Bucket" cannot be overridden: …`. These errors, from `S3SourceConfig::from_component_config` and `S3SourceConfig::validate`, are now `ConfigError::Component`.

  In previous versions they were `ConfigError::Validation` and read `invalid configuration: source.s3.url must not be empty` or `invalid configuration: source.s3.store."Bucket" cannot be overridden: …`. Code that matches these errors by variant or by text needs updating.
  ([#1940])
- **The S3 source opens over `http://` with an empty trust store** (`spate-s3`)

  On Linux and other Unix systems other than macOS, the source reads the system trust store through `spate::tls`. A store called over `http://` now opens when the system trust store yields no usable certificate. A store called over `https://` still fails to open, now at `source.s3.tls.root_ca` with an error that names the fixes: install a CA bundle, point `SSL_CERT_FILE` at one, or set `tls.root_ca` to the issuing CA. In previous versions either one failed with "No CA certificates were loaded from the system". A store with `allow_invalid_certificates` set, or with a proxy CA, opens as it did before. macOS and Windows keep the operating system's verifier and are unaffected.
  ([#2233])
- **Gzip objects decode through zlib-rs** (`spate-s3`)

  The S3 source now decompresses `.gz` objects with zlib-rs, through `flate2`. zlib-rs uses SIMD code on aarch64, and on x86_64 it chooses its SIMD code from the CPU at run time. In previous versions `flate2` used miniz_oxide. Decoding a gzip object now takes about half the instructions on aarch64 and about 17% fewer on x86_64. The records read from a valid object are unchanged, and a truncated object fails with the same error as before. A corrupt object can now fail sooner, as `corrupt deflate stream`, with fewer of its records read before the failure. If another crate in the build turns on one of `flate2`'s C zlib features, `flate2` uses that library instead.
  ([#2077])
- **A refused S3 job location names userinfo, a query and a fragment apart** (`spate-s3`)

  The refusal of a `location` carrying a user or password ends ``carries userinfo; the store does not read it; set credentials under the source's `store` or the environment``. One carrying a query ends ``carries a query, which the store does not read; set credentials under the source's `store` or the environment``, and one carrying a fragment ends `carries a fragment, which names nothing in the location's store`. In previous versions all three read ``carries userinfo, a query or a fragment, which name nothing in the location's store; set credentials under the source's `store` ``. A location written as `user:pass@host/…`, with no `//` after its scheme, ends ``has no `//` after its scheme``, where it was refused for its scheme before.
  ([#1993])
- **The S3 source's read retry backoff is jittered** (`spate-s3`)

  An object read or `HEAD` that fails transiently now waits a random 80% to 100% of each step before the next attempt. The steps still start at 200 ms and double up to 5 s over the eight attempts a read gets, so a read that keeps failing now poisons its unit after between 12.96 s and 16.2 s of waits, where before it took exactly 16.2 s. In previous versions every read waited the exact step, so workers whose reads failed together retried at the same instants. The lister's publish retries keep their exact schedule.
  ([#2203])
- **Breaking:** **`SinkPoolConfig::validate` checks a sink's `batch`, `inflight`, `retry` and `breaker` sections, and the pipeline builder runs it when it installs a sink** (`spate-core`)

  `SinkPoolConfig::validate` returns a `SinkPoolConfigError` when `batch.max_rows`, `batch.max_bytes` or `inflight.max_per_shard` is `0`, each with a message that names the key, or when `RetryConfig::validate` or `BreakerConfig::validate` refuses its section. `BreakerConfig::validate` refuses `breaker.failure_threshold: 0` with `BreakerConfigError::ZeroFailureThreshold`. `Pipeline::sink`, `sink_with`, `add_sink` and `add_sink_with` return `BuildError::Config` naming the sink and the key when the bundle's pool fails the check. The Kafka and ClickHouse sinks already refused these values at load, so a YAML configuration that started before still starts. In previous versions a sink built in code started with any of them: a zero batch threshold wrote one batch per chunk, a zero failure threshold opened the breaker on the first failure, a zero retry delay retried without sleeping, and a zero `inflight.max_per_shard` panicked in `SinkPool::spawn` with `inflight.max_per_shard must be greater than zero`. A pool spawned directly with `SinkPool::spawn` is not validated, and its zero-inflight panic reads `inflight.max_per_shard must be at least 1`. The error type is also available as `spate::sink::SinkPoolConfigError`.
  ([#1712])
- **A stalled partition fails the pipeline no earlier than the second commit tick that finds it** (`spate-core`)

  A partition stalled behind a failed batch now fails the pipeline under `checkpoint.stalled_fail_after` only on a commit tick after the one that first finds the stall. This gives the source a `poll_events` call in which to release the partition through `Source::stalled`. In previous versions, the first tick that found the stall past its limit failed the pipeline. A stall can now fail on a later commit tick than before: when `checkpoint.stalled_fail_after` is shorter than `checkpoint.interval`, when a tick runs late, or when the stall begins during a tick's own commit. A stall that no source releases still fails the pipeline, and no record is lost.
  ([#1974])
- **The split terminal checks for a fatal error without visiting every branch** (`spate-core`)

  After each payload, a chain built with `ChainBuilder::split` visits its branches for a fatal error only when the split or one of its branches holds one. Previously it asked every branch after every payload, through one virtual call per branch. `SplitEmitter::emit` is also inlined into the `route` closure whatever the build's `codegen-units` setting. Previously a build with `codegen-units = 1` left it as a call per record. A pipeline that fans out through `split` takes fewer instructions per record, more so with more branches. The fatal error a split reports, and the branch it names, are unchanged.
  ([#2067])
- **The SQS feed's call retry backoff is jittered** (`spate-sqs`)

  A receive, publish, delete, fail or hand-back call that fails transiently now waits a random 80% to 100% of each step before it is sent again. The steps still start at 200 ms and double up to 5 s. A delete, fail or hand-back batch is still given up once its next wait would reach the earliest deadline among its units, so a batch whose exact step would have reached that deadline can now be retried. In previous versions every call waited the exact step, so feeds whose calls failed together retried at the same instants.
  ([#2204])
- **SQS feed configuration errors start at the path of the key they refuse** (`spate-sqs`)

  An error in the `sqs:` body of a `feed:` section starts with the path of the key it refuses, then a colon, such as `feed.sqs.visibility: must be whole seconds from 3s to 12h; got 2s` or `feed.sqs.queue_url: names a FIFO queue; the SQS feed reads standard queues only`. `SqsFeed::connect` reports a `queue_url` that is not a URL the same way. A refused `attempt_cap` or `settling_window`, which sit beside `sqs:`, still starts at `feed.sqs`, such as ``feed.sqs: `attempt_cap` does not apply to `sqs`: …``.

  In previous versions every one of these errors started at `feed.sqs` and named the key in the message, such as ``feed.sqs: `visibility` must be whole seconds from 3s to 12h; got 2s``. Code that matches these errors by text needs updating. They are `ConfigError::Component` as before.
  ([#1951])
- **Breaking:** **The SQS feed's `connect` returns `spate_core::feed::ConnectError`** (`spate-sqs`)

  `SqsFeed::connect` returns `spate_core::feed::ConnectError`, and `spate_sqs::SqsError` is removed. The three variants keep their meaning and their text. A match on `SqsError::Refused(reason)` becomes `ConnectError::Refused { reason, .. }`, and the same for `Unavailable`.
  ([#1912])
- **Breaking:** **The SQS feed no longer falls back to the Mozilla root bundle** (`spate-sqs`)

  When the endpoint the feed calls is `https://` and the system trust store yields no usable certificate, connecting fails unless `tls.root_ca` is set. That endpoint is `endpoint`, then one the AWS configuration names, then the region's. The error is at `feed.sqs.tls.root_ca` and names the fixes: install a CA bundle, point `SSL_CERT_FILE` at one, or set `tls.root_ca` to the issuing CA. In previous versions the feed logged a warning and verified SQS against the Mozilla root bundle compiled into the binary. A feed with an `http://` endpoint still connects with an empty store, and a credential call over TLS then fails the handshake. A rejected handshake for a certificate from an unknown issuer now says to add the issuing CA to the system trust store, or to `tls.root_ca` when the feed accepts that key.
  ([#2227])
- **Dependency requirements** (`spate-avro`, `spate-clickhouse`, `spate-core`, `spate-json`, `spate-kafka`, `spate-s3`, `spate-sqs`, `spate-test`)

  The published manifests of these crates carry new requirements for the
  dependencies listed below. Cargo resolves your lockfile against these
  requirements, so a raised requirement can raise the version your project builds
  with. Each line shows the requirement in this release first, then the
  requirement in the previous release. A crate can enable more features than a
  line shows.

  - `aws-types` (`spate-sqs`): `1.7` without default features. New in this release.
  - `bytes` (`spate-avro`, `spate-clickhouse`, `spate-core`, `spate-kafka`, `spate-s3`, `spate-test`): `1.12.2`. Previously `1.11.1`.
  - `flate2` (`spate-s3`): `1.1.10` without default features, with features `runtime_detection`, `zlib-rs`. Previously `1.1`.
  - `hashbrown` (`spate-clickhouse`): `0.17.1` without default features. New in this release.
  - `memchr` (`spate-json`): `2.7.2`. New in this release.
  - `rustls-pki-types` (`spate-core`): `1.15.0` without default features, with features `std`. New in this release.
  - `rustls-webpki` (`spate-core`): `0.103.16` without default features, with features `std`. New in this release.
  - `serde_path_to_error` (`spate-core`): `0.1.11`. Previously `0.1`.
  - `simd-json` (`spate-json`): `0.19.0`. Previously `0.18.1`.
  - `simdutf8` (`spate-avro`): `0.1.5`. New in this release.
  - `webpki-root-certs` (`spate-sqs`): no longer a dependency. Previously `1.0.10`.
  - `webpki-roots` (`spate-avro`, `spate-clickhouse`): no longer a dependency. Previously `1.0.10`.

### Fixed

- **Breaking:** **The Avro deserializer refuses a `negative_cache_ttl` under 100ms** (`spate-avro`)

  Building an Avro deserializer with a `negative_cache_ttl` below `100ms`, such as `0s`, fails with an error that names the key, in every mode, `raw` and `single_object` included. In previous versions a `0s` TTL loaded, and a record whose schema id the registry answered with `404` never reached the deserializer's `ErrorPolicy`. Its batch stayed held, and each replay asked the registry again. Set `negative_cache_ttl` to `100ms` or more, or leave the `30s` default.
  ([#1670])
- **`DrainBarrier::wait` takes any timeout** (`spate-core`, `spate-test`)

  `DrainBarrier::wait` and `spate_test::DrainBarrierProbe::wait` now wait with no deadline when the timeout is past what the clock can represent, such as `Duration::MAX`. In previous versions such a timeout panicked in the calling thread with an `Instant` overflow. The engine passes bounded timeouts, so this affected a custom `Source` or a test that called `wait` with a very large value.
  ([#1998])
- **Breaking:** **`checkpoint.interval` and `checkpoint.drain_timeout` have a one-day ceiling** (`spate-core`)

  A pipeline config whose `checkpoint.interval` or `checkpoint.drain_timeout` is longer than `1day` fails pipeline load with an error that names the key. In previous versions such a value loaded, and one past about 292 billion years panicked the pipeline when the runtime added it to a clock reading. The runtime refuses a config built in code that is over either ceiling when the run starts.
  ([#1820])
- **The ClickHouse sink refuses a column type past what ClickHouse accepts** (`spate-clickhouse`)

  Building the sink fails with a schema error naming the column when a declared column's type, as `system.columns` reports it, nests more than 256 levels deep or holds a `FixedString` wider than 16777215 bytes, ClickHouse's own `FixedString` limit. In previous versions a type nested deep enough overflowed the stack and aborted the process while the sink was built, and under `format: native` a very wide `FixedString` padded every value to its width and could exhaust memory. No real table nests a type that deep, and ClickHouse never creates a wider `FixedString`. The schema error shows each table column's type cut after 256 characters.
  ([#1837])
- **Breaking:** **The ClickHouse sink deduplicates a retried batch whatever `deduplicate_insert` is set to** (`spate-clickhouse`)

  On ClickHouse 26.2 and later, the `deduplicate_insert` setting decides insert deduplication over `insert_deduplicate`. The sink sets it to `enable` on every insert, so a retried batch is dropped by its token even when the writer's user or profile, or the server default, holds `disable`. In previous versions, any of those or the sink's `settings` set to `disable` landed a retried batch twice.

  `deduplicate_insert` is a reserved setting, so naming it in the sink's `settings` fails at load. The settings check that `with_row` sends each replica carries it too, so a replica that refuses it fails `with_row` with `SchemaError::Settings`, which names the replica and carries the server's reason. Two cases refuse it: a settings constraint that pins `deduplicate_insert` to another value, and a server older than 26.2, which does not know the setting. In previous versions both started, and the first case landed retried batches twice.
  ([#1949])
- **Breaking:** **The ClickHouse sink refuses `database` in `settings`** (`spate-clickhouse`)

  A `sink.clickhouse` section whose `settings` map has a `database` key fails pipeline load with the error `sink.clickhouse: settings."database" cannot be overridden: …`. A sink built in code fails in `build`. In previous versions it loaded, and inserts could go to the table in the database named in `settings` while the startup schema check read the table in the typed `database`, or in the user's current database when `database` was unset. This happened on ClickHouse 26.3, 26.8 and 26.10 when the typed `database` was unset, and on 26.8 and 26.10 when it was set. So rows could reach a table that was never checked, and a table there with the same name and compatible columns took them without an error. Set the database with the typed `database` field.
  ([#1946])
- **The ClickHouse sink refuses a setting the server does not accept at startup** (`spate-clickhouse`)

  Building the sink sends the `settings` passthrough to every replica, and a setting a replica refuses fails the build with a new `SchemaError::Settings` that carries the replica's URL and the server's message. This covers an unknown name and a value the server cannot parse. An insert answered with `UNKNOWN_SETTING` mid-run is now fatal. In previous versions a misspelled key loaded, and the first batch retried until the drain deadline while the pipeline made no progress.
  ([#1947])
- **The ClickHouse sink reads a replica URL's scheme in any case, and refuses one that does not parse** (`spate-clickhouse`)

  A replica or `distributed_check.endpoint` URL is parsed at load, the way the ClickHouse client parses it. A URL whose scheme is written in capitals, such as `HTTPS://ch-1:8443`, loads and counts as `https://` for `tls.root_ca`. A URL that does not parse fails at load, such as `sink.clickhouse.shards[0].replicas[0]: is not a URL: invalid international domain name`. In previous versions a URL in capitals was refused, and one that did not parse loaded, even when it carried a password.

  The refusals read `must be a URL with scheme http or https; found ftp` and `carries userinfo; set them in user and password` after the key. In previous versions they read `URL contains credentials; set them in user and password` and quoted the redacted URL in ``…is not an http(s) URL``. A value written without its scheme, such as `svc:secret@ch-1:8123`, reads ``has no `//` after its scheme``.
  ([#1990])
- **`NdjsonFramer` frames a CRLF record at the size cap** (`spate-json`)

  `NdjsonFramer` no longer counts a line's trailing `\r` against `max_record_bytes`. In previous versions a record of exactly `max_record_bytes` failed the stream when its line ended in `\r\n`, and framed when it ended in `\n`. Streams that framed before frame the same records at the same indexes.
  ([#2099])
- **Breaking:** **A Kafka consumer assigned more than 10,000 partitions stops** (`spate-kafka`)

  The Kafka source and the Kafka feed now stop with a fatal error, before the consumer is assigned, when their consumer group assigns one consumer more than 10,000 partitions or a partition numbered below zero. For the feed the count covers `topic` and `retry_topic` together. In previous versions an assignment of any size was accepted, and each partition took about 6 KiB, so a large enough assignment could exhaust the process's memory. The source read a negative partition number as partition 0, so an assignment of partitions -1 and 0 gave two lanes that both reported partition 0.

  A pipeline that gives one consumer more than 10,000 partitions, such as a source with `consumers: 1` on a topic that large, now fails to start. A member's share grows when another leaves, and a member alone in the group is assigned every partition. Run enough members, through `consumers` or more processes, that none is assigned more than 10,000 partitions with one member gone.
  ([#2059])
- **Kafka broker counters across a broker leaving** (`spate-kafka`)

  The Kafka statistics counters `tx_requests_total`, `tx_bytes_total`, `rx_responses_total`, `rx_bytes_total`, `broker_tx_retries_total`, `broker_req_timeouts_total`, `broker_connects_total`, `broker_disconnects_total` and the per-broker `broker_tx_errors_total`, on each source, sink and feed that reports them, now count every event through a broker leaving the client's statistics and returning. In previous versions each of these held at its highest value after a broker left, until the remaining brokers' totals passed that value, so retries, timeouts and requests in that window were not counted. A returning broker's `broker_tx_errors_total` had the same gap. Dashboards and alerts that use `rate()` or `increase()` on these series need no change.
  ([#2009])
- **Breaking:** **The Kafka source refuses a `commit_interval` outside 1ms to 24h** (`spate-kafka`)

  A `source.kafka` section whose `commit_interval` is under `1ms`, `0s` included, or above `24h` fails pipeline load with an error that names `commit_interval`. A source built in code fails when it opens. In previous versions, a value under `1ms` loaded, librdkafka received an `auto.commit.interval.ms` of `0` and never started its commit timer. Offsets were then committed only on rebalance and shutdown, so a restart after a crash replayed every record since the last of those. A value above `24h` was not refused at load: librdkafka keeps only the low 32 bits of the value, so some values failed when the consumer was created and others loaded as a much shorter interval or as `0`. Set a value from `1ms` to `24h`. For a run shorter than a day, `24h` commits only on rebalance and shutdown.

  A Kafka sink or feed `delivery_timeout` above `i32::MAX` milliseconds by less than a millisecond, such as `2147483647ms 1ns`, fails pipeline load with an error that names `delivery_timeout`. In previous versions it loaded, and librdkafka received a `message.timeout.ms` of `2147483647`.
  ([#1672])
- **A broker that leaves the Kafka client's statistics reads down** (`spate-kafka`)

  Its `broker_up` and latency gauges on the Kafka source, sink and feed go to `0`. In previous versions they kept their last values for the life of the process, so a broker that was up when it left read as up.
  ([#1831])
- **Kafka feed and a transaction marker on the attempt topic** (`spate-kafka`)

  The Kafka feed now admits units when the last offset of an attempt partition is a transaction marker. A marker takes an offset and is never delivered, so the feed's follower now passes it by its read position. In previous versions the follower never counted that offset as read, the gate waited for it for ever, every unit that hashed to that partition stayed unread, and a bounded job never ended. The feed's own clients write no transactions, so this takes another transactional producer writing to the attempt topic.
  ([#2022])
- **Kafka feed: `attempt_cap` with an open transaction on the attempt topic** (`spate-kafka`)

  The Kafka feed now dead-letters a failing unit after `attempt_cap` reads while another writer's transaction is open on the attempt topic. In previous versions the feed's attempt follower read only committed records, so it could not see the feed's own attempt writes behind that transaction. Each read of the unit counted as its first, and on Apache Kafka one failing unit was read about 50 times a second until the transaction ended. The follower now reads past open transactions, so another writer's record on the attempt topic counts whether its transaction commits or aborts, and one that is not an attempt record stops the feed. The feed's own clients write no transactions, so this takes another transactional producer writing to the attempt topic.
  ([#2063])
- **Kafka feed and an attempt partition whose last record the broker removed** (`spate-kafka`)

  The Kafka feed now admits units on an attempt partition whose last records the broker removed while keeping its high watermark. When the follower stays on the same offset below the watermark for one second, the gate writes a tombstone keyed `spate.fence` to the partition, and the follower reads past the end once it lands. In previous versions a worker that started after the removal read nothing from that partition, the gate waited for the watermark for ever, every unit that hashed to the partition stayed unread, and a bounded job never ended. Redpanda removes a tombstone at the end of a compacted partition once `delete.retention.ms` has passed and the broker leading it has restarted, so this affected attempt topics on Redpanda with the settings the feed's page recommends.
  ([#2055])
- **A Kafka feed connect closes its startup check clients before it returns** (`spate-kafka`)

  `KafkaFeed::connect` and `KafkaFeedPublisher::connect` close the two clients their startup checks use before they return. This holds when a rejected credential or TLS handshake refuses the connect, and when the checks run out of time. In previous versions the metadata client kept running for up to 30 seconds after such a refusal and kept reconnecting to the broker. A caller that retried a refused connect more often than that held several of these clients at once. A refusal reported while a check waits on a request it sent to a slow broker returns once that wait ends, within the checks' 30-second bound.
  ([#1834])
- **A bounded job on the Kafka feed waits while the group's commit is above a partition's end** (`spate-kafka`)

  A work or retry partition whose group commit is above its end offset counts from its log start in the feed's depth, so a bounded job waits until a worker reads that partition. An unclean leader election leaves such a commit when it truncates a partition. In previous versions the depth read such a partition as drained, and a worker that could not join the group within its settling window ended the job `Completed`, exit 0, over units written after the truncation.

  The feed puts no bound on the wait. A worker that held the partition through the truncation, with nothing written to it since, commits nothing on it, and the job waits until the group rebalances. After 20 depth reads with the commits unchanged, the worker logs an `info` line naming the partition. Starting or stopping any worker in the group ends the wait.
  ([#2103])
- **Kafka feed: a held unit whose message retention deletes** (`spate-kafka`)

  A bounded job on the Kafka feed stays open while a worker holds a unit whose message retention has deleted, and the worker reads the unit to its end. The feed's depth counts a partition's lag from the group's commit when the commit is below the log start. In previous versions it counted from the log start, so every peer read the partition as drained and ended. The rebalance a peer's exit caused then took the unit from its holder, and the job could end `Completed` with most of the unit's rows unwritten.

  A rebalance while the unit is held still loses it. The worker that takes the partition next logs a `warn` line naming the offsets it could not read, and counts them in the new `spate_kafka_feed_offsets_skipped_total` counter. A bounded job's workers also commit past offsets below the log start, so a partition whose last messages retention deleted still lets the job end.
  ([#2109])
- **A Kafka feed's commit waits a bounded time for its group's answer** (`spate-kafka`)

  A Kafka feed's commit waits up to a quarter of `max.poll.interval.ms`, at most 10 seconds, for the group's answer, and the last commit of a close waits no longer than the close's deadline. A commit with no answer in that time counts as failed, and the feed sends no other commit until the group answers it. A close whose last commit goes unanswered settles as failed, so the units that commit would have finished are read again, and the consumer leaves the group in the background. A periodic commit's wait ends when a close arrives, a revocation during a close waits no later than the close's deadline, and a feed that stops on a fatal error during a close it did not refuse at once waits for the consumer's close no later than that deadline either. In previous versions a commit waited for as long as the coordinator stayed silent or answered slower than `socket.timeout.ms`, so the feed's consumer thread stopped polling, a close never settled, and dropping the feed never returned.

  A close's wait for its writes in flight now ends once half of what the close was given has passed since it began. It used to take half from when the feed's consumer thread took the close, so a close that arrived while the thread read an assignment's committed offsets waited longer.
  ([#2033])
- **A bounded job on the Kafka feed fails when a topic its depth reads need is deleted** (`spate-kafka`)

  A bounded job whose dead-letter topic was deleted while it ran never ended: with its work done it read the missing topic again every 15 seconds. The feed's depth reads now fail the job on every error the crate's other consumer reads treat as permanent, which adds a topic the cluster no longer knows, a rejected credential, an invalid topic name and a protocol version the broker does not support. The failure names the topic.
  ([#2023])
- **Kafka feed: a rejection only the depth client meets** (`spate-kafka`)

  A Kafka feed now stops with the broker's reason when its depth reader has its credential or TLS handshake rejected, as it does when its consumer, attempt follower or producer meets the same rejection. In previous versions that client only logged the rejection. Its reads then failed on a timeout or a transport error and were repeated, so a bounded job whose work was done neither ended nor failed, and a job with no end ran on with `spate_feed_dead_letter_units` holding its last reading. This could happen when the rejecting broker was one no other client of the feed talked to, such as the leader of the dead-letter partition after a certificate or password rotation.
  ([#2038])
- **Dropping a Kafka feed waits for its depth thread** (`spate-kafka`)

  Dropping a `KafkaFeed` now returns once its depth thread has ended and that thread's client has closed. In previous versions the drop left the thread running, so a process could exit beside a live client. A depth read in flight at the drop sends no further request once the feed has stopped, so the drop waits for the request in flight, 5 seconds at most, and then for that client's close.
  ([#2024])
- **Kafka feed depth thread panic** (`spate-kafka`)

  A panic on the Kafka feed's depth thread now stops the feed with a fatal error, and a depth read on a feed stopped this way reports that error. In previous versions the thread ended without a trace in the feed's state, every later depth read was retried, and a bounded job that had finished its work never ended. A broker metadata reply naming a topic in bytes that are not UTF-8 causes such a panic. The feed's consumer, gate and follower threads already stopped the feed this way.
  ([#2007])
- **Kafka feed: a drop with a revocation queued during its close** (`spate-kafka`)

  Dropping the Kafka feed could hang when a revocation reached a member that held no partitions while the feed closed, and the group coordinator was then lost. The drop now answers a revocation already queued before the consumer closes, as the Kafka source's drop does, and the member then leaves the group. In previous versions the consumer's close answered it after the group had terminated, and the drop did not return. A revocation that queues while the drop runs is still left to the close.
  ([#2064])
- **The Kafka feed logs a resend only for a write it queues** (`spate-kafka`)

  An attempt, tombstone, retry or dead-letter write that fails transiently once the feed has stopped or failed logs no line, and its unit is delivered again. The feed previously logged that it would send the write again, and then gave it up.
  ([#1812])
- **Dropping a Kafka source or feed returns after a fatal consumer error** (`spate-kafka`)

  Dropping a `KafkaSource` or a `KafkaFeed` whose consumer took a fatal error now returns within 10 seconds, and the consumer's close goes on in the background after that. In previous versions the drop waited for that close, which after some fatal errors never returns, such as a broker answering a member with no `group.instance.id` with `FENCED_INSTANCE_ID`. A pipeline then never returned from `run`. librdkafka's main thread still holds one core until the process exits when the close never returns. No record was lost: nothing is committed after a fatal error, and the next owner reads on from the last commit.
  ([#2047])
- **Kafka feed: an assignment on another topic** (`spate-kafka`)

  The Kafka feed now stops with a fatal error when its consumer group assigns it a partition of a topic other than `topic` or `retry_topic`, before the consumer is assigned. In previous versions the feed read the other topic with the pipeline's credentials and delivered its messages as units, or wrote them to the dead-letter topic. A topic name that is not UTF-8 panicked the feed's consumer thread, and a name longer than 512 bytes could crash the process or hang the consumer thread inside librdkafka. A group whose members all use a stock assignor never sends such an assignment.
  ([#2040])
- **Breaking:** **A bounded job on the Kafka feed waits for another writer's open transaction, and ends after a transaction marker** (`spate-kafka`)

  The job waits while another writer's open transaction holds a unit on its work or retry topic, and ends `Stalled` when a unit is dead-lettered behind one. In previous versions the feed's depth reads stopped at the last stable offset under librdkafka's default `read_committed`, so such a job ended `Completed` and exited 0 over unread units. The depth reader lists ends at the high watermark, at `read_uncommitted`, and the group's consumer stays at `read_committed`.

  The group commits past transaction markers and aborted records, so a bounded job ends after a marker on its work or retry topic, where it used to wait with every unit read.

  `isolation.level` under `feed.kafka.rdkafka` fails at load for workers and the lister, so remove it. `spate_feed_dead_letter_units` counts offsets, so another writer's transaction on the dead-letter topic shows on it and fails a bounded job as stalled.

  The feed puts no bound on the wait. An operator ends a job held by a hung transaction with the broker's tools or a stop. A stop exits `Completed`, exit 0, with the units unread, and a later worker on the group reads them.
  ([#1766])
- **Kafka feed and a message at offset `i64::MAX`** (`spate-kafka`)

  The Kafka feed now stops with a fatal error when a broker returns a message at offset `i64::MAX`, the top of the offset range. The position that commits past a message is one above its offset, and none exists above this one. In previous versions the feed's thread panicked on such a message in a build with overflow checks on. In a release build the committable position wrapped to `i64::MIN`. No committed offset lies past this message, so the feed now stops again at the same message on each restart for as long as the broker returns it. A record at `i64::MAX` on the attempt topic now leaves the attempt follower's read position at that offset. In previous versions the follower's thread panicked there in a build with overflow checks on, which stopped the feed.
  ([#2048])
- **The Kafka feed and source read the units below a commit an unclean leader election left above them** (`spate-kafka`)

  Each commit the Kafka feed and the Kafka source send carries the leader epoch of the record before the committed offset. A member assigned a partition whose commit carries an epoch seeks to the commit with it before reading, so librdkafka checks the commit against the partition's leader. When an unclean leader election truncated the log below the commit, the member starts at the point of truncation and reads the units written to the reused offsets below the commit. In previous versions a member started at the commit and never read them. A commit above the partition's end starts from the log start, under the feed and under the source's `latest` and `earliest`. When reading the partition's end fails, the commit is sought as well, and the member can start at the end and read only later writes. Under the source's `latest`, an assignment that also holds a partition with no commit retries the end read instead.

  Under the source's `auto.offset.reset: error`, a detected truncation, or an epoch the leader does not know, fails the source with a fatal error. A leader change that truncated nothing, such as a broker restart, starts at the commit. So does a commit whose epoch has no records left, while the commit is at or above the log start. A partition whose seek librdkafka refuses stays paused until a seek is accepted, and a warning names it once the refusals have lasted a quarter of `max.poll.interval.ms`, at most 10 seconds. A commit with no epoch, such as one an earlier version wrote, still starts unchecked.
  ([#2117])
- **A negative committed offset leaves the Kafka source's lag unknown** (`spate-kafka`)

  A partition whose committed offset, as the group coordinator returns it, is negative has no `spate_source_lag_records` series until librdkafka reports a lag. In previous versions the lag was computed from it, so `spate_source_lag_records` read high by the offset's size, and with a high watermark near the largest offset a build with overflow checks panicked.
  ([#1823])
- **The Kafka source reports no event time for a message without a timestamp** (`spate-kafka`)

  A message whose timestamp is absent or -1 reports `NO_EVENT_TIME_MS` as its `RawPayload::timestamp_ms` and `RecordMeta::event_time_ms`. Under `metrics.e2e_basis: event`, a batch in which no record has an event time is aged from ingest. In previous versions such a message reported 0, and its batch's end-to-end latency counted from 1970. An operator that reads `RecordMeta::event_time_ms` sees `NO_EVENT_TIME_MS` for these records.
  ([#2187])
- **A Kafka source under `auto.offset.reset: error` fails on a missing or out-of-range offset** (`spate-kafka`)

  Under `auto.offset.reset: error`, a partition with no committed offset, such as one added to the topic, fails the source with a fatal error. So does a partition whose fetch offset is out of range, such as a committed offset that retention deleted below or one past the log end. In previous versions the error was retryable. librdkafka stops fetching the partition once it reports the reset, so the pipeline logged one warning and stayed healthy while the partition delivered nothing. A run that met this stall on a new partition stops instead, and stops again on each restart until the group has a valid offset for it.
  ([#1827])
- **SASL handshake dropped mid-connect** (`spate-kafka`)

  The Kafka source and the Kafka feed now treat a connection that drops or times out during the SASL mechanism handshake as retryable, so the client reconnects and the run continues. In previous versions the source ended the run and the feed stopped with a fatal error, because librdkafka reports this under the same `Authentication` code as a refused login. A broker restart could cause it for any client reconnecting during the restart. A login the broker refuses is still fatal.
  ([#2001])
- **Breaking:** **The Kafka sink refuses a `delivery_timeout` under 1ms** (`spate-kafka`)

  A Kafka sink `delivery_timeout` below `1ms`, such as `500us`, fails at load with an error that names the key. The sink passes the value to librdkafka as `message.timeout.ms` in whole milliseconds. In previous versions such a value loaded and reached librdkafka as `0`, which librdkafka reads as no timeout. A write still failed at its own deadline, but librdkafka kept that write's messages queued with no expiry while the retry produced them again. Set `delivery_timeout` to `1ms` or more.
  ([#1665])
- **Kafka sink: four more producer errors are fatal** (`spate-kafka`)

  A Kafka sink delivery report that carries `UnknownProducerId`, `Fenced`, `Inconsistent` or `GaplessGuarantee` now fails the run as fatal, as the Kafka feed's producer already treats them. In previous versions the sink classed each as retryable and sent the batch again, until librdkafka's own fatal error for the idempotent producer ended the run on a later produce. The Kafka feed's writes take the same class.
  ([#2032])
- **The Kafka sink refuses a topic name over 512 bytes at build** (`spate-kafka`)

  A `sink.kafka` section whose `topic` is longer than 512 bytes fails pipeline load with an error that names `topic`. Previously the sink built, and its readiness probe panicked on every call and reported the failure as retryable. A name that long never worked, so no working pipeline is affected.
  ([#1818])
- **A Kafka source under `latest` resumes a commit below the log start at the log start** (`spate-kafka`)

  Under `auto.offset.reset: latest`, the default, a committed offset below the log start resumes at the log start. In previous versions the fetch out of range moved the partition to its end, and the next commit passed every record the log still held in between, though no sink had written them. A group that was stopped or lagging while retention moved the log start past its commit reached this.

  A committed offset past the log end, which a log truncation can leave, also resumes at the log start, where it moved to the end before. The partition's retained records are read again.

  Records already skipped are not recovered. A partition with no committed offset still starts at its end under `latest`.
  ([#1880])
- **Dropping the Kafka source returns with an assignment queued** (`spate-kafka`)

  Dropping the Kafka source returns when librdkafka has an assignment queued. The source also serves each consumer's queue before releasing it, so a revocation already queued is answered before the close. In previous versions, a queued assignment could leave a consumer's close waiting forever, so `run` never returned. This needed a consumer with no group leave pending: one the group had fenced, one with a `group.instance.id`, or one whose coordinator was unavailable. On such a consumer, a revocation that queues during the drop can still leave its close waiting, and the drop returns after 10 seconds while that close goes on in the background. Offsets were not at risk, because the final commit had already run.
  ([#1695])
- **A Kafka source's stop ends while its group coordinator is silent** (`spate-kafka`)

  The synchronous commit a Kafka source makes at a revocation and at a stop waits up to 10 seconds for the group's answer. A commit with no answer in that time counts as failed. It can still land later, and if it does not, its partitions are read again from their last committed offset. When the source closes, it waits up to 10 seconds for its consumers' close, which goes on in the background if the coordinator has not answered. In previous versions both the commit and the close waited for as long as the coordinator stayed silent, so a stop never ended and `checkpoint.drain_timeout` did not bound it, and a revocation could hold the run past `assignment_timeout`.
  ([#1994])
- **Kafka source: an assignment on another topic** (`spate-kafka`)

  The Kafka source now fails the run when its consumer group assigns it a partition of a topic other than `source.kafka.topic`, under every `auto.offset.reset` and before the consumer is assigned. In previous versions the source fetched the other topic with the pipeline's credentials and dropped its records, and a topic name longer than 512 bytes could crash the process inside librdkafka. A group whose members all use a stock assignor never sends such an assignment.
  ([#2027])
- **The Kafka source commits past transaction markers** (`spate-kafka`)

  The Kafka source commits past a transaction marker, and past an aborted transaction under `read_committed`, once every record below it is acknowledged. `spate_source_lag_records` and the broker's group lag read 0 on a caught-up partition written by a transactional producer. In previous versions the committed offset stopped at the last delivered record, so lag stayed above zero on an idle partition and an alert on it fired on a healthy pipeline. No delivered record is skipped. A group switched to `read_uncommitted` afterwards does not deliver the aborted records it has already passed. A caller driving a `KafkaLane` by hand can get `Ok(Some(batch))` from `poll` with no payloads, where it got `Ok(None)` before.
  ([#1727])
- **Kafka source committed-offset read and a short poll interval** (`spate-kafka`)

  The Kafka source now bounds the committed-offset reads it makes before an assignment by a quarter of `max.poll.interval.ms`, at most 10 seconds. In previous versions the bound was 10 seconds whatever the interval. With `max.poll.interval.ms` set under 10 seconds, a coordinator that answered slowly could hold the read past the interval, and librdkafka then left the group and the group rebalanced again. No record was lost. Under the shorter bound a read that does not finish in time holds the offered partitions and is tried again. The Kafka feed already bounded its read this way. With the default interval of 300 seconds the bound stays 10 seconds.
  ([#2019])
- **Kafka source and a record at offset `i64::MAX`** (`spate-kafka`)

  The Kafka source now stops with a fatal error when a broker returns a record at offset `i64::MAX`, the top of the offset range. The position that commits past a record is one above its offset, and none exists above this one. In previous versions the pipeline's controller thread panicked on such a record in a build with overflow checks on. In a release build the committable position wrapped to `i64::MIN`, so the source committed nothing more for that partition. In both versions the partition was read again from its last commit after a restart, and no record was lost. No committed offset lies past this record, so the source now stops again at the same record on each restart for as long as the broker returns it.
  ([#2020])
- **The Kafka source refuses a subscription pattern as its topic** (`spate-kafka`)

  A `source.kafka.topic` with a leading `^` fails pipeline load with an error that names the topic. Previously the pipeline opened and delivered no record, with no error. A pattern never read a record, so no working pipeline is affected.
  ([#1813])
- **Breaking:** **A Kafka partition with no committed offset keeps its first position under `latest`** (`spate-kafka`)

  Under `auto.offset.reset: latest`, the default, the source commits a partition's end offset before it first reads the partition, and every later start resumes from a committed offset for as long as the group holds it. In previous versions the partition restarted at its end and the next commit moved past records no sink wrote: on a restart of a quiet partition, a restart with the sink down, a process joining the group, and a member the group removed.

  Records already skipped are not recovered. Moving the group's committed offset back is the only route to them. On the first start after upgrading, a partition with no commit starts at its end once more.

  A pipeline can stop where it ran before. A record the chain fails on, or a corrupt message, among a partition's first records stops the source again after a restart, until the committed offset is moved past it; in previous versions the partition started past it under `latest`. A committed-offset read or a start commit that keeps failing holds the assignment until `startup_timeout` or `assignment_timeout` ends the run, and a permanent refusal such as a failed group authorization stops the run at once.

  A partition added to the topic still starts at its end under `latest`, and a group left empty past its offset retention starts at the end again. A partition with a commit, and `earliest` and `error`, start as before.
  ([#1723])
- **Breaking:** **The Kafka source, sink and feed refuse a `statistics_interval` outside 1ms to 24h** (`spate-kafka`)

  A `source.kafka` or `sink.kafka` section whose `statistics_interval` is above zero and under `1ms`, such as `500us`, fails pipeline load with an error that names `statistics_interval`. So does a `source.kafka`, `sink.kafka` or `feed.kafka` section whose value is above `24h`. A source built in code fails when it opens, and a sink built in code fails in `build`. In previous versions, a value under `1ms` loaded, librdkafka received a `statistics.interval.ms` of `0` and sent no statistics. The source and sink still registered their `spate_kafka_source_*` and `spate_kafka_sink_*` families, which never updated, so `spate_kafka_source_group_healthy` stayed at `0`. The source's `spate_source_lag_records` series did not exist, and the source logged no warning about it. A value above `24h` failed when the client was created. librdkafka keeps only the low 32 bits of the value, so `2^32` milliseconds read as `0` and turned statistics off, and a value a little above `2^32` milliseconds loaded as a much shorter interval. Set `0s` to turn statistics off, or a value from `1ms` to `24h`.
  ([#1662])
- **A process using `kafka-tls` keeps its exit status when it exits beside a connecting client** (`spate-kafka`)

  A process that exits while a Kafka client is in a TLS handshake ends with its own exit status. In previous versions, it could end with SIGSEGV or SIGABRT instead, because OpenSSL's exit handler freed state the client's threads were using. A refused `connect` on a feed or publisher reached this when the process exited straight after it, since the metadata client stays alive after the call returns. A job runner reads such a signal as a failed job, though records and commits were not affected. Spate leaves OpenSSL's exit handler unregistered when it builds a client. An application that reaches OpenSSL first keeps the handler and can still see the signal, as when it builds its own rdkafka TLS client before its first Spate client.
  ([#1811])
- **A Kafka batch that does not decompress stops the source or feed** (`spate-kafka`)

  A fetched batch whose payload does not decompress fails the source, or stops the feed, with a fatal error before any record after it is delivered. librdkafka reports the batch on every fetch that reads it, and in previous versions the error was retried without end, so the partition delivered nothing and a bounded job on the feed over it never ended. The committed offset stays before the batch, so a restart on the same group stops on it again until the group's offset is moved past it. A zstd batch that decompresses to more than `receive.message.max.bytes` is reported the same way, and the error names that setting as a possible cause.
  ([#1829])
- **A source that fails to open is not asked to flush its commits** (`spate-core`)

  A run whose source fails to open logs only the open failure. Previously it also logged `final commit flush failed; offsets will replay`, though nothing had been read. The Kafka source's flush reported `source used before open()` there.
  ([#1826])
- **`LogFormat::Pretty` keeps each event on one log line** (`spate-core`)

  A control character or line separator in a message or field, such as a line break in a broker's refused login text or an escape sequence in an object key, is written as an escape like `\n` or `\u{1b}`. It could previously start a log line of its own, or move a terminal's cursor to look like one.
  ([#1817])
- **A refused S3 read classifies by the store's status whatever the key holds** (`spate-s3`)

  A notification unit's read is treated as an overwrite on a `416` only when the store answered with that status. In previous versions a `403` or `404` read of a key holding the text `Server returned non-2xx status code: 416 `, or a `503` whose response body held it, was taken for a `416`. A `403` then went to the HEAD that checks for an overwrite: when the HEAD answered with the pinned ETag the unit was failed back to the feed instead of failing the pipeline, and when it answered another ETag the key was re-enqueued. A `404` could be reported as an overwrite.
  ([#1825])
- **S3 source and an oversized error answer** (`spate-s3`)

  The S3 source now reads at most 64 KiB of the body of a store's failure answer. In previous versions the client read the whole body into a buffer sized from the answer's declared `Content-Length`. An answer declaring a very large length made the process panic or abort with no error naming the store, and an answer with a body of hundreds of megabytes could exhaust the process's memory. The error the source reports is unchanged: it carries the status and the first 512 characters of the body. A successful listing page is still read whole.
  ([#2021])
- **An S3 lane takes any poll timeout** (`spate-s3`)

  `S3Lane::poll` caps its deadline at a year, so a poll waiting for a chunk gives up at a year when its timeout is longer. In previous versions a timeout past what the clock can represent, such as `Duration::MAX`, panicked the pipeline thread with an `Instant` overflow. The engine passes `RuntimeOptions::poll_timeout`, ten milliseconds by default, so this affected a runtime or a test that set it over a year.
  ([#2069])
- **S3 listing whose continuation token does not advance** (`spate-s3`)

  An S3 lister run now fails with a fatal error when the store answers a listing page with the continuation token the request carried. In previous versions the client asked for the same page without end: the lister published and read the same objects again, held a CPU core and never finished. Only a defective store, a proxy in front of one, or a rewritten plaintext connection answers a listing this way. The supported stores start each page past the last key of the one before.
  ([#2031])
- **A listing over a missing bucket is non-retryable** (`spate-s3`)

  A listing the store answers `404`, as AWS S3, Garage, RustFS and Ceph RGW do for a bucket that does not exist, fails with a `Fatal` error, as a read of the same bucket does. In previous versions its class was `Retryable`, so a caller of `list_once` that retried on that class retried a listing that could not succeed. A lister run fails on the error either way.
  ([#1822])
- **The S3 source reports no event time for an object without one** (`spate-s3`)

  A notification whose event time (`eventTime`, or an EventBridge event's `time`) is absent, does not parse or is the epoch, a re-enqueued unit whose HEAD carried no `Last-Modified`, and a split descriptor object whose `last_modified_ms` is 0, give their records `NO_EVENT_TIME_MS` as `RecordMeta::event_time_ms`. Under `metrics.e2e_basis: event`, a batch in which no record has an event time is aged from ingest. In previous versions these records carried event time 0, and their batch's end-to-end latency counted from 1970. An operator that reads `RecordMeta::event_time_ms` sees `NO_EVENT_TIME_MS` for these records.
  ([#2188])
- **An S3 ranged read stops at the range it asked for** (`spate-s3`)

  A ranged read whose response body runs past the requested range fails the object as undecodable once the body passes the range, and the error names the key, the offset and the requested length. In previous versions the fetcher buffered the whole body and handed the extra bytes on as object content, so a store that answered outside the protocol could break the read-ahead memory bound and corrupt the records framed from that window. A conforming store sends exactly the range and sees no change.
  ([#1835])
- **A stop before a bounded job ends says so in the log** (`spate-s3`)

  A run that stops before the worker sees its bounded job end logs one `info` line naming the bounded job. A stop exits `Completed` with units unread, and this line tells that run from one whose job ended.
  ([#1815])
- **S3 URL on a host form the client does not read** (`spate-s3`)

  An S3 source `url` on an `amazonaws.com` or `r2.cloudflarestorage.com` host the client does not parse now fails when the pipeline loads, with an error at `source.s3.url`. This covers `https://s3.amazonaws.com/<bucket>/`, the `s3-<region>` forms, the host of another AWS service and an R2 host with no account. In previous versions such a URL loaded, and the source failed at start with `URL did not match any known pattern for scheme`, which did not name the setting. The S3 source page's `url` row lists the host forms the source reads. Write one of those, or `s3://<bucket>/<prefix>` with the region or endpoint under `store`.
  ([#1999])
- **Breaking:** **The S3 source refuses credentials in its URL or store endpoint at pipeline load** (`spate-s3`)

  A `source.s3.url` carrying userinfo or a query, or a `store` endpoint carrying userinfo, fails pipeline load with an error that names the field, keeps the password out, and says credentials go under `store` or the environment. A `store` endpoint that is not a URL, or has no `//` after its scheme, fails at load too, such as `source.s3.store."endpoint": is not a URL: relative URL without a base`. In previous versions such a password loaded, was never sent, and could appear in the error a failed run returned and in its log.
  ([#1839])
- **Breaking:** **The S3 source refuses a URL scheme it cannot read at pipeline load** (`spate-s3`)

  A `source.s3.url` outside `s3://`, `s3a://`, `file://` and `https://` on an S3 host, such as `gs://`, `az://` or `https://` on another host, fails pipeline load with an error that names `source.s3.url` and says how to reach an S3-compatible store. In previous versions it loaded and failed when the source started, unless the binary enabled the `object_store` `gcp`, `azure` or `http` feature itself, in which case the source read that store.

  A `source.s3.url` whose prefix has an empty segment, a control character or bytes that are not UTF-8 also fails pipeline load. In previous versions it loaded and failed when the source started.
  ([#1814])
- **`simd` decoding rejects input it used to misread** (`spate-json`)

  Under the `simd` feature, the inputs below are now malformed decode errors. In previous versions each one decoded to a value the document does not hold, and the record reached the sink.

  - A high surrogate escape with no low surrogate escape after it decoded as a NUL character, so `"\ud800"` became `"\0"`.
  - A very large exponent wrapped around, so `1e4294967296` decoded as `1.0` and `1e4294967295` as `0.1`.
  - An array longer than the tuple, tuple struct, fixed-size array, tuple variant or struct it decodes into lost its extra elements.
  - An integer map key with a leading `+` or a leading zero, such as `"+1"`, `"01"` or `"-01"`, decoded as a number, and so did `"-0"`.

  Two inputs that failed now decode: an `i128` or `u128` map key, and a number with an exponent of many digits whose value is or rounds to zero, such as `0e99999999999` or `1e-99999999999`.

  Each case now matches the default `serde_json` backend, except an `i128` map key `"-0"`, which `serde_json` decodes as `0`. Under `on_error: skip` the record is dropped, or the whole payload with `array` framing, and under `on_error: fail` decoding fails.
  ([#1920])
- **Breaking:** **`batch.linger` and `inflight.max_per_shard` have ceilings** (`spate-core`)

  A sink whose `batch.linger` is longer than a year, or whose `inflight.max_per_shard` is above tokio's `Semaphore::MAX_PERMITS`, fails pipeline load with an error that names the key. In previous versions such a value loaded. A `max_per_shard` over the limit panicked the shard worker as it started, and a `linger` past about 292 billion years panicked it on the first chunk. `SinkPool::spawn` panics on an out-of-range `max_per_shard` as it does on zero, and seals a `linger` over a year at a year. A year is the year a config file writes as `1y`, 365.25 days, so `breaker.open_for: 1y`, refused in previous versions, now loads. `RateLimit` takes a window of any length. The new `clock::deadline_after` adds a duration to a clock reading with the duration capped at `clock::LONGEST_DEADLINE`, one year.
  ([#2050])
- **`SinkPool::drain` returns for any deadline** (`spate-core`)

  A `drain` deadline longer than a year counts as a year. Previously a deadline past the clock's range, such as `Duration::MAX`, panicked.
  ([#1828])
- **Sink replicas no longer retry a batch at the same instant** (`spate-core`)

  Each sink pool now seeds its retry jitter from a value that differs between processes, combined with the shard and the batch's sequence number. Replicas whose writes fail together spread their retries across the `retry.jitter` window. In previous versions the seed was the sequence number alone, so batch _n_ of every replica, and of every shard in one pool, waited the same delay. The `retry` settings and the range of each delay are unchanged.

  For connector authors, `spate_core::rng::fresh_seed` returns such a seed, `Backoff::with_fresh_seed` makes each copy of a `const` schedule seed itself on its first delay, and `spate_core::backoff::DEFAULT_JITTER` (0.2) is the jitter fraction `retry.jitter` defaults to.
  ([#2190])
- **The `spate-test` condition waits and memory source accept a timeout past the clock's range, and `wait_until` takes a hang bound** (`spate-test`)

  `wait_until`, `LogCapture::wait_for`, `LogCapture::wait_for_line`, `SourceHandle::wait_committed`, and the `poll_events` and `poll` calls of `MemorySource` and `MemoryLane` treat a timeout too large for `Instant`, such as `Duration::MAX`, as no deadline. In previous versions they panicked with `overflow when adding duration to instant`.

  The new constant `spate_test::HANG`, one minute, is the bound to pass a wait for a condition a working test always reaches. A wait's timeout is meant to catch a hang. A test of how long something takes belongs on a test clock or paused tokio time. When `wait_until` or `LogCapture::wait_for` reaches its bound, the panic message reads `hung after 60s waiting for: …`. In previous versions it read `timed out after 60s waiting for: …`. A test that matches the old text needs updating.
  ([#1852])
- **An SQS feed's close takes any bound** (`spate-sqs`)

  `SqsFeed::close` gives up at most a year out, so a bound over a year gives up at a year. In previous versions a bound past what the clock can represent, such as `Duration::MAX`, panicked the feed's close and settle tasks with an `Instant` overflow, and the close never confirmed. The runtime closes the feed with what is left of `checkpoint.drain_timeout`, at most a day, so this affected a caller that closed the feed directly with a bound over a year.
  ([#2070])
- **`SqsFeed::connect` returns within 30 seconds on a current-thread runtime** (`spate-sqs`)

  `SqsFeed::connect` ends with `ConnectError::Unavailable` once 30 seconds pass, on any runtime its handle comes from. In previous versions, given the handle of a current-thread runtime with no other thread running `Runtime::block_on`, it never returned. On such a runtime the call still cannot reach SQS, so it ends at the bound: give `connect` a multi-thread runtime's handle. Its `# Panics` section also names a runtime built without its timer or its I/O driver.
  ([#1838])
- **The SQS feed logs its stop once** (`spate-sqs`)

  The SQS feed logs `the SQS feed stopped` once, for the first error it cannot recover from. In previous versions, a second such error from another of the feed's tasks logged the line again, with the second error's text.
  ([#1856])
- **Breaking:** **The SQS feed refuses a URL carrying a user or password, and an endpoint that is not http or https** (`spate-sqs`)

  `queue_url` and `endpoint` must each be an `http` or `https` URL with no user or password, and a value that is not fails at load, such as `feed.sqs.endpoint: carries userinfo; credentials come from the AWS SDK's default provider chain`. In previous versions a `queue_url` or `endpoint` carrying a user or password loaded, and the SDK logged the endpoint at debug level and quoted it in its errors. An `endpoint` with any scheme also loaded.

  A `queue_url` with another scheme reads `feed.sqs.queue_url: must be a URL with scheme http or https; found ftp`. In previous versions it read ``must be an http or https URL; got scheme `ftp` ``.
  ([#1989])
- **The watermark age gauge counts a batch that stays pending** (`spate-core`)

  `spate_checkpoint_watermark_age_seconds` reports how long the longest-waiting partition watermark has waited on its head batch, whether that batch is pending or failed. In previous versions it counted only a batch that had failed, so it read 0 while a sink retried without limit under the default `retry.max_attempts: 0`. The documented alert can now fire during such an outage, and it needs no condition on the source record rate. A healthy pipeline at low volume reads up to `checkpoint.interval` plus the longest sink `batch.linger` plus the write, so keep an alert threshold above that. `/healthz` and `checkpoint.stalled_fail_after` are unchanged and still count only a failed batch.
  ([#2105])
- **Zero `max_records` is refused** (`spate-core`)

  `PipelineRuntime::run` now returns `StartError::Config` when `RuntimeOptions::max_records` is `0`. In previous versions the run started, and what happened next depended on the source. A source whose lane returns nothing for a poll of zero, such as the in-memory test source or the datagen source, read no records and the run exited `Completed` on stop. The S3 source panicked on its first poll, and the Kafka source read one record per poll. No YAML key sets this value, and the default stays `512`, so only code that builds `RuntimeOptions` with a zero is affected. Set it to `1` or more.
  ([#1997])

### Security

- **Breaking:** **The admin server bounds its connections** (`spate-core`)

  The admin server serves at most 256 connections at once, across all clients (`spate_core::admin::MAX_CONNECTIONS`). A connection accepted past that closes the oldest one it serves, so `/healthz` and `/readyz` are still answered while slow clients hold the rest. Each connection carries one request and closes after 30 seconds at the latest (`CONNECTION_DEADLINE`), whether or not the client has finished sending the request or reading the response. When `accept` fails, for example because the process is out of file descriptors, the server logs a warning and tries again a second later. A failure that concerns one connection, such as a client resetting it before the server accepts it, is skipped without a pause. In previous versions any client that could reach the admin port could open connections without limit and hold each one open, which could exhaust the process's memory or file descriptors, and a failed `accept` stopped the admin server for the life of the process.

  `AdminServer::run` returns `()`, and returns only on shutdown. In previous versions it returned `io::Result<()>`, so a caller that handled its error drops that handling. `run` needs a tokio runtime with its time driver enabled, through `enable_time` or `enable_all`. The pipeline's own runtime enables it.
  ([#2286])
- **Breaking:** **The Avro value and serde deserializers refuse a datum that recurses too deep through a recursive `reader_schema`** (`spate-avro`)

  With a `reader_schema` that recurses through a union, `build_value` and `build_serde` weigh each datum before they resolve it. A value weighs one, plus one for each 64 bytes of content it holds, doubled for each time its path has already passed through the union it is under. A datum is refused when its doubling adds more than 1,024, and more than three times what it weighs with no doubling. Where the datum's encoded length in bytes is less than that undoubled weight, the length takes its place. A refused datum is a malformed record and follows the deserializer's Skip or Fail error policy. In previous versions the time to resolve such a datum doubled with each level, and one record of under 60 bytes held a pipeline thread for more than a minute. A list whose `next` field is `["null", "Node"]` now resolves up to 9 nodes when its nodes have one other field, and up to 5 nodes when they have 40. Deeper datums that 0.4.0 resolved are refused. A reader schema that does not recurse is not affected, and neither is a pipeline with no `reader_schema`.
  ([#2286])
- **Breaking:** **Compiled schemas no longer grow the schema cache without bound** (`spate-avro`)

  The schema cache holds at most 1,024 compiled schemas and an estimated 64 MiB of them. At either bound it evicts the oldest schema that no record has used since the cache last considered it, and an evicted id is fetched again on its next record. In previous versions every compiled schema stayed for the life of the process, so a producer writing records with many distinct registered schema ids to a Confluent wire-format topic grew the pipeline's memory until the process was killed. A registry schema estimated to hold more than 64 MiB once compiled is now refused: its id is negatively cached and its records take the error policy, where in previous versions it decoded. The estimate is 20 bytes for each byte of the schema's JSON, and 20 more for each byte of a record, enum or fixed, once per name it has and again inside each record that holds it. A schema refused this way has to be registered with fewer aliases or less nesting, or split into named types referenced by name; no setting raises the bound. The `schema fetched and compiled` line is rate-limited, and a rate-limited warning reports evictions.
  ([#2286])
- **The Avro registry fetcher bounds its queue of requested schema ids** (`spate-avro`)

  A schema id that is waiting for a fetch is queued once, and at most 1,024 ids wait at a time. In previous versions, every replay of a payload whose schema was not cached added a request to an unbounded queue, and the fetcher stopped reading that queue while four fetches were running. While a registry held its requests open, payloads naming several distinct unknown schema ids grew the queue until the process ran out of memory. No action is needed.
  ([#2286])
- **Breaking:** **The Avro value and serde deserializers refuse deeply nested and oversized datums** (`spate-avro`)

  `build_value` and `build_serde` check each datum before decoding it, and refuse a datum nested more than 32 levels deep, one whose arrays and maps claim more items than the payload has bytes (or 65,536, if that is more), or one whose decoded values would take more than 1,024 bytes per payload byte (or 64 MiB, if that is more). With a `reader_schema`, the decoded size includes the fields and defaults that resolution into it fills in. A refused datum is a malformed record, so it follows the deserializer's Skip or Fail error policy. In previous versions a recursive schema let one datum of under a kilobyte overflow the pipeline thread's stack and abort the process, and a few bytes claiming millions of items of an empty record or `null` made the decode allocate hundreds of megabytes. A registry schema with long field names or many fields multiplied what each item cost, and a reader schema with defaulted fields filled them in for every item. A list whose `next` field is `["null", "Node"]` takes three levels per node, so these two deserializers accept 10 nodes of it at the top of a datum, and fewer where it sits deeper. Datums that decoded in 0.4.0 are now refused when they pass any of these bounds. `build_datum` keeps its limit of 128 levels.
  ([#2286])
- **A partition held at the pending-batch ceiling is paused at the source** (`spate-core`, `spate-kafka`)

  A partition that stays at `checkpoint.max_pending_batches` for `backpressure.min_pause` has its lanes paused at the source, and they resume when acknowledgments retire batches. `spate_checkpoint_ceiling_pauses_total` counts these pauses. In previous versions the pipeline stopped polling such a partition and left the source fetching for it. The Kafka client kept every fetched response in memory until the pipeline polled it, and counted only the records it would deliver against `queued.max.messages.kbytes`. Anyone who could write to the topic could therefore exhaust the pipeline's memory while a sink was stalled, by writing transactions and aborting them.

  A pause purges the Kafka prefetch for that partition, and the records are fetched again on resume. `backpressure.min_pause` set to `0s` pauses a partition as soon as it reaches the ceiling, and a longer value leaves the source fetching for that long.

  `SourceLane` gains `release_batch`, which the pipeline thread calls once a batch is finished. The default does nothing. The Kafka lane frees the batch's messages there, where it previously kept them until its next poll. A custom source's `pause` and `resume` are also called for a partition at the ceiling, and a call that fails is made again on a later commit tick.
  ([#2286])
- **The Docker example links a patched zlib** (`spate`)

  The Docker example in `examples/docker/Dockerfile` links zlib 1.4, bundled with `libz-sys` 1.1.33. In previous versions it linked zlib 1.3.2 from `libz-sys` 1.1.31, which has a heap buffer overflow in `gzprintf` and `gzvprintf` (RUSTSEC-2026-0544, CVE-2026-85091). librdkafka does not call those functions, so the example was not exposed. The image links the bundled zlib because its runtime base carries none.
  ([#2264])
- **The event basis of end-to-end latency accepts any event time** (`spate-core`)

  Under `metrics.e2e_basis: event`, the sink worker records an age in `spate_e2e_latency_seconds` for every event time. A batch whose oldest event time is more than `i64::MAX` milliseconds before the current time records `i64::MAX` milliseconds. In previous versions the subtraction for such a batch overflowed. A binary built with overflow checks, which `cargo build` has without `--release`, panicked in the sink worker and the pipeline stopped. Its position stayed behind the record, so a restart read the record again and stopped the same way. A binary built without overflow checks recorded an age of zero. A producer to a Kafka topic the pipeline read could choose such an event time where the broker stored the timestamp as sent, and so could a publisher to an S3 source's work feed.
  ([#2286])
- **Error text for a refused record no longer quotes the record** (`spate-json`, `spate-avro`, `spate-clickhouse`)

  The text Spate writes when it refuses a record quotes no field value, key or enum symbol from that record. An Avro refusal by a decode bound names the count, length or union index it read from the payload, so in a datum that does not match its schema that number can be a field's bytes read as a length. In previous versions the `WARN` line for a skipped record and the pipeline's failure reason could quote one field of it: a JSON value of the wrong type, an unknown variant or field, a duplicated key, an Avro value that did not fit the reader schema or the record type, or a date, time or decimal out of range for its ClickHouse column. The JSON skip line now carries the record's partition and offset. A deployment that matches on the old texts needs its patterns updated.
  ([#2286])
- **Breaking:** **The S3 source reads a descriptor unit's keys only under its prefix** (`spate-s3`)

  The S3 source fails a unit back to its feed when the unit's `SplitDescriptor` names a key outside the prefix of the source's `url`. A key is inside the prefix when it starts with the prefix followed by `/`, which is the rule a storage notification's key already met, and the reason given to the feed names the key. In previous versions the source read any key a descriptor named, so anyone who could publish to the SQS queue or the Kafka work topic could make the source read any object in its bucket with its own credentials and deliver the records to the sink.

  A source whose `url` names the whole bucket (`s3://bucket/`) still reads every key. Units a lister run publishes are under its own `url`, so a job whose lister and workers name the same `url` needs no change. If you publish descriptors yourself, or run workers under a narrower `url` than the lister, name only keys under each worker's prefix. A unit that names any other key is redelivered up to the feed's delivery cap and then moves to its dead-letter destination.
  ([#2286])

### Contributors

- Marcus Kainth
- Shivam Singh Chauhan

[#1653]: https://github.com/spate-etl/spate/pull/1653
[#1662]: https://github.com/spate-etl/spate/pull/1662
[#1665]: https://github.com/spate-etl/spate/pull/1665
[#1668]: https://github.com/spate-etl/spate/pull/1668
[#1670]: https://github.com/spate-etl/spate/pull/1670
[#1672]: https://github.com/spate-etl/spate/pull/1672
[#1693]: https://github.com/spate-etl/spate/pull/1693
[#1695]: https://github.com/spate-etl/spate/pull/1695
[#1712]: https://github.com/spate-etl/spate/pull/1712
[#1715]: https://github.com/spate-etl/spate/pull/1715
[#1719]: https://github.com/spate-etl/spate/pull/1719
[#1723]: https://github.com/spate-etl/spate/pull/1723
[#1725]: https://github.com/spate-etl/spate/pull/1725
[#1727]: https://github.com/spate-etl/spate/pull/1727
[#1731]: https://github.com/spate-etl/spate/pull/1731
[#1766]: https://github.com/spate-etl/spate/pull/1766
[#1811]: https://github.com/spate-etl/spate/pull/1811
[#1812]: https://github.com/spate-etl/spate/pull/1812
[#1813]: https://github.com/spate-etl/spate/pull/1813
[#1814]: https://github.com/spate-etl/spate/pull/1814
[#1815]: https://github.com/spate-etl/spate/pull/1815
[#1816]: https://github.com/spate-etl/spate/pull/1816
[#1817]: https://github.com/spate-etl/spate/pull/1817
[#1818]: https://github.com/spate-etl/spate/pull/1818
[#1819]: https://github.com/spate-etl/spate/pull/1819
[#1820]: https://github.com/spate-etl/spate/pull/1820
[#1822]: https://github.com/spate-etl/spate/pull/1822
[#1823]: https://github.com/spate-etl/spate/pull/1823
[#1825]: https://github.com/spate-etl/spate/pull/1825
[#1826]: https://github.com/spate-etl/spate/pull/1826
[#1827]: https://github.com/spate-etl/spate/pull/1827
[#1828]: https://github.com/spate-etl/spate/pull/1828
[#1829]: https://github.com/spate-etl/spate/pull/1829
[#1831]: https://github.com/spate-etl/spate/pull/1831
[#1834]: https://github.com/spate-etl/spate/pull/1834
[#1835]: https://github.com/spate-etl/spate/pull/1835
[#1837]: https://github.com/spate-etl/spate/pull/1837
[#1838]: https://github.com/spate-etl/spate/pull/1838
[#1839]: https://github.com/spate-etl/spate/pull/1839
[#1848]: https://github.com/spate-etl/spate/pull/1848
[#1852]: https://github.com/spate-etl/spate/pull/1852
[#1856]: https://github.com/spate-etl/spate/pull/1856
[#1866]: https://github.com/spate-etl/spate/pull/1866
[#1876]: https://github.com/spate-etl/spate/pull/1876
[#1880]: https://github.com/spate-etl/spate/pull/1880
[#1904]: https://github.com/spate-etl/spate/pull/1904
[#1908]: https://github.com/spate-etl/spate/pull/1908
[#1912]: https://github.com/spate-etl/spate/pull/1912
[#1915]: https://github.com/spate-etl/spate/pull/1915
[#1918]: https://github.com/spate-etl/spate/pull/1918
[#1920]: https://github.com/spate-etl/spate/pull/1920
[#1921]: https://github.com/spate-etl/spate/pull/1921
[#1927]: https://github.com/spate-etl/spate/pull/1927
[#1930]: https://github.com/spate-etl/spate/pull/1930
[#1931]: https://github.com/spate-etl/spate/pull/1931
[#1933]: https://github.com/spate-etl/spate/pull/1933
[#1935]: https://github.com/spate-etl/spate/pull/1935
[#1940]: https://github.com/spate-etl/spate/pull/1940
[#1945]: https://github.com/spate-etl/spate/pull/1945
[#1946]: https://github.com/spate-etl/spate/pull/1946
[#1947]: https://github.com/spate-etl/spate/pull/1947
[#1949]: https://github.com/spate-etl/spate/pull/1949
[#1950]: https://github.com/spate-etl/spate/pull/1950
[#1951]: https://github.com/spate-etl/spate/pull/1951
[#1958]: https://github.com/spate-etl/spate/pull/1958
[#1959]: https://github.com/spate-etl/spate/pull/1959
[#1974]: https://github.com/spate-etl/spate/pull/1974
[#1984]: https://github.com/spate-etl/spate/pull/1984
[#1985]: https://github.com/spate-etl/spate/pull/1985
[#1989]: https://github.com/spate-etl/spate/pull/1989
[#1990]: https://github.com/spate-etl/spate/pull/1990
[#1991]: https://github.com/spate-etl/spate/pull/1991
[#1993]: https://github.com/spate-etl/spate/pull/1993
[#1994]: https://github.com/spate-etl/spate/pull/1994
[#1997]: https://github.com/spate-etl/spate/pull/1997
[#1998]: https://github.com/spate-etl/spate/pull/1998
[#1999]: https://github.com/spate-etl/spate/pull/1999
[#2000]: https://github.com/spate-etl/spate/pull/2000
[#2001]: https://github.com/spate-etl/spate/pull/2001
[#2007]: https://github.com/spate-etl/spate/pull/2007
[#2009]: https://github.com/spate-etl/spate/pull/2009
[#2014]: https://github.com/spate-etl/spate/pull/2014
[#2019]: https://github.com/spate-etl/spate/pull/2019
[#2020]: https://github.com/spate-etl/spate/pull/2020
[#2021]: https://github.com/spate-etl/spate/pull/2021
[#2022]: https://github.com/spate-etl/spate/pull/2022
[#2023]: https://github.com/spate-etl/spate/pull/2023
[#2024]: https://github.com/spate-etl/spate/pull/2024
[#2027]: https://github.com/spate-etl/spate/pull/2027
[#2031]: https://github.com/spate-etl/spate/pull/2031
[#2032]: https://github.com/spate-etl/spate/pull/2032
[#2033]: https://github.com/spate-etl/spate/pull/2033
[#2034]: https://github.com/spate-etl/spate/pull/2034
[#2037]: https://github.com/spate-etl/spate/pull/2037
[#2038]: https://github.com/spate-etl/spate/pull/2038
[#2040]: https://github.com/spate-etl/spate/pull/2040
[#2047]: https://github.com/spate-etl/spate/pull/2047
[#2048]: https://github.com/spate-etl/spate/pull/2048
[#2050]: https://github.com/spate-etl/spate/pull/2050
[#2055]: https://github.com/spate-etl/spate/pull/2055
[#2059]: https://github.com/spate-etl/spate/pull/2059
[#2063]: https://github.com/spate-etl/spate/pull/2063
[#2064]: https://github.com/spate-etl/spate/pull/2064
[#2067]: https://github.com/spate-etl/spate/pull/2067
[#2069]: https://github.com/spate-etl/spate/pull/2069
[#2070]: https://github.com/spate-etl/spate/pull/2070
[#2074]: https://github.com/spate-etl/spate/pull/2074
[#2077]: https://github.com/spate-etl/spate/pull/2077
[#2082]: https://github.com/spate-etl/spate/pull/2082
[#2083]: https://github.com/spate-etl/spate/pull/2083
[#2096]: https://github.com/spate-etl/spate/pull/2096
[#2099]: https://github.com/spate-etl/spate/pull/2099
[#2103]: https://github.com/spate-etl/spate/pull/2103
[#2105]: https://github.com/spate-etl/spate/pull/2105
[#2109]: https://github.com/spate-etl/spate/pull/2109
[#2110]: https://github.com/spate-etl/spate/pull/2110
[#2113]: https://github.com/spate-etl/spate/pull/2113
[#2117]: https://github.com/spate-etl/spate/pull/2117
[#2128]: https://github.com/spate-etl/spate/pull/2128
[#2175]: https://github.com/spate-etl/spate/pull/2175
[#2179]: https://github.com/spate-etl/spate/pull/2179
[#2180]: https://github.com/spate-etl/spate/pull/2180
[#2181]: https://github.com/spate-etl/spate/pull/2181
[#2183]: https://github.com/spate-etl/spate/pull/2183
[#2184]: https://github.com/spate-etl/spate/pull/2184
[#2187]: https://github.com/spate-etl/spate/pull/2187
[#2188]: https://github.com/spate-etl/spate/pull/2188
[#2189]: https://github.com/spate-etl/spate/pull/2189
[#2190]: https://github.com/spate-etl/spate/pull/2190
[#2194]: https://github.com/spate-etl/spate/pull/2194
[#2196]: https://github.com/spate-etl/spate/pull/2196
[#2201]: https://github.com/spate-etl/spate/pull/2201
[#2202]: https://github.com/spate-etl/spate/pull/2202
[#2203]: https://github.com/spate-etl/spate/pull/2203
[#2204]: https://github.com/spate-etl/spate/pull/2204
[#2205]: https://github.com/spate-etl/spate/pull/2205
[#2207]: https://github.com/spate-etl/spate/pull/2207
[#2217]: https://github.com/spate-etl/spate/pull/2217
[#2227]: https://github.com/spate-etl/spate/pull/2227
[#2233]: https://github.com/spate-etl/spate/pull/2233
[#2239]: https://github.com/spate-etl/spate/pull/2239
[#2245]: https://github.com/spate-etl/spate/pull/2245
[#2246]: https://github.com/spate-etl/spate/pull/2246
[#2250]: https://github.com/spate-etl/spate/pull/2250
[#2251]: https://github.com/spate-etl/spate/pull/2251
[#2258]: https://github.com/spate-etl/spate/pull/2258
[#2264]: https://github.com/spate-etl/spate/pull/2264
[#2266]: https://github.com/spate-etl/spate/pull/2266
[#2276]: https://github.com/spate-etl/spate/pull/2276
[#2286]: https://github.com/spate-etl/spate/pull/2286

## [0.4.0] — 2026-11-01

### Added

- **A bounded feed job ends on its own** (`spate-core`, `spate-s3`, `spate-sqs`, `spate-kafka`)

  A job whose `feed:` section names a `location` ends once its lister run's end marker names the same run at the start and the end of a settling window over which every read of the feed, at most 20 seconds apart, finds no unit ready, delayed or held, and the worker holds none. The worker then reads the feed's dead-letter destination: empty ends the run completed, and any unit there fails it with an error that includes `bounded feed job stalled:` and names the destination and its count, so the process exits non-zero. The `feed:` section's `settling_window` sets the window, five minutes by default, from 20 seconds to 24 hours; it also bounds the wait for the job fingerprint. A solo S3 run on the in-process feed the runtime built ends once its listing is read and the feed is empty, with no window. A feed that cannot report its depth fails a bounded job at startup. The SQS feed reports the approximate message counts of its queue and its dead-letter queue, and refuses a `settling_window` below one minute, since SQS's counts take at least a minute to settle. The Kafka feed reports its group's lag on the work and retry topics, read through a consumer that never joins the group, and the dead-letter topic's end offsets.
  ([#1330])
- **A stopwatch and a wall-clock reader in `spate_core::clock`** (`spate-core`)

  `spate_core::clock::Stopwatch` measures how far a `Clock` moves between two reads, and exposes no `Instant`, so a measurement cannot feed a deadline. `spate_core::clock::wall_now` returns the system's wall-clock time, for timestamps and identifiers only. A duration measured with `Stopwatch` on an injected `Clock` follows that clock, so a test that moves the clock measures the moved time.
  ([#1508])
- **A stopwatch on the tokio clock** (`spate-core`)

  `spate_core::clock::tokio::Stopwatch` measures how far a tokio-timeline `Clock` moves between two reads, and exposes no `Instant`, so a measurement cannot feed a deadline. It mirrors `spate_core::clock::Stopwatch` for code on the tokio runtime.
  ([#1509])
- **Seeded hash map aliases in `spate_core::hash`** (`spate-core`)

  `FastMap`, `FastSet`, `QualityMap` and `QualitySet` are std maps and sets over hashers seeded per instance, for operators and connectors that keep a map on the record path. `Fast*` is for keys the pipeline produces, and `Quality*` for keys an outside party chooses.
  ([#1565])
- **A shared clock holder in `spate_core::clock`** (`spate-core`)

  `spate_core::clock::SharedClock` is an `Arc` of a `Clock` that is also `Send`, `Sync` and `RefUnwindSafe`, so a public type that holds one keeps those traits. `spate_core::clock::SyncClock` wraps a `SharedClock` and implements `Debug`, which `Clock` does not require, so a type that holds one can derive `Debug`. `SyncClock::system()` holds `SystemClock`, and `SyncClock::new` holds any shared clock, such as a test clock.
  ([#1519])
- **Task and thread handles in `spate_core::task`** (`spate-core`)

  `spate_core::task::spawn` and `spawn_on` start a tokio task and return a `TaskHandle`. Dropping a `TaskHandle` aborts its task, and awaiting it returns the task's output or a `JoinError`. `TaskHandle::detach` lets a task run on with no owner. `spate_core::task::spawn_thread` starts a named OS thread and returns a `ThreadHandle`, which joins the thread when dropped. Each spawn takes a name, and a panic in the task or thread is logged at `ERROR` with that name. `spate_core::task::panic_text` returns the text of a panic payload.
  ([#1556])
- **Breaking:** **A feed backend receives a `Meter` of its own** (`spate-core`)

  `Feed::attach_metrics` hands a feed backend a `FeedMetricsCtx`. Its `meter` is a `Meter` for the backend's own metric families, under `spate_<backend>_feed_*` with `component="feed"` and the backend's key as `component_type`. The runtime calls it before the source is handed the feed. Calls made before then, and a feed the runtime is not given, get no `Meter`. The context's `per_partition_detail` is the pipeline's `metrics.per_partition_detail`, which gates the backend's own per-partition families.

  `feed` joins `ROLE_SEGMENTS`, so a `Meter` local name that starts with `feed_` panics, as one that starts with `source_` or `sink_` does. The rule holds in every namespace, including the `spate_custom_*` names `ChainCtx::meter` registers. v0.3.0 accepted such names, so a connector or pipeline author who registered one must rename it.
  ([#1516])
- **Breaking:** **The runtime publishes the feed's dead-letter depth** (`spate-core`)

  `spate_feed_dead_letter_units` reports how many units the feed's dead-letter destination holds. Each instance reads it at startup and then once a minute, whether or not the job ends on its own, so a job that runs until a shutdown has a dead-letter alert. On a backend whose depth read is a request to its service, such as SQS, that is one request per instance each minute. An alert on `spate_coordination_splits_quarantined` from v0.3.0 can move to this gauge, aggregated across instances with `max`. On the Kafka feed the gauge never falls, so alert on a rise there.

  `RuntimeOptions::dead_letter_read_interval` sets how often the runtime reads the depth, and `None` turns the reads off. Code that builds `RuntimeOptions` with a struct literal must set the new field or end with `..RuntimeOptions::default()`. A feed backend's `read_depth` may be called from a thread other than the source's. A test that scripts or counts dead-letter depth reads on a `spate-test` `FeedScript` also sees the runtime's reads, so it sets `dead_letter_read_interval` to `None`.
  ([#1515])
- **A stopping worker reads its feed units to a reserve before the drain deadline** (`spate-core`, `spate-kafka`, `spate-s3`, `spate-sqs`, `spate-test`)

  On a graceful stop, a source whose feed hands back receives no more units and keeps reading the ones it holds until each is read to its end or until 5 s before `checkpoint.drain_timeout` runs out. It then hands back the units it has not read to its end, for another instance to read, at once on a feed that leases units. The drain deadline counts from the stop. The drivers and the sink drain end one second before it, and after the final commit the runtime closes the feed within what is left. Startup refuses a `checkpoint.drain_timeout` of 5 s or less with such a feed. Sources and feeds that do not opt in stop as before. A feed backend opts in through `Feed::hands_back`, `Feed::stop_receiving`, `Feed::hand_back` and `Feed::close`, and a source through `Source::reading_on_stop` and `Source::stop_reading`; `spate_core::feed::STOP_RESERVE` is the 5 s reserve, and `FeedScript::hand_back_on_stop` lets a test play such a feed. On such a feed the S3 source keeps each unit whose every object and byte range it has read to its end, for the final commit to acknowledge, fails back each unit with an object failure as before, and hands back the rest, whose records read before the stop are read again. The SQS feed hands back: it sets each unit the worker did not finish, and each unit it received and had not handed out, visible at once, keeps every unit it holds extended until it is acknowledged or handed back, and sends its queued deletes when the runtime closes it. The Kafka feed hands back: when the stop begins it pauses its partitions and records no attempt for a unit still at its gate, a handed-back unit stays held, and when the runtime closes it, it commits each partition up to its first unfinished unit and then leaves the group, so the next owner reads what it did not finish.
  ([#1350])
- **Breaking:** **The runtime records work feed calls under `spate_feed_*`** (`spate-core`)

  When a pipeline's source reads a work feed named by the `feed:` section, the runtime records the calls the source makes on it, whatever the backend. The series sit under `spate_feed_*`, with `component="feed"` and the backend's key as `component_type`, and `docs/METRICS.md` describes each family.

  `feed` is a reserved metric namespace. `Meter::with_namespace("feed", …)` panics, as it does for the other framework roots, and a source or sink whose `component_type` is `feed` receives no `Meter`. A connector or pipeline that registered its own `spate_feed_*` families must move them to another namespace.
  ([#1514])
- **A feed backend can label its families with the feed's operations** (`spate-core`)

  `spate_core::metrics::FeedOp` names the calls a source makes on its feed, and `FeedOp::label` gives the `op` label value the `spate_feed_*` families use. A feed backend that counts something per call labels its own family with it, so the family joins the framework's on `op`. `FeedOp::ALL` lists every call in declaration order.
  ([#1594])
- **A `feed:` section selects the work feed** (`spate-core`, `spate-s3`, `spate-test`)

  A pipeline file can name the feed its source reads with a top-level `feed:` section: one backend key, plus `units_held`, `attempt_cap`, `location`, a job location for a source that reads one, and `settling_window`, the settling window of a job that names one; the in-process feed refuses the last two, and `settling_window` is refused below 20 seconds and above 24 hours. The section is `spate_core::config::FeedSection`, and the runtime hands it to the source through `Source::configure_feed`, whose default refuses the section. The runtime builds the in-process feed itself for `feed: { memory: {} }`, through `MemoryFeed::from_section`. Any other backend is built in code and passed to `Pipeline::feed`, and the runtime refuses a feed whose `Feed::backend` key differs from the section's. `MemoryFeed::with_attempt_cap` sets the delivery on which the in-process feed dead-letters a failed unit. The S3 source reads work units from the feed the section names, with `units_held` bounding its read parallelism (by default twice the pipeline thread count). A unit the lister publishes names one object, one byte range of one object, or up to 16 small objects read whole in turn, and a notification message is one unit with one part per non-empty created object; a whole-object unit whose descriptor carries an ETag, over an object that qualifies for byte ranges, is read in ranges, each range in progress taking one of `units_held`. On a durable feed it lists nothing: it reads the units and storage notifications published to the feed, and publishes only the notification unit it re-enqueues after an overwrite, capping those re-enqueues at `attempt_cap`. On the in-process feed it lists its own prefix into the feed, and code can publish more units to a `MemoryFeed` it keeps a handle to and passes to `Pipeline::feed`, in which case the run ends only at a shutdown. Units from another process need a durable backend. A pipeline with no `feed:` section fails to start with the S3 source.
  ([#1172])
- **A feed trait for queue-fed sources** (`spate-core`, `spate-test`)

  `spate_core::feed::Feed` is the contract a source uses to read work units from a queue. A source receives units, renews the ones it holds, and acknowledges or fails each one. A publisher adds units and reads a `Confirmation` that reports when the feed has stored each one. `spate_core::feed::memory::MemoryFeed` is an in-process feed for one instance. It keeps nothing across a restart and moves a unit that fails on its tenth delivery to an in-memory dead-letter list. A backend that can count what it holds answers `Feed::read_depth`, and `spate_core::feed::EndCheck` decides from those counts when a bounded job has read all of its work. `Source::configure_feed` learns from a `FeedOrigin` whether the runtime built the feed or code passed it in. `Source::renew_held` lets a source renew the units it holds while a revocation waits for its drain. `spate_test::scripted_feed` lets a test script redelivery, duplicate delivery, dead letters, publish outcomes, depth reads, and refusals of the next `receive`, `renew`, `acknowledge` or `fail` with a given `FeedErrorKind`.
  ([#1123])
- **Held writes in the capture sink** (`spate-test`)

  `WriteOutcome::held()` scripts a capture-sink write that stays open until the test calls `SinkScript::release_held()`. No amount of real or tokio time releases it, so a test can check what a pipeline does while a write is outstanding without timing the write. `SinkScript::held_writes()` reports how many writes are waiting. Release every held write before you shut the run down, because a shutdown waits for them.
  ([#1124])
- **A gauge for how busy the I/O runtime is** (`spate-core`)

  Each pipeline exports `spate_pipeline_io_busy_ratio`, the fraction of time the I/O runtime's async workers spent running tasks, from 0 to 1, averaged over the trailing 5 minutes (since start while shorter) and updated every 5 seconds. Previously no metric showed when those workers were the limit, so a saturated I/O runtime looked like a slow sink. When a full 5-minute window averages 0.9 or above, the pipeline logs one warning that names `pipeline.io_threads`, and logs it again only after the average has read below 0.9 for a full 5 minutes. A worker records its busy time about every 31 polls, so once the window is full a reading can be off by a few percent for polls under about 500 ms and by about 10% at 1 s polls. Longer polls read late and unevenly. The gauge does not count the blocking thread pool.
  ([#1148])
- **A bounded feed job checks its job fingerprint at a job location** (`spate-s3`)

  When the `feed:` section names a `location`, the S3 source treats the job as bounded. Before it receives a unit, each worker reads the job fingerprint at that object-store prefix and compares it with its own. The fingerprint covers the unit format version, the source `url`, `compression`, `split_target_bytes` and the framer's delimiter. A worker whose fingerprint differs fails startup with both in the error, and one that finds none within the `feed:` section's `settling_window`, five minutes by default, exits non-zero. A location is written as `s3://<bucket>/<prefix>`, `s3a://<bucket>/<prefix>` or `file://`, and the source refuses any other form, one that carries userinfo, a query or a fragment, and one at or under its own prefix.
  ([#1302])
- **A Kafka feed backend** (`spate-kafka`, `spate`)

  `spate_kafka::feed::KafkaFeed` reads work units from Kafka topics. `KafkaFeed::connect` builds it from a `feed: { kafka: … }` section, with `brokers`, `group_id`, the work `topic`, `retry_topic`, `dead_letter_topic`, `attempt_topic`, `delivery_timeout` (default 30 s), `statistics_interval` (default 5 s) and an `rdkafka:` passthrough, and code passes it to `Pipeline::feed`. Every worker reads the work and retry topics as one consumer group with eager assignment, and a publish writes a unit to the work topic with the unit's id as the key. Before a unit is read, the feed writes its attempt count to the compacted attempt topic as `{"v":1,"attempts":n}`, keyed by the publish identity `<topic>/<partition>/<offset>`, and the unit is read with that count once the write is confirmed. Every read counts, including one whose worker dies, though two copies of one publish read at the same time, as after a rebalance, can count once between them. A unit whose recorded attempts have reached the section's `attempt_cap` (default 10) goes to the dead-letter topic without being read. An acknowledged unit's attempt record is tombstoned, and its offset is committed once every record in it is acknowledged and the tombstone is confirmed. A failed unit is written to the retry topic, or to the dead-letter topic at the cap, with `spate.origin` and `spate.deliveries` headers, and its offset is committed only once that write is confirmed, and for the dead-letter topic once the tombstone after it is. A message with no key is a unit named by its position, `<topic>/<partition>/<offset>`, and a message whose key is not UTF-8 goes to the dead-letter topic at once. The feed never creates a topic. `KafkaFeed::connect` reads the four topics' metadata and configuration first, within 30 seconds, and refuses a missing topic, a work, retry or dead-letter topic whose `cleanup.policy` includes `compact`, an attempt topic whose `cleanup.policy` is anything but `compact` or that reports no partitions, and a work topic whose `message.timestamp.type` is not `LogAppendTime`, so the work topic's retention counts from when the broker appends each message, also for a store that stamps its notifications with timestamp 0. For a topic that goes missing after the feed connects, a write librdkafka still holds when it marks the topic missing stops the pipeline. After that, a publish to the missing work topic is reported to its caller as retryable, and an attempt, tombstone, retry or dead-letter write is sent again until the topic exists, with its partition committing nothing past it meanwhile. On a graceful stop the runtime closes the feed within what is left of `checkpoint.drain_timeout`: it waits up to half of that for its writes in flight, commits each partition up to its first unfinished unit and leaves the group; a feed dropped without a close waits up to 1 s. Startup refuses a `checkpoint.drain_timeout` of 5 s or less with the feed. `KafkaFeedPublisher::connect` builds a publish-only handle from the same section, for a process that only publishes, such as a lister run: it runs the same startup checks, then writes units to the work topic through one producer with the feed's settings, joins no group, reads no unit and writes no attempt record. Its `receive` fails as Fatal, and dropping it reports each publish it has not confirmed as retryable. Its identity needs `Describe` and `DescribeConfigs` on the four topics and `Write` on the work topic. A credential a broker rejects, or a TLS handshake either side rejects, after the feed or the handle connected, as its producer reports it, stops it with the reason, and so does a fatal producer error such as a refused idempotent producer id. `rdkafka:` refuses the properties the feed owns, such as `group.id`, `acks` and `partition.assignment.strategy`, `group.instance.id`, since a static member sends no LeaveGroup when it closes, and `enable.gapless.guarantee`, since a gap would stop the feed's producer. Each of the feed's six clients sends a `client.id` of `spate-feed-<role>`, such as `spate-feed-consumer`, unless `rdkafka:` sets one, which then applies to all six. A bounded job reads the feed's depth: the group's lag on the work and retry topics, read through a consumer that never joins the group, and the dead-letter topic's end offsets, which count a record retention has since deleted. The feed counts its confirmed retry and dead-letter writes, the latter by `reason`, and times its attempt writes under `spate_kafka_feed_*`, where its consumer's and producer's librdkafka statistics also register, labelled by `client`; the consumer's per-partition series carry `topic` and follow `metrics.per_partition_detail`.
  ([#1211])
- **A lister run publishes a bounded job's units** (`spate-s3`)

  `S3Source::list_once` lists the source's prefix once and publishes the listed objects to a durable feed that `main()` builds from the `feed:` section, small ones packed into shared units toward `split_target_bytes` and large qualifying ones cut into byte ranges. It reads the workers' own pipeline file and builds no sink. It keeps its checkpoint at the job location and resumes after it, so a run that stops publishes the units after the last checkpoint again. Once the feed has confirmed every unit and the last checkpoint is written, it writes `end` at the location, holding an id fresh to the run; a run that fails writes none, except when the store kept the marker and its reply was lost. A unit the feed rejects as retryable is published again, up to five attempts, and one still rejected or refused fails the run. On the in-process feed a run lists its own prefix, keeps no checkpoint, lists and reads the prefix from the beginning after a restart, and says so in a startup WARN. Two lister runs at two locations publish every unit twice, and nothing detects it.
  ([#1326])
- **The S3 source reads a work unit that names several objects** (`spate-s3`)

  On the feed path, a `SplitDescriptor` may name two or more objects. The S3 source reads them whole, one after another in descriptor order, on one lane, and acknowledges the unit once after the last is read. If one of them fails, the whole unit is failed back to the feed and is dead-lettered at its cap with every object it names. A descriptor that names no object, or more than `spate_s3::MAX_UNIT_MEMBERS` (4,096), is failed back. `spate_s3_source_objects_remaining` counts each object of such a unit.
  ([#1484])
- **The S3 source reads storage notifications from its feed** (`spate-s3`)

  On the feed path, the S3 source reads storage notifications as well as the units a lister publishes. It reads an S3 `Records[]` message, the same records inside the envelope RustFS sends, and the S3 test event, which it acknowledges with nothing to read. Each `ObjectCreated:*` record becomes one part of the message's unit. Its key is decoded as `application/x-www-form-urlencoded`, or read as written when its record's `eventSource` is `ceph:s3`, and its ETag is sent quoted in `If-Match`. Records whose `eventName` creates nothing are dropped, and so are created objects of size 0 in the source's bucket, under its prefix and with a key that decodes or is read as written. The message is failed back to the feed, which dead-letters it at its cap, when any record has no `eventName` or one that is not a string, when any created record lacks `s3.bucket.name` or `s3.object.key`, carries a field of the wrong type, names another bucket, a key outside the source's prefix, no size, or a decoded key that does not decode, or when a created object of one byte or more has a key that `object_store` cannot read under its own name, an ETag that `If-Match` cannot carry, or a `versionId` longer than 1,024 bytes or holding a space or a control byte. A record whose `versionId` is a string other than `""` and `"null"` reads that version. The message is acknowledged once, after every part has been read. An object announced by both a listing and a notification is read twice. A `404` on a notification unit's read fails the unit back, and a `403` fails the pipeline. A notification unit whose object is overwritten under its ETag pin, on a read that names no version, delivers the records read before the overwrite and is re-enqueued through the feed at the key's current ETag, with a re-enqueue count one higher, and is acknowledged once the feed has stored the new unit and the sink has acknowledged every record read. At the `feed:` section's `attempt_cap`, 10 by default, the unit is acknowledged without a re-enqueue. `spate_s3_source_objects_overwritten_total` counts each overwritten read, and `spate_s3_source_overwrites_dropped_total` each one acknowledged at the cap.
  ([#1284])
- **A source learns the pipeline thread count at `open`** (`spate-core`)

  `SourceCtx::threads` carries the number of pipeline threads the runtime resolved, the value `spate_pipeline_threads` reports, whether `pipeline.threads` sets it or the host derives it. A custom source can size its read parallelism from it. It is `None` when a source is opened by hand, as in a test, and `SourceCtx::with_threads` sets it there.
  ([#1476])
- **A source lane can report that it has finished** (`spate-core`)

  `SourceLane::finished` lets a lane say it has reached the end of its input. The pipeline thread then stops polling it, and a thread whose lanes have all finished waits on its control channel until a lane is stopped, dropped or handed new work. Lanes that do not implement it are polled as before.
  ([#1479])
- **`spate-sqs`, an Amazon SQS feed backend** (`spate-sqs`, `spate`)

  A new crate, `spate-sqs`, behind the `spate` feature `sqs`, reads work units from an SQS standard queue. `SqsFeed::connect` builds the feed from a `feed: { sqs: … }` section, with `queue_url`, `visibility` (default 60 s, renewed every third of it), `region` and `endpoint`, and code passes it to `Pipeline::feed`. A received unit stays hidden while its reader renews it, and the feed clamps every extension to the 12 hours SQS holds a message from the receive that issued its receipt handle. A unit is deleted once every record in it is acknowledged, and a failed unit is made visible at once, so the queue's redrive policy moves a unit that keeps failing to its dead-letter queue. A unit's body travels as the message text and its id in the `spate.unit` message attribute. `attempt_cap` is refused on `sqs`, where the queue's `maxReceiveCount` counts deliveries. `SqsFeed::connect` refuses a FIFO queue, a queue with no redrive policy, a dead-letter queue it cannot read or that keeps messages no longer than the queue, and a queue of the two that does not report its message counts. The feed reports the queue's and the dead-letter queue's approximate message counts to a bounded job's end check, and refuses a `settling_window` below one minute. The identity needs `sqs:GetQueueAttributes` on the dead-letter queue too. The feed counts the extensions SQS refuses by error code, the fails it drops past their deadline, and the calls it sends again by operation, under `spate_sqs_feed_extensions_refused_total`, `spate_sqs_feed_fails_dropped_total` and `spate_sqs_feed_retries_total`.
  ([#1173])

### Changed

- **`AdminServer::run` closes every open connection when it returns** (`spate-core`)

  When `AdminServer::run` returns, it closes every connection it accepted, including a kept-alive connection and one whose request is still in progress. In previous versions each connection ran on a detached task that kept serving after `run` returned, until the client closed it or the tokio runtime shut down. A client that holds an admin connection open sees it close when the pipeline stops serving the admin endpoints. A connection whose request panics is logged at `ERROR` with the message `admin connection panicked`.
  ([#1556])
- **Avro decoding hashes schema ids and names with a seeded quality hasher** (`spate-avro`)

  The schema cache, the deserializer's held readers, the registry fetcher and the named-type index hash their keys with the quality variant of a seeded hasher. In previous versions they used std's SipHash. On the decode benchmarks a schema with recursive named references costs about 20–24% fewer instructions, and a payload whose schema id is cached as failed, such as an id the registry does not know, costs about 20% fewer. Resolving against a reader schema costs up to 2% fewer.
  ([#1569])
- **Breaking:** **A registry password without a username fails at load** (`spate-avro`)

  The Avro deserializer rejects a `registry` section that sets `password` without `username` when the configuration loads, and the error names both fields. In previous versions the section loaded and the password was never sent. A registry that requires authentication then rejected the requests, and the pipeline stopped the first time it needed a schema from the registry. A registry that needs no authentication accepted the requests, so such a pipeline ran and now fails to start. Set `registry.username`, or remove `registry.password` if the registry needs no authentication. A username without a password is still accepted.
  ([#1153])
- **Schema registry task panics are logged** (`spate-avro`)

  When the Avro deserializer's schema registry fetcher or its startup pre-warm panics, the panic is logged at `ERROR` with the message `background task panicked` and the task name `avro-registry-fetcher` or `avro-registry-prewarm`. In previous versions such a panic was only printed to standard error by the default panic hook, so it did not appear in the pipeline's `tracing` output. A panic while fetching one schema is logged as `registry fetch task panicked` with the panic's text. The tasks run and end as before.
  ([#1557])
- **Breaking:** **A captured write reads `Pending` until it resolves** (`spate-test`)

  `SinkScript::writes()` lists each write when it starts, with `CapturedWrite.result` set to the new `ScriptedResult::Pending` until the write returns. A write still in its `.after()` delay, a held write, and one whose future was dropped before it resolved read `Pending`. In previous versions a write scripted with `.after()` read its scripted result from the moment it started. A test that counts `result == ScriptedResult::Ok` as rows written no longer counts a write that has not finished. A test that reads a delayed write's scripted result from `writes()` before the write returns reads `Pending` instead. Read the result after the write returns.
  ([#1422])
- **Breaking:** **The ClickHouse sink compresses insert bodies on pipeline threads** (`spate-clickhouse`)

  With `compression: lz4` or `zstd`, the sink compresses each chunk on the pipeline thread when the chunk seals. It reuses one zstd context per thread. Previously the I/O runtime compressed every frame inside the send, and a retry compressed it again. A retry now resends the stored bytes. `compression: off` sends the same request as before. `settings: { decompress: … }` is now rejected, because the sink sets it. Under `lz4` or `zstd`, server error 271 means the server could not decode a block, and it now stops the sink instead of being retried. A stored block that passes its checksum and fails to decode, read by a materialized view during the insert, also answers 271 and stops the sink under `lz4` or `zstd`; this is rare. Under `compression: off`, 271 is retried as before. On a host where the pipeline threads are already the limit, compression now uses their CPU.

  A manually assembled pipeline must attach the sink's codec. Take `parts.frame_codec` from `into_parts()` and pass it to `ShardQueues::with_frame_codec`, or call `ClickHouseSink::frame_codec()` before `into_parts`. A caller that uses `ClickHouseWriter::write_batch` directly must code its frames with that codec. Otherwise the sink records a fatal error and sends no request.
  ([#1142])
- **LowCardinality columns hash their values with a seeded quality hasher** (`spate-clickhouse`)

  The native encoder's per-block LowCardinality dictionary hashes each value with the quality variant of its seeded hasher, which spreads every input bit into the bits the table indexes on. On the encode benchmarks this costs about 1% more instructions on x86_64 and 2% on aarch64 for a schema built around LowCardinality columns, and under 0.2% on the other encode cases. The encoded bytes are unchanged.
  ([#1567])
- **ClickHouse query responses arrive uncompressed** (`spate-clickhouse`)

  The ClickHouse sink asks for its query responses uncompressed. These are the schema check, the `Distributed` guard and the breaker's `SELECT 1` probe. Previously the sink asked for them in the codec `compression` names, and the server compressed them when its `enable_http_compression` setting was on. Insert bodies are unchanged: `compression` still applies to them. The responses are a few rows, so throughput does not change.
  ([#1451])
- **A `CommitReady` partition is committed until its lanes leave** (`spate-core`)

  A partition named in `SourceEvent::CommitReady` is committed on a 1 ms cadence for one `checkpoint.interval`. After that, it is committed on each control-plane poll that finds its acknowledged position advanced, until its lanes are retired or revoked or a new assignment begins. The periodic commit still covers the partition and retries a commit that failed. An acknowledgment of its final records that resolves after the first interval is committed within one event poll timeout. In previous versions the partition returned to the periodic commit after one `checkpoint.interval`, so such an acknowledgment waited up to one more interval. The positions committed are unchanged, and a source that never emits the hint keeps the periodic commit.
  ([#1435])
- **Breaking:** **`ExitReport.final_watermarks` lists only the partitions the source still holds** (`spate-core`)

  `ExitReport.final_watermarks` lists the last committed watermark of the partitions the source held at the final commit. A partition whose lanes were retired or revoked during the run is left out. In previous versions the list kept every partition committed during the run, so a Kafka consumer's report named partitions a rebalance had moved to another member. A partition that the next assignment hands back keeps its entry when no lanes were added since its revocation, and is otherwise listed once it commits again. What the source commits is unchanged.

  A source that emits `SourceEvent::LanesAdded` must give each added lane a partition above every partition admitted to the current epoch so far, revoked and retired ones included. `Checkpointer::extend_epoch` rejects a partition at or below the highest one admitted, and the run fails from the `checkpoint` component. In previous versions it rejected only a partition seen earlier in the epoch, and remembered every one for the rest of the epoch. A source that numbers its partitions in ascending order needs no change; a returning partition still needs a new epoch through `SourceEvent::LanesAssigned`.
  ([#1415])
- **Breaking:** **A sink can code each sealed chunk on the pipeline thread** (`spate-core`, `spate-test`)

  A sink can supply a `FrameCodec` through `SinkParts::with_frame_codec`. The pipeline thread runs the codec once on each chunk when the chunk seals. The shard worker sends the coded bytes unchanged, including on retries. The in-flight budget and `batch.max_bytes` still count the bytes before coding, so sizing rules do not change. `EncodedChunk` has a new public field, `raw_len`, the frame's length before coding. Code that builds an `EncodedChunk` with a struct literal must set it.

  A manually assembled pipeline attaches a sink's codec with `ShardQueues::with_frame_codec(..)`, using `parts.frame_codec`, before it hands the queues to chains. `CaptureSink::with_frame_codec` lets tests attach a codec to the capturing sink.
  ([#1137])
- **The derived pipeline thread count keeps fewer cores for the I/O runtime** (`spate-core`)

  When `pipeline.threads` is unset, the pipeline now runs `available_parallelism` minus one core for every two `io_threads` workers (rounded up), minus one core for the controller. Previously it subtracted one core for each I/O worker. With the default `io_threads: 2`, a 4-core host now runs 2 pipeline threads instead of 1, and a 32-core host runs 30 instead of 29. Compression for a sink that supplies a frame codec runs on the pipeline threads, so the I/O workers no longer carry it. Pipelines that set `pipeline.threads` are unaffected. To keep the previous count, set `pipeline.threads` to it.
  ([#1144])
- **Rejecting duplicate JSON keys costs fewer instructions** (`spate-json`)

  With `reject_duplicate_keys: true`, the guard that tracks each object's keys hashes them with a seeded quality hasher. In previous versions it used std's SipHash. On the decode benchmarks a clean document decoded with the guard on costs 8–14% fewer instructions, of which the guard's own share falls by about 19–40%. Rejecting a duplicate at the end of a wide object costs about 36–40% fewer. The error a duplicate raises is unchanged.
  ([#1566])
- **Breaking:** **`MetricsHandle::spawn_upkeep` returns a `TaskHandle`** (`spate-core`)

  `MetricsHandle::spawn_upkeep` returns a `spate_core::task::TaskHandle<()>`, and dropping that handle stops the upkeep task. In previous versions it returned a `tokio::task::JoinHandle<()>`, and the task kept running after the handle was dropped. Code that discards the returned handle stops the upkeep at once. Keep the handle for as long as histograms and process metrics should stay current. The pipeline runtime holds its own upkeep handle until the run ends.
  ([#1556])
- **`spate_queue_depth` falls as the sink drains its queue** (`spate-core`)

  The shard worker samples `spate_queue_depth` after each read from its queue, as well as the senders after each send. Previously only the senders sampled it, so once sends stopped it held the depth read at the last send even after the worker had emptied the queue. That reading was the queue's capacity when the last send found the queue full, and could be as low as 1 when the worker had kept up with the senders. A dashboard or alert that reads a depth stuck at capacity as a sign of backpressure sees it drop once the worker next reads from the queue. A send that lands as the worker empties the queue can leave its own reading in place until the next send. The reading still holds at capacity while the sink cannot take another batch, and a queue closed at shutdown keeps its last reading.
  ([#1306])
- **The S3 source reads a lane's next window while it hands on the current one** (`spate-s3`)

  When a lane starts handing on a GET window, the source starts the GET for the next window. At the last window of an object in a unit, it reads the first window of the next object instead. In previous versions the next GET started only once the current window's last chunks fit the lane's hand-off of four chunks, so a lane with the default `chunk_bytes` of 512 KiB could wait on its next GET. The read-ahead no longer depends on `chunk_bytes`, and a lane still has at most one GET in flight. When each window spans at least four chunks, as at the defaults, a lane can hold three windows, about `3 × units_held × prefetch_bytes` in total, or 48 MiB per pipeline thread at the defaults, so a host with 30 pipeline threads can hold about 1.4 GiB. In previous versions a run read 8 lanes of two windows each by default, about 128 MiB whatever its pipeline thread count. Shorter windows leave more of them queued. Lower `prefetch_bytes` or `units_held` to bound the read-ahead.
  ([#1505])
- **Breaking:** **An unrecognized `store` key fails at load** (`spate-s3`)

  For an S3 URL (`s3://`, `s3a://`, or an `https://` URL on an `amazonaws.com` or `r2.cloudflarestorage.com` host), a key under `store` that `object_store` does not recognize as an S3 option fails pipeline load, and the error names the key. In previous versions, the source skipped the key without a message. A misspelled `endpoint` therefore built a client for the default AWS endpoint and sent it requests signed with the configured credentials. Each request carried the access key ID and any session token. A configuration that carries such a key loads on v0.3.0 and fails on this version: correct the key's spelling or remove it. Keys under a `file://` URL are not checked.
  ([#1237])
- **Breaking:** **A sink writer receives its `Meter` through a `SinkMetricsCtx`** (`spate-core`)

  `ShardWriter::attach_metrics` takes a `SinkMetricsCtx`, whose `meter` is the `Meter` for the writer's own `spate_<component_type>_sink_*` families. The builder calls it once before the writer is shared, as before. In previous versions it received the `Option<Meter>` directly.

  An override becomes `fn attach_metrics(&mut self, cx: SinkMetricsCtx)` and reads `cx.meter`. A direct call wraps its argument in `SinkMetricsCtx::new`. A writer that takes the default needs no change.
  ([#1614])
- **Breaking:** **The split branch's bundle and handle are renamed** (`spate-core`)

  The bundle that `ChainCtx::sink` returns for one split branch is `spate::ops::SplitTarget`, and the typed handle that `SplitBuilder::add` returns is `spate::ops::SplitBranch<F>`. In previous versions they were `spate::ops::SinkCtx` and `spate::ops::Sink<F>`, and the old names are removed. `ChainCtx::sink`, `SplitBuilder::add`, `SplitEmitter::emit`, `SplitTarget::new` and `SplitTarget::with_chunk` keep their names and behavior. A pipeline that passes `ctx.sink(..)` into `add` and emits the returned handle compiles unchanged.

  To upgrade, change the names where code writes them: a split assembled by hand with `SinkCtx::new`, and a handle stored in a typed field or signature. The same paths apply without the facade, under `spate_core::ops`.
  ([#1615])
- **Dependency requirements** (`spate-avro`, `spate-clickhouse`, `spate-coordination`, `spate-core`, `spate-kafka`, `spate-s3`, `spate-sqs`, `spate-test`)

  The published manifests of these crates carry new requirements for the
  dependencies listed below. Cargo resolves your lockfile against these
  requirements, so a raised requirement can raise the version your project builds
  with. Each line shows the requirement in this release first, then the
  requirement in the previous release. A crate can enable more features than a
  line shows.

  - `async-nats` (`spate-coordination`): no longer a dependency. Previously `0.50`.
  - `aws-config` (`spate-sqs`): `1.13` without default features, with features `credentials-process`, `default-https-client`, `rt-tokio`, `sso`. New in this release.
  - `aws-credential-types` (`spate-sqs`): `1.3.1`. New in this release.
  - `aws-sdk-sqs` (`spate-sqs`): `1.114` without default features, with features `default-https-client`, `rt-tokio`. New in this release.
  - `aws-smithy-http-client` (`spate-sqs`): `1.5.1` without default features, with features `rustls-aws-lc`. New in this release.
  - `base64` (`spate-s3`): `0.23.1`. Previously `0.22.1`.
  - `cityhash-rs` (`spate-clickhouse`): `1.0.1`. New in this release.
  - `clickhouse` (`spate-clickhouse`): `0.15.3` without default features. Previously `0.15`.
  - `lz4_flex` (`spate-clickhouse`): `0.14.0` without default features, with features `std`. New in this release.
  - `object_store` (`spate-s3`): `0.14.1`. Previously `0.14`.
  - `quick-xml` (`spate-s3`): `0.41.0` with features `overlapped-lists`, `serialize`. New in this release.
  - `rdkafka` (`spate-kafka`): `0.39` with features `zstd`. Previously `0.39`.
  - `tracing-subscriber` (`spate-core`, `spate-test`): `0.3.19` without default features. Previously `0.3.8` without default features.
  - `twox-hash` (`spate-clickhouse`): `2.1.4` without default features, with features `xxhash64`. Previously `2.1` without default features, with features `xxhash64`.
  - `webpki-root-certs` (`spate-sqs`): `1.0.10`. New in this release.
  - `webpki-roots` (`spate-avro`, `spate-clickhouse`): `1.0.10`. Previously `1.0.8`.
  - `zstd` (`spate-s3`): `0.14.3` without default features. Previously `0.13`.
  - `zstd-sys` (`spate-kafka`): `2.1.2` without default features. New in this release.

### Removed

- **Breaking:** **`spate-s3` reads only through a feed** (`spate-s3`)

  The S3 source reads work units and storage notifications from the feed that the pipeline's `feed:` section names. A pipeline with an S3 source and no `feed:` section fails to start, and the error names the section to add. `feed: { memory: {} }` runs the source in one process, which lists its own prefix. That feed keeps nothing across a restart, so a restart lists and reads the whole prefix again.

  `S3Source::with_coordinator` and the `refresh_listing` source key are removed. A source file that sets `refresh_listing`, to `false` as well, fails to load: remove the key. `split_target_bytes` remains: objects at or below it are packed into units of at most 16 objects, larger ones that qualify for byte ranges are cut into ranges of at most it, and any other is one unit. A re-listing of an open prefix has no replacement: a continuous job reads storage notifications, and a bounded job lists once.

  `split_id_for` and `split_id_for_range` now return `Result<String, SplitError>`, and `SplitDescriptor::encode` and `SplitDescriptor::decode` return `SplitError` in place of `CoordinationError`. `SplitError` carries the reason in its `reason` field. The ids they mint are unchanged.

  The `spate_s3_source_objects_listed_total` counter is removed, since nothing increments it. Remove it from dashboards and alerts.
  ([#1396])
- **Breaking:** **`spate-coordination` and the coordination traits are removed** (`spate`, `spate-core`, `spate-coordination`, `spate-test`)

  The `spate-coordination` crate is removed with its memory and NATS stores. A work feed replaces it: the S3 source reads its input only through a feed, which a `feed:` section names. The `spate` features `coordination` and `coordination-nats` and the `spate::coordination` path are removed, so a `Cargo.toml` that names either feature no longer resolves.

  `spate_core::coordination` is removed with every item in it, among them `SplitPlanner`, `SplitCoordinator`, `SplitSource`, `CoordinationDriver`, `SplitId`, `SplitSpec`, `SplitPlan`, `LeaseEpoch` and `CoordinationError`. `spate-test` no longer exports `scripted_coordinator`, `ScriptedCoordinator` or `CoordinatorScript`. `Source::configure_coordination` and `Source::commit_final` are removed, so a source that overrides either stops compiling; the final commit of a stop is a call to `Source::commit`. `PipelineConfig::coordination` and `CoordinationSection` are removed, along with `CoordinationMetrics`, `AcquireReason`, `ReplanOutcome`, `RevocationOutcome`, `SplitLossReason` and `StoreOp`.

  A pipeline file that keeps a `coordination:` section, in any spelling, fails to load. The section and the two `Source` methods first shipped in v0.3.0. The 23 `spate_coordination_*` metric families are removed, so update any dashboard or alert that reads them; the `coordination` prefix stays reserved for custom metric namespaces.

  A coordinated job started on v0.3.0 cannot resume on this release. It has to finish on v0.3.0, or run again through a feed, which lists the prefix again, so a sink without idempotence sees those records twice.
  ([#1410])

### Fixed

- **Breaking:** **A current-thread I/O runtime fails startup** (`spate-core`)

  `PipelineRuntime::run` returns `StartError::Config` when the runtime passed to `PipelineRuntime::with_io_runtime` is a current-thread runtime. In previous versions, `run` accepted it. Tasks on that runtime, such as sink workers, the admin server and the upkeep task, ran only during brief startup and drain steps, and not while records flowed. Build the I/O runtime with `tokio::runtime::Builder::new_multi_thread`. Pipelines built with `Pipeline::from_config` are not affected.
  ([#1158])
- **Breaking:** **The Kafka sink no longer creates a missing topic, and the Kafka source and sink refuse more `rdkafka:` keys** (`spate-kafka`)

  The sink's producer and readiness probe set `allow.auto.create.topics=false`. In previous versions they kept librdkafka's producer default, so a sink pointed at a missing topic created it with the broker's defaults wherever the broker allows auto-creation, as Apache Kafka does by default, and the readiness probe's metadata read was enough to do it. The probe reports the missing topic as fatal, and a write to it fails. `rdkafka:` refuses `allow.auto.create.topics` on the sink and the source, and the source refuses `topic.auto.commit.enable`, `topic.enable.auto.commit` and `topic.auto.commit.interval.ms`, which the consumer never read. Every Kafka client sends a `client.id` of `spate-<section>-<role>`, such as `spate-sink-producer`, unless `rdkafka:` sets one. In previous versions each sent librdkafka's default, `rdkafka`, so a broker quota set on `rdkafka` stops matching. A configuration that carries one of the refused keys could load on v0.3.0 and fails at load on this version: remove the key.
  ([#1517])
- **A connection dropped during the SASL handshake in the Kafka sink** (`spate-kafka`)

  The Kafka sink no longer takes a connection that drops during the SASL mechanism handshake for a rejected credential. A write whose deliveries time out after such a drop is retryable, and a failed readiness probe no longer names the drop as a rejection by a broker. In previous versions, librdkafka's authentication error for the drop was recorded as a rejection, so a write whose deliveries timed out in the following window was fatal. This could happen when a broker, or a proxy in front of it, restarted while the producer was logging in. A broker that refuses the login, or answers the handshake with a mechanism it does not support, is still a rejection.
  ([#1217])
- **Breaking:** **The Kafka sink refuses an owned property written with a `topic.` prefix** (`spate-kafka`)

  An `rdkafka:` key that librdkafka reads as an owned property, such as `topic.acks`, `topic.request.required.acks` or `topic.message.timeout.ms`, fails pipeline load with the same reason as the unprefixed key, and the error names the key as written. A `topic.compression.codec` or `topic.compression.type` key beside the typed `compression` field fails as a conflict. In previous versions, the sink accepted these keys. A `topic.message.timeout.ms` or `topic.delivery.timeout.ms` value could replace the typed `delivery_timeout`, depending on the order the client applied the keys. A `topic.compression.codec` or `topic.compression.type` value other than `inherit` always replaced the typed `compression`. A `topic.acks` or `topic.request.required.acks` value other than `all` made pipeline load fail on some runs, when librdkafka refused to create the producer. A configuration that carries such a key could load on v0.3.0 and fails at load on this version: remove the key, or use the typed field that owns it.
  ([#1242])
- **Breaking:** **The Kafka source stops on a corrupt message** (`spate-kafka`)

  A message librdkafka reports as corrupt (`BadMessage`, as `check.crcs: "true"` detects) fails the pipeline with a fatal error. Records read before it that the sink has not yet written are not acknowledged. In previous versions the source retried the error, and could commit past the corrupt message. For message format v0 or v1, librdkafka skipped the offset when the same fetch held later messages, so the record never reached the sink and the group's committed offset passed it. For a record batch in format v2, the source either retried forever behind a healthy probe or, under `auto.offset.reset: latest`, committed past the corrupt batch and the valid records after it.

  After a restart, a partition with a committed offset is read from it, and the pipeline stops again at the corrupt message, because librdkafka checks the same data again. A partition with no committed offset starts where `auto.offset.reset` says. Under `earliest` the pipeline stops again at the same message. Under `latest`, the default, it starts at the end of the partition and never reads the corrupt message or the unwritten records before it. To resume, move the group's committed offset past the corrupt message, which skips that record. librdkafka checks CRCs only when `check.crcs` is `true`, which is not its default.

  A fatal error librdkafka reports for a partition after records in the same poll also fails the pipeline, such as `TopicAuthorizationFailed` after the consumer loses Read on the topic. In previous versions the source dropped a `TopicAuthorizationFailed` met this way, and the partition could stop reading with no error reported.
  ([#1265])
- **Breaking:** **The Kafka source reads `topic.auto.offset.reset` as its reset policy** (`spate-kafka`)

  A partition with no committed offset starts where `topic.auto.offset.reset` says, as it does under `auto.offset.reset`. In previous versions the source read only `auto.offset.reset` and started such a partition at its end, while librdkafka applied the prefixed value. A new consumer group configured with `topic.auto.offset.reset: earliest` skipped every record already in the topic. A configuration that sets both `auto.offset.reset` and `topic.auto.offset.reset` fails at load. It could load on v0.3.0: remove one of the two keys.
  ([#1274])
- **Kafka reads and writes zstd batches** (`spate-kafka`)

  The Kafka source and the Kafka feed read zstd-compressed batches, and the Kafka sink accepts `compression: zstd`. In previous versions librdkafka was built without zstd. The source retried a zstd batch until the topic's retention deleted it: it logged a warning, read nothing further from the partition, and the health probes stayed healthy. While the batch was still in the partition, no record was lost where the group had committed an offset for the partition. The committed offset did not move past the batch, and an upgraded pipeline on the same group resumes from it. A partition the group had never committed starts under `auto.offset.reset`. With the default, `latest`, an upgraded pipeline skips the zstd batch and every record written before it starts reading the partition. With `earliest`, it reads the partition from the start. Once retention deleted the batch, the source moved on by itself under `latest` or `earliest`. With `latest` it skipped every record still in the partition. With `earliest` it lost only the records retention deleted. With `error` it logged a warning and read nothing further from the partition. The sink failed to create its producer for `compression: zstd`. A batch in a codec librdkafka cannot read fails the pipeline with a fatal error, before any record after it is delivered, and so does a batch in a message format it does not know, read from its first record. librdkafka's error text for it is part of the error.
  ([#1256])
- **Native blocks reach `chunk.target_bytes`** (`spate-clickhouse`)

  A Native block closes at most 15 rows after its encoded size reaches `chunk.target_bytes`. In previous versions, the encoder over-estimated the block it was building, so blocks were sealed smaller than the target. The gap grew with each `LowCardinality` column. A table with four `LowCardinality(String)` columns and an `Array(LowCardinality(String))` column got blocks of about 42 KB at the default 64 KiB target. The same setting now gives fewer, larger blocks, so each insert carries fewer block headers and compressed frames. If you raised `chunk.target_bytes` to make up for small blocks, you can lower it again.
  ([#1161])
- **Each pipeline thread sends a sink shard its chunks in seal order** (`spate-core`)

  Each pipeline thread sends a sink shard's worker its chunks in the order it sealed them. In previous versions, a chunk sealed while an earlier chunk for the same shard waited for queue space could be sent first, when the shard's queue freed a slot before the waiting chunk was retried. Writes for one shard can still complete out of order while several batches are in flight, up to `inflight.max_per_shard`. Chunks from different pipeline threads can reach a shard in any order. No record was lost or duplicated, because each chunk carries its own acknowledgments.
  ([#1145])
- **A panicking sink probe turns readiness off** (`spate-core`)

  When the sink connectivity probe panics, the pipeline marks the sinks not connected, so `/readyz` returns 503 and stays there. The panic is logged at `ERROR` with the task name `sink-probe`. In previous versions the probe stopped running after a panic and `/readyz` kept the answer of the last successful probe, so a pod could stay ready with no check behind it.
  ([#1556])
- **A dropped S3 lane stops reading its objects** (`spate-s3`)

  Dropping an S3 lane ends the task that reads its objects, also while that task waits to retry a failed read. In previous versions the task kept running after its lane was gone, so a read that kept failing went on retrying until it ran out of attempts, after a revocation or after the pipeline stopped. The task holds no acknowledgements, so ending it loses no records and replays none. `spate_s3_source_get_retries_total` counts a retry once its backoff ends, so it counts only the attempts actually made beyond the first. In previous versions it also counted a retry for the final failure of an exhausted attempt budget, and for a task that ended while it waited.
  ([#1558])
- **A pipeline thread no longer polls S3 lanes that have read their input to the end** (`spate-s3`)

  A thread whose S3 lanes have all reached the end of their input waits on its control channel until they are retired. In previous versions it polled those lanes in a loop and ran a full core until the sink acknowledged their last records, which for small objects is up to one `batch.linger`.
  ([#1480])
- **Objects with reserved characters in the key are read** (`spate-s3`)

  The S3 source reads every listed object under the key the listing returned. In previous versions, the source requested a different key for an object whose key contained any non-ASCII character or one of `%` `#` `[` `]` `{` `}` `<` `>` `^` `~` `|` `\` `` ` `` `"` `*` `?`. The store answered that request with "not found". The split was retried, then quarantined at its attempt cap, and a bounded job ended `Stalled` with that object unread. Keys made only of other printable ASCII characters were not affected.
  ([#1115])
- **An S3 source error cuts the store's error body to a bound** (`spate-s3`)

  An error from a failed object read or backfill listing carries at most 512 characters of the store's response body, with `…` where the body was cut. The request and the HTTP status ahead of the body are kept whole, and a TLS rejection behind the text is still named in full. In previous versions, such an error, and the log line that reported it, carried the store's whole response body, of any size. The error's class, and what the source does with the object or the listing, are unchanged.
  ([#1351])
- **A key the S3 client cannot address poisons a split of its own** (`spate-s3`)

  The S3 source lists every object under the prefix even when some keys cannot be read through the S3 client. Such a key has an empty segment (`d//x.ndjson`), a `.` or `..` segment, or an ASCII control character, or starts or ends with `/`. Each object with such a key is planned in a split of its own, which poisons on its first read with the key in its reason, so a bounded job reads every other object and then ends stalled. An object with such a key and no bytes, such as a folder marker `dir/`, is not planned. In previous versions, one key with an empty, `.` or `..` segment or a control character failed the pipeline at its first listing. An object with bytes whose key started or ended with `/` was read under the key without it, pinned to its own listed ETag, so the read failed and poisoned its split and every object packed with it unless an object under that key had the same ETag.
  ([#1169])

### Security

- **Unknown schema ids no longer grow the schema cache without bound** (`spate-avro`)

  The schema cache removes a negative entry once its `negative_cache_ttl` has passed, and holds at most 1,024 negative entries, dropping the oldest for a new one. In previous versions an expired negative entry stayed in the map, so each distinct schema id the registry did not know added an entry for the life of the process. Each new entry also copied the whole map under the lock that schema lookups wait on, so a producer writing records with many distinct unknown ids to a Confluent wire-format topic could slow schema resolution for the pipeline. A dropped entry costs at most one more registry fetch for that id. The `registry reports schema id unknown` warning is rate-limited, so records naming many unknown ids no longer log one line each. Records whose schema is already cached were not affected.
  ([#1626])
- **A small compressed object no longer drives memory without bound** (`spate-s3`)

  The S3 source decodes a gzip or zstd chunk in steps of about 256 KiB of output and moves each step's records into the batch before decoding the next. In previous versions one chunk, up to `source.s3.chunk_bytes` of compressed input, was decoded in full and every record it produced was queued at once. An object of a few kilobytes that expands to many short records could hold gigabytes of memory and stop the pipeline process. Anyone able to write an object under the source's prefix could trigger this, and the object was read again each time its unit was retried. The zstd decoder accepts a window of at most 128 MiB per lane, which is the zstd library's own default; a frame that declares a larger window fails its unit as undecodable. Uncompressed objects were not affected.
  ([#1625])
- **The Mozilla root bundle no longer trusts emSign ECC Root CA - G3** (`spate-avro`, `spate-clickhouse`)

  The fallback root bundle these crates use requires `webpki-roots` 1.0.10, which removes the `emSign ECC Root CA - G3` root (RUSTSEC-2026-0381). The private keys of several intermediates under that root are public, so anyone can issue a certificate through them for any host name. In previous versions the crates accepted `webpki-roots` 1.0.8 and 1.0.9, which include the root. The bundle is used only when the system trust store yields no certificates, such as in a container image without CA certificates. It applies to the Avro schema registry client and the ClickHouse sink over `https`. A deployment in that situation could accept a forged certificate for those servers. Run `cargo update -p webpki-roots` if your lockfile resolves an older 1.x release. A trust store read from the system is not affected by this change; keep the operating system's CA certificates up to date.
  ([#1319])
- **zstd objects decode with a patched decoder** (`spate-s3`, `spate-clickhouse`)

  The S3 source decodes `.zst` objects with `zstd` 0.14.3 and `zstd-safe` 8.2.0. In previous versions it used `zstd` 0.13.3 and `zstd-safe` 7.2.4, whose streaming decoder could carry up to 32 KiB of uninitialized heap memory into its output when decoding failed inside a legacy (zstd v0.4 to v0.7) frame (RUSTSEC-2026-0403). Whoever can write an object under the source's prefix can supply such a frame. An object holding one fails its unit as undecodable either way. The ClickHouse sink's compressor moves to the same release, and the sink no longer depends on `zstd` 0.13.3. The compressor is not affected by the advisory.
  ([#1451])

### Contributors

- Marcus Kainth
- Aaron
- Danny Ward

[#1115]: https://github.com/spate-etl/spate/pull/1115
[#1123]: https://github.com/spate-etl/spate/pull/1123
[#1124]: https://github.com/spate-etl/spate/pull/1124
[#1137]: https://github.com/spate-etl/spate/pull/1137
[#1142]: https://github.com/spate-etl/spate/pull/1142
[#1144]: https://github.com/spate-etl/spate/pull/1144
[#1145]: https://github.com/spate-etl/spate/pull/1145
[#1148]: https://github.com/spate-etl/spate/pull/1148
[#1153]: https://github.com/spate-etl/spate/pull/1153
[#1158]: https://github.com/spate-etl/spate/pull/1158
[#1161]: https://github.com/spate-etl/spate/pull/1161
[#1169]: https://github.com/spate-etl/spate/pull/1169
[#1172]: https://github.com/spate-etl/spate/pull/1172
[#1173]: https://github.com/spate-etl/spate/pull/1173
[#1211]: https://github.com/spate-etl/spate/pull/1211
[#1217]: https://github.com/spate-etl/spate/pull/1217
[#1237]: https://github.com/spate-etl/spate/pull/1237
[#1242]: https://github.com/spate-etl/spate/pull/1242
[#1256]: https://github.com/spate-etl/spate/pull/1256
[#1265]: https://github.com/spate-etl/spate/pull/1265
[#1274]: https://github.com/spate-etl/spate/pull/1274
[#1284]: https://github.com/spate-etl/spate/pull/1284
[#1302]: https://github.com/spate-etl/spate/pull/1302
[#1306]: https://github.com/spate-etl/spate/pull/1306
[#1319]: https://github.com/spate-etl/spate/pull/1319
[#1326]: https://github.com/spate-etl/spate/pull/1326
[#1330]: https://github.com/spate-etl/spate/pull/1330
[#1350]: https://github.com/spate-etl/spate/pull/1350
[#1351]: https://github.com/spate-etl/spate/pull/1351
[#1396]: https://github.com/spate-etl/spate/pull/1396
[#1410]: https://github.com/spate-etl/spate/pull/1410
[#1415]: https://github.com/spate-etl/spate/pull/1415
[#1422]: https://github.com/spate-etl/spate/pull/1422
[#1435]: https://github.com/spate-etl/spate/pull/1435
[#1451]: https://github.com/spate-etl/spate/pull/1451
[#1476]: https://github.com/spate-etl/spate/pull/1476
[#1479]: https://github.com/spate-etl/spate/pull/1479
[#1480]: https://github.com/spate-etl/spate/pull/1480
[#1484]: https://github.com/spate-etl/spate/pull/1484
[#1505]: https://github.com/spate-etl/spate/pull/1505
[#1508]: https://github.com/spate-etl/spate/pull/1508
[#1509]: https://github.com/spate-etl/spate/pull/1509
[#1514]: https://github.com/spate-etl/spate/pull/1514
[#1515]: https://github.com/spate-etl/spate/pull/1515
[#1516]: https://github.com/spate-etl/spate/pull/1516
[#1517]: https://github.com/spate-etl/spate/pull/1517
[#1519]: https://github.com/spate-etl/spate/pull/1519
[#1556]: https://github.com/spate-etl/spate/pull/1556
[#1557]: https://github.com/spate-etl/spate/pull/1557
[#1558]: https://github.com/spate-etl/spate/pull/1558
[#1565]: https://github.com/spate-etl/spate/pull/1565
[#1566]: https://github.com/spate-etl/spate/pull/1566
[#1567]: https://github.com/spate-etl/spate/pull/1567
[#1569]: https://github.com/spate-etl/spate/pull/1569
[#1594]: https://github.com/spate-etl/spate/pull/1594
[#1614]: https://github.com/spate-etl/spate/pull/1614
[#1615]: https://github.com/spate-etl/spate/pull/1615
[#1625]: https://github.com/spate-etl/spate/pull/1625
[#1626]: https://github.com/spate-etl/spate/pull/1626

## [0.3.0] — 2026-10-11

### Added

- **Admin server address** (`spate-core`)

  The pipeline now logs the admin server's bound address at `INFO` with the
  message `admin server listening`. Previously, startup did not report this
  address, so configuring `admin.listen` with port `0` left the automatically
  assigned port out of the logs. You can use the logged address to reach
  `/metrics`, `/healthz`, and `/readyz`.
  ([#338])
- **Breaking:** **The schema registry trusts a private CA with `registry.tls.root_ca`** (`spate-avro`)

  The Avro deserializer's `registry.tls.root_ca` setting names a PEM bundle of
  root CAs. The registry client trusts them in addition to the system trust
  store. In previous versions a registry whose certificate a private CA signed was
  trusted only through the host's store, or through `SSL_CERT_FILE` or
  `SSL_CERT_DIR`, which on Linux and other Unix systems replace that store.

  The setting requires an `https://` registry URL. A file that cannot be read,
  holds no certificate or holds a malformed one fails the deserializer at
  startup.

  `RegistrySection` is `#[non_exhaustive]` and gains a `tls` field of the new
  type `TlsSection`. Code that builds a `RegistrySection { .. }` literal no longer
  compiles. Build it with `RegistrySection::new(url)` and set `username`,
  `password` and `tls` as fields.
  ([#757])
- **ClickHouse row derive** (`spate-clickhouse-derive`)

  `#[derive(ClickHouseRow)]` now implements `spate_clickhouse::ClickHouseRow` for
  a row struct and generates its insert column list in field declaration order.
  It supports `#[serde(rename = "...")]` for names such as `outer.inner` in a
  flattened `Nested` table. Duplicate or malformed column names are compile
  errors. The derive also rejects `#[serde(flatten)]`, container-level
  `#[serde(rename_all = "...")]`, and `#[serde(skip_serializing_if = "...")]`.
  ([#406])
- **A solo run takes its coordinator tuning from the file** (`spate-coordination`, `spate-s3`)

  `coordination: { store: { memory: {} } }` selects the in-process coordination
  store, and the section's tuning then applies to a solo run. Set `max_in_flight`
  there to raise the S3 source's read parallelism, which is one lane per
  in-flight split and defaults to 8. In previous versions a solo S3 run always
  used the default tuning, and only a coordinator built in code and passed to
  `S3Source::with_coordinator` could change it. The in-process store is never
  shared between processes: progress is lost when the process exits, and each
  instance configured with it reads the whole input.
  ([#868])
- **A `coordination:` section configures the coordination store** (`spate-core`, `spate-coordination`, `spate-s3`)

  The pipeline file takes an optional top-level `coordination:` section. It names
  the store under `store:` (`nats`, with the fields of `NatsConfig`) and sets the
  coordinator's tuning, such as `instance_id` and `lease_duration`. The S3 source
  builds its coordinator from the section when the pipeline starts, so a
  deployment changes its NATS servers, credentials or identity without a rebuild.
  In previous versions these settings were Rust code passed to
  `S3Source::with_coordinator`, which still works for a coordinator built in
  code. Setting both the section and `with_coordinator` fails startup, and so
  does a `coordination:` section on a source that does not coordinate. NATS
  `credentials` also deserialize from a single-key map naming the mechanism
  (`user_password`, `token` or `creds_file`); the tagged form (`!token …`) still
  parses. Custom sources accept the section by overriding the new
  `Source::configure_coordination` method.
  ([#782])
- **Split lease headroom histogram** (`spate-coordination`, `spate-core`)

  A coordinated worker now records `spate_coordination_split_lease_headroom_seconds`
  each time a split-lease renewal is confirmed. The value is the time left before
  the worker would self-fence the split, on the worker's clock, and 0 when none
  was left. Alert on its low buckets to see a lease running short before
  `split_losses_total{reason="starved"}` counts. `CoordinationMetrics::split_lease_headroom`
  records it.
  ([#982])
- **Coordination stores can declare a polled watch** (`spate-coordination`)

  `CoordinationStore::watch_mode` returns `WatchMode::Push` by default. A store
  whose watch lists its prefix at an interval returns `WatchMode::Polled`, and
  the coordinator then watches only the assignment records, the plan record and a
  verdict marker in the durable keyspace. It reads what that watch does not
  carry: a worker reads the records of a split it was assigned but never saw, and
  every interval the leader re-reads each assigned runnable split that shows no
  lease and reads any spec it lacks. Only the leader reconciles, over the split
  records. A new leader lists every split and spec record before it plans or
  publishes. The first worker to report the job terminal writes a durable
  `verdict` key, which tells the others to list the split records and report too.
  A polled interval of zero, or not below `lease_duration`, is rejected at startup.
  ([#812])
- **Find an error in a source chain** (`spate-core`)

  `spate::error::find_source::<T>` returns the first `T` in an error's source
  chain, the error itself included. At each `std::io::Error` it also follows the
  error the `io::Error` wraps, which `io::Error::source` skips. A custom
  connector can use it to find the TLS library's error behind its client's
  wrappers and classify a rejected handshake as `Fatal`.
  ([#720])
- **Decoder access for fuzz testing** (`spate-s3`, `spate-coordination`)

  The optional `testing` feature now exposes a `fuzz_seams` module for testing
  private decoders. These functions cover the composite offset codec, object
  framing with gzip and zstd decompression, and coordination record and key
  parsing. The `fuzz/` harness uses them to test malformed input. The feature is
  disabled by default, is not enabled by the `spate` facade, and has no semantic
  versioning compatibility guarantee.
  ([#322])
- **Kafka partition fetch state** (`spate-kafka`)

  With `metrics.per_partition_detail: true`, the Kafka source now publishes
  `spate_kafka_source_partition_not_fetching`. It reads `1` when an assigned
  partition's librdkafka fetch state is not `active` and `0` when it is active.
  Previously, the available metrics could not distinguish a partition stopped
  locally from one waiting for a leader or offset lookup. If a partition remains
  inactive across statistics windows, the source also logs its fetch state and
  offsets, even when partition metrics are disabled. Use the gauge to identify
  partitions that are not fetching and the log to investigate the reason.
  ([#343])
- **Waiting on captured logs** (`spate-test`)

  `LogCapture` now provides `wait_for` and `wait_for_line`. `wait_for` polls a
  check until it returns a value, on the same cadence as `wait_until`.
  `wait_for_line` returns the first captured line containing a given text. On
  timeout, both panic with every line captured so far, so a failing test shows
  what the component logged.
  ([#792])
- **Breaking:** **The S3 source reads a split that covers a byte range of one object** (`spate-s3`, `spate-core`, `spate-json`)

  A split descriptor can name a byte range of one object. Build it with
  `SplitDescriptor::with_range` and a `SplitRange`, and mint its id with
  `split_id_for_range`. The S3 source reads such a split and emits the records
  that start inside the range. It skips the bytes before the first of those
  records, and reads past the range's end to finish the last one. Ranges that
  cover an object deliver each of its records once.

  A ranged split needs an uncompressed object with an ETag, and a framer that
  names the byte a record can start after. `RecordFramer` has a new method,
  `resync_delimiter`, which returns `None` unless a framer overrides it.
  `NdjsonFramer` returns `\n`. The pipeline stops on a ranged split whose
  delimiter differs from the framer's, or whose object the source's
  `compression` setting decodes.

  The split descriptor format is now version 2, and the version is part of the
  job fingerprint. A coordinated S3 job that started on a previous version
  cannot resume on this one: the worker stops at startup with
  `job fingerprint mismatch: this worker is configured as ... but the store
  prefix belongs to ...`. Finish the job on the previous version, or give it a
  new store prefix. For the NATS store that is a new `job` value, in the
  `coordination:` section or on `NatsConfig` in code.
  A custom store needs a new prefix of its own. A new prefix starts from
  nothing and delivers every record again. A solo job, with neither a
  `coordination:` section nor `with_coordinator`, keeps no progress across
  restarts and is not affected.
  ([#858])
- **Fixtures for stage and config tests** (`spate-test`)

  `spate-test` now provides `record`, `raw_payload` and `test_ack` to build the
  input of a deserializer or encoder under test. The records and payloads carry
  zeroed metadata, and a record's acknowledgment handle discards its resolution.
  `component_config` builds a `ComponentConfig` from a YAML body, and
  `unique_name` returns a pipeline or component name no other call in the process
  returns, so tests sharing one binary do not claim the same gauge series.
  `spate-test` now depends on `serde_yaml` (the `yaml_serde` package), which
  `spate-core` already builds.
  ([#786])
- **Log capture for tests** (`spate-test`)

  `spate-test` now provides `capture_logs` and `show_logs` for asserting on what
  a component logged, plus the `LogCapture` writer behind them for a test that
  installs a subscriber of its own. `capture_logs` runs a closure under a
  `tracing` subscriber and returns the lines it formatted. `show_logs` writes
  those lines to the test harness, which prints them when the test fails. Both
  take the maximum level as a parameter and install the subscriber on the calling
  thread only, so tests sharing one process do not capture each other's output.
  `spate-test` now carries `tracing` and `tracing-subscriber` as ordinary
  dependencies, so both are built by anything that depends on it; previously they
  were dev-dependencies.
  ([#572])
- **Metric assertions for tests** (`spate-test`)

  `spate-test` now provides `render_metrics`, which runs a closure under a
  recorder local to the calling thread and returns the Prometheus text
  exposition. Histograms render with the same buckets as the installed exporter.
  `metric_value`, `metric_sum` and `metric_series` read series back out of that
  text by sample name and a subset of labels in any order. `metric_value` returns
  `None` when no series matches and panics when more than one does, so a test can
  tell an absent series from one that reads zero.
  ([#791])
- **Classify a rustls rejection with one macro** (`spate-core`)

  `spate::tls_rejection!(rustls, &err)` returns the TLS rejection in an error's
  source chain, if there is one, as an `Option<&rustls::Error>`. A rejection is
  a certificate the client failed to verify, an alert listed in
  `spate::error::TLS_REJECTION_ALERTS`, or a peer that shares no protocol
  version, cipher suite or other handshake parameter with the client. The first
  argument is the path to your own `rustls` crate, such as `async_nats::rustls`,
  so spate-core takes no rustls dependency. A custom connector can use it to
  class a rejected handshake `Fatal`.
  ([#733])

### Changed

- **Avro map allocation** (`spate-avro`)

  `AvroDatumDeserializer` now uses the first block's entry count to reserve space
  when decoding a map into a `HashMap`. Previously, the map started with no
  reserved space and grew as entries arrived. This reduces allocation and
  rehashing while decoding the first block; later blocks may still require the
  table to grow.

  Malformed input can cause a reservation before decoding fails. The size hint
  is limited by the bytes remaining in the payload, and serde also caps the
  number of entries it reserves. For `HashMap<String, i64>`, a sufficiently large
  malformed payload can cause an allocation of about 2 MiB.

  A custom visitor that reads no entries now rejects a malformed first block
  header or a count above the decoding budget. Previously, that visitor could
  accept the datum without checking the header. Array decoding is unchanged.
  ([#540])
- **A schema registry URL that is not `http://` or `https://` fails at load** (`spate-avro`)

  The Avro deserializer fails at startup when `registry.url` does not parse as a
  URL or its scheme is not `http` or `https`, such as `localhost:8081` without a
  scheme. The error does not repeat the URL, which may carry credentials. In
  previous versions the deserializer started, and every schema fetch failed and
  was retried without limit while the batch was held.
  ([#873])
- **Breaking:** **Registry URL credentials** (`spate-avro`)

  Registry URLs with credentials fail at configuration load, including URLs
  used without separate credential fields. Remove credentials from `registry.url`
  and set `registry.username` and `registry.password`. Use decoded credential
  text in these fields if the URL used percent encoding. Previously, URL
  credentials were accepted and could produce duplicate Authorization headers
  when separate credentials were also configured.
  ([#927])
- **Breaking:** **ClickHouse insert columns from the row type**
  (`spate-clickhouse`)

  The ClickHouse sink now takes its insert column list from the row type, and
  `#[derive(ClickHouseRow)]` generates that list in field declaration order.
  Previously, the column list was supplied separately in the sink configuration.
  The derive reports duplicate or malformed names at compile time; those errors
  were previously detected when the sink was built. Use `#[serde(rename)]` for
  column names such as `tags.key` that cannot be Rust field names.

  Remove `columns` from `sink: { clickhouse: ... }` and from calls to
  `ClickHouseSinkConfig::new`. The `from_component_config` and `build` functions
  now return a `ClickHouseSinkBuilder`; await its
  `.with_row::<Owned<YourRow>>()` method to obtain the runnable sink.
  ([#407])
- **Breaking:** **ClickHouse schema checks on every sink** (`spate-clickhouse`)

  The ClickHouse sink now fetches the table schema from every replica when it is
  built, and `format: rowbinary` sends column names and types using
  `RowBinaryWithNamesAndTypes`. Previously, `validate_schema` could disable type
  checks, and RowBinary inserts carried no type information. The server now
  checks the header on every insert, so changing a column's decimal scale or
  `DateTime64` precision while a pipeline is running causes an error instead of
  silently interpreting values with the new scale.

  Remove `validate_schema` from the sink configuration. Await
  `ClickHouseSinkBuilder::with_row` to fetch the schema and obtain the sink;
  this replaces `ClickHouseSink::validate_schema`. Construct the encoder with
  `ClickHouseEncoder::with_schema` and pass `sink.schema()` to it. Call
  `sink.native_schema()` without awaiting it. Remove
  `input_format_with_names_use_header` and `input_format_with_types_use_header`
  from custom `settings`; the sink manages them and rejects overrides.

  Row type checks now also apply to pipelines previously configured with
  `validate_schema: off` or `names`, and `NativeSchema::from_columns` validates
  declared types as well as names. A field with the same byte width as its
  column can therefore fail on the first record if its type is incompatible.
  For example, use an `i64` for a raw `DateTime64` value or a matching wrapper
  such as `DateTime64Millis`; a `u64` is rejected.
  ([#413])
- **Breaking:** **A ClickHouse URL with credentials is rejected at load** (`spate-clickhouse`)

  A replica URL in `shards` or a `distributed_check.endpoint` URL that carries a
  user or password, such as `http://svc:secret@ch-0:8123`, fails at load. In
  previous versions the sink accepted such a URL but never sent those
  credentials. Requests authenticated as the configured `user`, or as the
  server's `default` user when `user` was unset. Move the credentials into `user`
  and `password`.
  ([#772])
- **Breaking:** **Injectable clocks move to `spate_core::clock`** (`spate-core`, `spate-coordination`)

  The clock traits live in one module. `spate::clock::{Clock, SystemClock}` is
  the clock for synchronous code, and `spate::clock::tokio::{Clock, Sleep,
  SystemClock}` is the clock for code on the tokio timer. In previous versions
  these were `spate::backpressure::{Clock, MonotonicClock}` and, with the
  `coordination` feature, `spate::coordination::{Clock, Sleep, SystemClock}`.
  The old paths are removed.

  To upgrade, change the imports. Code that names `MonotonicClock` renames it to
  `SystemClock`, which is also the default clock of `WatermarkController`. The
  traits and their behavior are unchanged. The same paths apply without the
  facade, under `spate_core::clock`.
  ([#696])
- **Coordination log targets** (`spate-coordination`)

  Most log events from the coordination task carry a target below
  `spate_coordination::task` that names their area. For example,
  `assignment published` uses `spate_coordination::task::assignment`, and lease
  and claim events use `spate_coordination::task::claim`. In previous versions
  these events used the target `spate_coordination::task`. `RUST_LOG` directives
  match targets by prefix, so `spate_coordination=debug` and
  `spate_coordination::task=debug` still select every event. A log query or alert
  that matches the exact target `spate_coordination::task` needs to match that
  prefix instead.
  ([#897])
- **A watch delete orders above what its store handle saw** (`spate-coordination`)

  The revision of a `WatchEvent::Delete` that a store handle's watch reports
  follows a narrower rule. It is above every revision the key held before the
  deletion that this handle, or a clone of it, returned from a create, update,
  read or listing, or that a watch of it delivered. It can sit at or below a
  revision another handle wrote that this handle never saw. A store whose
  watch is polled can report such a delete. In previous versions, the
  `CoordinationStore` contract required it to be above every revision the key
  held. The NATS and in-memory stores still meet that stronger rule, and a
  custom store that met it needs no change.
  ([#968])
- **Object keys in the duplicate-key guard** (`spate-json`)

  With `reject_duplicate_keys: true`, decoding now reads each object key straight
  from the payload, and copies only a key written with an escape. Previously,
  every key was copied out of the payload before the check saw it. A document
  whose keys carry no escapes therefore runs the check with no per-key heap
  allocation. Duplicate detection at every depth, the error message and the
  `duplicate_key` metric label are unchanged.
  ([#591])
- **Duplicate-key guard allocation** (`spate-json`)

  With `reject_duplicate_keys: true`, decoding now moves each object key into the
  set that checks for repeats. Previously, the set stored a copy and the original
  was dropped, so every key cost one extra allocation. Documents with many object
  keys therefore decode with fewer heap allocations. Duplicate detection at every
  depth, the error message and the `duplicate_key` metric label are unchanged.
  ([#542])
- **Minimum Rust version** (all crates)

  Building Spate now requires Rust 1.96 or newer. Previously, the minimum
  supported version was Rust 1.94. Update older build and CI toolchains before
  upgrading Spate.
  ([#491])
- **Breaking:** **The NATS store rejects an existing bucket with a different
  replica count** (`spate-coordination`)

  The NATS coordination store fails startup with a fatal error when the job's
  existing state or lease bucket has a replica count other than `replicas`. The
  message names the bucket and both counts. In previous versions the store used
  the existing bucket and ignored `replicas`, so changing `replicas` for a job
  whose buckets existed had no effect. To change the replica count, run
  `nats kv edit <bucket> --replicas <n>` on both buckets and set `replicas` to
  the same value. To keep the current count, set `replicas` to the count the
  error names.
  ([#965])
- **NATS listings read a prefix in one pass** (`spate-coordination`)

  The NATS coordination store lists a prefix with one streamed read of the
  latest message for each key under it. In previous versions, a listing read the
  name of every key in the bucket and then fetched each matching key with its
  own request, one after another. The reconcile pass lists the whole state
  bucket, and the plan recount and the completion check list every split record,
  so on a job with many splits each of them took seconds to minutes. A listing
  returns each key at most once.
  ([#977])
- **Breaking:** **Portable descriptor budget** (`spate-s3`)

  The split planner rejects descriptors above 294,720 raw bytes so the complete
  encoded spec fits the portable 384 KiB stored-value budget, which every
  built-in store accepts. Earlier versions allowed raw descriptors up to 400 KiB,
  and the NATS store refused the largest of them once encoded. Jobs whose listed
  metadata produces larger descriptors must reduce that metadata before
  upgrading.
  ([#896])
- **Replan seeding** (`spate-coordination`)

  A plan run writes only the splits the leader has not already seen in the store,
  and keeps up to 64 of those writes in flight. Previously every run sent two
  create requests for every split the planner returned, one at a time, and the
  store refused all but the new ones. With `refresh_listing: true` on a large
  prefix, a replan now costs store writes in proportion to the new splits. A
  custom `CoordinationStore` receives these creates concurrently on one handle.
  `spate_coordination_splits_planned_total` now also counts the splits a run
  created before its seeding failed; previously those splits were never counted.
  A split record deleted from the store by hand is no longer re-created while the
  leader still holds it in its view. The listing that recounts the plan after
  each run is unchanged.
  ([#650])
- **Breaking:** **The S3 source reads a large object as several byte-range splits** (`spate-s3`)

  The planner cuts an uncompressed object above `split_target_bytes` into byte
  ranges of at most the target, one split each, so several workers read it at
  once. This applies when the object has an ETag, is at most 50,000 GiB, and
  the framer returns a delimiter from `RecordFramer::resync_delimiter`, as
  `NdjsonFramer` does. Previously one lane read every such object from start to
  end. Compressed objects, and objects under a framer that returns `None`, are
  still read whole.

  The packing version changes, so every split id changes, and the framer's
  delimiter joins the job fingerprint. Every worker of a job needs a framer that
  declares the same delimiter. A coordinated job started on a previous version
  cannot resume on this one. The entry "The S3 source reads a split that covers
  a byte range of one object" gives the startup error and how to migrate.

  The records of one object no longer arrive in object order, because its ranges
  are read in parallel. `spate_s3_source_objects_completed_total` and
  `spate_s3_source_objects_remaining` count each byte range as one object, so
  completed objects can exceed `spate_s3_source_objects_listed_total`.
  ([#862])
- **Breaking:** **SimpleAggregateFunction column support** (`spate-clickhouse`)

  With `format: native`, the sink now supports `SimpleAggregateFunction(f, T)`
  columns whenever the Native encoder supports the stored type `T`. Previously,
  these columns were rejected as an unknown type when the encoder was built.
  You can now insert their values using the same row field types as for `T`.

  With `format: rowbinary`, the first-record check now validates the row field
  against `T`; previously, that type check was skipped. Incompatible fields
  therefore fail on the first record. A column storing `Nullable(U)` now accepts
  a compatible `Option` field, which the previous check rejected.
  ([#486])
- **Dependency requirements** (`spate-avro`, `spate-clickhouse`, `spate-clickhouse-derive`, `spate-coordination`, `spate-core`, `spate-json`, `spate-kafka`, `spate-s3`)

  The published manifests of these crates carry new requirements for the
  dependencies listed below. Cargo resolves your lockfile against these
  requirements, so a raised requirement can raise the version your project builds
  with. Each line shows the requirement in this release first, then the
  requirement in the previous release. A crate can enable more features than a
  line shows.

  - `async-nats` (`spate-coordination`): `0.50`. Previously `0.49`.
  - `http-body-util` (`spate-core`): `0.1.3`. Previously `0.1.2`.
  - `hyper-rustls` (`spate-clickhouse`): `0.27.9` without default features, with features `http1`, `tls12`. New in this release.
  - `hyper-util` (`spate-core`): `0.1.16`. Previously `0.1.12`.
  - `openssl-sys` (`spate-kafka`): `0.9.108`. New in this release.
  - `proc-macro-crate` (`spate-clickhouse-derive`): `3`. New in this release.
  - `proc-macro2` (`spate-clickhouse-derive`): `1.0.106`. New in this release.
  - `quote` (`spate-clickhouse-derive`): `1.0.44`. New in this release.
  - `reqwest` (`spate-avro`): `0.13.4` without default features. New in this release.
  - `rustls` (`spate-avro`, `spate-clickhouse`, `spate-s3`): `0.23.45` without default features, with features `aws_lc_rs`, `std`, `tls12`. New in this release.
  - `rustls-native-certs` (`spate-avro`, `spate-clickhouse`, `spate-coordination`): `0.8.4`. New in this release.
  - `schema_registry_converter` (`spate-avro`): no longer a dependency. Previously `4.9` without default features.
  - `simd-json` (`spate-json`): `0.18.1`. Previously `0.17.3`.
  - `syn` (`spate-clickhouse-derive`): `3` with features `full`. New in this release.
  - `url` (`spate-s3`): `2.5.4`. Previously `2.5`.
  - `webpki-roots` (`spate-avro`, `spate-clickhouse`, `spate-coordination`): `1.0.8`. New in this release.

### Deprecated

- **Split coordination is deprecated** (`spate`, `spate-coordination`, `spate-core`, `spate-s3`, `spate-test`)

  `spate-coordination` and every public item it defines are deprecated, and so
  are `spate`'s `coordination` and `coordination-nats` features. So are
  `spate-core`'s `SplitPlanner`, `SplitCoordinator`, `SplitSource`,
  `CoordinationDriver`, `CoordinationSection`, `Source::configure_coordination`
  and `Source::commit_final`, `S3Source::with_coordinator`, and `spate-test`'s
  `scripted_coordinator`, `ScriptedCoordinator` and `CoordinatorScript`. Code
  that names these items or calls the two methods warns at build time.
  Overriding `commit_final` does not warn. A pipeline started with a
  `coordination:` section logs a warning, including a solo run that uses the
  section for tuning. Version 0.4.0 removes all of this in favour of a work feed
  ([#1088]), so a coordinated job started on 0.3.0 has to finish on 0.3.0 or run
  again through the feed. [#1111] lists the known defects in the deprecated
  crate.
  ([#1109])

### Removed

- **Breaking:** **The `full` feature** (`spate`)

  The `spate` crate no longer declares a `full` feature, so each build names the
  connectors it uses. In previous versions, `full` enabled `avro`, `json`,
  `kafka`, `clickhouse`, `coordination-nats` and `s3`. A dependency that still
  names `full` fails to resolve.

  To keep the same set, replace `features = ["full"]` with
  `features = ["avro", "json", "kafka", "clickhouse", "coordination-nats", "s3"]`.
  Most pipelines need fewer. A Kafka, Avro and ClickHouse pipeline needs
  `features = ["kafka", "clickhouse", "avro"]`, and does not compile the NATS
  and object storage dependencies.
  ([#607])

### Fixed

- **A schema registry that rejects the client stops the pipeline** (`spate-core`, `spate-avro`)

  The Avro deserializer stops the pipeline when the registry answers `401` or
  `403`, or when its certificate fails verification. The error names the registry
  URL and the status or certificate error. In previous versions both were retried
  indefinitely: the batch was held, the source paused, and a warning was the only
  signal. The pipeline stops at the first payload whose schema is not cached,
  whatever the deserializer's `ErrorPolicy`.

  A deserializer reports such a failure with the new `DeserError::Fatal`. The
  chain fails the batch under either policy and counts the payload in
  `spate_deser_records_total{outcome="error"}`, never as a skip-policy drop.
  ([#669])
- **A registry schema that is not Avro no longer holds the batch** (`spate-avro`)

  When the schema registry returns a schema whose type is not `AVRO`, such as
  `PROTOBUF` or `JSON`, the Avro deserializer reports the payload as
  `SchemaUnavailable` and applies its `ErrorPolicy`: `Skip` drops and counts the
  record, and `Fail` stops the pipeline. The id is cached as unusable for
  `negative_cache_ttl`. A subject in `prewarm_subjects` with such a schema is
  skipped. In previous versions such a schema was retried without limit while the
  batch was held. A pre-warmed subject with such a schema was cached, and its
  records decoded with no error when the schema text was also a valid Avro schema.
  ([#873])
- **A TLS alert that rejects the handshake stops the pipeline in the Avro deserializer** (`spate-avro`)

  The Avro deserializer stops the pipeline when the schema registry rejects the
  TLS handshake with an alert such as `handshake_failure` or `protocol_version`,
  and when client and registry share no protocol version, cipher suite or other
  handshake parameter. The error names the registry URL and the alert or the
  mismatch. In previous versions these were retried without limit while the batch
  was held. A registry that requires a client certificate stops the pipeline as
  well, including a TLS 1.3 registry that refuses the client after the
  handshake. That refusal can take a few fetches of the schema to stop the
  pipeline, each after a backoff that starts at 200 ms and doubles up to 5 s. Other alerts, such as `internal_error`, stay transient.
  ([#726])
- **The Avro registry client starts with an empty system trust store** (`spate-avro`)

  The Avro deserializer builds its schema registry client when a host has no CA
  certificates. On Linux and other Unix systems, an `https://` registry is then
  verified against the Mozilla root bundle compiled into the binary, and a warning
  is logged. In previous versions the deserializer panicked at startup on such a
  host, as on a container image without a CA package, even with an `http://`
  registry. A client that cannot be built returns `AvroConfigError::Registry`.
  macOS and Windows verify `https://` registries with the operating system as
  before.
  ([#635])
- **Breaking:** **Truncated datum rejection** (`spate-avro`)

  The value and two-pass serde deserializers reject truncated string bodies,
  boolean fields, and union indexes as malformed. These payloads previously
  could emit records containing null values. They follow the configured Skip
  or Fail record error policy. Pipelines using Fail can stop on payloads
  previously accepted.
  ([#921])
- **Breaking:** **Pending batches per partition** (`spate-core`)

  With `metrics.per_partition_detail: true`,
  `spate_checkpoint_pending_batches` now publishes a pending-batch count for
  each tracked partition. Previously, the setting produced no partition-labeled
  series for this metric. Counts update during regular commit cycles, and a
  partition's series is set to zero after it leaves the assignment. After a
  coordinated source finishes reading a split, extra commit passes update only
  the aggregate. Partition counts can then trail it by up to one commit interval.

  The series without a `partition` label still reports the maximum across
  partitions. Select it with `{partition=""}` when you need that aggregate:
  summing the bare metric name now includes both the maximum and the individual
  counts. Review dashboards and recording rules that use this metric. With the
  setting disabled, only the aggregate is published.
  ([#349])
- **ClickHouse certificate verification failures stop the pipeline** (`spate-clickhouse`)

  A replica certificate that fails TLS verification is `ErrorClass::Fatal`, and
  the error message carries the rustls reason, such as `UnknownIssuer`. At
  startup, the schema check and `distributed_check` fail with that reason. In
  previous versions every such failure read `network error: client error
  (Connect)` and was retryable. A shard kept writing through its other replicas
  while the circuit breaker held back the failing one. Under the default
  `retry.max_attempts: 0`, a shard with no replica left retried for the life of
  the process. A single replica whose certificate stops verifying mid-run now
  abandons the batch, and the pipeline fails once `checkpoint.stalled_fail_after`
  elapses.
  ([#630])
- **Codec errors stop the pipeline** (`spate-clickhouse`)

  The ClickHouse sink classifies the client's `Compression` and `Decompression`
  errors as `ErrorClass::Fatal`. The batch is abandoned on the first failure, the
  partition stalls, and the pipeline exits `Failed` once
  `checkpoint.stalled_fail_after` elapses (120 seconds by default). Previously
  both were retryable, so under the default `retry.max_attempts: 0` the shard
  reattempted the same request for the life of the process while holding its
  in-flight slot, and reported no failure.

  Neither error is reachable from a write on the default `compression: lz4` with
  `clickhouse` 0.15.2, so pipelines on that setting behave the same. The client
  compresses the request body under `lz4`, and the LZ4 encoder has no failure it
  can report. The zstd encoder can report one, so `compression: zstd` is where
  this change takes effect. Decoding failures stay off the write path, because
  the insert response is read uncompressed.
  ([#570])
- **Default compression works on ClickHouse 26.9** (`spate-clickhouse`)

  Under `compression: lz4`, the default, the ClickHouse sink sends
  `network_compression_method=LZ4` on every request, so the server compresses its
  responses with LZ4. Previously a sink on `lz4` failed to start against ClickHouse
  26.9 and later. Those servers compress responses with ZSTD by default, and the
  sink's schema fetch failed with `decompression error: incorrect magic number`.
  The setting changes nothing on servers before 26.9, and `compression: zstd` and
  `compression: off` send nothing new.
  ([#796])
- **ClickHouse verifies `https://` replicas against the system trust store** (`spate-clickhouse`)

  The ClickHouse sink verifies an `https://` replica against the system trust
  store, or against the certificates that `SSL_CERT_FILE` or `SSL_CERT_DIR` name.
  The new `tls.root_ca` setting adds a PEM bundle of private CAs to that store. In
  previous versions the sink trusted only the Mozilla root bundle compiled into
  the binary, so no configuration could reach a replica whose certificate a
  private CA signed. The Mozilla bundle is still used when the system store has
  no certificates. A host whose store has certificates, but not the CA of a
  replica, fails the TLS handshake. Add that CA to the store or to `tls.root_ca`.
  ([#626])
- **A TLS alert that rejects the handshake is fatal in the ClickHouse sink** (`spate-clickhouse`, `spate-core`, `spate-test`)

  The ClickHouse sink fails a write as fatal when the server rejects the TLS
  handshake with an alert such as `handshake_failure`, `protocol_version` or,
  under TLS 1.3, `certificate_required`, and when client and server share no
  protocol version, cipher suite or other handshake parameter. The error names
  the alert or the mismatch. In previous
  versions these were retryable, and the sink retried them without limit under
  the default retry settings. Other alerts, such as `internal_error`, stay
  retryable.

  `spate::error::TLS_REJECTION_ALERTS` lists the alert numbers that count as a
  rejection, for custom connectors to classify with. `spate_test::tls_alert_server`
  starts a local server that answers every TLS client with one chosen alert.
  ([#722])
- **A split lease whose renewal reply was lost is renewed again in the same
  heartbeat** (`spate-coordination`)

  When a split's lease renewal loses its compare-and-swap to this worker's own
  earlier renewal, the worker adopts that renewal and renews the lease again in
  the same heartbeat. When the other store calls in that heartbeat and the one
  before it answer promptly, the lease is renewed before it expires. The
  self-fence counts the adopted renewal from the first renewal that failed since
  the last successful one. In previous versions the next renewal waited for the
  following heartbeat. When the earlier reply was lost to `op_timeout`, that
  renewal could come after the lease expired. The split was then claimed again at
  a new epoch and used up a delivery attempt. The self-fence counted from the
  adoption, so a worker whose watch had not yet reported the expiry kept the split
  for longer after its lease expired.
  ([#919])
- **Slow store reads no longer stop lease renewals** (`spate-coordination`)

  Reconcile listings, the verdict listing and a leader's seeding run beside the
  coordinator's loop, so heartbeats, renewals and commits continue while they
  read. In previous versions they ran inline. A listing or seeding run longer than
  `lease_duration` stopped every renewal, the worker's leases expired and peers
  took its splits, and a leader seeding a large plan lost its leadership partway.
  Reconcile ticks are now jittered, and the first lands anywhere in the first
  `reconcile_interval`, so a fleet started together no longer lists together.
  ([#811])
- **A commit after a commit whose reply was lost stores its own state** (`spate-coordination`)

  When a commit applies but its reply is lost, the next commit for the split may
  carry the same watermark with different resume state. The worker now stores
  that commit's state before it returns success, and a completing commit also
  releases the lease. In previous versions, when both commits completed the
  split or neither did, and the next commit ran before the worker saw the
  earlier one, the next commit returned success while the store kept the earlier
  commit's state. A split that was not complete then resumed from that state
  under its next owner. Sources whose resume state is fully determined by the
  watermark were not affected.
  ([#994])
- **A coordinator dropped while holding splits can hand them back through a store that opens connections** (`spate-coordination`)

  Dropping a coordinator that still holds splits hands them back on a private
  runtime, which now has IO enabled. In previous versions that runtime had timers
  only, so a custom store whose client opens a connection per request panicked in
  `Drop`. The built-in stores were not affected.
  ([#809])
- **A retryable store error during leader election leaves the coordinator running** (`spate-coordination`)

  A newly elected leader whose plan-record read fails with a retryable store
  error, such as a timeout, now gives the leadership back and keeps running, and
  the next election tries again. The read follows a plan-record write that lost
  its compare-and-swap, to another worker's write or to the leader's own earlier
  write whose reply was lost. In previous versions the coordinator stopped on
  that error: every later coordinator call failed, and other workers took its
  splits over once their leases expired.
  ([#884])
- **Failure report after a completed split** (`spate-coordination`)

  A failure report for a split whose completing commit this worker already landed
  hands the lease back and returns `Fenced` without naming a peer. No `Lost`
  event is queued. A completing commit can apply while its reply is lost, so the
  worker still holds the previous revision when the report arrives. The report
  returned `Fenced` for a peer, queued `Lost` and left the lease key in place
  until its TTL expired.
  ([#935])
- **Breaking:** **Failure reports name the tenancy they report**
  (`spate-core`, `spate-coordination`, `spate-test`, `spate-s3`)

  `SplitCoordinator::fail` and `CoordinationDriver::fail` take the `LeaseEpoch`
  of the tenancy being reported. When this instance no longer holds the split
  under that epoch, `SplitCoordinator::fail` returns `Fenced`: it writes nothing,
  uses up no delivery attempt, and emits no `Lost` event. The one exception is a
  report sent again after the same tenancy's earlier report applied and its reply
  was lost. It returns `Ok` and counts in
  `spate_coordination_split_failures_total`, as the first send would have.
  `CoordinationDriver::fail` drops a report for a tenancy this instance no longer
  holds and returns `Ok(())`. Previously a report named only the split. A report
  made for an earlier tenancy (a gain rejected on resume, or poison from the lane
  of a lost tenancy) therefore failed the split's current tenancy. It used up a
  delivery attempt and released the current tenancy's lease. After a rejected
  gain, this instance kept reading the split.

  To upgrade, a source that calls `CoordinationDriver::fail` passes the `epoch`
  of the `SplitOpening` whose lane found the poison. Code that calls
  `SplitCoordinator::fail` directly passes the `epoch` of the
  `CoordinationEvent::Gained` that started the tenancy. A custom
  `SplitCoordinator` compares the epoch with the epoch it holds the split under.
  On a mismatch it returns `Fenced`, writes nothing, and emits no `Lost`.
  `CoordinatorScript::failed` returns `(SplitId, LeaseEpoch, String)`.
  ([#955])
- **A fatal store error after startup stops the coordinator** (`spate-coordination`)

  The coordinator stops with the store's error when a lease renewal, claim,
  assignment write, seed, listing or release fails with an error the store reports
  as fatal. In previous versions only a commit did. Every other path logged the
  error and retried on the next tick, so the worker kept running without doing any
  work.
  ([#809])
- **A new leader does not run the planner over a final plan**
  (`spate-coordination`)

  A worker that takes leadership after the plan is final now fences the plan
  record and assigns the existing splits without running the planner. A
  leadership change therefore adds no splits to a final plan. A new leader over
  an open plan runs the planner as before.

  In previous versions every new leader ran the planner once, including over a
  final plan. That run repeated the source's enumeration: for the S3 source, a
  full listing of the prefix. If objects had been added under the prefix since
  the plan became final, the run could also add a split that grouped them with
  objects already read. The job could then report completion with that split
  unread. When the listing was unchanged, `spate_coordination_replans_total`
  recorded a `noop` run.
  ([#951])
- **A graceful stop hands back leadership and membership** (`spate-core`, `spate-coordination`)

  On a graceful stop, a coordinated source departs its job before the pipeline
  stops its I/O runtime. It hands back its splits, its leadership and its
  presence, even when it holds no split, so peers and later runs take over
  without waiting out a lease. In previous versions the I/O runtime stopped
  first: held splits came back through direct store writes, and the leader and
  presence keys stayed until their lease expired. A graceful rolling restart
  therefore moves work to the remaining instances at once.

  The departure is bounded by `coordination.op_timeout`. The new
  `SplitCoordinator::depart` carries it, and `CoordinationDriver::release` calls
  it. `spate-test`'s `CoordinatorScript::departed` reports whether it ran.
  ([#856])
- **A leader keeps updating its own assignment after an older-generation write to
  its record** (`spate-coordination`)

  When the leader's own `assign.{instance}` record is overwritten at an older
  generation, the leader ignores it as an instruction and caches its revision. The
  next publish to its own key wins. In previous versions the revision stayed
  stale, every later publish to the key lost its compare-and-swap, and the leader
  could not assign itself a split that became available.
  ([#948])
- **A worker's leftover lease no longer quarantines a released split**
  (`spate-coordination`)

  A worker that finds its own live lease on a split whose record names no owner
  now claims the split without using a delivery attempt. Such a lease is left
  behind when a claim's lease write applies but its reply is lost, or when the
  lease delete fails after a release or a failure report cleared the record. In
  previous versions the worker counted that claim as a fast reclaim after a
  restart and used an attempt. A split handed back one attempt below
  `max_attempts` was then quarantined with no new failure, and with
  `max_attempts: 1` a split that had never run could be quarantined. These claims
  now count under the `create` or `reassigned` reason of
  `spate_coordination_acquisitions_total`.
  ([#950])
- **A worker that releases every split it holds stays out of the fleet** (`spate-coordination`)

  A `StoreCoordinator` that hands back its last split through `release` leaves
  the fleet, and its presence key stays deleted while the process keeps running.
  In previous versions its next heartbeat recreated the key. Peers logged
  `peer joined` for it, and the leader kept assigning it splits that it never
  claimed. Those splits waited until the process exited and the key expired.
  ([#861])
- **A departed worker's splits are reassigned when `rebalance_delay` ends** (`spate-coordination`)

  The leader reassigns a departed worker's splits at its first step after
  `rebalance_delay` elapses. In previous versions it also waited for the next
  reconcile tick, adding up to `reconcile_interval` (default 30s) to every
  reassignment after a departure. A failed assignment write is retried on the
  next step, and a deleted assignment record is republished at once; in previous
  versions both could wait for a reconcile.
  ([#809])
- **A coordinator applies the watch events it has already received before it
  acts on them** (`spate-coordination`)

  The coordinator applies up to 257 watch events that are already waiting, then
  runs one pass over the result. A leader writes each member's assignment at most
  once for those events. In previous versions the coordinator ran a full pass
  after each event in turn, so a leader could rewrite one member's assignment once
  per event. On a store with a push watch, such as NATS, a busy fleet could leave
  the leader's view behind the store, and a worker that finished a split waited
  that much longer for its next one.
  ([#958])
- **A release after this worker's own failure report counts as forced**
  (`spate-coordination`)

  When a worker releases a split after its own failure report, and the report did
  not quarantine the split, the release now settles a revocation in progress as
  `forced` and does not count `spate_coordination_releases_total`, whether or not
  the worker had seen the report. A departure counts such a split the same way.
  In previous versions, a release or `release_drained` after a failure report
  whose reply was lost, once the worker had seen the report, counted a release
  and settled the revocation as `drained`.
  ([#917])
- **A failure report sent again after its reply was lost counts once** (`spate-coordination`)

  When a failure report applies but its reply is lost, the call returns a
  retryable error and the report may be sent again. The repeated report now ends
  the tenancy as the first one would have: the lease is deleted, no lost split is
  reported, the call succeeds, and the split is charged one delivery attempt. In
  previous versions the repeated report was reported as fenced, with the split
  lost and its lease left until it expired, or, once the worker had seen the
  first report, was written again and charged a second attempt. That could
  quarantine the split after one failure. When the store's read of the record
  lags the write the report lost to, the repeated report is still reported as
  fenced and the lease expires.
  ([#942])
- **A quarantining failure report sent again after its reply was lost counts once** (`spate-coordination`)

  When a failure report that quarantines the split applies but its reply is lost,
  the call returns a retryable error and the report may be sent again, including
  after further sends that also failed. The repeated report now returns success,
  reports no lost split, counts no fenced loss, and the split is charged one
  delivery attempt. The lease is deleted by the repeated report, or by the next
  heartbeat when the worker has already seen the first report; a worker that
  shuts down before that heartbeat leaves the lease to expire. When the store's
  read of the record lags the write the report lost to, the repeated report is
  still reported as fenced and the lease expires. A quarantine written by another
  worker after this worker's lease expired is still reported as lost. In previous
  versions the repeated report was reported as fenced, with the split lost and
  its lease left until it expired.
  ([#943])
- **A failure report the coordinator answers as retryable is offered again** (`spate-core`)

  When a source hands a split back as failed and the coordinator answers with a
  retryable error, such as a store write that timed out, the report is now kept
  and offered on each poll until the coordinator accepts it, and the split's lane
  is retired then. In previous versions the report was dropped along with any
  later reports in the same batch, and the split stayed held and renewed with no
  failure ever recorded. The S3 source hit this for an object that cannot be
  read. `spate-test`'s `ScriptedCoordinator` gains `fail_next_report` to script
  the answer to a failure report.
  ([#903])
- **A throttled seed write no longer holds back the rest of the plan** (`spate-coordination`)

  When the store rejects a split write with a retryable error, such as
  throttling, the leader pauses briefly and continues the same plan run. Splits
  it has already written become assignable straight away. In previous versions
  the run stopped at the first such error, and the rest of the plan waited for
  the next `replan_interval`, 60 seconds by default, while workers sat idle. A
  run that seeds no split for a whole `replan_interval` while its writes fail
  stops, and the next run retries.
  ([#872])
- **A split lease survives one failed renewal** (`spate-coordination`)

  A coordinated worker renews every split lease it holds at every heartbeat, and
  arms the next heartbeat 0.8 to 1.2 renewal intervals after the last one
  finishes. A lease survives one failed renewal when the worker's store calls from
  its last successful renewal to the retry, the failed call included, take under a
  fifth of `lease_duration` in total. A renewal that times out spends
  `op_timeout`, a third of the lease at the defaults, so it can still cost the
  lease. In previous versions a heartbeat that came less than one renewal interval
  after the last renewal skipped the split. If the next renewal then failed, the
  lease could expire before the following heartbeat, in about two in seven such
  failures at any `lease_duration`. The worker lost the split as `starved` and
  claimed it again at a new epoch, which used a delivery attempt and replayed the
  uncommitted tail. Split-lease renewal writes rise to one per held split per
  heartbeat.
  ([#996])
- **A worker no longer claims a split that finished or ran out of attempts while its view lagged** (`spate-coordination`)

  A worker that takes over a split after its lease vanishes re-reads the split's
  record first, and now acts on what it reads. It leaves a completed or
  quarantined split alone, and parks one that has reached `max_attempts` instead
  of claiming it. In previous versions it could claim such a split anyway when the
  record changed faster than its watch delivered it, emitting `Gained` for finished
  work or running a split past its attempt limit. A takeover whose first write
  loses to the previous owner's late commit now counts its delivery attempt on
  the retry, which previous versions dropped. A worker also ignores leader and
  presence updates older than ones it already holds, and a plan record older than
  the one it read at startup.
  ([#809])
- **A commit made under an ended tenancy no longer lands in the next one**
  (`spate-coordination`)

  A `StoreCoordinator` commit now belongs to the tenancy of the latest `Gained`
  event that `poll` returned for the split. When that tenancy has ended, the
  commit returns `Fenced` and writes nothing, even if this worker has claimed the
  split again since. In previous versions, a commit still queued when a worker
  paused for longer than its lease could be written into the worker's next
  tenancy of the same split. That tenancy started from the progress it read at
  the claim, so its next commit had a lower watermark and failed with a Fatal
  error that named the source. Sources that use `CoordinationDriver` need no
  change.
  ([#1026])
- **Breaking:** **A stop ends coordination waits on an unresponsive store**
  (`spate-core`, `spate-coordination`, `spate-s3`)

  When a stop begins, the S3 source stops waiting on the coordination store and
  the drain starts. A commit tick or revocation commit that is waiting gives up,
  and the final commit sends its positions under its one
  `coordination.op_timeout` budget. A failure report, a revocation hand-back or a
  revocation decline that is waiting gives up the same way. In previous versions
  the stop waited up to three times `op_timeout` for each held split before the
  drain started, so a store that stopped answering shortly before SIGTERM could
  hold the stop past the grace period. A custom coordinated source gets the same
  behavior when its `open` passes the new `SourceCtx::stop` to the new
  `CoordinationDriver::set_stop`.

  A failure report that the stop cuts short before it is sent uses no delivery
  attempt, and the departure hands the split back. A commit or report that was
  already sent may still land after the stop.

  `CoordinationDriver::commit` now returns a retryable error when the store
  defers the commit of any split. The runtime keeps every position of that commit
  pending and sends it again on the next tick or in the final commit. Each such
  tick counts as `error` in `spate_checkpoint_commits_total`, and
  `ExitReport.final_watermarks` lists a deferred position only after a later
  commit stores it, apart from a partition the source no longer holds. In
  previous versions the commit returned `Ok`, the tick counted as `ok`, and the
  exit report could list a position whose commit the store had deferred. An
  alert on the `error` outcome of that counter sees a store outage. A test that
  scripts a `Retryable` commit answer through `spate-test`'s scripted coordinator
  now sees that error from the driver's `commit`.
  ([#969])
- **A split lease that a later claim or release replaced keeps no lane**
  (`spate-coordination`)

  The leader counts a split lease toward its owner's lanes only while the split's
  progress record names that owner, or while the lease is a claim ahead of the
  record. A lease from another owner that the record has moved past, or from a
  released split, no longer holds a lane. In previous versions the leader could
  still see such a lease after the record showed the next claim, because leases
  and records reach the leader separately. Its old owner kept a lane for it, so
  the leader could move the split back to that owner and revoke it from the
  worker that had just claimed it. The old owner could also look full, and the
  leader then revoked one of the old owner's other splits and moved it to another
  worker. No records were lost. A revoked split that could not drain cleanly
  replayed its uncommitted records under the next worker.
  ([#954])
- **A shared `instance_id` is fatal on a split's last attempt** (`spate-coordination`)

  Two live workers that share an `instance_id` now stop with the
  shared-instance-id fatal error when the split they meet on has one delivery
  attempt left. In previous versions the second worker quarantined the split and
  the first dropped it, and neither reported an error, so a bounded job could end
  stalled on a healthy split. The split now stays runnable while the worker that
  holds it is running. On NATS, a worker whose lease-watch snapshot omits the
  holder's lease can still quarantine the split without an error. A worker
  restarted under its predecessor's `instance_id` now quarantines a split on its
  last attempt only after the predecessor's lease expires, as the store or the
  worker measures it. In previous versions it quarantined the split at once.
  Splits with attempts left are reclaimed at once, as before.
  ([#1047])
- **Assigned splits stay with their worker until the claim is seen** (`spate-coordination`)

  The leader keeps a split with the worker it last assigned it to while that
  worker's claim is on its way to the leader, as long as the worker is still a
  member with a free lane. In previous versions the leader treated such a split as
  unowned. When another split completed, it could assign the split to a different
  worker, and a worker that had already claimed it was asked to give it back. On
  a large fleet, or on a store with slow change notification, these
  revocations fed each other, lowered throughput and increased store writes. No
  records were lost. A revoked split that could not drain cleanly replayed its
  uncommitted records under the next worker.
  ([#821])
- **A claim whose record write's reply was lost keeps the split**
  (`spate-coordination`)

  When a claim's record write fails with a retryable error, the worker now reads
  the record back and keeps the split if the record read back shows the claim. In
  previous versions the worker deleted its new lease and then claimed its own
  record again as expired at the next epoch, which used up a delivery attempt.
  ([#915])
- **Breaking:** **A leader keeps its election when its plan-record write's
  reply is lost** (`spate-coordination`)

  A newly elected leader whose write to the plan record applies, but whose
  reply is lost, now reads the record back, finds its own write and keeps the
  leadership. The plan record names the worker that won the election, by its
  `instance_id` and a value unique to the process. In previous versions the
  leader gave the leadership back, and the next election advanced the plan
  generation a second time. No split progress was lost either way.

  A worker on 0.2 stops with a fatal error when it reads a plan record this
  version wrote. The error contains `plan record: not a schema-3 record` and
  names the unknown field `elector`. This version reads plan records that 0.2
  wrote.

  To upgrade, stop every 0.2 worker on a job before starting this version on
  it. Otherwise the remaining 0.2 workers stop once an upgraded worker leads,
  and their splits move to upgraded workers. Records may replay, as after any
  takeover. To return to 0.2, run it under a new job name. A bounded job then
  runs again from the beginning.
  ([#966])
- **A failed election write and a lost leader-key delete are read back** (`spate-coordination`)

  When the write that creates the leader key returns an error or reports a lost
  race, the worker reads the key back and leads if the key holds the value it just
  wrote. When a worker gives up leadership and the delete of the leader key loses
  its compare-and-swap, the worker reads the key back, up to three times, and
  deletes it while it still names this worker. The first heartbeat is now
  scheduled before the worker's first election, so a slow first election no longer
  delays the first renewal of the presence key and the leader key. In previous
  versions the leader key stayed after an election write or a leader renewal whose
  reply was lost, and the fleet had no leader until it expired, up to one
  `lease_duration`. A first election that took most of a lease could also let the
  presence key expire before its first renewal.
  ([#898])
- **A leader keeps leading when a renewal applied but its reply was lost** (`spate-coordination`)

  When a leader's renewal compare-and-swap loses, the leader reads the leader
  key back. If the key still names this worker, the leader renews it again from
  the revision it read, in the same heartbeat. This covers a renewal that reached
  the store while its reply was lost, including a reply lost to `op_timeout`. In
  previous versions the leader gave up leadership while the key still named it,
  and the fleet had no leader until the key expired, up to one `lease_duration`.
  The `leadership renewal fenced; demoting` warning appears only when the
  read-back finds another worker's key or no key.
  ([#887])
- **A commit after a commit whose reply was lost keeps the split** (`spate-coordination`)

  When a commit or a failure report loses its compare-and-swap, the worker now
  reads the split record back. If the record is this worker's own, from an
  earlier commit whose reply was lost, the worker writes again on top of it. For
  a commit, a read older than the write that won, or one that fails with a
  retryable error, returns a retryable error and the worker keeps the split. For
  a failure report, the same read is reported as fenced and the split as lost, as
  in previous versions, unless the record is this worker's own completed one. The
  lease is then released, no lost split is reported, and the report is fenced
  without naming a peer. A commit after this worker's own completing commit
  releases the lease, reports no lost split, and returns success if it completes
  at the same watermark, with its own state stored, and fenced otherwise. In
  previous versions, when the next commit or failure report ran before the watch
  delivered the earlier commit, it was reported as fenced, and the split was
  claimed again at a new epoch, which used up a delivery attempt. A commit with
  the same watermark and completion as the earlier one was the exception and
  returned success. On a store whose watch is polled, split records do
  not arrive on the watch, and these cases are covered the same way.
  ([#901])
- **A release after a write whose reply was lost hands the split back**
  (`spate-coordination`)

  When a release's compare-and-swap loses, the release reads the split record
  back. If the record shows this worker's own earlier commit, the release clears
  the owner on top of it and keeps the committed watermark. If it shows this
  worker's own failure report that did not quarantine the split, the release
  deletes the lease. A split's lease is deleted the same way after a lease renewal
  whose reply was lost, on release, completion and failure; if the lease read
  answers from before that renewal, the next heartbeat reads the lease and deletes
  it again. In previous versions such a release was counted as fenced. After a
  commit, the owner and the lease stayed, so another worker waited out the lease
  and took the split over as expired, which used up a delivery attempt; after a
  failure report, the lease stayed until it expired. A release after a failure
  report that quarantined the split is still counted as fenced and leaves the
  lease until it expires. A forced revocation that ends this way counts
  `spate_coordination_split_losses_total{reason="revoked"}` where it counted
  `reason="fenced"`. A read-back that fails or returns an older record still
  leaves the owner set and deletes the lease; a read-back that finds no record is
  still treated as fenced.
  ([#888])
- **Leader cleanup retries** (`spate-coordination`)

  A worker giving up leadership retries transient leader-key delete failures
  within a bounded cleanup period. Previously, one transient failure could
  leave the key blocking another election until its TTL expired. Persistent
  failures still leave the key to expire. No configuration changes are needed.
  ([#920])
- **A split handed back at teardown keeps its delivery attempts** (`spate-coordination`)

  When a `StoreCoordinator` is dropped while it holds splits, or finds its
  background task gone on `release`, it releases those splits directly in the
  store. A worker that claims one of them during that release consumes no
  delivery attempt. In previous versions the claim could land after the lease was
  deleted but before the owner was cleared. It then counted as a takeover from a
  dead owner and consumed an attempt, and a split one attempt short of
  `max_attempts` was quarantined. Repeated teardowns could quarantine a split that
  never failed.
  ([#762])
- **Chunk buffer recovery after an encoder error** (`spate-core`)

  When `RowEncoder::finish_chunk` returns an error, the pipeline now removes any
  bytes that call appended to the chunk buffer. Previously, those bytes remained
  in the buffer and could be sent before a complete block if another attempt
  succeeded before shutdown. Removing them prevents a failed attempt's partial
  output from corrupting a later frame.

  Custom encoders must retain enough state to finalize the same chunk again,
  including any rows added before the next attempt. The pipeline keeps the row
  count but discards the failed call's output, so an encoder that moved rows into
  the buffer must encode them again. The bundled encoders are unaffected: the
  ClickHouse Native encoder rejects a failed block before writing bytes, and row
  formats use the default `finish_chunk` implementation.
  ([#385])
- **The S3 source's final commit at shutdown ends within `op_timeout`**
  (`spate-core`, `spate-coordination`, `spate-s3`, `spate-test`)

  The S3 source now runs its final commit at shutdown under one
  `coordination.op_timeout` budget for all its splits together, and splits it
  does not reach in that time may replay under their next owner. In previous
  versions that commit waited up to three times `op_timeout` for each split in
  turn, so a store that stopped answering at shutdown could hold the stop past
  the grace period. A custom coordinated source gets the same bound when it
  forwards the new `Source::commit_final` to `CoordinationDriver::commit_final`,
  and `CoordinatorScript::final_commits` in `spate-test` shows whether it does.

  A final commit that leaves splits uncommitted counts as `error` in
  `spate_checkpoint_commits_total`, and `ExitReport.final_watermarks` does not
  list their new positions. In previous versions both reported that commit as
  successful.
  ([#961])
- **First fatal error reported** (`spate-core`)

  When several stages fail within one payload, the pipeline now reports the
  fatal error recorded first. Previously, a later failure in a stage closer to
  the source could replace the original error in the run result and exit report.
  This also applies to split-sink branches and to a deserializer that fails
  after a stage has already recorded a fatal error for the same payload.
  Reporting the error clears the other recorded errors, preventing a later batch
  from failing again on an error left over from that payload.
  ([#369])
- **First shard finalization error reported** (`spate-core`)

  When several shards fail to finalize their chunks during one flush, the
  pipeline now reports the first error encountered in shard processing order.
  Previously, each failure replaced the recorded error, so the run result and
  exit report contained the last shard's error. Shards that finalize successfully
  still send their chunks even if another shard fails. Multiple shard failures
  still contribute at most one fatal error to the stage's
  `spate_operator_errors_total` counter.
  ([#367])
- **Consistent record framing after a decode error** (`spate-s3`, `spate-core`)

  The object framer now preserves completed records when decoding a chunk or
  validating the end of an object fails. Previously, an error could discard
  records completed during that call, making the framer's output depend on how
  the object was split into chunks. Preserving these records keeps record
  indexes consistent when the same byte stream is read again. Source delivery
  is unchanged: the source quarantines a failed object and discards its
  undelivered records.

  Custom `RecordFramer` implementations must check size limits against the
  record accumulated so far and make completed records available before
  returning an error. This keeps both the failure position and the completed
  record sequence independent of chunk boundaries.
  ([#329])
- **A refused poison report no longer outlives its split** (`spate-core`)

  When a source rejects a split's carried progress on resume and the coordinator
  refuses the poison report with a retryable error, the report is re-offered on
  each poll. The queued report is now dropped when the split is lost or
  quarantined. In previous versions it was still offered after the split was
  regained at a new epoch, and the coordinator charged it to the new tenancy: it
  consumed a delivery attempt and released the lease while the lane kept reading
  the split.
  ([#905])
- **Breaking:** **In-flight byte budget usage** (`spate-core`)

  `spate_backpressure_inflight_bytes` now reports the in-flight byte budget's
  current usage, sampled once per controller pass. Previously, it always
  reported zero, even when the pipeline held data in flight. Review alerts and
  dashboards that use this metric because they now receive actual usage values.

  The metric is published once per pipeline with `component="runtime"` and
  `component_type="pipeline"`. Queries grouping the `spate_backpressure_*`
  metrics by component therefore see this additional label set.
  `BackpressureMetrics::set_inflight_bytes` has been removed; remove calls to it
  because the runtime publishes the value automatically.
  ([#336])
- **Int256 values for Decimal256 columns** (`spate-clickhouse`)

  The sink's type check now accepts an `Int256` field for a `Decimal(P, S)`
  column with precision from 39 to 76, including `Decimal256(S)`. Previously,
  the check rejected this documented pairing. This allows rows containing wide
  decimal values to pass schema validation. The row must still supply the value
  scaled by `10^S`; an `Int256` carries no scale information for the checker to
  validate.
  ([#411])
- **Kafka client creation errors no longer print rejected values** (`spate-kafka`)

  A Kafka source or sink startup error names the `rdkafka:` property librdkafka
  rejected and its result code, and does not include the value. In previous
  versions a rejected value, including one interpolated from `${VAR}`, appeared in
  the error twice: once from rdkafka and once quoted in librdkafka's reason.

  librdkafka's reason text is no longer part of the message, so a startup failure
  such as an `enable.idempotence` conflict with `max.in.flight` or `retries`
  reports `Client creation error (librdkafka detail withheld)` and names no
  property.
  ([#906])
- **The Kafka source's assignment deadline error names the last consumer error** (`spate-kafka`)

  When `startup_timeout` or `assignment_timeout` passes, the error that stops
  the pipeline ends with the last consumer error the source saw and how long
  ago it arrived, for example
  `last consumer error 4.976206s ago: consumer poll: … Connection refused`.
  `AllBrokersDown` is skipped, so the error names the broker failure behind it.
  In previous versions the error named only the deadline, the topic and the
  brokers or the group, and the reason was only in the log. An accepted
  assignment clears the recorded error.
  ([#729])
- **Kafka client logs** (`spate-kafka`)

  Kafka sources and sinks forward librdkafka warnings, info and debug lines to
  `tracing` when the subscriber enables them. Set a librdkafka `debug` category
  and `RUST_LOG=info,librdkafka=debug` for detailed diagnostics.
  ([#666])
- **A Kafka partition no longer stops fetching after an assignment** (`spate-kafka`)

  The Kafka source reads the group's committed offsets before it accepts an
  assignment, and starts every partition from a known offset. A partition with no
  committed offset starts where `auto.offset.reset` says. In previous versions a
  pause or resume that landed while librdkafka was starting a partition could
  cancel the start. The partition then sent no records, with no error, until the
  next rebalance. `spate_kafka_source_partition_not_fetching` read 1 for it
  throughout.

  `spate_source_lag_records` appears for a partition as soon as the group has
  committed an offset for it, without waiting for this member's first commit.
  Two cases still take the old path: a partition whose committed offset could
  not be read, which the source logs as a warning, and a partition with no
  committed offset under `auto.offset.reset: error`.
  ([#702])
- **Breaking:** **Kafka metrics follow partition ownership** (`spate-kafka`)

  `spate_kafka_source_partition_fetch_queue_messages` and
  `spate_kafka_source_partition_lag_stored_records` now update only for
  partitions assigned to the current consumer. Their existing series are set
  to zero when a rebalance moves a partition to another consumer.
  Previously, the fetch-queue metric included partitions the consumer had never
  owned, and stored lag could retain an old value after ownership changed.
  Summing stored lag across consumers could therefore count the same partition
  more than once.

  Review dashboards and recording rules that use these metrics. Series for
  previously owned partitions remain present with a value of zero, so counting
  series does not measure the current assignment size. No series is created for
  a partition the consumer has never owned.
  ([#344])
- **The Kafka sink logs each librdkafka error once** (`spate-kafka`)

  The Kafka sink logs one `librdkafka` warning for each error librdkafka
  reports. In previous versions it logged each one twice, so a count of these
  warnings read double. librdkafka's own `FAIL` log line for a broker failure
  still appears beside the warning. The Kafka source is unchanged.
  ([#773])
- **A rejected SASL login or TLS handshake fails the Kafka sink's batch** (`spate-kafka`)

  The Kafka sink fails a batch as fatal when its deliveries time out after a
  broker rejected the connection: a SASL authentication failure, a broker
  certificate the client cannot verify, or a TLS alert such as
  `handshake failure`. The rejection counts for `delivery_timeout` + 35s +
  `reconnect.backoff.max.ms` after it arrives. The `sink write failed` and
  `sink probe failed` warnings end with how long ago the rejection arrived and
  librdkafka's text. The pipeline fails once `checkpoint.stalled_fail_after`
  elapses. In previous versions these deliveries timed out as retryable. Under
  the default retry settings the pipeline kept running with nothing written, and
  the reason was only in the `librdkafka` log lines.
  ([#734])
- **A consumer librdkafka has failed stops the Kafka source** (`spate-kafka`)

  The Kafka source stops the pipeline when librdkafka reports a fatal consumer
  error, such as a static member fenced by another member with the same
  `group.instance.id`. The error carries librdkafka's text and, for a fenced
  member, the configured `group.instance.id`. In previous versions the source
  classified the error as retryable and kept polling a consumer that could no
  longer deliver, with no deadline to end it.

  A fenced member no longer owns its partitions, so records it has not committed
  replay on another member. Its shutdown logs `final commit flush failed; offsets
  will replay` for the same reason.
  ([#768])
- **A rejected TLS handshake stops the Kafka source** (`spate-kafka`)

  The Kafka source stops the pipeline when it cannot verify a broker's
  certificate, or when a broker rejects the TLS handshake with an alert such as
  `handshake failure`, `protocol version` or, under TLS 1.3,
  `certificate required`. The exit report carries librdkafka's text, such as
  `certificate verify failed` or `SSL alert number 40`. In previous versions
  these failures were retryable. A source that could not connect failed only at
  `startup_timeout` or `assignment_timeout`, with an error that did not name
  TLS. Other TLS failures,
  such as a connection reset during the handshake or an `internal error` alert,
  stay retryable.
  ([#729])
- **Kafka rejects OpenSSL-only `builtin.features` flags without TLS** (`spate-kafka`)

  In a build without the `kafka-tls` feature, the Kafka source and sink reject a
  `builtin.features` setting in their `rdkafka` settings that names `ssl`,
  `sasl_scram` or `sasl_oauthbearer`. The check runs when the configuration is
  loaded, and the error asks for a rebuild with `kafka-tls`. In previous versions
  the configuration loaded, and the pipeline failed at startup with a librdkafka
  error saying OpenSSL was not available. Builds with `kafka-tls` are unaffected.
  ([#618])
- **Kafka rejects the unsecured OAUTHBEARER token handler without TLS** (`spate-kafka`)

  In a build without the `kafka-tls` feature, the Kafka source and sink reject
  `enable.sasl.oauthbearer.unsecure.jwt` in their `rdkafka` settings when the
  configuration is loaded. The error asks for a rebuild with `kafka-tls`, as it
  does for other TLS and SASL settings. In previous versions the configuration
  loaded, and the pipeline failed at startup with a librdkafka error saying
  OpenSSL was not available. Builds with `kafka-tls` are unaffected.
  ([#616])
- **Kafka TLS trusts the system CA bundle with vendored OpenSSL** (`spate-kafka`)

  With the `kafka-tls` feature and its default vendored OpenSSL, the Kafka source
  and sink set `ssl.ca.location: probe` when their `rdkafka` settings name
  neither `ssl.ca.location` nor `ssl.ca.pem` and neither `SSL_CERT_FILE` nor
  `SSL_CERT_DIR` is set. librdkafka then loads the first standard CA bundle it
  finds, such as `/etc/ssl/certs/ca-certificates.crt`, and falls back to
  `/usr/local/ssl` when it finds none. In previous versions, on Linux and BSD,
  these builds read only `/usr/local/ssl` and the two variables, so a broker
  certificate signed by a system-trusted CA failed verification. If you placed a
  CA under `/usr/local/ssl`, set `ssl.ca.location` to its path. Probing stops at
  the first bundle, so set `ssl.ca.location` to a directory when that bundle
  lacks your CA. A build linked against the system OpenSSL
  (`OPENSSL_NO_VENDOR=1`) keeps librdkafka's native CA default, and macOS and
  Windows behave as before.
  ([#621])
- **`MemoryStore` keeps reporting lease expiry after the runtime that first used it stops** (`spate-coordination`)

  Expired ephemeral keys reach watchers for the life of the store. In previous
  versions the expiry sweeper ran on the runtime of the first call that touched
  the ephemeral keyspace and stopped with it. Coordinators on other runtimes
  sharing the store then learned about expired leases only from their reconcile
  listings, so a takeover waited up to `reconcile_interval` longer.
  ([#809])
- **Complete counter name list** (`spate-core`)

  `metrics::names::COUNTERS` now includes `spate_sink_drain_overrun_total`.
  Previously, the counter was recorded and documented but missing from this
  list. Code that enumerates counter names through `COUNTERS` can now discover
  it.
  ([#336])
- **Adopted async state bucket warning** (`spate-coordination`)

  The worker warns when a pre-created state bucket uses `persist_mode: async`.
  Acknowledged writes can be lost despite `sync_interval: always`; operators
  should provision production state buckets with default stream persistence.
  Previously, adoption did not report this condition. The worker preserves the
  existing stream settings and continues serving operations.
  ([#934])
- **A rejected NATS credential or certificate stops the pipeline** (`spate-coordination`)

  The NATS coordination store fails the first connection with a fatal error when
  the server rejects the credentials, when the server certificate fails
  verification, or when the server rejects the client certificate. The message
  names the cause, such as `authorization violation` or `UnknownIssuer`. In
  previous versions each of these was retried until the coordinator's startup
  budget ran out, and the pipeline then stopped with the budget error. An
  unreachable server is still retried within that budget.
  ([#708])
- **The NATS state bucket no longer grows with every restart** (`spate-coordination`)

  A key deleted from the NATS coordination store's state bucket leaves a marker
  that the server removes one `lease_duration` later. In previous versions every
  marker stayed, and each coordinator start added at least one, so reconcile
  listings slowed as the bucket grew. On a bucket an earlier version created, a
  worker enables per-message TTLs at startup. This needs the workers'
  credentials to allow `$JS.API.STREAM.UPDATE` on the bucket's stream; without
  it the worker logs a warning and keeps the old behavior. Markers written
  before the upgrade, or by workers not yet upgraded, stay until removed, for
  example with `nats kv compact` while the job is stopped.
  ([#670])
- **NATS store: a guarded delete of an absent key wins** (`spate-coordination`)

  `NatsStore::delete` with an expected revision returns `CasOutcome::Won` when
  the key is absent, whether it was never written, deleted or expired. This
  matches `MemoryStore` and the `CoordinationStore::delete` documentation. In
  previous versions it returned `CasOutcome::Lost`. As a result, a leader
  retried the delete of a departed instance's assignment record on every step
  until a watch event or the reconcile listing dropped it. Custom stores should
  return `Won` in the same case.
  ([#660])
- **NATS listings keep keys rewritten while they run** (`spate-coordination`)

  The NATS coordination store returns every key that holds a value for the whole
  of a listing, including keys rewritten while the listing runs. In previous
  versions, a listing could end without a key whose value was replaced during it,
  such as a lease renewed by its holder. With `replicas` above 1, it could also
  miss a key that a lagging replica still held as deleted. A worker that read such
  a listing treated the live lease as gone: it could drop a split it still held,
  or a peer could quarantine the split at its last delivery attempt. Records were
  not lost; the split's uncommitted records were delivered again and a delivery
  attempt was spent.
  ([#1071])
- **NATS listings and watch snapshots end when their keys expire** (`spate-coordination`)

  The NATS coordination store fails a key listing or a watch snapshot as
  retryable when no message arrives for a quarter of `lease_duration`. The
  reconcile pass and the watch then start again on their own. In previous
  versions, when the last keys a listing had yet to receive expired first, the
  listing waited forever and the worker's coordination loop stopped with it.
  Lease keys expire all the time, so a job with many leases in flight was
  exposed.
  ([#665])
- **The NATS store connects when `servers` lists more than one server** (`spate-coordination`)

  The NATS coordination store adds every entry in `servers` to its connection
  pool. In previous versions it joined the entries into one URL. Most lists with
  two or more entries then failed to parse, and the coordinator retried until its
  startup budget ran out. Some websocket lists parsed as a single URL, and the
  store connected to the first server alone. A `servers` entry that is not a NATS
  URL, or that joins several servers with commas, fails startup with a fatal
  error naming the entry by index. In previous versions it was retried.
  ([#760])
- **A credential or certificate rejected on a reconnect stops the pipeline in the NATS store** (`spate-coordination`)

  The NATS coordination store fails with a fatal error, naming the rejection, once
  every server has failed since the client last connected, each with a rejection
  as its latest failure. That covers a
  rejected credential, a certificate either side rejects, a TLS alert such as
  `HandshakeFailure`, and no handshake parameter in common. In previous versions
  the client retried these for as long as the process ran, and every store
  operation failed retryably meanwhile. A server that refuses or times out the
  connection keeps the store retrying.
  ([#871])
- **The NATS store needs `sync_interval: always` in production** (`spate-coordination`)

  The NATS store page lists `sync_interval: always` in the `jetstream` block of
  every server as a production requirement. The documentation in previous versions
  did not mention it. With the server default, a write is acknowledged before it
  reaches disk, so an OS crash or power loss can lose coordination writes the
  server acknowledged, and a lost write can let a fenced worker commit. Add the
  setting to each server and restart it, because a configuration reload does not
  apply it.
  ([#810])
- **A TLS alert that rejects the handshake stops the pipeline in the NATS store** (`spate-coordination`)

  The NATS coordination store fails the first connection with a fatal error when
  the server rejects the TLS handshake with an alert such as `HandshakeFailure` or
  `ProtocolVersion`, and when client and server share no protocol version, cipher
  suite or other handshake parameter. The message names the alert or the
  mismatch. In previous versions each of these was retried until the
  coordinator's startup budget ran out. Other alerts, such as `InternalError`,
  stay retryable.
  ([#725])
- **NATS `tls.root_ca` adds to the system trust store** (`spate-coordination`)

  The NATS coordination store verifies servers against the system trust store,
  or against the certificates that `SSL_CERT_FILE` or `SSL_CERT_DIR` name, plus
  the PEM bundle in `tls.root_ca`. When the system store has no certificates, the
  Mozilla root bundle takes its place and the store logs a warning. In previous
  versions, setting `root_ca` replaced the system store, so a server signed by a
  system-trusted CA failed verification. If you used `root_ca` to trust only your
  private CA, the system roots are now trusted as well; set `SSL_CERT_FILE` to
  restrict trust for the whole process.

  A TLS connection no longer panics when the build also enables a connector that
  brings rustls's `aws-lc-rs` provider, such as the `s3` or `clickhouse` feature.

  A `root_ca`, `client_cert` or `client_key` file that cannot be read, a client
  certificate and key that do not match, and, when TLS is required, an unreadable
  system trust store now fail the first connection with a fatal error. In
  previous versions an unusable file was retried until the startup budget ran
  out.
  ([#636])
- **`NatsStore::watch` honours any key prefix** (`spate-coordination`)

  A watch on the NATS store delivers every key that starts with its prefix,
  including a prefix that ends partway through a dot-separated segment, such as
  `plan`. It also completes its snapshot at once when no live key has that prefix.
  In previous versions a prefix that did not end in `.` matched only the key equal
  to it, and a watch on a prefix with no live keys failed with "watch snapshot
  stalled" whenever the bucket held other keys. The coordinator watches every key,
  so a pipeline was not affected; code that calls the store's `watch` directly
  was.
  ([#805])
- **Breaking:** **Fatal operator errors and failed flushes** (`spate-core`)

  `spate_operator_errors_total{error_type="fatal"}` now counts fatal errors
  under the `component` label of the stage that stops the pipeline. Previously,
  the `fatal` and `retryable` series always reported zero; only `record_level`
  was updated. The fatal count covers `try_map` failures under
  `ErrorPolicy::Fail`, unmatched split records under `Fail`, and encoder errors
  under `Fail` or classified as `ErrorClass::Fatal`. Each stage instance counts
  at most one fatal error, so a stage's shared series counts how many pipeline
  threads encountered one.

  The metric no longer registers `error_type="retryable"`; queries selecting
  it now return no series. Sums over `spate_operator_errors_total` now include
  fatal errors, so review affected dashboards and recording rules.
  `spate_sink_errors_total` still reports all three error classes, and skipped
  encoder errors still count as `record_level` on the operator metric. Replace
  calls to `OperatorMetrics::errors` with `record_errors` or `fatal_error`, as
  appropriate.

  A failure in `RowEncoder::finish_chunk` now causes the run to fail, including
  during shutdown. Previously, the pipeline could report `Completed` and exit
  with code `0` despite leaving a batch unsent. Unsent records remain eligible
  for replay; the reported run status now reflects the failure.
  ([#353])
- **A rejected listing fails the S3 source at once** (`spate-s3`)

  The S3 source fails the pipeline on the first listing that the store answers
  with `401` or `403`, as it already did for an object read. The error names the
  status. In previous versions the planner retried such a listing on each replan
  tick and failed the pipeline only after eight consecutive failures. A wrong
  credential or a missing list permission took several replan intervals to
  report. Credentials that cannot be fetched, including a `401` or `403` from the
  credential endpoint, are still retried.
  ([#728])
- **A rejected TLS handshake fails the S3 source** (`spate-s3`)

  The S3 source fails the pipeline when the store or the credential endpoint
  rejects the TLS handshake. This covers a certificate that fails verification, an
  alert such as `HandshakeFailure` or `CertificateRequired`, and a server that
  shares no protocol version, cipher suite or other handshake parameter with the
  client. The error names the alert, the mismatch or the verification failure. In
  previous versions a listing was retried until the planner's budget of eight
  attempts ran out, and a read was retried until its split was quarantined. Other
  TLS failures, such as an `InternalError` alert, are still retried.
  ([#735])
- **Stricter JSON validation with simd** (`spate-json`)

  With the `simd` feature enabled, decoding now rejects a NUL byte after a number,
  underscore separators in numbers, and nesting deeper than 1024 levels.
  Earlier `simd-json` versions accepted these malformed numbers and enforced no
  nesting limit. These inputs produce a malformed decode error, so pipelines that
  accepted them may skip the affected payload or fail according to their
  configured error policy.
  ([#400])
- **Breaking:** **A sink failure names the sink and its error** (`spate-core`)

  When a failed sink batch stalls a partition past
  `checkpoint.stalled_fail_after`, the pipeline failure names each sink that
  abandoned a batch and the error that ended its latest one. The drained-exit
  failure of a bounded source does the same. The `abandoning sink batch` log
  line carries the sink and the reason. In previous versions the failure named
  only the partition, and the cause was only in an earlier `sink write failed`
  warning.

  Code that assembles a pipeline by hand must change. `SinkPool::spawn` takes the
  sink's name and a `SinkFailures` register after the pipeline name, and
  `SinkRuntime` has a `failures` field. Create one `SinkFailures`, pass a clone
  to every `SinkPool::spawn`, and put it in `SinkRuntime`. Pipelines built with
  `Pipeline` need no change.
  ([#721])
- **Split branches stop receiving records after a fatal error** (`spate-core`)

  Once a split-sink branch records a fatal error, the split now stops forwarding
  records from that payload to every branch. Previously, other branches could
  continue encoding records and sending chunks before the failure stopped the
  pipeline. The batch still fails and is eligible for replay, but its remaining
  records no longer cause additional writes through sibling branches.

  Those records no longer increase the split's `spate_operator_records_out_total`
  or a branch's `spate_operator_records_in_total`. They also cannot add fatal
  errors in other branches or count as unmatched records through
  `spate_operator_records_dropped_total{reason="unrouted"}` or the split's fatal
  error counter. The split's `spate_operator_records_in_total` still counts
  records it receives.
  ([#370])
- **The coordination store probe checks guarded delete** (`spate-coordination`)

  At startup, a `StoreCoordinator` checks that a delete carrying an expected
  revision loses at a stale revision and wins at the current one, in both
  keyspaces. A store that fails either check stops the start with a fatal error
  naming guarded delete. In previous versions the probe discarded the result of
  its delete, so a custom `CoordinationStore` whose `delete` ignored the expected
  revision started normally. Such a store could remove an assignment, lease or
  leadership record another instance had just rewritten. The NATS and in-memory
  stores pass the check and are unaffected.

  Each start probes under its own key, `_probe.{instance_id}.{nonce}`. Two live
  processes sharing an `instance_id` stop with the duplicate `instance_id` error.
  In previous versions they shared one probe key, and a start could instead fail
  with an error saying the store cannot host coordination. A start that dies
  mid-probe leaves its durable probe key behind, and the coordinator ignores it.
  ([#647])

### Security

- **Config errors no longer print the rejected value** (`spate-core`, `spate-clickhouse`)

  A config error names the field and the type it expected, and does not print the
  value it rejected. In previous versions a value of the wrong type appeared in
  the error message, for example ``invalid type: integer `918273645`, expected a
  string``. Because `${VAR}` interpolation runs before parsing, that value could
  be a secret. This applies to pipeline parse errors, connector config errors and
  the ClickHouse `compression` setting. An unknown enum value is also no longer
  repeated, so a typo reads as `unknown variant, expected …` and the field path
  shows where it is.
  ([#775])
- **Breaking:** **NATS `ws://` servers with TLS configured** (`spate-coordination`)

  `NatsStore::new` now returns a fatal error when `NatsConfig::tls` is set and a
  server in `servers` uses `ws://`. In previous versions this configuration was
  accepted, and the store connected to that server over a plain websocket, so
  credentials and coordination records were sent unencrypted. Change the server
  URL to `wss://`, or remove `tls` if the connection is not meant to use TLS.
  ([#756])
- **Config `Debug` output redacts credentials** (`spate-core`, `spate-avro`, `spate-clickhouse`, `spate-kafka`, `spate-coordination`, `spate-s3`)

  Formatting a config with `{:?}` renders every credential as `<redacted>`. In
  previous versions it printed the Avro registry password, the ClickHouse
  password and `settings` values, every `rdkafka:` value, and every value in a
  `PipelineConfig` connector section. URLs in the registry, ClickHouse replica
  and NATS server settings show `<redacted>` in place of userinfo and of any
  query or fragment. This applies to `Debug` output, ClickHouse startup error
  messages and the ClickHouse `replica` metric label. A dashboard that filters
  on a replica URL carrying userinfo or a query needs the redacted form.

  The public `spate_core::config::redact` module provides the same helpers for
  the `Debug` impl of a custom connector's config.
  ([#763])

### Contributors

- Marcus Kainth
- whiteye

[#322]: https://github.com/spate-etl/spate/pull/322
[#329]: https://github.com/spate-etl/spate/pull/329
[#336]: https://github.com/spate-etl/spate/pull/336
[#338]: https://github.com/spate-etl/spate/pull/338
[#343]: https://github.com/spate-etl/spate/pull/343
[#344]: https://github.com/spate-etl/spate/pull/344
[#349]: https://github.com/spate-etl/spate/pull/349
[#353]: https://github.com/spate-etl/spate/pull/353
[#367]: https://github.com/spate-etl/spate/pull/367
[#369]: https://github.com/spate-etl/spate/pull/369
[#370]: https://github.com/spate-etl/spate/pull/370
[#385]: https://github.com/spate-etl/spate/pull/385
[#400]: https://github.com/spate-etl/spate/pull/400
[#406]: https://github.com/spate-etl/spate/pull/406
[#407]: https://github.com/spate-etl/spate/pull/407
[#411]: https://github.com/spate-etl/spate/pull/411
[#413]: https://github.com/spate-etl/spate/pull/413
[#486]: https://github.com/spate-etl/spate/pull/486
[#491]: https://github.com/spate-etl/spate/pull/491
[#540]: https://github.com/spate-etl/spate/pull/540
[#542]: https://github.com/spate-etl/spate/pull/542
[#570]: https://github.com/spate-etl/spate/pull/570
[#572]: https://github.com/spate-etl/spate/pull/572
[#591]: https://github.com/spate-etl/spate/pull/591
[#607]: https://github.com/spate-etl/spate/pull/607
[#616]: https://github.com/spate-etl/spate/pull/616
[#618]: https://github.com/spate-etl/spate/pull/618
[#621]: https://github.com/spate-etl/spate/pull/621
[#626]: https://github.com/spate-etl/spate/pull/626
[#630]: https://github.com/spate-etl/spate/pull/630
[#635]: https://github.com/spate-etl/spate/pull/635
[#636]: https://github.com/spate-etl/spate/pull/636
[#647]: https://github.com/spate-etl/spate/pull/647
[#650]: https://github.com/spate-etl/spate/pull/650
[#660]: https://github.com/spate-etl/spate/pull/660
[#665]: https://github.com/spate-etl/spate/pull/665
[#666]: https://github.com/spate-etl/spate/pull/666
[#669]: https://github.com/spate-etl/spate/pull/669
[#670]: https://github.com/spate-etl/spate/pull/670
[#696]: https://github.com/spate-etl/spate/pull/696
[#702]: https://github.com/spate-etl/spate/pull/702
[#708]: https://github.com/spate-etl/spate/pull/708
[#720]: https://github.com/spate-etl/spate/pull/720
[#721]: https://github.com/spate-etl/spate/pull/721
[#722]: https://github.com/spate-etl/spate/pull/722
[#725]: https://github.com/spate-etl/spate/pull/725
[#726]: https://github.com/spate-etl/spate/pull/726
[#728]: https://github.com/spate-etl/spate/pull/728
[#729]: https://github.com/spate-etl/spate/pull/729
[#733]: https://github.com/spate-etl/spate/pull/733
[#734]: https://github.com/spate-etl/spate/pull/734
[#735]: https://github.com/spate-etl/spate/pull/735
[#756]: https://github.com/spate-etl/spate/pull/756
[#757]: https://github.com/spate-etl/spate/pull/757
[#760]: https://github.com/spate-etl/spate/pull/760
[#762]: https://github.com/spate-etl/spate/pull/762
[#763]: https://github.com/spate-etl/spate/pull/763
[#768]: https://github.com/spate-etl/spate/pull/768
[#772]: https://github.com/spate-etl/spate/pull/772
[#773]: https://github.com/spate-etl/spate/pull/773
[#775]: https://github.com/spate-etl/spate/pull/775
[#782]: https://github.com/spate-etl/spate/pull/782
[#786]: https://github.com/spate-etl/spate/pull/786
[#791]: https://github.com/spate-etl/spate/pull/791
[#792]: https://github.com/spate-etl/spate/pull/792
[#796]: https://github.com/spate-etl/spate/pull/796
[#805]: https://github.com/spate-etl/spate/pull/805
[#809]: https://github.com/spate-etl/spate/pull/809
[#810]: https://github.com/spate-etl/spate/pull/810
[#811]: https://github.com/spate-etl/spate/pull/811
[#812]: https://github.com/spate-etl/spate/pull/812
[#821]: https://github.com/spate-etl/spate/pull/821
[#856]: https://github.com/spate-etl/spate/pull/856
[#858]: https://github.com/spate-etl/spate/pull/858
[#861]: https://github.com/spate-etl/spate/pull/861
[#862]: https://github.com/spate-etl/spate/pull/862
[#868]: https://github.com/spate-etl/spate/pull/868
[#871]: https://github.com/spate-etl/spate/pull/871
[#872]: https://github.com/spate-etl/spate/pull/872
[#873]: https://github.com/spate-etl/spate/pull/873
[#884]: https://github.com/spate-etl/spate/pull/884
[#887]: https://github.com/spate-etl/spate/pull/887
[#888]: https://github.com/spate-etl/spate/pull/888
[#896]: https://github.com/spate-etl/spate/pull/896
[#897]: https://github.com/spate-etl/spate/pull/897
[#898]: https://github.com/spate-etl/spate/pull/898
[#901]: https://github.com/spate-etl/spate/pull/901
[#903]: https://github.com/spate-etl/spate/pull/903
[#905]: https://github.com/spate-etl/spate/pull/905
[#906]: https://github.com/spate-etl/spate/pull/906
[#915]: https://github.com/spate-etl/spate/pull/915
[#917]: https://github.com/spate-etl/spate/pull/917
[#919]: https://github.com/spate-etl/spate/pull/919
[#920]: https://github.com/spate-etl/spate/pull/920
[#921]: https://github.com/spate-etl/spate/pull/921
[#927]: https://github.com/spate-etl/spate/pull/927
[#934]: https://github.com/spate-etl/spate/pull/934
[#935]: https://github.com/spate-etl/spate/pull/935
[#942]: https://github.com/spate-etl/spate/pull/942
[#943]: https://github.com/spate-etl/spate/pull/943
[#948]: https://github.com/spate-etl/spate/pull/948
[#950]: https://github.com/spate-etl/spate/pull/950
[#951]: https://github.com/spate-etl/spate/pull/951
[#954]: https://github.com/spate-etl/spate/pull/954
[#955]: https://github.com/spate-etl/spate/pull/955
[#958]: https://github.com/spate-etl/spate/pull/958
[#961]: https://github.com/spate-etl/spate/pull/961
[#965]: https://github.com/spate-etl/spate/pull/965
[#966]: https://github.com/spate-etl/spate/pull/966
[#968]: https://github.com/spate-etl/spate/pull/968
[#969]: https://github.com/spate-etl/spate/pull/969
[#977]: https://github.com/spate-etl/spate/pull/977
[#982]: https://github.com/spate-etl/spate/pull/982
[#994]: https://github.com/spate-etl/spate/pull/994
[#996]: https://github.com/spate-etl/spate/pull/996
[#1026]: https://github.com/spate-etl/spate/pull/1026
[#1047]: https://github.com/spate-etl/spate/pull/1047
[#1071]: https://github.com/spate-etl/spate/pull/1071
[#1088]: https://github.com/spate-etl/spate/pull/1088
[#1109]: https://github.com/spate-etl/spate/pull/1109
[#1111]: https://github.com/spate-etl/spate/pull/1111

## [0.2.0] — 2026-08-22

### Added

- **A deadline for a member that never gets its partitions back**
  (`spate-kafka`) — the Kafka source's `assignment_timeout` (default `5m`, `0s`
  disables it) reports a fatal error once the member has held no partitions for
  that long, so a pipeline whose group stops re-forming exits and is restarted
  with a fresh consumer instead of idling at zero ingest while lag climbs. The
  deadline counts from the moment ownership is released, and any accepted
  assignment clears it, an empty one included, so a member in a group with more
  members than partitions keeps running. `startup_timeout` still covers the
  window before the first assignment.
  ([#291])
- **Typed Avro datum decoding** (`spate-avro`) — `AvroDeserializerBuilder::build_datum`
  and `build_serde_datum` return an `AvroDatumDeserializer` that decodes a datum
  straight into a typed record in a single pass, rather than materializing a
  dynamic `Value` first. Reach for it when the record shape is known at compile
  time; the `Value`-based path is unchanged and remains the one to use when it is
  not. ([#31])
- **Synthetic data source** (`spate-datagen`, `spate` feature `datagen`) — a
  built-in storefront dataset of orders, payments and refunds, so a pipeline runs
  with no broker, bucket or coordination store. Each lane owns a disjoint slice
  of the order-id space and its own bounded ring of open orders, so a payment
  always references an order on the same partition at a lower offset with no
  coordination on the record path. `count` drains the pipeline to a clean exit;
  `tick_interval: 0s` runs unthrottled. It keeps no durable progress — a restart
  regenerates the whole stream — and is a demo and test source, not a production
  one.
  ([#146])
- **Nameable `map_rec` bounds** (`spate-core`) — `MapFn` and `TryMapFn`, the two
  traits that carry the bound on `ChainBuilder::map_rec` and `try_map_rec`, are
  exported from `spate_core::ops` (`spate::ops` on the facade). A record family
  that borrows the source buffer transforms through those two methods. Naming
  the bound is what a helper generic over one stage needs.
  ([#272])

### Changed

- **Breaking:** **The admin server has its own `admin:` section** (`spate-core`)
  — `metrics.listen` moves to `admin.listen`, and `MetricsSettings::listen` is
  gone. One server carries `/metrics`, `/healthz` and `/readyz`, so its address
  belongs beside neither the exporter that supplies one of them nor the probes
  that need no exporter at all. `admin: { listen: none }` is new and runs no
  server, which is what lets two pipelines share a host without one of them
  naming a port it never wanted. A file still carrying `metrics.listen` is
  rejected at load, naming the key.

  Three further breaks for anyone below the YAML layer: `PipelineConfig` gains a
  public `admin` field, so an exhaustive struct literal needs `..Default::default()`
  or the new field; `AdminServer::bind` takes `Option<RenderFn>`, where `None`
  serves the probes without `/metrics`; and `MetricsHandle::exports()` is new,
  reporting whether a handle has an exposition to render.
  ([#191])
- **Breaking:** **`apache-avro` moves to 0.22** (`spate-avro`, `spate-datagen`).
  The schema parser is stricter — duplicate union members, duplicate field names,
  duplicate enum symbols, a `record`/`enum`/`fixed` used as a type name, and an
  out-of-range decimal precision are all rejected where 0.21 accepted them — so a
  schema running today can stop compiling on upgrade, surfacing as
  `SchemaUnavailable` per record for a registry id and at build time for a fixed
  schema.

  A `uuid` logical type now carries its backing. A 16-byte `fixed` backing
  decoded to nothing usable and decodes correctly now; a `bytes` backing was not
  recognized as a `uuid` at all, so such a field moves from `AvroValue::Bytes` to
  `AvroValue::Uuid` and a borrowed `&[u8]` target for it stops decoding.
  `AvroValue` is a re-export of `apache_avro::types::Value`, so the
  dynamically-typed path takes that crate's own breaking changes with this bump;
  the typed paths do not.
  ([#248])
- **Writer-schema resolution held across payloads** (`spate-avro`) — `build_value()`
  and `build_serde::<T>()` rebuild the schema's named-type lookup once per writer
  schema id instead of once per record, keeping a reader per id and reusing it. On
  a cross-framework rig whose payloads each carry one record, that is worth 6.9% of
  end-to-end throughput and 4.8% of per-row CPU. A payload carrying a batch
  amortizes the work across its rows already and does not move. Each chain lane
  keeps up to 64 readers and displaces one to admit another, so a stream carrying
  more schema ids than that still decodes and still costs bounded memory.

  `build_datum()` and `build_serde_datum::<T>()` never went through that decoder
  and are unchanged — they remain the throughput path by a wide margin, and are
  still the answer if Avro decode is what bounds your pipeline.
  ([#253])
- **Breaking:** **`breaker.open_for` is validated at load** (`spate-core`,
  `spate-kafka`, `spate-clickhouse`). `breaker.open_for: 0s`, and any value above a
  year, now fail startup. Both previously loaded and ran degenerately — a zero
  quarantine re-probed on the very next check — because the connectors validated
  only `failure_threshold` and `half_open_probes`. A pipeline relying on either has
  to set a real duration.

  `half_open_probes: 0` is unaffected in practice: both connectors already rejected
  it, and what changes is the framework's own normalization of it. The rules now
  live on `BreakerConfig::validate` beside `RetryConfig::validate`, with
  `BreakerConfig::MAX_OPEN_FOR` as the bound and `BreakerConfigError` naming the
  failure — `open_for` is stamped into a deadline, and `Instant + Duration` panics
  rather than saturating, so it needed a load-time limit it had nowhere. ([#35])
- **Breaking:** **The coordination-seam example is `custom_coordinated_source`**
  (`spate`) — the `coordinated_pipeline` example target is gone; run it as
  `cargo run -p spate --features coordination --example custom_coordinated_source`.
  The name says what the example is for: writing a coordination-aware source from
  scratch, as distinct from `s3_coordinated_backfill`, which consumes coordination
  through a connector that already implements it.
  ([`d3eb4a9`](https://github.com/spate-etl/spate/commit/d3eb4a9b76950ccd5c61b12bc6cf3a83bd7a793c))
- **Breaking:** **The JSON example is `json_skip_bad_records`** (`spate`) — the
  `json_ndjson_memory` example target is gone; run it as
  `cargo run -p spate --features json --example json_skip_bad_records`. The name
  says what the example teaches — a malformed record is skipped and counted in
  `spate_json_deser_records_dropped_total` rather than stopping the pipeline —
  instead of the NDJSON-in-memory plumbing it happens to use to show it.
  ([`4338fc5`](https://github.com/spate-etl/spate/commit/4338fc507ed235228d9f3fc517a50caa326f6769))
- **Breaking:** **Connector, sink-pool and coordination configuration structs are
  `#[non_exhaustive]`** (`spate-core`, `spate-kafka`, `spate-clickhouse`,
  `spate-s3`, `spate-coordination`) — from outside the defining crate a struct
  literal, a functional update (`..Default::default()`) and an exhaustive pattern
  all stop compiling. Programmatic assembly starts from `new` where a field has no
  default (`KafkaSourceConfig`, `KafkaSinkConfig`, `ClickHouseSinkConfig`,
  `ShardConfig`, `DistributedCheckSection`, `S3SourceConfig`, and `SinkPoolConfig`
  over its four sections) and from `default()` where every field has one
  (`BatchConfig`, `InflightConfig`, `RetryConfig`, `BreakerConfig`,
  `TimeoutSection`, `CoordinationConfig`), then assigns the fields it wants, which
  stay public. Both sink `Compression` enums, and ClickHouse's `Format` and
  `SchemaValidation`, are sealed too, so a `match` over one needs a wildcard arm.
  Loading a pipeline from YAML is unaffected, and a knob or a codec added after
  this ships in an additive release.
  ([#266])
- **Breaking:** **The framework configuration sections are `#[non_exhaustive]`**
  (`spate-core`) — `PipelineConfig`, `PipelineSection`, `CheckpointSection`,
  `BackpressureSection`, `AdminSection` and `MetricsSection` join the connector
  configs sealed before them, so from outside the crate a struct literal, a
  functional update (`..Default::default()`) and an exhaustive pattern all stop
  compiling. A config built in code starts from `PipelineConfig::new(pipeline,
  source, sink)`, or `PipelineConfig::new_multi_sink(pipeline, source, sinks)`
  for a `sinks:` map, with the `pipeline` section from
  `PipelineSection::new(name)`, the four optional sections from `default()` and a
  deserializer from `PipelineConfig::with_deserializer`, then assigns the fields
  it wants, which stay public. Each of those entry points tags the component it
  takes with its section, so a bad connector body reports the same
  `source.<type>.<key>` error path it reports when the config was loaded from
  YAML. Loading a pipeline from YAML is unaffected, and a section or a key added
  after this ships arrives in an additive release.
  ([#284])
- **Breaking:** **`startup_timeout: 0s` disables the startup deadline**
  (`spate-kafka`) — a zero there leaves the Kafka source waiting for its first
  partition assignment for as long as the group takes, which is what
  `assignment_timeout: 0s` already means for a member that loses one. It
  previously failed the pipeline on the first poll, before any broker could
  answer. The two deadlines are one mechanism with two windows: the wait runs
  from `open` under `startup_timeout`, and from every later loss of the last
  partitions under `assignment_timeout`.
  ([#292])

### Fixed

- **`metrics.exporter: none` no longer takes a port it cannot use**
  (`spate-core`) — the admin server was bound unconditionally, so a pipeline
  configured for no metrics still occupied `0.0.0.0:9090`, and a second one on
  the same host failed to start with an I/O error rather than a message about
  the address. The bind follows `admin.listen`, and a failure to take an address
  reports that address as `StartError::AdminBind`.

  `/metrics` answers 404 where the pipeline has no exposition of its own to
  render, rather than 200 with an empty body — which reads to a scraper as a
  healthy target delivering nothing. That covers `exporter: none` and equally a
  recorder another library installed first, where the pipeline records into that
  recorder and cannot render it.
  ([#191])
- **An out-of-range narrowing Avro promotion is rejected instead of truncating
  silently** (`spate-avro`). A `reader_schema` declaring `int` for a field a
  writer wrote as `long` used to wrap the value: a quantity of `5_000_000_000`
  was delivered as `705_032_704`, with no error, nothing logged and no metric
  moved. The record now fails to decode and takes the deserializer's
  `ErrorPolicy` — dropped and counted on
  `spate_deser_records_dropped_total{reason="skip_policy"}` under `Skip`, fatal
  under `Fail`. A pipeline quietly writing wrong numbers starts reporting them
  instead.

  Only the range is checked, not the direction: a `long` that fits the reader's
  `int` still resolves, `double`→`float` is not checked at all and saturates to
  infinity, and `long`→`float`/`double` loses precision. The Avro connector page
  carries the table.
  ([#248])
- **A sink shard waiting for a circuit-breaker probe no longer consumes its retry
  ladder** (`spate-core`). With every replica half-open and its probe budget spent,
  the write loop fell back to the retry backoff — advancing the ladder while
  publishing no backoff gauge and incrementing no `spate_sink_retries_total`, so
  two batches contending for one probe ended up on different steps for reasons no
  metric explained. The wait now selects on a breaker wake alongside any real probe
  deadline. Reachable on the defaults, where `half_open_probes: 1` and
  `inflight.max_per_shard: 2` put two batches in exactly that contention. ([#34])
- **Coordinator links count toward broker health** (`spate-kafka`) — the
  `spate_kafka_source_broker_up` and `spate_kafka_sink_broker_up` gauges report a
  broker as up while any connection to it is up, including a logical coordinator
  link. A broker serving only as group coordinator previously rendered 0 for the
  life of the process — even while commits flowed through it — because the client
  never reopens a regular connection it has no fetch-reason for, so brokers-up
  panels undercounted after any coordinator-broker outage. ([#197])
- **The `clickhouse_aggregating_mv` example builds on default features**
  (`spate`) — it needs the `clickhouse` feature but declared no
  `required-features`, so `cargo build --examples` against a default-feature
  checkout failed to resolve `spate::clickhouse`. The example now carries a
  `[[example]]` entry gating it, and is built when the feature is enabled rather
  than always attempted.
  ([#137])
- **A peer joining says so, rather than reading as a fault**
  (`spate-coordination`) — an instance's startup probe writes and deletes a key
  in the durable keyspace every peer is already watching, and each of those
  deletes was reported as `durable record deleted externally`, the wording
  reserved for a record vanishing from under the coordinator. The probe key is
  recognized for what it is; a durable record deleted by something outside the
  process still warns.

  Fleet membership is on the log as well as in
  `spate_coordination_live_workers`: `peer joined` and `peer left` on every
  worker with the resulting live count, and `assignment published` on whichever
  worker holds leadership, once per rebalance rather than once per completed
  split. `split claimed`, `drain started` and `drain finished` sit a level below
  at `RUST_LOG=info,spate_coordination=debug`, and `spate_core::telemetry`
  states the level convention the rest of the framework is written to.
  ([#192])
- **A refused resume hands the split back** (`spate-core`) — a coordinated
  source that rejected carried progress from `SplitSource::validate_resume` had
  its gain discarded while the backend kept the lease renewed, so the split was
  held by an instance that never read it and never handed it back. A bounded job
  missing a split that way reaches neither `AllComplete` nor `Stalled`: it waits
  on work nobody is doing. The driver reports a rejected gain to the coordinator
  as poison, which consumes one delivery attempt, releases the lease for a peer,
  and quarantines the split at the attempt cap; a report the backend refuses is
  re-offered until it lands, which `spate_coordination_split_failures_total`
  counts. A rejection also stops discarding the coordination events polled
  alongside it, and a fatal rejection is no longer masked by a retryable one
  raised earlier in the same batch.

  Class a rejection `ErrorClass::Fatal` to end the run, as before. Any other
  class leaves the split to the coordinator and the pipeline keeps going, which
  is what that class always claimed to do.
  ([#193])
- **`validate_schema: full` checks a decimal wrapper's scale** (`spate-clickhouse`)
  — a `Decimal64<4>` field against a `Decimal(18, 2)` column was accepted, because
  the check compared only the wrapper's integer width against the column's
  precision. The widths agree, the insert succeeds, and every row lands 100× too
  large. The decimal wrappers now serialize under a name carrying their scale, so
  a disagreement fails fatally on the first record, before anything is inserted. A
  plain integer field declares no scale and still passes any decimal column of the
  matching width.
  ([#277])
- **`cargo test` compiles without `--all-features`** (`spate`) — the
  `e2e_drain_outage` target was undeclared, so it carried no `required-features`
  and failed on `spate::avro`, `spate::clickhouse` and `spate::kafka` under any
  smaller feature set. Its stanza declares `full`.
  ([#236])
- **A sink shard can no longer be left unwritable by a writer that panicked
  mid-probe** (`spate-core`). A replica's half-open probe budget was returned only
  by leaving `HalfOpen`, so a panic during a probe consumed the slot permanently
  and pinned the replica half-open for the life of the process — every later batch
  for that shard had nowhere to go. Picks now report whether they spent a slot, and
  the write task holds a guard that returns it if no outcome is ever reported. A
  related case let a slot released against an already-ended half-open run credit
  the current one, admitting `half_open_probes + 1` concurrent writes to the
  endpoint the breaker exists to shield; a release naming a run that has ended is
  now discarded. Both are reachable on the default `inflight.max_per_shard: 2`.
  ([#34])
- **A flattened `Nested` column can be written** (`spate-clickhouse`) — under
  ClickHouse's default `flatten_nested = 1` a `Nested` column is stored as
  parallel `outer.inner` columns, and naming one in `columns:` failed the sink's
  identifier check, which rejected any name containing a dot. There was no way
  around it, so a table with a `Nested` column could not be written in either
  format. A column name may now be a dotted path of identifiers. The check is
  otherwise unchanged: a backtick, a space and everything else are still
  rejected, so the name cannot escape its backtick quoting.
  ([#278])
- **`checkpoint.max_pending_batches` is a hard bound** (`spate-core`) — the
  per-partition pending-batch limit is enforced at the poll boundary: a
  partition at the ceiling has its lanes skipped until acknowledgments retire
  batches, so `spate_checkpoint_pending_batches` can no longer overshoot the
  configured value. Enforcement previously ran only on the commit tick, letting
  pending exceed the limit by fetch-rate × `checkpoint.interval` per partition —
  orders of magnitude under a post-rebalance replay. The ceiling is now
  per-partition in effect as well as in name: one partition at its limit no
  longer pauses its siblings, and a partition stalled behind a failed batch
  accumulates at most the configured replay before `stalled_fail_after` fails
  the pipeline. ([#200])
- **Rebalance errors no longer wedge the consumer** (`spate-kafka`) — a rebalance
  event that is neither an assignment nor a revocation is answered with
  `unassign`, as the client library's callback contract requires, instead of only
  being recorded. A member that received one previously stayed mid-rebalance for
  the life of the process — no rejoin, no fresh assignment, commits fenced —
  until a restart. The error is now classified like every other consumer error,
  so an authorization failure fails the pipeline fast while transient rebalance
  codes retry, and the affected lanes are drained through the ordinary
  revocation choreography first; their uncommitted work replays. A warning is
  also logged when rebalance events queue faster than they complete. ([#198])

### Contributors

- Marcus Kainth

[#31]: https://github.com/spate-etl/spate/pull/31
[#34]: https://github.com/spate-etl/spate/pull/34
[#35]: https://github.com/spate-etl/spate/pull/35
[#137]: https://github.com/spate-etl/spate/pull/137
[#146]: https://github.com/spate-etl/spate/pull/146
[#191]: https://github.com/spate-etl/spate/pull/191
[#192]: https://github.com/spate-etl/spate/pull/192
[#193]: https://github.com/spate-etl/spate/pull/193
[#197]: https://github.com/spate-etl/spate/pull/197
[#198]: https://github.com/spate-etl/spate/pull/198
[#200]: https://github.com/spate-etl/spate/pull/200
[#236]: https://github.com/spate-etl/spate/pull/236
[#248]: https://github.com/spate-etl/spate/pull/248
[#253]: https://github.com/spate-etl/spate/pull/253
[#266]: https://github.com/spate-etl/spate/pull/266
[#272]: https://github.com/spate-etl/spate/pull/272
[#277]: https://github.com/spate-etl/spate/pull/277
[#278]: https://github.com/spate-etl/spate/pull/278
[#284]: https://github.com/spate-etl/spate/pull/284
[#291]: https://github.com/spate-etl/spate/pull/291
[#292]: https://github.com/spate-etl/spate/pull/292

## [0.1.0] — 2026-07-27

First public release.

### Added

- **The engine** (`spate-core`) — an operator chain you write in Rust that
  compiles to a single monomorphized loop over zero-copy borrowed records, on
  CPU-pinned processing threads. Checkpoint-driven source commits with
  per-partition contiguity watermarks, sharded and replicated asynchronous
  sinks, backpressure that never blocks a source poll, YAML configuration with
  opaque per-connector sections, and a Prometheus exposition with an admin
  endpoint.
- **Kafka** (`spate-kafka`) — source and producer sink on `rdkafka`. One
  consumer per process, partitions fanned across pipeline threads as zero-copy
  lanes; offsets stored as watermarks advance and committed on an interval.
  Optional TLS and SASL behind a feature that vendors OpenSSL.
- **ClickHouse** (`spate-clickhouse`) — sink with both Native and RowBinary
  encoders, one deduplication-tokened `INSERT` per batch, replica rotation, and
  shard affinity for `Distributed` tables.
- **Object storage** (`spate-s3`) — coordinated backfill source. A leader plans
  a prefix into weighted splits; workers lease them with fenced per-split
  progress, resume is drift-checked against ETag pins, and the job terminates
  itself when the plan completes.
- **Formats** — Avro (`spate-avro`, Confluent wire format with a
  non-blocking schema-registry client) and JSON (`spate-json`, single, NDJSON
  and array framings, with an optional SIMD backend).
- **Coordination** (`spate-coordination`) — leader-computed sticky assignment
  over a pluggable store, with an in-memory backend and a NATS JetStream KV
  one. Cooperative drain on revocation, forced release behind a deadline so one
  wedged drain cannot pin a rebalance open.
- **Testing** (`spate-test`) — in-memory sources and sinks with scripting
  handles, so a pipeline can be tested with no infrastructure at all.

### Delivery semantics

At-least-once. A source watermark is never committed past unacknowledged data,
including across rebalances and shutdown. Records that fail are skipped or fail
the pipeline — there is no policy that drops one without counting it.

Duplicates remain possible after a crash: replay re-batches with new
boundaries, so rows can land twice. Design target tables to tolerate that.

### Known limitations

- Pre-1.0. The API will change, and a breaking change ships in a minor bump.
- Object-storage enumeration is a single listing pass; very large prefixes
  without an inventory feed are the case to watch.
- Connector configuration structs are not yet `#[non_exhaustive]`, so adding a
  field is a breaking change until they are.

[Unreleased]: https://github.com/spate-etl/spate/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/spate-etl/spate/releases/tag/v0.6.0
[0.5.0]: https://github.com/spate-etl/spate/releases/tag/v0.5.0
[0.4.0]: https://github.com/spate-etl/spate/releases/tag/v0.4.0
[0.3.0]: https://github.com/spate-etl/spate/releases/tag/v0.3.0
[0.2.0]: https://github.com/spate-etl/spate/releases/tag/v0.2.0
[0.1.0]: https://github.com/spate-etl/spate/releases/tag/v0.1.0
