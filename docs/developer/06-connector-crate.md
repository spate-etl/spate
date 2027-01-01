---
description: "Conventions for a connector's public surface and errors, and what its crate carries: manifest, tests, container suites, benches, fuzz targets and docs page."
---

# Adding a connector crate

A connector crate ships a source, a sink, a format or a feed backend, or several of them, behind a feature of the `spate` crate.
The first part of this page gives the conventions for its public surface and its errors, so a user meets the same shapes in every connector.
The second part covers what the crate carries beyond its `src/`.

Each convention states what to do, then why, then code that follows it where some does.
A **Checked by** line names the test, lint or compiler check that fails when a change breaks the convention, and what is left to review.
A convention with no such line is checked by review, and by any command that its text names.

Some shipped code departs from a convention.
The convention then lists the departures under **Departs:**, with the issue that brings them in line.
New code follows the convention, never the departure.

These conventions are for the connectors this repository ships.
A user writing a connector in their own application needs only the contracts in [Extending](../user/06-extending/README.mdx).

## Shape its public surface

### Name the role and its config for the connector

Name the role type `<Vendor><Role>` and its config `<Vendor><Role>Config`, such as `KafkaSource` and `KafkaSourceConfig`, or `ClickHouseSink` and `ClickHouseSinkConfig`.
The config has one exception: a crate with one connector per backend, where every backend's role reads the same section body.
That crate declares one config named for its sources, and each backend's role takes it, as `S3Source` takes `ObjectSourceConfig`.

**Why:** an application imports from several connectors, and the vendor in each name keeps the imports apart.
The name also stays clear of the core trait it implements, such as `Source` or `Feed`.
A config that backends share declares its fields once, so a pipeline that moves to another store keeps its config type.

**Follow:** [`crates/spate-kafka/src/lib.rs`](repo:crates/spate-kafka/src/lib.rs).

### Name every exported config type for the connector

Start the name of every public config type a connector exports with the connector's name, nested types included, such as `JsonFraming` and `AvroMode`.
The rule covers the types a connector declares.
In a crate with one connector per backend, a config type every backend shares starts with the name the crate gives its sources, as `ObjectCompression` does.

**Why:** two connectors can then both export a `Compression` or a `Format`, and an application that imports from both needs no aliases.
A datagen `Clock` would otherwise share its name with core's `Clock` trait.

**Follow:** `JsonFraming` in [`crates/spate-json/src/config.rs`](repo:crates/spate-json/src/config.rs).

**Departs:** spate-avro's `SchemaRegistryStoreConfig`, a registry's connection that a Protobuf format will read too.
It moves with the registry client, which [#1186](https://github.com/spate-etl/spate/issues/1186) extracts into a crate both formats share.

### Name each type a role uses for the trait it implements

Name an encoder, writer, lane, batch, framer or router `<Vendor><Variant><Noun>`.
The noun is the last word of the trait it implements, such as `ClickHouseFormatEncoder` for a `ChunkEncoder` or `KafkaLane` for a `SourceLane`.
The variant names what sets the type apart, such as its format or its shard placement, as in `ClickHouseDistributedRouter`.
A connector with one implementor of a trait may leave the variant out, as `KafkaWriter` does.
A role type keeps its `<Vendor><Role>` name, so `ClickHouseSink` stays as it is although it implements `SinkBundle`.
In a crate with one connector per backend, a type the backends share takes the crate's name for its sources in place of the vendor, as `ObjectLane` and `ObjectBatch` do.

**Why:** the vendor keeps one connector's types apart from another's in an application's imports.
The variant tells two implementors of one trait apart, as `ClickHouseRowBinaryEncoder` and `ClickHouseNativeEncoder` are told apart.
The trait's last word keeps the name short, and it matches how the workspace already names these types.

**Follow:** [`crates/spate-kafka/src/sink/encoder.rs`](repo:crates/spate-kafka/src/sink/encoder.rs).

### Suffix a config `Config` and a nested block `Section`

Name the type a component is built from `*Config`, and a block nested inside a YAML section `*Section`, such as core's `CheckpointSection`.

**Why:** a reader then knows from the name whether a type builds a component or is one part of another config.

**Follow:** `CheckpointSection` in [`crates/spate-core/src/config/mod.rs`](repo:crates/spate-core/src/config/mod.rs).

### Export every type a role's user names from the crate root

Export from the crate root every public type that the connector declares and a user of a role names.
These are the role type, its config, every nested config type, and any type a constructor returns.
A type the connector takes from another Spate crate keeps that crate's path, and the connector does not re-export it.
The spate-sqs crate exports `SqsFeed`, `SqsFeedConfig` and `SqsStoreConfig` from its root.

In a crate with one connector per backend, each backend is behind a feature named for it.
The crate exports each backend's types from a public module of the same name, and its root names no backend.
The types every backend shares are exported from the crate root, once.
The `s3` module of spate-object-store exports `S3Source` and `S3StoreConfig`, and its root exports `ObjectSourceConfig`, `ObjectLane` and `ObjectBatch`.

The connector also exports the items of a crate that exists only to serve it, as spate-clickhouse exports the `ClickHouseRow` derive from spate-clickhouse-derive.
Hidden items, such as the client builder at spate-object-store's root, are outside this rule, because no user names them.

Keep the crate's modules private, so each type has one path.
The facade is the exception for a crate with a module per backend.
It re-exports the backend's module and the whole crate, so `S3Source` is reachable through `spate::s3` and `spate::object_store::s3`.
Name a backend's role through its module at the facade root, such as `spate::s3::S3Source`.
A module a user names in an attribute stays public, as `spate_clickhouse::serde` does for `#[serde(with = "spate_clickhouse::serde::ipv4")]`.
A `#[doc(hidden)]` module that serves tests or benches, such as `testing`, is not part of this surface.

**Why:** a user then reaches every type a connector declares through the connector's root, such as `spate::kafka::`.
In a crate with a module per backend, a pipeline that moves to another backend changes the role it imports and keeps the shared types' imports.
The connector's name on each nested type keeps two roots from colliding.
If two connectors re-export one shared type, an application that imports it from both fails to compile.
The type's own crate already reaches it from every connector.

**Follow:** [`crates/spate-object-store/src/lib.rs`](repo:crates/spate-object-store/src/lib.rs) and [`crates/spate-object-store/src/s3.rs`](repo:crates/spate-object-store/src/s3.rs).

**Checked by:** the `unreachable_pub` and `unnameable_types` lints for a public type left in a private module, and review for a public module.

### Build each role through a fallible `new` and `from_component_config`

Give each role type two constructors.
The `new` constructor takes its config, calls the config's public `validate`, and returns `Result<Self, ConfigError>`.
The `from_component_config` constructor takes the role's YAML section, parses the config and goes through the same checks.
It decodes the section with `ComponentConfig::deserialize_kind` and the role's component type, so a section that names another component fails at its path.
A role that needs the I/O runtime borrows its handle in both, as `io: &tokio::runtime::Handle`, the way `S3Source::new` does.

Some roles need I/O before they can run, such as the ClickHouse sink, which reads its table schema.
Unless it is a feed backend, such a role builds in two steps.
Its two constructors return a builder, and the builder's `connect` does the I/O and returns the role, as `ClickHouseSinkBuilder::connect` does.

A feed backend builds from the pipeline's `feed:` section, so it has no `from_component_config`.
Its config's `from_section` decodes the section and refuses the keys beside the body that the backend cannot honor.
The feed's `connect` takes the config, its store and the I/O runtime's handle, calls `validate` on both and does the I/O, as `SqsFeed::connect` does.
The feed's `from_section` reads the section and the store the section names, and connects through them, as `SqsFeed::from_section` does.
A feed with no config and no I/O builds through `from_section` on the feed itself, as `MemoryFeed` does.

**Why:** an application that builds a pipeline in code and one that reads YAML reach the same type and the same checks.
An invalid config fails at construction as a `ConfigError`, and never later as text inside a start error.
The program picks the role and hands it a section, and nothing else compares the two.
The role's constructor is therefore the one place that can refuse a section written for another component.

**Follow:** [`crates/spate-kafka/src/sink/config.rs`](repo:crates/spate-kafka/src/sink/config.rs), and [`crates/spate-sqs/src/config.rs`](repo:crates/spate-sqs/src/config.rs) for a feed backend.

### Give a format a config and a hub

Name a format's config `<Format>FormatConfig` and the type built from it `<Format>Format`, such as `CsvFormatConfig` and `CsvFormat`.
The format type is a hub: it hands out each part that reads its section, from a method named for the part.
Examples are `serde_deserializer::<T>()`, `row_deserializer()`, `framer_factory(max_record_bytes)` and `encoder::<F>()`.
Build it through `new` and `from_component_config`, as a role is built.
If the default config passes `validate`, the hub also implements `Default`.

Decode the section with `ComponentConfig::deserialize_kind` and the format's key, so a section written for another format is refused.
Start a section's errors at its `ComponentConfig::path`, such as `deserializer.csv` or `sinks.out.encoder.csv`.
A config built in code, from `new`, `validate` or `Default`, sits in no section.
Start its errors at `SectionPath::unplaced` and the format's key, such as `csv.delimiter`.

When one deserializer type serves several section keys, as `CsvSerdeDeserializer` serves `csv:` and `tsv:`, give each key its own config and hub.
Let the hubs share one inner type.

A format that writes hands out its `PayloadEncoder` from `encoder::<F>()`, which returns `Result<_, ConfigError>`.
When a key that only reading uses is set away from its default, `encoder()` refuses it through `SectionPath::read_only`.
The path is the section's, or the unplaced one for a format built in code.
A reading setting made in code, such as framing, does not change what the encoder writes.

A format that frames a byte stream hands out its framer only from `framer_factory(max_record_bytes)`.
The method returns a factory that opens a fresh `Box<dyn RecordFramer>` on each call, and a streaming source takes that factory as it stands.

**Why:** a pipeline declares a format's options once, and every part it uses reads them, so a framer and a deserializer cannot disagree on a delimiter.
A format section can sit under `deserializer:` or under a sink's `encoder:`, so the section's own path tells the user which one is wrong.
A streaming source opens one framer per object, so the factory is the part it needs, and no caller boxes a framer by hand.
[Custom formats](../user/06-extending/custom-format.mdx) says why `encoder()` refuses a key that only reading uses.

**Follow:** [`crates/spate-json/src/config.rs`](repo:crates/spate-json/src/config.rs).

### Take every format in a message sink through one format encoder

A message sink writes any format through one `<Vendor>FormatEncoder` over core's `PayloadEncoder`, such as `KafkaFormatEncoder`.
The payload encoder writes the message body, and the format encoder adds the key, from a key function the user sets.
The sink hands out a keyless one from `encoder(payload)`.
It takes any encoder of its own message seam from `encoder_with`, such as a keyed format encoder or one that sets headers.
Both apply any per-message limit the sink has.

**Why:** a format implements `PayloadEncoder` once and reaches every message sink.
A message sink writes its format encoder once and takes every format.
A type per format and sink pair would grow with each new format and each new sink.
The key and headers stay with the sink, which knows its protocol's form for them.

**Follow:** [`crates/spate-kafka/src/sink/encoder.rs`](repo:crates/spate-kafka/src/sink/encoder.rs).

### Name a method `with_*` only when it returns `Self`

Name a chainable setter `with_<noun>`.
It takes `self` and returns `Self`.
A second constructor that takes an extra input is named `new_with_<noun>`, such as `MemoryFeed::new_with_attempt_cap`.
Give a step that does I/O a verb, such as `connect`.

Name a method that hands out a part of a role for the part, such as `framer_factory` or `serde_deserializer`.
Pass a value the role cannot run without to `new`, never to a `with_*` setter.
A required part can read what an earlier step installed.
A staged builder then takes it in a step named for the part, as `Pipeline::chains` takes the chain factory after the sinks.

**Why:** a reader then knows from the name what comes back, and a role cannot be built without a part it needs.

**Follow:** `Pipeline::with_feed` in [`crates/spate-core/src/pipeline/builder.rs`](repo:crates/spate-core/src/pipeline/builder.rs).

### Give each role's errors one shape

Report a role's run-time failure through that role's error type.
Give every role's type the same methods: `kind()`, `class()`, `reason()`, its constructors, and `source()`, which holds the client's error.
Mark every public error type `#[non_exhaustive]`.
A method that runs once the role is built, such as `Source::open`, returns the role's run-time error.
A check that does no I/O, such as `Deserializer::check_source_framing`, returns `ConfigError`.

A constructor that does no I/O returns `ConfigError`.
One that does I/O, such as a feed's `connect`, returns core's `ConnectError`.

**Why:** a caller then asks "retry or stop?" the same way of every role, and the client's error survives for logging.
A meaning that belongs to one role, such as `NotReady` on a deserializer, stays on that role.

### Put the client's error in `source()` and the context in the reason

Write the reason as what the connector was doing, such as `listing` or `inserting`, plus any hint the connector adds.
Attach the client's error with `with_source()`, and leave its text out of the reason.
A role error that wraps another role error, such as a source reporting its feed's error, attaches that error the same way.
Build a TLS hint for the reason with `spate::tls_hint!`, since the attached error already carries the TLS error's text.
A feed backend passes the error it built, source attached, to `ReaderSignal::latch` and `fail_soon`.

If the text or the `Debug` output of an error quotes a config value or a credential, do not attach it.
Keep its redacted text in the reason.
A deserializer attaches no error with text that can quote the payload.

A server's reply can have any length, and a client quotes it.
Choose the helper from [`crates/spate-core/src/error.rs`](repo:crates/spate-core/src/error.rs) by what you have:

| What you have | Use |
| --- | --- |
| A client's error with no bound on its text, attached to a role error | `ClientError` |
| A client's error with no bound on its text, rendered by a log line itself | `cut_chain` |
| A role error that holds the client's error in a `ClientError` | `chain`, because the text is already cut |
| An error type of the crate's own that keeps part of the text whole, such as the request and status that the S3 source prints ahead of a reply | `cut_text` on the rest, to `REPLY_TEXT_MAX_CHARS` |
| The same type, when its error does not end with the server's reply and the client writes the cause at the end | `cut_middle`, which keeps both ends |
| A parser's error that quotes the value it refused before it says what is wrong, when a value a user can meet makes it longer than `REPLY_TEXT_MAX_CHARS` | `cut_middle` |
| One value the server reports, such as a setting or a type | `cut_to`, to a bound the crate chooses |
| Error text that a client hands over as a string, with a bound longer than `REPLY_TEXT_MAX_CHARS` | `cut_to`, to `REPLY_TEXT_MAX_CHARS`, where a message quotes it |
| A list in one message or log line, when a server's reply or the partition assignment decides its length | `capped_list`, to a cap the crate chooses, and `cut_to` on each item that has no bound |

A list stays whole when the config or the request bounds its length.

Match on the whole text before the cut, because the part that decides the error's class can lie past it.

When a connector caps a reply body it holds in memory, it counts the body with `spate_core::body::CappedBody`, up to a cap the crate chooses.
The one exception is a read of record data that hands a frame on without copying it, such as `bytes_within` in the object-store source.
That read counts its own bytes.

Render an error for a log line or a failure reason with `spate::error::chain`, unless the table above names another helper.

**Why:** the cause then appears once, in the same place for every connector, and a caller decides by `kind()` or `class()` without parsing text.
[Compatibility](../user/07-reference/compatibility.mdx) says a release keeps the kinds and classes, and can change the text.
The source is for logging, and its type can change when Spate updates a client crate.

**Follow:** `tls_hint!` in [`crates/spate-core/src/error.rs`](repo:crates/spate-core/src/error.rs), and `CappedBody` in [`crates/spate-core/src/body.rs`](repo:crates/spate-core/src/body.rs).

### Name an error classifier for what it returns

Name a function that decides the class of a client's error for what it returns.
If it returns the class, such as an `ErrorClass` or a crate's own kind enum, start its name with `classify_`.
If it returns the error it builds, end its name with `_error` and leave out the `classify_` prefix.
The rest of the name says what failed, such as the client's call or one operation.

Keep the classifier for the client's errors in the crate's `error.rs`.
A classifier that adds one operation's context, such as whether an insert body is compressed, stays beside that operation.

**Why:** a caller then knows from the name whether it gets a class or an error.
A reader finds the client's classifier in the same file in every connector.

**Follow:** `classify_store_error` and `store_error` in [`crates/spate-object-store/src/source/error.rs`](repo:crates/spate-object-store/src/source/error.rs).

### Refuse unknown YAML keys

Put `#[serde(deny_unknown_fields)]` on every config struct and every nested section.

**Why:** a misspelled key then fails at startup and names itself.
Without the attribute, serde drops the key and the default applies with no warning.

A key that moved, was removed, or sits in the wrong section is an unknown key too, so let serde's unknown-field error refuse it.
Add no code that names where the setting goes.
The changelog fragment records the move, and the docs describe the keys the config reads.

The exception is a name the framework reserves in every body, such as `chunk`, which core refuses.

**Why:** code that points to a key's new place serves one upgrade, and someone has to find it and delete it later.

**Follow:** [`crates/spate-kafka/src/config.rs`](repo:crates/spate-kafka/src/config.rs).

### Word a refused value one way

Start a refusal with the key's path, a colon, then the rule, as `SectionPath::invalid` writes it: `sinks.eu.chunk.target_bytes: must be greater than zero`.
Some rules are checked on a whole section after it loads, such as the sink pool rules at install.
Such a refusal gives the section's path, a colon, then the key within it: `sinks.eu: batch.max_rows: must be at least 1`.
A rule about several keys is a sentence that names each one in backticks, as the `backpressure` ratio rule does.
Put any other key the rule names in backticks.

When a component refuses a key of another section, the refusal names that section, a colon, then the key in backticks: ``feed: `location` must not be empty``.
A feed backend that refuses a key of `feed:` itself names `feed.<backend>`, so the refusal says which backend refuses it: ``feed.sqs: `attempt_cap` does not apply to `sqs`: …``.
A passthrough key keeps the form `ReservedKeyError` writes: `source.kafka: rdkafka."group.id" cannot be overridden: …`.

Word a zero or empty value by what the key holds:

- a count: `must be at least 1`;
- a byte size, or a duration with no ceiling: `must be greater than zero`;
- a duration with a ceiling: the range `check_duration` states, such as `must be from 1ns to 1day; found 0s`;
- a list or a string: `must not be empty`.

**Why:** an operator then finds the key at the start of every refusal, and a zero reads the same in every connector.

**Follow:** `SinkPoolConfigError` in [`crates/spate-core/src/sink/config.rs`](repo:crates/spate-core/src/sink/config.rs).

### Mark public config types `#[non_exhaustive]`

Mark every public config struct and enum `#[non_exhaustive]`.

**Why:** an application then builds a config through `new` or `Default` and cannot match every variant.
A later release can therefore add a key or a variant without breaking it.

**Follow:** [`crates/spate-datagen/src/config.rs`](repo:crates/spate-datagen/src/config.rs).

**Checked by:** review, and `cargo xtask semver-checks`, which fails the later change that adds a field to a struct without the attribute.

### Read durations with `humantime_serde`, in flat `_timeout` keys

Deserialize every `Duration` field with `humantime_serde`, so the YAML value reads `30s` or `500ms`.
Name a timeout `<what>_timeout` at the level of the section it belongs to.
When a timeout can be turned off, let `0s` turn it off.
Some timeouts must stay bounded.
The Kafka sink's `delivery_timeout` refuses `0s`, because librdkafka reads zero as no timeout.

A duration that bounds a state, such as how long a watermark may stay stalled, is named for what it measures, as `checkpoint.stalled_fail_after` and `feed.settling_window` are.

**Why:** every duration key in every connector then takes the same syntax, and a timeout that can be off is turned off the same way everywhere.

**Follow:** `startup_timeout` in [`crates/spate-kafka/src/config.rs`](repo:crates/spate-kafka/src/config.rs).

### Hold byte sizes in `ByteSize`

Give every byte-size field the type `ByteSize`, so the YAML value reads `1MiB` and the Rust field keeps its unit.

**Why:** a byte size then has one type beside its neighbors in every config.

**Follow:** `max_message_bytes` in [`crates/spate-kafka/src/sink/config.rs`](repo:crates/spate-kafka/src/sink/config.rs).

### Spell YAML enum values in snake_case, and the off value `none`

Put `#[serde(rename_all = "snake_case")]` on every config enum.
Spell the value that turns a feature off `none`.

The ClickHouse format value `rowbinary` is the one exception.
Under `snake_case` it would read `row_binary`, so give that variant an explicit rename that keeps `rowbinary`.

**Why:** a key and its value then read in one case, and a user turns any feature off with the same word.

**Follow:** `PinningMode` in [`crates/spate-core/src/config/mod.rs`](repo:crates/spate-core/src/config/mod.rs) for the case, and `ObjectCompression` in [`crates/spate-object-store/src/source/config.rs`](repo:crates/spate-object-store/src/source/config.rs) for `none`.

### Name the client passthrough map for the system that defines its keys

A passthrough map holds client settings that the connector does not read.
Name it for the system that documents its keys: `rdkafka` for librdkafka properties, `object_store` for object_store options, `settings` for ClickHouse query settings.

A client with a passthrough map takes `region` and `endpoint` through it, as the `s3` store takes them through `object_store`.
A client with no passthrough map takes them as typed keys named `region` and `endpoint`, as the `sqs` store does.

If a key in the map can name a credential, the map holds `spate_core::config::Secret` values, so every value prints as `<redacted>`.

**Why:** the key name then tells a user where to look up what goes in the map.

**Follow:** `KafkaStoreConfig` in [`crates/spate-kafka/src/store.rs`](repo:crates/spate-kafka/src/store.rs) and `S3StoreConfig` in [`crates/spate-object-store/src/s3/config.rs`](repo:crates/spate-object-store/src/s3/config.rs), and [`crates/spate-sqs/src/store.rs`](repo:crates/spate-sqs/src/store.rs) for typed `region` and `endpoint`.

### Spell a login `username` and `password`

Name the typed keys that carry a login `username` and `password`, and hold `password` as `Option<spate_core::config::Secret>`.

**Why:** a user then sets a login with the same two keys in every connector.
A `Secret` prints as `<redacted>` and gives its value only through `expose`.
It implements neither `Display` nor `Serialize`, so no formatting or serializing of the config prints it.

**Follow:** `ClickHouseStoreConfig` in [`crates/spate-clickhouse/src/store.rs`](repo:crates/spate-clickhouse/src/store.rs), and `SchemaRegistryStoreConfig` in [`crates/spate-avro/src/store.rs`](repo:crates/spate-avro/src/store.rs).

### Take trust roots in core's typed `tls:` block

Give a connector that opens TLS connections core's typed `tls:` section, and map it onto the client.
When the connector also has a passthrough map, refuse a passthrough key that sets the same thing.

**Why:** a user then sets a private root certificate the same way in every connector, documented once.

**Follow:** [`crates/spate-sqs/src/store.rs`](repo:crates/spate-sqs/src/store.rs).

### Read a `skip | fail` key into core's `ErrorPolicyWire`

Give a key that chooses between skipping and failing the type `spate_core::config::ErrorPolicyWire`, and state its default in the config.
Convert it to `ErrorPolicy` where the component runs.
A `match` or `if` on the policy names `Skip` and sends every other policy to the failure path.
In a format that splits a payload into records, the failure path hands the decoded records to `spate_core::deser::emit_all_or_none`.

**Why:** a user then spells the choice the same way in every connector.
If core gains another policy, a payload fails under it until each connector decides what it does, and no connector drops records under it.
If a payload fails after some of its records are emitted, the rest are lost under the chain's `Skip` policy.
`emit_all_or_none` returns the first error before it emits any record.

**Follow:** [`crates/spate-json/src/config.rs`](repo:crates/spate-json/src/config.rs) and [`crates/spate-json/src/deser.rs`](repo:crates/spate-json/src/deser.rs).

### Take the connection from a store, or refuse one

When a role reaches a remote system, read its connection from the store its section names.
Call `ComponentConfig::store_of` with the connector's store kind.
The store holds where the system is and who the pipeline is when it connects: endpoints, credentials, TLS settings and a region.
The role's own body holds what it reads or writes and how: a topic, a table, a path, a timeout or a policy.

Some systems need no connection for some inputs, such as a local `file://` path.
A role for such a system calls `ComponentConfig::store_if_named` with its store kind instead.
The method gives no store when the section names none, and refuses a named store it cannot use as `store_of` does.

Declare the store's body as `<Vendor>StoreConfig` in the vendor's module.
Its `from_component_config` reads the store `store_of` returned, so its errors name the store's keys at `stores.<name>.<kind>`.
It decodes the store with `ComponentConfig::deserialize_kind` and its store kind, so a store of another kind is refused.
A role built in code takes the store config in `new`, beside its own config, and `new` validates both.
A role can run with no store in some modes and have a store with a required field.
Such a role takes `Option<store>` in `new`, and `new` refuses a store its mode does not take or a missing one it needs.

Call `ComponentConfig::refuse_store` in a role that reaches no remote system.
The datagen source is one: its keys describe what it generates, so it has nothing to put in a store.
A format follows the same rule for the section it is built from, `deserializer:` or a sink's `encoder:` block.
It reads the section's store when it reaches a remote system, and refuses one when it does not, as the JSON, CSV and TSV formats do.
The Avro format does both by mode: it reads a `schema_registry` store in mode `confluent` and refuses a store in the others.

**Why:** a user then configures one system once, in one place, for every component that reaches it, and grants each store only what its components need.
A role that ignored a named store would leave its settings unread with no error, and the store would still count as used.

**Follow:** `S3Source::from_component_config` in [`crates/spate-object-store/src/source/s3_source.rs`](repo:crates/spate-object-store/src/source/s3_source.rs) and `S3StoreConfig` in [`crates/spate-object-store/src/s3/config.rs`](repo:crates/spate-object-store/src/s3/config.rs) for a role that reads a store.
`AvroFormat::new` in [`crates/spate-avro/src/config.rs`](repo:crates/spate-avro/src/config.rs) for a role with a store that depends on its mode.
`DatagenSourceConfig::from_component_config` in [`crates/spate-datagen/src/config.rs`](repo:crates/spate-datagen/src/config.rs) for a role that refuses a store.

### Split a passthrough between the store and the role by what it configures

When the store and the role each take a passthrough map, take connection properties in the store's map alone, and refuse them in the role's.
Refuse a property that both maps set, and compare keys under every name the client reads as one property.
Apply the store's map, then the role's, then the properties the role owns.

When only the role takes a passthrough map, refuse in it each property the store owns.
Compare keys under every name the client or the server reads as that property, so a login is refused in each spelling the server accepts as one.

**Why:** a connection setting then has one home, shared by every section that names the store.
A property set twice would reach the client in an order the user cannot see.
The role's own properties, applied last, keep their values whatever either map holds.

**Follow:** `merge_passthrough` in [`crates/spate-kafka/src/client.rs`](repo:crates/spate-kafka/src/client.rs) and `refuse_connection_keys` in [`crates/spate-kafka/src/security.rs`](repo:crates/spate-kafka/src/security.rs).
`LOGIN` in [`crates/spate-clickhouse/src/writer.rs`](repo:crates/spate-clickhouse/src/writer.rs) for a role's map with no store map beside it.

### Leave the framework's keys to core

Declare in a connector's config only the keys its own code reads.
Keys the framework reads for every backend of a role sit beside the backend's key in the role's section, as `units_held` does in a `feed:` section.
A sink leaves out `batch`, `inflight`, `retry` and `breaker` and passes a default pool in its `SinkParts`, which the sink section's blocks overlay.

A sink's `encoder:` block also sits beside the component key.
Core parses its shape and hands the body to the code that claims it with `Pipeline::claim_encoder`.
A sink that carries a format's payload takes that format's options from the claimed block.
A sink with a wire format of its own sets the format in its body and claims none.

A feed backend that cannot honor one of the framework's `feed:` keys refuses it in `Feed::check_section`.
A backend with a separate publish-only handle refuses the same keys there.

**Why:** core then parses each framework key once, and every backend accepts the same ones.

**Follow:** [`crates/spate-core/src/config/feed.rs`](repo:crates/spate-core/src/config/feed.rs), and [`crates/spate-core/src/config/sink.rs`](repo:crates/spate-core/src/config/sink.rs) for a sink section.
`check_section` in [`crates/spate-core/src/feed/memory.rs`](repo:crates/spate-core/src/feed/memory.rs) for a refused feed key.

### Name a sink's shard key `shards`

Name the key that sets a sink's shards `shards`.
If the system has no shard layout of its own, make it a count in the sink's body, as the Kafka sink does.
If each shard is one of the system's own, make it a list in the connector's store, as the `clickhouse` store does.
Every role that reaches the cluster then reads one layout.

**Why:** each shard is one of core's shard workers, the unit that `inflight.max_per_shard` and `spate_sink_shard_healthy` count ([Sink sharding](../user/02-concepts/05-sink-sharding.mdx)).

**Follow:** `shards` in [`crates/spate-kafka/src/sink/config.rs`](repo:crates/spate-kafka/src/sink/config.rs) for a count, and in [`crates/spate-clickhouse/src/store.rs`](repo:crates/spate-clickhouse/src/store.rs) for a list.

### Probe a sink's replicas through `endpoint_probe` or `shared_endpoint_probe`

Build a sink's readiness probe with `spate_core::sink::endpoint_probe`, from the writer, an independent set of probe endpoints and the replica labels.
The endpoints and the labels have the `[shard][replica]` shape of the write endpoints.
For a sink that writes every shard through one client, build it with `spate_core::sink::shared_endpoint_probe` from the writer, one probe endpoint, its label and the shard count.
Build the probe's labels with the same function as the labels given to `.with_replica_labels`, so a replica has one name in a metric and in a log line.

Core sets `spate_sink_replica_probe_failing` by that label, and a label the sink does not have sets no gauge.
Use `default_replica_labels` for a sink that sets none.
A label is the redacted form of the endpoint, such as a URL through `spate_core::config::redact::url`, and never carries a credential.
A connector that bounds its own probe call sets that bound under `REPLICA_PROBE_TIMEOUT`, and a const assert holds the two in order.

**Why:** core asks the probe for shards by their index, so a probe of another shape answers for the wrong shards.
Core names a replica by its label in the metric and in every warning, and ends each replica's probe at one bound, so an operator reads the same warning for every sink.

**Follow:** `probe_fn` in [`crates/spate-kafka/src/sink/config.rs`](repo:crates/spate-kafka/src/sink/config.rs) for `shared_endpoint_probe`, and `PROBE_TIMEOUT` in [`crates/spate-kafka/src/sink/writer.rs`](repo:crates/spate-kafka/src/sink/writer.rs).

**Checked by:** the compiler for the labels argument, and review for where they come from.

### Name a feature for the dependency it enables

Name a crate feature that exists to turn on one optional dependency after that dependency, such as `rust_decimal`.
Name any other feature in kebab-case.
The `spate` crate exposes a connector's feature as `<connector>-<name>`, such as `clickhouse-rust-decimal`.

A feature makes an optional backend available.
If the backend is faster for some data and slower for other data, let each component choose it, as the JSON format does with `with_simd_json()`.

**Why:** a user turning on a dependency already knows its name, and a choice that depends on the data sits where the data is known.

**Follow:** [`crates/spate-clickhouse/Cargo.toml`](repo:crates/spate-clickhouse/Cargo.toml).

**Departs:** the `spate` crate's `json-simd`, which exposes spate-json's `simd-json` feature under the name it shipped with ([#2321](https://github.com/spate-etl/spate/issues/2321#issuecomment-7063720478)).

### Declare the component type once

A role's YAML section sits under a key.
Declare that key once, as a `COMPONENT_TYPE` constant at the narrowest visibility its users need, such as `pub(crate) const COMPONENT_TYPE: &str = "s3";`.
Return it from the role's `component_type` method, or pass it to `SinkParts::new` for a sink, and build `SectionPath` from it.
Name it in the scope line of each `metric!` declaration.
One crate that serves several roles under one key declares it once for all of them, as spate-kafka does.
The key does not begin with a reserved metric root such as `queue` or `source`, or the role receives no `Meter`.

**Why:** the same string is the YAML key, the `component_type` label on the role's series and the namespace of its `Meter`, so one declaration keeps the three equal.
A key that begins with a reserved root would put the role's families inside the framework's own `spate_<root>_*` taxonomy.
The runtime therefore gives that role no `Meter` and logs a warning.

**Follow:** [`crates/spate-object-store/src/source/config.rs`](repo:crates/spate-object-store/src/source/config.rs).

**Checked by:** the compiler for the method, which every role must implement, and review for the constant.

### Name its metrics

Name each metric family and label key the crate registers by [Instrumenting connectors § Contracts](../user/06-extending/instrumenting-connectors.mdx#contracts).
The framework's own names follow the same rules.
Declare each metric with `metric!` and each label with `metric_label!`.
For the `partition` label, use `spate_core::metrics::Partition` and do not declare another.
Start the declaration with its scopes, such as `in COMPONENT_TYPE.deser;`.
The page of the connector [imports the table](09-documentation.md#render-a-metric-table-from-its-declarations) that comes from it.

**Why:** a dashboard or alert written against one connector's families then reads the same way against another's.
The declaration holds the only copy of the name, the labels and the description.

**Follow:** [`crates/spate-json/src/metrics.rs`](repo:crates/spate-json/src/metrics.rs).

**Checked by:** the compiler for the characters of a name, a role at its start, the `_total` of a counter and a missing description.
A test that builds its `Meter` with `Meter::runtime_scope` panics on a metric of another scope.
Review checks the other naming rules.
The test `names_follow_prometheus_conventions` in [`crates/spate-core/src/metrics/names.rs`](repo:crates/spate-core/src/metrics/names.rs) holds the framework's own names to the suffix rules, and reads no connector's names.

### Resolve metric handles in `attach_metrics`

Resolve a component's metric handles in its `attach_metrics` hook, from the context the framework passes.
In a source, sink or feed, resolve a gauge that another live instance could write with `Meter::claim_gauge_or_shadow`.
A deserializer claims no gauge.

**Why:** every role then receives its `Meter` the same way.
The rustdoc of `Meter::try_claim_gauge` in [`crates/spate-core/src/metrics/meter.rs`](repo:crates/spate-core/src/metrics/meter.rs) says why that method does not fit a hook, and why a claim made on each pipeline thread fails.

**Follow:** [`crates/spate-json/src/deser.rs`](repo:crates/spate-json/src/deser.rs).

### Hold its metric handles in one struct

Hold the handles each component registers in one struct, shaped like its peers:

- Declare each metric and each label the crate adds in the struct's module.
- Keep the handle fields private.
  Callers outside that module record through one function per event, such as `JsonDeserMetrics::dropped_malformed`.
- When another task records into some of the handles, give it a struct of just those handles with the same shape, such as `LaneCounters` in spate-datagen.
- Derive `Debug`.
- Name the struct for its connector and role, such as `KafkaFeedMetrics` or `JsonDeserMetrics`.
  When one struct serves two roles, name it for the client it reads, such as `KafkaConsumerStatsMetrics`.

**Why:** a reader then finds every family a component registers, and every place it records, in one module of each crate.

**Follow:** [`crates/spate-json/src/metrics.rs`](repo:crates/spate-json/src/metrics.rs).

## Package the crate

### Write the manifest

Write the crate's `description` as one paragraph that says what the crate is.
End it with the name of the `spate` feature that an application turns on.

**Why:** a reader who finds the crate on docs.rs or crates.io is then sent to `spate`, the only crate an application depends on.

For a filled-in example, see [`crates/spate-kafka/Cargo.toml`](repo:crates/spate-kafka/Cargo.toml).

### Add the crate to `spate`

Add the crate to [`crates/spate/Cargo.toml`](repo:crates/spate/Cargo.toml) as an optional dependency, with a feature that turns it on.
Then make two changes in [`crates/spate/src/lib.rs`](repo:crates/spate/src/lib.rs):

- Re-export the crate behind its feature, with `#[doc(inline)]` and no comment of its own.
  If the crate hides an item, put `#[doc(hidden)]` on the definition of the item and on its re-export.
- Add a row to the table of each role that the crate has.
  Put a feature that only adds to the connector in the table under "Other features".

**Why:** docs.rs then lists the connector with its description, and a search in the `spate` docs finds its types.
If the re-export has a comment, rustdoc shows it before the crate's own description, so the page describes the connector twice.
If only the re-export of an item is hidden, the `spate` docs still list the item.

**Follow:** the re-export of `spate-sqs` in the same file.

**Checked by:** the test `every_feature_has_a_table_row` in [`crates/spate/tests/manifest.rs`](repo:crates/spate/tests/manifest.rs) for at least one row for each feature, and review for the rest.

### Write the README

Give a connector crate's `README.md` these sections, in this order:

1. `# <crate>`, then one paragraph that opens with what the crate connects to, its role, and the facade feature that enables it.
2. `## Enable`, which names the facade feature and any further features, and sends the reader to the facade README for the Cargo snippet.
3. `## Configuration`.
   A crate with several roles gives each role a `##` section instead, with `### Configuration` under it.
4. The crate's own sections.
5. `## Sharp edges`, `## Metrics` and `## Dependencies`, each one that the crate has.
6. `## Related`, with the `spate` facade as its first entry.
   Each entry ends with an em-dash gloss that says why to follow it.

**Why:** crates.io shows the README as the crate's page, so it is the first thing a reader of the crate sees.
Every README sends its reader to `spate`, and a reader who knows one connector finds the same section in the next.

**Follow:** [`crates/spate-sqs/README.md`](repo:crates/spate-sqs/README.md) for a crate with one role, and [`crates/spate-kafka/README.md`](repo:crates/spate-kafka/README.md) for a crate with several.

A crate that only serves one connector crate, such as its derive macro, has a shorter README.
It opens with `# <crate>` and a paragraph that names the facade feature that brings the crate in and the path the facade re-exports it at.
Its own sections follow, and `## Related` ends it, with the `spate` facade as the first entry.
The READMEs of `spate`, `spate-core` and `spate-test` each have a shape of their own, and this rule does not cover them.

**Follow:** [`crates/spate-clickhouse-derive/README.md`](repo:crates/spate-clickhouse-derive/README.md).

### Add an object-storage backend to spate-object-store

Add a source over a new object store to `spate-object-store`, as a module and a feature named for the store, beside `s3`.
Build its client through the crate's `build`, and gate its source on the `source` feature as well.
A feed backend is a crate of its own, as [ADR-0069](../adr/0069-feed-backends-live-in-their-own-crates.md) records.

**Why:** the object-storage sources share their client builder and their pipeline source.
In one crate they share them as `pub(crate)` items, with no hidden API between crates.
[ADR-0122](../adr/0122-object-storage-backends-share-one-crate.md) records the decision.

**Follow:** the `s3` feature and module in [`crates/spate-object-store/Cargo.toml`](repo:crates/spate-object-store/Cargo.toml) and [`crates/spate-object-store/src/lib.rs`](repo:crates/spate-object-store/src/lib.rs).

**Checked by:** review, and `cargo xtask hack`, which builds each feature alone.

### Put test-only access behind `testing`

Declare a `testing` feature when the crate's tests, benches or fuzz targets need more than its public API:

```toml
# Test-only. Off by default, not enabled by the `spate` facade, and outside
# the semver surface.
testing = []
```

The crate then dev-depends on itself with that feature on, so its own tests reach what sits behind it.
A sibling crate that needs one of those items turns the feature on in its dev-dependency, with a comment that names the item.

Mark each item behind `testing` `#[doc(hidden)]`.

**Why:** no user of the `spate` crate then sees it, and it stays outside the semver surface.

Give a seam the smallest shape that reaches the work:

- A constructor that injects a clock or skips a startup check.
- A module that hands a mock server the rows it answers with.
- A function over one whole unit of a stage's work.
  The S3 source's [`bench_seams.rs`](repo:crates/spate-object-store/src/source/bench_seams.rs) states the rules such a seam follows.

The test doubles that no shipped path reaches are listed in `.cargo/mutants.toml`, so cargo-mutants leaves them out.

### Name a clock seam for the clock it takes

Give a test clock to a built role through `with_clock`, which takes a `spate_core::clock::SharedClock`.
Give a clock on the tokio runtime through `with_io_clock`, which takes a `spate_core::clock::tokio::SharedClock`.
Name a setter that moves only one part of a role for that part, as `SqsFeed::with_close_clock` does for the feed's close.

A constructor that reads the clock while it builds cannot take it from a setter.
Name that seam for the constructor it extends plus `_on_clock`, or `_on_clocks` when it takes both clocks, as `KafkaSink::new_on_clocks` does.
The type of its clock parameter says which clock an `_on_clock` seam takes.

**Why:** a reader then finds every clock seam by its name, and the tests of every connector inject a clock the same way.

**Follow:** `KafkaSource::with_clock` in [`crates/spate-kafka/src/source.rs`](repo:crates/spate-kafka/src/source.rs), `S3Source::with_io_clock` in [`crates/spate-object-store/src/source/s3_source.rs`](repo:crates/spate-object-store/src/source/s3_source.rs), and `KafkaFeed::connect_without_config_checks_on_clock` in [`crates/spate-kafka/src/feed/mod.rs`](repo:crates/spate-kafka/src/feed/mod.rs).

### Declare each test target and its features

Give a test file that needs an optional feature a `[[test]]` stanza in the crate's `Cargo.toml`, with the `required-features` it needs.

**Why:** `autotests` is left at its default, so cargo collects an undeclared test file anyway, with no `required-features`.
Every build then compiles it, including a build where the items it imports do not exist.

The test file [`crates/spate/tests/manifest.rs`](repo:crates/spate/tests/manifest.rs) checks each of `spate`'s test targets against its stanza.
No connector crate has that check, so review checks a connector's stanzas.

The `cargo xtask hack` command runs `cargo check --workspace --all-targets`, which type-checks every test target on the default feature set.
The `cargo hack --no-dev-deps` step in the same command removes the dev-dependencies, so it checks no test target.

A test that branches on `cfg!(feature = …)` runs its feature-on arm under `cargo xtask test`, which passes `--all-features`.
It runs its feature-off arm under `cargo xtask hack`, which runs the suite on default features.
The feature-off arm of a default feature, or of a feature a dev-dependency turns on, runs in neither.

### Add a container suite and its lanes

Mark a test that needs the real server `#[ignore = "requires Docker"]`.
Read its image through `spate_test_support::container_image`, which takes the image pinned under `ci/<service>/`.

Pass `--pull` to `container_image`, so the call fetches the pinned image by its digest unless Docker already holds it.

**Why:** without `--pull`, the suite runs whatever image the host holds under the tag.

Map each container port the test reaches with `with_mapped_port`, to a host port from `spate_test_support::free_port`.
If the container maps more than one port, take them from one `free_ports` call, so no two are the same.

**Why:** if a request maps no port, Docker chooses the host port.
Docker Desktop can choose one that another program holds, and then starts the container with that port unpublished.

A service's lanes are directories under `ci/<service>/`.
See [`ci/README.md`](repo:ci/README.md) for how the lanes are laid out and how to add a service.
Put the helpers a suite's tests share in its `tests/support/` module.

CI selects a suite by path, through [`xtask/src/ci/classify.rs`](repo:xtask/src/ci/classify.rs).
A connector's suite runs when the connector changes, when a crate it depends on changes, or when its server's pinned image changes.
[Run the container suites](03-commands.md#run-the-container-suites) says how to run them on your machine.

### Add bench targets

Name a connector's benches and write their `[[bench]]` stanzas by the rules [Performance](07-performance.md) gives for each tier.
That page also says how to add a target.

### Add fuzz targets

Give each parser of outside bytes a target in `fuzz/`, one `[[bin]]` per boundary in [`fuzz/Cargo.toml`](repo:fuzz/Cargo.toml).
[Fuzz a parser](04-writing-a-test.md#fuzz-a-parser) says how a target reaches a decoder that the crate keeps private, and what CI runs.

### Add its docs page

A connector's page is the `README.mdx` of a folder under `docs/user/04-connectors/<role>/`.
Copy it from [`_template.mdx`](repo:docs/user/04-connectors/_template.mdx), which fixes the heading order and says what each section holds.
[Documentation](09-documentation.md#write-a-connector-page-for-the-person-who-configures-it) says which details belong on the page, how long it is, and when a connector gets a second one.

If the page has a support table, name the page in `ci/<service>/DOCS`.
Then `cargo xtask tidy supported-versions` holds the table to the lanes that pin a release line.

### Add it to the Connectors page

The [Connectors page](https://spate.kainth.dev/connectors) and the homepage read one list, [`website/src/data/connectors.ts`](repo:website/src/data/connectors.ts).
Give each role of the connector an entry with its `crate`, its `docs` and `since`, the first release that holds it.
Until that release is out, the page shows the entry as planned.
If the list already has a planned entry for the connector, replace that one.

A candidate has an entry too, with its `issue` once it has one and a milestone.
Change the entry when its row in [#2092](https://github.com/spate-etl/spate/issues/2092) changes.

**Checked by:** `npm test` in `website/`, which fails when a crate that a `spate` feature enables has no entry.

### Add its changelog fragment

Add a fragment under `changelog.d/` for the new crate.
[`changelog.d/README.md`](repo:changelog.d/README.md) says which later changes need one, and how to write it.
The `cargo xtask tidy changelog` command fails when a change that needs one has none.

## Related

- [Custom sources](../user/06-extending/custom-source.mdx) — the contracts a connector implements, for a user writing one outside this repository.
- [Custom deserializers](../user/06-extending/custom-deserializer.mdx) — the deserializer contracts, for a format crate.
- [Custom formats](../user/06-extending/custom-format.mdx) — a format's config, hub and payload encoder, for a format crate that writes.
- [Custom feed backends](../user/06-extending/custom-feed.mdx) — the feed backend contracts, for a feed crate.
- [Instrumenting connectors](../user/06-extending/instrumenting-connectors.mdx) — the metric contracts any connector meets, which the metric sections above build on.
- [Commands and CI](03-commands.md) — the commands that build, test and select the suites named here.
- [Performance](07-performance.md) — the bench targets a connector adds.
