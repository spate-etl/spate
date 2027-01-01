#![cfg_attr(docsrs, feature(doc_cfg))]
// `loom` is never set in a published build, so its cfg carries no badge.
#![cfg_attr(docsrs, doc(auto_cfg(hide(loom))))]
//! Writes batches of rows to ClickHouse tables.
//!
//! Writes **directly to shard-local tables** through the official
//! `clickhouse` crate: rows are encoded to RowBinary on the pipeline
//! threads (this crate's own serializer), shipped as
//! pre-formatted frames, and inserted one `INSERT ... FORMAT
//! RowBinaryWithNamesAndTypes` per sealed batch with a deterministic
//! `insert_deduplication_token`.
//! Direct-to-shard writes beat `Distributed`-table inserts for an ETL
//! writer: bigger blocks, less merge pressure, and a synchronous server
//! acknowledgment that checkpointing depends on (`wait_end_of_query=1`;
//! `write_batch` returning `Ok` covers materialized views too).
//!
//! # ⚠ Deduplication requires a window, and is silently off on plain MergeTree
//!
//! Retries reuse the batch's deduplication token, making them idempotent,
//! **but only if the server keeps a deduplication window**:
//!
//! - `Replicated*MergeTree`: deduplication is on by default
//!   (`replicated_deduplication_window` is non-zero).
//! - **Plain `MergeTree`: the window defaults to `0` and token
//!   deduplication silently does nothing.** Set it explicitly:
//!
//! ```sql
//! CREATE TABLE orders (...) ENGINE = MergeTree ORDER BY id
//! SETTINGS non_replicated_deduplication_window = 100;
//! ```
//!
//! # At-least-once delivery
//!
//! Tokens cover *same-batch retries* (including on another replica after a
//! timeout). They do **not** cover crash replay: every token carries an id
//! minted once per process run, so after a restart replayed rows carry
//! different tokens and land again. Two runs' ids colliding is improbable;
//! inside the deduplication window, a collision makes the server discard the
//! later run's rows as repeats. Design target tables to tolerate duplicates;
//! `ReplacingMergeTree` with a version column is the sanctioned pattern.
//!
//! Re-homing is a different hazard: a key that moves to another shard
//! (changed shard weights, a changed sharding key, a changed shard count)
//! leaves its already-written rows behind on the old shard, and
//! nothing collapses them there. Dedup tokens are shard-scoped, and
//! `ReplacingMergeTree` merges within one shard's local table only, so
//! the old copies persist indefinitely: unpruned reads through a
//! `Distributed` table return both homes' rows, while pruned reads return
//! only the new home's. Treat a re-homing change as a planned migration,
//! backfilling or deleting the moved keys' old-shard rows, rather than as
//! replay noise that settles. A plain restart with unchanged topology is the
//! benign case: replayed rows land on the *same* shard, where the
//! patterns above apply.
//!
//! # Shard-affinity routing (Distributed parity)
//!
//! [`ClickHouseDistributedRouter`] (built via [`ClickHouseSink::router`])
//! places each record on the shard the `Distributed` table named by the
//! sink's `distributed` block would, so SELECTs through that table can prune
//! shards (`optimize_skip_unused_shards=1`) while inserts keep going
//! direct-to-local. [`ClickHouseSinkBuilder::connect`] reads the table's
//! sharding expression, its cluster's shard weights and its key columns'
//! types, and refuses an expression or key the router cannot reproduce.
//! `shards[i]` in the sink's store must be the cluster's `shard_num = i + 1`
//! (the `remote_servers` order). `connect` checks the shard count, asks each
//! replica which shard it is, and refuses a store whose order a replica
//! contradicts. Where no replica can tell, it compares hostnames and only
//! warns. It then logs one info line with the placement it read and the
//! store shards a replica confirmed. While the sink runs, the check that
//! [`SinkBundle::into_parts`](spate_core::sink::SinkBundle::into_parts)
//! attaches reads the block again, and a placement that differs from the one
//! `connect` read fails the run.
//! [`ClickHouseDistributedRouter`] states the algorithm.
//!
//! # Columns map by name
//!
//! `#[derive(ClickHouseRow)]` generates the insert column list from the row
//! struct's fields, and every `INSERT` names those columns. The struct and the
//! table can therefore declare them in different orders, and reordering the
//! fields of a derived row struct is safe. `#[serde(rename = "...")]` names a
//! column no Rust identifier can spell, such as a flattened `Nested` table's
//! dotted `outer.inner`.
//!
//! The values in a row carry no names, so they must follow the order of the
//! column list. A hand-written [`trait@ClickHouseRow`] or
//! [`ClickHouseRowFamily`] lists the columns in the order the row's
//! `Serialize` impl writes them. A row struct that disagrees with its list
//! stops the pipeline with a fatal error on the first record. What is
//! inside a `None` or an empty container is compared on the first record that
//! has a value there, with the same outcome.
//!
//! Under `format: native` that check skips a row it cannot read field names
//! from, such as a tuple struct with several fields or a row holding a sequence
//! of unknown length. A list in the wrong order then stores values in the wrong
//! columns with no error. `format: rowbinary` refuses such a row.
//!
//! A newtype around a row struct, such as `struct Wrapped(OrderRow)`, is
//! checked as the struct inside it. This is the same under both formats.
//!
//! A struct nested inside a row is also written by position. When its `Tuple`
//! column names its elements, the same check compares those names with the
//! struct's fields, in order. [Row types](#row-types) has the full type mapping.
//!
//! Each request body opens with a header naming those columns and the types
//! `system.columns` reported for them, so the server checks the description
//! against the table on every insert and rejects one that has drifted.
//!
//! # Wiring
//!
//! ```yaml
//! stores:
//!   warehouse:
//!     clickhouse:
//!       shards:
//!         - replicas: ["http://ch-0-0:8123", "http://ch-0-1:8123"]
//!         - replicas: ["http://ch-1-0:8123", "http://ch-1-1:8123"]
//! sink:
//!   store: warehouse
//!   clickhouse:
//!     table: orders_local
//!     # Only when inserting into JSON columns (as String fields of JSON
//!     # text; see the row type table below):
//!     settings: { input_format_binary_read_json_as_string: "1" }
//! ```
//!
//! ```rust,ignore
//! #[derive(Serialize, ClickHouseRow)]
//! struct OrderRow { id: u64, name: String, amount: f64 }
//!
//! let sink = pipeline.block_on(
//!     spate_clickhouse::ClickHouseSinkBuilder::from_component_config(section)?
//!         .connect::<Owned<OrderRow>>(),
//! )?;
//! let encoder = sink.encoder::<Owned<OrderRow>>();
//! ```
//!
//! [`ClickHouseSinkBuilder::from_component_config`] turns that section and the
//! store it names into a [`ClickHouseSinkBuilder`], holding per-shard
//! [`ClickHouseEndpoint`]s but no row type yet; [`ClickHouseSinkBuilder::connect`] supplies it, reads the
//! table's columns from every replica, and generates the
//! [`ClickHouseWriter`] (the framework's `ShardWriter`) from both.
//! [`ClickHouseSink::encoder`] hands out the matching `ChunkEncoder`, a
//! [`ClickHouseFormatEncoder`], parameterized by a record family: owned rows
//! use `Owned<Row>`, and the encode path itself needs only
//! `Row: serde::Serialize`.
//!
//! # Wire format
//!
//! The default is row-wise **RowBinary**, sent as
//! `RowBinaryWithNamesAndTypes`: one header per request body, then the rows.
//! The opt-in columnar **Native** format (`format: native`) transposes each
//! chunk into one self-describing block instead: it costs more client CPU but
//! cuts server parse CPU and compressed wire size substantially.
//!
//! The encoder from [`ClickHouseSink::encoder`] writes whichever format the
//! sink's `format` names. Under `native`, [`ClickHouseSinkBuilder::connect`]
//! refuses a declared column whose type the Native format does not support.
//!
//! # Row types
//!
//! How each Rust or serde type encodes in RowBinary:
//!
//! | Rust / serde type | RowBinary encoding |
//! |---|---|
//! | `bool` | 1 byte, `0`/`1` |
//! | `i8..i128`, `u8..u128` | little-endian fixed width |
//! | `f32`, `f64` | little-endian IEEE 754 |
//! | `String`, `&str` | LEB128 byte length + UTF-8 bytes (`String`) |
//! | `serde_bytes`-style `&[u8]` | LEB128 length + bytes (`String`) |
//! | `Option<T>` (T not itself `Option`) | 1 prefix byte: `1` = NULL, `0` = value follows (`Nullable(T)`) |
//! | `Vec<T>` / slices (seq) | LEB128 element count + elements (`Array(T)`) |
//! | tuples, `[T; N]`, tuple structs | elements back-to-back, no length (`Tuple`, `FixedString(N)` for `[u8; N]`) |
//! | structs | fields in **declaration order**, no header. A nested struct (`Tuple`) declares its fields with the names and order of the column's elements. A `Tuple` with unnamed elements takes any names |
//! | maps | LEB128 entry count + alternating key, value (`Map(K, V)`) |
//! | newtype structs | the encoding of the value inside. A newtype around an `Option<T>` fits a `Nullable(T)` column. The sink checks this crate's own wrappers, such as [`Decimal64`], by the column types they are made for |
//! | newtype enum variants | 1 discriminant byte (serde `variant_index`) + value (`Variant`) |
//! | `char`, `()`, unit structs/variants, struct/tuple variants, `Option<Option<T>>` | **unsupported** — a fatal error on the first record, and under `format: rowbinary` a record-level error when only a later record holds one |
//!
//! ## Column-type coverage beyond the primitives
//!
//! | ClickHouse type | Rust field |
//! |---|---|
//! | `Date` / `Date32` | [`DateDays`] / [`Date32Days`], or [⚠](crate::serde) `chrono::NaiveDate` / `time::Date` via [`crate::serde`] (feature-gated) |
//! | `DateTime` | [`DateTimeSeconds`], or [⚠](crate::serde) `chrono::DateTime<Utc>` / `time::OffsetDateTime` via [`crate::serde`] |
//! | `DateTime64(0/3/6/9)` | [`DateTime64Secs`] / [`DateTime64Millis`] / [`DateTime64Micros`] / [`DateTime64Nanos`], or [⚠](crate::serde) the `datetime64::*` serde modules |
//! | `Time` / `Time64(p)` | [`TimeSeconds`] / [`Time64Secs`]-family, or [⚠](crate::serde) the `time`/`time64::*` serde modules (server ≥ 25.6; where required, set `enable_time_time64_type=1` for `CREATE TABLE`; inserts need no such setting) |
//! | `UUID` | [⚠](crate::serde) `uuid::Uuid` with `#[serde(with = "spate_clickhouse::serde::uuid")]` (feature `uuid`) |
//! | `IPv4` | [⚠](crate::serde) `std::net::Ipv4Addr` with `#[serde(with = "spate_clickhouse::serde::ipv4")]` |
//! | `IPv6` | `std::net::Ipv6Addr` bare (its default impl — 16 network-order bytes — is correct) |
//! | `Enum8` / `Enum16` | `serde_repr` enums: `#[derive(Serialize_repr)] #[repr(i8)]` (or `i16`) |
//! | `Decimal(P, S)` | [`Decimal32<S>`](crate::Decimal32) for precision 9 and below, [`Decimal64<S>`](crate::Decimal64) for 10 through 18, [`Decimal128<S>`](crate::Decimal128) for 19 through 38 (or the matching raw int); `rust_decimal` conversions behind the `rust_decimal` feature |
//! | `Int256` / `UInt256` | [`Int256`] / [`UInt256`] (32 raw LE bytes) |
//! | `JSON` | a `String` of JSON text **plus** the per-insert setting `input_format_binary_read_json_as_string: "1"` (see the crate docs' wiring example) |
//! | `LowCardinality(T)` | the plain `T` — transparent on insert; the server builds the dictionary |
//! | Geo (`Point`, `Ring`, `LineString`, `Polygon`, ...) | the [`Point`]/[`Ring`]/... aliases (tuples and `Vec`s of `Float64`) |
//! | `Dynamic`, `AggregateFunction(...)`, `Decimal256` | **unsupported** — no serde shape maps to them (`Decimal256`: scale manually into an [`Int256`]) |
//!
//! ⚠ marks a field type whose bare `Serialize` impl encodes successfully
//! into bytes the column cannot read. [`crate::serde`] lists them and the
//! attribute each one needs.
//!
//! A `Decimal(P, S)` column's precision picks its wire width, so each
//! wrapper covers a band rather than an upper bound. A `Decimal(9, 2)`
//! column is four bytes wide and takes `Decimal32<2>`, where `Decimal64<2>`
//! writes eight and shifts every following column.
//!
//! ## Serde attributes that change the fields
//!
//! The derive reads the `serde` attributes on the row struct and on its own
//! fields. It does not see the attributes inside a nested struct, and it does
//! not check a row whose column list is written by hand.
//!
//! - **`#[serde(skip)]` and `#[serde(skip_serializing)]`** — the derive leaves
//!   the field out of the column list, and serde leaves it out of the row. A
//!   hand-written list that still names the field is a fatal error on the
//!   first record. Leave neither attribute on a nested struct's field when the
//!   `Tuple` has that element. The first record that holds a value of the struct
//!   is a fatal error.
//! - **`#[serde(skip_serializing_if = "...")]`** — the derive refuses it. A
//!   hand-written list or a nested struct lets the attribute through, and the
//!   first record that skips a named field is then a fatal error. The sink
//!   cannot see a field that a nested tuple struct skips, and that row is sent
//!   one value short. Use an `Option<T>` field against a `Nullable` column
//!   instead.
//! - **`#[serde(flatten)]`** — the derive refuses it. On a row with a
//!   hand-written list it is a fatal error on the first record. Write the
//!   fields into the row struct instead.
//! - **internally/adjacently-tagged enums (`#[serde(tag = ...)]`)** — emit
//!   the tag as a phantom string column. Map enums to an explicit integer or
//!   `String` column, or use a newtype-variant `Variant` (below).
//!
//! A row's hand-written `Serialize` impl must write one field per listed
//! column. Any other number is a fatal error on the first record. It must also
//! write as many fields as it declares to serde. Under `format: rowbinary` a
//! difference between those two is a record-level error, and
//! `format: native` does not check it.
//!
//! ## `Variant` discriminant ordering
//!
//! A newtype enum variant writes serde's `variant_index`, the enum's
//! **declaration order**, as the `Variant` discriminant byte. ClickHouse
//! does **not** use declaration order: it sorts a `Variant(T1, T2, ...)`'s
//! member types **alphabetically by type name** and numbers the
//! discriminators in that sorted order. There is no way to infer that
//! mapping here, so **you must declare your Rust enum variants in the same
//! order ClickHouse will sort the column's types.**
//!
//! For a `Variant(Int64, String)` column (ClickHouse order: `Int64` = 0,
//! `String` = 1, sorted alphabetically), declare:
//!
//! ```
//! # use serde::Serialize;
//! #[derive(Serialize)]
//! enum Payload {
//!     Num(i64),     // variant_index 0 -> Int64
//!     Text(String), // variant_index 1 -> String
//! }
//! # let _ = (Payload::Num(0), Payload::Text(String::new()));
//! ```
//!
//! Also note: `Option<Enum>` against such a column emits the `Nullable`
//! `0`/`1` prefix, but ClickHouse encodes a `Variant` NULL as discriminant
//! `255` and forbids `Nullable(Variant)`, so a nullable variant column is
//! not representable; use the `Variant`'s own NULL support instead.
//!
//! [RowBinary]: https://clickhouse.com/docs/en/interfaces/formats#rowbinary

// `#[derive(ClickHouseRow)]` used inside this crate's own unit tests (part of
// the lib target's own compilation, unlike an integration test under
// `tests/`, which Cargo already links against this library under its crate
// name without help) needs this to resolve `::spate_clickhouse::ClickHouseRow`.
#[cfg(test)]
extern crate self as spate_clickhouse;

mod codec;
mod config;
mod distributed;
// `native` and `rowbinary` items are `pub` for the `testing` re-export, and
// unreachable from outside the crate without it. Without it, `RowBinaryError`
// is also reachable through a private serializer's `Error` but has no name.
#[cfg_attr(not(feature = "testing"), allow(unreachable_pub))]
mod encoder;
mod error;
mod hash;
mod http;
#[cfg_attr(not(feature = "testing"), allow(unreachable_pub))]
mod native;
mod placement;
mod router;
mod row;
#[cfg_attr(not(feature = "testing"), allow(unreachable_pub, unnameable_types))]
mod rowbinary;
mod schema;
pub mod serde;
mod store;
#[cfg(test)]
mod test_startup;
#[cfg(test)]
mod test_tls;
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod testing;
mod types;
mod writer;

pub use config::{
    ClickHouseCompression, ClickHouseDistributedSection, ClickHouseFormat, ClickHouseShardSection,
    ClickHouseSink, ClickHouseSinkBuilder, ClickHouseSinkConfig,
};
pub use distributed::DistributedError;
pub use encoder::ClickHouseFormatEncoder;
pub use router::ClickHouseDistributedRouter;
pub use row::{ClickHouseRow, ClickHouseRowFamily};
pub use schema::SchemaError;
pub use spate_clickhouse_derive::ClickHouseRow;
pub use store::ClickHouseStoreConfig;
pub use types::*;
pub use writer::{ClickHouseEndpoint, ClickHouseWriter};
