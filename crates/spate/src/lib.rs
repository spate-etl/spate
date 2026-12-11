#![cfg_attr(docsrs, feature(doc_cfg))]
// `loom` is never set in a published build, so its cfg carries no badge.
#![cfg_attr(docsrs, doc(auto_cfg(hide(loom))))]
//! High-performance, at-least-once ETL pipeline framework.
//!
//! `spate` is the facade crate for the Spate framework and the only crate
//! applications need to depend on. The engine ([`spate_core`]) is re-exported
//! at the root; connectors are enabled through cargo features:
//!
//! | Feature | Enables |
//! |---|---|
//! | `kafka` | [`kafka`] — Kafka source built on `rdkafka` (one consumer per process by default, partition-queue lanes), producer sink, and the Kafka feed backend, each connecting through a `kafka` store (`KafkaStoreConfig`) named in `stores:` or built in code. The feed is built from a `KafkaFeedConfig`, made from a `feed: { kafka: … }` section or in code, and passed to `Pipeline::with_feed` |
//! | `kafka-tls` | TLS, mTLS and SASL for [`kafka`]; librdkafka is built with a vendored OpenSSL. The [Kafka security section] lists the SASL mechanisms the feature supports. A `kafka` store's `tls.root_ca` adds a private CA to the system roots. Without the feature, a security property in the store's `rdkafka` passthrough or a `tls.root_ca` fails config validation |
//! | `s3` | [`s3`] and [`object_store`] — object-storage (S3) source that reads work units and storage notifications from the feed a `feed:` section names; a pipeline with no `feed:` section fails to start. A bounded job ends on its own only when the section names a `location` or the run lists into the in-process feed; `S3Source::list_once` is the lister run that publishes a bounded job's units to a durable feed. [`object_store`] holds the types every object-storage source shares, such as `ObjectSourceConfig` |
//! | `sqs` | [`sqs`] — the Amazon SQS feed backend, connecting through an `sqs` store (`SqsStoreConfig`) named in `stores:` or built in code. The feed is built from a `feed: { sqs: … }` section with `SqsFeed::from_section`, or from an `SqsFeedConfig` in code, and passed to `Pipeline::with_feed` |
//! | `clickhouse` | [`clickhouse`] — ClickHouse sink (RowBinary, dedup tokens, replica rotation), connecting through a `clickhouse` store (`ClickHouseStoreConfig`) named in `stores:` or built in code |
//! | `clickhouse-uuid` | `uuid::Uuid` fields for `UUID` columns (`clickhouse::serde::uuid`) |
//! | `clickhouse-chrono` | `chrono` fields for `Date`/`DateTime`/`DateTime64`/`Time` columns |
//! | `clickhouse-time` | `time` crate fields for the same date/time columns |
//! | `clickhouse-rust-decimal` | `rust_decimal::Decimal` conversions for `Decimal` columns |
//! | `avro` | [`avro`] — Avro deserialization (Confluent wire format, schema registry), reading the registry from a `schema_registry` store (`SchemaRegistryStoreConfig`) named in `stores:` or built in code |
//! | `csv` | [`csv`] — CSV and TSV: stream framers, deserializers into serde types or untyped rows, and a payload encoder |
//! | `json` | [`json`] — JSON deserialization (single-document, NDJSON, top-level array), and an encoder that writes each record as a JSON payload for a message sink such as [`kafka`] |
//! | `json-float-roundtrip`, `json-arbitrary-precision`, `json-raw-value` | Opt-in `serde_json` fidelity knobs for [`json`]. `arbitrary-precision` is crate-wide |
//! | `json-simd` | `JsonFormat::with_simd_json` for [`json`]: a deserializer or encoder handed out by a format that calls it decodes or encodes with `simd-json`. Others keep `serde_json`. The fidelity knobs above do not apply to `simd-json` |
//! | `datagen` | [`datagen`] — synthetic storefront-event source (orders, payments, refunds) for a pipeline that needs no broker or bucket. A demo and test source: it keeps no durable progress |
//! | `datagen-apache-avro` | Avro payloads from [`datagen`] instead of JSON (implies `datagen`) |
//! | `tls-roots` | The loader in [`tls`]: the trust roots a TLS client in a third-party connector verifies servers against, from the system trust store and a `root_ca` file, how a reqwest-based client takes them, and whether an endpoint is `https://`. `tls::TlsSection`, the `tls:` key itself, is there without the feature |
//!
//! [Kafka security section]: https://spate.kainth.dev/docs/user-guide/connectors/sources/kafka#security-tls-mtls-sasl
//!
//! # Anatomy of a pipeline
//!
//! One process runs one pipeline (the [user guide] carries the full
//! architecture and its rationale):
//!
//! [user guide]: https://spate.kainth.dev/docs/user-guide/
//!
//! ```text
//!                     ┌───────────────────────────────────────────────┐
//!  std thread         │ lane.poll → deserialize (borrowed) → operator │──try_send──▶ per-shard
//!  (× N)              │ chain (map/filter/flat_map, monomorphized)    │             bounded queues
//!                     └───────────────────────────────────────────────┘                  │
//!                          ▲          sink full? pause lanes, keep polling               ▼
//!                          │                                            ┌───────────────────────────┐
//!                     ┌──────────┐   acks (never block)                 │ sink workers: merge chunks,│
//!                     │ source   │◀───────────────────────────────────── │ seal batches, rotate       │
//!                     │ control  │   watermarks → store/commit          │ replicas, retry; admin     │
//!                     └──────────┘                                      │ server (/metrics, probes)  │
//!                                                                       └───────────────────────────┘
//! ```
//!
//! Delivery is **at-least-once**: a batch's offsets commit only after every
//! record derived from it was durably written (or intentionally dropped).
//! Duplicates are possible after a crash, so design target tables to
//! tolerate replays.
//!
//! # A minimal pipeline
//!
//! Operators are stateful closures or [`ops::Stage`] types chained into a
//! graph; the YAML
//! carries tuning and connector configuration; [`pipeline::Pipeline`]
//! assembles and runs the process. This compiles and runs against the
//! `spate-test` mocks; swap in `KafkaSource::from_component_config` and a
//! ClickHouse sink for the production version (see
//! `examples/kafka_avro_to_clickhouse.rs`):
//!
//! ```
//! use spate::prelude::*;
//! use spate_test::{BytesPassthrough, TestEncoder, capture_sink, scripted_source};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let config = PipelineConfig::from_str(
//!     "pipeline: { name: demo, threads: 1, io_threads: 1 }\n\
//!      admin: { listen: none }\n\
//!      checkpoint: { interval: 100ms }\n\
//!      metrics: { exporter: none }\n\
//!      source: { scripted: {} }\n\
//!      sink: { capture: {} }",
//! )?;
//! let (source, handle) = scripted_source();
//! let (sink, script) = capture_sink(1, 1);
//!
//! let runtime = Pipeline::from_config(config)?
//!     .sink(sink)?
//!     .chains(|ctx| {
//!         // The sink's YAML `chunk:` block (or the default), bound before
//!         // `with_metrics` moves `ctx.pipeline`.
//!         let chunk_cfg = ctx.chunk();
//!         chain_owned::<Vec<u8>, _>(BytesPassthrough)
//!             .with_metrics(ctx.pipeline, "main")
//!             .filter(|payload: &Vec<u8>| !payload.is_empty())
//!             .sink(TestEncoder, KeyHashRouter, chunk_cfg,
//!                   ctx.queues, ctx.budget)
//!             .build()
//!     })
//!     .with_options(RuntimeOptions { handle_signals: false, ..Default::default() })
//!     .into_runtime(source)?;
//!
//! // Drive it: assign a lane, produce, wait for the durable commit.
//! let shutdown = runtime.shutdown_handle();
//! let join = std::thread::spawn(move || runtime.run());
//! handle.assign_lanes(&[(spate::source::LaneId(0), PartitionId(0))]);
//! let last = handle.push(PartitionId(0), None, b"hello");
//! handle.wait_committed(spate_test::HANG, PartitionId(0), last + 1);
//! shutdown.trigger();
//! let report = join.join().expect("join")?;
//! assert_eq!(report.exit_code(), 0);
//! assert!(!script.writes().is_empty());
//! # Ok(())
//! # }
//! ```
//!
//! # Where things live
//!
//! - [`ops`] — the chain builder and operator combinators.
//! - [`source`] / [`sink`] — the connector traits ([`source::Source`],
//!   [`source::SourceLane`], [`sink::ChunkEncoder`], [`sink::ShardWriter`])
//!   and the framework-owned sink pool.
//! - [`pipeline`] — the runtime: pipeline threads, controller, shutdown.
//! - [`checkpoint`] / [`backpressure`] — acknowledgments and flow control.
//! - [`config`] — YAML with `${VAR:-default}` interpolation and opaque
//!   per-connector sections.
//! - [`metrics`] / [`admin`] / [`telemetry`] — observability. The
//!   [`metrics`](https://crates.io/crates/metrics) facade is the
//!   instrumentation API, and [the metrics reference] carries the taxonomy.
//! - Testing your pipelines: the `spate-test` crate (in-memory sources and
//!   sinks with scripting handles).
//!
//! [the metrics reference]: https://spate.kainth.dev/docs/METRICS

pub use spate_core::*;

/// Curated imports for pipeline assemblies: one `use spate::prelude::*;`
/// brings in the builder, chain entry points, and the types every
/// assembly touches.
///
/// Connector constructors are excluded; import those from their
/// feature-gated modules ([`avro`], [`csv`], [`json`], [`kafka`], [`clickhouse`],
/// [`s3`], [`object_store`], [`sqs`], [`datagen`]).
/// Additions to this module are semver-additive; nothing is ever removed.
pub mod prelude {
    pub use spate_core::config::PipelineConfig;
    pub use spate_core::deser::{Owned, RecFamily};
    pub use spate_core::error::ErrorPolicy;
    pub use spate_core::ops::{ChunkConfig, chain, chain_owned};
    pub use spate_core::pipeline::{
        BuildError, ChainCtx, ExitReport, ExitState, Pipeline, PipelineError, PipelineRuntime,
        RuntimeOptions, ShutdownHandle, SinkOptions,
    };
    pub use spate_core::record::PartitionId;
    pub use spate_core::sink::{
        KeyHashRouter, RetrySection, RetrySectionError, SinkBundle, SinkParts, SinkPoolConfig,
    };
    pub use spate_core::telemetry::LogFormat;
}

/// Avro deserialization support (Confluent wire format, schema registry).
#[cfg(feature = "avro")]
pub use spate_avro as avro;

/// CSV and TSV support: stream framers, deserializers into serde types or
/// untyped rows, and a payload encoder.
#[cfg(feature = "csv")]
pub use spate_csv as csv;

/// JSON deserialization (single-document, NDJSON, top-level array) and
/// encoding.
#[cfg(feature = "json")]
pub use spate_json as json;

/// Kafka source, producer sink and feed backend.
#[cfg(feature = "kafka")]
pub use spate_kafka as kafka;

/// ClickHouse sink connector.
#[cfg(feature = "clickhouse")]
pub use spate_clickhouse as clickhouse;

/// The types every object-storage source shares: its config, lane, batch,
/// compression policy and work units.
#[cfg(feature = "s3")]
pub use spate_object_store as object_store;

/// Bounded object-storage (S3) backfill source.
#[cfg(feature = "s3")]
pub use spate_object_store::s3;

/// Amazon SQS work-feed backend.
#[cfg(feature = "sqs")]
pub use spate_sqs as sqs;

/// Synthetic storefront-event source for a pipeline with no prerequisites.
/// A demo and test source; it keeps no durable progress.
#[cfg(feature = "datagen")]
pub use spate_datagen as datagen;

/// Compile-checks the README's example, so it cannot drift from the builder
/// API.
///
/// `cfg(doctest)` is stripped before macro expansion, so `include_str!` never
/// runs in an ordinary build. The README escaping this crate's directory
/// cannot break `cargo publish`, and the file is not appended to the rendered
/// documentation.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
pub struct ReadmeDoctests;

#[cfg(test)]
mod tests {
    /// The Avro format's registry store is reachable at its facade path.
    #[cfg(feature = "avro")]
    #[test]
    fn the_schema_registry_store_is_at_the_facade_path() {
        fn named<T: ?Sized>() {}
        named::<crate::avro::SchemaRegistryStoreConfig>();
    }

    /// The ClickHouse sink's store is reachable at its facade path.
    #[cfg(feature = "clickhouse")]
    #[test]
    fn the_clickhouse_store_is_at_the_facade_path() {
        fn named<T: ?Sized>() {}
        named::<crate::clickhouse::ClickHouseStoreConfig>();
    }

    /// Each S3 source item an application names is reachable at its facade
    /// path: the shared types at `spate::object_store`, and the S3 role, its
    /// store and its unit ids at `spate::s3`. It fails to build when the `s3` feature
    /// leaves out the source, which a run of this package alone shows: in a
    /// workspace run another member's dev-dependency can turn the source on.
    #[cfg(feature = "s3")]
    #[test]
    fn the_s3_source_items_are_at_the_facade_path() {
        use crate::object_store::{
            DESCRIPTOR_VERSION, DescriptorObject, MAX_UNIT_MEMBERS, ObjectBatch, ObjectCompression,
            ObjectLane, ObjectSourceConfig, SplitDescriptor, SplitError, SplitRange,
        };
        use crate::s3::{S3Source, S3StoreConfig, split_id_for, split_id_for_range};
        fn named<T: ?Sized>() {}
        named::<DescriptorObject>();
        named::<ObjectBatch<'_>>();
        named::<ObjectCompression>();
        named::<ObjectLane>();
        named::<S3Source>();
        named::<S3StoreConfig>();
        named::<ObjectSourceConfig>();
        named::<SplitDescriptor>();
        named::<SplitError>();
        named::<SplitRange>();
        let _ = (DESCRIPTOR_VERSION, MAX_UNIT_MEMBERS, split_id_for_range);
        let _ = split_id_for::<[(&str, Option<&str>); 1]>;
    }
}
