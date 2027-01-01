#![cfg_attr(docsrs, feature(doc_cfg))]
// `loom` is never set in a published build, so its cfg carries no badge.
#![cfg_attr(docsrs, doc(auto_cfg(hide(loom))))]
#![doc(html_logo_url = "https://spate.kainth.dev/img/brand/avatar.svg")]
#![doc(html_favicon_url = "https://spate.kainth.dev/img/favicon.svg")]
//! At-least-once streaming ETL for Rust.
//!
//! Spate is for teams that load millions of events a second into an analytical
//! store and must keep compute costs low. A pipeline is one Rust binary, and you
//! do not operate a cluster.
//!
//! Your application needs only this crate. The crate contains the engine. Each
//! connector is a module, and a cargo feature turns it on.
//!
//! This reference describes each type. The [user guide] explains the concepts.
//!
//! # Install
//!
//! No connector is on by default. Add the features for the connectors that you
//! need:
//!
//! ```sh
//! cargo add spate --features kafka,clickhouse,avro
//! ```
//!
//! # Example
//!
//! You write the transform in Rust. A YAML file configures the connectors and the
//! tuning. This complete program uses the test source and the test sink from the
//! [`spate-test`] crate:
//!
//! ```no_run
//! use spate::prelude::*;
//! use spate_test::{TestDeserializer, TestEncoder, capture_sink, scripted_source};
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let config = PipelineConfig::from_str(
//!         "pipeline: { name: demo, threads: 1 }\n\
//!          checkpoint: { interval: 100ms }\n\
//!          source: { scripted: {} }\n\
//!          sink: { capture: {} }",
//!     )?;
//!     let (source, _handle) = scripted_source();
//!     let (sink, _script) = capture_sink(1, 1);
//!
//!     let report = Pipeline::from_config(config)?
//!         .sink(sink)?
//!         .chains(|ctx| {
//!             // The sink's YAML `chunk:` block, or the default.
//!             let chunk_cfg = ctx.chunk();
//!             chain_owned::<Vec<u8>, _>(TestDeserializer::split_on(b','), &ctx.pipeline, "main")
//!                 .filter(|word: &Vec<u8>| !word.is_empty())
//!                 .map(|word: Vec<u8>| word.to_ascii_uppercase())
//!                 .sink(TestEncoder, KeyHashRouter, chunk_cfg, ctx.queues, ctx.budget)
//!                 .build()
//!         })
//!         .run(source)?;
//!
//!     report.log();
//!     std::process::exit(report.exit_code());
//! }
//! ```
//!
//! To connect real systems, replace the test source, the test sink and their
//! formats. The operators between them do not change. The [examples] include
//! complete production pipelines.
//!
//! # How a pipeline runs
//!
//! One process runs one pipeline:
//!
//! 1. **Extract.** Pipeline threads share the partitions of the [`Source`]. Each
//!    thread reads its own partitions through a [`SourceLane`].
//! 2. **Transform.** The same thread decodes each record with a [`Deserializer`]
//!    and runs your [operators](ops). If a record fails, Spate skips it or stops
//!    the pipeline. You choose which with an [`ErrorPolicy`].
//! 3. **Load.** The thread encodes the records with a [`ChunkEncoder`]. It puts
//!    them into a queue for each shard of the destination. Workers write the
//!    records in batches through a [`ShardWriter`]. They retry a
//!    write that fails for a temporary reason.
//! 4. **Commit.** When the destination confirms a batch, the
//!    [checkpointer](checkpoint) can move the saved position of the source forward.
//!
//! Each shard queue has a size limit. If the destination is slow, the queue becomes
//! full. Spate then pauses the source, but continues to poll it.
//!
//! [Architecture] has the details and a diagram.
//!
//! # Delivery
//!
//! Delivery is at-least-once. Spate saves the position of a source only after the
//! sink writes the records, or after your pipeline drops them on purpose.
//!
//! **Some records can arrive twice.** After a crash, Spate reads again from the last
//! saved position. Some of those records can already be in the destination. Design
//! your tables to accept duplicates.
//!
//! [Delivery guarantees] explains how this works. It also links to the cases where a
//! source or a feed can lose a record.
//!
//! # Connectors
//!
//! Each connector is a module, and the feature turns it on.
//!
//! ## Sources
//!
//! A source reads the records into the pipeline.
//!
//! | Module | Feature | Description |
//! |---|---|---|
//! | [`kafka`] | `kafka` | Reads the partitions of a Kafka topic |
//! | [`s3`] | `s3` | Reads objects from S3. It needs a [feed](#feeds). Its shared types are in [`object_store`] |
//! | [`datagen`] | `datagen` | Makes synthetic events for demos and tests |
//!
//! ## Sinks
//!
//! A sink writes the records to the destination.
//!
//! | Module | Feature | Description |
//! |---|---|---|
//! | [`clickhouse`] | `clickhouse` | Writes batches of rows to ClickHouse tables |
//! | [`kafka`] | `kafka` | Writes messages to a Kafka topic |
//!
//! ## Formats
//!
//! A format decodes the bytes from a source into records. Some formats can also
//! encode records for a sink.
//!
//! | Module | Feature | Description |
//! |---|---|---|
//! | [`avro`] | `avro` | Decodes Avro, with a fixed schema or with schemas from a schema registry |
//! | [`csv`] | `csv` | Decodes and encodes CSV and TSV |
//! | [`json`] | `json` | Decodes and encodes JSON |
//!
//! ## Feeds
//!
//! A feed tells a source which objects to read. Only a source that reads objects
//! needs one. For one worker or a test, the in-process feed in [`feed`] needs no
//! feature.
//!
//! | Module | Feature | Description |
//! |---|---|---|
//! | [`sqs`] | `sqs` | Gets the work from an Amazon SQS queue |
//! | [`kafka`] | `kafka` | Gets the work from Kafka topics |
//!
//! ## Your own connector
//!
//! To write a connector, implement the traits in [`source`], [`deser`], [`sink`] or
//! [`feed`]. [Extending Spate] shows how.
//!
//! # Other features
//!
//! These features add to a connector or to the engine.
//!
//! The pages of a connector can show a different name for a feature, because they
//! use the name from the connector's own crate. For example, a [`clickhouse`] page
//! shows `time` for `clickhouse-time`. A [`json`] page shows `simd-json` for
//! `json-simd`.
//!
//! | Feature | Enables |
//! |---|---|
//! | `kafka-tls` | TLS, mTLS and SASL for [`kafka`] |
//! | `clickhouse-uuid` | `uuid::Uuid` fields for `UUID` columns |
//! | `clickhouse-chrono` | `chrono` fields for date and time columns |
//! | `clickhouse-time` | `time` crate fields for date and time columns |
//! | `clickhouse-rust-decimal` | Conversions between `rust_decimal::Decimal` and the types for `Decimal` columns |
//! | `json-float-roundtrip` | Reads each decimal number as the nearest `f64` |
//! | `json-arbitrary-precision` | Numbers of any size. This changes `serde_json` for your whole build |
//! | `json-raw-value` | Fields that keep the original JSON text |
//! | `json-simd` | `JsonFormat::with_simd_json`, which uses `simd-json` to read and write |
//! | `datagen-apache-avro` | The Avro encoding in [`datagen`]. JSON stays the default |
//! | `tls-roots` | A loader for TLS root certificates in [`tls`], for a connector that you write |
//!
//! # Where to start
//!
//! - **Build a pipeline:** [`prelude`], [`pipeline`] and [`ops`].
//! - **Configure it:** [`config`].
//! - **Run it in production:** [`metrics`], [`admin`] and [`telemetry`].
//! - **Test it:** the [`spate-test`] crate.
//!
//! [`Source`]: source::Source
//! [`SourceLane`]: source::SourceLane
//! [`Deserializer`]: deser::Deserializer
//! [`ChunkEncoder`]: sink::ChunkEncoder
//! [`ShardWriter`]: sink::ShardWriter
//! [`spate-test`]: https://docs.rs/spate-test
//! [user guide]: https://spate.kainth.dev/docs/user/
//! [examples]: https://github.com/spate-etl/spate/blob/main/crates/spate/examples/README.md
//! [Architecture]: https://spate.kainth.dev/docs/user/concepts/architecture
//! [Delivery guarantees]: https://spate.kainth.dev/docs/user/concepts/delivery-guarantees
//! [Extending Spate]: https://spate.kainth.dev/docs/user/extending

pub use spate_core::*;

/// The imports that most pipelines need.
///
/// `use spate::prelude::*;` brings in the builder, the entry points of a chain,
/// and the types that every pipeline uses.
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

// rustdoc puts a comment on an inlined re-export before the crate's own text, so
// these carry none.
#[cfg(feature = "avro")]
#[doc(inline)]
pub use spate_avro as avro;

#[cfg(feature = "csv")]
#[doc(inline)]
pub use spate_csv as csv;

#[cfg(feature = "json")]
#[doc(inline)]
pub use spate_json as json;

#[cfg(feature = "kafka")]
#[doc(inline)]
pub use spate_kafka as kafka;

#[cfg(feature = "clickhouse")]
#[doc(inline)]
pub use spate_clickhouse as clickhouse;

#[cfg(feature = "s3")]
#[doc(inline)]
pub use spate_object_store as object_store;

#[cfg(feature = "s3")]
#[doc(inline)]
pub use spate_object_store::s3;

#[cfg(feature = "sqs")]
#[doc(inline)]
pub use spate_sqs as sqs;

#[cfg(feature = "datagen")]
#[doc(inline)]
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
