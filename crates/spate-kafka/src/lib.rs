//! Kafka source, producer sink and work feed for the Spate framework.
//!
//! # Source
//!
//! Built on `rdkafka` with **one consumer per process** by default: partitions
//! are split into per-partition queues (`split_partition_queue`) and fanned
//! across pipeline threads as [`SourceLane`](spate_core::source::SourceLane)s,
//! keeping payload borrows local to the polling thread with zero copies.
//! Offsets are stored when checkpoint watermarks advance and committed on
//! an interval; rebalances and shutdown share the framework's drain
//! choreography, with completion deferred until draining and a synchronous
//! commit have finished (see [`KafkaSource`] docs).
//!
//! One topic per pipeline: the framework's `PartitionId` is the Kafka
//! partition number. Kafka tombstones (null payloads) surface as empty
//! payload slices.
//!
//! Each payload reports its topic through its attributes, and its message's
//! headers when [`KafkaSourceConfig::headers`] is set.
//!
//! Configuration is read from the pipeline's opaque `source: { kafka: ... }`
//! section and the `kafka` store it names with `store:`; see
//! [`KafkaSourceConfig`] and [`KafkaStoreConfig`] for the schema and the raw
//! `rdkafka:` passthroughs (framework-owned properties are validated and
//! rejected with explanations).
//!
//! ```yaml
//! stores:
//!   cluster:
//!     kafka:
//!       brokers: ${KAFKA_BROKERS:-localhost:9092}
//! source:
//!   store: cluster
//!   kafka:
//!     topic: orders
//!     group_id: orders-etl
//!     commit_interval: 5s
//!     rdkafka:
//!       fetch.message.max.bytes: "1048576"
//! ```
//!
//! Observability: besides the framework's `spate_source_*` stage metrics, the
//! source translates librdkafka's statistics snapshot (emitted every
//! `statistics_interval`, default 5s) into connector-owned
//! `spate_kafka_source_*` families, covering transport totals, per-broker
//! health and round-trip time, client-side queue saturation, and
//! consumer-group stability. [The metrics reference] carries the full table under Kafka
//! source; setting `statistics_interval: 0s` disables the families.
//!
//! # Sink
//!
//! [`KafkaSink`] is the producer half: a pipeline terminates in a Kafka
//! topic through the framework's sink seam. The framework owns batching,
//! retry, backpressure and drain (ADR-0006), and the connector supplies two
//! halves:
//!
//! - **CPU half** ([`KafkaEncoder`] over a [`MessageEncoder`]): on pipeline
//!   threads, each record becomes one Kafka message (key, headers, payload).
//! - **I/O half** ([`KafkaWriter`]): a shard worker hands the writer a sealed
//!   batch, and the writer produces its messages and returns only after
//!   **every** delivery report confirmed. A batch is acknowledged, and source
//!   watermarks advance, only then.
//!
//! One topic per sink: fan-out to several topics is the chain's `split`
//! terminal with one Kafka sink per topic. Delivery is **at-least-once**.
//! `enable.idempotence` (forced on) dedupes only librdkafka's own retries
//! within a session. A framework batch retry after partial delivery
//! produces the delivered prefix again, and a crash replay produces
//! re-batched data again. [`KafkaSinkConfig`] holds the
//! `sink: { kafka: ... }` configuration schema.
//!
//! # Feed
//!
//! [`KafkaFeed`] is a work feed backend: it carries work units on a work
//! topic that every worker reads as one consumer group, and moves a failed
//! unit to a retry topic, or at the attempt cap to a dead-letter topic.
//! `main()` decodes the pipeline's `feed: { kafka: ... }` section into a
//! [`KafkaFeedConfig`], builds the feed from it with [`KafkaFeed::connect`],
//! and passes it to `Pipeline::with_feed`. Code that builds its pipeline without a
//! file starts from [`KafkaFeedConfig::new`]. A process that only publishes,
//! such as a lister run, builds a [`KafkaFeedPublisher`] from the same
//! config, which joins no group.
//!
//! This crate re-exports nothing from `rdkafka`: its types
//! stay out of public signatures so `rdkafka` major bumps are not breaking
//! changes here (INV-6; ADR-0011).
//!
//! [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics

#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod bench_seams;
mod client;
mod config;
mod context;
mod epoch;
mod error;
mod feed;
mod lane;
mod metrics;
mod misplaced;
mod security;
mod sink;
mod source;
mod store;
#[cfg(test)]
mod testutil;

pub use config::KafkaSourceConfig;
pub use feed::config::KafkaFeedConfig;
#[cfg(feature = "testing")]
#[doc(hidden)]
pub use feed::seams as feed_seams;
pub use feed::{KafkaFeed, KafkaFeedPublisher};
pub use lane::{KafkaBatch, KafkaLane};
pub use sink::{
    BytesKeyFn, KafkaCompression, KafkaEncoder, KafkaEndpoint, KafkaFormatEncoder, KafkaMessage,
    KafkaSink, KafkaSinkConfig, KafkaWriter, KeyFn, MessageEncoder,
};
pub use source::KafkaSource;
pub use store::KafkaStoreConfig;

#[cfg(test)]
mod tests {
    use std::panic::{RefUnwindSafe, UnwindSafe};

    /// The public types keep their auto traits: each is `Send` and `Sync`,
    /// and `KafkaWriter`, which holds the writer's clock, is also
    /// `UnwindSafe` and `RefUnwindSafe`.
    #[test]
    fn public_types_keep_their_auto_traits() {
        fn shared<T: Send + Sync>() {}
        fn unwind_safe<T: UnwindSafe + RefUnwindSafe>() {}
        shared::<crate::KafkaSource>();
        shared::<crate::KafkaSink>();
        shared::<crate::KafkaWriter>();
        shared::<crate::sink::KafkaEndpoint>();
        shared::<crate::feed::KafkaFeed>();
        shared::<crate::feed::KafkaFeedPublisher>();
        unwind_safe::<crate::KafkaWriter>();
    }

    /// One empty `topic` is refused at its full path in every Kafka section:
    /// a `sinks:` entry, the single `sink:`, the source and the feed.
    #[test]
    fn an_empty_topic_is_refused_at_its_path_in_every_section() {
        use spate_core::config::{FeedSection, PipelineConfig};

        let sink = "{ store: cluster, kafka: { topic: \"\" } }";
        for (sinks, name, want) in [
            (
                format!("sinks:\n  eu: {sink}\n"),
                "eu",
                "sinks.eu.kafka.topic",
            ),
            (format!("sink: {sink}\n"), "default", "sink.kafka.topic"),
        ] {
            let yaml = format!(
                "pipeline: {{ name: demo }}\n\
                 stores: {{ cluster: {{ kafka: {{ brokers: \"localhost:9092\" }} }} }}\n\
                 source: {{ memory: {{}} }}\n{sinks}"
            );
            let cfg = PipelineConfig::from_str(&yaml).expect("loads");
            let section = cfg.sink_config(name).expect("declared");
            let err = crate::KafkaSink::from_component_config(section)
                .map(drop)
                .expect_err("empty topic");
            assert_eq!(err.to_string(), format!("{want}: must not be empty"));
        }

        let source = spate_test::component_config("kafka", "  topic: \"\"\n  group_id: g\n");
        let err = crate::KafkaSourceConfig::from_component_config(&source)
            .map(drop)
            .expect_err("empty topic");
        assert_eq!(err.to_string(), "source.kafka.topic: must not be empty");

        let feed: FeedSection = serde_yaml::from_str(
            "kafka:\n  group_id: g\n  topic: \"\"\n  \
             retry_topic: r\n  dead_letter_topic: d\n  attempt_topic: a\n",
        )
        .expect("yaml");
        let err = crate::feed::KafkaFeedConfig::from_section(&feed)
            .map(drop)
            .expect_err("empty topic");
        assert_eq!(err.to_string(), "feed.kafka.topic: must not be empty");
    }
}
