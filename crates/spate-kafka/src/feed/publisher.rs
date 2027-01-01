//! [`KafkaFeedPublisher`]: a handle that writes units to the Kafka feed's
//! work topic and reads none, for a process that only publishes, such as a
//! lister run.
//!
//! It shares the worker feed's config checks, startup checks, producer
//! settings and publish path, and holds no consumer, gate or follower.

use super::config::{FeedRole, KafkaFeedConfig, Trusted};
use super::write::Producer;
use super::{Core, check_topics, gone, producer_parts, publish_unit, startup};
use crate::KafkaStoreConfig;
use crate::client::COMPONENT_TYPE;
use spate_core::clock::SyncClock;
use spate_core::error::ConnectError;
use spate_core::feed::{
    Confirmation, Delivery, Feed, FeedError, FeedErrorKind, FeedWaker, Receipt, Unit,
};
use std::sync::Arc;
use std::time::Duration;

/// The clients a publisher creates: the startup checks' admin client and
/// metadata reader, and the producer.
const PUBLISHER_ROLES: [FeedRole; 3] = [FeedRole::Admin, FeedRole::Reader, FeedRole::Producer];

/// A publish-only handle on the Kafka feed, built from the workers' own
/// [`KafkaFeedConfig`].
///
/// It writes each unit to the work topic through one producer with the
/// settings the feed owns, `acks=all` and idempotence included, and a
/// publish's [`Confirmation`] resolves on the write's delivery report. It
/// joins no group, starts none of the feed's consumer, gate and follower
/// threads, and writes no attempt record, so it takes no partition from the workers and charges no unit an
/// attempt. No method waits on I/O.
///
/// It reads no unit: [`receive`](Feed::receive) fails as Fatal, and
/// [`renew`](Feed::renew), [`acknowledge`](Feed::acknowledge) and
/// [`fail`](Feed::fail) name no delivery. Passed to `Pipeline::with_feed` as a
/// worker's feed, it fails the worker at its first read.
///
/// A credential a broker rejects, or a TLS handshake either side rejects,
/// after connecting, or a fatal producer error such as a refused idempotent
/// producer id, stops the handle with the reason, and every later publish
/// fails with it. So does a partition its producer keeps writing through a
/// broker that does not lead it, for longer than
/// [`misplaced_partition_timeout`](KafkaFeedConfig::misplaced_partition_timeout).
/// Dropping the handle reports each publish it has not
/// confirmed to its caller as retryable; a unit published again after a
/// retryable rejection can reach the work topic twice.
pub struct KafkaFeedPublisher {
    core: Arc<Core>,
    producer: Producer,
}

impl std::fmt::Debug for KafkaFeedPublisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaFeedPublisher")
            .field("topic", &self.core.topics().work)
            .finish_non_exhaustive()
    }
}

impl KafkaFeedPublisher {
    /// Check `config` and `store`, build the publisher they name and check
    /// its topics.
    ///
    /// It takes the config a worker takes and refuses any [`KafkaFeedConfig`]
    /// a worker refuses. It accepts a store property that only a worker's
    /// consumers own, such as `group.id`, and a worker refuses that store. Its
    /// writes use the store, `topic`, `delivery_timeout`,
    /// `statistics_interval`, `misplaced_partition_timeout` and the `rdkafka`
    /// passthrough; the other three topic names serve its checks. Connecting runs the checks
    /// [`KafkaFeed::connect`](super::KafkaFeed::connect) runs, on the runtime
    /// `io`, in at most 30 seconds, then builds the producer.
    ///
    /// # Errors
    ///
    /// As [`KafkaFeed::connect`](super::KafkaFeed::connect), less the
    /// failure to start the feed's own threads: [`ConnectErrorKind::Config`](spate_core::error::ConnectErrorKind::Config) for a config
    /// [`KafkaFeedConfig::validate`] or [`KafkaStoreConfig::validate`] refuses, a property of the store's `rdkafka` that the publisher's clients own, a property both `rdkafka` maps set, or a `tls.root_ca` it cannot read, [`ConnectErrorKind::Refused`](spate_core::error::ConnectErrorKind::Refused) for a client configuration
    /// librdkafka refuses, a rejected credential or TLS handshake, a refused
    /// topic read and topics the feed cannot run on, and
    /// [`ConnectErrorKind::Unavailable`](spate_core::error::ConnectErrorKind::Unavailable) when a read of the topics fails
    /// otherwise or the checks take longer than 30 seconds.
    ///
    /// # Panics
    ///
    /// When called from inside an async context, as
    /// [`Handle::block_on`](tokio::runtime::Handle::block_on) does.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_core::feed::{Feed as _, Unit};
    /// use spate_kafka::{KafkaFeedConfig, KafkaFeedPublisher, KafkaStoreConfig};
    ///
    /// # fn run(io: &tokio::runtime::Handle) -> Result<(), Box<dyn std::error::Error>> {
    /// let config = KafkaFeedConfig::new("workers", "units", "units-retry", "units-dead", "units-attempts");
    /// let publisher = KafkaFeedPublisher::connect(config, KafkaStoreConfig::new("kafka-1:9092"), io)?;
    /// let confirmation = publisher.publish(Unit::new("unit-1", b"body".to_vec()));
    /// io.block_on(confirmation)?;
    /// # Ok(()) }
    /// ```
    pub fn connect(
        config: KafkaFeedConfig,
        store: KafkaStoreConfig,
        io: &tokio::runtime::Handle,
    ) -> Result<KafkaFeedPublisher, ConnectError> {
        store.validate()?;
        Self::connect_with(
            config,
            store,
            spate_core::config::SectionPath::unplaced(COMPONENT_TYPE),
            io,
            startup::Scope::All,
            startup::CONNECT_BOUND,
        )
    }

    /// [`connect`](Self::connect) over the pipeline's `feed:` section and
    /// the `kafka` store it names with `store:` beside `kafka:`, as
    /// [`KafkaFeed::from_section`](super::KafkaFeed::from_section) reads them.
    ///
    /// # Errors
    ///
    /// As [`KafkaFeed::from_section`](super::KafkaFeed::from_section) for
    /// the section and its store, and otherwise as [`connect`](Self::connect).
    ///
    /// # Panics
    ///
    /// As [`connect`](Self::connect).
    pub fn from_section(
        section: &spate_core::config::FeedSection,
        io: &tokio::runtime::Handle,
    ) -> Result<KafkaFeedPublisher, ConnectError> {
        let config = KafkaFeedConfig::from_section(section)?;
        let store = section.backend().store_of(COMPONENT_TYPE)?;
        Self::connect_with(
            config,
            KafkaStoreConfig::from_component_config(store)?,
            store.path(),
            io,
            startup::Scope::All,
            startup::CONNECT_BOUND,
        )
    }

    /// [`connect`](Self::connect) with only the checks that the topics
    /// exist, for rdkafka's MockCluster, which answers no request for a
    /// topic's configuration.
    ///
    /// # Errors
    ///
    /// As [`connect`](Self::connect), less the configuration checks.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn connect_without_config_checks(
        config: KafkaFeedConfig,
        store: KafkaStoreConfig,
        io: &tokio::runtime::Handle,
    ) -> Result<KafkaFeedPublisher, ConnectError> {
        store.validate()?;
        Self::connect_with(
            config,
            store,
            spate_core::config::SectionPath::unplaced(COMPONENT_TYPE),
            io,
            startup::Scope::Existence,
            startup::CONNECT_BOUND,
        )
    }

    /// The publisher over `config` and `store`, the store already validated
    /// at `store_at`.
    pub(crate) fn connect_with(
        config: KafkaFeedConfig,
        store: KafkaStoreConfig,
        store_at: spate_core::config::SectionPath,
        io: &tokio::runtime::Handle,
        scope: startup::Scope,
        bound: Duration,
    ) -> Result<KafkaFeedPublisher, ConnectError> {
        config.validate()?;
        let config = Trusted::new(config, store, store_at, &PUBLISHER_ROLES)?;
        crate::security::warn_sasl_plaintext(&config.store().rdkafka, config.store_at());
        // A publisher's only timed reads are in the connect checks, which the
        // feed's tests drive on a test clock.
        let clock = SyncClock::system();
        let checked = check_topics(&config, io, scope, bound, clock.clone())?;
        let (core, producer) = producer_parts(&config, checked.attempt_partitions, clock)?;
        log_started(&config, &checked);
        Ok(KafkaFeedPublisher { core, producer })
    }

    #[cfg(test)]
    pub(crate) fn core(&self) -> &Arc<Core> {
        &self.core
    }

    #[cfg(test)]
    pub(crate) fn producer(&self) -> &Producer {
        &self.producer
    }

    #[cfg(test)]
    pub(crate) fn from_parts(core: Arc<Core>, producer: Producer) -> KafkaFeedPublisher {
        KafkaFeedPublisher { core, producer }
    }
}

/// Log the INFO line a publisher that connected writes: its work topic and
/// what the startup checks read of it, each value as [`startup::reported`]
/// prints it. It names no group, since the publisher joins none.
pub(super) fn log_started(config: &KafkaFeedConfig, checked: &startup::Checked) {
    use startup::reported;
    tracing::info!(
        topic = %config.topic,
        cleanup_policy = %reported(checked.cleanup_policy.as_deref()),
        timestamp_type = %reported(checked.timestamp_type.as_deref()),
        "the Kafka feed's publisher started"
    );
}

impl Feed for KafkaFeedPublisher {
    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    fn set_waker(&self, _waker: FeedWaker) {}

    fn receive(&self, _max: usize) -> Result<Vec<Delivery>, FeedError> {
        Err(FeedError::new(
            FeedErrorKind::Fatal,
            "a KafkaFeedPublisher only publishes and delivers no unit; a worker reads a feed \
             built with KafkaFeed::connect",
        ))
    }

    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        Err(gone(receipt))
    }

    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        Err(gone(receipt))
    }

    fn fail(&self, receipt: Receipt, _reason: &str) -> Result<(), FeedError> {
        Err(gone(receipt))
    }

    fn publish(&self, unit: Unit) -> Confirmation {
        publish_unit(&self.core, &self.producer, &unit)
    }
}
