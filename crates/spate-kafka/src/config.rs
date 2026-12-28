//! Kafka source configuration: typed fields plus a validated raw
//! librdkafka property passthrough, beside the `kafka` store that holds the
//! connection.

use crate::KafkaStoreConfig;
use crate::client::{Base, COMPONENT_TYPE, Keys, Passthrough, Role};
use serde::Deserialize;
use spate_core::config::{
    ComponentConfig, ConfigError, DurationBounds, SectionPath, check_duration, redact,
};
use spate_core::tls::TlsSection;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::time::Duration;

/// One of the source's consumers, and the properties it owns beyond the base
/// in [`crate::client`]. Setting one through the passthrough is rejected at
/// load time with the reason given here, because overriding it silently
/// breaks the framework's delivery guarantees or its threading model.
///
/// The second field is the consumer's index when the source runs more than
/// one, and suffixes its `client.id`.
pub(crate) struct Consumer<'a>(pub(crate) &'a KafkaSourceConfig, pub(crate) Option<usize>);

impl<'a> Consumer<'a> {
    /// Consumer `k` of `config`'s [`KafkaSourceConfig::consumers`], indexed
    /// only when there is more than one.
    pub(crate) fn member(config: &'a KafkaSourceConfig, k: usize) -> Consumer<'a> {
        Consumer(config, (config.consumers > 1).then_some(k))
    }
}

impl Role for Consumer<'_> {
    fn name(&self) -> &'static str {
        "consumer"
    }

    fn statistics(&self) -> bool {
        true
    }

    fn instance(&self) -> Option<usize> {
        self.1
    }

    fn defaults(&self) -> &'static [(&'static str, &'static str)] {
        // Each partition queue is split, so librdkafka's queue thresholds apply
        // per partition, and a partition that reaches one is not fetched again
        // for `fetch.queue.backoff.ms`. A lane drains a full queue well inside
        // librdkafka's 1000 ms, and its pipeline thread then waits on an empty
        // queue for the rest of the backoff.
        &[("fetch.queue.backoff.ms", "10")]
    }

    fn declare(&self, keys: &mut Keys<'_>) {
        keys.own(
            "group.id",
            &self.0.group_id,
            "owned by the typed `group_id` field",
        );
        // The framework's commit mechanism: offsets are stored explicitly
        // when checkpoint watermarks advance and committed on an interval.
        keys.own(
            "enable.auto.offset.store",
            "false",
            "the framework stores offsets itself when checkpoint watermarks \
             advance; overriding this breaks at-least-once delivery",
        );
        keys.own(
            "enable.auto.commit",
            "true",
            "interval auto-commit of framework-stored offsets is the commit \
             mechanism; disabling it means nothing is ever committed",
        );
        keys.own_if(
            true,
            "auto.commit.interval.ms",
            || self.0.commit_interval.as_millis().to_string(),
            "owned by the typed `commit_interval` field",
        );
        keys.own(
            "enable.partition.eof",
            "false",
            "EOF events would pollute the partition queues the pipeline polls",
        );
        keys.forbid(
            "auto.commit.enable",
            "a deprecated librdkafka topic property the consumer does not \
             read; the framework commits through `enable.auto.commit`, which \
             it owns",
        );
        // The source settles every start under `latest` itself. librdkafka's
        // policy then only moves a fetch position the log no longer holds, where
        // the end would skip the records it keeps.
        if self.0.uncommitted_start() == Some(rdkafka::Offset::End) {
            let key = self
                .0
                .reset_policy()
                .map_or("auto.offset.reset", |(key, _)| key);
            keys.set(key, "earliest");
        }
        keys.forbid(
            "group.protocol",
            "only the classic consumer group protocol is supported today \
             (eager assignment is a framework invariant)",
        );
    }
}

fn default_consumers() -> usize {
    1
}

fn default_commit_interval() -> Duration {
    Duration::from_secs(5)
}

fn default_startup_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_assignment_timeout() -> Duration {
    Duration::from_mins(5)
}

pub(crate) fn default_misplaced_partition_timeout() -> Duration {
    Duration::from_mins(1)
}

fn default_statistics_interval() -> Duration {
    Duration::from_secs(5)
}

/// Configuration of a [`KafkaSource`](crate::KafkaSource), deserialized
/// from the pipeline's opaque `source: { kafka: ... }` section.
///
/// Construct with [`KafkaSourceConfig::new`] and set the optional fields.
/// The struct is `#[non_exhaustive]` so new knobs can be added without
/// breaking callers.
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaSourceConfig {
    /// The topic to consume. One topic per pipeline: the framework's
    /// `PartitionId` is the Kafka partition number, which is only unique
    /// within a single topic. [`validate`](Self::validate) refuses a name with
    /// a leading `^`, which the client reads as a subscription pattern, and a
    /// name Apache Kafka and Redpanda refuse: over 249 characters, `.` or `..`,
    /// or holding anything but ASCII letters, digits, `.`, `_` and `-`.
    pub topic: String,
    /// Consumer group id.
    pub group_id: String,
    /// How many consumers this process runs, at least 1. Each is a separate
    /// member of `group_id` that owns its own share of the topic's
    /// partitions, and puts one more Fetch in flight on each broker that
    /// leads one of them. Each also adds its own librdkafka threads, a
    /// connection per broker, a group coordinator connection and, under SASL,
    /// its own session. Consumers beyond the partition count hold nothing.
    ///
    /// Above 1, consumer `k` sends `client.id` with a `-<k>` suffix, so a
    /// broker quota on the unsuffixed id does not apply to it, and its
    /// statistics carry a `client="consumer-<k>"` label. Static membership
    /// (`group.instance.id`) requires 1.
    #[serde(default = "default_consumers")]
    pub consumers: usize,
    /// How often stored offsets are auto-committed
    /// (librdkafka `auto.commit.interval.ms`). librdkafka reads the value in
    /// whole milliseconds up to 24h and turns interval commits off at 0, so
    /// [`validate`](Self::validate) refuses a value under 1ms or above 24h.
    #[serde(with = "humantime_serde", default = "default_commit_interval")]
    pub commit_interval: Duration,
    /// How long to wait for the first partition assignment before the
    /// source reports a fatal startup error, which names the last consumer
    /// error and how long ago it arrived. If the group has taken the join of
    /// every consumer by then, the source keeps waiting under
    /// [`assignment_timeout`](Self::assignment_timeout). The group takes a
    /// static member's join (`group.instance.id`) only when it assigns
    /// partitions, so this deadline bounds that member's whole wait. It also
    /// ends a run that is retrying a start position when it passes. Zero
    /// disables the deadline, and the source waits for as long as the group
    /// takes.
    #[serde(with = "humantime_serde", default = "default_startup_timeout")]
    pub startup_timeout: Duration,
    /// How long the source may run with no assignment, after having had one,
    /// before it reports a fatal error, which names the last consumer error
    /// and how long ago it arrived. Measured from the moment ownership is
    /// released, cleared by the next accepted assignment, including an empty
    /// one. It also bounds a first assignment that outlasts
    /// [`startup_timeout`](Self::startup_timeout) in a group that has taken the
    /// join, and is then measured from the start. Zero disables the deadline.
    #[serde(with = "humantime_serde", default = "default_assignment_timeout")]
    pub assignment_timeout: Duration,
    /// How long an owned partition may be fetched from a broker other than
    /// its leader before the source reports a fatal error, which names the
    /// partition and both brokers. Read from the statistics snapshots, so
    /// it needs `statistics_interval` above zero, and the error also waits
    /// for three consecutive snapshots that show it. The check is off when
    /// the store's or the source's `rdkafka` sets a non-empty `client.rack`,
    /// since fetching from a follower is then expected. Zero disables it.
    #[serde(
        with = "humantime_serde",
        default = "default_misplaced_partition_timeout"
    )]
    pub misplaced_partition_timeout: Duration,
    /// librdkafka statistics emission interval, feeding the lag metrics and
    /// the connector's `spate_kafka_source_*` families (broker health,
    /// latency, queue saturation, group stability), and the check behind
    /// [`misplaced_partition_timeout`](Self::misplaced_partition_timeout).
    /// Zero disables statistics, and those families and that check with it.
    /// librdkafka reads the value in whole milliseconds up to 24h, so
    /// [`validate`](Self::validate) refuses a non-zero value under 1ms or above
    /// 24h. [The metrics reference] tabulates them under Kafka source.
    ///
    /// [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics
    #[serde(with = "humantime_serde", default = "default_statistics_interval")]
    pub statistics_interval: Duration,
    /// Whether each payload reports its message's headers through its
    /// attributes. Off by default, when the attributes carry the topic alone
    /// and no header block is read.
    ///
    /// The client parses a message's headers on their first read and keeps
    /// the parsed list until the lane's batch is released. Each parsed header
    /// takes about 50 bytes beyond its name and value, so at librdkafka's cap
    /// of 100,000 headers one message's list takes about 5 MB. A pipeline
    /// thread holds one batch of up to `max_records` messages at a time. The
    /// source's queued-bytes metric does not count this memory.
    ///
    /// Headers come in the order produced, repeated names included. A null
    /// value is `None`, and an empty value is `Some` of no bytes. A name is
    /// bytes, and one that holds a NUL byte reads up to it. A message with a
    /// header block that librdkafka refuses reads as having no headers, and its
    /// payload is delivered unchanged. librdkafka refuses a block of more than
    /// 100,000 headers, and one that does not parse.
    #[serde(default)]
    pub headers: bool,
    /// Raw librdkafka properties for the source's consumers, applied after
    /// the store's `rdkafka` and verbatim after validation, except that the
    /// consumer reads an `auto.offset.reset` of `latest` as `earliest`, since
    /// the source settles each start under `latest` itself. Every rule below
    /// reads this map and the store's as one. Framework-owned properties (see
    /// crate docs) are rejected, and so are connection properties
    /// (`security.protocol`, `ssl.*`, `sasl.*`, `enable.ssl.*`,
    /// `enable.sasl.*`, `https.ca.*`), which go in the store, and any property
    /// the store's `rdkafka` also sets. With the `tls` feature and vendored
    /// OpenSSL, when neither map names `ssl.ca.location` or `ssl.ca.pem` and
    /// the store sets no `tls.root_ca`, the consumers get
    /// `ssl.ca.location: probe` unless `SSL_CERT_FILE` or `SSL_CERT_DIR` is
    /// set; a build linked against the system OpenSSL keeps librdkafka's
    /// native CA default.
    ///
    /// The framework sets no prefetch cap of its own, so
    /// `queued.min.messages` (default 100000) and
    /// `queued.max.messages.kbytes` (default 65536) sit at librdkafka's
    /// defaults and bound memory *per assigned partition*, which is
    /// per-partition because this source splits partition queues; on an
    /// unsplit consumer the byte cap would apply once, to the whole client.
    ///
    /// librdkafka multiplies the kbytes figure by 1000, so the default is
    /// 65.5 MB per partition and a 100-partition assignment can hold up to
    /// ~6.6 GB of prefetched messages.
    ///
    /// Both thresholds count what will be delivered. A fetch response stays
    /// in memory until its last record or transaction marker is polled, and
    /// the records of an aborted transaction in it are not counted, so a
    /// topic that carries aborted transactions can hold more than these
    /// figures while its partition is polled slowly.
    ///
    /// Lowering them here caps that, at a throughput cost that is steep on a
    /// backlogged consumer. Note also that librdkafka clamps `fetch.max.bytes`
    /// to `queued.max.messages.kbytes * 1024` unless `fetch.max.bytes` is set
    /// explicitly, so capping the queue silently shrinks the fetch size too.
    ///
    /// A partition whose queue reaches either threshold is not fetched again
    /// for `fetch.queue.backoff.ms`, which the source sets to 10 ms unless
    /// this map sets it.
    ///
    /// The source leaves `check.crcs` at librdkafka's default, which is off.
    /// A batch with bytes that changed after its checksum was computed is then
    /// delivered as read, and the committed offset moves past it. With
    /// `check.crcs: "true"` such a batch is a fatal error, and the source stops
    /// at it again after a restart. The checksum finds accidental damage only.
    ///
    /// The consumers send a `client.id` of `spate-source-consumer` unless
    /// either map sets one. [`consumers`](Self::consumers) says how the id
    /// changes above one consumer.
    #[serde(default)]
    pub rdkafka: BTreeMap<String, String>,
    /// The store's `rdkafka` with this one merged over it, which
    /// [`resolve`](Self::resolve) sets. `None` before.
    #[serde(skip)]
    passthrough: Option<Passthrough>,
}

// Hand-written: the `rdkafka` map carries credentials. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl std::fmt::Debug for KafkaSourceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let KafkaSourceConfig {
            topic,
            group_id,
            consumers,
            commit_interval,
            startup_timeout,
            assignment_timeout,
            misplaced_partition_timeout,
            statistics_interval,
            headers,
            rdkafka,
            // The store's map and `rdkafka` again, which `Debug` shows above
            // and on the store.
            passthrough: _,
        } = self;
        f.debug_struct("KafkaSourceConfig")
            .field("topic", topic)
            .field("group_id", group_id)
            .field("consumers", consumers)
            .field("commit_interval", commit_interval)
            .field("startup_timeout", startup_timeout)
            .field("assignment_timeout", assignment_timeout)
            .field("misplaced_partition_timeout", misplaced_partition_timeout)
            .field("statistics_interval", statistics_interval)
            .field("headers", headers)
            .field("rdkafka", &redact::map(rdkafka.keys()))
            .finish()
    }
}

impl KafkaSourceConfig {
    /// A config for `topic` and `group_id`. Every other field starts at its
    /// YAML default. The brokers come from the
    /// [`KafkaStoreConfig`] the source is built with.
    #[must_use]
    pub fn new(topic: impl Into<String>, group_id: impl Into<String>) -> KafkaSourceConfig {
        KafkaSourceConfig {
            topic: topic.into(),
            group_id: group_id.into(),
            consumers: default_consumers(),
            commit_interval: default_commit_interval(),
            startup_timeout: default_startup_timeout(),
            assignment_timeout: default_assignment_timeout(),
            misplaced_partition_timeout: default_misplaced_partition_timeout(),
            statistics_interval: default_statistics_interval(),
            headers: false,
            rdkafka: BTreeMap::new(),
            passthrough: None,
        }
    }

    /// Deserialize and validate from the pipeline's opaque component
    /// section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section names a component other
    /// than `kafka`, when it does not deserialize into this type, or when
    /// [`validate`](Self::validate) refuses it.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: KafkaSourceConfig = section.deserialize_kind(COMPONENT_TYPE)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Cross-field validation, including the passthrough denylist. The rules
    /// that read the store's `rdkafka` too run when the source is built with
    /// its store.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] for the first setting it refuses, starting
    /// at `source.kafka`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let at = SectionPath::source(COMPONENT_TYPE);
        if self.topic.trim().is_empty() {
            return Err(at.invalid("topic", "must not be empty"));
        }
        // librdkafka subscribes to a leading `^` as a pattern, and the source
        // reads partitions of the literal name, so no record reaches the chain.
        if self.topic.starts_with('^') {
            return Err(at.invalid(
                "topic",
                format!("{:?} is a subscription pattern; name one topic", self.topic),
            ));
        }
        if let Err(why) = crate::client::check_topic_name(&self.topic) {
            return Err(at.invalid("topic", why));
        }
        if self.group_id.trim().is_empty() {
            return Err(at.invalid("group_id", "must not be empty"));
        }
        if self.consumers == 0 {
            return Err(at.invalid("consumers", "must be at least 1"));
        }
        let own = crate::client::passthrough(&self.rdkafka);
        if let Err(why) = self
            .base_over(Cow::Borrowed(&own), false)
            .check_statistics_interval()
        {
            return Err(at.invalid("statistics_interval", why));
        }
        // librdkafka's `auto.commit.interval.ms` range is 0 to 24h, and 0
        // turns the commit timer off.
        const COMMIT_INTERVAL: DurationBounds =
            DurationBounds::at_least(Duration::from_millis(1)).at_most(Duration::from_hours(24));
        if let Err(e) = check_duration(self.commit_interval, COMMIT_INTERVAL) {
            return Err(at.invalid(
                "commit_interval",
                format!(
                    "{e}: librdkafka reads the interval in whole milliseconds up to \
                     24h and turns interval commits off at 0"
                ),
            ));
        }
        crate::security::refuse_connection_keys(&self.rdkafka, &at)?;
        crate::security::check_tls_feature(&own, &TlsSection::default(), &at)?;
        self.check_passthrough(&own, &at, false)
    }

    /// The rules that read one passthrough map: `map`, at `map_at`, which is
    /// `source.kafka` for this config's own map or the store's position for
    /// the store's. `root_ca` is whether the store sets `tls.root_ca`. Run
    /// over both maps once they are known not to share a property, the rules
    /// hold for the two maps read as one.
    fn check_passthrough(
        &self,
        map: &Passthrough,
        map_at: &SectionPath,
        root_ca: bool,
    ) -> Result<(), ConfigError> {
        let at = SectionPath::source(COMPONENT_TYPE);
        // Consumers of one process share the passthrough, so they would all
        // claim one static member id and fence each other.
        if self.consumers > 1
            && let Some((key, _)) = map.iter().find(|(k, v)| {
                crate::client::canonical(k) == "group.instance.id" && !v.expose().is_empty()
            })
        {
            let named = if *map_at == at {
                format!("rdkafka.\"{key}\"")
            } else {
                format!("{map_at}.rdkafka.\"{key}\"")
            };
            return Err(at.invalid(
                "consumers",
                format!(
                    "above 1 cannot be combined with `{named}`: every \
                     consumer would join as the same static member and fence the \
                     others; set `consumers` to 1 or remove the static member id"
                ),
            ));
        }
        if let Err(refusal) = self
            .base_over(Cow::Borrowed(map), root_ca)
            .denied(&[&Consumer(self, None)])
        {
            return Err(map_at.error(refusal.to_string()));
        }
        if map
            .keys()
            .filter(|key| crate::client::canonical(key) == "auto.offset.reset")
            .count()
            > 1
        {
            return Err(map_at.invalid(
                "rdkafka",
                "sets both `auto.offset.reset` and `topic.auto.offset.reset`: \
                 librdkafka reads them as one property and applies them in no set \
                 order; set one",
            ));
        }
        if let Some(strategy) = map.get("partition.assignment.strategy")
            && strategy.expose().contains("cooperative")
        {
            return Err(map_at.invalid(
                "rdkafka.\"partition.assignment.strategy\"",
                "cooperative assignment is not supported today; the framework \
                 relies on eager (full) rebalances",
            ));
        }
        Ok(())
    }

    /// This config with the passthrough its consumers read, `store`'s
    /// `rdkafka` with this config's merged over it, once the rules that read
    /// both maps pass. `store_at` is the store's position.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] for the first rule that refuses the store's
    /// `rdkafka` beside this config, or a property both maps set.
    pub(crate) fn resolve(
        mut self,
        store: &KafkaStoreConfig,
        store_at: &SectionPath,
    ) -> Result<KafkaSourceConfig, ConfigError> {
        self.check_passthrough(&store.rdkafka, store_at, store.tls.root_ca.is_some())?;
        self.passthrough = Some(crate::client::merge_passthrough(
            &store.rdkafka,
            store_at,
            &self.rdkafka,
            &SectionPath::source(COMPONENT_TYPE),
        )?);
        Ok(self)
    }

    /// Where a partition with no committed offset starts under
    /// `auto.offset.reset`. `None` for `error`, which only librdkafka applies.
    /// `End` is resolved and committed once, by the source.
    /// librdkafka reads `topic.auto.offset.reset` as the same property.
    pub(crate) fn uncommitted_start(&self) -> Option<rdkafka::Offset> {
        let policy = self.reset_policy().map_or("latest", |(_, value)| value);
        // librdkafka skips leading whitespace in the value.
        match policy.trim_start().to_ascii_lowercase().as_str() {
            "smallest" | "earliest" | "beginning" => Some(rdkafka::Offset::Beginning),
            "largest" | "latest" | "end" => Some(rdkafka::Offset::End),
            _ => None,
        }
    }

    /// The passthrough key that sets `auto.offset.reset`, under whichever
    /// spelling librdkafka reads as it, and its value.
    fn reset_policy(&self) -> Option<(&str, &str)> {
        self.property(|key| crate::client::canonical(key) == "auto.offset.reset")
    }

    /// The first property `wanted` matches, and its value: from the merged
    /// passthrough once [`resolve`](Self::resolve)d, and from `rdkafka` before.
    pub(crate) fn property(&self, wanted: impl Fn(&str) -> bool) -> Option<(&str, &str)> {
        crate::client::find_property(self.passthrough.as_ref(), &self.rdkafka, wanted)
    }

    /// Whether librdkafka measures lag to the last stable offset rather than
    /// the high watermark (`isolation.level`, `read_committed` by default).
    pub(crate) fn reads_committed(&self) -> bool {
        self.property(|key| key == "isolation.level")
            .is_none_or(|(_, level)| level.eq_ignore_ascii_case("read_committed"))
    }

    /// What the source's consumer shares with every Kafka client, over
    /// `store`. Its passthrough holds both maps once the config is
    /// [`resolve`](Self::resolve)d, and `rdkafka` alone before.
    pub(crate) fn base<'a>(&'a self, store: &'a KafkaStoreConfig, openssl_env: bool) -> Base<'a> {
        let rdkafka = crate::client::passthrough_or(self.passthrough.as_ref(), &self.rdkafka);
        Base {
            brokers: &store.brokers,
            openssl_env,
            ..self.base_over(rdkafka, store.tls.root_ca.is_some())
        }
    }

    /// The base over one passthrough map, with no brokers, for the checks.
    fn base_over<'a>(&'a self, rdkafka: Cow<'a, Passthrough>, root_ca: bool) -> Base<'a> {
        Base {
            section: "source.kafka",
            brokers: "",
            rdkafka,
            statistics_interval: self.statistics_interval,
            openssl_env: false,
            root_ca,
            ca_pem: None,
        }
    }

    /// The consumer's librdkafka configuration.
    ///
    /// Prefetch depth is left at librdkafka's own defaults
    /// (`queued.min.messages` 100000, `queued.max.messages.kbytes` 65536), so
    /// behavior is predictable and reasoning transfers from librdkafka's
    /// documentation like it does for every other Kafka client. Forcing
    /// `queued.min.messages` to 1000 as a memory backstop cost ~11x end to end
    /// on a backlogged consumer, because the local fetch queue sits empty and
    /// every driver thread blocks on the broker; deployments that need memory
    /// bounded set it through `rdkafka`, where the trade is visible.
    #[cfg(test)]
    pub(crate) fn client_config(&self, store: &KafkaStoreConfig) -> rdkafka::ClientConfig {
        self.client_config_with(store, false)
    }

    #[cfg(test)]
    pub(crate) fn client_config_with(
        &self,
        store: &KafkaStoreConfig,
        openssl_env: bool,
    ) -> rdkafka::ClientConfig {
        self.base(store, openssl_env).config(&Consumer(self, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::raw::Raw as _;
    use spate_core::config::ComponentConfig;

    fn section(body: &str) -> ComponentConfig {
        spate_test::component_config("kafka", body)
    }

    fn minimal() -> String {
        "  topic: orders\n  group_id: spate\n".to_string()
    }

    /// `pairs` as a map, of `String` values for a component's `rdkafka` or
    /// of [`Secret`](spate_core::config::Secret) values for a store's.
    fn pairs<V: for<'a> From<&'a str>>(pairs: &[(&str, &str)]) -> BTreeMap<String, V> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), V::from(v)))
            .collect()
    }

    fn with_rdkafka(rdkafka: &[(&str, &str)]) -> KafkaSourceConfig {
        let mut cfg = KafkaSourceConfig::new("orders", "spate");
        cfg.rdkafka = pairs(rdkafka);
        cfg
    }

    fn store() -> KafkaStoreConfig {
        KafkaStoreConfig::new("localhost:9092")
    }

    /// A validated store whose `rdkafka` holds `shared`, and the minimal
    /// config resolved over it.
    fn resolved(
        shared: &[(&str, &str)],
    ) -> Result<(KafkaSourceConfig, KafkaStoreConfig), ConfigError> {
        let mut store = store();
        store.rdkafka = pairs(shared);
        store.validate()?;
        let cfg = KafkaSourceConfig::from_component_config(&section(&minimal()))?.resolve(
            &store,
            &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        )?;
        Ok((cfg, store))
    }

    /// `Debug` shows every `rdkafka` key and none of the values.
    #[test]
    fn debug_never_prints_rdkafka_values() {
        let body = format!("{}  rdkafka:\n    client.id: hunter2\n", minimal());
        let cfg: KafkaSourceConfig = section(&body).deserialize_into().unwrap();
        let printed = format!("{cfg:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("\"client.id\": <redacted>"), "{printed}");
    }

    /// Every spelling librdkafka accepts maps to the same start, and an unset
    /// policy starts at the end, as librdkafka's default does.
    #[test]
    fn the_reset_policy_maps_to_a_start_offset() {
        use rdkafka::Offset;
        for (policy, start) in [
            ("smallest", Some(Offset::Beginning)),
            ("Earliest", Some(Offset::Beginning)),
            ("beginning", Some(Offset::Beginning)),
            ("largest", Some(Offset::End)),
            ("LATEST", Some(Offset::End)),
            ("end", Some(Offset::End)),
            ("error", None),
        ] {
            let cfg = with_rdkafka(&[("auto.offset.reset", policy)]);
            assert_eq!(cfg.uncommitted_start(), start, "{policy}");
        }
        assert_eq!(with_rdkafka(&[]).uncommitted_start(), Some(Offset::End));
    }

    /// librdkafka reads `topic.auto.offset.reset` as `auto.offset.reset`, so
    /// the prefixed key gives the same start. Regression for #1255.
    #[test]
    fn the_topic_prefixed_reset_policy_maps_to_the_same_start() {
        use rdkafka::Offset;
        for (policy, start) in [
            ("smallest", Some(Offset::Beginning)),
            ("Earliest", Some(Offset::Beginning)),
            ("beginning", Some(Offset::Beginning)),
            ("largest", Some(Offset::End)),
            ("LATEST", Some(Offset::End)),
            ("end", Some(Offset::End)),
            ("error", None),
        ] {
            let cfg = with_rdkafka(&[("topic.auto.offset.reset", policy)]);
            assert_eq!(cfg.uncommitted_start(), start, "{policy}");
        }
    }

    /// Under `latest` the consumer hands librdkafka `earliest` on the key the
    /// passthrough used, and leaves the other key unset. Every other policy
    /// reaches librdkafka as written.
    #[test]
    fn latest_reaches_librdkafka_as_earliest() {
        let reset = |cfg: &KafkaSourceConfig| {
            let cc = cfg.client_config(&store());
            (
                cc.get("auto.offset.reset").map(str::to_owned),
                cc.get("topic.auto.offset.reset").map(str::to_owned),
            )
        };
        let earliest = Some("earliest".to_owned());
        assert_eq!(reset(&with_rdkafka(&[])), (earliest.clone(), None));
        for policy in ["latest", "LATEST", "largest", "end", " latest"] {
            assert_eq!(
                reset(&with_rdkafka(&[("auto.offset.reset", policy)])),
                (earliest.clone(), None),
                "{policy}"
            );
            assert_eq!(
                reset(&with_rdkafka(&[("topic.auto.offset.reset", policy)])),
                (None, earliest.clone()),
                "topic. {policy}"
            );
        }
        for policy in ["earliest", "smallest", "error"] {
            assert_eq!(
                reset(&with_rdkafka(&[("auto.offset.reset", policy)])),
                (Some(policy.to_owned()), None),
                "{policy}"
            );
            assert_eq!(
                reset(&with_rdkafka(&[("topic.auto.offset.reset", policy)])),
                (None, Some(policy.to_owned())),
                "topic. {policy}"
            );
        }
    }

    /// Both spellings reach librdkafka as one property in no set order, so a
    /// config that sets both fails at load.
    #[test]
    fn both_spellings_of_the_reset_policy_are_refused() {
        let body = format!(
            "{}  rdkafka:\n    auto.offset.reset: earliest\n    topic.auto.offset.reset: earliest\n",
            minimal()
        );
        let err = KafkaSourceConfig::from_component_config(&section(&body)).unwrap_err();
        assert_eq!(
            err.to_string(),
            "source.kafka.rdkafka: sets both `auto.offset.reset` and \
             `topic.auto.offset.reset`: librdkafka reads them as one property and applies \
             them in no set order; set one"
        );
    }

    #[test]
    fn lag_reads_the_stable_offset_unless_uncommitted_reads_are_set() {
        assert!(with_rdkafka(&[]).reads_committed());
        assert!(with_rdkafka(&[("isolation.level", "read_committed")]).reads_committed());
        assert!(!with_rdkafka(&[("isolation.level", "read_uncommitted")]).reads_committed());
    }

    #[test]
    fn minimal_config_gets_documented_defaults() {
        let cfg = KafkaSourceConfig::from_component_config(&section(&minimal())).unwrap();
        assert_eq!(cfg.commit_interval, Duration::from_secs(5));
        assert_eq!(cfg.startup_timeout, Duration::from_secs(30));
        assert_eq!(cfg.assignment_timeout, Duration::from_mins(5));
        assert_eq!(cfg.misplaced_partition_timeout, Duration::from_mins(1));
        assert_eq!(cfg.statistics_interval, Duration::from_secs(5));
        assert_eq!(cfg.consumers, 1);
        assert!(!cfg.headers);
        assert!(cfg.rdkafka.is_empty());
    }

    #[test]
    fn headers_reads_from_yaml() {
        let body = format!("{}  headers: true\n", minimal());
        let cfg = KafkaSourceConfig::from_component_config(&section(&body)).unwrap();
        assert!(cfg.headers);
    }

    #[test]
    fn misplaced_partition_timeout_reads_a_duration_and_zero() {
        for (written, want) in [("0s", Duration::ZERO), ("90s", Duration::from_secs(90))] {
            let body = format!("{}  misplaced_partition_timeout: {written}\n", minimal());
            let cfg = KafkaSourceConfig::from_component_config(&section(&body)).unwrap();
            assert_eq!(cfg.misplaced_partition_timeout, want, "{written}");
        }
    }

    /// `new` and the YAML defaults are two spellings of one config, so a
    /// knob added to the struct has to reach both.
    #[test]
    fn new_matches_the_yaml_defaults() {
        assert_eq!(
            KafkaSourceConfig::new("orders", "spate"),
            KafkaSourceConfig::from_component_config(&section(&minimal())).unwrap()
        );
    }

    #[test]
    fn denylisted_properties_are_rejected_with_reasons() {
        // Written out: a loop over the consumer's declarations would follow
        // an entry removed from them.
        for key in [
            "enable.auto.offset.store",
            "enable.auto.commit",
            "auto.commit.enable",
            "auto.commit.interval.ms",
            "enable.partition.eof",
            "bootstrap.servers",
            "metadata.broker.list",
            "group.id",
            "statistics.interval.ms",
            "group.protocol",
            "allow.auto.create.topics",
        ] {
            for stats in ["0s", "5s"] {
                for written in [key.to_owned(), format!("topic.{key}")] {
                    let body = format!(
                        "{}  statistics_interval: {stats}\n  rdkafka:\n    \"{written}\": \"x\"\n",
                        minimal()
                    );
                    let msg = KafkaSourceConfig::from_component_config(&section(&body))
                        .unwrap_err()
                        .to_string();
                    assert!(
                        msg.contains(&format!(
                            "source.kafka: rdkafka.\"{written}\" cannot be overridden"
                        )),
                        "{msg}"
                    );
                }
            }
        }
    }

    /// A global librdkafka property whose name starts with `topic.` is not a
    /// topic-prefixed spelling of an owned property.
    #[test]
    fn a_global_topic_property_passes_validation() {
        let body = format!(
            "{}  rdkafka:\n    topic.metadata.refresh.interval.ms: \"1000\"\n",
            minimal()
        );
        KafkaSourceConfig::from_component_config(&section(&body)).expect("not owned");
    }

    /// Regression: the framework sets its broker list under
    /// `bootstrap.servers`, librdkafka's alias of `metadata.broker.list`. Left
    /// un-denied, a passthrough `metadata.broker.list` would race the
    /// framework-owned broker list at client creation (`ClientConfig` applies
    /// its map in unspecified order), so some process restarts would silently
    /// consume from the wrong cluster.
    #[test]
    fn metadata_broker_list_cannot_override_framework_brokers() {
        let body = format!(
            "{}  rdkafka:\n    metadata.broker.list: \"staging-kafka:9092\"\n",
            minimal()
        );
        let err = KafkaSourceConfig::from_component_config(&section(&body)).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("metadata.broker.list"),
            "error names the key: {msg}"
        );
        assert!(
            msg.contains("bootstrap.servers"),
            "error explains the alias: {msg}"
        );
    }

    /// librdkafka subscribes to a leading `^` as a pattern, and the source reads
    /// only the literal name, so the pipeline would read nothing. Regression
    /// for #1729.
    #[test]
    fn a_subscription_pattern_topic_is_rejected() {
        let body = minimal().replace("topic: orders", "topic: \"^orders$\"");
        assert_ne!(body, minimal());
        let err = KafkaSourceConfig::from_component_config(&section(&body)).unwrap_err();
        let err = err.to_string();
        assert!(err.contains("source.kafka.topic"), "{err}");
        assert!(err.contains("^orders$"), "{err}");
        assert!(err.contains("subscription pattern"), "{err}");
    }

    /// A topic name the brokers refuse is refused at load, at the topic key.
    #[test]
    fn a_topic_name_brokers_refuse_is_refused() {
        let body = minimal().replace("topic: orders", "topic: orders/enriched");
        let err = KafkaSourceConfig::from_component_config(&section(&body))
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("source.kafka.topic: holds '/'"), "{err}");
    }

    #[test]
    fn cooperative_assignment_is_rejected() {
        let body = format!(
            "{}  rdkafka:\n    partition.assignment.strategy: cooperative-sticky\n",
            minimal()
        );
        let err = KafkaSourceConfig::from_component_config(&section(&body)).unwrap_err();
        assert!(err.to_string().contains("cooperative"));
    }

    #[test]
    fn passthrough_survives_and_framework_settings_win() {
        let body = format!(
            "{}  rdkafka:\n    fetch.message.max.bytes: \"1048576\"\n    queued.min.messages: \"5000\"\n",
            minimal()
        );
        let cfg = KafkaSourceConfig::from_component_config(&section(&body)).unwrap();
        let cc = cfg.client_config(&store());
        assert_eq!(
            cc.get("fetch.message.max.bytes"),
            Some("1048576"),
            "passthrough applies"
        );
        assert_eq!(
            cc.get("queued.min.messages"),
            Some("5000"),
            "prefetch depth is tunable"
        );
        assert_eq!(cc.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(cc.get("enable.auto.commit"), Some("true"));
        assert_eq!(cc.get("auto.commit.interval.ms"), Some("5000"));
        assert_eq!(cc.get("enable.partition.eof"), Some("false"));
        assert_eq!(cc.get("allow.auto.create.topics"), Some("false"));
    }

    /// The framework must not set a prefetch cap of its own. Forcing
    /// `queued.min.messages` down to 1000 cost ~11x end-to-end throughput on a
    /// backlogged consumer, because the local fetch queue stays empty and the
    /// driver threads block on the broker. Leaving the key unset means
    /// librdkafka's documented default (100000) applies and users can reason
    /// about it exactly as they would for any other Kafka client.
    ///
    /// Asserting `None` rather than a value: a default that equals
    /// librdkafka's would still be the framework's, and would silently
    /// diverge the day librdkafka changed its own.
    #[test]
    fn prefetch_is_left_at_the_librdkafka_default() {
        let cfg = KafkaSourceConfig::from_component_config(&section(&minimal())).unwrap();
        let cc = cfg.client_config(&store());
        assert_eq!(
            cc.get("queued.min.messages"),
            None,
            "the framework must not pin prefetch depth"
        );
        assert_eq!(cc.get("queued.max.messages.kbytes"), None);
    }

    /// A store's TLS/SASL passthrough is accepted only when the `tls` feature
    /// compiled the transport into librdkafka. With the feature: the security
    /// keys survive into the client and creation succeeds, because client
    /// creation validates the build's capability (SSL present, and the PLAIN
    /// and SCRAM SASL providers present) without any network I/O. Without it:
    /// rejected at load with an actionable message. Default
    /// `cargo test -p spate-kafka` exercises the reject arm;
    /// `--features tls` / `--all-features` the accept arm.
    #[test]
    fn tls_config_matches_build_capability() {
        let sasl = |mechanism| {
            [
                ("security.protocol", "sasl_ssl"),
                ("sasl.mechanism", mechanism),
                ("sasl.username", "svc"),
                ("sasl.password", "secret"),
            ]
        };
        for sec in [
            &[("security.protocol", "ssl")][..],
            &sasl("PLAIN"),
            &sasl("SCRAM-SHA-256"),
            &sasl("SCRAM-SHA-512"),
        ] {
            let parsed = resolved(sec);
            if cfg!(feature = "tls") {
                let (cfg, store) = parsed.expect("tls build accepts a security config");
                let cc = cfg.client_config(&store);
                assert!(
                    cc.get("security.protocol").is_some(),
                    "security passthrough survives into the client (not denylisted)"
                );
                let consumer: rdkafka::consumer::BaseConsumer = cc
                    .build()
                    .expect("SSL/SASL compiled in: consumer creation succeeds");
                drop(consumer);
            } else {
                let msg = parsed
                    .expect_err("non-tls build rejects a security config")
                    .to_string();
                assert!(msg.contains("kafka-tls"), "actionable: {msg}");
                assert!(msg.starts_with("kafka.rdkafka: "), "scoped: {msg}");
            }
        }
    }

    /// The `tls` build compiles in neither GSSAPI nor the OAUTHBEARER OIDC
    /// method, so consumer creation fails for each, and for an omitted
    /// mechanism, which defaults to GSSAPI.
    #[cfg(feature = "tls")]
    #[test]
    fn tls_build_rejects_gssapi_and_oidc() {
        for (sasl, expected) in [
            (&[("sasl.mechanism", "GSSAPI")][..], "GSSAPI"),
            (&[], "GSSAPI"),
            (
                &[
                    ("sasl.mechanism", "OAUTHBEARER"),
                    ("sasl.oauthbearer.method", "oidc"),
                    ("sasl.oauthbearer.client.id", "svc"),
                    ("sasl.oauthbearer.client.secret", "secret"),
                    (
                        "sasl.oauthbearer.token.endpoint.url",
                        "https://idp.invalid/token",
                    ),
                ],
                "not supported in this build",
            ),
        ] {
            let mut shared = vec![("security.protocol", "sasl_ssl")];
            shared.extend_from_slice(sasl);
            let (cfg, store) = resolved(&shared).expect("config load does not check the mechanism");
            let Err(err) = cfg
                .client_config(&store)
                .build::<rdkafka::consumer::BaseConsumer>()
            else {
                panic!("consumer creation succeeded with {sasl:?}");
            };
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    /// The `tls` build supports every `builtin.features` flag the guard
    /// rejects without it.
    #[cfg(feature = "tls")]
    #[test]
    fn tls_build_supports_guarded_builtin_features() {
        let body = format!(
            "{}  rdkafka:\n    builtin.features: ssl,sasl_scram,sasl_oauthbearer\n",
            minimal()
        );
        let cfg = KafkaSourceConfig::from_component_config(&section(&body))
            .expect("tls build accepts the flags at load");
        let consumer: rdkafka::consumer::BaseConsumer = cfg
            .client_config(&store())
            .build()
            .expect("OpenSSL compiled in: consumer creation succeeds");
        drop(consumer);
    }

    /// A vendored-OpenSSL `tls` build gets `probe` when the passthrough names no
    /// CA and no OpenSSL env override is set, and keeps a CA it names.
    #[cfg(feature = "tls")]
    #[test]
    fn tls_build_ca_default_yields_to_env_and_named_ca() {
        let (cfg, store) = resolved(&[]).unwrap();
        assert_eq!(
            cfg.client_config_with(&store, false).get("ssl.ca.location"),
            cfg!(spate_openssl_vendored).then_some("probe")
        );
        assert_eq!(
            cfg.client_config_with(&store, true).get("ssl.ca.location"),
            None
        );

        let (cfg, store) = resolved(&[("ssl.ca.location", "/etc/kafka/ca.pem")]).unwrap();
        assert_eq!(
            cfg.client_config_with(&store, false).get("ssl.ca.location"),
            Some("/etc/kafka/ca.pem")
        );
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let body = format!("{}  topics: [a, b]\n", minimal());
        assert!(KafkaSourceConfig::from_component_config(&section(&body)).is_err());
    }

    #[test]
    fn empty_required_fields_error_clearly() {
        for body in [
            "  topic: \"\"\n  group_id: g\n",
            "  topic: t\n  group_id: \"\"\n",
        ] {
            assert!(KafkaSourceConfig::from_component_config(&section(body)).is_err());
        }
        assert!(KafkaStoreConfig::new("").validate().is_err());
    }

    fn with_consumers(count: &str, rdkafka: &str) -> Result<KafkaSourceConfig, ConfigError> {
        let body = format!("{}  consumers: {count}\n{rdkafka}", minimal());
        KafkaSourceConfig::from_component_config(&section(&body))
    }

    /// A consumer count of zero is refused, naming the key and the bound.
    #[test]
    fn zero_consumers_are_rejected() {
        let err = with_consumers("0", "").unwrap_err().to_string();
        assert!(
            err.contains("source.kafka.consumers: must be at least 1"),
            "{err}"
        );
    }

    /// Any count from one up is accepted.
    #[test]
    fn two_consumers_are_accepted() {
        assert_eq!(with_consumers("2", "").unwrap().consumers, 2);
        assert_eq!(with_consumers("1", "").unwrap().consumers, 1);
    }

    /// A count that is not a non-negative integer is refused as a type error
    /// naming the key.
    #[test]
    fn a_non_integer_consumer_count_names_the_key() {
        for count in ["many", "-1"] {
            let err = with_consumers(count, "").unwrap_err().to_string();
            assert!(err.contains("consumers"), "{count}: {err}");
            assert!(err.contains("expected usize"), "{count}: {err}");
        }
    }

    /// The consumer count reaches `Debug`.
    #[test]
    fn debug_prints_the_consumer_count() {
        let cfg = with_consumers("2", "").unwrap();
        assert!(format!("{cfg:?}").contains("consumers: 2"), "{cfg:?}");
    }

    /// Several consumers would all join as one static member and fence each
    /// other, so a static member id requires one consumer. The refusal names
    /// both keys and never the id.
    #[test]
    fn static_membership_with_several_consumers_is_refused() {
        let id = "  rdkafka:\n    group.instance.id: w-secret\n";
        let err = with_consumers("2", id).unwrap_err().to_string();
        assert_eq!(
            err,
            "source.kafka.consumers: above 1 cannot be combined with \
             `rdkafka.\"group.instance.id\"`: every consumer would join as the same \
             static member and fence the others; set `consumers` to 1 or remove the \
             static member id"
        );
        with_consumers("1", id).expect("one consumer may be a static member");
        with_consumers("2", "  rdkafka:\n    group.instance.id: \"\"\n")
            .expect("an empty id is no static membership");
    }

    /// Pins that a non-zero `statistics_interval` under 1ms or above 24h is
    /// refused at load ahead of the passthrough denylist, that the refusal
    /// names the key and its reason and no passthrough value, and that `0s`,
    /// `1ms` and `24h` load with the value written in milliseconds.
    /// Regression for #1528.
    #[test]
    fn a_statistics_interval_outside_1ms_to_24h_is_refused() {
        for interval in [
            "1ns",
            "500us",
            "999us",
            "999999ns",
            "24h 1ns",
            "24h 1ms",
            "4294967296ms",
        ] {
            let body = format!(
                "{}  statistics_interval: {interval}\n  rdkafka:\n    client.id: hunter2\n",
                minimal()
            );
            let msg = KafkaSourceConfig::from_component_config(&section(&body))
                .expect_err(interval)
                .to_string();
            assert!(
                msg.contains("source.kafka.statistics_interval"),
                "{interval}: {msg}"
            );
            assert!(!msg.contains("hunter2"), "{interval}: {msg}");
        }
        let body = format!(
            "{}  statistics_interval: 500us\n  rdkafka:\n    \"statistics.interval.ms\": \"x\"\n",
            minimal()
        );
        let msg = KafkaSourceConfig::from_component_config(&section(&body))
            .unwrap_err()
            .to_string();
        assert_eq!(
            msg,
            "source.kafka.statistics_interval: must be 0s or from 1ms \
             to 1day; found 500us: 0s disables statistics, and librdkafka reads whole \
             milliseconds up to 24h"
        );
        for (interval, written) in [
            ("0s", None),
            ("1ms", Some("1")),
            ("1ms 500us", Some("1")),
            ("24h", Some("86400000")),
        ] {
            let body = format!("{}  statistics_interval: {interval}\n", minimal());
            let cfg = KafkaSourceConfig::from_component_config(&section(&body))
                .unwrap_or_else(|err| panic!("{interval}: {err}"));
            assert_eq!(
                cfg.client_config(&store()).get("statistics.interval.ms"),
                written,
                "{interval}"
            );
        }
    }

    /// The refusal `validate` gives for a `commit_interval` of `found`.
    fn commit_refusal(found: &str) -> String {
        format!(
            "source.kafka.commit_interval: must be from 1ms to 1day; \
             found {found}: librdkafka reads the interval in whole milliseconds up to 24h and \
             turns interval commits off at 0"
        )
    }

    /// Pins that a `commit_interval` under 1ms, `0s` included, or above 24h
    /// is refused at load ahead of the passthrough denylist, that the refusal
    /// names the key and no passthrough value, and that `1ms` and `24h` load
    /// with the value written in milliseconds. Regression for #1661.
    #[test]
    fn a_commit_interval_outside_1ms_to_24h_is_refused() {
        for (interval, found) in [
            ("0s", "0s"),
            ("1ns", "1ns"),
            ("500us", "500us"),
            ("999us", "999us"),
            ("999999ns", "999us 999ns"),
            ("24h 1ns", "1day 1ns"),
            ("24h 500us", "1day 500us"),
            ("24h 1ms", "1day 1ms"),
            ("4294967296ms", "1month 19days 6h 29m 11s 296ms"),
        ] {
            let body = format!(
                "{}  commit_interval: {interval}\n  rdkafka:\n    client.id: hunter2\n",
                minimal()
            );
            let msg = KafkaSourceConfig::from_component_config(&section(&body))
                .expect_err(interval)
                .to_string();
            assert_eq!(msg, commit_refusal(found), "{interval}");
        }
        let body = format!(
            "{}  commit_interval: 500us\n  rdkafka:\n    \"auto.commit.interval.ms\": \"x\"\n",
            minimal()
        );
        let msg = KafkaSourceConfig::from_component_config(&section(&body))
            .unwrap_err()
            .to_string();
        assert_eq!(msg, commit_refusal("500us"));
        for (interval, written) in [("1ms", "1"), ("1ms 500us", "1"), ("24h", "86400000")] {
            let body = format!("{}  commit_interval: {interval}\n", minimal());
            let cfg = KafkaSourceConfig::from_component_config(&section(&body))
                .unwrap_or_else(|err| panic!("{interval}: {err}"));
            assert_eq!(
                cfg.client_config(&store()).get("auto.commit.interval.ms"),
                Some(written),
                "{interval}"
            );
        }
        let cfg = KafkaSourceConfig::from_component_config(&section(&minimal())).unwrap();
        assert_eq!(
            cfg.client_config(&store()).get("auto.commit.interval.ms"),
            Some("5000")
        );
    }
}

#[cfg(test)]
mod store_tests {
    use super::*;
    use crate::KafkaSource;
    use spate_core::config::PipelineConfig;

    /// The source of a config whose `cluster` store holds `store` and whose
    /// source holds `source`, both as flow mappings.
    fn load(store: &str, source: &str) -> Result<KafkaSource, ConfigError> {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsink: {{ memory: {{}} }}\n\
             stores: {{ cluster: {{ kafka: {store} }} }}\n\
             source: {{ store: cluster, kafka: {source} }}\n"
        );
        KafkaSource::from_component_config(&PipelineConfig::from_str(&yaml)?.source)
    }

    const SOURCE: &str = "topic: orders, group_id: g";

    fn refusal<T>(result: Result<T, ConfigError>) -> String {
        match result {
            Ok(_) => panic!("must be refused"),
            Err(e) => e.to_string(),
        }
    }

    /// Each connection property in the source's own `rdkafka` is refused at
    /// its key, under the store-only rule, in every build.
    #[test]
    fn each_connection_property_in_the_source_map_is_refused() {
        for key in [
            "security.protocol",
            "ssl.key.location",
            "sasl.username",
            "enable.ssl.certificate.verification",
            "enable.sasl.oauthbearer.unsecure.jwt",
            "https.ca.location",
            "enable_sasl_queue",
            "topic.sasl.username",
        ] {
            let mut cfg = KafkaSourceConfig::new("orders", "g");
            cfg.rdkafka.insert(key.into(), "x".into());
            assert_eq!(
                refusal(cfg.validate()),
                format!(
                    "source.kafka.rdkafka.\"{key}\": is a connection property, which a Kafka \
                     component reads only from its store's `rdkafka`"
                ),
                "{key}"
            );
        }
    }

    /// A build without the `tls` feature refuses an OpenSSL feature in the
    /// source's own `builtin.features` at load.
    #[cfg(not(feature = "tls"))]
    #[test]
    fn a_build_without_tls_refuses_an_openssl_feature_in_the_source_map() {
        let mut cfg = KafkaSourceConfig::new("orders", "g");
        cfg.rdkafka.insert("builtin.features".into(), "ssl".into());
        assert!(refusal(cfg.validate()).starts_with("source.kafka.rdkafka: requests TLS/SASL"),);
    }

    /// A property the consumers own is refused in the store's map, at the
    /// store's path.
    #[test]
    fn a_property_the_consumers_own_is_refused_in_the_store() {
        assert_eq!(
            refusal(load(
                "{ brokers: b:9092, rdkafka: { group.id: other } }",
                &format!("{{ {SOURCE} }}")
            )),
            "stores.cluster.kafka: rdkafka.\"group.id\" cannot be overridden: owned by the \
             typed `group_id` field"
        );
    }

    /// A property set in the store's map and the source's is refused.
    #[test]
    fn a_property_in_both_maps_is_refused() {
        assert_eq!(
            refusal(load(
                "{ brokers: b:9092, rdkafka: { fetch.min.bytes: \"1\" } }",
                &format!("{{ {SOURCE}, rdkafka: {{ fetch.min.bytes: \"2\" }} }}")
            )),
            "source.kafka.rdkafka.\"fetch.min.bytes\": sets the same property as \
             `stores.cluster.kafka.rdkafka.\"fetch.min.bytes\"`; set it in one place"
        );
    }

    /// The store's `auto.offset.reset` decides where an uncommitted
    /// partition starts, and its `isolation.level` how lag is measured.
    #[test]
    fn the_store_map_sets_the_reset_policy_and_the_isolation_level() {
        let store = || {
            let mut store = KafkaStoreConfig::new("b:9092");
            store
                .rdkafka
                .insert("auto.offset.reset".into(), "earliest".into());
            store
                .rdkafka
                .insert("isolation.level".into(), "read_uncommitted".into());
            store
        };
        let cfg = KafkaSourceConfig::new("orders", "g")
            .resolve(
                &store(),
                &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            )
            .expect("resolves");
        assert_eq!(cfg.uncommitted_start(), Some(rdkafka::Offset::Beginning));
        assert!(!cfg.reads_committed());
    }

    /// The source's rules over a passthrough apply to the store's map, at
    /// the store's path: a static member id above one consumer, cooperative
    /// assignment, and both spellings of `auto.offset.reset`.
    #[test]
    fn the_source_rules_read_the_store_map() {
        assert_eq!(
            refusal(load(
                "{ brokers: b:9092, rdkafka: { group.instance.id: m } }",
                &format!("{{ {SOURCE}, consumers: 2 }}")
            )),
            "source.kafka.consumers: above 1 cannot be combined with \
             `stores.cluster.kafka.rdkafka.\"group.instance.id\"`: every consumer would join \
             as the same static member and fence the others; set `consumers` to 1 or remove \
             the static member id"
        );
        assert_eq!(
            refusal(load(
                "{ brokers: b:9092, rdkafka: { partition.assignment.strategy: cooperative-sticky } }",
                &format!("{{ {SOURCE} }}")
            )),
            "stores.cluster.kafka.rdkafka.\"partition.assignment.strategy\": cooperative \
             assignment is not supported today; the framework relies on eager (full) rebalances"
        );
        assert_eq!(
            refusal(load(
                "{ brokers: b:9092, rdkafka: { auto.offset.reset: earliest, \
                 topic.auto.offset.reset: latest } }",
                &format!("{{ {SOURCE} }}")
            )),
            "stores.cluster.kafka.rdkafka: sets both `auto.offset.reset` and \
             `topic.auto.offset.reset`: librdkafka reads them as one property and applies them \
             in no set order; set one"
        );
    }

    /// A source section that names no store, or a store of another kind, is
    /// refused at `source.store`.
    #[test]
    fn a_source_reads_only_a_kafka_store() {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsink: {{ memory: {{}} }}\n\
             source: {{ kafka: {{ {SOURCE} }} }}\n"
        );
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        let err = refusal(KafkaSource::from_component_config(&cfg.source));
        assert!(err.starts_with("source.store: names no store"), "{err}");

        let yaml = format!(
            "pipeline: {{ name: demo }}\nsink: {{ memory: {{}} }}\n\
             stores: {{ data: {{ s3: {{}} }} }}\n\
             source: {{ store: data, kafka: {{ {SOURCE} }} }}\n"
        );
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        let err = refusal(KafkaSource::from_component_config(&cfg.source));
        assert!(err.starts_with("source.store: "), "{err}");
        assert!(err.contains("`s3`"), "{err}");
    }

    /// `brokers` in the source's body is serde's unknown field, read before
    /// the store, so a file with no store reports the field.
    #[test]
    fn brokers_in_the_source_body_is_an_unknown_field() {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsink: {{ memory: {{}} }}\n\
             source: {{ kafka: {{ brokers: b:9092, {SOURCE} }} }}\n"
        );
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        let serde = cfg
            .source
            .deserialize_into::<KafkaSourceConfig>()
            .expect_err("unknown field");
        assert_eq!(
            refusal(KafkaSource::from_component_config(&cfg.source)),
            serde.to_string()
        );
        assert!(
            serde.to_string().contains("unknown field `brokers`"),
            "{serde}"
        );
    }

    /// The source config's loader refuses a section that names another
    /// component.
    #[test]
    fn the_source_config_refuses_a_section_for_another_component() {
        let other = spate_test::component_config("csv", "  topic: orders\n  group_id: g\n");
        assert_eq!(
            refusal(KafkaSourceConfig::from_component_config(&other)),
            "csv: names `csv`, but the component reading it takes `kafka`; name it `kafka:`"
        );
    }

    /// A store built in code is checked by the source, at `kafka`.
    #[test]
    fn the_source_checks_a_store_built_in_code() {
        assert_eq!(
            refusal(KafkaSource::new(
                KafkaSourceConfig::new("orders", "g"),
                KafkaStoreConfig::new("")
            )),
            "kafka.brokers: must not be empty"
        );
    }
}
