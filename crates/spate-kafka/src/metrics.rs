//! librdkafka consumer statistics → `spate_kafka_source_*` and
//! `spate_kafka_feed_*` metric families.
//!
//! [`KafkaConsumerStatsMetrics`] translates the periodic [`Statistics`] snapshot
//! (captured by the `ClientContext::stats` callback) into the
//! connector-owned families that this module declares. `KafkaSource::publish_stats` drains it on the
//! source's controller thread, and the feed's consumer thread drains the
//! feed's. All fixed handles are resolved from the runtime-minted
//! [`Meter`](spate_core::metrics::Meter) once, in the source's or the feed's
//! `attach_metrics`; per-broker and per-partition handles are registered
//! lazily on first sighting, on a control-plane path and never per record.
//!
//! # Counter identity
//!
//! librdkafka reports **cumulative totals** inside each snapshot. Every
//! counter here adds what a total grew by since the previous snapshot (see
//! [`StatsGrowth`]), because a series outlives the client that feeds it. A
//! pipeline rebuilt in the same process gets a new client whose totals start
//! from zero, and its series carry on from their last values.
//!
//! A total can also fall within one client. librdkafka sums a client's own
//! message totals over its partitions, and a partition the client does not
//! hold leaves the sum when its topic's metadata drops it, so a fall in a
//! client total adds nothing. librdkafka drops a broker that a Metadata response no longer
//! lists, and one that returns starts from zero, so a fall in a broker's
//! totals counts the new totals whole.
//!
//! # Windows
//!
//! `rtt`/`throttle` gauges expose librdkafka's HDR-histogram rolling-window
//! estimates. They are per-broker sampled quantiles over the last statistics
//! interval and **cannot be aggregated** across brokers or processes
//! (`max()` is the only defensible cross-series operator). librdkafka
//! reports `rtt` in microseconds but `throttle` in milliseconds; both are
//! converted to seconds here.

use crate::client::COMPONENT_TYPE;
use rdkafka::statistics::{Broker, Partition, Statistics};
use spate_core::hash::{FastMap, FastSet};
use spate_core::metrics::{self, Counter, Gauge, GaugeFamily, Meter};
use spate_core::record::PartitionId;
use spate_core::{metric, metric_label};

metric_label! {
    /// The client that a statistics series describes: one of a feed's two
    /// clients, or one of a source's consumers when it runs more than one.
    pub(crate) struct StatsClient: "client" in source, feed;
}
metric_label! {
    /// The broker, as librdkafka names it: `<host>:<port>/<id>`.
    pub(crate) struct BrokerName: "broker";
}
metric_label! {
    /// A topic of the feed.
    pub(crate) struct FeedTopic: "topic" in feed;
}

metric! {
    in COMPONENT_TYPE.source, COMPONENT_TYPE.feed;

    /// 1 when the consumer is a stable member of the group. 0 during a
    /// rebalance.
    GROUP_HEALTHY: GaugeFamily<Option<StatsClient>> = "group_healthy";

    /// Partitions assigned to the consumer.
    GROUP_ASSIGNMENT_SIZE: GaugeFamily<Option<StatsClient>> = "group_assignment_size";

    /// Times that the group gave partitions to the consumer or took them away.
    /// One rebalance can count twice.
    GROUP_REBALANCES_TOTAL: CounterFamily<Option<StatsClient>> = "group_rebalances_total";

    /// Messages in the consumer's fetch queue.
    FETCH_QUEUE_MESSAGES: GaugeFamily<Option<StatsClient>> = "fetch_queue_messages";

    /// Bytes in the consumer's fetch queue, without keys and headers.
    FETCH_QUEUE_BYTES: GaugeFamily<Option<StatsClient>> = "fetch_queue_bytes";

    /// Events of the consumer that Spate did not handle yet.
    REPLY_QUEUE_DEPTH: GaugeFamily<Option<StatsClient>> = "reply_queue_depth";

    /// Messages that the consumer received.
    RX_MESSAGES_TOTAL: CounterFamily<Option<StatsClient>> = "rx_messages_total";

    /// Bytes of the keys and values of the messages that the consumer received.
    RX_MESSAGE_BYTES_TOTAL: CounterFamily<Option<StatsClient>> = "rx_message_bytes_total";

    /// Times that the consumer tried to connect to a broker.
    BROKER_CONNECTS_TOTAL: CounterFamily<Option<StatsClient>> = "broker_connects_total";

    /// Connections of the consumer to a broker that closed.
    BROKER_DISCONNECTS_TOTAL: CounterFamily<Option<StatsClient>> = "broker_disconnects_total";

    /// Mean time that the broker throttled a request of the consumer. Only
    /// throttled requests count.
    BROKER_THROTTLE_AVG_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_throttle_avg_seconds";

    /// 99th percentile of the time that the broker throttled a request of the
    /// consumer. Only throttled requests count.
    BROKER_THROTTLE_P99_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_throttle_p99_seconds";

    /// 1 when the consumer has the partition but does not read it. It needs
    /// `metrics.per_partition_detail: true`.
    PARTITION_NOT_FETCHING: GaugeFamily<(Option<StatsClient>, Option<FeedTopic>, metrics::Partition)> =
        "partition_not_fetching";
}

metric! {
    in COMPONENT_TYPE.source;

    /// Messages of the partition in the consumer's fetch queue. It needs
    /// `metrics.per_partition_detail: true`.
    PARTITION_FETCH_QUEUE_MESSAGES: GaugeFamily<(Option<StatsClient>, metrics::Partition)> =
        "partition_fetch_queue_messages";

    /// Lag from the last finished record, which can be ahead of the last
    /// commit. It needs `metrics.per_partition_detail: true`.
    PARTITION_LAG_STORED_RECORDS: GaugeFamily<(Option<StatsClient>, metrics::Partition)> =
        "partition_lag_stored_records";
}

metric! {
    in COMPONENT_TYPE.source, COMPONENT_TYPE.sink, COMPONENT_TYPE.feed;

    /// Requests sent to brokers.
    pub(crate) TX_REQUESTS_TOTAL: CounterFamily<Option<StatsClient>> = "tx_requests_total";

    /// Bytes sent to brokers.
    pub(crate) TX_BYTES_TOTAL: CounterFamily<Option<StatsClient>> = "tx_bytes_total";

    /// Responses received from brokers.
    pub(crate) RX_RESPONSES_TOTAL: CounterFamily<Option<StatsClient>> = "rx_responses_total";

    /// Bytes received from brokers.
    pub(crate) RX_BYTES_TOTAL: CounterFamily<Option<StatsClient>> = "rx_bytes_total";

    /// Requests that the client tried again.
    pub(crate) BROKER_TX_RETRIES_TOTAL: CounterFamily<Option<StatsClient>> =
        "broker_tx_retries_total";

    /// Requests that timed out.
    pub(crate) BROKER_REQ_TIMEOUTS_TOTAL: CounterFamily<Option<StatsClient>> =
        "broker_req_timeouts_total";

    /// 1 when the client has a connection to the broker. A broker that the
    /// client does not need also shows 0.
    pub(crate) BROKER_UP: GaugeFamily<(Option<StatsClient>, BrokerName)> = "broker_up";

    /// Times that the client could not send to the broker.
    pub(crate) BROKER_TX_ERRORS_TOTAL: CounterFamily<(Option<StatsClient>, BrokerName)> =
        "broker_tx_errors_total";

    /// Mean time from a request to the response of the broker.
    pub(crate) BROKER_RTT_AVG_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_rtt_avg_seconds";

    /// 99th percentile of the time from a request to the response of the
    /// broker.
    pub(crate) BROKER_RTT_P99_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_rtt_p99_seconds";
}

/// A partition of one topic, the key of the per-partition maps.
type TopicPartition = (Box<str>, i32);

/// The librdkafka fetch state in which a partition is being consumed. The
/// others in `rd_kafka_fetch_states[]` are `none`, `stopping`, `stopped`,
/// `offset-query`, `offset-wait` and `validate-epoch-wait`.
const FETCH_STATE_ACTIVE: &str = "active";

/// Windows a held partition must go without fetching before the run is
/// reported. One window is ordinary right after an assignment, while
/// librdkafka resolves the partition's offset.
const NOT_FETCHING_WARN_WINDOWS: u32 = 2;

/// Windows between restatements of a run already reported. At the default
/// `statistics_interval` of 5s that is one line every 5 minutes, so a log
/// read part-way through a run still carries it.
const NOT_FETCHING_REPEAT_WINDOWS: u32 = 60;

/// Handles for the librdkafka statistics families. Named for the consumer
/// client because a source and a feed both use it. Owned by its one drain,
/// the source's controller thread or the feed's consumer thread, so the lazy
/// maps need no locking.
#[derive(Debug)]
pub(crate) struct KafkaConsumerStatsMetrics {
    meter: Meter,
    per_partition_detail: bool,
    /// The `client` label of every series.
    client: Option<StatsClient>,
    /// Whether per-partition series and the not-fetching line name the topic,
    /// for a consumer that reads more than one.
    topic_label: bool,
    /// Whether each partition has a fetch queue of its own. A consumer that
    /// does not split its partition queues forwards them all to one, and
    /// librdkafka reports that one queue's length on every partition.
    queue_per_partition: bool,
    tx_requests: Counter,
    tx_bytes: Counter,
    rx_responses: Counter,
    rx_bytes: Counter,
    rx_messages: Counter,
    rx_message_bytes: Counter,
    broker_tx_retries: Counter,
    broker_req_timeouts: Counter,
    broker_connects: Counter,
    broker_disconnects: Counter,
    fetch_queue_messages: Gauge,
    fetch_queue_bytes: Gauge,
    reply_queue_depth: Gauge,
    group_rebalances: Counter,
    group_assignment_size: Gauge,
    group_healthy: Gauge,
    brokers: FastMap<String, BrokerHandles>,
    growth: StatsGrowth,
    partitions: FastMap<TopicPartition, PartitionHandles>,
    not_fetching: FastMap<TopicPartition, NotFetching>,
}

/// The cumulative totals one broker entry of a snapshot carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BrokerTotals {
    pub(crate) tx: u64,
    pub(crate) tx_bytes: u64,
    pub(crate) rx: u64,
    pub(crate) rx_bytes: u64,
    pub(crate) tx_errors: u64,
    pub(crate) tx_retries: u64,
    pub(crate) req_timeouts: u64,
    pub(crate) connects: u64,
    pub(crate) disconnects: u64,
}

impl BrokerTotals {
    fn of(broker: &Broker) -> Self {
        BrokerTotals {
            tx: broker.tx,
            tx_bytes: broker.txbytes,
            rx: broker.rx,
            rx_bytes: broker.rxbytes,
            tx_errors: broker.txerrs,
            tx_retries: broker.txretries,
            req_timeouts: broker.req_timeouts,
            connects: to_u64(broker.connects.unwrap_or(0)),
            disconnects: to_u64(broker.disconnects.unwrap_or(0)),
        }
    }

    /// Whether no total is below its value in `last`, as holds for one
    /// entry's totals at a later time.
    fn reaches(self, last: BrokerTotals) -> bool {
        self.tx >= last.tx
            && self.tx_bytes >= last.tx_bytes
            && self.rx >= last.rx
            && self.rx_bytes >= last.rx_bytes
            && self.tx_errors >= last.tx_errors
            && self.tx_retries >= last.tx_retries
            && self.req_timeouts >= last.req_timeouts
            && self.connects >= last.connects
            && self.disconnects >= last.disconnects
    }

    /// Each total's growth since `last`. A total below its last value
    /// restarted from zero, so its whole value is growth.
    fn since(self, last: BrokerTotals) -> Self {
        let grown = |now: u64, last: u64| now.checked_sub(last).unwrap_or(now);
        BrokerTotals {
            tx: grown(self.tx, last.tx),
            tx_bytes: grown(self.tx_bytes, last.tx_bytes),
            rx: grown(self.rx, last.rx),
            rx_bytes: grown(self.rx_bytes, last.rx_bytes),
            tx_errors: grown(self.tx_errors, last.tx_errors),
            tx_retries: grown(self.tx_retries, last.tx_retries),
            req_timeouts: grown(self.req_timeouts, last.req_timeouts),
            connects: grown(self.connects, last.connects),
            disconnects: grown(self.disconnects, last.disconnects),
        }
    }
}

/// The totals a client keeps for itself, as one snapshot reports them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ClientTotals {
    pub(crate) rx_messages: u64,
    pub(crate) rx_message_bytes: u64,
    pub(crate) tx_messages: u64,
    pub(crate) tx_message_bytes: u64,
    pub(crate) rebalances: u64,
}

impl ClientTotals {
    /// The totals `stats` reports. A client with no group in the snapshot
    /// keeps the rebalance total in `last`.
    fn of(stats: &Statistics, last: ClientTotals) -> Self {
        ClientTotals {
            rx_messages: to_u64(stats.rxmsgs),
            rx_message_bytes: to_u64(stats.rxmsg_bytes),
            tx_messages: to_u64(stats.txmsgs),
            tx_message_bytes: to_u64(stats.txmsg_bytes),
            rebalances: stats
                .cgrp
                .as_ref()
                .map_or(last.rebalances, |cgrp| to_u64(cgrp.rebalance_cnt)),
        }
    }

    /// Each total's growth since `last`. librdkafka sums a client's message
    /// totals over its partitions, and a partition the client does not hold
    /// leaves the sum when the topic's metadata drops it. A total below its
    /// last value therefore lost partitions, and grew by nothing.
    fn since(self, last: ClientTotals) -> Self {
        ClientTotals {
            rx_messages: self.rx_messages.saturating_sub(last.rx_messages),
            rx_message_bytes: self.rx_message_bytes.saturating_sub(last.rx_message_bytes),
            tx_messages: self.tx_messages.saturating_sub(last.tx_messages),
            tx_message_bytes: self.tx_message_bytes.saturating_sub(last.tx_message_bytes),
            rebalances: self.rebalances.saturating_sub(last.rebalances),
        }
    }
}

/// What one snapshot added to a client's totals.
pub(crate) struct Growth<'a> {
    pub(crate) client: ClientTotals,
    /// Each broker entry's growth, in the order `stats.brokers` yields them.
    pub(crate) brokers: Vec<(&'a Broker, BrokerTotals)>,
}

/// A client's totals and each broker entry's totals as of the previous
/// snapshot, to turn the cumulative totals of the next one into growth.
///
/// Growth starts from zero, as a new client's totals do. A Kafka feed hands
/// the tracker from one translator to the next, so a translator replaced
/// under a client that lives on does not count its totals again.
///
/// A broker entry is known by its name, which is unique within a snapshot.
/// An entry absent from a snapshot is forgotten: librdkafka has dropped the
/// broker, and adds it back with zeroed counters.
///
/// librdkafka also renames an entry in place, counters kept, when a known
/// node's address changes. A new name therefore takes over the totals of an
/// entry with its node id that has just left the snapshot, when none of its
/// own totals is below them. A broker that is being dropped can stay in the
/// snapshot beside its replacement under the same node id, and each then
/// keeps its own totals.
///
/// A snapshot older than the newest one translated adds nothing. Two threads
/// can serve one client's statistics, and a snapshot taken first can then be
/// translated second, where its lower totals would read as every broker
/// restarting.
#[derive(Debug, Default)]
pub(crate) struct StatsGrowth {
    /// The client's totals in the newest snapshot translated.
    client: ClientTotals,
    /// Node id and totals by entry name.
    brokers: FastMap<String, (i32, BrokerTotals)>,
    /// The `ts` of the newest snapshot translated. librdkafka reads it from
    /// a monotonic clock on Linux and from the wall clock on macOS.
    newest: i64,
}

/// A statistics translator, which holds the growth tracker of its client.
pub(crate) trait StatsTranslator {
    fn growth_mut(&mut self) -> &mut StatsGrowth;
}

impl StatsGrowth {
    /// What `stats` added since the previous snapshot.
    pub(crate) fn advance<'a>(&mut self, stats: &'a Statistics) -> Growth<'a> {
        if stats.ts < self.newest {
            return Growth {
                client: ClientTotals::default(),
                brokers: stats
                    .brokers
                    .values()
                    .map(|broker| (broker, BrokerTotals::default()))
                    .collect(),
            };
        }
        self.newest = stats.ts;
        let client = ClientTotals::of(stats, self.client);
        let client_growth = client.since(self.client);
        self.client = client;
        let present = |name: &str| stats.brokers.values().any(|b| b.name == name);
        let mut next = FastMap::default();
        let brokers = stats
            .brokers
            .values()
            .map(|broker| {
                let now = BrokerTotals::of(broker);
                let last = match self.brokers.get(&broker.name) {
                    Some((_, last)) => *last,
                    None => self
                        .brokers
                        .iter()
                        .find(|(name, (id, last))| {
                            broker.nodeid >= 0
                                && broker.source != "logical"
                                && *id == broker.nodeid
                                && !present(name)
                                && now.reaches(*last)
                        })
                        .map(|(_, (_, last))| *last)
                        .unwrap_or_default(),
                };
                next.insert(broker.name.clone(), (broker.nodeid, now));
                (broker, now.since(last))
            })
            .collect();
        self.brokers = next;
        Growth {
            client: client_growth,
            brokers,
        }
    }
}

/// Per-broker series, labeled `broker="<host:port/id>"`, bounded by
/// cluster topology. The window gauges register lazily on the first
/// non-empty window: an eagerly-registered gauge renders `0`, which for a
/// latency reads as "no latency" rather than "no data".
#[derive(Debug)]
struct BrokerHandles {
    up: Gauge,
    tx_errors: Counter,
    rtt: Option<WindowGauges>,
    throttle: Option<WindowGauges>,
}

/// One broker's average and p99 gauges for a librdkafka latency window.
#[derive(Debug)]
pub(crate) struct WindowGauges {
    avg: Gauge,
    p99: Gauge,
}

impl WindowGauges {
    pub(crate) fn new(
        meter: &Meter,
        labels: (Option<StatsClient>, BrokerName),
        avg: &GaugeFamily<(Option<StatsClient>, BrokerName)>,
        p99: &GaugeFamily<(Option<StatsClient>, BrokerName)>,
    ) -> Self {
        WindowGauges {
            avg: meter.gauge(avg, labels.clone()),
            p99: meter.gauge(p99, labels),
        }
    }

    pub(crate) fn set(&self, avg_secs: f64, p99_secs: f64) {
        self.avg.set(avg_secs);
        self.p99.set(p99_secs);
    }

    /// Set both gauges to zero, for a broker that left the snapshot.
    pub(crate) fn zero(&self) {
        self.set(0.0, 0.0);
    }
}

impl BrokerHandles {
    fn new(meter: &Meter, labels: (Option<StatsClient>, BrokerName)) -> Self {
        BrokerHandles {
            up: meter.gauge(&BROKER_UP, labels.clone()),
            tx_errors: meter.counter(&BROKER_TX_ERRORS_TOTAL, labels),
            rtt: None,
            throttle: None,
        }
    }

    /// Read the broker as down, with its window gauges at zero.
    fn zero(&self) {
        self.up.set(0.0);
        for window in [&self.rtt, &self.throttle].into_iter().flatten() {
            window.zero();
        }
    }
}

/// Per-partition series, gated by `metrics.per_partition_detail` and by
/// ownership (see [`is_owned`]): the entry, and every gauge inside it,
/// registers lazily on the first statistics window in which this member
/// holds the partition, so a partition another member holds has no entry and
/// no series at all. The lag gauge additionally waits for a known value
/// before its first write: librdkafka reports `-1` while lag is unknown, and
/// rendering `0` there would mask real lag. A release can still zero an
/// already-known lag to `0`
/// (see [`retain_partitions`](KafkaConsumerStatsMetrics::retain_partitions)), the
/// same trade `SourceMetrics::retain_partitions` makes for the framework's
/// own lag family.
#[derive(Debug)]
struct PartitionHandles {
    /// `None` without a queue per partition, where the figure is the whole
    /// consumer's.
    fetch_queue_messages: Option<Gauge>,
    lag_stored: Option<Gauge>,
    not_fetching: Gauge,
}

impl PartitionHandles {
    fn new(
        meter: &Meter,
        client: Option<StatsClient>,
        topic: Option<FeedTopic>,
        partition: metrics::Partition,
        own_queue: bool,
    ) -> Self {
        PartitionHandles {
            fetch_queue_messages: own_queue.then(|| {
                let labels = (client.clone(), partition.clone());
                meter.gauge(&PARTITION_FETCH_QUEUE_MESSAGES, labels)
            }),
            lag_stored: None,
            not_fetching: meter.gauge(&PARTITION_NOT_FETCHING, (client, topic, partition)),
        }
    }
}

/// A run of consecutive statistics windows in which a partition this member
/// holds reported a fetch state other than `active`.
#[derive(Debug)]
struct NotFetching {
    /// Windows the run has lasted, counting the current one.
    windows: u32,
    /// The states already reported in this run, at most the six non-active
    /// ones. `offset-query` and `stopped` are different diagnoses and each
    /// earns a line the first time it appears. A state already reported earns
    /// one only on a restatement window.
    reported: Vec<String>,
}

impl StatsTranslator for KafkaConsumerStatsMetrics {
    fn growth_mut(&mut self) -> &mut StatsGrowth {
        &mut self.growth
    }
}

impl KafkaConsumerStatsMetrics {
    /// Resolve all fixed handles with no `client` label.
    #[cfg(test)]
    pub(crate) fn new(meter: Meter, per_partition_detail: bool) -> Self {
        Self::for_source_consumer(meter, per_partition_detail, None)
    }

    /// Resolve all fixed handles for one of a source's consumers. `instance`
    /// is its index when the source runs more than one, and labels every
    /// series `client="consumer-<k>"` so each series has one writer.
    pub(crate) fn for_source_consumer(
        meter: Meter,
        per_partition_detail: bool,
        instance: Option<usize>,
    ) -> Self {
        let client = instance.map(|k| StatsClient::new(format!("consumer-{k}")));
        Self::with_labels(meter, per_partition_detail, client, false, true)
    }

    /// Resolve all fixed handles for a feed's consumer, which reads a work and
    /// a retry topic through one queue: every series carries
    /// `client="consumer"`, a per-partition series carries `topic`, and the
    /// fetch queue is reported once, with no per-partition figure. Called
    /// from the feed's `attach_metrics`.
    pub(crate) fn for_feed(meter: Meter, per_partition_detail: bool) -> Self {
        Self::with_labels(
            meter,
            per_partition_detail,
            Some(StatsClient::new("consumer")),
            true,
            false,
        )
    }

    fn with_labels(
        meter: Meter,
        per_partition_detail: bool,
        client: Option<StatsClient>,
        topic_label: bool,
        queue_per_partition: bool,
    ) -> Self {
        let counter = |family| meter.counter(family, client.clone());
        let gauge = |family| meter.gauge(family, client.clone());
        KafkaConsumerStatsMetrics {
            tx_requests: counter(&TX_REQUESTS_TOTAL),
            tx_bytes: counter(&TX_BYTES_TOTAL),
            rx_responses: counter(&RX_RESPONSES_TOTAL),
            rx_bytes: counter(&RX_BYTES_TOTAL),
            rx_messages: counter(&RX_MESSAGES_TOTAL),
            rx_message_bytes: counter(&RX_MESSAGE_BYTES_TOTAL),
            broker_tx_retries: counter(&BROKER_TX_RETRIES_TOTAL),
            broker_req_timeouts: counter(&BROKER_REQ_TIMEOUTS_TOTAL),
            broker_connects: counter(&BROKER_CONNECTS_TOTAL),
            broker_disconnects: counter(&BROKER_DISCONNECTS_TOTAL),
            fetch_queue_messages: gauge(&FETCH_QUEUE_MESSAGES),
            fetch_queue_bytes: gauge(&FETCH_QUEUE_BYTES),
            reply_queue_depth: gauge(&REPLY_QUEUE_DEPTH),
            group_rebalances: counter(&GROUP_REBALANCES_TOTAL),
            group_assignment_size: gauge(&GROUP_ASSIGNMENT_SIZE),
            group_healthy: gauge(&GROUP_HEALTHY),
            brokers: FastMap::default(),
            growth: StatsGrowth::default(),
            partitions: FastMap::default(),
            not_fetching: FastMap::default(),
            meter,
            per_partition_detail,
            client,
            topic_label,
            queue_per_partition,
        }
    }

    /// Translate one statistics snapshot of a consumer reading `topic`. Drain
    /// thread only; see [`update_topics`](Self::update_topics).
    ///
    /// `owned` is the member's live assignment (see [`is_owned`] for why the
    /// snapshot needs this filter). Every per-partition series and the
    /// not-fetching log line write only while the partition is in `owned`.
    /// Nothing is written for a partition outside it: its gauges and its
    /// not-fetching run stay exactly as they were until
    /// [`retain_partitions`](Self::retain_partitions) zeroes the gauges and
    /// drops the run. `owned` reads empty for the whole of a rebalance in
    /// flight, since an eager revoke clears the member's assignment before
    /// the new one lands, so a partition handed straight back keeps its last
    /// recorded value rather than being reset in between.
    pub(crate) fn update(&mut self, stats: &Statistics, topic: &str, owned: &[PartitionId]) {
        let owned: Vec<(&str, i32)> = owned
            .iter()
            .filter_map(|p| i32::try_from(p.0).ok().map(|pid| (topic, pid)))
            .collect();
        self.update_topics(stats, &[topic], &owned);
    }

    /// Translate one statistics snapshot of a consumer reading `topics`. Drain
    /// thread only.
    ///
    /// The fetch-queue gauges cover every listed topic, and `owned` names the
    /// held partitions by topic, so partition 0 of two topics stays two
    /// series. The ownership rule is [`update`](Self::update)'s.
    pub(crate) fn update_topics(
        &mut self,
        stats: &Statistics,
        topics: &[&str],
        owned: &[(&str, i32)],
    ) {
        let growth = self.growth.advance(stats);
        self.rx_messages.increment(growth.client.rx_messages);
        self.rx_message_bytes
            .increment(growth.client.rx_message_bytes);
        self.group_rebalances.increment(growth.client.rebalances);
        self.reply_queue_depth.set(to_u64(stats.replyq) as f64);

        self.update_brokers(stats, growth.brokers);
        self.update_partitions(stats, topics, owned);

        if let Some(cgrp) = &stats.cgrp {
            self.group_assignment_size
                .set(f64::from(cgrp.assignment_size.max(0)));
            // Boolean health rather than a state-labeled family: the state
            // string sets are librdkafka-version-dependent and would mint
            // unbounded label values.
            let healthy = cgrp.state == "up" && cgrp.join_state == "steady";
            self.group_healthy.set(if healthy { 1.0 } else { 0.0 });
            if !healthy {
                tracing::debug!(
                    state = %cgrp.state,
                    join_state = %cgrp.join_state,
                    reason = %cgrp.rebalance_reason,
                    "consumer group not settled"
                );
            }
        }
    }

    fn update_brokers(&mut self, stats: &Statistics, grown: Vec<(&Broker, BrokerTotals)>) {
        let mut seen: FastSet<&str> = FastSet::default();
        let meter = &self.meter;
        let labels = |broker: &Broker| (self.client.clone(), BrokerName::new(broker.name.clone()));
        // `logical` entries (the group coordinator) are separate librdkafka
        // connections that mirror an underlying broker. The join key is the
        // resolved `nodename` (host:port); a logical entry reports
        // `nodeid: -1` even once bound. Logical entries are excluded from
        // every sum and from per-broker series (they would double-count),
        // but they are real connections to that broker: `broker_up` reports
        // a broker as up if any connection to it, regular or logical, is
        // up. A broker whose only live link is the coordinator connection
        // is connected, not down.
        let logical_up: FastSet<&str> = stats
            .brokers
            .values()
            .filter(|b| b.source == "logical" && !b.nodename.is_empty() && b.state == "UP")
            .map(|b| b.nodename.as_str())
            .collect();
        for (broker, grown) in grown {
            // librdkafka's own request and byte totals sum every entry.
            self.tx_requests.increment(grown.tx);
            self.tx_bytes.increment(grown.tx_bytes);
            self.rx_responses.increment(grown.rx);
            self.rx_bytes.increment(grown.rx_bytes);
            // `internal` is the `:0/internal` pseudo-broker; `logical`
            // entries fold into `broker_up` above and count nowhere else.
            if broker.source == "internal" || broker.source == "logical" {
                continue;
            }
            // Summed across brokers (no label).
            self.broker_tx_retries.increment(grown.tx_retries);
            self.broker_req_timeouts.increment(grown.req_timeouts);
            self.broker_connects.increment(grown.connects);
            self.broker_disconnects.increment(grown.disconnects);

            // Per-broker series only once the entry resolves to a real
            // broker id, so unresolved bootstrap placeholders don't mint
            // short-lived `/-1` series.
            if broker.nodeid < 0 {
                continue;
            }
            seen.insert(broker.name.as_str());
            let handles = self
                .brokers
                .entry(broker.name.clone())
                .or_insert_with(|| BrokerHandles::new(meter, labels(broker)));
            let up = broker.state == "UP" || logical_up.contains(broker.nodename.as_str());
            handles.up.set(if up { 1.0 } else { 0.0 });
            handles.tx_errors.increment(grown.tx_errors);
            // Publish window estimates only when the window sampled
            // anything (see `BrokerHandles`).
            if let Some(rtt) = broker.rtt.as_ref().filter(|w| w.cnt > 0) {
                handles
                    .rtt
                    .get_or_insert_with(|| {
                        WindowGauges::new(
                            meter,
                            labels(broker),
                            &BROKER_RTT_AVG_SECONDS,
                            &BROKER_RTT_P99_SECONDS,
                        )
                    })
                    .set(us_to_secs(rtt.avg), us_to_secs(rtt.p99));
            }
            if let Some(throttle) = broker.throttle.as_ref().filter(|w| w.cnt > 0) {
                handles
                    .throttle
                    .get_or_insert_with(|| {
                        WindowGauges::new(
                            meter,
                            labels(broker),
                            &BROKER_THROTTLE_AVG_SECONDS,
                            &BROKER_THROTTLE_P99_SECONDS,
                        )
                    })
                    .set(ms_to_secs(throttle.avg), ms_to_secs(throttle.p99));
            }
        }
        // The exporter renders a series for the life of the process, so a
        // broker that left the snapshot is zeroed before its handles go.
        self.brokers.retain(|name, handles| {
            let present = seen.contains(name.as_str());
            if !present {
                handles.zero();
            }
            present
        });
    }

    /// Translate the per-partition half of one snapshot.
    ///
    /// An entry is pruned once its partition id stops appearing in the
    /// snapshot's own partition map. The snapshot carries every partition in
    /// the topic's metadata, so an id leaves it only when the topic's
    /// partition count shrinks or the topic itself goes, never when a
    /// partition moves to another member. The pruned entry's series keeps the
    /// last value it was given, since the exporter has no deletion and no idle
    /// timeout (see `spate_core::metrics::configured_builder`). Zeroing it
    /// first would claim the partition is caught up and fetching for a member
    /// that still holds it, so a change of ownership is released by
    /// [`retain_partitions`](Self::retain_partitions) and this path releases
    /// nothing.
    fn update_partitions(&mut self, stats: &Statistics, topics: &[&str], owned: &[(&str, i32)]) {
        let mut fetchq_msgs: u64 = 0;
        let mut fetchq_bytes: u64 = 0;
        let mut seen: FastSet<TopicPartition> = FastSet::default();
        let meter = &self.meter;
        for &topic in topics {
            let Some(t) = stats.topics.get(topic) else {
                continue;
            };
            for (pid, p) in &t.partitions {
                // Partition -1 is librdkafka's internal UnAssigned partition.
                if *pid < 0 {
                    continue;
                }
                if self.queue_per_partition {
                    fetchq_msgs += to_u64(p.fetchq_cnt);
                    fetchq_bytes += p.fetchq_size;
                } else {
                    // Every partition reports the one forwarded queue, so any
                    // one figure is the whole; the largest is read in case a
                    // partition's sample predates the last fetch.
                    fetchq_msgs = fetchq_msgs.max(to_u64(p.fetchq_cnt));
                    fetchq_bytes = fetchq_bytes.max(p.fetchq_size);
                }
                let held = owned.contains(&(topic, *pid));
                let key: TopicPartition = (topic.into(), *pid);
                if self.per_partition_detail {
                    seen.insert(key.clone());
                    if held {
                        let partition = || metrics::Partition::new(pid.to_string());
                        let handles = self.partitions.entry(key.clone()).or_insert_with(|| {
                            PartitionHandles::new(
                                meter,
                                self.client.clone(),
                                self.topic_label.then(|| FeedTopic::new(topic.to_owned())),
                                partition(),
                                self.queue_per_partition,
                            )
                        });
                        if let Some(gauge) = handles.fetch_queue_messages.as_ref() {
                            gauge.set(to_u64(p.fetchq_cnt) as f64);
                        }
                        if p.consumer_lag_stored >= 0 {
                            handles
                                .lag_stored
                                .get_or_insert_with(|| {
                                    let labels = (self.client.clone(), partition());
                                    meter.gauge(&PARTITION_LAG_STORED_RECORDS, labels)
                                })
                                .set(p.consumer_lag_stored as f64);
                        }
                        handles
                            .not_fetching
                            .set(if p.fetch_state == FETCH_STATE_ACTIVE {
                                0.0
                            } else {
                                1.0
                            });
                    }
                }
                // Ungated by `per_partition_detail`, so a deployment that
                // leaves the cardinality knob at its default still gets the
                // log line.
                if held {
                    let named = self.topic_label.then_some(topic);
                    track_fetch_state(&mut self.not_fetching, key, named, p);
                }
            }
        }
        self.fetch_queue_messages.set(fetchq_msgs as f64);
        self.fetch_queue_bytes.set(fetchq_bytes as f64);
        if self.per_partition_detail {
            self.partitions.retain(|key, _| seen.contains(key));
        }
    }

    /// Release the partitions this member lost in the rebalance that just
    /// completed. Drain thread only.
    ///
    /// A partition outside `owned` has every per-partition gauge read 0, and
    /// its not-fetching run is dropped, so a partition handed back later
    /// starts a fresh run. `update` writes these gauges only while a
    /// partition is held. The exporter has no deletion and no idle timeout,
    /// so without this a series left unwritten would render the value the
    /// last window that held it recorded, for the life of the process.
    /// Absence is "never held", 0 is "held once, not now", the same meaning
    /// [`SourceMetrics::retain_partitions`](spate_core::metrics::SourceMetrics::retain_partitions)
    /// fixes for the lag family.
    ///
    /// Separate from [`update`](Self::update) because the two run at
    /// different points. `update` runs on every statistics window, including
    /// the windows of a rebalance in flight, where the member holds nothing
    /// and still owns everything it is about to be handed back. This runs
    /// once the new assignment is known.
    pub(crate) fn retain_partitions(&mut self, owned: &[PartitionId]) {
        self.release(|_, pid| is_owned(owned, pid));
    }

    /// [`retain_partitions`](Self::retain_partitions) for a consumer reading
    /// several topics, with `owned` named by topic. Drain thread only.
    pub(crate) fn retain_owned(&mut self, owned: &[(&str, i32)]) {
        self.release(|topic, pid| owned.contains(&(topic, pid)));
    }

    fn release(&mut self, held: impl Fn(&str, i32) -> bool) {
        for ((topic, pid), handles) in &self.partitions {
            if held(topic, *pid) {
                continue;
            }
            if let Some(gauge) = handles.fetch_queue_messages.as_ref() {
                gauge.set(0.0);
            }
            handles.not_fetching.set(0.0);
            if let Some(gauge) = handles.lag_stored.as_ref() {
                gauge.set(0.0);
            }
        }
        self.not_fetching
            .retain(|(topic, pid), _| held(topic, *pid));
    }
}

/// Whether this member holds `pid`. The statistics snapshot carries every
/// partition in the topic's metadata (`rd_kafka_stats_emit_all` walks the
/// whole partition count), so in a group of several members the partitions
/// the others hold arrive here reporting `none` or `stopped`.
pub(crate) fn is_owned(owned: &[PartitionId], pid: i32) -> bool {
    u32::try_from(pid).is_ok_and(|p| owned.contains(&PartitionId(p)))
}

/// Follow one held partition's fetch state across statistics windows, and
/// report a run of windows in which it is not fetching.
///
/// A partition the runtime has paused keeps reporting `active`.
/// `rd_kafka_toppar_pause_resume` sets a pause flag, rewinds the fetch
/// position and purges the fetch queue without assigning `rktp_fetch_state`,
/// so a run of non-active windows means the partition is not being consumed.
///
/// The run is reported once it reaches `NOT_FETCHING_WARN_WINDOWS`, once more
/// for each further state it goes through, restated every
/// `NOT_FETCHING_REPEAT_WINDOWS` windows, and closed by an info line naming
/// how long it lasted. A state already reported in the run is otherwise not
/// reported again: librdkafka retries a failed offset lookup by moving the
/// partition between `offset-query` and `offset-wait`, so consecutive windows
/// sample different non-active states for one stuck partition. A run
/// therefore costs at most six lines plus one per restatement window, and a
/// run that never reached the threshold ends silently.
///
/// The state names the cause. `stopped` and `none` are a partition this
/// process stopped fetching, and `offset-query` and `offset-wait` are a
/// leader or an offset lookup that has not answered.
///
/// Free function taking the run map so a unit test drives the state machine
/// window by window, the same reason `publish_lag` is one.
fn track_fetch_state(
    runs: &mut FastMap<TopicPartition, NotFetching>,
    key: TopicPartition,
    topic: Option<&str>,
    p: &Partition,
) {
    let pid = key.1;
    // `None` records no field, so a single-topic consumer's line is
    // unchanged.
    let topic = topic.map(tracing::field::display);
    if p.fetch_state == FETCH_STATE_ACTIVE {
        if let Some(run) = runs.remove(&key)
            && !run.reported.is_empty()
        {
            tracing::info!(
                topic,
                partition = pid,
                windows = run.windows,
                "assigned partition resumed fetching"
            );
        }
        return;
    }
    let run = runs.entry(key).or_insert_with(|| NotFetching {
        windows: 0,
        reported: Vec::new(),
    });
    run.windows += 1;
    if run.windows < NOT_FETCHING_WARN_WINDOWS {
        return;
    }
    let first = !run.reported.contains(&p.fetch_state);
    if !first && !run.windows.is_multiple_of(NOT_FETCHING_REPEAT_WINDOWS) {
        return;
    }
    if first {
        run.reported.push(p.fetch_state.clone());
    }
    tracing::warn!(
        topic,
        partition = pid,
        state = %p.fetch_state,
        windows = run.windows,
        next_offset = p.next_offset,
        query_offset = p.query_offset,
        hi_offset = p.hi_offset,
        "assigned partition is not fetching"
    );
}

pub(crate) fn to_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

pub(crate) fn us_to_secs(v: i64) -> f64 {
    v as f64 / 1e6
}

fn ms_to_secs(v: i64) -> f64 {
    v as f64 / 1e3
}

#[cfg(test)]
#[expect(
    clippy::disallowed_types,
    reason = "rdkafka's `Statistics` fields are std maps"
)]
mod tests {
    use super::*;
    use crate::testutil::meter::runtime_meter;
    use crate::testutil::{broker_stats, sampled_broker, window};
    use rdkafka::statistics::{ConsumerGroup, Topic};
    use spate_core::metrics::MetricRole;
    use spate_test::{metric_value, render_metrics};
    use std::collections::HashMap;

    /// The `Meter` the runtime hands a Kafka source: names render as
    /// `spate_kafka_source_<local>`.
    fn meter() -> Meter {
        runtime_meter(MetricRole::Source, "orders", "orders_in")
    }

    const STD: &str = r#"pipeline="orders",component="orders_in",component_type="kafka""#;

    /// An assignment, as `KafkaSource::retained_partition_ids` reports it.
    fn owned(partitions: &[u32]) -> Vec<PartitionId> {
        partitions.iter().copied().map(PartitionId).collect()
    }

    /// Run `f` under a subscriber at `info`, the level a deployment runs at,
    /// and return the lines it formatted.
    fn capture_logs(f: impl FnOnce()) -> Vec<String> {
        spate_test::capture_logs(tracing::Level::INFO, f)
    }

    /// Lines carrying `needle`, so an assertion counts what was reported
    /// rather than testing for the absence of a phrase: a formatter that
    /// stopped rendering fields this way produces that absence too.
    fn lines_with<'a>(lines: &'a [String], needle: &str) -> Vec<&'a str> {
        lines
            .iter()
            .filter(|l| l.contains(needle))
            .map(String::as_str)
            .collect()
    }

    const NOT_FETCHING: &str = "assigned partition is not fetching";
    const RESUMED: &str = "assigned partition resumed fetching";

    /// A snapshot in which each partition reports the given fetch state. The
    /// offsets are the ones the warning carries, fixed so a test can read
    /// them back.
    fn stats_with_states(parts: &[(i32, &str)]) -> Statistics {
        Statistics {
            topics: HashMap::from([(
                "orders".to_owned(),
                Topic {
                    topic: "orders".to_owned(),
                    partitions: parts
                        .iter()
                        .map(|&(pid, state)| {
                            (
                                pid,
                                Partition {
                                    partition: pid,
                                    fetch_state: state.to_owned(),
                                    next_offset: 4_242,
                                    query_offset: -1,
                                    hi_offset: 1_250_000,
                                    consumer_lag_stored: -1,
                                    ..Default::default()
                                },
                            )
                        })
                        .collect(),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }
    }

    /// The request and byte totals sum every broker entry, as librdkafka's
    /// own totals do.
    #[test]
    fn transport_counters_render_totals() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let mut learned = broker_stats("k1:9092/1", "learned", 1);
            learned.tx = 30;
            learned.txbytes = 4_000;
            learned.rx = 29;
            learned.rxbytes = 2_000;
            let mut internal = broker_stats(":0/internal", "internal", -1);
            internal.tx = 1;
            internal.txbytes = 96;
            internal.rx = 1;
            internal.rxbytes = 48;
            let stats = Statistics {
                brokers: HashMap::from([
                    (learned.name.clone(), learned),
                    (internal.name.clone(), internal),
                ]),
                rxmsgs: 500,
                rxmsg_bytes: 65_536,
                replyq: 3,
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        for needle in [
            &format!("spate_kafka_source_tx_requests_total{{{STD}}} 31") as &str,
            &format!("spate_kafka_source_tx_bytes_total{{{STD}}} 4096"),
            &format!("spate_kafka_source_rx_responses_total{{{STD}}} 30"),
            &format!("spate_kafka_source_rx_bytes_total{{{STD}}} 2048"),
            &format!("spate_kafka_source_rx_messages_total{{{STD}}} 500"),
            &format!("spate_kafka_source_rx_message_bytes_total{{{STD}}} 65536"),
            &format!("spate_kafka_source_reply_queue_depth{{{STD}}} 3"),
        ] {
            assert!(rendered.contains(needle), "missing `{needle}`:\n{rendered}");
        }
    }

    #[test]
    fn window_units_convert_to_seconds() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let mut b = broker_stats("k1:9092/1", "learned", 1);
            b.rtt = Some(window(1_500, 3_000, 10)); // microseconds
            b.throttle = Some(window(250, 500, 10)); // milliseconds
            let stats = Statistics {
                brokers: HashMap::from([(b.name.clone(), b)]),
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        let label = format!(r#"{STD},broker="k1:9092/1""#);
        for needle in [
            &format!("spate_kafka_source_broker_rtt_avg_seconds{{{label}}} 0.0015") as &str,
            &format!("spate_kafka_source_broker_rtt_p99_seconds{{{label}}} 0.003"),
            &format!("spate_kafka_source_broker_throttle_avg_seconds{{{label}}} 0.25"),
            &format!("spate_kafka_source_broker_throttle_p99_seconds{{{label}}} 0.5"),
        ] {
            assert!(rendered.contains(needle), "missing `{needle}`:\n{rendered}");
        }
    }

    /// A broker that leaves the snapshot reads down, with its window gauges
    /// at zero, since the exporter renders a series for the life of the
    /// process. Regression for #1523.
    #[test]
    fn a_departed_broker_reads_down() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let stay = broker_stats("k1:9092/1", "learned", 1);
            let mut gone = broker_stats("k2:9092/2", "learned", 2);
            gone.rtt = Some(window(1_500, 3_000, 10));
            gone.throttle = Some(window(250, 500, 10));
            let both = Statistics {
                brokers: HashMap::from([
                    (stay.name.clone(), stay.clone()),
                    (gone.name.clone(), gone),
                ]),
                ..Default::default()
            };
            m.update(&both, "orders", &owned(&[0, 1]));
            let one = Statistics {
                brokers: HashMap::from([(stay.name.clone(), stay)]),
                ..Default::default()
            };
            m.update(&one, "orders", &owned(&[0, 1]));
        });
        let label = format!(r#"{STD},broker="k2:9092/2""#);
        for needle in [
            &format!("spate_kafka_source_broker_up{{{STD},broker=\"k1:9092/1\"}} 1") as &str,
            &format!("spate_kafka_source_broker_up{{{label}}} 0"),
            &format!("spate_kafka_source_broker_rtt_avg_seconds{{{label}}} 0\n"),
            &format!("spate_kafka_source_broker_rtt_p99_seconds{{{label}}} 0\n"),
            &format!("spate_kafka_source_broker_throttle_avg_seconds{{{label}}} 0\n"),
            &format!("spate_kafka_source_broker_throttle_p99_seconds{{{label}}} 0\n"),
        ] {
            assert!(rendered.contains(needle), "missing `{needle}`:\n{rendered}");
        }
    }

    #[test]
    fn empty_windows_and_missing_cgrp_publish_nothing() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let mut b = broker_stats("k1:9092/1", "learned", 1);
            b.rtt = Some(window(0, 0, 0)); // sampled nothing
            b.throttle = None;
            let stats = Statistics {
                brokers: HashMap::from([(b.name.clone(), b)]),
                cgrp: None,
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        assert!(
            !rendered.contains("rtt_avg"),
            "empty window published:\n{rendered}"
        );
        assert!(!rendered.contains("rtt_p99"));
        assert!(!rendered.contains("throttle_avg"));
        assert!(!rendered.contains("throttle_p99"));
        // The `group_*` handles are fixed (registered in `new`), so with no
        // cgrp they render at their unset default of 0; assert only that
        // health was never set to 1.
        assert!(!rendered.contains(&format!("spate_kafka_source_group_healthy{{{STD}}} 1")));
    }

    /// One broker entry with its errors at `n` and each summed total at a
    /// multiple of `n`. No two multiples are equal, so a total counted under
    /// another name fails [`assert_summed`].
    fn counting(name: &str, source: &str, nodeid: i32, n: u64) -> Broker {
        let mut b = broker_stats(name, source, nodeid);
        b.txerrs = n;
        b.tx = n;
        b.txbytes = 2 * n;
        b.rx = 3 * n;
        b.rxbytes = 4 * n;
        b.txretries = 5 * n;
        b.req_timeouts = 6 * n;
        b.connects = Some(7 * n as i64);
        b.disconnects = Some(8 * n as i64);
        b
    }

    fn snapshot(brokers: impl IntoIterator<Item = Broker>) -> Statistics {
        Statistics {
            brokers: brokers.into_iter().map(|b| (b.name.clone(), b)).collect(),
            ..Default::default()
        }
    }

    /// Asserts each summed broker counter renders its multiple of `total`, as
    /// [`counting`] sets them.
    fn assert_summed(rendered: &str, total: u64) {
        for (name, multiple) in [
            ("tx_requests_total", 1),
            ("tx_bytes_total", 2),
            ("rx_responses_total", 3),
            ("rx_bytes_total", 4),
            ("broker_tx_retries_total", 5),
            ("broker_req_timeouts_total", 6),
            ("broker_connects_total", 7),
            ("broker_disconnects_total", 8),
        ] {
            let total = multiple * total;
            let needle = format!("spate_kafka_source_{name}{{{STD}}} {total}\n");
            assert!(
                rendered.contains(&needle),
                "missing `{needle}`:\n{rendered}"
            );
        }
    }

    /// A broker that leaves the snapshot takes nothing out of the summed
    /// counters, and what the brokers left do afterwards still counts.
    /// Regression for #1845.
    #[test]
    fn summed_counters_keep_counting_after_a_broker_leaves() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let both = snapshot([
                counting("k1:9092/1", "learned", 1, 1),
                counting("k2:9092/2", "learned", 2, 5),
            ]);
            m.update(&both, "orders", &owned(&[0]));
            let one = snapshot([counting("k1:9092/1", "learned", 1, 5)]);
            m.update(&one, "orders", &owned(&[0]));
        });
        assert_summed(&rendered, 10);
    }

    /// A broker that returns with its totals back at zero adds what it did
    /// since, to the summed counters and to its own error counter.
    /// Regression for #1845.
    #[test]
    fn a_returning_broker_counts_from_zero() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            for brokers in [
                vec![counting("k1:9092/1", "learned", 1, 7)],
                vec![],
                vec![counting("k1:9092/1", "learned", 1, 2)],
            ] {
                m.update(&snapshot(brokers), "orders", &owned(&[0]));
            }
        });
        assert_summed(&rendered, 9);
        let needle =
            format!("spate_kafka_source_broker_tx_errors_total{{{STD},broker=\"k1:9092/1\"}} 9\n");
        assert!(
            rendered.contains(&needle),
            "missing `{needle}`:\n{rendered}"
        );
    }

    /// A broker whose totals did not move adds nothing, and one whose total
    /// fell without leaving the snapshot counts from zero.
    #[test]
    fn a_broker_adds_only_what_its_totals_grew_by() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            for n in [4, 4, 6, 1] {
                let stats = snapshot([counting("k1:9092/1", "learned", 1, n)]);
                m.update(&stats, "orders", &owned(&[0]));
            }
        });
        assert_summed(&rendered, 7);
    }

    /// A broker whose address changes keeps its node id and its totals, so
    /// its new name adds only what it did since.
    #[test]
    fn a_renamed_broker_keeps_its_totals() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let before = snapshot([counting("old:9092/0", "learned", 0, 5)]);
            m.update(&before, "orders", &owned(&[0]));
            let after = snapshot([counting("new:9092/0", "learned", 0, 6)]);
            m.update(&after, "orders", &owned(&[0]));
        });
        assert_summed(&rendered, 6);
    }

    /// A snapshot translated after a newer one adds nothing, and the next
    /// snapshot counts from the newer one's totals.
    #[test]
    fn a_snapshot_older_than_the_last_adds_nothing() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            for (ts, n) in [(2, 10), (1, 4), (3, 12)] {
                let mut stats = snapshot([counting("k1:9092/1", "learned", 1, n)]);
                stats.ts = ts;
                m.update(&stats, "orders", &owned(&[0]));
            }
        });
        assert_summed(&rendered, 12);
        let needle =
            format!("spate_kafka_source_broker_tx_errors_total{{{STD},broker=\"k1:9092/1\"}} 12\n");
        assert!(
            rendered.contains(&needle),
            "missing `{needle}`:\n{rendered}"
        );
    }

    /// A broker being dropped can stay in the snapshot beside its replacement
    /// under one node id. Each keeps its own totals, whatever order the
    /// snapshot yields them in.
    #[test]
    fn two_entries_sharing_a_node_id_keep_their_own_totals() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let leaving = snapshot([counting("old:9092/1", "learned", 1, 100)]);
            m.update(&leaving, "orders", &owned(&[0]));
            for n in 1..=20 {
                let both = snapshot([
                    counting("old:9092/1", "learned", 1, 100),
                    counting("new:9092/1", "learned", 1, n),
                ]);
                m.update(&both, "orders", &owned(&[0]));
            }
        });
        assert_summed(&rendered, 120);
    }

    /// A new name takes no totals from an entry still in the snapshot, from
    /// a bootstrap entry, or as a logical entry, even when its own totals
    /// reach them.
    #[test]
    fn a_new_name_carries_only_from_a_departed_entry_with_its_node_id() {
        let cases: [(&str, [Vec<Broker>; 2]); 3] = [
            (
                "still present",
                [
                    vec![counting("old:9092/1", "learned", 1, 5)],
                    vec![
                        counting("old:9092/1", "learned", 1, 5),
                        counting("new:9092/1", "learned", 1, 6),
                    ],
                ],
            ),
            (
                "bootstrap",
                [
                    vec![counting("seed-a:9092/bootstrap", "configured", -1, 5)],
                    vec![counting("seed-b:9092/bootstrap", "configured", -1, 6)],
                ],
            ),
            (
                "logical",
                [
                    vec![counting("k1:9092/1", "learned", 1, 5)],
                    vec![counting("GroupCoordinator", "logical", 1, 6)],
                ],
            ),
        ];
        for (case, snapshots) in cases {
            let rendered = render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
                for brokers in snapshots {
                    m.update(&snapshot(brokers), "orders", &owned(&[0]));
                }
            });
            let needle = format!("spate_kafka_source_tx_requests_total{{{STD}}} 11\n");
            assert!(
                rendered.contains(&needle),
                "{case}: missing `{needle}`:\n{rendered}"
            );
        }
    }

    /// A new name under a node id whose entry just left takes over that
    /// entry's totals only when none of its own is below them. A replacement
    /// that starts lower counts from zero.
    #[test]
    fn a_replacement_under_the_same_node_id_counts_from_zero() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let before = snapshot([counting("old:9092/0", "learned", 0, 5)]);
            m.update(&before, "orders", &owned(&[0]));
            let mut replacement = counting("new:9092/0", "learned", 0, 6);
            replacement.txerrs = 2;
            m.update(&snapshot([replacement]), "orders", &owned(&[0]));
        });
        // Every total of the replacement is new: 5 + 6.
        assert_summed(&rendered, 11);
    }

    /// A logical entry is a connection of its own: it shares no totals with
    /// a broker of the same node id, and neither does a bootstrap entry with
    /// another of a different name.
    #[test]
    fn entries_without_an_id_of_their_own_are_told_apart_by_name() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            for n in [5, 6] {
                let stats = snapshot([
                    counting("k1:9092/1", "learned", 1, n),
                    counting("GroupCoordinator", "logical", 1, 50),
                    counting("seed-a:9092/bootstrap", "configured", -1, n),
                    counting("seed-b:9092/bootstrap", "configured", -1, 40),
                ]);
                m.update(&stats, "orders", &owned(&[0]));
            }
        });
        // Retries leave the logical entry out, and are 5 * n: 5 * (6 + 6 + 40).
        let needle = format!("spate_kafka_source_broker_tx_retries_total{{{STD}}} 260\n");
        assert!(
            rendered.contains(&needle),
            "missing `{needle}`:\n{rendered}"
        );
        // Requests count every entry: 6 + 50 + 6 + 40.
        let needle = format!("spate_kafka_source_tx_requests_total{{{STD}}} 102\n");
        assert!(
            rendered.contains(&needle),
            "missing `{needle}`:\n{rendered}"
        );
    }

    #[test]
    fn internal_logical_and_bootstrap_brokers_are_filtered() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let mut learned = broker_stats("k1:9092/1", "learned", 1);
            learned.txretries = 5;
            learned.txerrs = 2;
            let mut configured_bootstrap = broker_stats("seed:9092/-1", "configured", -1);
            configured_bootstrap.txretries = 7; // counts in sums, no per-broker series
            let mut internal = broker_stats(":0/internal", "internal", -1);
            internal.txretries = 100; // excluded everywhere
            let mut logical = broker_stats("GroupCoordinator", "logical", 1);
            logical.txretries = 50; // excluded everywhere
            let stats = Statistics {
                brokers: HashMap::from([
                    (learned.name.clone(), learned),
                    (configured_bootstrap.name.clone(), configured_bootstrap),
                    (internal.name.clone(), internal),
                    (logical.name.clone(), logical),
                ]),
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        assert!(
            rendered.contains(&format!(
                "spate_kafka_source_broker_tx_retries_total{{{STD}}} 12"
            )),
            "sum should be learned(5) + configured(7):\n{rendered}"
        );
        assert!(rendered.contains(r#"broker="k1:9092/1""#));
        assert!(
            !rendered.contains(r#"broker="seed:9092/-1""#),
            "bootstrap placeholder minted a series"
        );
        assert!(!rendered.contains("internal"));
        assert!(!rendered.contains("GroupCoordinator"));
    }

    /// The regression #195 pins: a broker whose only live connection is the
    /// group-coordinator logical link reads as up. Sparse connections mean
    /// librdkafka never reopens a regular link it has no fetch-reason for,
    /// so after a coordinator-only outage the real entry sits DOWN (or
    /// INIT) for the process lifetime while the coordinator link it mirrors
    /// is healthy. The mirror joins by resolved `nodename`; its `nodeid`
    /// reads -1 even once bound (observed against a live client).
    #[test]
    fn a_coordinator_only_broker_counts_as_up() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            // Real link down, coordinator link up: up.
            let mut coordinator_only = broker_stats("k1:9092/1", "learned", 1);
            coordinator_only.nodename = "k1:9092".to_owned();
            coordinator_only.state = "DOWN".to_owned();
            coordinator_only.txretries = 5;
            let mut coord_link = broker_stats("GroupCoordinator", "logical", -1);
            coord_link.nodename = "k1:9092".to_owned();
            coord_link.txretries = 50; // logical entries still count in no sum
            // Both links down: down.
            let mut dark = broker_stats("k2:9092/2", "learned", 2);
            dark.nodename = "k2:9092".to_owned();
            dark.state = "DOWN".to_owned();
            let mut dark_link = broker_stats("TxnCoordinator", "logical", -1);
            dark_link.nodename = "k2:9092".to_owned();
            dark_link.state = "DOWN".to_owned();
            // A logical entry mirroring no real entry mints no series.
            let mut orphan_link = broker_stats("OrphanCoordinator", "logical", -1);
            orphan_link.nodename = "k9:9092".to_owned();
            let stats = Statistics {
                brokers: HashMap::from([
                    (coordinator_only.name.clone(), coordinator_only),
                    (coord_link.name.clone(), coord_link),
                    (dark.name.clone(), dark),
                    (dark_link.name.clone(), dark_link),
                    (orphan_link.name.clone(), orphan_link),
                ]),
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_broker_up{{{STD},broker="k1:9092/1"}} 1"#
            )),
            "coordinator-only broker must read as up:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_broker_up{{{STD},broker="k2:9092/2"}} 0"#
            )),
            "a broker with every link down stays down:\n{rendered}"
        );
        assert!(
            !rendered.contains("Coordinator"),
            "logical entries must mint no series of their own:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                "spate_kafka_source_broker_tx_retries_total{{{STD}}} 5"
            )),
            "logical entries stay out of the transport sums:\n{rendered}"
        );
    }

    #[test]
    fn group_health_truth_table() {
        let cases = [
            ("up", "steady", " 1"),
            ("up", "wait-join", " 0"),
            ("query-coord", "steady", " 0"),
        ];
        for (state, join_state, expect) in cases {
            let rendered = render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
                let stats = Statistics {
                    cgrp: Some(ConsumerGroup {
                        state: state.to_owned(),
                        join_state: join_state.to_owned(),
                        rebalance_cnt: 4,
                        assignment_size: 8,
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                m.update(&stats, "orders", &owned(&[0, 1]));
            });
            let needle = format!("spate_kafka_source_group_healthy{{{STD}}}{expect}");
            assert!(
                rendered.contains(&needle),
                "({state},{join_state}): missing `{needle}`:\n{rendered}"
            );
            assert!(rendered.contains(&format!(
                "spate_kafka_source_group_rebalances_total{{{STD}}} 4"
            )));
            assert!(rendered.contains(&format!(
                "spate_kafka_source_group_assignment_size{{{STD}}} 8"
            )));
        }
    }

    fn topic_with_partitions(topic: &str, parts: &[(i32, i64, u64, i64)]) -> Topic {
        Topic {
            topic: topic.to_owned(),
            partitions: parts
                .iter()
                .map(|&(pid, fetchq_cnt, fetchq_size, lag_stored)| {
                    (
                        pid,
                        Partition {
                            partition: pid,
                            fetchq_cnt,
                            fetchq_size,
                            consumer_lag_stored: lag_stored,
                            fetch_state: FETCH_STATE_ACTIVE.to_owned(),
                            ..Default::default()
                        },
                    )
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn fetch_queue_aggregates_and_partition_detail_gating() {
        // Detail off: aggregate only, no partition label.
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            let stats = Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    topic_with_partitions(
                        "orders",
                        &[(0, 10, 1_000, 5), (1, 20, 2_000, 7), (-1, 99, 9_999, 0)],
                    ),
                )]),
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        assert!(rendered.contains(&format!(
            "spate_kafka_source_fetch_queue_messages{{{STD}}} 30"
        )));
        assert!(rendered.contains(&format!(
            "spate_kafka_source_fetch_queue_bytes{{{STD}}} 3000"
        )));
        assert!(
            !rendered.contains("partition="),
            "detail off must not mint partition series:\n{rendered}"
        );

        // Detail on: per-partition series, pid -1 skipped, negative lag skipped.
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
            let stats = Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    topic_with_partitions(
                        "orders",
                        &[(0, 10, 1_000, 5), (1, 20, 2_000, -1), (-1, 99, 9_999, 0)],
                    ),
                )]),
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_fetch_queue_messages{{{STD},partition="0"}} 10"#
        )));
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_lag_stored_records{{{STD},partition="0"}} 5"#
        )));
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_fetch_queue_messages{{{STD},partition="1"}} 20"#
        )));
        assert!(!rendered.contains(r#"partition="-1""#));
        // Partition 1's lag was -1 (unknown): the lag gauge registers lazily
        // on the first known value, so no series exists. An unknown lag must
        // not render as `0`.
        assert!(!rendered.contains(&format!(
            r#"spate_kafka_source_partition_lag_stored_records{{{STD},partition="1"}}"#
        )));
    }

    #[test]
    fn partition_series_are_scoped_to_the_live_assignment() {
        // A two-member group on a two-partition topic: partition 2 is in the
        // snapshot because librdkafka emits every partition in the topic's
        // metadata, but the sibling member holds it.
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
            let stats = Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    topic_with_partitions("orders", &[(0, 10, 1_000, 5), (2, 20, 2_000, 7)]),
                )]),
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0]));
        });
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_fetch_queue_messages{{{STD},partition="0"}} 10"#
        )));
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_lag_stored_records{{{STD},partition="0"}} 5"#
        )));
        for family in [
            "spate_kafka_source_partition_fetch_queue_messages",
            "spate_kafka_source_partition_lag_stored_records",
            "spate_kafka_source_partition_not_fetching",
        ] {
            assert!(
                !rendered.contains(&format!(r#"{family}{{{STD},partition="2"}}"#)),
                "a partition another member holds minted {family}:\n{rendered}"
            );
        }
        // The aggregate sums every partition in the snapshot regardless of
        // ownership: 10 (partition 0, held) + 20 (partition 2, not held).
        assert!(rendered.contains(&format!(
            "spate_kafka_source_fetch_queue_messages{{{STD}}} 30"
        )));
    }

    #[test]
    fn revoked_partitions_stop_updating_after_retain() {
        let mut m_holder: Option<KafkaConsumerStatsMetrics> = None;
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
            let two = Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    topic_with_partitions("orders", &[(0, 10, 0, 0), (1, 20, 0, 0)]),
                )]),
                ..Default::default()
            };
            m.update(&two, "orders", &owned(&[0, 1]));
            let one = Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    topic_with_partitions("orders", &[(0, 11, 0, 0)]),
                )]),
                ..Default::default()
            };
            m.update(&one, "orders", &owned(&[0]));
            m_holder = Some(m);
        });
        let m = m_holder.unwrap();
        assert!(m.partitions.contains_key(&("orders".into(), 0)));
        assert!(
            !m.partitions.contains_key(&("orders".into(), 1)),
            "retain must drop the revoked partition"
        );
        // The exporter still renders partition 1's last value until its idle
        // timeout; only the handle is dropped.
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_fetch_queue_messages{{{STD},partition="0"}} 11"#
        )));
    }

    #[test]
    fn not_fetching_gauge_follows_the_fetch_state() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
            let stats = stats_with_states(&[
                (0, "active"),
                (1, "offset-query"),
                (2, "stopped"),
                (-1, "none"),
            ]);
            m.update(&stats, "orders", &owned(&[0, 1]));
        });
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_not_fetching{{{STD},partition="0"}} 0"#
        )));
        assert!(rendered.contains(&format!(
            r#"spate_kafka_source_partition_not_fetching{{{STD},partition="1"}} 1"#
        )));
        // Partition 2 is in the snapshot because librdkafka emits every
        // partition in the topic's metadata, and it is another member's. A
        // series for it would read as a stall in a healthy group, so every
        // per-partition series stays scoped to the live assignment.
        for family in [
            "spate_kafka_source_partition_not_fetching",
            "spate_kafka_source_partition_fetch_queue_messages",
            "spate_kafka_source_partition_lag_stored_records",
        ] {
            assert!(
                !rendered.contains(&format!(r#"{family}{{{STD},partition="2"}}"#)),
                "a partition another member holds minted {family}:\n{rendered}"
            );
        }
        assert!(!rendered.contains(r#"partition="-1""#));
    }

    #[test]
    fn a_revoked_partition_reads_zero() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
            m.update(
                &stats_with_states(&[(0, "stopped")]),
                "orders",
                &owned(&[0]),
            );
            // The rebalance hands partition 0 to another member, which
            // fetches it. The series has to stop reading 1 here: the exporter
            // renders the last value written for the life of the process.
            m.retain_partitions(&[]);
        });
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_partition_not_fetching{{{STD},partition="0"}} 0"#
            )),
            "a revoked partition kept reading as parked:\n{rendered}"
        );
    }

    #[test]
    fn a_revoked_partition_zeroes_its_other_gauges_too() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
            let stats = Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    topic_with_partitions("orders", &[(0, 20, 2_000, 7)]),
                )]),
                ..Default::default()
            };
            m.update(&stats, "orders", &owned(&[0]));
            // The rebalance hands partition 0 to another member. Its prefetch
            // depth and stored lag must stop reading the values recorded
            // while this member held it, the same way `not_fetching` already
            // does: otherwise a reader summing across the group counts the
            // partition twice, once frozen here and once live on the member
            // that now holds it.
            m.retain_partitions(&[]);
        });
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_partition_fetch_queue_messages{{{STD},partition="0"}} 0"#
            )),
            "a revoked partition kept reading its last prefetch depth:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_partition_lag_stored_records{{{STD},partition="0"}} 0"#
            )),
            "a revoked partition kept reading its last stored lag:\n{rendered}"
        );
    }

    #[test]
    fn a_rebalance_in_flight_holds_the_gauge() {
        // `KafkaSource::retained_partition_ids` reads the live assignment,
        // and an eager revoke empties it for every window until the new
        // assignment lands. A parked partition reading 0 through that window
        // resets the `for:` timer on the alert this gauge exists for.
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
            m.update(
                &stats_with_states(&[(0, "stopped")]),
                "orders",
                &owned(&[0]),
            );
            for _ in 0..3 {
                m.update(&stats_with_states(&[(0, "stopped")]), "orders", &[]);
            }
        });
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_partition_not_fetching{{{STD},partition="0"}} 1"#
            )),
            "a rebalance in flight cleared the gauge:\n{rendered}"
        );
    }

    #[test]
    fn a_rebalance_in_flight_holds_the_run() {
        // The run outlives the windows of the rebalance, so a partition
        // handed straight back is not reported a second time.
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
                let held = owned(&[0]);
                for _ in 0..2 {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &held);
                }
                for _ in 0..3 {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &[]);
                }
                // The member comes out of the rebalance holding it again.
                m.retain_partitions(&held);
                for _ in 0..2 {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &held);
                }
            });
        });
        assert_eq!(
            lines_with(&lines, NOT_FETCHING).len(),
            1,
            "got:\n{}",
            lines.join("\n")
        );
    }

    #[test]
    fn a_lost_partition_starts_a_fresh_run() {
        // `retain_partitions` drops the run, so the same state is a new
        // diagnosis when the partition comes back.
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
                let held = owned(&[0]);
                for _ in 0..2 {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &held);
                }
                m.retain_partitions(&[]);
                for _ in 0..2 {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &held);
                }
            });
        });
        let warned = lines_with(&lines, NOT_FETCHING);
        assert_eq!(warned.len(), 2, "got:\n{}", lines.join("\n"));
        assert!(warned[1].contains("windows=2"), "{}", warned[1]);
    }

    #[test]
    fn a_long_run_is_restated() {
        // `per_partition_detail` defaults to off, so the log line is the
        // whole signal for a run in progress. One line at the start of a
        // twenty-minute run says nothing to a reader who arrives at minute
        // ten.
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
                let held = owned(&[0]);
                for _ in 0..(2 * NOT_FETCHING_REPEAT_WINDOWS) {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &held);
                }
            });
        });
        let warned = lines_with(&lines, NOT_FETCHING);
        assert_eq!(warned.len(), 3, "got:\n{}", lines.join("\n"));
        assert!(warned[0].contains("windows=2"), "{}", warned[0]);
        assert!(
            warned[1].contains(&format!("windows={NOT_FETCHING_REPEAT_WINDOWS}")),
            "{}",
            warned[1]
        );
        assert!(
            warned[2].contains(&format!("windows={}", 2 * NOT_FETCHING_REPEAT_WINDOWS)),
            "{}",
            warned[2]
        );
    }

    #[test]
    fn each_state_of_one_episode_is_reported_once() {
        // librdkafka retries a failed offset lookup by moving the partition
        // between `offset-query` and `offset-wait`, so consecutive windows
        // sample different non-active states for one stuck partition.
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
                let held = owned(&[0]);
                for window in 0..10 {
                    let state = if window % 2 == 0 {
                        "offset-query"
                    } else {
                        "offset-wait"
                    };
                    m.update(&stats_with_states(&[(0, state)]), "orders", &held);
                }
            });
        });
        let warned = lines_with(&lines, NOT_FETCHING);
        assert_eq!(
            warned.len(),
            2,
            "expected one line per state, got:\n{}",
            lines.join("\n")
        );
        assert!(warned[0].contains("state=offset-wait"), "{}", warned[0]);
        assert!(warned[1].contains("state=offset-query"), "{}", warned[1]);
    }

    /// Pins the not-fetching line's `topic` field: a feed's consumer names
    /// the topic, and partition 0 of its two topics is two runs; a source's
    /// line carries no `topic`.
    #[test]
    fn the_not_fetching_line_names_the_topic_on_a_feed_only() {
        let stopped = |name: &str| {
            let mut t = stats_with_states(&[(0, "stopped")])
                .topics
                .remove("orders")
                .unwrap();
            t.topic = name.to_owned();
            (name.to_owned(), t)
        };
        let feed_stats = Statistics {
            topics: HashMap::from([stopped("units"), stopped("units-retry")]),
            ..Default::default()
        };
        let held = [("units", 0), ("units-retry", 0)];
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::for_feed(meter(), false);
                for _ in 0..NOT_FETCHING_WARN_WINDOWS {
                    m.update_topics(&feed_stats, &["units", "units-retry"], &held);
                }
            });
        });
        let warned = lines_with(&lines, NOT_FETCHING);
        assert_eq!(warned.len(), 2, "{}", lines.join("\n"));
        for topic in ["topic=units partition=0", "topic=units-retry partition=0"] {
            assert_eq!(
                warned.iter().filter(|l| l.contains(topic)).count(),
                1,
                "{topic}: {}",
                lines.join("\n")
            );
        }

        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
                for _ in 0..NOT_FETCHING_WARN_WINDOWS {
                    m.update(
                        &stats_with_states(&[(0, "stopped")]),
                        "orders",
                        &owned(&[0]),
                    );
                }
            });
        });
        let warned = lines_with(&lines, NOT_FETCHING);
        assert_eq!(warned.len(), 1, "{}", lines.join("\n"));
        assert!(!warned[0].contains("topic="), "{}", warned[0]);
    }

    #[test]
    fn a_parked_partition_is_reported_once_per_episode() {
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
                let held = owned(&[0]);
                // Two windows stopped: the run crosses the threshold and is
                // reported once. Five more at the same state add nothing.
                for _ in 0..7 {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &held);
                }
                // A different non-active state is a different diagnosis.
                for _ in 0..2 {
                    m.update(&stats_with_states(&[(0, "offset-query")]), "orders", &held);
                }
                m.update(&stats_with_states(&[(0, "active")]), "orders", &held);
            });
        });
        let warned = lines_with(&lines, NOT_FETCHING);
        assert_eq!(
            warned.len(),
            2,
            "expected one line per state, got:\n{}",
            lines.join("\n")
        );
        assert!(warned[0].contains("state=stopped"), "{}", warned[0]);
        assert!(warned[0].contains("windows=2"), "{}", warned[0]);
        assert!(warned[0].contains("next_offset=4242"), "{}", warned[0]);
        assert!(warned[0].contains("query_offset=-1"), "{}", warned[0]);
        assert!(warned[0].contains("hi_offset=1250000"), "{}", warned[0]);
        assert!(warned[1].contains("state=offset-query"), "{}", warned[1]);
        assert!(warned[1].contains("windows=8"), "{}", warned[1]);

        let resumed = lines_with(&lines, RESUMED);
        assert_eq!(resumed.len(), 1, "{}", lines.join("\n"));
        assert!(resumed[0].contains("windows=9"), "{}", resumed[0]);
    }

    #[test]
    fn a_single_non_active_window_is_not_reported() {
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
                let held = owned(&[0]);
                // One window resolving an offset is ordinary right after an
                // assignment, and the recovery closes a run nobody was told
                // about.
                m.update(&stats_with_states(&[(0, "offset-query")]), "orders", &held);
                m.update(&stats_with_states(&[(0, "active")]), "orders", &held);
            });
        });
        assert!(lines.is_empty(), "{}", lines.join("\n"));
    }

    #[test]
    fn a_partition_another_member_holds_is_not_reported() {
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
                for _ in 0..5 {
                    m.update(
                        &stats_with_states(&[(0, "active"), (1, "stopped")]),
                        "orders",
                        &owned(&[0]),
                    );
                }
            });
        });
        assert!(lines.is_empty(), "{}", lines.join("\n"));
    }

    #[test]
    fn partition_detail_off_still_reports_a_parked_partition() {
        // The gauge is the alertable half and the log line is the diagnostic
        // half. `per_partition_detail` defaults to off, so a deployment that
        // never set it still has to be told.
        let mut rendered = String::new();
        let lines = capture_logs(|| {
            rendered = render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
                let held = owned(&[0]);
                for _ in 0..2 {
                    m.update(&stats_with_states(&[(0, "stopped")]), "orders", &held);
                }
            });
        });
        assert!(
            !rendered.contains("partition="),
            "detail off must not mint partition series:\n{rendered}"
        );
        let warned = lines_with(&lines, NOT_FETCHING);
        assert_eq!(warned.len(), 1, "{}", lines.join("\n"));
        assert!(warned[0].contains("partition=0"), "{}", warned[0]);
    }

    #[test]
    fn a_revoked_partition_closes_its_run_silently() {
        let lines = capture_logs(|| {
            render_metrics(|| {
                let mut m = KafkaConsumerStatsMetrics::new(meter(), true);
                for _ in 0..2 {
                    m.update(
                        &stats_with_states(&[(0, "stopped")]),
                        "orders",
                        &owned(&[0]),
                    );
                }
                // The rebalance that took the partition is logged where it
                // happens; a resume line here would claim it started fetching.
                m.retain_partitions(&[]);
                m.update(&stats_with_states(&[(0, "active")]), "orders", &[]);
            });
        });
        assert_eq!(lines_with(&lines, NOT_FETCHING).len(), 1);
        assert!(
            lines_with(&lines, RESUMED).is_empty(),
            "{}",
            lines.join("\n")
        );
    }

    /// Pins that `/metrics` describes each family of the source.
    #[test]
    fn every_family_of_the_source_has_a_description() {
        let rendered = render_metrics(|| {
            let mut stats = stats_with_states(&[(0, "active")]);
            let topic = stats.topics.get_mut("orders").unwrap();
            topic.partitions.get_mut(&0).unwrap().consumer_lag_stored = 3;
            let broker = sampled_broker();
            stats.brokers.insert(broker.name.clone(), broker);
            KafkaConsumerStatsMetrics::new(meter(), true).update(&stats, "orders", &owned(&[0]));
        });
        for keyword in ["# HELP", "# TYPE"] {
            let families = rendered.matches(keyword).count();
            assert_eq!(families, 25, "{keyword}:\n{rendered}");
        }
    }

    /// A consumer snapshot taken at `ts` whose message, message byte and
    /// rebalance totals all read `total`.
    fn client_totals(ts: i64, total: i64) -> Statistics {
        Statistics {
            ts,
            rxmsgs: total,
            rxmsg_bytes: total,
            cgrp: Some(ConsumerGroup {
                rebalance_cnt: total,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// Each client total the source renders, by local name.
    fn rendered_client_totals(rendered: &str) -> Vec<(&'static str, Option<f64>)> {
        [
            "rx_messages_total",
            "rx_message_bytes_total",
            "group_rebalances_total",
        ]
        .into_iter()
        .map(|name| {
            let full = format!("spate_kafka_source_{name}");
            (
                name,
                metric_value(rendered, &full, &[("pipeline", "orders")]),
            )
        })
        .collect()
    }

    #[test]
    fn a_rebuilt_consumer_advances_its_message_total() {
        let rendered = render_metrics(|| {
            let mut first = KafkaConsumerStatsMetrics::new(meter(), false);
            first.update(&client_totals(1, 100), "orders", &[]);
            drop(first);
            // A rebuilt pipeline's client starts its totals from zero.
            let mut rebuilt = KafkaConsumerStatsMetrics::new(meter(), false);
            rebuilt.update(&client_totals(2, 10), "orders", &[]);
            rebuilt.update(&client_totals(3, 30), "orders", &[]);
        });
        for (name, value) in rendered_client_totals(&rendered) {
            assert_eq!(value, Some(130.0), "{name}:\n{rendered}");
        }
    }

    #[test]
    fn a_falling_client_total_adds_nothing() {
        // A client's total falls when partitions leave its sum. That snapshot
        // adds nothing, and the next one counts from the lower total.
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            for (ts, total) in [(1, 100), (2, 40), (3, 60)] {
                m.update(&client_totals(ts, total), "orders", &[]);
            }
        });
        for (name, value) in rendered_client_totals(&rendered) {
            assert_eq!(value, Some(120.0), "{name}:\n{rendered}");
        }
    }

    #[test]
    fn a_stale_snapshot_adds_nothing_to_client_totals() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            for (ts, total) in [(2, 100), (1, 50), (3, 120)] {
                m.update(&client_totals(ts, total), "orders", &[]);
            }
        });
        for (name, value) in rendered_client_totals(&rendered) {
            assert_eq!(value, Some(120.0), "{name}:\n{rendered}");
        }
    }

    #[test]
    fn a_snapshot_without_a_group_keeps_the_rebalance_total() {
        let rendered = render_metrics(|| {
            let mut m = KafkaConsumerStatsMetrics::new(meter(), false);
            m.update(&client_totals(1, 4), "orders", &[]);
            let no_group = Statistics {
                cgrp: None,
                ..client_totals(2, 4)
            };
            m.update(&no_group, "orders", &[]);
            m.update(&client_totals(3, 6), "orders", &[]);
        });
        assert_eq!(
            metric_value(
                &rendered,
                "spate_kafka_source_group_rebalances_total",
                &[("pipeline", "orders")]
            ),
            Some(6.0),
            "{rendered}"
        );
    }
}
