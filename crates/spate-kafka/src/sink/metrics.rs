//! librdkafka producer statistics → `spate_kafka_sink_*` and
//! `spate_kafka_feed_*` metric families.
//!
//! [`KafkaProducerStatsMetrics`] translates the periodic
//! [`Statistics`] snapshot into the connector-owned families [the metrics
//! reference] documents under Kafka sink. Unlike the source (whose snapshots
//! are drained on the controller thread), the sink has no control-plane tick:
//! the producer's `ClientContext::stats` callback publishes directly from
//! the producer's poll thread, once per statistics interval and never on
//! the record path, through the shared slot the writer's `attach_metrics`
//! fills (see the sink context module). A feed's producer publishes the same
//! way, through the slot its `attach_metrics` fills.
//!
//! # Counter identity
//!
//! As on the source side, librdkafka reports cumulative totals, and every
//! counter adds what a total grew by since the previous snapshot (see the
//! source metrics module).
//!
//! When librdkafka reports the topic missing, it drops the topic's partitions
//! from the message totals. The snapshot in which a total falls adds nothing,
//! so the messages produced in that interval can go uncounted.
//!
//! # Windows
//!
//! The latency gauges expose librdkafka's rolling-window estimates over
//! the last statistics interval: `int_latency` (time in the producer
//! queue), `outbuf_latency` (time in the transmit queue), and broker
//! round-trip time, all reported in microseconds and converted to seconds.
//! They are per-broker sampled quantiles and **cannot be aggregated**
//! across brokers or processes (`max()` is the only defensible
//! cross-series operator). Windows that sampled nothing publish no series
//! (a `0` would read as "no latency" rather than "no data").
//!
//! [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics

use crate::client::COMPONENT_TYPE;
use crate::metrics::{
    BROKER_REQ_TIMEOUTS_TOTAL, BROKER_RTT_AVG_SECONDS, BROKER_RTT_P99_SECONDS,
    BROKER_TX_ERRORS_TOTAL, BROKER_TX_RETRIES_TOTAL, BROKER_UP, BrokerName, RX_BYTES_TOTAL,
    RX_RESPONSES_TOTAL, StatsClient, StatsGrowth, StatsTranslator, TX_BYTES_TOTAL,
    TX_REQUESTS_TOTAL, WindowGauges, us_to_secs,
};
use rdkafka::statistics::{Broker, Statistics};
use spate_core::hash::{FastMap, FastSet};
use spate_core::metric;
use spate_core::metrics::{Counter, Gauge, Meter};

metric! {
    in COMPONENT_TYPE.sink, COMPONENT_TYPE.feed;

    /// Messages that the producer holds, until the brokers confirm them or the
    /// write fails.
    PRODUCE_QUEUE_MESSAGES: GaugeFamily<Option<StatsClient>> = "produce_queue_messages";

    /// Bytes of the values of the messages that the producer holds, without keys
    /// and headers.
    PRODUCE_QUEUE_BYTES: GaugeFamily<Option<StatsClient>> = "produce_queue_bytes";

    /// Messages that the producer put in a request to a broker. It does not
    /// show that the broker confirmed them.
    TX_MESSAGES_TOTAL: CounterFamily<Option<StatsClient>> = "tx_messages_total";

    /// Bytes of the keys and values of the messages that the producer put in a
    /// request to a broker.
    TX_MESSAGE_BYTES_TOTAL: CounterFamily<Option<StatsClient>> = "tx_message_bytes_total";

    /// Mean time that a message waits in the producer's queue.
    BROKER_INT_LATENCY_AVG_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_int_latency_avg_seconds";

    /// 99th percentile of the time that a message waits in the producer's
    /// queue.
    BROKER_INT_LATENCY_P99_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_int_latency_p99_seconds";

    /// Mean time that a request waits before the producer sends it.
    BROKER_OUTBUF_LATENCY_AVG_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_outbuf_latency_avg_seconds";

    /// 99th percentile of the time that a request waits before the producer
    /// sends it.
    BROKER_OUTBUF_LATENCY_P99_SECONDS: GaugeFamily<(Option<StatsClient>, BrokerName)> =
        "broker_outbuf_latency_p99_seconds";
}

/// Handles for the producer statistics families. Named for the producer
/// client because a sink and a feed both use it. Owned behind a mutex by
/// the sink's producer context or the feed's `Core`; the poll thread updates
/// them, and on a feed the consumer thread too during its close flush.
#[derive(Debug)]
pub(crate) struct KafkaProducerStatsMetrics {
    meter: Meter,
    /// The `client` label of every series.
    client: Option<StatsClient>,
    tx_requests: Counter,
    tx_bytes: Counter,
    rx_responses: Counter,
    rx_bytes: Counter,
    tx_messages: Counter,
    tx_message_bytes: Counter,
    produce_queue_messages: Gauge,
    produce_queue_bytes: Gauge,
    broker_tx_retries: Counter,
    broker_req_timeouts: Counter,
    brokers: FastMap<String, BrokerHandles>,
    growth: StatsGrowth,
}

/// Per-broker series, labeled `broker="<host:port/id>"`, bounded by
/// cluster topology. Window gauges register lazily on the first non-empty
/// window (see the module docs).
#[derive(Debug)]
struct BrokerHandles {
    up: Gauge,
    tx_errors: Counter,
    rtt: Option<WindowGauges>,
    int_latency: Option<WindowGauges>,
    outbuf_latency: Option<WindowGauges>,
}

impl BrokerHandles {
    fn new(meter: &Meter, labels: (Option<StatsClient>, BrokerName)) -> Self {
        BrokerHandles {
            up: meter.gauge(&BROKER_UP, labels.clone()),
            tx_errors: meter.counter(&BROKER_TX_ERRORS_TOTAL, labels),
            rtt: None,
            int_latency: None,
            outbuf_latency: None,
        }
    }

    /// Read the broker as down, with its window gauges at zero.
    fn zero(&self) {
        self.up.set(0.0);
        for window in [&self.rtt, &self.int_latency, &self.outbuf_latency]
            .into_iter()
            .flatten()
        {
            window.zero();
        }
    }
}

impl StatsTranslator for KafkaProducerStatsMetrics {
    fn growth_mut(&mut self) -> &mut StatsGrowth {
        &mut self.growth
    }
}

impl KafkaProducerStatsMetrics {
    /// Resolve all fixed handles. Called once from `attach_metrics`.
    pub(crate) fn new(meter: Meter) -> Self {
        Self::with_client(meter, None)
    }

    /// Resolve all fixed handles for a feed's producer: every series carries
    /// `client="producer"`. Called from the feed's `attach_metrics`.
    pub(crate) fn for_feed(meter: Meter) -> Self {
        Self::with_client(meter, Some(StatsClient::new("producer")))
    }

    fn with_client(meter: Meter, client: Option<StatsClient>) -> Self {
        let counter = |family| meter.counter(family, client.clone());
        let gauge = |family| meter.gauge(family, client.clone());
        KafkaProducerStatsMetrics {
            tx_requests: counter(&TX_REQUESTS_TOTAL),
            tx_bytes: counter(&TX_BYTES_TOTAL),
            rx_responses: counter(&RX_RESPONSES_TOTAL),
            rx_bytes: counter(&RX_BYTES_TOTAL),
            tx_messages: counter(&TX_MESSAGES_TOTAL),
            tx_message_bytes: counter(&TX_MESSAGE_BYTES_TOTAL),
            produce_queue_messages: gauge(&PRODUCE_QUEUE_MESSAGES),
            produce_queue_bytes: gauge(&PRODUCE_QUEUE_BYTES),
            broker_tx_retries: counter(&BROKER_TX_RETRIES_TOTAL),
            broker_req_timeouts: counter(&BROKER_REQ_TIMEOUTS_TOTAL),
            brokers: FastMap::default(),
            growth: StatsGrowth::default(),
            meter,
            client,
        }
    }

    /// Translate one statistics snapshot. Poll thread, or a feed's consumer
    /// thread during its close flush; not on the record path.
    pub(crate) fn update(&mut self, stats: &Statistics) {
        let growth = self.growth.advance(stats);
        self.tx_messages.increment(growth.client.tx_messages);
        self.tx_message_bytes
            .increment(growth.client.tx_message_bytes);
        self.produce_queue_messages.set(stats.msg_cnt as f64);
        self.produce_queue_bytes.set(stats.msg_size as f64);

        let mut seen: FastSet<&str> = FastSet::default();
        let meter = &self.meter;
        let labels = |broker: &Broker| (self.client.clone(), BrokerName::new(broker.name.clone()));
        // Same contract as the source: `logical` entries (coordinators) are
        // excluded from every sum and per-broker series, but a broker is up
        // if any connection to it, regular or logical, is up. The join
        // key is the resolved `nodename` (a logical entry's `nodeid` reads
        // -1 even once bound).
        let logical_up: FastSet<&str> = stats
            .brokers
            .values()
            .filter(|b| b.source == "logical" && !b.nodename.is_empty() && b.state == "UP")
            .map(|b| b.nodename.as_str())
            .collect();
        for (broker, grown) in growth.brokers {
            // librdkafka's own request and byte totals sum every entry.
            self.tx_requests.increment(grown.tx);
            self.tx_bytes.increment(grown.tx_bytes);
            self.rx_responses.increment(grown.rx);
            self.rx_bytes.increment(grown.rx_bytes);
            // Same filters as the source: `internal` is the `:0/internal`
            // pseudo-broker; `logical` entries fold into `broker_up` above
            // and count nowhere else.
            if broker.source == "internal" || broker.source == "logical" {
                continue;
            }
            self.broker_tx_retries.increment(grown.tx_retries);
            self.broker_req_timeouts.increment(grown.req_timeouts);

            // Per-broker series only once the entry resolves to a real
            // broker id (no short-lived `/-1` bootstrap series).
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
            for (window, slot, avg, p99) in [
                (
                    &broker.rtt,
                    &mut handles.rtt,
                    &BROKER_RTT_AVG_SECONDS,
                    &BROKER_RTT_P99_SECONDS,
                ),
                (
                    &broker.int_latency,
                    &mut handles.int_latency,
                    &BROKER_INT_LATENCY_AVG_SECONDS,
                    &BROKER_INT_LATENCY_P99_SECONDS,
                ),
                (
                    &broker.outbuf_latency,
                    &mut handles.outbuf_latency,
                    &BROKER_OUTBUF_LATENCY_AVG_SECONDS,
                    &BROKER_OUTBUF_LATENCY_P99_SECONDS,
                ),
            ] {
                if let Some(w) = window.as_ref().filter(|w| w.cnt > 0) {
                    slot.get_or_insert_with(|| WindowGauges::new(meter, labels(broker), avg, p99))
                        .set(us_to_secs(w.avg), us_to_secs(w.p99));
                }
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
    use spate_core::metrics::MetricRole;
    use spate_test::{metric_value, render_metrics};
    use std::collections::HashMap;

    /// The `Meter` the runtime hands a Kafka sink: names render as
    /// `spate_kafka_sink_<local>`.
    fn meter() -> Meter {
        runtime_meter(MetricRole::Sink, "orders", "orders_out")
    }

    const STD: &str = r#"pipeline="orders",component="orders_out",component_type="kafka""#;

    #[test]
    fn producer_totals_and_queue_gauges_render() {
        let rendered = render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
            let mut b = broker_stats("k1:9092/1", "learned", 1);
            b.tx = 42;
            b.txbytes = 8_192;
            b.rx = 41;
            b.rxbytes = 1_024;
            let stats = Statistics {
                brokers: HashMap::from([(b.name.clone(), b)]),
                txmsgs: 900,
                txmsg_bytes: 131_072,
                msg_cnt: 17,
                msg_size: 4_096,
                ..Default::default()
            };
            m.update(&stats);
        });
        for needle in [
            &format!("spate_kafka_sink_tx_requests_total{{{STD}}} 42") as &str,
            &format!("spate_kafka_sink_tx_bytes_total{{{STD}}} 8192"),
            &format!("spate_kafka_sink_rx_responses_total{{{STD}}} 41"),
            &format!("spate_kafka_sink_rx_bytes_total{{{STD}}} 1024"),
            &format!("spate_kafka_sink_tx_messages_total{{{STD}}} 900"),
            &format!("spate_kafka_sink_tx_message_bytes_total{{{STD}}} 131072"),
            &format!("spate_kafka_sink_produce_queue_messages{{{STD}}} 17"),
            &format!("spate_kafka_sink_produce_queue_bytes{{{STD}}} 4096"),
        ] {
            assert!(rendered.contains(needle), "missing `{needle}`:\n{rendered}");
        }
    }

    /// The summed counters and a broker's error counter keep counting when a
    /// broker leaves the snapshot and returns with its totals back at zero.
    /// Regression for #1845.
    #[test]
    fn counters_keep_counting_across_a_broker_leaving_and_returning() {
        let counting = |name: &str, nodeid: i32, n: u64| {
            let mut b = broker_stats(name, "learned", nodeid);
            b.tx = n;
            b.txbytes = n;
            b.rx = n;
            b.rxbytes = n;
            b.txerrs = n;
            b.txretries = n;
            b.req_timeouts = n;
            b
        };
        let rendered = render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
            for brokers in [
                vec![counting("k1:9092/1", 1, 1), counting("k2:9092/2", 2, 5)],
                vec![counting("k1:9092/1", 1, 5)],
                vec![counting("k1:9092/1", 1, 5), counting("k2:9092/2", 2, 2)],
            ] {
                let stats = Statistics {
                    brokers: brokers.into_iter().map(|b| (b.name.clone(), b)).collect(),
                    ..Default::default()
                };
                m.update(&stats);
            }
        });
        for needle in [
            format!("spate_kafka_sink_tx_requests_total{{{STD}}} 12\n"),
            format!("spate_kafka_sink_tx_bytes_total{{{STD}}} 12\n"),
            format!("spate_kafka_sink_rx_responses_total{{{STD}}} 12\n"),
            format!("spate_kafka_sink_rx_bytes_total{{{STD}}} 12\n"),
            format!("spate_kafka_sink_broker_tx_retries_total{{{STD}}} 12\n"),
            format!("spate_kafka_sink_broker_req_timeouts_total{{{STD}}} 12\n"),
            format!("spate_kafka_sink_broker_tx_errors_total{{{STD},broker=\"k2:9092/2\"}} 7\n"),
        ] {
            assert!(
                rendered.contains(&needle),
                "missing `{needle}`:\n{rendered}"
            );
        }
    }

    #[test]
    fn broker_latency_windows_convert_and_gate_on_cnt() {
        let rendered = render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
            let mut b = broker_stats("k1:9092/1", "learned", 1);
            b.rtt = Some(window(1_500, 3_000, 10)); // microseconds
            b.int_latency = Some(window(2_000, 9_000, 25)); // microseconds
            b.outbuf_latency = Some(window(0, 0, 0)); // sampled nothing
            let stats = Statistics {
                brokers: HashMap::from([(b.name.clone(), b)]),
                ..Default::default()
            };
            m.update(&stats);
        });
        let label = format!(r#"{STD},broker="k1:9092/1""#);
        for needle in [
            &format!("spate_kafka_sink_broker_rtt_avg_seconds{{{label}}} 0.0015") as &str,
            &format!("spate_kafka_sink_broker_rtt_p99_seconds{{{label}}} 0.003"),
            &format!("spate_kafka_sink_broker_int_latency_avg_seconds{{{label}}} 0.002"),
            &format!("spate_kafka_sink_broker_int_latency_p99_seconds{{{label}}} 0.009"),
            &format!("spate_kafka_sink_broker_up{{{label}}} 1"),
        ] {
            assert!(rendered.contains(needle), "missing `{needle}`:\n{rendered}");
        }
        assert!(
            !rendered.contains("outbuf_latency"),
            "empty window published:\n{rendered}"
        );
    }

    #[test]
    fn internal_logical_and_bootstrap_brokers_are_filtered() {
        let rendered = render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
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
            m.update(&stats);
        });
        assert!(
            rendered.contains(&format!(
                "spate_kafka_sink_broker_tx_retries_total{{{STD}}} 12"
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

    /// Mirror of the source-side regression for #195: a broker whose only
    /// live connection is a logical (coordinator) link reads as up, one with
    /// every link down stays down, and logical entries mint no series and
    /// join no sums.
    #[test]
    fn a_coordinator_only_broker_counts_as_up() {
        let rendered = render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
            let mut coordinator_only = broker_stats("k1:9092/1", "learned", 1);
            coordinator_only.nodename = "k1:9092".to_owned();
            coordinator_only.state = "DOWN".to_owned();
            coordinator_only.txretries = 5;
            let mut coord_link = broker_stats("TxnCoordinator", "logical", -1);
            coord_link.nodename = "k1:9092".to_owned();
            coord_link.txretries = 50;
            let mut dark = broker_stats("k2:9092/2", "learned", 2);
            dark.nodename = "k2:9092".to_owned();
            dark.state = "DOWN".to_owned();
            let mut dark_link = broker_stats("GroupCoordinator", "logical", -1);
            dark_link.nodename = "k2:9092".to_owned();
            dark_link.state = "DOWN".to_owned();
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
            m.update(&stats);
        });
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_sink_broker_up{{{STD},broker="k1:9092/1"}} 1"#
            )),
            "coordinator-only broker must read as up:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_sink_broker_up{{{STD},broker="k2:9092/2"}} 0"#
            )),
            "a broker with every link down stays down:\n{rendered}"
        );
        assert!(
            !rendered.contains("Coordinator"),
            "logical entries must mint no series of their own:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                "spate_kafka_sink_broker_tx_retries_total{{{STD}}} 5"
            )),
            "logical entries stay out of the transport sums:\n{rendered}"
        );
    }

    #[test]
    fn departed_brokers_stop_updating_after_retain() {
        let mut m_holder: Option<KafkaProducerStatsMetrics> = None;
        render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
            let two = Statistics {
                brokers: HashMap::from([
                    (
                        "k1:9092/1".to_owned(),
                        broker_stats("k1:9092/1", "learned", 1),
                    ),
                    (
                        "k2:9092/2".to_owned(),
                        broker_stats("k2:9092/2", "learned", 2),
                    ),
                ]),
                ..Default::default()
            };
            m.update(&two);
            let one = Statistics {
                brokers: HashMap::from([(
                    "k1:9092/1".to_owned(),
                    broker_stats("k1:9092/1", "learned", 1),
                )]),
                ..Default::default()
            };
            m.update(&one);
            m_holder = Some(m);
        });
        let m = m_holder.unwrap();
        assert!(m.brokers.contains_key("k1:9092/1"));
        assert!(
            !m.brokers.contains_key("k2:9092/2"),
            "retain must drop the departed broker"
        );
    }

    /// A broker that leaves the snapshot reads down, with its window gauges
    /// at zero, since the exporter renders a series for the life of the
    /// process. Regression for #1523.
    #[test]
    fn a_departed_broker_reads_down() {
        let rendered = render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
            let stay = broker_stats("k1:9092/1", "learned", 1);
            let mut gone = broker_stats("k2:9092/2", "learned", 2);
            gone.rtt = Some(window(1_500, 3_000, 10));
            gone.int_latency = Some(window(1_500, 3_000, 10));
            gone.outbuf_latency = Some(window(1_500, 3_000, 10));
            let both = Statistics {
                brokers: HashMap::from([
                    (stay.name.clone(), stay.clone()),
                    (gone.name.clone(), gone),
                ]),
                ..Default::default()
            };
            m.update(&both);
            let one = Statistics {
                brokers: HashMap::from([(stay.name.clone(), stay)]),
                ..Default::default()
            };
            m.update(&one);
        });
        let label = format!(r#"{STD},broker="k2:9092/2""#);
        let mut needles = vec![
            format!("spate_kafka_sink_broker_up{{{STD},broker=\"k1:9092/1\"}} 1"),
            format!("spate_kafka_sink_broker_up{{{label}}} 0"),
        ];
        for window in ["rtt", "int_latency", "outbuf_latency"] {
            for stat in ["avg", "p99"] {
                needles.push(format!(
                    "spate_kafka_sink_broker_{window}_{stat}_seconds{{{label}}} 0\n"
                ));
            }
        }
        for needle in needles {
            assert!(
                rendered.contains(&needle),
                "missing `{needle}`:\n{rendered}"
            );
        }
    }

    /// Pins that `/metrics` describes each family of the sink.
    #[test]
    fn every_family_of_the_sink_has_a_description() {
        let rendered = render_metrics(|| {
            let broker = sampled_broker();
            KafkaProducerStatsMetrics::new(meter()).update(&Statistics {
                brokers: HashMap::from([(broker.name.clone(), broker)]),
                ..Default::default()
            });
        });
        for keyword in ["# HELP", "# TYPE"] {
            let families = rendered.matches(keyword).count();
            assert_eq!(families, 18, "{keyword}:\n{rendered}");
        }
    }

    /// A producer snapshot taken at `ts` whose message and message byte
    /// totals both read `total`.
    fn client_totals(ts: i64, total: i64) -> Statistics {
        Statistics {
            ts,
            txmsgs: total,
            txmsg_bytes: total,
            ..Default::default()
        }
    }

    /// Each client total the sink renders, by local name.
    fn rendered_client_totals(rendered: &str) -> Vec<(&'static str, Option<f64>)> {
        ["tx_messages_total", "tx_message_bytes_total"]
            .into_iter()
            .map(|name| {
                let full = format!("spate_kafka_sink_{name}");
                (
                    name,
                    metric_value(rendered, &full, &[("pipeline", "orders")]),
                )
            })
            .collect()
    }

    #[test]
    fn a_rebuilt_producer_advances_its_message_total() {
        let rendered = render_metrics(|| {
            let mut first = KafkaProducerStatsMetrics::new(meter());
            first.update(&client_totals(1, 100));
            drop(first);
            // A rebuilt pipeline's client starts its totals from zero.
            let mut rebuilt = KafkaProducerStatsMetrics::new(meter());
            rebuilt.update(&client_totals(2, 10));
            rebuilt.update(&client_totals(3, 30));
        });
        for (name, value) in rendered_client_totals(&rendered) {
            assert_eq!(value, Some(130.0), "{name}:\n{rendered}");
        }
    }

    #[test]
    fn a_falling_client_total_adds_nothing() {
        // A producer's totals fall when its topic is reported missing and
        // its partitions leave the sum. That snapshot adds nothing, and the
        // next one counts from the lower total.
        let rendered = render_metrics(|| {
            let mut m = KafkaProducerStatsMetrics::new(meter());
            for (ts, total) in [(1, 100), (2, 40), (3, 60)] {
                m.update(&client_totals(ts, total));
            }
        });
        for (name, value) in rendered_client_totals(&rendered) {
            assert_eq!(value, Some(120.0), "{name}:\n{rendered}");
        }
    }
}
