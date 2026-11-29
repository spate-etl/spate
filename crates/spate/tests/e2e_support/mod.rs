//! Shared harness for the Docker-backed end-to-end suite.
//!
//! Each scenario lives in its **own test binary** (`tests/e2e_*.rs`): the
//! metrics recorder is process-global, so any scenario asserting on
//! `/metrics` needs a fresh process. A shared binary would leave every
//! pipeline after the first with a no-op exporter. Containers are started
//! per binary and shared across that binary's tests.
//!
//! [`Harness::spawn_pipeline`] starts a [`Sampler`] with each pipeline, so a
//! scenario using it checks INV-1 and the pending-batch limit for its whole run.
//!
//! Run the whole suite (Docker required):
//!
//! ```sh
//! cargo test -p spate -- --ignored --test-threads=1
//! ```

#![expect(deprecated, reason = "fixtures call the datum free functions directly")]
// Each binary uses the slice of the harness it needs; `pub` here is
// module-internal API for the scenario binaries.
#![allow(dead_code, unreachable_pub)]
// What a run sampled and how it drained go to the test log by design.
#![allow(clippy::print_stdout)]

use apache_avro::Schema;
use apache_avro::to_avro_datum;
pub use rdkafka::Offset;
use rdkafka::admin::{NewTopic, TopicReplication};
use rdkafka::consumer::BaseConsumer;
use rdkafka::producer::{BaseRecord, Producer};
use serde::{Deserialize, Serialize};
use spate::avro::AvroDeserializerBuilder;
use spate::clickhouse::ClickHouseSinkBuilder;
use spate::config::PipelineConfig;
use spate::error::ErrorPolicy;
use spate::kafka::KafkaSource;
use spate::ops::{ChunkConfig, chain_owned};
use spate::pipeline::{ExitReport, Pipeline, RuntimeOptions, ShutdownHandle, SinkOptions};
use spate::sink::{KeyHashRouter, QueueSection};
use spate_test::{HANG, LogCapture, PipelineRun, metric_series, metric_value};
use spate_test_support::{
    CLUSTER_NODES, KafkaBroker, KafkaCluster, PartitionState, RegistryStub, SingleBroker,
    admin_addr, committed_offsets, consumer, container_image, create_topics, docker_name,
    high_watermark, high_watermark_once, http, producer, ready, send, topic_partitions_once,
    transactional_producer,
};
use std::net::SocketAddr;
use std::ops::Range;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, GenericImage, ImageExt};
use tracing::Level;

/// The record that travels end to end: Avro in (field names), RowBinary out
/// (field order is `#[derive(ClickHouseRow)]`'s generated column list).
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, spate::clickhouse::ClickHouseRow)]
pub struct Event {
    pub id: i64,
    pub name: String,
}

pub const SCHEMA_ID: u32 = 42;
pub const SCHEMA_JSON: &str = r#"{"type":"record","name":"Event","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;
pub const CH_PASSWORD: &str = "e2e";

/// Globally-unique record id: partition-billions + sequence, room for the long
/// run's volume on one partition. With a fresh topic and a single ordered producer
/// per partition, `seq` equals the Kafka offset, which the sampler relies on.
pub fn event_id(partition: i32, seq: i64) -> i64 {
    i64::from(partition) * 1_000_000_000 + seq
}

/// The Kafka containers a harness runs.
enum Brokers {
    One(Box<SingleBroker>),
    Cluster(KafkaCluster),
}

pub struct Harness {
    /// Runtime for ClickHouse queries.
    pub rt: tokio::runtime::Runtime,
    kafka: Brokers,
    replication: i32,
    ch: Container<GenericImage>,
    pub brokers: String,
    pub ch_url: String,
    pub registry_url: String,
    schema: Schema,
    /// Serves `SCHEMA_JSON` under `SCHEMA_ID` and each schema a scenario
    /// registers. Anything else, such as a pre-warm's subject lookup, gets a
    /// 404, which a pre-warm logs and moves past.
    registry: RegistryStub,
}

impl Harness {
    /// Start Kafka + ClickHouse + the stub schema registry. Slow on first
    /// use (image pulls); panics with context on any failure.
    pub fn start() -> Self {
        let kafka = SingleBroker::start(KafkaBroker::selected().transactional())
            .unwrap_or_else(|e| panic!("{e}"));
        let brokers = kafka.bootstrap().to_owned();
        Self::around(Brokers::One(Box::new(kafka)), brokers, 1)
    }

    /// [`Self::start`] with a three-node cluster of the selected broker. Waits
    /// until a client sees all three nodes, since none of them is ready alone,
    /// and Redpanda's leader balancer is off.
    ///
    /// # Panics
    ///
    /// When a node exits first, naming it; when the wait hangs,
    /// with the node ids metadata last listed; when the balancer cannot be
    /// turned off, with rpk's output. On a panic while the cluster runs, the
    /// cluster also writes each node's state, health and log tail to stderr.
    pub fn start_cluster() -> Self {
        let cluster =
            KafkaCluster::start(&docker_name("e2e-kafka")).unwrap_or_else(|e| panic!("{e}"));
        let brokers = cluster.bootstrap().to_owned();
        cluster
            .await_brokers(Duration::from_secs(120))
            .unwrap_or_else(|e| panic!("{e}"));
        Self::around(Brokers::Cluster(cluster), brokers, CLUSTER_NODES)
    }

    /// Start ClickHouse and the stub registry around running brokers.
    fn around(kafka: Brokers, brokers: String, replication: i32) -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("harness runtime");

        // The same pinned server the ClickHouse suite runs, fetched by digest
        // and re-tagged so this starts the pinned bytes.
        let (ch_image, ch_tag) = container_image(&["--pull", "clickhouse"]);
        let ch = GenericImage::new(&ch_image, &ch_tag)
            .with_env_var("CLICKHOUSE_PASSWORD", CH_PASSWORD)
            .start()
            .unwrap_or_else(|e| panic!("start ClickHouse container {ch_image}:{ch_tag}: {e}"));
        // GenericImage has no ready condition. `/ping` answers before the
        // entrypoint has necessarily applied `CLICKHOUSE_PASSWORD`, so wait for
        // a query as the user the pipeline connects as. Each probe looks up
        // the port, so a server that exits before Docker maps it fails as an
        // exit.
        let query = format!("/?user=default&password={CH_PASSWORD}&query=SELECT%201");
        ready(
            "ClickHouse",
            spate_test::HANG,
            || {
                let port = ch
                    .get_host_port_ipv4(8123)
                    .map_err(|e| format!("HTTP port: {e}"))?;
                match http(SocketAddr::from(([127, 0, 0, 1], port)), "GET", &query) {
                    Ok((200, _)) => Ok(()),
                    Ok((status, body)) => Err(format!("status {status}: {body}")),
                    Err(e) => Err(e.to_string()),
                }
            },
            &ch,
        )
        .unwrap_or_else(|e| panic!("{e}"));
        let ch_port = ch.get_host_port_ipv4(8123).expect("clickhouse port");
        let ch_url = format!("http://127.0.0.1:{ch_port}");

        let registry = RegistryStub::start();
        registry.script(&schema_path(SCHEMA_ID), 200, schema_body(SCHEMA_JSON), 0);
        let registry_url = registry.endpoint();

        Harness {
            rt,
            kafka,
            replication,
            ch,
            brokers,
            ch_url,
            registry_url,
            schema: Schema::parse_str(SCHEMA_JSON).expect("schema"),
            registry,
        }
    }

    /// Publish one more schema in the stub registry, so a scenario whose
    /// record shape is not [`Event`] can frame payloads against its own id.
    pub fn register_schema(&self, id: u32, json: &str) {
        self.registry
            .script(&schema_path(id), 200, schema_body(json), 0);
    }

    // ── ClickHouse ─────────────────────────────────────────────────────

    pub fn ch_client(&self) -> clickhouse::Client {
        clickhouse::Client::default()
            .with_url(&self.ch_url)
            .with_user("default")
            .with_password(CH_PASSWORD)
    }

    /// Create the target table with a deduplication window (without it,
    /// retry idempotency silently does nothing on plain MergeTree).
    pub fn create_table(&self, table: &str) {
        let ddl = format!(
            "CREATE TABLE {table} (id Int64, name String) \
             ENGINE = MergeTree ORDER BY id \
             SETTINGS non_replicated_deduplication_window = 1000"
        );
        self.rt
            .block_on(self.ch_client().query(&ddl).execute())
            .expect("create table");
    }

    /// The rows in `table`, read again within [`HANG`].
    pub fn count(&self, table: &str) -> u64 {
        self.scalar(&count_sql(table))
    }

    /// [`Self::count`] as one bounded query, for a caller whose own wait reads
    /// again.
    pub fn count_once(&self, table: &str) -> Result<u64, String> {
        self.scalar_once(&count_sql(table))
    }

    /// Distinct record ids, the row-conservation measure (duplicates from
    /// at-least-once replay inflate `count`, never `uniq`), read again within
    /// [`HANG`].
    pub fn uniq(&self, table: &str) -> u64 {
        self.scalar(&uniq_sql(table))
    }

    /// [`Self::uniq`] as one bounded query, for a caller whose own wait reads
    /// again.
    pub fn uniq_once(&self, table: &str) -> Result<u64, String> {
        self.scalar_once(&uniq_sql(table))
    }

    /// How many partitions have a row in `table`, read from the partition each
    /// id carries (see [`event_id`]), read again within [`HANG`].
    pub fn partitions_written(&self, table: &str) -> u64 {
        self.scalar(&partitions_written_sql(table))
    }

    /// [`Self::partitions_written`] as one bounded query, for a caller whose own
    /// wait reads again.
    pub fn partitions_written_once(&self, table: &str) -> Result<u64, String> {
        self.scalar_once(&partitions_written_sql(table))
    }

    /// The one `u64` that `sql` selects, read again within [`HANG`].
    pub fn scalar(&self, sql: &str) -> u64 {
        self.again(sql, || self.scalar_once(sql))
    }

    /// [`Self::scalar`] as one query bounded by [`PROBE_TIMEOUT`].
    pub fn scalar_once(&self, sql: &str) -> Result<u64, String> {
        fetch_within(&self.rt, &self.ch_client(), sql)
    }

    /// The one string that `sql` selects, read again within [`HANG`].
    pub fn text(&self, sql: &str) -> String {
        self.again(sql, || fetch_within(&self.rt, &self.ch_client(), sql))
    }

    /// The first `Ok` that `read` returns within [`HANG`].
    fn again<T: std::fmt::Debug>(&self, sql: &str, read: impl FnMut() -> Result<T, String>) -> T {
        wait_for_value(HANG, sql, read, Result::is_ok).expect("the wait ends on a read")
    }

    /// Pause/unpause the ClickHouse container (simulated sink outage).
    pub fn pause_clickhouse(&self) {
        docker(&["pause", self.ch.id()]);
    }

    pub fn unpause_clickhouse(&self) {
        docker(&["unpause", self.ch.id()]);
    }

    // ── Kafka ──────────────────────────────────────────────────────────

    /// Pause/unpause the single broker: its sockets stay open and answer nothing,
    /// so it reads as a silent coordinator.
    pub fn pause_broker(&self) {
        docker(&["pause", self.single_broker().id()]);
    }

    pub fn unpause_broker(&self) {
        docker(&["unpause", self.single_broker().id()]);
    }

    fn single_broker(&self) -> &Container<KafkaBroker> {
        match &self.kafka {
            Brokers::One(kafka) => kafka.container(),
            Brokers::Cluster(_) => panic!("the scenario runs a cluster"),
        }
    }

    /// Stop cluster node `node` as a rolling restart does. Panics when the
    /// runtime had to kill it.
    pub fn stop_broker(&self, node: i32) {
        self.cluster().stop(node).unwrap_or_else(|e| panic!("{e}"));
    }

    pub fn start_broker(&self, node: i32) {
        self.cluster()
            .restart(node)
            .unwrap_or_else(|e| panic!("{e}"));
    }

    /// Panics naming the first cluster node that has exited, with its log.
    pub fn assert_brokers_running(&self) {
        if let Some(exited) = self.cluster().exited() {
            panic!("{exited}");
        }
    }

    /// Begin moving the leadership of `topic`'s `partition` to cluster node
    /// `node`. Panics when rpk begins no transfer.
    pub fn transfer_leader(&self, topic: &str, partition: i32, node: i32) {
        self.cluster()
            .transfer_leadership(topic, partition, node)
            .unwrap_or_else(|e| panic!("{e}"));
    }

    fn cluster(&self) -> &KafkaCluster {
        match &self.kafka {
            Brokers::Cluster(cluster) => cluster,
            Brokers::One(_) => panic!("the scenario runs one broker"),
        }
    }

    /// Each partition of `topic` as the cluster's metadata reports it, or
    /// `None` while no node answers for all of them.
    pub fn partition_states(&self, topic: &str) -> Option<Vec<PartitionState>> {
        self.cluster().partition_states(topic)
    }

    /// Produce `events` to `topic` in one transaction, and commit or abort it.
    pub fn produce_transaction(&self, topic: &str, events: &[(i32, Event)], commit: bool) {
        const TIMEOUT: Duration = Duration::from_secs(60);
        let first = events.first().expect("a transaction has records");
        let id = format!("{topic}-{}", first.1.id);
        let producer =
            transactional_producer(&self.brokers, &id, TIMEOUT).unwrap_or_else(|e| panic!("{e}"));
        producer.begin_transaction().expect("begin");
        let deadline = Instant::now() + HANG;
        for (partition, event) in events {
            let payload = self.confluent_frame(event);
            let key = event.id.to_string();
            let record = BaseRecord::to(topic)
                .partition(*partition)
                .payload(&payload)
                .key(key.as_bytes());
            send(&producer, record, deadline).unwrap_or_else(|e| panic!("{e}"));
        }
        if commit {
            producer.commit_transaction(TIMEOUT).expect("commit");
        } else {
            producer.flush(TIMEOUT).expect("flush");
            producer.abort_transaction(TIMEOUT).expect("abort");
        }
    }

    /// The offset after each partition's last record, read again within
    /// [`HANG`].
    pub fn end_offsets(&self, topic: &str, partitions: i32) -> Vec<i64> {
        read_ends(
            &probe_consumer(&self.brokers, "e2e-metadata"),
            topic,
            partitions,
        )
    }

    /// [`Self::end_offsets`] as one read per partition, for a caller whose own
    /// wait reads again.
    pub fn end_offsets_once(&self, topic: &str, partitions: i32) -> Result<Vec<i64>, String> {
        ends_once(
            &probe_consumer(&self.brokers, "e2e-metadata"),
            topic,
            partitions,
        )
    }

    /// The offsets a transaction takes on a partition ahead of its records,
    /// read from one committed record on a topic of its own: the end, less
    /// that record and its marker.
    pub fn offsets_ahead_of_a_transaction(&self) -> i64 {
        const TOPIC: &str = "e2e-transaction-layout";
        self.create_topic(TOPIC, 1);
        let event = Event {
            id: 0,
            name: "layout".to_owned(),
        };
        self.produce_transaction(TOPIC, &[(0, event)], true);
        // The commit returns before the broker writes the marker, and until
        // then the last stable offset `end_offsets` reads stays below the end.
        let uncommitted = consumer(&self.brokers, &[("isolation.level", "read_uncommitted")])
            .unwrap_or_else(|e| panic!("{e}"));
        let stable = probe_consumer(&self.brokers, "e2e-metadata");
        let (end, _) = wait_for_value(
            Duration::from_secs(60),
            "the transaction's marker",
            || {
                Ok::<_, String>((
                    ends_once(&uncommitted, TOPIC, 1)?[0],
                    ends_once(&stable, TOPIC, 1)?[0],
                ))
            },
            |read| read.as_ref().is_ok_and(|(end, stable)| stable == end),
        )
        .expect("the wait ends on a read");
        end - 2
    }

    /// Create `topic` with `partitions` partitions and wait until the broker
    /// lists it.
    pub fn create_topic(&self, topic: &str, partitions: i32) {
        let topic = NewTopic::new(topic, partitions, TopicReplication::Fixed(self.replication));
        create_topics(&self.brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
    }

    /// Produce Confluent-framed Avro events, keyed by record id (the key
    /// drives shard routing). `events` are (partition, Event) pairs.
    pub fn produce(&self, topic: &str, events: &[(i32, Event)]) {
        let producer = producer(&self.brokers).unwrap_or_else(|e| panic!("{e}"));
        let deadline = Instant::now() + HANG;
        for (partition, event) in events {
            let payload = self.confluent_frame(event);
            let key = event.id.to_string();
            let record = BaseRecord::to(topic)
                .partition(*partition)
                .payload(&payload)
                .key(key.as_bytes());
            send(&producer, record, deadline).unwrap_or_else(|e| panic!("{e}"));
        }
        producer
            .flush(Duration::from_secs(30))
            .expect("producer flush");
    }

    /// A payload that fails Avro decoding (valid Confluent header, torn
    /// datum), exercising the deserializer's Skip policy.
    pub fn produce_poison(&self, topic: &str, partition: i32, n: usize) {
        let producer = producer(&self.brokers).unwrap_or_else(|e| panic!("{e}"));
        // Torn varint string: length 5, no bytes.
        let frame = spate_test::confluent_frame(SCHEMA_ID, &[0x0B]);
        let deadline = Instant::now() + HANG;
        for _ in 0..n {
            let record = BaseRecord::to(topic)
                .partition(partition)
                .payload(&frame)
                .key(b"poison");
            send(&producer, record, deadline).expect("send poison");
        }
        producer.flush(Duration::from_secs(30)).expect("flush");
    }

    pub fn confluent_frame(&self, event: &Event) -> Vec<u8> {
        let mut rec = apache_avro::types::Record::new(&self.schema).expect("record");
        rec.put("id", event.id);
        rec.put("name", event.name.as_str());
        let datum = to_avro_datum(&self.schema, rec).expect("avro datum");
        spate_test::confluent_frame(SCHEMA_ID, &datum)
    }

    /// Committed offset per partition for a group. No commit reads as
    /// `Offset::Invalid`.
    pub fn committed(&self, topic: &str, group: &str, partitions: i32) -> Vec<Offset> {
        committed_offsets(
            &probe_consumer(&self.brokers, group),
            topic,
            partitions,
            HANG,
        )
        .unwrap_or_else(|e| panic!("{e}"))
    }

    // ── Pipeline assembly (mirrors the flagship example) ───────────────

    pub fn spawn_pipeline(&self, params: &PipelineParams) -> RunningPipeline {
        let config = PipelineConfig::from_str(&params.yaml(self)).expect("pipeline config parses");
        let partitions = partition_count(&probe_consumer(&self.brokers, &params.group), params);

        // The builder owns init: exporter before any handle (idempotent
        // across scenarios), the shared I/O runtime, queues, pool, probe.
        let pipeline = Pipeline::from_config(config).expect("pipeline builder");
        let source =
            KafkaSource::from_component_config(&pipeline.config().source).expect("kafka source");
        let deser_section = pipeline
            .config()
            .deserializer
            .as_ref()
            .expect("deserializer section");
        let deserializer =
            AvroDeserializerBuilder::from_component_config(deser_section, &pipeline.io_handle())
                .expect("avro")
                .build_serde::<Event>();
        let sink = pipeline.block_on(
            ClickHouseSinkBuilder::from_component_config(
                pipeline
                    .config()
                    .sink_config("default")
                    .expect("sink config"),
            )
            .expect("sink")
            .connect::<spate::deser::Owned<Event>>(),
        );
        let sink = sink.expect("schema fetch");
        let encoder = sink.encoder::<spate::deser::Owned<Event>>();

        let chunk = ChunkConfig {
            target_bytes: params.chunk_bytes,
            ..ChunkConfig::default()
        };
        // Whole chunks, so the queue holds exactly `queue_capacity` of them.
        let queue = QueueSection::new((params.queue_capacity * params.chunk_bytes) as u64);
        let runtime = pipeline
            .sink_with(
                sink,
                SinkOptions::default().with_chunk(chunk).with_queue(queue),
            )
            .expect("sink assembly")
            .chains(move |ctx| {
                // Bound before `with_metrics` moves `ctx.pipeline`.
                let chunk = ctx.chunk();
                chain_owned::<Event, _>(deserializer.clone())
                    .with_metrics(ctx.pipeline, "main")
                    .try_map(Ok::<Event, &str>, ErrorPolicy::Skip)
                    .sink(
                        encoder.clone(),
                        KeyHashRouter,
                        chunk,
                        ctx.queues,
                        ctx.budget,
                    )
                    .build()
            })
            .with_options(RuntimeOptions {
                handle_signals: false,
                ..RuntimeOptions::default()
            })
            .into_runtime(source)
            .expect("into_runtime");
        let shutdown = runtime.shutdown_handle();
        // The start logs the bound address on the thread that calls `run`.
        let logs = LogCapture::new();
        let run_logs = logs.clone();
        let run = PipelineRun::spawn(move || run_logs.during(Level::INFO, || runtime.run()));
        let admin = await_admin(&logs, &run);
        let sampler = Sampler::start(SampleTarget {
            pipeline: params.name,
            brokers: self.brokers.clone(),
            ch_client: self.ch_client(),
            admin,
            topic: params.topic.clone(),
            group: params.group.clone(),
            table: params.table.clone(),
            partitions,
            holes: params.holes.clone(),
            max_pending_batches: params.max_pending_batches,
            peak_pending: Arc::new(AtomicU64::new(0)),
        });

        RunningPipeline {
            shutdown,
            run,
            admin,
            name: params.name,
            topic: params.topic.clone(),
            group: params.group.clone(),
            table: params.table.clone(),
            partitions,
            sampler,
        }
    }
}

/// The address `run`'s admin server bound, read off its start line in `logs`.
///
/// # Panics
///
/// When the run ends before it logs the line, with what the run returned, and
/// when no line arrives within [`HANG`].
fn await_admin(logs: &LogCapture, run: &PipelineRun) -> SocketAddr {
    logs.wait_for(HANG, "the admin server to announce its address", || {
        // A run that binds and then ends at once has logged its line, so the
        // line is read first.
        if let Some(addr) = admin_addr(&logs.lines()) {
            return Some(addr);
        }
        match run.wait_exit(Duration::ZERO) {
            Some(Err(e)) => panic!("the pipeline failed to start: {e}"),
            Some(Ok(report)) => {
                panic!("the pipeline ended before its admin server bound: {report:?}")
            }
            None => None,
        }
    })
}

/// Everything scenario-specific about one pipeline instance.
pub struct PipelineParams {
    pub name: &'static str,
    pub topic: String,
    pub group: String,
    pub table: String,
    pub threads: usize,
    pub shards: usize,
    /// Chunks each shard queue holds.
    pub queue_capacity: usize,
    pub chunk_bytes: usize,
    pub batch_max_rows: u64,
    pub linger: &'static str,
    pub commit_interval: &'static str,
    pub drain_timeout: &'static str,
    /// Concurrent sealed batches per shard. Lowering it to 1 makes a sink
    /// outage saturate the in-flight window immediately, which is what the
    /// drain-during-outage scenario needs to set up deterministically.
    pub inflight_max_per_shard: usize,
    /// `source.kafka.consumers`: the Kafka consumers the instance runs.
    pub kafka_consumers: usize,
    /// `checkpoint.max_pending_batches`, the limit the [`Sampler`] holds every
    /// pending reading to.
    pub max_pending_batches: usize,
    /// `(partition, offsets)` that write no row, such as a skipped record. A
    /// record's id otherwise equals [`event_id`] of its offset.
    pub holes: Vec<(i32, Range<i64>)>,
    /// Client settings beyond the defaults, as `source.kafka.rdkafka` entries.
    pub rdkafka: Vec<(&'static str, &'static str)>,
}

impl PipelineParams {
    pub fn defaults(name: &'static str) -> Self {
        PipelineParams {
            name,
            topic: format!("{name}-topic"),
            group: format!("{name}-group"),
            table: format!("{}_rows", name.replace('-', "_")),
            threads: 2,
            shards: 2,
            queue_capacity: 8,
            chunk_bytes: 16 * 1024,
            batch_max_rows: 2_000,
            linger: "200ms",
            commit_interval: "500ms",
            drain_timeout: "20s",
            inflight_max_per_shard: 2,
            kafka_consumers: 1,
            max_pending_batches: 1024,
            holes: Vec::new(),
            rdkafka: Vec::new(),
        }
    }

    fn yaml(&self, h: &Harness) -> String {
        let shard_lines: String = (0..self.shards)
            .map(|_| format!("      - replicas: [\"{}\"]\n", h.ch_url))
            .collect();
        let rdkafka: String = self
            .rdkafka
            .iter()
            .map(|(key, value)| format!("      {key}: \"{value}\"\n"))
            .collect();
        format!(
            r#"
pipeline:
  name: {name}
  threads: {threads}
  io_threads: 2
admin:
  listen: 127.0.0.1:0
checkpoint:
  interval: {commit}
  max_pending_batches: {max_pending}
  drain_timeout: {drain}
backpressure:
  max_inflight_bytes: 64MiB
metrics:
  exporter: prometheus
source:
  kafka:
    brokers: {brokers}
    topic: {topic}
    group_id: {group}
    consumers: {consumers}
    commit_interval: {commit}
    rdkafka:
      auto.offset.reset: earliest
{rdkafka}deserializer:
  avro:
    mode: confluent
    registry:
      url: {registry}
sink:
  batch:
    max_rows: {max_rows}
    max_bytes: 8MiB
    linger: {linger}
  inflight:
    max_per_shard: {inflight}
  clickhouse:
    table: {table}
    shards:
{shards_yaml}    username: default
    password: {password}
"#,
            name = self.name,
            threads = self.threads,
            commit = self.commit_interval,
            max_pending = self.max_pending_batches,
            drain = self.drain_timeout,
            brokers = h.brokers,
            rdkafka = rdkafka,
            topic = self.topic,
            group = self.group,
            consumers = self.kafka_consumers,
            registry = h.registry_url,
            table = self.table,
            shards_yaml = shard_lines,
            password = CH_PASSWORD,
            max_rows = self.batch_max_rows,
            linger = self.linger,
            inflight = self.inflight_max_per_shard,
        )
    }
}

/// Whether a drained check reads the lag gauge.
#[derive(Clone, Copy)]
enum Lag {
    Read,
    Ignored,
}

pub struct RunningPipeline {
    pub shutdown: ShutdownHandle,
    pub run: PipelineRun,
    pub admin: SocketAddr,
    name: &'static str,
    topic: String,
    group: String,
    table: String,
    partitions: i32,
    /// A path that takes this out of the pipeline owes it [`Sampler::finish`].
    pub sampler: Sampler,
}

impl RunningPipeline {
    /// Trigger the drain, wait for the exit report, and finish the sampler.
    ///
    /// # Panics
    ///
    /// Panics on anything [`Sampler::finish`] panics on.
    pub fn stop(self) -> ExitReport {
        self.stop_sampled().0
    }

    /// [`Self::stop`], also returning what the sampler saw.
    pub fn stop_sampled(self) -> (ExitReport, SampleReport) {
        self.shutdown.trigger();
        let report = self.run.join().expect("pipeline start failed");
        (report, self.sampler.finish())
    }

    /// Wait until the run has nothing left to do: `expected` distinct rows, lag
    /// reading zero on every partition, and every partition committed to its end.
    ///
    /// A partition this member lost also reads zero lag, which the committed
    /// offsets rule out. A partition whose lag was never measured has no series,
    /// and fails.
    ///
    /// # Panics
    ///
    /// Panics when that state does not arrive under a generous deadline.
    pub fn assert_drained(&self, h: &Harness, expected: u64) {
        self.wait_drained(h, expected, Lag::Read);
    }

    /// [`Self::assert_drained`] with no lag reading, for a scenario whose faults
    /// leave the gauge above zero on a committed partition (#1774).
    pub fn assert_drained_ignoring_lag(&self, h: &Harness, expected: u64) {
        self.wait_drained(h, expected, Lag::Ignored);
    }

    fn wait_drained(&self, h: &Harness, expected: u64, lag: Lag) {
        let probe = probe_consumer(&h.brokers, &self.group);
        let mut seen = String::new();
        wait_until(Duration::from_secs(180), "the run to drain", || {
            let rows = match h.uniq_once(&self.table) {
                Ok(rows) => rows,
                Err(e) => {
                    println!("rows: {e}");
                    return false;
                }
            };
            if rows != expected {
                return false;
            }
            let lags = match lag {
                Lag::Read => self.lags(),
                Lag::Ignored => Vec::new(),
            };
            // A read fails while a broker restart moves the group coordinator
            // or a leader, so a failed read is not drained yet.
            let committed = read_committed(&probe, &self.topic, self.partitions, PROBE_TIMEOUT);
            let ends = try_read_ends(&probe, &self.topic, self.partitions);
            let state = format!("lag {lags:?}, committed {committed:?}, end {ends:?}");
            if state != seen {
                println!("all {rows} rows written: {state}");
                seen = state;
            }
            lags.iter().all(|lag| *lag == Some(0.0))
                && matches!((committed, ends), (Ok(c), Ok(e)) if c == e)
        });
    }

    /// The pending-batch reading, `None` before it is published.
    pub fn pending(&self) -> Option<f64> {
        let (_, body) = http_get(self.admin, "/metrics");
        metric_value(
            &body,
            "spate_checkpoint_pending_batches",
            &[("pipeline", self.name)],
        )
    }

    /// The lag gauge per partition, `None` where it has no series.
    fn lags(&self) -> Vec<Option<f64>> {
        let (_, body) = http_get(self.admin, "/metrics");
        (0..self.partitions)
            .map(|p| {
                let partition = p.to_string();
                metric_value(
                    &body,
                    "spate_source_lag_records",
                    &[("pipeline", self.name), ("partition", &partition)],
                )
            })
            .collect()
    }
}

// ── Sampling ───────────────────────────────────────────────────────────

/// How long one probe waits on a server that may be paused.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// The gap between samples. No outcome depends on it, and [`Sampler::finish`]
/// ends the wait at once.
const SAMPLE_CADENCE: Duration = Duration::from_millis(250);

/// How long the final sample may wait for a server to recover from a fault.
const FINAL_SAMPLE_DEADLINE: Duration = Duration::from_secs(120);

/// What one pipeline's [`Sampler`] reads.
struct SampleTarget {
    pipeline: &'static str,
    brokers: String,
    ch_client: clickhouse::Client,
    admin: SocketAddr,
    topic: String,
    group: String,
    table: String,
    partitions: i32,
    holes: Vec<(i32, Range<i64>)>,
    max_pending_batches: usize,
    peak_pending: Arc<AtomicU64>,
}

/// What a [`Sampler`] saw over a run with no violation.
#[derive(Clone, Copy, Debug)]
pub struct SampleReport {
    /// Samples that compared committed offsets with rows.
    pub samples: u64,
    /// Samples discarded because a probe of the broker or ClickHouse failed.
    pub discarded: u64,
    /// The highest pending-batch reading.
    pub peak_pending: f64,
}

/// A thread reading committed offsets, rows and pending work while a pipeline
/// runs, and failing the test on any reading that breaks INV-1 or the
/// pending-batch limit.
///
/// A sampler must reach [`Sampler::finish`], which the checks end in. Dropping an
/// unfinished one panics, so a path that skips it fails.
pub struct Sampler {
    stop: mpsc::Sender<()>,
    thread: Option<JoinHandle<Sampled>>,
    peak_pending: Arc<AtomicU64>,
}

#[derive(Default)]
struct Sampled {
    report: Option<SampleReport>,
    violations: Vec<String>,
    pending_readings: u64,
}

impl Sampler {
    #[expect(
        clippy::disallowed_methods,
        reason = "`finish` joins the thread, and dropping the sender ends it"
    )]
    fn start(target: SampleTarget) -> Self {
        let (stop, stopped) = mpsc::channel();
        let peak_pending = Arc::clone(&target.peak_pending);
        let thread = std::thread::Builder::new()
            .name("e2e-sampler".into())
            .spawn(move || target.run(&stopped))
            .expect("spawn sampler thread");
        Sampler {
            stop,
            thread: Some(thread),
            peak_pending,
        }
    }

    /// The highest pending-batch reading so far.
    pub fn peak_pending(&self) -> u64 {
        self.peak_pending.load(Ordering::Relaxed)
    }

    /// Stop sampling, take a final sample, and return what the run showed.
    ///
    /// Call it once the pipeline has exited and any server a scenario paused is
    /// back, so the final sample judges what the run left committed.
    ///
    /// # Panics
    ///
    /// Panics on any violation, when no sample compared committed offsets with
    /// rows, or when no pending reading arrived.
    pub fn finish(mut self) -> SampleReport {
        // A failed send means the thread panicked, which the join reports.
        let _ = self.stop.send(());
        let thread = self.thread.take().expect("finish takes the sampler");
        let sampled = thread
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        assert!(
            sampled.violations.is_empty(),
            "the run broke a sampled check: {:#?}",
            sampled.violations
        );
        let report = sampled.report.expect("a finished sampler has a report");
        assert!(report.samples > 0, "no sample compared commits with rows");
        assert!(sampled.pending_readings > 0, "no pending reading arrived");
        println!("sampled: {report:?}");
        report
    }
}

impl Drop for Sampler {
    fn drop(&mut self) {
        if self.thread.is_some() && !std::thread::panicking() {
            panic!("a pipeline's sampler was dropped without `Sampler::finish`");
        }
    }
}

impl SampleTarget {
    /// Sample until told to stop, then take the final sample. A dropped sender
    /// means the test is unwinding, so nothing is left to judge.
    fn run(self, stopped: &mpsc::Receiver<()>) -> Sampled {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("sampler runtime");
        let probe = probe_consumer(&self.brokers, &self.group);
        let mut sampled = Sampled::default();
        let mut report = SampleReport {
            samples: 0,
            discarded: 0,
            peak_pending: 0.0,
        };
        loop {
            self.sample(&rt, &probe, &mut sampled, &mut report);
            match stopped.recv_timeout(SAMPLE_CADENCE) {
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return sampled,
                Ok(()) => break,
            }
        }
        wait_until(FINAL_SAMPLE_DEADLINE, "a final sample", || {
            self.sample(&rt, &probe, &mut sampled, &mut report)
        });
        sampled.report = Some(report);
        sampled
    }

    /// One sample. Returns whether it compared committed offsets with rows.
    fn sample(
        &self,
        rt: &tokio::runtime::Runtime,
        probe: &BaseConsumer,
        sampled: &mut Sampled,
        report: &mut SampleReport,
    ) -> bool {
        // A stopped pipeline's admin server is gone, and that leaves the
        // comparison below to run.
        if let Ok((200, body)) = http(self.admin, "GET", "/metrics") {
            let readings = metric_series(
                &body,
                "spate_checkpoint_pending_batches",
                &[("pipeline", self.pipeline)],
            );
            for reading in readings {
                sampled.pending_readings += 1;
                report.peak_pending = report.peak_pending.max(reading.value);
                self.peak_pending
                    .fetch_max(reading.value as u64, Ordering::Relaxed);
                if reading.value > self.max_pending_batches as f64 {
                    sampled.violations.push(format!(
                        "pending reading {} over the limit {}",
                        reading.value, self.max_pending_batches
                    ));
                }
            }
        }
        match self.compare(rt, probe) {
            Ok(found) => {
                report.samples += 1;
                sampled.violations.extend(found);
                true
            }
            Err(_) => {
                report.discarded += 1;
                false
            }
        }
    }

    /// Compare committed offsets with rows, returning what breaks INV-1.
    ///
    /// Committed is read first and rows only grow, so a commit that was backed by
    /// rows when it was made always compares as backed.
    fn compare(
        &self,
        rt: &tokio::runtime::Runtime,
        probe: &BaseConsumer,
    ) -> Result<Vec<String>, String> {
        let committed = read_committed(probe, &self.topic, self.partitions, PROBE_TIMEOUT)
            .map_err(|e| format!("committed offsets: {e}"))?;
        let mut found = Vec::new();
        for (partition, offset) in (0..self.partitions).zip(committed) {
            let holes: Vec<Range<i64>> = self
                .holes
                .iter()
                .filter(|(p, _)| *p == partition)
                .map(|(_, range)| range.clone())
                .collect();
            let lo = event_id(partition, 0);
            let present = self.scalar(
                rt,
                &format!(
                    "SELECT uniqExact(id) FROM {} WHERE id >= {lo} AND id < {}",
                    self.table,
                    lo + offset
                ),
            )?;
            let in_holes: i64 = holes
                .iter()
                .map(|range| range.end.min(offset) - range.start.min(offset))
                .sum();
            let expected = u64::try_from(offset - in_holes).expect("offsets past the holes");
            if present != expected {
                found.push(format!(
                    "partition {partition}: committed to {offset}, {present} of {expected} rows \
                     below it are durable"
                ));
            }
            for range in &holes {
                let written = self.scalar(
                    rt,
                    &format!(
                        "SELECT count() FROM {} WHERE id >= {} AND id < {}",
                        self.table,
                        lo + range.start,
                        lo + range.end
                    ),
                )?;
                if written != 0 {
                    found.push(format!(
                        "partition {partition}: {written} rows in offsets {range:?}, which write \
                         none"
                    ));
                }
            }
        }
        Ok(found)
    }

    /// One `u64` from ClickHouse, within [`PROBE_TIMEOUT`].
    fn scalar(&self, rt: &tokio::runtime::Runtime, sql: &str) -> Result<u64, String> {
        fetch_within(rt, &self.ch_client, sql)
    }
}

/// The one row `sql` selects, within [`PROBE_TIMEOUT`]. The client has no
/// timeout of its own, and a paused server leaves a query waiting.
fn fetch_within<T>(
    rt: &tokio::runtime::Runtime,
    client: &clickhouse::Client,
    sql: &str,
) -> Result<T, String>
where
    T: clickhouse::RowOwned + clickhouse::RowRead,
{
    rt.block_on(async {
        tokio::time::timeout(PROBE_TIMEOUT, client.query(sql).fetch_one::<T>()).await
    })
    .map_err(|_| format!("timed out: {sql}"))?
    .map_err(|e| format!("{sql}: {e}"))
}

fn count_sql(table: &str) -> String {
    format!("SELECT count() FROM {table}")
}

fn uniq_sql(table: &str) -> String {
    format!("SELECT uniqExact(id) FROM {table}")
}

fn partitions_written_sql(table: &str) -> String {
    format!(
        "SELECT uniqExact(intDiv(id, {})) FROM {table}",
        event_id(1, 0)
    )
}

/// A consumer in `group` that reads the group's offsets and joins nothing.
pub fn probe_consumer(brokers: &str, group: &str) -> BaseConsumer {
    consumer(brokers, &[("group.id", group)]).unwrap_or_else(|e| panic!("{e}"))
}

/// The records `committed` covers across its partitions: a commit at `n`
/// covers `n`, and no commit none.
///
/// # Panics
///
/// On an offset that is neither a commit nor `Offset::Invalid`.
pub fn committed_total(committed: &[Offset]) -> i64 {
    committed.iter().map(|&offset| covered(offset)).sum()
}

/// The records one partition's committed `offset` covers.
fn covered(offset: Offset) -> i64 {
    match offset {
        Offset::Offset(n) => n,
        Offset::Invalid => 0,
        other => panic!("a committed offset reads {other:?}"),
    }
}

/// The partitions of the scenario's topic, which exists before its pipeline,
/// read again within [`HANG`] while the topic is missing from a listing.
fn partition_count(probe: &BaseConsumer, params: &PipelineParams) -> i32 {
    let count = topic_partitions(probe, &params.topic);
    assert!(count > 0, "{} has no partitions", params.topic);
    i32::try_from(count).expect("partition count")
}

/// The partitions of `topic`, read again within [`HANG`] until a listing names it.
pub fn topic_partitions(probe: &BaseConsumer, topic: &str) -> usize {
    wait_for_value(
        HANG,
        &format!("a metadata read of {topic}"),
        || topic_partitions_once(probe, topic),
        |read| matches!(read, Ok(Some(_))),
    )
    .expect("the wait ends on a read")
    .expect("the wait ends on a listing")
}

/// The records committed per partition, 0 where none is, read again within
/// `timeout`.
fn read_committed(
    probe: &BaseConsumer,
    topic: &str,
    partitions: i32,
    timeout: Duration,
) -> Result<Vec<i64>, String> {
    let committed = committed_offsets(probe, topic, partitions, timeout)?;
    Ok(committed.into_iter().map(covered).collect())
}

/// The offset after each partition's last record, read again within [`HANG`].
fn read_ends(probe: &BaseConsumer, topic: &str, partitions: i32) -> Vec<i64> {
    wait_for_value(
        HANG,
        &format!("the ends of {topic}"),
        || ends_once(probe, topic, partitions),
        Result::is_ok,
    )
    .expect("the wait ends on a read")
}

/// [`read_ends`] as one read per partition, for a caller whose own wait reads
/// again.
pub fn ends_once(probe: &BaseConsumer, topic: &str, partitions: i32) -> Result<Vec<i64>, String> {
    ends_by(partitions, |p| high_watermark_once(probe, topic, p))
}

/// [`read_ends`], each partition read again within its 5 s, returning the first
/// read that failed.
fn try_read_ends(probe: &BaseConsumer, topic: &str, partitions: i32) -> Result<Vec<i64>, String> {
    ends_by(partitions, |p| {
        high_watermark(probe, topic, p, PROBE_TIMEOUT)
    })
}

/// `read` for each of `partitions`, up to the first that fails.
fn ends_by(
    partitions: i32,
    read: impl FnMut(i32) -> Result<i64, String>,
) -> Result<Vec<i64>, String> {
    (0..partitions).map(read).collect()
}

// ── Plumbing ───────────────────────────────────────────────────────────

fn docker(args: &[&str]) {
    let out = Command::new("docker")
        .args(args)
        .output()
        .expect("run docker CLI");
    assert!(
        out.status.success(),
        "docker {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The registry path that serves schema `id`.
fn schema_path(id: u32) -> String {
    format!("/schemas/ids/{id}")
}

/// The registry's answer for a schema fetched by id.
fn schema_body(schema: &str) -> String {
    serde_json::json!({ "schema": schema }).to_string()
}

/// Blocking HTTP GET against the pipeline's admin server.
pub fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    http(addr, "GET", path).unwrap_or_else(|e| panic!("GET {path} from {addr}: {e}"))
}

/// Poll until a condition or a read holds, or a timeout elapses; shared with
/// the `spate-test` crate so scenarios and framework users use one helper.
pub use spate_test::{wait_for_value, wait_until};

/// Events for `total` records spread round-robin over `partitions`, with
/// per-partition sequence numbers encoded into the id.
pub fn events(partitions: i32, total: usize) -> Vec<(i32, Event)> {
    let mut seqs = vec![0i64; usize::try_from(partitions).expect("partitions")];
    (0..total)
        .map(|i| {
            let p = i32::try_from(i % usize::try_from(partitions).unwrap()).unwrap();
            let seq = seqs[usize::try_from(p).unwrap()];
            seqs[usize::try_from(p).unwrap()] += 1;
            (
                p,
                Event {
                    id: event_id(p, seq),
                    name: format!("evt-{p}-{seq}"),
                },
            )
        })
        .collect()
}
