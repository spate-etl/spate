//! The Kafka feed's test harness: a worker pipeline that reads units through
//! a `feed: { kafka: … }` section, a feed driven outside a pipeline, and
//! readers of committed offsets and of the retry, dead-letter and attempt
//! topics.

use super::{Read, from_start};
use rdkafka::Offset;
use rdkafka::bindings::{rd_kafka_header_add, rd_kafka_headers_t};
use rdkafka::consumer::BaseConsumer;
use rdkafka::error::IsError as _;
use rdkafka::message::{Message, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use spate_core::clock::TestClock;
use spate_core::clock::tokio::TestClock as IoTestClock;
use spate_core::config::{ConfigError, FeedSection, PipelineConfig};
use spate_core::error::ConnectError;
use spate_core::feed::{
    DEFAULT_SETTLING_WINDOW, Delivery, Depth, DepthOf, Feed, FeedError, FeedErrorKind, Unit,
    wake_channel,
};
use spate_json::JsonFormat;
use spate_kafka::{KafkaFeed, KafkaFeedConfig, KafkaFeedPublisher, KafkaStoreConfig};
use spate_object_store::s3::S3Source;
use spate_test::{HANG, SinkScript, WriteOutcome, wait_until};
use spate_test_kafka_read::{Take, read_kept};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

use spate_test_s3_feed::{CHECKPOINT, STEP, data_dir, recs, stage};

#[allow(unused_imports, reason = "each target uses a different subset")]
pub(crate) use super::topics::{ATTEMPT, ATTEMPT_PARTITIONS, DEAD, RETRY, WORK};

/// The feed's commit interval, read from the outside: each advance of a
/// test's feed clock by this much makes one periodic commit due.
pub(crate) const COMMIT_INTERVAL: Duration = Duration::from_secs(1);

/// The reads of the feed's clock on its consumer thread that follow a
/// periodic commit made due by an advance.
///
/// A pass reads the clock to send resends that are due and again to check
/// the commit interval, and a commit that runs stamps its time before it
/// commits. Counted from an advance, the worst case is a cadence read made
/// before it, then the next pass's resend read, the cadence read that fires,
/// the stamp and, once the commit has returned, the next resend read. A
/// message that names no unit adds a read on this thread, so a test that
/// counts sends keyed units only.
pub(crate) const PASS_READS: usize = 4;

/// A feed clock that moves only when the test moves it, and counts the
/// reads the feed's consumer thread makes.
#[derive(Debug)]
pub(crate) struct FeedClock {
    inner: Arc<TestClock>,
    /// Reads on the consumer thread. Held across each read and each advance,
    /// so a read counted after an advance's sample reads the advanced clock.
    reads: Mutex<usize>,
}

impl FeedClock {
    pub(crate) fn frozen() -> Arc<FeedClock> {
        Arc::new(FeedClock {
            inner: TestClock::frozen(),
            reads: Mutex::new(0),
        })
    }

    fn now_calls(&self) -> usize {
        *self.reads.lock().unwrap()
    }

    /// Advance by `by`, returning the reads counted before it.
    fn advance(&self, by: Duration) -> usize {
        let reads = self.reads.lock().unwrap();
        self.inner.advance(by);
        *reads
    }

    /// Make one periodic commit due, and wait until the consumer thread has
    /// run it.
    pub(crate) fn commit_window(&self) {
        let sample = self.advance(COMMIT_INTERVAL);
        wait_until(HANG, "a consumer pass after the advance", || {
            self.now_calls() >= sample + PASS_READS
        });
    }

    /// Read until `done` holds for the value `read` returns, making a
    /// periodic commit due after each consumer pass, and return that value.
    /// Panics past ten advances, or with the last value read on a hang.
    pub(crate) fn advance_until<T: std::fmt::Debug>(
        &self,
        what: &str,
        mut read: impl FnMut() -> T,
        done: impl Fn(&T) -> bool,
    ) -> T {
        let mut sample = self.now_calls();
        let mut advances = 0;
        spate_test::wait_for_value(
            HANG,
            what,
            || {
                let value = read();
                if !done(&value) && self.now_calls() >= sample + PASS_READS {
                    advances += 1;
                    assert!(advances <= 10, "{what}: not after ten commit intervals");
                    sample = self.advance(COMMIT_INTERVAL);
                }
                value
            },
            |value| done(value),
        )
    }
}

impl spate_core::clock::Clock for FeedClock {
    fn now(&self) -> std::time::Instant {
        let mut reads = self.reads.lock().unwrap();
        // The consumer thread's exact name: the feed's other threads share
        // it as a prefix.
        if std::thread::current().name() == Some("spate-kafka-feed") {
            *reads += 1;
        }
        self.inner.now()
    }
}

/// A `kafka` store on `brokers` and a `feed:` section for `group` that names
/// it, with `body` appended to the `kafka:` body and `section` to the section.
pub(crate) fn feed_yaml(brokers: &str, group: &str, section: &str, body: &str) -> String {
    format!(
        "stores:\n  cluster:\n    kafka:\n      brokers: \"{brokers}\"\n\
         feed:\n  store: cluster\n{section}  kafka:\n    group_id: {group}\n    \
         topic: {WORK}\n    retry_topic: {RETRY}\n    dead_letter_topic: {DEAD}\n    \
         attempt_topic: {ATTEMPT}\n    statistics_interval: 0s\n    rdkafka:\n      session.timeout.ms: \"6000\"\n      \
         heartbeat.interval.ms: \"2000\"\n{body}"
    )
}

/// A pipeline reading `data` through the Kafka feed its `feed:` section
/// names.
pub(crate) type Worker = spate_test_s3_feed::Worker<KafkaFeed>;

/// Create [`feed_topics`](super::topics::feed_topics) and wait until the
/// broker lists them.
pub(crate) fn create_topics(brokers: &str) {
    super::create_visible(brokers, &super::topics::feed_topics());
}

/// How a test connects the feed.
pub(crate) type Connect = fn(&FeedSection, &Handle) -> Result<KafkaFeed, ConnectError>;

/// Connect as on rdkafka's MockCluster, which answers no request for a
/// topic's configuration: only the topics' existence is checked.
pub(crate) const ON_MOCK: Connect = |section, io| {
    KafkaFeed::connect_without_config_checks(
        KafkaFeedConfig::from_section(section)?,
        store_of(section)?,
        io,
    )
};

/// Connect with every startup check, as on a broker that answers them.
pub(crate) const ON_BROKER: Connect = KafkaFeed::from_section;

/// The `kafka` store `section` names.
pub(crate) fn store_of(section: &FeedSection) -> Result<KafkaStoreConfig, ConfigError> {
    KafkaStoreConfig::from_component_config(section.backend().store_of("kafka")?)
}

/// [`launch_with`] connecting as on the MockCluster.
pub(crate) fn launch(data: &Path, feed_section: &str, pre: impl FnOnce(&SinkScript)) -> Worker {
    launch_with(ON_MOCK, data, feed_section, pre)
}

/// [`launch_source`] over the files under `data`.
pub(crate) fn launch_with(
    connect: Connect,
    data: &Path,
    feed_section: &str,
    pre: impl FnOnce(&SinkScript),
) -> Worker {
    let source = format!("  s3:\n    url: \"file://{}/\"\n", data.display());
    launch_source(connect, &source, feed_section, pre)
}

/// Launch a worker with one record per source batch and one row per sink
/// write, so an object's records span several writes, reading the source
/// `source_yaml` (the `source:` section's body) and connecting its feed
/// with `connect`. `pre` scripts the sink before data flows.
pub(crate) fn launch_source(
    connect: Connect,
    source_yaml: &str,
    feed_section: &str,
    pre: impl FnOnce(&SinkScript),
) -> Worker {
    launch_customized(
        connect,
        source_yaml,
        feed_section,
        pre,
        |source| source,
        CHECKPOINT,
        None,
    )
}

/// The pipeline file a worker over `source_yaml` reads.
pub(crate) fn pipeline_yaml(source_yaml: &str, feed_section: &str) -> String {
    spate_test_s3_feed::pipeline_yaml(source_yaml, feed_section, CHECKPOINT)
}

/// [`launch`] with the feed's timed reads on `clock`.
pub(crate) fn launch_on(
    clock: &Arc<FeedClock>,
    data: &Path,
    feed_section: &str,
    pre: impl FnOnce(&SinkScript),
) -> Worker {
    let source = format!("  s3:\n    url: \"file://{}/\"\n", data.display());
    let clock = Arc::clone(clock);
    launch_customized(
        move |section, io| {
            KafkaFeed::connect_without_config_checks_on_clock(
                KafkaFeedConfig::from_section(section).unwrap(),
                store_of(section).unwrap(),
                io,
                clock,
            )
        },
        &source,
        feed_section,
        pre,
        |source| source,
        CHECKPOINT,
        None,
    )
}

/// [`launch_source`], with `customize` applied to the source, the
/// `checkpoint:` section `checkpoint`, and the stop timed on `stop_clock`
/// when one is given.
pub(crate) fn launch_customized(
    connect: impl FnOnce(&FeedSection, &Handle) -> Result<KafkaFeed, ConnectError>,
    source_yaml: &str,
    feed_section: &str,
    pre: impl FnOnce(&SinkScript),
    customize: impl FnOnce(S3Source) -> S3Source,
    checkpoint: &str,
    stop_clock: Option<Arc<TestClock>>,
) -> Worker {
    spate_test_s3_feed::launch_customized(
        connect,
        source_yaml,
        feed_section,
        pre,
        customize,
        checkpoint,
        stop_clock,
    )
}

pub(crate) fn publish(feed: &KafkaFeed, unit: Unit) {
    spate_test_s3_feed::publish(feed, unit);
}

/// The offset `group` has committed for partition 0 of `topic`, if any.
pub(crate) fn committed(brokers: &str, group: &str, topic: &str) -> Option<i64> {
    first_offset(&super::committed_by(brokers, group, topic, 1))
}

/// [`committed`] as one client call, for a caller whose own wait reads again.
pub(crate) fn committed_once(
    brokers: &str,
    group: &str,
    topic: &str,
) -> Result<Option<i64>, String> {
    super::committed_by_once(brokers, group, topic, 1).map(|offsets| first_offset(&offsets))
}

/// Partition 0's committed offset in `offsets`, if any.
fn first_offset(offsets: &[Offset]) -> Option<i64> {
    match offsets[0] {
        Offset::Offset(offset) => Some(offset),
        _ => None,
    }
}

/// At least `n` messages of partition 0 of `topic`, read from its start, and
/// any more already ready.
pub(crate) fn read_topic(brokers: &str, topic: &str, n: usize) -> Vec<Read> {
    let consumer = from_start(brokers, topic, 1, &[]);
    read_kept(
        &consumer,
        Take::AtLeast(n),
        &format!("{n} messages on {topic}"),
        |message| Some(Read::of(message)),
    )
}

/// One attempt record as read back: its partition, its key, and its count,
/// `None` for a tombstone.
pub(crate) type AttemptRecord = (i32, String, Option<u32>);

/// At least `n` attempt records of the attempt topic's `partitions`
/// partitions, read from their start, and any more already ready, in offset order within each
/// partition. A record whose key is not a publish identity, which always
/// holds a `/`, is the gate's fence and is skipped.
pub(crate) fn read_attempts(brokers: &str, partitions: i32, n: usize) -> Vec<AttemptRecord> {
    let consumer = from_start(brokers, ATTEMPT, partitions, &[]);
    read_kept(
        &consumer,
        Take::AtLeast(n),
        &format!("{n} attempt records"),
        |message| {
            let key = String::from_utf8(message.key().expect("keyed").to_vec()).unwrap();
            if !key.contains('/') {
                return None;
            }
            let count = message.payload().map(|value| {
                let record: serde_json::Value = serde_json::from_slice(value).unwrap();
                assert_eq!(record["v"], 1, "{record}");
                u32::try_from(record["attempts"].as_u64().unwrap()).unwrap()
            });
            Some((message.partition(), key, count))
        },
    )
}

/// How many messages partition 0 of `topic` holds, read at the default
/// `read_committed`: the last stable offset.
pub(crate) fn high_watermark(brokers: &str, topic: &str) -> i64 {
    high_watermarks(brokers, topic, 1)
}

/// How many messages the first `partitions` partitions of `topic` hold
/// between them. One `HANG` bounds every read.
pub(crate) fn high_watermarks(brokers: &str, topic: &str, partitions: i32) -> i64 {
    let reader = reader(brokers);
    let deadline = Instant::now() + HANG;
    (0..partitions)
        .map(|partition| {
            let left = deadline.saturating_duration_since(Instant::now());
            spate_test_support::high_watermark(&reader, topic, partition, left)
                .unwrap_or_else(|e| panic!("{e}"))
        })
        .sum()
}

/// How many messages `partition` of `topic` holds, as one read, for a caller
/// whose own wait reads again.
pub(crate) fn high_watermark_once(
    brokers: &str,
    topic: &str,
    partition: i32,
) -> Result<i64, String> {
    spate_test_support::high_watermark_once(&reader(brokers), topic, partition)
}

/// A reader of `brokers` at the default `read_committed`.
fn reader(brokers: &str) -> BaseConsumer {
    spate_test_support::consumer(brokers, &[]).unwrap_or_else(|e| panic!("{e}"))
}

/// A publish-only handle connected as on the MockCluster, with the runtime
/// it connected on.
pub(crate) fn publisher_on_mock(
    yaml: &str,
) -> (
    Result<KafkaFeedPublisher, ConnectError>,
    tokio::runtime::Runtime,
) {
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let section = section(yaml);
    let publisher = KafkaFeedPublisher::connect_without_config_checks(
        KafkaFeedConfig::from_section(&section).unwrap(),
        store_of(&section).unwrap(),
        io.handle(),
    );
    (publisher, io)
}

/// Produce `messages` to partition 0 of `topic` as given, key included.
pub(crate) fn produce_raw(brokers: &str, topic: &str, messages: &[(Option<&[u8]>, &[u8])]) {
    let messages: Vec<_> = messages
        .iter()
        .map(|(key, payload)| (*key, Some(*payload), Vec::new()))
        .collect();
    produce_with_headers(brokers, topic, &messages);
}

/// A header as sent: its name and value as bytes, `None` for a null value.
pub(crate) type RawHeader<'a> = (&'a [u8], Option<&'a [u8]>);

/// A message as sent: its key, its value and its headers.
pub(crate) type RawMessage<'a> = (Option<&'a [u8]>, Option<&'a [u8]>, Vec<RawHeader<'a>>);

/// Produce `messages` to partition 0 of `topic`, each with its key, value
/// and headers as given. rdkafka's header type takes a `&str` name, so each
/// header is added through librdkafka, as any other client would add it.
pub(crate) fn produce_with_headers(brokers: &str, topic: &str, messages: &[RawMessage<'_>]) {
    let producer = spate_test_support::producer(brokers).expect("producer");
    let deadline = Instant::now() + HANG;
    for (key, payload, headers) in messages {
        let list = OwnedHeaders::new_with_capacity(headers.len());
        // `BorrowedHeaders` is rdkafka's zero-sized view of the native list,
        // so its address is the list's.
        let native = std::ptr::from_ref(list.as_borrowed())
            .cast::<rd_kafka_headers_t>()
            .cast_mut();
        for (name, value) in headers {
            // SAFETY: `native` is the list `list` owns, and librdkafka
            // copies the name and the value, each by its length, before it
            // returns. A null value pointer adds a null value.
            let added = unsafe {
                rd_kafka_header_add(
                    native,
                    name.as_ptr().cast(),
                    name.len().cast_signed(),
                    value.map_or(std::ptr::null(), |value| value.as_ptr().cast()),
                    value.map_or(0, <[u8]>::len).cast_signed(),
                )
            };
            assert!(!added.is_error(), "rd_kafka_header_add: {added:?}");
        }
        let mut record = BaseRecord::<[u8], [u8]>::to(topic)
            .partition(0)
            .headers(list);
        if let Some(key) = key {
            record = record.key(*key);
        }
        if let Some(payload) = payload {
            record = record.payload(*payload);
        }
        spate_test_support::send(&producer, record, deadline).expect("enqueue");
    }
    producer.flush(Duration::from_secs(30)).expect("flush");
}

/// Open a transaction on partition 0 of `topic` that holds `units`, each keyed
/// by its id, and flush them. Returns the producer that ends it.
#[must_use = "an open transaction ends through this producer"]
pub(crate) fn open_transaction_with(
    brokers: &str,
    topic: &str,
    tag: &str,
    units: &[Unit],
) -> BaseProducer {
    let producer = super::transactional_producer(brokers, topic, tag);
    producer.begin_transaction().expect("begin");
    let deadline = Instant::now() + HANG;
    for unit in units {
        let record = BaseRecord::<[u8], [u8]>::to(topic)
            .partition(0)
            .key(unit.id.as_bytes())
            .payload(&unit.body[..]);
        spate_test_support::send(&producer, record, deadline).expect("enqueue");
    }
    producer.flush(super::TRANSACTION_TIMEOUT).expect("flush");
    producer
}

/// Produce `message` to partition 0 of `topic` with its key, value and
/// headers as read.
pub(crate) fn produce_copy(brokers: &str, topic: &str, message: &Read) {
    let headers = message
        .headers
        .iter()
        .map(|(name, value)| (name.as_slice(), value.as_deref()))
        .collect();
    produce_with_headers(
        brokers,
        topic,
        &[(message.key.as_deref(), message.payload.as_deref(), headers)],
    );
}

/// A feed connected outside a pipeline, with the runtime `connect` takes.
pub(crate) struct Direct {
    pub(crate) feed: KafkaFeed,
    pub(crate) park: spate_core::feed::FeedPark,
    pub(crate) _io: tokio::runtime::Runtime,
}

/// The `feed:` section of `yaml`, a pipeline file's `stores:` and `feed:` keys,
/// with the store it names attached.
pub(crate) fn section(yaml: &str) -> FeedSection {
    PipelineConfig::from_str(&pipeline_yaml("  memory: {}\n", yaml))
        .unwrap()
        .feed
        .unwrap()
}

pub(crate) fn direct(yaml: &str) -> Direct {
    direct_with(ON_MOCK, yaml)
}

/// [`direct`] with the feed's timed reads on `clock`.
pub(crate) fn direct_on(clock: &Arc<FeedClock>, yaml: &str) -> Direct {
    let clock = Arc::clone(clock);
    direct_with(
        move |section, io| {
            KafkaFeed::connect_without_config_checks_on_clock(
                KafkaFeedConfig::from_section(section).unwrap(),
                store_of(section).unwrap(),
                io,
                clock,
            )
        },
        yaml,
    )
}

/// A feed from the `feed:` section of `yaml`, built through `connect`, that
/// the test reads from directly, with no pipeline.
pub(crate) fn direct_with(
    connect: impl FnOnce(&FeedSection, &Handle) -> Result<KafkaFeed, ConnectError>,
    yaml: &str,
) -> Direct {
    let section = section(yaml);
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let feed = connect(&section, io.handle()).unwrap();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    Direct {
        feed,
        park,
        _io: io,
    }
}

impl Direct {
    /// The next delivery, waiting for it under the deadline. A transient
    /// error is passed over, as a reader does.
    pub(crate) fn take(&self, what: &str) -> Delivery {
        let mut got = None;
        wait_until(HANG, what, || {
            got = match self.feed.receive(1) {
                Ok(mut got) => got.pop(),
                Err(e) if e.kind() == FeedErrorKind::Retryable => None,
                Err(e) => panic!("{e}"),
            };
            if got.is_none() {
                self.park.park(Duration::from_millis(100));
            }
            got.is_some()
        });
        got.unwrap()
    }
}

/// Whether `topic` exists on the cluster at `brokers`, read with
/// auto-creation off so the read cannot create it.
pub(crate) fn exists(brokers: &str, topic: &str) -> bool {
    let probe = reader(brokers);
    let partitions = spate_test::wait_for_value(
        HANG,
        &format!("a metadata read of {topic}"),
        || spate_test_support::topic_partitions_once(&probe, topic),
        Result::is_ok,
    );
    matches!(partitions, Ok(Some(n)) if n > 0)
}

/// The `feed:` section of a bounded job for `group` on `brokers`, at a
/// `file://` location under `dir`.
pub(crate) fn bounded_section(brokers: &str, group: &str, dir: &tempfile::TempDir) -> String {
    bounded_section_with(brokers, group, dir, "")
}

/// [`bounded_section`] with `extra` appended to the section.
fn bounded_section_with(
    brokers: &str,
    group: &str,
    dir: &tempfile::TempDir,
    extra: &str,
) -> String {
    let location = format!(
        "  location: \"file://{}/\"\n{extra}",
        dir.path().join("jobs").display()
    );
    feed_yaml(brokers, group, &location, "")
}

/// A publish-only handle and the runtime it runs on.
pub(crate) type Publisher = (
    Result<KafkaFeedPublisher, ConnectError>,
    tokio::runtime::Runtime,
);

/// A bounded job whose lister has run, and the group and paths it runs under.
pub(crate) struct BoundedJob {
    pub(crate) brokers: String,
    pub(crate) group: String,
    pub(crate) dir: tempfile::TempDir,
    pub(crate) data: PathBuf,
    pub(crate) section: String,
}

impl BoundedJob {
    /// The lister's run on `brokers`, through `publisher`, for a group named
    /// from `tag`, with `extra` appended to the feed section.
    pub(crate) fn listed(
        brokers: &str,
        tag: &str,
        extra: &str,
        publisher: impl FnOnce(&str) -> Publisher,
    ) -> BoundedJob {
        let group = spate_test::unique_name(tag);
        let dir = tempfile::tempdir().unwrap();
        let data = data_dir(&dir);
        let section = bounded_section_with(brokers, &group, &dir, extra);
        list_once(publisher(&section), &data, &section);
        BoundedJob {
            brokers: brokers.to_owned(),
            group,
            dir,
            data,
            section,
        }
    }

    /// Stage `rows` as an object and publish its unit.
    pub(crate) fn publish(&self, name: &str, rows: &[String]) {
        let unit = stage(&self.data, name, rows);
        produce_raw(
            &self.brokers,
            WORK,
            &[(Some(unit.id.as_bytes()), &unit.body)],
        );
    }

    /// The group's committed offset on partition 0 of `topic`.
    pub(crate) fn committed(&self, topic: &str) -> Option<i64> {
        committed(&self.brokers, &self.group, topic)
    }

    /// [`Self::committed`] as one client call, for a caller whose own wait
    /// reads again.
    pub(crate) fn committed_once(&self, topic: &str) -> Result<Option<i64>, String> {
        committed_once(&self.brokers, &self.group, topic)
    }
}

/// A publish-only handle on the section's brokers, with the configuration
/// checks, and the runtime it runs on.
pub(crate) fn publisher_on(section_yaml: &str) -> Publisher {
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let publisher = KafkaFeedPublisher::from_section(&section(section_yaml), io.handle());
    (publisher, io)
}

/// Wait until `group` is stable with `members` members. A failed listing is
/// asked again, as a coordinator still loading the group refuses one.
pub(crate) fn group_stable(brokers: &str, group: &str, members: usize) {
    super::group_listing(brokers, group, "the group is stable", |groups| {
        groups
            .iter()
            .any(|g| g.state == "Stable" && g.members == members)
    });
}

/// The settling window of a [`HeldUnit`]'s workers, short enough that a
/// worker ends within a few steps.
const HELD_SETTLING_WINDOW: &str = "20s";

/// Two bounded workers in one group, on topics of one partition each. B's
/// client id sorts first, so the range assignor gives B every partition, and
/// B holds the first write of the one unit published.
pub(crate) struct HeldUnit {
    pub(crate) brokers: String,
    pub(crate) group: String,
    pub(crate) data: PathBuf,
    /// The rows of the held unit.
    pub(crate) rows: Vec<String>,
    pub(crate) a: Worker,
    pub(crate) a_clock: Arc<IoTestClock>,
    pub(crate) b: Worker,
    pub(crate) b_clock: Arc<IoTestClock>,
    _dir: tempfile::TempDir,
}

impl HeldUnit {
    /// Start both workers on `brokers` for a group named from `tag`, publish
    /// a unit of `rows` rows, and wait until B holds its first write and the
    /// group has committed the unit's offset, 0.
    pub(crate) fn start(brokers: &str, tag: &str, rows: usize) -> HeldUnit {
        let group = spate_test::unique_name(tag);
        let dir = tempfile::tempdir().unwrap();
        let data = data_dir(&dir);
        let extra = format!(
            "  location: \"file://{}/\"\n  settling_window: {HELD_SETTLING_WINDOW}\n",
            dir.path().join("jobs").display()
        );
        let section = |client: &str| {
            feed_yaml(
                brokers,
                &group,
                &extra,
                &format!("      client.id: \"{client}\"\n"),
            )
        };
        let (section_a, section_b) = (section("z-idle"), section("a-holder"));
        list_once(publisher_on(&section_a), &data, &section_a);

        let a_clock = IoTestClock::frozen();
        let b_clock = IoTestClock::frozen();
        let a = launch_bounded(ON_BROKER, &data, &section_a, &a_clock);
        let b = launch_bounded_with(ON_BROKER, &data, &section_b, &b_clock, |sink| {
            sink.enqueue_global(WriteOutcome::ok().held());
        });
        group_stable(brokers, &group, 2);
        let rows = recs("u", rows);
        let unit = stage(&data, "u.ndjson", &rows);
        produce_raw(brokers, WORK, &[(Some(unit.id.as_bytes()), &unit.body)]);
        wait_until(HANG, "B holds the unit's first write", || {
            b.script.held_writes() == 1
        });
        spate_test::wait_for_value(
            HANG,
            "the group commits the held unit's offset",
            || committed_once(brokers, &group, WORK),
            |read| *read == Ok(Some(0)),
        )
        .expect("the wait ends on a read");
        assert_eq!(b.recording.deliveries(), [1], "B took the unit");
        HeldUnit {
            brokers: brokers.to_owned(),
            group,
            data,
            rows,
            a,
            a_clock,
            b,
            b_clock,
            _dir: dir,
        }
    }
}

/// Run the job's lister once through `publisher`, a publish-only handle and
/// the runtime it runs on: publish a unit per object under `data` and write
/// the fingerprint and end marker.
pub(crate) fn list_once(
    publisher: (
        Result<KafkaFeedPublisher, ConnectError>,
        tokio::runtime::Runtime,
    ),
    data: &Path,
    section_yaml: &str,
) {
    let (publisher, io) = publisher;
    let source = format!("  s3:\n    url: \"file://{}/\"\n", data.display());
    let config = PipelineConfig::from_str(&pipeline_yaml(&source, section_yaml)).unwrap();
    S3Source::from_component_config(
        &config.source,
        io.handle(),
        JsonFormat::default().framer_factory(1 << 20),
    )
    .unwrap()
    .list_once(config.feed.as_ref().unwrap(), Arc::new(publisher.unwrap()))
    .unwrap();
}

/// A bounded worker over `data`, connected with `connect`, whose end check
/// runs on `clock`.
pub(crate) fn launch_bounded(
    connect: Connect,
    data: &Path,
    section_yaml: &str,
    clock: &Arc<IoTestClock>,
) -> Worker {
    launch_bounded_with(connect, data, section_yaml, clock, |_| {})
}

/// [`launch_bounded`] with `pre` run on the sink's script before the run
/// starts.
pub(crate) fn launch_bounded_with(
    connect: Connect,
    data: &Path,
    section_yaml: &str,
    clock: &Arc<IoTestClock>,
    pre: impl FnOnce(&SinkScript),
) -> Worker {
    let source = format!("  s3:\n    url: \"file://{}/\"\n", data.display());
    let clock = Arc::clone(clock);
    launch_customized(
        connect,
        &source,
        section_yaml,
        pre,
        move |s| s.with_io_clock(clock),
        CHECKPOINT,
        None,
    )
}

/// [`launch_source`] over the files under `data` with `source_extra`
/// appended to the `s3:` section, connected with `connect`, and the stop
/// timed on `clock`.
pub(crate) fn launch_stopping(
    connect: Connect,
    data: &Path,
    source_extra: &str,
    feed_section: &str,
    clock: &Arc<TestClock>,
    pre: impl FnOnce(&SinkScript),
) -> Worker {
    let source = format!(
        "  s3:\n    url: \"file://{}/\"\n{source_extra}",
        data.display()
    );
    launch_customized(
        connect,
        &source,
        feed_section,
        pre,
        |source| source,
        CHECKPOINT,
        Some(Arc::clone(clock)),
    )
}

/// Read `of` from `feed` until it answers with a depth or a fatal error. A
/// transient error is read again, as a reader does.
pub(crate) fn read_depth(feed: &dyn Feed, of: DepthOf) -> Result<Depth, FeedError> {
    let mut reading = feed.read_depth(of).expect("the Kafka feed counts");
    let mut outcome = None;
    wait_until(HANG, "a depth or a fatal error", || {
        outcome = match reading.try_outcome() {
            Some(Err(e)) if e.kind() == FeedErrorKind::Retryable => {
                reading = feed.read_depth(of).expect("the Kafka feed counts");
                None
            }
            answer => answer,
        };
        outcome.is_some()
    });
    outcome.expect("answered")
}

/// Step `clock` once and wait for the worker's next depth read. The run hands
/// its report out once, so this returns it when the worker exits instead.
fn step_to_read(worker: &Worker, clock: &IoTestClock) -> Option<spate_core::pipeline::ExitReport> {
    let reads = worker.recording.read_depth_calls();
    clock.advance(STEP);
    let mut exit = None;
    wait_until(HANG, "the next depth read or the end", || {
        if exit.is_none() {
            exit = worker.run.wait_exit(Duration::ZERO);
        }
        exit.is_some() || worker.recording.read_depth_calls() > reads
    });
    exit.map(|report| report.unwrap())
}

/// Step `clock` until the worker exits, waiting after each step for its
/// next depth read. Bounded by [`spate_test::HANG`] and no count of steps,
/// since a worker reads depth long before its group forms.
///
/// # Panics
///
/// When the worker has not exited within [`spate_test::HANG`].
pub(crate) fn run_to_exit(
    worker: &Worker,
    clock: &IoTestClock,
) -> spate_core::pipeline::ExitReport {
    let mut report = None;
    wait_until(HANG, "the job ends", || {
        report = step_to_read(worker, clock);
        report.is_some()
    });
    report.expect("the job ended")
}

/// Step `clock` through two settling windows, the most a job ending on an
/// unchanged depth could take, with the worker reading depth at each step.
///
/// # Panics
///
/// When the worker exits, naming the state it reported.
pub(crate) fn hold_open(worker: &Worker, clock: &IoTestClock) {
    hold_for(worker, clock, 2 * DEFAULT_SETTLING_WINDOW);
}

/// Step `clock` through `span`, with the worker reading depth at each step.
///
/// # Panics
///
/// When the worker exits, naming the state it reported.
pub(crate) fn hold_for(worker: &Worker, clock: &IoTestClock, span: Duration) {
    for _ in 0..span.as_secs() / STEP.as_secs() {
        if let Some(report) = step_to_read(worker, clock) {
            panic!("the job ended while held open: {:?}", report.state);
        }
    }
}

/// Assert that `report` is a job stalled on the dead-letter topic.
pub(crate) fn assert_stalled(report: &spate_core::pipeline::ExitReport) {
    spate_test_s3_feed::assert_stalled(report, &[DEAD]);
}
