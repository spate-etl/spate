//! What a test does to a broker through a Kafka client: create topics and
//! wait until every broker lists them, produce records, and read a group's
//! committed offsets, a partition's high watermark, a topic's partition count,
//! a topic's partitions as every broker reports them, or a topic from its start. A reader named `_once` reads once, for a
//! caller whose own wait reads again.

use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicResult};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::ToBytes;
use rdkafka::metadata::Metadata;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _, ProducerContext};
use rdkafka::{Offset, TopicPartitionList};

use crate::kafka::PartitionState;
use crate::kafka_config::{Raw as _, raw_config};
use crate::now;

/// How long one metadata request waits on a cluster that may be electing.
pub(crate) const METADATA_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest one offset, watermark or topic request waits before it is
/// sent again, and the bound of a `_once` offset or watermark read. A broker
/// can drop a request while a coordinator or leader moves.
const READ_EVERY: Duration = Duration::from_secs(10);

/// How long [`send`] serves delivery reports before it asks a full queue
/// again.
const DRAIN_EVERY: Duration = Duration::from_millis(50);

/// A metadata reader's settings. librdkafka lets a producer's metadata read
/// create the topic it names, and an admin client is a producer, so the read
/// goes through a consumer with auto-creation pinned off.
const METADATA: &[(&str, &str)] = &[("allow.auto.create.topics", "false")];

/// A producer's settings: a record the broker has not taken within 30 s
/// fails.
const PRODUCER: &[(&str, &str)] = &[("message.timeout.ms", "30000")];

/// What a transactional producer adds. Kafka's 60 s default can abort an open
/// transaction under a slow suite.
const TRANSACTIONAL: &[(&str, &str)] = &[("transaction.timeout.ms", "600000")];

/// A client of `bootstrap` with `settings`, outside every connector role.
fn client<T: FromClientConfig>(bootstrap: &str, settings: &[(&str, &str)]) -> Result<T, String> {
    config(bootstrap, settings)
        .build()
        .map_err(|e| format!("Kafka client: {e}"))
}

/// The configuration of every client this module builds: `bootstrap` with
/// `settings`.
fn config(bootstrap: &str, settings: &[(&str, &str)]) -> rdkafka::ClientConfig {
    let mut config = raw_config();
    config.set("bootstrap.servers", bootstrap);
    for &(key, value) in settings {
        config.set(key, value);
    }
    config
}

/// A client that reads `bootstrap`'s metadata.
pub(crate) fn metadata_probe(bootstrap: &str) -> Result<BaseConsumer, String> {
    consumer(bootstrap, &[])
}

/// A consumer of `bootstrap` with `settings`, outside every connector role,
/// for a test's own reads. Auto-creation is pinned off, as for a metadata
/// read; `settings` add the group, the isolation level and the rest.
///
/// # Errors
///
/// Fails when librdkafka refuses the settings.
pub fn consumer(bootstrap: &str, settings: &[(&str, &str)]) -> Result<BaseConsumer, String> {
    client(bootstrap, &[METADATA, settings].concat())
}

/// A [`consumer`] with `settings`, assigned `partitions` of `topic` from each
/// one's first record, outside any group's coordination.
///
/// # Errors
///
/// Fails when librdkafka refuses the settings or the assignment.
pub fn from_start(
    bootstrap: &str,
    topic: &str,
    partitions: &[i32],
    settings: &[(&str, &str)],
) -> Result<BaseConsumer, String> {
    let reader = consumer(bootstrap, settings)?;
    let mut list = TopicPartitionList::new();
    for &partition in partitions {
        list.add_partition_offset(topic, partition, Offset::Beginning)
            .map_err(|e| format!("assign {topic}/{partition}: {e}"))?;
    }
    reader
        .assign(&list)
        .map_err(|e| format!("assign {topic}: {e}"))?;
    Ok(reader)
}

/// What `consumer`'s group has committed on partitions `0..partitions` of
/// `topic`, as the broker answers it. A failed answer is read again until
/// `bound` passes, since a broker refuses the read while the group's
/// coordinator moves.
///
/// # Errors
///
/// Fails with the last answer's error once `bound` passes. Each request waits
/// at most 10 s or the time left, so the call ends within `bound`.
pub fn committed<C, K>(
    consumer: &K,
    topic: &str,
    partitions: i32,
    bound: Duration,
) -> Result<TopicPartitionList, String>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    let list = partition_list(topic, partitions);
    read_again(&committed_read(topic), bound, |timeout| {
        committed_within(consumer, &list, timeout)
    })
}

/// [`committed`] as one request of at most 10 s, for a caller whose own wait
/// reads again.
///
/// # Errors
///
/// Fails with the request's error, naming the read.
pub fn committed_once<C, K>(
    consumer: &K,
    topic: &str,
    partitions: i32,
) -> Result<TopicPartitionList, String>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    let list = partition_list(topic, partitions);
    named(
        &committed_read(topic),
        committed_within(consumer, &list, READ_EVERY),
    )
}

/// The offsets of [`committed`], in partition order. A partition with no
/// commit reads as `Offset::Invalid`.
///
/// # Errors
///
/// As [`committed`].
pub fn committed_offsets<C, K>(
    consumer: &K,
    topic: &str,
    partitions: i32,
    bound: Duration,
) -> Result<Vec<Offset>, String>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    committed(consumer, topic, partitions, bound).map(|list| offsets(&list))
}

/// The offsets of [`committed_once`], in partition order. A partition with no
/// commit reads as `Offset::Invalid`.
///
/// # Errors
///
/// As [`committed_once`].
pub fn committed_offsets_once<C, K>(
    consumer: &K,
    topic: &str,
    partitions: i32,
) -> Result<Vec<Offset>, String>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    committed_once(consumer, topic, partitions).map(|list| offsets(&list))
}

/// One committed-offset request for `list`, waiting at most `timeout`.
fn committed_within<C, K>(
    consumer: &K,
    list: &TopicPartitionList,
    timeout: Duration,
) -> KafkaResult<TopicPartitionList>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    consumer.committed_offsets(list.clone(), timeout)
}

/// What a committed-offset read of `topic` is called in its error.
fn committed_read(topic: &str) -> String {
    format!("a committed-offset read of {topic}")
}

/// The high watermark of `partition` of `topic`, at the isolation level of
/// `consumer`'s settings, each read asking for the topic's metadata first. A
/// failed answer is read again until `bound` passes.
///
/// # Errors
///
/// As [`committed`].
pub fn high_watermark<C, K>(
    consumer: &K,
    topic: &str,
    partition: i32,
    bound: Duration,
) -> Result<i64, String>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    read_again(&watermark_read(topic, partition), bound, |timeout| {
        high_within(consumer, topic, partition, timeout)
    })
}

/// [`high_watermark`] as one read of at most 10 s, for a caller whose own
/// wait reads again: a metadata request for the topic, then one watermark
/// call. librdkafka sends a request for each watermark in that call and
/// retries some refusals inside it.
///
/// # Errors
///
/// Fails with the call's error, naming the read.
pub fn high_watermark_once<C, K>(consumer: &K, topic: &str, partition: i32) -> Result<i64, String>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    named(
        &watermark_read(topic, partition),
        high_within(consumer, topic, partition, READ_EVERY),
    )
}

/// The high watermark of one watermark call, after a metadata request for
/// `topic`, the two together waiting at most `timeout`. The metadata answer
/// is not read: any failure comes from the watermark call.
fn high_within<C, K>(
    consumer: &K,
    topic: &str,
    partition: i32,
    timeout: Duration,
) -> KafkaResult<i64>
where
    C: ConsumerContext,
    K: Consumer<C>,
{
    let deadline = now() + timeout;
    // librdkafka answers a partition its cache holds with no leader from that
    // cache, without asking the broker again.
    let _ = consumer.fetch_metadata(Some(topic), timeout);
    consumer
        .fetch_watermarks(topic, partition, request_bound(deadline, now()))
        .map(|(_, high)| high)
}

/// What a watermark read of `partition` of `topic` is called in its error.
fn watermark_read(topic: &str, partition: i32) -> String {
    format!("a watermark read of {topic}/{partition}")
}

/// `answer`, with a failure named as `what`'s.
fn named<T>(what: &str, answer: KafkaResult<T>) -> Result<T, String> {
    answer.map_err(|e| format!("{what}: {e}"))
}

/// Partitions `0..partitions` of `topic`, with no offset.
fn partition_list(topic: &str, partitions: i32) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    for partition in 0..partitions {
        list.add_partition(topic, partition);
    }
    list
}

/// Each element's offset, in the list's order.
fn offsets(list: &TopicPartitionList) -> Vec<Offset> {
    list.elements().iter().map(|e| e.offset()).collect()
}

/// Calls `read` until it answers, or `bound` passes. Each call is handed the
/// longest it may wait: 10 s, or the time left if that is shorter.
fn read_again<T>(
    what: &str,
    bound: Duration,
    mut read: impl FnMut(Duration) -> KafkaResult<T>,
) -> Result<T, String> {
    let deadline = now() + bound;
    let mut answer = None;
    crate::started::wait(
        what,
        bound,
        || {
            answer = Some(read(request_bound(deadline, now())).map_err(|e| e.to_string())?);
            Ok(())
        },
        || None,
    )?;
    answer.ok_or_else(|| format!("{what} returned no answer"))
}

/// How long a request sent at `now` may wait before `deadline`.
fn request_bound(deadline: Instant, now: Instant) -> Duration {
    READ_EVERY.min(deadline.saturating_duration_since(now))
}

/// Creates `topics` on `bootstrap` and waits until the broker at each of its
/// addresses lists each one with every partition. `bound` limits the requests
/// and the wait together. A metadata read under way when it passes finishes
/// first, so the call can take up to 5 s more for each address.
///
/// A request that gets no answer, because the client dropped the broker or
/// lost the connection to it, or none came within 10 s, is sent again. The
/// broker may have created the topics by then, so a topic it then reports as
/// existing counts as created.
///
/// Each broker of a cluster learns of a new topic on its own, and reports it
/// as missing until then. A client can ask any of them, so a test that uses
/// the topic straight away waits here first. `bootstrap` names every broker of
/// the cluster, and each of them has to be up.
///
/// # Errors
///
/// Fails when the broker refuses the request or a topic, naming the topic
/// and the error, and when `bound` passes before a request is answered or
/// before every broker lists every topic, with the last request's or metadata
/// read's error, or what it listed.
pub fn create_topics(
    bootstrap: &str,
    topics: &[NewTopic<'_>],
    bound: Duration,
) -> Result<(), String> {
    let deadline = now() + bound;
    create(bootstrap, topics, bound)?;
    wait_listed(bootstrap, topics, deadline)
}

/// Sends the request that creates `topics` until it is answered, or `bound`
/// passes.
fn create(bootstrap: &str, topics: &[NewTopic<'_>], bound: Duration) -> Result<(), String> {
    let admin: AdminClient<DefaultClientContext> = client(bootstrap, &[])?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| format!("runtime for the topic request: {e}"))?;
    create_with(bound, |timeout| {
        let options = AdminOptions::new().request_timeout(Some(timeout));
        runtime.block_on(admin.create_topics(topics, &options))
    })
}

/// [`create`] with each request sent by `send`, which is handed the longest
/// it may wait.
fn create_with(
    bound: Duration,
    mut send: impl FnMut(Duration) -> KafkaResult<Vec<TopicResult>>,
) -> Result<(), String> {
    let mut lost = false;
    let answer = read_again(
        "the request to create topics",
        bound,
        |timeout| match send(timeout) {
            Err(e) if unanswered(&e) => {
                lost = true;
                Err(e)
            }
            answer => Ok(answer),
        },
    )?;
    for result in answer.map_err(|e| format!("create topics: {e}"))? {
        match result {
            Ok(_) => {}
            // An earlier request, its answer lost, created the topic.
            Err((_, RDKafkaErrorCode::TopicAlreadyExists)) if lost => {}
            Err((topic, code)) => return Err(format!("create topic {topic}: {code}")),
        }
    }
    Ok(())
}

/// Whether `error` says that an admin request got no answer. librdkafka fails
/// a request in flight with `DestroyBroker` when it drops the broker it went
/// to from its list, as when a metadata answer leaves that broker out.
fn unanswered(error: &KafkaError) -> bool {
    // `rdkafka_error_code` gives no code for an admin error.
    matches!(
        error,
        KafkaError::AdminOp(
            RDKafkaErrorCode::DestroyBroker
                | RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::OperationTimedOut
        )
    )
}

/// Waits until the broker at each address in `bootstrap` lists each of
/// `topics` with every partition, or `deadline` passes.
fn wait_listed(bootstrap: &str, topics: &[NewTopic<'_>], deadline: Instant) -> Result<(), String> {
    let wanted: Vec<(&str, usize)> = topics
        .iter()
        .map(|t| (t.name, usize::try_from(t.num_partitions).unwrap_or(0)))
        .collect();
    let names = wanted.iter().map(|(name, _)| *name).collect::<Vec<_>>();
    let names = names.join(", ");
    for address in bootstrap.split(',') {
        crate::started::wait(
            &format!("topics {names} on {address}"),
            deadline.saturating_duration_since(now()),
            // A client that knows the other brokers can keep asking one of
            // them, so each read gets a new client.
            || listed(read_from(&metadata_probe(address)?, address), &wanted),
            || None,
        )?;
    }
    Ok(())
}

/// One topic as a metadata read lists it.
#[derive(Debug)]
struct Listed {
    name: String,
    error: Option<String>,
    partitions: usize,
}

/// Every topic one metadata read lists.
fn read(probe: &BaseConsumer) -> Result<Vec<Listed>, String> {
    Ok(topics_of(&metadata(probe, METADATA_TIMEOUT)?))
}

/// Every topic the broker at `address` lists, read through `probe`.
fn read_from(probe: &BaseConsumer, address: &str) -> Result<Vec<Listed>, String> {
    Ok(topics_of(&metadata_from(probe, address, METADATA_TIMEOUT)?))
}

/// One metadata read through `probe`, answered by the broker at `address`.
/// Fails when another broker answers, since librdkafka picks the broker it
/// asks.
fn metadata_from(
    probe: &BaseConsumer,
    address: &str,
    timeout: Duration,
) -> Result<Metadata, String> {
    let metadata = metadata(probe, timeout)?;
    let answered = metadata.orig_broker_name();
    if !is_at(answered, address) {
        return Err(format!("{answered} answered for {address}"));
    }
    Ok(metadata)
}

/// `topic`'s partitions, in id order, as the broker at each of `addresses`
/// reports them. `None` when one does not answer, does not list the topic, or
/// differs from another. The call takes at most [`METADATA_TIMEOUT`].
pub(crate) fn agreed_states<'a>(
    addresses: impl IntoIterator<Item = &'a str>,
    topic: &str,
) -> Option<Vec<PartitionState>> {
    let deadline = now() + METADATA_TIMEOUT;
    agreed(
        addresses
            .into_iter()
            .map(|address| states_on(address, topic, deadline)),
    )
}

/// The answer every item of `answers` gives, in partition order. Takes no
/// more answers after one that is missing or differs.
fn agreed(
    answers: impl IntoIterator<Item = Option<Vec<PartitionState>>>,
) -> Option<Vec<PartitionState>> {
    let mut answers = answers.into_iter().map(|answer| {
        let mut states = answer?;
        states.sort_unstable_by_key(|p| p.id);
        Some(states)
    });
    let first = answers.next()??;
    answers
        .all(|answer| answer.as_ref() == Some(&first))
        .then_some(first)
}

/// `topic`'s partitions as the broker at `address` reports them. Reads until
/// that broker answers or `deadline` passes.
fn states_on(address: &str, topic: &str, deadline: Instant) -> Option<Vec<PartitionState>> {
    let left = || deadline.saturating_duration_since(now());
    let mut states = None;
    crate::started::wait(
        &format!("partitions of {topic} on {address}"),
        left(),
        // A new client each time, as in `wait_listed`.
        || {
            let metadata = metadata_from(&metadata_probe(address)?, address, left())?;
            states = partitions_of(&metadata, topic);
            Ok(())
        },
        || None,
    )
    .ok()?;
    states
}

/// The partitions `metadata` lists for `topic`, or `None` when it lists none.
fn partitions_of(metadata: &Metadata, topic: &str) -> Option<Vec<PartitionState>> {
    let listed = metadata.topics().iter().find(|t| t.name() == topic)?;
    let states: Vec<PartitionState> = listed
        .partitions()
        .iter()
        .map(|p| PartitionState {
            id: p.id(),
            leader: p.leader(),
            in_sync: p.isr().len(),
        })
        .collect();
    (!states.is_empty()).then_some(states)
}

/// Whether the broker librdkafka calls `name` is the one at `address`. The
/// name is the address, a slash, and the broker's id or `bootstrap`.
fn is_at(name: &str, address: &str) -> bool {
    name.rsplit_once('/').is_some_and(|(at, _)| at == address)
}

/// One metadata read of the whole cluster.
fn metadata(probe: &BaseConsumer, timeout: Duration) -> Result<Metadata, String> {
    probe
        .fetch_metadata(None, timeout)
        .map_err(|e| e.to_string())
}

/// Every topic `metadata` lists.
fn topics_of(metadata: &Metadata) -> Vec<Listed> {
    metadata
        .topics()
        .iter()
        .map(|t| Listed {
            name: t.name().to_owned(),
            error: t.error().map(|e| RDKafkaErrorCode::from(e).to_string()),
            partitions: t.partitions().len(),
        })
        .collect()
}

/// Whether `read` lists each `(name, partitions)` of `wanted` with no error
/// and at least that many partitions. A failed read lists nothing yet.
fn listed(read: Result<Vec<Listed>, String>, wanted: &[(&str, usize)]) -> Result<(), String> {
    let topics = read.map_err(metadata_failure)?;
    for &(name, partitions) in wanted {
        let t = usable(&topics, name)?;
        if t.partitions < partitions {
            return Err(format!(
                "metadata lists {} of {name}'s {partitions} partitions",
                t.partitions
            ));
        }
    }
    Ok(())
}

/// `name` as `topics` lists it, when it is listed with no error.
fn usable<'a>(topics: &'a [Listed], name: &str) -> Result<&'a Listed, String> {
    match topics.iter().find(|t| t.name == name) {
        None => Err(format!("metadata does not list {name}")),
        Some(Listed { error: Some(e), .. }) => Err(format!("metadata lists {name} with {e}")),
        Some(t) => Ok(t),
    }
}

/// A failed metadata read, as a listing reports it.
fn metadata_failure(e: String) -> String {
    format!("metadata read: {e}")
}

/// How many partitions one metadata read of at most 5 s through `probe`
/// lists for `topic`, for a caller whose own wait reads again. `None` when
/// the read does not list `topic`, or lists it with an error.
///
/// # Errors
///
/// Fails with the read's error.
pub fn topic_partitions_once(probe: &BaseConsumer, topic: &str) -> Result<Option<usize>, String> {
    let topics = read(probe).map_err(metadata_failure)?;
    Ok(usable(&topics, topic).ok().map(|t| t.partitions))
}

/// A producer on `bootstrap` that gives up on a record after 30 s.
///
/// # Errors
///
/// Fails when librdkafka refuses the settings.
pub fn producer(bootstrap: &str) -> Result<BaseProducer, String> {
    client(bootstrap, PRODUCER)
}

/// A [`producer`] on `bootstrap` initialised for transactions under `id`, with
/// a 600 s transaction timeout. `bound` limits the initialisation.
///
/// # Errors
///
/// Fails when librdkafka refuses the settings, and when initialisation fails
/// or does not finish within `bound`.
pub fn transactional_producer(
    bootstrap: &str,
    id: &str,
    bound: Duration,
) -> Result<BaseProducer, String> {
    let producer: BaseProducer = client(bootstrap, &transactional_settings(id))?;
    producer
        .init_transactions(bound)
        .map_err(|e| format!("initialise transactions for {id}: {e}"))?;
    Ok(producer)
}

/// A transactional producer's settings under `id`.
fn transactional_settings(id: &str) -> Vec<(&str, &str)> {
    let mut settings = [PRODUCER, TRANSACTIONAL].concat();
    settings.push(("transactional.id", id));
    settings
}

/// Hands `record` to `producer`. While the producer's queue is full, it
/// serves delivery reports, which free the queue, and asks again until
/// `deadline`. A test that sends many records passes one deadline for all of
/// them.
///
/// # Errors
///
/// Fails, naming the topic, on any other refusal at once, and with the
/// queue-full error once `deadline` has passed.
pub fn send<C, K, P>(
    producer: &BaseProducer<C>,
    record: BaseRecord<'_, K, P>,
    deadline: Instant,
) -> Result<(), String>
where
    C: ProducerContext<DeliveryOpaque = ()>,
    K: ToBytes + ?Sized,
    P: ToBytes + ?Sized,
{
    send_until(producer, record, || now() >= deadline)
}

/// [`send`], asking `expired` after each full-queue refusal whether to stop.
fn send_until<C, K, P>(
    producer: &BaseProducer<C>,
    mut record: BaseRecord<'_, K, P>,
    mut expired: impl FnMut() -> bool,
) -> Result<(), String>
where
    C: ProducerContext<DeliveryOpaque = ()>,
    K: ToBytes + ?Sized,
    P: ToBytes + ?Sized,
{
    loop {
        match producer.send(record) {
            Ok(()) => return Ok(()),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back))
                if !expired() =>
            {
                producer.poll(DRAIN_EVERY);
                record = back;
            }
            Err((e, back)) => return Err(format!("send to {}: {e}", back.topic)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, PoisonError};

    use rdkafka::ClientContext;
    use rdkafka::admin::TopicReplication;
    use rdkafka::consumer::CommitMode;
    use rdkafka::message::{DeliveryResult, Message as _};
    use rdkafka::producer::DefaultProducerContext;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

    use spate_test::HANG;

    use super::*;

    /// An address nothing listens on.
    const NOWHERE: &str = "127.0.0.1:1";

    fn one_slot<C: ProducerContext>(settings: &[(&str, &str)], context: C) -> BaseProducer<C> {
        let mut all = vec![("queue.buffering.max.messages", "1")];
        all.extend_from_slice(settings);
        config(NOWHERE, &all).build_with(context).unwrap()
    }

    /// Records the payload of each delivery report the producer serves.
    #[derive(Default)]
    struct Reports(Mutex<Vec<Vec<u8>>>);

    impl ClientContext for Reports {}

    impl ProducerContext for Reports {
        type DeliveryOpaque = ();

        fn delivery(&self, report: &DeliveryResult<'_>, (): ()) {
            let (Ok(message) | Err((_, message))) = report;
            // The producer's drop serves reports while a failed test unwinds,
            // where a second panic aborts the run.
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(message.payload().unwrap_or_default().to_vec());
        }
    }

    /// Pins that a client built from `config` leaves OpenSSL's exit handler
    /// unregistered. Every client this module builds starts there.
    #[cfg(feature = "kafka-tls")]
    #[test]
    fn a_client_leaves_openssl_running_through_process_exit() {
        crate::assert_openssl_runs_through_exit(
            "kafka_client::tests::a_client_leaves_openssl_running_through_process_exit",
            || {
                let client: BaseProducer = config(NOWHERE, &[]).build().expect("producer");
                drop(client);
            },
        );
    }

    #[test]
    fn a_refusal_other_than_a_full_queue_returns_without_asking_the_deadline() {
        let producer: BaseProducer = client(NOWHERE, &[("message.max.bytes", "1000")]).unwrap();
        let payload = vec![0_u8; 5000];
        let refused = send_until(
            &producer,
            BaseRecord::<(), _>::to("t").payload(&payload),
            || panic!("the deadline was asked on a refusal other than a full queue"),
        )
        .unwrap_err();
        assert!(refused.starts_with("send to t: "), "{refused}");
        assert!(refused.contains("MessageSizeTooLarge"), "{refused}");
    }

    #[test]
    fn a_full_queue_past_the_deadline_returns_its_error() {
        let producer = one_slot(&[], DefaultProducerContext);
        send(
            &producer,
            BaseRecord::<(), _>::to("t").payload("a"),
            now() + HANG,
        )
        .unwrap();
        let refused =
            send(&producer, BaseRecord::<(), _>::to("t").payload("b"), now()).unwrap_err();
        assert!(refused.contains("QueueFull"), "{refused}");
    }

    #[test]
    fn a_full_queue_is_sent_to_once_a_delivery_report_frees_it() {
        // The first record fails within about a second, and serving its
        // report frees the one slot.
        let producer = one_slot(&[("message.timeout.ms", "1")], Reports::default());
        send(
            &producer,
            BaseRecord::<(), _>::to("t").payload("a"),
            now() + HANG,
        )
        .unwrap();
        let hang = now() + HANG;
        send_until(&producer, BaseRecord::<(), _>::to("t").payload("b"), || {
            now() >= hang
        })
        .unwrap();
        let reports = producer.context().0.lock().unwrap().clone();
        assert_eq!(reports, [b"a"], "the first record's report freed the slot");
        let refused =
            send(&producer, BaseRecord::<(), _>::to("t").payload("c"), now()).unwrap_err();
        assert!(
            refused.contains("QueueFull"),
            "the second record holds the slot: {refused}"
        );
    }

    fn topic(name: &str, error: Option<&str>, partitions: usize) -> Listed {
        Listed {
            name: name.to_owned(),
            error: error.map(str::to_owned),
            partitions,
        }
    }

    #[test]
    fn a_topic_is_listed_once_metadata_holds_every_partition_with_no_error() {
        let wanted = [("a", 2), ("b", 1)];
        let cases = [
            (Err("timed out".to_owned()), Err("metadata read: timed out")),
            (
                Ok(vec![topic("a", None, 2)]),
                Err("metadata does not list b"),
            ),
            (
                Ok(vec![
                    topic("a", None, 2),
                    topic("b", Some("UnknownTopic"), 0),
                ]),
                Err("metadata lists b with UnknownTopic"),
            ),
            (
                Ok(vec![topic("a", None, 1), topic("b", None, 1)]),
                Err("metadata lists 1 of a's 2 partitions"),
            ),
            (Ok(vec![topic("a", None, 2), topic("b", None, 1)]), Ok(())),
        ];
        for (read, want) in cases {
            assert_eq!(listed(read, &wanted), want.map_err(str::to_owned));
        }
    }

    #[test]
    fn a_wait_past_its_deadline_names_the_topics() {
        let failed = wait_listed(NOWHERE, &topic_a(), now()).unwrap_err();
        assert!(
            failed.starts_with("topics a on 127.0.0.1:1 was not ready within"),
            "{failed}"
        );
        assert!(failed.contains("metadata read: "), "{failed}");
    }

    /// Topic `a`, as a test creates it.
    fn topic_a() -> [NewTopic<'static>; 1] {
        [NewTopic::new("a", 1, TopicReplication::Fixed(1))]
    }

    #[test]
    fn a_topic_every_broker_lists_ends_the_wait() {
        let (_holder, brokers) = mock_of(3, "a", 1);
        assert_eq!(wait_listed(&brokers, &topic_a(), now() + HANG), Ok(()));
    }

    /// Regression for #3205.
    #[test]
    fn a_topic_one_broker_does_not_list_keeps_the_wait_going() {
        let (holder, brokers) = mock_of(3, "a", 1);
        let cluster = holder.client().mock_cluster().unwrap();
        cluster.broker_down(3).unwrap();
        let waited = wait_listed(&brokers, &topic_a(), now());
        assert!(waited.is_err(), "broker 3 was not asked");
    }

    #[test]
    fn an_answer_from_another_broker_is_refused() {
        let (_holder, brokers) = mock_with("a", 1);
        let read = read_from(&metadata_probe(&brokers).unwrap(), NOWHERE);
        assert!(read.is_err(), "{read:?}");
    }

    /// librdkafka leaves the scheme out of a broker's name, so no answer is
    /// from the address this wait names.
    #[test]
    fn a_wait_does_not_end_on_an_answer_from_another_address() {
        let (_holder, brokers) = mock_with("a", 1);
        let waited = wait_listed(&format!("plaintext://{brokers}"), &topic_a(), now());
        assert!(waited.is_err(), "the answer was taken");
    }

    /// Regression for #3207.
    #[test]
    fn partition_states_need_an_answer_from_every_broker() {
        let (holder, brokers) = mock_of(3, "a", 2);
        let all: Vec<&str> = brokers.split(',').collect();
        let ids = |addresses: &[&str]| {
            let states = spate_test::wait_for_value(
                HANG,
                "every broker's answer",
                || agreed_states(addresses.iter().copied(), "a"),
                Option::is_some,
            );
            states.unwrap().iter().map(|p| p.id).collect::<Vec<_>>()
        };
        assert_eq!(ids(&all), [0, 1]);

        let cluster = holder.client().mock_cluster().unwrap();
        cluster.broker_down(3).unwrap();
        assert_eq!(ids(&all[..2]), [0, 1]);
        assert_eq!(agreed_states(all, "a"), None, "broker 3 was not asked");
    }

    /// The scheme keeps every answer from matching, as in
    /// [`a_wait_does_not_end_on_an_answer_from_another_address`].
    #[test]
    fn partition_states_from_another_address_are_refused() {
        let (_holder, brokers) = mock_with("a", 1);
        let address = format!("plaintext://{brokers}");
        assert_eq!(agreed_states([address.as_str()], "a"), None);
    }

    /// Partition `id`, led by node `leader`.
    fn led(id: i32, leader: i32) -> PartitionState {
        PartitionState {
            id,
            leader,
            in_sync: 3,
        }
    }

    #[test]
    fn brokers_agree_when_each_gives_the_same_partitions() {
        let before = || Some(vec![led(0, 1), led(1, 2)]);
        let reordered = || Some(vec![led(1, 2), led(0, 1)]);
        let after = || Some(vec![led(0, 3), led(1, 2)]);
        assert_eq!(agreed([before(), before()]), before());
        assert_eq!(agreed([reordered(), before()]), before());
        assert_eq!(agreed([before(), reordered()]), before());
        assert_eq!(agreed([before(), after()]), None);
        assert_eq!(agreed([before(), None]), None);
        assert_eq!(agreed([None, before()]), None);
        assert_eq!(agreed([]), None);
    }

    #[test]
    fn a_missing_answer_leaves_the_other_brokers_unasked() {
        let mut asked = 0;
        let answers = [None, Some(vec![led(0, 1)])];
        assert_eq!(agreed(answers.into_iter().inspect(|_| asked += 1)), None);
        assert_eq!(asked, 1);
    }

    #[test]
    fn a_broker_is_at_the_whole_address_before_the_slash() {
        for (name, at) in [
            ("a:1/bootstrap", true),
            ("a:1/2", true),
            ("b:1/2", false),
            ("a:11/1", false),
            ("a:1", false),
        ] {
            assert_eq!(is_at(name, "a:1"), at, "{name}");
        }
    }

    #[test]
    fn a_transactional_producer_keeps_every_producer_setting() {
        let settings = transactional_settings("tx");
        for setting in [
            ("message.timeout.ms", "30000"),
            ("transaction.timeout.ms", "600000"),
            ("transactional.id", "tx"),
        ] {
            assert!(settings.contains(&setting), "{setting:?} in {settings:?}");
        }
    }

    #[test]
    fn a_metadata_read_cannot_create_a_topic() {
        assert!(METADATA.contains(&("allow.auto.create.topics", "false")));
    }

    #[test]
    fn a_transactional_producer_that_cannot_initialise_returns_the_error() {
        let failed = transactional_producer(NOWHERE, "tx", Duration::from_secs(1))
            .map(drop)
            .unwrap_err();
        assert!(
            failed.starts_with("initialise transactions for tx: "),
            "{failed}"
        );
    }

    /// An answer a broker gives while a group's coordinator moves.
    fn refused() -> KafkaError {
        KafkaError::OffsetFetch(RDKafkaErrorCode::NotCoordinator)
    }

    #[test]
    fn a_read_refused_once_is_read_again() {
        let mut reads = 0;
        let answer = read_again("a read", HANG, |_| {
            reads += 1;
            if reads == 1 { Err(refused()) } else { Ok(7) }
        });
        assert_eq!(answer, Ok(7));
        assert_eq!(reads, 2);
    }

    #[test]
    fn a_read_past_its_bound_names_what_and_the_last_error() {
        let failed =
            read_again::<()>("a read of t", Duration::ZERO, |_| Err(refused())).unwrap_err();
        assert!(
            failed.starts_with("a read of t was not ready within 0ns: "),
            "{failed}"
        );
        assert!(failed.ends_with(&refused().to_string()), "{failed}");
    }

    #[test]
    fn each_request_waits_at_most_ten_seconds_or_the_time_left() {
        let now = now();
        assert_eq!(request_bound(now + HANG, now), READ_EVERY);
        assert_eq!(
            request_bound(now + Duration::from_secs(3), now),
            Duration::from_secs(3)
        );
        assert_eq!(
            request_bound(now, now + Duration::from_secs(1)),
            Duration::ZERO
        );
        let mut handed = None;
        read_again("a read", HANG, |timeout| {
            handed = Some(timeout);
            Ok(())
        })
        .unwrap();
        assert_eq!(handed, Some(READ_EVERY));
    }

    #[test]
    fn a_request_waits_no_longer_than_the_bound() {
        let bound = Duration::from_secs(3);
        let mut handed = None;
        read_again("a read", bound, |timeout| {
            handed = Some(timeout);
            Ok(())
        })
        .unwrap();
        let handed = handed.unwrap();
        assert!(handed > Duration::ZERO && handed <= bound, "{handed:?}");
    }

    /// The answer to a topic request in which the broker refuses `t`, as one
    /// that exists already.
    fn exists() -> KafkaResult<Vec<TopicResult>> {
        Ok(vec![Err((
            "t".to_owned(),
            RDKafkaErrorCode::TopicAlreadyExists,
        ))])
    }

    #[test]
    fn a_topic_request_that_gets_no_answer_is_sent_again() {
        for code in [
            RDKafkaErrorCode::DestroyBroker,
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::OperationTimedOut,
        ] {
            let mut sent = 0;
            let created = create_with(HANG, |_| {
                sent += 1;
                if sent == 1 {
                    Err(KafkaError::AdminOp(code))
                } else {
                    Ok(vec![Ok("t".to_owned())])
                }
            });
            assert_eq!(created, Ok(()), "{code:?}");
            assert_eq!(sent, 2, "{code:?}");
        }
    }

    #[test]
    fn an_existing_topic_passes_only_after_a_lost_answer() {
        assert_eq!(
            create_with(HANG, |_| exists()),
            Err(format!(
                "create topic t: {}",
                RDKafkaErrorCode::TopicAlreadyExists
            ))
        );
        let mut lost = false;
        let created = create_with(HANG, |_| {
            if std::mem::replace(&mut lost, true) {
                exists()
            } else {
                Err(KafkaError::AdminOp(RDKafkaErrorCode::DestroyBroker))
            }
        });
        assert_eq!(created, Ok(()));
    }

    #[test]
    fn a_topic_request_the_broker_refuses_is_sent_once() {
        let denied = KafkaError::AdminOp(RDKafkaErrorCode::ClusterAuthorizationFailed);
        let mut sent = 0;
        let failed = create_with(HANG, |_| {
            sent += 1;
            Err(denied.clone())
        });
        assert_eq!(failed, Err(format!("create topics: {denied}")));
        assert_eq!(sent, 1);
    }

    #[test]
    fn a_topic_request_never_answered_ends_at_its_bound() {
        let lost = KafkaError::AdminOp(RDKafkaErrorCode::DestroyBroker);
        let failed = create_with(Duration::ZERO, |_| Err(lost.clone())).unwrap_err();
        assert!(
            failed.starts_with("the request to create topics was not ready within 0ns: "),
            "{failed}"
        );
        assert!(failed.ends_with(&lost.to_string()), "{failed}");
    }

    #[test]
    fn a_topic_request_waits_at_most_ten_seconds() {
        let mut handed = None;
        create_with(HANG, |timeout| {
            handed = Some(timeout);
            Ok(Vec::new())
        })
        .unwrap();
        assert_eq!(handed, Some(READ_EVERY));
    }

    #[test]
    fn the_list_names_each_partition_of_the_topic() {
        let list = partition_list("t", 3);
        let named: Vec<(String, i32)> = list
            .elements()
            .iter()
            .map(|e| (e.topic().to_owned(), e.partition()))
            .collect();
        assert_eq!(
            named,
            [
                ("t".to_owned(), 0),
                ("t".to_owned(), 1),
                ("t".to_owned(), 2)
            ]
        );
    }

    #[test]
    fn no_commit_reads_as_invalid() {
        let mut list = partition_list("t", 1);
        list.add_partition_offset("t", 1, Offset::Offset(5))
            .unwrap();
        assert_eq!(offsets(&list), [Offset::Invalid, Offset::Offset(5)]);
    }

    /// A client that holds a mock cluster of one broker, with `topic` of
    /// `partitions` partitions on it, and the cluster's bootstrap address.
    fn mock_with(topic: &str, partitions: i32) -> (BaseProducer, String) {
        mock_of(1, topic, partitions)
    }

    /// [`mock_with`], with a mock cluster of `nodes` brokers.
    fn mock_of(nodes: i32, topic: &str, partitions: i32) -> (BaseProducer, String) {
        let nodes = nodes.to_string();
        let holder: BaseProducer = client("", &[("test.mock.num.brokers", &nodes)]).unwrap();
        let brokers = {
            let cluster = holder.client().mock_cluster().unwrap();
            cluster.create_topic(topic, partitions, 1).unwrap();
            cluster.bootstrap_servers()
        };
        (holder, brokers)
    }

    #[test]
    fn a_committed_read_refused_once_returns_the_refusal_then_the_offset() {
        let (holder, brokers) = mock_with("units", 1);
        let reader = consumer(&brokers, &[("group.id", "once")]).unwrap();
        let mut at = TopicPartitionList::new();
        at.add_partition_offset("units", 0, Offset::Offset(3))
            .unwrap();
        reader.commit(&at, CommitMode::Sync).unwrap();
        // librdkafka answers a refused OffsetFetch with its error, unretried.
        holder.client().mock_cluster().unwrap().request_errors(
            RDKafkaApiKey::OffsetFetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
        );
        let refused = committed_offsets_once(&reader, "units", 1).unwrap_err();
        assert!(
            refused.starts_with("a committed-offset read of units: "),
            "{refused}"
        );
        assert!(refused.contains("GroupAuthorizationFailed"), "{refused}");
        assert_eq!(
            committed_offsets_once(&reader, "units", 1),
            Ok(vec![Offset::Offset(3)])
        );
    }

    #[test]
    fn a_read_again_answers_past_a_refusal_with_the_offset_and_the_high_mark() {
        let (holder, brokers) = mock_with("units", 1);
        let producer = producer(&brokers).unwrap();
        for payload in ["one", "two"] {
            send(
                &producer,
                BaseRecord::<(), _>::to("units")
                    .partition(0)
                    .payload(payload),
                now() + HANG,
            )
            .unwrap();
        }
        producer.flush(HANG).unwrap();
        let reader = consumer(&brokers, &[("group.id", "again")]).unwrap();
        let mut at = TopicPartitionList::new();
        at.add_partition_offset("units", 0, Offset::Offset(3))
            .unwrap();
        reader.commit(&at, CommitMode::Sync).unwrap();
        holder.client().mock_cluster().unwrap().request_errors(
            RDKafkaApiKey::OffsetFetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
        );
        assert_eq!(
            committed_offsets(&reader, "units", 1, HANG),
            Ok(vec![Offset::Offset(3)])
        );
        assert_eq!(high_watermark(&reader, "units", 0, HANG), Ok(2));
    }

    #[test]
    fn a_read_again_answers_once_a_leaderless_partition_has_a_leader() {
        let (holder, brokers) = mock_with("units", 1);
        let cluster = holder.client().mock_cluster().unwrap();
        cluster.partition_leader("units", 0, None).unwrap();
        let reader = consumer(&brokers, &[]).unwrap();
        let leaderless = high_watermark_once(&reader, "units", 0).unwrap_err();
        assert!(leaderless.contains("UnknownPartition"), "{leaderless}");
        cluster.partition_leader("units", 0, Some(1)).unwrap();
        assert_eq!(high_watermark(&reader, "units", 0, HANG), Ok(0));
    }

    #[test]
    fn a_watermark_read_returns_the_high_mark_or_the_error() {
        let (_holder, brokers) = mock_with("units", 1);
        let producer = producer(&brokers).unwrap();
        send(
            &producer,
            BaseRecord::<(), _>::to("units").partition(0).payload("one"),
            now() + HANG,
        )
        .unwrap();
        producer.flush(HANG).unwrap();
        let reader = consumer(&brokers, &[]).unwrap();
        assert_eq!(high_watermark_once(&reader, "units", 0), Ok(1));
        let missing = high_watermark_once(&reader, "units", 5).unwrap_err();
        assert!(
            missing.starts_with("a watermark read of units/5: "),
            "{missing}"
        );
    }

    #[test]
    fn a_topic_is_counted_by_its_partitions_once_listed() {
        let (_holder, brokers) = mock_with("units", 2);
        let probe = consumer(&brokers, &[]).unwrap();
        assert_eq!(topic_partitions_once(&probe, "units"), Ok(Some(2)));
        assert_eq!(topic_partitions_once(&probe, "never-created"), Ok(None));
    }
}
