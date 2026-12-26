//! `read_kept` on the librdkafka mock cluster: how many values each `Take`
//! keeps, and what `keep` filters.

use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::message::Message as _;
use rdkafka::producer::{BaseRecord, Producer as _};
use spate_test::{HANG, unique_name};
use spate_test_kafka_read::{Take, read_kept};
use spate_test_support::{consumer, from_start, producer, send};
use std::time::Instant;

/// A mock cluster that holds `one`, `two` and `three` on partition 0 of
/// `topic` as one batch, and a reader assigned that partition from its start.
/// The holder keeps the cluster alive.
///
/// While the partition has no leader the producer only queues, and librdkafka
/// sends a partition's queue as one batch once a leader appears. The mock
/// answers a Fetch with whole batches, so the reader's queue receives all
/// three at once.
fn three_in_one_batch() -> (BaseConsumer, BaseConsumer) {
    let holder = consumer("", &[("test.mock.num.brokers", "1")]).unwrap();
    let topic = "records";
    let brokers = {
        let cluster = holder.client().mock_cluster().unwrap();
        cluster.create_topic(topic, 1, 1).unwrap();
        cluster.partition_leader(topic, 0, None).unwrap();
        cluster.bootstrap_servers()
    };
    let writer = producer(&brokers).unwrap();
    for payload in ["one", "two", "three"] {
        #[expect(
            clippy::disallowed_methods,
            reason = "this crate does without `spate-core`, which holds `SystemClock`"
        )]
        let deadline = Instant::now() + HANG;
        send(
            &writer,
            BaseRecord::<(), _>::to(topic).partition(0).payload(payload),
            deadline,
        )
        .unwrap();
    }
    holder
        .client()
        .mock_cluster()
        .unwrap()
        .partition_leader(topic, 0, Some(1))
        .unwrap();
    writer.flush(HANG).unwrap();
    let group = unique_name("read");
    let reader = from_start(&brokers, topic, &[0], &[("group.id", &group)]).unwrap();
    (holder, reader)
}

/// The payload of `message` as text.
fn payload(message: &rdkafka::message::BorrowedMessage<'_>) -> Option<String> {
    message
        .payload()
        .map(|bytes| String::from_utf8(bytes.to_vec()).unwrap())
}

#[test]
fn exactly_stops_at_the_count_with_more_ready() {
    let (_holder, reader) = three_in_one_batch();
    let read = read_kept(&reader, Take::Exactly(2), "two records", payload);
    assert_eq!(read, ["one", "two"]);
}

#[test]
fn at_least_keeps_every_record_already_ready() {
    let (_holder, reader) = three_in_one_batch();
    let read = read_kept(&reader, Take::AtLeast(2), "two records", payload);
    assert_eq!(read, ["one", "two", "three"]);
}

#[test]
fn a_message_keep_refuses_does_not_count() {
    let (_holder, reader) = three_in_one_batch();
    let read = read_kept(&reader, Take::Exactly(2), "two kept records", |message| {
        payload(message).filter(|text| text != "one")
    });
    assert_eq!(read, ["two", "three"]);
}
