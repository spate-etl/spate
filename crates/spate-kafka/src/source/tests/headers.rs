use super::*;

/// A mock cluster whose topic `t` holds one record, carrying `headers`
/// when given.
fn mock_with_headers(headers: Option<rdkafka::message::OwnedHeaders>) -> MockKafka {
    let cluster = MockKafka::new();
    cluster.create_topic("t", 1, 1).expect("create topic");
    use crate::testutil::raw::{Raw as _, raw_config};
    let producer: rdkafka::producer::BaseProducer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .build()
        .expect("producer");
    let mut record = rdkafka::producer::BaseRecord::<(), _>::to("t")
        .partition(0)
        .payload(&b"v"[..]);
    if let Some(headers) = headers {
        record = record.headers(headers);
    }
    producer.send(record).expect("enqueue");
    rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
    cluster
}

/// `pairs` as a produced message's headers, in order.
fn owned_headers(pairs: &[(&str, Option<&[u8]>)]) -> rdkafka::message::OwnedHeaders {
    pairs.iter().fold(
        rdkafka::message::OwnedHeaders::new(),
        |headers, &(key, value)| headers.insert(rdkafka::message::Header { key, value }),
    )
}

/// A source on `cluster`'s topic `t` with `headers` set, opened and
/// assigned.
fn reporting(cluster: &MockKafka, headers: bool) -> (KafkaSource, Vec<KafkaLane>) {
    let mut cfg = mock_config("earliest", &[]);
    cfg.headers = headers;
    assigned_from(cluster, cfg, None)
}

/// Poll `lane` until a batch carries a record, and return what `read`
/// takes from that batch.
fn with_first_batch<T>(
    source: &mut KafkaSource,
    lane: &mut KafkaLane,
    mut read: impl FnMut(&mut crate::lane::KafkaBatch<'_>) -> T,
) -> T {
    let mut got = None;
    spate_test::wait_until(HANG, "a batch with a record", || {
        source
            .poll_events(Duration::from_millis(10))
            .expect("poll_events");
        if let Some(mut batch) = lane
            .poll(64, Duration::from_millis(100))
            .expect("lane poll")
            && batch.messages() > 0
        {
            got = Some(read(&mut batch));
            return true;
        }
        false
    });
    got.expect("a batch with a record")
}

/// Each header `attributes` reports, as owned bytes.
fn headers_of(attributes: &spate_core::record::Attributes<'_>) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    attributes
        .headers()
        .map(|h| (h.name.to_vec(), h.value.map(<[u8]>::to_vec)))
        .collect()
}

/// The headers the payload tests produce: a repeated name, a null value
/// and an empty one.
const PRODUCED: [(&str, Option<&[u8]>); 4] = [
    ("a", Some(b"1")),
    ("b", None),
    ("a", Some(b"2")),
    ("c", Some(b"")),
];

/// With headers on, a payload reports its message's headers in the
/// order produced, repeats included, a null value apart from an empty
/// one, and its topic.
#[test]
fn headers_and_topic_reach_the_payload() {
    let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
    let (mut source, mut lanes) = reporting(&cluster, true);
    let (headers, last_a, topic) = with_first_batch(&mut source, &mut lanes[0], |batch| {
        let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
        (
            headers_of(&payload.attributes),
            payload
                .attributes
                .last("a")
                .and_then(|h| h.value)
                .map(<[u8]>::to_vec),
            payload.attributes.topic().map(str::to_owned),
        )
    });
    assert_eq!(
        headers,
        [
            (b"a".to_vec(), Some(b"1".to_vec())),
            (b"b".to_vec(), None),
            (b"a".to_vec(), Some(b"2".to_vec())),
            (b"c".to_vec(), Some(Vec::new())),
        ]
    );
    assert_eq!(last_a, Some(b"2".to_vec()));
    assert_eq!(topic.as_deref(), Some("t"));
}

/// With the default config a payload reports its topic and no headers,
/// and copying its attributes reads no message's header block.
#[test]
fn headers_are_off_by_default() {
    let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
    let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
    let (copy, reads) = with_first_batch(&mut source, &mut lanes[0], |batch| {
        let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
        let copy = spate_core::record::OwnedAttributes::from(payload.attributes);
        (copy, batch.header_reads())
    });
    assert_eq!(
        copy,
        spate_core::record::OwnedAttributes::new().with_topic("t")
    );
    assert_eq!(reads, 0);
}

/// A message with no headers reports none, and its topic.
#[test]
fn a_message_with_no_headers_reports_its_topic() {
    let cluster = mock_with_headers(None);
    let (mut source, mut lanes) = reporting(&cluster, true);
    let (headers, topic) = with_first_batch(&mut source, &mut lanes[0], |batch| {
        let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
        (
            headers_of(&payload.attributes),
            payload.attributes.topic().map(str::to_owned),
        )
    });
    assert_eq!(headers, []);
    assert_eq!(topic.as_deref(), Some("t"));
}

/// A message whose header list librdkafka cannot give is asked once,
/// however often its headers are read.
#[test]
fn a_missing_header_block_is_asked_for_once() {
    let cluster = mock_with_headers(None);
    let (mut source, mut lanes) = reporting(&cluster, true);
    let reads = with_first_batch(&mut source, &mut lanes[0], |batch| {
        let held = batch.held(0);
        assert_eq!(held.header_count(), 0);
        assert_eq!(held.header(0), None);
        assert_eq!(held.header_count(), 0);
        batch.header_reads()
    });
    assert_eq!(reads, 1);
}

/// An index at or past the header count reads nothing, including one
/// that librdkafka's cast to `int` would wrap onto a header.
#[test]
fn a_header_index_past_the_count_is_none() {
    let two: [(&str, Option<&[u8]>); 2] = [("a", Some(b"1")), ("b", Some(b"2"))];
    let cluster = mock_with_headers(Some(owned_headers(&two)));
    let (mut source, mut lanes) = reporting(&cluster, true);
    with_first_batch(&mut source, &mut lanes[0], |batch| {
        let held = batch.held(0);
        assert_eq!(held.header(1).map(|h| h.name), Some(&b"b"[..]));
        assert_eq!(held.header(2), None);
        #[cfg(target_pointer_width = "64")]
        assert_eq!(held.header((1 << 32) + 1), None);
        assert_eq!(held.header(usize::MAX), None);
    });
}

/// One payload's headers read from several threads at once all agree.
#[test]
fn headers_read_from_several_threads_agree() {
    let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
    let (mut source, mut lanes) = reporting(&cluster, true);
    let reads = with_first_batch(&mut source, &mut lanes[0], |batch| {
        let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
        let attributes = payload.attributes;
        std::thread::scope(|scope| {
            let readers: Vec<_> = (0..4)
                .map(|_| scope.spawn(move || headers_of(&attributes)))
                .collect();
            readers
                .into_iter()
                .map(|reader| reader.join().expect("reader"))
                .collect::<Vec<_>>()
        })
    });
    assert!(
        reads
            .iter()
            .all(|read| read.len() == PRODUCED.len() && *read == reads[0])
    );
}

/// A lane dropped while it holds messages whose headers were read
/// closes cleanly, and so does its source.
#[test]
fn a_lane_dropped_with_parsed_headers_closes_cleanly() {
    let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
    let (mut source, mut lanes) = reporting(&cluster, true);
    let read = with_first_batch(&mut source, &mut lanes[0], |batch| {
        let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
        headers_of(&payload.attributes).len()
    });
    assert_eq!(read, PRODUCED.len());
    drop(lanes);
    drop(source);
}
