//! Smoke tests for the container helpers, against the images `ci/` pins.
//!
//! Ignored by default; run with Docker available:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-test-support --all-features \
//!   --locked --run-ignored ignored-only
//! ```

use std::time::{Duration, Instant};

use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore as _, ObjectStoreExt as _, PutPayload};
use rdkafka::Message as _;
use rdkafka::admin::{NewTopic, TopicReplication};
use rdkafka::consumer::Consumer as _;
use rdkafka::producer::{BaseRecord, Producer as _};
use spate_test::{HANG, wait_for_value};
use spate_test_support::{
    ElasticMq, KafkaBroker, Received, S3Store, SingleBroker, Store, consumer, create_topics,
    docker_name, producer, send,
};

/// A bucket created through the helper takes a signed put, get, list and
/// delete, and a put at a raw key that reads back. The `store:` options name
/// the store's endpoint, and the container joins the network it was given. A
/// store that takes its Kafka target through a topic, started without one,
/// refuses a bucket's notification configuration naming `start_notifying`,
/// and Garage refuses one, and refuses to start notifying, naming
/// notifications. A store started without throttling refuses to limit a
/// bucket, naming `start_throttling`, and Garage refuses to limit one or to
/// start throttling, naming its missing request limit.
#[test]
#[ignore = "requires Docker"]
fn s3_store_round_trips_an_object() {
    let network = docker_name("spate-test-support");
    let s3_store = S3Store::start(Some(&network)).expect("start the S3 store");
    let lane = Store::selected().unwrap().lane();
    assert_eq!(s3_store.store().lane(), lane);
    assert_eq!(
        s3_store.container_name(),
        Some(format!("{network}-{lane}").as_str())
    );
    let joined = std::process::Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}",
        ])
        .arg(s3_store.container_name().unwrap())
        .output()
        .expect("docker inspect");
    assert!(joined.status.success(), "{joined:?}");
    assert!(
        String::from_utf8_lossy(&joined.stdout)
            .split_whitespace()
            .any(|n| n == network),
        "{joined:?}"
    );
    let bucket = docker_name("smoke");
    s3_store.create_bucket(&bucket).expect("create the bucket");
    match s3_store.store() {
        Store::Rustfs => {}
        Store::Rgw => {
            let err = s3_store
                .put_bucket_notification(&bucket)
                .expect_err("a store with no topic refuses");
            assert!(err.contains("start_notifying"), "{err}");
        }
        Store::Garage => {
            let err = s3_store
                .put_bucket_notification(&bucket)
                .expect_err("Garage refuses a notification configuration");
            assert!(err.contains("notifications"), "{err}");
            let err = S3Store::start_notifying("no-such-container", 0, "smoke")
                .expect_err("Garage refuses to start notifying");
            assert!(err.contains("notifications"), "{err}");
            let err = S3Store::start_throttling().expect_err("Garage refuses to start throttling");
            assert!(err.contains("request limit"), "{err}");
        }
    }
    let err = s3_store
        .limit_bucket_reads(&bucket)
        .expect_err("a store started without throttling refuses");
    let reason = match s3_store.store() {
        Store::Rustfs | Store::Rgw => "start_throttling",
        Store::Garage => "request limit",
    };
    assert!(err.contains(reason), "{err}");

    let store = s3_store.client_builder(&bucket).build().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let key = StorePath::from("data/one.ndjson");
        store
            .put(&key, PutPayload::from_static(b"{\"k\":1}\n"))
            .await
            .unwrap();
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        assert_eq!(&body[..], b"{\"k\":1}\n");
        let listed: Vec<String> = store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed, ["data/one.ndjson"]);
        store.delete(&key).await.unwrap();
        let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
        assert!(listed.is_empty(), "{listed:?}");
    });

    s3_store
        .put_raw(&bucket, "raw/two.ndjson", "{\"k\":2}\n")
        .expect("put at a raw key");
    runtime.block_on(async {
        let key = StorePath::from("raw/two.ndjson");
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        assert_eq!(&body[..], b"{\"k\":2}\n");
    });
    let options = s3_store.object_store_yaml();
    assert!(
        options.contains(&format!("endpoint: \"{}\"", s3_store.endpoint())),
        "{options}"
    );
}

/// A record produced to the selected broker on its host listener reads back
/// from the start of a topic created for it.
#[test]
#[ignore = "requires Docker"]
fn kafka_broker_round_trips_a_record() {
    let broker = SingleBroker::start(KafkaBroker::selected()).unwrap_or_else(|e| panic!("{e}"));
    let brokers = broker.bootstrap();

    // Created first, as the suites create theirs: a consumer of a topic only
    // a produce created can read it as unknown, and fail, on Redpanda.
    let topic = NewTopic::new("smoke", 1, TopicReplication::Fixed(1));
    create_topics(brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));

    let producer = producer(brokers).unwrap_or_else(|e| panic!("{e}"));
    #[expect(
        clippy::disallowed_methods,
        reason = "`spate-test-support` does without `spate-core`, which holds `SystemClock`"
    )]
    let deadline = Instant::now() + HANG;
    send(
        &producer,
        BaseRecord::<(), _>::to("smoke").payload("one"),
        deadline,
    )
    .unwrap_or_else(|e| panic!("{e}"));
    producer.flush(HANG).expect("flush");

    let consumer = consumer(
        brokers,
        &[("group.id", "smoke"), ("auto.offset.reset", "earliest")],
    )
    .unwrap_or_else(|e| panic!("{e}"));
    consumer.subscribe(&["smoke"]).expect("subscribe");
    // The record is read as soon as the group assigns. A failed poll counts as
    // no record yet, and the last one is kept for the hang message.
    let mut failed = None;
    let read = wait_for_value(
        HANG,
        "the record on the smoke topic",
        || match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => Ok(m.payload().map(<[u8]>::to_vec)),
            Some(Err(e)) => {
                failed = Some(e);
                Err(failed.clone())
            }
            None => Err(failed.clone()),
        },
        Result::is_ok,
    );
    assert_eq!(read.ok().flatten().as_deref(), Some(&b"one"[..]));
}

/// A topic created a second time is refused with the broker's error for it,
/// on a broker reached at its host port.
#[test]
#[ignore = "requires Docker"]
fn a_topic_created_twice_is_refused_the_second_time() {
    let broker = SingleBroker::start(KafkaBroker::selected()).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(broker.bootstrap(), format!("127.0.0.1:{}", broker.port()));
    let topic = || NewTopic::new("twice", 1, TopicReplication::Fixed(1));
    create_topics(broker.bootstrap(), &[topic()], HANG).unwrap_or_else(|e| panic!("{e}"));
    let again = create_topics(broker.bootstrap(), &[topic()], HANG).unwrap_err();
    assert!(again.starts_with("create topic twice: "), "{again}");
}

/// A message sent to a queue the helper created is received once and, once
/// deleted, leaves the queue empty.
#[test]
#[ignore = "requires Docker"]
fn elasticmq_sends_receives_and_deletes() {
    let elasticmq = ElasticMq::start().expect("start ElasticMQ");
    let queue = elasticmq.create_queue("smoke").unwrap();
    let body = "a & b <c> / #d\r\n";
    elasticmq.send_message(&queue, body).unwrap();

    let received = elasticmq.receive_messages(&queue).unwrap();
    let [
        Received {
            body: got,
            receipt_handle,
        },
    ] = received.as_slice()
    else {
        panic!("one message expected: {received:?}");
    };
    assert_eq!(got, body);
    assert_eq!(elasticmq.approximate_counts(&queue).unwrap(), (0, 1));
    elasticmq.delete_message(&queue, receipt_handle).unwrap();
    assert_eq!(elasticmq.approximate_counts(&queue).unwrap(), (0, 0));
}

/// Two servers asked for one queue name create two different queues, each
/// named for this process, so a request meant for one names no queue on the
/// other. A dead-letter queue is found by its source queue's path.
#[test]
#[ignore = "requires Docker"]
fn elasticmq_queue_names_differ_between_servers() {
    let servers = [(); 2].map(|()| ElasticMq::start().expect("start ElasticMQ"));
    let [a, b] = servers.each_ref().map(|server| {
        let queue = server.create_queue("same").unwrap();
        let dead = server.create_queue("same-dlq").unwrap();
        assert_eq!(dead, format!("{queue}-dlq"));
        queue
    });
    assert_ne!(a, b);
    let process = format!("-{}-", std::process::id());
    for queue in [&a, &b] {
        assert!(queue.contains(&process), "{queue}");
    }
    let [first, second] = &servers;
    first.receive_messages(&a).expect("a queue of its own");
    let refused = second.receive_messages(&a);
    assert!(refused.is_err(), "{refused:?}");
}

/// ElasticMQ counts a message sent with a delay as delayed, neither visible
/// nor in flight, which the SQS feed's end check reads.
#[test]
#[ignore = "requires Docker"]
fn elasticmq_reports_a_delayed_message() {
    let elasticmq = ElasticMq::start().unwrap();
    let queue = elasticmq.create_queue("delayed").unwrap();
    assert_eq!(elasticmq.approximate_delayed(&queue).unwrap(), 0);
    elasticmq
        .send_delayed(&queue, "later", std::time::Duration::from_secs(900))
        .unwrap();
    assert_eq!(elasticmq.approximate_delayed(&queue).unwrap(), 1);
    assert_eq!(elasticmq.approximate_counts(&queue).unwrap(), (0, 0));
}

/// One receive returns every visible message, up to ten.
#[test]
#[ignore = "requires Docker"]
fn elasticmq_one_receive_returns_every_message() {
    let elasticmq = ElasticMq::start().expect("start ElasticMQ");
    let queue = elasticmq.create_queue("several").unwrap();
    for body in ["one", "two", "three"] {
        elasticmq.send_message(&queue, body).unwrap();
    }
    let mut bodies: Vec<String> = elasticmq
        .receive_messages(&queue)
        .unwrap()
        .into_iter()
        .map(|m| m.body)
        .collect();
    bodies.sort();
    assert_eq!(bodies, ["one", "three", "two"]);
}

/// A queue created with a redrive policy reports it, naming its dead-letter
/// queue by ARN, and a deleted queue no longer answers.
#[test]
#[ignore = "requires Docker"]
fn elasticmq_reports_a_redrive_policy() {
    let elasticmq = ElasticMq::start().expect("start ElasticMQ");
    let dead = elasticmq.create_queue("smoke-dlq").unwrap();
    let arn = elasticmq.queue_arn(&dead).unwrap();
    assert!(arn.ends_with("-smoke-dlq"), "{arn}");
    let policy = format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":"5"}}"#);
    let queue = elasticmq
        .create_queue_with_attributes("smoke-src", &[("RedrivePolicy", &policy)])
        .unwrap();
    let reported = elasticmq
        .queue_attribute(&queue, "RedrivePolicy")
        .unwrap()
        .expect("the queue reports its redrive policy");
    assert!(reported.contains(&arn), "{reported}");
    assert!(reported.contains("\"maxReceiveCount\":5"), "{reported}");

    elasticmq.delete_queue(&dead).unwrap();
    assert!(
        elasticmq.queue_arn(&dead).is_err(),
        "a deleted queue answers"
    );
}
