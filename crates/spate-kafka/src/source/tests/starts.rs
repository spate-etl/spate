use super::*;
use rdkafka::error::KafkaError;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

/// With no time left, `latest` holds the offer, since leaving the start to
/// librdkafka would start the partition at its end. `earliest` leaves it.
#[test]
fn no_budget_leaves_the_offer_held() {
    let (mut source, _clock) = opened_unassigned(latest_config(), 1);
    let offers = [(0, tpl_of(&[0]))];
    let now = source.clock.now();
    assert!(matches!(
        source.read_latest_starts(&offers, now),
        Ok(Err(_))
    ));
    let (mut source, _clock) = opened_unassigned(test_config(), 1);
    let now = source.clock.now();
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        let list = source.start_positions(0, &offers[0].1, now).list;
        assert_eq!(
            list.elements()[0].offset(),
            offers[0].1.elements()[0].offset()
        );
    });
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in ["consumer=0", "no time left", "`orders` partition 0"] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
}

/// An offer of a partition of another topic stops the run under every
/// `auto.offset.reset` and ahead of the assign, which would fetch that
/// topic. Regression for #1779.
#[test]
fn an_offer_on_another_topic_is_fatal() {
    // librdkafka crashes assigning a name past its 512-byte limit.
    let long = "t".repeat(600);
    // `test_config` sets `earliest`.
    let mut on_error = test_config();
    on_error
        .rdkafka
        .insert("auto.offset.reset".to_string(), "error".to_string());
    for (config, topic) in [
        (test_config(), "other"),
        (on_error, "other"),
        (latest_config(), "other"),
        (test_config(), long.as_str()),
    ] {
        let (mut source, _clock) = opened_unassigned(config, 1);
        let mut other = TopicPartitionList::new();
        other.add_partition(topic, 0);
        source.members[0].phase = Phase::Held(other);
        let Err(e) = source.accept_held(false) else {
            panic!("the offer was accepted");
        };
        assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
        assert!(
            e.to_string()
                .contains("a partition of a topic other than `orders`"),
            "{e}"
        );
        let assigned = source.members[0].consumer.assignment().expect("assignment");
        assert_eq!(
            assigned.count(),
            0,
            "the consumer was assigned {assigned:?}"
        );
    }
}

/// An offer on another topic is named as that, where its partition number
/// is also in a peer's offer on the configured topic.
#[test]
fn an_offer_on_another_topic_is_named_beside_a_peer_s_same_partition() {
    let (mut source, _clock) = opened_unassigned(test_config(), 2);
    let mut ours = TopicPartitionList::new();
    ours.add_partition("orders", 0);
    let mut other = TopicPartitionList::new();
    other.add_partition("other", 0);
    source.members[0].phase = Phase::Held(ours);
    source.members[1].phase = Phase::Held(other);
    let Err(e) = source.accept_held(false) else {
        panic!("the offers were accepted");
    };
    assert!(
        e.to_string()
            .contains("a partition of a topic other than `orders`"),
        "{e}"
    );
}

/// An empty offer is answered with no lookup, so a consumer with no
/// partitions never holds an accept under `latest`, whatever the broker
/// answers. The broker here refuses connections.
#[test]
fn an_empty_offer_needs_no_lookup_under_latest() {
    let (mut source, _clock) = opened_unassigned(latest_config(), 1);
    source.members[0].phase = Phase::Held(TopicPartitionList::new());
    assert!(matches!(source.accept_held(false), Ok(SourceEvent::Idle)));
    assert!(source.start_retry_at.is_none());
    assert!(matches!(source.members[0].phase, Phase::Assigned));
}

/// A negative offset in a listing's reply is no start, for the partition
/// to be retried with no error from building the next list.
#[test]
fn a_negative_listing_is_no_start() {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition("orders", 0);
    // SAFETY: the list owns one element. A reply writes the offset straight
    // into it, past the check `set_offset` makes.
    unsafe { (*(*tpl.ptr()).elems).offset = -3 };
    assert!(listed_start(&tpl.elements()[0]).is_err());
}

/// Only a concrete offset that is not negative is a start.
#[test]
fn the_listing_is_read_as_a_start() {
    let elem = |offset: Offset| {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("orders", 0, offset)
            .expect("offset");
        listed_start(&tpl.elements()[0]).ok()
    };
    assert_eq!(elem(Offset::Offset(0)), Some(0));
    assert_eq!(elem(Offset::Offset(5)), Some(5));
    assert_eq!(elem(Offset::End), None);
    assert_eq!(elem(Offset::Invalid), None);
    assert_eq!(start_from(0).ok(), Some(0));
    assert_eq!(start_from(-3).ok(), None);
}

/// The end read and the seek of an accept get what the lookup left of
/// its one bound: a seek with time left gets that time, and none is
/// sent once the bound is spent, which leaves the partition waiting.
#[test]
fn the_end_read_and_the_seek_get_what_the_lookup_left() {
    let secs = Duration::from_secs;
    for (listing_cost, seek) in [(secs(0), Some(secs(6))), (secs(6), None)] {
        let cluster = mock_without_a_group();
        produce_orders(&cluster, 5);
        let (mut source, _clock, recorded) =
            recording(&cluster, "earliest", 1, move |call| match call {
                BrokerCall::Lookup { .. } => secs(4),
                BrokerCall::Listing { .. } => listing_cost,
                _ => Duration::ZERO,
            });
        source.seek_with = Some(Box::new(|list, _| Ok(list)));
        commit_orders(&cluster, &source.config.group_id, 2);
        let until = source.clock.now() + source.lookup_timeout;
        let offers = [(0, tpl_of(&[0]))];
        let starts = source
            .prepare_starts(&offers, until)
            .expect("no fatal")
            .expect("a start");
        assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
        source
            .accept_assignment(0, &offers[0].1, &starts[0], until)
            .expect("accept");
        let mut want = vec![
            BrokerCall::Lookup {
                k: 0,
                budget: secs(10),
            },
            BrokerCall::Listing {
                k: 0,
                budget: secs(6),
            },
        ];
        want.extend(seek.map(|budget| BrokerCall::Seek { k: 0, budget }));
        assert_eq!(calls(&recorded), want);
        assert_eq!(source.members[0].validating.contains(&0), seek.is_none());
    }
}

/// Under `error`, a commit with an epoch is sought with no end read,
/// since the end cannot change its start.
#[test]
fn the_error_policy_seeks_with_no_end_read() {
    let cluster = mock_without_a_group();
    produce_orders(&cluster, 5);
    let (mut source, _clock, recorded) = recording(&cluster, "error", 1, |_| Duration::ZERO);
    commit_orders(&cluster, &source.config.group_id, 2);
    let until = source.clock.now() + source.lookup_timeout;
    let starts = source
        .prepare_starts(&[(0, tpl_of(&[0]))], until)
        .expect("no fatal")
        .expect("a start");
    assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
    assert_eq!(
        calls(&recorded),
        [BrokerCall::Lookup {
            k: 0,
            budget: source.lookup_timeout,
        }]
    );
}

/// Under `latest`, a partition whose commit carries an epoch is sought
/// to its commit when its end cannot be read, by a failed listing or
/// with no time left, and the offers are not retried: only an
/// uncommitted partition needs its end.
#[test]
fn a_committed_partition_is_sought_when_its_end_cannot_be_read() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let secs = Duration::from_secs;
    for (lookup_cost, refused) in [(secs(10), false), (secs(0), true)] {
        let cluster = mock_without_a_group();
        produce_orders(&cluster, 5);
        let (mut source, _clock, recorded) =
            recording(&cluster, "latest", 1, move |call| match call {
                BrokerCall::Lookup { .. } => lookup_cost,
                _ => Duration::ZERO,
            });
        commit_orders(&cluster, &source.config.group_id, 2);
        if refused {
            cluster.request_errors(
                RDKafkaApiKey::ListOffsets,
                &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50],
            );
        }
        let until = source.clock.now() + source.lookup_timeout;
        let mut starts = Vec::new();
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            starts = source
                .prepare_starts(&[(0, tpl_of(&[0]))], until)
                .expect("no fatal")
                .expect("a start, with no retry");
        });
        assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
        let unread: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("reading end offsets failed"))
            .collect();
        assert_eq!(unread.len(), 1, "{lines:#?}");
        assert!(unread[0].contains("consumer=0"), "{}", unread[0]);
        let listed = calls(&recorded)
            .iter()
            .any(|c| matches!(c, BrokerCall::Listing { .. }));
        assert_eq!(listed, refused, "a lookup that took {lookup_cost:?}");
    }
}

/// Produce `n` records to partition 0 of `cluster`'s topic `orders`.
fn produce_orders(cluster: &MockKafka, n: usize) {
    use crate::testutil::raw::{Raw as _, raw_config};
    let producer: rdkafka::producer::BaseProducer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .build()
        .expect("producer");
    for _ in 0..n {
        producer
            .send(
                rdkafka::producer::BaseRecord::<(), _>::to("orders")
                    .partition(0)
                    .payload(&b"r"[..]),
            )
            .expect("enqueue");
    }
    rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
}

/// Commit `offset` on partition 0 of `cluster`'s topic `orders` for
/// `group`.
fn commit_orders(cluster: &MockKafka, group: &str, offset: i64) {
    use crate::testutil::raw::{Raw as _, raw_config};
    let committer: BaseConsumer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", group)
        .build()
        .expect("committer");
    let mut list = TopicPartitionList::new();
    list.add_partition_offset("orders", 0, Offset::Offset(offset))
        .expect("offset");
    committer
        .commit(&list, rdkafka::consumer::CommitMode::Sync)
        .expect("commit");
}

/// One offer per consumer, of the partition with its index.
fn offers() -> Vec<(usize, TopicPartitionList)> {
    (0..CONSUMERS)
        .map(|k| (k, tpl_of(&[i32::try_from(k).expect("partition")])))
        .collect()
}

/// The lookups of one accept under `earliest` share one
/// `crate::client::COMMITTED_LOOKUP_MAX`: once it is spent, the consumers left make
/// none, so a slow coordinator holds the controller thread for one bound
/// whatever the consumer count.
#[test]
fn the_lookups_of_one_accept_share_one_bound() {
    let cluster = mock_without_a_group();
    let (mut source, _clock, recorded) =
        recording(&cluster, "earliest", CONSUMERS, |_| Duration::from_secs(4));
    let starts = source
        .prepare_starts(&offers(), source.clock.now() + source.lookup_timeout)
        .expect("no fatal")
        .expect("earliest leaves a start it cannot read to librdkafka");
    assert_eq!(starts.len(), CONSUMERS);
    let secs = Duration::from_secs;
    assert_eq!(
        calls(&recorded),
        [
            BrokerCall::Lookup {
                k: 0,
                budget: secs(10)
            },
            BrokerCall::Lookup {
                k: 1,
                budget: secs(6)
            },
            BrokerCall::Lookup {
                k: 2,
                budget: secs(2)
            },
        ]
    );
}

/// The accept's bound is a quarter of `max.poll.interval.ms` when that is
/// under the 10 s cap, so the lookups end before librdkafka evicts the
/// member for not polling. Regression for #1529.
#[test]
fn the_lookup_bound_follows_a_short_poll_interval() {
    let cluster = mock_without_a_group();
    let short = [
        ("max.poll.interval.ms", "8000"),
        ("session.timeout.ms", "6000"),
    ];
    let (mut source, _clock, recorded) =
        recording_with(&cluster, "earliest", CONSUMERS, &short, |_| {
            Duration::from_millis(500)
        });
    source
        .prepare_starts(&offers(), source.clock.now() + source.lookup_timeout)
        .expect("no fatal")
        .expect("earliest leaves a start it cannot read to librdkafka");
    let millis = Duration::from_millis;
    assert_eq!(
        calls(&recorded),
        [
            BrokerCall::Lookup {
                k: 0,
                budget: millis(2000)
            },
            BrokerCall::Lookup {
                k: 1,
                budget: millis(1500)
            },
            BrokerCall::Lookup {
                k: 2,
                budget: millis(1000)
            },
            BrokerCall::Lookup {
                k: 3,
                budget: millis(500)
            },
        ]
    );
}

/// Under `latest` the listing gets what the lookup left of the accept's one
/// bound, and none runs once the lookup has spent it all. One consumer
/// reads every offered partition, so one is enough.
#[test]
fn the_listing_gets_what_the_lookup_left() {
    let secs = Duration::from_secs;
    for (spent, listing) in [(7, Some(3)), (10, None)] {
        let cluster = mock_without_a_group();
        let (mut source, _clock, recorded) =
            recording(&cluster, "latest", 1, move |call| match call {
                BrokerCall::Lookup { .. } => secs(spent),
                _ => Duration::ZERO,
            });
        let every = (0..CONSUMERS)
            .map(|p| i32::try_from(p).expect("partition"))
            .collect::<Vec<_>>();
        let read = source
            .prepare_starts(
                &[(0, tpl_of(&every))],
                source.clock.now() + source.lookup_timeout,
            )
            .expect("no fatal");
        let mut want = vec![BrokerCall::Lookup {
            k: 0,
            budget: secs(10),
        }];
        want.extend(listing.map(|left| BrokerCall::Listing {
            k: 0,
            budget: secs(left),
        }));
        assert_eq!(calls(&recorded), want, "a lookup that took {spent} s");
        if listing.is_none() {
            assert_eq!(
                read.err().as_ref().map(SourceError::reason),
                Some("no time left to list end offsets"),
                "the offers are retried"
            );
        }
    }
}

/// The start commits of one accept are all sent before the first wait, and
/// the waits share one `COMMIT_TIMEOUT` of their own, from after the
/// lookups: an accept waits for the slowest answer and not their sum.
#[test]
fn the_start_commits_of_one_accept_wait_together_on_their_own_bound() {
    // Sixteen of these leave every wait a budget, so none goes unanswered
    // and holds the consumers' close.
    const WAIT: Duration = Duration::from_millis(500);
    let cluster = mock_without_a_group();
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN; CONSUMERS],
    );
    let (mut source, clock, recorded) =
        recording(&cluster, "latest", CONSUMERS, |call| match call {
            BrokerCall::CommitWait { .. } => WAIT,
            _ => Duration::ZERO,
        });
    for member in &mut source.members {
        member.generation = Some(0);
    }
    let starts = (0..CONSUMERS)
        .map(|k| {
            let partition = i32::try_from(k).expect("partition");
            let mut to_commit = TopicPartitionList::new();
            to_commit
                .add_partition_offset("orders", partition, Offset::Offset(0))
                .expect("offset");
            Prepared {
                list: tpl_of(&[partition]),
                to_commit,
                seek: TopicPartitionList::new(),
            }
        })
        .collect();
    // The lookups have spent their whole bound.
    clock.advance(crate::client::COMMITTED_LOOKUP_MAX);
    source
        .commit_starts(offers(), starts)
        .expect("an unknown error is retried");
    let sent = (0..CONSUMERS).map(|k| BrokerCall::CommitSent { k });
    let waits = (0..CONSUMERS).map(|k| BrokerCall::CommitWait {
        k,
        budget: COMMIT_TIMEOUT - WAIT * u32::try_from(k).expect("index"),
    });
    assert_eq!(calls(&recorded), sent.chain(waits).collect::<Vec<_>>());
}

fn failed() -> KafkaResult<()> {
    Err(KafkaError::OffsetFetch(
        RDKafkaErrorCode::GroupAuthorizationFailed,
    ))
}

/// A partition whose lookup failed is left to librdkafka, whatever
/// the reset policy, so it cannot start past its committed offset.
#[test]
fn a_failed_lookup_keeps_the_stored_offset() {
    for committed in [Offset::Invalid, Offset::Offset(3)] {
        assert_eq!(
            start_offset(failed(), committed, Offset::End),
            Some(Offset::Stored)
        );
    }
}

#[test]
fn an_uncommitted_partition_takes_the_reset_policy() {
    assert_eq!(
        start_offset(Ok(()), Offset::Invalid, Offset::Beginning),
        Some(Offset::Beginning)
    );
}

#[test]
fn an_uncommitted_partition_under_latest_starts_at_its_end() {
    assert_eq!(
        start_offset(Ok(()), Offset::Invalid, Offset::End),
        Some(Offset::End)
    );
}

#[test]
fn a_committed_offset_is_kept() {
    assert_eq!(start_offset(Ok(()), Offset::Offset(3), Offset::End), None);
}
