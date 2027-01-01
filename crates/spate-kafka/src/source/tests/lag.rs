use super::*;
use rdkafka::statistics::{Partition, Topic};
use spate_core::metrics::{ComponentLabels, names};
use std::collections::HashMap;

/// Each consumer publishes lag only for its own partitions: the other
/// consumer's snapshot carries the partition too, with the stale
/// figure it last saw, and must not overwrite the owner's.
#[test]
fn lag_comes_from_the_owning_consumer_only() {
    for owner in [0, 1] {
        let component = spate_test::unique_name("source");
        let rendered = spate_test::render_metrics(|| {
            let lanes: [&[(u32, i32)]; 2] = if owner == 0 {
                [&[(0, 0)], &[]]
            } else {
                [&[], &[(0, 0)]]
            };
            let mut source = opened_consumers(test_config(), &lanes);
            source.metrics = Some(Arc::new(SourceMetrics::new(
                &spate_core::metrics::ComponentLabels::new("orders", component.clone(), "kafka"),
            )));
            for (k, member) in source.members.iter().enumerate() {
                let lag = if k == owner { 5 } else { 100 };
                let mut snapshot = parked(&[0]);
                for p in snapshot
                    .topics
                    .get_mut("orders")
                    .unwrap()
                    .partitions
                    .values_mut()
                {
                    p.consumer_lag = lag;
                }
                *member.consumer.context().stats.lock().unwrap() = Some(Box::new(snapshot));
            }
            source.publish_stats().expect("no partition is misplaced");
        });
        let series = format!(
            r#"spate_source_lag_records{{pipeline="orders",component="{component}",component_type="kafka",partition="0"}} 5"#
        );
        assert!(rendered.contains(&series), "owner {owner}:\n{rendered}");
    }
}

/// A partition back on a consumer that committed it during an earlier
/// assignment: librdkafka still measures from that old commit, while
/// the group has since committed the partition to its end.
/// Regression for #1774.
#[test]
fn lag_on_a_returned_partition_is_measured_from_its_assignment_commit() {
    let component = spate_test::unique_name("source");
    let rendered = spate_test::render_metrics(|| {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)]]);
        source.metrics = Some(Arc::new(SourceMetrics::new(
            &spate_core::metrics::ComponentLabels::new("orders", component.clone(), "kafka"),
        )));
        source.members[0]
            .watermarks
            .insert(0, Arc::new(Shared::new(Some(10_000), -1)));
        let mut snapshot = parked(&[0]);
        for p in snapshot
            .topics
            .get_mut("orders")
            .unwrap()
            .partitions
            .values_mut()
        {
            p.committed_offset = 5_000;
            p.hi_offset = 10_000;
            p.ls_offset = 10_000;
            p.consumer_lag = 5_000;
        }
        *source.members[0].consumer.context().stats.lock().unwrap() = Some(Box::new(snapshot));
        source.publish_stats().expect("no partition is misplaced");
    });
    let series = format!(
        r#"spate_source_lag_records{{pipeline="orders",component="{component}",component_type="kafka",partition="0"}} 0"#
    );
    assert!(rendered.contains(&series), "{rendered}");
}

/// A partition that moved from one consumer to another is released
/// from the first consumer's series and kept in the second's.
#[test]
fn the_prune_releases_a_partition_that_moved_between_consumers() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
        for (k, member) in source.members.iter_mut().enumerate() {
            let meter = runtime_meter(MetricRole::Source, "moved", "source");
            member.stats = Some(
                crate::metrics::KafkaConsumerStatsMetrics::for_source_consumer(
                    meter,
                    true,
                    Some(k),
                ),
            );
        }
        let owned = source.members[0].live_partition_ids();
        source.members[0]
            .stats
            .as_mut()
            .unwrap()
            .update(&parked(&[0]), "orders", &owned);

        // Partition 0 moves to consumer 1.
        source.members[0].assignment.clear();
        source.members[1].assignment.insert(LaneId(5), 0);
        let owned = source.members[1].live_partition_ids();
        source.members[1]
            .stats
            .as_mut()
            .unwrap()
            .update(&parked(&[0]), "orders", &owned);
        source.prune_partition_series();
    });
    let rendered = handle.render();
    let std = r#"pipeline="moved",component="source",component_type="kafka""#;
    for (name, held) in [
        ("not_fetching", 1),
        ("fetch_queue_messages", 3),
        ("lag_stored_records", 7),
    ] {
        for (client, value) in [("consumer-0", 0), ("consumer-1", held)] {
            let series = format!(
                r#"spate_kafka_source_partition_{name}{{{std},client="{client}",partition="0"}} {value}"#
            );
            assert!(rendered.contains(&series), "{series}:\n{rendered}");
        }
    }
}

/// The retained set that prunes per-partition metric series must exclude
/// revoked partitions, so the prune can zero the lag they left behind.
#[test]
fn retained_partition_ids_drop_revoked_partitions() {
    let mut source = opened_source(&[(0, 0), (1, 1), (2, 2)]);

    revoke_lanes(&mut source, 0, &[2]);

    let mut kept: Vec<u32> = source
        .retained_partition_ids()
        .iter()
        .map(|p| p.0)
        .collect();
    kept.sort_unstable();
    assert_eq!(kept, vec![0, 1], "revoked partition 2 is not retained");
}

/// The prune reaches the connector's per-partition series as well as the
/// lag family. `publish_stats` follows the live assignment, which an
/// eager revoke empties for every window until the new assignment lands,
/// so this is the only place `partition_not_fetching` is released.
#[test]
fn the_prune_releases_the_connector_partition_series() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let mut source = opened_source(&[(0, 0), (1, 1)]);
        let meter = runtime_meter(MetricRole::Source, "prune", "source");
        source.members[0].stats = Some(crate::metrics::KafkaConsumerStatsMetrics::new(meter, true));
        let stats = parked(&[0, 1]);
        let owned = source.retained_partition_ids();
        source.members[0]
            .stats
            .as_mut()
            .expect("stats metrics")
            .update(&stats, "orders", &owned);

        revoke_lanes(&mut source, 0, &[1]);
        source.prune_partition_series();
    });
    let rendered = handle.render();
    let std = r#"pipeline="prune",component="source",component_type="kafka""#;
    assert!(
        rendered.contains(&format!(
            r#"spate_kafka_source_partition_not_fetching{{{std},partition="1"}} 0"#
        )),
        "the lost partition was not released:\n{rendered}"
    );
    assert!(
        rendered.contains(&format!(
            r#"spate_kafka_source_partition_not_fetching{{{std},partition="0"}} 1"#
        )),
        "the retained partition lost its value:\n{rendered}"
    );
}

/// A snapshot for `orders` in which each partition is stopped.
fn parked(partitions: &[i32]) -> Statistics {
    Statistics {
        topics: std::collections::HashMap::from([(
            "orders".to_owned(),
            rdkafka::statistics::Topic {
                topic: "orders".to_owned(),
                partitions: partitions
                    .iter()
                    .map(|&pid| {
                        (
                            pid,
                            rdkafka::statistics::Partition {
                                partition: pid,
                                fetch_state: "stopped".to_owned(),
                                fetchq_cnt: 3,
                                consumer_lag_stored: 7,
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

/// Run `f` over a `SourceMetrics` whose component name is unique to the
/// call, and return the exposition with the standard label string its
/// series carry.
fn render(f: impl FnOnce(&SourceMetrics)) -> (String, String) {
    let component = spate_test::unique_name("source");
    let std = format!(r#"pipeline="orders",component="{component}",component_type="kafka""#);
    let rendered = spate_test::render_metrics(|| {
        let m = SourceMetrics::new(&ComponentLabels::new("orders", component, "kafka"));
        f(&m);
    });
    (rendered, std)
}

/// `(partition, consumer_lag)` pairs into a snapshot for `orders`.
fn stats(parts: &[(i32, i64)]) -> Statistics {
    Statistics {
        topics: HashMap::from([(
            "orders".to_owned(),
            Topic {
                topic: "orders".to_owned(),
                partitions: parts
                    .iter()
                    .map(|&(pid, consumer_lag)| {
                        (
                            pid,
                            Partition {
                                partition: pid,
                                consumer_lag,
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

/// The regression this pins: a maximally backlogged consumer must publish
/// its backlog, per partition, at full magnitude.
#[test]
fn a_large_backlog_publishes_per_partition_lag() {
    let (rendered, std) = render(|m| {
        publish_lag(
            &stats(&[(0, 150_000_000), (1, 90_000_000)]),
            "orders",
            &[PartitionId(0), PartitionId(1)],
            m,
        );
    });
    assert!(
        rendered.contains(&format!(
            r#"spate_source_lag_records{{{std},partition="0"}} 150000000"#
        )),
        "backlogged partition must report its lag:\n{rendered}"
    );
    assert!(
        rendered.contains(&format!(
            r#"spate_source_lag_records{{{std},partition="1"}} 90000000"#
        )),
        "every owned partition gets its own series:\n{rendered}"
    );
}

/// There is no aggregate series: readers aggregate in the query layer.
/// An unlabeled series sharing this family name would make
/// `sum(spate_source_lag_records)` double-count.
#[test]
fn no_unlabelled_aggregate_series_is_published() {
    let (rendered, _std) = render(|m| {
        publish_lag(
            &stats(&[(0, 17), (1, 4)]),
            "orders",
            &[PartitionId(0), PartitionId(1)],
            m,
        );
    });
    let series = spate_test::metric_series(&rendered, names::SOURCE_LAG_RECORDS, &[]);
    assert!(
        series.iter().all(|s| s.label("partition").is_some()),
        "every lag series must carry a partition label:\n{rendered}"
    );
}

/// `consumer_lag = -1` means "not measured yet", covering the period
/// before the first commit and before the partition leader has
/// answered. Publishing it
/// as `0` would read as "caught up" on exactly the consumer that is
/// most behind.
#[test]
fn unknown_lag_registers_no_series() {
    let (rendered, _std) = render(|m| {
        publish_lag(
            &stats(&[(0, -1), (1, -1)]),
            "orders",
            &[PartitionId(0), PartitionId(1)],
            m,
        );
    });
    assert!(
        !rendered.contains("spate_source_lag_records"),
        "an all-unknown snapshot must publish nothing:\n{rendered}"
    );
}

/// A mixed snapshot publishes the partitions that have a number and
/// stays silent about the rest, rather than dragging the unknown ones
/// to zero.
#[test]
fn mixed_snapshot_publishes_only_known_partitions() {
    let (rendered, std) = render(|m| {
        publish_lag(
            &stats(&[(0, 4_200), (1, -1)]),
            "orders",
            &[PartitionId(0), PartitionId(1)],
            m,
        );
    });
    assert!(rendered.contains(&format!(
        r#"spate_source_lag_records{{{std},partition="0"}} 4200"#
    )));
    assert!(
        !rendered.contains(r#"partition="1""#),
        "unknown partition must be absent:\n{rendered}"
    );
}

/// Once measured, a partition holds its last value through snapshots
/// where librdkafka temporarily reports the lag as unknown (a leader
/// change, say). Dropping to `0` would look like a drain that never
/// happened.
#[test]
fn a_known_partition_holds_its_value_when_lag_goes_unknown() {
    let (rendered, std) = render(|m| {
        publish_lag(&stats(&[(0, 5_000)]), "orders", &[PartitionId(0)], m);
        publish_lag(&stats(&[(0, -1)]), "orders", &[PartitionId(0)], m);
    });
    assert!(
        rendered.contains(&format!(
            r#"spate_source_lag_records{{{std},partition="0"}} 5000"#
        )),
        "last known value is held:\n{rendered}"
    );
}

/// A snapshot for a different topic must not publish anything: the
/// source owns exactly one topic.
#[test]
fn a_snapshot_without_our_topic_publishes_nothing() {
    let (rendered, _std) = render(|m| {
        publish_lag(&stats(&[(0, 900)]), "other-topic", &[PartitionId(0)], m);
    });
    assert!(
        !rendered.contains("spate_source_lag_records"),
        "wrong topic must publish nothing:\n{rendered}"
    );
}

/// A partition that moved to another member must contribute nothing
/// to this member's total, or every reader that sums across
/// partitions double-counts it.
///
/// The exporter has no deletion and no idle timeout is configured, so
/// "contribute nothing" cannot mean "disappear"; the series renders
/// for the life of the process whatever we do with the handle. It
/// means `0`, which is the truth for a partition this member no
/// longer owns. Both halves are asserted: the value is zeroed at the
/// prune, and the ownership filter keeps later snapshots from
/// reviving it.
#[test]
fn revoked_partitions_zero_out_and_stop_updating() {
    let (rendered, std) = render(|m| {
        // Both owned.
        publish_lag(
            &stats(&[(0, 11), (1, 22)]),
            "orders",
            &[PartitionId(0), PartitionId(1)],
            m,
        );
        // Partition 1 is revoked: it leaves the owned set and the
        // prune zeroes it. librdkafka keeps reporting it in the
        // snapshot for a while, so the filter has to hold too.
        m.retain_partitions(&[PartitionId(0)]);
        publish_lag(&stats(&[(0, 33), (1, 44)]), "orders", &[PartitionId(0)], m);
    });
    assert!(rendered.contains(&format!(
        r#"spate_source_lag_records{{{std},partition="0"}} 33"#
    )));
    assert!(
        rendered.contains(&format!(
            r#"spate_source_lag_records{{{std},partition="1"}} 0"#
        )),
        "revoked partition must be zeroed, not left at its last lag:\n{rendered}"
    );
    assert!(
        !rendered.contains(r#"partition="1"} 44"#),
        "revoked partition must not resume updating:\n{rendered}"
    );
}

/// librdkafka's figure for a committed position it does not know.
const UNKNOWN: i64 = -1001;

/// One partition of `orders` with the given statistics offsets.
fn snapshot(
    consumer_lag: i64,
    committed_offset: i64,
    hi_offset: i64,
    ls_offset: i64,
) -> Statistics {
    let partition = Partition {
        partition: 0,
        consumer_lag,
        committed_offset,
        hi_offset,
        ls_offset,
        ..Default::default()
    };
    Statistics {
        topics: HashMap::from([(
            "orders".to_owned(),
            Topic {
                topic: "orders".to_owned(),
                partitions: HashMap::from([(0, partition)]),
                ..Default::default()
            },
        )]),
        ..Default::default()
    }
}

/// Partition 0's lane, started at commit `at`, and whether a batch of
/// it started below that commit.
fn lane(at: Option<i64>, read_below: bool) -> FastMap<i32, Arc<Shared>> {
    let shared = Shared::new(at, -1);
    shared.read_below.store(read_below, Ordering::Relaxed);
    FastMap::from_iter([(0, Arc::new(shared))])
}

fn filled(mut stats: Statistics, lanes: &FastMap<i32, Arc<Shared>>, reads_committed: bool) -> i64 {
    fill_lag(&mut stats, "orders", lanes, reads_committed);
    stats.topics["orders"].partitions[&0].consumer_lag
}

#[test]
fn unknown_lag_is_measured_from_the_assignment_commit() {
    let at = |c| lane(Some(c), false);
    assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 8), &at(3), true), 5);
    assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 8), &at(3), false), 7);
    assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 10), &at(0), true), 10);
    assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 10), &at(10), true), 0);
}

#[test]
fn a_later_librdkafka_commit_keeps_its_figure() {
    assert_eq!(
        filled(snapshot(2, 8, 10, 10), &lane(Some(3), false), true),
        2
    );
}

/// librdkafka's committed position from this consumer's earlier
/// assignment of the partition is measured past. Regression for #1774.
#[test]
fn an_earlier_librdkafka_commit_is_measured_past() {
    assert_eq!(
        filled(snapshot(7, 3, 10, 10), &lane(Some(6), false), true),
        4
    );
}

/// An end below the assignment commit, such as an end librdkafka kept
/// from an earlier assignment, leaves the lag unknown.
#[test]
fn an_assignment_commit_above_the_end_leaves_the_lag_unknown() {
    assert_eq!(
        filled(snapshot(5, 0, 5, 5), &lane(Some(10), false), true),
        -1
    );
}

#[test]
fn a_librdkafka_commit_above_the_end_leaves_the_lag_unknown() {
    assert_eq!(
        filled(snapshot(-1, 12, 10, 10), &lane(Some(3), false), true),
        -1
    );
}

/// Once the lane read below its assignment commit, from the log start,
/// a reset or a truncation, librdkafka's figure stands.
#[test]
fn a_lane_that_read_below_its_commit_keeps_librdkafka_figure() {
    assert_eq!(
        filled(snapshot(4, 6, 10, 10), &lane(Some(8), true), true),
        4
    );
    assert_eq!(
        filled(snapshot(-1, UNKNOWN, 10, 10), &lane(Some(8), true), true),
        -1
    );
}

/// Pins that a negative committed offset leaves the lag unknown, and
/// that the end minus it does not overflow. Regression for #1690.
#[test]
fn a_negative_committed_offset_leaves_the_lag_unknown() {
    assert_eq!(
        filled(
            snapshot(-1, UNKNOWN, i64::MAX, i64::MAX),
            &lane(Some(-500), false),
            false
        ),
        -1
    );
}

/// No lane, no assignment commit, or no end offset yet, leaves the
/// lag unknown.
#[test]
fn nothing_to_measure_from_stays_unknown() {
    let unknown = || snapshot(-1, UNKNOWN, 10, 10);
    assert_eq!(filled(unknown(), &FastMap::default(), true), -1);
    assert_eq!(filled(unknown(), &lane(None, false), true), -1);
    assert_eq!(
        filled(snapshot(-1, UNKNOWN, -1, -1), &lane(Some(3), false), true),
        -1
    );
}
