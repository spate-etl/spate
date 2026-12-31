use super::*;

const GET_RETRIES: &str = "spate_s3_source_get_retries_total";

/// Pins that `get_retries_total` counts only the GET attempts made beyond
/// the first, also when a lane drops during its fetcher's backoff.
#[test]
fn a_lane_dropped_during_backoff_counts_no_retry() {
    use std::sync::atomic::{AtomicU32, Ordering};
    static GETS: AtomicU32 = AtomicU32::new(0);
    fn failing_get(
        _: &object_store::path::Path,
    ) -> Option<object_store::Result<object_store::GetResult>> {
        GETS.fetch_add(1, Ordering::SeqCst);
        Some(Err(object_store::Error::Generic {
            store: "test",
            source: "injected get failure".into(),
        }))
    }
    let gets = || GETS.load(Ordering::SeqCst);

    let pipeline = unique_name("retries");
    let rendered = render_local(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let (mut reader, script, _idle_rt) = reader();
        reader.parts.metrics = Some(source_metrics(pipeline.clone(), "src"));
        reader.parts.store = Arc::new(testutil::HookStore {
            get: Some(failing_get),
            ..testutil::HookStore::default()
        });
        reader.parts.handle = rt.handle().clone();
        reader.parts.retry_base = Duration::from_secs(1);
        script.deliver(descriptor_unit(0));
        start(&mut reader);
        let lanes = lanes_added(poll(&mut reader));
        assert_eq!(lanes.len(), 1);
        rt.block_on(async {
            spate_test::yield_until(spate_test::HANG, "the fetcher's first GET", || gets() > 0)
                .await;
            // Into the backoff that follows the failed GET.
            tokio::time::sleep(Duration::from_millis(1)).await;
            drop(lanes);
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
    });
    assert_eq!(gets(), 1, "one GET was made");
    let retries = metric_value(&rendered, GET_RETRIES, &[("pipeline", pipeline.as_str())])
        .expect("the counter is registered");
    assert_eq!(
        retries,
        f64::from(gets() - 1),
        "get_retries_total against the GET attempts beyond the first"
    );
}

/// Pins that a range lane released while it reads, on a poisoned
/// sibling or on `Gone`, takes its `remaining_objects` count back once
/// when it finishes its range before its drain barrier trips.
#[test]
fn a_released_range_finishing_before_its_barrier_settles_the_gauge_once() {
    use object_store::{ObjectStoreExt as _, PutPayload, path::Path};
    let run = |poison_sibling: bool| {
        let pipeline = unique_name("reader");
        let rendered = render_local(|| {
            let metrics = source_metrics(pipeline.clone(), "src");
            // The lane's fetcher has to run while the test polls the lane.
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let store = object_store::memory::InMemory::new();
            let body = b"line\n".repeat(40);
            let size = body.len() as u64;
            let put = rt
                .block_on(store.put(&Path::from("data/a.ndjson"), PutPayload::from(body)))
                .unwrap();
            let parts = LaneParts {
                store: Arc::new(store),
                handle: rt.handle().clone(),
                clock: Arc::new(SystemClock),
                issuer: Checkpointer::new().handle(),
                make_framer: Arc::new(testutil::ndjson_framer),
                packing: Packing {
                    target_bytes: TARGET,
                    compression: ObjectCompression::Auto,
                    delimiter: Some(b'\n'),
                },
                chunk_bytes: 1 << 16,
                range_bytes: 1 << 16,
                retry_base: Duration::from_millis(1),
                metrics: Some(metrics),
                re_enqueue_cap: DEFAULT_RE_ENQUEUE_CAP,
            };
            let (feed, script) = scripted_feed();
            let mut reader =
                UnitReader::new(Arc::new(feed), parts, scope(), NonZeroUsize::new(4), None);
            let object = DescriptorObject {
                key: "data/a.ndjson".into(),
                size,
                etag: put.e_tag.clone(),
                last_modified_ms: 1,
            };
            let receipt = script.deliver(Unit::new(
                "a",
                SplitDescriptor::new(vec![object]).encode().unwrap(),
            ));
            start(&mut reader);
            let mut lanes = lanes_added(poll(&mut reader));
            assert_eq!(lanes.len(), 2, "two ranges");
            let tracker = Arc::clone(&reader.lanes[&lanes[1].partition()].tracker);
            if poison_sibling {
                reader
                    .poison_tx
                    .send(PoisonReport {
                        partition: PartitionId(lanes[0].partition().0),
                        kind: PoisonKind::NotFound,
                        reason: "gone".into(),
                        overwrite: None,
                    })
                    .unwrap();
            } else {
                script.dead_letter(receipt);
            }
            assert_eq!(lanes_revoked(poll(&mut reader)).len(), 2);
            spate_test::wait_until(
                spate_test::HANG,
                "the released range reaches its end of input",
                || {
                    let _ = lanes[1].poll(1024, Duration::from_millis(10));
                    tracker.terminal().is_some()
                },
            );
        });
        remaining_objects(&rendered, &pipeline)
    };
    assert_eq!(run(true), 0.0, "a poisoned sibling");
    assert_eq!(run(false), 0.0, "a unit answered Gone");
}

/// Pins that a unit handed back with its ranges in flight counts no
/// object failure, is never acknowledged once its lanes end, and takes
/// its lanes' counts back from `remaining_objects`.
#[test]
fn a_handed_back_unit_counts_no_object_failure() {
    let run = |hand_back: bool| {
        let pipeline = unique_name("reader");
        let rendered = render_local(|| {
            let metrics = source_metrics(pipeline.clone(), "src");
            let (feed, script) = scripted_feed();
            script.hand_back_on_stop();
            let (mut reader, _rt) = reader_over(Arc::new(feed), Some(2), Some(metrics));
            script.deliver(ranged_unit("a", 2));
            start(&mut reader);
            let lanes = partitions(&lanes_added(poll(&mut reader)));
            let trackers: Vec<Arc<SplitTracker>> = lanes
                .iter()
                .map(|p| Arc::clone(&reader.lanes[p].tracker))
                .collect();
            if hand_back {
                reader.stop_reading().unwrap();
            }
            for (p, tracker) in lanes.iter().zip(&trackers) {
                tracker.set_terminal(3);
                reader.commit(&[(*p, 3)]).unwrap();
            }
            assert!(script.failed().is_empty());
            assert!(script.gone().is_empty());
            assert_eq!(
                script.acknowledged().len(),
                usize::from(!hand_back),
                "acknowledged once its lanes end unless handed back"
            );
        });
        if hand_back {
            for kind in [
                PoisonKind::NotFound,
                PoisonKind::EtagDrift,
                PoisonKind::Undecodable,
                PoisonKind::RetriesExhausted,
            ] {
                assert_eq!(
                    metric_value(
                        &rendered,
                        OBJECTS_FAILED,
                        &[("pipeline", &pipeline), ("reason", kind.reason_label())],
                    ),
                    Some(0.0),
                    "{kind:?}"
                );
            }
        }
        remaining_objects(&rendered, &pipeline)
    };
    assert_eq!(run(true), 0.0, "each handed-back lane takes its count back");
    assert_eq!(run(false), 0.0, "each retired lane takes its count back");
}

/// Pins that a unit read in two ranges counts one object failure per
/// range that reports one, and is failed back to the feed once.
#[test]
fn a_poisoned_range_counts_once_per_report() {
    let pipeline = unique_name("reader");
    let rendered = render_local(|| {
        let metrics = source_metrics(pipeline.clone(), "src");
        let (feed, script) = scripted_feed();
        let (mut reader, _rt) = reader_over(Arc::new(feed), Some(2), Some(metrics));
        script.deliver(ranged_unit("a", 2));
        start(&mut reader);
        let lanes = partitions(&lanes_added(poll(&mut reader)));
        assert_eq!(lanes.len(), 2);
        for p in &lanes {
            report_poison(&reader, *p, PoisonKind::NotFound);
        }
        poll(&mut reader);
        assert_eq!(script.failed().len(), 1);
    });
    assert_eq!(
        metric_value(
            &rendered,
            OBJECTS_FAILED,
            &[("pipeline", &pipeline), ("reason", "not_found")],
        ),
        Some(2.0),
        "{rendered}"
    );
}

/// Pins that each poison kind counts under its own `reason` label. Each
/// kind sends a different number of reports, so two kinds that swap
/// handles or labels move a count to the wrong series.
#[test]
fn each_poison_kind_counts_under_its_own_reason() {
    let kinds = [
        (PoisonKind::NotFound, "not_found", 1),
        (PoisonKind::EtagDrift, "etag_drift", 2),
        (PoisonKind::Undecodable, "undecodable", 3),
        (PoisonKind::RetriesExhausted, "retries_exhausted", 4),
    ];
    let pipeline = unique_name("reader");
    let rendered = render_local(|| {
        let metrics = source_metrics(pipeline.clone(), "src");
        let (feed, script) = scripted_feed();
        let (mut reader, _rt) = reader_over(Arc::new(feed), Some(1), Some(metrics));
        script.deliver(ranged_unit("a", 1));
        start(&mut reader);
        let lanes = partitions(&lanes_added(poll(&mut reader)));
        assert_eq!(lanes.len(), 1);
        for (kind, _, n) in kinds {
            for _ in 0..n {
                report_poison(&reader, lanes[0], kind);
            }
        }
        poll(&mut reader);
        assert_eq!(script.failed().len(), 1);
    });
    for (_, reason, n) in kinds {
        assert_eq!(
            metric_value(
                &rendered,
                OBJECTS_FAILED,
                &[("pipeline", &pipeline), ("reason", reason)],
            ),
            Some(f64::from(n)),
            "{reason}: {rendered}"
        );
    }
}

/// Pins that a notification naming a key that cannot be read under its
/// own name fails its message at decode and counts no object failure
/// under any reason.
#[test]
fn an_unaddressable_notification_key_fails_uncounted() {
    let pipeline = unique_name("reader");
    let rendered = render_local(|| {
        let metrics = source_metrics(pipeline.clone(), "src");
        let (feed, script) = scripted_feed();
        let (mut reader, _rt) = reader_over(Arc::new(feed), None, Some(metrics));
        let receipt = script.deliver(Unit::new(
            "unaddressable",
            pinned_notification(&[("/x.ndjson", 10)], 0),
        ));
        start(&mut reader);
        poll(&mut reader);
        assert_eq!(script.failed().len(), 1);
        assert_eq!(script.failed()[0].0, receipt);
    });
    for reason in [
        "not_found",
        "etag_drift",
        "undecodable",
        "retries_exhausted",
    ] {
        assert_eq!(
            metric_value(
                &rendered,
                OBJECTS_FAILED,
                &[("pipeline", &pipeline), ("reason", reason)],
            ),
            Some(0.0),
            "{reason}: {rendered}"
        );
    }
}

/// Pins that a hand-back takes its lanes' counts out of
/// `remaining_objects` at once, and a kept unit's at its commit.
#[test]
fn a_hand_back_settles_remaining_objects() {
    let run = |commit: bool| {
        let pipeline = unique_name("reader");
        let rendered = render_local(|| {
            let metrics = source_metrics(pipeline.clone(), "src");
            let (feed, script) = scripted_feed();
            script.hand_back_on_stop();
            let (mut reader, _rt) = reader_over(Arc::new(feed), Some(2), Some(metrics));
            script.deliver(descriptor_unit(0));
            script.deliver(descriptor_unit(1));
            start(&mut reader);
            let lanes = partitions(&lanes_added(poll(&mut reader)));
            reader.lanes[&lanes[0]].tracker.set_terminal(5);
            reader.stop_reading().unwrap();
            assert_eq!(script.handed_back().len(), 1);
            if commit {
                reader.commit(&[(lanes[0], 5)]).unwrap();
            }
        });
        remaining_objects(&rendered, &pipeline)
    };
    assert_eq!(run(false), 1.0, "the kept unit's lane");
    assert_eq!(run(true), 0.0);
}

/// Pins that `remaining_objects` counts every object of a lane's unit
/// when the lane opens, and that a hand-back takes back all but the
/// objects the lane finished, whose counts the lane takes back itself.
#[test]
fn remaining_objects_counts_every_member_of_a_lane() {
    // `done` objects framed, then a hand-back when `stop` is set.
    let run = |done: usize, stop: bool| {
        let pipeline = unique_name("reader");
        let rendered = render_local(|| {
            let metrics = source_metrics(pipeline.clone(), "src");
            let lane_metrics = metrics.clone();
            let (feed, script) = scripted_feed();
            script.hand_back_on_stop();
            let (mut reader, _rt) = reader_over(Arc::new(feed), Some(2), Some(metrics));
            script.deliver(multi_member_unit(3));
            start(&mut reader);
            let lanes = partitions(&lanes_added(poll(&mut reader)));
            for _ in 0..done {
                // As the lane does for each object it frames.
                if reader.lanes[&lanes[0]].tracker.object_done() {
                    lane_metrics.remaining_objects_settled(1);
                }
            }
            if stop {
                reader.stop_reading().unwrap();
                assert_eq!(script.handed_back().len(), 1);
            }
        });
        remaining_objects(&rendered, &pipeline)
    };
    assert_eq!(run(0, false), 3.0, "opened");
    assert_eq!(run(1, false), 2.0, "one object framed");
    assert_eq!(run(0, true), 0.0, "handed back unread");
    assert_eq!(run(1, true), 0.0, "handed back after one object");
}
