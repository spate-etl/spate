use super::*;

const OBJECTS_OVERWRITTEN: &str = "spate_s3_source_objects_overwritten_total";

const OVERWRITES_DROPPED: &str = "spate_s3_source_overwrites_dropped_total";

/// The key, ETag and re-enqueue count a published unit's body names.
fn re_enqueued(unit: &Unit) -> (String, Option<String>, u32) {
    let Decoded::Read(cursors) = decode(
        &unit.body,
        &scope(),
        split::Packing {
            target_bytes: u64::MAX,
            compression: ObjectCompression::None,
            delimiter: None,
        },
    ) else {
        panic!("the published unit is not read");
    };
    let part = cursors.into_iter().flatten().next().unwrap();
    let Origin::Notification { re_enqueues, .. } = part.origin else {
        panic!("the published unit is not a notification");
    };
    (
        part.object[0].key.clone(),
        part.object[0].etag.clone(),
        re_enqueues,
    )
}

/// Pins that a unit cut short by an overwrite, whose lane has retired,
/// waits for the feed to confirm its re-enqueue, renewed and never
/// failed, and is acknowledged on the poll after the confirmation.
#[test]
fn a_412_unit_waits_for_its_publish_after_its_records_commit() {
    let (mut reader, script, _rt) = reader();
    script.hold_publishes();
    let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    poll(&mut reader);
    assert_eq!(script.published().len(), 1);
    finish(&mut reader, lanes[0], 3);
    for _ in 0..3 {
        poll(&mut reader);
    }
    assert!(
        script.acknowledged().is_empty(),
        "acknowledged before the publish settled"
    );
    assert!(script.renewed().contains(&receipt));
    script.release_publishes();
    poll(&mut reader);
    assert_eq!(script.acknowledged(), vec![receipt]);
    assert!(script.failed().is_empty());
    assert_eq!(
        re_enqueued(&script.published()[0]),
        ("data/a.ndjson".to_owned(), Some("\"new\"".to_owned()), 1)
    );
    assert_eq!(
        script.published()[0].id,
        "n",
        "the re-enqueue keeps the unit's id"
    );
}

/// Pins that a unit whose re-enqueue the feed confirmed still waits for
/// its lane to retire, and is acknowledged once it does.
#[test]
fn a_412_unit_waits_for_its_records_after_its_publish_is_confirmed() {
    let (mut reader, script, _rt) = reader_holding(1);
    let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    for _ in 0..3 {
        poll(&mut reader);
    }
    assert_eq!(script.published().len(), 1);
    assert!(
        script.acknowledged().is_empty(),
        "acknowledged before its lane retired"
    );
    finish(&mut reader, lanes[0], 3);
    assert_eq!(script.acknowledged(), vec![receipt]);
    assert!(script.failed().is_empty());
}

/// Pins that two ranges of one key that both report the overwrite
/// publish one re-enqueue.
#[test]
fn two_ranges_of_one_key_that_412_publish_once() {
    let (mut reader, script, _rt) = reader();
    let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 2 * TARGET)], 0);
    assert_eq!(lanes.len(), 2);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    report_overwrite(&reader, lanes[1], "a.ndjson", 20);
    poll(&mut reader);
    assert_eq!(script.published().len(), 1);
    finish(&mut reader, lanes[0], 0);
    finish(&mut reader, lanes[1], 2);
    assert_eq!(script.acknowledged(), vec![receipt]);
}

/// Pins that an overwrite drops the key's ranges not yet opened.
#[test]
fn an_overwrite_drops_the_keys_unopened_ranges() {
    let (mut reader, script, _rt) = reader_holding(1);
    let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 3 * TARGET)], 0);
    assert_eq!(lanes.len(), 1);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    poll(&mut reader);
    finish(&mut reader, lanes[0], 2);
    assert_eq!(script.acknowledged(), vec![receipt]);
    assert_eq!(script.published().len(), 1);
}

/// Pins that an overwrite of one record's key leaves the unit's other
/// record read, and that the unit is acknowledged once both settle.
#[test]
fn a_412_on_one_record_leaves_the_other_record_read() {
    let (mut reader, script, _rt) = reader();
    let (receipt, lanes) = open_notification(
        &mut reader,
        &script,
        &[("a.ndjson", 10), ("b.ndjson", 10)],
        0,
    );
    assert_eq!(lanes.len(), 2);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    poll(&mut reader);
    finish(&mut reader, lanes[0], 1);
    assert!(
        script.acknowledged().is_empty(),
        "the other record is unread"
    );
    finish(&mut reader, lanes[1], 4);
    assert_eq!(script.acknowledged(), vec![receipt]);
    assert_eq!(script.published().len(), 1);
}

/// Pins that a poison on another part fails a unit back after an
/// overwrite of one of its keys was re-enqueued.
#[test]
fn a_poison_on_another_part_fails_an_overwritten_unit_back() {
    let (mut reader, script, _rt) = reader();
    let (receipt, lanes) = open_notification(
        &mut reader,
        &script,
        &[("a.ndjson", 10), ("b.ndjson", 10)],
        0,
    );
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    poll(&mut reader);
    reader
        .poison_tx
        .send(PoisonReport {
            partition: PartitionId(lanes[1].0),
            kind: PoisonKind::NotFound,
            reason: "gone".into(),
            overwrite: None,
        })
        .unwrap();
    poll(&mut reader);
    assert_eq!(script.failed().len(), 1);
    assert_eq!(script.failed()[0].0, receipt);
    assert!(script.acknowledged().is_empty());
    assert_eq!(script.published().len(), 1);
}

/// Pins that a re-enqueue the feed refuses, or cannot confirm, fails the
/// unit back with a WARN naming it, never acknowledged.
#[test]
fn a_refused_or_retryable_re_enqueue_fails_the_unit_back() {
    for kind in [FeedErrorKind::Refused, FeedErrorKind::Retryable] {
        let (mut reader, script, _rt) = reader();
        script.refuse_next_publish(kind);
        let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
        report_overwrite(&reader, lanes[0], "a.ndjson", 20);
        let mut revoked = Vec::new();
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            revoked = lanes_revoked(poll(&mut reader));
        });
        assert_eq!(revoked, [LaneId(lanes[0].0)], "{kind:?}");
        assert!(
            lines
                .iter()
                .any(|l| l.contains("did not store the re-enqueue") && l.contains("unit=n")),
            "{lines:#?}"
        );
        assert_eq!(script.failed().len(), 1, "{kind:?}");
        assert_eq!(script.failed()[0].0, receipt, "{kind:?}");
        assert!(script.acknowledged().is_empty(), "{kind:?}");
    }
}

/// Pins that a re-enqueue the feed answers `Fatal` fails the reader.
#[test]
fn a_fatal_re_enqueue_stops_the_reader() {
    let (mut reader, script, _rt) = reader();
    script.refuse_next_publish(FeedErrorKind::Fatal);
    let (_, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    let e = reader.poll_events(Duration::ZERO).unwrap_err();
    assert!(
        e.to_string()
            .contains("re-enqueueing an overwritten object"),
        "{e}"
    );
}

/// Pins that a re-enqueue confirmed after the feed delivered its unit
/// again acknowledges nothing, and the reader keeps polling.
#[test]
fn a_re_enqueue_confirmed_after_its_unit_lapsed_acknowledges_nothing() {
    let (mut reader, script, _rt) = reader_holding(1);
    script.hold_publishes();
    let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    poll(&mut reader);
    script.redeliver(receipt);
    assert_eq!(lanes_revoked(poll(&mut reader)).len(), 1);
    script.release_publishes();
    for _ in 0..4 {
        reader.poll_events(Duration::ZERO).unwrap();
    }
    assert!(!script.acknowledged().contains(&receipt));
}

/// Pins the cap's bound: a unit one below the cap re-enqueues at the cap,
/// and a unit at 2 re-enqueues at 3.
#[test]
fn a_unit_one_below_the_cap_re_enqueues_at_the_cap() {
    let cap = DEFAULT_RE_ENQUEUE_CAP;
    for (count, want) in [(cap - 1, cap), (2, 3)] {
        let (mut reader, script, _rt) = reader();
        let (_, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], count);
        report_overwrite(&reader, lanes[0], "a.ndjson", 20);
        poll(&mut reader);
        assert_eq!(script.published().len(), 1, "{count}");
        assert_eq!(re_enqueued(&script.published()[0]).2, want);
    }
}

/// Pins that a unit at the cap, or at `u32::MAX`, publishes nothing on
/// an overwrite, is acknowledged once its lane retires, is counted in
/// both counters, and is named in a WARN.
#[test]
fn a_unit_at_the_re_enqueue_cap_is_counted() {
    for count in [DEFAULT_RE_ENQUEUE_CAP, u32::MAX] {
        let pipeline = unique_name("reader");
        let mut lines = Vec::new();
        let rendered = render_local(|| {
            let metrics = source_metrics(pipeline.clone(), "src");
            let (feed, script) = scripted_feed();
            let (mut reader, _rt) = reader_over(Arc::new(feed), None, Some(metrics));
            let (receipt, lanes) =
                open_notification(&mut reader, &script, &[("a.ndjson", 10)], count);
            report_overwrite(&reader, lanes[0], "a.ndjson", 20);
            lines = spate_test::capture_logs(tracing::Level::WARN, || {
                poll(&mut reader);
            });
            assert!(script.published().is_empty(), "{count}");
            finish(&mut reader, lanes[0], 3);
            assert_eq!(script.acknowledged(), vec![receipt], "{count}");
        });
        let value = |name: &str| {
            metric_value(&rendered, name, &[("pipeline", pipeline.as_str())])
                .expect("the counter is registered")
        };
        assert_eq!(value(OVERWRITES_DROPPED), 1.0, "{count}");
        assert_eq!(value(OBJECTS_OVERWRITTEN), 1.0, "{count}");
        assert!(
            lines
                .iter()
                .any(|l| l.contains("re-enqueue cap") && l.contains("data/a.ndjson")),
            "{lines:#?}"
        );
    }
}

/// Pins that an overwrite reported by both ranges of one key is counted
/// once, never as an `etag_drift` failure, and that `remaining_objects`
/// takes back both ranges once the unit is acknowledged, leaving only
/// the lane of the re-enqueued unit the scripted feed delivers back.
#[test]
fn a_412_truncation_is_counted_once_per_key() {
    let pipeline = unique_name("reader");
    let mut held = 0;
    let rendered = render_local(|| {
        let metrics = source_metrics(pipeline.clone(), "src");
        let (feed, script) = scripted_feed();
        let (mut reader, _rt) = reader_over(Arc::new(feed), None, Some(metrics));
        let (receipt, lanes) =
            open_notification(&mut reader, &script, &[("a.ndjson", 2 * TARGET)], 0);
        report_overwrite(&reader, lanes[0], "a.ndjson", 20);
        report_overwrite(&reader, lanes[1], "a.ndjson", 20);
        poll(&mut reader);
        finish(&mut reader, lanes[0], 0);
        finish(&mut reader, lanes[1], 2);
        assert_eq!(script.acknowledged(), vec![receipt]);
        held = reader.lanes.len();
    });
    let labels = [("pipeline", pipeline.as_str())];
    assert_eq!(
        metric_value(&rendered, OBJECTS_OVERWRITTEN, &labels),
        Some(1.0)
    );
    assert_eq!(
        metric_value(&rendered, OVERWRITES_DROPPED, &labels),
        Some(0.0)
    );
    assert_eq!(
        metric_value(
            &rendered,
            OBJECTS_FAILED,
            &[("pipeline", pipeline.as_str()), ("reason", "etag_drift")]
        ),
        Some(0.0)
    );
    assert_eq!(remaining_objects(&rendered, &pipeline), held as f64);
}

/// Pins that an object overwritten to no bytes is acknowledged without a
/// re-enqueue, since it holds no record, with an INFO line naming the
/// key, and that one overwritten to a single byte is re-enqueued.
#[test]
fn an_overwrite_to_size_0_is_acknowledged_without_a_re_enqueue() {
    let (mut reader, script, _rt) = reader();
    let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 0);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        poll(&mut reader);
    });
    assert!(
        lines
            .iter()
            .any(|l| l.contains("is now empty") && l.contains("data/a.ndjson")),
        "{lines:#?}"
    );
    finish(&mut reader, lanes[0], 3);
    assert_eq!(script.acknowledged(), vec![receipt]);
    assert!(script.published().is_empty());

    let (mut one_byte, script, _rt) = self::reader();
    let (_, lanes) = open_notification(&mut one_byte, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&one_byte, lanes[0], "a.ndjson", 1);
    poll(&mut one_byte);
    assert_eq!(
        script.published().len(),
        1,
        "a one-byte object is re-enqueued"
    );
}

/// Pins that a commit reaching the reader before a poll has read the
/// lane's overwrite report does not acknowledge the unit: the commit
/// reads the report and publishes the re-enqueue, and the unit is
/// acknowledged once the feed confirms it.
#[test]
fn a_commit_before_the_overwrite_report_is_read_waits_for_the_re_enqueue() {
    let (mut reader, script, _rt) = reader_holding(1);
    script.hold_publishes();
    let (receipt, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    finish(&mut reader, lanes[0], 3);
    assert!(
        script.acknowledged().is_empty(),
        "acknowledged before the re-enqueue"
    );
    assert_eq!(script.published().len(), 1);
    script.release_publishes();
    poll(&mut reader);
    assert_eq!(script.acknowledged(), vec![receipt]);
}

/// Pins that an overwrite reported for a unit already failing back is
/// counted once and not re-enqueued: the redelivered unit reads the key's
/// current content.
#[test]
fn an_overwrite_on_a_failing_unit_is_counted_and_not_re_enqueued() {
    let pipeline = unique_name("reader");
    let rendered = render_local(|| {
        let metrics = source_metrics(pipeline.clone(), "src");
        let (feed, script) = scripted_feed();
        let (mut reader, _rt) = reader_over(Arc::new(feed), None, Some(metrics));
        let (receipt, lanes) = open_notification(
            &mut reader,
            &script,
            &[("a.ndjson", 10), ("b.ndjson", 10)],
            0,
        );
        reader
            .poison_tx
            .send(PoisonReport {
                partition: PartitionId(lanes[1].0),
                kind: PoisonKind::NotFound,
                reason: "gone".into(),
                overwrite: None,
            })
            .unwrap();
        report_overwrite(&reader, lanes[0], "a.ndjson", 20);
        poll(&mut reader);
        assert!(script.published().is_empty());
        assert_eq!(script.failed().len(), 1);
        assert_eq!(script.failed()[0].0, receipt);
    });
    assert_eq!(
        metric_value(
            &rendered,
            OBJECTS_OVERWRITTEN,
            &[("pipeline", pipeline.as_str())]
        ),
        Some(1.0)
    );
}

/// A [`Feed`] over a scripted feed that runs a hook inside its next
/// `fail`, placing what a lane thread does at that point of the sweep.
struct FailHookFeed {
    inner: ScriptedFeed,
    hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Feed for FailHookFeed {
    fn component_type(&self) -> &str {
        self.inner.component_type()
    }

    fn set_waker(&self, waker: FeedWaker) {
        self.inner.set_waker(waker);
    }

    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        self.inner.receive(max)
    }

    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.inner.renew(receipt)
    }

    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.inner.acknowledge(receipt)
    }

    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        if let Some(hook) = self.hook.lock().unwrap().take() {
            hook();
        }
        self.inner.fail(receipt, reason)
    }

    fn publish(&self, unit: Unit) -> Confirmation {
        self.inner.publish(unit)
    }

    fn read_depth(&self, of: spate_core::feed::DepthOf) -> Option<spate_core::feed::DepthReading> {
        self.inner.read_depth(of)
    }
}

/// Pins the sweep's second report read: a lane that reports an overwrite
/// and decides end-of-input with nothing framed after the sweep's first
/// read is not retired before its report is read, so its unit is
/// acknowledged only after the re-enqueue is published and confirmed.
#[test]
fn an_overwrite_reported_during_the_sweep_is_re_enqueued() {
    let (inner, script) = scripted_feed();
    let feed = Arc::new(FailHookFeed {
        inner,
        hook: Mutex::new(None),
    });
    let (mut reader, _rt) = reader_over(Arc::clone(&feed) as Arc<dyn Feed>, None, None);
    script.hold_publishes();
    let failing = script.deliver(Unit::new("x", pinned_notification(&[("x.ndjson", 10)], 0)));
    let overwritten = script.deliver(Unit::new("y", pinned_notification(&[("y.ndjson", 10)], 0)));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(lanes.len(), 2);
    let (px, py) = (lanes[0], lanes[1]);
    assert_ne!(delivery_of(&reader, px), delivery_of(&reader, py));
    reader
        .poison_tx
        .send(PoisonReport {
            partition: PartitionId(px.0),
            kind: PoisonKind::NotFound,
            reason: "gone".into(),
            overwrite: None,
        })
        .unwrap();
    // The lane on `py` sends its overwrite report and then decides
    // end-of-input with nothing framed, while the sweep fails `x` back.
    let tx = reader.poison_tx.clone();
    let tracker = Arc::clone(&reader.lanes[&py].tracker);
    *feed.hook.lock().unwrap() = Some(Box::new(move || {
        tx.send(PoisonReport {
            partition: PartitionId(py.0),
            kind: PoisonKind::EtagDrift,
            reason: "overwritten".into(),
            overwrite: Some(Box::new(Overwrite {
                key: "data/y.ndjson".into(),
                etag: Some("\"new\"".into()),
                size: 20,
                last_modified_ms: 1_000,
            })),
        })
        .unwrap();
        tracker.set_terminal(0);
    }));
    for _ in 0..4 {
        reader.poll_events(Duration::ZERO).unwrap();
    }
    assert_eq!(script.failed().len(), 1);
    assert_eq!(script.failed()[0].0, failing);
    assert!(
        !script.acknowledged().contains(&overwritten),
        "acknowledged with no re-enqueue confirmed"
    );
    assert_eq!(script.published().len(), 1, "the key is re-enqueued");
    script.release_publishes();
    for _ in 0..2 {
        reader.poll_events(Duration::ZERO).unwrap();
    }
    assert_eq!(script.acknowledged(), vec![overwritten]);
}
