use super::*;

/// A unit naming the byte range `[0, TARGET)` of `data/{key}`, cut on
/// `delimiter`.
fn range_unit(key: &str, delimiter: u8) -> Unit {
    let object = DescriptorObject {
        key: format!("data/{key}"),
        size: 2 * TARGET,
        etag: Some("\"etag\"".into()),
        last_modified_ms: 1,
    };
    let range = split::SplitRange::new(0, TARGET, delimiter);
    let body = SplitDescriptor::new_with_range(object, range)
        .encode()
        .unwrap();
    Unit::new(key, body)
}

/// The reason the reader gave for failing `unit` back, which it opens no
/// lane for.
fn failed_reason(reader: &mut UnitReader, script: &FeedScript, unit: Unit) -> String {
    let receipt = script.deliver(unit);
    assert_idle(poll(reader));
    let failed = script.failed();
    let (got, reason) = failed.last().expect("the unit is failed back");
    assert_eq!(*got, receipt);
    assert!(reader.lanes.is_empty(), "a lane opened for {reason}");
    reason.clone()
}

/// Pins that a ranged unit is failed back, naming why, when it is cut on
/// another byte than the framer's delimiter, when the framer declares
/// none, or when its object is compressed by its key or by the
/// configured compression.
#[test]
fn a_ranged_unit_the_reader_cannot_read_is_failed_back() {
    let (mut lines, script, _rt) = reader();
    start(&mut lines);
    let reason = failed_reason(&mut lines, &script, range_unit("a.ndjson", b'\r'));
    assert!(reason.contains("on byte 0x0d"), "{reason}");
    assert!(reason.contains("resyncs on byte 0x0a"), "{reason}");
    let reason = failed_reason(&mut lines, &script, range_unit("a.ndjson.gz", b'\n'));
    assert!(reason.contains("decodes as gzip"), "{reason}");

    let (mut none, script, _rt) = reader();
    none.parts.packing.delimiter = None;
    start(&mut none);
    let reason = failed_reason(&mut none, &script, range_unit("a.ndjson", b'\n'));
    assert!(reason.contains("declares no resync delimiter"), "{reason}");

    let (mut gzip, script, _rt) = reader();
    gzip.parts.packing.compression = ObjectCompression::Gzip;
    start(&mut gzip);
    let reason = failed_reason(&mut gzip, &script, range_unit("a.ndjson", b'\n'));
    assert!(reason.contains("decodes as gzip"), "{reason}");
}

/// Pins the operator's view of an EventBridge event the source cannot
/// read: it is failed back, and the warning names the unit and a reason
/// that names the event.
#[test]
fn an_unreadable_eventbridge_event_warns_with_its_reason() {
    let (mut reader, script, _rt) = reader();
    start(&mut reader);
    let body = serde_json::json!({
        "source": "aws.s3",
        "detail-type": "Object Created",
        "time": "2021-11-12T00:00:00Z",
        "detail": {
            "event-version": "1.2",
            "bucket": { "name": "elsewhere" },
            "object": { "key": "data/a.ndjson", "size": 10 },
        },
    });
    let unit = Unit::new("eventbridge-unit", serde_json::to_vec(&body).unwrap());
    let mut reason = String::new();
    let logs = spate_test::capture_logs(tracing::Level::WARN, || {
        reason = failed_reason(&mut reader, &script, unit);
    });
    assert!(
        reason.starts_with("EventBridge event: the object is in the bucket \"elsewhere\""),
        "{reason}"
    );
    let warned: Vec<_> = logs
        .iter()
        .filter(|l| {
            l.contains("failing an unreadable unit")
                && l.contains("eventbridge-unit")
                && l.contains("EventBridge event: ")
        })
        .collect();
    assert_eq!(warned.len(), 1, "{logs:?}");
}
