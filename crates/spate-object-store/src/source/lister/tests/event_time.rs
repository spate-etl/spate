use super::*;
use spate_core::record::NO_EVENT_TIME_MS;

/// A listed object keeps its key, size and ETag, and takes its event time
/// from `LastModified`, or none when that does not parse.
#[test]
fn a_listed_object_takes_its_event_time_from_last_modified() {
    let listed = |last_modified: &str| ListedObject {
        key: "d//dbl.ndjson".into(),
        size: 7,
        etag: Some("\"e\"".into()),
        last_modified: last_modified.into(),
    };
    assert_eq!(
        listed_entry(listed("2026-10-11T13:38:17.000Z")),
        ObjectEntry {
            key: "d//dbl.ndjson".into(),
            size: 7,
            etag: Some("\"e\"".into()),
            last_modified_ms: 1_791_725_897_000,
        }
    );
    assert_eq!(
        listed_entry(listed("soon")).last_modified_ms,
        spate_core::record::NO_EVENT_TIME_MS
    );
}

/// Pins that a listed object whose `LastModified` the store sent as the
/// epoch is published with no event time.
#[test]
fn a_listed_object_at_the_epoch_has_no_event_time() {
    let rt = runtime();
    let page = list_page(&[("data/a", 7)], None)
        .replace("2026-10-11T13:38:17.000Z", "1970-01-01T00:00:00.000Z");
    let endpoint = test_servers::listing_server(vec![page]);
    let job = Job::new();
    let (feed, script) = spate_test::scripted_feed();
    stub_source(&rt, &endpoint)
        .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
        .list_once(&scripted_section(), Arc::new(feed))
        .unwrap();
    let published = script.published();
    let object = &SplitDescriptor::decode(&published[0].body).unwrap().objects[0];
    assert_eq!(object.last_modified_ms, NO_EVENT_TIME_MS);
}
