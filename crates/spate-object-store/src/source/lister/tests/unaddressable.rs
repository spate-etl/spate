use super::*;

/// Pins that each object the S3 client cannot address and that has bytes
/// is published once as one whole unit, though keys that decode alike
/// span two pages, before the checkpoint after it is written and ahead
/// of the keys still waiting in the open unit, that one on a last page
/// holding no other key is published, and that none becomes the
/// checkpoint.
#[test]
fn an_unaddressable_key_with_bytes_is_published_and_never_checkpointed() {
    let rt = runtime();
    let url = test_servers::listing_server(vec![
        list_page(
            &[("data/a", 7), ("data/d//x.ndjson", 7), ("data/b", 7)],
            Some("1"),
        ),
        list_page(
            &[("data/a\r\nb", 9), ("data/e\nf/", 0), ("data/z", 7)],
            Some("2"),
        ),
        // No addressable key: only the drain after the listing ends
        // publishes this page.
        list_page(&[("data/a\rb", 3), ("data/q//r", 5)], None),
    ]);
    let keys = UnaddressableKeys::default();
    let store = stub_store_through(&url, StoreConnector::new(keys.clone()))
        .build()
        .unwrap();
    let job = Job::new();
    let feed = KeyedFeed::confirming(&job.events);
    let mut lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 2);
    lister.store = Arc::new(store);
    lister.unaddressable = Some(keys);
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        rt.block_on(lister.run()).unwrap();
    });

    assert_eq!(
        feed.keys(),
        [
            "data/d//x.ndjson",
            "data/a\nb",
            "data/a",
            "data/b",
            "data/q//r",
            "data/z"
        ]
    );
    // The empty object's key is logged escaped, on one line.
    assert!(
        lines.iter().any(|l| l.contains("data/e\\nf/")),
        "{lines:#?}"
    );
    assert!(!lines.iter().any(|l| l.starts_with("f/")), "{lines:#?}");
    let published = feed.published.lock().unwrap().clone();
    let crlf: Vec<u64> = published
        .iter()
        .filter(|(_, key, _)| key == "data/a\nb")
        .map(|(_, _, size)| *size)
        .collect();
    assert_eq!(
        crlf,
        [9],
        "one whole unit, from the first page that lists it"
    );
    let (dbl, _, _) = published
        .iter()
        .find(|(_, key, _)| key == "data/d//x.ndjson")
        .unwrap();
    assert_eq!(job.checkpoint_writes(), ["data/b", "data/z"]);
    let events = job.events.lock().unwrap().clone();
    let confirmed = events
        .iter()
        .position(|e| *e == Event::Confirmed(dbl.clone()))
        .unwrap();
    let first_write = events
        .iter()
        .position(|e| matches!(e, Event::Put(path, _) if path == CHECKPOINT))
        .unwrap();
    assert!(confirmed < first_write, "{events:#?}");
}

fn entry(key: &str, size: u64, etag: &str) -> ObjectEntry {
    ObjectEntry {
        key: key.to_owned(),
        size,
        etag: Some(etag.to_owned()),
        last_modified_ms: 0,
    }
}

/// Pins that entries sharing a key collapse to the largest whichever
/// comes first, to the first of equal ones, and keep their order.
#[test]
fn largest_per_key_keeps_the_largest_entry_in_page_order() {
    let kept = largest_per_key(vec![
        entry("data/b", 9, "big"),
        entry("data/a", 1, "a"),
        entry("data/b", 3, "small"),
        entry("data/c", 7, "first"),
        entry("data/c", 7, "second"),
        entry("data/d", 2, "small"),
        entry("data/d", 8, "big"),
    ]);
    let kept: Vec<(&str, u64, &str)> = kept
        .iter()
        .map(|e| (e.key.as_str(), e.size, e.etag.as_deref().unwrap()))
        .collect();
    assert_eq!(
        kept,
        [
            ("data/b", 9, "big"),
            ("data/a", 1, "a"),
            ("data/c", 7, "first"),
            ("data/d", 8, "big")
        ]
    );
}

/// Pins that an empty unaddressable object does not hide one whose key
/// decodes alike and that lists with bytes on a later page, which is
/// published ahead of the keys waiting in the open unit.
#[test]
fn an_empty_unaddressable_key_does_not_hide_a_later_one_with_bytes() {
    let rt = runtime();
    let url = test_servers::listing_server(vec![
        list_page(&[("data/a", 7), ("data/e\rf", 0)], Some("1")),
        list_page(&[("data/e\r\nf", 4), ("data/z", 7)], None),
    ]);
    let keys = UnaddressableKeys::default();
    let store = stub_store_through(&url, StoreConnector::new(keys.clone()))
        .build()
        .unwrap();
    let job = Job::new();
    let feed = KeyedFeed::confirming(&job.events);
    let mut lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY);
    lister.store = Arc::new(store);
    lister.unaddressable = Some(keys);
    rt.block_on(lister.run()).unwrap();
    assert_eq!(feed.keys(), ["data/e\nf", "data/a", "data/z"]);
}

/// Pins that `list_once` over the S3 client publishes the objects its
/// connector takes out of a listing page.
#[test]
fn list_once_publishes_the_objects_the_s3_client_cannot_address() {
    let rt = runtime();
    let endpoint = test_servers::listing_server(vec![list_page(
        &[("data/a", 7), ("data/d//dbl.ndjson", 7)],
        None,
    )]);
    let job = Job::new();
    let (feed, script) = spate_test::scripted_feed();
    stub_source(&rt, &endpoint)
        .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
        .list_once(&scripted_section(), Arc::new(feed))
        .unwrap();
    let keys: Vec<String> = script
        .published()
        .iter()
        .map(|u| {
            SplitDescriptor::decode(&u.body).unwrap().objects[0]
                .key
                .clone()
        })
        .collect();
    assert_eq!(keys, ["data/d//dbl.ndjson", "data/a"]);
}

/// Pins that a solo run on the in-process feed over the S3 client
/// publishes the objects its connector takes out of a listing page.
#[test]
fn a_solo_run_publishes_the_objects_the_s3_client_cannot_address() {
    use spate_core::source::{Source as _, SourceCtx};
    let rt = runtime();
    let endpoint = test_servers::listing_server(vec![list_page(
        &[("data/a", 7), ("data/d//dbl.ndjson", 7)],
        None,
    )]);
    let feed = MemoryFeed::new();
    let mut source = stub_source(&rt, &endpoint);
    source
        .configure_feed(
            &spate_core::config::FeedSection::new(spate_test::component_config("memory", "{}")),
            Arc::new(feed.clone()),
            spate_core::feed::FeedOrigin::Section,
        )
        .unwrap();
    source
        .open(SourceCtx::new(
            spate_core::checkpoint::Checkpointer::new().handle(),
        ))
        .unwrap();
    spate_test::wait_until(HANG, "both objects are published", || {
        feed.counts().visible == 2
    });
}
