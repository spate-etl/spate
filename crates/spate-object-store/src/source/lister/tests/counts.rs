use super::*;

/// Pins that the end marker's log line counts each object the S3 client
/// cannot address, here one on the listing's last page, after the last
/// key the listing yields.
#[test]
fn the_marker_log_counts_the_objects_the_s3_client_cannot_address() {
    let rt = runtime();
    let endpoint = test_servers::listing_server(vec![
        list_page(&[("data/a", 7)], Some("1")),
        list_page(&[("data/d//dbl.ndjson", 7)], None),
    ]);
    let job = Job::new();
    let (feed, script) = spate_test::scripted_feed();
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        stub_source(&rt, &endpoint)
            .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
            .list_once(&scripted_section(), Arc::new(feed))
            .unwrap();
    });
    assert_eq!(script.published().len(), 2);
    assert!(
        lines
            .iter()
            .any(|l| l.contains("wrote the end marker") && l.contains("units=2")),
        "{lines:#?}"
    );
}

/// Pins that the end marker's log line counts an object the S3 client
/// cannot address on a page that also yields a key, which the lister
/// publishes before that key.
#[test]
fn the_marker_log_counts_an_unaddressable_object_beside_a_key() {
    let rt = runtime();
    let endpoint = test_servers::listing_server(vec![list_page(
        &[("data/a", 7), ("data/d//dbl.ndjson", 7)],
        None,
    )]);
    let job = Job::new();
    let (feed, script) = spate_test::scripted_feed();
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        stub_source(&rt, &endpoint)
            .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
            .list_once(&scripted_section(), Arc::new(feed))
            .unwrap();
    });
    assert_eq!(script.published().len(), 2);
    assert!(
        lines
            .iter()
            .any(|l| l.contains("wrote the end marker") && l.contains("units=2")),
        "{lines:#?}"
    );
}

/// Pins that a lister run with no location, a solo run's, logs at INFO
/// how many units and objects it published once the feed confirmed
/// them.
#[test]
fn a_solo_listing_logs_its_unit_count_when_it_ends() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c"]));
    let mut lister = job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY);
    lister.location = None;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        rt.block_on(lister.run()).unwrap();
    });
    assert!(
        lines.iter().any(|l| l.contains("INFO")
            && l.contains("listed the prefix")
            && l.contains("units=1")
            && l.contains("objects=3")),
        "{lines:#?}"
    );
}

/// Pins that the end-of-run log counts each listed object once, though
/// a cut object is published as several units.
#[test]
fn the_end_log_counts_a_cut_object_once() {
    let rt = runtime();
    let (feed, _script) = spate_test::scripted_feed();
    let objects = [
        ("data/a", vec![b'a'; 4]),
        ("data/b", b"row\n".repeat(50)),
        ("data/c", vec![b'c'; 4]),
        ("data/d", vec![b'd'; 4]),
    ];
    let objects: Vec<(&str, &[u8])> = objects.iter().map(|(k, b)| (*k, b.as_slice())).collect();
    let mut lister = packing_lister(&objects, Arc::new(feed));
    lister.packing.target_bytes = 64;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        rt.block_on(lister.run()).unwrap();
    });
    // `[a]`, four ranges of `b`, and `[c, d]`.
    assert!(
        lines.iter().any(|l| l.contains("listed the prefix")
            && l.contains("units=6")
            && l.contains("objects=4")),
        "{lines:#?}"
    );
}
