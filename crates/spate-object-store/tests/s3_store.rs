//! Backfill tests against a real S3 API: the store `SPATE_S3_LANE` selects,
//! in a container.
//!
//! This suite covers what the local-filesystem suite cannot: real
//! ListObjectsV2 pagination across pages (>1000 keys) feeding the
//! lister, and HTTP endpoint/option passthrough through the `store`
//! map.
//!
//! Ignored by default; run with Docker available:
//!
//! ```sh
//! cargo test -p spate-object-store --test s3_store -- --ignored
//! ```

mod support;

use object_store::list::{PaginatedListOptions, PaginatedListStore as _};
use spate_core::pipeline::ExitState;
use support::store::Gateway;
use support::{
    PipelineYaml, captured_rows, launch, launch_keyed, lines_bytes, recs, sorted, test_options,
};

fn config_yaml(gw: &Gateway) -> String {
    // A unit frees its slot only once the sink's batch seals, up to one
    // linger later. 1,200 small objects pack sixteen to a unit, 76 units with
    // the checkpoint write after 1,000 keys, so 96 held reads them in one
    // round.
    PipelineYaml::bucket("s3-store-test", gw)
        .section("feed:\n  memory: {}\n  units_held: 96\n")
        .build()
}

/// More than 1000 keys forces ListObjectsV2 pagination; every key must reach
/// the feed exactly as listed across page boundaries.
#[test]
#[ignore = "requires Docker"]
fn paginated_listing_backfills_completely() {
    let gw = Gateway::start("spate-s3-pagination");
    let total = 1200usize;
    let objects: Vec<(String, Vec<u8>)> = (0..total)
        .map(|i| {
            (
                format!("data/obj-{i:05}.ndjson"),
                lines_bytes(&recs(&format!("o{i}"), 2)),
            )
        })
        .collect();
    gw.seed(objects);

    let l = launch(&config_yaml(&gw), test_options());
    let report = l
        .run
        .wait_exit(spate_test::HANG)
        .expect("bounded job exits on its own")
        .expect("no start error");
    assert_eq!(report.state, ExitState::Completed);

    let mut expected: Vec<String> = Vec::new();
    for i in 0..total {
        expected.extend(recs(&format!("o{i}"), 2));
    }
    assert_eq!(sorted(captured_rows(&l.script)), sorted(expected));
}

/// Objects larger than one GET window, packed sixteen to a unit, deliver
/// every row once when each lane reads its next window, and the next member's
/// first window, ahead under the member's ETag.
#[test]
#[ignore = "requires Docker"]
fn windowed_reads_with_read_ahead_deliver_every_row() {
    let gw = Gateway::start("spate-s3-read-ahead");
    let total = 40usize;
    // About 7 KiB each: two 4 KiB windows of 1 KiB chunks.
    let objects: Vec<(String, Vec<u8>)> = (0..total)
        .map(|i| {
            (
                format!("data/obj-{i:03}.ndjson"),
                lines_bytes(&recs(&format!("o{i}"), 450)),
            )
        })
        .collect();
    gw.seed(objects);

    let yaml = PipelineYaml::bucket("s3-read-ahead-test", &gw)
        .source("prefetch_bytes", "4KiB")
        .source("chunk_bytes", "1KiB")
        .section("feed:\n  memory: {}\n  units_held: 2\n")
        .build();
    let l = launch(&yaml, test_options());
    let report = l
        .run
        .wait_exit(spate_test::HANG)
        .expect("bounded job exits on its own")
        .expect("no start error");
    assert_eq!(report.state, ExitState::Completed);

    let mut expected: Vec<String> = Vec::new();
    for i in 0..total {
        expected.extend(recs(&format!("o{i}"), 450));
    }
    assert_eq!(sorted(captured_rows(&l.script)), sorted(expected));
}

/// A key with a space, a non-ASCII letter, `#` and brackets reaches each
/// record's attributes exactly as the store lists it.
#[test]
#[ignore = "requires Docker"]
fn a_record_reports_its_key_as_listed() {
    let gw = Gateway::start("spate-s3-object-key");
    let key = "data/é #[x].ndjson";
    let rows = recs("listed", 2);
    // `seed` builds the path with `Path::from`, which would percent-encode
    // `é`, `#` and the brackets into the stored name.
    use object_store::ObjectStoreExt as _;
    gw.rt.block_on(async {
        gw.client
            .put(
                &object_store::path::Path::parse(key).unwrap(),
                object_store::PutPayload::from(lines_bytes(&rows)),
            )
            .await
            .expect("store the object");
    });

    let l = launch_keyed(&config_yaml(&gw), test_options());
    let report = l
        .run
        .wait_exit(spate_test::HANG)
        .expect("bounded job exits on its own")
        .expect("no start error");
    assert_eq!(report.state, ExitState::Completed);
    let bucket = &gw.bucket;
    let expected: Vec<String> = rows
        .iter()
        .map(|row| format!("{bucket}\t{key}\t{row}"))
        .collect();
    assert_eq!(sorted(captured_rows(&l.script)), sorted(expected));
}

/// Pins the store behavior the lister's retry of a page rests on: a
/// continuation token sent twice returns the same page both times.
#[test]
#[ignore = "requires Docker"]
fn a_continuation_token_sent_twice_returns_the_same_page() {
    let gw = Gateway::start("spate-s3-token-twice");
    gw.seed(
        ["data/a", "data/b", "data/c"]
            .map(|key| (key.to_owned(), b"{}\n".to_vec()))
            .into(),
    );
    let client = gw.s3();
    let page = |token: Option<String>| {
        let options = PaginatedListOptions {
            max_keys: Some(1),
            page_token: token,
            ..PaginatedListOptions::default()
        };
        let page = gw
            .rt
            .block_on(client.list_paginated(Some("data/"), options))
            .expect("the page is listed");
        let keys: Vec<String> = page
            .result
            .objects
            .iter()
            .map(|o| o.location.to_string())
            .collect();
        (keys, page.page_token)
    };
    let (first, token) = page(None);
    assert_eq!(first, ["data/a"]);
    let token = token.expect("a second page");
    for _ in 0..2 {
        assert_eq!(page(Some(token.clone())).0, ["data/b"]);
    }
}
