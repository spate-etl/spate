use super::*;

/// Pins that `list_once` asks for a page again when the S3 client reports
/// a failure it does not retry itself, here a page cut short.
#[test]
fn list_once_asks_for_a_failed_page_again() {
    let rt = runtime();
    let (endpoint, heads) = spate_test_support::interrupted_listing_server(
        vec![list_page(&[("data/a", 7)], None)],
        "200 OK",
        "<ListBucketResult>",
    );
    let job = Job::new();
    let (feed, script) = spate_test::scripted_feed();
    stub_source(&rt, &endpoint)
        .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
        .list_once(&scripted_section(), Arc::new(feed))
        .unwrap();
    assert_eq!(members(&script.published()), [["data/a"]]);
    assert_eq!(heads.queries().len(), 2);
}

/// Pins that a listing the store refuses fails `list_once` as fatal,
/// the class of its store error, and leaves no end marker.
#[test]
fn a_refused_listing_fails_the_lister_run_as_fatal() {
    let rt = runtime();
    let endpoint = test_servers::reply_server("403 Forbidden", test_servers::ACCESS_DENIED);
    let job = Job::new();
    let (feed, script) = spate_test::scripted_feed();
    let err = stub_source(&rt, &endpoint)
        .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
        .list_once(&scripted_section(), Arc::new(feed))
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(err.reason(), "listing data", "{err}");
    assert!(script.published().is_empty());
    assert_eq!(rt.block_on(job.end()), None);
}

/// Pins that a listing refused with a 64 KiB error body fails the run
/// with the store's text cut to a bound.
#[test]
fn a_refused_listing_with_a_large_body_is_cut() {
    let rt = runtime();
    let body = format!(
        "<Error><Code>AccessDenied</Code><Message>{}</Message></Error>",
        "x".repeat(64 * 1024)
    );
    let endpoint = test_servers::reply_server("403 Forbidden", body);
    let job = Job::new();
    let (feed, _script) = spate_test::scripted_feed();
    let err = stub_source(&rt, &endpoint)
        .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
        .list_once(&scripted_section(), Arc::new(feed))
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    let shown = spate_core::error::chain(&err);
    assert!(shown.contains("listing"), "{shown}");
    assert!(shown.contains("403 Forbidden"), "{shown}");
    assert!(shown.contains('…'), "{shown}");
    assert!(shown.len() < 2048, "{} bytes", shown.len());
}

/// Pins that each listing page the store throttles is asked for again
/// with the query that failed, over the S3 client, and that every key is
/// published once. Regression for #2986.
#[test]
fn a_throttled_page_is_asked_for_again() {
    let rt = runtime();
    let (url, heads) = spate_test_support::interrupted_listing_server(
        vec![
            list_page(&[("data/a", 7), ("data/a//b", 7)], Some("1")),
            list_page(&[("data/c", 7)], None),
        ],
        "429 Too Many Requests",
        "<Error/>",
    );
    let (feed, script) = spate_test::scripted_feed();
    rt.block_on(lister_at(&url, Arc::new(feed)).run()).unwrap();
    assert_eq!(
        members(&script.published()),
        [vec!["data/a//b"], vec!["data/a", "data/c"]]
    );
    let queries = heads.queries();
    assert_eq!(queries.len(), 4, "{queries:#?}");
    assert_eq!(queries[0], queries[1]);
    assert!(!queries[1].contains("continuation-token"), "{queries:#?}");
    assert_eq!(queries[2], queries[3]);
    assert!(queries[3].contains("continuation-token=1"), "{queries:#?}");
}

/// One request a [`ScriptedPages`] took.
#[derive(Clone, Debug)]
struct PageRequest {
    prefix: Option<String>,
    offset: Option<String>,
    token: Option<String>,
    at: tokio::time::Instant,
}

/// A paged store in process: a request with no token gets the first of
/// `pages`, and one with token `N` gets `pages[N]`.
#[derive(Default)]
struct ScriptedPages {
    /// Each page's keys and next token.
    pages: Vec<(Vec<&'static str>, Option<&'static str>)>,
    /// How many more requests for each page fail as retryable.
    failing: Mutex<Vec<u32>>,
    requests: Mutex<Vec<PageRequest>>,
}

impl ScriptedPages {
    /// `pages`, each failing its first `failures` requests.
    fn new(
        pages: Vec<(Vec<&'static str>, Option<&'static str>)>,
        failures: u32,
    ) -> Arc<ScriptedPages> {
        Arc::new(ScriptedPages {
            failing: Mutex::new(vec![failures; pages.len()]),
            pages,
            requests: Mutex::default(),
        })
    }

    fn requests(&self) -> Vec<PageRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl PaginatedListStore for ScriptedPages {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        opts: PaginatedListOptions,
    ) -> object_store::Result<object_store::list::PaginatedListResult> {
        self.requests.lock().unwrap().push(PageRequest {
            prefix: prefix.map(str::to_owned),
            offset: opts.offset,
            token: opts.page_token.clone(),
            at: tokio::time::Instant::now(),
        });
        let page = opts.page_token.map_or(0, |token| token.parse().unwrap());
        let failing = &mut self.failing.lock().unwrap()[page];
        if *failing > 0 {
            *failing -= 1;
            return Err(testutil::throttled());
        }
        let (keys, token) = &self.pages[page];
        let objects = keys
            .iter()
            .map(|key| object_store::ObjectMeta {
                location: Path::from(*key),
                last_modified: Default::default(),
                size: 4,
                e_tag: Some(format!("\"{key}\"")),
                version: None,
            })
            .collect();
        Ok(object_store::list::PaginatedListResult {
            result: object_store::ListResult {
                common_prefixes: Vec::new(),
                objects,
                extensions: Default::default(),
            },
            page_token: token.map(str::to_owned),
        })
    }
}

/// A lister over `pages` with no location, on the production schedule.
fn paged_lister(pages: &Arc<ScriptedPages>, feed: Arc<dyn Feed>) -> Lister {
    let mut lister = lister(Arc::new(HookStore::default()), feed);
    lister.pages = Some(Arc::clone(pages) as Arc<dyn PaginatedListStore>);
    lister.retry_base = LISTER_RETRY_BASE;
    lister
}

/// Pins that each page has an attempt budget of its own: two pages that
/// each succeed on their last attempt list completely.
#[tokio::test(start_paused = true)]
async fn each_page_gets_its_own_attempts() {
    let pages = ScriptedPages::new(
        vec![(vec!["data/a"], Some("1")), (vec!["data/b"], None)],
        MAX_ATTEMPTS - 1,
    );
    let (feed, script) = spate_test::scripted_feed();
    paged_lister(&pages, Arc::new(feed)).run().await.unwrap();
    assert_eq!(members(&script.published()), [["data/a", "data/b"]]);
    assert_eq!(pages.requests().len(), 2 * MAX_ATTEMPTS as usize);
}

/// Pins that a page failing on every attempt fails the run as retryable
/// after the last one, and that the error names the listing and the
/// count.
#[tokio::test(start_paused = true)]
async fn a_page_failing_every_attempt_fails_the_run() {
    let pages = ScriptedPages::new(vec![(vec!["data/a"], None)], MAX_ATTEMPTS);
    let (feed, script) = spate_test::scripted_feed();
    let err = paged_lister(&pages, Arc::new(feed))
        .run()
        .await
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert_eq!(err.reason(), "listing data, after 8 attempts");
    assert_eq!(pages.requests().len(), MAX_ATTEMPTS as usize);
    assert!(script.published().is_empty());
}

/// Pins that two listers throttled at the same instants repeat apart, on
/// an object read's schedule.
#[tokio::test(start_paused = true)]
async fn two_listers_retry_apart() {
    let waits = async || {
        let pages = ScriptedPages::new(vec![(vec!["data/a"], None)], MAX_ATTEMPTS - 1);
        let (feed, _script) = spate_test::scripted_feed();
        paged_lister(&pages, Arc::new(feed)).run().await.unwrap();
        let at: Vec<_> = pages.requests().iter().map(|r| r.at).collect();
        testutil::gaps(&at)
    };
    let (first, second) = tokio::join!(waits(), waits());
    testutil::assert_steps(&first, &[200, 400, 800, 1600, 3200, 5000, 5000]);
    assert_ne!(first, second, "two listers drew alike");
}

/// Pins the prefix a page request sends: ending in `/`, so a sibling
/// prefix is left out, and none at the bucket root.
#[tokio::test]
async fn a_page_request_ends_its_prefix_with_a_delimiter() {
    for (prefix, sent) in [("", None), ("data", Some("data/")), ("a/b", Some("a/b/"))] {
        let pages = ScriptedPages::new(vec![(Vec::new(), None)], 0);
        let (feed, _script) = spate_test::scripted_feed();
        let mut lister = paged_lister(&pages, Arc::new(feed));
        lister.prefix = Path::from(prefix);
        lister.run().await.unwrap();
        assert_eq!(pages.requests()[0].prefix.as_deref(), sent);
    }
}

/// Pins that a page with an empty continuation token is the last.
#[tokio::test]
async fn an_empty_token_ends_the_listing() {
    let pages = ScriptedPages::new(vec![(vec!["data/a"], Some(""))], 0);
    let (feed, script) = spate_test::scripted_feed();
    paged_lister(&pages, Arc::new(feed)).run().await.unwrap();
    assert_eq!(members(&script.published()), [["data/a"]]);
    assert_eq!(pages.requests().len(), 1);
}

/// Pins that a resumed run sends the checkpointed key with every page,
/// beside the page's token.
#[tokio::test]
async fn a_resumed_run_sends_its_offset_with_every_page() {
    let job = Job::new();
    job.matched().await;
    job.seed_checkpoint(b"data/a").await;
    let pages = ScriptedPages::new(vec![(vec!["data/b"], Some("1")), (vec!["data/c"], None)], 0);
    let feed = KeyedFeed::confirming(&job.events);
    let mut lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY);
    lister.pages = Some(Arc::clone(&pages) as Arc<dyn PaginatedListStore>);
    lister.run().await.unwrap();
    assert_eq!(feed.keys(), ["data/b", "data/c"]);
    let sent: Vec<_> = pages
        .requests()
        .into_iter()
        .map(|r| (r.offset, r.token))
        .collect();
    let offset = Some("data/a".to_owned());
    assert_eq!(
        sent,
        [(offset.clone(), None), (offset, Some("1".to_owned()))]
    );
}

/// Pins that a page the store refuses is asked for once and fails the run
/// as fatal.
#[test]
fn a_refused_page_is_asked_for_once() {
    for (status, body) in [
        ("403 Forbidden", test_servers::ACCESS_DENIED),
        ("404 Not Found", "<Error><Code>NoSuchBucket</Code></Error>"),
    ] {
        let (url, heads) = test_servers::recording_reply_server(status, body);
        let (feed, _script) = spate_test::scripted_feed();
        let err = runtime()
            .block_on(lister_at(&url, Arc::new(feed)).run())
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(heads.queries().len(), 1, "{status}");
    }
}

/// Pins that a page whose decode failed after the connector took a key out
/// of it publishes that key once when it is asked for again.
#[test]
fn a_key_taken_out_of_a_failed_page_is_published_once() {
    let good = list_page(&[("data/a", 7), ("data/a//b", 7)], None);
    // `data/a`'s time does not parse, so `object_store` refuses the page
    // after the connector took `data/a//b` out of it.
    let bad = good.replacen("<LastModified>", "<LastModified>x", 1);
    let (url, heads) = spate_test_support::interrupted_listing_server(
        vec![good],
        "200 OK",
        Box::leak(bad.into_boxed_str()),
    );
    let (feed, script) = spate_test::scripted_feed();
    runtime()
        .block_on(lister_at(&url, Arc::new(feed)).run())
        .unwrap();
    assert_eq!(heads.queries().len(), 2);
    assert_eq!(
        members(&script.published()),
        [vec!["data/a//b"], vec!["data/a"]]
    );
}

/// A store that answers a page with the continuation token the request
/// carried fails the lister run as fatal, after the two requests that
/// show it, where following the token would list the same page without
/// end. Regression for #1778.
#[test]
fn a_listing_whose_token_does_not_advance_fails_the_run() {
    let rt = runtime();
    let (feed, _script) = spate_test::scripted_feed();
    let lister = served_lister(
        vec![
            list_page(&[("data/a", 7)], Some("1")),
            list_page(&[("data/b", 7)], Some("1")),
        ],
        Arc::new(feed),
    );
    // Without the check the listing never ends.
    let err = rt
        .block_on(async { tokio::time::timeout(spate_test::HANG, lister.run()).await })
        .expect("the run ends")
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(
        spate_core::error::chain(&err).contains("the continuation token it was asked with"),
        "{err}"
    );
}

/// A listing whose tokens advance is followed to its last page.
#[test]
fn a_listing_whose_token_advances_is_followed() {
    let rt = runtime();
    let (feed, script) = spate_test::scripted_feed();
    let lister = served_lister(
        vec![
            list_page(&[("data/a", 7)], Some("1")),
            list_page(&[("data/b", 7)], Some("2")),
            list_page(&[("data/c", 7)], None),
        ],
        Arc::new(feed),
    );
    rt.block_on(lister.run()).unwrap();
    assert_eq!(
        members(&script.published()),
        [vec!["data/a", "data/b", "data/c"]]
    );
}
