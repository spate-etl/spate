use super::*;
use spate_core::hash::{FastMap, FastSet};

/// Pins the commit rule: with a checkpoint written before every key and
/// the feed confirming later units first, each write names a key whose
/// units, its four ranges included, and every earlier key's units were
/// confirmed before the write.
#[test]
fn every_checkpoint_write_names_a_key_whose_listing_prefix_is_confirmed() {
    let rt = runtime();
    let job = Job::new();
    let rows: Vec<u8> = (0..25)
        .flat_map(|i| format!("row-{i:03}\n").into_bytes())
        .collect();
    assert_eq!(rows.len(), 200);
    rt.block_on(async {
        job.put("data/a", b"row\n").await;
        job.put("data/b", &rows).await;
        job.put("data/c", b"row\n").await;
    });
    let feed = KeyedFeed::new(&job.events, |_, _| Reply::Hold);
    let mut lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 1);
    lister.packing.target_bytes = 64;
    let run = rt.spawn(lister.run());
    while !run.is_finished() {
        spate_test::wait_until(HANG, "a held unit or the run's end", || {
            !feed.held.lock().unwrap().is_empty() || run.is_finished()
        });
        feed.confirm_newest();
    }
    rt.block_on(run).unwrap().unwrap();

    let published = feed.published.lock().unwrap().clone();
    assert_eq!(
        published
            .iter()
            .filter(|(_, key, _)| key == "data/b")
            .count(),
        4,
        "data/b is read in four ranges"
    );
    let events = job.events.lock().unwrap().clone();
    let mut confirmed = FastSet::default();
    let mut written = Vec::new();
    for event in &events {
        match event {
            Event::Confirmed(id) => {
                confirmed.insert(id.clone());
            }
            Event::Put(path, body) if path == CHECKPOINT => {
                let key = String::from_utf8(body.clone()).unwrap();
                for (id, unit_key, _) in &published {
                    if *unit_key <= key {
                        assert!(confirmed.contains(id), "{id} of {unit_key} before {key}");
                    }
                }
                written.push(key);
            }
            _ => {}
        }
    }
    assert_eq!(written, ["data/a", "data/b", "data/c"]);
}

/// Pins that a unit the feed refuses holds the checkpoint at the key
/// before its own, and fails the run with the refusal's class.
#[test]
fn a_failed_batch_entry_holds_the_checkpoint_before_its_key() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c", "data/d"]));
    let feed = KeyedFeed::new(&job.events, |key, _| match key {
        "data/c" => Reply::Reject(FeedErrorKind::Refused),
        _ => Reply::Confirm,
    });
    let err = rt.block_on(job.lister(feed, 2).run()).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/b"));
}

/// Pins that a unit whose publish times out on every attempt holds the
/// checkpoint at the key before its own, though a later key's unit was
/// confirmed first.
#[test]
fn a_timed_out_produce_holds_the_checkpoint() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c", "data/d", "data/e"]));
    let feed = KeyedFeed::new(&job.events, |key, _| match key {
        "data/c" => Reply::Hold,
        _ => Reply::Confirm,
    });
    let run = rt.spawn(job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 2).run());
    spate_test::wait_until(HANG, "data/d is confirmed while data/c is held", || {
        feed.keys().contains(&"data/d".to_owned())
    });
    let mut rejected = 0;
    while !run.is_finished() {
        spate_test::wait_until(HANG, "a held data/c or the run's end", || {
            !feed.held.lock().unwrap().is_empty() || run.is_finished()
        });
        if let Some((_, held)) = feed.held.lock().unwrap().pop() {
            held.reject(FeedError::new(
                FeedErrorKind::Retryable,
                "message timed out",
            ));
            rejected += 1;
            assert!(
                rejected <= LISTER_PUBLISH_ATTEMPTS,
                "published past the budget"
            );
        }
    }
    assert_eq!(rejected, LISTER_PUBLISH_ATTEMPTS);
    let err = rt.block_on(run).unwrap().unwrap_err();
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/b"));
    assert_eq!(job.checkpoint_writes(), ["data/b"]);
}

/// Pins that a key read in ranges is checkpointed only once every range
/// is confirmed: a refused last range holds the checkpoint at the key
/// before it.
#[test]
fn every_range_of_a_key_is_confirmed_before_it_is_checkpointed() {
    let rt = runtime();
    let rows: Vec<u8> = (0..25)
        .flat_map(|i| format!("row-{i:03}\n").into_bytes())
        .collect();
    for (reply, want) in [
        (
            (|_: &str, range: Option<SplitRange>| match range {
                Some(r) if r.end == 200 => Reply::Reject(FeedErrorKind::Refused),
                _ => Reply::Confirm,
            }) as fn(&str, Option<SplitRange>) -> Reply,
            "data/a",
        ),
        (|_, _| Reply::Confirm, "data/b"),
    ] {
        let job = Job::new();
        rt.block_on(async {
            job.put("data/a", b"row\n").await;
            job.put("data/b", &rows).await;
        });
        let feed = KeyedFeed::new(&job.events, reply);
        let mut lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 1);
        lister.packing.target_bytes = 64;
        let _ = rt.block_on(lister.run());
        assert_eq!(
            feed.published
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, key, _)| key == "data/b")
                .count(),
            4
        );
        assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some(want));
    }
}

/// Pins that an object of size 0 is not published and never becomes the
/// checkpoint, while a one-byte object is, that an empty object leaves
/// the checkpoint unwritten after it, and that a listing of empty objects
/// alone publishes and writes nothing.
#[test]
fn a_zero_byte_object_is_skipped_and_never_checkpointed() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(async {
        job.put("data/a", b"row\n").await;
        job.put("data/a0", b"").await;
        job.put("data/b", b"\n").await;
        job.put("data/x", b"").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 1).run())
        .unwrap();
    assert_eq!(feed.keys(), ["data/a", "data/b"]);
    // No write repeats the key before an empty object, mid-listing or at
    // the end.
    assert_eq!(job.checkpoint_writes(), ["data/a", "data/b"]);

    let empty = Job::new();
    rt.block_on(async {
        empty.put("data/x", b"").await;
        empty.put("data/y", b"").await;
    });
    let feed = KeyedFeed::confirming(&empty.events);
    rt.block_on(empty.lister(Arc::clone(&feed) as Arc<dyn Feed>, 1).run())
        .unwrap();
    assert!(feed.keys().is_empty());
    assert_eq!(rt.block_on(empty.checkpoint()), None);
}

/// Pins the write cadence: before every `checkpoint_every`-th next key
/// and once at the end.
#[test]
fn the_checkpoint_is_written_once_per_interval_of_listed_keys() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c", "data/d", "data/e"]));
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(job.lister(feed, 2).run()).unwrap();
    assert_eq!(job.checkpoint_writes(), ["data/b", "data/d", "data/e"]);
}

/// Pins that the checkpoint is the last key in the store's listing
/// order, which the lister does not sort.
#[test]
fn the_checkpoint_is_the_last_key_listed() {
    let rt = runtime();
    let job = Job {
        data: Arc::new(HookStore {
            reverse_list: true,
            ..HookStore::default()
        }),
        ..Job::new()
    };
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c"]));
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(
        job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert_eq!(feed.keys(), ["data/c", "data/b", "data/a"]);
    assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/a"));
}

/// Pins that a resume lists after the checkpoint's own bytes, for keys
/// `Path::from` would encode, and writes the listed key's bytes back.
#[test]
fn a_resume_lists_after_the_checkpoint_byte_for_byte() {
    let rt = runtime();
    let long = format!("data/{}", "k".repeat(1019));
    let long_next = format!("{long}2");
    assert_eq!(long.len(), 1024);
    for (first, second) in [
        ("data/a#1", "data/a#2"),
        ("data/\u{e9}1", "data/\u{e9}2"),
        (long.as_str(), long_next.as_str()),
    ] {
        let job = Job::new();
        rt.block_on(async {
            job.put_rows(&[first, second]).await;
            job.matched().await;
            job.seed_checkpoint(first.as_bytes()).await;
        });
        let feed = KeyedFeed::confirming(&job.events);
        rt.block_on(
            job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap();
        assert_eq!(
            *job.data.offsets.lock().unwrap(),
            [Path::parse(first).unwrap()]
        );
        assert_eq!(feed.keys(), [second]);
        assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some(second));
    }
}

/// Pins that a checkpoint that is not a key the lister could have
/// written, under its listing prefix, fails the run before it publishes,
/// quoting the body with its control characters escaped.
#[test]
fn a_checkpoint_that_is_not_an_addressable_key_under_the_prefix_is_fatal() {
    let rt = runtime();
    for body in [
        &b"\xff"[..],
        b"data//b",
        b"data/x/",
        b"data/a\nb",
        b"other/x",
        b"data",
    ] {
        let job = Job::new();
        rt.block_on(async {
            job.put_rows(&["data/a", "data/b"]).await;
            job.matched().await;
            job.seed_checkpoint(body).await;
        });
        let feed = KeyedFeed::confirming(&job.events);
        let err = rt
            .block_on(
                job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
                    .run(),
            )
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        let text = err.to_string();
        assert!(text.contains("checkpoint"), "{text}");
        assert!(!text.contains('\n'), "{text}");
        assert!(feed.keys().is_empty(), "{body:?}");
        if body == b"data/a\nb" {
            assert!(text.contains("a\\nb"), "{text}");
        }
        if body == b"other/x" {
            assert!(text.contains("prefix \"data\""), "{text}");
        }
    }
}

/// Pins that a 403 reading the checkpoint names `s3:ListBucket`.
#[test]
fn a_refused_checkpoint_read_names_s3_list_bucket() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        get: Some(|path| {
            (path.filename() == Some("checkpoint")).then(|| {
                Err(object_store::Error::PermissionDenied {
                    path: path.to_string(),
                    source: "403 Forbidden".into(),
                })
            })
        }),
        ..HookStore::default()
    });
    rt.block_on(job.matched());
    let feed = KeyedFeed::confirming(&job.events);
    let err = rt
        .block_on(job.lister(feed, CHECKPOINT_EVERY).run())
        .unwrap_err()
        .to_string();
    assert!(err.contains("s3:ListBucket"), "{err}");
}

/// Pins that a refused checkpoint write fails the run, naming the
/// checkpoint.
#[test]
fn a_failed_checkpoint_write_fails_the_run() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        put: Some(|path| {
            (path.filename() == Some("checkpoint")).then(|| {
                PutAnswer::Fail(object_store::Error::PermissionDenied {
                    path: path.to_string(),
                    source: "403 Forbidden".into(),
                })
            })
        }),
        ..HookStore::default()
    });
    rt.block_on(job.put_rows(&["data/a"]));
    let feed = KeyedFeed::confirming(&job.events);
    let err = rt
        .block_on(job.lister(feed, CHECKPOINT_EVERY).run())
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(
        err.to_string().contains("checkpoint at the job location"),
        "{err}"
    );
}

/// Pins that a checkpoint stored with its reply lost fails the run as
/// retryable, and the next run resumes after the stored key.
#[test]
fn a_checkpoint_written_with_its_reply_lost_resumes_after_it() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        put: Some(|path| {
            (path.filename() == Some("checkpoint")).then(|| {
                PutAnswer::StoreThenFail(object_store::Error::Generic {
                    store: "test",
                    source: "connection reset".into(),
                })
            })
        }),
        ..HookStore::default()
    });
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c"]));
    let feed = KeyedFeed::confirming(&job.events);
    let err = rt.block_on(job.lister(feed, 2).run()).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");

    let again = job.rerun();
    assert_eq!(rt.block_on(again.checkpoint()).as_deref(), Some("data/b"));
    let feed = KeyedFeed::confirming(&again.events);
    rt.block_on(again.lister(Arc::clone(&feed) as Arc<dyn Feed>, 2).run())
        .unwrap();
    assert_eq!(feed.keys(), ["data/c"]);
}

/// Pins that a run after one whose last unit the feed refused publishes
/// exactly the keys after the checkpoint the first run left.
#[test]
fn a_rejected_unit_holds_the_checkpoint_and_a_resumed_run_publishes_from_it() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c", "data/d"]));
    let feed = KeyedFeed::new(&job.events, |key, _| match key {
        "data/d" => Reply::Reject(FeedErrorKind::Refused),
        _ => Reply::Confirm,
    });
    rt.block_on(job.lister(feed, 2).run()).unwrap_err();
    assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/b"));

    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 2).run())
        .unwrap();
    assert_eq!(feed.keys(), ["data/c", "data/d"]);
}

/// Pins the cap on a checkpoint key: a key of the location's object cap
/// is checkpointed and read back, and one byte longer is published but
/// never checkpointed.
#[test]
fn a_key_above_the_location_cap_is_never_checkpointed() {
    let rt = runtime();
    let cap = LOCATION_OBJECT_MAX_BYTES as usize;
    let at_cap = format!("data/{}", "k".repeat(cap - 5));
    let over_cap = format!("data/{}", "k".repeat(cap - 4));
    for (long, want) in [(&at_cap, at_cap.as_str()), (&over_cap, "data/a")] {
        let job = Job::new();
        rt.block_on(job.put_rows(&["data/a", long]));
        let feed = KeyedFeed::confirming(&job.events);
        rt.block_on(
            job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap();
        assert_eq!(feed.keys(), ["data/a", long.as_str()]);
        assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some(want));

        let feed = KeyedFeed::confirming(&job.events);
        rt.block_on(job.lister(feed, CHECKPOINT_EVERY).run())
            .unwrap();
    }
}

/// Pins that a lister over a store it cannot resume on reads no
/// checkpoint, writes none, publishes every key and warns once.
#[test]
fn a_lister_that_cannot_resume_reads_and_writes_no_checkpoint() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        get: Some(|path| {
            assert_ne!(
                path.filename(),
                Some("checkpoint"),
                "the checkpoint is read"
            );
            None
        }),
        ..HookStore::default()
    });
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b", "data/c"]).await;
        job.matched().await;
        job.seed_checkpoint(b"data/b").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    let mut lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 1);
    lister.resume = false;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        rt.block_on(lister.run()).unwrap();
    });
    assert_eq!(feed.keys(), ["data/a", "data/b", "data/c"]);
    assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/b"));
    assert!(job.checkpoint_writes().is_empty());
    assert!(job.data.offsets.lock().unwrap().is_empty());
    let warned: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("keeps no checkpoint"))
        .collect();
    assert_eq!(warned.len(), 1, "{lines:#?}");
    assert!(
        warned[0].contains("WARN") && warned[0].contains(LOCATION),
        "{lines:#?}"
    );
}

/// Pins that a resumed run logs the location and the key it resumes
/// after.
#[test]
fn a_resumed_lister_logs_the_checkpoint_it_resumes_after() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b"]).await;
        job.matched().await;
        job.seed_checkpoint(b"data/a").await;
    });
    let lister = job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        rt.block_on(lister.run()).unwrap();
    });
    assert!(
        lines.iter().any(|l| l.contains("INFO")
            && l.contains("resuming the listing")
            && l.contains(LOCATION)
            && l.contains("\"data/a\"")),
        "{lines:#?}"
    );
}

/// Pins that a run with no checkpoint logs no resume.
#[test]
fn a_lister_with_no_checkpoint_logs_no_resume() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(async {
        job.put_rows(&["data/a"]).await;
        job.matched().await;
    });
    let lister = job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        rt.block_on(lister.run()).unwrap();
    });
    assert!(
        !lines.iter().any(|l| l.contains("resuming the listing")),
        "{lines:#?}"
    );
}

/// Pins that an empty listing ends without a checkpoint.
#[test]
fn an_empty_listing_writes_no_checkpoint() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.matched());
    rt.block_on(job.lister(KeyedFeed::confirming(&job.events), 1).run())
        .unwrap();
    assert!(job.checkpoint_writes().is_empty());
    assert_eq!(rt.block_on(job.checkpoint()), None);
}

/// Pins that a one-key listing at a fresh location checkpoints that key,
/// and sends no checkpoint delete there.
#[test]
fn a_one_key_listing_checkpoints_that_key() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a"]));
    rt.block_on(
        job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert_eq!(job.checkpoint_writes(), ["data/a"]);
    let events = job.events.lock().unwrap().clone();
    assert!(
        !events.contains(&Event::Delete(CHECKPOINT.to_owned())),
        "{events:#?}"
    );
}

/// Pins that a checkpoint at the last key publishes nothing and leaves
/// the checkpoint as it was.
#[test]
fn a_checkpoint_at_the_last_key_publishes_nothing() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b"]).await;
        job.matched().await;
        job.seed_checkpoint(b"data/b").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 1).run())
        .unwrap();
    assert!(feed.keys().is_empty());
    assert_eq!(*job.data.offsets.lock().unwrap(), [Path::from("data/b")]);
    assert!(job.checkpoint_writes().is_empty());
}

/// Pins that a checkpoint naming a key since deleted resumes after it.
#[test]
fn a_checkpoint_at_a_deleted_key_resumes_after_it() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(async {
        job.put_rows(&["data/a", "data/c"]).await;
        job.matched().await;
        job.seed_checkpoint(b"data/b").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(
        job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert_eq!(feed.keys(), ["data/c"]);
    assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/c"));
}

/// Pins the cadence `list_once` gives the lister: over 1,001 keys the
/// checkpoint is written before the 1,001st and at the end.
#[test]
fn list_once_writes_the_checkpoint_once_per_thousand_keys() {
    let rt = runtime();
    let data = Arc::new(object_store::memory::InMemory::new());
    let keys: Vec<String> = (0..1001).map(|i| format!("data/k{i:04}")).collect();
    rt.block_on(async {
        for key in &keys {
            data.put(&Path::from(key.as_str()), PutPayload::from_static(b"row\n"))
                .await
                .unwrap();
        }
    });
    let job = Job::new();
    let (feed, _) = spate_test::scripted_feed();
    stub_source(&rt, "http://127.0.0.1:1")
        .with_store(data)
        .with_location_store(Arc::clone(&job.ops) as Arc<dyn ObjectStore>)
        .list_once(&scripted_section(), Arc::new(feed))
        .unwrap();
    assert_eq!(
        job.checkpoint_writes(),
        [keys[999].clone(), keys[1000].clone()]
    );
}

/// Pins that a lister that cannot resume warns that it keeps no
/// checkpoint on a run that creates the fingerprint too.
#[test]
fn a_lister_that_cannot_resume_warns_at_a_new_location() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a"]));
    let mut lister = job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY);
    lister.resume = false;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        rt.block_on(lister.run()).unwrap();
    });
    assert!(
        lines
            .iter()
            .any(|l| l.contains("WARN") && l.contains("keeps no checkpoint")),
        "{lines:#?}"
    );
    assert!(job.checkpoint_writes().is_empty());
}

/// Pins that the checkpoint passes a key only once the unit holding it
/// is confirmed, though the feed confirms the newest unit first.
#[test]
fn a_checkpoint_never_passes_a_key_in_an_unconfirmed_bin() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c", "data/d", "data/e", "data/f"]));
    let feed = KeyedFeed::new(&job.events, |_, _| Reply::Hold);
    let lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 3);
    let run = rt.spawn(lister.run());
    while !run.is_finished() {
        spate_test::wait_until(HANG, "a held unit or the run's end", || {
            !feed.held.lock().unwrap().is_empty() || run.is_finished()
        });
        feed.confirm_newest();
    }
    rt.block_on(run).unwrap().unwrap();

    let published = feed.published.lock().unwrap().clone();
    let mut per_unit: FastMap<&str, usize> = FastMap::default();
    for (id, _, _) in &published {
        *per_unit.entry(id.as_str()).or_default() += 1;
    }
    assert!(per_unit.values().any(|&n| n >= 2), "{published:?}");
    let events = job.events.lock().unwrap().clone();
    let mut confirmed = FastSet::default();
    let mut writes = 0;
    for event in &events {
        match event {
            Event::Confirmed(id) => {
                confirmed.insert(id.clone());
            }
            Event::Put(path, body) if path == CHECKPOINT => {
                writes += 1;
                let key = String::from_utf8(body.clone()).unwrap();
                for (id, unit_key, _) in &published {
                    if *unit_key <= key {
                        assert!(confirmed.contains(id), "{id} of {unit_key} before {key}");
                    }
                }
            }
            _ => {}
        }
    }
    assert_eq!(writes, 2, "{events:#?}");
}
