use super::*;
use crate::source::error;

/// Pins that a fingerprint reported present and then read as absent on
/// both passes fails the lister after exactly two conditional creates.
#[test]
fn a_fingerprint_absent_after_two_refused_creates_fails_the_lister() {
    let store = HookStore {
        creates_exist: true,
        ..HookStore::default()
    };
    let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
    let err = runtime()
        .block_on(write_fingerprint(&store, &location, "mine"))
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("read as absent twice"), "{err}");
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 2);
}

/// Pins that a lister creating the fingerprint deletes a checkpoint it
/// finds before its first publish, and lists from the start.
#[test]
fn a_lister_that_creates_the_fingerprint_lists_from_the_start() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b", "data/c"]).await;
        job.seed_checkpoint(b"data/b").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(
        job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert_eq!(feed.keys(), ["data/a", "data/b", "data/c"]);
    let events = job.events.lock().unwrap().clone();
    let deleted = events
        .iter()
        .position(|e| *e == Event::Delete(CHECKPOINT.to_owned()))
        .expect("the checkpoint is deleted");
    let first = events
        .iter()
        .position(|e| matches!(e, Event::Published(_)))
        .unwrap();
    assert!(deleted < first, "{events:#?}");
}

/// Pins that a run whose fingerprint create was stored but answered with
/// an error goes on with that fingerprint, and lists from the start where
/// an earlier checkpoint was.
#[test]
fn a_lost_fingerprint_create_reply_leaves_no_foreign_checkpoint() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        put: Some(|path| {
            (path.filename() == Some("fingerprint")).then(|| {
                PutAnswer::StoreThenFail(object_store::Error::Generic {
                    store: "S3",
                    source: "connection reset".into(),
                })
            })
        }),
        ..HookStore::default()
    });
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b", "data/c"]).await;
        job.seed_checkpoint(b"data/b").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(
        job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert_eq!(feed.keys(), ["data/a", "data/b", "data/c"]);
}

/// Pins that a lister resumes on a store that applies a conditional
/// create over an existing object, and that it sends no create there.
#[test]
fn a_store_that_ignores_conditional_create_still_resumes() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        creates_overwrite: true,
        ..HookStore::default()
    });
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b", "data/c"]).await;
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
    assert_eq!(job.ops.create_calls.load(Ordering::SeqCst), 0);
}

/// Pins that a checkpoint found beside no fingerprint is deleted with an
/// INFO line naming the location, by a run that keeps a checkpoint and by
/// one that keeps none.
#[test]
fn a_deleted_foreign_checkpoint_is_logged() {
    let rt = runtime();
    for resume in [true, false] {
        let job = Job::new();
        rt.block_on(async {
            job.put_rows(&["data/a"]).await;
            job.seed_checkpoint(b"data/a").await;
        });
        let mut lister = job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY);
        lister.resume = resume;
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            rt.block_on(lister.run()).unwrap();
        });
        assert!(
            lines.iter().any(|l| l.contains("INFO")
                && l.contains("deleted a checkpoint")
                && l.contains(LOCATION)),
            "{lines:#?}"
        );
        let events = job.events.lock().unwrap().clone();
        assert!(
            events.contains(&Event::Delete(CHECKPOINT.to_owned())),
            "resume {resume}: {events:#?}"
        );
    }
}

/// Pins that a refused delete of a checkpoint found beside no
/// fingerprint fails the run as fatal before it creates the fingerprint
/// or publishes, and leaves the checkpoint in place.
#[test]
fn a_refused_checkpoint_delete_is_fatal() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        delete: Some(|path| (path.filename() == Some("checkpoint")).then(|| refused_delete(path))),
        ..HookStore::default()
    });
    rt.block_on(async {
        job.put_rows(&["data/a"]).await;
        job.seed_checkpoint(b"data/a").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    let err = rt
        .block_on(
            job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(feed.keys().is_empty());
    assert!(
        rt.block_on(job.ops.inner.head(&Path::from("jobs/a/fingerprint")))
            .is_err()
    );
    assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/a"));
}

/// Pins that the S3 client's own reply to a `DeleteObjects` entry refused
/// with `AccessDenied` classifies as fatal, so a change to the text
/// `object_store` gives that entry fails here.
#[test]
fn the_s3_clients_refused_delete_entry_is_fatal() {
    let endpoint = test_servers::reply_server(
        "200 OK",
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Error><Key>jobs/a/checkpoint</Key><Code>AccessDenied</Code>\
         <Message>Access Denied</Message></Error></DeleteResult>"
            .to_owned(),
    );
    let store = test_servers::store_at(&endpoint);
    let e = runtime()
        .block_on(store.delete(&Path::from(CHECKPOINT)))
        .unwrap_err();
    assert_eq!(error::classify_store_error(&e), ErrorClass::Fatal, "{e}");
}

/// Pins that a refused read of a checkpoint beside no fingerprint fails
/// the run before it creates the fingerprint or publishes.
#[test]
fn a_refused_checkpoint_head_beside_no_fingerprint_fails_the_run() {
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
    rt.block_on(job.put_rows(&["data/a"]));
    let feed = KeyedFeed::confirming(&job.events);
    let err = rt
        .block_on(
            job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(feed.keys().is_empty());
    assert!(
        rt.block_on(job.ops.inner.head(&Path::from("jobs/a/fingerprint")))
            .is_err()
    );
}

/// Pins that a checkpoint gone between its read and its delete, deleted
/// by another run, leaves the run listing the whole prefix.
#[test]
fn a_checkpoint_deleted_before_its_delete_lands_is_accepted() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        delete: Some(|path| {
            (path.filename() == Some("checkpoint")).then(|| object_store::Error::NotFound {
                path: path.to_string(),
                source: "deleted by another run".into(),
            })
        }),
        ..HookStore::default()
    });
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b"]).await;
        job.seed_checkpoint(b"data/a").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(
        job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert_eq!(feed.keys(), ["data/a", "data/b"]);
}

/// Pins that a fingerprint another lister wrote after a failed create
/// refuses the run, on a store that ignores `If-None-Match`, and is left
/// as it was.
#[test]
fn a_rivals_fingerprint_is_found_before_a_create_is_repeated() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        creates_overwrite: true,
        ..HookStore::default()
    });
    rt.block_on(job.put_rows(&["data/a"]));
    let outage = ("PUT", "fingerprint", Lost::ToRival(b"theirs"));
    job.ops.outages.lock().unwrap().push(outage);
    let feed = KeyedFeed::confirming(&job.events);
    let err = rt
        .block_on(
            job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(err.to_string().contains("theirs"), "{err}");
    assert!(feed.keys().is_empty());
    let stored = rt.block_on(async {
        let got = job.ops.inner.get(&Path::from("jobs/a/fingerprint")).await;
        got.unwrap().bytes().await.unwrap()
    });
    assert_eq!(stored.as_ref(), b"theirs");
}
