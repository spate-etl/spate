use super::*;

/// Pins that a 403 on the end marker's HEAD, a read, names
/// `s3:ListBucket`.
#[test]
fn a_refused_end_marker_read_names_s3_list_bucket() {
    let store = HookStore {
        get: Some(|path| {
            Some(Err(object_store::Error::PermissionDenied {
                path: path.to_string(),
                source: "403 Forbidden".into(),
            }))
        }),
        ..HookStore::default()
    };
    let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
    let err = runtime()
        .block_on(delete_end(&store, &location))
        .unwrap_err()
        .to_string();
    assert!(err.contains("s3:ListBucket"), "{err}");
}

/// Pins that a location with no end marker logs no delete.
#[test]
fn a_location_with_no_end_marker_logs_no_delete() {
    let store = HookStore::default();
    let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
    let rt = runtime();
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        rt.block_on(delete_end(&store, &location)).unwrap();
    });
    assert!(
        !lines.iter().any(|l| l.contains("deleted the end marker")),
        "{lines:#?}"
    );
}

/// Pins that a refused delete of an earlier end marker fails the run as
/// fatal before it publishes, and leaves the marker in place.
#[test]
fn a_refused_end_marker_delete_fails_the_run() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        delete: Some(|path| (path.filename() == Some("end")).then(|| refused_delete(path))),
        ..HookStore::default()
    });
    rt.block_on(async {
        job.put_rows(&["data/a"]).await;
        job.matched().await;
        job.ops
            .inner
            .put(
                &Path::from("jobs/a/end"),
                PutPayload::from_static(b"run=earlier\n"),
            )
            .await
            .unwrap();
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
        rt.block_on(job.ops.inner.head(&Path::from("jobs/a/end")))
            .is_ok()
    );
}

/// Pins that the end marker is written once, after the feed confirmed
/// every unit and after the last checkpoint write, with the feed
/// confirming later units first.
#[test]
fn the_end_marker_follows_every_confirmation_and_the_last_checkpoint() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b", "data/c"]));
    let feed = KeyedFeed::new(&job.events, |_, _| Reply::Hold);
    let run = rt.spawn(job.lister(Arc::clone(&feed) as Arc<dyn Feed>, 1).run());
    while !run.is_finished() {
        spate_test::wait_until(HANG, "a held unit or the run's end", || {
            !feed.held.lock().unwrap().is_empty() || run.is_finished()
        });
        feed.confirm_newest();
    }
    rt.block_on(run).unwrap().unwrap();
    let events = job.events.lock().unwrap().clone();
    let at = |want: &dyn Fn(&Event) -> bool| events.iter().rposition(want).unwrap();
    let end = events
        .iter()
        .position(|e| matches!(e, Event::Put(path, _) if path == END))
        .expect("an end marker");
    assert_eq!(end, events.len() - 1, "{events:#?}");
    assert!(
        at(&|e| matches!(e, Event::Confirmed(_))) < end,
        "{events:#?}"
    );
    assert!(
        at(&|e| matches!(e, Event::Put(path, _) if path == CHECKPOINT)) < end,
        "{events:#?}"
    );
    assert!(is_marker(&rt.block_on(job.end()).unwrap()));
}

/// Pins that a rerun deletes the marker a finished run left before its
/// first publish, and writes one holding another run id.
#[test]
fn a_rerun_after_a_finished_run_replaces_its_marker() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a"]));
    rt.block_on(
        job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    let first = rt.block_on(job.end()).unwrap();

    let again = job.rerun();
    rt.block_on(again.put_rows(&["data/b"]));
    rt.block_on(
        again
            .lister(KeyedFeed::confirming(&again.events), CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    let events = again.events.lock().unwrap().clone();
    let deleted = events
        .iter()
        .position(|e| *e == Event::Delete(END.to_owned()))
        .expect("the earlier marker is deleted");
    let published = events
        .iter()
        .position(|e| matches!(e, Event::Published(_)))
        .unwrap();
    assert!(deleted < published, "{events:#?}");
    let second = rt.block_on(again.end()).unwrap();
    assert!(
        is_marker(&first) && is_marker(&second),
        "{first:?} {second:?}"
    );
    assert_ne!(first, second);
    assert!(second.len() as u64 <= LOCATION_OBJECT_MAX_BYTES);
}

/// Pins that a run whose checkpoint is the last key publishes nothing
/// and still writes the end marker.
#[test]
fn a_rerun_after_its_last_checkpoint_publishes_nothing_and_writes_the_marker() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(async {
        job.put_rows(&["data/a", "data/b"]).await;
        job.matched().await;
        job.seed_checkpoint(b"data/b").await;
    });
    let feed = KeyedFeed::confirming(&job.events);
    rt.block_on(
        job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert!(feed.keys().is_empty());
    assert!(is_marker(&rt.block_on(job.end()).unwrap()));
}

/// Pins that a run writes the end marker whatever it publishes: nothing,
/// only empty objects, one object, and a window's worth and one more,
/// each marker after every confirmation.
#[test]
fn a_lister_run_writes_its_marker_whatever_it_publishes() {
    let rt = runtime();
    for (objects, empty) in [
        (0, false),
        (2, true),
        (1, false),
        (LISTER_IN_FLIGHT, false),
        (LISTER_IN_FLIGHT + 1, false),
    ] {
        let job = Job::new();
        rt.block_on(async {
            for i in 0..objects {
                let body: &[u8] = if empty { b"" } else { b"row\n" };
                job.put(&format!("data/{i:03}"), body).await;
            }
        });
        let feed = KeyedFeed::confirming(&job.events);
        rt.block_on(
            job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap();
        let want = if empty { 0 } else { objects };
        assert_eq!(feed.keys().len(), want, "{objects} objects");
        let events = job.events.lock().unwrap().clone();
        let end = events
            .iter()
            .position(|e| matches!(e, Event::Put(path, _) if path == END))
            .unwrap_or_else(|| panic!("{objects} objects: no marker"));
        assert!(
            !events[end..]
                .iter()
                .any(|e| matches!(e, Event::Confirmed(_))),
            "{objects} objects: {events:#?}"
        );
    }
}

/// Pins that the end marker is an overwrite: a store answering every
/// conditional create `AlreadyExists` still gets the marker, and the run
/// sends no create.
#[test]
fn the_end_marker_is_written_without_a_conditional_create() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        creates_exist: true,
        ..HookStore::default()
    });
    rt.block_on(async {
        job.put_rows(&["data/a"]).await;
        job.matched().await;
    });
    rt.block_on(
        job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    assert!(is_marker(&rt.block_on(job.end()).unwrap()));
    assert_eq!(job.ops.create_calls.load(Ordering::SeqCst), 0);
}

/// Pins that a refused end marker write fails the run as fatal, naming
/// the marker and the location.
#[test]
fn a_failed_end_marker_write_fails_the_run() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        put: Some(|path| {
            (path.filename() == Some("end")).then(|| {
                PutAnswer::Fail(object_store::Error::PermissionDenied {
                    path: path.to_string(),
                    source: "403 Forbidden".into(),
                })
            })
        }),
        ..HookStore::default()
    });
    rt.block_on(job.put_rows(&["data/a"]));
    let err = rt
        .block_on(
            job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    let text = err.to_string();
    assert!(
        text.contains("end at the job location") && text.contains(LOCATION),
        "{text}"
    );
    assert_eq!(rt.block_on(job.end()), None);
}

/// Pins that an end marker stored with its reply lost fails the run as
/// retryable after every unit was confirmed, and that the next run
/// deletes it before its first publish and writes its own.
#[test]
fn an_end_marker_stored_with_its_reply_lost_fails_the_run() {
    let rt = runtime();
    let job = Job::with_ops(HookStore {
        put: Some(|path| {
            (path.filename() == Some("end")).then(|| {
                PutAnswer::StoreThenFail(object_store::Error::Generic {
                    store: "test",
                    source: "connection reset".into(),
                })
            })
        }),
        ..HookStore::default()
    });
    rt.block_on(job.put_rows(&["data/a", "data/b"]));
    let err = rt
        .block_on(
            job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY)
                .run(),
        )
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    let first = rt
        .block_on(job.end())
        .expect("the marker reached the store");
    let events = job.events.lock().unwrap().clone();
    let end = events
        .iter()
        .position(|e| matches!(e, Event::Put(path, _) if path == END))
        .unwrap();
    assert_eq!(
        events[..end]
            .iter()
            .filter(|e| matches!(e, Event::Confirmed(_)))
            .count(),
        1,
        "the two keys' one unit: {events:#?}"
    );

    let again = job.rerun();
    rt.block_on(
        again
            .lister(KeyedFeed::confirming(&again.events), CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    let events = again.events.lock().unwrap().clone();
    assert_eq!(
        events.first(),
        Some(&Event::Delete(END.to_owned())),
        "{events:#?}"
    );
    assert_ne!(rt.block_on(again.end()).unwrap(), first);
}

/// Pins that every attempt at the end marker writes the same run id, so a
/// worker that read the first one sees no other lister run.
#[test]
fn an_end_marker_written_again_names_the_same_run() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a"]));
    let outage = ("PUT", "end", Lost::Reply);
    job.ops.outages.lock().unwrap().push(outage);
    rt.block_on(
        job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY)
            .run(),
    )
    .unwrap();
    let events = job.events.lock().unwrap().clone();
    let written: Vec<&Vec<u8>> = events
        .iter()
        .filter_map(|e| match e {
            Event::Put(path, body) if path == END => Some(body),
            _ => None,
        })
        .collect();
    assert_eq!(written.len(), 2, "{events:#?}");
    assert_eq!(written[0], written[1]);
}
