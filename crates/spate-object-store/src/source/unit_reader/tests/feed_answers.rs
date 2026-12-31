use super::*;

/// `Gone` settles a delivery, `Retryable` asks for the request again,
/// and any other kind fails with the feed's class.
#[test]
fn settled_reads_each_feed_answer() {
    let answer = |kind| settled(Err(FeedError::new(kind, "no")));
    assert_eq!(settled(Ok(())).unwrap(), Settled::Yes);
    assert_eq!(answer(FeedErrorKind::Gone).unwrap(), Settled::Yes);
    assert_eq!(answer(FeedErrorKind::Retryable).unwrap(), Settled::Later);
    let e = answer(FeedErrorKind::Fatal).unwrap_err();
    assert_eq!(e.class(), spate_core::error::ErrorClass::Fatal);
    assert_eq!(
        spate_core::error::chain(&e),
        "source error (Fatal): settling a unit: feed error (Fatal): no"
    );
}

/// Pins that a `Fatal` answer to `receive`, or to an `acknowledge` sent
/// from `commit` or from the sweep, stops the reader.
#[test]
fn a_fatal_answer_from_the_feed_stops_the_reader() {
    let fatal = |result: Result<(), SourceError>| {
        assert_eq!(
            result.unwrap_err().class(),
            spate_core::error::ErrorClass::Fatal
        );
    };
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, _rt) = reader_over(feed.clone(), None, None);
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    *feed.receive.lock().unwrap() = Some(FeedErrorKind::Fatal);
    fatal(reader.poll_events(Duration::ZERO).map(drop));

    *feed.receive.lock().unwrap() = None;
    let lane = partitions(&lanes_added(poll(&mut reader)));
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Fatal);
    reader.lanes[&lane[0]].tracker.set_terminal(5);
    fatal(reader.commit(&[(lane[0], 5)]));

    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, _rt) = reader_over(feed.clone(), None, None);
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    let lane = partitions(&lanes_added(poll(&mut reader)));
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Fatal);
    reader.lanes[&lane[0]].tracker.set_terminal(0);
    fatal(reader.poll_events(Duration::ZERO).map(drop));
}

/// Pins that a `receive` answered `Retryable` is tried again on the next
/// poll and stops nothing.
#[test]
fn a_retryable_receive_is_tried_again_on_the_next_poll() {
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, _rt) = reader_over(feed.clone(), None, None);
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    *feed.receive.lock().unwrap() = Some(FeedErrorKind::Retryable);
    assert_idle(poll(&mut reader));
    *feed.receive.lock().unwrap() = None;
    assert_eq!(lanes_added(poll(&mut reader)).len(), 1);
}

/// Pins that `feed_error` takes its class from the feed's error, for each
/// kind.
#[test]
fn feed_error_takes_the_class_of_the_feed_error() {
    use spate_core::error::ErrorClass;
    for (kind, class) in [
        (FeedErrorKind::Retryable, ErrorClass::Retryable),
        (FeedErrorKind::Fatal, ErrorClass::Fatal),
        (FeedErrorKind::Refused, ErrorClass::Fatal),
        (FeedErrorKind::Gone, ErrorClass::Fatal),
    ] {
        let e = FeedError::new(kind, "no");
        let err = feed_error("doing", &e);
        assert_eq!(err.class(), class, "{err}");
        assert_eq!(err.reason(), "doing");
        assert!(
            spate_core::error::find_source::<FeedError>(&err).is_some_and(|f| f.kind() == kind),
            "{err}"
        );
    }
}

/// Pins that a `Gone` or `Refused` answer to `receive`, and a `Refused`
/// answer to an `acknowledge` sent from `commit`, stops the reader.
#[test]
fn a_refused_or_gone_answer_from_the_feed_stops_the_reader() {
    use spate_core::error::ErrorClass;
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, _rt) = reader_over(feed.clone(), None, None);
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    for (kind, reason) in [
        (
            FeedErrorKind::Gone,
            "receiving from the feed: feed error (Gone): refused by the test",
        ),
        (
            FeedErrorKind::Refused,
            "receiving from the feed: feed error (Refused): refused by the test",
        ),
    ] {
        *feed.receive.lock().unwrap() = Some(kind);
        let Err(err) = reader.poll_events(Duration::ZERO) else {
            panic!("a {kind:?} answer to a receive did not stop the reader");
        };
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(
            spate_core::error::chain(&err),
            format!("source error (Fatal): {reason}")
        );
    }

    *feed.receive.lock().unwrap() = None;
    let lane = partitions(&lanes_added(poll(&mut reader)));
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Refused);
    reader.lanes[&lane[0]].tracker.set_terminal(5);
    let err = reader.commit(&[(lane[0], 5)]).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(
        spate_core::error::chain(&err),
        "source error (Fatal): settling a unit: feed error (Refused): refused by the test"
    );
}
