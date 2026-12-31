use super::*;

/// Pins what a message names: a UTF-8 key, the empty key included, is the
/// unit's id and the value its body, a message with no key takes its own
/// position as its id, and its attempts count under its publish identity: a
/// retry copy's `spate.origin`, a work message's own position. A non-UTF-8
/// key names no unit, and the message is kept as read for the dead-letter
/// topic.
#[test]
fn a_message_names_a_unit_by_its_key() {
    let topics = &core(10).topics;
    let unit_of = |read: Read| match read {
        Read::Unit { unit, identity } => (unit, identity.to_string()),
        other => panic!("{other:?}"),
    };
    let origin = Some(&b"units/3/4"[..]);
    let none = || None;
    assert_eq!(
        unit_of(read(
            ("units-retry", 0, 7),
            Some(b"day-1"),
            Some(b"body"),
            origin,
            none,
            topics,
        )),
        (Unit::new("day-1", b"body".to_vec()), "units/3/4".to_owned())
    );
    let (unit, identity) = unit_of(read(
        ("units", 1, 5),
        Some(b"empty"),
        None,
        None,
        none,
        topics,
    ));
    assert!(unit.body.is_empty());
    assert_eq!(identity, "units/1/5");
    assert_eq!(
        unit_of(read(
            ("units", 1, 6),
            Some(b""),
            Some(b"raw"),
            None,
            none,
            topics
        )),
        (Unit::new("", b"raw".to_vec()), "units/1/6".to_owned())
    );
    assert_eq!(
        unit_of(read(
            ("units", 2, 9),
            None,
            Some(b"raw"),
            origin,
            none,
            topics
        )),
        (
            Unit::new("units/2/9", b"raw".to_vec()),
            "units/2/9".to_owned()
        )
    );
    assert_eq!(
        unit_of(read(
            ("units-retry", 0, 7),
            None,
            Some(b"raw"),
            origin,
            none,
            topics
        )),
        (
            Unit::new("units-retry/0/7", b"raw".to_vec()),
            "units/3/4".to_owned()
        )
    );
    assert_eq!(
        unit_of(read(
            ("units-retry", 0, 7),
            None,
            Some(b"raw"),
            None,
            none,
            topics
        )),
        (
            Unit::new("units-retry/0/7", b"raw".to_vec()),
            "units-retry/0/7".to_owned()
        )
    );
    let (unit, identity) = unit_of(read(("units", 0, 3), None, None, None, none, topics));
    assert_eq!(unit, Unit::new("units/0/3", Vec::new()));
    assert_eq!(identity, "units/0/3");
    let key = Some(&[0xff, 0xfe][..]);
    let received = || {
        Some(OwnedHeaders::new().insert(Header {
            key: "h",
            value: None::<&[u8]>,
        }))
    };
    match read(
        ("units-retry", 0, 1),
        key,
        Some(b"raw"),
        origin,
        received,
        topics,
    ) {
        Read::NoUnit(out) => {
            assert_eq!(&*out.topic, "units-retry");
            assert_eq!(out.partition, None);
            assert_eq!(out.key.as_deref(), key);
            assert_eq!(out.payload.as_deref(), Some(&b"raw"[..]));
            let OutHeaders::Received(headers) = &out.headers else {
                panic!("{:?}", out.headers)
            };
            assert_eq!(headers.count(), 1);
            assert_eq!(
                headers.get(0),
                Header {
                    key: "h",
                    value: None
                }
            );
        }
        other => panic!("{other:?}"),
    }
    match read(("units", 0, 2), key, None, None, none, topics) {
        Read::NoUnit(out) => assert!(built(&out).is_empty()),
        other => panic!("{other:?}"),
    }
}

/// Pins that a transient consumer error is returned by the next `receive`
/// alone, ahead of the units buffered, and that the call after it returns
/// those units.
#[test]
fn a_transient_consumer_error_is_returned_once() {
    let feed = idle_feed();
    buffer_one(&feed);
    feed.core
        .lock()
        .signal
        .fail_soon(spate_core::feed::FeedError::new(
            FeedErrorKind::Retryable,
            "broker down",
        ));
    let error = feed.receive(8).unwrap_err();
    assert_eq!(error.kind(), FeedErrorKind::Retryable);
    assert_eq!(feed.receive(8).unwrap().len(), 1);
}

/// Pins that a waker set while units are buffered is woken at once, and one
/// set with none buffered is not.
#[test]
fn a_waker_set_with_units_buffered_wakes_at_once() {
    let feed = idle_feed();
    let (idle, idle_park) = wake_channel();
    feed.set_waker(idle);
    assert!(
        !idle_park.park(Duration::ZERO),
        "woken with nothing buffered"
    );
    buffer_one(&feed);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    assert!(park.park(Duration::ZERO), "not woken");
}

/// Pins that a `receive` leaving units buffered wakes the reader again, and
/// one that empties the buffer does not.
#[test]
fn a_receive_leaving_units_buffered_wakes_the_reader_again() {
    let feed = idle_feed();
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        for offset in 0..2 {
            let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
            let ready = ready(&feed.core, receipt, offset);
            st.ready.push_back(ready);
        }
    }
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    assert!(park.park(Duration::ZERO), "not woken at the waker's set");

    assert_eq!(feed.receive(1).unwrap().len(), 1);
    assert!(
        park.park(Duration::ZERO),
        "a unit left buffered woke nothing"
    );
    assert_eq!(feed.receive(1).unwrap().len(), 1);
    assert!(
        !park.park(Duration::ZERO),
        "an emptied buffer woke the reader"
    );
}

/// Pins that `renew` keeps a handed receipt, answers a receipt the feed no
/// longer holds as gone, and answers every receipt with the latched error
/// once the feed latches.
#[test]
fn renew_keeps_a_held_receipt_until_the_feed_latches() {
    let feed = idle_feed();
    buffer_one(&feed);
    let receipt = feed.receive(1).unwrap().pop().unwrap().receipt;
    assert_eq!(feed.renew(receipt), Ok(()));
    let unknown = feed.renew(Receipt(u64::MAX)).unwrap_err();
    assert_eq!(unknown.kind(), FeedErrorKind::Gone);

    let latched = feed.core.latch("probe");
    assert_eq!(feed.renew(receipt), Err(latched));
}

/// Pins that a confirmed attempt write wakes the reader.
#[test]
fn an_admitted_unit_wakes_the_reader() {
    let feed = idle_feed();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    feed.core.lock().tracker.assign([tp(0)]);
    let entry = gated(&feed.core, 0);
    let write = attempt_write(&feed.core, entry);
    feed.core.settle(write, Ok(()));
    assert!(park.park(Duration::ZERO), "not woken");
}
