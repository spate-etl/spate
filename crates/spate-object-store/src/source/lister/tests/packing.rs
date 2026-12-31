use super::*;
use crate::source::split::{PACK_MEMBERS, PACKED_BODY_MAX_BYTES};
use crate::source::{config, split};

/// Pins that objects far below the split target share a unit, named in
/// listing order, whose id is the member set's.
/// Regression for #1483.
#[test]
fn small_objects_share_a_unit() {
    let rt = runtime();
    let (feed, script) = spate_test::scripted_feed();
    let objects = [
        ("data/a", &b"row\n"[..]),
        ("data/b", b"row\n"),
        ("data/c", b"row\n"),
        ("data/d", b"row\n"),
    ];
    let lister = packing_lister(&objects, Arc::new(feed));
    rt.block_on(lister.run()).unwrap();
    let published = script.published();
    assert_eq!(
        members(&published),
        [["data/a", "data/b", "data/c", "data/d"]]
    );
    let descriptor = SplitDescriptor::decode(&published[0].body).unwrap();
    let id = split::split_id_for(
        descriptor
            .objects
            .iter()
            .map(|o| (o.key.as_str(), o.etag.as_deref())),
    )
    .unwrap();
    assert_eq!(published[0].id, id);
}

/// The sizes of the units published over `n` one-byte objects.
fn unit_sizes_over(n: usize) -> (Vec<usize>, Vec<String>) {
    let rt = runtime();
    let keys: Vec<String> = (0..n).map(|i| format!("data/{i:05}")).collect();
    let objects: Vec<(&str, &[u8])> = keys.iter().map(|k| (k.as_str(), &b"x"[..])).collect();
    let (feed, script) = spate_test::scripted_feed();
    rt.block_on(packing_lister(&objects, Arc::new(feed)).run())
        .unwrap();
    let units = members(&script.published());
    let sizes = units.iter().map(Vec::len).collect();
    (sizes, units.into_iter().flatten().collect())
}

/// Pins that a unit holds at most sixteen objects, and that a listing
/// past that starts the next unit with every key published once.
#[test]
fn a_listing_past_the_member_cap_starts_a_second_unit() {
    assert_eq!(unit_sizes_over(16).0, [16]);
    assert_eq!(unit_sizes_over(17).0, [16, 1]);
    let (sizes, keys) = unit_sizes_over(4097);
    assert!(sizes.iter().all(|&n| n <= PACK_MEMBERS), "{sizes:?}");
    let want: Vec<String> = (0..4097).map(|i| format!("data/{i:05}")).collect();
    assert_eq!(keys, want);
}

/// The member keys of the units published over `objects` at a 64-byte
/// split target, reading `.zst` keys as zstd.
fn packed_at_64(objects: &[(&str, Vec<u8>)]) -> Vec<Unit> {
    let rt = runtime();
    let objects: Vec<(&str, &[u8])> = objects.iter().map(|(k, b)| (*k, b.as_slice())).collect();
    let (feed, script) = spate_test::scripted_feed();
    let mut lister = packing_lister(&objects, Arc::new(feed));
    lister.packing.target_bytes = 64;
    lister.packing.compression = config::ObjectCompression::Auto;
    rt.block_on(lister.run()).unwrap();
    script.published()
}

/// Pins that an object joins the open unit while the unit's bytes stay
/// at or under the split target, and starts the next one past it.
#[test]
fn a_unit_closes_before_its_bytes_pass_the_target() {
    let at = packed_at_64(&[
        ("data/a", vec![b'a'; 32]),
        ("data/b", vec![b'b'; 32]),
        ("data/c", vec![b'c'; 1]),
    ]);
    assert_eq!(members(&at), [vec!["data/a", "data/b"], vec!["data/c"]]);
    let over = packed_at_64(&[("data/a", vec![b'a'; 32]), ("data/b", vec![b'b'; 33])]);
    assert_eq!(members(&over), [["data/a"], ["data/b"]]);
}

/// Pins that only small whole objects share a unit: a cut object's
/// ranges and an object above the target read whole are units of their
/// own, minted as an unpacked object's are, and each closes the open
/// unit.
#[test]
fn a_mixed_listing_packs_only_small_whole_objects() {
    let published = packed_at_64(&[
        ("data/a", vec![b'a'; 4]),
        ("data/b", b"row\n".repeat(50)),
        ("data/c", vec![b'c'; 4]),
        ("data/e.zst", vec![b'e'; 65]),
        ("data/f", vec![b'f'; 4]),
        ("data/g", vec![b'g'; 4]),
    ]);
    let shape: Vec<(Vec<String>, bool)> = published
        .iter()
        .map(|u| {
            let d = SplitDescriptor::decode(&u.body).unwrap();
            (
                d.objects.into_iter().map(|o| o.key).collect(),
                d.range.is_some(),
            )
        })
        .collect();
    let unit = |keys: &[&str], ranged: bool| {
        (
            keys.iter().map(|k| (*k).to_owned()).collect::<Vec<_>>(),
            ranged,
        )
    };
    assert_eq!(
        shape,
        [
            unit(&["data/a"], false),
            unit(&["data/b"], true),
            unit(&["data/b"], true),
            unit(&["data/b"], true),
            unit(&["data/b"], true),
            unit(&["data/c"], false),
            unit(&["data/e.zst"], false),
            unit(&["data/f", "data/g"], false),
        ]
    );
    for u in &published {
        let d = SplitDescriptor::decode(&u.body).unwrap();
        if d.objects.len() == 1 && d.range.is_none() {
            let o = &d.objects[0];
            assert_eq!(
                u.id,
                split::split_id_for([(o.key.as_str(), o.etag.as_deref())]).unwrap(),
                "{} keeps an unpacked object's id",
                o.key
            );
        }
    }
}

/// Each published unit's id and member keys.
fn ids_and_members(units: &[Unit]) -> Vec<(String, Vec<String>)> {
    units
        .iter()
        .map(|u| u.id.clone())
        .zip(members(units))
        .collect()
}

/// Pins that a run resumed at a checkpoint packs the keys after it as
/// an uninterrupted run did, under the same ids, though a key before the
/// checkpoint was empty.
#[test]
fn a_resumed_run_mints_the_ids_the_first_run_minted_after_its_checkpoint() {
    for keys in [
        &[
            "data/a", "data/b", "data/c", "data/d", "data/e", "data/f", "data/g",
        ][..],
        &[
            "data/a", "data/a0", "data/b", "data/c", "data/d", "data/e", "data/f",
        ][..],
    ] {
        let rt = runtime();
        let job = Job::new();
        rt.block_on(async {
            for key in keys {
                let body: &[u8] = if *key == "data/a0" { b"" } else { b"row\n" };
                job.put(key, body).await;
            }
        });
        let (feed, script) = spate_test::scripted_feed();
        rt.block_on(job.lister(Arc::new(feed), 3).run()).unwrap();
        let after_c: Vec<(String, Vec<String>)> = ids_and_members(&script.published())
            .into_iter()
            .filter(|(_, m)| m.iter().all(|k| k.as_str() > "data/c"))
            .collect();
        // An empty key counts toward the checkpoint cadence, so it moves
        // where the units close, and only the keys are compared then.
        let empty_before = keys.contains(&"data/a0");
        if !empty_before {
            assert!(after_c.iter().any(|(_, m)| m.len() >= 2), "{after_c:?}");
        }

        let again = job.rerun();
        rt.block_on(again.seed_checkpoint(b"data/c"));
        let (feed, script) = spate_test::scripted_feed();
        rt.block_on(again.lister(Arc::new(feed), 3).run()).unwrap();
        let resumed = ids_and_members(&script.published());
        let resumed_keys: Vec<String> = resumed.iter().flat_map(|(_, m)| m.clone()).collect();
        let want: Vec<String> = keys
            .iter()
            .filter(|k| **k > "data/c")
            .map(|k| (*k).to_owned())
            .collect();
        assert_eq!(resumed_keys, want, "every key after the checkpoint, once");
        if !empty_before {
            assert_eq!(resumed, after_c);
        }
    }
}

/// Pins that a refused unit of several objects fails the run naming its
/// first object and how many it holds, and that a retry logs the count.
#[test]
fn a_refused_packed_unit_names_its_first_object_and_count() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b"]));
    let (feed, script) = spate_test::scripted_feed();
    script.refuse_next_publish(FeedErrorKind::Refused);
    let err = rt
        .block_on(job.lister(Arc::new(feed), CHECKPOINT_EVERY).run())
        .unwrap_err();
    let reason = err.to_string();
    assert!(reason.contains("of 2 objects from \"data/a\""), "{reason}");
    assert!(
        spate_core::error::find_source::<spate_core::feed::FeedError>(&err)
            .is_some_and(|f| f.kind() == FeedErrorKind::Refused),
        "{err}"
    );

    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a", "data/b"]));
    let (feed, script) = spate_test::scripted_feed();
    script.refuse_next_publish(FeedErrorKind::Retryable);
    let lister = job.lister(Arc::new(feed), CHECKPOINT_EVERY);
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        rt.block_on(lister.run()).unwrap();
    });
    assert!(
        lines
            .iter()
            .any(|l| l.contains("publishing it again") && l.contains("objects=2")),
        "{lines:#?}"
    );
}

/// Pins that a key the S3 client cannot address is a unit of its own,
/// and that the keys listed around it share a unit without it.
#[test]
fn an_unaddressable_key_is_never_packed() {
    let rt = runtime();
    let (feed, script) = spate_test::scripted_feed();
    let lister = served_lister(
        vec![list_page(
            &[("data/a", 7), ("data/d//dbl.ndjson", 7), ("data/e", 7)],
            None,
        )],
        Arc::new(feed),
    );
    rt.block_on(lister.run()).unwrap();
    assert_eq!(
        members(&script.published()),
        [vec!["data/d//dbl.ndjson"], vec!["data/a", "data/e"]]
    );
}

/// Pins that an unaddressable key on a later page leaves the units of
/// the addressable keys around it as they are without it.
#[test]
fn an_unaddressable_key_between_pages_leaves_the_bins_alone() {
    let rt = runtime();
    let run = |second: &[(&str, u64)]| {
        let (feed, script) = spate_test::scripted_feed();
        let lister = served_lister(
            vec![
                list_page(&[("data/a", 7), ("data/b", 7)], Some("1")),
                list_page(second, None),
            ],
            Arc::new(feed),
        );
        rt.block_on(lister.run()).unwrap();
        ids_and_members(&script.published())
            .into_iter()
            .filter(|(_, m)| !m.iter().any(|k| k.contains("//")))
            .collect::<Vec<_>>()
    };
    let without = run(&[("data/c", 7), ("data/d", 7)]);
    let with = run(&[("data/c", 7), ("data/x//y", 7), ("data/d", 7)]);
    assert!(without.iter().all(|(_, m)| m.len() >= 2), "{without:?}");
    assert_eq!(with, without);
}

/// One listing page whose objects all carry `etag`, unescaped in XML.
fn page_with_etag(keys: &[String], etag: &str) -> String {
    let contents: String = keys
        .iter()
        .map(|key| {
            let key = key.replace('&', "&amp;").replace('<', "&lt;");
            format!(
                "<Contents><Key>{key}</Key><LastModified>2026-10-11T13:38:17.000Z\
                 </LastModified><ETag>&quot;{etag}&quot;</ETag><Size>1</Size></Contents>"
            )
        })
        .collect();
    format!("<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>")
}

/// A key of `len` bytes: `data/`, then `"`, then `tag`.
fn long_key(len: usize, tag: char) -> String {
    format!("data/{}{tag}", "\"".repeat(len - "data/".len() - 1))
}

/// Pins that sixteen keys of S3's longest, each escaping to two bytes a
/// byte, with a multipart ETag, pack into one unit whose body, with its
/// id, stays under the packed body cap.
#[test]
fn a_bin_of_long_keys_stays_under_the_body_cap() {
    let rt = runtime();
    let keys: Vec<String> = ('a'..='p').map(|t| long_key(1024, t)).collect();
    let (feed, script) = spate_test::scripted_feed();
    let lister = served_lister(
        vec![page_with_etag(
            &keys,
            "0123456789abcdef0123456789abcdef-10000",
        )],
        Arc::new(feed),
    );
    rt.block_on(lister.run()).unwrap();
    let published = script.published();
    assert_eq!(members(&published), std::slice::from_ref(&keys));
    assert!(members(&published)[0].iter().all(|k| k.len() == 1024));
    let unit = &published[0];
    assert!(
        unit.body.len() + unit.id.len() <= PACKED_BODY_MAX_BYTES,
        "{} body bytes and a {}-byte id",
        unit.body.len(),
        unit.id.len()
    );
}

/// Pins that a key past the packing cap is a unit of its own between
/// keys of S3's longest that pack.
#[test]
fn a_key_past_the_packing_cap_is_published_alone() {
    let rt = runtime();
    let keys = vec![
        long_key(1024, 'a'),
        long_key(1024, 'b'),
        long_key(1025, 'c'),
        long_key(1024, 'd'),
        long_key(1024, 'e'),
    ];
    let (feed, script) = spate_test::scripted_feed();
    let lister = served_lister(vec![page_with_etag(&keys, "e")], Arc::new(feed));
    rt.block_on(lister.run()).unwrap();
    assert_eq!(
        members(&script.published()),
        [
            vec![keys[0].clone(), keys[1].clone()],
            vec![keys[2].clone()],
            vec![keys[3].clone(), keys[4].clone()],
        ]
    );
}

/// Pins that a unit that cannot be minted fails the run as fatal. Direct,
/// since no listing can reach it.
#[test]
fn a_unit_that_cannot_be_minted_fails_the_run() {
    let rt = runtime();
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let lister = lister(store, Arc::new(MemoryFeed::new()));
    let err = rt
        .block_on(lister.publish_unit(
            Err(split::split_id_for(std::iter::empty()).unwrap_err()),
            &mut VecDeque::new(),
            &mut Published::default(),
        ))
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(err.reason().starts_with("minting a unit: cannot"), "{err}");
}
