use super::*;
use crate::source::split;

/// Pins that a notification unit naming a version sends it on every
/// window of a pinned read and on an unpinned read.
#[tokio::test]
async fn a_notification_unit_with_a_version_id_reads_that_version() {
    let (inner, entry) = thirty_bytes().await;
    let store = Arc::new(HeadStore::new(inner.clone(), 0));
    let msgs = fetch_from(
        Arc::clone(&store),
        entry.clone(),
        notified(Some("v1")),
        None,
    )
    .await;
    assert_eq!(assembled(&msgs)[0].1.len(), 30);
    let seen = store.requests();
    assert_eq!(seen.len(), 3, "{seen:?}");
    for (if_match, version, head) in seen {
        assert_eq!(if_match, entry.etag);
        assert_eq!(version.as_deref(), Some("v1"));
        assert!(!head);
    }

    let store = Arc::new(HeadStore::new(inner, 0));
    let unpinned = ObjectEntry {
        etag: None,
        ..entry
    };
    fetch_from(Arc::clone(&store), unpinned, notified(Some("v1")), None).await;
    assert_eq!(store.requests(), [(None, Some("v1".to_owned()), false)]);
}

/// Pins that a notification whose `versionId` is absent, null, `""` or
/// `"null"` reads the key, as a lister's unit does.
#[tokio::test]
async fn a_null_or_absent_version_id_reads_by_key() {
    let (inner, entry) = thirty_bytes().await;
    let scope = unit::Scope {
        bucket: Some("bucket".into()),
        prefix: Path::from(""),
    };
    let packing = split::Packing {
        target_bytes: 1 << 20,
        compression: config::ObjectCompression::None,
        delimiter: Some(b'\n'),
    };
    let mut origins = vec![Origin::Lister];
    for version in [
        None,
        Some(serde_json::Value::Null),
        Some("".into()),
        Some("null".into()),
    ] {
        let mut object = serde_json::json!({ "key": "k", "size": 30 });
        if let Some(version) = version {
            object["versionId"] = version;
        }
        let body = serde_json::json!({ "Records": [{
            "eventName": "ObjectCreated:Put",
            "s3": { "bucket": { "name": "bucket" }, "object": object },
        }]});
        let unit::Decoded::Read(cursors) =
            unit::decode(&serde_json::to_vec(&body).unwrap(), &scope, packing)
        else {
            panic!("the notification is not read");
        };
        origins.extend(cursors.into_iter().flatten().map(|part| part.origin));
    }
    assert_eq!(origins.len(), 5);
    for origin in origins {
        let store = Arc::new(HeadStore::new(inner.clone(), 0));
        fetch_from(Arc::clone(&store), entry.clone(), origin.clone(), None).await;
        let seen = store.requests();
        assert!(!seen.is_empty());
        assert!(
            seen.iter().all(|(_, version, _)| version.is_none()),
            "{origin:?}: {seen:?}"
        );
    }
}
