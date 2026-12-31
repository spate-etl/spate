use super::*;

/// Listed keys a read must address verbatim. `Path::from` percent-encodes
/// every one except `dir/a b.ndjson`.
const ENCODED_KEYS: [&str; 4] = [
    "dir/a b.ndjson",
    "dir/a%20b.ndjson",
    "dir/x#y[1].ndjson",
    "dir/\u{e9}.ndjson",
];

async fn seeded_verbatim(keys: &[&str]) -> Arc<dyn ObjectStore> {
    let store = InMemory::new();
    for key in keys {
        store
            .put(
                &Path::parse(*key).unwrap(),
                PutPayload::from(key.as_bytes().to_vec()),
            )
            .await
            .unwrap();
    }
    Arc::new(store)
}

/// Each key with its body (the key's bytes), sorted as the listing is.
fn verbatim_bodies() -> Vec<(String, Vec<u8>)> {
    let mut want: Vec<_> = ENCODED_KEYS
        .iter()
        .map(|k| ((*k).to_owned(), k.as_bytes().to_vec()))
        .collect();
    want.sort();
    want
}

/// A ranged read fetches each listed object under the key the listing
/// gave, whatever characters it holds. Regression for #1081.
#[tokio::test]
async fn ranged_read_fetches_the_listed_key_verbatim() {
    let store = seeded_verbatim(&ENCODED_KEYS).await;
    let slice = listed(&store).await;
    assert!(slice.iter().all(|e| e.etag.is_some()));
    let got = assembled(&collect_fetch(store, slice, 0, 4, 64).await);
    assert_eq!(got, verbatim_bodies());
}

/// The no-ETag streaming read fetches each listed object under the key
/// the listing gave. Regression for #1081.
#[tokio::test]
async fn streaming_read_fetches_the_listed_key_verbatim() {
    let store = seeded_verbatim(&ENCODED_KEYS).await;
    let mut slice = listed(&store).await;
    for entry in &mut slice {
        entry.etag = None;
    }
    let got = assembled(&collect_fetch(store, slice, 0, 4, 64).await);
    assert_eq!(got, verbatim_bodies());
}

/// A key that is not a valid store path poisons the unit as `NotFound`
/// on both read paths, before any GET, and does not fail the pipeline.
#[tokio::test]
async fn an_unparseable_key_poisons_the_split() {
    for etag in [Some("\"e\""), None] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let slice = vec![entry("dir//x.ndjson", 1, etag)];
        let msgs = collect_fetch(store, slice, 0, 4, 64).await;
        let poison = msgs.iter().find_map(|m| match m {
            ChunkMsg::LaneFailed(SplitFailure::Poison(kind, reason)) => {
                Some((*kind, reason.clone()))
            }
            _ => None,
        });
        let (kind, reason) = poison.expect("an unparseable key is split poison");
        assert_eq!(kind, PoisonKind::NotFound);
        assert!(
            reason.contains("\"dir//x.ndjson\" is not an object key"),
            "{reason}"
        );
    }
}

/// A key that parses to a different key poisons the unit rather than
/// reading the object the parsed key names. Regression for #1116.
#[tokio::test]
async fn a_key_the_store_would_rewrite_poisons_the_split() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("p/a", b"other\n")]).await);
    let msgs = collect_fetch(store, vec![entry("/p/a", 6, None)], 0, 4, 64).await;
    assert!(
        !msgs.iter().any(|m| matches!(m, ChunkMsg::Chunk(_))),
        "no bytes of p/a are read for /p/a"
    );
    let reason = msgs.iter().find_map(|m| match m {
        ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::NotFound, reason)) => {
            Some(reason.clone())
        }
        _ => None,
    });
    let reason = reason.expect("a rewritten key is not_found split poison");
    assert!(reason.contains("\"/p/a\" is not an object key"), "{reason}");
    assert!(reason.contains("\"p/a\" in its place"), "{reason}");
}

/// A key with a `..` segment poisons the unit rather than reading the
/// object the segment would resolve to.
#[tokio::test]
async fn a_key_with_a_parent_segment_poisons_the_split() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("secret/a", b"other\n")]).await);
    let msgs = collect_fetch(store, vec![entry("data/../secret/a", 6, None)], 0, 4, 64).await;
    assert!(
        !msgs.iter().any(|m| matches!(m, ChunkMsg::Chunk(_))),
        "no bytes of secret/a are read for data/../secret/a"
    );
    let reason = msgs.iter().find_map(|m| match m {
        ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::NotFound, reason)) => {
            Some(reason.clone())
        }
        _ => None,
    });
    let reason = reason.expect("a key with a parent segment is not_found split poison");
    assert!(
        reason.contains("\"data/../secret/a\" is not an object key"),
        "{reason}"
    );
}
