use super::*;
use crate::connector::StoreConnector;
use crate::source::config::ObjectCompression;
use crate::source::split::{SplitDescriptor, SplitRange};
use crate::source::testutil::{Event, EventLog, HookStore, Lost, PutAnswer};
use crate::source::{S3Source, test_servers, testutil};
use crate::testutil::{list_page, stub_store_through};
use spate_core::error::ErrorClass;
use spate_core::feed::memory::MemoryFeed;
use spate_core::feed::{
    Confirmer, Delivery, FeedError, FeedErrorKind, FeedWaker, Receipt, Unit, confirmation,
};
use spate_test::HANG;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::Duration;

mod checkpoint;
mod counts;
mod end_marker;
mod event_time;
mod location;
mod packing;
mod pages;
mod publishing;
mod retries;
mod unaddressable;

fn packing() -> Packing {
    Packing {
        target_bytes: 1 << 20,
        compression: ObjectCompression::None,
        delimiter: Some(b'\n'),
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn lister(store: Arc<dyn ObjectStore>, feed: Arc<dyn Feed>) -> Lister {
    Lister {
        store,
        pages: None,
        prefix: Path::from("data"),
        packing: packing(),
        feed,
        location: None,
        resume: true,
        checkpoint_every: CHECKPOINT_EVERY,
        unaddressable: None,
        fingerprint: String::new(),
        retry_base: Duration::ZERO,
    }
}

/// Each published unit's member keys, in publish order.
fn members(units: &[Unit]) -> Vec<Vec<String>> {
    units
        .iter()
        .map(|u| {
            SplitDescriptor::decode(&u.body)
                .unwrap()
                .objects
                .into_iter()
                .map(|o| o.key)
                .collect()
        })
        .collect()
}

const LOCATION: &str = "s3://ops/jobs/a/";

const CHECKPOINT: &str = "jobs/a/checkpoint";

/// What a [`KeyedFeed`] does with a publish.
#[derive(Clone, Copy)]
enum Reply {
    Confirm,
    Reject(FeedErrorKind),
    Hold,
}

/// A feed that answers each publish by its unit's keys and range, and
/// logs every publish and confirmation to a shared event log. A unit
/// naming several objects takes the reply of the first member answered
/// `Reject`, else of the first answered `Hold`, else `Confirm`.
struct KeyedFeed {
    events: EventLog,
    reply: fn(&str, Option<SplitRange>) -> Reply,
    /// Each published unit's id with each member's key and object size,
    /// one row per member, in publish order.
    published: Mutex<Vec<(String, String, u64)>>,
    /// Each held unit's id and confirmer, in publish order.
    held: Mutex<Vec<(String, Confirmer)>>,
}

impl KeyedFeed {
    fn new(events: &EventLog, reply: fn(&str, Option<SplitRange>) -> Reply) -> Arc<KeyedFeed> {
        Arc::new(KeyedFeed {
            events: Arc::clone(events),
            reply,
            published: Mutex::new(Vec::new()),
            held: Mutex::new(Vec::new()),
        })
    }

    fn confirming(events: &EventLog) -> Arc<KeyedFeed> {
        KeyedFeed::new(events, |_, _| Reply::Confirm)
    }

    /// The published keys, one per object, in publish order.
    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = Vec::new();
        for (_, key, _) in self.published.lock().unwrap().iter() {
            if keys.last() != Some(key) {
                keys.push(key.clone());
            }
        }
        keys
    }

    fn confirm(&self, id: String, confirmer: Confirmer) {
        self.events.lock().unwrap().push(Event::Confirmed(id));
        confirmer.confirm();
    }

    /// Confirm the newest held unit; `false` when none is held.
    fn confirm_newest(&self) -> bool {
        let newest = self.held.lock().unwrap().pop();
        match newest {
            Some((id, confirmer)) => {
                self.confirm(id, confirmer);
                true
            }
            None => false,
        }
    }
}

impl Feed for KeyedFeed {
    fn component_type(&self) -> &str {
        "keyed"
    }
    fn set_waker(&self, _waker: FeedWaker) {}
    fn receive(&self, _max: usize) -> Result<Vec<Delivery>, FeedError> {
        Ok(Vec::new())
    }
    fn renew(&self, _receipt: Receipt) -> Result<(), FeedError> {
        Ok(())
    }
    fn acknowledge(&self, _receipt: Receipt) -> Result<(), FeedError> {
        Ok(())
    }
    fn fail(&self, _receipt: Receipt, _reason: &str) -> Result<(), FeedError> {
        Ok(())
    }
    fn publish(&self, unit: Unit) -> Confirmation {
        let descriptor = SplitDescriptor::decode(&unit.body).unwrap();
        self.events
            .lock()
            .unwrap()
            .push(Event::Published(unit.id.clone()));
        self.published.lock().unwrap().extend(
            descriptor
                .objects
                .iter()
                .map(|o| (unit.id.clone(), o.key.clone(), o.size)),
        );
        let replies: Vec<Reply> = descriptor
            .objects
            .iter()
            .map(|o| (self.reply)(&o.key, descriptor.range))
            .collect();
        let reply = replies
            .iter()
            .find(|r| matches!(r, Reply::Reject(_)))
            .or_else(|| replies.iter().find(|r| matches!(r, Reply::Hold)))
            .cloned()
            .unwrap_or(Reply::Confirm);
        let (confirmer, confirmation) = confirmation();
        match reply {
            Reply::Confirm => self.confirm(unit.id, confirmer),
            Reply::Reject(kind) => confirmer.reject(FeedError::new(kind, "scripted")),
            Reply::Hold => self.held.lock().unwrap().push((unit.id, confirmer)),
        }
        confirmation
    }
}

/// A bounded job: a data store under `data/`, a location store at
/// [`LOCATION`] logging its writes, and the log they share with a feed.
struct Job {
    data: Arc<HookStore>,
    ops: Arc<HookStore>,
    events: EventLog,
}

impl Job {
    fn new() -> Job {
        Job::with_ops(HookStore::default())
    }

    fn with_ops(ops: HookStore) -> Job {
        let events = EventLog::default();
        Job {
            data: Arc::new(HookStore::default()),
            ops: Arc::new(HookStore {
                events: Some(Arc::clone(&events)),
                ..ops
            }),
            events,
        }
    }

    /// The same data and location objects behind stores with no hooks
    /// and a fresh log.
    fn rerun(&self) -> Job {
        let events = EventLog::default();
        Job {
            data: Arc::clone(&self.data),
            ops: Arc::new(HookStore {
                inner: self.ops.inner.fork(),
                events: Some(Arc::clone(&events)),
                ..HookStore::default()
            }),
            events,
        }
    }

    fn lister(&self, feed: Arc<dyn Feed>, every: usize) -> Lister {
        let location = Location::parse(LOCATION, "s3://data/events/").unwrap();
        Lister {
            store: Arc::clone(&self.data) as Arc<dyn ObjectStore>,
            pages: None,
            prefix: Path::from("data"),
            packing: packing(),
            feed,
            location: Some((Arc::clone(&self.ops) as Arc<dyn ObjectStore>, location)),
            resume: true,
            checkpoint_every: every,
            unaddressable: None,
            fingerprint: "fp".to_owned(),
            retry_base: Duration::ZERO,
        }
    }

    /// Write `body` at the raw `key` in the data store.
    async fn put(&self, key: &str, body: &[u8]) {
        self.data
            .inner
            .put(&Path::parse(key).unwrap(), PutPayload::from(body.to_vec()))
            .await
            .unwrap();
    }

    async fn put_rows(&self, keys: &[&str]) {
        for key in keys {
            self.put(key, b"row\n").await;
        }
    }

    /// Store this job's fingerprint, so a lister run matches it.
    async fn matched(&self) {
        self.ops
            .inner
            .put(
                &Path::from("jobs/a/fingerprint"),
                PutPayload::from_static(b"fp"),
            )
            .await
            .unwrap();
    }

    async fn seed_checkpoint(&self, body: &[u8]) {
        self.ops
            .inner
            .put(&Path::from(CHECKPOINT), PutPayload::from(body.to_vec()))
            .await
            .unwrap();
    }

    async fn checkpoint(&self) -> Option<String> {
        match self.ops.inner.get(&Path::from(CHECKPOINT)).await {
            Ok(got) => Some(String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => panic!("{e}"),
        }
    }

    /// Every checkpoint body written, in order.
    fn checkpoint_writes(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                Event::Put(path, body) if path == CHECKPOINT => {
                    Some(String::from_utf8(body.clone()).unwrap())
                }
                _ => None,
            })
            .collect()
    }
}

/// The error S3 gives for one key a `DeleteObjects` request refused.
fn refused_delete(path: &Path) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: format!(
            "DeleteObjects request failed for key {path}: Access Denied (code: AccessDenied)"
        )
        .into(),
    }
}

const END: &str = "jobs/a/end";

impl Job {
    /// The end marker's body, if there is one.
    async fn end(&self) -> Option<String> {
        match self.ops.inner.get(&Path::from(END)).await {
            Ok(got) => Some(String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => panic!("{e}"),
        }
    }
}

/// Whether `body` is an end marker: `run=`, 32 lowercase hex digits and
/// a newline.
fn is_marker(body: &str) -> bool {
    body.strip_prefix("run=")
        .and_then(|rest| rest.strip_suffix('\n'))
        .is_some_and(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

/// A source over the S3 stub at `endpoint`, its location in `ops`.
fn stub_source(rt: &tokio::runtime::Runtime, endpoint: &str) -> crate::source::S3Source {
    let store = format!(
        "object_store:\n  endpoint: \"{endpoint}\"\n  allow_http: \"true\"\n  \
         access_key_id: \"AKIDTEST\"\n  secret_access_key: \"secret\"\n  region: \"us-east-1\"\n"
    );
    S3Source::from_component_config(
        &crate::testutil::source_naming(
            "url: \"s3://b/data/\"\nsplit_target_bytes: 1MiB\n",
            Some(&store),
        ),
        rt.handle(),
        testutil::ndjson_framer,
    )
    .unwrap()
}

fn scripted_section() -> spate_core::config::FeedSection {
    let mut section =
        spate_core::config::FeedSection::new(spate_test::component_config("scripted", "{}"));
    section.location = Some(LOCATION.to_owned());
    section
}

/// A lister over an in-memory store holding each `(key, bytes)`, with no
/// location.
fn packing_lister(objects: &[(&str, &[u8])], feed: Arc<dyn Feed>) -> Lister {
    let store = HookStore::default();
    let rt = runtime();
    rt.block_on(async {
        for (key, body) in objects {
            store
                .inner
                .put(&Path::from(*key), PutPayload::from(body.to_vec()))
                .await
                .unwrap();
        }
    });
    lister(Arc::new(store), feed)
}

/// [`lister_at`] a listing server returning `pages`.
fn served_lister(pages: Vec<String>, feed: Arc<dyn Feed>) -> Lister {
    lister_at(&test_servers::listing_server(pages), feed)
}

/// A lister over the S3 stub at `url`, recording the keys the S3 client
/// cannot address.
fn lister_at(url: &str, feed: Arc<dyn Feed>) -> Lister {
    let keys = UnaddressableKeys::default();
    let store = stub_store_through(url, StoreConnector::new(keys.clone()))
        .build()
        .unwrap();
    let store = Arc::new(store);
    let mut lister = lister(Arc::clone(&store) as Arc<dyn ObjectStore>, feed);
    lister.pages = Some(store);
    lister.unaddressable = Some(keys);
    lister
}
