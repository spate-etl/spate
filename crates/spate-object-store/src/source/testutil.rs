//! Test-only framer, store wrapper, source metrics, source scopes,
//! descriptor entry and end check shared across the crate's unit tests.

use crate::source::config::COMPONENT_TYPE;
use crate::source::job_end::{Finish, JobEnd};
use crate::source::location::Location;
use crate::source::metrics::S3SourceMetrics;
use crate::source::split::DescriptorObject;
use crate::source::unit::Scope;
use spate_core::backoff::DEFAULT_JITTER;
use spate_core::clock::tokio::{SharedClock, TestClock};
use spate_core::framing::RecordFramer;
use spate_core::metrics::{Meter, MetricRole, SharedString};
use spate_core::source::StopSignal;
use spate_json::JsonFormat;
use spate_test_support::one_worker_runtime;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// `spate-json`'s NDJSON framer under a 1 MiB record cap, which no unit test
/// reaches.
pub(crate) fn ndjson_framer() -> Box<dyn RecordFramer> {
    JsonFormat::default().framer_factory(1 << 20)()
}

/// The source's metrics over the `Meter` the runtime hands the source,
/// labelled with `pipeline` and `component`. Its families render under the
/// names production emits, `spate_s3_source_*`.
pub(crate) fn source_metrics(
    pipeline: impl Into<SharedString>,
    component: impl Into<SharedString>,
) -> S3SourceMetrics {
    let meter = Meter::runtime_scope(COMPONENT_TYPE, MetricRole::Source, pipeline, component)
        .expect("`s3` scopes a family");
    S3SourceMetrics::new(&meter)
}

/// The scope of a source over `s3://bucket/data/`.
pub(crate) fn scope() -> Scope {
    Scope {
        bucket: Some("bucket".into()),
        prefix: object_store::path::Path::from("data"),
    }
}

/// The scope of a source over the whole of `s3://bucket/`.
pub(crate) fn whole_bucket() -> Scope {
    Scope {
        bucket: Some("bucket".into()),
        prefix: object_store::path::Path::from(""),
    }
}

/// A descriptor's entry for the object at `key`.
pub(crate) fn member(key: &str, size: u64, etag: Option<&str>) -> DescriptorObject {
    DescriptorObject {
        key: key.into(),
        size,
        etag: etag.map(Into::into),
        last_modified_ms: 1,
    }
}

/// An end marker that names one run.
pub(crate) const END_MARKER: &[u8] = b"run=0123456789abcdef0123456789abcdef\n";

/// The end check of a job with a 60 s window, on the frozen clock returned.
/// It reads `marker`, or finds no end marker on `None`, on the runtime
/// returned, through `get` when that is set.
pub(crate) fn marker_end(
    marker: Option<&'static [u8]>,
    get: Option<GetHook>,
) -> (JobEnd, Arc<TestClock>, tokio::runtime::Runtime) {
    use object_store::ObjectStoreExt as _;
    let io = one_worker_runtime();
    let store = HookStore {
        get,
        ..HookStore::default()
    };
    let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
    if let Some(marker) = marker {
        io.block_on(store.inner.put(&location.end(), marker.into()))
            .unwrap();
    }
    let clock = TestClock::frozen();
    let end = JobEnd::new(
        Finish::Marker {
            store: Arc::new(store),
            location,
            window: Duration::from_secs(60),
        },
        Arc::clone(&clock) as SharedClock,
        io.handle().clone(),
        StopSignal::default(),
    );
    (end, clock, io)
}

/// The time between consecutive instants.
pub(crate) fn gaps(instants: &[tokio::time::Instant]) -> Vec<Duration> {
    instants.windows(2).map(|pair| pair[1] - pair[0]).collect()
}

/// Asserts that each of `gaps` lies in the jitter window of its step of
/// `steps_ms`. Tokio rounds a timer up to the next millisecond, which
/// only lengthens a gap, and a step in whole milliseconds bounds the
/// rounded wait. The floor gives a nanosecond to the `f64` draw.
pub(crate) fn assert_steps(gaps: &[Duration], steps_ms: &[u64]) {
    let within = |gap: Duration, step: Duration| {
        step.mul_f64(1.0 - DEFAULT_JITTER) - Duration::from_nanos(1) <= gap && gap <= step
    };
    assert!(
        gaps.len() == steps_ms.len()
            && gaps
                .iter()
                .zip(steps_ms)
                .all(|(&gap, &ms)| within(gap, Duration::from_millis(ms))),
        "gaps {gaps:?} against steps {steps_ms:?} ms"
    );
}

/// What the location holds after a request a [`HookStore`] fails once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lost {
    /// The request never reached the store.
    Request,
    /// The store applied the request, and its reply was lost.
    Reply,
    /// The request never reached the store, and another writer then stored
    /// these bytes at its path.
    ToRival(&'static [u8]),
}

/// One request a [`HookStore`] fails with a retryable error: its method, its
/// object's file name, and what the store then holds.
pub(crate) type Outage = (&'static str, &'static str, Lost);

/// Answers a GET for the path, or `None` to read the inner store.
pub(crate) type GetHook =
    fn(&object_store::path::Path) -> Option<object_store::Result<object_store::GetResult>>;

/// How a [`PutHook`] answers a PUT.
#[derive(Debug)]
pub(crate) enum PutAnswer {
    /// Store nothing and fail.
    Fail(object_store::Error),
    /// Store the object, then fail as a lost reply would.
    StoreThenFail(object_store::Error),
}

/// Answers a PUT for the path, or `None` to write the inner store.
pub(crate) type PutHook = fn(&object_store::path::Path) -> Option<PutAnswer>;

/// Answers a DELETE for the path with an error, or `None` to delete from
/// the inner store.
pub(crate) type DeleteHook = fn(&object_store::path::Path) -> Option<object_store::Error>;

/// One write a [`HookStore`] took, or one event a test's feed records beside
/// them, in the order they happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Event {
    /// A stored PUT, with its body.
    Put(String, Vec<u8>),
    /// A DELETE.
    Delete(String),
    /// A unit published, by id.
    Published(String),
    /// A unit confirmed, by id.
    Confirmed(String),
}

/// A log of [`Event`]s shared between a store and a feed.
pub(crate) type EventLog = std::sync::Arc<std::sync::Mutex<Vec<Event>>>;

/// An in-memory store whose GETs, PUTs and listing order a test can
/// override.
#[derive(Debug, Default)]
pub(crate) struct HookStore {
    pub(crate) inner: object_store::memory::InMemory,
    /// Answers a GET in place of `inner` when it returns `Some`.
    pub(crate) get: Option<GetHook>,
    /// Answers a PUT in place of `inner` when it returns `Some`.
    pub(crate) put: Option<PutHook>,
    /// Answers a DELETE in place of `inner` when it returns `Some`.
    pub(crate) delete: Option<DeleteHook>,
    /// Lists in reverse key order.
    pub(crate) reverse_list: bool,
    /// Answers every conditional create `AlreadyExists` without storing.
    pub(crate) creates_exist: bool,
    /// Stores every conditional create over an existing object, as a store
    /// that ignores `If-None-Match` does.
    pub(crate) creates_overwrite: bool,
    /// Conditional creates so far.
    pub(crate) create_calls: AtomicUsize,
    /// The offset of each offset listing, in order.
    pub(crate) offsets: std::sync::Mutex<Vec<object_store::path::Path>>,
    /// Requests to fail, each once, at the first one that matches.
    pub(crate) outages: std::sync::Arc<std::sync::Mutex<Vec<Outage>>>,
    /// Where stored PUTs and DELETEs are logged.
    pub(crate) events: Option<EventLog>,
}

/// Take the first of `outages` that matches a `method` request for `path`.
fn take_outage(
    outages: &std::sync::Mutex<Vec<Outage>>,
    method: &str,
    path: &object_store::path::Path,
) -> Option<Lost> {
    let mut outages = outages.lock().unwrap();
    let at = outages
        .iter()
        .position(|(of, file, _)| *of == method && path.filename() == Some(file))?;
    Some(outages.remove(at).2)
}

/// The retryable error of a throttled request.
pub(crate) fn throttled() -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: "429 Too Many Requests".into(),
    }
}

impl HookStore {
    fn log(&self, event: Event) {
        if let Some(events) = &self.events {
            events.lock().unwrap().push(event);
        }
    }
}

impl std::fmt::Display for HookStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HookStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for HookStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let body: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
        match self.put.and_then(|put| put(location)) {
            Some(PutAnswer::Fail(e)) => return Err(e),
            Some(PutAnswer::StoreThenFail(e)) => {
                self.inner.put_opts(location, payload, opts).await?;
                self.log(Event::Put(location.to_string(), body));
                return Err(e);
            }
            None => {}
        }
        match take_outage(&self.outages, "PUT", location) {
            Some(Lost::Request) => return Err(throttled()),
            Some(Lost::Reply) => {
                self.inner.put_opts(location, payload, opts).await?;
                self.log(Event::Put(location.to_string(), body));
                return Err(throttled());
            }
            Some(Lost::ToRival(theirs)) => {
                let theirs = object_store::PutPayload::from_static(theirs);
                self.inner
                    .put_opts(location, theirs, object_store::PutOptions::default())
                    .await?;
                return Err(throttled());
            }
            None => {}
        }
        let mut opts = opts;
        if matches!(opts.mode, object_store::PutMode::Create) {
            self.create_calls.fetch_add(1, Ordering::SeqCst);
            if self.creates_exist {
                return Err(object_store::Error::AlreadyExists {
                    path: location.to_string(),
                    source: "scripted".into(),
                });
            }
            if self.creates_overwrite {
                opts.mode = object_store::PutMode::Overwrite;
            }
        }
        let put = self.inner.put_opts(location, payload, opts).await?;
        self.log(Event::Put(location.to_string(), body));
        Ok(put)
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if let Some(answer) = self.get.and_then(|get| get(location)) {
            return answer;
        }
        let method = if options.head { "HEAD" } else { "GET" };
        if take_outage(&self.outages, method, location).is_some() {
            return Err(throttled());
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        use futures_util::StreamExt as _;
        let events = self.events.clone();
        let hook = self.delete;
        let outages = std::sync::Arc::clone(&self.outages);
        let locations = locations
            .map(move |location| match (hook, location) {
                (Some(hook), Ok(path)) => hook(&path).map_or(Ok(path), Err),
                (_, location) => location,
            })
            .map(move |location| {
                let path = location?;
                match take_outage(&outages, "DELETE", &path) {
                    Some(_) => Err(throttled()),
                    None => Ok(path),
                }
            })
            .boxed();
        self.inner
            .delete_stream(locations)
            .inspect(move |deleted| {
                if let (Some(events), Ok(path)) = (&events, deleted) {
                    events.lock().unwrap().push(Event::Delete(path.to_string()));
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        let listing = self.inner.list(prefix);
        if !self.reverse_list {
            return listing;
        }
        futures_util::stream::once(async move {
            let mut all: Vec<_> = listing.collect().await;
            all.reverse();
            futures_util::stream::iter(all)
        })
        .flatten()
        .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.offsets.lock().unwrap().push(offset.clone());
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
