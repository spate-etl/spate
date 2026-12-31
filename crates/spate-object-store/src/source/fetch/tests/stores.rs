use super::*;
use spate_core::clock::tokio::Clock as _;
use std::fmt;

/// The shape of a `GetOptions::range`, recorded so tests can assert which
/// read path ran: the pinned path issues `Bounded` windows, the streaming
/// fallback a single un-ranged (`Full`) or `Offset` resume GET.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RangeKind {
    Full,
    Offset(u64),
    Bounded(u64, u64),
}

fn range_kind(range: &Option<GetRange>) -> RangeKind {
    match range {
        None => RangeKind::Full,
        Some(GetRange::Offset(o)) => RangeKind::Offset(*o),
        Some(GetRange::Bounded(r)) => RangeKind::Bounded(r.start, r.end),
        Some(GetRange::Suffix(_)) => unreachable!("the fetcher never issues a suffix range"),
    }
}

/// A store's error that each failed GET of a [`FlakyStore`] shares.
#[derive(Debug)]
struct Refused(Arc<object_store::Error>);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for Refused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.0)
    }
}

/// Wraps a store, failing the first `fail_gets` `get_opts` calls with a
/// retryable error, failing the first `fail_past_gets` bounded GETs that
/// end past byte `fail_past` the same way, and cutting the first
/// `cut_streams` result streams after `cut_after` bytes (with a retryable
/// error, or `PermissionDenied` when `cut_fatal` is set). `error_text`,
/// when set, replaces the injected errors' text. Records every requested
/// range in `ranges` for read-path assertions.
#[derive(Debug)]
pub(super) struct FlakyStore {
    pub(super) inner: InMemory,
    pub(super) fail_gets: AtomicU32,
    pub(super) fail_past: u64,
    pub(super) fail_past_gets: AtomicU32,
    pub(super) cut_streams: AtomicU32,
    pub(super) cut_after: usize,
    pub(super) cut_fatal: bool,
    pub(super) error_text: Option<String>,
    /// The error a failed GET wraps, in place of `error_text`.
    pub(super) refusal: Option<Arc<object_store::Error>>,
    pub(super) get_calls: AtomicU32,
    pub(super) ranges: std::sync::Mutex<Vec<RangeKind>>,
    /// The tokio instant of each GET, in request order.
    pub(super) get_instants: std::sync::Mutex<Vec<tokio::time::Instant>>,
    /// A cut stream yields one empty chunk ahead of its error.
    pub(super) empty_before_cut: bool,
    /// Payload streams drained to completion (a cut or abandoned body
    /// never counts). This is the observable that separates "window
    /// fully buffered before hand-off" from "connection held open".
    pub(super) bodies_drained: Arc<AtomicU32>,
    /// Each GET's key and `If-Match`, in request order.
    pub(super) requests: std::sync::Mutex<Vec<(String, Option<String>)>>,
    /// The GET, counted from 1, that waits for a permit on `release`
    /// before it reads; 0 holds none.
    pub(super) hold_on: u32,
    pub(super) release: Arc<tokio::sync::Semaphore>,
    /// The GET, counted from 1, answered with an empty body; 0 answers
    /// none.
    pub(super) empty_on: u32,
    /// The bounded GET, counted from 1, whose body carries `overlong`
    /// bytes past the range it reports; 0 extends none.
    pub(super) overlong_on: u32,
    pub(super) overlong: usize,
    /// Whether that body arrives as one frame with the range's bytes.
    pub(super) overlong_joined: bool,
    /// Held GETs started, and held GET futures dropped, finished or not.
    pub(super) held: AtomicU32,
    pub(super) held_dropped: Arc<AtomicU32>,
    /// Window buffers alive now and the most alive at once, counted when
    /// `count_live` is set.
    pub(super) count_live: bool,
    pub(super) live: Arc<AtomicU32>,
    pub(super) max_live: Arc<AtomicU32>,
}

/// Counts its own drop.
struct DropCount(Arc<AtomicU32>);

impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// A window's bytes, counted alive until the last chunk sharing them is
/// dropped.
struct LiveWindow {
    bytes: Bytes,
    live: Arc<AtomicU32>,
}

impl AsRef<[u8]> for LiveWindow {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for LiveWindow {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::Relaxed);
    }
}

impl FlakyStore {
    pub(super) fn new(inner: InMemory) -> FlakyStore {
        FlakyStore {
            inner,
            fail_gets: AtomicU32::new(0),
            fail_past: u64::MAX,
            fail_past_gets: AtomicU32::new(0),
            cut_streams: AtomicU32::new(0),
            cut_after: 0,
            cut_fatal: false,
            error_text: None,
            refusal: None,
            get_calls: AtomicU32::new(0),
            ranges: std::sync::Mutex::new(Vec::new()),
            get_instants: std::sync::Mutex::new(Vec::new()),
            empty_before_cut: false,
            bodies_drained: Arc::new(AtomicU32::new(0)),
            requests: std::sync::Mutex::new(Vec::new()),
            hold_on: 0,
            empty_on: 0,
            overlong_on: 0,
            overlong: 0,
            overlong_joined: false,
            release: Arc::new(tokio::sync::Semaphore::new(0)),
            held: AtomicU32::new(0),
            held_dropped: Arc::new(AtomicU32::new(0)),
            count_live: false,
            live: Arc::new(AtomicU32::new(0)),
            max_live: Arc::new(AtomicU32::new(0)),
        }
    }

    /// Each GET's key and `If-Match`, in request order.
    pub(super) fn requests(&self) -> Vec<(String, Option<String>)> {
        self.requests.lock().unwrap().clone()
    }

    pub(super) fn bodies_drained(&self) -> u32 {
        self.bodies_drained.load(Ordering::Relaxed)
    }

    /// Chain an end-of-stream marker onto the payload: it fires only
    /// when the body is polled all the way to its natural end.
    fn track_drain(&self, result: GetResult) -> GetResult {
        let GetResult {
            payload,
            meta,
            range,
            attributes,
            extensions,
        } = result;
        let stream = match payload {
            GetResultPayload::Stream(s) => s,
            #[allow(unreachable_patterns)]
            _ => unreachable!("InMemory yields streams"),
        };
        let stream = if self.count_live {
            let live = Arc::clone(&self.live);
            let max_live = Arc::clone(&self.max_live);
            stream
                .map(move |item| {
                    item.map(|bytes| {
                        let now = live.fetch_add(1, Ordering::Relaxed) + 1;
                        max_live.fetch_max(now, Ordering::Relaxed);
                        Bytes::from_owner(LiveWindow {
                            bytes,
                            live: Arc::clone(&live),
                        })
                    })
                })
                .boxed()
        } else {
            stream
        };
        let drained = Arc::clone(&self.bodies_drained);
        let marker = futures_util::stream::poll_fn(move |_| {
            drained.fetch_add(1, Ordering::Relaxed);
            std::task::Poll::Ready(None::<object_store::Result<Bytes>>)
        });
        GetResult {
            payload: GetResultPayload::Stream(Box::pin(stream.chain(marker))),
            meta,
            range,
            attributes,
            extensions,
        }
    }

    pub(super) fn recorded_ranges(&self) -> Vec<RangeKind> {
        self.ranges.lock().unwrap().clone()
    }

    /// The wait before each GET after the first.
    pub(super) fn get_gaps(&self) -> Vec<Duration> {
        gaps(&self.get_instants.lock().unwrap())
    }

    /// [`get_gaps`](Self::get_gaps) over the GETs of one range.
    pub(super) fn get_gaps_of(&self, range: RangeKind) -> Vec<Duration> {
        let ranges = self.ranges.lock().unwrap();
        let instants = self.get_instants.lock().unwrap();
        let of: Vec<_> = ranges
            .iter()
            .zip(instants.iter())
            .filter(|(r, _)| **r == range)
            .map(|(_, at)| *at)
            .collect();
        gaps(&of)
    }

    fn generic(what: &str) -> object_store::Error {
        object_store::Error::Generic {
            store: "flaky",
            source: what.to_owned().into(),
        }
    }

    fn cut_error(fatal: bool, text: Option<&str>) -> object_store::Error {
        if fatal {
            object_store::Error::PermissionDenied {
                path: "k".into(),
                source: text.unwrap_or("injected permission loss").to_owned().into(),
            }
        } else {
            Self::generic(text.unwrap_or("injected stream cut"))
        }
    }
}

impl fmt::Display for FlakyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FlakyStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FlakyStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let nth = self.get_calls.fetch_add(1, Ordering::Relaxed) + 1;
        self.ranges.lock().unwrap().push(range_kind(&options.range));
        self.get_instants.lock().unwrap().push(SystemClock.now());
        self.requests
            .lock()
            .unwrap()
            .push((location.to_string(), options.if_match.clone()));
        if nth == self.hold_on {
            self.held.fetch_add(1, Ordering::Relaxed);
            let _dropped = DropCount(Arc::clone(&self.held_dropped));
            self.release.acquire().await.unwrap().forget();
        }
        if self
            .fail_gets
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
        {
            if let Some(refusal) = &self.refusal {
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: Box::new(Refused(Arc::clone(refusal))),
                });
            }
            return Err(Self::generic(
                self.error_text.as_deref().unwrap_or("injected get failure"),
            ));
        }
        if let Some(GetRange::Bounded(r)) = &options.range
            && r.end > self.fail_past
            && self
                .fail_past_gets
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(Self::generic(
                self.error_text
                    .as_deref()
                    .unwrap_or("injected get failure past the range end"),
            ));
        }
        let bounded = matches!(options.range, Some(GetRange::Bounded(_)));
        let result = self.inner.get_opts(location, options).await?;
        if bounded && nth == self.overlong_on {
            let extra = Bytes::from(vec![b'z'; self.overlong]);
            let GetResult {
                payload,
                meta,
                range,
                attributes,
                extensions,
            } = result;
            let GetResultPayload::Stream(body) = payload else {
                unreachable!("InMemory yields streams")
            };
            let body: futures_util::stream::BoxStream<'static, object_store::Result<Bytes>> =
                if self.overlong_joined {
                    let mut joined: Vec<u8> = futures_util::TryStreamExt::try_concat(
                        futures_util::TryStreamExt::map_ok(body, |b| b.to_vec()),
                    )
                    .await?;
                    joined.extend_from_slice(&extra);
                    Box::pin(futures_util::stream::iter([Ok(Bytes::from(joined))]))
                } else {
                    Box::pin(body.chain(futures_util::stream::iter([Ok(extra)])))
                };
            return Ok(GetResult {
                payload: GetResultPayload::Stream(body),
                meta,
                range,
                attributes,
                extensions,
            });
        }
        if nth == self.empty_on {
            return Ok(GetResult {
                payload: GetResultPayload::Stream(Box::pin(futures_util::stream::empty())),
                ..result
            });
        }
        if self
            .cut_streams
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
        {
            let cut_after = self.cut_after;
            let cut_fatal = self.cut_fatal;
            let empty_before_cut = self.empty_before_cut;
            let error_text = self.error_text.clone();
            let GetResult {
                payload,
                meta,
                range,
                attributes,
                extensions,
            } = result;
            let inner_stream = match payload {
                GetResultPayload::Stream(s) => s,
                #[allow(unreachable_patterns)]
                _ => unreachable!("InMemory yields streams"),
            };
            let mut sent = 0usize;
            let cut = inner_stream.flat_map(move |item| {
                let out: Vec<object_store::Result<Bytes>> = match item {
                    Ok(bytes) => {
                        if sent >= cut_after {
                            let cut = Err(Self::cut_error(cut_fatal, error_text.as_deref()));
                            if empty_before_cut {
                                vec![Ok(Bytes::new()), cut]
                            } else {
                                vec![cut]
                            }
                        } else {
                            let take = bytes.len().min(cut_after - sent);
                            sent += take;
                            let mut out = vec![Ok(bytes.slice(0..take))];
                            if sent >= cut_after {
                                out.push(Err(Self::cut_error(cut_fatal, error_text.as_deref())));
                            }
                            out
                        }
                    }
                    Err(e) => vec![Err(e)],
                };
                futures_util::stream::iter(out)
            });
            return Ok(GetResult {
                payload: GetResultPayload::Stream(Box::pin(cut)),
                meta,
                range,
                attributes,
                extensions,
            });
        }
        Ok(self.track_drain(result))
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// One request a [`HeadStore`] saw: `(if_match, version, head)`.
pub(super) type Seen = (Option<String>, Option<String>, bool);

/// An in-memory store that records each request's `If-Match`, version
/// and HEAD flag, fails one GET with a failed precondition, and answers
/// HEADs from a script.
#[derive(Debug)]
pub(super) struct HeadStore {
    pub(super) inner: InMemory,
    /// The GET, counted from 1 and HEADs not counted, that answers 412,
    /// or `range_refusal` when it holds one.
    pub(super) precondition_on: u32,
    pub(super) range_refusal: std::sync::Mutex<Option<object_store::Error>>,
    /// GETs, counted from 1, up to this one fail with a retryable error.
    pub(super) transient_gets: u32,
    pub(super) get_calls: AtomicU32,
    /// The tokio instant of each HEAD, in request order.
    pub(super) head_instants: std::sync::Mutex<Vec<tokio::time::Instant>>,
    /// Answers for the HEADs, in order; the inner store answers once
    /// the script is spent.
    pub(super) heads:
        std::sync::Mutex<std::collections::VecDeque<object_store::Result<ObjectMeta>>>,
    pub(super) seen: std::sync::Mutex<Vec<Seen>>,
}

impl HeadStore {
    pub(super) fn new(inner: InMemory, precondition_on: u32) -> HeadStore {
        HeadStore {
            inner,
            precondition_on,
            range_refusal: std::sync::Mutex::new(None),
            transient_gets: 0,
            get_calls: AtomicU32::new(0),
            head_instants: std::sync::Mutex::new(Vec::new()),
            heads: std::sync::Mutex::new(std::collections::VecDeque::new()),
            seen: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Answers the failing GET with a store's own 416.
    pub(super) async fn refusing_the_range(self) -> HeadStore {
        let url = test_servers::reply_server("416 Range Not Satisfiable", "");
        let refusal = test_servers::store_at(&url)
            .get_opts(&"k".into(), GetOptions::default())
            .await
            .unwrap_err();
        *self.range_refusal.lock().unwrap() = Some(refusal);
        self
    }

    pub(super) fn head_answers(self, answers: Vec<object_store::Result<ObjectMeta>>) -> HeadStore {
        *self.heads.lock().unwrap() = answers.into();
        self
    }

    pub(super) fn requests(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    pub(super) fn head_calls(&self) -> usize {
        self.requests().iter().filter(|(_, _, head)| *head).count()
    }
}

impl fmt::Display for HeadStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HeadStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeadStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.seen.lock().unwrap().push((
            options.if_match.clone(),
            options.version.clone(),
            options.head,
        ));
        if options.head {
            self.head_instants.lock().unwrap().push(SystemClock.now());
            let scripted = self.heads.lock().unwrap().pop_front();
            if let Some(answer) = scripted {
                let meta = answer?;
                return Ok(GetResult {
                    payload: GetResultPayload::Stream(Box::pin(futures_util::stream::empty())),
                    range: 0..meta.size,
                    meta,
                    attributes: Default::default(),
                    extensions: Default::default(),
                });
            }
            return self.inner.get_opts(location, options).await;
        }
        let nth = self.get_calls.fetch_add(1, Ordering::Relaxed) + 1;
        if nth <= self.transient_gets {
            return Err(object_store::Error::Generic {
                store: "head",
                source: "503".into(),
            });
        }
        if nth == self.precondition_on {
            if let Some(refusal) = self.range_refusal.lock().unwrap().take() {
                return Err(refusal);
            }
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: "overwritten".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
