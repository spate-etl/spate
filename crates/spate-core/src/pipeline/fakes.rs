//! Scripted fakes shared by the runtime and builder test suites: a
//! controllable Source with real `AckIssuer` plumbing and a counting
//! chain. The Checkpointer, DrainBarrier, and WatermarkController in the
//! loop are always the real implementations.

use crate::checkpoint::{AckIssuer, AckRef};
use crate::config::{
    AdminSection, BackpressureSection, CheckpointSection, ComponentConfig, MetricsExporter,
    MetricsSection, PinningMode, PipelineConfig, PipelineSection, SinkSection,
};
use crate::error::{FatalError, SourceError};
use crate::feed::memory::MemoryFeed;
use crate::ops::{BlockReason, PushOutcome, RunnableChain, sealed::Sealed};
use crate::pipeline::runtime::RuntimeOptions;
use crate::record::{PartitionId, RawPayload};
use crate::source::{
    DrainBarrier, LaneId, PayloadBatch, Source, SourceCtx, SourceEvent, SourceLane,
    SourceMetricsCtx,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;

crate::metric! {
    /// Components that attached their metrics.
    pub(crate) ATTACHED_TOTAL: CounterFamily<()> = "attached_total";
    /// A gauge that a test claims.
    pub(crate) DEPTH: GaugeFamily<()> = "depth";
}

/// The client error a scripted failure carries as its source.
#[derive(Debug, thiserror::Error)]
#[error("scripted cause")]
pub(crate) struct ScriptedCause;

/// Once `polled` has been polled, the first finished `finished()` read of
/// `lane` that directly follows a finished read of `after` signals `reached`
/// and blocks until `go` fires.
pub(crate) struct FinishedHook {
    pub(crate) polled: LaneId,
    pub(crate) after: LaneId,
    pub(crate) lane: LaneId,
    pub(crate) reached: mpsc::Sender<()>,
    pub(crate) go: mpsc::Receiver<()>,
}

#[derive(Default)]
pub(crate) struct SourceLog {
    pub(crate) committed: BTreeMap<PartitionId, i64>,
    pub(crate) pauses: Vec<Vec<LaneId>>,
    pub(crate) resumes: Vec<Vec<LaneId>>,
    /// Errors the next `pause` calls return, one per call, after recording it.
    pub(crate) pause_errors: VecDeque<SourceError>,
    /// Errors the next `resume` calls return, one per call, after recording it.
    pub(crate) resume_errors: VecDeque<SourceError>,
    /// The lane of every `release_batch` call, in order.
    pub(crate) releases: Vec<LaneId>,
    pub(crate) flush_commits_calls: usize,
    pub(crate) opened: bool,
    /// The contract `framing_contract` reports; `None` is `PerRecord`.
    pub(crate) framing: Option<crate::framing::FramingContract>,
    /// What each `attach_metrics` call carried. Guards the seam a source
    /// publishes consumer lag through; if the stage handles never arrive, the
    /// lag gauge renders a permanent zero on every pipeline.
    pub(crate) metrics_attached: Vec<MetricsAttached>,
    /// `attach_metrics`, `configure_feed` and `open`, in the order called.
    pub(crate) hooks: Vec<&'static str>,
    /// The `component_type` the source reports; `None` is the trait default.
    pub(crate) component_type: Option<&'static str>,
    /// The thread count `open` received.
    pub(crate) threads: Option<NonZeroUsize>,
    /// Lanes that report `finished` from the empty poll after their last
    /// batch, returning it without waiting, as a lane that has decided its
    /// end of input does.
    pub(crate) finishing: BTreeSet<LaneId>,
    /// Every lane poll, with the timeout the driver passed.
    pub(crate) lane_polls: Vec<(LaneId, Duration)>,
    /// Lanes that panic in every poll, once a hold in `held_polls` ends.
    pub(crate) panicking_polls: BTreeSet<LaneId>,
    /// How a lane loses the acknowledgment its next batch is issued.
    pub(crate) lost_acks: BTreeMap<LaneId, LostAck>,
    /// Lanes that panic when they drop, unless their thread already unwinds.
    pub(crate) panicking_drops: BTreeSet<LaneId>,
    /// How many times the driver asked each lane whether it has finished.
    pub(crate) finished_calls: BTreeMap<LaneId, usize>,
    /// When set, blocks one `finished()` read; see [`FinishedHook`].
    pub(crate) finished_hook: Option<FinishedHook>,
    /// Lanes whose next poll signals the sender and blocks until the receiver
    /// fires or disconnects, as a lane that ignores its timeout does.
    pub(crate) held_polls: BTreeMap<LaneId, (mpsc::Sender<()>, mpsc::Receiver<()>)>,
    /// Makes the sink's drain signal the sender when it starts, and end once
    /// the receiver fires or disconnects.
    pub(crate) held_drain: Option<(mpsc::Sender<()>, oneshot::Receiver<()>)>,
    /// The previous `finished()` read: the lane and its answer.
    pub(crate) last_finished_read: Option<(LaneId, bool)>,
    /// When set, `commit` and `flush_commits` fail retryably, modeling a
    /// checkpoint store outage; nothing is recorded as committed.
    pub(crate) fail_commits: bool,
    /// When set, `flush_commits` fails retryably and `commit` still records.
    pub(crate) fail_flushes: bool,
    /// When set, `commit` fails with a fatal error.
    pub(crate) fatal_commits: bool,
    /// Errors the next lane polls return, one per poll, before any batch.
    pub(crate) lane_poll_errors: VecDeque<SourceError>,
    /// Errors the next commits return, one per commit, before recording any
    /// position.
    pub(crate) commit_errors: VecDeque<SourceError>,
    /// Interleaved ordering log shared with the chain fake.
    pub(crate) log: Vec<String>,
    /// Taken and run by the next `commit` with a position, with the log
    /// held, modeling what happens while a tick commit waits on its store,
    /// such as a stop arriving.
    pub(crate) in_commit: Option<Box<dyn FnOnce() + Send>>,
    /// The positions of each `commit` that saw the stop signal set and failed
    /// retryably, as a source whose store refuses writes during a stop does.
    pub(crate) stopped_commits: Vec<Vec<(PartitionId, i64)>>,
    /// When set, `configure_feed` accepts the section, as a feed-reading
    /// source does; otherwise it refuses it as the trait default does.
    pub(crate) accept_feed: bool,
    /// The origin `configure_feed` was handed.
    pub(crate) feed_origin: Option<crate::feed::FeedOrigin>,
    /// The feed `configure_feed` was handed, kept so a test reads through
    /// what the source reads through.
    pub(crate) feed: Option<Arc<dyn crate::feed::Feed>>,
    /// The answer to `reading_on_stop`, modeling a feed reader that still
    /// holds units it is reading.
    pub(crate) read_on_stop: bool,
    /// How many times the controller asked `reading_on_stop`.
    pub(crate) reading_on_stop_calls: usize,
    /// How many times the controller called `renew_held`.
    pub(crate) renew_held_calls: usize,
    /// The partitions of each `stalled` call, in order.
    pub(crate) stalled: Vec<Vec<PartitionId>>,
    /// How many times the controller called `stop_reading`.
    pub(crate) stop_reading_calls: usize,
    /// The error `stop_reading` returns, modeling a feed that refuses a
    /// hand-back.
    pub(crate) hand_back_error: Option<SourceError>,
    /// When set, a dropped lane logs `lane-dropped`, which a stop's drain
    /// does once the drivers have their `Shutdown`.
    pub(crate) log_lane_drops: bool,
    /// When set, `open` fails fatally.
    pub(crate) fail_open: bool,
    /// Moved forward by this much in `open`, modeling a source that takes
    /// that long to open.
    pub(crate) advance_in_open: Option<(Arc<crate::clock::TestClock>, Duration)>,
    /// The timeout of every `poll_events` call, in order.
    pub(crate) poll_timeouts: Vec<Duration>,
    /// The index into `poll_timeouts` of the last call that returned
    /// `CommitReady`.
    pub(crate) hinted_at: Option<usize>,
    /// The index into `poll_timeouts` of the last `ReleaseHeld` call.
    pub(crate) released_at: Option<usize>,
    /// `poll_timeouts.len()` at each successful `commit`.
    pub(crate) commit_polls: Vec<usize>,
}

pub(crate) enum Script {
    Assign(Vec<LaneSpec>),
    /// Additive gain. Lanes join the *current* epoch, as a feed reader
    /// emits for each unit part it takes up.
    Add(Vec<LaneSpec>),
    Revoke(Vec<LaneId>),
    /// Finished lanes, whose input is delivered, acknowledged and committed,
    /// as a feed reader retires a unit part. Push only after the lanes'
    /// commit is observed.
    Retire(Vec<LaneId>),
    /// Hint that the named partitions should be committed ahead of the tick.
    CommitReady(Vec<PartitionId>),
    /// Report the source permanently exhausted, modeling a bounded source
    /// (backfill) requesting the graceful completion drain.
    Drained,
    /// Panic inside `poll_events`, modeling a source bug that kills the
    /// controller thread outside its drain choreography.
    PanicPoll,
    /// Drop the stashed acks inside `poll_events`, so they resolve while the
    /// controller waits on the source, then report `Idle`.
    ReleaseHeld(Arc<Mutex<Vec<crate::checkpoint::AckRef>>>),
    /// Return this error from `poll_events`.
    PollError(SourceError),
}

pub(crate) struct LaneSpec {
    pub(crate) id: LaneId,
    pub(crate) partition: PartitionId,
    pub(crate) batches: Vec<Vec<(i64, Vec<u8>)>>,
}

pub(crate) type SharedLog = Arc<Mutex<SourceLog>>;
pub(crate) type SharedScript = Arc<Mutex<VecDeque<Script>>>;

/// What one [`Source::attach_metrics`] call handed `FakeSource`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MetricsAttached {
    pub(crate) meter: bool,
    pub(crate) stage_metrics: bool,
    pub(crate) per_partition_detail: bool,
}

/// The lag `FakeSource` publishes for partition 0 in `attach_metrics`. Distinctive so a
/// test can prove it came from this source and not a registration default.
pub(crate) const FAKE_SOURCE_LAG: u64 = 4242;

pub(crate) struct FakeSource {
    shared: SharedLog,
    script: SharedScript,
    issuer: Option<AckIssuer>,
    stop: crate::source::StopSignal,
}

impl FakeSource {
    pub(crate) fn new() -> (Self, SharedLog, SharedScript) {
        let shared = Arc::new(Mutex::new(SourceLog::default()));
        let script = Arc::new(Mutex::new(VecDeque::new()));
        (
            FakeSource {
                shared: Arc::clone(&shared),
                script: Arc::clone(&script),
                issuer: None,
                stop: crate::source::StopSignal::default(),
            },
            shared,
            script,
        )
    }
}

impl Source for FakeSource {
    type Lane = FakeLane;

    fn component_type(&self) -> &str {
        self.shared
            .lock()
            .unwrap()
            .component_type
            .unwrap_or("source")
    }

    fn attach_metrics(&mut self, cx: SourceMetricsCtx) {
        {
            let mut log = self.shared.lock().unwrap();
            log.hooks.push("attach_metrics");
            log.metrics_attached.push(MetricsAttached {
                meter: cx.meter.is_some(),
                stage_metrics: cx.stage_metrics.is_some(),
                per_partition_detail: cx.per_partition_detail,
            });
        }
        if let Some(meter) = &cx.meter {
            meter.counter(&ATTACHED_TOTAL, ()).increment(1);
        }
        // Publish a lag figure like a real source would, so a test can tell
        // whether the handle set it was given owns the series. Only the owner
        // registers a per-partition gauge; a shadow's write is dropped and the
        // series never appears.
        if let Some(m) = &cx.stage_metrics {
            m.set_partition_lag(PartitionId(0), FAKE_SOURCE_LAG);
        }
    }

    // `PerRecord` unless a test sets another, so tests can tell the source's
    // own contract from the trait default.
    fn framing_contract(&self) -> crate::framing::FramingContract {
        self.shared
            .lock()
            .unwrap()
            .framing
            .unwrap_or(crate::framing::FramingContract::PerRecord)
    }

    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
        {
            let mut log = self.shared.lock().unwrap();
            log.hooks.push("open");
            if log.fail_open {
                return Err(SourceError::fatal("scripted open failure").with_source(ScriptedCause));
            }
            log.opened = true;
            log.threads = ctx.threads;
            if let Some((clock, by)) = &log.advance_in_open {
                clock.advance(*by);
            }
        }
        self.issuer = Some(ctx.issuer);
        self.stop = ctx.stop;
        Ok(())
    }

    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<FakeLane>, SourceError> {
        let next = {
            // A test takes an empty script as its signal that the poll is recorded.
            let mut script = self.script.lock().unwrap();
            let next = script.pop_front();
            let mut log = self.shared.lock().unwrap();
            if matches!(next, Some(Script::CommitReady(_))) {
                log.hinted_at = Some(log.poll_timeouts.len());
            }
            if matches!(next, Some(Script::ReleaseHeld(_))) {
                log.released_at = Some(log.poll_timeouts.len());
            }
            log.poll_timeouts.push(timeout);
            next
        };
        match next {
            Some(Script::Assign(specs)) => {
                let issuer = self.issuer.as_ref().expect("open before assign");
                let lanes = specs
                    .into_iter()
                    .map(|s| FakeLane {
                        stored_ack: None,
                        id: s.id,
                        partition: s.partition,
                        batches: s.batches.into(),
                        current: Vec::new(),
                        issuer: issuer.clone(),
                        log: Arc::clone(&self.shared),
                        finished: false,
                    })
                    .collect();
                Ok(SourceEvent::LanesAssigned(lanes))
            }
            Some(Script::Add(specs)) => {
                let issuer = self.issuer.as_ref().expect("open before add");
                let lanes = specs
                    .into_iter()
                    .map(|s| FakeLane {
                        stored_ack: None,
                        id: s.id,
                        partition: s.partition,
                        batches: s.batches.into(),
                        current: Vec::new(),
                        issuer: issuer.clone(),
                        log: Arc::clone(&self.shared),
                        finished: false,
                    })
                    .collect();
                Ok(SourceEvent::LanesAdded(lanes))
            }
            Some(Script::Revoke(ids)) => {
                let mut log = self.shared.lock().unwrap();
                log.log.push("revoke-delivered".into());
                Ok(SourceEvent::LanesRevoked {
                    barrier: DrainBarrier::new(ids.len()),
                    lanes: ids,
                })
            }
            Some(Script::Retire(lanes)) => {
                let mut log = self.shared.lock().unwrap();
                log.log.push("retire-delivered".into());
                Ok(SourceEvent::LanesRetired { lanes })
            }
            Some(Script::CommitReady(partitions)) => Ok(SourceEvent::CommitReady { partitions }),
            Some(Script::Drained) => {
                self.shared
                    .lock()
                    .unwrap()
                    .log
                    .push("drained-delivered".into());
                Ok(SourceEvent::Drained)
            }
            Some(Script::PanicPoll) => panic!("scripted poll_events panic"),
            Some(Script::ReleaseHeld(held)) => {
                held.lock().unwrap().clear();
                Ok(SourceEvent::Idle)
            }
            Some(Script::PollError(e)) => Err(e),
            None => {
                std::thread::sleep(timeout.min(Duration::from_millis(5)));
                Ok(SourceEvent::Idle)
            }
        }
    }

    fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
        let mut log = self.shared.lock().unwrap();
        if let Some(run) = log.in_commit.take() {
            run();
        }
        if self.stop.is_set() {
            log.stopped_commits.push(watermarks.to_vec());
            return Err(SourceError::retryable("the stop began during this commit"));
        }
        if log.fatal_commits {
            return Err(
                SourceError::fatal("scripted fatal commit failure").with_source(ScriptedCause)
            );
        }
        if let Some(e) = log.commit_errors.pop_front() {
            return Err(e);
        }
        if log.fail_commits {
            log.log.push("commit-failed".into());
            return Err(SourceError::retryable("scripted commit failure"));
        }
        for &(p, o) in watermarks {
            let slot = log.committed.entry(p).or_insert(o);
            *slot = (*slot).max(o);
        }
        log.log.push("commit".into());
        let polls = log.poll_timeouts.len();
        log.commit_polls.push(polls);
        Ok(())
    }

    fn flush_commits(&mut self) -> Result<(), SourceError> {
        let mut log = self.shared.lock().unwrap();
        log.flush_commits_calls += 1;
        log.log.push("flush_commits".into());
        if log.fail_commits || log.fail_flushes {
            return Err(SourceError::retryable("scripted flush failure"));
        }
        Ok(())
    }

    fn pause(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let mut log = self.shared.lock().unwrap();
        log.pauses.push(lanes.to_vec());
        log.pause_errors.pop_front().map_or(Ok(()), Err)
    }

    fn resume(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let mut log = self.shared.lock().unwrap();
        log.resumes.push(lanes.to_vec());
        log.resume_errors.pop_front().map_or(Ok(()), Err)
    }

    fn renew_held(&mut self) {
        self.shared.lock().unwrap().renew_held_calls += 1;
    }

    fn stalled(&mut self, partitions: &[PartitionId]) {
        self.shared
            .lock()
            .unwrap()
            .stalled
            .push(partitions.to_vec());
    }

    fn reading_on_stop(&mut self) -> bool {
        let mut log = self.shared.lock().unwrap();
        log.reading_on_stop_calls += 1;
        log.read_on_stop
    }

    fn stop_reading(&mut self) -> Result<(), SourceError> {
        let mut log = self.shared.lock().unwrap();
        log.stop_reading_calls += 1;
        log.log.push("stop_reading".into());
        log.hand_back_error.clone().map_or(Ok(()), Err)
    }

    fn configure_feed(
        &mut self,
        section: &crate::config::FeedSection,
        feed: Arc<dyn crate::feed::Feed>,
        origin: crate::feed::FeedOrigin,
    ) -> Result<(), crate::config::ConfigError> {
        let _ = section;
        self.shared.lock().unwrap().hooks.push("configure_feed");
        self.shared.lock().unwrap().feed_origin = Some(origin);
        self.shared.lock().unwrap().feed = Some(feed);
        if self.shared.lock().unwrap().accept_feed {
            return Ok(());
        }
        Err(crate::config::ConfigError::Component {
            context: "feed".into(),
            message: format!(
                "the source (`{}`) reads no feed; remove the `feed:` section",
                self.component_type()
            ),
        })
    }
}

/// How a [`FakeLane`] loses the acknowledgment it issued for a batch.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LostAck {
    /// It panics with the handle on its stack.
    Panic,
    /// It panics after it stored the handle in itself.
    PanicOnceStored,
    /// It drops the handle and returns a retryable error.
    Error,
    /// It drops the handle and returns no batch.
    NoBatch,
}

pub(crate) struct FakeLane {
    /// Set by [`LostAck::PanicOnceStored`].
    stored_ack: Option<AckRef>,
    id: LaneId,
    partition: PartitionId,
    batches: VecDeque<Vec<(i64, Vec<u8>)>>,
    current: Vec<(i64, Vec<u8>)>,
    issuer: AckIssuer,
    log: SharedLog,
    finished: bool,
}

impl Drop for FakeLane {
    fn drop(&mut self) {
        // A lane can drop while a panicking driver holds the lock poisoned.
        if let Ok(mut log) = self.log.lock()
            && log.log_lane_drops
        {
            log.log.push("lane-dropped".into());
        }
        let panics = self
            .log
            .lock()
            .is_ok_and(|log| log.panicking_drops.contains(&self.id));
        assert!(
            !panics || std::thread::panicking(),
            "scripted panic in a lane's drop"
        );
    }
}

impl SourceLane for FakeLane {
    type Batch<'a> = FakeBatch<'a>;

    fn id(&self) -> LaneId {
        self.id
    }

    fn partition(&self) -> PartitionId {
        self.partition
    }

    fn poll(
        &mut self,
        _max_records: usize,
        timeout: Duration,
    ) -> Result<Option<FakeBatch<'_>>, SourceError> {
        let (finishing, held) = {
            let mut log = self.log.lock().unwrap();
            log.lane_polls.push((self.id, timeout));
            if let Some(e) = log.lane_poll_errors.pop_front() {
                return Err(e);
            }
            (
                log.finishing.contains(&self.id),
                log.held_polls.remove(&self.id),
            )
        };
        if let Some((reached, go)) = held {
            let _ = reached.send(());
            let _ = go.recv();
        }
        let panics = self.log.lock().unwrap().panicking_polls.contains(&self.id);
        assert!(!panics, "scripted panic in a lane's poll");
        match self.batches.pop_front() {
            Some(batch) => {
                self.current = batch;
                let last = self.current.last().expect("non-empty batch").0;
                let ack = self.issuer.issue(self.partition, last);
                let lost = self.log.lock().unwrap().lost_acks.remove(&self.id);
                match lost {
                    None => {}
                    Some(LostAck::Panic) => panic!("scripted panic in a lane's poll"),
                    Some(LostAck::PanicOnceStored) => {
                        self.stored_ack = Some(ack);
                        panic!("scripted panic in a lane's poll");
                    }
                    Some(LostAck::Error) => {
                        return Err(SourceError::retryable("scripted poll error"));
                    }
                    Some(LostAck::NoBatch) => return Ok(None),
                }
                let payloads: &[(i64, Vec<u8>)] = match self.current.as_slice() {
                    [(_, bytes)] if bytes == NO_PAYLOAD => &[],
                    all => all,
                };
                Ok(Some(FakeBatch {
                    payloads,
                    idx: 0,
                    partition: self.partition,
                    ack,
                }))
            }
            None if finishing => {
                self.finished = true;
                Ok(None)
            }
            None => {
                std::thread::sleep(timeout.min(Duration::from_millis(2)));
                Ok(None)
            }
        }
    }

    fn finished(&self) -> bool {
        let hook = {
            let mut log = self.log.lock().unwrap();
            *log.finished_calls.entry(self.id).or_default() += 1;
            let previous = log.last_finished_read.replace((self.id, self.finished));
            if self.finished
                && log.finished_hook.as_ref().is_some_and(|h| {
                    h.lane == self.id
                        && previous == Some((h.after, true))
                        && log.lane_polls.iter().any(|(l, _)| *l == h.polled)
                })
            {
                log.finished_hook.take()
            } else {
                None
            }
        };
        if let Some(hook) = hook {
            hook.reached.send(()).unwrap();
            hook.go.recv().unwrap();
        }
        self.finished
    }

    fn release_batch(&mut self) {
        self.log.lock().unwrap().releases.push(self.id);
    }
}

pub(crate) struct FakeBatch<'a> {
    payloads: &'a [(i64, Vec<u8>)],
    idx: usize,
    partition: PartitionId,
    ack: crate::checkpoint::AckRef,
}

impl<'a> PayloadBatch<'a> for FakeBatch<'a> {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        let (offset, bytes) = self.payloads.get(self.idx)?;
        self.idx += 1;
        Some(RawPayload::new(bytes, self.partition, *offset, *offset))
    }

    fn ack(&self) -> &crate::checkpoint::AckRef {
        &self.ack
    }
}

/// A feed that hands back, over an in-process feed, under the backend key a
/// test names. It records each `close` and its bound, and settles the close
/// at once unless told to hold it.
pub(crate) struct HandingBackFeed {
    inner: MemoryFeed,
    backend: &'static str,
    hold_close: bool,
    log: Option<SharedLog>,
    pub(crate) closes: Mutex<Vec<Duration>>,
    // A held close's confirmer, kept so the close stays pending until a test
    // rejects or settles it.
    held: Mutex<Vec<crate::feed::Confirmer>>,
}

impl HandingBackFeed {
    pub(crate) fn new(backend: &'static str) -> HandingBackFeed {
        HandingBackFeed {
            inner: MemoryFeed::new(),
            backend,
            hold_close: false,
            log: None,
            closes: Mutex::new(Vec::new()),
            held: Mutex::new(Vec::new()),
        }
    }

    /// Hold each close until a test rejects or settles it.
    pub(crate) fn holding_its_close(mut self) -> HandingBackFeed {
        self.hold_close = true;
        self
    }

    /// Reject every close held so far with `error`.
    pub(crate) fn reject_held_closes(&self, error: &crate::feed::FeedError) {
        for confirmer in self.held.lock().unwrap().drain(..) {
            confirmer.reject(error.clone());
        }
    }

    /// Settle every close held so far.
    pub(crate) fn settle_held_closes(&self) {
        for confirmer in self.held.lock().unwrap().drain(..) {
            confirmer.confirm();
        }
    }

    /// Log `close` into `log` beside the source's entries.
    pub(crate) fn logging_into(mut self, log: SharedLog) -> HandingBackFeed {
        self.log = Some(log);
        self
    }
}

impl crate::feed::Feed for HandingBackFeed {
    fn component_type(&self) -> &str {
        self.backend
    }

    fn set_waker(&self, waker: crate::feed::FeedWaker) {
        self.inner.set_waker(waker);
    }

    fn receive(&self, max: usize) -> Result<Vec<crate::feed::Delivery>, crate::feed::FeedError> {
        self.inner.receive(max)
    }

    fn renew(&self, receipt: crate::feed::Receipt) -> Result<(), crate::feed::FeedError> {
        self.inner.renew(receipt)
    }

    fn acknowledge(&self, receipt: crate::feed::Receipt) -> Result<(), crate::feed::FeedError> {
        self.inner.acknowledge(receipt)
    }

    fn fail(
        &self,
        receipt: crate::feed::Receipt,
        reason: &str,
    ) -> Result<(), crate::feed::FeedError> {
        self.inner.fail(receipt, reason)
    }

    fn publish(&self, unit: crate::feed::Unit) -> crate::feed::Confirmation {
        self.inner.publish(unit)
    }

    fn hands_back(&self) -> bool {
        true
    }

    fn close(&self, within: Duration) -> Option<crate::feed::Confirmation> {
        let (confirmer, confirmation) = crate::feed::confirmation();
        // A test takes a non-empty `closes` as its signal to use `held`, so `held`
        // fills first.
        if self.hold_close {
            self.held.lock().unwrap().push(confirmer);
        } else {
            confirmer.confirm();
        }
        self.closes.lock().unwrap().push(within);
        if let Some(log) = &self.log {
            log.lock().unwrap().log.push("close".into());
        }
        Some(confirmation)
    }
}

#[derive(Default)]
pub(crate) struct ChainShared {
    pub(crate) consumed: AtomicUsize,
    pub(crate) flushes: AtomicUsize,
}

/// How a [`ChainMode::NotReady`] hold ends.
#[derive(Clone, Copy)]
pub(crate) enum HoldEnd {
    /// The batch is taken.
    Take,
    /// The push fails fatally.
    Fatal,
    /// The push panics.
    Panic,
    /// The next flush panics. The pushes stay not ready.
    PanicOnFlush,
}

pub(crate) enum ChainMode {
    Ok,
    BlockOnce(AtomicBool),
    BlockForever,
    /// Block every batch until the flag is set, then take it.
    BlockUntil(Arc<AtomicBool>),
    /// Answer not ready to every push and count the answers, until `end` is
    /// set.
    NotReady {
        answers: Arc<AtomicUsize>,
        end: Arc<Mutex<Option<HoldEnd>>>,
    },
    FatalAtBatch(usize),
    PanicAtBatch(usize),
    /// Fail the ack of the n-th batch (1-based) after consuming it, stalling
    /// that partition's watermark permanently, as a fatal sink write does.
    FailAckAtBatch(usize),
    /// Clone-and-stash every batch's ack so watermarks never advance and the
    /// checkpointer's pending count climbs. Setting `release` stops stashing;
    /// the test then drops the stash to resolve the batches Delivered.
    HoldAcks {
        held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>>,
        release: Arc<AtomicBool>,
    },
    /// Park every batch's ack until the next `flush`, as a real terminal's
    /// chunk buffer does. Watermarks advance only after a flush resolves the
    /// stash. Pins choreography that must flush the chain before committing
    /// (revocation, shutdown).
    HoldAcksUntilFlush {
        held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>>,
    },
    /// Take every batch, and report every flush blocked, as a terminal whose
    /// sink queue stays full does. A drain's flush then runs to its deadline.
    FlushBlocked,
    /// Block every other push, starting with the first, so each batch is
    /// rejected once and then taken.
    BlockEveryOtherPush(AtomicBool),
    /// Take every batch, and block every other flush, starting with the first.
    BlockEveryOtherFlush(AtomicBool),
    /// Take every batch, and run the hook in every flush, which then succeeds.
    OnFlush(Arc<dyn Fn() + Send + Sync>),
    /// Panic in every flush.
    PanicOnFlush,
}

pub(crate) struct FakeChain {
    pub(crate) shared: Arc<ChainShared>,
    pub(crate) log: Arc<Mutex<SourceLog>>,
    pub(crate) mode: ChainMode,
    pub(crate) batches_seen: usize,
}

impl Sealed for FakeChain {}

impl RunnableChain for FakeChain {
    fn push_batch<'buf>(&mut self, batch: &mut dyn PayloadBatch<'buf>, from: usize) -> PushOutcome {
        if from == 0 {
            batch.ack().accept();
            self.batches_seen += 1;
        }
        match &self.mode {
            ChainMode::BlockOnce(done) if !done.swap(true, Ordering::Relaxed) => {
                return PushOutcome::Blocked {
                    resume_at: from,
                    reason: BlockReason::Capacity,
                };
            }
            ChainMode::BlockForever => {
                return PushOutcome::Blocked {
                    resume_at: from,
                    reason: BlockReason::Capacity,
                };
            }
            ChainMode::BlockUntil(open) if !open.load(Ordering::Relaxed) => {
                return PushOutcome::Blocked {
                    resume_at: from,
                    reason: BlockReason::Capacity,
                };
            }
            ChainMode::BlockEveryOtherPush(blocked)
                if !blocked.fetch_xor(true, Ordering::Relaxed) =>
            {
                return PushOutcome::Blocked {
                    resume_at: from,
                    reason: BlockReason::Capacity,
                };
            }
            ChainMode::NotReady { answers, end } => {
                let end = *end.lock().unwrap();
                match end {
                    None | Some(HoldEnd::PanicOnFlush) => {
                        answers.fetch_add(1, Ordering::Relaxed);
                        return PushOutcome::Blocked {
                            resume_at: from,
                            reason: BlockReason::NotReady,
                        };
                    }
                    Some(HoldEnd::Take) => {}
                    Some(HoldEnd::Fatal) => {
                        return PushOutcome::Fatal(FatalError {
                            component: "fake-chain".into(),
                            reason: "scripted fatal".into(),
                        });
                    }
                    Some(HoldEnd::Panic) => panic!("scripted panic in operator chain"),
                }
            }
            ChainMode::FatalAtBatch(n) if self.batches_seen == *n => {
                return PushOutcome::Fatal(FatalError {
                    component: "fake-chain".into(),
                    reason: "scripted fatal".into(),
                });
            }
            ChainMode::PanicAtBatch(n) if self.batches_seen == *n => {
                panic!("scripted panic in operator chain");
            }
            _ => {}
        }
        // A test waits on `consumed` and then clears `held`, so the ack is
        // held before `consumed` moves.
        match &self.mode {
            ChainMode::HoldAcks { held, release } if !release.load(Ordering::Relaxed) => {
                held.lock().unwrap().push(batch.ack().clone());
            }
            ChainMode::HoldAcksUntilFlush { held } => {
                held.lock().unwrap().push(batch.ack().clone());
            }
            _ => {}
        }
        while let Some(_p) = batch.next_payload() {
            self.shared.consumed.fetch_add(1, Ordering::Relaxed);
        }
        if matches!(self.mode, ChainMode::FailAckAtBatch(n) if self.batches_seen == n) {
            batch.ack().fail();
        }
        PushOutcome::Done
    }

    fn flush(&mut self) -> PushOutcome {
        self.shared.flushes.fetch_add(1, Ordering::Relaxed);
        self.log.lock().unwrap().log.push("flush".into());
        let hold_panics = matches!(&self.mode, ChainMode::NotReady { end, .. }
            if matches!(*end.lock().unwrap(), Some(HoldEnd::PanicOnFlush)));
        assert!(
            !matches!(self.mode, ChainMode::PanicOnFlush) && !hold_panics,
            "the chain panicked in a flush"
        );
        let every_other = matches!(&self.mode, ChainMode::BlockEveryOtherFlush(blocked) if !blocked.fetch_xor(true, Ordering::Relaxed));
        if every_other || matches!(self.mode, ChainMode::FlushBlocked) {
            return PushOutcome::Blocked {
                resume_at: 0,
                reason: BlockReason::Capacity,
            };
        }
        if let ChainMode::OnFlush(hook) = &self.mode {
            hook();
        }
        if let ChainMode::HoldAcksUntilFlush { held } = &self.mode {
            // Dropping the stashed clones resolves the batches Delivered, the
            // fake equivalent of sealing a partial chunk and having the sink
            // write it.
            held.lock().unwrap().clear();
        }
        PushOutcome::Done
    }
}

pub(crate) fn test_config(threads: usize) -> PipelineConfig {
    PipelineConfig {
        pipeline: PipelineSection {
            name: spate_test::unique_name("test"),
            threads: Some(threads),
            io_threads: 1,
            pinning: PinningMode::None,
        },
        checkpoint: CheckpointSection {
            interval: Duration::from_millis(20),
            max_pending_batches: 1024,
            drain_timeout: Duration::from_secs(3),
            stalled_fail_after: Duration::from_secs(120),
        },
        backpressure: BackpressureSection {
            min_pause: Duration::from_millis(10),
            ..Default::default()
        },
        metrics: MetricsSection {
            exporter: MetricsExporter::None,
            ..Default::default()
        },
        admin: AdminSection {
            listen: Some("127.0.0.1:0".parse().expect("addr")),
        },
        source: ComponentConfig::new("fake", serde_yaml::Value::Null),
        deserializer: None,
        sink: Some(SinkSection::new(ComponentConfig::new(
            "fake",
            serde_yaml::Value::Null,
        ))),
        sinks: None,
        feed: None,
        lookups: None,
        stores: None,
        custom: None,
        unplaced_encoders: Vec::new(),
    }
}

/// One refusal case: what it breaks and how it breaks a valid config.
pub(crate) type Refused = (&'static str, fn(&mut PipelineConfig));

/// Values `PipelineConfig::validate` refuses that a config built in code can
/// carry. Each case breaks one rule of [`refusable_config`].
pub(crate) fn refused_at_load() -> Vec<Refused> {
    fn fake_sink() -> SinkSection {
        SinkSection::new(ComponentConfig::new("fake", serde_yaml::Value::Null))
    }
    fn durable_feed(settling_window: Duration) -> crate::config::FeedSection {
        let mut section: crate::config::FeedSection =
            serde_yaml::from_str("sqs: {}\nlocation: s3://ops/jobs/backfill-1/").expect("section");
        section.settling_window = Some(settling_window);
        section
    }
    const ONE_DAY: Duration = Duration::from_secs(24 * 60 * 60);
    fn only_sinks(cfg: &mut PipelineConfig, name: &str) {
        cfg.sink = None;
        cfg.sinks = Some(BTreeMap::from([(name.to_owned(), fake_sink())]));
    }
    vec![
        // Inverted first: without the check, `run` panics on it at once.
        ("inverted ratios", |cfg| {
            cfg.backpressure.low_ratio = 0.9;
            cfg.backpressure.high_ratio = 0.8;
        }),
        ("high ratio above one", |cfg| {
            cfg.backpressure.high_ratio = 1.5;
        }),
        ("zero budget", |cfg| {
            cfg.backpressure.max_inflight_bytes = bytesize::ByteSize::b(0);
        }),
        ("equal ratios", |cfg| {
            cfg.backpressure.low_ratio = 0.5;
            cfg.backpressure.high_ratio = 0.5;
        }),
        ("empty name", |cfg| cfg.pipeline.name = String::new()),
        ("blank name", |cfg| cfg.pipeline.name = "  ".into()),
        ("zero threads", |cfg| cfg.pipeline.threads = Some(0)),
        ("zero io threads", |cfg| cfg.pipeline.io_threads = 0),
        ("zero max pending batches", |cfg| {
            cfg.checkpoint.max_pending_batches = 0;
        }),
        ("zero drain timeout", |cfg| {
            cfg.checkpoint.drain_timeout = Duration::ZERO;
        }),
        ("zero stall limit", |cfg| {
            cfg.checkpoint.stalled_fail_after = Duration::ZERO;
        }),
        ("both sink forms", |cfg| {
            cfg.sinks = Some(BTreeMap::from([("eu".to_owned(), fake_sink())]));
        }),
        ("no sink", |cfg| cfg.sink = None),
        ("empty sinks map", |cfg| {
            cfg.sink = None;
            cfg.sinks = Some(BTreeMap::new());
        }),
        ("empty sink name", |cfg| only_sinks(cfg, "")),
        ("reserved sink name", |cfg| only_sinks(cfg, "sink")),
        ("an undeclared store", |cfg| {
            cfg.source =
                ComponentConfig::new("fake", serde_yaml::Value::Null).with_store_name("missing");
        }),
        ("chunk in the source body", |cfg| {
            cfg.source = ComponentConfig::new(
                "fake",
                serde_yaml::from_str("chunk: { target_bytes: 1KiB }").expect("body"),
            );
        }),
        ("commit interval over a day", |cfg| {
            cfg.checkpoint.interval = ONE_DAY + Duration::from_nanos(1);
        }),
        ("commit interval at the largest duration", |cfg| {
            cfg.checkpoint.interval = Duration::MAX;
        }),
        ("drain timeout over a day", |cfg| {
            cfg.checkpoint.drain_timeout = ONE_DAY + Duration::from_nanos(1);
        }),
        ("drain timeout at the largest duration", |cfg| {
            cfg.checkpoint.drain_timeout = Duration::MAX;
        }),
        ("empty lookup name", |cfg| {
            let table = ComponentConfig::new("fake", serde_yaml::Value::Null);
            cfg.lookups = Some(std::collections::BTreeMap::from([(String::new(), table)]));
        }),
        ("chunk in a lookup body", |cfg| {
            let body = serde_yaml::from_str("chunk: { target_bytes: 1KiB }").expect("body");
            let table = ComponentConfig::new("fake", body);
            cfg.lookups = Some(std::collections::BTreeMap::from([(
                "geo".to_owned(),
                table,
            )]));
        }),
        ("zero settling window", |cfg| {
            cfg.feed = Some(durable_feed(Duration::ZERO));
        }),
        ("settling window at the largest duration", |cfg| {
            cfg.feed = Some(durable_feed(Duration::MAX));
        }),
        ("malformed block on a declared sink", |cfg| {
            let mut keys: serde_yaml::Mapping =
                serde_yaml::from_str("chunk: { target_bytes: 0 }").expect("block");
            keys.insert("fake".into(), serde_yaml::Value::Null);
            cfg.sink = Some(
                serde_yaml::from_value(serde_yaml::Value::Mapping(keys)).expect("a sink section"),
            );
        }),
    ]
}

/// [`test_config`] at the load-time floor on `checkpoint.interval`, so
/// [`PipelineConfig::validate`] passes it.
pub(crate) fn refusable_config() -> PipelineConfig {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_millis(100);
    cfg
}

/// A sink of `shards` one-replica shards that discards what it is given.
pub(crate) fn null_sink(shards: usize) -> crate::sink::SinkParts<crate::sink::NullWriter> {
    crate::sink::SinkParts::new(
        "null",
        crate::sink::NullWriter,
        (0..shards).map(|_| vec![()]).collect(),
        crate::sink::SinkPoolConfig::default(),
    )
}

pub(crate) fn test_options() -> RuntimeOptions {
    RuntimeOptions {
        handle_signals: false,
        max_records: 512,
        poll_timeout: Duration::from_millis(2),
        idle_flush: Duration::from_millis(20),
        blocked_retry: Duration::from_millis(1),
        event_poll_timeout: Duration::from_millis(5),
        version: "test".into(),
        // An hour, so no read on the real clock lands inside a test.
        dead_letter_read_interval: Some(Duration::from_secs(3600)),
    }
}

pub(crate) fn batches(ranges: &[std::ops::Range<i64>]) -> Vec<Vec<(i64, Vec<u8>)>> {
    ranges
        .iter()
        .map(|r| r.clone().map(|o| (o, vec![0u8; 8])).collect())
        .collect()
}

const NO_PAYLOAD: &[u8] = b"no-payload";

/// A scripted batch that covers `offset` and hands out no payloads.
pub(crate) fn no_payload_batch(offset: i64) -> Vec<(i64, Vec<u8>)> {
    vec![(offset, NO_PAYLOAD.to_vec())]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `FakeChain` holds a batch's ack before the batch's first payload can move
    /// `consumed`. Regression for #1754.
    #[test]
    fn the_fake_holds_the_ack_before_consumed_can_move() {
        struct Watching {
            held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>>,
            ack: crate::checkpoint::AckRef,
            left: usize,
            held_at_first_payload: Option<usize>,
        }
        impl<'a> crate::source::PayloadBatch<'a> for Watching {
            fn next_payload(&mut self) -> Option<crate::record::RawPayload<'a>> {
                if self.left == 0 {
                    return None;
                }
                self.left -= 1;
                self.held_at_first_payload
                    .get_or_insert_with(|| self.held.lock().unwrap().len());
                Some(crate::record::RawPayload::new(b"x", PartitionId(0), 0, 0))
            }
            fn ack(&self) -> &crate::checkpoint::AckRef {
                &self.ack
            }
        }
        let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::default();
        for mode in [
            ChainMode::HoldAcks {
                held: Arc::clone(&held),
                release: Arc::new(AtomicBool::new(false)),
            },
            ChainMode::HoldAcksUntilFlush {
                held: Arc::clone(&held),
            },
        ] {
            held.lock().unwrap().clear();
            let mut chain = FakeChain {
                shared: Arc::default(),
                log: Arc::default(),
                mode,
                batches_seen: 0,
            };
            let (ack, _rx) = crate::checkpoint::AckRef::test_pair();
            let mut batch = Watching {
                held: Arc::clone(&held),
                ack,
                left: 2,
                held_at_first_payload: None,
            };
            chain.push_batch(&mut batch, 0);
            assert_eq!(batch.held_at_first_payload, Some(1));
        }
    }
}
