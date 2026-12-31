use super::*;
use std::time::Instant;

/// Sends on its channel when dropped.
struct SendOnDrop(mpsc::Sender<()>);

impl Drop for SendOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// Runs once, on the thread that reaches it.
type Hook = Box<dyn FnOnce() + Send>;

/// A source that hands its calls to a [`FakeSource`], runs each hook before
/// its first call of that name, or when it drops, and keeps no handle to a
/// feed, so the runtime's handle is the feed's last.
pub(super) struct HookedSource {
    pub(super) inner: FakeSource,
    pub(super) on_drop: Option<Hook>,
    pub(super) on_open: Option<Hook>,
    pub(super) on_poll: Option<Hook>,
    pub(super) on_stop_reading: Option<Hook>,
    pub(super) on_commit: Option<Hook>,
    pub(super) on_flush: Option<Hook>,
    /// Shared, so a test can set it while the source runs.
    pub(super) on_pause: Arc<Mutex<Option<Hook>>>,
    /// Claim the gauge `depth` in `attach_metrics`, as a connector would.
    pub(super) claim_gauge: bool,
    pub(super) claimed: Option<crate::metrics::ClaimedGauge>,
    /// Refuse the feed in `configure_feed`.
    pub(super) refuse_feed: bool,
}

impl HookedSource {
    pub(super) fn new(inner: FakeSource) -> Self {
        HookedSource {
            inner,
            on_drop: None,
            on_open: None,
            on_poll: None,
            on_stop_reading: None,
            on_commit: None,
            on_flush: None,
            on_pause: Arc::default(),
            claim_gauge: false,
            claimed: None,
            refuse_feed: false,
        }
    }
}

/// Run the hook in `slot`, once.
fn run_hook(slot: &mut Option<Hook>) {
    if let Some(hook) = slot.take() {
        hook();
    }
}

impl Source for HookedSource {
    type Lane = FakeLane;
    fn component_type(&self) -> &str {
        "hooked"
    }
    fn attach_metrics(&mut self, cx: crate::source::SourceMetricsCtx) {
        if self.claim_gauge {
            let meter = cx.meter.as_ref().expect("a hooked source gets a Meter");
            self.claimed = Some(meter.claim_gauge_or_shadow("depth", &[]));
        }
    }
    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
        run_hook(&mut self.on_open);
        self.inner.open(ctx)
    }
    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<FakeLane>, SourceError> {
        run_hook(&mut self.on_poll);
        self.inner.poll_events(timeout)
    }
    fn stop_reading(&mut self) -> Result<(), SourceError> {
        run_hook(&mut self.on_stop_reading);
        self.inner.stop_reading()
    }
    fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
        run_hook(&mut self.on_commit);
        self.inner.commit(watermarks)
    }
    fn flush_commits(&mut self) -> Result<(), SourceError> {
        run_hook(&mut self.on_flush);
        self.inner.flush_commits()
    }
    fn pause(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let mut hook = self.on_pause.lock().unwrap().take();
        run_hook(&mut hook);
        self.inner.pause(lanes)
    }
    fn configure_feed(
        &mut self,
        _section: &crate::config::FeedSection,
        _feed: Arc<dyn crate::feed::Feed>,
        _origin: crate::feed::FeedOrigin,
    ) -> Result<(), crate::config::ConfigError> {
        if self.refuse_feed {
            return Err(ConfigError::Validation(
                "the source refuses the feed".into(),
            ));
        }
        Ok(())
    }
}

impl Drop for HookedSource {
    fn drop(&mut self) {
        run_hook(&mut self.on_drop);
    }
}

/// A [`MemoryFeed`] that runs `on_drop` when it drops.
pub(super) struct HookedFeed {
    pub(super) inner: MemoryFeed,
    pub(super) on_drop: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Claim the gauge `depth` in `attach_metrics`, as a backend would.
    pub(super) claim_gauge: bool,
    pub(super) claimed: Mutex<Option<crate::metrics::ClaimedGauge>>,
}

impl HookedFeed {
    pub(super) fn new(on_drop: impl FnOnce() + Send + 'static) -> Self {
        HookedFeed {
            inner: MemoryFeed::new(),
            on_drop: Mutex::new(Some(Box::new(on_drop))),
            claim_gauge: false,
            claimed: Mutex::new(None),
        }
    }

    pub(super) fn shared(on_drop: impl FnOnce() + Send + 'static) -> Arc<dyn crate::feed::Feed> {
        Arc::new(HookedFeed::new(on_drop))
    }

    pub(super) fn claiming() -> Arc<dyn crate::feed::Feed> {
        Arc::new(HookedFeed {
            inner: MemoryFeed::new(),
            on_drop: Mutex::new(None),
            claim_gauge: true,
            claimed: Mutex::new(None),
        })
    }
}

impl crate::feed::Feed for HookedFeed {
    fn component_type(&self) -> &str {
        self.inner.component_type()
    }
    fn attach_metrics(&self, cx: crate::feed::FeedMetricsCtx) {
        if self.claim_gauge {
            let meter = cx.meter.as_ref().expect("a hooked feed gets a Meter");
            *self.claimed.lock().expect("claimed lock") =
                Some(meter.claim_gauge_or_shadow("depth", &[]));
        }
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
}

impl Drop for HookedFeed {
    fn drop(&mut self) {
        if let Some(hook) = self.on_drop.lock().unwrap().take() {
            hook();
        }
    }
}

/// A frozen stop clock that counts the reads made on `run`'s thread, or on
/// any thread when no `reader` is set, so a test knows the time it set has
/// been read.
pub(super) struct RunClock {
    pub(super) clock: Arc<crate::clock::TestClock>,
    pub(super) reader: Mutex<Option<std::thread::ThreadId>>,
    pub(super) reads: AtomicUsize,
}

impl RunClock {
    pub(super) fn frozen() -> Arc<Self> {
        Arc::new(RunClock {
            clock: crate::clock::TestClock::frozen(),
            reader: Mutex::new(None),
            reads: AtomicUsize::new(0),
        })
    }

    pub(super) fn advance(&self, by: Duration) {
        self.clock.advance(by);
    }

    /// Wait until `run`'s thread has read the clock twice more, so it has
    /// gone round its wait at least once since the call.
    pub(super) fn wait_for_reads(&self) {
        let seen = self.reads.load(Ordering::SeqCst);
        wait_until(HANG, "run reads the stop clock", || {
            self.reads.load(Ordering::SeqCst) > seen + 1
        });
    }
}

impl crate::clock::Clock for RunClock {
    fn now(&self) -> Instant {
        let reader = *self.reader.lock().unwrap();
        if reader.is_none_or(|id| id == std::thread::current().id()) {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        self.clock.now()
    }
}

/// A run on a frozen stop clock and a caller-owned I/O runtime, whose
/// shutdown the test sees.
pub(super) struct HeldRun {
    pub(super) join: std::thread::JoinHandle<Result<ExitReport, super::runtime::StartError>>,
    pub(super) shutdown: super::runtime::ShutdownHandle,
    pub(super) clock: Arc<RunClock>,
    pub(super) io: tokio::runtime::Handle,
    /// Fires when the I/O runtime shuts down, the teardown's last step.
    pub(super) io_stopped: mpsc::Receiver<()>,
    /// Fires when `run` stops the sink probe.
    probe_stopped: mpsc::Receiver<()>,
    /// The budget of each sink drain.
    pub(super) budgets: Arc<Mutex<Vec<Duration>>>,
    /// How far the next sink drain moves the stop clock.
    pub(super) drain_takes: Arc<Mutex<Duration>>,
    /// The sink failures the controller reads.
    pub(super) failures: SinkFailures,
    pub(super) logs: LogCapture,
}

impl HeldRun {
    /// Wait until the I/O runtime has shut down, so nothing the run started
    /// outlives the test.
    pub(super) fn wait_for_the_teardown(&self) {
        self.io_stopped
            .recv_timeout(HANG)
            .expect("the teardown shuts the I/O runtime down");
    }

    pub(super) fn report(self) -> ExitReport {
        wait_until(HANG, "run to return", || self.join.is_finished());
        self.join.join().unwrap().unwrap()
    }

    /// The line `run` logged when it gave up on the teardown, if any.
    pub(super) fn gave_up_line(&self) -> Option<String> {
        gave_up_line(&self.logs)
    }
}

impl HeldRun {
    /// Wait until `run` has read the instant its teardown's grace counts from.
    /// It stops the sink probe just before that read, so two reads after the
    /// probe stops include it.
    pub(super) fn wait_for_the_teardown_start(&self) {
        self.probe_stopped
            .recv_timeout(HANG)
            .expect("run stops the sink probe before its teardown");
        self.clock.wait_for_reads();
    }
}

/// Fires when the I/O runtime behind `io` shuts down.
pub(super) fn signal_io_stop(io: &tokio::runtime::Handle) -> mpsc::Receiver<()> {
    let (stopped_tx, io_stopped) = mpsc::channel();
    let guard = SendOnDrop(stopped_tx);
    io.spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    io_stopped
}

/// The line logged when the wait for a teardown gave up, if any.
pub(super) fn gave_up_line(logs: &LogCapture) -> Option<String> {
    logs.lines()
        .into_iter()
        .find(|line| line.contains("had not closed by the end of its grace"))
}

/// Start `source` under `cfg`, with `feed` when given, and a sink probe that
/// never answers and reports when it stops.
pub(super) fn run_held(
    cfg: PipelineConfig,
    source: HookedSource,
    feed: Option<Arc<dyn crate::feed::Feed>>,
) -> HeldRun {
    run_held_with(cfg, source, feed, |runtime| runtime)
}

/// [`run_held`], with `customize` applied to the runtime before it runs.
pub(super) fn run_held_with(
    cfg: PipelineConfig,
    source: HookedSource,
    feed: Option<Arc<dyn crate::feed::Feed>>,
    customize: impl FnOnce(PipelineRuntime<HookedSource>) -> PipelineRuntime<HookedSource>,
) -> HeldRun {
    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let handle = io.handle().clone();
    let io_stopped = signal_io_stop(&handle);
    let (queues, receivers) = shard_queues(1, 8);
    let clock = RunClock::frozen();
    let failures = SinkFailures::new();
    let budgets: Arc<Mutex<Vec<Duration>>> = Arc::default();
    let drain_takes: Arc<Mutex<Duration>> = Arc::default();
    let drain: super::SinkDrainFn = {
        let (budgets, takes, clock) = (
            Arc::clone(&budgets),
            Arc::clone(&drain_takes),
            Arc::clone(&clock),
        );
        Box::new(move |budget| {
            budgets.lock().unwrap().push(budget);
            clock.advance(*takes.lock().unwrap());
            Box::pin(async move {
                let _receivers = receivers;
                DrainReport::default()
            })
        })
    };
    let (probe_stopped_tx, probe_stopped) = mpsc::channel();
    let probe_guard = SendOnDrop(probe_stopped_tx);
    // The task owns the closure, so the guard drops with the task even when
    // the abort comes before its first poll.
    let probe: crate::sink::SinkProbeFn = Box::new(move |_| {
        let _guard = &probe_guard;
        Box::pin(std::future::pending())
    });
    let sink = SinkRuntime {
        queues: vec![queues],
        drain,
        readiness: crate::sink::Readiness {
            sinks: vec![crate::sink::SinkReadiness {
                sink: "s".into(),
                probe: Some(measured("s", 1, probe)),
                shards: Vec::new(),
            }],
            wake: crate::sink::ReadinessWake::default(),
        },
        checks: Vec::new(),
        failures: failures.clone(),
    };
    let chain_shared = Arc::new(ChainShared::default());
    let log = Arc::new(Mutex::new(SourceLog::default()));
    let mut runtime = PipelineRuntime::new(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
        io,
        assembled,
    )
    .with_options(test_options())
    .with_stop_clock(Arc::clone(&clock) as _);
    if let Some(feed) = feed {
        runtime = runtime.with_feed(feed);
    }
    let runtime = customize(runtime);
    let shutdown = runtime.shutdown_handle();
    let logs = LogCapture::new();
    let run_logs = logs.clone();
    let join = std::thread::spawn(move || run_logs.during(tracing::Level::INFO, || runtime.run()));
    *clock.reader.lock().unwrap() = Some(join.thread().id());
    HeldRun {
        join,
        shutdown,
        clock,
        io: handle,
        io_stopped,
        probe_stopped,
        budgets,
        drain_takes,
        failures,
        logs,
    }
}

/// A drop hook that reports its start, then blocks until released.
pub(super) fn blocking_hook() -> (
    Box<dyn FnOnce() + Send>,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
) {
    let (entered_tx, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let hook = Box::new(move || {
        let _ = entered_tx.send(());
        let _ = released.recv();
    });
    (hook, entered, release)
}

/// The drain deadline in `test_config`, from a stop on a frozen clock.
pub(super) const TEST_DRAIN: Duration = Duration::from_secs(3);

/// Picks one hook of a [`HookedSource`].
pub(super) type Slot = fn(&mut HookedSource) -> &mut Option<Hook>;

/// A [`HookedSource`] that blocks in the hook `hold` picks, with the ends that
/// see it held and release it.
pub(super) fn holding(
    source: FakeSource,
    hold: Slot,
) -> (HookedSource, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    *hold(&mut source) = Some(hook);
    (source, entered, release)
}

impl HeldRun {
    /// Wait until `run` has handled every report the held controller sent. It
    /// reads the clock at most twice for those, then once on each tick.
    pub(super) fn wait_for_the_reports(&self) {
        self.clock.wait_for_reads();
        self.clock.wait_for_reads();
    }

    /// Check that `run` returns once the stop clock has moved on by `after`,
    /// and no sooner, and return the line that says it gave up.
    pub(super) fn gives_up_after(&self, after: Duration) -> String {
        self.wait_for_the_reports();
        self.clock.advance(after - Duration::from_millis(1));
        self.clock.wait_for_reads();
        assert!(!self.join.is_finished(), "run gave up too early");
        self.clock.advance(Duration::from_millis(1));
        wait_until(HANG, "run to return", || self.join.is_finished());
        let line = self
            .logs
            .lines()
            .into_iter()
            .find(|line| line.contains("the source had not returned from a call"))
            .expect("run logs the controller it left");
        assert!(line.trim_start().starts_with("ERROR"), "{line}");
        assert!(line.contains("source=hooked"), "{line}");
        line
    }
}
