use super::held_run::HookedFeed;
use super::*;

/// Pins that the runtime hands a `feed:` section to the source, whose default
/// `configure_feed` refuses it before the source opens.
#[test]
fn a_source_without_a_feed_rejects_the_feed_section() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(err.contains("reads no feed"), "{err}");
}

/// Pins that `run` refuses a `location` on the in-process feed it builds,
/// before the source is offered the section.
#[test]
fn a_memory_feed_with_a_location_is_refused() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}\nlocation: s3://ops/jobs/backfill-1/");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(
        err.contains("`feed.location`") && err.contains("`memory`"),
        "{err}"
    );
    assert!(
        !err.contains("s3://ops"),
        "the location must not print: {err}"
    );
}

/// Pins the defaults `spate-core` owns for the `feed:` section: no key set
/// leaves the source's own default in force, a bounded job settles for five
/// minutes, the in-process feed dead-letters a unit on its tenth failed
/// delivery, and a stop reserves five seconds of the 25 s drain. The SQS,
/// Kafka and S3 defaults are pinned in their crates.
#[test]
fn the_feed_section_defaults() {
    use crate::feed::Feed;

    for yaml in ["memory: {}", "sqs: {}"] {
        let section = feed_section(yaml).expect("section");
        assert_eq!(section.units_held, None, "{yaml}");
        assert_eq!(section.attempt_cap, None, "{yaml}");
        assert_eq!(section.location, None, "{yaml}");
        assert_eq!(section.settling_window, None, "{yaml}");
        assert_eq!(
            section.settling_window_or_default(),
            Duration::from_secs(300),
            "{yaml}"
        );
    }

    let section = feed_section("memory: {}").expect("section");
    let feed = MemoryFeed::from_section(&section).expect("feed");
    drop(feed.publish(crate::feed::Unit::new("poison", b"poison".to_vec())));
    // The cap is written out: a loop bound read from the constant would
    // follow a changed cap.
    for attempt in 1..=10 {
        let delivery = feed.receive(usize::MAX).unwrap().remove(0);
        assert_eq!(delivery.deliveries, attempt);
        feed.fail(delivery.receipt, "unreadable").unwrap();
        let counts = feed.counts();
        let dead = u64::from(attempt == 10);
        assert_eq!(counts.dead_lettered, dead, "after attempt {attempt}");
        assert_eq!(counts.visible, 1 - dead, "after attempt {attempt}");
    }

    let cfg = PipelineConfig::from_str(
        "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n",
    )
    .expect("config");
    assert_eq!(cfg.checkpoint.drain_timeout, Duration::from_secs(25));
    assert_eq!(crate::feed::STOP_RESERVE, Duration::from_secs(5));
}

/// Pins that `run` refuses a `location` on an in-process feed passed in
/// through `Pipeline::with_feed` or `Pipeline::with_seeded_feed`, which skip building
/// the feed from the section, before the source is handed the feed. The
/// source refuses any feed it is handed, so a check made after that fails on
/// the text.
#[test]
fn a_memory_feed_passed_in_with_a_location_is_refused() {
    for seeded in [false, true] {
        let mut cfg = test_config(1);
        cfg.feed = feed_section("memory: {}\nlocation: s3://ops/jobs/backfill-1/");
        let h = start_with(
            cfg,
            test_options(),
            move |runtime| {
                let feed = Arc::new(MemoryFeed::new());
                if seeded {
                    runtime.with_seeded_feed(feed)
                } else {
                    runtime.with_feed(feed)
                }
            },
            ok_chain,
        );
        let shared = Arc::clone(&h.shared);
        let err = config_error_before_open(h);
        assert!(
            err.contains("`feed.location`") && err.contains("`memory`"),
            "seeded {seeded}: {err}"
        );
        assert_eq!(
            shared.lock().unwrap().feed_origin,
            None,
            "seeded {seeded}: the source must not be handed the feed"
        );
    }
}

/// Pins that `run` refuses a `settling_window` on an in-process feed passed
/// in through `Pipeline::with_feed`, which skips building the feed from the
/// section.
#[test]
fn a_memory_feed_passed_in_with_a_settling_window_is_refused() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}\nsettling_window: 1m");
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(
        err.contains("`feed.settling_window`") && err.contains("`memory`"),
        "{err}"
    );
}

/// Pins that `Source::configure_feed`'s default refuses the section, naming
/// the source, so a source that reads no feed fails at startup.
#[test]
fn the_default_configure_feed_refuses_the_section() {
    struct NoFeed(FakeSource);
    impl Source for NoFeed {
        type Lane = FakeLane;

        fn component_type(&self) -> &str {
            "source"
        }
        fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
            self.0.open(ctx)
        }
        fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<FakeLane>, SourceError> {
            self.0.poll_events(timeout)
        }
        fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
            self.0.commit(watermarks)
        }
    }
    let (inner, _shared, _script) = FakeSource::new();
    let mut source = NoFeed(inner);
    let section = feed_section("memory: {}").unwrap();
    let err = source
        .configure_feed(
            &section,
            Arc::new(MemoryFeed::new()),
            crate::feed::FeedOrigin::Section,
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("reads no feed"), "{err}");
}

/// Pins the origin `run` hands `configure_feed`: `Section` for the in-process
/// feed it builds from the section, `Given` for a feed passed to
/// `with_feed`, and `Seeded` for one passed to `with_seeded_feed`.
#[test]
fn the_source_learns_where_its_feed_came_from() {
    use crate::feed::FeedOrigin;
    for origin in [FeedOrigin::Section, FeedOrigin::Given, FeedOrigin::Seeded] {
        let mut cfg = test_config(1);
        cfg.feed = feed_section("memory: {}");
        let (source, shared, script) = FakeSource::new();
        shared.lock().unwrap().accept_feed = true;
        script.lock().unwrap().push_back(Script::Drained);
        let chain_shared = Arc::new(ChainShared::default());
        let (sink, _drained) = test_sink();
        let log = Arc::clone(&shared);
        let mut runtime = assembled_runtime(
            cfg,
            source,
            move |_thread| {
                Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                    as Box<dyn RunnableChain>
            },
            sink,
            Arc::new(crate::backpressure::InflightBudget::new()),
        )
        .with_options(test_options());
        let feed = Arc::new(MemoryFeed::new());
        runtime = match origin {
            FeedOrigin::Given => runtime.with_feed(feed),
            FeedOrigin::Seeded => runtime.with_seeded_feed(feed),
            _ => runtime,
        };
        let report = runtime.run().expect("the source accepts the section");
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(shared.lock().unwrap().feed_origin, Some(origin));
    }
}

/// Pins that the source reads through a feed the runtime counts, under the
/// `feed` component and the backend's key, and times on the injected clock.
#[test]
fn the_runtime_counts_the_calls_its_source_makes_through_the_feed() {
    use crate::feed::{Feed, Unit};
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.feed = feed_section("memory: {}");
    let pipeline_name = cfg.pipeline.name.clone();
    let settings = metrics_settings(&cfg);

    // One unit dead-lettered and one waiting, through calls the runtime does
    // not see.
    let backend = Arc::new(MemoryFeed::new_with_attempt_cap(std::num::NonZeroU32::MIN));
    drop(backend.publish(Unit::new("poison", Vec::new())));
    let poison = backend.receive(1).unwrap().remove(0);
    backend.fail(poison.receipt, "unreadable").unwrap();
    drop(backend.publish(Unit::new("work", Vec::new())));

    let given = Arc::clone(&backend);
    let clock = crate::clock::TestClock::frozen();
    let injected = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, _| runtime.with_feed(given).with_clock(injected),
        ok_chain,
    );
    wait_until(HANG, "the source's feed", || {
        h.shared.lock().unwrap().feed.is_some()
    });
    // The runtime's own install, taken after it: in a process of its own, as
    // nextest runs it, a feed wrapped before the recorder existed would render
    // nothing here.
    let handle = crate::metrics::install(&settings).expect("the runtime's exporter");
    let feed = h
        .shared
        .lock()
        .unwrap()
        .feed
        .clone()
        .expect("the source's feed");
    let work = feed.receive(8).unwrap().remove(0);
    feed.acknowledge(work.receipt).unwrap();
    let mut published = feed.publish(Unit::new("more", Vec::new()));
    clock.advance(Duration::from_secs(3));
    published.try_outcome().expect("settled").unwrap();

    let labels = [
        ("pipeline", pipeline_name.as_str()),
        ("component", "feed"),
        ("component_type", "memory"),
    ];
    let reads = |name: &str| spate_test::metric_value(&handle.render(), name, &labels);
    wait_until(HANG, "the dead-letter depth", || {
        reads("spate_feed_dead_letter_units") == Some(1.0)
    });
    assert_eq!(reads("spate_feed_units_received_total"), Some(1.0));
    assert_eq!(reads("spate_feed_units_acknowledged_total"), Some(1.0));
    assert_eq!(reads("spate_feed_held_units"), Some(0.0));
    assert_eq!(reads("spate_feed_publish_duration_seconds_sum"), Some(3.0));

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// The in-process feed, counting the dead-letter reads made on it and failing
/// each one when `fails` is set.
struct DeadLetterReadsFeed {
    inner: MemoryFeed,
    reads: Arc<AtomicUsize>,
    fails: bool,
}

impl crate::feed::Feed for DeadLetterReadsFeed {
    fn component_type(&self) -> &str {
        self.inner.component_type()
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
    fn read_depth(&self, of: crate::feed::DepthOf) -> Option<crate::feed::DepthReading> {
        if of == crate::feed::DepthOf::DeadLetters {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if self.fails {
                let (reporter, reading) = crate::feed::depth_reading();
                reporter.report(Err(crate::feed::FeedError::new(
                    crate::feed::FeedErrorKind::Retryable,
                    "throttled",
                )));
                return Some(reading);
            }
        }
        self.inner.read_depth(of)
    }
}

/// Pins that the runtime reads the feed's dead-letter depth once at startup
/// by default, and makes no such read when `dead_letter_read_interval` is
/// `None`.
#[test]
fn the_runtime_reads_dead_letters_only_on_its_interval() {
    for (interval, expected) in [(None, 0), (test_options().dead_letter_read_interval, 1)] {
        let mut cfg = test_config(1);
        cfg.feed = feed_section("memory: {}");
        let reads = Arc::new(AtomicUsize::new(0));
        let feed = DeadLetterReadsFeed {
            inner: MemoryFeed::new(),
            reads: Arc::clone(&reads),
            fails: false,
        };
        let options = RuntimeOptions {
            dead_letter_read_interval: interval,
            ..test_options()
        };
        let h = start_prepared(
            cfg,
            options,
            |log| log.accept_feed = true,
            move |runtime, _| runtime.with_feed(Arc::new(feed)),
            ok_chain,
        );
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(reads.load(Ordering::Relaxed), expected, "{interval:?}");
    }
}

/// Pins that the runtime times its dead-letter reads on the injected clock:
/// one at startup, and the next once that clock has moved an interval.
#[test]
fn the_runtime_reads_dead_letters_on_its_clock() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let reads = Arc::new(AtomicUsize::new(0));
    let feed = DeadLetterReadsFeed {
        inner: MemoryFeed::new(),
        reads: Arc::clone(&reads),
        fails: false,
    };
    let clock = crate::clock::TestClock::frozen();
    let injected = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, _| runtime.with_feed(Arc::new(feed)).with_clock(injected),
        ok_chain,
    );
    wait_until(HANG, "the startup read", || {
        reads.load(Ordering::Relaxed) == 1
    });
    clock.advance(test_options().dead_letter_read_interval.unwrap());
    wait_until(HANG, "the second read", || {
        reads.load(Ordering::Relaxed) == 2
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// Pins that a dead-letter read that fails is logged as a warning naming the
/// feed.
#[test]
fn a_failed_dead_letter_read_warns() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let feed = DeadLetterReadsFeed {
        inner: MemoryFeed::new(),
        reads: Arc::default(),
        fails: true,
    };
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, _| runtime.with_feed(Arc::new(feed)),
        ok_chain,
    );
    let warned = || {
        warn_lines(h.logs.lines())
            .iter()
            .any(|line| line.contains("dead-letter destination") && line.contains("feed=\"memory"))
    };
    wait_until(HANG, "the warning", warned);
    h.script.lock().unwrap().push_back(Script::Drained);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// The in-process feed under `key`, passing the metrics context it is handed to
/// `attach`.
fn keyed_feed(
    key: &'static str,
    attach: impl Fn(crate::feed::FeedMetricsCtx) + Send + Sync + 'static,
) -> Arc<dyn crate::feed::Feed> {
    use crate::feed::{
        Confirmation, Delivery, Feed, FeedError, FeedMetricsCtx, FeedWaker, Receipt, Unit,
    };

    struct KeyedFeed<A> {
        inner: MemoryFeed,
        key: &'static str,
        attach: A,
    }

    impl<A: Fn(FeedMetricsCtx) + Send + Sync> Feed for KeyedFeed<A> {
        fn component_type(&self) -> &str {
            self.key
        }
        fn set_waker(&self, waker: FeedWaker) {
            self.inner.set_waker(waker);
        }
        fn attach_metrics(&self, cx: FeedMetricsCtx) {
            (self.attach)(cx);
        }
        fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
            self.inner.receive(max)
        }
        fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
            self.inner.renew(receipt)
        }
        fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
            self.inner.acknowledge(receipt)
        }
        fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
            self.inner.fail(receipt, reason)
        }
        fn publish(&self, unit: Unit) -> Confirmation {
            self.inner.publish(unit)
        }
    }

    Arc::new(KeyedFeed {
        inner: MemoryFeed::new(),
        key,
        attach,
    })
}

/// Pins that the runtime hands a feed backend one `Meter` scoped
/// `spate_<backend>_feed_*`, carrying the feed's labels, once the recorder is
/// installed and before the source is handed the feed.
#[test]
fn a_feed_backend_receives_a_meter_scoped_to_the_feed_role() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.feed = feed_section("probe: {}");
    let pipeline_name = cfg.pipeline.name.clone();
    let settings = metrics_settings(&cfg);

    let source_had_feed = Arc::new(Mutex::new(None));
    let noted = Arc::clone(&source_had_feed);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, source| {
            let source = Arc::clone(source);
            runtime.with_feed(keyed_feed("probe", move |cx| {
                *noted.lock().unwrap() = Some(source.lock().unwrap().feed.is_some());
                cx.meter
                    .expect("`probe` can scope a family")
                    .counter("attached_total", &[])
                    .increment(1);
            }))
        },
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        *source_had_feed.lock().unwrap(),
        Some(false),
        "the backend's `Meter` arrives before the source is handed the feed"
    );

    // The runtime's own install, taken after it: in a process of its own, as
    // nextest runs it, a `Meter` handed over before the recorder existed would
    // render nothing here.
    let handle = crate::metrics::install(&settings).expect("the runtime's exporter");
    let rendered = handle.render();
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_probe_feed_attached_total",
            &[
                ("pipeline", pipeline_name.as_str()),
                ("component", "feed"),
                ("component_type", "probe"),
            ],
        ),
        Some(1.0),
        "{rendered}"
    );
}

/// Pins that the runtime hands a feed backend its pipeline's
/// `metrics.per_partition_detail`, once per pipeline that runs it.
#[test]
fn a_feed_backend_receives_the_pipelines_per_partition_detail() {
    for detail in [false, true] {
        let mut cfg = test_config(1);
        cfg.metrics.per_partition_detail = detail;
        cfg.feed = feed_section("probe: {}");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&seen);
        let h = start_prepared(
            cfg,
            test_options(),
            |log| log.accept_feed = true,
            move |runtime, _| {
                runtime.with_feed(keyed_feed("probe", move |cx| {
                    noted.lock().unwrap().push(cx.per_partition_detail);
                }))
            },
            ok_chain,
        );
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed, "{detail}");
        assert_eq!(*seen.lock().unwrap(), [detail], "{detail}");
    }
}

/// Pins that a backend whose key cannot scope a family receives no `Meter` and
/// the job still runs: a reserved root and `custom` silently, a malformed key
/// or one led by a reserved root with a warning naming it. The per-partition
/// setting arrives all the same.
#[test]
fn a_feed_backend_whose_key_cannot_scope_a_family_receives_no_meter() {
    for (key, warns) in [
        ("feed", false),
        ("custom", false),
        ("not-a-segment", true),
        ("queue_reader", true),
    ] {
        let mut cfg = test_config(1);
        cfg.metrics.per_partition_detail = true;
        cfg.feed = feed_section(&format!("{key}: {{}}"));
        let attached = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&attached);
        let h = start_prepared(
            cfg,
            test_options(),
            |log| log.accept_feed = true,
            move |runtime, _| {
                runtime.with_feed(keyed_feed(key, move |cx| {
                    noted
                        .lock()
                        .unwrap()
                        .push((cx.meter.is_some(), cx.per_partition_detail));
                }))
            },
            ok_chain,
        );
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed, "{key}");
        assert_eq!(*attached.lock().unwrap(), [(false, true)], "{key}");
        let warned = warn_lines(h.logs.lines()).iter().any(|line| {
            line.contains("role=\"feed\"") && line.contains(&format!("component_type=\"{key}\""))
        });
        assert_eq!(warned, warns, "{key}");
    }
}

/// Pins that the runtime hands the source its metrics before it hands it the
/// feed, and before `open`.
#[test]
fn a_source_receives_its_metrics_before_the_feed_and_open() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        |runtime, _| runtime,
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        h.shared.lock().unwrap().hooks,
        ["attach_metrics", "configure_feed", "open"]
    );
}

/// Pins that `run` passes a `location` beside a backend other than the
/// in-process feed on to the feed checks that follow.
#[test]
fn a_location_beside_a_durable_backend_is_not_refused() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("sqs: {}\nlocation: s3://ops/jobs/backfill-1/");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(err.contains("pass it to `Pipeline::with_feed`"), "{err}");
}

/// Pins that a section naming a backend other than `memory`, with no feed
/// passed in, fails startup with the instruction to build it in code.
#[test]
fn a_backend_built_in_code_without_a_feed_fails_startup() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("sqs: {}");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(err.contains("pass it to `Pipeline::with_feed`"), "{err}");
}

/// Pins that a feed passed in with no `feed:` section fails startup.
#[test]
fn a_feed_given_without_a_feed_section_fails_startup() {
    let h = start_with(
        test_config(1),
        test_options(),
        |runtime| runtime.with_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(err.contains("no `feed:` section"), "{err}");
    assert!(err.contains("`Pipeline::with_feed`"), "{err}");
}

/// Pins that a seeded feed passed in with no `feed:` section fails startup,
/// naming the setter it was passed to.
#[test]
fn a_seeded_feed_without_a_feed_section_names_its_setter() {
    let h = start_with(
        test_config(1),
        test_options(),
        |runtime| runtime.with_seeded_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(
        err.contains("no `feed:` section") && err.contains("`Pipeline::with_seeded_feed`"),
        "{err}"
    );
}

/// Pins that a feed passed in whose component type differs from the section's
/// key fails startup, naming both.
#[test]
fn a_feed_whose_component_type_differs_from_the_section_fails_startup() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("sqs: {}");
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(err.contains("`memory`") && err.contains("`sqs`"), "{err}");
}

/// Pins that the runtime builds the in-process feed from the section, so a
/// key in the `memory` body fails startup naming its path.
#[test]
fn a_key_in_the_memory_body_fails_startup() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: { depth: 4 }");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(
        err.contains("feed.memory") && err.contains("depth"),
        "{err}"
    );
}

/// Pins that the runtime offers the `feed:` section before any pipeline
/// thread is built, so a refused section starts no driver.
#[test]
fn a_refused_feed_section_builds_no_pipeline_thread() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let built = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&built);
    let h = start_with_config(cfg, move |shared, log| {
        counter.fetch_add(1, Ordering::SeqCst);
        ok_chain(shared, log)
    });
    let err = config_error_before_open(h);
    assert!(err.contains("reads no feed"), "{err}");
    assert_eq!(
        built.load(Ordering::SeqCst),
        0,
        "no chain may be built before the section is accepted"
    );
}

/// Pins that a `feed: { memory: {} }` section the source refuses fails
/// startup with the error alone and logs no WARN.
#[test]
fn a_refused_feed_section_fails_startup_without_a_warning() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (source, shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let runtime = assembled_runtime(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    let mut result = None;
    let warnings = warn_lines(capture_logs(tracing::Level::WARN, || {
        result = Some(runtime.run());
    }));
    let result = result.expect("run returned");
    let Err(err @ StartError::Config(_)) = result else {
        panic!("expected StartError::Config, got {result:?}");
    };
    assert!(err.to_string().contains("reads no feed"), "{err}");
    assert!(!shared.lock().unwrap().opened, "the source must not open");
    assert!(warnings.is_empty(), "{warnings:#?}");
}

/// Pins that a `memory` section with a `location` and a `settling_window`,
/// built in code, is left to the feed passed in: one that is not a
/// [`MemoryFeed`] and refuses neither key builds and completes the run.
#[test]
fn a_passed_feed_decides_the_keys_beside_memory() {
    let section = || {
        let mut section = feed_section("memory: {}\nlocation: s3://ops/jobs/backfill-1/");
        if let Some(section) = section.as_mut() {
            section.settling_window = Some(Duration::from_secs(30));
        }
        section
    };
    let mut cfg = test_config(1);
    cfg.admin.listen = None;
    cfg.feed = section();
    drop(
        crate::pipeline::Pipeline::from_config(cfg).expect("the build leaves the keys to the feed"),
    );

    let mut cfg = test_config(1);
    cfg.feed = section();
    let (source, shared, script) = FakeSource::new();
    shared.lock().unwrap().accept_feed = true;
    script.lock().unwrap().push_back(Script::Drained);
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let report = assembled_runtime(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options())
    .with_feed(HookedFeed::shared(|| {}))
    .run()
    .expect("the feed accepts the section");
    assert_eq!(report.state, ExitState::Completed);
}

/// Pins that a `feed: { memory: {} }` section the source accepts starts and
/// completes the run with no WARN from the runtime.
#[test]
fn an_accepted_in_process_feed_section_starts_without_a_warning() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (source, shared, script) = FakeSource::new();
    shared.lock().unwrap().accept_feed = true;
    script.lock().unwrap().push_back(Script::Drained);
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let runtime = assembled_runtime(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    let mut result = None;
    let warnings = warn_lines(capture_logs(tracing::Level::WARN, || {
        result = Some(runtime.run());
    }));
    let report = result
        .expect("run returned")
        .expect("the source accepts the section");
    assert_eq!(report.state, ExitState::Completed);
    assert!(shared.lock().unwrap().opened, "the source opens");
    assert!(warnings.is_empty(), "{warnings:#?}");
}

/// Pins that startup refuses a drain timeout no longer than the stop reserve
/// for a feed that hands back, under any backend key, before the source
/// opens, and accepts it for one that does not.
#[test]
fn a_feed_refuses_a_drain_timeout_within_the_read_reserve() {
    for backend in ["sqs", "kafka"] {
        let mut cfg = stop_config(crate::feed::STOP_RESERVE);
        cfg.feed = feed_section(&format!("{backend}: {{}}"));
        let h = start_with(
            cfg,
            test_options(),
            |runtime| runtime.with_feed(Arc::new(HandingBackFeed::new(backend))),
            ok_chain,
        );
        assert_eq!(
            config_error_before_open(h),
            format!(
                "invalid configuration: checkpoint.drain_timeout: must be more than 5s \
                 and at most 1day; found 5s: the `{backend}` feed stops reading 5s before the \
                 drain deadline to hand its units back"
            )
        );
    }

    let clock = crate::clock::TestClock::frozen();
    let completes = |cfg: PipelineConfig, feed: Option<Arc<dyn crate::feed::Feed>>| {
        let h = start_stopping(cfg, false, &clock, |_| feed, ok_chain);
        h.script.lock().unwrap().push_back(Script::Drained);
        joined(&h);
        let report = h.join.join().unwrap().expect("the run starts");
        assert_eq!(report.state, ExitState::Completed);
    };
    let mut cfg = stop_config(crate::feed::STOP_RESERVE + Duration::from_millis(1));
    cfg.feed = feed_section("sqs: {}");
    completes(cfg, Some(Arc::new(HandingBackFeed::new("sqs"))));
    for drain_timeout in [crate::feed::STOP_RESERVE, Duration::from_secs(3)] {
        let mut cfg = stop_config(drain_timeout);
        cfg.feed = feed_section("memory: {}");
        completes(cfg, None);
    }
    let mut cfg = stop_config(crate::feed::STOP_RESERVE);
    cfg.feed = feed_section("memory: {}");
    completes(cfg, Some(Arc::new(MemoryFeed::new())));
}
