use super::held_run::{HookedFeed, HookedSource, TEST_DRAIN, blocking_hook, run_held};
use super::*;

/// Starts `source` and `feed` under `cfg` while the test holds the claim on
/// the `depth` gauge the hook will claim, and returns what `run` returned.
fn run_beside_a_held_gauge(
    cfg: PipelineConfig,
    source: HookedSource,
    feed: Option<Arc<dyn crate::feed::Feed>>,
) -> Result<ExitReport, StartError> {
    let run = run_held(cfg, source, feed);
    // A run that starts would wait for this trigger; a refused one has returned.
    run.shutdown.trigger();
    wait_until(HANG, "run to return", || run.join.is_finished());
    run.join.join().unwrap()
}

/// The series a refused start names, or a panic when the start was not
/// refused on a duplicate series.
fn refused_series(started: Result<ExitReport, StartError>) -> String {
    let err = match started {
        Err(err) => err,
        Ok(report) => panic!("expected a refused start, got {:?}", report.state),
    };
    let StartError::Metrics(crate::metrics::MetricsError::DuplicateSeries(key)) = err else {
        panic!("expected a duplicate series, got {err:?}");
    };
    key
}

/// A gauge a source claims in `attach_metrics` on a series another live owner
/// holds refuses the start, as a framework handle set's collision does. The
/// hook cannot return the error itself.
#[test]
fn a_source_gauge_claimed_on_a_live_series_refuses_the_start() {
    let cfg = test_config(1);
    let _held = crate::metrics::Meter::for_component(
        "hooked",
        crate::metrics::MetricRole::Source,
        cfg.pipeline.name.clone(),
        "source",
    )
    .expect("a Meter")
    .try_claim_gauge("depth", &[])
    .expect("free series");
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    source.claim_gauge = true;
    let started = run_beside_a_held_gauge(cfg, source, None);
    let series = refused_series(started);
    assert!(
        series.starts_with("spate_hooked_source_depth_|"),
        "{series}"
    );
}

#[test]
fn a_feed_gauge_claimed_on_a_live_series_refuses_the_start() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let _held = crate::metrics::Meter::for_component(
        "memory",
        crate::metrics::MetricRole::Feed,
        cfg.pipeline.name.clone(),
        "feed",
    )
    .expect("a Meter")
    .try_claim_gauge("depth", &[])
    .expect("free series");
    let (source, _shared, _script) = FakeSource::new();
    let started =
        run_beside_a_held_gauge(cfg, HookedSource::new(source), Some(HookedFeed::claiming()));
    let series = refused_series(started);
    assert!(series.starts_with("spate_memory_feed_depth_|"), "{series}");
}

/// The control: the same hooks on free series start and run.
#[test]
fn source_and_feed_gauges_claimed_on_free_series_start() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    source.claim_gauge = true;
    let started = run_beside_a_held_gauge(cfg, source, Some(HookedFeed::claiming()));
    assert_eq!(
        started.expect("free series start").state,
        ExitState::Completed
    );
}

/// A close left running keeps the gauge its source claimed, so a same-name
/// pipeline built while it runs is refused, as the framework's own series are.
#[test]
fn a_rebuild_beside_a_close_left_running_is_refused_on_a_claimed_gauge() {
    let name = test_config(1).pipeline.name;
    let cfg = || {
        let mut cfg = test_config(1);
        cfg.pipeline.name.clone_from(&name);
        cfg
    };
    let (source, _shared, _script) = FakeSource::new();
    let mut first = HookedSource::new(source);
    first.claim_gauge = true;
    let (hook, entered, release) = blocking_hook();
    first.on_drop = Some(hook);
    let run = run_held(cfg(), first, None);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    assert!(
        run.gave_up_line().is_some(),
        "the first run left its close running"
    );

    let (source, _shared, _script) = FakeSource::new();
    let mut second = HookedSource::new(source);
    second.claim_gauge = true;
    let started = run_beside_a_held_gauge(cfg(), second, None);
    drop(release);
    run.wait_for_the_teardown();
    let series = refused_series(started);
    assert!(
        series.starts_with("spate_hooked_source_depth_|"),
        "{series}"
    );
}
