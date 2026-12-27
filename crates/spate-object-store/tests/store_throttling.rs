//! Reads and listings of a bucket its store throttles: the store `SPATE_S3_LANE`
//! selects, in a container, with its own request limit on. Its own test
//! binary because it installs the process-wide metrics recorder and log
//! subscriber.
//!
//! Ignored by default; run with Docker available:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-object-store --all-features \
//!   --locked --run-ignored ignored-only -E 'binary(store_throttling)'
//! ```

mod support;

use object_store::ObjectStoreExt as _;
use object_store::path::Path as StorePath;
use spate_core::feed::{Receipt, Unit};
use spate_core::hash::FastSet;
use spate_core::metrics::{Exporter, MetricsSettings, install};
use spate_core::pipeline::ExitState;
use spate_core::task::{TaskHandle, spawn_on};
use spate_test::{FeedScript, LogCapture, metric_value, scripted_feed, wait_until};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use support::store::Gateway;
use support::{
    HANG, Launched, PipelineYaml, captured_rows, launch, launch_customized, lines_bytes,
    notification_of, recs, sorted, stop, test_options,
};

const OBJECTS: usize = 12;

/// A second client of the bucket that keeps its request allowance used up.
struct Rival {
    stopped: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
    tasks: Vec<TaskHandle<()>>,
}

impl Rival {
    /// Send `HEAD` requests for `key` until [`Rival::stop`].
    fn start(gw: &Gateway, key: &str) -> Rival {
        let stopped = Arc::new(AtomicBool::new(false));
        let refused = Arc::new(AtomicUsize::new(0));
        let client = Arc::new(gw.client_without_retries());
        let tasks = (0..8)
            .map(|_| {
                let (stopped, refused) = (Arc::clone(&stopped), Arc::clone(&refused));
                let (client, key) = (Arc::clone(&client), StorePath::from(key));
                let requests = async move {
                    while !stopped.load(Ordering::SeqCst) {
                        let Err(e) = client.head(&key).await else {
                            continue;
                        };
                        let answer = format!("{e:?}");
                        assert!(
                            answer.contains("429") || answer.contains("503"),
                            "the store failed a request it did not throttle: {answer}"
                        );
                        refused.fetch_add(1, Ordering::SeqCst);
                    }
                };
                spawn_on("second-client", requests, gw.rt.handle())
            })
            .collect();
        Rival {
            stopped,
            refused,
            tasks,
        }
    }

    fn stop(self, gw: &Gateway) {
        self.stopped.store(true, Ordering::SeqCst);
        for task in self.tasks {
            gw.rt.block_on(task).expect("the second client runs");
        }
    }
}

/// Every row of each acknowledged unit is written. The receipts are read
/// first, so a unit acknowledged between the two reads is not checked early.
fn assert_acknowledged_after_written(
    feed: &FeedScript,
    l: &Launched,
    units: &BTreeMap<Receipt, Vec<String>>,
) {
    let acknowledged = feed.acknowledged();
    let written: FastSet<String> = captured_rows(&l.script).into_iter().collect();
    for receipt in &acknowledged {
        for row in &units[receipt] {
            assert!(
                written.contains(row),
                "{receipt:?} was acknowledged before {row} was written"
            );
        }
    }
}

/// Pins that a unit whose reads the store throttles past the client's own
/// retries is read again by the source: every row is written once, and no unit
/// is acknowledged before its rows or failed back to the feed.
///
/// The units are delivered once a second client has used up the bucket's
/// allowance, so their first reads meet a store that is refusing requests.
#[test]
#[ignore = "requires Docker"]
fn throttled_reads_are_retried_until_every_row_is_written() {
    let metrics = install(&MetricsSettings {
        exporter: Exporter::Prometheus,
        ..MetricsSettings::default()
    })
    .expect("install the exporter");
    let gw = Gateway::start_throttling("spate-s3-throttling");
    let rows = |i: usize| recs(&format!("o{i}"), 20);
    let key = |i: usize| format!("data/obj-{i:02}.ndjson");
    gw.seed(
        (0..OBJECTS)
            .map(|i| (key(i), lines_bytes(&rows(i))))
            .collect(),
    );
    let units: Vec<(Unit, Vec<String>)> = (0..OBJECTS)
        .map(|i| {
            let path = StorePath::from(key(i));
            let object = gw
                .rt
                .block_on(gw.client.head(&path))
                .expect("the object is stored");
            (notification_of(&gw.bucket, &object), rows(i))
        })
        .collect();
    gw.limit_reads();

    let (feed, script) = scripted_feed();
    let yaml = PipelineYaml::bucket("s3-throttling-test", &gw)
        .fed_by_code()
        .build();
    let l = launch_customized(
        &yaml,
        test_options(),
        |_| {},
        |source, _io| source.with_feed(Arc::new(feed)),
    );

    let rival = Rival::start(&gw, &key(0));
    wait_until(HANG, "the store refuses the second client", || {
        rival.refused.load(Ordering::SeqCst) > 0
    });
    let units: BTreeMap<Receipt, Vec<String>> = units
        .into_iter()
        .map(|(unit, rows)| (script.deliver(unit), rows))
        .collect();
    wait_until(HANG, "the source retries a read itself", || {
        assert_acknowledged_after_written(&script, &l, &units);
        metric_value(
            &metrics.render(),
            "spate_s3_source_get_retries_total",
            &[("pipeline", &l.pipeline)],
        )
        .is_some_and(|retries| retries >= 1.0)
    });
    rival.stop(&gw);
    wait_until(HANG, "every unit is acknowledged", || {
        assert_acknowledged_after_written(&script, &l, &units);
        script.acknowledged().len() == OBJECTS
    });

    assert_eq!(script.failed(), [], "a unit was failed back to the feed");
    stop(&l);
    let rows: Vec<String> = units.into_values().flatten().collect();
    assert_eq!(sorted(captured_rows(&l.script)), sorted(rows));
}

/// Pins that a solo run goes on when the store throttles its listing past the
/// client's own retries: the lister logs the failed request and asks for the
/// page again. Regression for #2986.
#[test]
#[ignore = "requires Docker"]
fn a_throttled_listing_does_not_end_the_run() {
    let logs = LogCapture::install_global(tracing::Level::WARN);
    let repeated = || {
        logs.lines()
            .iter()
            .any(|l| l.contains("sending it again") && l.contains("listing data"))
    };
    let gw = Gateway::start_throttling("spate-s3-throttled-listing");
    // Outside the prefix the run lists, so a run whose listing is served ends
    // with no object read to be throttled.
    let key = "other/obj.ndjson";
    gw.seed(vec![(key.to_owned(), lines_bytes(&recs("o", 20)))]);
    gw.limit_reads();
    let yaml = PipelineYaml::bucket("s3-throttled-listing-test", &gw)
        .section("feed:\n  memory: {}\n")
        .build();
    let rival = Rival::start(&gw, key);
    wait_until(HANG, "the store refuses the second client", || {
        rival.refused.load(Ordering::SeqCst) > 0
    });
    loop {
        let l = launch(&yaml, test_options());
        let mut ended = None;
        wait_until(HANG, "the lister repeats a page, or the run ends", || {
            ended = l.run.wait_exit(Duration::ZERO);
            ended.is_some() || repeated()
        });
        let Some(report) = ended else {
            stop(&l);
            break;
        };
        // The store served one of the client's own attempts, so this run
        // never needed the lister's.
        let report = report.expect("the run starts");
        assert_eq!(report.state, ExitState::Completed);
    }
    rival.stop(&gw);
}
