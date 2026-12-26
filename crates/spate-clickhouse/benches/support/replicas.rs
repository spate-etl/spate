//! The phases the `replicas_scale` bench runs against a fake cluster, the
//! figures it reads for each, and the table it prints.
//!
//! A cell is one cluster shape and one reply delay. Its server runs in a
//! child process ([`ClusterChild`]), so every figure here belongs to the
//! sink's process alone. The phases run back to back on one sink, in the
//! order a pipeline reaches them: `connect`, the readiness probe, then three
//! placement re-reads. [`Timing`] says what ends each phase: the bench runs
//! them as the pipeline does, and a test ends them only when they hang.

#![allow(dead_code, reason = "each target uses a different subset")]

use super::http_server::{ClusterChild, ClusterSpec, Counts, EndpointMode, Kind};
use serde::Serialize;
use spate_bench::rusage::{self, CountedThread};
use spate_clickhouse::testing::store;
use spate_clickhouse::{ClickHouseRow, ClickHouseSinkBuilder, ClickHouseSinkConfig};
use spate_core::clock::{Stopwatch, SyncClock, SystemClock};
use spate_core::deser::Owned;
use spate_core::error::SinkError;
use spate_core::sink::{CHECK_TIMEOUT, ProbeRound, REPLICAS_AT_ONCE, SinkBundle};
use spate_core::task::{ThreadHandle, spawn, spawn_thread};
use spate_test_support::alloc::HighWater;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::runtime::Runtime;

/// The row the sink writes: the one column the fake cluster's table has.
#[derive(Serialize, ClickHouseRow)]
pub(crate) struct IdRow {
    id: u64,
}

/// The most characters of an error's text a reading keeps.
pub(crate) const SHOWN_CHARS: usize = 80;

/// One step of a sink's life that asks its replicas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// `ClickHouseSinkBuilder::connect`, with a `distributed` block.
    Connect,
    /// The readiness probe.
    Probe,
    /// The placement re-read, with every listing the same.
    Reread,
    /// The re-read when the endpoint lists one shard fewer than the
    /// replicas, so it asks each how many shards it lists.
    ShortReread,
    /// The re-read when the endpoint answers `503`, so it asks each replica
    /// for its own listing.
    EndpointFailing,
}

impl Phase {
    /// Every phase, in the order a cell runs them.
    pub(crate) const ALL: [Phase; 5] = [
        Phase::Connect,
        Phase::Probe,
        Phase::Reread,
        Phase::ShortReread,
        Phase::EndpointFailing,
    ];

    /// The phase's name in the table and on `--phase`.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Phase::Connect => "connect",
            Phase::Probe => "probe",
            Phase::Reread => "re-read",
            Phase::ShortReread => "short",
            Phase::EndpointFailing => "failing",
        }
    }

    /// The phase named `name`, as [`Phase::name`] gives it.
    pub(crate) fn named(name: &str) -> Option<Phase> {
        Phase::ALL.into_iter().find(|p| p.name() == name)
    }
}

/// What a phase cost the sink's process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Figures {
    pub(crate) wall: Duration,
    /// The most threads alive at once, above the count at the phase's
    /// start. Sampled.
    pub(crate) threads: u64,
    /// The most live heap bytes at once, above the figure at the phase's
    /// start.
    pub(crate) heap_bytes: u64,
    /// The most resident bytes at once, above the figure at the phase's
    /// start. Sampled. `None` where the platform has no reader.
    pub(crate) resident_bytes: Option<u64>,
    /// Process CPU, user and system.
    pub(crate) cpu_ns: Option<u64>,
}

/// A thread that reads the process's thread count and resident size every
/// millisecond and keeps the most of each.
pub(crate) struct Sampler {
    stop: Arc<AtomicBool>,
    readings: Arc<AtomicU64>,
    threads: Arc<AtomicU64>,
    resident: Arc<AtomicU64>,
    handle: ThreadHandle<Option<CountedThread>>,
    /// The figures once the sampler runs, so its own thread is in the
    /// baseline.
    base_threads: u64,
    base_resident: Option<u64>,
}

impl Sampler {
    /// Starts the sampler and reads its baselines.
    ///
    /// # Panics
    ///
    /// When the platform has no thread count, or the thread cannot start.
    pub(crate) fn start() -> Sampler {
        let stop = Arc::new(AtomicBool::new(false));
        let readings = Arc::new(AtomicU64::new(0));
        let threads = Arc::new(AtomicU64::new(0));
        let resident = Arc::new(AtomicU64::new(0));
        let handle = {
            let (stop, readings) = (Arc::clone(&stop), Arc::clone(&readings));
            let (threads, resident) = (Arc::clone(&threads), Arc::clone(&resident));
            spawn_thread("scale-sampler", move || {
                let mark = CountedThread::current();
                while !stop.load(Ordering::Relaxed) {
                    take_reading(&threads, &resident);
                    readings.fetch_add(1, Ordering::Release);
                    std::thread::sleep(Duration::from_millis(1));
                }
                mark
            })
            .expect("the sampler thread starts")
        };
        Sampler {
            stop,
            readings,
            threads,
            resident,
            handle,
            base_threads: rusage::thread_count().expect("a thread count on this platform"),
            base_resident: rusage::resident_bytes(),
        }
    }

    /// Readings taken so far.
    pub(crate) fn readings(&self) -> u64 {
        self.readings.load(Ordering::Acquire)
    }

    /// Returns once a reading has started and ended since the call, so
    /// whatever ran before it is in the peaks. Waits up to
    /// [`spate_test::HANG`].
    ///
    /// # Panics
    ///
    /// When no reading ends within the bound.
    pub(crate) fn wait_for_reading(&self) {
        // The reading under way at the call may have begun before it.
        let wanted = self.readings() + 2;
        spate_test::wait_until(spate_test::HANG, "a sampler reading", || {
            self.readings() >= wanted
        });
    }

    /// Stops the sampler and returns the peak thread count and resident
    /// size above its baseline, with one last reading in them. Returns once
    /// the sampler's thread has left the thread count.
    fn stop(self) -> (u64, Option<u64>) {
        self.stop_with(CountedThread::is_counted)
    }

    /// [`Sampler::stop`], with `counted` telling whether the joined sampler
    /// thread is still in the thread count. The kernel counts a joined
    /// thread until it reaps it, so without the wait the next phase's
    /// baseline could include this one.
    ///
    /// # Panics
    ///
    /// When `counted` fails, or still answers `true` at
    /// [`spate_test::HANG`].
    pub(crate) fn stop_with(
        self,
        counted: impl Fn(&CountedThread) -> std::io::Result<bool>,
    ) -> (u64, Option<u64>) {
        take_reading(&self.threads, &self.resident);
        self.stop.store(true, Ordering::Relaxed);
        let mark = self.handle.join().expect("the sampler thread ends");
        if let Some(mark) = mark {
            spate_test::wait_until(
                spate_test::HANG,
                "the sampler thread leaves the thread count",
                || !counted(&mark).expect("the sampler thread's state is readable"),
            );
        }
        let threads = self
            .threads
            .load(Ordering::Relaxed)
            .saturating_sub(self.base_threads);
        let resident = self
            .base_resident
            .map(|base| self.resident.load(Ordering::Relaxed).saturating_sub(base));
        (threads, resident)
    }
}

fn take_reading(threads: &AtomicU64, resident: &AtomicU64) {
    if let Some(n) = rusage::thread_count() {
        threads.fetch_max(n, Ordering::Relaxed);
    }
    if let Some(bytes) = rusage::resident_bytes() {
        resident.fetch_max(bytes, Ordering::Relaxed);
    }
}

/// Runs `f` and reads what it cost the process.
///
/// The figures cover the whole process, so nothing else may run in it
/// meanwhile. `f` gets the sampler, to wait for a reading.
///
/// # Panics
///
/// When the platform has no thread count, or the sampler cannot start.
pub(crate) fn measure<R>(f: impl FnOnce(&Sampler) -> R) -> (R, Figures) {
    let sampler = Sampler::start();
    let heap_start = HighWater::reset();
    let cpu_start = rusage::cpu_ns();
    let started = Stopwatch::start(&SystemClock);
    let out = f(&sampler);
    let wall = started.elapsed(&SystemClock);
    let cpu_ns = rusage::cpu_ns()
        .zip(cpu_start)
        .map(|(end, start)| end.saturating_sub(start));
    let heap_bytes = HighWater::peak().saturating_sub(heap_start) as u64;
    let (threads, resident_bytes) = sampler.stop();
    let figures = Figures {
        wall,
        threads,
        heap_bytes,
        resident_bytes,
        cpu_ns,
    };
    (out, figures)
}

/// How a phase ended: `ok`, or the error's class and its text cut to
/// [`SHOWN_CHARS`].
pub(crate) fn outcome(result: Result<(), (String, String)>) -> String {
    match result {
        Ok(()) => "ok".to_owned(),
        Err((class, text)) => {
            let shown: String = text.chars().take(SHOWN_CHARS).collect();
            let cut = if shown.len() < text.len() { "…" } else { "" };
            format!("{class}: {shown}{cut}")
        }
    }
}

fn sink_error(e: &SinkError) -> (String, String) {
    (format!("{:?}", e.class()), e.reason().to_owned())
}

/// The outcome of a probe or re-read that ran past `bound`.
fn past_the_bound(bound: Duration) -> (String, String) {
    ("Bound".to_owned(), format!("no answer within {bound:?}"))
}

/// One phase's result.
#[derive(Clone, Debug)]
pub(crate) struct Reading {
    pub(crate) phase: Phase,
    pub(crate) outcome: String,
    pub(crate) figures: Figures,
    /// What the server saw during the phase.
    pub(crate) counts: Counts,
}

/// The sink's runtime: shaped like the pipeline's IO runtime, two workers
/// and tokio's default blocking pool, except that an idle pool thread stays.
/// By default it leaves after 10 seconds. One that left mid-phase would lower
/// that phase's `threads`, which counts above the threads alive at its start.
pub(crate) fn sink_runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("scale-sink")
        .thread_keep_alive(Duration::from_secs(60 * 60))
        .enable_all()
        .build()
        .expect("the sink runtime builds")
}

/// `http://localhost:<port>`: a host name, so each connect resolves it as a
/// production host name is resolved.
pub(crate) fn url(port: u16) -> String {
    format!("http://localhost:{port}")
}

/// What ends each phase of [`run_phases`].
pub(crate) struct Timing {
    /// The clock of the sink's `startup_timeout` on each `connect` request
    /// and of its own bounds on a re-read.
    pub(crate) sink: SyncClock,
    /// The round the probe runs, with the clock of its bound on each replica.
    pub(crate) round: ProbeRound,
    /// A bound on each phase that panics with the phase's name. `None` bounds
    /// the probe and each re-read at [`CHECK_TIMEOUT`], shown in their
    /// outcome, and leaves `connect` to `startup_timeout`.
    pub(crate) hang: Option<Duration>,
}

impl Timing {
    /// As a pipeline runs the sink, with every bound in real time.
    pub(crate) fn pipeline() -> Timing {
        Timing {
            sink: SyncClock::system(),
            round: ProbeRound::unreported(),
            hang: None,
        }
    }
}

/// Runs `phases` in [`Phase::ALL`] order on one sink against `child`, a
/// cluster of `spec`. [`Phase::Connect`] always runs, since the others need
/// its sink; it is reported only when `phases` names it.
///
/// With `gate`, replica listings, and replica probes and settings checks, are
/// held until as many of their kind are in flight as each phase asks at
/// once: every replica, up to [`REPLICAS_AT_ONCE`]. A phase that asks fewer
/// at once waits on the gate until a bound in `timing` ends it.
///
/// # Panics
///
/// When `connect` fails, since no other phase can run, and when a phase runs
/// past [`Timing::hang`].
pub(crate) fn run_phases(
    runtime: &Runtime,
    child: &mut ClusterChild,
    spec: ClusterSpec,
    phases: &[Phase],
    gate: bool,
    timing: Timing,
) -> Vec<Reading> {
    let mut readings = Vec::new();

    child.take_counts();
    let replicas: Vec<String> = child.replicas.iter().map(|&p| url(p)).collect();
    let shards: Vec<&[String]> = replicas.chunks(spec.per_shard).collect();
    let shards: Vec<Vec<&str>> = shards
        .iter()
        .map(|s| s.iter().map(String::as_str).collect())
        .collect();
    let shards: Vec<&[&str]> = shards.iter().map(Vec::as_slice).collect();
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: t\ndistributed: {{ table: t_dist, endpoint: \"{}\" }}\n",
        url(child.endpoint)
    ))
    .expect("the sink config parses");
    let Timing {
        sink: clock,
        round,
        hang,
    } = timing;
    let bound = hang.unwrap_or(CHECK_TIMEOUT);
    let builder = ClickHouseSinkBuilder::new(cfg, store(&shards))
        .expect("a valid sink config")
        .with_clock(clock);
    let at_once = if gate {
        spec.replicas().min(REPLICAS_AT_ONCE.get())
    } else {
        0
    };
    child.gate(at_once);
    let (sink, figures) = measure(|_| {
        runtime.block_on(async {
            let connect = builder.connect::<Owned<IdRow>>();
            match hang {
                None => Some(connect.await),
                Some(bound) => tokio::time::timeout(bound, connect).await.ok(),
            }
        })
    });
    // Outside `measure`: a panic there waits for a sampler nothing stops.
    let sink = sink.unwrap_or_else(|| panic!("connect: no answer within {bound:?}"));
    let sink = sink.unwrap_or_else(|e| panic!("connect: {e}"));
    let connected = reading(Phase::Connect, outcome(Ok(())), figures, child);
    if phases.contains(&Phase::Connect) {
        readings.push(connected);
    }

    let parts = sink.into_parts();
    let probe = parts.probe.expect("the sink has a probe");
    let check = parts.check.expect("a `distributed` block adds a check");

    let reread = || {
        measure(|_| {
            runtime.block_on(async {
                let task = spawn("scale-reread", check());
                match tokio::time::timeout(bound, task).await {
                    Err(_) => Err(past_the_bound(bound)),
                    Ok(Err(join)) => Err(("Panic".to_owned(), join.to_string())),
                    Ok(Ok(result)) => result.map_err(|e| sink_error(&e)),
                }
            })
        })
    };

    for phase in Phase::ALL[1..].iter().filter(|p| phases.contains(p)) {
        // Setting the gate again counts each phase's arrivals from zero.
        child.gate(at_once);
        child.endpoint_mode(match phase {
            Phase::ShortReread => EndpointMode::Short,
            Phase::EndpointFailing => EndpointMode::Failing,
            _ => EndpointMode::Full,
        });
        let (result, figures) = match phase {
            Phase::Connect => unreachable!("connect runs first"),
            Phase::Probe => measure(|_| {
                runtime.block_on(async {
                    match tokio::time::timeout(bound, probe(round.clone())).await {
                        Err(_) => Err(past_the_bound(bound)),
                        Ok(result) => result.map_err(|e| sink_error(&e)),
                    }
                })
            }),
            Phase::Reread | Phase::ShortReread | Phase::EndpointFailing => reread(),
        };
        if hang.is_some() && result == Err(past_the_bound(bound)) {
            panic!("{}: no answer within {bound:?}", phase.name());
        }
        readings.push(reading(*phase, outcome(result), figures, child));
    }
    readings
}

/// `phase`'s reading, with what the server saw since the last one.
fn reading(phase: Phase, outcome: String, figures: Figures, child: &mut ClusterChild) -> Reading {
    Reading {
        phase,
        outcome,
        figures,
        counts: child.take_counts(),
    }
}

/// One cell's readings as markdown table rows, under [`TABLE_HEAD`].
pub(crate) fn table_rows(spec: ClusterSpec, readings: &[Reading]) -> String {
    let mib = |bytes: u64| format!("{:.1}", bytes as f64 / f64::from(1 << 20));
    let mut out = String::new();
    for r in readings {
        let f = &r.figures;
        let endpoint = r.counts.endpoint.requests();
        let replicas: u64 = r.counts.replicas.iter().map(|l| l.requests()).sum();
        let listings: u64 = r.counts.replicas.iter().map(|l| l.of(Kind::Clusters)).sum();
        let replica_requests = format!("{replicas} ({listings})");
        let _ = writeln!(
            out,
            "| {} | {}×{} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            spec.replicas(),
            spec.shards,
            spec.per_shard,
            spec.delay.as_millis(),
            r.phase.name(),
            r.outcome.replace('|', "\\|"),
            f.wall.as_millis(),
            f.cpu_ns
                .map_or("-".to_owned(), |ns| (ns / 1_000_000).to_string()),
            f.threads,
            mib(f.heap_bytes),
            f.resident_bytes.map_or("-".to_owned(), mib),
            r.counts.peak_in_flight,
            endpoint,
            replica_requests,
            r.counts.accepted(),
        );
    }
    out
}

/// The table's head.
pub(crate) const TABLE_HEAD: &str = "\
| replicas | shape | delay ms | phase | outcome | wall ms | cpu ms | threads | heap MiB | resident MiB | in flight | endpoint requests | replica requests (listings) | connections |
| ---: | ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
";
