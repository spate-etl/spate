//! The `replicas_scale` bench's rig: its phases against a small fake
//! cluster, and the figures it reads for a phase.
//!
//! A binary of its own: it raises the descriptor limit and reads
//! process-wide figures, and its first test re-runs this binary as the
//! cluster's server.

use std::cell::Cell;
use std::io::Write as _;
use std::net::TcpStream;
use std::process::Command;
use std::sync::{Arc, Barrier, Mutex, PoisonError};
use std::time::Duration;

#[allow(dead_code, reason = "the cluster server names no row")]
#[path = "../benches/support/rows.rs"]
mod rows;

#[path = "../benches/support/frames.rs"]
mod frames;

#[path = "../benches/support/http_server.rs"]
mod http_server;

#[path = "../benches/support/replicas.rs"]
mod replicas;

use http_server::{ClusterChild, ClusterSpec, Kind, SERVER_ENV, descriptors_for, serve_cluster};
use replicas::{Phase, Sampler, Timing, measure, run_phases, sink_runtime};

use spate_core::clock::{SyncClock, TestClock, tokio::TestClock as IoTestClock};
use spate_core::sink::ProbeRound;
use spate_test::HANG;

#[global_allocator]
static ALLOC: spate_test_support::alloc::HighWater = spate_test_support::alloc::HighWater;

/// Held by each test: under `cargo test` they share the process, and each
/// reads its figures.
static PROCESS: Mutex<()> = Mutex::new(());

const MIB: usize = 1 << 20;

/// Each phase runs to its expected outcome against a 2×2 cluster, asking
/// each listener what the sink's code asks of it.
#[test]
fn the_phases_run_against_a_cluster() {
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let spec = ClusterSpec {
        shards: 2,
        per_shard: 2,
        delay: Duration::ZERO,
    };
    let Some(readings) = phases_against("the_phases_run_against_a_cluster", spec, &Phase::ALL)
    else {
        return;
    };

    let outcomes: Vec<(&str, &str)> = readings
        .iter()
        .map(|r| {
            (
                r.phase.name(),
                r.outcome.split(':').next().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            ("connect", "ok"),
            ("probe", "ok"),
            ("re-read", "ok"),
            ("short", "Retryable"),
            ("failing", "Retryable"),
        ],
        "{readings:#?}"
    );

    // What each listener is asked, phase by phase. The endpoint answers the
    // table's engine (`engine_args`), the cluster's weights (`weights`) and
    // the key's column types (`key_args`). At `connect` each replica answers
    // its schema (`schema::validate`), the settings check (`check_settings`)
    // and its cluster listing (`ask_at_once`), each stage asking all four at
    // once. The probe asks each replica `SELECT 1`, all four at once
    // (`endpoint_probe`). A re-read asks each replica for its listing alone,
    // all four at once: in full, when the endpoint lists fewer shards
    // (`short`), and when the endpoint fails (`moved_without_endpoint`),
    // which stops after the engine read.
    let endpoint_reads = kinds(&[(Kind::Tables, 1), (Kind::Clusters, 1), (Kind::Columns, 1)]);
    let expected = [
        (
            endpoint_reads,
            kinds(&[(Kind::Columns, 1), (Kind::Select1, 1), (Kind::Clusters, 1)]),
            4,
        ),
        (kinds(&[]), kinds(&[(Kind::Select1, 1)]), 4),
        (endpoint_reads, kinds(&[(Kind::Clusters, 1)]), 4),
        (
            kinds(&[(Kind::Tables, 1), (Kind::Clusters, 1)]),
            kinds(&[(Kind::Clusters, 1)]),
            4,
        ),
        (
            kinds(&[(Kind::Tables, 1)]),
            kinds(&[(Kind::Clusters, 1)]),
            4,
        ),
    ];
    for (r, (endpoint, replica, in_flight)) in readings.iter().zip(expected) {
        let name = r.phase.name();
        assert_eq!(r.counts.endpoint.by_kind, endpoint, "{name}: the endpoint");
        let each: Vec<[u64; 5]> = r.counts.replicas.iter().map(|l| l.by_kind).collect();
        assert_eq!(each, vec![replica; spec.replicas()], "{name}: each replica");
        // The gate holds each kind's listings, probes and settings checks
        // until all four have arrived, so each phase's peak is a count.
        assert_eq!(r.counts.peak_in_flight, in_flight, "{name}: in flight");
    }
    // The probe's clients are apart from the insert clients `connect` used.
    let probe = &readings[1].counts;
    let accepted: Vec<u64> = probe.replicas.iter().map(|l| l.accepted).collect();
    assert_eq!(
        accepted,
        vec![1; spec.replicas()],
        "a fresh connection each"
    );
    assert_eq!(replicas::url(8123), "http://localhost:8123", "a host name");
    // Both failing phases' errors run past the cut.
    for r in &readings[3..] {
        let (_, text) = r.outcome.split_once(": ").expect("a class and a text");
        assert_eq!(
            text.chars().count(),
            replicas::SHOWN_CHARS + 1,
            "the text cut, then `…`: {}",
            r.outcome
        );
    }
}

/// No phase asks more than 32 replicas at once. The gate holds each kind
/// until 32 have arrived, and an answer takes 40 ms, so a phase that asks
/// more at once would show more in flight.
#[test]
fn no_phase_asks_more_than_32_replicas_at_once() {
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let spec = ClusterSpec {
        shards: 40,
        per_shard: 1,
        delay: Duration::from_millis(40),
    };
    let Some(readings) = phases_against(
        "no_phase_asks_more_than_32_replicas_at_once",
        spec,
        &Phase::ALL,
    ) else {
        return;
    };
    let seen: Vec<(&str, &str, usize)> = readings
        .iter()
        .map(|r| {
            (
                r.phase.name(),
                r.outcome.split(':').next().unwrap_or_default(),
                r.counts.peak_in_flight,
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("connect", "ok", 32),
            ("probe", "ok", 32),
            ("re-read", "ok", 32),
            ("short", "Retryable", 32),
            ("failing", "Retryable", 32),
        ],
        "{readings:#?}"
    );
}

/// Each replica's cluster listing asks to close its connection once
/// answered, on every phase that sends one. No other request does: the
/// endpoint's reads, the schema reads, the settings checks and the probes
/// keep theirs.
#[test]
fn only_replica_listings_close_their_connection() {
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let spec = ClusterSpec {
        shards: 2,
        per_shard: 2,
        delay: Duration::ZERO,
    };
    let Some(readings) = phases_against(
        "only_replica_listings_close_their_connection",
        spec,
        &Phase::ALL,
    ) else {
        return;
    };
    let mut closed = 0;
    for r in &readings {
        let name = r.phase.name();
        assert_eq!(r.counts.endpoint.closing, [0; 5], "{name}: the endpoint");
        for (i, replica) in r.counts.replicas.iter().enumerate() {
            let listings = replica.of(Kind::Clusters);
            assert_eq!(
                replica.closing,
                kinds(&[(Kind::Clusters, listings)]),
                "{name}: replica {i}"
            );
            closed += listings;
        }
    }
    // `connect`, the re-read, the short round and the round without the
    // endpoint each ask all four replicas once.
    assert_eq!(closed, 16, "listings that asked to close");
}

/// No phase keeps a replica's listing past its request's task. Each of 600
/// replicas lists all 600 rows, so a phase that kept them would hold 600
/// listings where the cap has at most 32 in flight. The probe does not run:
/// it would leave the re-read an idle connection per replica to reuse and
/// close, which frees about as much as a kept listing holds.
#[test]
fn a_round_keeps_no_listing_past_its_task() {
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let spec = ClusterSpec {
        shards: 600,
        per_shard: 1,
        delay: Duration::ZERO,
    };
    let phases = [Phase::Connect, Phase::Reread, Phase::EndpointFailing];
    let Some(readings) = phases_against("a_round_keeps_no_listing_past_its_task", spec, &phases)
    else {
        return;
    };
    // Each bound sits between the heap with every listing folded in its task
    // and the heap with one phase's listings kept to its end: `connect` about
    // 18 and 41 MiB, where its idle insert connections take most of the
    // first, the re-read 2.1 and 41 MiB, and the round without the endpoint
    // 2.0 and 40 MiB.
    for (phase, bound) in [
        ("connect", 28 * MIB),
        ("re-read", 8 * MIB),
        ("failing", 8 * MIB),
    ] {
        let reading = readings
            .iter()
            .find(|r| r.phase.name() == phase)
            .expect("every phase ran");
        let heap = usize::try_from(reading.figures.heap_bytes).expect("a heap figure");
        assert!(
            heap < bound,
            "{phase}: {heap} bytes of heap, {bound} at most"
        );
    }
}

/// A request the client drops while the server holds its answer leaves
/// nothing in flight, as when the probe or a re-read ends at its bound. The
/// gate holds the listing, so the request is dropped while held.
#[test]
fn a_dropped_request_leaves_nothing_in_flight() {
    if let Ok(spec) = std::env::var(SERVER_ENV) {
        serve_cluster(&spec);
        return;
    }
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let spec = ClusterSpec {
        shards: 1,
        per_shard: 1,
        delay: Duration::ZERO,
    };
    let mut server = Command::new(std::env::current_exe().expect("this test's path"));
    server.args([
        "a_dropped_request_leaves_nothing_in_flight",
        "--exact",
        "--nocapture",
    ]);
    let mut child = ClusterChild::spawn(server, spec);
    child.gate(2);
    let sql = "SELECT shard_num FROM system.clusters WHERE cluster = 'prod'";
    let request = format!(
        "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-length: {}\r\n\r\n{sql}",
        sql.len()
    );
    let mut held = TcpStream::connect(("127.0.0.1", child.replicas[0])).expect("a connection");
    held.write_all(request.as_bytes())
        .expect("the request is sent");
    child.wait_in_flight(1);
    drop(held);
    child.wait_in_flight(0);
    let status = child.close();
    assert!(status.success(), "the server exits cleanly: {status}");
}

/// Each figure covers its own phase: a phase that freed 64 MiB leaves
/// nothing in the next, which holds 40 MiB and three parked threads.
///
/// Both blocks are above glibc's largest mmap threshold, 32 MiB, so each
/// free returns its pages and the resident figure falls before the phase
/// ends. The resident check then tells the phase's peak from its end.
#[test]
fn the_figures_belong_to_one_phase() {
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    measure(|_| drop(std::hint::black_box(touched(64 * MIB))));
    let ((), figures) = measure(|sampler| {
        let held = touched(40 * MIB);
        let started = Arc::new(Barrier::new(4));
        let release = Arc::new(Barrier::new(4));
        let parked: Vec<_> = (0..3)
            .map(|_| {
                let (started, release) = (Arc::clone(&started), Arc::clone(&release));
                spate_core::task::spawn_thread("parked", move || {
                    started.wait();
                    release.wait();
                })
                .expect("a parked thread starts")
            })
            .collect();
        started.wait();
        sampler.wait_for_reading();
        release.wait();
        for thread in parked {
            thread.join().expect("a parked thread ends");
        }
        drop(std::hint::black_box(held));
    });
    let heap = usize::try_from(figures.heap_bytes).expect("a heap figure");
    assert!(
        (40 * MIB..41 * MIB).contains(&heap),
        "the heap figure is the 40 MiB phase's alone: {heap}"
    );
    assert_eq!(figures.threads, 3, "three threads above the phase's start");
    if cfg!(any(target_os = "linux", target_os = "android")) {
        let resident = figures.resident_bytes.expect("a resident figure");
        assert!(
            resident >= 36 * MIB as u64,
            "the 40 MiB touched is resident: {resident}"
        );
    }
}

/// Stopping the sampler returns only once its joined thread has left the
/// thread count: a check that answers "still counted" three times is asked a
/// fourth time, and `stop_with` returns on that answer.
#[test]
fn stopping_the_sampler_waits_until_its_thread_leaves_the_count() {
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let asked = Cell::new(0);
    Sampler::start().stop_with(|_| {
        asked.set(asked.get() + 1);
        Ok(asked.get() <= 3)
    });
    assert_eq!(
        asked.get(),
        4,
        "the check is asked until it answers that the thread has gone"
    );
}

/// `phases` against a fake cluster of `spec`, gated as the bench gates it,
/// with this binary re-run as `test` for the cluster's server. `None` in that
/// server's process, which serves until the test is done with it.
fn phases_against(
    test: &str,
    spec: ClusterSpec,
    phases: &[Phase],
) -> Option<Vec<replicas::Reading>> {
    if let Ok(spec) = std::env::var(SERVER_ENV) {
        serve_cluster(&spec);
        return None;
    }
    spate_test_support::descriptors::raise_to(descriptors_for(spec.replicas()))
        .expect("the test's descriptor limit");
    let mut server = Command::new(std::env::current_exe().expect("this test's path"));
    server.args([test, "--exact", "--nocapture"]);
    let mut child = ClusterChild::spawn(server, spec);
    let runtime = sink_runtime();
    // The sink's own bounds never pass, so a slow runner fails no phase.
    let timing = Timing {
        sink: SyncClock::new(TestClock::frozen()),
        round: ProbeRound::unreported().with_io_clock(IoTestClock::frozen()),
        hang: Some(HANG),
    };
    let readings = run_phases(&runtime, &mut child, spec, phases, true, timing);
    drop(runtime);
    let status = child.close();
    assert!(status.success(), "the server exits cleanly: {status}");
    Some(readings)
}

/// Request counts by kind, in `Kind::ALL` order, from `(kind, count)` pairs.
fn kinds(counts: &[(Kind, u64)]) -> [u64; 5] {
    let mut by_kind = [0; 5];
    for &(kind, n) in counts {
        by_kind[kind.index()] = n;
    }
    by_kind
}

/// `bytes` of heap with every page written, so each page is resident.
fn touched(bytes: usize) -> Vec<u8> {
    let mut v = vec![0u8; bytes];
    for byte in v.iter_mut().step_by(4096) {
        *byte = 1;
    }
    std::hint::black_box(v)
}
