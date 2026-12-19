//! The `replicas_scale` bench's rig: its phases against a small fake
//! cluster, and the figures it reads for a phase.
//!
//! A binary of its own: it raises the descriptor limit and reads
//! process-wide figures, and its first test re-runs this binary as the
//! cluster's server.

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
use replicas::{Phase, measure, run_phases, sink_runtime};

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
    if let Ok(spec) = std::env::var(SERVER_ENV) {
        serve_cluster(&spec);
        return;
    }
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let spec = ClusterSpec {
        shards: 2,
        per_shard: 2,
        delay: Duration::ZERO,
    };
    spate_test_support::descriptors::raise_to(descriptors_for(spec.replicas()))
        .expect("the test's descriptor limit");
    let mut server = Command::new(std::env::current_exe().expect("this test's path"));
    server.args(["the_phases_run_against_a_cluster", "--exact", "--nocapture"]);
    let mut child = ClusterChild::spawn(server, spec);
    let runtime = sink_runtime();
    let readings = run_phases(&runtime, &mut child, spec, &Phase::ALL, true);
    drop(runtime);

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

    let status = child.close();
    assert!(status.success(), "the server exits cleanly: {status}");
}

/// No phase asks more than 32 replicas at once. The gate holds each kind
/// until 32 have arrived, and an answer takes 40 ms, so a phase that asks
/// more at once would show more in flight.
#[test]
fn no_phase_asks_more_than_32_replicas_at_once() {
    if let Ok(spec) = std::env::var(SERVER_ENV) {
        serve_cluster(&spec);
        return;
    }
    let _process = PROCESS.lock().unwrap_or_else(PoisonError::into_inner);
    let spec = ClusterSpec {
        shards: 40,
        per_shard: 1,
        delay: Duration::from_millis(40),
    };
    spate_test_support::descriptors::raise_to(descriptors_for(spec.replicas()))
        .expect("the test's descriptor limit");
    let mut server = Command::new(std::env::current_exe().expect("this test's path"));
    server.args([
        "no_phase_asks_more_than_32_replicas_at_once",
        "--exact",
        "--nocapture",
    ]);
    let mut child = ClusterChild::spawn(server, spec);
    let runtime = sink_runtime();
    let readings = run_phases(&runtime, &mut child, spec, &Phase::ALL, true);
    drop(runtime);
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
    let status = child.close();
    assert!(status.success(), "the server exits cleanly: {status}");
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
