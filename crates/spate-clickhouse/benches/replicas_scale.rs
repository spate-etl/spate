//! What `connect`, the readiness probe and the placement re-read cost a
//! ClickHouse sink as its cluster grows: 10, 100 and 1000 replicas with one
//! per shard, and 12, 102 and 1002 with three per shard.
//!
//! Each cell starts a fake cluster in a child process: one loopback listener
//! per replica and one for the `distributed` block's endpoint, answering the
//! sink's queries as a ClickHouse server does. The sink then runs each phase
//! once, back to back, on a runtime shaped like the pipeline's IO runtime,
//! which here keeps its idle blocking-pool threads:
//!
//! - `connect`: `ClickHouseSinkBuilder::connect` with a `distributed` block,
//!   which asks every replica for its schema, then the settings check, then
//!   its cluster listing, up to `REPLICAS_AT_ONCE` at a time for each;
//! - `probe`: the readiness probe, which asks every replica `SELECT 1`, up
//!   to `REPLICAS_AT_ONCE` at a time, bounded at `CHECK_TIMEOUT` as the
//!   pipeline bounds it;
//! - `re-read`: the placement check, spawned and bounded as the runtime runs
//!   it, which asks every replica for the cluster listing, up to
//!   `REPLICAS_AT_ONCE` at a time;
//! - `short`: the re-read when the endpoint lists one shard fewer than the
//!   replicas, which asks the replicas how many shards they list, up to
//!   `REPLICAS_AT_ONCE` at a time;
//! - `failing`: the re-read when the endpoint answers `503`, which asks
//!   every replica for its own listing, up to `REPLICAS_AT_ONCE` at a time.
//!
//! # Reading these numbers
//!
//! Every figure is the sink's process: the server's threads and memory are
//! in the child.
//!
//! - `wall ms` is one run, on a shared machine: read it as a shape across 10,
//!   100 and 1000.
//! - `threads` is the most threads alive at once above the count before the
//!   phase, and `resident MiB` the most resident memory above the figure
//!   before it. Both are sampled every millisecond, so a peak shorter than
//!   that can be missed.
//! - `heap MiB` is the most live heap above the figure before the phase,
//!   counted at every allocation.
//! - `in flight` is the most replica requests the server held at once, and
//!   `replica requests (listings)` counts every request to a replica with the
//!   cluster listings among them. `connections` counts the TCP connections
//!   every listener accepted.
//! - `delay ms` is how long every answer waits, standing in for the network
//!   and the server. Loopback TCP connects take no time, and the URLs are
//!   plain HTTP, so connect round trips and TLS handshakes are not in the
//!   figures.
//!
//! A phase that ends at its bound is a reading too: its outcome shows the
//! error.
//!
//! Run: `cargo bench -p spate-clickhouse --bench replicas_scale --locked`,
//! with `--replicas 10,100`, `--per-shard 1`, `--delay-ms 0` or
//! `--phase probe,re-read` to narrow the sweep. Each takes a comma list.

use std::io::Write as _;
use std::process::Command;
use std::time::Duration;

#[allow(dead_code, reason = "the cluster server names no row")]
#[path = "support/rows.rs"]
mod rows;

#[path = "support/frames.rs"]
mod frames;

#[path = "support/http_server.rs"]
mod http_server;

#[path = "support/replicas.rs"]
mod replicas;

use http_server::{ClusterChild, ClusterSpec, SERVER_ENV, descriptors_for, serve_cluster};
use replicas::{Phase, TABLE_HEAD, Timing, run_phases, sink_runtime, table_rows};

#[global_allocator]
static ALLOC: spate_test_support::alloc::HighWater = spate_test_support::alloc::HighWater;

/// The sweep, narrowed by the command line.
struct Sweep {
    replicas: Vec<usize>,
    per_shard: Vec<usize>,
    delays: Vec<u64>,
    phases: Vec<Phase>,
}

impl Sweep {
    fn from_args() -> Sweep {
        let mut sweep = Sweep {
            replicas: vec![10, 100, 1000],
            per_shard: vec![1, 3],
            delays: vec![0, 40],
            phases: Phase::ALL.to_vec(),
        };
        let mut args = std::env::args().skip(1);
        while let Some(flag) = args.next() {
            if flag == "--bench" {
                continue;
            }
            let value = args
                .next()
                .unwrap_or_else(|| panic!("{flag} takes a value"));
            let numbers = || -> Vec<u64> {
                value
                    .split(',')
                    .map(|n| n.parse().unwrap_or_else(|_| panic!("{flag}: {n}")))
                    .collect()
            };
            let counts = || numbers().into_iter().map(|n| n as usize).collect();
            match flag.as_str() {
                "--replicas" => sweep.replicas = counts(),
                "--per-shard" => sweep.per_shard = counts(),
                "--delay-ms" => sweep.delays = numbers(),
                "--phase" => {
                    sweep.phases = value
                        .split(',')
                        .map(|p| Phase::named(p).unwrap_or_else(|| panic!("--phase: {p}")))
                        .collect();
                }
                _ => panic!("an unknown flag: {flag}"),
            }
        }
        sweep
    }

    /// Every cell, in the order they run.
    fn cells(&self) -> Vec<ClusterSpec> {
        let mut cells = Vec::new();
        for &replicas in &self.replicas {
            for &per_shard in &self.per_shard {
                for &delay in &self.delays {
                    cells.push(ClusterSpec {
                        shards: replicas.div_ceil(per_shard),
                        per_shard,
                        delay: Duration::from_millis(delay),
                    });
                }
            }
        }
        cells
    }
}

fn main() {
    if let Ok(spec) = std::env::var(SERVER_ENV) {
        serve_cluster(&spec);
        return;
    }
    let sweep = Sweep::from_args();
    let cells = sweep.cells();
    let largest = cells.iter().map(ClusterSpec::replicas).max().unwrap_or(0);
    spate_test_support::descriptors::raise_to(descriptors_for(largest))
        .expect("the bench's descriptor limit");
    let exe = std::env::current_exe().expect("this bench's path");
    let mut out = std::io::stdout().lock();
    out.write_all(TABLE_HEAD.as_bytes())
        .expect("write the table");
    for spec in cells {
        let mut child = ClusterChild::spawn(Command::new(&exe), spec);
        let runtime = sink_runtime();
        let readings = run_phases(
            &runtime,
            &mut child,
            spec,
            &sweep.phases,
            false,
            Timing::pipeline(),
        );
        drop(runtime);
        out.write_all(table_rows(spec, &readings).as_bytes())
            .expect("write the table");
        out.flush().expect("write the table");
    }
}
