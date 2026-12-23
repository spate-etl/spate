//! While `accept` keeps failing, the admin server waits between attempts, and
//! a shutdown ends it without waiting out the pause.
//!
//! One test in its own binary: it lowers the process's descriptor limit and
//! installs a process-wide subscriber, and `cargo test` shares one process
//! across a binary.
#![cfg(all(unix, not(loom)))]

mod common;

use std::sync::{Arc, mpsc};
use std::time::Duration;

use common::descriptors;
use spate_core::admin::{AdminServer, HealthState, HealthThresholds};
use spate_core::clock::tokio::{Clock as _, TestClock};
use spate_test::{HANG, LogCapture, yield_until};
use tokio::sync::watch;

/// The pause between failed accepts that the user guide states.
const ACCEPT_BACKOFF: Duration = Duration::from_secs(1);

/// The line the server writes for each failed accept.
const FAILED: &str = "admin accept failed";

/// More failed accepts than the test can see from a server that pauses
/// between them: a count past this is a server retrying at once.
const RUNAWAY: usize = 1000;

fn failures(logs: &LogCapture) -> usize {
    logs.lines().iter().filter(|l| l.contains(FAILED)).count()
}

/// Waits until `n` failed accepts are logged.
async fn wait_for_failures(logs: &LogCapture, n: usize) {
    yield_until(HANG, "a failed accept is logged", || failures(logs) >= n).await;
}

#[test]
fn a_failing_accept_pauses_and_hears_shutdown() {
    let logs = LogCapture::install_global(tracing::Level::DEBUG);
    let watched = logs.clone();
    let (done_tx, done_rx) = mpsc::channel();
    // A server that retries at once can keep the test's own task from running,
    // and its waits with it. The test runs on a thread of its own and this one
    // watches for that.
    #[expect(
        clippy::disallowed_methods,
        reason = "joined below, after the watch loop sees the test end"
    )]
    let test = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let health = HealthState::new(0, HealthThresholds::default());
            let clock = TestClock::frozen();
            let started = clock.now();
            let server = AdminServer::bind("127.0.0.1:0".parse().expect("addr"), None, health)
                .await
                .expect("bind")
                .with_io_clock(Arc::clone(&clock) as _);
            let addr = server.local_addr();
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            #[expect(
                clippy::disallowed_methods,
                reason = "the test awaits the server task before it returns"
            )]
            let running = tokio::spawn(server.run(shutdown_rx));

            // Each client takes the last descriptor, so the server's accept of
            // it fails. Some kernels drop the pending connection with the
            // failure, so each attempt gets a client of its own.
            let mut full = descriptors::fill();
            full.take_last();
            let first_client = tokio::net::TcpStream::connect(addr).await.expect("connect");
            wait_for_failures(&logs, 1).await;
            drop(first_client);
            let retry = started + ACCEPT_BACKOFF;
            yield_until(HANG, "the server to pause before it retries", || {
                clock.has_slept_until(retry)
            })
            .await;
            assert_eq!(failures(&logs), 1, "the server retried before its pause");
            let _second_client = tokio::net::TcpStream::connect(addr).await.expect("connect");
            clock.advance(ACCEPT_BACKOFF);
            wait_for_failures(&logs, 2).await;

            // The server is in its next pause, on a clock that stays still, so
            // only the shutdown can end it.
            yield_until(HANG, "the server to pause again", || {
                clock.has_slept_until(retry + ACCEPT_BACKOFF)
            })
            .await;
            shutdown_tx.send(true).expect("signal shutdown");
            tokio::time::timeout(HANG, running)
                .await
                .expect("the shutdown ends the pause")
                .expect("the server task joins");
            full.release();
        });
        let _ = done_tx.send(());
    });
    spate_test::wait_until(HANG, "the test thread ends", || {
        let seen = failures(&watched);
        assert!(
            seen < RUNAWAY,
            "{seen} failed accepts with no pause between them"
        );
        !matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty))
    });
    if let Err(panic) = test.join() {
        std::panic::resume_unwind(panic);
    }
}
