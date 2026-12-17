//! Replicas that stop answering, and a clock moved past the startup bound,
//! for the crate's unit tests.

#![expect(
    clippy::disallowed_methods,
    reason = "the replica and the call under test end with the test's runtime"
)]

use spate_core::clock::{SyncClock, TestClock};
use std::future::Future;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;

/// A runtime with one worker, so a spawned call runs while the test's thread
/// waits on it.
pub(crate) fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("build a runtime")
}

/// A frozen clock, and the same clock in the form a bound takes.
pub(crate) fn frozen() -> (Arc<TestClock>, SyncClock) {
    let clock = TestClock::frozen();
    let given = SyncClock::new(Arc::clone(&clock) as _);
    (clock, given)
}

/// A replica on `127.0.0.1` that relays its first `answered` connections to
/// `mock` and holds every later one open with no answer. The mock closes a
/// connection after one request, so a connection is a request.
///
/// Returns the replica's URL, on the mock's host, and a receiver that yields once per held
/// connection.
///
/// It keeps its own accept loop, since one listener decides in accept order whether a
/// connection is relayed or held, and reports each hold.
pub(crate) fn silent_after(
    io: &Runtime,
    mock: &clickhouse::test::Mock,
    answered: usize,
) -> (String, mpsc::Receiver<()>) {
    let silent = relay(io, mock, answered);
    (silent.url, silent.held)
}

/// A replica on `127.0.0.1` in front of a mock, from [`relay`].
pub(crate) struct Relay {
    pub(crate) url: String,
    /// Yields once each relayed connection has ended, after the mock's
    /// answer was passed on.
    pub(crate) answered: mpsc::Receiver<()>,
    /// Yields once per held connection.
    pub(crate) held: mpsc::Receiver<()>,
    /// Yields once each held connection is closed by the client.
    pub(crate) closed: mpsc::Receiver<()>,
}

/// [`silent_after`], which also reports each answer passed on and each
/// held connection the client closes.
pub(crate) fn relay(io: &Runtime, mock: &clickhouse::test::Mock, answered: usize) -> Relay {
    let (mocked, port) = mock.url().rsplit_once(':').expect("a mock URL has a port");
    let upstream = format!("127.0.0.1:{port}");
    let (answering, answers) = mpsc::channel();
    let (holding, held) = mpsc::channel();
    let (closing, closed) = mpsc::channel();
    let listener = io
        .block_on(TcpListener::bind("127.0.0.1:0"))
        .expect("bind a local port");
    // The mock's host, so the client reads a relayed answer as it reads the
    // mock's own.
    let url = format!(
        "{mocked}:{}",
        listener.local_addr().expect("local address").port()
    );
    io.spawn(async move {
        for seen in 0.. {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            if seen < answered {
                let mut to = TcpStream::connect(&upstream).await.expect("reach the mock");
                let _ = tokio::io::copy_bidirectional(&mut stream, &mut to).await;
                let _ = answering.send(());
            } else {
                let _ = holding.send(());
                let closing = closing.clone();
                // Read what the client sends, and report once it closes.
                tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut stream, &mut tokio::io::sink()).await;
                    let _ = closing.send(());
                });
            }
        }
    });
    Relay {
        url,
        answered: answers,
        held,
        closed,
    }
}

/// `call`'s output, with `clock` moved by `limit` once `held` has yielded. A
/// call that ends before any request is held returns its output at once.
///
/// One move is enough: the bound reads the clock when the request is first
/// polled, which is before the replica can hold it.
pub(crate) fn past_the_bound<T: Send + 'static>(
    io: &Runtime,
    clock: &TestClock,
    limit: Duration,
    held: &mpsc::Receiver<()>,
    call: impl Future<Output = T> + Send + 'static,
) -> T {
    let (tx, done) = mpsc::channel();
    io.spawn(async move {
        let _ = tx.send(call.await);
    });
    let mut early = None;
    let mut panicked = false;
    spate_test::wait_until(spate_test::HANG, "a request is held", || {
        match done.try_recv() {
            Ok(output) => early = Some(output),
            // The task dropped its sender without sending: `call` panicked.
            Err(mpsc::TryRecvError::Disconnected) => panicked = true,
            Err(mpsc::TryRecvError::Empty) => {}
        }
        early.is_some() || panicked || held.try_recv().is_ok()
    });
    assert!(!panicked, "the call panicked before a request was held");
    if let Some(output) = early {
        return output;
    }
    clock.advance(limit);
    done.recv_timeout(spate_test::HANG)
        .expect("the call ends at the bound")
}

/// Waits for `count` signals on `signal`, each under [`spate_test::HANG`].
pub(crate) fn wait_for(signal: &mpsc::Receiver<()>, count: usize, what: &str) {
    for _ in 0..count {
        signal.recv_timeout(spate_test::HANG).expect(what);
    }
}

/// `call`'s output, with `clock` moved by `by` once each of `ready` has
/// yielded, so every answer the call waits on is in before the move.
pub(crate) fn past_once_ready<T: Send + 'static>(
    io: &Runtime,
    clock: &TestClock,
    by: Duration,
    ready: &[&mpsc::Receiver<()>],
    call: impl Future<Output = T> + Send + 'static,
) -> T {
    let (tx, done) = mpsc::channel();
    io.spawn(async move {
        let _ = tx.send(call.await);
    });
    for signal in ready {
        wait_for(signal, 1, "the call's request arrives");
    }
    clock.advance(by);
    done.recv_timeout(spate_test::HANG)
        .expect("the call ends once the clock has moved")
}

/// Runs `call` until a request to the replica is held, then drops it, as a
/// caller that gives up on a call drops it.
pub(crate) fn abandon_once_held<T: Send + 'static>(
    io: &Runtime,
    held: &mpsc::Receiver<()>,
    call: impl Future<Output = T> + Send + 'static,
) {
    let task = io.spawn(call);
    spate_test::wait_until(spate_test::HANG, "a request is held", || {
        task.is_finished() || held.try_recv().is_ok()
    });
    assert!(
        !task.is_finished(),
        "the call ended before a request was held"
    );
    task.abort();
    let _ = io.block_on(task);
}
