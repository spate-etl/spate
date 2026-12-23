//! Assertions over what a component logged.
//!
//! [`LogCapture`] is a writer a `tracing` subscriber can be pointed at, and
//! waits on what it has captured. [`capture_logs`] and [`show_logs`] install
//! one around a call, scoped to the calling thread, and
//! [`LogCapture::during`] does the same for a capture the test reads while
//! the call runs. [`LogCapture::install_global`] installs one for the whole
//! process.

use crate::run::{hung, poll_until};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tracing::Level;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt::writer::MakeWriterExt;
use tracing_subscriber::fmt::{MakeWriter, TestWriter};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Everything the subscriber holding it has formatted.
#[derive(Clone, Debug, Default)]
pub struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl LogCapture {
    /// An empty capture.
    pub fn new() -> LogCapture {
        LogCapture::default()
    }

    /// Install a subscriber at `level` as the process's global default,
    /// writing to a new capture, and return the capture.
    ///
    /// Every thread without a subscriber of its own logs to it, including
    /// threads a client library starts. The lines are formatted as
    /// [`capture_logs`] formats them, and go to the capture only.
    ///
    /// # Panics
    ///
    /// When a global subscriber is already installed, or when
    /// `tracing-subscriber`'s `tracing-log` feature is on and a `log` logger
    /// is already set. A process has one global subscriber, so a test that
    /// calls this needs a binary of its own.
    pub fn install_global(level: Level) -> LogCapture {
        let capture = LogCapture::new();
        formatter(level, capture.clone())
            .try_init()
            .unwrap_or_else(|e| {
                panic!(
                    "could not install the global log capture (one per process: \
                     give the test a binary of its own): {e}"
                )
            });
        capture
    }

    /// Run `f` under a subscriber at `level` writing to this capture, and
    /// return what `f` returns.
    ///
    /// The capture can be read from any thread while `f` runs, so a test can
    /// wait on a line before `f` ends. The lines are formatted as
    /// [`capture_logs`] formats them and reach the test harness as well.
    ///
    /// The subscriber is scoped to the calling thread. Threads that
    /// [`spawn_thread`](spate_core::task::spawn_thread) starts inside `f` log
    /// to it too; any other thread does not.
    pub fn during<R>(&self, level: Level, f: impl FnOnce() -> R) -> R {
        under_subscriber(level, self.clone().and(TestWriter::default()), f)
    }

    /// The lines formatted so far.
    ///
    /// Panics if a subscriber panicked mid-write and poisoned the buffer.
    pub fn lines(&self) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().expect("capture"))
            .lines()
            .map(str::to_string)
            .collect()
    }

    /// Poll `check` until it returns a value, on the cadence of
    /// [`wait_until`](crate::wait_until).
    ///
    /// `timeout` catches a hang and never decides a result, as in
    /// [`wait_until`](crate::wait_until): pass [`HANG`](crate::HANG).
    ///
    /// # Panics
    ///
    /// When `timeout` passes first, saying the test hung waiting for `what`
    /// and carrying every line captured so far.
    #[track_caller]
    pub fn wait_for<T>(
        &self,
        timeout: Duration,
        what: &str,
        check: impl FnMut() -> Option<T>,
    ) -> T {
        // A closure here would be the panic's location in place of the caller.
        let Some(value) = poll_until(timeout, check) else {
            panic!(
                "{}\n--- captured ---\n{}",
                hung(timeout, what),
                self.lines().join("\n")
            )
        };
        value
    }

    /// The first captured line containing `needle`, waiting up to `timeout`
    /// for one to arrive.
    ///
    /// # Panics
    ///
    /// When `timeout` passes first, as [`wait_for`](Self::wait_for) does.
    #[track_caller]
    pub fn wait_for_line(&self, timeout: Duration, needle: &str) -> String {
        self.wait_for(timeout, &format!("a line containing {needle:?}"), || {
            self.lines().into_iter().find(|l| l.contains(needle))
        })
    }
}

impl std::io::Write for LogCapture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("capture").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogCapture {
    type Writer = LogCapture;

    fn make_writer(&'a self) -> LogCapture {
        self.clone()
    }
}

/// Run `f` under a subscriber at `level` and return the lines it formatted.
///
/// The lines reach the test harness as well, so a panic inside `f` carries the
/// log around it. The subscriber is scoped to the calling thread, because
/// `cargo test` shares one process across a binary.
pub fn capture_logs(level: Level, f: impl FnOnce()) -> Vec<String> {
    let capture = LogCapture::new();
    capture.during(level, f);
    capture.lines()
}

/// Run `f` under a subscriber at `level` writing to the test harness.
///
/// The harness prints those lines when the test fails, so a panic inside `f`
/// carries the log around it. The subscriber is scoped to the calling thread,
/// because `cargo test` shares one process across a binary.
pub fn show_logs(level: Level, f: impl FnOnce()) {
    under_subscriber(level, TestWriter::default(), f);
}

/// A second registered dispatcher, so that tracing-core asks every live
/// subscriber about a new callsite.
static BYSTANDER: LazyLock<tracing::Dispatch> =
    LazyLock::new(|| tracing::Dispatch::new(tracing_subscriber::registry().with(LevelFilter::OFF)));

/// The subscriber every helper here installs: lines at `level` and above,
/// without the time, written to `writer`.
fn formatter<W>(level: Level, writer: W) -> impl tracing::Subscriber + Send + Sync + 'static
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .with_writer(writer)
        .with_max_level(level)
        .without_time()
        // Another crate in the build can turn on `tracing-subscriber`'s
        // `ansi` feature, which colours every line by default.
        .with_ansi(false)
        .finish()
}

fn under_subscriber<W, R>(level: Level, writer: W, f: impl FnOnce() -> R) -> R
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    let subscriber = formatter(level, writer);
    LazyLock::force(&BYSTANDER);
    tracing::subscriber::with_default(subscriber, f)
}

#[expect(
    clippy::disallowed_methods,
    reason = "each test joins its thread at once"
)]
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn wait_for_line_returns_the_matching_line() {
        let mut capture = LogCapture::new();
        capture.write_all(b"starting\nready at 1\n").unwrap();
        assert_eq!(
            capture.wait_for_line(Duration::from_secs(1), "ready"),
            "ready at 1"
        );
    }

    /// A wait past what `Instant` can represent returns a value already
    /// there. Regression for #1844.
    #[test]
    fn wait_for_takes_a_bound_past_the_clock_range() {
        let mut capture = LogCapture::new();
        capture.write_all(b"ready at 1\n").unwrap();
        assert_eq!(capture.wait_for_line(Duration::MAX, "ready"), "ready at 1");
    }

    /// A wait that reaches its bound says the test hung, naming what it
    /// waited for, and carries every line captured so far.
    #[test]
    #[should_panic(
        expected = "hung after 20ms waiting for: a line containing \"ready\"\n--- captured ---\nstarting"
    )]
    fn a_timeout_panics_with_the_capture() {
        let mut capture = LogCapture::new();
        capture.write_all(b"starting\n").unwrap();
        capture.wait_for_line(Duration::from_millis(20), "ready");
    }

    fn hit(from: &str) {
        tracing::warn!(from, "callsite hit");
    }

    fn warn_enabled() -> bool {
        tracing::enabled!(Level::WARN)
    }

    /// An event on the calling thread is captured after a thread with no
    /// subscriber reached its callsite first. Regression for #838.
    #[test]
    fn an_event_is_captured_after_a_bare_thread_reached_its_callsite_first() {
        let lines = capture_logs(Level::WARN, || {
            std::thread::spawn(|| hit("other")).join().unwrap();
            hit("caller");
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("caller"), "{lines:?}");
        assert!(!lines[0].contains("other"), "{lines:?}");
    }

    /// `show_logs` enables a callsite on the calling thread after a thread
    /// with no subscriber reached it first. Regression for #838.
    #[test]
    fn show_logs_enables_a_callsite_a_bare_thread_reached_first() {
        let mut seen = None;
        show_logs(Level::WARN, || {
            assert!(!std::thread::spawn(warn_enabled).join().unwrap());
            seen = Some(warn_enabled());
        });
        assert_eq!(seen, Some(true));
    }

    /// Lines at the level given are readable while `f` still runs, and
    /// `during` returns what `f` returns.
    #[test]
    fn during_lets_a_test_read_a_line_while_f_runs() {
        let capture = LogCapture::new();
        let read = capture.during(Level::WARN, || {
            tracing::warn!(at = 1, "mid-run");
            tracing::info!("below the level");
            capture.lines()
        });
        assert_eq!(
            read,
            vec![" WARN spate_test::logs::tests: mid-run at=1".to_owned()]
        );
    }

    /// The bystander dispatcher enables no level.
    #[test]
    fn the_bystander_enables_no_level() {
        use tracing::Subscriber as _;
        use tracing_subscriber::{Registry, layer::Layered};
        let s = BYSTANDER
            .downcast_ref::<Layered<LevelFilter, Registry>>()
            .expect("bystander type");
        assert_eq!(s.max_level_hint(), Some(LevelFilter::OFF));
    }
}
