//! Supplies the time to code that depends on it, so a test can control the
//! clock.
//!
//! Code whose behaviour depends on time reads it from an injected clock:
//! [`Clock`] on OS threads, and [`tokio::Clock`] on the tokio runtime, whose
//! deadlines run on the tokio timer. A read that must stay on the real clock
//! names [`SystemClock`] at the site and says why. A duration that is only
//! measured goes through the `Stopwatch` of the clock module the code reads,
//! [`Stopwatch`] or [`tokio::Stopwatch`], and a wall-clock timestamp through
//! [`wall_now`].
//!
//! The workspace's `clippy.toml` bans the direct reads these replace, such as
//! [`Instant::now`].

pub mod tokio;

#[cfg(any(test, feature = "testing"))]
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant, SystemTime};

/// A monotonic time source.
pub trait Clock {
    /// Current monotonic instant.
    fn now(&self) -> Instant;
}

/// A clock shared by the types that hold one.
///
/// `RefUnwindSafe`, so a public type holding it stays `UnwindSafe` and
/// `RefUnwindSafe`.
#[cfg(not(loom))]
pub type SharedClock = std::sync::Arc<dyn Clock + Send + Sync + std::panic::RefUnwindSafe>;

/// A [`SharedClock`] that implements `Debug`, which [`Clock`] does not
/// require, so a type that holds one can derive it.
#[cfg(not(loom))]
#[derive(Clone)]
pub struct SyncClock(SharedClock);

#[cfg(not(loom))]
impl SyncClock {
    /// Holds `clock`.
    #[must_use]
    pub fn new(clock: SharedClock) -> Self {
        SyncClock(clock)
    }

    /// Holds the production clock, [`SystemClock`].
    #[must_use]
    pub fn system() -> Self {
        SyncClock(std::sync::Arc::new(SystemClock))
    }
}

#[cfg(not(loom))]
impl std::ops::Deref for SyncClock {
    type Target = dyn Clock + Send + Sync + std::panic::RefUnwindSafe;

    fn deref(&self) -> &Self::Target {
        &*self.0
    }
}

#[cfg(not(loom))]
impl Clock for SyncClock {
    #[inline]
    fn now(&self) -> Instant {
        self.0.now()
    }
}

#[cfg(not(loom))]
impl std::fmt::Debug for SyncClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SyncClock")
    }
}

/// The production clock, over [`Instant::now`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    #[inline]
    #[expect(
        clippy::disallowed_methods,
        reason = "the system clock, which every other real read goes through"
    )]
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Measures how far a [`Clock`] moves between two reads.
///
/// It exposes no [`Instant`], so a measurement cannot feed a deadline. Pass
/// the same clock to [`start`](Self::start) and [`elapsed`](Self::elapsed).
#[derive(Clone, Copy, Debug)]
pub struct Stopwatch {
    started: Instant,
}

impl Stopwatch {
    /// Starts measuring at `clock`'s current instant.
    #[inline]
    #[must_use]
    pub fn start<C: Clock + ?Sized>(clock: &C) -> Self {
        Self {
            started: clock.now(),
        }
    }

    /// Time `clock` has moved since [`start`](Self::start), zero if it reads
    /// earlier.
    #[inline]
    #[must_use]
    pub fn elapsed<C: Clock + ?Sized>(&self, clock: &C) -> Duration {
        clock.now().saturating_duration_since(self.started)
    }
}

/// The system's wall-clock time.
///
/// For timestamps and identifiers only: wall-clock time can step backwards,
/// so it never feeds a deadline.
#[must_use]
#[expect(
    clippy::disallowed_methods,
    reason = "the wall clock, which every other timestamp goes through"
)]
pub fn wall_now() -> SystemTime {
    SystemTime::now()
}

/// The longest span [`deadline_after`] adds to a clock reading: a year as a
/// config file writes it, `1y`, which is 365.25 days. A reading plus a year,
/// and a few seconds of grace on top, stays inside `Instant`'s range.
pub const LONGEST_DEADLINE: Duration = Duration::from_secs(31_557_600);

/// The instant `after` past `at`, with `after` capped at
/// [`LONGEST_DEADLINE`].
///
/// `Instant + Duration` panics when the sum leaves the clock's range; the cap
/// keeps it inside, and a span past a year reads as a year. It serves
/// `std::time::Instant` and `tokio::time::Instant` alike.
///
/// # Panics
///
/// When `at` is within a year of the end of its type's range, which no clock
/// reading is.
///
/// ```
/// use spate_core::clock::{LONGEST_DEADLINE, deadline_after};
/// use std::time::{Duration, Instant};
///
/// let now = Instant::now();
/// assert_eq!(deadline_after(now, Duration::MAX), now + LONGEST_DEADLINE);
/// ```
#[must_use]
pub fn deadline_after<I: std::ops::Add<Duration, Output = I>>(at: I, after: Duration) -> I {
    at + after.min(LONGEST_DEADLINE)
}

/// A clock that only moves when a test moves it.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
#[derive(Debug)]
pub struct TestClock {
    base: Instant,
    offset_nanos: AtomicU64,
}

#[cfg(any(test, feature = "testing"))]
impl TestClock {
    /// A clock frozen at construction.
    #[must_use]
    pub fn frozen() -> Arc<TestClock> {
        Arc::new(TestClock {
            base: SystemClock.now(),
            offset_nanos: AtomicU64::new(0),
        })
    }

    /// Move the clock forward.
    pub fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).expect("test clock advance fits in u64 nanos");
        self.offset_nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    /// Advance by `total` in `step`-sized increments, running `between`
    /// after each one.
    ///
    /// `between` is where the test lets the code under test react before
    /// the next step. Panics if `step` is zero.
    pub fn advance_stepped(&self, total: Duration, step: Duration, mut between: impl FnMut()) {
        assert!(!step.is_zero(), "advance_stepped needs a non-zero step");
        let mut moved = Duration::ZERO;
        while moved < total {
            let chunk = step.min(total - moved);
            self.advance(chunk);
            moved += chunk;
            between();
        }
    }
}

#[cfg(any(test, feature = "testing"))]
impl Clock for TestClock {
    fn now(&self) -> Instant {
        self.base + Duration::from_nanos(self.offset_nanos.load(Ordering::Relaxed))
    }
}

#[cfg(any(test, feature = "testing"))]
impl Clock for &TestClock {
    fn now(&self) -> Instant {
        (**self).now()
    }
}

#[cfg(test)]
mod tests {
    use humantime_serde::re::humantime::parse_duration;

    use super::*;

    /// Pins that a holder's derived `Debug` names the clock field without
    /// the trait object behind it.
    #[cfg(not(loom))]
    #[test]
    fn a_sync_clock_debugs_as_its_name() {
        assert_eq!(format!("{:?}", SyncClock::system()), "SyncClock");
    }

    /// Pins that a ceiling stated as a year accepts `1y` as a config file
    /// writes it.
    #[test]
    fn the_longest_deadline_is_a_config_year() {
        let year = parse_duration("1y").expect("parses");
        assert_eq!(LONGEST_DEADLINE, year);
    }

    /// Pins the cap's value on both sides, and that a span past the clock's
    /// range does not panic.
    #[test]
    fn deadline_after_caps_the_span_at_a_year() {
        let at = SystemClock.now();
        let under = LONGEST_DEADLINE - Duration::from_nanos(1);
        assert_eq!(deadline_after(at, under), at + under);
        assert_eq!(deadline_after(at, LONGEST_DEADLINE), at + LONGEST_DEADLINE);
        assert_eq!(
            deadline_after(at, LONGEST_DEADLINE + Duration::from_nanos(1)),
            at + LONGEST_DEADLINE
        );
        assert_eq!(deadline_after(at, Duration::MAX), at + LONGEST_DEADLINE);
    }

    /// `advance_stepped` lands exactly on `total`, with a short last step,
    /// and runs `between` once per step.
    #[test]
    fn advance_stepped_reaches_total_in_steps() {
        let clock = TestClock::frozen();
        let start = clock.now();
        let mut seen = Vec::new();
        clock.advance_stepped(Duration::from_millis(25), Duration::from_millis(10), || {
            seen.push(clock.now() - start);
        });
        assert_eq!(
            seen,
            [10, 20, 25].map(Duration::from_millis),
            "one reading per step, the last one short"
        );
    }

    /// A stopwatch reports exactly how far its clock moved.
    #[test]
    fn a_stopwatch_reports_the_time_its_clock_moved() {
        let clock = TestClock::frozen();
        let watch = Stopwatch::start(&*clock);
        clock.advance(Duration::from_millis(250));
        assert_eq!(watch.elapsed(&*clock), Duration::from_millis(250));
    }

    #[test]
    #[should_panic(expected = "non-zero step")]
    fn advance_stepped_rejects_a_zero_step() {
        TestClock::frozen().advance_stepped(Duration::from_secs(1), Duration::ZERO, || {});
    }
}
