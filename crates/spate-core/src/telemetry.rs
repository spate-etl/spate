//! Sets up structured logs, and limits how often a log line repeats.
//!
//! [`init`] sets up `tracing`, and [`LogFormat::Json`] is the format for
//! Kubernetes. [`RateLimit`] is for log lines on the hot path.
//!
//! # Levels
//!
//! Choose a level by what the event means to an operator:
//!
//! - **`WARN`** — the pipeline is degraded, or has lost work it expected to
//!   keep, and an operator may need to act. Not a routine event the framework
//!   itself causes, however unusual that event looks from inside the one
//!   component that observes it.
//! - **`INFO`** — a lifecycle milestone worth a place in a post-mortem
//!   timeline: startup and shutdown, leadership, fleet membership, a plan
//!   becoming final. Bounded by those events, never by the workload.
//! - **`DEBUG`** — the bookkeeping underneath them: per-split, per-retry,
//!   per-connection.
//!
//! A deployment runs at `INFO`. A dependency's own output arrives through
//! its bridge at whatever level that dependency chose, and a per-record
//! event cannot be bounded by a level at all (see below).
//!
//! # Rate limiting on the hot path
//!
//! A poison-message storm that logs per record will destroy the pipeline
//! threads. Hot-path warnings must go through a [`RateLimit`],
//! most conveniently via [`rate_limited_warn!`](crate::rate_limited_warn):
//!
//! ```
//! use spate_core::rate_limited_warn;
//! use spate_core::telemetry::RateLimit;
//!
//! static DESER_WARN: RateLimit = RateLimit::hot_path();
//!
//! // In the record loop:
//! rate_limited_warn!(DESER_WARN, reason = "malformed", "payload skipped");
//! ```
//!
//! The limiter reads the system clock. Code that runs on an injected clock
//! passes the event's instant with `at:`, so a test clock decides the window:
//!
//! ```
//! use spate_core::clock::{Clock, SystemClock};
//! use spate_core::rate_limited_warn;
//! use spate_core::telemetry::RateLimit;
//!
//! let limit = RateLimit::hot_path();
//! let clock = SystemClock;
//! rate_limited_warn!(limit, at: clock.now(), reason = "malformed", "payload skipped");
//! ```

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde::ser::{Serialize, Serializer};
use serde_json::Value;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::field::{RecordFields, VisitOutput};
use tracing_subscriber::fmt::format::{
    DefaultVisitor, Format, FormatEvent, FormatFields, Json, JsonFields, Writer,
};
use tracing_subscriber::fmt::{FmtContext, SubscriberBuilder};
use tracing_subscriber::registry::LookupSpan;

use crate::clock::{Clock, SystemClock, deadline_after};
use crate::error::{chain, cut_middle};

#[doc(hidden)]
pub mod cpu;

/// Monotonic reference point shared by every [`RateLimit`], so a window
/// deadline can be stored as a plain `AtomicU64` of nanoseconds and compared
/// on the lock-free fast path.
///
/// The base is a system-clock reading, whichever clock feeds a limiter. A
/// reading from before the base counts as the base, so for a window that
/// ends before it the fast-path compare never passes and the mutex path
/// decides.
fn base_instant() -> Instant {
    static BASE: OnceLock<Instant> = OnceLock::new();
    *BASE.get_or_init(|| SystemClock.now())
}

fn nanos_since_base(now: Instant) -> u64 {
    now.saturating_duration_since(base_instant()).as_nanos() as u64
}

/// Output format for logs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum LogFormat {
    /// One JSON object per line with flattened event fields, the shape
    /// Kubernetes log pipelines expect. Default.
    #[default]
    Json,
    /// Human-readable output for local development, one line per event.
    Pretty,
}

/// The most characters of one text value a log line shows. Docker and
/// containerd split a line at 16 KiB, which breaks a JSON line, and this
/// leaves room for one event value of ASCII text and the fields beside it. A
/// JSON line holds the current span's fields twice, so one long span value can
/// pass it.
const VALUE_MAX_CHARS: usize = 8192;

/// Initialize the global `tracing` subscriber.
///
/// The filter comes from `RUST_LOG` when set, else `default_filter`
/// (e.g. `"info,spate_core=debug"`). Idempotent: returns `true` if this call
/// installed the subscriber, `false` if one (ours or foreign) was already
/// installed. Never panics, so libraries and tests can call it freely.
///
/// A text value longer than 8,192 characters is cut to its first and last
/// 4,096, with `…` between. This covers the message, the fields and the span
/// fields of every event, whether Spate, a dependency or the application logs
/// it. The length of the whole line has no limit. For longer values, install
/// your own subscriber first.
pub fn init(format: LogFormat, default_filter: &str) -> bool {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter));
    match format {
        LogFormat::Json => json().with_env_filter(filter).try_init().is_ok(),
        LogFormat::Pretty => pretty().with_env_filter(filter).try_init().is_ok(),
    }
}

/// The subscriber behind [`LogFormat::Json`], writing to stdout.
fn json() -> SubscriberBuilder<JsonFields, CutJson<Format<Json>>> {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_target(true)
        .map_event_format(CutJson)
}

/// A JSON event format with each string value in the line cut to
/// [`VALUE_MAX_CHARS`].
struct CutJson<F>(F);

impl<S, N, F> FormatEvent<S, N> for CutJson<F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
    F: FormatEvent<S, N>,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut line = String::new();
        self.0.format_event(ctx, Writer::new(&mut line), event)?;
        // A value is never longer than its line.
        if line.len() > VALUE_MAX_CHARS
            && let Some(cut) = cut_json_line(&line)
        {
            line = cut;
        }
        writer.write_str(&line)
    }
}

/// `line` with each string value cut, or `None` when it is not a JSON object.
fn cut_json_line(line: &str) -> Option<String> {
    let mut entries: Entries = serde_json::from_str(line).ok()?;
    for (_, value) in &mut entries.0 {
        cut_strings(value);
    }
    let mut cut = serde_json::to_string(&entries).ok()?;
    cut.push('\n');
    Some(cut)
}

fn cut_strings(value: &mut Value) {
    match value {
        Value::String(text) => *text = cut_middle(text, VALUE_MAX_CHARS),
        Value::Array(items) => items.iter_mut().for_each(cut_strings),
        Value::Object(fields) => fields.values_mut().for_each(cut_strings),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// A log line's top-level entries in their order, with any repeated key. A
/// span inside the line is a [`serde_json::Map`], which sorts its keys and
/// keeps the last of each.
struct Entries(Vec<(String, Value)>);

impl Serialize for Entries {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(key, value)| (key, value)))
    }
}

impl<'de> Deserialize<'de> for Entries {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;

        impl<'de> Visitor<'de> for EntriesVisitor {
            type Value = Entries;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    entries.push(entry);
                }
                Ok(Entries(entries))
            }
        }

        deserializer.deserialize_map(EntriesVisitor)
    }
}

/// The subscriber behind [`LogFormat::Pretty`], writing to stdout.
fn pretty() -> SubscriberBuilder<OneLineFields> {
    tracing_subscriber::fmt()
        .with_target(true)
        .fmt_fields(OneLineFields)
}

/// The library's default fields with each value cut to [`VALUE_MAX_CHARS`],
/// and with every control character and line separator written as an escape,
/// so a field's text cannot start a log line of its own or move a terminal's
/// cursor to fake one. [`DefaultVisitor`] leaves these raw in a named field.
struct OneLineFields;

impl<'writer> FormatFields<'writer> for OneLineFields {
    fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
        let mut escaping = EscapeControl(writer);
        let mut visitor = DefaultVisitor::new(Writer::new(&mut escaping), true);
        fields.record(&mut CutFields(&mut visitor));
        visitor.finish()
    }
}

/// Hands each value to the visitor it holds, cut to [`VALUE_MAX_CHARS`].
struct CutFields<'a>(&'a mut dyn Visit);

impl Visit for CutFields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0
            .record_str(field, &cut_middle(value, VALUE_MAX_CHARS));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        // The visitor prints the error and each source after it.
        let printed: Result<usize, fmt::Error> = std::iter::successors(Some(value), |e| e.source())
            .map(|e| Ok(formatted(format_args!("{e}"))?.chars().count()))
            .sum();
        if printed.is_ok_and(|chars| chars > VALUE_MAX_CHARS) {
            let text = cut_middle(&chain(value), VALUE_MAX_CHARS);
            self.0.record_debug(field, &format_args!("{text}"));
        } else {
            self.0.record_error(field, value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        match formatted(format_args!("{value:?}")) {
            Ok(text) => {
                let text = cut_middle(&text, VALUE_MAX_CHARS);
                self.0.record_debug(field, &format_args!("{text}"));
            }
            Err(_) => self.0.record_debug(field, value),
        }
    }
}

/// The text of `value`, or the error its `Display` or `Debug` returned, where
/// `format!` would panic.
fn formatted(value: fmt::Arguments<'_>) -> Result<String, fmt::Error> {
    let mut text = String::new();
    fmt::write(&mut text, value)?;
    Ok(text)
}

struct EscapeControl<'writer>(Writer<'writer>);

impl EscapeControl<'_> {
    fn is_escaped(c: char) -> bool {
        c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')
    }
}

impl fmt::Write for EscapeControl<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let mut rest = text;
        while let Some(at) = rest.find(Self::is_escaped) {
            let (clean, tail) = rest.split_at(at);
            self.0.write_str(clean)?;
            let mut chars = tail.chars();
            if let Some(c) = chars.next() {
                write!(self.0, "{}", c.escape_default())?;
            }
            rest = chars.as_str();
        }
        self.0.write_str(rest)
    }
}

/// Decision returned by [`RateLimit::check`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    /// Log this event. `suppressed_before` is how many events were dropped
    /// since the last allowed one (attach it to the log line).
    Allow {
        /// Events suppressed since the previous allowed event.
        suppressed_before: u64,
    },
    /// Drop this event silently.
    Suppress,
}

#[derive(Debug)]
struct RateLimitState {
    window_start: Option<Instant>,
    allowed_in_window: u32,
    suppressed: u64,
}

/// A token bucket: up to `capacity` events per `window`, then suppression
/// with a count carried into the first event of the next window.
///
/// `const`-constructible, so a call site can hold one in a `static`. A
/// component on an injected clock owns one instead and passes its readings
/// to [`check_at`](Self::check_at). Under a poison storm every pipeline
/// thread hits the *same* limiter once per failing record,
/// so the exact-accounting mutex is contended. To keep steady-state
/// suppression off the shared lock, a relaxed-atomic fast path
/// short-circuits while the window stays saturated: a single relaxed load
/// of `saturated` plus a deadline compare, no mutex. The mutex path remains
/// the source of truth for allow decisions and window rolls; suppressed
/// events counted on the fast path are folded back in at the next roll, so
/// the carried `suppressed` count is exact in practice (best-effort under
/// concurrent rolls).
#[derive(Debug)]
pub struct RateLimit {
    capacity: u32,
    window: Duration,
    state: Mutex<RateLimitState>,
    /// Set while the current window is exhausted; lets the fast path suppress
    /// without the mutex. Cleared on a window roll (or superseded by
    /// `window_end_nanos` once the deadline passes).
    saturated: AtomicBool,
    /// Deadline of the saturated window, nanoseconds since [`base_instant`].
    window_end_nanos: AtomicU64,
    /// Events suppressed on the lock-free fast path this window, folded into
    /// the carried count when the window rolls.
    fast_suppressed: AtomicU64,
}

impl RateLimit {
    /// A limiter allowing `capacity` events per `window`. Any `window` is
    /// accepted; one longer than the process runs never rolls.
    #[must_use]
    pub const fn new(capacity: u32, window: Duration) -> Self {
        RateLimit {
            capacity,
            window,
            state: Mutex::new(RateLimitState {
                window_start: None,
                allowed_in_window: 0,
                suppressed: 0,
            }),
            saturated: AtomicBool::new(false),
            window_end_nanos: AtomicU64::new(0),
            fast_suppressed: AtomicU64::new(0),
        }
    }

    /// The limiter for a warning on the record path: five events per ten
    /// seconds.
    #[must_use]
    pub const fn hot_path() -> Self {
        RateLimit::new(5, Duration::from_secs(10))
    }

    /// Decide whether to log an event happening now, on the system clock.
    pub fn check(&self) -> Decision {
        self.check_at(SystemClock.now())
    }

    /// Decide for an event at `now`, read from the caller's clock.
    pub fn check_at(&self, now: Instant) -> Decision {
        // Fast path: while the window stays saturated, suppress with a single
        // relaxed load and a deadline compare, no mutex. Once the deadline
        // passes the compare fails and we fall through to roll the window.
        if self.saturated.load(Ordering::Relaxed)
            && nanos_since_base(now) < self.window_end_nanos.load(Ordering::Relaxed)
        {
            self.fast_suppressed.fetch_add(1, Ordering::Relaxed);
            return Decision::Suppress;
        }

        let mut s = self.state.lock().expect("rate limit lock");
        let window_expired = match s.window_start {
            None => true,
            Some(start) => now.saturating_duration_since(start) >= self.window,
        };
        if window_expired {
            let suppressed_before = s.suppressed + self.fast_suppressed.swap(0, Ordering::Relaxed);
            s.window_start = Some(now);
            s.suppressed = 0;
            if self.capacity == 0 {
                s.allowed_in_window = 0;
                s.suppressed = 1;
                self.arm(now);
                return Decision::Suppress;
            }
            s.allowed_in_window = 1;
            self.saturated.store(false, Ordering::Relaxed);
            return Decision::Allow { suppressed_before };
        }
        if s.allowed_in_window < self.capacity {
            s.allowed_in_window += 1;
            Decision::Allow {
                suppressed_before: 0,
            }
        } else {
            s.suppressed += 1;
            if let Some(start) = s.window_start {
                self.arm(start);
            }
            Decision::Suppress
        }
    }

    /// Arm the fast path for the window that started at `window_start`.
    fn arm(&self, window_start: Instant) {
        self.window_end_nanos.store(
            nanos_since_base(deadline_after(window_start, self.window)),
            Ordering::Relaxed,
        );
        self.saturated.store(true, Ordering::Relaxed);
    }
}

/// Logs a warning, and limits how often the line repeats.
///
/// The macro is `tracing::warn!` behind a [`RateLimit`]. When events were
/// suppressed since the last allowed one, the emitted line carries a
/// `suppressed` field with the count.
///
/// `rate_limited_warn!(LIMIT, fields.., "message")` decides on the system
/// clock. `rate_limited_warn!(LIMIT, at: now, fields.., "message")` decides
/// for an event at `now`, an `Instant` read from the caller's clock.
#[macro_export]
macro_rules! rate_limited_warn {
    (@decided $decision:expr, $($arg:tt)+) => {
        match $decision {
            $crate::telemetry::Decision::Allow { suppressed_before } => {
                if suppressed_before > 0 {
                    ::tracing::warn!(suppressed = suppressed_before, $($arg)+);
                } else {
                    ::tracing::warn!($($arg)+);
                }
            }
            $crate::telemetry::Decision::Suppress => {}
        }
    };
    ($limiter:expr, at: $now:expr, $($arg:tt)+) => {
        $crate::rate_limited_warn!(@decided $limiter.check_at($now), $($arg)+)
    };
    ($limiter:expr, $($arg:tt)+) => {
        $crate::rate_limited_warn!(@decided $limiter.check(), $($arg)+)
    };
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::SystemClock;

    /// The lines `f` writes through `builder`.
    macro_rules! lines {
        ($builder:expr, $f:expr) => {{
            let capture = spate_test::LogCapture::new();
            let subscriber = $builder.with_writer(capture.clone()).finish();
            tracing::subscriber::with_default(subscriber, $f);
            capture.lines()
        }};
    }

    fn pretty_lines(f: impl FnOnce()) -> Vec<String> {
        lines!(pretty().with_ansi(false).without_time(), f)
    }

    /// Pins that a line feed or carriage return in an event's message, its
    /// fields or a span's fields stays on the event's log line. Regression
    /// for #1699.
    #[test]
    fn pretty_keeps_an_event_on_one_line() {
        let text = "first\nsecond\rthird";
        let lines = pretty_lines(|| {
            let span = tracing::info_span!("work", unit = %text);
            let _in_span = span.enter();
            tracing::info!(reason = %text, quoted = ?text, "refused: {text}");
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert_eq!(
            lines[0].matches("first\\nsecond\\rthird").count(),
            4,
            "{lines:#?}"
        );
    }

    /// Pins that a named field carries no raw control character or line
    /// separator, which a terminal could act on to fake a log line.
    #[test]
    fn pretty_escapes_every_control_character() {
        let text = "a\u{1b}[1Eb\u{b}c\u{85}d\u{2028}e\tf";
        let lines = pretty_lines(|| tracing::info!(reason = %text, "refused"));
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(
            lines[0].contains(r"a\u{1b}[1Eb\u{b}c\u{85}d\u{2028}e\tf"),
            "{lines:#?}"
        );
    }

    /// The text the cut leaves of `start`, a filler past the limit and `end`.
    fn long(start: char, end: char) -> (String, String) {
        let half = VALUE_MAX_CHARS / 2;
        let [first, last] = [start, end].map(|c| String::from(c).repeat(half));
        (format!("{first}-{last}"), format!("{first}…{last}"))
    }

    #[derive(Debug, thiserror::Error)]
    #[error("{text}")]
    struct Linked {
        text: String,
        source: Option<Box<Linked>>,
    }

    fn linked(texts: &[&str]) -> Linked {
        let (text, rest) = texts.split_first().unwrap();
        Linked {
            text: (*text).to_owned(),
            source: (!rest.is_empty()).then(|| Box::new(linked(rest))),
        }
    }

    fn json_lines(f: impl FnOnce()) -> Vec<String> {
        lines!(json().map_event_format(|e| CutJson(e.0.without_time())), f)
    }

    /// The lines of the library's own format, which `json` wraps.
    fn uncut_json_lines(f: impl FnOnce()) -> Vec<String> {
        lines!(json().map_event_format(|e| e.0.without_time()), f)
    }

    /// Pins that a JSON line cuts the message, each kind of text field, a
    /// span's field and an error's source.
    #[test]
    fn json_cuts_every_text_value() {
        let (whole, cut) = long('a', 'b');
        let error = linked(&["short", &whole]);
        let lines = json_lines(|| {
            let span = tracing::info_span!(
                "work",
                unit = %whole,
                error = &error as &(dyn std::error::Error + 'static)
            );
            let _in_span = span.enter();
            tracing::info!(display = %whole, text = whole.as_str(), "{whole}");
        });
        assert_eq!(lines.len(), 1);
        let line: Value = serde_json::from_str(&lines[0]).unwrap();
        for at in [
            "/message",
            "/display",
            "/text",
            "/span/unit",
            "/spans/0/unit",
            "/span/error.sources/0",
        ] {
            let value = line.pointer(at).and_then(Value::as_str);
            assert!(
                value == Some(cut.as_str()),
                "{at}: {:?}",
                value.map(str::len)
            );
        }
    }

    /// Pins the limit in both formats: 8,192 characters are whole and one
    /// more is cut, whatever their size in bytes.
    #[test]
    fn the_limit_counts_characters() {
        for c in ['a', 'é'] {
            let at_limit = String::from(c).repeat(VALUE_MAX_CHARS);
            let over = format!("{at_limit}{c}");
            let half = String::from(c).repeat(VALUE_MAX_CHARS / 2);
            let log = || {
                tracing::info!(value = %at_limit, "whole");
                tracing::info!(value = %over, "cut");
            };
            for lines in [json_lines(log), pretty_lines(log)] {
                assert!(lines[0].contains(&at_limit), "{c}");
                assert!(lines[1].contains(&format!("{half}…{half}")), "{c}");
                assert!(!lines[1].contains(&format!("{half}{c}")), "{c}");
            }
        }
    }

    /// Pins that cutting a JSON line keeps its other top-level entries: their
    /// order, a repeated key, a number, a boolean and the one line feed.
    #[test]
    fn a_cut_json_line_keeps_its_other_entries() {
        let (whole, cut) = long('a', 'b');
        let log = || tracing::info!(zone = 7, level = "mine", held = true, value = %whole, "msg");
        let lines = json_lines(|| {
            log();
            log();
        });
        let want = format!(
            "{{\"level\":\"INFO\",\"message\":\"msg\",\"zone\":7,\"level\":\"mine\",\"held\":true,\
             \"value\":\"{cut}\",\"target\":\"spate_core::telemetry::tests\"}}"
        );
        assert!(
            lines == [want.as_str(), &want],
            "{}",
            lines.join("\n").replace(&cut, "CUT")
        );
    }

    /// Pins that a line at the limit is the library's own, unparsed: a
    /// rewrite changes the last digit of this number.
    #[test]
    fn a_json_line_at_the_limit_is_not_rewritten() {
        let log = |pad: &str| tracing::info!(value = -1.6797147598904503, pad, "a\nb");
        let line_feed = 1;
        let unpadded = uncut_json_lines(|| log(""))[0].len() + line_feed;
        let pad = "p".repeat(VALUE_MAX_CHARS - unpadded);
        assert!(json_lines(|| log(&pad)) == uncut_json_lines(|| log(&pad)));
    }

    /// Pins that a line that is not a JSON object is left for the caller to
    /// write as it is.
    #[test]
    fn a_line_that_does_not_parse_is_not_cut() {
        assert_eq!(cut_json_line("{\"value\":"), None);
        assert_eq!(cut_json_line("[1]"), None);
        let refused = serde_json::from_str::<Entries>("[1]").err().unwrap();
        assert!(refused.to_string().contains("expected a JSON object"));
    }

    /// Pins that a text line cuts the message, each kind of text field and a
    /// span's field.
    #[test]
    fn pretty_cuts_every_text_value() {
        let (whole, cut) = long('a', 'b');
        let lines = pretty_lines(|| {
            let span = tracing::info_span!("work", unit = %whole);
            let _in_span = span.enter();
            tracing::info!(display = %whole, text = whole.as_str(), "{whole}");
        });
        assert_eq!(lines.len(), 1);
        assert!(
            lines[0]
                == format!(
                    " INFO work{{unit={cut}}}: spate_core::telemetry::tests: {cut} \
                     display={cut} text=\"{cut}\""
                ),
            "{}",
            lines[0].replace(&cut, "CUT")
        );
    }

    /// Pins that an error within the limit prints its sources as the library
    /// does, and that a longer one is its chain, cut.
    #[test]
    fn pretty_cuts_an_error_with_its_sources() {
        let (whole, _) = long('a', 'b');
        let half = VALUE_MAX_CHARS / 2;
        let short = linked(&["outer", "inner"]);
        let at_limit = "c".repeat(VALUE_MAX_CHARS - "outer".len());
        let most = linked(&["outer", &at_limit]);
        let long = linked(&["outer", &whole]);
        let lines = pretty_lines(|| {
            tracing::info!(error = &short as &(dyn std::error::Error + 'static));
            tracing::info!(error = &long as &(dyn std::error::Error + 'static));
            tracing::info!(error = &most as &(dyn std::error::Error + 'static));
        });
        assert_eq!(
            lines[0],
            " INFO spate_core::telemetry::tests: error=outer error.sources=[inner]"
        );
        let chained = format!("outer: {}…{}", "a".repeat(half - 7), "b".repeat(half));
        assert!(
            lines[1] == format!(" INFO spate_core::telemetry::tests: error={chained}"),
            "{} characters",
            lines[1].chars().count()
        );
        assert!(lines[2].ends_with(&format!(" error=outer error.sources=[{at_limit}]")));
    }

    /// Pins that a value or an error that fails to format does not panic the
    /// thread that logs it, and that the next line is written.
    #[test]
    fn pretty_survives_a_value_that_does_not_format() {
        #[derive(Debug)]
        struct Unprintable;
        impl fmt::Display for Unprintable {
            fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
                Err(fmt::Error)
            }
        }
        impl std::error::Error for Unprintable {}
        let lines = pretty_lines(|| {
            tracing::info!(value = %Unprintable, "first");
            tracing::info!(error = &Unprintable as &(dyn std::error::Error + 'static));
            tracing::info!("last");
        });
        assert_eq!(
            lines.last().unwrap(),
            " INFO spate_core::telemetry::tests: last"
        );
    }

    /// Pins that a window past the clock's range arms the fast path, which
    /// counts the suppressions it takes, and does not panic.
    #[test]
    fn a_window_past_the_clock_suppresses_on_the_fast_path() {
        let limit = RateLimit::new(1, Duration::MAX);
        let t0 = SystemClock.now();
        assert_eq!(
            limit.check_at(t0),
            Decision::Allow {
                suppressed_before: 0
            }
        );
        assert_eq!(limit.check_at(t0), Decision::Suppress);
        assert_eq!(limit.check_at(t0), Decision::Suppress);
        assert_eq!(limit.fast_suppressed.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn allows_up_to_capacity_then_suppresses() {
        let limit = RateLimit::new(2, Duration::from_secs(10));
        let t0 = SystemClock.now();
        assert_eq!(
            limit.check_at(t0),
            Decision::Allow {
                suppressed_before: 0
            }
        );
        assert_eq!(
            limit.check_at(t0 + Duration::from_secs(1)),
            Decision::Allow {
                suppressed_before: 0
            }
        );
        for i in 2..5 {
            assert_eq!(
                limit.check_at(t0 + Duration::from_secs(i)),
                Decision::Suppress
            );
        }
        // New window: allowed again, carrying the suppressed count.
        assert_eq!(
            limit.check_at(t0 + Duration::from_secs(10)),
            Decision::Allow {
                suppressed_before: 3
            }
        );
        // And the fresh window counts from one.
        assert_eq!(
            limit.check_at(t0 + Duration::from_secs(11)),
            Decision::Allow {
                suppressed_before: 0
            }
        );
        assert_eq!(
            limit.check_at(t0 + Duration::from_secs(12)),
            Decision::Suppress
        );
    }

    #[test]
    fn fast_path_suppression_preserves_the_carried_count() {
        // After saturation, most suppressions take the lock-free fast path;
        // their count must still be folded into the next window's first event.
        let limit = RateLimit::new(1, Duration::from_secs(10));
        let t0 = SystemClock.now();
        assert_eq!(
            limit.check_at(t0),
            Decision::Allow {
                suppressed_before: 0
            }
        );
        for i in 1..=100 {
            assert_eq!(
                limit.check_at(t0 + Duration::from_millis(i)),
                Decision::Suppress
            );
        }
        assert_eq!(
            limit.check_at(t0 + Duration::from_secs(10)),
            Decision::Allow {
                suppressed_before: 100
            }
        );
    }

    #[test]
    fn hot_path_allows_five_per_ten_seconds() {
        let limit = RateLimit::hot_path();
        let t0 = SystemClock.now();
        for _ in 0..5 {
            assert_eq!(
                limit.check_at(t0),
                Decision::Allow {
                    suppressed_before: 0
                }
            );
        }
        assert_eq!(limit.check_at(t0), Decision::Suppress);
        assert_eq!(
            limit.check_at(t0 + Duration::from_millis(9_999)),
            Decision::Suppress
        );
        assert_eq!(
            limit.check_at(t0 + Duration::from_secs(10)),
            Decision::Allow {
                suppressed_before: 2
            }
        );
    }

    #[test]
    fn zero_capacity_suppresses_everything() {
        let limit = RateLimit::new(0, Duration::from_secs(1));
        let t0 = SystemClock.now();
        assert_eq!(limit.check_at(t0), Decision::Suppress);
        assert_eq!(
            limit.check_at(t0 + Duration::from_secs(2)),
            Decision::Suppress
        );
    }

    #[test]
    fn usable_from_a_static_via_the_macro() {
        static LIMIT: RateLimit = RateLimit::new(1, Duration::from_secs(60));
        // No subscriber installed: the macro must still be safe to call.
        rate_limited_warn!(LIMIT, code = 7, "first is allowed");
        rate_limited_warn!(LIMIT, code = 8, "second is suppressed");
    }

    /// Pins that the plain form emits the first event and suppresses the
    /// next, and that a field named `at` stays a field.
    #[test]
    fn the_plain_form_warns_on_the_system_clock() {
        static LIMIT: RateLimit = RateLimit::new(1, Duration::from_secs(86_400));
        static AT_FIELD: RateLimit = RateLimit::new(1, Duration::from_secs(86_400));
        let lines = pretty_lines(|| {
            rate_limited_warn!(LIMIT, code = 7, "first is allowed");
            rate_limited_warn!(LIMIT, code = 8, "second is suppressed");
            rate_limited_warn!(AT_FIELD, at = 5, "a field named at");
        });
        assert_eq!(
            lines,
            [
                " WARN spate_core::telemetry::tests: first is allowed code=7",
                " WARN spate_core::telemetry::tests: a field named at at=5",
            ],
        );
    }

    /// The `at:` form decides on the instant it is given.
    #[test]
    fn the_at_form_rolls_the_window_on_the_given_instant() {
        let limit = RateLimit::new(1, Duration::from_secs(10));
        let t0 = SystemClock.now();
        let lines = pretty_lines(|| {
            rate_limited_warn!(limit, at: t0, code = 1, "first");
            rate_limited_warn!(limit, at: t0, code = 2, "second");
            rate_limited_warn!(limit, at: t0 + Duration::from_secs(10), code = 3, "third");
        });
        assert_eq!(
            lines,
            [
                " WARN spate_core::telemetry::tests: first code=1",
                " WARN spate_core::telemetry::tests: third suppressed=1 code=3",
            ],
        );
    }

    #[test]
    fn init_is_idempotent() {
        // Whichever test initializes first wins; both calls must be safe.
        let _ = init(LogFormat::Pretty, "warn");
        let second = init(LogFormat::Json, "warn");
        assert!(!second, "second init reports already-installed");
    }
}
