//! A deserializer written from scratch: storefront payments as `key=value`
//! lines, several to a payload.
//!
//! It shows the parts a format of your own has to get right:
//!
//! - it emits every record of a payload, whatever `emit` answers;
//! - under `on_error: skip` it drops a bad line on its own, counts it on
//!   `spate_kv_payments_deser_records_dropped_total` and keeps the good lines
//!   around it, and under `on_error: fail` it decodes every line before it
//!   emits any, so a bad line fails the payload with nothing emitted;
//! - it returns `NotReady`, before any emit, while a lookup table it needs is
//!   still loading, and the pipeline replays the payload once it has loaded;
//! - it refuses a source that already frames one record per payload.
//!
//! It runs anywhere through `spate-test`'s in-memory source and sink:
//!
//! ```sh
//! cargo run -p spate --example custom_deserializer
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  extending
// INDEX-GOAL:  write a deserializer that splits a payload, handles a bad line and waits for a lookup table
// INDEX-TECH:  no infrastructure
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::Deserialize;
use spate::checkpoint::AckRef;
use spate::config::{ComponentConfig, ConfigError, ErrorPolicyWire, SectionPath};
use spate::deser::{DeserMetricsCtx, Deserializer, EmitRecord, emit_all_or_none};
use spate::error::{DeserError, DeserErrorKind};
use spate::framing::FramingContract;
use spate::metrics::names::L_REASON;
use spate::metrics::{Counter, Meter};
use spate::prelude::*;
use spate::record::{RawPayload, Record};
use spate::source::LaneId;
use spate::task::{ThreadHandle, spawn_thread};
use spate::telemetry::RateLimit;
use spate::{metric, metric_label};
use spate_test::{
    EmitCollector, HANG, TestEncoder, ack_ref, capture_sink, component_config,
    deserialize_until_ready, metric_sum, metric_value, raw_payload, scripted_source,
};
use std::fmt;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// The key the deserializer's section sits under, and its `component_type`.
/// The type also scopes its own metric families, `spate_kv_payments_deser_*`.
const COMPONENT_TYPE: &str = "kv_payments";

/// The `deserializer:` section, kept out of `format!` so the page that
/// transcludes it shows the text a pipeline file holds.
const DESERIALIZER: &str = r#"
# ANCHOR: section
deserializer:
  kv_payments:
    on_error: skip
# ANCHOR_END: section
"#;

fn config_yaml() -> String {
    format!(
        r#"
pipeline: {{ name: kv-payments-demo, threads: 1 }}
admin: {{ listen: none }}
checkpoint: {{ interval: 200ms }}
source: {{ scripted: {{}} }}
{DESERIALIZER}sink: {{ capture: {{}} }}
"#
    )
}

/// One decoded payment line.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Payment {
    order_id: u64,
    amount_cents: u64,
    currency: String,
}

// ANCHOR: config
/// What a bad line does when the section leaves `on_error` out: `skip` drops
/// and counts it.
fn skip() -> ErrorPolicyWire {
    ErrorPolicyWire::Skip
}

/// The body of the `kv_payments` section. Every key has a default, so
/// `kv_payments: {}` is a complete section, and an unknown key is refused.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct KvPaymentsConfig {
    /// `skip` drops and counts a bad line, `fail` fails the payload.
    #[serde(default = "skip")]
    on_error: ErrorPolicyWire,
}

impl KvPaymentsConfig {
    /// Read the `deserializer:` section, refusing one that names another
    /// deserializer. The format reads no remote system, so it refuses a
    /// section that names a store.
    fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let config = section.deserialize_kind(COMPONENT_TYPE)?;
        section.refuse_store()?;
        Ok(config)
    }
}
// ANCHOR_END: config

/// Why a line did not decode. A variant names a field and holds no byte of
/// the line, so an error or a log line built from it carries no payload
/// content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BadLine {
    NotUtf8,
    NotAPair,
    UnknownKey,
    MissingKey(&'static str),
    RepeatedKey(&'static str),
    BadValue(&'static str),
    UnknownCurrency,
}

impl fmt::Display for BadLine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BadLine::NotUtf8 => f.write_str("the line is not UTF-8"),
            BadLine::NotAPair => f.write_str("a field is not `key=value`"),
            BadLine::UnknownKey => f.write_str("a key is not order_id, amount or currency"),
            BadLine::MissingKey(key) => write!(f, "`{key}` is missing"),
            BadLine::RepeatedKey(key) => write!(f, "`{key}` appears twice"),
            BadLine::BadValue(key) => write!(f, "`{key}` does not hold a valid value"),
            BadLine::UnknownCurrency => f.write_str("the currency is not in the currency table"),
        }
    }
}

/// The payload's lines, numbered from 1, each with a trailing `\r` trimmed.
/// A blank line yields nothing, and the last line needs no newline.
fn lines(bytes: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    bytes
        .split(|&b| b == b'\n')
        .enumerate()
        .map(|(i, line)| (i + 1, line.strip_suffix(b"\r").unwrap_or(line)))
        .filter(|(_, line)| !line.is_empty())
}

/// Store `value` in `slot`, refusing a second value for the same key and a
/// value holding another `=`.
fn set<'a>(slot: &mut Option<&'a str>, key: &'static str, value: &'a str) -> Result<(), BadLine> {
    if value.contains('=') {
        return Err(BadLine::BadValue(key));
    }
    match slot.replace(value) {
        Some(_) => Err(BadLine::RepeatedKey(key)),
        None => Ok(()),
    }
}

/// A non-empty run of ASCII digits as a `u64`. `str::parse` alone would
/// also take a leading `+`.
fn digits(value: &str) -> Option<u64> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

/// `units.cc` in cents, with exactly two digits after the point. Checked
/// arithmetic refuses an amount whose cents do not fit a `u64`.
fn cents(value: &str) -> Option<u64> {
    let (units, cc) = value.split_once('.')?;
    if cc.len() != 2 {
        return None;
    }
    digits(units)?.checked_mul(100)?.checked_add(digits(cc)?)
}

/// Decode one line. Fields are split at ASCII spaces and at the first `=` of
/// each, so the text is never cut inside a multibyte character.
fn decode(line: &[u8], currencies: &[String]) -> Result<Payment, BadLine> {
    let line = std::str::from_utf8(line).map_err(|_| BadLine::NotUtf8)?;
    let (mut order_id, mut amount, mut currency) = (None, None, None);
    for field in line.split(' ').filter(|field| !field.is_empty()) {
        let (key, value) = field.split_once('=').ok_or(BadLine::NotAPair)?;
        match key {
            "order_id" => set(&mut order_id, "order_id", value)?,
            "amount" => set(&mut amount, "amount", value)?,
            "currency" => set(&mut currency, "currency", value)?,
            _ => return Err(BadLine::UnknownKey),
        }
    }
    let order_id = order_id.ok_or(BadLine::MissingKey("order_id"))?;
    let amount = amount.ok_or(BadLine::MissingKey("amount"))?;
    let currency = currency.ok_or(BadLine::MissingKey("currency"))?;
    Ok(Payment {
        order_id: digits(order_id).ok_or(BadLine::BadValue("order_id"))?,
        amount_cents: cents(amount).ok_or(BadLine::BadValue("amount"))?,
        currency: currencies
            .iter()
            .find(|code| *code == currency)
            .ok_or(BadLine::UnknownCurrency)?
            .clone(),
    })
}

/// The currency codes a payment may carry, filled once by a loader thread.
#[derive(Clone, Debug, Default)]
struct CurrencyTable(Arc<OnceLock<Vec<String>>>);

/// Start the thread that fills `table` once the first load request arrives.
/// A deployment would fetch the codes from a service here.
fn spawn_loader(table: CurrencyTable, requests: Receiver<()>) -> std::io::Result<ThreadHandle<()>> {
    spawn_thread("currency-loader", move || {
        if requests.recv().is_ok() {
            let codes = ["EUR", "GBP", "USD"].map(String::from).to_vec();
            let _ = table.0.set(codes);
        }
    })
}

metric_label! {
    /// Why a record was dropped.
    enum DropReason: L_REASON {
        Malformed = "malformed",
        UnknownCurrency = "unknown_currency",
    }
}

metric! {
    in COMPONENT_TYPE.deser;

    /// Payments that `on_error: skip` dropped.
    RECORDS_DROPPED_TOTAL: CounterFamily<DropReason> = "records_dropped_total";
}

/// The `spate_kv_payments_deser_records_dropped_total` series, one per
/// `reason`, resolved once when the chain attaches its metrics.
#[derive(Debug)]
struct DropCounters {
    malformed: Counter,
    unknown_currency: Counter,
}

impl DropCounters {
    fn new(meter: &Meter) -> Self {
        DropCounters {
            malformed: meter.counter(&RECORDS_DROPPED_TOTAL, DropReason::Malformed),
            unknown_currency: meter.counter(&RECORDS_DROPPED_TOTAL, DropReason::UnknownCurrency),
        }
    }

    fn count(&self, bad: BadLine) {
        match bad {
            BadLine::UnknownCurrency => self.unknown_currency.increment(1),
            _ => self.malformed.increment(1),
        }
    }
}

/// One warning per window for skipped lines, however many a payload holds.
static SKIP_WARN: RateLimit = RateLimit::hot_path();

/// Decodes `order_id=… amount=… currency=…` lines into [`Payment`]s.
struct KvPayments {
    on_error: ErrorPolicy,
    currencies: CurrencyTable,
    load: SyncSender<()>,
    dropped: Option<DropCounters>,
}

impl KvPayments {
    fn new(on_error: ErrorPolicy, currencies: CurrencyTable, load: SyncSender<()>) -> Self {
        KvPayments {
            on_error,
            currencies,
            load,
            dropped: None,
        }
    }

    // ANCHOR: not_ready
    /// The loaded currency codes, or `NotReady` once their load is under
    /// way. It runs before any emit, so a replay starts the payload afresh.
    fn currencies_or_not_ready(&self) -> Result<&[String], DeserError> {
        if let Some(codes) = self.currencies.0.get() {
            return Ok(codes);
        }
        // The first call starts the load, and a later one finds it queued.
        match self.load.try_send(()) {
            Ok(()) | Err(TrySendError::Full(())) => {
                Err(DeserError::not_ready("the currency table is loading"))
            }
            // The loader exits once it has filled the table.
            Err(TrySendError::Disconnected(())) => self
                .currencies
                .0
                .get()
                .map(Vec::as_slice)
                .ok_or_else(|| DeserError::fatal("the currency table loader stopped")),
        }
    }
    // ANCHOR_END: not_ready

    // ANCHOR: skip
    /// Drop one bad line under `on_error: skip`: count it, warn without its
    /// content, and go on to the next line.
    fn skip(&self, line: usize, bad: BadLine, raw: &RawPayload<'_>) {
        if let Some(dropped) = &self.dropped {
            dropped.count(bad);
        }
        spate::rate_limited_warn!(
            SKIP_WARN,
            line,
            problem = %bad,
            partition = raw.partition.0,
            offset = raw.offset,
            "kv_payments line skipped by on_error: skip"
        );
    }
    // ANCHOR_END: skip
}

// ANCHOR: deserialize
impl Deserializer<Owned<Payment>> for KvPayments {
    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Payment>,
    ) -> Result<(), DeserError> {
        let currencies = self.currencies_or_not_ready()?;
        let meta = raw.meta();
        match self.on_error {
            ErrorPolicy::Skip => {
                for (n, line) in lines(raw.bytes) {
                    match decode(line, currencies) {
                        // Every record goes out whatever `emit` answers: the
                        // chain moves past this payload once it returns, so
                        // one held back is never replayed.
                        Ok(payment) => {
                            let _ = out.emit(Record {
                                payload: payment,
                                meta,
                                ack: ack.clone(),
                            });
                        }
                        Err(bad) => self.skip(n, bad, raw),
                    }
                }
                Ok(())
            }
            // `emit_all_or_none` decodes every line first, so a bad one fails
            // the payload before any record of it has gone downstream. Any
            // policy but `skip` fails.
            _ => {
                let decoded = lines(raw.bytes).map(|(n, line)| {
                    decode(line, currencies)
                        .map_err(|bad| DeserError::malformed(format!("line {n}: {bad}")))
                });
                emit_all_or_none(decoded, meta, ack, out)
            }
        }
    }

    fn attach_metrics(&mut self, cx: DeserMetricsCtx) {
        self.dropped = cx.meter.as_ref().map(DropCounters::new);
    }
    // ANCHOR_END: deserialize

    // ANCHOR: framing
    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        match source {
            FramingContract::PerRecord => Err(SectionPath::deserializer(COMPONENT_TYPE).error(
                "splits each payload into lines, but the source already frames one record \
                 per payload",
            )),
            _ => Ok(()),
        }
    }
    // ANCHOR_END: framing
}

/// One payload: three good lines, a blank line, a CRLF line, a line with no
/// trailing newline, and one bad line of each kind.
const PAYLOAD: &[u8] = b"order_id=1 amount=12.99 currency=EUR\n\
order_id=2 amount=5.00 currency=GBP\r\n\
\n\
order_id=3 amount=7.5 currency=EUR\n\
order_id=4 currency=EUR\n\
order_id=5 amount=1.00 amount=2.00 currency=EUR\n\
order_id=6 amount=1.00 currency=EUR coupon=SPRING\n\
order_id=7 amount=1.00 currency=EUR=X\n\
order_id=eight amount=1.00 currency=EUR\n\
order_id=9 amount=184467440737095516.16 currency=EUR\n\
order_id=10 amount 3.00 currency=EUR\n\
order_id=11 amount=3.00 currency=\xe2\x82\xacUR\n\
order_id=12 amount=\xff3.00 currency=EUR\n\
order_id=13 amount=0.01 currency=USD";

/// Bad lines in [`PAYLOAD`] per `reason`.
const MALFORMED_LINES: f64 = 9.0;
const UNKNOWN_CURRENCY_LINES: f64 = 1.0;

#[expect(
    clippy::disallowed_methods,
    reason = "the example joins the pipeline thread before it returns"
)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    spate::telemetry::init(spate::telemetry::LogFormat::Pretty, "info");
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(&config_yaml())?)?;
    let exposition = pipeline.metrics().clone();

    // A bad section stops here, before the pipeline is assembled.
    let section = pipeline.config().deserializer_config()?;
    let on_error = KvPaymentsConfig::from_component_config(section)?
        .on_error
        .into();

    let currencies = CurrencyTable::default();
    let (load, requests) = sync_channel(1);
    let loader = spawn_loader(currencies.clone(), requests)?;

    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    let sink = sink.with_pool_config({
        let mut cfg = SinkPoolConfig::default();
        cfg.batch.linger = Duration::from_millis(50); // flush quickly for the demo
        cfg
    });

    let runtime = pipeline
        .sink(sink)?
        // ANCHOR: chain
        .chains({
            let currencies = currencies.clone();
            let load = load.clone();
            move |ctx| {
                let chunk_cfg = ctx.chunk();
                let deser = KvPayments::new(on_error, currencies.clone(), load.clone());
                chain_owned::<Payment, _>(deser, &ctx.pipeline, "main")
                    .map(|p: Payment| {
                        format!("{} {} {}", p.order_id, p.amount_cents, p.currency).into_bytes()
                    })
                    .sink(
                        TestEncoder,
                        KeyHashRouter,
                        chunk_cfg,
                        ctx.queues,
                        ctx.budget,
                    )
                    .build()
            }
        })
        // ANCHOR_END: chain
        .with_options(RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        })
        .into_runtime(source)?;
    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());

    let p0 = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p0)]);
    let last = handle.push(p0, Some(b"payments"), PAYLOAD);
    handle.wait_committed(HANG, p0, last + 1);
    shutdown.trigger();
    let report = join.join().expect("pipeline thread")?;

    let rows = script.written_rows();
    println!("\npipeline exit: {:?}", report.state);
    println!("rows written ({}): {rows:?}", rows.len());
    assert_eq!(rows, ["1 1299 EUR", "2 500 GBP", "13 1 USD"]);

    // Each bad line is counted under its reason, and the first call's
    // `NotReady` made the chain replay the payload.
    let scraped = exposition.render();
    let dropped = "spate_kv_payments_deser_records_dropped_total";
    assert_eq!(
        metric_value(&scraped, dropped, &[("reason", "malformed")]),
        Some(MALFORMED_LINES)
    );
    assert_eq!(
        metric_value(&scraped, dropped, &[("reason", "unknown_currency")]),
        Some(UNKNOWN_CURRENCY_LINES)
    );
    let replays = metric_sum(&scraped, "spate_deser_not_ready_replays_total", &[]);
    assert!(replays.is_some_and(|n| n >= 1.0), "replays: {replays:?}");

    // Under `on_error: fail`, one bad line fails the whole payload, nothing
    // of it was emitted, and the reason quotes no value.
    let strict_section = component_config(COMPONENT_TYPE, "{ on_error: fail }");
    let strict_on_error = KvPaymentsConfig::from_component_config(&strict_section)?
        .on_error
        .into();
    let mut strict = KvPayments::new(strict_on_error, currencies.clone(), load.clone());
    let mut out = EmitCollector::new();
    let raw =
        raw_payload(b"order_id=1 amount=1.00 currency=EUR\norder_id=2 amount=12x currency=EUR");
    let err = deserialize_until_ready(HANG, &mut strict, &raw, &ack_ref(), &mut out, || {})
        .expect_err("a bad line fails the payload");
    assert_eq!(err.kind(), DeserErrorKind::Malformed);
    assert_eq!(err.reason(), "line 2: `amount` does not hold a valid value");
    assert!(out.records.is_empty(), "nothing emitted before the failure");

    // A splitting deserializer refuses a source that frames each record.
    assert!(
        strict
            .check_source_framing(FramingContract::PerRecord)
            .is_err()
    );
    assert!(
        strict
            .check_source_framing(FramingContract::WholePayload)
            .is_ok()
    );

    // An empty section takes the defaults. An unknown key and another
    // deserializer's section are each refused.
    let empty = KvPaymentsConfig::from_component_config(&component_config(COMPONENT_TYPE, "{}"))
        .expect("an empty section is complete");
    assert_eq!(empty.on_error, ErrorPolicyWire::Skip);
    for (component, body) in [
        (COMPONENT_TYPE, "{ on_error: skip, retries: 3 }"),
        ("json", "{ on_error: skip }"),
    ] {
        let refused = KvPaymentsConfig::from_component_config(&component_config(component, body));
        assert!(refused.is_err(), "{component}: {body} must be refused");
    }

    // A section naming a store is refused, since the format reads no remote
    // system.
    let stored = component_config(COMPONENT_TYPE, "{}").with_store_name("payments");
    assert!(KvPaymentsConfig::from_component_config(&stored).is_err());

    // The loader filled the table and returned, so this does not wait on it.
    drop((strict, load));
    loader.join().expect("currency loader");
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The example is the test. `cargo run --example` still runs `main`;
    /// under `--test` the harness makes `main` an ordinary function and this
    /// its only caller.
    #[test]
    fn runs_to_completion() {
        super::main().expect("the example must run clean");
    }
}
