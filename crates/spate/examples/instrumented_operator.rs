//! Counting what an operator *you wrote* is doing.
//!
//! The engine measures the stages it owns (records in, bytes out, flush
//! durations), but it cannot see what your business logic means: how many of
//! these records are refunds, how many line items an order carried.
//! [`ChainCtx::meter`] covers that. It hands the chain factory a
//! [`Meter`](spate::metrics::Meter) already labeled with this pipeline and the
//! component you name, so the series you mint from it join the framework's in
//! a query instead of sitting in a namespace of their own.
//!
//! The shape to copy is **mint at build time, close the handle over the
//! closure**. An operator takes a closure and hands it no per-record context,
//! so a handle reaches the record path by being captured. Capturing an
//! already-resolved handle keeps name and label lookup off that path
//! (INV-8). This example is that pattern end to end, and it finishes by
//! reading the rendered Prometheus exposition, so it shows the series and
//! their labels arriving rather than a family registering:
//!
//! ```sh
//! cargo run -p spate --example instrumented_operator
//! ```
//!
//! For custom metrics *outside* a pipeline (the raw facade, a standalone
//! `Meter`, a framework stage handle), see `custom_metrics.rs`.
//!
//! [`ChainCtx::meter`]: spate::pipeline::ChainCtx::meter

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  operating
// INDEX-GOAL:  count what an operator you wrote is doing
// INDEX-TECH:  the Meter API
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use spate::prelude::*;
use spate::source::LaneId;
use spate_test::{TestDeserializer, TestEncoder, capture_sink, scripted_source};
use std::time::Duration;

// ANCHOR: metrics
spate::metric_label! {
    /// Where the event came from.
    struct Channel: "channel";
}

spate::metric! {
    /// Orders that the storefront received.
    ORDERS_TOTAL: CounterFamily<Channel> = "orders_total";
    /// Refunds that the storefront received.
    REFUNDS_TOTAL: CounterFamily<Channel> = "refunds_total";
    /// Line items in the orders.
    LINE_ITEMS_TOTAL: CounterFamily<()> = "line_items_total";
    /// The value of one order.
    ORDER_VALUE_DOLLARS: HistogramFamily<()> = "order_value_dollars";
}
// ANCHOR_END: metrics

/// `pipeline.name` is the `pipeline` label on every series the `Meter` mints,
/// and the exposition assertions at the end of `main` match on it.
///
/// The exporter stays on, since the assertions render through it, while
/// `admin.listen: none` asks for no HTTP server, because nothing here scrapes
/// one. A deployment names an address instead and Prometheus reads `/metrics`
/// off it; the exposition is the same either way. Starting an exporter that
/// no server publishes draws a warning at startup naming this pattern.
const CONFIG: &str = r#"
pipeline: { name: storefront-orders, threads: 1 }
admin: { listen: none }
checkpoint: { interval: 200ms }
source: { scripted: {} }
sink: { capture: {} }
"#;

/// One storefront event: `kind,order_id,line_items,amount`.
struct Event<'a> {
    kind: &'a str,
    order_id: &'a str,
    line_items: u64,
    amount: f64,
}

/// Parsing is the operator's own business; nothing here is framework API.
/// Unparseable input yields `None`; the chain drops it below. The fields
/// borrow from `record` and cost no allocation, so each stage that needs one
/// calls this rather than carrying an owned event down the chain.
fn parse(record: &[u8]) -> Option<Event<'_>> {
    let mut fields = std::str::from_utf8(record).ok()?.split(',');
    Some(Event {
        kind: fields.next()?,
        order_id: fields.next()?,
        line_items: fields.next()?.parse().ok()?,
        amount: fields.next()?.parse().ok()?,
    })
}

#[expect(
    clippy::disallowed_methods,
    reason = "the example joins the pipeline thread before it returns"
)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    spate::telemetry::init(spate::telemetry::LogFormat::Pretty, "info");
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(CONFIG)?)?;

    // `from_config` installed the exporter before any handle can exist, which
    // is the ordering that lets the handles below record into something. The
    // handle is cheap to clone; keep one, because the builder is consumed by
    // assembly and the assertions at the end render from it.
    let exposition = pipeline.metrics().clone();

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
        .chains(|ctx| {
            let chunk_cfg = ctx.chunk();

            // ── 1. A Meter scoped to this pipeline and this component ────────
            // `ctx.meter` fills in the pipeline name from the config; you name
            // the component instance ("checkout") and its type ("inspect").
            // Those three become the standard labels on everything minted
            // below, so these series join the engine's own on a dashboard.
            // Names land under the `spate_custom_` bucket, the namespace
            // reserved for pipeline authors, and you declare the LOCAL name, so
            // there is no prefix to typo and no way to collide with a
            // framework family.
            let meter = ctx.meter("checkout", "inspect");

            // ── 2. Handles minted HERE, at chain-build time (INV-8) ──────────
            // This factory runs once per pipeline thread, before a single
            // record flows. Resolving a name or building a label set on the
            // per-record path is the thing not to do: it is a registry lookup
            // per record where this is a lookup per thread. What crosses into
            // the closure is the resolved handle, which is `Arc`-backed. When
            // the runtime runs several pipeline threads, each thread mints
            // its own handle for the same series and their counts sum.
            //
            // Per-instance identity belongs in a label, not in the name:
            // `channel` here keeps `orders_total` low-cardinality and still
            // lets a query break the count down.
            let orders = meter.counter(&ORDERS_TOTAL, Channel::new("web"));
            let refunds = meter.counter(&REFUNDS_TOTAL, Channel::new("web"));
            let line_items = meter.counter(&LINE_ITEMS_TOTAL, ());
            // Not a `*_duration_seconds` name, so the exporter renders this one
            // as a summary (quantiles plus `_sum`/`_count`) rather than with
            // the duration buckets it applies to that suffix.
            let order_value = meter.histogram(&ORDER_VALUE_DOLLARS, ());

            chain_owned::<Vec<u8>, _>(TestDeserializer::split_on(b'\n'), &ctx.pipeline, "checkout")
                // ── 3. `.inspect` — an observation-only stage ────────────────
                // It sees `&record` and returns nothing, so whatever it does,
                // the records reaching the filter below are the ones that
                // arrived. Every arm names the kind it counts: a kind this
                // component does not measure falls through uncounted rather
                // than landing in whichever arm is the catch-all.
                .inspect(move |record: &Vec<u8>| {
                    let Some(event) = parse(record) else { return };
                    match event.kind {
                        "order" => {
                            orders.increment(1);
                            line_items.increment(event.line_items);
                            order_value.record(event.amount);
                        }
                        "refund" => refunds.increment(1),
                        _ => {}
                    }
                })
                // Only orders reach this sink; refunds are settled elsewhere
                // and unparseable lines are noise. The refund counter above
                // already saw the refund, because `.inspect` sits ahead of
                // this stage.
                .filter(|record: &Vec<u8>| parse(record).is_some_and(|event| event.kind == "order"))
                .map(|record: Vec<u8>| {
                    let event = parse(&record).expect("filtered to parseable orders");
                    format!("{}={:.2}", event.order_id, event.amount).into_bytes()
                })
                .sink(
                    TestEncoder,
                    KeyHashRouter,
                    chunk_cfg,
                    ctx.queues,
                    ctx.budget,
                )
                .build()
        })
        // ANCHOR_END: chain
        .with_options(RuntimeOptions {
            handle_signals: false, // the demo triggers shutdown itself
            ..RuntimeOptions::default()
        })
        .into_runtime(source)?;
    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());

    // One payload, five newline-separated events: three orders carrying six
    // line items between them, one refund, and one line the parser rejects.
    let p0 = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p0)]);
    let last = handle.push(
        p0,
        Some(b"storefront"),
        concat!(
            "order,1042,3,129.99\n",
            "order,1043,1,19.50\n",
            "refund,1042,1,19.50\n",
            "order,1044,2,64.00\n",
            "heartbeat"
        )
        .as_bytes(),
    );

    handle.wait_committed(spate_test::HANG, p0, last + 1);
    shutdown.trigger();
    let report = join.join().expect("pipeline thread")?;

    let rows = script.written_rows();
    assert_eq!(
        rows.len(),
        3,
        "three orders; the refund and the junk line went"
    );

    // ── 4. Read the exposition, and assert the wiring ───────────────────────
    // This is what a scrape of `/metrics` returns. The assertions below match
    // the rendered text: the full series, its labels and its value. A test
    // that only checks the family name passes just as happily against a
    // handle nothing ever increments.
    let scraped = exposition.render();
    let labels = r#"pipeline="storefront-orders",component="checkout",component_type="inspect""#;
    for series in [
        format!(r#"spate_custom_orders_total{{{labels},channel="web"}} 3"#),
        format!(r#"spate_custom_refunds_total{{{labels},channel="web"}} 1"#),
        format!(r#"spate_custom_line_items_total{{{labels}}} 6"#),
        format!(r#"spate_custom_order_value_dollars_count{{{labels}}} 3"#),
    ] {
        assert!(
            scraped.contains(&series),
            "missing from the exposition: {series}"
        );
    }

    for line in scraped.lines().filter(|l| l.starts_with("spate_custom_")) {
        println!("{line}");
    }
    println!("\npipeline exit: {:?}", report.state);
    println!("rows written ({}): {rows:?}", rows.len());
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
