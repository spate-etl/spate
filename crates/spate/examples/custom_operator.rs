//! Writing custom operators.
//!
//! Operators in `spate` are mostly **stateful closures** over the push model:
//! `map`, `filter`, `flat_map`, and `try_map` compose statically into one
//! loop, and a closure capturing its own state (here a dedup set) is a full
//! custom operator. An operator that needs a hook at the end of each batch, or
//! output that borrows from state it holds, implements [`spate::ops::Stage`]
//! and joins the chain through `ChainBuilder::stage`.
//!
//! Four chains are driven here: one over owned records, where bare closures
//! infer everywhere, one over records that borrow the source buffer, which
//! the `map_rec` tier handles, one that filters on a payload's headers, and
//! one with a user stage that tags each order with a region.
//!
//! This example drives a chain by hand (poll a batch, push it through,
//! flush), which is what a pipeline thread does in production. It bypasses
//! the runtime; for a full assembly around a chain like this one, see
//! `memory_pipeline.rs` and `spate::pipeline::Pipeline`:
//!
//! ```sh
//! cargo run -p spate --example custom_operator
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  extending
// INDEX-GOAL:  drive a chain of stateful operators and a user stage over owned and borrowed records by hand
// INDEX-TECH:  no infrastructure
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use spate::backpressure::InflightBudget;
use spate::checkpoint::{AckRef, Checkpointer};
use spate::deser::{Attributed, Deserializer, EmitRecord, Owned, RecFamily, WithAttributes};
use spate::error::{DeserError, ErrorPolicy};
use spate::hash::{QualityMap, QualitySet};
use spate::ops::{ChunkConfig, Collector, PushOutcome, Stage, StageOutput, chain_owned};
use spate::record::{OwnedAttributes, PartitionId, RawPayload, Record};
use spate::sink::{KeyHashRouter, shard_queues};
use spate::source::{LaneId, PayloadBatch, Source, SourceCtx, SourceEvent, SourceLane};
use spate_test::{TestDeserializer, TestEncoder, scripted_source};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

// ─── A borrowing record family ──────────────────────────────────────────

/// One order header, holding the order's id and the customer who placed it,
/// still pointing into the payload buffer the source lane handed the chain,
/// so decoding copies nothing out of it.
#[derive(Debug)]
struct OrderHeader<'buf> {
    order_id: &'buf str,
    customer_id: &'buf str,
}

/// The family tag: a type-level function from a buffer lifetime to the
/// record type. It lets a lifetime-parameterized record cross the chain's
/// generic boundaries.
struct OrderHeaderF;

impl RecFamily for OrderHeaderF {
    type Rec<'buf> = OrderHeader<'buf>;
}

/// Splits `<order_id>|<customer_id>` payloads into borrowed order headers.
struct OrderHeaderDeser;

impl Deserializer<OrderHeaderF> for OrderHeaderDeser {
    fn component_type(&self) -> &str {
        "order_header"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, OrderHeader<'buf>>,
    ) -> Result<(), DeserError> {
        let text =
            std::str::from_utf8(raw.bytes).map_err(|e| DeserError::malformed(e.to_string()))?;
        let (order_id, customer_id) = text.split_once('|').ok_or(DeserError::malformed(
            "order header has no customer field".to_string(),
        ))?;
        let _ = out.emit(Record {
            payload: OrderHeader {
                order_id,
                customer_id,
            },
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

/// The `map_rec` stage: a borrowed order header in, the owned billing key the
/// sink stores out. A `fn` item satisfies the stage's higher-ranked bound at
/// every buffer lifetime; the call site explains the bound.
fn billing_key(order: OrderHeader<'_>) -> Vec<u8> {
    format!("{}/{}", order.customer_id, order.order_id).into_bytes()
}

// ─── Payload attributes ─────────────────────────────────────────────────

/// Sets each payload's attributes, as a source whose client reports headers
/// does. The scripted source this example polls reports none.
struct WithHeaders<'a, B> {
    batch: B,
    headers: &'a [OwnedAttributes],
    next: usize,
}

impl<'a, B: PayloadBatch<'a>> PayloadBatch<'a> for WithHeaders<'a, B> {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        let payload = self.batch.next_payload()?;
        let headers = self.headers.get(self.next)?;
        self.next += 1;
        Some(payload.with_attributes(headers.as_attributes()))
    }

    fn ack(&self) -> &AckRef {
        self.batch.ack()
    }
}

// ANCHOR: attributes_fns
/// Keeps a record whose payload carried the header `tenant: acme`. A
/// producer can repeat a header, and `last` reads the last one it wrote.
fn for_acme(rec: &Attributed<'_, Vec<u8>>) -> bool {
    rec.attributes.last("tenant").and_then(|h| h.value) == Some(&b"acme"[..])
}

/// Drops the attributes once the filter has read them, so the stages after it
/// and the sink see the plain value.
fn value_of(rec: Attributed<'_, Vec<u8>>) -> Vec<u8> {
    rec.value
}
// ANCHOR_END: attributes_fns

// ─── A user stage ───────────────────────────────────────────────────────

/// An order tagged with the region of the customer who placed it. The order id
/// borrows from the payload and the region from the stage's region table.
struct RegionalOrder<'a> {
    order_id: &'a str,
    region: &'a str,
}

struct RegionalOrderF;

impl RecFamily for RegionalOrderF {
    type Rec<'a> = RegionalOrder<'a>;
}

/// The customer-to-region table, which another thread may replace while the
/// pipeline runs.
type Regions = Arc<Mutex<Arc<QualityMap<String, String>>>>;

// ANCHOR: stage
/// Tags each order with its customer's region. The stage reads the current
/// table once per batch and releases it at the end of the batch, so a table
/// replaced in between takes effect at the next batch.
#[derive(Clone)]
struct TagRegion {
    regions: Regions,
    current: Option<Arc<QualityMap<String, String>>>,
}

impl Stage for TagRegion {
    const COMPONENT_TYPE: &'static str = "tag_region";
    type In = OrderHeaderF;
    type Out = RegionalOrderF;

    fn push<'buf, N>(&mut self, order: OrderHeader<'buf>, out: &mut StageOutput<'_, N>)
    where
        N: for<'b> Collector<RegionalOrder<'b>>,
    {
        let regions = self.current.get_or_insert_with(|| {
            let table = self.regions.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(&*table)
        });
        match regions.get(order.customer_id) {
            Some(region) => {
                out.emit(RegionalOrder {
                    order_id: order.order_id,
                    region,
                });
            }
            // The text is logged, so it names no customer.
            None => out.error("customer has no region"),
        }
    }

    fn on_batch_end(&mut self) {
        self.current = None;
    }
}
// ANCHOR_END: stage

/// The row the region chain's sink stores.
fn region_key(order: RegionalOrder<'_>) -> Vec<u8> {
    format!("{}/{}", order.region, order.order_id).into_bytes()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    spate::telemetry::init(spate::telemetry::LogFormat::Pretty, "info");

    // A chain: dedup (stateful flat_map) → validate (try_map with a
    // per-stage error policy) → uppercase (map).
    let (queues, mut receivers) = shard_queues(1, 16);
    let budget = Arc::new(InflightBudget::new());

    // ANCHOR: chain
    let mut seen: QualitySet<Vec<u8>> = QualitySet::default();
    let mut chain =
        chain_owned::<Vec<u8>, _>(TestDeserializer::passthrough(), "custom_operator", "words")
            // Custom operator #1: stateful deduplication. `flat_map` emits
            // 0..N records; emitting zero drops the duplicate. Its ack share is
            // released, and a drop counts as success rather than loss.
            .flat_map::<Owned<Vec<u8>>, _>(move |word, out| {
                if seen.insert(word.clone()) {
                    out.emit(word);
                }
            })
            // Custom operator #2: record-level validation. `Skip` drops bad
            // records and counts them in metrics; `Fail` would stop the
            // pipeline instead.
            .try_map(
                |word: Vec<u8>| {
                    if word.iter().all(u8::is_ascii_alphabetic) {
                        Ok(word)
                    } else {
                        Err("non-alphabetic word")
                    }
                },
                ErrorPolicy::Skip,
            )
            .map(|word: Vec<u8>| word.to_ascii_uppercase())
            .sink(
                TestEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                queues,
                budget,
            )
            .build();
    // ANCHOR_END: chain

    // Drive it the way a pipeline thread does: poll a batch from a lane,
    // push it through the chain, flush the terminal buffers.
    let mut cp = Checkpointer::new();
    let (mut source, handle) = scripted_source();
    source.open(SourceCtx::new(cp.handle()))?;
    let p0 = PartitionId(0);
    cp.begin_epoch(&[p0], 1);
    handle.assign_lanes(&[(LaneId(0), p0)]);
    let SourceEvent::LanesAssigned(mut lanes) = source.poll_events(Duration::from_millis(100))?
    else {
        panic!("expected assignment");
    };

    for word in ["hello", "world", "hello", "rust", "n0pe", "world"] {
        handle.push(p0, None, word.as_bytes());
    }

    let mut batch = lanes[0]
        .poll(64, Duration::from_millis(200))?
        .expect("records queued");
    assert!(matches!(chain.push_batch(&mut batch, 0), PushOutcome::Done));
    drop(batch);
    assert!(matches!(chain.flush(), PushOutcome::Done));

    // What came out the other end: duplicates and the invalid word gone.
    let mut rows = Vec::new();
    while let Ok(chunk) = receivers[0].try_recv() {
        rows.extend(
            spate_test::decode_rows(&chunk.frame)
                .into_iter()
                .map(|r| String::from_utf8_lossy(&r).into_owned()),
        );
    }
    println!("deduped + validated + uppercased: {rows:?}");
    assert_eq!(rows, ["HELLO", "WORLD", "RUST"]);

    // ─── The borrowed tier: what `map_rec` is for ───────────────────────
    //
    // The chain above is over an *owned* family: `Owned<Vec<u8>>` means
    // `Rec<'buf> = Vec<u8>` whatever `'buf` is, so `map`'s bound is a plain
    // `FnMut(T) -> U` with no lifetime to quantify over and bare closures
    // infer. The chain below decodes into records that borrow the lane's
    // payload buffer, and there `map`/`try_map` are not offered at all:
    // both are defined only on a builder whose current family is
    // `Owned<T>`, because the family-generic bound they would need,
    //
    //     G: for<'buf> FnMut(CurF::Rec<'buf>) -> NF::Rec<'buf>
    //
    // puts `'buf` only inside associated types and rustc rejects it at the
    // *definition* site with E0582. Nothing to do with ownership or with
    // borrowck: the bound cannot be written.
    //
    // A borrowing family transforms through `map_rec`/`try_map_rec`
    // instead, whose bound goes through the helper trait
    // `spate::ops::MapFn<In, Out>` (`spate::ops::TryMapFn<In, Out, Err>`
    // for the fallible one): `In` and `Out` are ordinary trait parameters
    // rather than an associated-type binding, so `for<'buf>` over them is
    // legal. Same transformation, a bound the compiler accepts.
    //
    // Pass a `fn` item, as the builder's docs advise: it is higher-ranked
    // by construction and satisfies the bound at every lifetime, where a
    // closure does so only when the compiler infers a higher-ranked
    // signature for it. `filter`, `inspect` and `flat_map` serve both
    // tiers from one method. Their output family, where they have one,
    // sits in an argument type (`&mut Emitter<'_, OutF>`) rather than in
    // an `Output` binding, so the same `for<'buf>` bound stays legal and
    // the `filter` below takes an ordinary closure.
    let (order_queues, mut order_receivers) = shard_queues(1, 16);
    let order_budget = Arc::new(InflightBudget::new());
    // (`chain` by its full path: the owned chain above already took the
    // name.)
    let mut orders =
        spate::ops::chain::<OrderHeaderF, _>(OrderHeaderDeser, "custom_operator", "orders")
            .filter(|order: &OrderHeader<'_>| !order.order_id.is_empty())
            .map_rec::<Owned<Vec<u8>>, _>(billing_key)
            .sink(
                TestEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                order_queues,
                order_budget,
            )
            .build();

    // Same drive loop, same lane: three order headers, the middle one with no
    // order id for the `filter` to drop.
    for payload in ["o-17|cust-2", "|cust-2", "o-18|cust-3"] {
        handle.push(p0, None, payload.as_bytes());
    }
    let mut batch = lanes[0]
        .poll(64, Duration::from_millis(200))?
        .expect("order headers queued");
    assert!(matches!(
        orders.push_batch(&mut batch, 0),
        PushOutcome::Done
    ));
    drop(batch);
    assert!(matches!(orders.flush(), PushOutcome::Done));

    let mut billed = Vec::new();
    while let Ok(chunk) = order_receivers[0].try_recv() {
        billed.extend(
            spate_test::decode_rows(&chunk.frame)
                .into_iter()
                .map(|r| String::from_utf8_lossy(&r).into_owned()),
        );
    }
    println!("billing keys off borrowed records: {billed:?}");
    assert_eq!(billed, ["cust-2/o-17", "cust-3/o-18"]);

    // ─── Reading a payload's headers ────────────────────────────────────
    //
    // `WithAttributes` wraps the deserializer, so each record carries the
    // headers of the payload it came from. That family borrows the payload,
    // so `map_rec` with a `fn` item maps each record back to its value before
    // `map` and the sink.
    let (tenant_queues, mut tenant_receivers) = shard_queues(1, 16);
    let tenant_budget = Arc::new(InflightBudget::new());
    // ANCHOR: attributes
    let mut tenants = spate::ops::chain(
        WithAttributes(TestDeserializer::passthrough()),
        "custom_operator",
        "tenants",
    )
    .filter(for_acme)
    .map_rec::<Owned<Vec<u8>>, _>(value_of)
    .map(|order: Vec<u8>| order.to_ascii_uppercase())
    .sink(
        TestEncoder,
        KeyHashRouter,
        ChunkConfig::default(),
        tenant_queues,
        tenant_budget,
    )
    .build();
    // ANCHOR_END: attributes

    let headers = [
        OwnedAttributes::new().with_header(b"tenant", Some(b"acme")),
        OwnedAttributes::new().with_header(b"tenant", Some(b"globex")),
        OwnedAttributes::new(),
    ];
    for payload in ["o-19", "o-20", "o-21"] {
        handle.push(p0, None, payload.as_bytes());
    }
    let mut batch = WithHeaders {
        batch: lanes[0]
            .poll(64, Duration::from_millis(200))?
            .expect("orders queued"),
        headers: &headers,
        next: 0,
    };
    assert!(matches!(
        tenants.push_batch(&mut batch, 0),
        PushOutcome::Done
    ));
    drop(batch);
    assert!(matches!(tenants.flush(), PushOutcome::Done));

    let mut acme = Vec::new();
    while let Ok(chunk) = tenant_receivers[0].try_recv() {
        acme.extend(
            spate_test::decode_rows(&chunk.frame)
                .into_iter()
                .map(|r| String::from_utf8_lossy(&r).into_owned()),
        );
    }
    println!("orders with the acme tenant header: {acme:?}");
    assert_eq!(acme, ["O-19"]);

    // ─── A user stage ───────────────────────────────────────────────────
    //
    // `TagRegion` holds the table its output borrows from, and releases it at
    // the end of each batch. Under `Skip`, an order whose customer has no
    // region is dropped and counted.
    let (region_queues, mut region_receivers) = shard_queues(1, 16);
    let region_budget = Arc::new(InflightBudget::new());
    let table: QualityMap<String, String> = [("cust-2", "eu-west"), ("cust-3", "us-east")]
        .into_iter()
        .map(|(customer, region)| (customer.to_owned(), region.to_owned()))
        .collect();
    let regions: Regions = Arc::new(Mutex::new(Arc::new(table)));
    // ANCHOR: stage_chain
    let tag_region = TagRegion {
        regions: Arc::clone(&regions),
        current: None,
    };
    let mut tagged =
        spate::ops::chain::<OrderHeaderF, _>(OrderHeaderDeser, "custom_operator", "regions")
            .stage(tag_region, ErrorPolicy::Skip)
            .map_rec::<Owned<Vec<u8>>, _>(region_key)
            .sink(
                TestEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                region_queues,
                region_budget,
            )
            .build();
    // ANCHOR_END: stage_chain

    for payload in ["o-22|cust-2", "o-23|cust-9", "o-24|cust-3"] {
        handle.push(p0, None, payload.as_bytes());
    }
    let mut batch = lanes[0]
        .poll(64, Duration::from_millis(200))?
        .expect("orders queued");
    assert!(matches!(
        tagged.push_batch(&mut batch, 0),
        PushOutcome::Done
    ));
    drop(batch);

    // A replaced table takes effect at the next batch.
    let mut next: QualityMap<String, String> = QualityMap::default();
    next.insert("cust-9".to_owned(), "ap-south".to_owned());
    *regions.lock().unwrap_or_else(PoisonError::into_inner) = Arc::new(next);
    handle.push(p0, None, b"o-25|cust-9");
    let mut batch = lanes[0]
        .poll(64, Duration::from_millis(200))?
        .expect("an order queued");
    assert!(matches!(
        tagged.push_batch(&mut batch, 0),
        PushOutcome::Done
    ));
    drop(batch);
    assert!(matches!(tagged.flush(), PushOutcome::Done));

    let mut by_region = Vec::new();
    while let Ok(chunk) = region_receivers[0].try_recv() {
        by_region.extend(
            spate_test::decode_rows(&chunk.frame)
                .into_iter()
                .map(|r| String::from_utf8_lossy(&r).into_owned()),
        );
    }
    println!("orders by region: {by_region:?}");
    assert_eq!(by_region, ["eu-west/o-22", "us-east/o-24", "ap-south/o-25"]);

    // The checkpoint side saw everything resolve (drops included).
    drop(chain); // releases the acks parked in received-but-undropped chunks
    drop(orders);
    drop(tenants);
    drop(tagged);
    cp.drain();
    println!("committable watermarks: {:?}", cp.take_watermarks());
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
