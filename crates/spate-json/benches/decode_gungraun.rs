//! Instruction counts for this crate's decode paths (gungraun).
//!
//! The sibling `benches/decode_wall.rs` carries the floor any JSON decoder is
//! read against, in cases calling the compiled parser directly. These measure
//! **this crate**: the framing the deserializer applies to a payload, the
//! record emission, and the per-record error isolation that comes with it. A
//! regression in `JsonSerdeDeserializer` would not show up in the floor.
//!
//! The rig itself is `support/decode_rig.rs`, which both tiers compile, so the
//! region counted here is the region the wall tier times.
//!
//! One shape, one payload through one deserializer, parameterized by the
//! framing the payload carries, the target it decodes into, the shape of the
//! document, and what the deserializer is asked to do when a record does not
//! decode.
//!
//! ## The reference cases
//!
//! Four small cases, kept at the size they were first recorded at because
//! resizing them would re-baseline every count taken against them:
//!
//! - `single_typed` / `single_value` — one flat 15-field document, decoded
//!   into a struct and into a dynamically-typed value. The per-record cost
//!   every payload pays, and the two ends of the typing axis.
//! - `ndjson_batch50` — fifty records newline-delimited. Under `Skip`, which
//!   these cases run, this framing isolates errors per line, so it does
//!   per-record bookkeeping the others do not; the gap against `array_batch50`
//!   is what that isolation costs.
//! - `array_batch50` — the same fifty records as one top-level array, decoded
//!   in a single pass and handled atomically on error.
//!
//! ## The error policy
//!
//! The reference cases all decode valid input under the default `Skip`, so
//! nothing in them reaches the error path at all. These do, over
//! [`RECORDS`] records, the same corpus builder at forty times the size, so
//! `ndjson_clean` is a scale-up of `ndjson_batch50` rather than a different
//! workload:
//!
//! - `ndjson_clean` — the denominator: valid input under `Skip`.
//! - `ndjson_syntax_10pct` / `ndjson_type_10pct` — one record in
//!   [`BAD_EVERY`] broken, by truncation and by a type the record cannot hold.
//!   The two reach the failure from opposite ends of the parser, and the pair
//!   is what says whether that matters.
//! - `ndjson_syntax_all` — every record broken, the poison storm, where the
//!   drop counter, the rate limiter's clock read and the discarded parse are
//!   the whole cost and nothing is emitted.
//! - `ndjson_fail_clean` — valid input under `Fail`. This framing decodes
//!   every line into a holding buffer before emitting any of them, so that a
//!   payload that fails part-way emits no prefix; against `ndjson_clean` this
//!   is what that guarantee costs on input that never needed it.
//! - `ndjson_fail_bad_last` — the same corpus with its last record broken, so
//!   everything decodes, nothing is emitted and the buffer is discarded.
//! - `array_clean` / `array_bad_last` — the same pair under the array framing,
//!   broken the same way at the same position. Array error handling is atomic
//!   inside `serde` rather than across a holding buffer, and the pair against
//!   the ndjson one is the only place that difference is priced.
//!
//! ## The key
//!
//! Every case above decodes a keyless payload. These three carry a 36-byte
//! key, a UUID in text form, over the corpora of `ndjson_clean`,
//! `ndjson_fail_clean` and `array_clean`. Each has a keyless twin, so the
//! difference between the two is what the key costs over [`RECORDS`] records:
//!
//! - `ndjson_keyed`, `ndjson_fail_keyed` and `array_keyed`.
//!
//! ## Document shape
//!
//! Every case above is a flat record of seven to fifteen fields. These are the
//! rest of the shape axis, all decoded into a dynamically-typed value so that
//! shape is the only thing varying, and all anchored by `single_value` at the
//! small-and-flat end:
//!
//! - `wide_flat` — a flat object far wider than any struct.
//! - `deep_nested` — documents nested to the decoder's practical depth.
//! - `numeric_array` — almost nothing but number conversion.
//! - `large_string` — one field roughly five orders of magnitude larger than its
//!   neighbors.
//!
//! ## Event lines
//!
//! - `ndjson_events` — [`RECORDS`] lines of about 600 bytes, each a request
//!   log entry nested three objects deep, mostly strings, decoded into a
//!   struct with `String`, `Vec<String>` and string-to-string `HashMap` fields.
//!   That is the line a log or event pipeline decodes, and the one the choice
//!   between the two decode backends is read on. Its framing, policy and
//!   record count are `ndjson_clean`'s, so the pair differs in the record and
//!   nothing else.
//!
//! ## The parser
//!
//! Every case above decodes with the parser of the arm it runs in:
//! `serde_json` in the default arm, `simd-json` in the `simd` arm, whose build
//! turns on the `simd-json` feature and calls `with_simd_json` on the builder.
//! These two never make the call:
//!
//! - `single_typed_serde` and `ndjson_clean_serde` — `single_typed` and
//!   `ndjson_clean` decoded with `serde_json` in every arm. In the default arm
//!   they repeat their twins. In the `simd` arm they count a build with the
//!   feature on and `serde_json` chosen, against their twins in the default
//!   arm, which is what a deserializer built without the call pays for the
//!   choice existing.
//!
//! ## The duplicate-key guard
//!
//! `reject_duplicate_keys` parses each document a second time through a
//! structural visitor that recurses over objects and arrays. It is off in
//! every case above, which keeps them measuring the decode and leaves the
//! guard, a documented second parse, unmeasured. These three turn it on over
//! corpora two shape cases already fix, so each guard count has a guard-off
//! twin and the difference is the guard alone:
//!
//! - `dup_guard_wide` / `dup_guard_deep` — clean input over `wide_flat` and
//!   `deep_nested`: the guard pays in full and the decode still succeeds.
//! - `dup_guard_hit` — `wide_flat` with its *last* key repeating its first, so
//!   the guard walks the whole object before rejecting. Nothing is emitted;
//!   the decode would have succeeded, since the parser is last-value-wins.
//!
//! These three are the only cases in this file observed **not** to be
//! bit-identical from run to run, and the reason is worth knowing before a
//! delta on one of them is read as a regression. The guard's visitor collects
//! the keys it has seen into a set whose hasher draws a fresh seed each time
//! it is built, so the same document hashes into a different number of probes
//! on every run. The set only inserts, so it grows at the same key counts
//! whatever the seed.
//!
//! The spread is usually tiny and occasionally is not. Every other case in
//! this file repeats to the instruction between runs, which is what
//! attributes a guard row's movement to the seed rather than to the runner.
//!
//! So a guard row is not evidence on its own. A change that moved the guard
//! would move `dup_guard_wide` and `dup_guard_deep` together and in proportion,
//! and would leave a mark on the `wide_flat` and `deep_nested` twins these
//! share their corpora with; one guard row moving by a per cent while its twin
//! and its guard-off pair sit still is the hasher.
//!
//! One other thing could in principle move a count without the code moving, and
//! it is worth naming rather than leaving to be rediscovered. The rate limiter
//! behind the skip warning allows five events per ten *seconds*, so a poison
//! case whose warm pass and measured pass together straddled a window roll
//! would emit up to five extra log events on one run and not the next. Nothing
//! observed comes near it: twenty-three of these cases together take 20 to 30
//! seconds in an aarch64 Linux container on a development machine, which bounds
//! any one case's process (valgrind startup, corpus construction, warm pass and
//! measured region together) at a small multiple of a second. A poison row that
//! moved by a few hundred instructions between runs would be this, and would
//! mean the runner had become several times slower rather than that the decode
//! had changed.
//!
//! ## What is left out
//!
//! The matrix is sparse in three directions. The typing axis is exercised only
//! on a single document, because it moves with the payload rather than with
//! the framing. The error axis is exercised only on `ndjson` and `array`,
//! because `single` framing has one record to fail and its error path is the
//! per-record one these already charge, run once. And the shape axis is
//! exercised under the dynamically-typed target, because a struct can only be
//! given one of these shapes at a time; the one typed point on it is the
//! event line. Callgrind runs the workload
//! under emulation, and a case that re-measures a combination two others
//! already fix costs real time on every pull request.
//!
//! Needs valgrind and a same-version `gungraun-runner`, neither of which
//! exists on every developer machine: run it with `cargo xtask bench counted`.

// `library_benchmark` and `library_benchmark_group` expand to public modules,
// functions and constants of their own, none of which carry documentation, so
// the workspace's `missing_docs` lint has nothing to bite on here.
#![expect(missing_docs, reason = "items are generated by gungraun macros")]

use gungraun::{Dhat, LibraryBenchmarkConfig, library_benchmark, library_benchmark_group, main};
use serde_json::Value;
use spate_core::config::ErrorPolicyWire;
use spate_core::deser::Owned;
use spate_json::JsonFraming;

#[path = "support/decode_rig.rs"]
mod decode_rig;
#[path = "support/orders.rs"]
mod orders;
#[path = "support/shapes.rs"]
mod shapes;

use decode_rig::{
    Rig, batch_rig, decode_once, decode_run, decode_run_err, keyed, rig, rig_from, serde_settings,
    shape_rig, warm_rig,
};
use orders::{BAD_EVERY, Corruption, Event, LineItem, Order, RECORDS};

/// The number of records the batch framings carry. Fifty is the same batch
/// size the Avro decode bench uses, so the two are comparable per element.
const BATCH: u64 = 50;

/// Labels for the connector-owned drop counters. Each case runs in its own
/// process, so one pair serves them all.
const LABELS: (&str, &str) = ("bench", "json");

/// [`batch_rig`] and [`shape_rig`] under this binary's labels. The shared rig
/// takes them per call for `tests/bench_fixtures.rs`, which builds several
/// rigs in one process; here there is nothing to separate.
fn batch<P>(
    framing: JsonFraming,
    on_error: ErrorPolicyWire,
    payload: Vec<u8>,
    expect: u64,
) -> Rig<spate_json::JsonSerdeDeserializer<P>>
where
    P: serde::de::DeserializeOwned + Send + 'static,
{
    batch_rig(framing, on_error, payload, expect, LABELS)
}

fn shape(payload: Vec<u8>, guard: bool, expect: u64) -> Rig<spate_json::JsonValueDeserializer> {
    shape_rig(payload, guard, expect, LABELS)
}

fn single_typed_rig() -> Rig<spate_json::JsonSerdeDeserializer<Order>> {
    rig(JsonFraming::Single, orders::order_document(), 1, |b| {
        b.serde_deserializer::<Order>()
    })
}

fn single_typed_serde_rig() -> Rig<spate_json::JsonSerdeDeserializer<Order>> {
    rig_from(
        &serde_settings(JsonFraming::Single),
        orders::order_document(),
        1,
        |b| b.serde_deserializer::<Order>(),
    )
}

fn single_value_rig() -> Rig<spate_json::JsonValueDeserializer> {
    rig(JsonFraming::Single, orders::order_document(), 1, |b| {
        b.value_deserializer()
    })
}

fn ndjson_batch_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    rig(
        JsonFraming::Lines,
        orders::lines_ndjson(BATCH),
        BATCH,
        |b| b.serde_deserializer::<LineItem>(),
    )
}

fn array_batch_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    rig(JsonFraming::Array, orders::lines_array(BATCH), BATCH, |b| {
        b.serde_deserializer::<LineItem>()
    })
}

fn ndjson_clean_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    batch(
        JsonFraming::Lines,
        ErrorPolicyWire::Skip,
        orders::lines_ndjson(RECORDS),
        RECORDS,
    )
}

fn ndjson_clean_serde_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    warm_rig::<Owned<LineItem>, _>(
        serde_settings(JsonFraming::Lines),
        orders::lines_ndjson(RECORDS),
        RECORDS,
        LABELS,
        |b| b.serde_deserializer::<LineItem>(),
    )
}

fn ndjson_bad_rig(
    bad_every: u64,
    how: Corruption,
) -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    batch(
        JsonFraming::Lines,
        ErrorPolicyWire::Skip,
        orders::lines_ndjson_bad_every(RECORDS, bad_every, how),
        orders::good_lines(RECORDS, bad_every),
    )
}

fn ndjson_fail_clean_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    batch(
        JsonFraming::Lines,
        ErrorPolicyWire::Fail,
        orders::lines_ndjson(RECORDS),
        RECORDS,
    )
}

fn ndjson_fail_bad_last_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    batch(
        JsonFraming::Lines,
        ErrorPolicyWire::Fail,
        orders::lines_ndjson_bad_last(RECORDS, Corruption::TypeMismatch),
        0,
    )
}

fn array_clean_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    batch(
        JsonFraming::Array,
        ErrorPolicyWire::Skip,
        orders::lines_array(RECORDS),
        RECORDS,
    )
}

fn events_rig() -> Rig<spate_json::JsonSerdeDeserializer<Event>> {
    batch(
        JsonFraming::Lines,
        ErrorPolicyWire::Skip,
        orders::events_ndjson(RECORDS),
        RECORDS,
    )
}

fn array_bad_last_rig() -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    batch(
        JsonFraming::Array,
        ErrorPolicyWire::Skip,
        orders::lines_array_bad_last(RECORDS),
        0,
    )
}

// Each case returns its rig rather than dropping it: a value moved into the
// benchmark function is dropped inside the collected region, which would
// charge the count for tearing the deserializer down. A `///` comment is a
// `#[doc]` attribute, which `#[library_benchmark]` rejects.
#[library_benchmark]
#[bench::single_typed(single_typed_rig())]
#[bench::single_typed_serde(single_typed_serde_rig())]
fn decode_typed(
    mut rig: Rig<spate_json::JsonSerdeDeserializer<Order>>,
) -> Rig<spate_json::JsonSerdeDeserializer<Order>> {
    decode_once::<Owned<Order>, _>(&mut rig);
    rig
}

#[library_benchmark]
#[bench::single_value(single_value_rig())]
fn decode_value(
    mut rig: Rig<spate_json::JsonValueDeserializer>,
) -> Rig<spate_json::JsonValueDeserializer> {
    decode_once::<Owned<Value>, _>(&mut rig);
    rig
}

#[library_benchmark]
#[bench::ndjson_batch50(ndjson_batch_rig())]
#[bench::array_batch50(array_batch_rig())]
fn decode_framed(
    mut rig: Rig<spate_json::JsonSerdeDeserializer<LineItem>>,
) -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    decode_once::<Owned<LineItem>, _>(&mut rig);
    rig
}

// The error-policy cases that return `Ok`: valid input, partially poisoned
// input under `Skip`, and the array framing dropping a payload whole.
#[library_benchmark]
#[bench::ndjson_clean(ndjson_clean_rig())]
#[bench::ndjson_clean_serde(ndjson_clean_serde_rig())]
#[bench::ndjson_syntax_10pct(ndjson_bad_rig(BAD_EVERY, Corruption::Syntax))]
#[bench::ndjson_type_10pct(ndjson_bad_rig(BAD_EVERY, Corruption::TypeMismatch))]
#[bench::ndjson_syntax_all(ndjson_bad_rig(1, Corruption::Syntax))]
#[bench::ndjson_fail_clean(ndjson_fail_clean_rig())]
#[bench::array_clean(array_clean_rig())]
#[bench::array_bad_last(array_bad_last_rig())]
#[bench::ndjson_keyed(keyed(ndjson_clean_rig()))]
#[bench::ndjson_fail_keyed(keyed(ndjson_fail_clean_rig()))]
#[bench::array_keyed(keyed(array_clean_rig()))]
fn decode_batch(
    mut rig: Rig<spate_json::JsonSerdeDeserializer<LineItem>>,
) -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    assert_eq!(
        decode_run::<Owned<LineItem>, _>(&mut rig),
        rig.expect,
        "the framing emitted a different count"
    );
    rig
}

// The nested event lines, under the same framing, policy and record count as
// `ndjson_clean`.
#[library_benchmark]
#[bench::ndjson_events(events_rig())]
fn decode_events(
    mut rig: Rig<spate_json::JsonSerdeDeserializer<Event>>,
) -> Rig<spate_json::JsonSerdeDeserializer<Event>> {
    assert_eq!(
        decode_run::<Owned<Event>, _>(&mut rig),
        rig.expect,
        "the framing emitted a different count"
    );
    rig
}

// The one case whose payload must fail the whole call. Split out because the
// assertion is the opposite one, and because a `Fail` fixture that decoded
// cleanly would otherwise pass as a fast version of `ndjson_fail_clean`.
#[library_benchmark]
#[bench::ndjson_fail_bad_last(ndjson_fail_bad_last_rig())]
fn decode_batch_failing(
    mut rig: Rig<spate_json::JsonSerdeDeserializer<LineItem>>,
) -> Rig<spate_json::JsonSerdeDeserializer<LineItem>> {
    assert_eq!(
        decode_run_err::<Owned<LineItem>, _>(&mut rig),
        rig.expect,
        "an atomic framing emitted a record before failing"
    );
    rig
}

// The shape axis, and the duplicate-key guard over two of the same corpora.
#[library_benchmark]
#[bench::wide_flat(shape(shapes::wide_flat(), false, 1))]
#[bench::deep_nested(shape(shapes::deep_nested(), false, 1))]
#[bench::numeric_array(shape(shapes::numeric_array(), false, 1))]
#[bench::large_string(shape(shapes::large_string(), false, 1))]
#[bench::dup_guard_wide(shape(shapes::wide_flat(), true, 1))]
#[bench::dup_guard_deep(shape(shapes::deep_nested(), true, 1))]
#[bench::dup_guard_hit(shape(shapes::wide_flat_duplicate_key(), true, 0))]
fn decode_shape(
    mut rig: Rig<spate_json::JsonValueDeserializer>,
) -> Rig<spate_json::JsonValueDeserializer> {
    assert_eq!(
        decode_run::<Owned<Value>, _>(&mut rig),
        rig.expect,
        "the document emitted a different count"
    );
    rig
}

library_benchmark_group!(
    name = decode;
    benchmarks =
        decode_typed,
        decode_value,
        decode_framed,
        decode_batch,
        decode_events,
        decode_batch_failing,
        decode_shape
);

// DHAT is scoped as an extra tool rather than a callgrind argument: the
// callgrind invocation, and so every `Ir` baseline, is bit-identical with
// and without it. `--num-callers=500` (the maximum) keeps allocation stacks
// deep enough to attribute to the decode under measurement rather than to
// whichever frame the default depth of 4 happens to cut at.
main!(
    config = LibraryBenchmarkConfig::default().tool(Dhat::with_args(["--num-callers=500"])),
    library_benchmark_groups = decode
);
