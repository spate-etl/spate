//! Load run: datagen → Avro → flat_map → ClickHouse **Native**, for measuring
//! how fast a sink takes rows.
//!
//! The chain follows `kafka_avro_flatmap_clickhouse.rs` without its
//! `qty > 0` filter. It decodes the whole event
//! union and keeps placed orders, and the broker is taken out.
//! [`DatagenSource`] generates Avro storefront events in-process,
//! unthrottled, on 32 partitions, and the chain explodes each placed order
//! into one row per line. The sink is sized like a production one: 32 shards,
//! four inserts in flight per shard, batches of up to 1,048,576 rows. With no
//! broker to read from, the pipeline threads and the sink set the rate.
//!
//! # Measuring with it
//!
//! Rows are counted on the server. The config sets `exporter: none`, so the
//! chain's own counters record nothing. Read `SELECT count()` from the table at two instants and divide by the
//! time between them; this keeps warm-up and the end of the run out of the
//! rate.
//!
//! The seed is fixed, so two runs with the same `SPATE_LOAD_COUNT` write the
//! same rows. Two builds of this example therefore measure the same work.
//! `count` is in events; each placed order becomes one to five rows, and
//! payments and refunds become none.
//!
//! On exit the example prints one JSON line:
//!
//! ```json
//! {"available_parallelism":32,"compression":"lz4","io_threads":2,"state":"completed","threads":null,"wall_ms":8123}
//! ```
//!
//! `wall_ms` runs from the start of `run` to its return. `threads` is
//! `null` when the config leaves it to the runtime to derive. The run ends on
//! its own once the source has generated `count` events, or drains on
//! SIGTERM.
//!
//! # Run it
//!
//! Needs ClickHouse (`CLICKHOUSE_URL`, `CLICKHOUSE_PASSWORD`) and the target
//! table:
//!
//! ```sql
//! CREATE TABLE order_lines (
//!     order_id    UInt64,
//!     placed_at   DateTime64(3),
//!     sku         LowCardinality(String),
//!     qty         UInt32,
//!     unit_cents  UInt32
//! ) ENGINE = MergeTree ORDER BY (order_id, sku)
//! SETTINGS non_replicated_deduplication_window = 100;
//! ```
//!
//! ```sh
//! SPATE_LOAD_COUNT=50000000 cargo run --release -p spate \
//!   --features datagen-apache-avro,avro,clickhouse --example clickhouse_load
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  operating
// INDEX-GOAL:  measure how fast a sharded ClickHouse sink takes generated rows
// INDEX-TECH:  datagen, Avro and ClickHouse Native
// INDEX-NEEDS: ClickHouse

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::{Deserialize, Serialize};
use spate::avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection};
use spate::clickhouse::{
    self, ClickHouseCompression, ClickHouseRow, ClickHouseSinkConfig, DateTime64Millis,
};
use spate::datagen::{DatagenSource, EVENT_SCHEMA_JSON};
use spate::prelude::*;
use spate::record::{Record, stable_key_hash};
use spate::sink::RecordRouter;
use std::path::Path;
use std::time::Instant;

/// One generated event. The writer schema is a top-level Avro union, whose
/// branch index selects the variant **positionally**, so the variants stay in
/// the union's declaration order. Only placed orders produce rows.
#[derive(Debug, Deserialize)]
enum StorefrontEvent {
    OrderPlaced(OrderPlaced),
    PaymentCaptured(serde::de::IgnoredAny),
    RefundIssued(serde::de::IgnoredAny),
}

/// The fields of a placed order the rows need.
#[derive(Debug, Deserialize)]
struct OrderPlaced {
    order_id: u64,
    placed_at: i64,
    lines: Vec<OrderLine>,
}

/// One line of an order.
#[derive(Debug, Deserialize)]
struct OrderLine {
    sku: String,
    qty: u32,
    unit_cents: u32,
}

/// One ClickHouse row per order line. Native maps columns by field
/// declaration order.
#[derive(Debug, Serialize, ClickHouseRow)]
struct OrderLineRow {
    order_id: u64,
    placed_at: DateTime64Millis,
    sku: String,
    qty: u32,
    unit_cents: u32,
}

/// Places each row by its `order_id`, so an order's lines share a shard, and
/// a run spreads its rows over all 32.
#[derive(Clone, Copy)]
struct ByOrder;

impl RecordRouter<Owned<OrderLineRow>> for ByOrder {
    fn route_record(&self, rec: &Record<OrderLineRow>, num_shards: usize) -> usize {
        let hash = stable_key_hash(&rec.payload.order_id.to_le_bytes());
        (hash % num_shards as u64) as usize
    }
}

/// The `compression` value as the YAML spells it.
fn compression_name(compression: ClickHouseCompression) -> String {
    match compression {
        ClickHouseCompression::None => "none".to_owned(),
        ClickHouseCompression::Lz4 => "lz4".to_owned(),
        ClickHouseCompression::Zstd(level) => format!("zstd:{level}"),
        other => format!("{other:?}"),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config_path = std::env::var("SPATE_CONFIG")
        .unwrap_or_else(|_| "crates/spate/examples/clickhouse_load.yaml".to_string());
    let pipeline = Pipeline::from_path(Path::new(&config_path))?;
    let threads = pipeline.config().pipeline.threads;
    let io_threads = pipeline.config().pipeline.io_threads;

    let source = DatagenSource::from_component_config(&pipeline.config().source)?;

    // The decoder reads against the schema the source writes, taken from the
    // same constant, so the two cannot drift.
    let avro = AvroFormatConfig::raw(AvroSchemaSection::inline(EVENT_SCHEMA_JSON));
    let deserializer =
        AvroFormat::new(avro, None, &pipeline.io_handle())?.serde_deserializer::<StorefrontEvent>();

    let section = pipeline.config().sink_config("default")?;
    let compression =
        compression_name(ClickHouseSinkConfig::from_component_config(section)?.compression);
    let sink = pipeline.block_on(
        clickhouse::ClickHouseSinkBuilder::from_component_config(section)?
            .connect::<Owned<OrderLineRow>>(),
    )?;
    let encoder = sink.encoder::<Owned<OrderLineRow>>();

    let started = Instant::now();
    let report = pipeline
        .sink(sink)?
        .chains(move |ctx| {
            let chunk_cfg = ctx.chunk();
            chain::<Owned<StorefrontEvent>, _>(deserializer.clone(), &ctx.pipeline, "main")
                .flat_map::<Owned<OrderLineRow>, _>(|event, out| {
                    let StorefrontEvent::OrderPlaced(order) = event else {
                        return;
                    };
                    let (order_id, placed_at) = (order.order_id, order.placed_at);
                    for line in order.lines {
                        out.emit(OrderLineRow {
                            order_id,
                            placed_at: DateTime64Millis(placed_at),
                            sku: line.sku,
                            qty: line.qty,
                            unit_cents: line.unit_cents,
                        });
                    }
                })
                .sink(
                    encoder.clone(),
                    ByOrder,
                    chunk_cfg,
                    ctx.queues,
                    ctx.budget,
                )
                .build()
        })
        .run(source)?;
    let wall_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

    report.log();
    let state = match report.state {
        ExitState::Completed => "completed",
        _ => "failed",
    };
    let summary = serde_json::json!({
        "wall_ms": wall_ms,
        "state": state,
        "available_parallelism": std::thread::available_parallelism().map_or(0, usize::from),
        "threads": threads,
        "io_threads": io_threads,
        "compression": compression,
    });
    println!("{summary}");
    std::process::exit(report.exit_code());
}
