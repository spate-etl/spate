//! Steady-state allocation of a schema-checked RowBinary encoder.
//!
//! Its own binary, because the global allocator is the binary's.

use bytes::BytesMut;
use clickhouse::test::{Mock, handlers};
use serde::Serialize;
use spate_clickhouse::ClickHouseRow;
use spate_clickhouse::ClickHouseSinkBuilder;
use spate_clickhouse::ClickHouseSinkConfig;
use spate_clickhouse::testing::{
    ClickHouseRowBinaryEncoder, rowbinary_format_encoder, store, system_columns,
};
use spate_core::deser::Owned;
use spate_core::record::Record;
use spate_core::sink::ChunkEncoder;
use spate_test::record;
use spate_test_support::alloc::{Counting, measure};

#[global_allocator]
static ALLOC: Counting = Counting;

#[derive(Debug, Clone, Serialize, ClickHouseRow)]
struct TestRow {
    id: u64,
    name: String,
    score: Option<f64>,
    /// `None` on every row, so the check never sees its inner type.
    note: Option<String>,
}

fn chunk<E: ChunkEncoder<Owned<TestRow>>>(
    enc: &mut E,
    rows: &[Record<TestRow>],
    buf: &mut BytesMut,
) {
    buf.clear();
    for r in rows {
        enc.encode(r, buf).unwrap();
    }
    enc.finish_chunk(buf).unwrap();
}

/// The schema check allocates while it records a type it has not seen, and
/// nothing after that. After one warm chunk, the sink's encoder allocates what
/// the unchecked bench encoder does, although one column never shows its type.
#[tokio::test(flavor = "current_thread")]
async fn a_checked_rowbinary_encoder_allocates_what_the_unchecked_one_does() {
    let mock = Mock::new();
    mock.add(handlers::provide(system_columns(&[
        ("id", "UInt64", ""),
        ("name", "String", ""),
        ("score", "Nullable(Float64)", ""),
        ("note", "Nullable(String)", ""),
    ])));
    // The settings check that follows the schema read.
    mock.add(handlers::provide::<u8>([1u8]));
    let cfg: ClickHouseSinkConfig =
        serde_yaml::from_str("table: orders\ncompression: none\n").unwrap();
    let sink = ClickHouseSinkBuilder::new(cfg, store(&[&[mock.url()]]))
        .unwrap()
        .connect::<Owned<TestRow>>()
        .await
        .unwrap();
    let mut checked = sink.encoder::<Owned<TestRow>>();
    drop(sink);
    drop(mock);

    let rows: Vec<Record<TestRow>> = (0..1_000u64)
        .map(|i| {
            record(TestRow {
                id: i,
                name: format!("row-{i}"),
                score: (i % 3 == 0).then_some(i as f64),
                note: None,
            })
        })
        .collect();
    let mut buf = BytesMut::with_capacity(1 << 20);
    let mut unchecked =
        rowbinary_format_encoder(ClickHouseRowBinaryEncoder::<Owned<TestRow>>::unchecked());
    let c = measure(|| chunk(&mut checked, &rows, &mut buf)).unwrap();
    let u = measure(|| chunk(&mut unchecked, &rows, &mut buf)).unwrap();
    assert_eq!(c, u, "checked {c:?} vs unchecked {u:?}");
}
