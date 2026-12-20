//! Integration tests against the `clickhouse` crate's mock server (no
//! Docker). The mock's `record` handler decodes request bodies through the
//! crate's own RowBinary deserializer, so every row that round-trips here
//! proves our serializer is wire-compatible with the crate's.
//!
//! That handler decodes from byte zero, so the rows it reads back are posted
//! as a plain `FORMAT RowBinary` body rather than through the writer, whose
//! body opens with a `RowBinaryWithNamesAndTypes` header. The writer's own
//! framing is pinned by a byte test on the header and by the container tier.
//!
//! Building a sink reads `system.columns`, so every mock here queues that
//! answer first: handlers are consumed in order.

mod support;

use bytes::BytesMut;
use clickhouse::test::{Mock, handlers};
use serde::{Deserialize, Serialize};
use spate_clickhouse::ClickHouseRow;
use spate_clickhouse::ClickHouseSinkBuilder;
use spate_clickhouse::DistributedError;
use spate_clickhouse::SchemaError;
use spate_clickhouse::testing::serialize_row;
use spate_clickhouse::testing::{
    ClusterReplicaRow, ColumnRow, cluster_row, store, system_clusters, system_columns,
};
use spate_clickhouse::{ClickHouseFormat, ClickHouseSink, ClickHouseSinkConfig};
use spate_core::clock::{SyncClock, TestClock};
use spate_core::deser::Owned;
use spate_core::error::{ConnectError, ConnectErrorKind, ErrorClass, SinkError, find_source};
use spate_core::sink::{ProbeRound, SealedBatch, ShardWriter, SinkBundle, SinkCheckFn};
use spate_test::record;
use std::sync::Arc;
use std::time::Duration;
use support::sealed;

#[derive(Debug, Clone, PartialEq, clickhouse::Row, Serialize, Deserialize, ClickHouseRow)]
struct TestRow {
    id: u64,
    name: String,
    score: Option<f64>,
}

/// The table matching `TestRow`.
fn matching_columns() -> Vec<ColumnRow> {
    system_columns(&[
        ("id", "UInt64", ""),
        ("name", "String", ""),
        ("score", "Nullable(Float64)", ""),
    ])
}

/// Answers what building a sink asks one replica: the `system.columns` read,
/// then the settings check.
fn answer_build(mock: &Mock, columns: Vec<ColumnRow>) {
    mock.add(handlers::provide(columns));
    mock.add(handlers::provide::<u8>([1u8]));
}

async fn sink_for(url: &str) -> ClickHouseSink {
    sink_for_table(url, "orders").await
}

async fn sink_for_table(url: &str, table: &str) -> ClickHouseSink {
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        // `none`: the crate's `record` handler decodes the request body with no
        // decompression, so a decodable round-trip requires an uncompressed body.
        r#"
table: {table}
compression: none
"#
    ))
    .expect("config yaml");
    ClickHouseSinkBuilder::new(cfg, store(&[&[url]]))
        .expect("valid sink config")
        .connect::<Owned<TestRow>>()
        .await
        .expect("schema fetch and column check")
}

fn rows(n: u64) -> Vec<TestRow> {
    (0..n)
        .map(|i| TestRow {
            id: i,
            name: format!("row-{i}"),
            score: (i % 3 == 0).then_some(i as f64 * 0.5),
        })
        .collect()
}

/// Post the frames of a sealed batch as a plain `FORMAT RowBinary` body, the
/// shape `RecordControl::collect` can decode.
async fn post_frames(url: &str, batch: &SealedBatch) {
    let client = clickhouse::Client::default()
        .with_url(url)
        .with_compression(clickhouse::Compression::None);
    let mut insert = client.insert_formatted_with("INSERT INTO orders FORMAT RowBinary".to_owned());
    for frame in &batch.frames {
        insert.send(frame.clone()).await.expect("send frame");
    }
    insert.end().await.expect("end");
}

#[tokio::test]
async fn our_frames_decode_through_the_crates_deserializer() {
    let mock = Mock::new();
    let recorder = mock.add(handlers::record::<TestRow>());

    let expected = rows(101);
    post_frames(mock.url(), &sealed(&expected, "tok-1", 2)).await;

    let received: Vec<TestRow> = recorder.collect().await;
    assert_eq!(
        received, expected,
        "crate-decoded rows match what we encoded"
    );
}

/// A multi-frame batch is one request the server accepts. What the body
/// contains is the container tier's to check: `provide` ignores it.
#[tokio::test]
async fn write_batch_sends_every_frame() {
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    mock.add(handlers::provide::<u8>([]));
    let sink = sink_for(mock.url()).await;

    sink.writer
        .write_batch(&sink.endpoints[0][0], &sealed(&rows(101), "tok-1", 2))
        .await
        .expect("write");
}

#[tokio::test]
async fn transport_failures_are_retryable() {
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    mock.add(handlers::failure(hyper::StatusCode::INTERNAL_SERVER_ERROR));
    let sink = sink_for(mock.url()).await;

    let err = sink
        .writer
        .write_batch(&sink.endpoints[0][0], &sealed(&rows(3), "tok-2", 2))
        .await
        .expect_err("must fail");
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
}

#[tokio::test]
async fn schema_class_exceptions_are_fatal() {
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    // 60 = UNKNOWN_TABLE.
    mock.add(handlers::exception(60));
    let sink = sink_for(mock.url()).await;

    let err = sink
        .writer
        .write_batch(&sink.endpoints[0][0], &sealed(&rows(3), "tok-3", 2))
        .await
        .expect_err("must fail");
    let reason = err.reason();
    assert_eq!(err.class(), ErrorClass::Fatal, "reason: {reason}");
}

#[tokio::test]
async fn capacity_class_exceptions_stay_retryable() {
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    // 252 = TOO_MANY_PARTS: transient merge pressure, retry is correct.
    mock.add(handlers::exception(252));
    let sink = sink_for(mock.url()).await;

    let err = sink
        .writer
        .write_batch(&sink.endpoints[0][0], &sealed(&rows(3), "tok-4", 2))
        .await
        .expect_err("must fail");
    let reason = err.reason();
    assert_eq!(err.class(), ErrorClass::Retryable, "reason: {reason}");
}

// ---- startup schema validation ----------------------------------------------

/// The error from building a sink whose schema fetch cannot succeed.
async fn failed_sink(url: &str) -> ConnectError {
    failed_sink_as(url, "rowbinary").await
}

/// The schema check's error under a startup error.
fn schema(err: &ConnectError) -> &SchemaError {
    find_source(err).unwrap_or_else(|| panic!("no schema error under {err:?}"))
}

async fn failed_sink_as(url: &str, format: &str) -> ConnectError {
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        r#"
table: orders
format: {format}
compression: none
"#
    ))
    .expect("config yaml");
    ClickHouseSinkBuilder::new(cfg, store(&[&[url]]))
        .expect("valid sink config")
        .connect::<Owned<TestRow>>()
        .await
        .expect_err("the fetch must fail")
}

#[tokio::test]
async fn matching_schema_passes_and_first_record_encodes() {
    use spate_core::sink::ChunkEncoder;

    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let sink = sink_for(mock.url()).await;

    // The first-record struct check passes and the bytes are the row's alone:
    // the header is the writer's, not the encoder's.
    let mut encoder = sink.encoder::<Owned<TestRow>>();
    let row = TestRow {
        id: 7,
        name: "x".into(),
        score: None,
    };
    let mut buf = BytesMut::new();
    encoder
        .encode(&record(row.clone()), &mut buf)
        .expect("encode");
    let mut expected = BytesMut::new();
    serialize_row(&row, &mut expected).unwrap();
    assert_eq!(buf, expected);

    // Second record: the check is done, encoding still works.
    encoder
        .encode(&record(row), &mut buf)
        .expect("second encode");
}

#[tokio::test]
async fn struct_order_mismatch_is_fatal_at_the_first_record() {
    use spate_core::sink::ChunkEncoder;

    #[derive(Clone, Serialize)]
    struct WrongOrder {
        name: String,
        id: u64,
        score: Option<f64>,
    }

    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let mut encoder = sink_for(mock.url()).await.encoder::<Owned<WrongOrder>>();
    let err = encoder
        .encode(
            &record(WrongOrder {
                name: "x".into(),
                id: 7,
                score: None,
            }),
            &mut BytesMut::new(),
        )
        .expect_err("order mismatch must fail");
    let reason = err.reason();
    assert_eq!(err.class(), ErrorClass::Fatal, "{reason}");
    assert!(
        reason.contains("position 0: struct field `name` vs declared column `id`"),
        "{reason}"
    );
}

#[tokio::test]
async fn a_type_mismatch_is_fatal_at_the_first_record() {
    use spate_core::sink::ChunkEncoder;

    // score: Option<u32> against Nullable(Float64), a wrong width/class.
    #[derive(Clone, Serialize)]
    struct WrongType {
        id: u64,
        name: String,
        score: Option<u32>,
    }
    let wrong = WrongType {
        id: 1,
        name: "x".into(),
        score: Some(3),
    };

    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let err = sink_for(mock.url())
        .await
        .encoder::<Owned<WrongType>>()
        .encode(&record(wrong), &mut BytesMut::new())
        .expect_err("the type check runs on every sink");
    let reason = err.reason();
    assert_eq!(err.class(), ErrorClass::Fatal, "{reason}");
    assert!(
        reason.contains("not compatible with `score` Nullable(Float64)"),
        "{reason}"
    );
}

#[tokio::test]
async fn the_native_encoder_checks_wrapper_scale_against_the_fetched_precision() {
    use spate_clickhouse::DateTime64Millis;
    use spate_core::sink::ChunkEncoder;

    #[derive(Clone, Serialize, ClickHouseRow)]
    struct EventRow {
        id: u64,
        ts: DateTime64Millis,
    }
    let row = EventRow {
        id: 1,
        ts: DateTime64Millis(1_700_000_000_000),
    };

    async fn native_sink(url: &str) -> ClickHouseSink {
        let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
            r#"
table: events
format: native
compression: none
"#,
        )
        .expect("config yaml");
        ClickHouseSinkBuilder::new(cfg, store(&[&[url]]))
            .expect("valid sink config")
            .connect::<Owned<EventRow>>()
            .await
            .expect("schema fetch")
    }

    // The live table is micro precision; the struct declares milli via the
    // wrapper, so the first record is rejected before any block is built.
    let mock = Mock::new();
    answer_build(
        &mock,
        system_columns(&[("id", "UInt64", ""), ("ts", "DateTime64(6)", "")]),
    );
    let err = native_sink(mock.url())
        .await
        .encoder::<Owned<EventRow>>()
        .encode(&record(row.clone()), &mut BytesMut::new())
        .expect_err("the scale mismatch is rejected");
    let reason = err.reason();
    assert_eq!(err.class(), ErrorClass::Fatal, "{reason}");
    assert!(
        reason.contains("DateTime64Millis") && reason.contains("DateTime64(6)"),
        "{reason}"
    );

    // The precision the wrapper declares encodes.
    let mock = Mock::new();
    answer_build(
        &mock,
        system_columns(&[("id", "UInt64", ""), ("ts", "DateTime64(3)", "")]),
    );
    native_sink(mock.url())
        .await
        .encoder::<Owned<EventRow>>()
        .encode(&record(row), &mut BytesMut::new())
        .expect("matching precision encodes");
}

#[tokio::test]
async fn both_encoders_check_decimal_scale_against_the_fetched_column() {
    use spate_clickhouse::Decimal64;
    use spate_core::sink::ChunkEncoder;

    #[derive(Clone, Serialize, ClickHouseRow)]
    struct PriceRow {
        id: u64,
        amount: Decimal64<4>,
    }
    let row = PriceRow {
        id: 1,
        amount: Decimal64::<4>(15_000),
    };

    async fn price_sink(url: &str, format: &str) -> ClickHouseSink {
        let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
            r#"
table: events
format: {format}
compression: none
"#
        ))
        .expect("config yaml");
        ClickHouseSinkBuilder::new(cfg, store(&[&[url]]))
            .expect("valid sink config")
            .connect::<Owned<PriceRow>>()
            .await
            .expect("schema fetch")
    }

    fn assert_fatal_scale_mismatch(err: SinkError) {
        let reason = err.reason();
        assert_eq!(err.class(), ErrorClass::Fatal, "{reason}");
        // Both formats report the mismatch in the same words.
        assert!(
            reason.starts_with("row struct does not match declared columns for `events`:"),
            "{reason}"
        );
        assert!(
            reason.contains("Decimal64<4>") && reason.contains("Decimal(18, 2)"),
            "{reason}"
        );
    }

    fn mismatched_columns() -> Vec<ColumnRow> {
        system_columns(&[("id", "UInt64", ""), ("amount", "Decimal(18, 2)", "")])
    }

    // The live column is scale 2 and the struct declares scale 4, so the
    // raw values are 100x the column's. RowBinary rejects the first
    // record, before any frame is written.
    let mock = Mock::new();
    answer_build(&mock, mismatched_columns());
    let err = price_sink(mock.url(), "rowbinary")
        .await
        .encoder::<Owned<PriceRow>>()
        .encode(&record(row.clone()), &mut BytesMut::new())
        .expect_err("the scale mismatch is rejected");
    assert_fatal_scale_mismatch(err);

    // Native runs the same check.
    let mock = Mock::new();
    answer_build(&mock, mismatched_columns());
    let err = price_sink(mock.url(), "native")
        .await
        .encoder::<Owned<PriceRow>>()
        .encode(&record(row.clone()), &mut BytesMut::new())
        .expect_err("the scale mismatch is rejected");
    assert_fatal_scale_mismatch(err);

    // An agreeing scale encodes, in both formats.
    let agreeing = || system_columns(&[("id", "UInt64", ""), ("amount", "Decimal(18, 4)", "")]);

    let mock = Mock::new();
    answer_build(&mock, agreeing());
    price_sink(mock.url(), "rowbinary")
        .await
        .encoder::<Owned<PriceRow>>()
        .encode(&record(row.clone()), &mut BytesMut::new())
        .expect("rowbinary encodes an agreeing scale");

    let mock = Mock::new();
    answer_build(&mock, agreeing());
    price_sink(mock.url(), "native")
        .await
        .encoder::<Owned<PriceRow>>()
        .encode(&record(row), &mut BytesMut::new())
        .expect("native encodes an agreeing scale");
}

#[tokio::test]
async fn missing_and_materialized_columns_fail_startup() {
    let mock = Mock::new();
    mock.add(handlers::provide(system_columns(&[
        ("id", "UInt64", ""),
        // `name` is absent; `score` is MATERIALIZED.
        ("score", "Nullable(Float64)", "MATERIALIZED"),
    ])));
    let err = failed_sink(mock.url()).await;
    let msg = err.to_string();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert!(matches!(schema(&err), SchemaError::Mismatch(_)));
    assert!(
        msg.contains("declared column `name` does not exist in the table"),
        "{msg}"
    );
    assert!(
        msg.contains("declared column `score` is MATERIALIZED and cannot be inserted into"),
        "{msg}"
    );
    assert!(msg.contains("table columns:"), "{msg}");
    assert!(msg.contains("declared columns:   id, name, score"), "{msg}");
}

/// Pins that a column type nested past ClickHouse's own parser depth, or a
/// `FixedString` wider than ClickHouse creates, fails startup with an error
/// naming the column. Regression for #1776.
#[tokio::test]
async fn a_column_type_past_what_clickhouse_accepts_fails_startup() {
    let deep = format!("{}String{}", "Array(".repeat(100_000), ")".repeat(100_000));
    for (ty, says) in [
        (
            deep.as_str(),
            "declared column `name` has a type nested more than 256 levels deep",
        ),
        (
            "Nullable(FixedString(4294967295))",
            "declared column `name` has a FixedString wider than 16777215 bytes",
        ),
    ] {
        for format in ["rowbinary", "native"] {
            let mock = Mock::new();
            mock.add(handlers::provide(system_columns(&[
                ("id", "UInt64", ""),
                ("name", ty, ""),
                ("score", "Nullable(Float64)", ""),
            ])));
            let err = failed_sink_as(mock.url(), format).await;
            assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
            assert!(matches!(schema(&err), SchemaError::Mismatch(_)));
            let msg = err.to_string();
            assert!(msg.contains(says), "{format}: {msg}");
            assert!(
                msg.len() < 2048,
                "{format}: the error shows {} bytes",
                msg.len()
            );
        }
    }
}

/// Pins that `format: native` refuses, at `connect`, a declared column whose
/// type the Native format does not support, with the whole schema diff,
/// and that `rowbinary` builds the same table.
#[tokio::test]
async fn native_refuses_a_column_it_cannot_write_at_connect() {
    let columns = || {
        system_columns(&[
            ("id", "UInt64", ""),
            ("name", "Time64(3)", ""),
            ("score", "Nullable(Float64)", ""),
        ])
    };
    let mock = Mock::new();
    mock.add(handlers::provide(columns()));
    let err = failed_sink_as(mock.url(), "native").await;
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert!(matches!(schema(&err), SchemaError::Mismatch(_)));
    assert_eq!(
        err.reason(),
        format!(
            "sink.clickhouse: schema validation failed for `orders` (replica {}):\n  \
             - declared column `name` has type `Time64(3)`, which the Native format does not support\n  \
             table columns:      id UInt64, name Time64(3), score Nullable(Float64)\n  \
             declared columns:   id, name, score",
            mock.url()
        )
    );

    let mock = Mock::new();
    answer_build(&mock, columns());
    let sink = sink_with_format(mock.url(), "rowbinary").await;
    assert_eq!(sink.format(), ClickHouseFormat::RowBinary);
}

/// Pins that the refusal shows a server-sent type cut to a bounded length.
#[tokio::test]
async fn native_refusal_cuts_a_long_type() {
    let long = format!("Variant({}String)", "Int64, ".repeat(60));
    assert!(long.len() > 400);
    let mock = Mock::new();
    mock.add(handlers::provide(system_columns(&[
        ("id", "UInt64", ""),
        ("name", long.as_str(), ""),
        ("score", "Nullable(Float64)", ""),
    ])));
    let msg = failed_sink_as(mock.url(), "native").await.to_string();
    let shown = format!("{}…", &long[..256]);
    assert!(
        msg.contains(&format!(
            "declared column `name` has type `{shown}`, which the Native"
        )),
        "{msg}"
    );
    assert!(!msg.contains(&long), "{msg}");
    assert!(msg.len() < 2048, "the error shows {} bytes", msg.len());
}

async fn sink_with_format(url: &str, format: &str) -> ClickHouseSink {
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: orders\nformat: {format}\ncompression: none\n"
    ))
    .expect("config yaml");
    ClickHouseSinkBuilder::new(cfg, store(&[&[url]]))
        .expect("valid sink config")
        .connect::<Owned<TestRow>>()
        .await
        .expect("schema fetch and column check")
}

/// Pins that the sink's encoder writes the configured format, byte for byte
/// as the concrete encoder for that format writes a chunk.
#[tokio::test]
async fn the_encoder_follows_the_configured_format() {
    use spate_clickhouse::testing::{ClickHouseNativeEncoder, NativeSchema};
    use spate_core::sink::ChunkEncoder;

    let rows = [
        TestRow {
            id: 7,
            name: "x".into(),
            score: None,
        },
        TestRow {
            id: 8,
            name: "yz".into(),
            score: Some(0.5),
        },
    ];
    fn chunk<E: ChunkEncoder<Owned<TestRow>>>(enc: &mut E, rows: &[TestRow]) -> BytesMut {
        let mut buf = BytesMut::new();
        for row in rows {
            enc.encode(&record(row.clone()), &mut buf).expect("encode");
        }
        enc.finish_chunk(&mut buf).expect("finish the chunk");
        buf
    }

    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let sink = sink_with_format(mock.url(), "rowbinary").await;
    assert_eq!(sink.format(), ClickHouseFormat::RowBinary);
    let mut expected = BytesMut::new();
    for row in &rows {
        serialize_row(row, &mut expected).expect("encode");
    }
    assert_eq!(
        chunk(&mut sink.encoder::<Owned<TestRow>>(), &rows),
        expected
    );

    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let sink = sink_with_format(mock.url(), "native").await;
    assert_eq!(sink.format(), ClickHouseFormat::Native);
    let schema = NativeSchema::from_columns(&[
        ("id", "UInt64"),
        ("name", "String"),
        ("score", "Nullable(Float64)"),
    ])
    .expect("schema builds");
    let expected = chunk(
        &mut ClickHouseNativeEncoder::<Owned<TestRow>>::new(schema),
        &rows,
    );
    assert_eq!(
        chunk(&mut sink.encoder::<Owned<TestRow>>(), &rows),
        expected
    );
}

/// Pins that a declared column's type at the deepest nesting the schema
/// check accepts builds the sink in both formats on a test thread's 2 MiB
/// stack, for each type that recurses per level.
#[tokio::test]
async fn the_deepest_accepted_column_type_builds_the_sink() {
    let nest = |open: &str, close: &str, n: usize, leaf: &str| {
        format!("{}{leaf}{}", open.repeat(n), close.repeat(n))
    };
    for ty in [
        nest("Array(", ")", 256, "String"),
        nest("Tuple(a ", ")", 256, "String"),
        nest("Map(String, Tuple(a ", "))", 128, "String"),
        nest("Array(Nullable(", "))", 127, "LowCardinality(String)"),
    ] {
        for format in ["rowbinary", "native"] {
            let mock = Mock::new();
            answer_build(
                &mock,
                system_columns(&[
                    ("id", "UInt64", ""),
                    ("name", ty.as_str(), ""),
                    ("score", "Nullable(Float64)", ""),
                ]),
            );
            let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
                "table: orders\nformat: {format}\ncompression: none\n"
            ))
            .expect("config yaml");
            ClickHouseSinkBuilder::new(cfg, store(&[&[mock.url()]]))
                .expect("valid sink config")
                .connect::<Owned<TestRow>>()
                .await
                .unwrap_or_else(|e| panic!("{format}: {e}"));
        }
    }
}

#[tokio::test]
async fn empty_result_means_table_not_found() {
    let mock = Mock::new();
    mock.add(handlers::provide(Vec::<ColumnRow>::new()));
    let err = failed_sink(mock.url()).await;
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert!(err.to_string().contains("not found"), "{err}");
}

#[tokio::test]
async fn fetch_failures_fail_startup_distinguishably() {
    let mock = Mock::new();
    mock.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    let err = failed_sink(mock.url()).await;
    assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
    match schema(&err) {
        SchemaError::Fetch { table, .. } => {
            assert_eq!(table, "`orders`");
        }
        other => panic!("expected Fetch, got {other:?}"),
    }
}

#[tokio::test]
async fn replica_disagreement_fails_startup() {
    let a = Mock::new();
    let b = Mock::new();
    a.add(handlers::provide(matching_columns()));
    b.add(handlers::provide(system_columns(&[
        ("id", "UInt64", ""),
        ("name", "String", ""),
        ("score", "Float64", ""), // drifted: no longer Nullable
    ])));
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
        r#"
table: orders
compression: none
"#,
    )
    .unwrap();
    let err = ClickHouseSinkBuilder::new(cfg, store(&[&[a.url(), b.url()]]))
        .unwrap()
        .connect::<Owned<TestRow>>()
        .await
        .expect_err("drift must fail");
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    let msg = err.to_string();
    assert!(msg.contains("replicas disagree"), "{msg}");
    assert!(msg.contains("Nullable(Float64)"), "{msg}");
}

#[tokio::test]
async fn probe_fn_covers_every_replica_with_its_own_clients() {
    use spate_core::sink::SinkBundle;

    // Healthy server: the probe closure succeeds and hits the mock once
    // per replica per call.
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let sink = sink_for(mock.url()).await;
    mock.add(handlers::provide::<u8>([1u8]));
    let probe = sink.probe_fn();
    probe(ProbeRound::unreported())
        .await
        .expect("probe healthy replica");

    // The bundle decomposition carries the probe, the clickhouse
    // component type, and URL replica labels.
    let parts = sink.into_parts();
    assert_eq!(parts.component_type, "clickhouse");
    assert_eq!(parts.replica_labels, vec![vec![mock.url().to_string()]]);
    assert_eq!(
        parts.pool,
        spate_core::sink::SinkPoolConfig::default(),
        "the base pool"
    );
    let bundled_probe = parts.probe.expect("bundle carries a probe");
    mock.add(handlers::provide::<u8>([1u8]));
    bundled_probe(ProbeRound::unreported())
        .await
        .expect("bundled probe works");

    // A server that stops answering after the sink is built: the probe fails.
    let dead = Mock::new();
    answer_build(&dead, matching_columns());
    let sink = sink_for(dead.url()).await;
    dead.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    assert!(sink.probe_fn()(ProbeRound::unreported()).await.is_err());
}

/// A replica that fails its probe holds no readiness while another replica
/// of its shard answers.
#[tokio::test]
async fn a_failed_replica_of_a_covered_shard_passes_the_probe() {
    let (a, b) = (Mock::new(), Mock::new());
    answer_build(&a, matching_columns());
    answer_build(&b, matching_columns());
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str("table: orders\n").expect("config yaml");
    let sink = ClickHouseSinkBuilder::new(cfg, store(&[&[a.url(), b.url()]]))
        .unwrap()
        .connect::<Owned<TestRow>>()
        .await
        .expect("both replicas agree");
    a.add(handlers::provide::<u8>([1u8]));
    b.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    sink.probe_fn()(ProbeRound::unreported())
        .await
        .expect("replica a answers for the shard");
}

/// A replica URL carrying a credential in its query builds no sink, so the
/// credential never reaches `Debug`, the replica metric labels or schema
/// errors, and the refusal does not echo it. Regression for #754.
#[test]
fn a_replica_url_query_builds_no_sink() {
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str("table: orders\n").expect("config yaml");
    let err = ClickHouseSinkBuilder::new(cfg, store(&[&["http://a:8123/?password=hunter2"]]))
        .expect_err("a replica URL with a query is refused");
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains("hunter2"), "{text}");
        assert!(text.contains("carries a query"), "{text}");
    }
}

#[tokio::test]
async fn probe_maps_select_one() {
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let sink = sink_for(mock.url()).await;
    mock.add(handlers::provide::<u8>([1u8]));
    sink.writer
        .probe(&sink.endpoints[0][0])
        .await
        .expect("probe ok");

    let dead = Mock::new();
    answer_build(&dead, matching_columns());
    let sink = sink_for(dead.url()).await;
    dead.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    assert!(sink.writer.probe(&sink.endpoints[0][0]).await.is_err());
}

/// A failed probe names the replica by its URL, ahead of the query it ran.
#[tokio::test]
async fn a_failed_probe_names_its_replica() {
    let dead = Mock::new();
    answer_build(&dead, matching_columns());
    let sink = sink_for(dead.url()).await;
    dead.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    let err = sink.probe_fn()(ProbeRound::unreported())
        .await
        .expect_err("the replica is down");
    assert_eq!(
        spate_core::error::chain(&err),
        format!(
            "sink error (Retryable): shard 0 has no replica that answers; replica {}: \
             running SELECT 1: bad response: Service Unavailable",
            dead.url()
        )
    );
}

// ---- property-based round-trips ----------------------------------------------

/// Arbitrary rows through our serializer, decoded by the crate's
/// deserializer: the strongest no-Docker wire-compatibility oracle for the
/// ecosystem serde modules and wrapper types.
#[cfg(all(feature = "uuid", feature = "chrono"))]
mod prop_round_trip {
    use super::*;
    use ::chrono::{DateTime, Duration, NaiveDate, Utc};
    use proptest::prelude::*;
    use spate_clickhouse::Decimal64;
    use std::net::Ipv4Addr;
    use std::sync::LazyLock;
    use uuid::Uuid;

    static RT: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    });

    #[derive(Debug, Clone, PartialEq, clickhouse::Row, Serialize, Deserialize)]
    struct PropRow {
        id: u64,
        #[serde(with = "spate_clickhouse::serde::uuid")]
        uid: Uuid,
        #[serde(with = "spate_clickhouse::serde::ipv4")]
        ip: Ipv4Addr,
        #[serde(with = "spate_clickhouse::serde::chrono::date")]
        day: NaiveDate,
        #[serde(with = "spate_clickhouse::serde::chrono::datetime64::millis")]
        ts: DateTime<Utc>,
        price: Decimal64<4>,
        tags: Vec<String>,
        score: Option<f64>,
        name: String,
    }

    fn arb_row() -> impl Strategy<Value = PropRow> {
        (
            any::<u64>(),
            any::<(u64, u64)>(),
            any::<u32>(),
            0..=u16::MAX,
            // DateTime64(3) around the epoch, well inside chrono's range.
            -100_000_000_000_000i64..=100_000_000_000_000i64,
            any::<i64>(),
            prop::collection::vec(any::<String>(), 0..3),
            prop::option::of(-1e12..1e12f64),
            any::<String>(),
        )
            .prop_map(
                |(id, (hi, lo), ip, days, millis, raw_price, tags, score, name)| PropRow {
                    id,
                    uid: Uuid::from_u64_pair(hi, lo),
                    ip: Ipv4Addr::from(ip),
                    day: NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()
                        + Duration::days(i64::from(days)),
                    ts: DateTime::<Utc>::from_timestamp_millis(millis).unwrap(),
                    price: Decimal64::<4>(raw_price),
                    tags,
                    score,
                    name,
                },
            )
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]
        #[test]
        fn arbitrary_rows_survive_the_crate_deserializer(
            rows in prop::collection::vec(arb_row(), 1..20)
        ) {
            let received: Vec<PropRow> = RT.block_on(async {
                let mock = Mock::new();
                let recorder = mock.add(handlers::record::<PropRow>());

                let mut buf = BytesMut::new();
                for row in &rows {
                    serialize_row(row, &mut buf).expect("encode");
                }
                let bytes = buf.len() as u64;
                let batch = SealedBatch {
                    frames: vec![buf.freeze()],
                    rows: rows.len() as u64,
                    bytes,
                    dedup_token: "prop".into(),
                };
                post_frames(mock.url(), &batch).await;
                recorder.collect().await
            });
            prop_assert_eq!(received, rows);
        }
    }
}

// ---- distributed (the Distributed table's placement) ------------------------
//
// `connect` reads the table engine, then each cluster macro, then the
// cluster topology, then the table's columns, and these FIFO-mock tests
// depend on that order (`distributed::Distributed::resolve` pins it from the
// other side). Early-failure tests queue only the handlers that will be
// consumed: the mock panics on drop if a queued handler goes unused.

/// The cluster as a server outside it lists `weights`, one single-replica
/// shard each.
fn cluster(weights: &[u32]) -> Vec<ClusterReplicaRow> {
    system_clusters(weights, None)
}

/// The mocks a store answers on. The block's endpoint defaults to shard 0's
/// first replica.
trait Store {
    /// The mock replica `replica` of shard `shard` answers on.
    fn at(&self, shard: usize, replica: usize) -> &Mock;

    /// How many replicas each shard has.
    fn per_shard(&self) -> usize {
        1
    }

    /// The mock shard `shard`'s first replica answers on.
    fn replica(&self, shard: usize) -> &Mock {
        self.at(shard, 0)
    }
}

/// A store of one replica on one mock.
impl Store for Mock {
    fn at(&self, shard: usize, replica: usize) -> &Mock {
        assert_eq!(
            (shard, replica),
            (0, 0),
            "a store of several replicas has a mock for each"
        );
        self
    }
}

/// A mock for each replica. `connect` and a re-read ask the replicas at
/// once, so on a shared mock each answer would go to whichever request came
/// first. Derefs to shard 0's first mock, which also answers the endpoint.
struct Replicas {
    mocks: Vec<Mock>,
    per_shard: usize,
}

impl Replicas {
    /// One replica per shard.
    fn new(shards: usize) -> Self {
        Replicas::per_shard(shards, 1)
    }

    /// `per_shard` replicas in each of `shards` shards.
    fn per_shard(shards: usize, per_shard: usize) -> Self {
        Replicas {
            mocks: (0..shards * per_shard).map(|_| Mock::new()).collect(),
            per_shard,
        }
    }
}

impl Store for Replicas {
    fn at(&self, shard: usize, replica: usize) -> &Mock {
        assert!(
            replica < self.per_shard,
            "replica {replica} of {}",
            self.per_shard
        );
        &self.mocks[shard * self.per_shard + replica]
    }

    fn per_shard(&self) -> usize {
        self.per_shard
    }
}

impl std::ops::Deref for Replicas {
    type Target = Mock;

    fn deref(&self) -> &Mock {
        &self.mocks[0]
    }
}

/// Queues each store replica's own view of the cluster over `weights`, the
/// replica marking its own shard, as a store in cluster order answers.
fn answer_views(store: &(impl Store + ?Sized), weights: &[u32]) {
    for shard in 0..weights.len() {
        for replica in 0..store.per_shard() {
            store
                .at(shard, replica)
                .add(handlers::provide(system_clusters(weights, Some(shard))));
        }
    }
}

/// Queues `handler()` on every replica of `shards` shards of `store`.
fn answer_each<H: clickhouse::test::Handler>(
    store: &(impl Store + ?Sized),
    shards: usize,
    handler: impl Fn() -> H,
) {
    for shard in 0..shards {
        for replica in 0..store.per_shard() {
            store.at(shard, replica).add(handler());
        }
    }
}

/// Each shard's replica URLs in `store`.
fn shard_urls(store: &(impl Store + ?Sized), shards: usize) -> Vec<Vec<&str>> {
    (0..shards)
        .map(|shard| {
            (0..store.per_shard())
                .map(|replica| store.at(shard, replica).url())
                .collect()
        })
        .collect()
}

/// What the `system.tables` query returns.
#[derive(Debug, Clone, clickhouse::Row, Serialize)]
struct EngineRow {
    engine: String,
    engine_full: String,
}

fn engine_row(engine: &str, engine_full: &str) -> EngineRow {
    EngineRow {
        engine: engine.into(),
        engine_full: engine_full.into(),
    }
}

/// `orders_dist` over `orders` on cluster `prod`, sharded by `expr`.
fn dist_over_orders(expr: &str) -> EngineRow {
    engine_row(
        "Distributed",
        &format!("Distributed('prod', '', 'orders', {expr})"),
    )
}

/// A builder with a `distributed:` block naming `orders_dist`, over
/// `shards` shards of `replicas`, whose build requests they answer. Queue the block's answers after this, then [`connect`].
fn distributed_builder(replicas: &(impl Store + ?Sized), shards: usize) -> ClickHouseSinkBuilder {
    distributed_builder_as(replicas, shards, "rowbinary")
}

/// [`distributed_builder`] under `format`.
fn distributed_builder_as(
    replicas: &(impl Store + ?Sized),
    shards: usize,
    format: &str,
) -> ClickHouseSinkBuilder {
    // The fetch reads every replica, then the settings check asks each.
    answer_each(replicas, shards, || handlers::provide(matching_columns()));
    answer_each(replicas, shards, || handlers::provide::<u8>([1u8]));
    let urls = shard_urls(replicas, shards);
    let rows: Vec<&[&str]> = urls.iter().map(Vec::as_slice).collect();
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: orders\ncompression: none\nformat: {format}\ndistributed: {{ table: orders_dist }}\n"
    ))
    .expect("config yaml");
    ClickHouseSinkBuilder::new(cfg, store(&rows)).expect("valid sink config")
}

/// Queues the answers a placement by `expr` over `weights` needs after the
/// engine: the cluster, the table's columns, then each replica's view.
fn answer_placement(replicas: &(impl Store + ?Sized), expr: &str, weights: &[u32]) {
    let endpoint = replicas.replica(0);
    endpoint.add(handlers::provide(vec![dist_over_orders(expr)]));
    endpoint.add(handlers::provide(cluster(weights)));
    if expr != "rand()" {
        endpoint.add(handlers::provide(matching_columns()));
    }
    answer_views(replicas, weights);
}

async fn connect(builder: ClickHouseSinkBuilder) -> Result<ClickHouseSink, ConnectError> {
    builder.connect::<Owned<TestRow>>().await
}

/// The `distributed` block's error under a startup error.
fn distributed_error(err: &ConnectError) -> &DistributedError {
    find_source(err).unwrap_or_else(|| panic!("no distributed error under {err:?}"))
}

/// The refusal of a one-shard sink whose `orders_dist` answers `engine` and
/// `engine_full`, then the rest of `queued`.
async fn refusal_after(engine: EngineRow, queued: impl FnOnce(&Mock)) -> String {
    let mock = Mock::new();
    let builder = distributed_builder(&mock, 1);
    mock.add(handlers::provide(vec![engine]));
    queued(&mock);
    let err = connect(builder).await.unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert!(
        matches!(distributed_error(&err), DistributedError::Mismatch(_)),
        "{err:?}"
    );
    err.to_string()
}

const REFUSED: &str = "the ClickHouse sink cannot start: sink.clickhouse.distributed: ";

#[tokio::test]
async fn the_router_places_by_what_connect_read() {
    let mock = Replicas::new(3);
    let builder = distributed_builder(&mock, 3);
    answer_placement(&mock, "cityHash64(name, id)", &[1, 2, 5]);
    let sink = connect(builder).await.expect("a supported placement");
    let router = sink
        .router::<Owned<TestRow>>()
        .expect("the key columns are fields");
    assert_eq!(router.shard_count(), 3);
    let row = TestRow {
        id: 7,
        name: "abc".into(),
        score: None,
    };
    // `cityHash64('abc', toUInt64(7))` folds the string's hash with the
    // integer's `intHash64`.
    let value = spate_clickhouse::testing::shard_hash(&router, &row).expect("read");
    let rec = record(row);
    let want = match value % 8 {
        0 => 0,
        1 | 2 => 1,
        _ => 2,
    };
    assert_eq!(
        spate_core::sink::RecordRouter::route_record(&router, &rec, 3),
        want
    );
}

#[tokio::test]
async fn no_distributed_block_issues_no_queries() {
    // Only the build's two requests are answered. Nothing is queued behind
    // them, and the mock panics on drop if a queued handler goes unconsumed,
    // so a clean Ok proves no query ran for a block that is not there.
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    sink_for(mock.url()).await;
}

#[tokio::test]
async fn a_shard_count_mismatch_is_refused() {
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(cluster(&[1, 1, 1])));
    })
    .await;
    assert_eq!(
        msg,
        format!("{REFUSED}the store has 1 shard(s) but cluster `prod` has 3")
    );
}

/// `connect` refuses a cluster that lists fewer shards than the store, and
/// asks no replica first: the mock fails a request with no queued answer.
#[tokio::test]
async fn fewer_shards_are_refused_at_connect() {
    let mock = Replicas::new(2);
    let builder = distributed_builder(&mock, 2);
    mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
    mock.add(handlers::provide(cluster(&[1])));
    let err = connect(builder).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("{REFUSED}the store has 2 shard(s) but cluster `prod` has 1")
    );
}

#[tokio::test]
async fn a_zero_weight_is_accepted_and_all_zero_is_refused() {
    let mock = Replicas::new(2);
    let builder = distributed_builder(&mock, 2);
    answer_placement(&mock, "xxHash64(id)", &[0, 3]);
    let sink = connect(builder)
        .await
        .expect("a zero weight is ClickHouse's own");
    let router = sink.router::<Owned<TestRow>>().unwrap();
    for v in [0u64, 1, 2, 5, u64::MAX] {
        assert_eq!(router.shard_for_hash(v), 1, "{v}");
    }

    let mock = Replicas::new(2);
    let builder = distributed_builder(&mock, 2);
    mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
    mock.add(handlers::provide(cluster(&[0, 0])));
    let err = connect(builder).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("{REFUSED}every shard of cluster `prod` has weight 0, so no shard takes rows")
    );
}

#[tokio::test]
async fn inconsistent_or_gapped_shard_numbers_are_refused() {
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(vec![
            cluster_row(1, 1, "a", false),
            cluster_row(1, 2, "b", false),
        ]));
    })
    .await;
    assert!(
        msg.ends_with("shard_num 1 reports inconsistent weights"),
        "{msg}"
    );
    // Three rows put shard_num 3 in range, ahead of 1 and 2.
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(vec![
            cluster_row(3, 1, "a", false),
            cluster_row(1, 1, "b", false),
            cluster_row(2, 1, "c", false),
        ]));
    })
    .await;
    assert!(
        msg.ends_with("shard numbering is not consecutive at shard_num 3"),
        "{msg}"
    );
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(vec![cluster_row(2, 1, "a", false)]));
    })
    .await;
    assert!(
        msg.ends_with("reports an unexpected shard_num 2 — cannot map shards positionally"),
        "{msg}"
    );
}

/// The issue's sample refusals: an expression the router cannot reproduce,
/// a Nullable key, and a key column the row does not have.
#[tokio::test]
async fn the_three_sample_refusals_read_as_documented() {
    let msg = refusal_after(dist_over_orders("sipHash64(id)"), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
    })
    .await;
    assert_eq!(
        msg,
        format!(
            "{REFUSED}`orders_dist` is sharded by `sipHash64(id)`, which the router cannot \
             reproduce; supported: <column>, intHash64(<column>), xxHash64(<columns>), \
             cityHash64(<columns>), rand()"
        )
    );

    let msg = refusal_after(dist_over_orders("xxHash64(score)"), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
        mock.add(handlers::provide(matching_columns()));
    })
    .await;
    assert_eq!(
        msg,
        format!(
            "{REFUSED}sharding column `score` is Nullable(Float64); a Nullable sharding key is \
             not supported"
        )
    );

    // A key column of the Distributed table that the row does not carry.
    let mock = Mock::new();
    let builder = distributed_builder(&mock, 1);
    mock.add(handlers::provide(vec![dist_over_orders(
        "xxHash64(region)",
    )]));
    mock.add(handlers::provide(cluster(&[1])));
    mock.add(handlers::provide(system_columns(&[
        ("id", "UInt64", ""),
        ("name", "String", ""),
        ("score", "Nullable(Float64)", ""),
        ("region", "String", ""),
    ])));
    answer_views(&mock, &[1]);
    let sink = connect(builder).await.expect("connect reads the type");
    let err = sink.router::<Owned<TestRow>>().unwrap_err();
    assert_eq!(
        err.to_string(),
        "sink.clickhouse.distributed: sharding column `region` of `orders_dist` is not among \
         the row's columns [\"id\", \"name\", \"score\"]"
    );
}

#[tokio::test]
async fn a_key_type_the_form_does_not_take_is_refused_with_its_reason() {
    for (expr, want) in [
        (
            "name",
            "sharding column `name` is String; a bare sharding column must be Int32, Int64 or \
             an unsigned integer of at most 64 bits; ClickHouse refuses to insert by any other",
        ),
        (
            "intHash64(name)",
            "sharding column `name` is String; intHash64 takes an integer of at most 64 bits, \
             Date, Date32 or DateTime",
        ),
    ] {
        let msg = refusal_after(dist_over_orders(expr), |mock| {
            mock.add(handlers::provide(cluster(&[1])));
            mock.add(handlers::provide(matching_columns()));
        })
        .await;
        assert_eq!(msg, format!("{REFUSED}{want}"), "{expr}");
    }
}

#[tokio::test]
async fn a_key_typed_differently_in_the_distributed_table_is_refused() {
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
        mock.add(handlers::provide(system_columns(&[
            ("id", "UInt32", ""),
            ("name", "String", ""),
        ])));
    })
    .await;
    assert_eq!(
        msg,
        format!(
            "{REFUSED}sharding column `id` is UInt32 in `orders_dist` but UInt64 in the sink's \
             table; declare it alike in both"
        )
    );

    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
        mock.add(handlers::provide(system_columns(&[("name", "String", "")])));
    })
    .await;
    assert_eq!(
        msg,
        format!("{REFUSED}sharding column `id` is not a column of `orders_dist`")
    );
}

/// A key column the row does not have is typed from the Distributed table
/// alone, and its type is bounded before it is parsed.
#[tokio::test]
async fn a_deep_type_on_the_distributed_table_is_refused_unparsed() {
    let deep = format!("{}UInt8{}", "Array(".repeat(300), ")".repeat(300));
    let msg = refusal_after(dist_over_orders("xxHash64(deep)"), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
        mock.add(handlers::provide(system_columns(&[("deep", &deep, "")])));
    })
    .await;
    assert_eq!(
        msg,
        format!(
            "{REFUSED}sharding column `deep` of `orders_dist` has a type nested more than 256 \
             levels deep"
        )
    );
}

#[tokio::test]
async fn no_visible_columns_are_refused() {
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
        mock.add(handlers::provide(Vec::<ColumnRow>::new()));
    })
    .await;
    assert!(
        msg.starts_with(&format!(
            "{REFUSED}the columns of `orders_dist` not found (or not visible to this user) on "
        )),
        "{msg}"
    );
}

#[tokio::test]
async fn a_distributed_table_over_another_local_table_is_refused() {
    let msg = refusal_after(
        engine_row(
            "Distributed",
            "Distributed('prod', '', 'orders_v2', xxHash64(id))",
        ),
        |_| {},
    )
    .await;
    assert_eq!(
        msg,
        format!(
            "{REFUSED}the Distributed table `orders_dist` reads `orders_v2` on each shard, but \
             the sink writes `orders`"
        )
    );
}

/// The block's database argument is checked when the sink names one.
#[tokio::test]
async fn a_distributed_table_over_another_database_is_refused() {
    let mock = Mock::new();
    mock.add(handlers::provide(matching_columns()));
    mock.add(handlers::provide::<u8>([1u8]));
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
        "table: orders\ndatabase: analytics\ncompression: none\n\
         distributed: { table: orders_dist }\n",
    )
    .unwrap();
    let builder = ClickHouseSinkBuilder::new(cfg, store(&[&[mock.url()]])).unwrap();
    mock.add(handlers::provide(vec![engine_row(
        "Distributed",
        "Distributed('prod', 'staging', 'orders', xxHash64(id))",
    )]));
    let err = connect(builder).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "{REFUSED}the Distributed table `analytics`.`orders_dist` reads database \
             `staging` on each shard, but the sink writes database `analytics`"
        )
    );
}

/// An empty database argument is each shard's default database, which the
/// endpoint cannot see, so it connects whatever database the sink names.
#[tokio::test]
async fn an_empty_or_matching_database_argument_connects_when_the_sink_names_one() {
    for db_arg in ["''", "'analytics'"] {
        let mock = Mock::new();
        mock.add(handlers::provide(matching_columns()));
        mock.add(handlers::provide::<u8>([1u8]));
        let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
            "table: orders\ndatabase: analytics\ncompression: none\n\
             distributed: { table: orders_dist }\n",
        )
        .unwrap();
        let builder = ClickHouseSinkBuilder::new(cfg, store(&[&[mock.url()]])).unwrap();
        mock.add(handlers::provide(vec![engine_row(
            "Distributed",
            &format!("Distributed('prod', {db_arg}, 'orders', xxHash64(id))"),
        )]));
        mock.add(handlers::provide(cluster(&[1])));
        mock.add(handlers::provide(matching_columns()));
        answer_views(&mock, &[1]);
        connect(builder)
            .await
            .unwrap_or_else(|err| panic!("database argument {db_arg}: {err}"));
    }
}

/// The eight macros `{a}` to `{h}`, the most a cluster argument may hold.
const EIGHT_MACROS: &str = "{a}{b}{c}{d}{e}{f}{g}{h}";

/// Queues a one-shard `orders_dist` whose cluster is [`EIGHT_MACROS`], each
/// macro's value its own name, and the rest of what `connect` reads.
fn answer_eight_macros(mock: &Mock) {
    mock.add(handlers::provide(vec![engine_row(
        "Distributed",
        &format!("Distributed('{EIGHT_MACROS}', '', 'orders', xxHash64(id))"),
    )]));
    for n in ["a", "b", "c", "d", "e", "f", "g", "h"] {
        mock.add(handlers::provide([n.to_string()]));
    }
    // The expanded name is the values in order.
    mock.add(handlers::provide(vec![cluster_row(1, 1, "a", false)]));
    mock.add(handlers::provide(matching_columns()));
    mock.add(handlers::provide(vec![cluster_row(1, 1, "a", true)]));
}

/// Exactly eight macros expand; a ninth is refused before any query.
#[tokio::test]
async fn eight_macros_expand_and_nine_are_refused() {
    let mock = Mock::new();
    let builder = distributed_builder(&mock, 1);
    answer_eight_macros(&mock);
    connect(builder).await.expect("eight macros expand");

    let msg = refusal_after(
        engine_row(
            "Distributed",
            &format!("Distributed('{EIGHT_MACROS}{{i}}', '', 'orders', xxHash64(id))"),
        ),
        |_| {},
    )
    .await;
    assert_eq!(
        msg,
        format!(
            "{REFUSED}the cluster argument of `orders_dist` holds more than 8 macros, the most \
             the sink expands"
        )
    );
}

#[tokio::test]
async fn an_unknown_macro_is_refused_by_name() {
    let msg = refusal_after(
        engine_row(
            "Distributed",
            "Distributed('{cluster}', '', 'orders', xxHash64(id))",
        ),
        |mock| {
            // 139 = NO_ELEMENTS_IN_CONFIG.
            mock.add(handlers::exception(139));
        },
    )
    .await;
    assert!(
        msg.starts_with(&format!(
            "{REFUSED}the cluster argument of `orders_dist` names the macro `cluster`, which "
        )),
        "{msg}"
    );
    assert!(msg.ends_with("does not define"), "{msg}");
}

/// A server that answers its `n`th request with `replies[n]`, a status line
/// and its headers plus a body, across any number of connections. The mock's
/// `exception` handler carries a code of at most 255.
#[expect(
    clippy::disallowed_methods,
    reason = "a test task ends when the test's runtime drops"
)]
async fn scripted(replies: Vec<(&'static str, Vec<u8>)>) -> String {
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let replies = Arc::new(Mutex::new(replies.into_iter()));
    tokio::spawn(async move {
        loop {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let replies = Arc::clone(&replies);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    // One request: its head, then `content-length` bytes.
                    let head_end = loop {
                        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break at + 4;
                        }
                        let n = tcp.read(&mut chunk).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
                    let length: usize = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .map_or(0, |v| v.trim().parse().unwrap());
                    while buf.len() < head_end + length {
                        let n = tcp.read(&mut chunk).await.unwrap();
                        assert_ne!(n, 0, "the request ended inside its body");
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    buf.drain(..head_end + length);
                    let (status, body) = replies
                        .lock()
                        .unwrap()
                        .next()
                        .expect("a request past the script");
                    let reply = format!("{status}\r\ncontent-length: {}\r\n\r\n", body.len());
                    tcp.write_all(reply.as_bytes()).await.unwrap();
                    tcp.write_all(&body).await.unwrap();
                }
            });
        }
    });
    url
}

/// A `RowBinaryWithNamesAndTypes` reply of one row: `columns` with
/// `fields`, each a `String`.
fn string_row(columns: &[&str], fields: &[&str]) -> Vec<u8> {
    string_rows(columns, &[fields])
}

/// [`string_row`] with one row per entry of `rows`.
fn string_rows(columns: &[&str], rows: &[&[&str]]) -> Vec<u8> {
    let mut out = vec![u8::try_from(columns.len()).unwrap()];
    let types = vec!["String"; columns.len()];
    for f in columns
        .iter()
        .chain(&types)
        .chain(rows.iter().copied().flatten())
    {
        assert!(f.len() < 128, "a one-byte LEB128 length");
        out.push(f.len() as u8);
        out.extend_from_slice(f.as_bytes());
    }
    out
}

/// ClickHouse 26.11 needs `SELECT ON system.macros` for `getMacro`.
#[tokio::test]
async fn a_denied_macro_read_names_the_grant() {
    let endpoint = scripted(vec![
        (
            "HTTP/1.1 200 OK",
            string_row(
                &["engine", "engine_full"],
                &[
                    "Distributed",
                    "Distributed('{cluster}', '', 'orders', xxHash64(id))",
                ],
            ),
        ),
        (
            "HTTP/1.1 500 Internal Server Error\r\nX-ClickHouse-Exception-Code: 497",
            b"Code: 497. DB::Exception: Not enough privileges. (ACCESS_DENIED)".to_vec(),
        ),
    ])
    .await;
    let mock = Mock::new();
    answer_build(&mock, matching_columns());
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: orders\ncompression: none\n\
         distributed: {{ table: orders_dist, endpoint: \"{endpoint}\" }}\n"
    ))
    .unwrap();
    let builder = ClickHouseSinkBuilder::new(cfg, store(&[&[mock.url()]])).unwrap();
    let err = connect(builder).await.unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err:?}");
    assert!(
        matches!(
            distributed_error(&err),
            DistributedError::Fetch { what, .. }
                if *what == "a cluster macro (grant SELECT ON system.macros to this user)"
        ),
        "{err:?}"
    );
}

/// Exactly eight hash arguments are read; a ninth is refused with the count.
#[tokio::test]
async fn eight_hash_arguments_are_read_and_nine_are_refused() {
    let eight = ["id"; 8].join(", ");
    let mock = Mock::new();
    let builder = distributed_builder(&mock, 1);
    answer_placement(&mock, &format!("xxHash64({eight})"), &[1]);
    let sink = connect(builder).await.expect("eight arguments");
    sink.router::<Owned<TestRow>>().expect("id is a field");

    let msg = refusal_after(
        dist_over_orders(&format!("xxHash64({eight}, name)")),
        |mock| {
            mock.add(handlers::provide(cluster(&[1])));
        },
    )
    .await;
    assert_eq!(
        msg,
        format!(
            "{REFUSED}`orders_dist` is sharded by a call with 9 arguments; the router reads at \
             most 8"
        )
    );
}

#[tokio::test]
async fn unknown_cluster_fails_distinguishably() {
    // An empty system.clusters result is a Mismatch (wrong cluster name)…
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(Vec::<ClusterReplicaRow>::new()));
    })
    .await;
    assert!(
        msg.contains("cluster `prod` of `orders_dist` not found"),
        "{msg}"
    );

    // …while a failing query is a Fetch: connectivity, not configuration.
    let failing = Mock::new();
    let builder = distributed_builder(&failing, 1);
    failing.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
    failing.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    let err = connect(builder).await.unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
    assert!(
        matches!(distributed_error(&err), DistributedError::Fetch { what, .. } if *what == "cluster topology"),
        "transport failure is a Fetch: {err}"
    );
}

#[tokio::test]
async fn non_distributed_engine_fails_with_the_engine_name() {
    let msg = refusal_after(
        engine_row("ReplacingMergeTree", "ReplacingMergeTree(v) ORDER BY id"),
        |_| {},
    )
    .await;
    assert!(
        msg.contains("ReplacingMergeTree"),
        "names the actual engine: {msg}"
    );
}

/// ClickHouse 26.11 lists a `Distributed` row to an account without
/// `SHOW COLUMNS` on it and returns its `engine_full` empty.
#[tokio::test]
async fn empty_engine_full_names_the_show_columns_grant() {
    let msg = refusal_after(engine_row("Distributed", ""), |_| {}).await;
    assert!(
        msg.contains("SHOW COLUMNS") && msg.contains("`orders_dist`"),
        "names the missing grant and the table: {msg}"
    );
}

/// The engine is readable without `SHOW COLUMNS`, so a wrong table is
/// reported by its engine even when `engine_full` is hidden.
#[tokio::test]
async fn hidden_engine_full_on_another_engine_names_the_engine() {
    let msg = refusal_after(engine_row("MergeTree", ""), |_| {}).await;
    assert!(
        msg.contains("MergeTree") && !msg.contains("SHOW COLUMNS"),
        "names the actual engine: {msg}"
    );
}

/// Pins that each refusal quotes the table's engine, its definition and
/// what is parsed from it cut to `REPLY_TEXT_MAX_CHARS` characters, and a
/// name or type cut to 256, since the server sent them.
#[tokio::test]
async fn refusals_cut_long_server_text() {
    use spate_core::error::{REPLY_TEXT_MAX_CHARS, cut_to};
    let cut = |v: &str| cut_to(v, REPLY_TEXT_MAX_CHARS);
    let long = |c: &str| c.repeat(600);

    let engine = long("E");
    let msg = refusal_after(engine_row(&engine, "x"), |_| {}).await;
    assert!(
        msg.contains(&format!("its engine is {}, not Distributed", cut(&engine))),
        "{msg}"
    );

    let unparsed = format!("Distributed({}", long("u"));
    let msg = refusal_after(engine_row("Distributed", &unparsed), |_| {}).await;
    assert!(
        msg.ends_with(&format!("raw engine_full: {}", cut(&unparsed))),
        "{msg}"
    );

    let unsharded = format!(
        "Distributed('prod', '', 'orders') SETTINGS note = '{}'",
        long("s")
    );
    let msg = refusal_after(engine_row("Distributed", &unsharded), |_| {}).await;
    assert!(
        msg.ends_with(&format!("Raw engine_full: {}", cut(&unsharded))),
        "{msg}"
    );

    let expr = format!("concat(id,'{}')", long("z"));
    let msg = refusal_after(dist_over_orders(&expr), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
    })
    .await;
    assert!(
        msg.contains(&format!("is sharded by `{}`, which", cut(&expr))),
        "{msg}"
    );

    let local = long("l");
    let msg = refusal_after(
        engine_row(
            "Distributed",
            &format!("Distributed('prod', '', '{local}', xxHash64(id))"),
        ),
        |_| {},
    )
    .await;
    assert!(
        msg.contains(&format!("reads `{}` on each shard", cut_to(&local, 256))),
        "{msg}"
    );

    let cluster_name = long("c");
    let msg = refusal_after(
        engine_row(
            "Distributed",
            &format!("Distributed('{cluster_name}', '', 'orders', xxHash64(id))"),
        ),
        |mock| {
            mock.add(handlers::provide(Vec::<ClusterReplicaRow>::new()));
        },
    )
    .await;
    assert!(
        msg.contains(&format!("cluster `{}` of", cut_to(&cluster_name, 256))),
        "{msg}"
    );

    let ty = format!("Tuple({})", long("x"));
    let msg = refusal_after(dist_over_orders("xxHash64(id)"), |mock| {
        mock.add(handlers::provide(cluster(&[1])));
        mock.add(handlers::provide(system_columns(&[("id", &ty, "")])));
    })
    .await;
    assert!(
        msg.contains(&format!("sharding column `id` is {} in", cut_to(&ty, 256))),
        "{msg}"
    );
}

/// A `distributed` endpoint URL carrying a credential in its query builds no
/// sink, so the credential never reaches the block's errors, and the refusal
/// does not echo it. Regression for #754.
#[test]
fn a_distributed_endpoint_query_builds_no_sink() {
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
        "table: orders\ndistributed: { table: orders_dist, \
         endpoint: \"http://a:8123/?password=hunter2\" }\n",
    )
    .expect("config yaml");
    let err = ClickHouseSinkBuilder::new(cfg, store(&[&["http://a:8123"]]))
        .expect_err("an endpoint with a query is refused");
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains("hunter2"), "{text}");
        assert!(text.contains("distributed.endpoint"), "{text}");
        assert!(text.contains("carries a query"), "{text}");
    }
}

/// Each startup request classes its failure the same way: a 503 with no
/// exception code is unavailable, an unknown-user exception is refused,
/// and the request's own error is the startup error's source. The requests
/// are the schema read, the settings check and the `distributed` block's
/// queries for a cluster with no macro.
#[tokio::test]
async fn each_startup_request_classes_its_failure() {
    type Answered = fn(&Mock);
    let sites: [(&str, Answered); 6] = [
        ("schema read", |_| {}),
        ("settings check", |mock| {
            mock.add(handlers::provide(matching_columns()));
        }),
        ("table engine", |mock| {
            answer_build(mock, matching_columns());
        }),
        ("cluster topology", |mock| {
            answer_build(mock, matching_columns());
            mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        }),
        ("table columns", |mock| {
            answer_build(mock, matching_columns());
            mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
            mock.add(handlers::provide(cluster(&[1])));
        }),
        // The cluster as the store's replica lists it.
        ("cluster topology", |mock| {
            answer_build(mock, matching_columns());
            mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
            mock.add(handlers::provide(cluster(&[1])));
            mock.add(handlers::provide(matching_columns()));
        }),
    ];
    for (site, answered) in sites {
        for (failure, kind) in [
            ("503", ConnectErrorKind::Unavailable),
            ("192", ConnectErrorKind::Refused),
        ] {
            let mock = Mock::new();
            answered(&mock);
            if failure == "503" {
                mock.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
            } else {
                mock.add(handlers::exception(192));
            }
            let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
                "table: orders\ncompression: none\ndistributed: { table: orders_dist }\n",
            )
            .expect("config yaml");
            let builder = ClickHouseSinkBuilder::new(cfg, store(&[&[mock.url()]]))
                .expect("valid sink config");
            let err = connect(builder).await.unwrap_err();
            assert_eq!(err.kind(), kind, "{site}, {failure}: {err}");
            let failed = match site {
                "schema read" => matches!(schema(&err), SchemaError::Fetch { .. }),
                "settings check" => matches!(schema(&err), SchemaError::Settings { .. }),
                what => matches!(
                    distributed_error(&err),
                    DistributedError::Fetch { what: named, .. } if *named == what
                ),
            };
            assert!(failed, "{site}, {failure}: {err:?}");
            assert_eq!(
                err.reason(),
                std::error::Error::source(&err).unwrap().to_string(),
                "{site}, {failure}"
            );
        }
    }
}

// ---- the store's order against the cluster's -------------------------------
//
// After the placement, each replica of the store is asked for the cluster's
// rows; the row it marks `is_local` is the shard it is.

/// Queues the endpoint's answers for `orders_dist` by `xxHash64(id)` over
/// `rows`: the engine, the cluster, then the table's columns.
fn answer_endpoint(mock: &Mock, rows: Vec<ClusterReplicaRow>) {
    mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
    mock.add(handlers::provide(rows));
    mock.add(handlers::provide(matching_columns()));
}

/// One single-replica row of weight 1 per `(shard_num, host)`, the row at
/// `local` marked as the answering server's own.
fn seen_from(hosts: &[(u32, &str)], local: Option<usize>) -> Vec<ClusterReplicaRow> {
    hosts
        .iter()
        .enumerate()
        .map(|(i, &(n, host))| cluster_row(n, 1, host, local == Some(i)))
        .collect()
}

/// Connects `builder` on a runtime of its own and returns the result with
/// the INFO and WARN lines it logged. `mock` is made on that runtime too.
fn connect_logged<M>(
    make: impl FnOnce() -> (M, ClickHouseSinkBuilder),
) -> (Result<ClickHouseSink, ConnectError>, Vec<String>) {
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _in = io.enter();
    let (_mock, builder) = make();
    let mut result = None;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        result = Some(io.block_on(connect(builder)));
    });
    (result.expect("ran"), lines)
}

/// A replica that is another shard than its place in the store refuses the
/// store, naming the replica and both shard numbers.
#[tokio::test]
async fn a_store_out_of_cluster_order_is_refused() {
    let mock = Replicas::new(2);
    let builder = distributed_builder(&mock, 2);
    answer_endpoint(&mock, cluster(&[1, 1]));
    // Store shard 0 is the cluster's shard_num 2, and shard 1 its shard_num 1.
    mock.replica(0)
        .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    mock.replica(1)
        .add(handlers::provide(system_clusters(&[1, 1], Some(0))));
    let err = connect(builder).await.unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert_eq!(
        err.to_string(),
        format!(
            "{REFUSED}store shard 0 (replica {}) answers that it is shard_num 2 of cluster \
             `prod`, but its place in the store's `shards` makes it shard_num 1; list the \
             store's shards in the cluster's `remote_servers` order",
            mock.url()
        )
    );
}

/// Every replica is asked, so a second replica listed under the wrong shard
/// refuses the store, and the refusal names that replica.
#[tokio::test]
async fn a_second_replica_under_the_wrong_shard_is_refused_by_its_url() {
    let (first, second, other) = (Mock::new(), Mock::new(), Mock::new());
    // The store is `[[first, second], [other]]`, and the endpoint, `first`,
    // answers the block.
    for mock in [&first, &second, &other] {
        answer_build(mock, matching_columns());
    }
    answer_endpoint(&first, cluster(&[1, 1]));
    first.add(handlers::provide(system_clusters(&[1, 1], Some(0))));
    second.add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    other.add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
        "table: orders\ncompression: none\ndistributed: { table: orders_dist }\n",
    )
    .unwrap();
    let builder =
        ClickHouseSinkBuilder::new(cfg, store(&[&[first.url(), second.url()], &[other.url()]]))
            .unwrap();
    let err = connect(builder).await.unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    let msg = err.to_string();
    assert!(
        msg.starts_with(&format!(
            "{REFUSED}store shard 0 (replica {}) answers that it is shard_num 2",
            second.url()
        )),
        "{msg}"
    );
}

/// The text of the hostname comparison's warning.
const HOSTNAME_WARNING: &str = "appears under a different cluster shard_num";

/// The host of every mock's URL.
const MOCK_HOST: &str = "mocked.clickhouse.test";

/// A shard no replica places falls back to the hostname comparison, which
/// warns and connects.
#[test]
fn an_unplaced_shard_falls_back_to_the_hostname_warning() {
    let rows = [(1, MOCK_HOST), (2, "other")];
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(2);
        let builder = distributed_builder(&mock, 2);
        answer_endpoint(&mock, seen_from(&rows, None));
        mock.replica(0)
            .add(handlers::provide(seen_from(&rows, None)));
        mock.replica(1)
            .add(handlers::provide(seen_from(&rows, None)));
        (mock, builder)
    });
    result.expect("a warning does not refuse");
    let warned: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains(HOSTNAME_WARNING))
        .collect();
    assert_eq!(warned.len(), 1, "{lines:#?}");
    assert!(
        warned[0].contains(&format!("host=\"{MOCK_HOST}\""))
            && warned[0].contains("config_shard=1")
            && warned[0].contains("cluster_shard_nums=1"),
        "{}",
        warned[0]
    );
}

/// A shard its replica placed does not warn, though its host is listed
/// under another shard_num.
#[test]
fn a_placed_shard_does_not_warn_on_its_hostname() {
    let rows = [(1, MOCK_HOST), (2, "other")];
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(2);
        let builder = distributed_builder(&mock, 2);
        answer_endpoint(&mock, seen_from(&rows, None));
        mock.replica(0)
            .add(handlers::provide(seen_from(&rows, Some(0))));
        mock.replica(1)
            .add(handlers::provide(seen_from(&rows, Some(1))));
        (mock, builder)
    });
    result.expect("a store in cluster order");
    let warned: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains(HOSTNAME_WARNING))
        .collect();
    assert_eq!(warned, Vec::<&String>::new());
}

/// A replica URL whose host the cluster lists nowhere, as behind a proxy,
/// does not warn on its hostname.
#[test]
fn a_host_the_cluster_does_not_list_does_not_warn() {
    let rows = [(1, "ch-a"), (2, "ch-b")];
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(2);
        let builder = distributed_builder(&mock, 2);
        answer_endpoint(&mock, seen_from(&rows, None));
        mock.replica(0)
            .add(handlers::provide(seen_from(&rows, None)));
        mock.replica(1)
            .add(handlers::provide(seen_from(&rows, None)));
        (mock, builder)
    });
    result.expect("nothing refuses");
    let warned: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains(HOSTNAME_WARNING))
        .collect();
    assert_eq!(warned, Vec::<&String>::new());
}

/// The placement line up to its fields.
const PLACEMENT_LINE: &str = " INFO spate_clickhouse::distributed: sink.clickhouse.distributed: \
                              read the Distributed table's placement and checked the store's \
                              shard order";

/// The placement lines among `lines`.
fn placement_lines(lines: &[String]) -> Vec<&String> {
    lines
        .iter()
        .filter(|l| l.starts_with(PLACEMENT_LINE))
        .collect()
}

/// A store in cluster order logs the placement `connect` read once, with
/// each shard confirmed.
#[test]
fn a_connected_store_logs_its_placement_once() {
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(2);
        let builder = distributed_builder(&mock, 2);
        answer_endpoint(&mock, cluster(&[1, 1]));
        answer_views(&mock, &[1, 1]);
        (mock, builder)
    });
    result.expect("a store in cluster order");
    assert_eq!(
        placement_lines(&lines),
        [&format!(
            "{PLACEMENT_LINE} table=`orders_dist` expression=xxHash64(id) \
             key_columns=id UInt64 cluster=prod weights=1, 1 \
             confirmed_config_shards=0, 1 unconfirmed_config_shards=none"
        )]
    );
}

/// A store whose URL hosts the cluster does not list, as behind a proxy,
/// logs no warning, and its placement line names each shard unconfirmed.
#[test]
fn a_host_the_cluster_does_not_list_is_logged_unconfirmed() {
    let rows = [(1, "ch-a"), (2, "ch-b")];
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(2);
        let builder = distributed_builder(&mock, 2);
        answer_endpoint(&mock, seen_from(&rows, None));
        mock.replica(0)
            .add(handlers::provide(seen_from(&rows, None)));
        mock.replica(1)
            .add(handlers::provide(seen_from(&rows, None)));
        (mock, builder)
    });
    result.expect("nothing refuses");
    assert_eq!(
        placement_lines(&lines),
        [&format!(
            "{PLACEMENT_LINE} table=`orders_dist` expression=xxHash64(id) \
             key_columns=id UInt64 cluster=prod weights=1, 1 \
             confirmed_config_shards=none unconfirmed_config_shards=0, 1"
        )]
    );
}

/// A replica answers from its own `remote_servers` entry, so a store whose
/// URL hosts the cluster does not list, as behind a proxy, still confirms
/// each shard whose replica marks itself.
#[test]
fn a_proxied_store_whose_replicas_mark_themselves_is_confirmed() {
    let rows = [(1, "ch-a"), (2, "ch-b")];
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(2);
        let builder = distributed_builder(&mock, 2);
        answer_endpoint(&mock, seen_from(&rows, None));
        mock.replica(0)
            .add(handlers::provide(seen_from(&rows, Some(0))));
        mock.replica(1)
            .add(handlers::provide(seen_from(&rows, Some(1))));
        (mock, builder)
    });
    result.expect("nothing refuses");
    assert_eq!(
        placement_lines(&lines),
        [&format!(
            "{PLACEMENT_LINE} table=`orders_dist` expression=xxHash64(id) \
             key_columns=id UInt64 cluster=prod weights=1, 1 \
             confirmed_config_shards=0, 1 unconfirmed_config_shards=none"
        )]
    );
}

/// A refused store logs no placement line.
#[test]
fn a_refused_store_logs_no_placement() {
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(2);
        let builder = distributed_builder(&mock, 2);
        answer_endpoint(&mock, cluster(&[1, 1]));
        // Store shard 0 is the cluster's shard_num 2.
        mock.replica(0)
            .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
        mock.replica(1)
            .add(handlers::provide(system_clusters(&[1, 1], Some(0))));
        (mock, builder)
    });
    assert_eq!(
        result.unwrap_err().kind(),
        ConnectErrorKind::Refused,
        "{lines:#?}"
    );
    assert_eq!(placement_lines(&lines), Vec::<&String>::new());
}

/// The placement line names the cluster with its macros expanded.
#[test]
fn the_placement_line_names_the_expanded_cluster() {
    let (result, lines) = connect_logged(|| {
        let mock = Mock::new();
        let builder = distributed_builder(&mock, 1);
        answer_eight_macros(&mock);
        (mock, builder)
    });
    result.expect("eight macros expand");
    assert_eq!(
        placement_lines(&lines),
        [&format!(
            "{PLACEMENT_LINE} table=`orders_dist` expression=xxHash64(id) \
             key_columns=id UInt64 cluster=abcdefgh weights=1 \
             confirmed_config_shards=0 unconfirmed_config_shards=none"
        )]
    );
}

/// The hostname warning quotes at most four shard numbers and counts the
/// rest.
#[test]
fn the_hostname_warning_caps_the_shard_numbers_it_quotes() {
    let rows = [
        (1, MOCK_HOST),
        (2, MOCK_HOST),
        (3, MOCK_HOST),
        (4, MOCK_HOST),
        (5, MOCK_HOST),
        (6, "z"),
    ];
    let (result, lines) = connect_logged(|| {
        let mock = Replicas::new(6);
        let builder = distributed_builder(&mock, 6);
        answer_endpoint(&mock, seen_from(&rows, None));
        for shard in 0..6 {
            mock.replica(shard)
                .add(handlers::provide(seen_from(&rows, None)));
        }
        (mock, builder)
    });
    result.expect("a warning does not refuse");
    let warned: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("config_shard=5"))
        .collect();
    assert_eq!(warned.len(), 1, "{lines:#?}");
    assert!(
        warned[0].contains("cluster_shard_nums=1, 2, 3, 4 and 1 more"),
        "{}",
        warned[0]
    );
}

/// A replica that lists the cluster differently from the endpoint cannot
/// place its shard: it warns, naming the replica, and connects.
#[test]
fn a_replica_listing_the_cluster_differently_warns() {
    let mut url = String::new();
    let (result, lines) = connect_logged(|| {
        let mock = Mock::new();
        url = mock.url().to_owned();
        let builder = distributed_builder(&mock, 1);
        answer_endpoint(&mock, cluster(&[1]));
        mock.add(handlers::provide(vec![cluster_row(
            1,
            1,
            "elsewhere",
            true,
        )]));
        (mock, builder)
    });
    result.expect("a warning does not refuse");
    let warned: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("lists cluster `prod` differently"))
        .collect();
    assert_eq!(warned.len(), 1, "{lines:#?}");
    assert!(
        warned[0].contains(&format!("replica={url}")) && warned[0].contains("config_shard=0"),
        "{}",
        warned[0]
    );
}

/// A replica that refuses the cluster read for lack of the grant refuses
/// the store, naming that replica and the grant. The endpoint is another
/// server, which grants it.
#[tokio::test]
async fn a_replica_denied_the_cluster_read_names_the_grant() {
    let replica = scripted(vec![
        (
            "HTTP/1.1 200 OK",
            string_rows(
                &["name", "type", "default_kind"],
                &[
                    &["id", "UInt64", ""],
                    &["name", "String", ""],
                    &["score", "Nullable(Float64)", ""],
                ],
            ),
        ),
        ("HTTP/1.1 200 OK", Vec::new()),
        (
            "HTTP/1.1 500 Internal Server Error\r\nX-ClickHouse-Exception-Code: 497",
            b"Code: 497. DB::Exception: Not enough privileges. (ACCESS_DENIED)".to_vec(),
        ),
    ])
    .await;
    let endpoint = Mock::new();
    answer_endpoint(&endpoint, cluster(&[1]));
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: orders\ncompression: none\n\
         distributed: {{ table: orders_dist, endpoint: \"{}\" }}\n",
        endpoint.url()
    ))
    .unwrap();
    let builder = ClickHouseSinkBuilder::new(cfg, store(&[&[replica.as_str()]])).unwrap();
    let err = connect(builder).await.unwrap_err();
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err:?}");
    assert!(
        matches!(
            distributed_error(&err),
            DistributedError::Fetch { what, url, .. }
                if *what == "cluster topology (grant SELECT ON system.clusters to this user)"
                    && *url == replica
        ),
        "{err:?}"
    );
}

// ---- a key the router cannot read ------------------------------------------
//
// Routing cannot fail, so the router sends a record whose key it cannot read
// to shard 0, and the encoder decides the record's fate. These pin what the
// encoder does under each format for each way a key goes unread.

/// A two-shard sink over a table of `columns`, connected as `F`, placed by
/// `orders_dist` sharded by `expr` over equal weights.
async fn placed_sink<F>(format: &str, columns: &[(&str, &str, &str)], expr: &str) -> ClickHouseSink
where
    F: spate_clickhouse::ClickHouseRowFamily,
{
    let mock = Replicas::new(2);
    for shard in 0..2 {
        mock.replica(shard)
            .add(handlers::provide(system_columns(columns)));
        mock.replica(shard).add(handlers::provide::<u8>([1u8]));
    }
    mock.add(handlers::provide(vec![dist_over_orders(expr)]));
    mock.add(handlers::provide(cluster(&[1, 1])));
    mock.add(handlers::provide(system_columns(columns)));
    answer_views(&mock, &[1, 1]);
    let urls = [mock.replica(0).url(), mock.replica(1).url()];
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: orders\ncompression: none\nformat: {format}\ndistributed: {{ table: orders_dist }}\n"
    ))
    .expect("config yaml");
    ClickHouseSinkBuilder::new(cfg, store(&[&[urls[0]], &[urls[1]]]))
        .expect("valid sink config")
        .connect::<F>()
        .await
        .expect("connect")
}

/// Encodes `rows` in order and returns the class of the first failure, with
/// the shard the router picked for each row.
fn encode_and_route<T>(sink: &ClickHouseSink, rows: Vec<T>) -> (Option<ErrorClass>, Vec<usize>)
where
    T: Serialize + spate_clickhouse::ClickHouseRow + Send + 'static,
{
    use spate_core::sink::{ChunkEncoder, RecordRouter};
    let router = sink
        .router::<Owned<T>>()
        .expect("the key columns are fields");
    let mut encoder = sink.encoder::<Owned<T>>();
    let mut shards = Vec::new();
    let mut failed = None;
    for row in rows {
        let rec = record(row);
        shards.push(router.route_record(&rec, 2));
        if failed.is_none() {
            failed = encoder
                .encode(&rec, &mut BytesMut::new())
                .err()
                .map(|e| e.class());
        }
    }
    (failed, shards)
}

/// A `with` helper that refuses the key's value: RowBinary reports the
/// record, Native stops the pipeline.
#[cfg(feature = "chrono")]
#[tokio::test]
async fn a_key_its_helper_refuses_goes_to_shard_0_and_the_encoder_decides() {
    use chrono::NaiveDate;
    #[derive(Serialize, ClickHouseRow)]
    struct Dated {
        id: u64,
        #[serde(with = "spate_clickhouse::serde::chrono::date")]
        d: NaiveDate,
    }
    let rows = || {
        vec![
            Dated {
                id: 1,
                d: NaiveDate::from_ymd_opt(2024, 5, 1).unwrap(),
            },
            // `Date` holds no day before 1970.
            Dated {
                id: 2,
                d: NaiveDate::from_ymd_opt(1969, 12, 31).unwrap(),
            },
        ]
    };
    let columns = [("id", "UInt64", ""), ("d", "Date", "")];
    for (format, want) in [
        ("rowbinary", ErrorClass::RecordLevel),
        ("native", ErrorClass::Fatal),
    ] {
        let sink = placed_sink::<Owned<Dated>>(format, &columns, "intHash64(d)").await;
        let (failed, shards) = encode_and_route(&sink, rows());
        assert_eq!(failed, Some(want), "{format}");
        assert_eq!(shards[1], 0, "{format}");
    }
}

/// A `String` field longer than its `FixedString(N)` column. RowBinary
/// refuses a `String` field for that column at the first record, and Native
/// refuses the long value; both stop the pipeline.
#[tokio::test]
async fn a_key_longer_than_its_fixed_string_goes_to_shard_0_and_stops_the_pipeline() {
    #[derive(Serialize, ClickHouseRow)]
    struct Coded {
        id: u64,
        code: String,
    }
    let rows = || {
        vec![
            Coded {
                id: 1,
                code: "ab".into(),
            },
            Coded {
                id: 2,
                code: "abcd".into(),
            },
        ]
    };
    let columns = [("id", "UInt64", ""), ("code", "FixedString(3)", "")];
    for format in ["rowbinary", "native"] {
        let sink = placed_sink::<Owned<Coded>>(format, &columns, "xxHash64(code)").await;
        let (failed, shards) = encode_and_route(&sink, rows());
        assert_eq!(failed, Some(ErrorClass::Fatal), "{format}");
        assert_eq!(shards[1], 0, "{format}");
    }
}

/// A `Serialize` impl that writes a `UInt32` key as 4 bytes, then as 8.
/// RowBinary writes the second record as given, Native refuses it, and the
/// router warns and sends it to shard 0.
#[tokio::test]
async fn a_key_of_the_wrong_width_goes_to_shard_0() {
    enum Width {
        Narrow(u32),
        Wide(u64),
    }
    impl Serialize for Width {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            match self {
                Width::Narrow(v) => s.serialize_u32(*v),
                Width::Wide(v) => s.serialize_u64(*v),
            }
        }
    }
    #[derive(Serialize, ClickHouseRow)]
    struct Keyed {
        id: u64,
        k: Width,
    }
    let rows = || {
        vec![
            Keyed {
                id: 1,
                k: Width::Narrow(7),
            },
            Keyed {
                id: 2,
                k: Width::Wide(7),
            },
        ]
    };
    let columns = [("id", "UInt64", ""), ("k", "UInt32", "")];
    for (format, want) in [("rowbinary", None), ("native", Some(ErrorClass::Fatal))] {
        let sink = placed_sink::<Owned<Keyed>>(format, &columns, "xxHash64(k)").await;
        let (failed, shards) = encode_and_route(&sink, rows());
        assert_eq!(failed, want, "{format}");
        assert_eq!(shards[1], 0, "{format}");
    }
}

/// A tuple-struct row. RowBinary refuses it at the first record; Native
/// encodes it, and the router reads its key by position, so the row goes
/// where the same values as a named struct go.
#[tokio::test]
async fn a_tuple_row_is_read_by_position() {
    #[derive(Serialize)]
    struct Pair(u64, String);
    impl spate_clickhouse::ClickHouseRow for Pair {
        const COLUMNS: &'static [&'static str] = &["id", "name"];
    }
    #[derive(Serialize, ClickHouseRow)]
    struct Named {
        id: u64,
        name: String,
    }
    let columns = [("id", "UInt64", ""), ("name", "String", "")];
    for (format, want) in [("rowbinary", Some(ErrorClass::Fatal)), ("native", None)] {
        let sink = placed_sink::<Owned<Named>>(format, &columns, "xxHash64(name)").await;
        let names: Vec<String> = (0..32).map(|i| format!("n-{i}")).collect();
        let (failed, by_position) =
            encode_and_route(&sink, names.iter().map(|n| Pair(1, n.clone())).collect());
        assert_eq!(failed, want, "{format}");
        let (_, by_name) = encode_and_route(
            &sink,
            names
                .iter()
                .map(|n| Named {
                    id: 1,
                    name: n.clone(),
                })
                .collect(),
        );
        assert_eq!(by_position, by_name, "{format}");
        assert!(by_name.contains(&1), "{format}: some row leaves shard 0");
    }
}

/// A replica's refusal reaches `connect`'s error as the client's error,
/// printed once in the chain, and the configured password reaches neither
/// the chain nor `Debug`.
#[tokio::test]
async fn a_refused_startup_carries_the_client_error_without_the_password() {
    let mock = Mock::new();
    // 194 = REQUIRED_PASSWORD.
    mock.add(handlers::exception(194));
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
        r#"
table: orders
compression: none
"#,
    )
    .expect("config yaml");
    let mut store = store(&[&[mock.url()]]);
    store.username = Some("spate".into());
    store.password = Some("hunter2".into());
    let err = ClickHouseSinkBuilder::new(cfg, store)
        .expect("valid sink config")
        .connect::<Owned<TestRow>>()
        .await
        .expect_err("a refused schema read must fail startup");
    assert!(
        find_source::<spate_core::error::ClientError>(&err)
            .is_some_and(|client| client.inner().is::<clickhouse::error::Error>()),
        "{err:?}"
    );
    let shown = spate_core::error::chain(&err);
    assert_eq!(
        shown,
        format!(
            "the ClickHouse sink is unavailable: sink.clickhouse: could not fetch schema for \
             `orders` from {}: bad response: Code: 194",
            mock.url()
        )
    );
    for text in [shown, format!("{err:?}")] {
        assert!(!text.contains("hunter2"), "{text}");
    }
}

// The check a `distributed` block attaches reads the block again. These call
// it straight after `connect`, with the re-read's answers queued; the mock
// panics on drop if a re-read stops before a queued answer.

/// The check a sink attaches once connected over `weights` by `expr`, one
/// replica per shard on `replicas`. Queue the re-read's answers after this.
async fn connected_check(replicas: &Replicas, expr: &str, weights: &[u32]) -> SinkCheckFn {
    let builder = distributed_builder(replicas, weights.len());
    answer_placement(replicas, expr, weights);
    let sink = connect(builder).await.expect("a supported placement");
    sink.into_parts()
        .check
        .expect("a distributed block attaches a check")
}

/// The reason the check gives, asserting its class.
async fn check_refusal(check: &SinkCheckFn, class: ErrorClass) -> String {
    let err = check().await.expect_err("the re-read stops");
    assert_eq!(err.class(), class, "{err}");
    spate_core::error::chain(&err)
}

/// `orders_dist` connected over `[1, 1]` by `xxHash64(id)`, re-read with
/// what `answer` queues: the reason, which must be Fatal.
async fn drift(answer: impl FnOnce(&Replicas)) -> String {
    let mock = Replicas::new(2);
    let check = connected_check(&mock, "xxHash64(id)", &[1, 1]).await;
    answer(&mock);
    check_refusal(&check, ErrorClass::Fatal).await
}

/// [`drift`] for a re-read that cannot tell: the reason, which must be
/// Retryable.
async fn cannot_tell(answer: impl FnOnce(&Replicas)) -> String {
    let mock = Replicas::new(2);
    let check = connected_check(&mock, "xxHash64(id)", &[1, 1]).await;
    answer(&mock);
    check_refusal(&check, ErrorClass::Retryable).await
}

const DRIFT: &str = "sink error (Fatal): sink.clickhouse.distributed: ";
const CANNOT_TELL: &str = "sink error (Retryable): sink.clickhouse.distributed: ";

/// A re-read of the same placement passes and logs nothing.
#[test]
fn an_unchanged_placement_passes_quietly() {
    let rounds = rereads_logged(2, |mock, _| {
        answer_placement(mock, "xxHash64(id)", &[1, 1]);
    });
    for (outcome, lines) in &rounds {
        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(lines.is_empty(), "{lines:#?}");
    }
}

/// A weight change on the listed shards names both lists in full.
#[tokio::test]
async fn a_weight_change_fails_the_check_with_both_lists() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(cluster(&[1, 3])));
    })
    .await;
    assert_eq!(
        reason,
        format!(
            "{DRIFT}the shard weights of cluster `prod` changed since the sink connected, \
             from 1, 1 to 1, 3"
        )
    );
}

/// Weights that all drop to zero are a change too, and never a divisor.
#[tokio::test]
async fn weights_dropped_to_zero_fail_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(cluster(&[0, 0])));
    })
    .await;
    assert!(reason.ends_with("from 1, 1 to 0, 0"), "{reason}");
}

/// A cluster that gained a shard names both counts.
#[tokio::test]
async fn a_shard_count_change_fails_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(cluster(&[1, 1, 1])));
    })
    .await;
    assert_eq!(
        reason,
        format!("{DRIFT}the store has 2 shard(s) but cluster `prod` has 3")
    );
}

/// Queues a re-read of `orders_dist` that finds cluster `prod` listing one
/// shard of weight 1, then `views`, each replica's answer in store order.
fn one_shard_left(mock: &Replicas, views: Vec<Answer>) {
    mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
    mock.add(handlers::provide(cluster(&[1])));
    for (shard, view) in views.into_iter().enumerate() {
        view(mock.replica(shard));
    }
}

/// One replica's answer to the cluster query, queued on its mock.
type Answer = Box<dyn FnOnce(&Mock)>;

fn lists(rows: Vec<ClusterReplicaRow>) -> Answer {
    Box::new(move |mock: &Mock| {
        mock.add(handlers::provide(rows));
    })
}

/// A cluster that lists fewer shards than the store fails the check when
/// every replica of the store lists that same count.
#[tokio::test]
async fn fewer_shards_that_every_replica_lists_fail_the_check() {
    let reason = drift(|mock| {
        one_shard_left(mock, vec![lists(cluster(&[1])), lists(cluster(&[1]))]);
    })
    .await;
    assert_eq!(
        reason,
        format!("{DRIFT}the store has 2 shard(s) but cluster `prod` has 1")
    );
}

/// Replicas agree by the shards they list, so a shard that keeps two
/// replicas still counts once.
#[tokio::test]
async fn fewer_shards_with_two_replicas_each_fail_the_check() {
    let two_replicas = || {
        vec![
            cluster_row(1, 1, "ch-0", false),
            cluster_row(1, 1, "ch-1", false),
        ]
    };
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(two_replicas()));
        mock.replica(0).add(handlers::provide(two_replicas()));
        mock.replica(1).add(handlers::provide(two_replicas()));
    })
    .await;
    assert_eq!(
        reason,
        format!("{DRIFT}the store has 2 shard(s) but cluster `prod` has 1")
    );
}

/// A restarted discovery node answers before it registers again, with no
/// rows for the cluster, so fewer shards cannot tell.
#[tokio::test]
async fn fewer_shards_while_a_replica_lists_none_cannot_tell() {
    let reason = cannot_tell(|mock| {
        one_shard_left(mock, vec![lists(cluster(&[1])), lists(Vec::new())]);
    })
    .await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}cluster `prod` lists 1 of the store's 2 shard(s), but store shard 1 \
             (replica "
        )),
        "{reason}"
    );
    assert!(reason.ends_with(") lists 0"), "{reason}");
}

/// A replica that still lists the store's count while the endpoint lists
/// fewer cannot tell either.
#[tokio::test]
async fn fewer_shards_while_a_replica_lists_more_cannot_tell() {
    let reason = cannot_tell(|mock| {
        one_shard_left(mock, vec![lists(cluster(&[1])), lists(cluster(&[1, 1]))]);
    })
    .await;
    assert!(reason.starts_with(CANNOT_TELL), "{reason}");
    assert!(reason.ends_with(") lists 2"), "{reason}");
}

/// The re-read asks each replica again, so a replica moved to another shard
/// fails the check.
#[tokio::test]
async fn a_replica_moved_to_another_shard_fails_the_check() {
    let mock = Replicas::new(2);
    let check = connected_check(&mock, "xxHash64(id)", &[1, 1]).await;
    answer_endpoint(&mock, cluster(&[1, 1]));
    mock.replica(0)
        .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    mock.replica(1)
        .add(handlers::provide(system_clusters(&[1, 1], Some(0))));
    let reason = check_refusal(&check, ErrorClass::Fatal).await;
    assert!(
        reason.starts_with(&format!(
            "{DRIFT}store shard 0 (replica {}) answers that it is shard_num 2",
            mock.url()
        )),
        "{reason}"
    );
}

/// A replica that answers it is another shard fails the check even while a
/// later replica does not answer.
#[tokio::test]
async fn a_moved_replica_fails_the_check_beside_a_failed_one() {
    let mock = Replicas::new(2);
    let check = connected_check(&mock, "xxHash64(id)", &[1, 1]).await;
    answer_endpoint(&mock, cluster(&[1, 1]));
    mock.replica(0)
        .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    mock.replica(1)
        .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    let reason = check_refusal(&check, ErrorClass::Fatal).await;
    assert!(
        reason.starts_with(&format!(
            "{DRIFT}store shard 0 (replica {}) answers that it is shard_num 2",
            mock.url()
        )),
        "{reason}"
    );
}

/// The re-read asks past a replica that does not answer, so a moved replica
/// after it fails the check.
#[tokio::test]
async fn a_moved_replica_after_a_failed_one_fails_the_check() {
    let mock = Replicas::new(2);
    let check = connected_check(&mock, "xxHash64(id)", &[1, 1]).await;
    answer_endpoint(&mock, cluster(&[1, 1]));
    mock.replica(0)
        .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    mock.replica(1)
        .add(handlers::provide(system_clusters(&[1, 1], Some(0))));
    let reason = check_refusal(&check, ErrorClass::Fatal).await;
    assert!(
        reason.starts_with(&format!(
            "{DRIFT}store shard 1 (replica {}) answers that it is shard_num 1",
            mock.replica(1).url()
        )),
        "{reason}"
    );
}

/// A replica that does not answer, alone in its shard, cannot tell while
/// the others confirm their places. The reason names the shard and keeps the
/// client's error.
#[tokio::test]
async fn a_failed_replica_in_a_one_replica_shard_cannot_tell() {
    let reason = cannot_tell(|mock| {
        answer_endpoint(mock, cluster(&[1, 1]));
        mock.replica(0)
            .add(handlers::provide(system_clusters(&[1, 1], Some(0))));
        mock.replica(1)
            .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    })
    .await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}store shard 1 has no replica that answers; could not fetch cluster \
             topology from"
        )),
        "{reason}"
    );
    assert!(
        reason.ends_with("bad response: Service Unavailable"),
        "{reason}"
    );
}

/// When several shards have no replica that answers, the reason names the
/// first in store order, with its replica's error.
#[tokio::test]
async fn the_first_uncovered_shard_is_the_reason() {
    let reason = cannot_tell(|mock| {
        answer_endpoint(mock, cluster(&[1, 1]));
        mock.replica(0)
            .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
        mock.replica(1)
            .add(handlers::failure(hyper::StatusCode::BAD_GATEWAY));
    })
    .await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}store shard 0 has no replica that answers;"
        )),
        "{reason}"
    );
    assert!(
        reason.ends_with("bad response: Service Unavailable"),
        "{reason}"
    );
}

// The tests below put the block's endpoint on its own mock, `front`, and the
// store's replicas on `replicas`, so each mock's queue shows what was asked.

/// `orders_dist` on the cluster `{cl}`, which `getMacro` expands to `prod`.
fn dist_over_macro() -> EngineRow {
    engine_row(
        "Distributed",
        "Distributed('{cl}', '', 'orders', xxHash64(id))",
    )
}

/// The check of a two-shard sink whose `distributed.endpoint` is `front`,
/// over `replicas`, each replica of shard `i` answering `views[i]` at
/// `connect`.
async fn check_beside(
    front: &Mock,
    replicas: &Replicas,
    views: [Vec<ClusterReplicaRow>; 2],
) -> SinkCheckFn {
    check_beside_on(front, replicas, views, SyncClock::system()).await
}

/// [`check_beside`] with the check's time on `clock`.
async fn check_beside_on(
    front: &Mock,
    replicas: &Replicas,
    views: [Vec<ClusterReplicaRow>; 2],
    clock: SyncClock,
) -> SinkCheckFn {
    answer_each(replicas, 2, || handlers::provide(matching_columns()));
    answer_each(replicas, 2, || handlers::provide::<u8>([1u8]));
    front.add(handlers::provide(vec![dist_over_macro()]));
    front.add(handlers::provide(["prod".to_string()]));
    front.add(handlers::provide(cluster(&[1, 1])));
    front.add(handlers::provide(matching_columns()));
    for (shard, view) in views.into_iter().enumerate() {
        for replica in 0..replicas.per_shard() {
            replicas
                .at(shard, replica)
                .add(handlers::provide(view.clone()));
        }
    }
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: orders\ncompression: none\nformat: rowbinary\n\
         distributed: {{ table: orders_dist, endpoint: \"{}\" }}\n",
        front.url()
    ))
    .expect("config yaml");
    let urls = shard_urls(replicas, 2);
    let rows: Vec<&[&str]> = urls.iter().map(Vec::as_slice).collect();
    let builder = ClickHouseSinkBuilder::new(cfg, store(&rows))
        .expect("valid sink config")
        .with_clock(clock);
    connect(builder)
        .await
        .expect("a supported placement")
        .into_parts()
        .check
        .expect("a distributed block attaches a check")
}

/// [`check_beside`] with each replica in its place.
async fn in_place_beside(front: &Mock, replicas: &Replicas) -> SinkCheckFn {
    check_beside(
        front,
        replicas,
        [
            system_clusters(&[1, 1], Some(0)),
            system_clusters(&[1, 1], Some(1)),
        ],
    )
    .await
}

/// Queues on `front` a re-read whose request number `fails` (0 the engine,
/// 1 the macro, 2 the topology, 3 the columns) does not answer.
fn endpoint_fails_at(front: &Mock, fails: usize) {
    if fails > 0 {
        front.add(handlers::provide(vec![dist_over_macro()]));
    }
    if fails > 1 {
        front.add(handlers::provide(["prod".to_string()]));
    }
    if fails > 2 {
        front.add(handlers::provide(cluster(&[1, 1])));
    }
    front.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
}

/// While the endpoint does not answer, whichever of its requests fails, a
/// replica that lists the cluster with the same weights and answers it is
/// another shard holds readiness. The reason says the endpoint did not
/// answer, how long this has lasted, and keeps the endpoint's error.
#[tokio::test]
async fn a_moved_replica_holds_while_the_endpoint_does_not_answer() {
    for fails in 0..4 {
        let (front, replicas) = (Mock::new(), Replicas::new(2));
        let check = in_place_beside(&front, &replicas).await;
        endpoint_fails_at(&front, fails);
        moved_first(&replicas);
        let reason = check_refusal(&check, ErrorClass::Retryable).await;
        assert!(
            reason.starts_with(&format!(
                "{CANNOT_TELL}{} did not answer, and store shard 0 (replica {}) answers that it \
                 is shard_num 2",
                front.url(),
                replicas.url()
            )),
            "request {fails}: {reason}"
        );
        assert!(
            reason.contains(", for 0s of the 300s a restarting node is given: "),
            "request {fails}: {reason}"
        );
        assert!(
            reason.ends_with("bad response: Service Unavailable"),
            "request {fails}: {reason}"
        );
    }
}

/// Queues each replica's listing of a two-shard cluster in which shard 0's
/// replica answers it is shard 2 and shard 1's is in its place.
fn moved_first(replicas: &Replicas) {
    replicas
        .replica(0)
        .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    replicas
        .replica(1)
        .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
}

/// While the endpoint does not answer, a replica whose listing fails is
/// passed over, and another that answers it is another shard holds
/// readiness.
#[tokio::test]
async fn a_moved_replica_beside_a_failed_listing_holds_without_the_endpoint() {
    let (front, replicas) = (Mock::new(), Replicas::new(2));
    let check = in_place_beside(&front, &replicas).await;
    endpoint_fails_at(&front, 0);
    replicas
        .replica(0)
        .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    replicas
        .replica(1)
        .add(handlers::provide(system_clusters(&[1, 1], Some(0))));
    let reason = check_refusal(&check, ErrorClass::Retryable).await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}{} did not answer, and store shard 1 (replica {}) answers that it is \
             shard_num 1",
            front.url(),
            replicas.replica(1).url()
        )),
        "{reason}"
    );
}

/// A re-read on `clock` of a check that `in_place_beside` connected.
struct Held {
    front: Mock,
    replicas: Replicas,
    check: SinkCheckFn,
    clock: Arc<TestClock>,
}

impl Held {
    async fn new() -> Held {
        let (front, replicas) = (Mock::new(), Replicas::new(2));
        let clock = TestClock::frozen();
        let check = check_beside_on(
            &front,
            &replicas,
            [
                system_clusters(&[1, 1], Some(0)),
                system_clusters(&[1, 1], Some(1)),
            ],
            SyncClock::new(Arc::clone(&clock) as _),
        )
        .await;
        Held {
            front,
            replicas,
            check,
            clock,
        }
    }

    /// The reason of a re-read `after` the last, whose endpoint does not
    /// answer and whose replicas answer as `queue` queues, with its class.
    async fn without_endpoint(
        &self,
        after: Duration,
        queue: impl FnOnce(&Replicas),
    ) -> (ErrorClass, String) {
        self.clock.advance(after);
        endpoint_fails_at(&self.front, 0);
        queue(&self.replicas);
        let err = (self.check)()
            .await
            .expect_err("the endpoint does not answer");
        (err.class(), spate_core::error::chain(&err))
    }

    /// The outcome of a re-read `after` the last, whose endpoint answers as
    /// `queue` queues on it and the replicas.
    async fn with_endpoint(
        &self,
        after: Duration,
        queue: impl FnOnce(&Mock, &Replicas),
    ) -> Result<(), SinkError> {
        self.clock.advance(after);
        queue(&self.front, &self.replicas);
        (self.check)().await
    }
}

/// Queues the endpoint's answers for a re-read that finds the placement
/// `in_place_beside` connected.
fn endpoint_answers(front: &Mock) {
    front.add(handlers::provide(vec![dist_over_macro()]));
    front.add(handlers::provide(["prod".to_string()]));
    front.add(handlers::provide(cluster(&[1, 1])));
    front.add(handlers::provide(matching_columns()));
}

/// Each replica in its place.
fn in_place(replicas: &Replicas) {
    answer_views(replicas, &[1, 1]);
}

const SECOND: Duration = Duration::from_secs(1);
const SHORT_FOR: Duration = Duration::from_secs(300);

/// A moved replica holds readiness up to the time a restarting node is
/// given, counted from the first round that found it, and fails the run
/// once that has passed.
#[tokio::test]
async fn a_moved_replica_fails_the_run_once_held_past_five_minutes() {
    let held = Held::new().await;
    let (class, reason) = held.without_endpoint(Duration::ZERO, moved_first).await;
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(reason.contains(", for 0s of the 300s"), "{reason}");
    let (class, reason) = held.without_endpoint(SHORT_FOR, moved_first).await;
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(reason.contains(", for 300s of the 300s"), "{reason}");
    let (class, reason) = held.without_endpoint(SECOND, moved_first).await;
    assert_eq!(class, ErrorClass::Fatal, "{reason}");
    assert!(
        reason.starts_with(&format!(
            "{DRIFT}{} did not answer, and store shard 0 (replica {}) answers that it is \
             shard_num 2",
            held.front.url(),
            held.replicas.url()
        )),
        "{reason}"
    );
    assert!(
        reason.contains(", for 301s, past the 300s a restarting node is given: "),
        "{reason}"
    );
    assert!(
        reason.ends_with("bad response: Service Unavailable"),
        "{reason}"
    );
}

/// A round whose endpoint does not answer keeps the count, whatever its
/// replicas answer: one in which every replica is in its place, and one in
/// which the moved replica fails.
#[tokio::test]
async fn rounds_without_the_endpoint_keep_the_count() {
    let held = Held::new().await;
    let (class, _) = held.without_endpoint(Duration::ZERO, moved_first).await;
    assert_eq!(class, ErrorClass::Retryable);
    let (class, reason) = held
        .without_endpoint(Duration::from_secs(200), in_place)
        .await;
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(!reason.contains("answers that it is"), "{reason}");
    let (class, reason) = held
        .without_endpoint(Duration::from_secs(100), |replicas| {
            replicas
                .replica(0)
                .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
            replicas
                .replica(1)
                .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
        })
        .await;
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(!reason.contains("answers that it is"), "{reason}");
    let (class, reason) = held.without_endpoint(SECOND, moved_first).await;
    assert_eq!(class, ErrorClass::Fatal, "{reason}");
    assert!(reason.contains(", for 301s, past the 300s"), "{reason}");
}

/// What the endpoint, then the replicas, answer in one re-read.
type EndpointAnswers = Box<dyn FnOnce(&Mock, &Replicas)>;

/// A round whose endpoint answers clears the count, whatever it then finds:
/// a passing round, a table it cannot find, and a replica that fails. The
/// next moved replica starts its own 5 minutes.
#[tokio::test]
async fn a_round_the_endpoint_answers_clears_the_count() {
    let held = Held::new().await;
    let rounds: [(&str, EndpointAnswers); 3] = [
        (
            "passing",
            Box::new(|front, replicas| {
                endpoint_answers(front);
                in_place(replicas);
            }),
        ),
        (
            "table not found",
            Box::new(|front, _| {
                front.add(handlers::provide(Vec::<EngineRow>::new()));
            }),
        ),
        (
            "failed replica",
            Box::new(|front, replicas| {
                endpoint_answers(front);
                replicas
                    .replica(0)
                    .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
                replicas
                    .replica(1)
                    .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
            }),
        ),
    ];
    for (what, answer) in rounds {
        let (class, _) = held.without_endpoint(Duration::ZERO, moved_first).await;
        assert_eq!(class, ErrorClass::Retryable, "{what}");
        let outcome = held.with_endpoint(Duration::from_secs(200), answer).await;
        assert_eq!(outcome.is_ok(), what == "passing", "{what}: {outcome:?}");
        let (class, reason) = held
            .without_endpoint(Duration::from_secs(200), moved_first)
            .await;
        assert_eq!(class, ErrorClass::Retryable, "{what}: {reason}");
        assert!(reason.contains(", for 0s of the 300s"), "{what}: {reason}");
    }
}

/// A round whose endpoint answers with fewer shards than the store also
/// clears the count, since the endpoint answered.
#[tokio::test]
async fn a_short_round_the_endpoint_answers_clears_the_count() {
    let held = Held::new().await;
    let (class, _) = held.without_endpoint(Duration::ZERO, moved_first).await;
    assert_eq!(class, ErrorClass::Retryable);
    let outcome = held
        .with_endpoint(Duration::from_secs(200), |front, replicas| {
            front.add(handlers::provide(vec![dist_over_macro()]));
            front.add(handlers::provide(["prod".to_string()]));
            front.add(handlers::provide(cluster(&[1])));
            // The replicas still list two shards, so the round cannot tell.
            in_place(replicas);
        })
        .await;
    let err = outcome.expect_err("one shard is missing");
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    let (class, reason) = held
        .without_endpoint(Duration::from_secs(200), moved_first)
        .await;
    assert_eq!(class, ErrorClass::Retryable, "{reason}");
    assert!(reason.contains(", for 0s of the 300s"), "{reason}");
}

/// A moved replica warns once, on the round that finds it, since the core
/// logs only the first round of a failing streak. A round the endpoint
/// answers clears it, and the next moved replica warns again.
#[test]
fn a_moved_replica_warns_when_it_is_found() {
    // The endpoint's own runtime, whose worker serves it while the re-reads
    // run on theirs.
    let served = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let front = {
        let _in = served.enter();
        Mock::new()
    };
    let rounds = rereads_logged_after(
        (2, 1),
        async |replicas| in_place_beside(&front, replicas).await,
        4,
        |replicas, i| {
            if i == 2 {
                endpoint_answers(&front);
                in_place(replicas);
            } else {
                endpoint_fails_at(&front, 0);
                moved_first(replicas);
            }
        },
    );
    let warned: Vec<usize> = rounds.iter().map(|(_, lines)| lines.len()).collect();
    assert_eq!(warned, [1, 0, 0, 1], "{rounds:#?}");
    for (i, (outcome, lines)) in rounds.iter().enumerate() {
        assert_eq!(outcome.is_ok(), i == 2, "{outcome:?}");
        for line in lines {
            assert!(
                line.contains(&format!(
                    "{} did not answer, and store shard 0",
                    front.url()
                )),
                "{line}"
            );
            assert!(line.contains("answers that it is shard_num 2"), "{line}");
            assert!(
                line.contains(
                    "the sink holds readiness, and the run fails if this lasts longer than 300s"
                ),
                "{line}"
            );
        }
    }
}

/// While the endpoint does not answer, a replica whose listing has other
/// weights or another count places nothing, and the check cannot tell.
#[tokio::test]
async fn a_replica_listing_another_cluster_cannot_tell_without_the_endpoint() {
    let (front, replicas) = (Mock::new(), Replicas::new(2));
    let check = in_place_beside(&front, &replicas).await;
    endpoint_fails_at(&front, 0);
    replicas
        .replica(0)
        .add(handlers::provide(system_clusters(&[1, 3], Some(1))));
    replicas
        .replica(1)
        .add(handlers::provide(system_clusters(&[1], Some(0))));
    let reason = check_refusal(&check, ErrorClass::Retryable).await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}could not fetch table engine from {}",
            front.url()
        )),
        "{reason}"
    );
}

/// While the endpoint does not answer, a replica that listed the cluster
/// differently at the last completed read is not asked: nothing is queued
/// for it.
#[tokio::test]
async fn a_drifted_replica_is_not_asked_without_the_endpoint() {
    let (front, replicas) = (Mock::new(), Replicas::new(2));
    let check = check_beside(
        &front,
        &replicas,
        [
            system_clusters(&[1, 1], Some(0)),
            seen_from(&[(1, "elsewhere-0"), (2, "elsewhere-1")], Some(1)),
        ],
    )
    .await;
    endpoint_fails_at(&front, 0);
    replicas
        .replica(0)
        .add(handlers::provide(system_clusters(&[1, 1], Some(0))));
    check_refusal(&check, ErrorClass::Retryable).await;
}

/// A replica that does not answer while the endpoint does is no reason to
/// ask the replicas again: nothing more is queued.
#[tokio::test]
async fn a_failed_replica_with_the_endpoint_answering_asks_nothing_more() {
    let (front, replicas) = (Mock::new(), Replicas::new(2));
    let check = in_place_beside(&front, &replicas).await;
    front.add(handlers::provide(vec![dist_over_macro()]));
    front.add(handlers::provide(["prod".to_string()]));
    front.add(handlers::provide(cluster(&[1, 1])));
    front.add(handlers::provide(matching_columns()));
    replicas
        .replica(0)
        .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    replicas
        .replica(1)
        .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    let reason = check_refusal(&check, ErrorClass::Retryable).await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}store shard 0 has no replica that answers; could not fetch cluster \
             topology from {}",
            replicas.url()
        )),
        "{reason}"
    );
}

/// The re-read's warning for a replica that fails it.
const FAILED_REREAD: &str = "replica failed the placement re-read; it holds no readiness while \
                             another replica of its shard answers";

/// The re-read's warning for a round that passes without the endpoint.
const ENDPOINT_UNREAD: &str = "did not answer the placement re-read, so the table's definition \
                               is not read again until it does";

/// The endpoint's re-read of `orders_dist` over `[1, 1]` on `mock`, shard
/// 0's first replica.
fn endpoint_rereads(mock: &Replicas) {
    mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
    mock.add(handlers::provide(cluster(&[1, 1])));
    mock.add(handlers::provide(matching_columns()));
}

/// `(shard, replica)` lists the cluster in its place, or fails.
fn in_place_or_fails(replicas: &Replicas, (shard, replica): (usize, usize), answers: bool) {
    let mock = replicas.at(shard, replica);
    if answers {
        mock.add(handlers::provide(system_clusters(&[1, 1], Some(shard))));
    } else {
        mock.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
    }
}

/// A replica that fails the re-read beside one of its shard that answers
/// passes. It warns on the round it starts to fail, not while it keeps
/// failing, nothing when it answers again, and again once it fails again.
#[test]
fn a_failed_replica_warns_once_while_it_keeps_failing() {
    let rounds = rereads_logged_after(
        (2, 2),
        async |mock| connected_check(mock, "xxHash64(id)", &[1, 1]).await,
        4,
        |mock, i| {
            endpoint_rereads(mock);
            for place in [(0, 0), (0, 1), (1, 0)] {
                in_place_or_fails(mock, place, true);
            }
            in_place_or_fails(mock, (1, 1), i == 2);
        },
    );
    let warned: Vec<usize> = rounds.iter().map(|(_, lines)| lines.len()).collect();
    assert_eq!(warned, [1, 0, 0, 1], "{rounds:#?}");
    for (outcome, lines) in &rounds {
        assert!(outcome.is_ok(), "{outcome:?}");
        for line in lines {
            assert!(line.contains(FAILED_REREAD), "{line}");
            assert!(line.contains("store shard 1"), "{line}");
            assert!(line.contains("Service Unavailable"), "{line}");
        }
    }
}

/// A failing replica that a round does not ask keeps its state: the
/// endpoint's own replica is not asked while the endpoint fails, and warns
/// no second time when it fails again after.
#[test]
fn an_unasked_replica_keeps_its_failing_state() {
    let rounds = rereads_logged_after(
        (2, 2),
        async |mock| connected_check(mock, "xxHash64(id)", &[1, 1]).await,
        3,
        |mock, i| {
            if i == 1 {
                mock.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
            } else {
                endpoint_rereads(mock);
                in_place_or_fails(mock, (0, 0), false);
            }
            for place in [(0, 1), (1, 0), (1, 1)] {
                in_place_or_fails(mock, place, true);
            }
        },
    );
    for (outcome, _) in &rounds {
        assert!(outcome.is_ok(), "{outcome:?}");
    }
    let lines: Vec<&[String]> = rounds.iter().map(|(_, lines)| lines.as_slice()).collect();
    let [[failed], [unread], []] = lines[..] else {
        panic!("one warning on each of the first two rounds: {lines:#?}");
    };
    assert!(failed.contains(FAILED_REREAD), "{failed}");
    assert!(unread.contains(ENDPOINT_UNREAD), "{unread}");
}

/// The runtime that serves `front` while the re-reads run on theirs, and
/// `front` on it.
fn served_front() -> (tokio::runtime::Runtime, Mock) {
    let served = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let front = {
        let _in = served.enter();
        Mock::new()
    };
    (served, front)
}

/// While every shard has a replica that lists the cluster with the weights
/// the sink connected with, a round whose endpoint fails transiently passes.
/// It warns on the first such round since the endpoint answered.
#[test]
fn a_transient_endpoint_failure_with_every_shard_covered_passes_and_warns_once() {
    let (_served, front) = served_front();
    let rounds = rereads_logged_after(
        (2, 2),
        async |replicas| in_place_beside(&front, replicas).await,
        4,
        |replicas, i| {
            if i == 2 {
                endpoint_answers(&front);
            } else {
                endpoint_fails_at(&front, 0);
            }
            in_place(replicas);
        },
    );
    let warned: Vec<usize> = rounds.iter().map(|(_, lines)| lines.len()).collect();
    assert_eq!(warned, [1, 0, 0, 1], "{rounds:#?}");
    for (outcome, lines) in &rounds {
        assert!(outcome.is_ok(), "{outcome:?}");
        for line in lines {
            assert!(
                line.contains(&format!("{} {ENDPOINT_UNREAD}", front.url())),
                "{line}"
            );
            assert!(line.contains("Service Unavailable"), "{line}");
        }
    }
}

/// While the endpoint has listed fewer shards than the store, a round whose
/// endpoint fails holds readiness, though every shard is covered.
#[tokio::test]
async fn a_short_streak_holds_without_the_endpoint() {
    let (front, replicas) = (Mock::new(), Replicas::per_shard(2, 2));
    let check = in_place_beside(&front, &replicas).await;
    front.add(handlers::provide(vec![dist_over_macro()]));
    front.add(handlers::provide(["prod".to_string()]));
    front.add(handlers::provide(cluster(&[1])));
    in_place(&replicas);
    let reason = check_refusal(&check, ErrorClass::Retryable).await;
    assert!(
        reason.contains("lists 1 of the store's 2 shard(s)"),
        "{reason}"
    );
    endpoint_fails_at(&front, 0);
    in_place(&replicas);
    let reason = check_refusal(&check, ErrorClass::Retryable).await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}could not fetch table engine from {}",
            front.url()
        )),
        "{reason}"
    );
}

/// While the endpoint does not answer, the first replica in store order that
/// names another shard is named, though the round asks another first.
#[tokio::test]
async fn the_first_moved_replica_in_store_order_is_named_whatever_the_ask_order() {
    let (front, replicas) = (Mock::new(), Replicas::per_shard(2, 2));
    let check = in_place_beside(&front, &replicas).await;
    endpoint_fails_at(&front, 0);
    // A first round asks replica 0 of each shard before replica 1 of any.
    for (shard, replica, marks) in [(0, 0, 0), (0, 1, 1), (1, 0, 0), (1, 1, 1)] {
        replicas
            .at(shard, replica)
            .add(handlers::provide(system_clusters(&[1, 1], Some(marks))));
    }
    let reason = check_refusal(&check, ErrorClass::Retryable).await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}{} did not answer, and store shard 0 (replica {}) answers that it is \
             shard_num 2",
            front.url(),
            replicas.at(0, 1).url()
        )),
        "{reason}"
    );
}

/// An endpoint that refuses the account, here one the server no longer
/// knows, cannot tell, though every shard is covered.
#[tokio::test]
async fn a_refused_endpoint_cannot_tell_with_every_shard_covered() {
    let (front, replicas) = (Mock::new(), Replicas::per_shard(2, 2));
    let check = in_place_beside(&front, &replicas).await;
    front.add(handlers::exception(192));
    in_place(&replicas);
    let reason = check_refusal(&check, ErrorClass::Retryable).await;
    assert!(
        reason.starts_with(&format!("{CANNOT_TELL}could not fetch table engine from")),
        "{reason}"
    );
    assert!(reason.contains("Code: 192"), "{reason}");
}

/// While the endpoint does not answer, a shard whose replicas fail, or list
/// the cluster with other weights or another shard count, is not covered.
/// The round cannot tell, keeps the endpoint's error and names the shard.
#[tokio::test]
async fn an_unanswered_endpoint_with_a_shard_uncovered_cannot_tell() {
    let listings: [fn() -> Option<Vec<ClusterReplicaRow>>; 4] = [
        || None,
        || Some(system_clusters(&[1, 3], Some(0))),
        || Some(system_clusters(&[1, 1, 1], Some(0))),
        || Some(Vec::new()),
    ];
    for (n, listing) in listings.iter().enumerate() {
        let (front, replicas) = (Mock::new(), Replicas::per_shard(2, 2));
        let check = in_place_beside(&front, &replicas).await;
        endpoint_fails_at(&front, 0);
        for replica in 0..2 {
            let mock = replicas.at(0, replica);
            match listing() {
                Some(rows) => {
                    mock.add(handlers::provide(rows));
                }
                None => {
                    mock.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
                }
            }
            in_place_or_fails(&replicas, (1, replica), true);
        }
        let reason = check_refusal(&check, ErrorClass::Retryable).await;
        assert!(
            reason.starts_with(&format!(
                "{CANNOT_TELL}could not fetch table engine from {}",
                front.url()
            )),
            "listing {n}: {reason}"
        );
        assert!(
            reason.contains(
                "; no replica of store shard 0 answered the re-read with a listing of the \
                 cluster that holds the weights the sink connected with"
            ),
            "listing {n}: {reason}"
        );
    }
}

/// A drifted replica that fails a later round stays drifted, so it is still
/// not asked while the endpoint does not answer.
#[tokio::test]
async fn a_drifted_replica_that_misses_a_round_stays_unasked_without_the_endpoint() {
    let (front, replicas) = (Mock::new(), Replicas::per_shard(2, 2));
    let check = in_place_beside(&front, &replicas).await;
    endpoint_answers(&front);
    for place in [(0, 0), (0, 1), (1, 0)] {
        in_place_or_fails(&replicas, place, true);
    }
    replicas.at(1, 1).add(handlers::provide(seen_from(
        &[(1, "elsewhere-0"), (2, "elsewhere-1")],
        Some(1),
    )));
    check().await.expect("a drifted replica passes");
    endpoint_answers(&front);
    for place in [(0, 0), (0, 1), (1, 0)] {
        in_place_or_fails(&replicas, place, true);
    }
    in_place_or_fails(&replicas, (1, 1), false);
    check()
        .await
        .expect("a failed replica beside one that answers passes");
    // Nothing is queued for the drifted replica, so asking it fails the test.
    endpoint_fails_at(&front, 0);
    for place in [(0, 0), (0, 1), (1, 0)] {
        in_place_or_fails(&replicas, place, true);
    }
    check().await.expect("every shard is covered");
}

/// A recreated table with another sharding expression stops the re-read at
/// the engine.
#[tokio::test]
async fn an_expression_change_fails_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(name)")]));
    })
    .await;
    assert_eq!(
        reason,
        format!(
            "{DRIFT}the sharding expression of `orders_dist` changed since the sink \
             connected, from `xxHash64(id)` to `xxHash64(name)`"
        )
    );
}

/// The expressions are cut as `connect` cuts the one it refuses.
#[tokio::test]
async fn a_long_expression_change_is_cut() {
    let long = format!("xxHash64({})", "e".repeat(600));
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders(&long)]));
    })
    .await;
    let cut = spate_core::error::cut_to(&long, spate_core::error::REPLY_TEXT_MAX_CHARS);
    assert!(cut.ends_with('…'), "the expression is long enough to cut");
    assert!(
        reason.ends_with(&format!("from `xxHash64(id)` to `{cut}`")),
        "{reason}"
    );
}

/// A key column retyped in the `Distributed` table alone is a change.
#[tokio::test]
async fn a_key_type_change_fails_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(cluster(&[1, 1])));
        mock.add(handlers::provide(system_columns(&[
            ("id", "UInt32", ""),
            ("name", "String", ""),
        ])));
    })
    .await;
    assert_eq!(
        reason,
        format!(
            "{DRIFT}the type of sharding column `id` of `orders_dist` changed since the \
             sink connected, from UInt64 to UInt32"
        )
    );
}

/// ClickHouse refuses to drop a column the sharding key names, so a key
/// column missing from the re-read is one the account no longer sees, as
/// after `REVOKE SHOW COLUMNS(id)` on 26.8.
#[tokio::test]
async fn a_key_column_hidden_from_the_account_cannot_tell() {
    let reason = cannot_tell(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(cluster(&[1, 1])));
        mock.add(handlers::provide(system_columns(&[("name", "String", "")])));
    })
    .await;
    assert_eq!(
        reason,
        format!("{CANNOT_TELL}sharding column `id` is not a column of `orders_dist`")
    );
}

/// A table that no longer declares a sharding key is a change.
#[tokio::test]
async fn a_table_without_a_sharding_key_fails_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![engine_row(
            "Distributed",
            "Distributed('prod', '', 'orders')",
        )]));
    })
    .await;
    assert!(
        reason.starts_with(&format!(
            "{DRIFT}the Distributed table `orders_dist` declares no sharding key"
        )),
        "{reason}"
    );
}

/// A table that now reads another database than the sink's is a change.
#[tokio::test]
async fn a_distributed_table_over_another_database_fails_the_check() {
    let mock = Mock::new();
    mock.add(handlers::provide(matching_columns()));
    mock.add(handlers::provide::<u8>([1u8]));
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
        "table: orders\ndatabase: analytics\ncompression: none\n\
         distributed: { table: orders_dist }\n",
    )
    .unwrap();
    let builder = ClickHouseSinkBuilder::new(cfg, store(&[&[mock.url()]])).unwrap();
    answer_placement(&mock, "xxHash64(id)", &[1]);
    let check = connect(builder)
        .await
        .expect("an empty database argument connects")
        .into_parts()
        .check
        .expect("a distributed block attaches a check");
    mock.add(handlers::provide(vec![engine_row(
        "Distributed",
        "Distributed('prod', 'staging', 'orders', xxHash64(id))",
    )]));
    assert_eq!(
        check_refusal(&check, ErrorClass::Fatal).await,
        format!(
            "{DRIFT}the Distributed table `analytics`.`orders_dist` reads database \
             `staging` on each shard, but the sink writes database `analytics`"
        )
    );
}

/// Each answer that does not resolve to a placement holds readiness, and
/// names why.
#[tokio::test]
async fn an_answer_that_does_not_resolve_cannot_tell() {
    type Answer = Box<dyn FnOnce(&Mock)>;
    let engine = |full: &'static str| -> Answer {
        Box::new(move |mock: &Mock| {
            mock.add(handlers::provide(vec![engine_row("Distributed", full)]));
        })
    };
    let rows = |rows: Vec<ClusterReplicaRow>| -> Answer {
        Box::new(move |mock: &Mock| {
            mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
            mock.add(handlers::provide(rows));
        })
    };
    let cases: Vec<(&str, Answer)> = vec![
        (
            "could not parse the Distributed engine arguments",
            engine("Distributed('prod', '', 'orders', xxHash64(id)"),
        ),
        (
            "has an unclosed `{` or an empty macro name",
            engine("Distributed('{clu', '', 'orders', xxHash64(id))"),
        ),
        (
            "holds more than 8 macros",
            engine("Distributed('{a}{b}{c}{d}{e}{f}{g}{h}{i}', '', 'orders', xxHash64(id))"),
        ),
        (
            "names the macro `cluster`, which",
            Box::new(|mock: &Mock| {
                mock.add(handlers::provide(vec![engine_row(
                    "Distributed",
                    "Distributed('{cluster}', '', 'orders', xxHash64(id))",
                )]));
                mock.add(handlers::exception(139));
            }),
        ),
        (
            "reports an unexpected shard_num 5",
            rows(vec![
                cluster_row(1, 1, "ch-0", false),
                cluster_row(5, 1, "ch-1", false),
            ]),
        ),
        (
            "shard_num 1 reports inconsistent weights",
            rows(vec![
                cluster_row(1, 1, "ch-0", false),
                cluster_row(1, 2, "ch-1", false),
                cluster_row(2, 1, "ch-2", false),
            ]),
        ),
        (
            "the columns of `orders_dist` not found",
            Box::new(|mock: &Mock| {
                mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
                mock.add(handlers::provide(cluster(&[1, 1])));
                mock.add(handlers::provide(Vec::<ColumnRow>::new()));
            }),
        ),
    ];
    for (why, answer) in cases {
        let reason = cannot_tell(|mock| answer(mock)).await;
        assert!(reason.starts_with(CANNOT_TELL), "{reason}");
        assert!(reason.contains(why), "{why}: {reason}");
    }
}

#[tokio::test]
async fn a_table_no_longer_distributed_fails_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![engine_row(
            "MergeTree",
            "MergeTree ORDER BY id",
        )]));
    })
    .await;
    assert_eq!(
        reason,
        format!("{DRIFT}table `orders_dist` exists but its engine is MergeTree, not Distributed")
    );
}

#[tokio::test]
async fn a_distributed_table_over_another_local_table_fails_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![engine_row(
            "Distributed",
            "Distributed('prod', '', 'orders_v2', xxHash64(id))",
        )]));
    })
    .await;
    assert_eq!(
        reason,
        format!(
            "{DRIFT}the Distributed table `orders_dist` reads `orders_v2` on each shard, but \
             the sink writes `orders`"
        )
    );
}

/// A table now on another cluster stops the re-read before it reads that
/// cluster.
#[tokio::test]
async fn a_cluster_change_fails_the_check() {
    let reason = drift(|mock| {
        mock.add(handlers::provide(vec![engine_row(
            "Distributed",
            "Distributed('prod2', '', 'orders', xxHash64(id))",
        )]));
    })
    .await;
    assert_eq!(
        reason,
        format!(
            "{DRIFT}the cluster of `orders_dist` changed since the sink connected, from \
             `prod` to `prod2`"
        )
    );
}

/// A table the account no longer sees says nothing about the placement.
#[tokio::test]
async fn a_table_not_found_cannot_tell() {
    let reason = cannot_tell(|mock| {
        mock.add(handlers::provide(Vec::<EngineRow>::new()));
    })
    .await;
    assert!(
        reason.starts_with(&format!("{CANNOT_TELL}table `orders_dist` not found")),
        "{reason}"
    );
}

#[tokio::test]
async fn a_blank_definition_cannot_tell() {
    let reason = cannot_tell(|mock| {
        mock.add(handlers::provide(vec![engine_row("Distributed", "")]));
    })
    .await;
    assert!(reason.contains("its definition is not"), "{reason}");
}

#[tokio::test]
async fn a_cluster_not_listed_cannot_tell() {
    let reason = cannot_tell(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(Vec::<ClusterReplicaRow>::new()));
    })
    .await;
    assert!(
        reason.starts_with(&format!(
            "{CANNOT_TELL}cluster `prod` of `orders_dist` not found"
        )),
        "{reason}"
    );
}

#[tokio::test]
async fn a_shard_numbering_with_a_gap_cannot_tell() {
    let reason = cannot_tell(|mock| {
        mock.add(handlers::provide(vec![dist_over_orders("xxHash64(id)")]));
        mock.add(handlers::provide(vec![
            cluster_row(1, 1, "ch-0", false),
            cluster_row(3, 1, "ch-1", false),
            cluster_row(3, 1, "ch-2", false),
        ]));
    })
    .await;
    assert!(
        reason.ends_with("is not consecutive at shard_num 3"),
        "{reason}"
    );
}

/// A failed request is not a change, whatever its class at `connect`: a
/// server error, and an account the server no longer knows, which `connect`
/// refuses.
#[tokio::test]
async fn a_failed_request_cannot_tell() {
    // Shard 0's replica is the endpoint, so the fallback asks only shard 1's.
    let in_place = |mock: &Replicas| {
        mock.replica(1)
            .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    };
    let reason = cannot_tell(|mock| {
        mock.add(handlers::failure(hyper::StatusCode::INTERNAL_SERVER_ERROR));
        in_place(mock);
    })
    .await;
    assert!(
        reason.starts_with(&format!("{CANNOT_TELL}could not fetch table engine from")),
        "{reason}"
    );
    // Shard 0's only replica is the endpoint, so the re-read asked none of it.
    assert!(
        reason.contains("; no replica of store shard 0 answered the re-read"),
        "{reason}"
    );
    let reason = cannot_tell(|mock| {
        mock.add(handlers::exception(192));
        in_place(mock);
    })
    .await;
    assert!(reason.contains("Code: 192"), "{reason}");
}

/// A replica that lists the cluster differently from the endpoint passes. It
/// warns on the re-read where it starts to, and again once it starts again.
#[test]
fn a_replica_listing_the_cluster_differently_warns_when_it_starts() {
    // Shard 0's replica lists other weights on re-reads 0, 1 and 3.
    let rounds = rereads_logged(4, |mock, i| {
        answer_endpoint(mock, cluster(&[1, 1]));
        let weights: &[u32] = if i == 2 { &[1, 1] } else { &[1, 3] };
        mock.replica(0)
            .add(handlers::provide(system_clusters(weights, Some(0))));
        mock.replica(1)
            .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    });
    let warned: Vec<usize> = rounds
        .iter()
        .map(|(outcome, lines)| {
            assert!(outcome.is_ok(), "{outcome:?}");
            for line in lines {
                assert!(
                    line.contains("store shard 0 replica lists cluster `prod` differently"),
                    "{line}"
                );
            }
            lines.len()
        })
        .collect();
    assert_eq!(warned, [1, 0, 0, 1], "{rounds:#?}");
}

/// A replica that already listed the cluster differently at `connect` warned
/// there, and the first re-read that finds it so warns nothing.
#[test]
fn a_replica_drifted_at_connect_does_not_warn_again() {
    let drifted = |mock: &Replicas| {
        answer_endpoint(mock, cluster(&[1, 1]));
        mock.replica(0)
            .add(handlers::provide(system_clusters(&[1, 3], Some(0))));
        mock.replica(1)
            .add(handlers::provide(system_clusters(&[1, 1], Some(1))));
    };
    let rounds = rereads_logged_after(
        (2, 1),
        async |mock| {
            let builder = distributed_builder(mock, 2);
            drifted(mock);
            connect(builder)
                .await
                .expect("a drifted replica connects")
                .into_parts()
                .check
                .expect("a distributed block attaches a check")
        },
        2,
        |mock, _| drifted(mock),
    );
    for (outcome, lines) in &rounds {
        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(lines.is_empty(), "{lines:#?}");
    }
}

/// Connects a sink over `[1, 1]` by `xxHash64(id)` on a runtime of its own,
/// then runs its check `checks` times, `answer(mock, i)` queueing re-read
/// `i`'s answers first. Returns each re-read's outcome with the INFO and WARN
/// lines it logged.
fn rereads_logged(
    checks: usize,
    answer: impl Fn(&Replicas, usize),
) -> Vec<(Result<(), SinkError>, Vec<String>)> {
    rereads_logged_after(
        (2, 1),
        async |mock| connected_check(mock, "xxHash64(id)", &[1, 1]).await,
        checks,
        answer,
    )
}

/// [`rereads_logged`] for a sink that `connect_check` connects on `mock`, a
/// store of `shards` shards of `per_shard` replicas.
fn rereads_logged_after(
    (shards, per_shard): (usize, usize),
    connect_check: impl AsyncFnOnce(&Replicas) -> SinkCheckFn,
    checks: usize,
    answer: impl Fn(&Replicas, usize),
) -> Vec<(Result<(), SinkError>, Vec<String>)> {
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _in = io.enter();
    let mock = Replicas::per_shard(shards, per_shard);
    let check = io.block_on(connect_check(&mock));
    (0..checks)
        .map(|i| {
            answer(&mock, i);
            let mut outcome = None;
            let lines = spate_test::capture_logs(tracing::Level::INFO, || {
                outcome = Some(io.block_on(check()));
            });
            (outcome.expect("ran"), lines)
        })
        .collect()
}
