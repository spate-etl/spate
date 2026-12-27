//! Both encoders accept every bench schema, every bench corpus is the one
//! its recorded numbers were measured against, the write-path benches' HTTP
//! server serves a sink under every compression, and the frame codec the
//! compression benches reach through `testing` codes under each of them.
//!
//! The Native encoder is driven by a column list written beside the row
//! struct, and a mismatch between the two (a column added without its field,
//! or a type that does not match) is a fatal error raised at encode time.
//! `cargo bench --no-run` cannot catch that: it compiles the bench without
//! running it, so the first sign would be a failed valgrind job minutes into
//! CI. These tests run wherever `cargo test` does; the frame pin, the
//! slowest, takes under two seconds in the dev profile.

use bytes::BytesMut;
use spate_clickhouse::testing::{
    ClickHouseNativeEncoder, ClickHouseRowBinaryEncoder, NativeSchema, distributed_router,
    shard_hash,
};
use spate_clickhouse::{
    ClickHouseCompression, ClickHouseDistributedRouter, ClickHouseFormat, ClickHouseRow,
    ClickHouseRowFamily,
};
use spate_core::deser::Owned;
use spate_core::deser::RecFamily;
use spate_core::sink::{ChunkEncoder, ShardWriter};
use spate_test::record;
use spate_test_support::pin;

#[path = "../benches/support/frames.rs"]
mod frames;
#[path = "../benches/support/http_server.rs"]
mod http_server;
#[path = "../benches/support/keys.rs"]
mod keys;
#[path = "../benches/support/route_rows.rs"]
mod route_rows;
#[path = "../benches/support/rows.rs"]
mod rows;

fn encoded<E, T>(mut enc: E, payloads: Vec<T>) -> BytesMut
where
    E: ChunkEncoder<Owned<T>>,
    T: Send + 'static,
{
    let mut buf = BytesMut::new();
    for p in payloads {
        enc.encode(&record(p), &mut buf).expect("row encodes");
    }
    enc.finish_chunk(&mut buf).expect("chunk finishes");
    buf
}

fn drive<E, T>(enc: E, payloads: Vec<T>) -> usize
where
    E: ChunkEncoder<Owned<T>>,
    T: Send + 'static,
{
    encoded(enc, payloads).len()
}

#[test]
fn the_native_schemas_match_their_row_structs() {
    let events = NativeSchema::from_columns(&rows::event_columns()).expect("event schema builds");
    let metrics =
        NativeSchema::from_columns(&rows::metric_columns()).expect("metric schema builds");
    let exotic = NativeSchema::from_columns(&rows::exotic_columns()).expect("exotic schema builds");
    let sparse = NativeSchema::from_columns(&rows::sparse_columns()).expect("sparse schema builds");

    assert!(
        drive(
            ClickHouseNativeEncoder::<Owned<_>>::new(events),
            rows::events(rows::ROWS)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseNativeEncoder::<Owned<_>>::new(metrics),
            rows::metrics(rows::ROWS)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseNativeEncoder::<Owned<_>>::new(exotic),
            rows::exotic(rows::ROWS)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseNativeEncoder::<Owned<_>>::new(sparse),
            rows::sparse(rows::ROWS)
        ) > 0
    );
}

#[test]
fn rowbinary_encodes_every_schema() {
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            rows::events(rows::ROWS)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            rows::metrics(rows::ROWS)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            rows::exotic(rows::ROWS)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::from_columns(&rows::sparse_columns()),
            rows::sparse(rows::ROWS)
        ) > 0
    );
}

/// `rowbinary_sparse` measures a checked encoder, and an unchecked one writes
/// the same bytes for a row that matches.
#[test]
fn a_rowbinary_encoder_over_columns_checks_its_row() {
    #[derive(serde::Serialize)]
    struct Row {
        id: u64,
    }
    let mut enc = ClickHouseRowBinaryEncoder::<Owned<Row>>::from_columns(&[("id", "String")]);
    let err = enc
        .encode(&record(Row { id: 1 }), &mut BytesMut::new())
        .expect_err("a u64 does not fit a String column");
    assert!(err.reason().contains("is not compatible with"), "{err}");
}

/// The encoded sizes and bytes, pinned.
///
/// An instruction count only compares across two legs that encoded identical
/// bytes, and the corpus is generated rather than stored, so a one-character
/// edit to a value formula in `rows.rs` re-baselines every comparison with
/// nothing to say it happened. These numbers make that edit fail here
/// instead, and the digest catches a formula whose column keeps its encoded
/// size. The sizes are the ones the pull request that added each bench
/// published; changing a pin means re-recording it and treating every count
/// from before the change as measuring a different corpus.
#[test]
fn the_corpora_are_pinned_across_revisions() {
    let events = NativeSchema::from_columns(&rows::event_columns()).expect("event schema builds");
    let metrics =
        NativeSchema::from_columns(&rows::metric_columns()).expect("metric schema builds");
    let exotic = NativeSchema::from_columns(&rows::exotic_columns()).expect("exotic schema builds");
    let sparse = NativeSchema::from_columns(&rows::sparse_columns()).expect("sparse schema builds");

    assert_eq!(
        pin(&encoded(
            ClickHouseNativeEncoder::<Owned<_>>::new(events),
            rows::events(rows::ROWS)
        )),
        (116_573, 0xb930_6600_3332_22dc),
        "native/events"
    );
    assert_eq!(
        pin(&encoded(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            rows::events(rows::ROWS)
        )),
        (125_738, 0x90da_ab4d_e84c_9ce2),
        "rowbinary/events"
    );
    assert_eq!(
        pin(&encoded(
            ClickHouseNativeEncoder::<Owned<_>>::new(metrics),
            rows::metrics(rows::ROWS)
        )),
        (92_204, 0xda21_51a2_dc51_84fd),
        "native/metrics"
    );
    assert_eq!(
        pin(&encoded(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            rows::metrics(rows::ROWS)
        )),
        (92_000, 0x2d64_63ee_8d8c_ef84),
        "rowbinary/metrics"
    );
    assert_eq!(
        pin(&encoded(
            ClickHouseNativeEncoder::<Owned<_>>::new(exotic),
            rows::exotic(rows::ROWS)
        )),
        (174_724, 0xdb49_5aea_6386_ce53),
        "native/exotic"
    );
    assert_eq!(
        pin(&encoded(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            rows::exotic(rows::ROWS)
        )),
        (170_463, 0x2a87_b850_18c1_31ea),
        "rowbinary/exotic"
    );
    assert_eq!(
        pin(&encoded(
            ClickHouseNativeEncoder::<Owned<_>>::new(sparse),
            rows::sparse(rows::ROWS)
        )),
        (365_061, 0x74f7_72f8_a5af_1edb),
        "native/sparse"
    );
    assert_eq!(
        pin(&encoded(
            ClickHouseRowBinaryEncoder::<Owned<_>>::from_columns(&rows::sparse_columns()),
            rows::sparse(rows::ROWS)
        )),
        (309_890, 0x3a08_9638_dfe2_f3d9),
        "rowbinary/sparse"
    );
}

/// The routing corpora, pinned the same way and for the same reason.
///
/// The lengths decide the cost: XXH64's cost is a function of input length
/// alone, and it changes shape at 32 bytes, so
/// `str_short` and `str_long` are named for which side of that they sit on.
/// A key format edited to one byte longer or shorter would keep every case
/// running and quietly re-baseline it.
///
/// The digest pins the bytes themselves. It folds the hash of every key in
/// order, so a changed value, a changed seed, or a reordered corpus all
/// fail. Each hash is the `xxHash64(key)` value the bench's router computes
/// for the key's row, so the digest is also a check that the router reads
/// the key the bench means it to (the vectors in `hash.rs` pin the absolute
/// values against a live server).
#[test]
fn the_routing_corpora_are_pinned_across_revisions() {
    fn digest(hashes: impl Iterator<Item = u64>) -> u64 {
        hashes.fold(0u64, |acc, h| acc.rotate_left(7) ^ h)
    }

    let short = keys::short_strings(keys::KEYS);
    let long = keys::long_strings(keys::KEYS);
    let blobs = keys::blobs(keys::KEYS);

    assert!(
        short.iter().all(|k| k.len() == keys::SHORT_LEN),
        "a short key left XXH64's single-accumulator regime"
    );
    assert!(
        long.iter().all(|k| k.len() == keys::LONG_LEN),
        "a long key left XXH64's four-lane regime"
    );
    assert!(blobs.iter().all(|b| b.len() == keys::BLOB_LEN));

    assert_eq!(
        digest(xx_values("String", &route_rows::str_rows(short))),
        0x30fe_fce2_a8f4_e239,
        "str_short"
    );
    assert_eq!(
        digest(xx_values("String", &route_rows::str_rows(long))),
        0x0cef_330d_2fc7_cb2e,
        "str_long"
    );
    assert_eq!(
        digest(xx_values(
            "FixedString(16)",
            &route_rows::blob_rows(keys::KEYS)
        )),
        0x3957_2f43_7510_81a1,
        "blob"
    );
    assert_eq!(
        digest(xx_values("UInt64", &route_rows::u64_rows(keys::KEYS))),
        0xe556_8701_4100_be0e,
        "u64"
    );
    assert_eq!(
        digest(xx_values("UInt32", &route_rows::u32_rows(keys::KEYS))),
        0x9dda_6b55_d66b_d743,
        "u32"
    );
}

/// The router the bench builds for `xxHash64(key)` over a `key` column of
/// type `ty`, under `format`.
fn xx_router<T>(
    ty: &str,
    weights: &[u32],
    format: ClickHouseFormat,
) -> ClickHouseDistributedRouter<Owned<T>>
where
    T: Send + 'static,
    Owned<T>: ClickHouseRowFamily,
    for<'b> <Owned<T> as RecFamily>::Rec<'b>: serde::Serialize,
{
    distributed_router::<Owned<T>>("xxHash64(key)", &[("key", ty)], weights, format)
        .expect("a supported expression")
}

/// `xxHash64(key)` of each row, as the bench's router computes it.
fn xx_values<T>(ty: &str, rows: &[T]) -> impl Iterator<Item = u64>
where
    T: serde::Serialize + Send + 'static,
    Owned<T>: ClickHouseRowFamily,
    for<'b> <Owned<T> as RecFamily>::Rec<'b>: serde::Serialize,
{
    let router = xx_router::<T>(ty, &keys::UNIFORM, ClickHouseFormat::RowBinary);
    rows.iter()
        .map(|row| shard_hash(&router, row).expect("every bench key is read"))
        .collect::<Vec<_>>()
        .into_iter()
}

/// The routing rows carry the key corpora unchanged, in order, as the third
/// of four columns.
///
/// The route cases measure the corpora pinned above, so a row type that
/// changed a key would move placement and count with nothing to say why. The
/// column order is pinned too: the cases measure reaching a key that has
/// columns before and after it.
#[test]
fn the_routing_rows_carry_the_key_corpora() {
    use route_rows::{BlobRow, NewtypeRow, StrRow, U32Row, U64Row, UuidRow};

    const COLUMNS: [&str; 4] = ["id", "ts", "key", "tag"];
    assert_eq!(StrRow::COLUMNS, COLUMNS);
    assert_eq!(BlobRow::COLUMNS, COLUMNS);
    assert_eq!(U64Row::COLUMNS, COLUMNS);
    assert_eq!(U32Row::COLUMNS, COLUMNS);
    assert_eq!(NewtypeRow::COLUMNS, COLUMNS);
    assert_eq!(UuidRow::COLUMNS, COLUMNS);

    for corpus in [
        keys::short_strings(keys::KEYS),
        keys::long_strings(keys::KEYS),
    ] {
        let rows = route_rows::str_rows(corpus.clone());
        assert!(rows.iter().map(|r| &r.key).eq(corpus.iter()), "str keys");
    }
    let blobs = keys::blobs(keys::KEYS);
    let rows = route_rows::blob_rows(keys::KEYS);
    assert!(
        rows.iter()
            .map(|r| &r.key[..])
            .eq(blobs.iter().map(Vec::as_slice)),
        "blob keys"
    );
    let rows = route_rows::u64_rows(keys::KEYS);
    assert!(
        rows.iter().map(|r| r.key).eq(keys::u64s(keys::KEYS)),
        "u64 keys"
    );
    let rows = route_rows::u32_rows(keys::KEYS);
    assert!(
        rows.iter().map(|r| r.key).eq(keys::u32s(keys::KEYS)),
        "u32 keys"
    );
    let rows = route_rows::newtype_rows(keys::KEYS);
    assert!(
        rows.iter().map(|r| r.key.0).eq(keys::u64s(keys::KEYS)),
        "newtype keys"
    );
    let rows = route_rows::uuid_rows(keys::KEYS);
    assert!(
        rows.iter().map(|r| r.key.0).eq(keys::u64s(keys::KEYS)),
        "uuid keys"
    );

    // Each added case reads its key: the newtype and the Native blob hash as
    // the plain key does, and every row of every case routes.
    assert!(
        xx_values("UInt64", &route_rows::newtype_rows(keys::KEYS))
            .eq(xx_values("UInt64", &route_rows::u64_rows(keys::KEYS))),
        "newtype keys hash as their u64"
    );
    let native = xx_router::<BlobRow>("FixedString(16)", &keys::UNIFORM, ClickHouseFormat::Native);
    assert!(
        route_rows::blob_rows(keys::KEYS)
            .iter()
            .map(|r| shard_hash(&native, r).expect("read"))
            .eq(xx_values(
                "FixedString(16)",
                &route_rows::blob_rows(keys::KEYS)
            )),
        "a Native blob key hashes as the RowBinary one"
    );
    assert_eq!(
        xx_values("UUID", &route_rows::uuid_rows(keys::KEYS)).count(),
        keys::KEYS
    );
    for expr in ["cityHash64(key)", "xxHash64(key, ts)"] {
        let router = distributed_router::<Owned<StrRow>>(
            expr,
            &[("key", "String"), ("ts", "UInt32")],
            &keys::UNIFORM,
            ClickHouseFormat::RowBinary,
        )
        .unwrap();
        for row in route_rows::str_rows(keys::short_strings(64)) {
            assert!(shard_hash(&router, &row).is_some(), "{expr}");
        }
    }
    let bare = distributed_router::<Owned<U64Row>>(
        "key",
        &[("key", "UInt64")],
        &keys::UNIFORM,
        ClickHouseFormat::RowBinary,
    )
    .unwrap();
    for row in route_rows::u64_rows(64) {
        assert_eq!(shard_hash(&bare, &row), Some(row.key));
    }

    // Each row type encodes as a ClickHouse row.
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            route_rows::str_rows(keys::short_strings(8))
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            route_rows::blob_rows(8)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            route_rows::u64_rows(8)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            route_rows::u32_rows(8)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            route_rows::newtype_rows(8)
        ) > 0
    );
    assert!(
        drive(
            ClickHouseRowBinaryEncoder::<Owned<_>>::unchecked(),
            route_rows::uuid_rows(8)
        ) > 0
    );
}

/// The two weight tables select shards differently, and both are reached.
///
/// The uniform table takes the `hash % N` fast path and the tiered one the
/// interval scan, which is the whole reason the bench carries a case for
/// each. Pinning the total scan depth over a fixed corpus pins what that
/// case measures: if a change made the scan exit sooner on average, this
/// number moves, and the count that moved with it has an explanation.
#[test]
fn the_weight_tables_reach_both_selection_paths() {
    let uniform =
        xx_router::<route_rows::StrRow>("String", &keys::UNIFORM, ClickHouseFormat::RowBinary);
    let tiered =
        xx_router::<route_rows::StrRow>("String", &keys::TIERED, ClickHouseFormat::RowBinary);
    assert_eq!(uniform.shard_count(), keys::SHARDS);
    assert_eq!(tiered.shard_count(), keys::SHARDS);

    let hashes: Vec<u64> = xx_values(
        "String",
        &route_rows::str_rows(keys::short_strings(keys::KEYS)),
    )
    .collect();

    // Every shard index is in range under both tables, and the scan depth
    // (the sum of one-based positions the tiered table walks) is fixed.
    let uniform_total: usize = hashes.iter().map(|&h| uniform.shard_for_hash(h)).sum();
    let tiered_total: usize = hashes.iter().map(|&h| tiered.shard_for_hash(h) + 1).sum();
    // Both are close to what a uniform hash predicts (3.5 and 5.27 per
    // record), which checks that the corpus scatters rather than being the
    // point of the pin.
    assert_eq!(uniform_total, 349_449, "uniform placement");
    assert_eq!(tiered_total, 527_767, "tiered scan depth");
}

/// The compression benches' frames, pinned.
///
/// A per-frame figure is only comparable across revisions that compressed the
/// same frames. The frames come from the `events` corpus through the Native
/// encoder's size estimate. The rows per frame and the size range are exact,
/// the lz4 ratio is a band around the measured 2.664, and a digest pins the
/// write-path batch's bytes, so a corpus edit that moves no size still fails.
#[test]
fn the_frame_fixture_is_pinned_across_revisions() {
    let frames = frames::native_frames(frames::FRAMES);
    assert_eq!(frames.len(), frames::FRAMES);

    let per_frame: Vec<u64> = frames.iter().map(|f| f.rows).collect();
    assert_eq!(per_frame, ROWS_PER_FRAME, "rows per frame");

    let sizes = frames.iter().map(|f| f.bytes.len());
    assert_eq!(
        (sizes.clone().min(), sizes.max()),
        (Some(FRAME_BYTES_MIN), Some(FRAME_BYTES_MAX)),
        "frame size range"
    );

    let raw: usize = frames.iter().map(|f| f.bytes.len()).sum();
    let lz4: usize = frames
        .iter()
        .map(|f| {
            clickhouse::_priv::lz4_compress(&f.bytes)
                .expect("lz4 compresses")
                .len()
        })
        .sum();
    let ratio = raw as f64 / lz4 as f64;
    assert!(
        (LZ4_RATIO_MIN..=LZ4_RATIO_MAX).contains(&ratio),
        "lz4 ratio {ratio:.3} outside {LZ4_RATIO_MIN}..={LZ4_RATIO_MAX}"
    );

    // The write-path batch extends the same frames; its row total pins the
    // frames past the eighth.
    let batch = frames::sealed(&frames::native_frames(frames::BATCH_FRAMES), "pin");
    assert_eq!(batch.frames.len(), frames::BATCH_FRAMES);
    assert_eq!(batch.rows, BATCH_ROWS, "rows in the write-path batch");
    assert_eq!(
        batch.frames[..frames::FRAMES],
        frames.iter().map(|f| f.bytes.clone()).collect::<Vec<_>>()[..],
        "the batch opens with the per-frame fixture"
    );

    let digest = batch
        .frames
        .iter()
        .map(|f| twox_hash::XxHash64::oneshot(0, &f[..]))
        .fold(0u64, |acc, h| acc.rotate_left(7) ^ h);
    assert_eq!(digest, BATCH_DIGEST, "the write-path batch's bytes");
}

/// Rows in each of the eight frames.
const ROWS_PER_FRAME: [u64; 8] = [576, 560, 560, 560, 560, 560, 560, 560];
/// The smallest and largest of the eight frames, in bytes. The encoder's
/// buffered size is refreshed every 16th row, so a frame closes up to 15 rows
/// after its size reaches `ChunkConfig`'s default target.
const FRAME_BYTES_MIN: usize = 65_704;
const FRAME_BYTES_MAX: usize = 67_310;
/// Uncompressed over lz4-compressed bytes across the eight frames: 2.664.
const LZ4_RATIO_MIN: f64 = 2.61;
const LZ4_RATIO_MAX: f64 = 2.71;
/// Rows across the write-path batch's 1,600 frames.
const BATCH_ROWS: u64 = 896_384;
/// XXH64 of each frame in the write-path batch, folded. An edit to a
/// fixed-width column's value formula in `rows.rs` moves no row count or frame
/// size, and fails here.
const BATCH_DIGEST: u64 = 0x605d_4db1_29ec_fb64;

/// The write-path bench's setup works end to end under every compression.
///
/// `write_wall.rs` builds its sink against `http_server.rs` in setup, so a
/// server that answered the schema query in a form the client cannot read
/// would fail minutes into a bench run. This builds the same sink under each
/// `compression` value, writes one batch coded by the sink's frame codec, and
/// checks what the server received: the schema query, the settings check,
/// then one insert carrying the frames, raw under `none` and as the client's
/// own blocks otherwise.
#[test]
fn the_bench_server_serves_the_schema_under_every_compression() {
    assert_eq!(
        <rows::EventRow as ClickHouseRow>::COLUMNS,
        rows::event_columns()
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>(),
        "the fixture's insert columns are the events schema's"
    );
    let frames = frames::native_frames(frames::FRAMES);
    let raw: Vec<u8> = frames
        .iter()
        .flat_map(|f| f.bytes.iter().copied())
        .collect();

    for compression in ["lz4", "zstd:3", "none"] {
        let server = http_server::BenchServer::recording(&rows::event_columns());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let (writer, endpoint) =
            runtime.block_on(http_server::events_sink(server.url(), compression));
        let batch = frames::coded(&frames, compression, "bench-fixture");
        runtime
            .block_on(writer.write_batch(&endpoint, &batch))
            .unwrap_or_else(|e| panic!("{compression}: the server accepts the batch: {e}"));

        let requests = server.requests();
        assert_eq!(
            requests.len(),
            3,
            "{compression}: the schema query, the settings check, then the insert"
        );
        let insert = &requests[2];
        assert!(
            insert.param("query") == Some(writer.insert_sql()),
            "{compression}: the second request is the insert"
        );
        if compression == "none" {
            assert_eq!(insert.param("decompress"), None, "none: no decompress");
            assert_eq!(&insert.body[..], &raw[..], "none: the frames, unchanged");
        } else {
            assert_eq!(
                insert.param("decompress"),
                Some("1"),
                "{compression}: decompress"
            );
            assert!(
                !insert.body.is_empty() && insert.body.len() < raw.len(),
                "{compression}: a compressed body, {} bytes against {} raw",
                insert.body.len(),
                raw.len()
            );
            // The sink codes each frame into the block the client would
            // make. `_priv::zstd_compress` uses zstd's default level, 3.
            assert_eq!(zstd::DEFAULT_COMPRESSION_LEVEL, 3, "zstd's default level");
            let blocks: Vec<u8> = frames
                .iter()
                .flat_map(|f| {
                    let block = if compression == "lz4" {
                        clickhouse::_priv::lz4_compress(&f.bytes)
                    } else {
                        clickhouse::_priv::zstd_compress(&f.bytes)
                    };
                    block.expect("compresses").to_vec()
                })
                .collect();
            assert!(
                insert.body[..] == blocks[..],
                "{compression}: one block per frame, at the configured level"
            );
        }
    }
}

/// `testing::frame_codec`, the frame benches' route to the sink's codec,
/// gives no codec under `none` and a block codec under every other
/// compression, with the method byte that compression names. zstd:1 and
/// zstd:3 give different blocks.
#[test]
fn the_codec_export_codes_under_every_compression() {
    let compression = |s: &str| {
        s.parse::<ClickHouseCompression>()
            .expect("a compression value")
    };
    assert!(
        spate_clickhouse::testing::frame_codec(compression("none")).is_none(),
        "none: no codec"
    );
    let frame = &frames::native_frames(1)[0].bytes;
    let mut blocks = Vec::new();
    for (name, method) in [("lz4", 0x82), ("zstd:1", 0x90), ("zstd:3", 0x90)] {
        let mut codec = spate_clickhouse::testing::frame_codec(compression(name))
            .unwrap_or_else(|| panic!("{name}: a codec"))
            .make();
        let block = codec.encode_frame(frame).expect("the frame codes").to_vec();
        // A 16-byte checksum, then the method byte.
        assert_eq!(block[16], method, "{name}: the block's method");
        blocks.push(block);
    }
    assert!(
        blocks[1] != blocks[2],
        "zstd:1 and zstd:3 code at their own levels"
    );
}
