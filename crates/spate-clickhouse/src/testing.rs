//! Fixtures for testing a pipeline's ClickHouse sink against the `clickhouse`
//! crate's mock server, and the sink's frame codec for benches and tests.
//!
//! Building a sink sends each replica two requests: it reads
//! `system.columns`, then sends a `SELECT 1` carrying the insert settings. A
//! mock answers both before it sees an insert. [`system_columns`] builds the
//! rows that answer the first, for `clickhouse::test::handlers::provide`, and
//! any row answers the second. With a `distributed` block, each replica is
//! also asked for the cluster's `system.clusters` rows, which
//! [`system_clusters`] builds. The check that block attaches sends the
//! block's reads again each time it runs.
//!
//! It also exposes the encoders under the sink's format encoder, and the
//! RowBinary serializer, for benches, tests and fuzzing that encode without a
//! table, and the shard router built from a sharding expression with no
//! server.
//!
//! Behind the off-by-default `testing` feature: the rows implement a
//! `clickhouse` 0.x trait, which this crate's public API otherwise avoids
//! entirely, and no stability promise attaches to them.

use spate_core::sink::FrameCodecFactory;

pub use crate::distributed::ClusterReplicaRow;
pub use crate::encoder::ClickHouseRowBinaryEncoder;
pub use crate::native::{ClickHouseNativeEncoder, NativeError, NativeSchema};
pub use crate::rowbinary::{RowBinaryError, serialize_row};
pub use crate::schema::ColumnRow;
use crate::{
    ClickHouseCompression, ClickHouseDistributedRouter, ClickHouseFormat, ClickHouseFormatEncoder,
    ClickHouseRowFamily, ClickHouseShardSection, ClickHouseStoreConfig,
};
use std::sync::Arc;

/// The format encoder over a Native encoder, as the sink hands it out under
/// `format: native`.
#[must_use]
pub fn native_format_encoder<F>(enc: ClickHouseNativeEncoder<F>) -> ClickHouseFormatEncoder<F> {
    ClickHouseFormatEncoder::from_native(enc)
}

/// The format encoder over a RowBinary encoder, as the sink hands it out under
/// `format: rowbinary`.
#[must_use]
pub fn rowbinary_format_encoder<F>(
    enc: ClickHouseRowBinaryEncoder<F>,
) -> ClickHouseFormatEncoder<F> {
    ClickHouseFormatEncoder::from_row_binary(enc)
}

/// The frame codec for `compression`, or `None` under
/// `none`.
///
/// Each instance turns one sealed chunk into one compressed block in
/// ClickHouse's native framing, the form an insert body sent with
/// `decompress=1` carries.
#[must_use]
pub fn frame_codec(compression: ClickHouseCompression) -> Option<FrameCodecFactory> {
    crate::codec::BlockCodec::factory(compression)
}

/// Rows answering the sink's `system.columns` query, from
/// `(name, type, default_kind)` triples in table order. `default_kind` is
/// `""` for an ordinary column, or `DEFAULT`, `MATERIALIZED` or `ALIAS`.
///
/// ```ignore
/// mock.add(handlers::provide(system_columns(&[
///     ("id", "UInt64", ""),
///     ("name", "String", ""),
/// ])));
/// ```
#[must_use]
pub fn system_columns(specs: &[(&str, &str, &str)]) -> Vec<ColumnRow> {
    specs
        .iter()
        .map(|(name, type_, default_kind)| ColumnRow {
            name: (*name).to_string(),
            type_: (*type_).to_string(),
            default_kind: (*default_kind).to_string(),
        })
        .collect()
}

/// Rows answering the `system.clusters` query of a `distributed` block: one
/// single-replica shard per weight, its host `ch-<index>`, as the server
/// that is store shard `seen_from` lists them. That row is marked
/// `is_local`; with `None`, no row is, as a server outside the cluster lists
/// it.
#[must_use]
pub fn system_clusters(weights: &[u32], seen_from: Option<usize>) -> Vec<ClusterReplicaRow> {
    weights
        .iter()
        .enumerate()
        .map(|(i, &weight)| {
            cluster_row(
                i as u32 + 1,
                weight,
                &format!("ch-{i}"),
                seen_from == Some(i),
            )
        })
        .collect()
}

/// One `system.clusters` row: a replica of `shard_num` with the shard's
/// `weight`, at `host`, with no `default_database`, marked `is_local` when
/// `local`.
#[must_use]
pub fn cluster_row(shard_num: u32, weight: u32, host: &str, local: bool) -> ClusterReplicaRow {
    ClusterReplicaRow {
        shard_num,
        shard_weight: weight,
        host_name: host.to_owned(),
        default_database: String::new(),
        is_local: u8::from(local),
    }
}

/// A `clickhouse` store with one shard per entry of `shards`, each listing
/// its replica URLs, for a sink built in code.
#[must_use]
pub fn store(shards: &[&[&str]]) -> ClickHouseStoreConfig {
    ClickHouseStoreConfig::new(
        shards
            .iter()
            .map(|replicas| {
                ClickHouseShardSection::new(replicas.iter().map(|&u| u.to_owned()).collect())
            })
            .collect(),
    )
}

/// The names the `settings` passthrough refuses by exact spelling: every
/// request parameter the sink sets. The login parameters, refused in any
/// spelling, are not among them.
#[must_use]
pub fn reserved_settings() -> Vec<&'static str> {
    crate::writer::reserved_names().collect()
}

/// The server exception code in an error's text, such as its
/// `spate::error::chain`, as the sink reads it to classify the error.
#[must_use]
pub fn exception_code(reason: &str) -> Option<u32> {
    crate::error::exception_code(reason)
}

/// The settings the sink sets on an insert carrying `token`, with
/// `decompress` when the body is `coded`.
#[must_use]
pub fn insert_settings(token: &str, coded: bool) -> Vec<(&'static str, String)> {
    crate::writer::owned_settings(token, coded).collect()
}

/// A router as [`ClickHouseSink::router`](crate::ClickHouseSink::router)
/// builds it, from a `Distributed` table's sharding expression as
/// `engine_full` prints it, the `(name, type)` of the table's columns, and
/// each shard's weight, through the same parse and type checks as `connect`
/// with no server.
///
/// # Errors
///
/// The reason, without a config path, when `connect` would refuse the
/// expression, a column's type, or the weights, or when a key column is not
/// among `F::COLUMNS`.
pub fn distributed_router<F>(
    expr: &str,
    columns: &[(&str, &str)],
    weights: &[u32],
    format: ClickHouseFormat,
) -> Result<ClickHouseDistributedRouter<F>, String>
where
    F: ClickHouseRowFamily,
    for<'b> F::Rec<'b>: serde::Serialize,
{
    let wire = match format {
        ClickHouseFormat::RowBinary => crate::schema::Wire::RowBinary,
        ClickHouseFormat::Native => crate::schema::Wire::Native,
    };
    let placement = crate::distributed::offline_placement(expr, columns, weights, wire)?;
    ClickHouseDistributedRouter::new(Arc::new(placement), F::COLUMNS)
        .map_err(|column| format!("sharding column `{column}` is not among the row's columns"))
}

/// The value of `router`'s sharding expression for `payload`, a row of `F`,
/// before the modulo: what `SELECT <expression>` returns for the same row.
/// `None` under `rand()` and for a record the router sends to shard 0
/// because it cannot read its key.
pub fn shard_hash<F, P>(router: &ClickHouseDistributedRouter<F>, payload: &P) -> Option<u64>
where
    F: spate_core::deser::RecFamily,
    P: serde::Serialize + ?Sized,
{
    router.expression_value(payload)
}

/// `builder` with its startup bound, and its `distributed` block's, on
/// `clock`, so a test moves the time both read.
pub fn on_clock(
    mut builder: crate::ClickHouseSinkBuilder,
    clock: &spate_core::clock::SyncClock,
) -> crate::ClickHouseSinkBuilder {
    builder.startup.clock = clock.clone();
    if let Some(check) = &mut builder.distributed {
        check.startup.clock = clock.clone();
    }
    builder
}
