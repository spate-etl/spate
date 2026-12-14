//! Row structs for the routing bench, one per key corpus.
//!
//! A sink routes the row it is about to encode, so each case routes a row:
//! four columns with the sharding key third. Columns sit before and after the
//! key, so a router that has to find the key within the row pays for the
//! fields around it. The other three columns are the same in every row type:
//! an id, a timestamp and a short tag, the shape of an event row.
//!
//! The keys are the corpora in `keys.rs`, unchanged and in order. The other
//! columns come from the record's index, so a row type changes no key and no
//! shard placement.

use crate::keys::{self, BLOB_LEN};
use serde::Serialize;
use spate_clickhouse::ClickHouseRow;

/// The tag every row carries: a short `String` column that is never a key.
const TAG: &str = "click";

/// A `String` key, for the short and long corpora.
#[derive(Serialize, ClickHouseRow)]
pub(crate) struct StrRow {
    pub(crate) id: u64,
    pub(crate) ts: u32,
    pub(crate) key: String,
    pub(crate) tag: &'static str,
}

/// A 16-byte binary key, the value a `FixedString(16)` column holds.
#[derive(Serialize, ClickHouseRow)]
pub(crate) struct BlobRow {
    pub(crate) id: u64,
    pub(crate) ts: u32,
    pub(crate) key: [u8; BLOB_LEN],
    pub(crate) tag: &'static str,
}

/// A `UInt64` key.
#[derive(Serialize, ClickHouseRow)]
pub(crate) struct U64Row {
    pub(crate) id: u64,
    pub(crate) ts: u32,
    pub(crate) key: u64,
    pub(crate) tag: &'static str,
}

/// A `UInt32` key.
#[derive(Serialize, ClickHouseRow)]
pub(crate) struct U32Row {
    pub(crate) id: u64,
    pub(crate) ts: u32,
    pub(crate) key: u32,
    pub(crate) tag: &'static str,
}

/// The id and timestamp of the row at `i`.
fn columns(i: usize) -> (u64, u32) {
    (i as u64, 1_700_000_000 + i as u32)
}

/// One row per key, in corpus order.
pub(crate) fn str_rows(keys: Vec<String>) -> Vec<StrRow> {
    keys.into_iter()
        .enumerate()
        .map(|(i, key)| {
            let (id, ts) = columns(i);
            StrRow {
                id,
                ts,
                key,
                tag: TAG,
            }
        })
        .collect()
}

/// One row per key of [`keys::blobs`], in corpus order.
pub(crate) fn blob_rows(n: usize) -> Vec<BlobRow> {
    keys::blobs(n)
        .into_iter()
        .enumerate()
        .map(|(i, blob)| {
            let (id, ts) = columns(i);
            let key = blob.try_into().expect("a blob key is BLOB_LEN bytes");
            BlobRow {
                id,
                ts,
                key,
                tag: TAG,
            }
        })
        .collect()
}

/// One row per key of [`keys::u64s`], in corpus order.
pub(crate) fn u64_rows(n: usize) -> Vec<U64Row> {
    keys::u64s(n)
        .into_iter()
        .enumerate()
        .map(|(i, key)| {
            let (id, ts) = columns(i);
            U64Row {
                id,
                ts,
                key,
                tag: TAG,
            }
        })
        .collect()
}

/// One row per key of [`keys::u32s`], in corpus order.
pub(crate) fn u32_rows(n: usize) -> Vec<U32Row> {
    keys::u32s(n)
        .into_iter()
        .enumerate()
        .map(|(i, key)| {
            let (id, ts) = columns(i);
            U32Row {
                id,
                ts,
                key,
                tag: TAG,
            }
        })
        .collect()
}

/// A `UInt64` key the row wraps in a type of its own, as an id newtype is.
#[derive(Clone, Copy, Serialize)]
pub(crate) struct OrderKey(pub(crate) u64);

/// A `UInt64` key behind a newtype.
#[derive(Serialize, ClickHouseRow)]
pub(crate) struct NewtypeRow {
    pub(crate) id: u64,
    pub(crate) ts: u32,
    pub(crate) key: OrderKey,
    pub(crate) tag: &'static str,
}

/// A `UUID` key as the crate's `serde::uuid` helper writes one: its high and
/// low halves.
#[derive(Serialize, ClickHouseRow)]
pub(crate) struct UuidRow {
    pub(crate) id: u64,
    pub(crate) ts: u32,
    pub(crate) key: (u64, u64),
    pub(crate) tag: &'static str,
}

/// One row per key of [`keys::u64s`], each wrapped in [`OrderKey`].
pub(crate) fn newtype_rows(n: usize) -> Vec<NewtypeRow> {
    keys::u64s(n)
        .into_iter()
        .enumerate()
        .map(|(i, key)| {
            let (id, ts) = columns(i);
            NewtypeRow {
                id,
                ts,
                key: OrderKey(key),
                tag: TAG,
            }
        })
        .collect()
}

/// One row per key of [`keys::u64s`], the key as the high half and its
/// complement as the low half.
pub(crate) fn uuid_rows(n: usize) -> Vec<UuidRow> {
    keys::u64s(n)
        .into_iter()
        .enumerate()
        .map(|(i, key)| {
            let (id, ts) = columns(i);
            UuidRow {
                id,
                ts,
                key: (key, !key),
                tag: TAG,
            }
        })
        .collect()
}
