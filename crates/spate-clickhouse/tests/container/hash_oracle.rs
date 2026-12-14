// ---- the server as the hash oracle -----------------------------------------
//
// The router reproduces `xxHash64`, `cityHash64` and `intHash64` over each
// key type it accepts. One server computes each value and its hashes, and
// returns the value as hex beside them; the test rebuilds the typed value,
// puts it in a row, and checks `testing::shard_hash` under both wire formats
// against the server's answer. Every placement claim in this crate rests on
// this equality, so it runs on every lane.
//
// The values are each type's edges and a few thousand random ones, which the
// server draws and returns: the comparison needs no fixed list.

use super::*;
use spate_clickhouse::testing::{distributed_router, shard_hash};
use spate_clickhouse::{ClickHouseFormat, Int256, UInt256};
use spate_core::deser::RecFamily;

const PW: &str = "oracle-secret";

/// Random rows drawn per type, beside its edges.
const RANDOM: usize = 2000;

/// Edges every integer width is cut from: each wraps to that width's 0, 1,
/// -1, minimum and maximum, and the values either side of 2^31 and 2^32.
const EDGES: &str = "[0, 1, 127, 128, 255, 256, 32767, 32768, 65535, 65536, 2147483647, \
                     2147483648, 4294967295, 4294967296, 9223372036854775807, \
                     9223372036854775808, 18446744073709551615]";

/// A `String` key written through `serialize_bytes`, for bytes that are not
/// UTF-8.
#[derive(Clone)]
struct Bytes(Vec<u8>);

impl Serialize for Bytes {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(&self.0)
    }
}

fn unhex(v: &str) -> Vec<u8> {
    (0..v.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&v[i..i + 2], 16).expect("server hex"))
        .collect()
}

/// The little-endian bytes of the big-endian hex `v`, sign- or zero-filled
/// to `width` bytes as ClickHouse's `hex` drops leading zero bytes.
fn le<const N: usize>(v: &str) -> [u8; N] {
    let be = unhex(v);
    assert!(be.len() <= N, "{v} is wider than {N} bytes");
    let mut out = [0u8; N];
    for (i, b) in be.iter().rev().enumerate() {
        out[i] = *b;
    }
    out
}

/// One server answer: the value's hex, then `xxHash64`, `cityHash64` and
/// `intHash64` of it (0 where `intHash64` does not take the type).
type Answer = (String, u64, u64, u64);

async fn answers(
    admin: &clickhouse::Client,
    inner: &str,
    value: &str,
    int_hash: bool,
) -> Vec<Answer> {
    let ih = if int_hash {
        "intHash64(k)"
    } else {
        "toUInt64(0)"
    };
    let rows = admin
        .query(&format!(
            "SELECT {value} AS v, xxHash64(k), cityHash64(k), {ih} FROM ({inner})"
        ))
        .fetch_all::<Answer>()
        .await
        .unwrap_or_else(|e| panic!("{inner}: {e}"));
    assert!(rows.len() > RANDOM, "{inner}: {} rows", rows.len());
    rows
}

/// Checks the router's value for every answer, under every form the type
/// takes and both wire formats.
fn check<T>(ty: &str, rows: &[Answer], int_hash: bool, build: impl Fn(&str) -> T)
where
    T: Serialize + Send + 'static,
    Owned<T>: ClickHouseRowFamily,
    for<'b> <Owned<T> as RecFamily>::Rec<'b>: Serialize,
{
    let mut forms = vec![("xxHash64", 1usize), ("cityHash64", 2)];
    if int_hash {
        forms.push(("intHash64", 3));
    }
    for wire in [ClickHouseFormat::RowBinary, ClickHouseFormat::Native] {
        for &(form, at) in &forms {
            let router =
                distributed_router::<Owned<T>>(&format!("{form}(k)"), &[("k", ty)], &[1], wire)
                    .unwrap_or_else(|e| panic!("{form}({ty}): {e}"));
            for row in rows {
                let want = [row.1, row.2, row.3][at - 1];
                assert_eq!(
                    shard_hash(&router, &build(&row.0)),
                    Some(want),
                    "{form}({ty}) under {wire:?} of 0x{}",
                    row.0
                );
            }
        }
    }
}

/// One oracle test over a key column of ClickHouse type `$ty` held as Rust
/// type `$rust`. `$inner` selects column `k`; `$value` renders it as hex;
/// `$build` rebuilds the Rust value from that hex.
macro_rules! oracle {
    ($name:ident, $ty:literal, $rust:ty, int_hash: $ih:literal, $inner:expr, $value:literal, $build:expr) => {
        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn $name() {
            #[derive(Serialize, ClickHouseRow)]
            struct K {
                k: $rust,
            }
            let srv = Server::start_bare(PW).await;
            let rows = answers(&srv.admin, &$inner, $value, $ih).await;
            let build: fn(&str) -> $rust = $build;
            check::<K>($ty, &rows, $ih, |v| K { k: build(v) });
        }
    };
}

/// Column `k` as `cast` of each edge and of random 64-bit values.
fn integers(cast: &str) -> String {
    format!(
        "SELECT {cast}(x) AS k FROM (SELECT arrayJoin({EDGES}) AS x \
         UNION ALL SELECT rand64() AS x FROM numbers({RANDOM}))"
    )
}

/// Column `k` as `ty` from the decimal `edges`, and random values of its
/// full width read from `bytes` random bytes.
fn wide(ty: &str, bytes: usize, edges: &[&str]) -> String {
    let edges = edges
        .iter()
        .map(|e| format!("'{e}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT to{ty}(arrayJoin([{edges}])) AS k \
         UNION ALL SELECT reinterpretAs{ty}(randomString({bytes})) AS k FROM numbers({RANDOM})"
    )
}

oracle!(uint8_hashes_as_the_server, "UInt8", u8, int_hash: true,
    integers("toUInt8"), "hex(k)", |v| u8::from_le_bytes(le(v)));
oracle!(uint16_hashes_as_the_server, "UInt16", u16, int_hash: true,
    integers("toUInt16"), "hex(k)", |v| u16::from_le_bytes(le(v)));
oracle!(uint32_hashes_as_the_server, "UInt32", u32, int_hash: true,
    integers("toUInt32"), "hex(k)", |v| u32::from_le_bytes(le(v)));
oracle!(uint64_hashes_as_the_server, "UInt64", u64, int_hash: true,
    integers("toUInt64"), "hex(k)", |v| u64::from_le_bytes(le(v)));
oracle!(int8_hashes_as_the_server, "Int8", i8, int_hash: true,
    integers("toInt8"), "hex(k)", |v| i8::from_le_bytes(le(v)));
oracle!(int16_hashes_as_the_server, "Int16", i16, int_hash: true,
    integers("toInt16"), "hex(k)", |v| i16::from_le_bytes(le(v)));
oracle!(int32_hashes_as_the_server, "Int32", i32, int_hash: true,
    integers("toInt32"), "hex(k)", |v| i32::from_le_bytes(le(v)));
oracle!(int64_hashes_as_the_server, "Int64", i64, int_hash: true,
    integers("toInt64"), "hex(k)", |v| i64::from_le_bytes(le(v)));
oracle!(lowcardinality_uint64_hashes_as_the_server, "LowCardinality(UInt64)", u64, int_hash: true,
    format!("SELECT toLowCardinality(k) AS k FROM ({})", integers("toUInt64")),
    "hex(toUInt64(k))", |v| u64::from_le_bytes(le(v)));

oracle!(int128_hashes_as_the_server, "Int128", i128, int_hash: false,
    wide("Int128", 16, &["0", "1", "-1",
        "170141183460469231731687303715884105727",
        "-170141183460469231731687303715884105728"]),
    "hex(k)", |v| i128::from_le_bytes(le(v)));
oracle!(uint128_hashes_as_the_server, "UInt128", u128, int_hash: false,
    wide("UInt128", 16, &["0", "1", "340282366920938463463374607431768211455"]),
    "hex(k)", |v| u128::from_le_bytes(le(v)));
oracle!(int256_hashes_as_the_server, "Int256", Int256, int_hash: false,
    wide("Int256", 32, &["0", "1", "-1",
        "57896044618658097711785492504343953926634992332820282019728792003956564819967",
        "-57896044618658097711785492504343953926634992332820282019728792003956564819968"]),
    "hex(k)", |v| Int256::from_le_bytes(le(v)));
oracle!(uint256_hashes_as_the_server, "UInt256", UInt256, int_hash: false,
    wide("UInt256", 32, &["0", "1",
        "115792089237316195423570985008687907853269984665640564039457584007913129639935"]),
    "hex(k)", |v| UInt256::from_le_bytes(le(v)));

oracle!(date_hashes_as_the_server, "Date", u16, int_hash: true,
    format!("SELECT toDate(x) AS k FROM (SELECT arrayJoin([0, 1, 65535]) AS x \
             UNION ALL SELECT toUInt16(rand()) AS x FROM numbers({RANDOM}))"),
    "hex(toUInt16(k))", |v| u16::from_le_bytes(le(v)));
oracle!(date32_hashes_as_the_server, "Date32", i32, int_hash: true,
    format!("SELECT toDate32('1900-01-01') + toIntervalDay(x) AS k FROM \
             (SELECT arrayJoin([0, 25567, 146096]) AS x \
             UNION ALL SELECT rand() % 146097 AS x FROM numbers({RANDOM}))"),
    "hex(toInt32(k))", |v| i32::from_le_bytes(le(v)));
oracle!(datetime_hashes_as_the_server, "DateTime", u32, int_hash: true,
    format!("SELECT toDateTime(x, 'UTC') AS k FROM \
             (SELECT arrayJoin([0, 1, 4294967295]) AS x \
             UNION ALL SELECT rand() AS x FROM numbers({RANDOM}))"),
    "hex(toUInt32(k))", |v| u32::from_le_bytes(le(v)));

// Strings of 0 to 129 bytes, NULs included, reach every CityHash64 length
// branch; the UTF-8 case checks a key held as `String`.
oracle!(string_bytes_hash_as_the_server, "String", Bytes, int_hash: false,
    format!("SELECT randomString(number % 130) AS k FROM numbers({RANDOM}) \
             UNION ALL SELECT arrayJoin(['', '\\0', repeat('\\0', 129), repeat('z', 129)]) AS k"),
    "hex(k)", |v| Bytes(unhex(v)));
oracle!(string_utf8_hashes_as_the_server, "String", String, int_hash: false,
    format!("SELECT randomStringUTF8(number % 40) AS k FROM numbers({RANDOM}) \
             UNION ALL SELECT 'aé\\0z€' AS k"),
    "hex(k)", |v| String::from_utf8(unhex(v)).expect("UTF-8"));
oracle!(lowcardinality_string_hashes_as_the_server, "LowCardinality(String)", Bytes, int_hash: false,
    format!("SELECT toLowCardinality(k) AS k FROM (SELECT randomString(number % 130) AS k \
             FROM numbers({RANDOM}) UNION ALL SELECT arrayJoin(['', repeat('z', 129)]) AS k)"),
    "hex(k)", |v| Bytes(unhex(v)));
// Values shorter than N are NUL-padded by the server and hashed with the
// padding.
oracle!(fixedstring_hashes_as_the_server, "FixedString(16)", [u8; 16], int_hash: false,
    format!("SELECT toFixedString(k, 16) AS k FROM (SELECT randomString(number % 17) AS k \
             FROM numbers({RANDOM}) UNION ALL SELECT arrayJoin(['', repeat('\\xff', 16)]) AS k)"),
    "hex(k)", |v| unhex(v).try_into().expect("16 bytes"));
oracle!(fixedstring_3_hashes_as_the_server, "FixedString(3)", [u8; 3], int_hash: false,
    format!("SELECT toFixedString(k, 3) AS k FROM (SELECT randomString(number % 4) AS k \
             FROM numbers({RANDOM}) UNION ALL SELECT arrayJoin(['', 'abc']) AS k)"),
    "hex(k)", |v| unhex(v).try_into().expect("3 bytes"));

#[cfg(feature = "uuid")]
oracle!(uuid_hashes_as_the_server, "UUID", UuidKey, int_hash: false,
    format!("SELECT generateUUIDv4(number) AS k FROM numbers({RANDOM}) \
             UNION ALL SELECT toUUID('00000000-0000-0000-0000-000000000000') AS k \
             UNION ALL SELECT toUUID('ffffffff-ffff-ffff-ffff-ffffffffffff') AS k \
             UNION ALL SELECT toUUID('00112233-4455-6677-8899-aabbccddeeff') AS k"),
    "replaceAll(toString(k), '-', '')",
    |v| UuidKey(uuid::Uuid::parse_str(v).expect("uuid")));

/// A `uuid::Uuid` written through the crate's `serde::uuid` helper.
#[cfg(feature = "uuid")]
#[derive(Serialize)]
struct UuidKey(#[serde(with = "spate_clickhouse::serde::uuid")] uuid::Uuid);

/// Several arguments fold left to right; each keeps its own width.
#[tokio::test]
#[ignore = "requires Docker"]
async fn several_arguments_hash_as_the_server() {
    #[derive(Serialize, ClickHouseRow)]
    struct Multi {
        s: Bytes,
        u: u32,
        i: i64,
    }
    let srv = Server::start_bare(PW).await;
    let rows = srv
        .admin
        .query(&format!(
            "SELECT hex(s), hex(u), hex(i), xxHash64(s, u), cityHash64(s, u, i), \
             xxHash64(u, i, s), cityHash64(i, s) FROM \
             (SELECT randomString(number % 70) AS s, toUInt32(rand()) AS u, \
             toInt64(rand64()) AS i FROM numbers({RANDOM}))"
        ))
        .fetch_all::<(String, String, String, u64, u64, u64, u64)>()
        .await
        .expect("multi-argument oracle query");
    let columns = [("s", "String"), ("u", "UInt32"), ("i", "Int64")];
    for wire in [ClickHouseFormat::RowBinary, ClickHouseFormat::Native] {
        let routers = [
            "xxHash64(s, u)",
            "cityHash64(s, u, i)",
            "xxHash64(u, i, s)",
            "cityHash64(i, s)",
        ]
        .map(|e| distributed_router::<Owned<Multi>>(e, &columns, &[1], wire).expect(e));
        for row in &rows {
            let multi = Multi {
                s: Bytes(unhex(&row.0)),
                u: u32::from_le_bytes(le(&row.1)),
                i: i64::from_le_bytes(le(&row.2)),
            };
            let want = [row.3, row.4, row.5, row.6];
            for (router, want) in routers.iter().zip(want) {
                assert_eq!(shard_hash(router, &multi), Some(want), "{wire:?} {row:?}");
            }
        }
    }
}
