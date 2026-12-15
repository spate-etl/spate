//! Distributed-parity shard routing. [`ClickHouseDistributedRouter`]'s
//! rustdoc states what it reproduces and the ordering contract.

use crate::placement::{Form, KeyArg, KeyWrite, MAX_ARGS, Placement};
use bytes::{BufMut, BytesMut};
use serde::Serialize;
use serde::ser::{self, Impossible};
use spate_core::deser::RecFamily;
use spate_core::record::Record;
use spate_core::sink::{KeyHashRouter, RecordRouter, ShardRouter};
use spate_core::telemetry::RateLimit;
use std::cell::RefCell;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

/// Routes records to shards as the `Distributed` table named in the sink's
/// `distributed:` block places the same rows on insert.
///
/// [`ClickHouseSink::router`](crate::ClickHouseSink::router) builds it from
/// what [`connect`](crate::ClickHouseSinkBuilder::connect) read from the
/// server: the table's sharding expression, the types of the columns it
/// names, and each shard's weight in `system.clusters`. Inserting into the
/// shard-local tables by this placement keeps a read through the
/// `Distributed` table correct under `optimize_skip_unused_shards = 1`.
///
/// For each record it reads the key columns from the row's `Serialize`
/// output, by position among the row's top-level fields, and computes the
/// expression as ClickHouse does: a bare integer column at its own width,
/// `intHash64`, or `xxHash64` and `cityHash64` over one or more columns. The
/// value modulo the total weight picks a shard from consecutive intervals in
/// `shard_num` order: weights `[9, 10]` give shard 0 the remainders `[0, 9)`
/// and shard 1 `[9, 19)`. Under `rand()` it places by the record key's hash
/// through the same intervals, as [`KeyHashRouter`] hashes it.
///
/// A record whose key value cannot be read as its column's type, such as a
/// value of the wrong width or one its `Serialize` impl refuses, goes to
/// shard 0. The encoder then handles the record as it would without the
/// router, which by format and by value means a record-level error, a fatal
/// one, or the value written as given. A value written at a width its column
/// does not take also logs a rate-limited warning that names the column and
/// never the value. A value the column writer refuses, such as a string
/// longer than its `FixedString(N)` column, logs nothing here, because the
/// encoder reports it.
///
/// **Ordering contract.** The store's `shards[i]` must be the cluster's
/// `shard_num = i + 1`. `connect` checks that the counts agree, and refuses a
/// store that a replica answers is in another order. A shard no replica can
/// place is the operator's to keep in order.
///
/// # Panics
///
/// `route_record` panics when the terminal stage passes a shard count other
/// than the count `connect` read, which means the router came from another
/// sink.
///
/// Cloning is cheap: the placement and weights are shared. The terminal stage
/// clones one router per pipeline thread.
pub struct ClickHouseDistributedRouter<F: RecFamily> {
    placement: Arc<Placement>,
    /// Each argument's position among the row's top-level fields.
    positions: Arc<[usize]>,
    /// Exclusive prefix sums of the weights; the last is the total.
    ends: Arc<[u64]>,
    /// Every weight is 1, so the remainder is the shard.
    uniform: bool,
    /// Bounds the key width warning.
    warn: Arc<RateLimit>,
    family: PhantomData<fn() -> F>,
}

impl<F: RecFamily> ClickHouseDistributedRouter<F> {
    /// A router over `placement` for rows whose top-level fields are
    /// `columns`, in order, or the key column missing from them.
    pub(crate) fn new(placement: Arc<Placement>, columns: &[&str]) -> Result<Self, String> {
        let positions = placement
            .args
            .iter()
            .map(|arg| {
                columns
                    .iter()
                    .position(|c| *c == arg.column)
                    .ok_or_else(|| arg.column.clone())
            })
            .collect::<Result<Arc<[usize]>, String>>()?;
        let mut ends = Vec::with_capacity(placement.weights.len());
        let mut total = 0u64;
        for &w in &placement.weights {
            total += u64::from(w);
            ends.push(total);
        }
        let uniform = placement.weights.iter().all(|&w| w == 1);
        Ok(ClickHouseDistributedRouter {
            placement,
            positions,
            ends: ends.into(),
            uniform,
            warn: Arc::new(RateLimit::hot_path()),
            family: PhantomData,
        })
    }

    /// The same router with its warning bounded by `limit`.
    #[cfg(test)]
    fn with_warn_limit(mut self, limit: RateLimit) -> Self {
        self.warn = Arc::new(limit);
        self
    }

    /// The shard for a sharding-expression value: `value % total weight`
    /// mapped onto consecutive half-open intervals in `shard_num` order. A
    /// shard of weight 0 owns an empty interval.
    #[must_use]
    pub fn shard_for_hash(&self, value: u64) -> usize {
        let total = *self
            .ends
            .last()
            .expect("connect refuses a cluster with no shards");
        let r = value % total;
        if self.uniform {
            // All weights 1: total == N and the scan is the identity.
            return usize::try_from(r).expect("r < num_shards");
        }
        // Shard counts are small; a branch-predictable scan over one cache
        // line of u64 interval ends beats a binary search at this size.
        self.ends
            .iter()
            .position(|&end| r < end)
            .expect("r < total by construction")
    }

    /// The shard count this router was built for.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.ends.len()
    }
}

impl<F: RecFamily> ClickHouseDistributedRouter<F> {
    /// The sharding expression's value for `payload`, a row of `F`, or `None`
    /// when the router cannot read its key or the expression is `rand()`.
    pub(crate) fn expression_value<P: Serialize + ?Sized>(&self, payload: &P) -> Option<u64> {
        if self.placement.form == Form::Rand {
            return None;
        }
        KEY_BUF.with(|cell| {
            let mut buf = cell.try_borrow_mut().ok()?;
            buf.clear();
            self.read_keys(payload, &mut buf)
        })
    }

    /// Write each key value into `buf` and hash them, or `None` when one is
    /// missing or does not fit its column.
    fn read_keys<P: Serialize + ?Sized>(&self, payload: &P, buf: &mut BytesMut) -> Option<u64> {
        let args = &self.placement.args;
        let mut walk = KeyWalk {
            args,
            positions: &self.positions,
            spans: [(0, 0); MAX_ARGS],
            found: 0,
            pos: 0,
            buf,
        };
        match payload.serialize(&mut walk) {
            Ok(()) | Err(WalkError::Done) => {}
            Err(WalkError::Shape | WalkError::Value) => return None,
        }
        if walk.found != args.len() {
            return None;
        }
        let spans = walk.spans;
        let buf: &BytesMut = walk.buf;
        let mut keys: [&[u8]; MAX_ARGS] = [&[]; MAX_ARGS];
        for (i, arg) in args.iter().enumerate() {
            let (start, end) = spans[i];
            let written = &buf[start..end];
            let Some(bytes) = arg.fit(written) else {
                spate_core::rate_limited_warn!(
                    self.warn,
                    table = %self.placement.table,
                    column = %arg.column,
                    column_type = %arg.raw_type,
                    expected = %arg.expected(),
                    written = written.len(),
                    "a record's sharding key does not fit its column; it goes to shard 0",
                );
                return None;
            };
            keys[i] = bytes;
        }
        Some(self.placement.hash(&keys[..args.len()]))
    }
}

impl<F> RecordRouter<F> for ClickHouseDistributedRouter<F>
where
    F: RecFamily,
    for<'b> F::Rec<'b>: Serialize,
{
    #[inline]
    fn route_record<'buf>(&self, rec: &Record<F::Rec<'buf>>, num_shards: usize) -> usize {
        // `ClickHouseSink::router` builds it for the sink's own shards, so a
        // different count is a router passed to another sink.
        assert_eq!(
            num_shards,
            self.ends.len(),
            "ClickHouseDistributedRouter was built for {} shard(s) but the sink has {num_shards}; \
             take the router from the sink it routes for",
            self.ends.len()
        );
        if self.placement.form == Form::Rand {
            let total = *self
                .ends
                .last()
                .expect("connect refuses a cluster with no shards");
            let total = usize::try_from(total).unwrap_or(usize::MAX);
            return self.shard_for_hash(KeyHashRouter.route(&rec.meta, total) as u64);
        }
        match self.expression_value(&rec.payload) {
            Some(value) => self.shard_for_hash(value),
            None => 0,
        }
    }
}

thread_local! {
    /// The key bytes of the record being routed. Cleared per record and never
    /// shrunk, so it stops allocating once it holds the largest key.
    static KEY_BUF: RefCell<BytesMut> = RefCell::new(BytesMut::new());
}

// Manual impls: derives would demand `F: Clone`/`F: Debug`, and family
// markers are bare unit structs.
impl<F: RecFamily> Clone for ClickHouseDistributedRouter<F> {
    fn clone(&self) -> Self {
        ClickHouseDistributedRouter {
            placement: Arc::clone(&self.placement),
            positions: Arc::clone(&self.positions),
            ends: Arc::clone(&self.ends),
            uniform: self.uniform,
            warn: Arc::clone(&self.warn),
            family: PhantomData,
        }
    }
}

impl<F: RecFamily> fmt::Debug for ClickHouseDistributedRouter<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseDistributedRouter")
            .field("table", &self.placement.table)
            .field("form", &self.placement.form_name())
            .field(
                "columns",
                &self
                    .placement
                    .args
                    .iter()
                    .map(|a| &a.column)
                    .collect::<Vec<_>>(),
            )
            .field("ends", &self.ends)
            .finish_non_exhaustive()
    }
}

/// Why a key walk stopped.
#[derive(Debug)]
enum WalkError {
    /// Every key column is written: the rest of the row is not visited.
    Done,
    /// The row is not a struct, tuple or sequence of columns.
    Shape,
    /// A key value's `Serialize` impl or the column writer refused it.
    Value,
}

impl fmt::Display for WalkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl std::error::Error for WalkError {}

impl ser::Error for WalkError {
    fn custom<T: fmt::Display>(_msg: T) -> Self {
        WalkError::Value
    }
}

/// A serializer over a row's top-level fields that writes only the key
/// columns, each the way the configured wire writes it.
struct KeyWalk<'a> {
    args: &'a [KeyArg],
    positions: &'a [usize],
    /// Each argument's written bytes, as a range of `buf`.
    spans: [(usize, usize); MAX_ARGS],
    found: usize,
    /// The next field's position.
    pos: usize,
    buf: &'a mut BytesMut,
}

impl KeyWalk<'_> {
    fn field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), WalkError> {
        let pos = self.pos;
        self.pos += 1;
        for (i, &at) in self.positions.iter().enumerate() {
            if at != pos {
                continue;
            }
            let start = self.buf.len();
            match self.args[i].write {
                KeyWrite::RowBinary => {
                    crate::rowbinary::serialize_row(value, self.buf)
                        .map_err(|_| WalkError::Value)?;
                }
                KeyWrite::Raw { pad_to } => {
                    crate::native::write_raw(value, self.buf).map_err(|_| WalkError::Value)?;
                    if let Some(width) = pad_to {
                        let got = self.buf.len() - start;
                        // Native refuses a longer value outright.
                        if got > width {
                            return Err(WalkError::Value);
                        }
                        self.buf.put_bytes(0, width - got);
                    }
                }
            }
            self.spans[i] = (start, self.buf.len());
            self.found += 1;
        }
        if self.found == self.args.len() {
            return Err(WalkError::Done);
        }
        Ok(())
    }
}

impl<'a> ser::Serializer for &mut KeyWalk<'a> {
    type Ok = ();
    type Error = WalkError;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Impossible<(), WalkError>;
    type SerializeMap = Impossible<(), WalkError>;
    type SerializeStruct = Self;
    type SerializeStructVariant = Impossible<(), WalkError>;

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, WalkError> {
        Ok(self)
    }

    fn serialize_tuple(self, _: usize) -> Result<Self, WalkError> {
        Ok(self)
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, WalkError> {
        Ok(self)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Self, WalkError> {
        Ok(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), WalkError> {
        value.serialize(self)
    }

    fn serialize_bool(self, _: bool) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_i8(self, _: i8) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_i16(self, _: i16) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_i32(self, _: i32) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_i64(self, _: i64) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_u8(self, _: u8) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_u16(self, _: u16) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_u32(self, _: u32) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_u64(self, _: u64) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_f32(self, _: f32) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_f64(self, _: f64) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_char(self, _: char) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_str(self, _: &str) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_none(self) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_some<T: Serialize + ?Sized>(self, _: &T) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_unit(self) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
    ) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<(), WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, WalkError> {
        Err(WalkError::Shape)
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, WalkError> {
        Err(WalkError::Shape)
    }
}

impl ser::SerializeStruct for &mut KeyWalk<'_> {
    type Ok = ();
    type Error = WalkError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _: &'static str,
        value: &T,
    ) -> Result<(), WalkError> {
        self.field(value)
    }

    fn skip_field(&mut self, _: &'static str) -> Result<(), WalkError> {
        // A field `skip_serializing_if` left out still holds its column's
        // position.
        self.pos += 1;
        Ok(())
    }

    fn end(self) -> Result<(), WalkError> {
        Ok(())
    }
}

impl ser::SerializeTuple for &mut KeyWalk<'_> {
    type Ok = ();
    type Error = WalkError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), WalkError> {
        self.field(value)
    }

    fn end(self) -> Result<(), WalkError> {
        Ok(())
    }
}

impl ser::SerializeTupleStruct for &mut KeyWalk<'_> {
    type Ok = ();
    type Error = WalkError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), WalkError> {
        self.field(value)
    }

    fn end(self) -> Result<(), WalkError> {
        Ok(())
    }
}

impl ser::SerializeSeq for &mut KeyWalk<'_> {
    type Ok = ();
    type Error = WalkError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), WalkError> {
        self.field(value)
    }

    fn end(self) -> Result<(), WalkError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distributed::offline_placement;
    use crate::hash::{city_hash64, hash128_to_64, int_hash64, xx_hash64};
    use crate::rowbinary::serialize_row;
    use crate::schema::Wire;
    use crate::{DateDays, DateTimeSeconds};
    use serde::Serializer;
    use spate_core::deser::Owned;
    use spate_test::record;
    use std::time::Duration;

    /// A router over rows of `T` whose top-level fields are `row_columns`,
    /// placing by `expr` over the typed `columns`.
    fn router<T: Serialize + Send + 'static>(
        expr: &str,
        columns: &[(&str, &str)],
        weights: &[u32],
        wire: Wire,
        row_columns: &[&str],
    ) -> ClickHouseDistributedRouter<Owned<T>> {
        let placement = offline_placement(expr, columns, weights, wire).expect("placement");
        ClickHouseDistributedRouter::new(Arc::new(placement), row_columns).expect("columns")
    }

    /// The key column `k` after a leading `id` column.
    #[derive(Serialize)]
    struct Row<K> {
        id: u64,
        k: K,
    }

    /// `xxHash64(k)` for a row with `k` of `ty` under `wire`.
    fn xx_of<K: Serialize + Send + 'static>(ty: &str, wire: Wire, k: K) -> Option<u64> {
        let r = router::<Row<K>>("xxHash64(k)", &[("k", ty)], &[1], wire, &["id", "k"]);
        r.expression_value(&Row { id: 7, k })
    }

    /// The bytes `serialize_row` writes for `value` alone.
    fn written<V: Serialize>(value: &V) -> Vec<u8> {
        let mut buf = BytesMut::new();
        serialize_row(value, &mut buf).expect("serializes");
        buf.to_vec()
    }

    /// A newtype a user wraps a key in.
    #[derive(Serialize)]
    struct OrderId(u32);

    /// Writes its bytes through `serialize_bytes`.
    struct Blob<'a>(&'a [u8]);
    impl Serialize for Blob<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_bytes(self.0)
        }
    }

    #[test]
    fn key_bytes_are_what_the_rowbinary_encoder_writes() {
        let rb = Wire::RowBinary;
        assert_eq!(xx_of("UInt8", rb, true), Some(xx_hash64(&written(&true))));
        assert_eq!(
            xx_of("Date", rb, DateDays(513)),
            Some(xx_hash64(&513u16.to_le_bytes()))
        );
        assert_eq!(
            xx_of("DateTime", rb, DateTimeSeconds(9)),
            Some(xx_hash64(&9u32.to_le_bytes()))
        );
        assert_eq!(
            xx_of("UInt32", rb, OrderId(42)),
            Some(xx_hash64(&written(&42u32)))
        );
        assert_eq!(xx_of("String", rb, "abc"), Some(xx_hash64(b"abc")));
        assert_eq!(
            xx_of("String", rb, Blob(b"\0x\0")),
            Some(xx_hash64(b"\0x\0"))
        );
        assert_eq!(xx_of("String", rb, ""), Some(xx_hash64(b"")));
        assert_eq!(
            xx_of("FixedString(3)", rb, *b"a\0c"),
            Some(xx_hash64(b"a\0c"))
        );
        // A UUID writes its two halves, high first, each little-endian.
        let (hi, lo) = (0x0102_0304_0506_0708u64, 0x090A_0B0C_0D0E_0F10u64);
        let mut uuid = hi.to_le_bytes().to_vec();
        uuid.extend(lo.to_le_bytes());
        assert_eq!(xx_of("UUID", rb, (hi, lo)), Some(xx_hash64(&uuid)));
        assert_eq!(
            xx_of("Int128", rb, -2i128),
            Some(xx_hash64(&(-2i128).to_le_bytes()))
        );
        assert_eq!(
            xx_of("UInt256", rb, crate::UInt256([5; 32])),
            Some(xx_hash64(&[5; 32]))
        );
    }

    #[test]
    fn native_pads_a_short_fixed_string_key_and_writes_blobs_raw() {
        let n = Wire::Native;
        assert_eq!(xx_of("FixedString(4)", n, "ab"), Some(xx_hash64(b"ab\0\0")));
        assert_eq!(
            xx_of("FixedString(4)", n, Blob(b"abcd")),
            Some(xx_hash64(b"abcd"))
        );
        assert_eq!(xx_of("FixedString(2)", n, *b"xy"), Some(xx_hash64(b"xy")));
        // Native writes a byte string into a UUID column raw, with no length.
        assert_eq!(xx_of("UUID", n, Blob(&[3; 16])), Some(xx_hash64(&[3; 16])));
        // Multi-byte text counts bytes.
        assert_eq!(
            xx_of("FixedString(4)", n, "é"),
            Some(xx_hash64(b"\xC3\xA9\0\0"))
        );
        assert_eq!(xx_of("String", n, "abc"), Some(xx_hash64(b"abc")));
    }

    #[test]
    fn a_padded_key_after_another_is_padded_to_its_own_width() {
        let r = router::<Row<&str>>(
            "xxHash64(id, k)",
            &[("id", "UInt64"), ("k", "FixedString(4)")],
            &[1],
            Wire::Native,
            &["id", "k"],
        );
        assert_eq!(
            r.expression_value(&Row { id: 7, k: "ab" }),
            Some(hash128_to_64(
                xx_hash64(&7u64.to_le_bytes()),
                xx_hash64(b"ab\0\0")
            ))
        );
    }

    #[test]
    fn tuple_tuple_struct_and_seq_rows_are_read_by_position() {
        let cols = &["a", "k"];
        let typed = &[("k", "UInt32")];
        let want = Some(xx_hash64(&5u32.to_le_bytes()));

        let r = router::<(u64, u32)>("xxHash64(k)", typed, &[1], Wire::Native, cols);
        assert_eq!(r.expression_value(&(9, 5)), want);

        #[derive(Serialize)]
        struct Pair(u64, u32);
        let r = router::<Pair>("xxHash64(k)", typed, &[1], Wire::Native, cols);
        assert_eq!(r.expression_value(&Pair(9, 5)), want);

        let r = router::<Vec<u32>>("xxHash64(k)", typed, &[1], Wire::Native, cols);
        assert_eq!(r.expression_value(&vec![9, 5]), want);

        // A newtype around a row is the row.
        #[derive(Serialize)]
        struct Wrapped(Pair);
        let r = router::<Wrapped>("xxHash64(k)", typed, &[1], Wire::Native, cols);
        assert_eq!(r.expression_value(&Wrapped(Pair(9, 5))), want);
    }

    #[test]
    fn a_skipped_field_still_holds_its_position() {
        #[derive(Serialize)]
        struct Sparse {
            #[serde(skip_serializing_if = "Option::is_none")]
            note: Option<u32>,
            k: u32,
        }
        let r = router::<Sparse>(
            "xxHash64(k)",
            &[("k", "UInt32")],
            &[1],
            Wire::RowBinary,
            &["note", "k"],
        );
        let want = Some(xx_hash64(&5u32.to_le_bytes()));
        assert_eq!(r.expression_value(&Sparse { note: None, k: 5 }), want);
        assert_eq!(
            r.expression_value(&Sparse {
                note: Some(1),
                k: 5
            }),
            want
        );
    }

    /// Panics when serialized.
    struct Explodes;
    impl Serialize for Explodes {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            panic!("a non-key field was serialized")
        }
    }

    #[test]
    fn non_key_fields_are_never_serialized() {
        #[derive(Serialize)]
        struct Wide {
            before: Explodes,
            k: u64,
            after: Explodes,
        }
        let r = router::<Wide>(
            "xxHash64(k)",
            &[("k", "UInt64")],
            &[1, 1],
            Wire::RowBinary,
            &["before", "k", "after"],
        );
        let row = Wide {
            before: Explodes,
            k: 3,
            after: Explodes,
        };
        assert_eq!(
            r.expression_value(&row),
            Some(xx_hash64(&3u64.to_le_bytes()))
        );
        let rec = record(row);
        let _ = r.route_record(&rec, 2);
    }

    /// Fails as a `with` module does for a value out of its column's range.
    struct OutOfRange;
    impl Serialize for OutOfRange {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("value out of range for Date"))
        }
    }

    #[test]
    fn an_unreadable_key_goes_to_shard_0_without_a_warning() {
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            let r = router::<Row<OutOfRange>>(
                "xxHash64(k)",
                &[("k", "Date")],
                &[1, 1, 1],
                Wire::RowBinary,
                &["id", "k"],
            );
            let rec = record(Row {
                id: 1,
                k: OutOfRange,
            });
            assert_eq!(r.route_record(&rec, 3), 0);
            // A string longer than its FixedString, under Native.
            let r = router::<Row<&str>>(
                "xxHash64(k)",
                &[("k", "FixedString(2)")],
                &[1, 1, 1],
                Wire::Native,
                &["id", "k"],
            );
            assert_eq!(r.expression_value(&Row { id: 1, k: "abc" }), None);
            assert_eq!(r.route_record(&record(Row { id: 1, k: "abc" }), 3), 0);
            // A row that is not a struct, tuple or sequence.
            let r = router::<u64>(
                "xxHash64(k)",
                &[("k", "UInt64")],
                &[1, 1, 1],
                Wire::RowBinary,
                &["k"],
            );
            assert_eq!(r.route_record(&record(4u64), 3), 0);
            // A row with fewer fields than the key's position.
            let r = router::<(u64,)>(
                "xxHash64(k)",
                &[("k", "UInt64")],
                &[1, 1, 1],
                Wire::RowBinary,
                &["id", "k"],
            );
            assert_eq!(r.route_record(&record((4u64,)), 3), 0);
        });
        assert_eq!(lines, Vec::<String>::new());
    }

    #[test]
    fn a_key_of_the_wrong_width_goes_to_shard_0_and_warns_without_its_value() {
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            let r = router::<Row<u64>>(
                "cityHash64(k)",
                &[("k", "UInt32")],
                &[1, 1, 1],
                Wire::RowBinary,
                &["id", "k"],
            );
            let rec = record(Row {
                id: 1,
                k: 0xDEAD_BEEF_CAFE,
            });
            assert_eq!(r.route_record(&rec, 3), 0);
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = &lines[0];
        for part in [
            "column=k",
            "column_type=UInt32",
            "expected=4 bytes",
            "written=8",
        ] {
            assert!(line.contains(part), "{part} in {line}");
        }
        for value in ["DEADBEEFCAFE", "244837814094590", "deadbeefcafe"] {
            assert!(!line.contains(value), "{value} in {line}");
        }
    }

    #[test]
    fn ten_thousand_mismatched_keys_log_a_bounded_number_of_lines() {
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            // A window no test outlives, so the count does not depend on time.
            let r = router::<Row<&str>>(
                "xxHash64(k)",
                &[("k", "UInt64")],
                &[1, 1],
                Wire::RowBinary,
                &["id", "k"],
            )
            .with_warn_limit(RateLimit::new(5, Duration::from_secs(86_400 * 365)));
            for _ in 0..10_000 {
                assert_eq!(r.route_record(&record(Row { id: 1, k: "x" }), 2), 0);
            }
        });
        assert_eq!(lines.len(), 5, "{lines:?}");
    }

    #[test]
    fn a_bare_int32_reduces_as_uint32_at_any_total_weight() {
        // -1 reduces as 0xFFFF_FFFF: 3 at totals 7 and 11, where reducing
        // u64::MAX would give 1 and 4.
        for (weights, remainder) in [(&[0u32, 2, 5][..], 3u64), (&[3, 8][..], 3)] {
            let r = router::<Row<i32>>(
                "k",
                &[("k", "Int32")],
                weights,
                Wire::RowBinary,
                &["id", "k"],
            );
            let value = r.expression_value(&Row { id: 0, k: -1i32 }).unwrap();
            let total: u64 = weights.iter().map(|&w| u64::from(w)).sum();
            assert_eq!(value % total, remainder, "{weights:?}");
            assert_eq!(r.shard_for_hash(value), r.shard_for_hash(remainder));
        }
        let r = router::<Row<i64>>(
            "k",
            &[("k", "Int64")],
            &[0, 2, 5],
            Wire::RowBinary,
            &["id", "k"],
        );
        assert_eq!(r.expression_value(&Row { id: 0, k: -1i64 }), Some(u64::MAX));
    }

    #[test]
    fn weights_map_remainders_onto_intervals_and_skip_a_zero_weight() {
        let r = router::<Row<u64>>(
            "k",
            &[("k", "UInt64")],
            &[9, 10],
            Wire::RowBinary,
            &["id", "k"],
        );
        for v in 0..9u64 {
            assert_eq!(r.shard_for_hash(v), 0, "{v}");
        }
        for v in 9..19u64 {
            assert_eq!(r.shard_for_hash(v), 1, "{v}");
        }
        assert_eq!(r.shard_for_hash(19), 0, "wraps at the total");

        let r = router::<Row<u64>>(
            "k",
            &[("k", "UInt64")],
            &[0, 2, 5],
            Wire::RowBinary,
            &["id", "k"],
        );
        let shards: Vec<usize> = (0..7).map(|v| r.shard_for_hash(v)).collect();
        assert_eq!(shards, [1, 1, 2, 2, 2, 2, 2]);

        let r = router::<Row<u64>>(
            "k",
            &[("k", "UInt64")],
            &[1, 1, 1, 1],
            Wire::RowBinary,
            &["id", "k"],
        );
        for v in [0u64, 3, 17, u64::MAX] {
            assert_eq!(r.shard_for_hash(v), (v % 4) as usize, "{v}");
        }
    }

    #[test]
    fn rand_places_by_the_record_key_hash_through_the_weights() {
        let r = router::<Row<u64>>("rand()", &[], &[1, 2, 5], Wire::RowBinary, &["id", "k"]);
        for h in [0u64, 1, 2, 3, 7, 8, 12, 0xFFFF_FFFF_FFFF] {
            let mut rec = record(Row { id: 0, k: 0 });
            rec.meta.key_hash = Some(h);
            let want = match h % 8 {
                0 => 0,
                1 | 2 => 1,
                _ => 2,
            };
            assert_eq!(r.route_record(&rec, 3), want, "{h}");
        }
        assert_eq!(r.expression_value(&Row { id: 0, k: 0 }), None);
    }

    #[test]
    fn hash_forms_and_several_columns_hash_as_clickhouse_does() {
        #[derive(Serialize)]
        struct Two {
            name: &'static str,
            n: u32,
            m: i8,
        }
        let cols = &["name", "n", "m"];
        let typed = &[("name", "String"), ("n", "UInt32"), ("m", "Int8")];
        let row = Two {
            name: "abc",
            n: 7,
            m: -1,
        };
        let value =
            |expr| router::<Two>(expr, typed, &[1], Wire::RowBinary, cols).expression_value(&row);
        // `cityHash64('abc', toUInt32(7))` on a ClickHouse 26.8 server.
        assert_eq!(value("cityHash64(name, n)"), Some(0x1787_5D21_08E5_F55C));
        assert_eq!(value("xxHash64(name, n)"), Some(0xAB9D_2C2B_5A1B_A1BF));
        assert_eq!(
            value("cityHash64(n, name)"),
            Some(hash128_to_64(int_hash64(7), city_hash64(b"abc")))
        );
        assert_eq!(value("intHash64(m)"), Some(int_hash64(u64::MAX)));
        assert_eq!(value("cityHash64(m)"), Some(int_hash64(0xFF)));
        // The same column twice is read twice.
        assert_eq!(
            value("xxHash64(n, n)"),
            Some(hash128_to_64(
                xx_hash64(&7u32.to_le_bytes()),
                xx_hash64(&7u32.to_le_bytes())
            ))
        );
    }

    #[test]
    #[should_panic(expected = "built for 2 shard(s) but the sink has 3")]
    fn routing_for_another_shard_count_panics() {
        let r = router::<Row<u64>>(
            "k",
            &[("k", "UInt64")],
            &[1, 1],
            Wire::RowBinary,
            &["id", "k"],
        );
        let _ = r.route_record(&record(Row { id: 0, k: 1 }), 3);
    }

    #[test]
    fn new_names_a_key_column_missing_from_the_row() {
        let placement =
            offline_placement("xxHash64(k)", &[("k", "UInt64")], &[1], Wire::RowBinary).unwrap();
        let err = ClickHouseDistributedRouter::<Owned<Row<u64>>>::new(Arc::new(placement), &["id"])
            .unwrap_err();
        assert_eq!(err, "k");
    }

    #[test]
    fn debug_names_the_table_form_columns_and_interval_ends() {
        let r = router::<Row<u64>>(
            "cityHash64(k)",
            &[("k", "UInt64")],
            &[9, 10],
            Wire::RowBinary,
            &["id", "k"],
        );
        assert_eq!(
            format!("{r:?}"),
            "ClickHouseDistributedRouter { table: \"`offline`\", form: \"cityHash64\", \
             columns: [\"k\"], ends: [9, 19], .. }"
        );
    }
}
