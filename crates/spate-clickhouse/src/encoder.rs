//! The CPU half of the sink: encoding records on pipeline threads.

use crate::ClickHouseFormat;
use crate::native::{ClickHouseNativeEncoder, NativeSchema};
use crate::rowbinary::{self, RowBinaryError};
use crate::schema::{self, RowSchema};
use bytes::BytesMut;
use serde::Serialize;
use spate_core::deser::RecFamily;
use spate_core::error::SinkError;
use spate_core::record::Record;
use spate_core::sink::ChunkEncoder;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

/// The sink's `ChunkEncoder`: writes each record in the wire format the sink's
/// `format` names. [`ClickHouseSink::encoder`](crate::ClickHouseSink::encoder)
/// hands it out.
///
/// `F` is the **record family**: `Owned<T>` for plain owned row structs, or a
/// borrowed family whose `Rec<'buf>` points into the payload buffer for
/// zero-copy pipelines. Any family whose records implement `Serialize` at
/// every lifetime encodes.
///
/// The encoder pairs a row's fields with the insert columns in order, and
/// `#[derive(ClickHouseRow)]` generates a column list that matches (see the
/// crate docs). On each pipeline thread's first record the encoder checks the
/// struct's field names, order and type classes against the live table, and a
/// mismatch is an [`ErrorClass::Fatal`](spate_core::error::ErrorClass::Fatal)
/// error, which stops the pipeline before any misaligned batch is sent.
///
/// Cloning gives an encoder with nothing buffered, which checks its own first
/// record. The terminal stage clones one per shard.
pub struct ClickHouseFormatEncoder<F> {
    inner: Inner<F>,
}

enum Inner<F> {
    RowBinary(ClickHouseRowBinaryEncoder<F>),
    Native(ClickHouseNativeEncoder<F>),
}

impl<F> ClickHouseFormatEncoder<F> {
    pub(crate) fn row_binary(expected: Arc<RowSchema>) -> Self {
        Self::from_row_binary(ClickHouseRowBinaryEncoder::new(expected))
    }

    pub(crate) fn native(schema: Arc<NativeSchema>) -> Self {
        Self::from_native(ClickHouseNativeEncoder::new(schema))
    }

    pub(crate) fn from_row_binary(enc: ClickHouseRowBinaryEncoder<F>) -> Self {
        ClickHouseFormatEncoder {
            inner: Inner::RowBinary(enc),
        }
    }

    pub(crate) fn from_native(enc: ClickHouseNativeEncoder<F>) -> Self {
        ClickHouseFormatEncoder {
            inner: Inner::Native(enc),
        }
    }

    /// The wire format this encoder writes.
    pub(crate) fn format(&self) -> ClickHouseFormat {
        match self.inner {
            Inner::RowBinary(_) => ClickHouseFormat::RowBinary,
            Inner::Native(_) => ClickHouseFormat::Native,
        }
    }
}

impl<F> Clone for ClickHouseFormatEncoder<F> {
    fn clone(&self) -> Self {
        let inner = match &self.inner {
            Inner::RowBinary(enc) => Inner::RowBinary(enc.clone()),
            Inner::Native(enc) => Inner::Native(enc.clone()),
        };
        ClickHouseFormatEncoder { inner }
    }
}

impl<F> fmt::Debug for ClickHouseFormatEncoder<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseFormatEncoder")
            .field("format", &self.format())
            .finish_non_exhaustive()
    }
}

impl<F> ChunkEncoder<F> for ClickHouseFormatEncoder<F>
where
    F: RecFamily,
    for<'b> F::Rec<'b>: Serialize,
{
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        match &mut self.inner {
            Inner::RowBinary(enc) => enc.encode(rec, buf),
            Inner::Native(enc) => enc.encode(rec, buf),
        }
    }

    fn buffered_bytes(&self) -> usize {
        match &self.inner {
            Inner::RowBinary(enc) => enc.buffered_bytes(),
            Inner::Native(enc) => enc.buffered_bytes(),
        }
    }

    fn finish_chunk(&mut self, buf: &mut BytesMut) -> Result<(), SinkError> {
        match &mut self.inner {
            Inner::RowBinary(enc) => enc.finish_chunk(buf),
            Inner::Native(enc) => enc.finish_chunk(buf),
        }
    }
}

/// Encodes a record family's `Serialize` rows into RowBinary, one row per
/// record, appended in place.
///
/// A row carries no column names, so its fields must follow the order of the
/// insert column list. `#[derive(ClickHouseRow)]` generates a list that does
/// (see the crate docs). On each pipeline thread's first record the encoder
/// checks the row's fields against that list and the live table's types.
#[derive(Debug)]
pub struct ClickHouseRowBinaryEncoder<F> {
    expected: Arc<RowSchema>,
    /// False only for [`Self::unchecked`]; a clone starts from it.
    check: bool,
    checked: bool,
    _row: PhantomData<fn(F)>,
}

impl<F> ClickHouseRowBinaryEncoder<F> {
    /// An encoder that validates the row struct against `expected` on the
    /// first record it encodes. Steady-state cost after the first record is
    /// one predictable branch.
    #[must_use]
    pub(crate) fn new(expected: Arc<RowSchema>) -> Self {
        ClickHouseRowBinaryEncoder {
            expected,
            check: true,
            checked: false,
            _row: PhantomData,
        }
    }

    /// An encoder that checks its row against `(name, type)` pairs in row
    /// order, for a bench or a test with no table.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn from_columns(specs: &[(&str, &str)]) -> Self {
        Self::new(Arc::new(RowSchema::from_columns(
            schema::Wire::RowBinary,
            "<static schema>",
            specs,
        )))
    }

    /// An encoder that skips the first-record check, for the encode
    /// benchmarks, whose subject is the steady-state row loop.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn unchecked() -> Self {
        ClickHouseRowBinaryEncoder {
            expected: Arc::new(RowSchema::empty()),
            check: false,
            checked: true,
            _row: PhantomData,
        }
    }
}

impl<F> Clone for ClickHouseRowBinaryEncoder<F> {
    fn clone(&self) -> Self {
        // Each pipeline thread's clone re-validates its own first record:
        // the check is cheap, and threads must not race a shared flag.
        ClickHouseRowBinaryEncoder {
            expected: Arc::clone(&self.expected),
            check: self.check,
            checked: !self.check,
            _row: PhantomData,
        }
    }
}

impl<F> ChunkEncoder<F> for ClickHouseRowBinaryEncoder<F>
where
    F: RecFamily,
    for<'b> F::Rec<'b>: Serialize,
{
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        if !self.checked {
            let fields = schema::probe::probe_row(&rec.payload).map_err(|e| {
                SinkError::fatal(format!(
                    "schema validation could not probe the row struct: {e}"
                ))
            })?;
            schema::check_first_record(&self.expected, &fields)?;
            self.checked = true;
        }
        rowbinary::serialize_row(&rec.payload, buf).map_err(|e| {
            let reason = format!("rowbinary encoding failed: {e}");
            match e {
                // The row type causes the skip, so it recurs. A Skip policy
                // would drop every record that skips a field.
                RowBinaryError::SkippedField(_) => SinkError::fatal(reason),
                _ => SinkError::record_level(reason),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;
    use spate_core::deser::Owned;
    use spate_core::error::ErrorClass;
    use spate_test::record;

    /// A schema as `ClickHouseSinkBuilder::connect` would fetch it from a live table.
    fn schema(cols: &[(&str, &str)]) -> Arc<RowSchema> {
        Arc::new(RowSchema::from_columns(
            crate::schema::Wire::RowBinary,
            "`orders`",
            cols,
        ))
    }

    fn id_name() -> Arc<RowSchema> {
        schema(&[("id", "UInt64"), ("name", "String")])
    }

    #[derive(Serialize)]
    struct Row {
        id: u64,
        name: String,
    }

    #[test]
    fn encodes_serializable_rows() {
        let rec = record(Row {
            id: 7,
            name: "x".into(),
        });
        let mut buf = BytesMut::new();
        ClickHouseRowBinaryEncoder::<Owned<Row>>::new(id_name())
            .encode(&rec, &mut buf)
            .unwrap();
        assert_eq!(buf.as_ref(), &[7, 0, 0, 0, 0, 0, 0, 0, 1, b'x']);
    }

    #[test]
    fn encodes_borrowed_rows_identically_to_owned() {
        // A borrowed family encodes byte-for-byte like its owned equivalent:
        // RowBinary only needs `Serialize`, never an owned or 'static row.
        #[derive(Serialize)]
        struct RowRef<'a> {
            id: u64,
            name: &'a str,
        }
        struct RowRefFam;
        impl RecFamily for RowRefFam {
            type Rec<'buf> = RowRef<'buf>;
        }

        let name = String::from("x");
        let rec = record(RowRef { id: 7, name: &name });
        let mut buf = BytesMut::new();
        ClickHouseRowBinaryEncoder::<RowRefFam>::new(id_name())
            .encode(&rec, &mut buf)
            .unwrap();
        assert_eq!(buf.as_ref(), &[7, 0, 0, 0, 0, 0, 0, 0, 1, b'x']);
    }

    #[test]
    fn encoding_failures_are_record_level() {
        #[derive(Serialize)]
        struct Bad {
            c: char,
        }
        let rec = record(Bad { c: 'x' });
        let err = ClickHouseRowBinaryEncoder::<Owned<Bad>>::unchecked()
            .encode(&rec, &mut BytesMut::new())
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
        assert!(
            err.reason().starts_with("rowbinary encoding failed: "),
            "{err}"
        );
    }

    /// A field type the probe cannot describe stops the pipeline at the first
    /// record, rather than failing every record for the life of the run.
    #[test]
    fn an_unprobeable_row_is_fatal_at_the_first_record() {
        #[derive(Serialize)]
        struct Bad {
            c: char,
        }
        let rec = record(Bad { c: 'x' });
        let err = ClickHouseRowBinaryEncoder::<Owned<Bad>>::new(schema(&[("c", "String")]))
            .encode(&rec, &mut BytesMut::new())
            .unwrap_err();
        let reason = err.reason();
        assert_eq!(err.class(), ErrorClass::Fatal);
        assert!(
            reason.contains("could not probe the row struct"),
            "{reason}"
        );
    }

    /// The struct check runs once per encoder, and a clone of an encoder that
    /// has already passed it runs it again, so a pipeline thread never
    /// inherits another thread's verdict.
    #[test]
    fn a_clone_revalidates_its_own_first_record() {
        #[derive(Serialize)]
        struct MaybeRow {
            id: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            name: Option<String>,
        }
        let mut enc = ClickHouseRowBinaryEncoder::<Owned<MaybeRow>>::new(schema(&[
            ("id", "UInt64"),
            ("name", "Nullable(String)"),
        ]));
        let full = record(MaybeRow {
            id: 1,
            name: Some("x".into()),
        });
        enc.encode(&full, &mut BytesMut::new()).unwrap();

        // Serde skips the field, so the row is one column short.
        let short = record(MaybeRow { id: 2, name: None });
        let err = enc
            .clone()
            .encode(&short, &mut BytesMut::new())
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    }

    /// The derive and serde agree on a skipped field: it is in neither the
    /// column list nor the row, wherever the struct declares it.
    #[test]
    fn a_skipped_field_is_in_neither_the_columns_nor_the_row() {
        #[derive(Serialize, crate::ClickHouseRow)]
        struct Skips {
            id: u8,
            #[serde(skip)]
            cached: u8,
            name: String,
            #[serde(skip_serializing)]
            audit: u8,
            qty: u8,
        }
        let row = Skips {
            id: 1,
            cached: 97,
            name: "x".into(),
            audit: 98,
            qty: 2,
        };
        assert_eq!((row.cached, row.audit), (97, 98));

        let types = ["UInt8", "String", "UInt8"];
        let columns = <Skips as crate::ClickHouseRow>::COLUMNS;
        assert_eq!(columns, ["id", "name", "qty"]);
        let columns: Vec<_> = columns.iter().copied().zip(types).collect();
        let mut buf = BytesMut::new();
        ClickHouseRowBinaryEncoder::<Owned<Skips>>::new(schema(&columns))
            .encode(&record(row), &mut buf)
            .unwrap();
        assert_eq!(buf.as_ref(), &[1, 1, b'x', 2]);
    }

    /// A clone of the bench encoder stays unchecked.
    #[test]
    fn a_clone_of_the_unchecked_encoder_skips_the_check() {
        let rec = record(Row {
            id: 7,
            name: "x".into(),
        });
        let mut enc = ClickHouseRowBinaryEncoder::<Owned<Row>>::unchecked().clone();
        enc.encode(&rec, &mut BytesMut::new()).unwrap();
    }

    /// The format encoder hands the terminal stage the Native encoder's
    /// buffered size and block, and a per-shard clone starts empty.
    #[test]
    fn the_format_encoder_delegates_to_native() {
        let schema = NativeSchema::from_columns(&[("id", "UInt64"), ("name", "String")])
            .expect("schema builds");
        let mut enc = ClickHouseFormatEncoder::<Owned<Row>>::native(schema);
        assert_eq!(
            format!("{enc:?}"),
            "ClickHouseFormatEncoder { format: Native, .. }"
        );
        let rec = record(Row {
            id: 7,
            name: "x".into(),
        });
        let mut buf = BytesMut::new();
        enc.encode(&rec, &mut buf).unwrap();
        assert!(buf.is_empty(), "Native buffers rows until the chunk ends");
        assert!(enc.buffered_bytes() > 0);
        assert_eq!(enc.clone().buffered_bytes(), 0);

        enc.finish_chunk(&mut buf).unwrap();
        // 2 columns, 1 row, then each column's name, type and value.
        let mut block = vec![2, 1];
        block.extend([2, b'i', b'd', 6]);
        block.extend(b"UInt64");
        block.extend(7u64.to_le_bytes());
        block.extend([4]);
        block.extend(b"name");
        block.extend([6]);
        block.extend(b"String");
        block.extend([1, b'x']);
        assert_eq!(buf.as_ref(), block.as_slice());
        assert_eq!(enc.buffered_bytes(), 0);
    }

    #[test]
    fn the_format_encoder_writes_rowbinary_rows_in_place() {
        let mut enc = ClickHouseFormatEncoder::<Owned<Row>>::row_binary(id_name());
        assert_eq!(
            format!("{enc:?}"),
            "ClickHouseFormatEncoder { format: RowBinary, .. }"
        );
        let rec = record(Row {
            id: 7,
            name: "x".into(),
        });
        let mut buf = BytesMut::new();
        enc.encode(&rec, &mut buf).unwrap();
        assert_eq!(buf.as_ref(), &[7, 0, 0, 0, 0, 0, 0, 0, 1, b'x']);
        assert_eq!(enc.buffered_bytes(), 0);
        enc.finish_chunk(&mut buf).unwrap();
        assert_eq!(buf.as_ref(), &[7, 0, 0, 0, 0, 0, 0, 0, 1, b'x']);
    }

    /// One encoder per wire format over the same columns.
    fn both<T>(cols: &[(&str, &str)]) -> [ClickHouseFormatEncoder<Owned<T>>; 2] {
        let native = RowSchema {
            wire: crate::schema::Wire::Native,
            ..Arc::try_unwrap(schema(cols)).expect("one owner")
        };
        [
            ClickHouseFormatEncoder::row_binary(schema(cols)),
            ClickHouseFormatEncoder::native(
                NativeSchema::from_row_schema(&native).expect("schema builds"),
            ),
        ]
    }

    #[derive(Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord)]
    struct Swapped {
        y: u32,
        x: u32,
    }
    const SWAPPED: Swapped = Swapped { y: 20, x: 10 };
    const XY: &str = "Tuple(x UInt32, y UInt32)";

    #[derive(Serialize)]
    struct Cell<T> {
        c: T,
    }

    /// What both formats answer for the first record of a one-column table
    /// `c` of type `ty`: nothing, or the reason of a fatal error.
    fn first_record<T: Serialize + Clone + Send + 'static>(ty: &str, c: T) -> Option<String> {
        let [rowbinary, native] = both::<Cell<T>>(&[("c", ty)]).map(|mut enc| {
            let rec = record(Cell { c: c.clone() });
            let err = enc.encode(&rec, &mut BytesMut::new()).err()?;
            assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
            Some(err.reason().to_owned())
        });
        assert_eq!(rowbinary, native, "{ty}");
        native
    }

    /// Two nested fields of one type in the wrong order are refused by name
    /// under both formats, wherever the struct sits in the column.
    #[test]
    fn swapped_nested_fields_are_fatal_and_named() {
        #[derive(Clone, Serialize)]
        struct Wrapper(Swapped);
        #[derive(Clone, Serialize)]
        struct Outer {
            n: Swapped,
        }
        let swapped = |reason: Option<String>| {
            let reason = reason.expect("the swap is refused");
            assert!(
                reason.contains(
                    "position 0: nested struct field `y` vs Tuple element `x` in column `c`\n"
                ),
                "{reason}"
            );
        };
        swapped(first_record(XY, SWAPPED));
        swapped(first_record(&format!("Array({XY})"), vec![SWAPPED]));
        swapped(first_record(&format!("Nullable({XY})"), Some(SWAPPED)));
        swapped(first_record(XY, Wrapper(SWAPPED)));
        swapped(first_record(
            &format!("Tuple(String, {XY})"),
            (String::new(), SWAPPED),
        ));
        swapped(first_record(
            &format!("Tuple(n {XY})"),
            Outer { n: SWAPPED },
        ));
        swapped(first_record(
            &format!("SimpleAggregateFunction(any, {XY})"),
            SWAPPED,
        ));
        swapped(first_record(
            &format!("Map(String, {XY})"),
            std::collections::BTreeMap::from([(String::new(), SWAPPED)]),
        ));
        swapped(first_record(
            &format!("Map({XY}, String)"),
            std::collections::BTreeMap::from([(SWAPPED, String::new())]),
        ));
    }

    #[test]
    fn a_swap_of_two_types_reports_the_name() {
        #[derive(Clone, Serialize)]
        struct Mixed {
            b: String,
            a: u32,
        }
        let row = Mixed {
            b: "x".into(),
            a: 1,
        };
        let reason = first_record("Tuple(a UInt32, b String)", row).expect("refused");
        assert!(
            reason.contains("nested struct field `b` vs Tuple element `a`"),
            "{reason}"
        );
    }

    /// A named tuple takes a struct with its names, and any row value that has
    /// none. An unnamed one takes any names.
    #[test]
    fn nested_names_are_compared_only_where_both_sides_have_them() {
        #[derive(Clone, Serialize)]
        struct Renamed {
            #[serde(rename = "x")]
            lon: u32,
            #[serde(rename = "a b")]
            lat: u32,
        }
        #[derive(Clone, Serialize)]
        struct Pair(u32, u32);
        #[derive(Clone, Serialize)]
        struct Place {
            lon: f64,
            lat: f64,
        }
        let quoted = "Tuple(x UInt32, `a b` UInt32)";
        let place = Place { lon: 1.0, lat: 2.0 };
        assert_eq!(first_record(quoted, Renamed { lon: 1, lat: 2 }), None);
        assert_eq!(first_record(XY, (1u32, 2u32)), None);
        assert_eq!(first_record(XY, Pair(1, 2)), None);
        assert_eq!(first_record("Tuple(UInt32, UInt32)", SWAPPED), None);
        assert_eq!(first_record("Point", place.clone()), None);

        let reason = first_record("Tuple(x Float64, y Float64)", place).expect("refused");
        assert!(
            reason.contains("nested struct field `lon` vs Tuple element `x`"),
            "{reason}"
        );
    }

    /// The server sent the element's name, so a refusal cuts it and escapes
    /// its control characters.
    #[test]
    fn a_refusal_shows_an_element_name_cut_and_escaped() {
        let shown = crate::schema::SHOWN_TYPE;
        let long = "n".repeat(shown + 1);
        let reason =
            first_record(&format!("Tuple({long} UInt32, x UInt32)"), SWAPPED).expect("refused");
        let cut = spate_core::error::cut_to(&long, shown);
        assert!(
            reason.contains(&format!("Tuple element `{cut}` in")),
            "{reason}"
        );

        let ty = "Tuple(`é\\n\x1b` UInt32, x UInt32)";
        let reason = first_record(ty, SWAPPED).expect("refused");
        assert!(reason.contains(r"Tuple element `é\n\u{1b}` in"), "{reason}");
    }

    /// A field `skip_serializing_if` leaves out of a later record is fatal by
    /// name, in a nested struct and in the row itself.
    #[test]
    fn a_field_skipped_after_the_first_record_is_fatal() {
        #[derive(Clone, Serialize)]
        struct Maybe {
            x: u32,
            #[serde(skip_serializing_if = "Option::is_none")]
            y: Option<u32>,
        }
        fn later<T: Serialize + Send + 'static>(cols: &[(&str, &str)], row: fn(Option<u32>) -> T) {
            for mut enc in both::<T>(cols) {
                let mut buf = BytesMut::new();
                enc.encode(&record(row(Some(2))), &mut buf).unwrap();
                let err = enc.encode(&record(row(None)), &mut buf).unwrap_err();
                assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
                assert!(err.reason().contains("left out field `y`"), "{err}");
            }
        }
        later(&[("c", "Tuple(x UInt32, y Nullable(UInt32))")], |y| Cell {
            c: Maybe { x: 1, y },
        });
        later(&[("x", "UInt32"), ("y", "Nullable(UInt32)")], |y| Maybe {
            x: 1,
            y,
        });
    }

    /// The first-record check refuses a skipped field even when the fields
    /// that are left match the columns.
    #[test]
    fn a_field_skipped_on_the_first_record_fails_the_check() {
        #[derive(Serialize)]
        struct Extra {
            id: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            note: Option<u32>,
        }
        let err = ClickHouseRowBinaryEncoder::<Owned<Extra>>::new(schema(&[("id", "UInt64")]))
            .encode(&record(Extra { id: 1, note: None }), &mut BytesMut::new())
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(
            err.reason()
                .starts_with("schema validation could not probe")
                && err.reason().contains("left out field `note`"),
            "{err}"
        );
    }
}
