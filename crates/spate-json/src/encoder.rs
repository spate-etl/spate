//! The payload encoder: one record written as one JSON document.

use crate::backend::Backend;
use serde::Serialize;
use spate_core::bytes::BytesMut;
use spate_core::deser::RecFamily;
use spate_core::error::SinkError;
use spate_core::record::Record;
use spate_core::sink::PayloadEncoder;
use std::fmt;
use std::marker::PhantomData;

/// Writes each record as one JSON document, for any family whose records
/// implement [`Serialize`] at every lifetime: owned types through
/// [`Owned`](spate_core::deser::Owned), or families that borrow from the
/// polled buffer.
///
/// [`JsonFormat::encoder`](crate::JsonFormat::encoder) hands one out, with
/// the serializer the format chose. A message sink takes it as its payload
/// encoder, and keys and headers stay with the sink.
///
/// A record that fails to serialize is a record-level error, under the sink
/// stage's error policy. The error text is `JSON encoding failed:` and the
/// serializer's message, which is the record type's own message when its
/// `Serialize` implementation returns one.
///
/// # Panics
///
/// When a record type serializes a value through `collect_str` and that
/// value's `Display` returns an error, under either serializer: `serde_json`
/// and `simd-json` both panic there. Record content cannot cause it.
pub struct JsonEncoder<F: RecFamily> {
    backend: Backend,
    _family: PhantomData<fn(F)>,
}

impl<F: RecFamily> JsonEncoder<F> {
    pub(crate) fn new(backend: Backend) -> Self {
        JsonEncoder {
            backend,
            _family: PhantomData,
        }
    }
}

impl<F: RecFamily> Clone for JsonEncoder<F> {
    fn clone(&self) -> Self {
        JsonEncoder::new(self.backend)
    }
}

/// Names the serializer, and needs no `Debug` on the record type.
impl<F: RecFamily> fmt::Debug for JsonEncoder<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonEncoder")
            .field("backend", &self.backend)
            .finish()
    }
}

impl<F> PayloadEncoder<F> for JsonEncoder<F>
where
    F: RecFamily,
    for<'b> F::Rec<'b>: Serialize,
{
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        out: &mut BytesMut,
    ) -> Result<(), SinkError> {
        self.backend
            .encode(&rec.payload, out)
            .map_err(|e| SinkError::record_level(format!("JSON encoding failed: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JsonFormat, JsonFraming};
    use spate_core::deser::Owned;
    use spate_core::error::ErrorClass;
    use spate_test::record;

    /// What `json`'s encoder appends for `value` to a buffer already holding
    /// `prefix`.
    fn written<T: Serialize + Send + 'static>(
        json: &JsonFormat,
        prefix: &[u8],
        value: T,
    ) -> Result<Vec<u8>, SinkError> {
        let mut out = BytesMut::from(prefix);
        json.encoder::<Owned<T>>()
            .expect("the default config builds an encoder")
            .encode(&record(value), &mut out)?;
        Ok(out.to_vec())
    }

    fn payload<T: Serialize + Send + 'static>(json: &JsonFormat, value: T) -> Vec<u8> {
        written(json, b"", value).unwrap()
    }

    #[derive(Serialize)]
    struct Order {
        id: String,
        qty: u32,
    }

    fn order() -> Order {
        Order {
            id: "o-1".into(),
            qty: 2,
        }
    }

    #[test]
    fn the_encoder_writes_each_record_as_one_document() {
        let json = JsonFormat::default();
        assert_eq!(payload(&json, order()), br#"{"id":"o-1","qty":2}"#);
        assert_eq!(
            written(&json, b"kept", order()).unwrap(),
            br#"kept{"id":"o-1","qty":2}"#
        );
    }

    /// A payload is one document whatever the hub's framing, which only
    /// splits a payload when reading.
    #[test]
    fn the_encoder_ignores_the_hubs_framing() {
        let single = payload(&JsonFormat::default(), order());
        for framing in [JsonFraming::Lines, JsonFraming::Array] {
            let json = JsonFormat::default().with_framing(framing);
            assert_eq!(payload(&json, order()), single, "{framing:?}");
        }
    }

    /// A payload that fails to serialize is a record-level error.
    #[test]
    fn a_json_encoding_failure_is_record_level() {
        let err = written(&JsonFormat::default(), b"", Refused).unwrap_err();
        assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
        assert_eq!(err.reason(), "JSON encoding failed: refused");
    }

    #[test]
    fn an_encoder_debug_names_its_serializer() {
        let encoder = JsonFormat::default().encoder::<Owned<Refused>>().unwrap();
        assert_eq!(format!("{encoder:?}"), "JsonEncoder { backend: SerdeJson }");
    }

    #[cfg(feature = "simd-json")]
    #[test]
    fn a_cloned_encoder_keeps_its_serializer() {
        let encoder = JsonFormat::default()
            .with_simd_json()
            .encoder::<Owned<f64>>()
            .unwrap();
        let mut out = BytesMut::new();
        encoder.clone().encode(&record(1e300), &mut out).unwrap();
        assert_eq!(&out[..], b"1e300");
    }

    #[derive(Clone)]
    struct Refused;
    impl Serialize for Refused {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("refused"))
        }
    }

    /// A value written through `collect_str` whose `Display` fails.
    struct BrokenDisplay;
    impl fmt::Display for BrokenDisplay {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            Err(fmt::Error)
        }
    }
    impl Serialize for BrokenDisplay {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            s.collect_str(self)
        }
    }

    /// Each serializer panics on a `Display` that fails inside
    /// `collect_str`, as the type's `# Panics` section states.
    #[test]
    fn a_failing_display_in_collect_str_panics_under_each_serializer() {
        #[cfg_attr(not(feature = "simd-json"), expect(unused_mut))]
        let mut formats = vec![JsonFormat::default()];
        #[cfg(feature = "simd-json")]
        formats.push(JsonFormat::default().with_simd_json());
        for json in formats {
            let encode = std::panic::AssertUnwindSafe(|| written(&json, b"", BrokenDisplay));
            assert!(std::panic::catch_unwind(encode).is_err(), "{json:?}");
        }
    }

    #[cfg(feature = "simd-json")]
    mod simd {
        use super::*;
        use proptest::prelude::*;
        use std::collections::BTreeMap;

        /// Both serializers' payloads, serde_json first.
        fn both<T: Serialize + Send + Clone + 'static>(
            value: &T,
        ) -> (Result<Vec<u8>, SinkError>, Result<Vec<u8>, SinkError>) {
            (
                written(&JsonFormat::default(), b"", value.clone()),
                written(&JsonFormat::default().with_simd_json(), b"", value.clone()),
            )
        }

        #[test]
        fn the_encoder_takes_the_hubs_serializer() {
            let (serde, simd) = both(&1e300_f64);
            assert_eq!(serde.unwrap(), b"1e+300");
            assert_eq!(simd.unwrap(), b"1e300");
            let encoder = JsonFormat::default()
                .with_simd_json()
                .encoder::<Owned<f64>>()
                .unwrap();
            assert_eq!(format!("{encoder:?}"), "JsonEncoder { backend: SimdJson }");
        }

        /// A string drawn from any `char`, weighted toward the characters
        /// JSON escapes and the multi-byte ones beside them, and long enough
        /// to cross the 16- and 32-byte steps of the SIMD scan.
        fn escapable_string() -> impl Strategy<Value = String> {
            let special = proptest::sample::select(vec![
                '"', '\\', '\n', '\r', '\t', '\u{0}', '\u{1f}', '\u{7f}', '\u{2028}', 'é', '😀',
            ]);
            proptest::collection::vec(prop_oneof![any::<char>(), special], 0..200)
                .prop_map(String::from_iter)
        }

        #[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
        enum Kind {
            Unit,
            New(u8),
            Pair(i8, i8),
            Named { x: String },
        }

        #[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
        struct Mixed {
            i: i64,
            u: u64,
            wide: i128,
            uwide: u128,
            f: f64,
            g: f32,
            ok: bool,
            maybe: Option<u32>,
            list: Vec<i16>,
            by_name: BTreeMap<String, f64>,
            by_id: BTreeMap<i64, String>,
            kind: Kind,
        }

        fn finite_f64() -> impl Strategy<Value = f64> {
            use proptest::num::f64::{NEGATIVE, NORMAL, POSITIVE, SUBNORMAL, ZERO};
            POSITIVE | NEGATIVE | NORMAL | SUBNORMAL | ZERO
        }

        fn finite_f32() -> impl Strategy<Value = f32> {
            use proptest::num::f32::{NEGATIVE, NORMAL, POSITIVE, SUBNORMAL, ZERO};
            POSITIVE | NEGATIVE | NORMAL | SUBNORMAL | ZERO
        }

        fn mixed() -> impl Strategy<Value = Mixed> {
            let kind = prop_oneof![
                Just(Kind::Unit),
                any::<u8>().prop_map(Kind::New),
                any::<(i8, i8)>().prop_map(|(a, b)| Kind::Pair(a, b)),
                escapable_string().prop_map(|x| Kind::Named { x }),
            ];
            let numbers = (
                any::<i64>(),
                any::<u64>(),
                any::<i128>(),
                any::<u128>(),
                finite_f64(),
                finite_f32(),
            );
            let rest = (
                any::<bool>(),
                any::<Option<u32>>(),
                proptest::collection::vec(any::<i16>(), 0..8),
                proptest::collection::btree_map(escapable_string(), finite_f64(), 0..4),
                proptest::collection::btree_map(any::<i64>(), escapable_string(), 0..4),
                kind,
            );
            (numbers, rest).prop_map(
                |((i, u, wide, uwide, f, g), (ok, maybe, list, by_name, by_id, kind))| Mixed {
                    i,
                    u,
                    wide,
                    uwide,
                    f,
                    g,
                    ok,
                    maybe,
                    list,
                    by_name,
                    by_id,
                    kind,
                },
            )
        }

        proptest! {
            /// simd-json escapes every string byte for byte as serde_json does.
            #[test]
            fn simd_json_strings_match_serde_json_bytes(
                body in escapable_string(),
                lines in proptest::collection::vec(escapable_string(), 0..4),
                fields in proptest::collection::btree_map(escapable_string(), escapable_string(), 0..4),
            ) {
                let (serde, simd) = both(&(body, lines, fields));
                prop_assert_eq!(simd.unwrap(), serde.unwrap());
            }

            /// simd-json's payload decodes to the same record as serde_json's.
            #[test]
            fn simd_json_payload_decodes_to_the_same_record(value in mixed()) {
                let (serde, simd) = both(&value);
                let serde: Mixed = serde_json::from_slice(&serde.unwrap()).unwrap();
                let simd: Mixed = serde_json::from_slice(&simd.unwrap()).unwrap();
                prop_assert_eq!(simd, serde);
            }
        }

        /// simd-json widens an `f32` to `f64` and writes an exponent with no
        /// `+`; both serializers write a non-finite float as `null`.
        #[test]
        fn simd_json_writes_floats_in_its_own_form() {
            let (serde, simd) = both(&(1e300_f64, 0.1_f32, f64::NAN));
            assert_eq!(serde.unwrap(), b"[1e+300,0.1,null]");
            assert_eq!(simd.unwrap(), b"[1e300,0.10000000149011612,null]");
        }

        /// A sequence whose length is unknown until it ends is closed under
        /// both serializers when no element is written.
        #[test]
        fn simd_json_closes_an_empty_sequence_of_unknown_length() {
            #[derive(Clone)]
            struct Above(Vec<u8>);
            impl Serialize for Above {
                fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                    s.collect_seq(self.0.iter().filter(|&&n| n > 10))
                }
            }
            let (serde, simd) = both(&Above(vec![1, 2]));
            assert_eq!(serde.unwrap(), b"[]");
            assert_eq!(simd.unwrap(), b"[]");
        }

        /// simd-json fails a record whose map has a `bool`, float or `Some`
        /// key, each of which serde_json writes as a string.
        #[test]
        fn simd_json_fails_bool_float_and_some_map_keys() {
            #[derive(Clone)]
            struct FloatKeyed;
            impl Serialize for FloatKeyed {
                fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                    s.collect_map([(1.5_f64, 1_u8)])
                }
            }
            let cases = [
                both(&BTreeMap::from([(true, 1_u8)])),
                both(&FloatKeyed),
                both(&BTreeMap::from([(Some("a"), 1_u8)])),
            ];
            let written = [&br#"{"true":1}"#[..], br#"{"1.5":1}"#, br#"{"a":1}"#];
            for ((serde, simd), want) in cases.into_iter().zip(written) {
                assert_eq!(serde.unwrap(), want);
                let err = simd.unwrap_err();
                assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
                assert!(err.reason().starts_with("JSON encoding failed: "), "{err}");
            }
        }

        /// A `Serialize` error under simd-json is record-level and keeps the
        /// value's own message.
        #[test]
        fn simd_json_failure_is_record_level() {
            let err = both(&Refused).1.unwrap_err();
            assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
            assert!(err.reason().starts_with("JSON encoding failed: "), "{err}");
            assert!(err.reason().contains("refused"), "{err}");
        }

        /// simd-json writes a `RawValue` as an object holding serde_json's
        /// private marker key, and reports no error.
        #[cfg(feature = "raw-value")]
        #[test]
        fn simd_json_writes_a_raw_value_as_a_marker_object() {
            let raw = serde_json::value::RawValue::from_string(r#"{"x": 1}"#.into()).unwrap();
            let (serde, simd) = both(&raw);
            assert_eq!(serde.unwrap(), br#"{"x": 1}"#);
            assert_eq!(
                simd.unwrap(),
                br#"{"$serde_json::private::RawValue":"{\"x\": 1}"}"#
            );
        }
    }
}
