//! The field rules, end to end through the public builders: how each kind of
//! field decodes into each kind of target, under each setting that changes
//! it.

use serde::Deserialize;
use serde::de::DeserializeOwned;
use spate_core::config::ErrorPolicyWire;
use spate_core::deser::{Deserializer, Owned};
use spate_csv::{CsvDeserializerBuilder, CsvDeserializerConfig, CsvEmptyAs, CsvFraming, CsvRagged};
use spate_test::{EmitCollector, ack_ref, raw_payload};

fn config() -> CsvDeserializerConfig {
    let mut c = CsvDeserializerConfig::default();
    c.on_error = ErrorPolicyWire::Fail;
    c
}

/// Decode `bytes` as a `Document` payload, returning the records or the
/// failure's reason.
fn doc<T: DeserializeOwned + Send + 'static>(
    cfg: CsvDeserializerConfig,
    bytes: &[u8],
) -> Result<Vec<T>, String> {
    let mut d = CsvDeserializerBuilder::new(cfg)
        .expect("the config validates")
        .with_framing(CsvFraming::Document)
        .build_serde::<T>();
    run(&mut d, bytes)
}

/// Decode `bytes` as one record.
fn one<T: DeserializeOwned + Send + 'static>(
    cfg: CsvDeserializerConfig,
    bytes: &[u8],
) -> Result<T, String> {
    let mut d = CsvDeserializerBuilder::new(cfg)
        .expect("the config validates")
        .build_serde::<T>();
    let mut got = run(&mut d, bytes)?;
    assert_eq!(got.len(), 1, "one payload, one record");
    Ok(got.remove(0))
}

fn run<T: Send + 'static, D: Deserializer<Owned<T>>>(
    d: &mut D,
    bytes: &[u8],
) -> Result<Vec<T>, String> {
    let mut out = EmitCollector::new();
    d.deserialize(&raw_payload(bytes), &ack_ref(), &mut out)
        .map_err(|e| e.reason().to_owned())?;
    Ok(out.records.into_iter().map(|r| r.payload).collect())
}

fn with(f: impl FnOnce(&mut CsvDeserializerConfig)) -> CsvDeserializerConfig {
    let mut c = config();
    f(&mut c);
    c
}

/// Quoted delimiters, quoted line feeds, doubled quotes and CRLF.
#[test]
fn quoting_and_line_endings() {
    let got: Vec<(String, String)> =
        doc(config(), b"a,\"b,c\"\r\n\"d\ne\",\"f\"\"g\"\r\n").unwrap();
    assert_eq!(
        got,
        vec![("a".into(), "b,c".into()), ("d\ne".into(), "f\"g".into()),]
    );
}

/// A byte-order mark is skipped at the first record and at a later one.
#[test]
fn byte_order_marks() {
    let got: Vec<(String,)> = doc(config(), b"\xEF\xBB\xBFa\n\xEF\xBB\xBF\"b\"\n").unwrap();
    assert_eq!(got, vec![("a".into(),), ("b".into(),)]);
}

/// Blank lines are skipped; a line of spaces is a record.
#[test]
fn blank_and_whitespace_lines() {
    let got: Vec<(String,)> = doc(config(), b"a\n\n\r\n \n").unwrap();
    assert_eq!(got, vec![("a".into(),), (" ".into(),)]);
}

/// A short record is a bad record under `strict` and padded with nulls under
/// `pad`; a long record is a bad record under both.
#[test]
fn ragged_records() {
    let short = b"1\n";
    let err = doc::<(u32, Option<u32>)>(config(), short).unwrap_err();
    assert_eq!(
        err,
        "malformed: record 0, the record has a different number of fields than expected"
    );
    let pad = with(|c| c.ragged = CsvRagged::Pad);
    assert_eq!(
        doc::<(u32, Option<u32>)>(pad.clone(), short).unwrap(),
        vec![(1, None)]
    );
    assert!(doc::<(u32,)>(pad, b"1,2\n").is_err());
}

/// The first field of `bytes`, a record of two, decoded as `T`.
fn first<T: DeserializeOwned + Send + 'static>(
    cfg: CsvDeserializerConfig,
    bytes: &[u8],
) -> Result<T, String> {
    one::<(T, String)>(cfg, bytes).map(|(t, _)| t)
}

/// Every pairing of field kind and target under each `empty_as`. An
/// unquoted empty field and a quoted `""` are told apart. (A record of one
/// empty field is a blank line, so each case is a record of two.)
#[test]
fn empty_fields_under_each_empty_as() {
    use CsvEmptyAs::{Default, EmptyString, Null};
    let into_non_option =
        "malformed: column 0: an empty field into a field that is not an `Option`";
    let into_non_text = "malformed: column 0: an empty field into a field that is not text";
    let not_int = "malformed: column 0: the field is not an integer in the field type's range";
    let not_bool = "malformed: column 0: the field is not `true`, `false`, `1` or `0`";
    for empty_as in [Null, Default, EmptyString] {
        let cfg = with(|c| c.empty_as = empty_as);
        let opt = first::<Option<String>>(cfg.clone(), b",x");
        let opt_num = first::<Option<u32>>(cfg.clone(), b",x");
        let text = first::<String>(cfg.clone(), b",x");
        let num = first::<u32>(cfg.clone(), b",x");
        let flag = first::<bool>(cfg.clone(), b",x");
        match empty_as {
            Null => {
                assert_eq!(opt.unwrap(), None);
                assert_eq!(opt_num.unwrap(), None);
                assert_eq!(text.unwrap_err(), into_non_option);
                assert_eq!(num.unwrap_err(), into_non_option);
                assert_eq!(flag.unwrap_err(), into_non_option);
            }
            Default => {
                assert_eq!(opt.unwrap(), None);
                assert_eq!(opt_num.unwrap(), None);
                assert_eq!(text.unwrap(), "");
                assert_eq!(num.unwrap(), 0);
                assert!(!flag.unwrap());
            }
            _ => {
                assert_eq!(opt.unwrap(), Some(String::new()));
                assert_eq!(opt_num.unwrap_err(), into_non_text);
                assert_eq!(text.unwrap(), "");
                assert_eq!(num.unwrap_err(), into_non_text);
                assert_eq!(flag.unwrap_err(), into_non_text);
            }
        }
        // A quoted `""` is empty text under every setting.
        assert_eq!(
            first::<Option<String>>(cfg.clone(), b"\"\",x").unwrap(),
            Some(String::new())
        );
        assert_eq!(first::<String>(cfg.clone(), b"\"\",x").unwrap(), "");
        assert_eq!(first::<u32>(cfg.clone(), b"\"\",x").unwrap_err(), not_int);
        assert_eq!(first::<bool>(cfg, b"\"\",x").unwrap_err(), not_bool);
    }
}

/// An unquoted `\N` is null; quoted it is text. Into a field that is not an
/// `Option`, null follows `empty_as`.
#[test]
fn null_fields() {
    use CsvEmptyAs::{Default, EmptyString, Null};
    let null_into_non_option =
        "malformed: column 0: a null field into a field that is not an `Option`";
    for empty_as in [Null, Default, EmptyString] {
        let cfg = with(|c| c.empty_as = empty_as);
        assert_eq!(one::<Option<String>>(cfg.clone(), b"\\N").unwrap(), None);
        assert_eq!(one::<Option<u32>>(cfg.clone(), b"\\N").unwrap(), None);
        assert_eq!(one::<String>(cfg.clone(), b"\"\\N\"").unwrap(), "\\N");
        let text = one::<String>(cfg.clone(), b"\\N");
        let num = one::<u32>(cfg.clone(), b"\\N");
        let flag = one::<bool>(cfg, b"\\N");
        if empty_as == Default {
            assert_eq!(text.unwrap(), "");
            assert_eq!(num.unwrap(), 0);
            assert!(!flag.unwrap());
        } else {
            assert_eq!(text.unwrap_err(), null_into_non_option);
            assert_eq!(num.unwrap_err(), null_into_non_option);
            assert_eq!(flag.unwrap_err(), null_into_non_option);
        }
    }
    let off = with(|c| c.null_marker = None);
    assert_eq!(
        one::<Option<String>>(off, b"\\N").unwrap(),
        Some("\\N".into())
    );
    let custom = with(|c| c.null_marker = Some("NULL".into()));
    assert_eq!(
        one::<Option<String>>(custom.clone(), b"NULL").unwrap(),
        None
    );
    assert_eq!(
        one::<Option<String>>(custom, b"\\N").unwrap(),
        Some("\\N".into())
    );
}

/// A quote inside an unquoted field is malformed, unless `lazy_quotes`. Bytes
/// after a closing quote are malformed.
#[test]
fn bare_quotes_and_text_after_a_quote() {
    assert_eq!(
        one::<String>(config(), b"5\" screen").unwrap_err(),
        "malformed: column 0: a quote inside an unquoted field"
    );
    let lazy = with(|c| c.lazy_quotes = true);
    assert_eq!(one::<String>(lazy, b"5\" screen").unwrap(), "5\" screen");
    assert_eq!(
        one::<(String, String)>(config(), b"a,\"b\"c").unwrap_err(),
        "malformed: column 1: bytes follow a closing quote before the delimiter"
    );
}

/// `escape`, `quote: none` and `trim`.
#[test]
fn escape_no_quote_and_trim() {
    let escape = with(|c| c.escape = Some('\\'));
    assert_eq!(one::<String>(escape, b"\"a\\\"b\"").unwrap(), "a\"b");
    let none = with(|c| c.quote = None);
    assert_eq!(
        one::<(String, String)>(none, b"\"a,b\"").unwrap(),
        ("\"a".into(), "b\"".into())
    );
    let trim = with(|c| c.trim = true);
    assert_eq!(
        one::<(String, u32)>(trim, b" a , 7 ").unwrap(),
        ("a".into(), 7)
    );
    assert!(one::<(String, u32)>(config(), b"a, 7").is_err());
}

/// Bytes read through `deserialize_byte_buf`.
#[derive(Debug, PartialEq)]
struct Bytes(Vec<u8>);

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Bytes;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, v: &[u8]) -> Result<Bytes, E> {
                Ok(Bytes(v.to_vec()))
            }
        }
        d.deserialize_byte_buf(V)
    }
}

/// Bytes that are not UTF-8 are a bad record into text and accepted into
/// bytes.
#[test]
fn invalid_utf8() {
    assert_eq!(
        one::<String>(config(), b"\xFF").unwrap_err(),
        "malformed: column 0: the field is not UTF-8 text"
    );
    assert_eq!(one::<Bytes>(config(), b"\xFF").unwrap(), Bytes(vec![0xFF]));
}

/// An integer outside its type's range is a bad record, never truncated.
#[test]
fn an_integer_out_of_range() {
    assert_eq!(one::<u8>(config(), b"255").unwrap(), 255);
    assert_eq!(
        one::<u8>(config(), b"256").unwrap_err(),
        "malformed: column 0: the field is not an integer in the field type's range"
    );
    assert!(one::<i8>(config(), b"-129").is_err());
}

#[derive(Debug, Deserialize, PartialEq)]
struct Ev {
    ip: String,
    ts: u64,
}

/// A struct binds by position without names, and by name with `columns`
/// or a `Document` header.
#[test]
fn binding_by_position_and_by_name() {
    assert_eq!(
        one::<Ev>(config(), b"10.0.0.1,7").unwrap(),
        Ev {
            ip: "10.0.0.1".into(),
            ts: 7
        }
    );
    let named = with(|c| c.columns = Some(vec!["ts".into(), "ip".into()]));
    assert_eq!(
        one::<Ev>(named, b"7,10.0.0.1").unwrap(),
        Ev {
            ip: "10.0.0.1".into(),
            ts: 7
        }
    );
    let header = with(|c| c.header = true);
    assert_eq!(
        doc::<Ev>(header, b"ts,ip\n7,10.0.0.1\n").unwrap(),
        vec![Ev {
            ip: "10.0.0.1".into(),
            ts: 7
        }]
    );
}

/// A `char` field is one character, and a longer field is refused.
#[test]
fn a_char_field_is_one_character() {
    assert_eq!(first::<char>(config(), b"x,y"), Ok('x'));
    assert_eq!(
        first::<char>(config(), b"xy,y"),
        Err("malformed: column 0: the field is not one character".to_owned())
    );
}

/// The size hints serde reads, before each element of a sequence and each
/// key of a map.
#[derive(Debug, PartialEq)]
struct Hints(Vec<Option<usize>>);

impl<'de> Deserialize<'de> for Hints {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Hints;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a record")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Hints, A::Error> {
                let mut hints = vec![seq.size_hint()];
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                    hints.push(seq.size_hint());
                }
                Ok(Hints(hints))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Hints, A::Error> {
                let mut hints = vec![map.size_hint()];
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {
                    hints.push(map.size_hint());
                }
                Ok(Hints(hints))
            }
        }
        d.deserialize_any(V)
    }
}

/// A record tells serde how many fields are left, by position and by name,
/// so a `Vec` or map target sizes itself once.
#[test]
fn a_record_hints_the_fields_left() {
    let left = Hints(vec![Some(3), Some(2), Some(1), Some(0)]);
    assert_eq!(one::<Hints>(config(), b"a,b,c"), Ok(Hints(left.0.clone())));
    let named = with(|c| c.columns = Some(vec!["x".into(), "y".into(), "z".into()]));
    assert_eq!(one::<Hints>(named, b"a,b,c"), Ok(left));
}

#[derive(Debug, Deserialize, PartialEq)]
enum Level {
    Low,
    High,
}

/// An enum field reads a unit variant by its name, and any other text is a
/// bad record.
#[test]
fn an_enum_field_reads_a_unit_variant_by_name() {
    assert_eq!(first::<Level>(config(), b"High,x"), Ok(Level::High));
    assert_eq!(first::<Level>(config(), b"Low,x"), Ok(Level::Low));
    assert_eq!(
        first::<Level>(config(), b"Mid,x"),
        Err("malformed: column 0: the field does not match the record type".to_owned())
    );
}

/// A `bool` field reads `true`, `false`, `1` and `0`, and no other spelling.
#[test]
fn a_bool_field_reads_four_spellings() {
    for (text, want) in [("true", true), ("1", true), ("false", false), ("0", false)] {
        let record = format!("{text},x");
        assert_eq!(
            first::<bool>(config(), record.as_bytes()),
            Ok(want),
            "{text}"
        );
    }
    for text in ["TRUE", "yes", "2", " true"] {
        let record = format!("{text},x");
        assert_eq!(
            first::<bool>(config(), record.as_bytes()),
            Err("malformed: column 0: the field is not `true`, `false`, `1` or `0`".to_owned()),
            "{text}"
        );
    }
}

/// Inside quotes, with `quoted_newlines: true`, an escaped line feed is data
/// like any other line feed there.
#[test]
fn an_escaped_line_feed_in_quotes_is_data() {
    let mut cfg = config();
    cfg.escape = Some('\\');
    assert_eq!(
        doc::<(String, String)>(cfg, b"\"a\\\nb\",c\nd,e\n"),
        Ok(vec![
            ("a\nb".to_owned(), "c".to_owned()),
            ("d".to_owned(), "e".to_owned())
        ])
    );
}
