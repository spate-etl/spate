//! Configuration and construction.
//!
//! The `deserializer: { csv: { ... } }` and `deserializer: { tsv: { ... } }`
//! sections of the pipeline YAML are handed here as an opaque
//! [`ComponentConfig`]:
//!
//! ```yaml
//! deserializer:
//!   csv:
//!     delimiter: ","
//!     quote: "\""
//!     escape: none
//!     header: false
//!     columns: [ts, ip, asn]
//!     null_marker: "\\N"
//!     empty_as: "null"
//!     quoted_newlines: true
//!     ragged: strict
//!     trim: false
//!     lazy_quotes: false
//!     on_error: skip
//! ```
//!
//! How a payload splits into records is set in code, with
//! [`CsvDeserializerBuilder::with_framing`], since it follows the producer
//! and the source the pipeline is built with.

use crate::deser::{CsvRowDeserializer, CsvSerdeDeserializer, DecoderCore};
use crate::framer::{CsvFramer, Framer, TsvFramer};
use crate::scan::{CsvSyntax, RecordCutter, Syntax, TsvSyntax};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use spate_core::config::{ComponentConfig, ConfigError, ErrorPolicyWire, SectionPath};
use spate_core::error::ErrorPolicy;
use std::sync::Arc;

/// The CSV deserializer's component type, and the key its section sits
/// under.
pub(crate) const CSV: &str = "csv";
/// The TSV deserializer's component type, and the key its section sits
/// under.
pub(crate) const TSV: &str = "tsv";

/// How one payload splits into records, set with
/// [`CsvDeserializerBuilder::with_framing`] or
/// [`TsvDeserializerBuilder::with_framing`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CsvFraming {
    /// The whole payload is one record. One line ending at its end is the
    /// record's own; any other line ending that would end a record makes it
    /// malformed. An empty payload is a tombstone: zero records.
    #[default]
    Single,
    /// The payload holds many records, one per line, as a file does. Blank
    /// lines are skipped. With `header: true` the payload's first record is
    /// its header.
    Document,
}

/// What an unquoted empty field, or a null field, gives a record field
/// that is not an `Option`.
///
/// In YAML, `empty_as: null` and `empty_as: "null"` both name [`Null`](Self::Null).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CsvEmptyAs {
    /// An unquoted empty field is null: `None` into an `Option`, and a bad
    /// record into any other field. CSV's default.
    Null,
    /// The type's zero value: `0`, `false` or `""`, and `None` into an
    /// `Option`. A null field gives the same.
    Default,
    /// An unquoted empty field is the empty string: `""` into text, and a bad
    /// record into a number or `bool`. TSV's default.
    EmptyString,
}

impl<'de> Deserialize<'de> for CsvEmptyAs {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Name;
        impl serde::de::Visitor<'_> for Name {
            type Value = CsvEmptyAs;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("`null`, `default` or `empty_string`")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<CsvEmptyAs, E> {
                match v {
                    "null" => Ok(CsvEmptyAs::Null),
                    "default" => Ok(CsvEmptyAs::Default),
                    "empty_string" => Ok(CsvEmptyAs::EmptyString),
                    _ => Err(E::unknown_variant(v, &["null", "default", "empty_string"])),
                }
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<CsvEmptyAs, E> {
                Ok(CsvEmptyAs::Null)
            }
        }
        d.deserialize_any(Name)
    }
}

/// What a record with a different number of fields than expected does.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CsvRagged {
    /// The record is a bad record.
    #[default]
    Strict,
    /// Missing trailing fields are null. A record with more fields than
    /// expected is still a bad record.
    Pad,
}

/// The `deserializer: { csv: ... }` section.
///
/// Every key has a default, so `csv: {}` is a complete section. Build one in
/// code from [`Default`] and set the fields you need.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct CsvDeserializerConfig {
    /// The byte between fields. ASCII, and not the quote, the escape, CR or
    /// LF.
    pub delimiter: char,
    /// The byte that quotes a field, or `none` for no quoting. A quote is
    /// special only as a field's first byte. Inside a quoted field two quotes
    /// are one.
    #[serde(deserialize_with = "char_or_none")]
    pub quote: Option<char>,
    /// The byte that, inside a quoted field, takes the next byte as data,
    /// or `none`. Doubled quotes work either way.
    #[serde(deserialize_with = "char_or_none")]
    pub escape: Option<char>,
    /// The first record is a header and is not data.
    pub header: bool,
    /// The column names, by position. With them a struct field binds to the
    /// column of its name, and a header is checked against them.
    pub columns: Option<Vec<String>>,
    /// An unquoted field equal to this is null, or `none`. A quoted field is
    /// never null.
    #[serde(deserialize_with = "text_or_none")]
    pub null_marker: Option<String>,
    /// What an unquoted empty field is.
    pub empty_as: CsvEmptyAs,
    /// A quoted field may hold a line ending. With `false` every line feed
    /// ends a record, and an object source can split an object into byte
    /// ranges when `header` is also `false`.
    pub quoted_newlines: bool,
    /// What a record with a different number of fields than expected does.
    pub ragged: CsvRagged,
    /// Spaces and tabs around an unquoted field, and around a quoted one's
    /// quotes, are not part of it.
    pub trim: bool,
    /// A quote inside an unquoted field is data. With `false` it makes the
    /// record malformed.
    pub lazy_quotes: bool,
    /// What a bad record inside a payload does: `skip` drops and counts it,
    /// `fail` fails the payload.
    pub on_error: ErrorPolicyWire,
}

impl Default for CsvDeserializerConfig {
    fn default() -> Self {
        CsvDeserializerConfig {
            delimiter: ',',
            quote: Some('"'),
            escape: None,
            header: false,
            columns: None,
            null_marker: Some("\\N".to_owned()),
            empty_as: CsvEmptyAs::Null,
            quoted_newlines: true,
            ragged: CsvRagged::Strict,
            trim: false,
            lazy_quotes: false,
            on_error: ErrorPolicyWire::Skip,
        }
    }
}

/// The `deserializer: { tsv: ... }` section.
///
/// Every key has a default, so `tsv: {}` is a complete section. Build one in
/// code from [`Default`] and set the fields you need.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct TsvDeserializerConfig {
    /// The byte between fields. ASCII, and not a backslash, CR or LF.
    pub delimiter: char,
    /// A backslash starts an escape. With `false` every byte is data.
    pub escapes: bool,
    /// A backslash before a line feed keeps the line feed in the field. With
    /// `false` such a line feed ends the record.
    /// Needs `escapes`.
    pub escaped_newlines: bool,
    /// The first record is a header and is not data.
    pub header: bool,
    /// The column names, by position. With them a struct field binds to the
    /// column of its name, and a header is checked against them.
    pub columns: Option<Vec<String>>,
    /// A field equal to this, before its escapes are read, is null, or
    /// `none`.
    #[serde(deserialize_with = "text_or_none")]
    pub null_marker: Option<String>,
    /// What an empty field is.
    pub empty_as: CsvEmptyAs,
    /// What a record with a different number of fields than expected does.
    pub ragged: CsvRagged,
    /// What a bad record inside a payload does: `skip` drops and counts it,
    /// `fail` fails the payload.
    pub on_error: ErrorPolicyWire,
}

impl Default for TsvDeserializerConfig {
    fn default() -> Self {
        TsvDeserializerConfig {
            delimiter: '\t',
            escapes: true,
            escaped_newlines: false,
            header: false,
            columns: None,
            null_marker: Some("\\N".to_owned()),
            empty_as: CsvEmptyAs::EmptyString,
            ragged: CsvRagged::Strict,
            on_error: ErrorPolicyWire::Skip,
        }
    }
}

/// A one-character string, or `none`.
fn char_or_none<'de, D: Deserializer<'de>>(d: D) -> Result<Option<char>, D::Error> {
    let text = String::deserialize(d)?;
    if text == "none" {
        return Ok(None);
    }
    let mut chars = text.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) => Ok(Some(c)),
        _ => Err(serde::de::Error::custom("expected one character or `none`")),
    }
}

/// A string, or `none`.
fn text_or_none<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let text = String::deserialize(d)?;
    Ok((text != "none").then_some(text))
}

/// `c` as one ASCII byte that is not CR or LF.
fn plain_byte(at: &SectionPath, key: &str, c: char) -> Result<u8, ConfigError> {
    match u8::try_from(c) {
        Ok(b) if b.is_ascii() && b != b'\r' && b != b'\n' => Ok(b),
        _ => Err(at.invalid(key, "must be one ASCII character other than CR or LF")),
    }
}

/// Refuse an empty `null_marker`, which would read every empty field as null
/// ahead of `empty_as`, and an empty `columns` list or a repeated name in it.
/// An empty name is allowed, so a header with an unnamed column can match.
fn check_names(
    at: &SectionPath,
    null_marker: Option<&String>,
    columns: Option<&Vec<String>>,
) -> Result<(), ConfigError> {
    if null_marker.is_some_and(String::is_empty) {
        return Err(at.invalid("null_marker", "must not be empty"));
    }
    let Some(columns) = columns else {
        return Ok(());
    };
    if columns.is_empty() {
        return Err(at.invalid("columns", "must not be empty"));
    }
    for (i, name) in columns.iter().enumerate() {
        if columns[..i].contains(name) {
            return Err(at.invalid("columns", format!("names column {i} twice")));
        }
    }
    Ok(())
}

impl CsvDeserializerConfig {
    /// Deserialize and validate from the pipeline's opaque component section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section does not deserialize into
    /// this type, and as [`validate`](Self::validate).
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: CsvDeserializerConfig = section.deserialize_into()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Cross-field validation.
    ///
    /// # Errors
    ///
    /// When `delimiter`, `quote` or `escape` is not one ASCII character other
    /// than CR or LF, two of them are the same, `escape` is set without
    /// `quote`, `trim` is set with a space or tab delimiter, `null_marker` is
    /// empty, or `columns` is empty or names a column twice.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.syntax().map(|_| ())
    }

    fn syntax(&self) -> Result<CsvSyntax, ConfigError> {
        let at = SectionPath::deserializer(CSV);
        let delimiter = plain_byte(&at, "delimiter", self.delimiter)?;
        let quote = self
            .quote
            .map(|c| plain_byte(&at, "quote", c))
            .transpose()?;
        let escape = self
            .escape
            .map(|c| plain_byte(&at, "escape", c))
            .transpose()?;
        if quote == Some(delimiter) {
            return Err(at.invalid("quote", "must differ from the delimiter"));
        }
        if let Some(e) = escape {
            if quote.is_none() {
                return Err(at.invalid("escape", "needs a quote"));
            }
            if quote == Some(e) {
                return Err(at.invalid(
                    "escape",
                    "must differ from the quote; doubled quotes need no escape",
                ));
            }
            if e == delimiter {
                return Err(at.invalid("escape", "must differ from the delimiter"));
            }
        }
        if self.trim && (delimiter == b' ' || delimiter == b'\t') {
            return Err(at.invalid("trim", "cannot be set with a space or tab delimiter"));
        }
        check_names(&at, self.null_marker.as_ref(), self.columns.as_ref())?;
        Ok(CsvSyntax {
            delimiter,
            quote,
            escape,
            quoted_newlines: self.quoted_newlines,
            lazy_quotes: self.lazy_quotes,
            trim: self.trim,
        })
    }
}

impl TsvDeserializerConfig {
    /// Deserialize and validate from the pipeline's opaque component section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section does not deserialize into
    /// this type, and as [`validate`](Self::validate).
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: TsvDeserializerConfig = section.deserialize_into()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Cross-field validation.
    ///
    /// # Errors
    ///
    /// When `delimiter` is not one ASCII character other than a backslash,
    /// CR or LF, `escaped_newlines` is set without `escapes`, `null_marker` is
    /// empty, or `columns` is empty or names a column twice.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.syntax().map(|_| ())
    }

    fn syntax(&self) -> Result<TsvSyntax, ConfigError> {
        let at = SectionPath::deserializer(TSV);
        let delimiter = plain_byte(&at, "delimiter", self.delimiter)?;
        if delimiter == b'\\' {
            return Err(at.invalid("delimiter", "cannot be a backslash"));
        }
        if self.escaped_newlines && !self.escapes {
            return Err(at.invalid("escaped_newlines", "needs `escapes: true`"));
        }
        check_names(&at, self.null_marker.as_ref(), self.columns.as_ref())?;
        Ok(TsvSyntax {
            delimiter,
            escapes: self.escapes,
            escaped_newlines: self.escaped_newlines,
        })
    }
}

/// Everything a framer and a deserializer read from one section, settled
/// once.
#[derive(Debug)]
pub(crate) struct Dialect {
    /// `csv` or `tsv`.
    pub(crate) component: &'static str,
    pub(crate) syntax: Syntax,
    pub(crate) null: Option<Box<[u8]>>,
    pub(crate) empty_as: CsvEmptyAs,
    pub(crate) ragged: CsvRagged,
    pub(crate) header: bool,
    pub(crate) columns: Option<Arc<[Box<str>]>>,
    pub(crate) on_error: ErrorPolicy,
}

/// The null text as bytes, or none.
fn null_bytes(null: Option<&String>) -> Option<Box<[u8]>> {
    null.map(|n| n.as_bytes().into())
}

/// The column names, shared by every record that binds to them.
fn names(columns: Option<&Vec<String>>) -> Option<Arc<[Box<str>]>> {
    columns.map(|c| c.iter().map(|n| n.as_str().into()).collect())
}

impl Dialect {
    /// The byte after which a stream can be framed from the middle: a line
    /// feed, when every line feed ends a record and no header depends on
    /// position.
    pub(crate) fn resync_delimiter(&self) -> Option<u8> {
        (RecordCutter::every_line_feed_ends_a_record(self.syntax) && !self.header).then_some(b'\n')
    }
}

/// Builder produced from the `csv:` section; hands out the typed or the
/// untyped deserializer, and the stream framer.
#[derive(Clone, Debug)]
pub struct CsvDeserializerBuilder {
    pub(crate) dialect: Arc<Dialect>,
    framing: CsvFraming,
}

/// Builder produced from the `tsv:` section; hands out the typed or the
/// untyped deserializer, and the stream framer.
#[derive(Clone, Debug)]
pub struct TsvDeserializerBuilder {
    pub(crate) dialect: Arc<Dialect>,
    framing: CsvFraming,
}

impl CsvDeserializerBuilder {
    /// Build from a config, with [`CsvFraming::Single`] framing.
    ///
    /// # Errors
    ///
    /// As [`CsvDeserializerConfig::validate`].
    pub fn new(config: CsvDeserializerConfig) -> Result<CsvDeserializerBuilder, ConfigError> {
        let syntax = config.syntax()?;
        Ok(CsvDeserializerBuilder {
            dialect: Arc::new(Dialect {
                component: CSV,
                syntax: Syntax::Csv(syntax),
                null: null_bytes(config.null_marker.as_ref()),
                empty_as: config.empty_as,
                ragged: config.ragged,
                header: config.header,
                columns: names(config.columns.as_ref()),
                on_error: config.on_error.into(),
            }),
            framing: CsvFraming::Single,
        })
    }

    /// Build from the pipeline's `deserializer` component section.
    ///
    /// # Errors
    ///
    /// As [`CsvDeserializerConfig::from_component_config`].
    pub fn from_component_config(
        section: &ComponentConfig,
    ) -> Result<CsvDeserializerBuilder, ConfigError> {
        Self::new(CsvDeserializerConfig::from_component_config(section)?)
    }

    /// Split each payload as `framing`. The default, [`CsvFraming::Single`],
    /// decodes each payload as one record.
    ///
    /// A source that frames one record per payload, such as an object source
    /// running [`framer`](Self::framer), has split the payload already. The
    /// deserializer then refuses [`CsvFraming::Document`] when the pipeline
    /// starts.
    #[must_use]
    pub fn with_framing(mut self, framing: CsvFraming) -> Self {
        self.framing = framing;
        self
    }

    /// Decode each record into your own `T: serde::de::DeserializeOwned`.
    #[must_use]
    pub fn build_serde<T>(&self) -> CsvSerdeDeserializer<T>
    where
        T: DeserializeOwned + Send + 'static,
    {
        CsvSerdeDeserializer::new(DecoderCore::new(Arc::clone(&self.dialect), self.framing))
    }

    /// Decode each record into an untyped [`CsvRow`](crate::CsvRow).
    #[must_use]
    pub fn build_row(&self) -> CsvRowDeserializer {
        CsvRowDeserializer::new(DecoderCore::new(Arc::clone(&self.dialect), self.framing))
    }

    /// A framer that cuts a byte stream into records under this section's
    /// rules, each record at most `max_record_bytes` bytes before its line
    /// ending.
    #[must_use]
    pub fn framer(&self, max_record_bytes: usize) -> CsvFramer {
        CsvFramer(Framer::new(Arc::clone(&self.dialect), max_record_bytes))
    }
}

impl TsvDeserializerBuilder {
    /// Build from a config, with [`CsvFraming::Single`] framing.
    ///
    /// # Errors
    ///
    /// As [`TsvDeserializerConfig::validate`].
    pub fn new(config: TsvDeserializerConfig) -> Result<TsvDeserializerBuilder, ConfigError> {
        let syntax = config.syntax()?;
        Ok(TsvDeserializerBuilder {
            dialect: Arc::new(Dialect {
                component: TSV,
                syntax: Syntax::Tsv(syntax),
                null: null_bytes(config.null_marker.as_ref()),
                empty_as: config.empty_as,
                ragged: config.ragged,
                header: config.header,
                columns: names(config.columns.as_ref()),
                on_error: config.on_error.into(),
            }),
            framing: CsvFraming::Single,
        })
    }

    /// Build from the pipeline's `deserializer` component section.
    ///
    /// # Errors
    ///
    /// As [`TsvDeserializerConfig::from_component_config`].
    pub fn from_component_config(
        section: &ComponentConfig,
    ) -> Result<TsvDeserializerBuilder, ConfigError> {
        Self::new(TsvDeserializerConfig::from_component_config(section)?)
    }

    /// Split each payload as `framing`. The default, [`CsvFraming::Single`],
    /// decodes each payload as one record.
    ///
    /// A source that frames one record per payload, such as an object source
    /// running [`framer`](Self::framer), has split the payload already. The
    /// deserializer then refuses [`CsvFraming::Document`] when the pipeline
    /// starts.
    #[must_use]
    pub fn with_framing(mut self, framing: CsvFraming) -> Self {
        self.framing = framing;
        self
    }

    /// Decode each record into your own `T: serde::de::DeserializeOwned`.
    #[must_use]
    pub fn build_serde<T>(&self) -> CsvSerdeDeserializer<T>
    where
        T: DeserializeOwned + Send + 'static,
    {
        CsvSerdeDeserializer::new(DecoderCore::new(Arc::clone(&self.dialect), self.framing))
    }

    /// Decode each record into an untyped [`CsvRow`](crate::CsvRow).
    #[must_use]
    pub fn build_row(&self) -> CsvRowDeserializer {
        CsvRowDeserializer::new(DecoderCore::new(Arc::clone(&self.dialect), self.framing))
    }

    /// A framer that cuts a byte stream into records under this section's
    /// rules, each record at most `max_record_bytes` bytes before its line
    /// ending.
    #[must_use]
    pub fn framer(&self, max_record_bytes: usize) -> TsvFramer {
        TsvFramer(Framer::new(Arc::clone(&self.dialect), max_record_bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_test::component_config;

    fn csv(yaml: &str) -> Result<CsvDeserializerConfig, String> {
        CsvDeserializerConfig::from_component_config(&component_config(CSV, yaml))
            .map_err(|e| e.to_string())
    }

    fn tsv(yaml: &str) -> Result<TsvDeserializerConfig, String> {
        TsvDeserializerConfig::from_component_config(&component_config(TSV, yaml))
            .map_err(|e| e.to_string())
    }

    /// Every key parses, `none` turns off `quote`, `escape` and `null_marker`, and
    /// YAML `null` is `empty_as: null`.
    #[test]
    fn every_key_parses() {
        let c = csv(
            "delimiter: ';'\nquote: \"'\"\nescape: '\\'\nheader: true\ncolumns: [a, b]\n\
             null_marker: \"NULL\"\nempty_as: default\nquoted_newlines: false\nragged: pad\ntrim: true\n\
             lazy_quotes: true\non_error: fail\n",
        )
        .unwrap();
        assert_eq!(
            (
                c.delimiter,
                c.quote,
                c.escape,
                c.header,
                c.null_marker.as_deref()
            ),
            (';', Some('\''), Some('\\'), true, Some("NULL"))
        );
        assert_eq!(c.columns, Some(vec!["a".to_owned(), "b".to_owned()]));
        assert_eq!(
            (
                c.empty_as,
                c.quoted_newlines,
                c.ragged,
                c.trim,
                c.lazy_quotes,
                c.on_error
            ),
            (
                CsvEmptyAs::Default,
                false,
                CsvRagged::Pad,
                true,
                true,
                ErrorPolicyWire::Fail
            )
        );
        let off = csv("quote: none\nnull_marker: none\nempty_as: null\n").unwrap();
        assert_eq!(
            (off.quote, off.null_marker, off.empty_as),
            (None, None, CsvEmptyAs::Null)
        );
        assert_eq!(
            csv("empty_as: empty_string\n").unwrap().empty_as,
            CsvEmptyAs::EmptyString
        );
        assert_eq!(csv("{}\n").unwrap(), CsvDeserializerConfig::default());

        let t = tsv("delimiter: '|'\nescapes: false\nnull_marker: none\nempty_as: null\n").unwrap();
        assert_eq!(
            (t.delimiter, t.escapes, t.null_marker, t.empty_as),
            ('|', false, None, CsvEmptyAs::Null)
        );
        assert_eq!(tsv("{}\n").unwrap(), TsvDeserializerConfig::default());
    }

    /// The defaults the docs page states.
    #[test]
    fn the_defaults() {
        let c = CsvDeserializerConfig::default();
        assert_eq!(
            (
                c.delimiter,
                c.quote,
                c.escape,
                c.header,
                c.columns.clone(),
                c.null_marker.as_deref()
            ),
            (',', Some('"'), None, false, None, Some("\\N"))
        );
        assert_eq!(
            (
                c.empty_as,
                c.quoted_newlines,
                c.ragged,
                c.trim,
                c.lazy_quotes,
                c.on_error
            ),
            (
                CsvEmptyAs::Null,
                true,
                CsvRagged::Strict,
                false,
                false,
                ErrorPolicyWire::Skip
            )
        );
        let t = TsvDeserializerConfig::default();
        assert_eq!(
            (
                t.delimiter,
                t.escapes,
                t.escaped_newlines,
                t.header,
                t.null_marker.as_deref()
            ),
            ('\t', true, false, false, Some("\\N"))
        );
        assert_eq!(
            (t.empty_as, t.ragged, t.on_error, t.columns),
            (
                CsvEmptyAs::EmptyString,
                CsvRagged::Strict,
                ErrorPolicyWire::Skip,
                None
            )
        );
    }

    /// An unknown key is refused, and `framing` is one: framing is set in
    /// code.
    #[test]
    fn unknown_keys_and_framing_are_refused() {
        for yaml in ["framing: document\n", "delimeter: ','\n"] {
            let err = csv(yaml).unwrap_err();
            assert!(err.contains("unknown field"), "{err}");
            let err = tsv(yaml).unwrap_err();
            assert!(err.contains("unknown field"), "{err}");
        }
        assert!(
            csv("quote: ab\n")
                .unwrap_err()
                .contains("expected one character or `none`")
        );
        assert!(
            csv("empty_as: zero\n")
                .unwrap_err()
                .contains("unknown variant")
        );
    }

    /// `empty_as` reads YAML's null and the quoted word `null` as the same
    /// setting, and a refusal names the three it accepts.
    #[test]
    fn empty_as_reads_null_in_either_spelling() {
        for yaml in ["empty_as: null\n", "empty_as: \"null\"\n", "empty_as: ~\n"] {
            assert_eq!(tsv(yaml).unwrap().empty_as, CsvEmptyAs::Null, "{yaml}");
        }
        assert_eq!(
            tsv("empty_as: 3\n").unwrap_err(),
            "tsv.empty_as: invalid type: integer, expected `null`, `default` or `empty_string`"
        );
    }

    /// One case per CSV validation arm.
    #[test]
    fn csv_validation_refuses_each_bad_combination() {
        let cases = [
            (
                "delimiter: \"\\n\"\n",
                "deserializer.csv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "delimiter: \"\\r\"\n",
                "deserializer.csv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "delimiter: é\n",
                "deserializer.csv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "quote: \"\\n\"\n",
                "deserializer.csv.quote: must be one ASCII character other than CR or LF",
            ),
            (
                "escape: \"\\r\"\n",
                "deserializer.csv.escape: must be one ASCII character other than CR or LF",
            ),
            (
                "quote: ','\n",
                "deserializer.csv.quote: must differ from the delimiter",
            ),
            (
                "quote: none\nescape: '\\'\n",
                "deserializer.csv.escape: needs a quote",
            ),
            (
                "escape: '\"'\n",
                "deserializer.csv.escape: must differ from the quote; doubled quotes need no escape",
            ),
            (
                "escape: ','\n",
                "deserializer.csv.escape: must differ from the delimiter",
            ),
            (
                "delimiter: ' '\ntrim: true\n",
                "deserializer.csv.trim: cannot be set with a space or tab delimiter",
            ),
            (
                "delimiter: \"\\t\"\ntrim: true\n",
                "deserializer.csv.trim: cannot be set with a space or tab delimiter",
            ),
            (
                "columns: []\n",
                "deserializer.csv.columns: must not be empty",
            ),
            (
                "null_marker: \"\"\n",
                "deserializer.csv.null_marker: must not be empty",
            ),
            (
                "columns: [a, b, a]\n",
                "deserializer.csv.columns: names column 2 twice",
            ),
        ];
        for (yaml, want) in cases {
            assert_eq!(csv(yaml).unwrap_err(), want, "{yaml}");
        }
        // The same settings one step away from each refusal are accepted.
        for yaml in [
            "delimiter: ';'\nquote: \"'\"\n",
            "escape: '\\'\n",
            "delimiter: ' '\n",
            "trim: true\n",
            "columns: [a, b]\n",
            "columns: [a, \"\"]\n",
            "null_marker: \" \"\n",
            "quote: none\n",
        ] {
            csv(yaml).unwrap_or_else(|e| panic!("{yaml}: {e}"));
        }
    }

    /// One case per TSV validation arm.
    #[test]
    fn tsv_validation_refuses_each_bad_combination() {
        let cases = [
            (
                "delimiter: '\\'\n",
                "deserializer.tsv.delimiter: cannot be a backslash",
            ),
            (
                "delimiter: \"\\n\"\n",
                "deserializer.tsv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "escapes: false\nescaped_newlines: true\n",
                "deserializer.tsv.escaped_newlines: needs `escapes: true`",
            ),
            (
                "columns: [a, a]\n",
                "deserializer.tsv.columns: names column 1 twice",
            ),
            (
                "columns: []\n",
                "deserializer.tsv.columns: must not be empty",
            ),
            (
                "null_marker: \"\"\n",
                "deserializer.tsv.null_marker: must not be empty",
            ),
        ];
        for (yaml, want) in cases {
            assert_eq!(tsv(yaml).unwrap_err(), want, "{yaml}");
        }
        tsv("escaped_newlines: true\n").unwrap();
        tsv("escapes: false\n").unwrap();
    }

    /// A framer declares the resync byte only when every line feed ends a
    /// record and there is no header.
    #[test]
    fn the_resync_byte_follows_the_dialect() {
        let csv_with = |f: fn(&mut CsvDeserializerConfig)| {
            let mut c = CsvDeserializerConfig::default();
            f(&mut c);
            CsvDeserializerBuilder::new(c)
                .unwrap()
                .dialect
                .resync_delimiter()
        };
        assert_eq!(csv_with(|_| ()), None);
        assert_eq!(csv_with(|c| c.quoted_newlines = false), Some(b'\n'));
        assert_eq!(csv_with(|c| c.quote = None), Some(b'\n'));
        assert_eq!(
            csv_with(|c| {
                c.quote = None;
                c.header = true;
            }),
            None
        );
    }
}
