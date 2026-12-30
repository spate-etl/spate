//! Configuration and construction.
//!
//! A `csv: { ... }` or `tsv: { ... }` section of the pipeline YAML, such as
//! the `deserializer:` section, is handed here as an opaque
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
//! [`CsvFormat`] and [`TsvFormat`] read a section and hand out its
//! deserializers, its framer and its encoder. How a payload splits into records is set in
//! code, with [`CsvFormat::with_framing`], since it follows the producer and
//! the source the pipeline is built with.

use crate::deser::{CsvRowDeserializer, CsvSerdeDeserializer, DecoderCore};
use crate::encoder::CsvEncoder;
use crate::framer::Framer;
use crate::scan::{BOM, CsvSyntax, RecordCutter, Syntax, TsvSyntax, is_blank_byte};
use crate::ser::has_outer_blanks;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use spate_core::config::{ComponentConfig, ConfigError, ErrorPolicyWire, SectionPath};
use spate_core::deser::RecFamily;
use spate_core::error::ErrorPolicy;
use spate_core::framing::RecordFramer;
use std::sync::Arc;

const MARKER_BREAKS: &str = "must not hold the `delimiter`, a CR or a line feed";
const MARKER_QUOTE: &str = "must not hold the `quote`";
const MARKER_TRIMMED: &str = "must not start or end with a space or tab under `trim`";
const MARKER_DANGLING: &str = "must not end in an odd number of backslashes under `escapes`";
const MARKER_BOM: &str = "must not start with a byte-order mark";
const TRIM_BLANK: &str = "cannot be set with a space or tab `delimiter` or `quote`";

/// The CSV format's component type, and the key its section sits under.
pub(crate) const CSV: &str = "csv";
/// The TSV format's component type, and the key its section sits under.
pub(crate) const TSV: &str = "tsv";

/// How one payload splits into records, set with
/// [`CsvFormat::with_framing`] or [`TsvFormat::with_framing`].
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

/// The `csv:` section, under `deserializer:` or a sink's `encoder:`.
///
/// Every key has a default, so `csv: {}` is a complete section. Build one in
/// code from [`Default`] and set the fields you need.
///
/// Only reading uses `header`, `columns`, `ragged`, `lazy_quotes` and
/// `on_error`. [`CsvFormat::encoder`] refuses each of them away from its
/// default.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct CsvFormatConfig {
    /// The character between fields. It must be ASCII, and not the quote, CR or
    /// LF.
    pub delimiter: char,
    /// The character that quotes a field. It must be ASCII. With `none`, quotes
    /// are data.
    #[serde(deserialize_with = "char_or_none")]
    pub quote: Option<char>,
    /// A character that makes the next one data, inside quotes only. Set it to
    /// `\` for data with `\"`. Two quotes always mean one quote. It must be
    /// ASCII, and not the quote or the delimiter. It needs a `quote`.
    #[serde(deserialize_with = "char_or_none")]
    pub escape: Option<char>,
    /// The first record is a header. Reading only. See [Names and the
    /// header](https://spate.kainth.dev/docs/user/connectors/formats/csv#names-and-the-header).
    pub header: bool,
    /// The names of the columns, in order. A name cannot occur two times.
    /// Reading only.
    pub columns: Option<Vec<String>>,
    /// A field with this text, without quotes, is null. Put it in quotes in
    /// YAML, because YAML reads `NULL` as its own null. It cannot be empty, or
    /// contain the delimiter, the quote or a line ending.
    #[serde(deserialize_with = "text_or_none")]
    pub null_marker: Option<String>,
    /// What an empty field is. You can write `null` with or without quotes. See
    /// [Empty and null
    /// fields](https://spate.kainth.dev/docs/user/connectors/formats/csv#empty-and-null-fields).
    pub empty_as: CsvEmptyAs,
    /// A quoted field can contain a line feed. Set `false` to let the S3 source
    /// [split
    /// objects](https://spate.kainth.dev/docs/user/connectors/formats/csv#splitting-objects).
    pub quoted_newlines: bool,
    /// What to do with a record that has too few fields. `strict` makes it a
    /// bad record. `pad` makes the missing fields null. A record with too many
    /// fields is bad with both. The number of fields is not checked for a list,
    /// such as `Vec<String>`, or for a `CsvRow` if the format does not know the
    /// names of the columns. Reading only.
    pub ragged: CsvRagged,
    /// Removes the spaces and tabs around a field, outside its quotes. It
    /// cannot be used with a space or tab as the delimiter or the quote.
    pub trim: bool,
    /// A quote inside a field without quotes is data. With `false`, the record
    /// is bad. Reading only.
    pub lazy_quotes: bool,
    /// What to do with a bad record. Reading only. See
    /// [Delivery](https://spate.kainth.dev/docs/user/connectors/formats/csv#delivery).
    pub on_error: ErrorPolicyWire,
}

impl Default for CsvFormatConfig {
    fn default() -> Self {
        CsvFormatConfig {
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

/// The `tsv:` section, under `deserializer:` or a sink's `encoder:`.
///
/// Every key has a default, so `tsv: {}` is a complete section. Build one in
/// code from [`Default`] and set the fields you need.
///
/// Only reading uses `header`, `columns`, `ragged`, `escaped_newlines` and
/// `on_error`. [`TsvFormat::encoder`] refuses each of them away from its
/// default.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct TsvFormatConfig {
    /// The character between fields. It must be ASCII, and not a backslash, CR
    /// or LF.
    pub delimiter: char,
    /// Reads and writes [backslash
    /// escapes](https://spate.kainth.dev/docs/user/connectors/formats/csv#tsv-escapes).
    /// With `false`, a backslash is data.
    pub escapes: bool,
    /// A backslash before a line feed keeps the line feed in the field. With
    /// `false`, the record ends there. It needs `escapes: true`. Reading only.
    pub escaped_newlines: bool,
    /// The first record is a header. Reading only. See [Names and the
    /// header](https://spate.kainth.dev/docs/user/connectors/formats/csv#names-and-the-header).
    pub header: bool,
    /// The names of the columns, in order. A name cannot occur two times.
    /// Reading only.
    pub columns: Option<Vec<String>>,
    /// A field with this text, before its escapes are read, is null. Put it in
    /// quotes in YAML, because YAML reads `NULL` as its own null. It cannot be
    /// empty, or contain the delimiter or a line ending. With `escapes`, it
    /// also cannot end in an odd number of backslashes.
    #[serde(deserialize_with = "text_or_none")]
    pub null_marker: Option<String>,
    /// What an empty field is. You can write `null` with or without quotes. See
    /// [Empty and null
    /// fields](https://spate.kainth.dev/docs/user/connectors/formats/csv#empty-and-null-fields).
    pub empty_as: CsvEmptyAs,
    /// What to do with a record that has too few fields. `strict` makes it a
    /// bad record. `pad` makes the missing fields null. A record with too many
    /// fields is bad with both. The number of fields is not checked for a list,
    /// such as `Vec<String>`, or for a `CsvRow` if the format does not know the
    /// names of the columns. Reading only.
    pub ragged: CsvRagged,
    /// What to do with a bad record. Reading only. See
    /// [Delivery](https://spate.kainth.dev/docs/user/connectors/formats/csv#delivery).
    pub on_error: ErrorPolicyWire,
}

impl Default for TsvFormatConfig {
    fn default() -> Self {
        TsvFormatConfig {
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

/// Refuse a `null_marker` that some unquoted field could not equal: one
/// holding a byte that would end or change the field, or one the reader
/// strips at a record's start. The rule is the same for every column, so it
/// also refuses a few markers that one position could carry.
fn check_null_marker(at: &SectionPath, syntax: Syntax, m: &[u8]) -> Result<(), ConfigError> {
    let breaks = |delimiter: u8| {
        m.iter()
            .any(|&b| b == delimiter || b == b'\r' || b == b'\n')
    };
    let rule = match syntax {
        _ if m.starts_with(BOM) => Some(MARKER_BOM),
        Syntax::Csv(s) if breaks(s.delimiter) => Some(MARKER_BREAKS),
        Syntax::Csv(s) if s.quote.is_some_and(|q| m.contains(&q)) => Some(MARKER_QUOTE),
        Syntax::Csv(s) if s.trim && has_outer_blanks(m) => Some(MARKER_TRIMMED),
        Syntax::Tsv(s) if breaks(s.delimiter) => Some(MARKER_BREAKS),
        Syntax::Tsv(s)
            if s.escapes && m.iter().rev().take_while(|&&b| b == b'\\').count() % 2 == 1 =>
        {
            Some(MARKER_DANGLING)
        }
        Syntax::Csv(_) | Syntax::Tsv(_) => None,
    };
    match rule {
        Some(message) => Err(at.invalid("null_marker", message)),
        None => Ok(()),
    }
}

/// The config of kind `kind` in `section`, and the dialect `dialect` settles
/// from it, with each error at the section's path. A section that names a
/// store is refused, since neither format reads a remote system.
fn decode<C: DeserializeOwned>(
    section: &ComponentConfig,
    kind: &str,
    dialect: fn(&C, SectionPath) -> Result<Dialect, ConfigError>,
) -> Result<(C, Dialect), ConfigError> {
    let cfg: C = section.deserialize_kind(kind)?;
    section.refuse_store()?;
    let dialect = dialect(&cfg, section.path())?;
    Ok((cfg, dialect))
}

impl CsvFormatConfig {
    /// Deserialize and validate from the pipeline's opaque component section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section names a component other
    /// than `csv`, when it does not deserialize into this type, when it names
    /// a store, since the format reads no remote system, or when it breaks a
    /// rule [`validate`](Self::validate) checks. Every error starts
    /// at the section's [`path`](ComponentConfig::path), such as
    /// `deserializer.csv` or `sinks.out.encoder.csv`.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        decode(section, CSV, Self::dialect).map(|(cfg, _)| cfg)
    }

    /// Cross-field validation.
    ///
    /// # Errors
    ///
    /// When `delimiter`, `quote` or `escape` is not one ASCII character other
    /// than CR or LF, two of them are the same, `escape` is set without
    /// `quote`, `trim` is set with a space or tab delimiter or quote,
    /// or `columns` is empty or names a column twice.
    ///
    /// Also when `null_marker` is empty, starts with a UTF-8 byte-order mark,
    /// or holds the delimiter, the quote, a CR or a line feed, or when it
    /// starts or ends with a space or tab under `trim`.
    ///
    /// Each error starts at `csv`, as the config sits in no section.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.dialect(SectionPath::unplaced(CSV)).map(|_| ())
    }

    /// Validate at `at`, and settle the dialect.
    fn dialect(&self, at: SectionPath) -> Result<Dialect, ConfigError> {
        let syntax = self.syntax(&at)?;
        Dialect::new(
            CSV,
            at,
            Syntax::Csv(syntax),
            RecordKeys {
                null_marker: self.null_marker.as_ref(),
                columns: self.columns.as_ref(),
                empty_as: self.empty_as,
                ragged: self.ragged,
                header: self.header,
                on_error: self.on_error,
            },
        )
    }

    fn syntax(&self, at: &SectionPath) -> Result<CsvSyntax, ConfigError> {
        let delimiter = plain_byte(at, "delimiter", self.delimiter)?;
        let quote = self.quote.map(|c| plain_byte(at, "quote", c)).transpose()?;
        let escape = self
            .escape
            .map(|c| plain_byte(at, "escape", c))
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
        if self.trim && (is_blank_byte(delimiter) || quote.is_some_and(is_blank_byte)) {
            return Err(at.invalid("trim", TRIM_BLANK));
        }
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

impl TsvFormatConfig {
    /// Deserialize and validate from the pipeline's opaque component section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section names a component other
    /// than `tsv`, when it does not deserialize into this type, when it names
    /// a store, since the format reads no remote system, or when it breaks a
    /// rule [`validate`](Self::validate) checks. Every error starts
    /// at the section's [`path`](ComponentConfig::path), such as
    /// `deserializer.tsv` or `sinks.out.encoder.tsv`.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        decode(section, TSV, Self::dialect).map(|(cfg, _)| cfg)
    }

    /// Cross-field validation.
    ///
    /// # Errors
    ///
    /// When `delimiter` is not one ASCII character other than a backslash,
    /// CR or LF, `escaped_newlines` is set without `escapes`, or `columns` is
    /// empty or names a column twice.
    ///
    /// Also when `null_marker` is empty, starts with a UTF-8 byte-order mark,
    /// or holds the delimiter, a CR or a line feed, or when it ends in an odd
    /// number of backslashes under `escapes`.
    ///
    /// Each error starts at `tsv`, as the config sits in no section.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.dialect(SectionPath::unplaced(TSV)).map(|_| ())
    }

    /// Validate at `at`, and settle the dialect.
    fn dialect(&self, at: SectionPath) -> Result<Dialect, ConfigError> {
        let syntax = self.syntax(&at)?;
        Dialect::new(
            TSV,
            at,
            Syntax::Tsv(syntax),
            RecordKeys {
                null_marker: self.null_marker.as_ref(),
                columns: self.columns.as_ref(),
                empty_as: self.empty_as,
                ragged: self.ragged,
                header: self.header,
                on_error: self.on_error,
            },
        )
    }

    fn syntax(&self, at: &SectionPath) -> Result<TsvSyntax, ConfigError> {
        let delimiter = plain_byte(at, "delimiter", self.delimiter)?;
        if delimiter == b'\\' {
            return Err(at.invalid("delimiter", "cannot be a backslash"));
        }
        if self.escaped_newlines && !self.escapes {
            return Err(at.invalid("escaped_newlines", "needs `escapes: true`"));
        }
        Ok(TsvSyntax {
            delimiter,
            escapes: self.escapes,
            escaped_newlines: self.escaped_newlines,
        })
    }
}

/// The keys both sections share, which settle how a record's fields become
/// values.
struct RecordKeys<'a> {
    null_marker: Option<&'a String>,
    columns: Option<&'a Vec<String>>,
    empty_as: CsvEmptyAs,
    ragged: CsvRagged,
    header: bool,
    on_error: ErrorPolicyWire,
}

/// Everything a framer, a deserializer and an encoder read from one
/// section, settled once.
#[derive(Debug)]
pub(crate) struct Dialect {
    /// `csv` or `tsv`.
    pub(crate) component: &'static str,
    /// Where the section sits, which starts each error it refuses.
    pub(crate) at: SectionPath,
    pub(crate) syntax: Syntax,
    pub(crate) null: Option<Box<[u8]>>,
    pub(crate) empty_as: CsvEmptyAs,
    pub(crate) ragged: CsvRagged,
    pub(crate) header: bool,
    pub(crate) columns: Option<Arc<[Box<str>]>>,
    pub(crate) on_error: ErrorPolicy,
}

impl Dialect {
    /// Check the shared keys at `at`, and settle the dialect.
    fn new(
        component: &'static str,
        at: SectionPath,
        syntax: Syntax,
        keys: RecordKeys<'_>,
    ) -> Result<Dialect, ConfigError> {
        check_names(&at, keys.null_marker, keys.columns)?;
        if let Some(m) = keys.null_marker {
            check_null_marker(&at, syntax, m.as_bytes())?;
        }
        Ok(Dialect {
            component,
            at,
            syntax,
            null: keys.null_marker.map(|n| n.as_bytes().into()),
            empty_as: keys.empty_as,
            ragged: keys.ragged,
            header: keys.header,
            columns: keys
                .columns
                .map(|c| c.iter().map(|n| n.as_str().into()).collect()),
            on_error: keys.on_error.into(),
        })
    }

    /// The byte after which a stream can be framed from the middle: a line
    /// feed, when every line feed ends a record and no header depends on
    /// position.
    pub(crate) fn resync_delimiter(&self) -> Option<u8> {
        (RecordCutter::every_line_feed_ends_a_record(self.syntax) && !self.header).then_some(b'\n')
    }
}

/// What [`CsvFormat`] and [`TsvFormat`] each hold: one settled dialect, and
/// the framing their deserializers split payloads with.
#[derive(Clone, Debug)]
pub(crate) struct Hub {
    pub(crate) dialect: Arc<Dialect>,
    framing: CsvFraming,
}

impl Hub {
    fn new(dialect: Dialect) -> Hub {
        Hub {
            dialect: Arc::new(dialect),
            framing: CsvFraming::Single,
        }
    }

    fn with_framing(self, framing: CsvFraming) -> Hub {
        Hub { framing, ..self }
    }

    fn core(&self) -> DecoderCore {
        DecoderCore::new(Arc::clone(&self.dialect), self.framing)
    }
}

/// Declares a format type over a [`Hub`]: `$config` is its config and `$kind`
/// its component type. The parts it hands out
/// are the same for every section key, so both formats take their methods
/// from here.
macro_rules! format_hub {
    (
        $(#[$doc:meta])* $name:ident, $config:ident, $kind:ident,
        $own_read_only:literal, $example_out:literal
    ) => {
        $(#[$doc])*
        #[derive(Clone, Debug)]
        pub struct $name(pub(crate) Hub);

        impl $name {
            /// Build from a config built in code, with
            /// [`CsvFraming::Single`] framing.
            ///
            /// # Errors
            ///
            #[doc = concat!("As [`", stringify!($config), "::validate`].")]
            pub fn new(config: $config) -> Result<$name, ConfigError> {
                Ok($name(Hub::new(config.dialect(SectionPath::unplaced($kind))?)))
            }

            /// Build from a component section of the pipeline config, such as
            /// the `deserializer:` section, with [`CsvFraming::Single`]
            /// framing.
            ///
            /// # Errors
            ///
            #[doc = concat!("As [`", stringify!($config), "::from_component_config`].")]
            pub fn from_component_config(section: &ComponentConfig) -> Result<$name, ConfigError> {
                let (_, dialect) = decode(section, $kind, $config::dialect)?;
                Ok($name(Hub::new(dialect)))
            }

            /// Split each payload as `framing`. The default,
            /// [`CsvFraming::Single`], decodes each payload as one record.
            ///
            /// A source that frames one record per payload, such as an object
            /// source running a [`framer_factory`](Self::framer_factory)
            /// framer, has split the payload already. The deserializer then refuses
            /// [`CsvFraming::Document`] when the pipeline starts.
            #[must_use]
            pub fn with_framing(self, framing: CsvFraming) -> Self {
                $name(self.0.with_framing(framing))
            }

            /// A deserializer that decodes each record into your own
            /// `T: serde::de::DeserializeOwned`.
            #[must_use]
            pub fn serde_deserializer<T>(&self) -> CsvSerdeDeserializer<T>
            where
                T: DeserializeOwned + Send + 'static,
            {
                CsvSerdeDeserializer::new(self.0.core())
            }

            /// A deserializer that decodes each record into an untyped
            /// [`CsvRow`](crate::CsvRow).
            #[must_use]
            pub fn row_deserializer(&self) -> CsvRowDeserializer {
                CsvRowDeserializer::new(self.0.core())
            }

            /// A factory for a source that frames its own byte stream, such
            /// as the S3 source: each call opens a fresh framer that cuts a
            /// stream into records under this section's settings, so no
            /// state carries from one object to the next. Each record then
            /// decodes under [`CsvFraming::Single`].
            ///
            /// ```
            #[doc = concat!("use spate_csv::", stringify!($name), ";")]
            ///
            #[doc = concat!("let open = ", stringify!($name), "::default().framer_factory(64 << 20);")]
            /// let mut framer = open();
            /// framer.push(b"a,b\n\nc,d")?;
            /// framer.finish()?;
            /// assert_eq!(framer.pop(), Some(b"a,b\n".to_vec()));
            /// assert_eq!(framer.pop(), Some(b"c,d".to_vec()));
            /// assert_eq!(framer.pop(), None);
            /// # Ok::<(), std::io::Error>(())
            /// ```
            ///
            /// The framer's rules fix each record's index, which a source
            /// that checkpoints by index resumes from:
            ///
            /// - A line feed ends a record unless it sits inside a quoted CSV
            ///   field with `quoted_newlines: true`, or follows a TSV
            ///   backslash with `escaped_newlines: true`. A quote opens a
            ///   quoted field only as the field's first byte.
            /// - A UTF-8 byte-order mark at the start of any record is
            ///   skipped.
            /// - A record with no bytes before its line ending, after a
            ///   byte-order mark, is blank: it is skipped and takes no index.
            /// - With `header: true` the first record is the header. It takes
            ///   no index. A header that is malformed or not UTF-8 text fails
            ///   the stream, and so does one that differs from `columns` when
            ///   they are set.
            /// - An unterminated final record is a record.
            /// - Each record keeps its line ending, which the deserializer
            ///   reads as the record's own.
            /// - A record is at most `max_record_bytes` bytes, not counting
            ///   its line feed or the CR before it. A longer record fails the
            ///   framer with [`std::io::ErrorKind::InvalidData`].
            /// - With no header, and when every line feed ends a record, the
            ///   line feed is the resync byte, so a source can start framing
            ///   a stream after any line feed.
            pub fn framer_factory(
                &self,
                max_record_bytes: usize,
            ) -> impl Fn() -> Box<dyn RecordFramer> + Send + Sync + 'static {
                let dialect = Arc::clone(&self.0.dialect);
                move || Box::new(Framer::new(Arc::clone(&dialect), max_record_bytes))
            }

            /// A payload encoder that writes each record as one line under
            /// this section's rules, with no line feed, for a message sink.
            /// This section's serde deserializer reads each payload back.
            /// Framing does not apply to it.
            ///
            /// # Errors
            ///
            /// A key only reading uses set away from its default:
            #[doc = concat!("`header`, `columns`, `ragged`, `on_error`, and ", $own_read_only, ".")]
            /// The section reads the same whether it sits under a sink's
            /// `encoder:`, a `deserializer:`, or was built in code, so a
            /// dialect read with a header takes a second config to write.
            ///
            /// # Examples
            ///
            /// ```
            #[doc = concat!("use spate_csv::", stringify!($name), ";")]
            /// use spate_core::bytes::BytesMut;
            /// use spate_core::deser::Owned;
            /// use spate_core::sink::PayloadEncoder;
            ///
            #[doc = concat!("let mut encoder = ", stringify!($name), "::default().encoder::<Owned<(&str, Option<i64>)>>()?;")]
            /// # let record = spate_test::record(("a,b", None));
            /// let mut out = BytesMut::new();
            /// encoder.encode(&record, &mut out)?;
            #[doc = concat!("assert_eq!(&out[..], ", $example_out, ");")]
            /// # Ok::<(), Box<dyn std::error::Error>>(())
            /// ```
            pub fn encoder<F>(&self) -> Result<CsvEncoder<F>, ConfigError>
            where
                F: RecFamily,
                for<'b> F::Rec<'b>: Serialize,
            {
                CsvEncoder::new(&self.0.dialect)
            }
        }

        /// The format of the default config, with [`CsvFraming::Single`]
        /// framing.
        impl Default for $name {
            fn default() -> $name {
                $name::new($config::default()).expect("the default config validates")
            }
        }
    };
}

format_hub!(
    /// The CSV format, read from a `csv:` section: hands out the section's
    /// deserializers, its stream framer factory and its encoder.
    ///
    /// The parts it hands out read the same settings, so a pipeline declares
    /// its dialect once.
    ///
    /// ```
    /// use spate_csv::{CsvFormat, CsvFormatConfig, CsvFraming, CsvRow};
    /// use spate_core::deser::{Deserializer, Owned};
    ///
    /// let csv = CsvFormat::new(CsvFormatConfig::default())?.with_framing(CsvFraming::Document);
    /// let rows = csv.row_deserializer();
    /// # fn decodes_rows(_: &impl Deserializer<Owned<CsvRow>>) {}
    /// # decodes_rows(&rows);
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    CsvFormat,
    CsvFormatConfig,
    CSV,
    "`lazy_quotes`",
    "br#\"\"a,b\",\\N\"#"
);

format_hub!(
    /// The TSV format, read from a `tsv:` section: hands out the section's
    /// deserializers, its stream framer factory and its encoder, as [`CsvFormat`]
    /// does for CSV.
    TsvFormat,
    TsvFormatConfig,
    TSV,
    "`escaped_newlines`",
    "b\"a,b\\t\\\\N\""
);

#[cfg(test)]
mod tests {
    use super::*;
    use spate_test::component_config;

    fn csv(yaml: &str) -> Result<CsvFormatConfig, String> {
        CsvFormatConfig::from_component_config(&component_config(CSV, yaml))
            .map_err(|e| e.to_string())
    }

    fn tsv(yaml: &str) -> Result<TsvFormatConfig, String> {
        TsvFormatConfig::from_component_config(&component_config(TSV, yaml))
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
        assert_eq!(csv("{}\n").unwrap(), CsvFormatConfig::default());

        let t = tsv("delimiter: '|'\nescapes: false\nnull_marker: none\nempty_as: null\n").unwrap();
        assert_eq!(
            (t.delimiter, t.escapes, t.null_marker, t.empty_as),
            ('|', false, None, CsvEmptyAs::Null)
        );
        assert_eq!(tsv("{}\n").unwrap(), TsvFormatConfig::default());
    }

    /// The defaults the docs page states.
    #[test]
    fn the_defaults() {
        let c = CsvFormatConfig::default();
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
        let t = TsvFormatConfig::default();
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
                "csv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "delimiter: \"\\r\"\n",
                "csv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "delimiter: é\n",
                "csv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "quote: \"\\n\"\n",
                "csv.quote: must be one ASCII character other than CR or LF",
            ),
            (
                "escape: \"\\r\"\n",
                "csv.escape: must be one ASCII character other than CR or LF",
            ),
            ("quote: ','\n", "csv.quote: must differ from the delimiter"),
            ("quote: none\nescape: '\\'\n", "csv.escape: needs a quote"),
            (
                "escape: '\"'\n",
                "csv.escape: must differ from the quote; doubled quotes need no escape",
            ),
            (
                "escape: ','\n",
                "csv.escape: must differ from the delimiter",
            ),
            ("columns: []\n", "csv.columns: must not be empty"),
            ("null_marker: \"\"\n", "csv.null_marker: must not be empty"),
            ("columns: [a, b, a]\n", "csv.columns: names column 2 twice"),
        ];
        for (yaml, want) in cases {
            assert_eq!(csv(yaml).unwrap_err(), want, "{yaml}");
        }
        let rules = [
            ("delimiter: ' '\ntrim: true\n", "trim", TRIM_BLANK),
            ("delimiter: \"\\t\"\ntrim: true\n", "trim", TRIM_BLANK),
            ("quote: ' '\ntrim: true\n", "trim", TRIM_BLANK),
            ("quote: \"\\t\"\ntrim: true\n", "trim", TRIM_BLANK),
            ("null_marker: 'a,b'\n", "null_marker", MARKER_BREAKS),
            ("null_marker: \"a\\rb\"\n", "null_marker", MARKER_BREAKS),
            ("null_marker: \"a\\nb\"\n", "null_marker", MARKER_BREAKS),
            ("null_marker: 'a\"b'\n", "null_marker", MARKER_QUOTE),
            ("null_marker: '\"N'\n", "null_marker", MARKER_QUOTE),
            (
                "null_marker: ' N'\ntrim: true\n",
                "null_marker",
                MARKER_TRIMMED,
            ),
            (
                "null_marker: \"N\\t\"\ntrim: true\n",
                "null_marker",
                MARKER_TRIMMED,
            ),
            ("null_marker: \"\\uFEFFN\"\n", "null_marker", MARKER_BOM),
        ];
        for (yaml, key, rule) in rules {
            assert_eq!(
                csv(yaml).unwrap_err(),
                format!("csv.{key}: {rule}"),
                "{yaml}"
            );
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
            "quote: ' '\n",
            "quote: \"'\"\ntrim: true\n",
            "null_marker: 'a;b'\n",
            "null_marker: 'a\"b'\nquote: none\n",
            "null_marker: ' N'\n",
            "null_marker: \"N\\uFEFF\"\n",
        ] {
            csv(yaml).unwrap_or_else(|e| panic!("{yaml}: {e}"));
        }
    }

    /// A config built in code is refused as the same section in YAML is.
    #[test]
    fn a_code_built_config_meets_the_marker_rule() {
        let c = CsvFormatConfig {
            null_marker: Some("a,b".to_owned()),
            ..CsvFormatConfig::default()
        };
        assert_eq!(
            CsvFormat::new(c).unwrap_err().to_string(),
            format!("csv.null_marker: {MARKER_BREAKS}")
        );
    }

    /// One case per TSV validation arm.
    #[test]
    fn tsv_validation_refuses_each_bad_combination() {
        let cases = [
            ("delimiter: '\\'\n", "tsv.delimiter: cannot be a backslash"),
            (
                "delimiter: \"\\n\"\n",
                "tsv.delimiter: must be one ASCII character other than CR or LF",
            ),
            (
                "escapes: false\nescaped_newlines: true\n",
                "tsv.escaped_newlines: needs `escapes: true`",
            ),
            ("columns: [a, a]\n", "tsv.columns: names column 1 twice"),
            ("columns: []\n", "tsv.columns: must not be empty"),
            ("null_marker: \"\"\n", "tsv.null_marker: must not be empty"),
        ];
        for (yaml, want) in cases {
            assert_eq!(tsv(yaml).unwrap_err(), want, "{yaml}");
        }
        let rules = [
            ("null_marker: \"a\\tb\"\n", MARKER_BREAKS),
            ("null_marker: \"a\\rb\"\n", MARKER_BREAKS),
            ("null_marker: \"a\\nb\"\n", MARKER_BREAKS),
            ("null_marker: 'a,b'\ndelimiter: ','\n", MARKER_BREAKS),
            ("null_marker: \"\\uFEFFN\"\n", MARKER_BOM),
            ("null_marker: 'N\\'\n", MARKER_DANGLING),
            ("null_marker: 'N\\\\\\'\n", MARKER_DANGLING),
        ];
        for (yaml, rule) in rules {
            assert_eq!(
                tsv(yaml).unwrap_err(),
                format!("tsv.null_marker: {rule}"),
                "{yaml}"
            );
        }
        for yaml in [
            "escaped_newlines: true\n",
            "escapes: false\n",
            "null_marker: 'a,b'\n",
            "null_marker: 'a\"b'\n",
            "null_marker: 'N\\\\'\n",
            "null_marker: 'N\\'\nescapes: false\n",
        ] {
            tsv(yaml).unwrap_or_else(|e| panic!("{yaml}: {e}"));
        }
    }

    /// A section whose key names another format is refused, through the
    /// formats and the configs alike, before its body is read.
    #[test]
    fn a_section_naming_another_format_is_refused() {
        let refusal = |kind: &str, reader: &str| {
            format!(
                "{kind}: names `{kind}`, but the component reading it takes `{reader}`; name it `{reader}:`"
            )
        };
        for kind in [TSV, "json"] {
            let section = component_config(kind, "{}\n");
            let err = CsvFormat::from_component_config(&section).unwrap_err();
            assert_eq!(err.to_string(), refusal(kind, CSV));
            let err = CsvFormatConfig::from_component_config(&section).unwrap_err();
            assert_eq!(err.to_string(), refusal(kind, CSV));
        }
        let section = component_config(CSV, "{}\n");
        let err = TsvFormat::from_component_config(&section).unwrap_err();
        assert_eq!(err.to_string(), refusal(CSV, TSV));
        let err = TsvFormatConfig::from_component_config(&section).unwrap_err();
        assert_eq!(err.to_string(), refusal(CSV, TSV));
    }

    /// A section that names a store is refused at its `store` key, through
    /// the formats and the configs of each kind alike.
    #[test]
    fn a_section_naming_a_store_is_refused() {
        let refusal = |kind: &str| {
            format!(
                "{kind}.store: this component reaches no remote system and takes no store; \
                 remove `store:`"
            )
        };
        let csv = component_config(CSV, "{}\n").with_store_name("files");
        let err = CsvFormat::from_component_config(&csv).unwrap_err();
        assert_eq!(err.to_string(), refusal(CSV));
        let err = CsvFormatConfig::from_component_config(&csv).unwrap_err();
        assert_eq!(err.to_string(), refusal(CSV));
        let tsv = component_config(TSV, "{}\n").with_store_name("files");
        let err = TsvFormat::from_component_config(&tsv).unwrap_err();
        assert_eq!(err.to_string(), refusal(TSV));
        let err = TsvFormatConfig::from_component_config(&tsv).unwrap_err();
        assert_eq!(err.to_string(), refusal(TSV));
    }

    /// A section for another format that also names a store is refused for
    /// its kind, ahead of the store.
    #[test]
    fn a_section_naming_another_format_and_a_store_is_refused_for_its_kind() {
        let tsv = component_config(TSV, "{}\n").with_store_name("files");
        let err = CsvFormatConfig::from_component_config(&tsv).unwrap_err();
        assert_eq!(
            err.to_string(),
            "tsv: names `tsv`, but the component reading it takes `csv`; name it `csv:`"
        );
        let csv = component_config(CSV, "{}\n").with_store_name("files");
        let err = TsvFormatConfig::from_component_config(&csv).unwrap_err();
        assert_eq!(
            err.to_string(),
            "csv: names `csv`, but the component reading it takes `tsv`; name it `tsv:`"
        );
    }

    /// An error from a section in a pipeline config starts at that section's
    /// path, wherever the section sits.
    #[test]
    fn errors_start_at_the_sections_path() {
        use spate_core::config::PipelineConfig;
        use spate_core::pipeline::Pipeline;

        let head = "pipeline: { name: csv-paths, threads: 1, io_threads: 1 }\n\
                    admin: { listen: none }\nmetrics: { exporter: none }\n\
                    source: { memory: {} }\n";
        let config = |rest: &str| PipelineConfig::from_str(&format!("{head}{rest}")).unwrap();

        let cfg = config(
            "deserializer: { csv: { delimiter: \"\\n\" } }\n\
             sinks:\n  out:\n    memory: {}\n    encoder: { csv: { delimiter: \"\\n\" } }\n",
        );
        let deser = cfg.deserializer.clone().expect("a deserializer section");
        assert_eq!(
            CsvFormat::from_component_config(&deser)
                .unwrap_err()
                .to_string(),
            "deserializer.csv.delimiter: must be one ASCII character other than CR or LF"
        );
        let pipeline = Pipeline::from_config(cfg).unwrap();
        let encoder = pipeline
            .claim_encoder("out")
            .unwrap()
            .expect("an encoder block");
        assert_eq!(
            CsvFormat::from_component_config(encoder)
                .unwrap_err()
                .to_string(),
            "sinks.out.encoder.csv.delimiter: must be one ASCII character other than CR or LF"
        );

        let cfg = config(
            "sink:\n  memory: {}\n  encoder: { tsv: { escapes: false, escaped_newlines: true } }\n",
        );
        let pipeline = Pipeline::from_config(cfg).unwrap();
        let encoder = pipeline
            .claim_encoder("default")
            .unwrap()
            .expect("an encoder block");
        assert_eq!(
            TsvFormatConfig::from_component_config(encoder)
                .unwrap_err()
                .to_string(),
            "sink.encoder.tsv.escaped_newlines: needs `escapes: true`"
        );
    }

    /// A config built in code sits in no section, so its errors start at its
    /// component type, through `new` and `validate` alike.
    #[test]
    fn a_code_built_format_names_its_kind() {
        let csv = CsvFormatConfig {
            delimiter: '\n',
            ..CsvFormatConfig::default()
        };
        let want = "csv.delimiter: must be one ASCII character other than CR or LF";
        assert_eq!(csv.validate().unwrap_err().to_string(), want);
        assert_eq!(CsvFormat::new(csv).unwrap_err().to_string(), want);

        let tsv = TsvFormatConfig {
            escapes: false,
            escaped_newlines: true,
            ..TsvFormatConfig::default()
        };
        let want = "tsv.escaped_newlines: needs `escapes: true`";
        assert_eq!(tsv.validate().unwrap_err().to_string(), want);
        assert_eq!(TsvFormat::new(tsv).unwrap_err().to_string(), want);
    }

    /// Each format's `Default` is the format of its default config, which
    /// sits in no section.
    #[test]
    fn a_default_format_reads_the_default_config() {
        let csv = CsvFormat::default();
        let built = CsvFormat::new(CsvFormatConfig::default()).unwrap();
        assert_eq!(format!("{csv:?}"), format!("{built:?}"));
        assert_eq!(csv.0.dialect.at, SectionPath::unplaced(CSV));
        let tsv = TsvFormat::default();
        let built = TsvFormat::new(TsvFormatConfig::default()).unwrap();
        assert_eq!(format!("{tsv:?}"), format!("{built:?}"));
        assert_eq!(tsv.0.dialect.component, TSV);
    }

    /// A framer declares the resync byte only when every line feed ends a
    /// record and there is no header.
    #[test]
    fn the_resync_byte_follows_the_dialect() {
        let csv_with = |f: fn(&mut CsvFormatConfig)| {
            let mut c = CsvFormatConfig::default();
            f(&mut c);
            CsvFormat::new(c).unwrap().0.dialect.resync_delimiter()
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

    /// Feed `stream` through one framer `open` opens, and collect its records.
    fn frame_with(
        open: &dyn Fn() -> Box<dyn RecordFramer>,
        stream: &[u8],
    ) -> std::io::Result<Vec<Vec<u8>>> {
        let mut framer = open();
        framer.push(stream)?;
        framer.finish()?;
        Ok(std::iter::from_fn(|| framer.pop()).collect())
    }

    /// A CSV factory's framers read the hub's quote: under `quote: '\''` a
    /// line feed inside single quotes stays in the field.
    #[test]
    fn a_csv_factory_frames_under_the_hubs_dialect() {
        let stream = b"'a\nb',c\n";
        let single = CsvFormatConfig {
            quote: Some('\''),
            ..CsvFormatConfig::default()
        };
        let quoted = CsvFormat::new(single).unwrap().framer_factory(1 << 20);
        assert_eq!(frame_with(&quoted, stream).unwrap(), vec![stream.to_vec()]);
        let default = CsvFormat::default().framer_factory(1 << 20);
        assert_eq!(frame_with(&default, stream).unwrap().len(), 2);
    }

    /// A TSV factory's framers read the hub's escapes: under
    /// `escaped_newlines: true` a backslash keeps the line feed after it in
    /// the field.
    #[test]
    fn a_tsv_factory_frames_under_the_hubs_dialect() {
        let stream = b"a\\\nb\n";
        let escaped = TsvFormatConfig {
            escaped_newlines: true,
            ..TsvFormatConfig::default()
        };
        let kept = TsvFormat::new(escaped).unwrap().framer_factory(1 << 20);
        assert_eq!(frame_with(&kept, stream).unwrap(), vec![stream.to_vec()]);
        let default = TsvFormat::default().framer_factory(1 << 20);
        assert_eq!(frame_with(&default, stream).unwrap().len(), 2);
    }

    /// Each call opens a fresh framer on both hubs: a record one framer holds
    /// open does not reach the next, as one object's tail must not reach the
    /// next object.
    #[test]
    fn each_factory_opens_a_fresh_framer_per_call() {
        let factories: [Box<dyn Fn() -> Box<dyn RecordFramer>>; 2] = [
            Box::new(CsvFormat::default().framer_factory(1 << 20)),
            Box::new(TsvFormat::default().framer_factory(1 << 20)),
        ];
        for open in factories {
            let mut first = open();
            first.push(b"a\nb").unwrap();
            let mut second = open();
            second.push(b"c\n").unwrap();
            assert_eq!(second.pop(), Some(b"c\n".to_vec()));
            assert_eq!(second.pop(), None);
            assert_eq!(first.pop(), Some(b"a\n".to_vec()));
            assert_eq!(first.pop(), None);
        }
    }

    /// A TSV factory's framers hold a record to the cap it is handed.
    #[test]
    fn a_tsv_factory_bounds_a_record_at_max_record_bytes() {
        let at_4 = TsvFormat::default().framer_factory(4);
        assert_eq!(
            frame_with(&at_4, b"abcd\n").unwrap(),
            vec![b"abcd\n".to_vec()]
        );
        let err = frame_with(&at_4, b"abcde\n").unwrap_err();
        assert_eq!(
            err.to_string(),
            "a tsv record exceeds the configured max_record_bytes (4)"
        );
    }
}
