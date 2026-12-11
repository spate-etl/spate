//! Configuration and the format hub.
//!
//! The `json: { ... }` section of the pipeline YAML is handed here as an
//! opaque [`ComponentConfig`](spate_core::config::ComponentConfig):
//!
//! ```yaml
//! deserializer:
//!   json:
//!     on_error: skip               # skip | fail
//!     reject_duplicate_keys: false
//! ```
//!
//! [`JsonFormat`] is built from that section, from a sink's `encoder: { json:
//! ... }` block, from a [`JsonFormatConfig`] made in code, or from its
//! [`Default`], and hands out each part of the format: the typed and the
//! untyped deserializer, the stream framer factory and the encoder.
//!
//! How a payload splits into documents is set in code, with
//! [`JsonFormat::with_framing`], since it follows the producer's format and
//! the source the pipeline is built with.

use crate::backend::Backend;
use crate::deser::{DecoderCore, JsonSerdeDeserializer, JsonValueDeserializer};
use crate::encoder::JsonEncoder;
use crate::framing::JsonLinesFramer;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use spate_core::config::{ComponentConfig, ConfigError, ErrorPolicyWire, SectionPath};
use spate_core::deser::RecFamily;
use spate_core::framing::RecordFramer;

/// How one payload is split into JSON documents, set with
/// [`JsonFormat::with_framing`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum JsonFraming {
    /// The whole payload is one JSON document → one record. An empty or
    /// whitespace-only payload is a tombstone (zero records).
    #[default]
    Single,
    /// Newline-delimited JSON (JSON Lines): one JSON value per `\n`-separated
    /// line → one record per line, with per-line error isolation under
    /// `on_error: skip`.
    Lines,
    /// A top-level JSON array → one record per element, decoded in one pass.
    /// One bad element decides the whole array under
    /// [`on_error`](JsonFormatConfig::on_error).
    Array,
}

/// The `json: ...` section.
///
/// Every key has a default, so `json: {}` is a complete section. Build one in
/// code from [`Default`] and set the fields you need.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct JsonFormatConfig {
    /// What a document that does not parse or match the target type does.
    ///
    /// Only reading uses it. [`JsonFormat::encoder`] refuses a value other
    /// than `skip`.
    ///
    /// `skip`, the default, drops the record and continues. A chain built with
    /// `with_metrics` counts it in
    /// `spate_json_deser_records_dropped_total{reason}`. Under
    /// [`JsonFraming::Array`] one bad element drops the whole array.
    ///
    /// `fail` returns a decode error on the first bad record. The chain's
    /// deserializer [`ErrorPolicy`](spate_core::ErrorPolicy) then decides it:
    /// `Fail` stops the pipeline and the batch replays under at-least-once,
    /// and `Skip`, the chain's default, drops the whole payload. Under `Lines`
    /// and `Array` a payload fails whole, and none of its records is emitted.
    pub on_error: ErrorPolicyWire,
    /// Reject (rather than silently last-value-wins) any JSON object with a
    /// duplicate key, at any depth. Off by default; enabling it parses each
    /// document a second time for the structural check.
    ///
    /// Only reading uses it. [`JsonFormat::encoder`] refuses `true`.
    pub reject_duplicate_keys: bool,
}

impl Default for JsonFormatConfig {
    fn default() -> Self {
        JsonFormatConfig {
            on_error: ErrorPolicyWire::Skip,
            reject_duplicate_keys: false,
        }
    }
}

impl JsonFormatConfig {
    /// Deserialize and validate from the pipeline's opaque component section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] at the section's path when the section
    /// names a component other than `json`, or when its body does not
    /// deserialize into this type. Then at the section's `store` key when the
    /// section names a store, since the format reads no remote system.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: JsonFormatConfig = section.deserialize_kind(COMPONENT_TYPE)?;
        section.refuse_store()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Cross-field validation. It refuses nothing, because no key's values
    /// depend on another's.
    ///
    /// # Errors
    ///
    /// None.
    pub fn validate(&self) -> Result<(), ConfigError> {
        Ok(())
    }
}

/// The format's component type, and the key its section sits under.
pub(crate) const COMPONENT_TYPE: &str = "json";

/// The JSON format: hands out its typed and untyped deserializers, its
/// stream framer factory and its encoder, all under one config.
///
/// ```
/// use serde::Deserialize;
/// use spate_json::{JsonFormat, JsonFormatConfig, JsonFraming};
///
/// #[derive(Deserialize)]
/// struct Event {
///     id: u64,
/// }
///
/// let json = JsonFormat::new(JsonFormatConfig::default())?;
/// let events = json.clone().with_framing(JsonFraming::Lines).serde_deserializer::<Event>();
/// let framers = json.framer_factory(1 << 20);
/// # let _ = (events, framers);
/// # Ok::<(), spate_core::config::ConfigError>(())
/// ```
#[derive(Clone, Debug)]
pub struct JsonFormat {
    config: JsonFormatConfig,
    framing: JsonFraming,
    backend: Backend,
    /// The path of the section this hub was built from, which its refusals
    /// name. `None` for a hub built in code, whose refusals name `json`.
    section: Option<SectionPath>,
}

/// Where a refusal from a hub's part starts: the section the hub was built
/// from, or `json` for a hub built in code.
pub(crate) fn refusal_path(section: Option<&SectionPath>) -> SectionPath {
    section
        .cloned()
        .unwrap_or_else(|| SectionPath::unplaced(COMPONENT_TYPE))
}

impl JsonFormat {
    /// Build from a config, with [`JsonFraming::Single`] framing.
    ///
    /// # Errors
    ///
    /// As [`JsonFormatConfig::validate`].
    pub fn new(config: JsonFormatConfig) -> Result<JsonFormat, ConfigError> {
        config.validate()?;
        Ok(JsonFormat::from_valid(config))
    }

    /// Build from the pipeline's `json` component section, such as the
    /// `deserializer:` section. Refusals name the section's path.
    ///
    /// # Errors
    ///
    /// As [`JsonFormatConfig::from_component_config`].
    pub fn from_component_config(section: &ComponentConfig) -> Result<JsonFormat, ConfigError> {
        let mut json = JsonFormat::new(JsonFormatConfig::from_component_config(section)?)?;
        json.section = Some(section.path());
        Ok(json)
    }

    fn from_valid(config: JsonFormatConfig) -> JsonFormat {
        JsonFormat {
            config,
            framing: JsonFraming::Single,
            backend: Backend::SerdeJson,
            section: None,
        }
    }

    /// Split each payload as `framing`. The default, [`JsonFraming::Single`],
    /// decodes each payload as one document.
    ///
    /// A source that frames one record per payload, such as an S3 source
    /// running a [`framer_factory`](Self::framer_factory) framer, has split
    /// the payload already. The
    /// deserializer then refuses any framing but `Single` when the pipeline
    /// starts.
    #[must_use]
    pub fn with_framing(mut self, framing: JsonFraming) -> Self {
        self.framing = framing;
        self
    }

    /// Decode and encode with `simd-json`, which chooses its SIMD code at run
    /// time from the CPU's features. Each deserializer and encoder this hub
    /// hands out after the call uses it; any other keeps `serde_json`.
    ///
    /// It decodes faster on documents carrying long strings and slower on
    /// number-heavy ones, by an amount that depends on the CPU. Its string
    /// escaping scans 16 or 32 bytes per step, so it encodes records carrying
    /// long text in fewer instructions than `serde_json`, and records of short
    /// strings and numbers in more. The JSON connector guide's Backends section
    /// gives the measured figures.
    ///
    /// It accepts the same documents as `serde_json` and decodes them to the
    /// same values, with these differences:
    ///
    /// - An integer literal outside the `i64`/`u64` range is refused, where
    ///   `serde_json` reads it as an `f64`, and `-0` decodes as `0`.
    /// - Nesting is limited to 1024 levels, where `serde_json` stops at 128.
    ///   With `reject_duplicate_keys` on, the guard runs on `serde_json` first
    ///   and its limit applies.
    /// - `serde_json`'s `arbitrary_precision`, `raw_value` and
    ///   `float_roundtrip` features have no effect on this parser.
    /// - A refused document's error gives a character index for a syntax
    ///   error and no position for a document that does not match the record
    ///   type, where `serde_json` gives a line and column.
    ///
    /// It writes valid JSON that decodes to the same Rust value, with these
    /// differences:
    ///
    /// - An `f32` is written as the `f64` it widens to, so `0.1_f32` becomes
    ///   `0.10000000149011612`. An exponent carries no `+`: `1e300`.
    /// - A map key that is a `bool`, an `f32`, an `f64` or a `Some` fails
    ///   the record.
    /// - `serde_json::value::RawValue`, and `serde_json::Number` when
    ///   `serde_json`'s `arbitrary_precision` feature is on anywhere in the
    ///   build, are written as an object holding a private marker key, with
    ///   no error. A record type that holds either is encoded by a hub that
    ///   keeps `serde_json`.
    /// - A serialization error carries `simd-json`'s message.
    #[cfg(feature = "simd-json")]
    #[must_use]
    pub fn with_simd_json(mut self) -> Self {
        self.backend = Backend::SimdJson;
        self
    }

    /// Decode each document into your own `T: serde::de::DeserializeOwned`.
    #[must_use]
    pub fn serde_deserializer<T>(&self) -> JsonSerdeDeserializer<T>
    where
        T: DeserializeOwned + Send + 'static,
    {
        JsonSerdeDeserializer::new(self.core())
    }

    /// Decode each document into a dynamically-typed [`serde_json::Value`].
    #[must_use]
    pub fn value_deserializer(&self) -> JsonValueDeserializer {
        JsonValueDeserializer::new(self.core())
    }

    /// A factory for a source that frames its own byte stream, such as the S3
    /// source: each call opens a fresh framer that cuts a stream into JSON
    /// Lines records, so no state carries from one object to the next. Each
    /// record then decodes under [`JsonFraming::Single`].
    ///
    /// ```
    /// use spate_json::JsonFormat;
    ///
    /// let open = JsonFormat::default().framer_factory(64 << 20);
    /// let mut framer = open();
    /// framer.push(b"{\"id\":1}\r\n\n{\"id\":2}")?;
    /// framer.finish()?;
    /// assert_eq!(framer.pop(), Some(br#"{"id":1}"#.to_vec()));
    /// assert_eq!(framer.pop(), Some(br#"{"id":2}"#.to_vec()));
    /// assert_eq!(framer.pop(), None);
    /// # Ok::<(), std::io::Error>(())
    /// ```
    ///
    /// The framer knows nothing about JSON beyond the newline convention JSON
    /// Lines guarantees: a JSON document never holds an unescaped newline, so
    /// every `\n` ends a record. Its rules fix each record's index, which a
    /// source that checkpoints by index resumes from:
    ///
    /// - Records split on `\n`. Exactly one trailing `\r` is stripped;
    ///   nothing else is trimmed.
    /// - A line that is empty or all ASCII whitespace is skipped and takes no
    ///   record index.
    /// - An unterminated final line is a record.
    /// - Every line, blank or not, is held to `max_record_bytes` after its one
    ///   trailing `\r` is stripped. A longer line fails the framer with
    ///   [`std::io::ErrorKind::InvalidData`].
    /// - `\n` is the resync byte, so a source can start framing a stream
    ///   after any line feed.
    pub fn framer_factory(
        &self,
        max_record_bytes: usize,
    ) -> impl Fn() -> Box<dyn RecordFramer> + Send + Sync + 'static {
        move || Box::new(JsonLinesFramer::new(max_record_bytes))
    }

    /// An encoder that writes each record as one JSON document, for a message
    /// sink, with this hub's serializer. The hub's framing does not apply: a
    /// payload is always one document.
    ///
    /// ```
    /// use serde::Serialize;
    /// use spate_core::deser::Owned;
    /// use spate_json::JsonFormat;
    ///
    /// #[derive(Serialize)]
    /// struct Order {
    ///     id: String,
    /// }
    ///
    /// let encoder = JsonFormat::default().encoder::<Owned<Order>>()?;
    /// # let _ = encoder;
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] at `<path>.on_error` when `on_error` is not
    /// `skip`, or else at `<path>.reject_duplicate_keys` when that key is
    /// `true`. Only reading uses either key. `<path>` is the section the hub
    /// was built from, or `json` for a hub built in code.
    pub fn encoder<F>(&self) -> Result<JsonEncoder<F>, ConfigError>
    where
        F: RecFamily,
        for<'b> F::Rec<'b>: Serialize,
    {
        let at = || refusal_path(self.section.as_ref());
        if self.config.on_error != ErrorPolicyWire::Skip {
            return Err(at().read_only("on_error"));
        }
        if self.config.reject_duplicate_keys {
            return Err(at().read_only("reject_duplicate_keys"));
        }
        Ok(JsonEncoder::new(self.backend))
    }

    fn core(&self) -> DecoderCore {
        DecoderCore {
            framing: self.framing,
            on_error: self.config.on_error.into(),
            reject_duplicate_keys: self.config.reject_duplicate_keys,
            backend: self.backend,
            section: self.section.clone(),
            metrics: None,
        }
    }
}

/// A hub over [`JsonFormatConfig::default`], which `validate` accepts.
impl Default for JsonFormat {
    fn default() -> Self {
        JsonFormat::from_valid(JsonFormatConfig::default())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use spate_core::config::{ComponentConfig, PipelineConfig, YamlValue};
    use spate_core::deser::Owned;
    use spate_core::framing::RecordFramer;
    use spate_core::pipeline::Pipeline;

    fn component(yaml: &str) -> ComponentConfig {
        spate_test::component_config("json", yaml)
    }

    fn config(yaml: &str) -> Result<JsonFormatConfig, ConfigError> {
        JsonFormatConfig::from_component_config(&component(yaml))
    }

    fn format(yaml: &str) -> JsonFormat {
        JsonFormat::from_component_config(&component(yaml)).unwrap()
    }

    /// The `encoder:` block `<kind>: <body>` of the sink `out`, as the
    /// pipeline hands it to the code that claims it, at
    /// `sinks.out.encoder.<kind>`. `body` is flow YAML, such as `{}`.
    pub(crate) fn claimed_encoder(kind: &str, body: &str) -> ComponentConfig {
        let yaml = format!(
            "pipeline: {{ name: {}, threads: 1 }}\n\
             admin: {{ listen: none }}\n\
             metrics: {{ exporter: none }}\n\
             source: {{ memory: {{}} }}\n\
             sinks:\n  out:\n    capture: {{}}\n    encoder: {{ {kind}: {body} }}\n",
            spate_test::unique_name("json-encoder-section")
        );
        let pipeline = Pipeline::from_config(PipelineConfig::from_str(&yaml).unwrap()).unwrap();
        pipeline
            .claim_encoder("out")
            .expect("the sink is declared")
            .expect("the sink declares an encoder")
            .clone()
    }

    #[test]
    fn defaults_are_skip_no_dedup_and_single_framing() {
        let c = JsonFormatConfig::default();
        assert_eq!(c.on_error, ErrorPolicyWire::Skip);
        assert!(!c.reject_duplicate_keys);
        let built = JsonFormat::new(c.clone()).expect("the default config validates");
        for json in [built, JsonFormat::default()] {
            assert_eq!(json.config, c);
            assert_eq!(json.framing, JsonFraming::Single);
            assert_eq!(json.backend, Backend::SerdeJson);
            assert_eq!(json.section, None);
        }
    }

    #[test]
    fn parses_a_full_section() {
        let c = config("on_error: fail\nreject_duplicate_keys: true\n").unwrap();
        assert_eq!(c.on_error, ErrorPolicyWire::Fail);
        assert!(c.reject_duplicate_keys);
    }

    #[test]
    fn the_format_takes_the_section_it_is_given() {
        let json = format("on_error: fail\nreject_duplicate_keys: true\n");
        assert_eq!(json.config.on_error, ErrorPolicyWire::Fail);
        assert!(json.config.reject_duplicate_keys);
    }

    #[test]
    fn the_format_takes_the_framing_it_is_given() {
        for framing in [JsonFraming::Single, JsonFraming::Lines, JsonFraming::Array] {
            let json = format("{}").with_framing(framing);
            assert_eq!(json.framing, framing);
            assert_eq!(json.core().framing, framing);
        }
    }

    #[test]
    fn empty_section_uses_defaults() {
        // `json:` with no body → all defaults.
        let c =
            JsonFormatConfig::from_component_config(&ComponentConfig::new("json", YamlValue::Null))
                .unwrap();
        assert_eq!(c, JsonFormatConfig::default());
    }

    /// A section that names another component is refused at its own path,
    /// through the config and through the hub, wherever the section sits.
    #[test]
    fn a_section_naming_another_component_is_refused() {
        const REFUSAL: &str = "names `csv`, but the component reading it takes `json`; \
                               name it `json:`";
        for (section, path) in [
            (spate_test::component_config("csv", "{}"), "csv"),
            (claimed_encoder("csv", "{}"), "sinks.out.encoder.csv"),
        ] {
            let want = format!("{path}: {REFUSAL}");
            let err = JsonFormatConfig::from_component_config(&section).unwrap_err();
            assert_eq!(err.to_string(), want);
            let err = JsonFormat::from_component_config(&section).unwrap_err();
            assert_eq!(err.to_string(), want);
        }
    }

    /// A store named on a `json` section is refused at the section's `store`
    /// key, through the config and through the hub.
    #[test]
    fn a_section_naming_a_store_is_refused() {
        const REFUSAL: &str = "json.store: this component reaches no remote system and \
                               takes no store; remove `store:`";
        let section = component("{}").with_store_name("registry");
        let err = JsonFormatConfig::from_component_config(&section).unwrap_err();
        assert_eq!(err.to_string(), REFUSAL);
        let err = JsonFormat::from_component_config(&section).unwrap_err();
        assert_eq!(err.to_string(), REFUSAL);
    }

    /// A section for another component that also names a store is refused
    /// for its kind, ahead of the store.
    #[test]
    fn a_section_for_another_component_naming_a_store_is_refused_for_its_kind() {
        let section = spate_test::component_config("csv", "{}").with_store_name("registry");
        let err = JsonFormatConfig::from_component_config(&section).unwrap_err();
        assert_eq!(
            err.to_string(),
            "csv: names `csv`, but the component reading it takes `json`; name it `json:`"
        );
    }

    /// A factory's framers bound each line at the size the factory is handed.
    #[test]
    fn the_factory_bounds_a_line_at_max_record_bytes() {
        fn frame(mut framer: Box<dyn RecordFramer>, line: &[u8]) -> std::io::Result<()> {
            framer.push(line)?;
            framer.finish()
        }
        let json = JsonFormat::default();
        let at_8 = json.framer_factory(8);
        frame(at_8(), b"12345678\n").expect("a line at the cap frames");
        let err = frame(at_8(), b"123456789\n").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        frame(json.framer_factory(16)(), b"123456789012\n").expect("a wider cap frames it");
    }

    /// Each call opens a fresh framer: a line one framer holds open does not
    /// reach the next, as one object's tail must not reach the next object.
    #[test]
    fn the_factory_opens_a_fresh_framer_per_call() {
        let open = JsonFormat::default().framer_factory(1 << 20);
        let mut first = open();
        first.push(b"{\"a\":1}\n{\"b\"").unwrap();
        let mut second = open();
        second.push(b"{\"c\":3}\n").unwrap();
        assert_eq!(second.pop(), Some(br#"{"c":3}"#.to_vec()));
        assert_eq!(second.pop(), None);
        assert_eq!(first.pop(), Some(br#"{"a":1}"#.to_vec()));
    }

    #[test]
    fn unknown_fields_are_rejected() {
        const REFUSAL: &str =
            "json.bogus: unknown field `bogus`, expected `on_error` or `reject_duplicate_keys`";
        let err = config("on_error: skip\nbogus: 1\n").unwrap_err();
        assert_eq!(err.to_string(), REFUSAL);
        let err = JsonFormat::from_component_config(&component("bogus: 1\n")).unwrap_err();
        assert_eq!(err.to_string(), REFUSAL);
    }
    /// A value other than `skip` or `fail` is refused, naming the two it
    /// accepts and not the one given.
    #[test]
    fn an_unknown_on_error_value_is_refused() {
        let err = config("on_error: ignore\n").unwrap_err();
        assert_eq!(
            err.to_string(),
            "json.on_error: unknown variant, expected `skip` or `fail`"
        );
    }

    /// Framing is set in code, so a `framing` key is refused like any other
    /// unknown key.
    #[test]
    fn a_framing_key_is_rejected() {
        let err = config("framing: lines\n").unwrap_err();
        assert_eq!(
            err.to_string(),
            "json.framing: unknown field `framing`, expected `on_error` or \
             `reject_duplicate_keys`"
        );
    }

    /// The `deserializer:` section `json: <body>`, at `deserializer.json`.
    fn deserializer_section(body: &str) -> ComponentConfig {
        let yaml = format!(
            "pipeline: {{ name: json-read-only }}\nsource: {{ memory: {{}} }}\n\
             deserializer: {{ json: {body} }}\nsink: {{ capture: {{}} }}\n"
        );
        PipelineConfig::from_str(&yaml)
            .unwrap()
            .deserializer
            .expect("the pipeline declares a deserializer")
    }

    /// The hubs `body` builds, each with the path its refusals start at: an
    /// `encoder:` block, a `deserializer:` section, and the same config built
    /// in code.
    fn hubs(body: &str) -> Vec<(JsonFormat, &'static str)> {
        let in_code = JsonFormatConfig::from_component_config(&component(body)).unwrap();
        vec![
            (
                JsonFormat::from_component_config(&claimed_encoder("json", body)).unwrap(),
                "sinks.out.encoder.json",
            ),
            (
                JsonFormat::from_component_config(&deserializer_section(body)).unwrap(),
                "deserializer.json",
            ),
            (JsonFormat::new(in_code).unwrap(), "json"),
        ]
    }

    fn encoder_refusal(json: &JsonFormat) -> String {
        json.encoder::<Owned<u8>>().unwrap_err().to_string()
    }

    const READ_ONLY: &str =
        "only reading uses this key; leave it at its default to build an encoder";

    /// A key only reading uses is refused at its own path, wherever the hub's
    /// config came from.
    #[test]
    fn encoder_refuses_a_read_only_key_set_away_from_its_default() {
        for (body, key) in [
            ("{ on_error: fail }", "on_error"),
            ("{ reject_duplicate_keys: true }", "reject_duplicate_keys"),
        ] {
            for (json, path) in hubs(body) {
                assert_eq!(encoder_refusal(&json), format!("{path}.{key}: {READ_ONLY}"));
            }
        }
    }

    #[test]
    fn with_both_read_only_keys_set_the_encoder_names_on_error() {
        let json = format("{ on_error: fail, reject_duplicate_keys: true }");
        assert_eq!(
            encoder_refusal(&json),
            format!("json.on_error: {READ_ONLY}")
        );
    }

    /// A key written out at its default is accepted, since it cannot be told
    /// from one left out.
    #[test]
    fn encoder_accepts_the_read_only_keys_at_their_defaults() {
        for (json, path) in hubs("{ on_error: skip, reject_duplicate_keys: false }") {
            assert!(json.encoder::<Owned<u8>>().is_ok(), "{path}");
        }
    }
}
