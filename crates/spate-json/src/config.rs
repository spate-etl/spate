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
//! [`JsonFormat`] is built from that section, from a [`JsonFormatConfig`] made
//! in code, or from its [`Default`], and hands out each part of the format:
//! the typed and the untyped deserializer, and the stream framer.
//!
//! How a payload splits into documents is set in code, with
//! [`JsonFormat::with_framing`], since it follows the producer's format and
//! the source the pipeline is built with.

use crate::backend::Backend;
use crate::deser::{DecoderCore, JsonSerdeDeserializer, JsonValueDeserializer};
use crate::framing::JsonLinesFramer;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use spate_core::config::{ComponentConfig, ConfigError, ErrorPolicyWire, SectionPath};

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

/// The JSON format: hands out its typed and untyped deserializers and its
/// stream framer, all under one config.
///
/// ```
/// use serde::Deserialize;
/// use spate_core::framing::RecordFramer;
/// use spate_json::{JsonFormat, JsonFormatConfig, JsonFraming};
///
/// #[derive(Deserialize)]
/// struct Event {
///     id: u64,
/// }
///
/// let json = JsonFormat::new(JsonFormatConfig::default())?;
/// let events = json.clone().with_framing(JsonFraming::Lines).serde_deserializer::<Event>();
/// let framer: Box<dyn RecordFramer> = Box::new(json.framer(1 << 20));
/// # let _ = (events, framer);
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
    /// running [`framer`](Self::framer), has split the payload already. The
    /// deserializer then refuses any framing but `Single` when the pipeline
    /// starts.
    #[must_use]
    pub fn with_framing(mut self, framing: JsonFraming) -> Self {
        self.framing = framing;
        self
    }

    /// Decode with `simd-json`, which chooses its SIMD code at run time from
    /// the CPU's features. Each deserializer this hub hands out after the
    /// call uses it; any other keeps `serde_json`.
    ///
    /// It is faster on documents carrying long strings and slower on
    /// number-heavy ones, by an amount that depends on the CPU. The JSON
    /// connector guide's Backends section gives the measured figures.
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

    /// A framer that cuts a byte stream into JSON Lines records, each at most
    /// `max_record_bytes` bytes before its line ending, for a source that
    /// frames its own stream, such as the S3 source. Each record then
    /// decodes under [`JsonFraming::Single`].
    #[must_use]
    pub fn framer(&self, max_record_bytes: usize) -> JsonLinesFramer {
        JsonLinesFramer::new(max_record_bytes)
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
    use crate::JsonLinesFramer;
    use spate_core::config::{ComponentConfig, PipelineConfig, YamlValue};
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

    /// The `encoder:` block `<kind>: {}` of the sink `out`, as the pipeline
    /// hands it to the code that claims it, at `sinks.out.encoder.<kind>`.
    pub(crate) fn claimed_encoder(kind: &str) -> ComponentConfig {
        let yaml = format!(
            "pipeline: {{ name: {}, threads: 1 }}\n\
             admin: {{ listen: none }}\n\
             metrics: {{ exporter: none }}\n\
             source: {{ memory: {{}} }}\n\
             sinks:\n  out:\n    capture: {{}}\n    encoder: {{ {kind}: {{}} }}\n",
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
            (claimed_encoder("csv"), "sinks.out.encoder.csv"),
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

    /// The framer bounds each line at the size it is handed.
    #[test]
    fn the_framer_bounds_a_line_at_max_record_bytes() {
        fn frame(mut framer: JsonLinesFramer, line: &[u8]) -> std::io::Result<()> {
            framer.push(line)?;
            framer.finish()
        }
        let json = JsonFormat::default();
        frame(json.framer(8), b"12345678\n").expect("a line at the cap frames");
        let err = frame(json.framer(8), b"123456789\n").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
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
}
