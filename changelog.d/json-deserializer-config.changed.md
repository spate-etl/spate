**Breaking:** **The JSON format has one config and one hub that hands out each part** (`spate-json`)

`JsonFormat` hands out the typed deserializer (`serde_deserializer::<T>()`), the untyped one (`value_deserializer()`) and the stream framer factory (`framer_factory(max_record_bytes)`). The `deserializer: { json: ... }` section deserializes into `JsonFormatConfig`, which `JsonFormatConfig::from_component_config` builds and `validate` checks. `JsonFormat::from_component_config` builds the hub from the section, `JsonFormat::new` from a config, and `JsonFormat::default()` from the default config. In previous versions the hub was `JsonDeserializerBuilder` and the config was `JsonSettings`. `from_component_config` and `new` replace `from_component` and `from_settings`, and `serde_deserializer` and `value_deserializer` replace `build_serde` and `build_value`. `new` returns a `Result` and runs `validate`, where `from_settings` returned the builder. The `on_error` and `reject_duplicate_keys` keys and their defaults are unchanged.

`JsonFormatConfig` and `JsonFraming` are `#[non_exhaustive]`. Code outside the crate can no longer build the config with a struct literal. Start from `JsonFormatConfig::default()` and set the fields instead. A `match` on `JsonFraming` needs a wildcard arm.

`JsonConfigError` is removed, and every refusal is a `spate_core::config::ConfigError`.
