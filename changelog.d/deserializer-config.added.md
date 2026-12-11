**`PipelineConfig::deserializer_config` returns the `deserializer:` section** (`spate-core`)

`PipelineConfig::deserializer_config()` returns the `deserializer:` section as a `&ComponentConfig`, and `ConfigError::Validation` when the config has none, as `sink_config` does for a missing sink. A program that builds its format from the section passes the result to the format's `from_component_config`.
