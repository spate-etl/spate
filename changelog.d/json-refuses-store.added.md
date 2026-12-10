**The JSON format refuses a store** (`spate-json`)

`JsonFormatConfig::from_component_config` and `JsonFormat::from_component_config` refuse a section that names a store, with an error at the section's `store` key. The format reads no remote system, so it has no settings to take from a store.
