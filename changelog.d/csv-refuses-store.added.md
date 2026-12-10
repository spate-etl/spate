**The CSV and TSV formats refuse a store** (`spate-csv`)

`from_component_config` on `CsvFormat`, `TsvFormat`, `CsvFormatConfig` and `TsvFormatConfig` refuses a section that names a store, with an error at the section's `store` key. Neither format reads a remote system, so neither has settings to take from a store.
