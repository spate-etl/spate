**Breaking:** **`#[derive(ClickHouseRow)]` refuses `#[clickhouse(...)]` input it does not read** (`spate-clickhouse-derive`)

A struct-level `#[clickhouse(...)]` now fails to compile when it holds a key other than `crate`, gives `crate` twice, or gives `crate` with no value. `#[clickhouse(...)]` on a field fails to compile too. In previous versions the derive ignored all of these. A misspelled key such as `krate` fell back to the automatic crate path, and a field attribute such as `#[clickhouse(rename = "...")]` renamed nothing.

To fix a struct that no longer compiles, spell the key `crate` and give it once. To name a column, replace a field's `#[clickhouse(...)]` with `#[serde(rename = "...")]`.
