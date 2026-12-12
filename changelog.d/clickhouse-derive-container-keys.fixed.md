**Breaking:** **`#[derive(ClickHouseRow)]` refuses a struct-level serde `tag`, `transparent` or `into`** (`spate-clickhouse-derive`)

A row struct that carries `#[serde(tag = "...")]`, `#[serde(transparent)]` or `#[serde(into = "...")]` now fails to compile, with an error that names the attribute. Each one makes serde write something other than the struct's declared fields. In previous versions the derive accepted them. The generated `COLUMNS` then disagreed with the row, and only the sink's run-time checks could catch it. An `into` type that writes the same field names in the same order did work.

To keep that `into` case, pass the `into` type to the sink with `connect::<Owned<YourIntoType>>()` and derive `ClickHouseRow` on it, or implement `ClickHouseRow` by hand on the original struct. For `tag`, declare the tag as a field. Remove `transparent`.
