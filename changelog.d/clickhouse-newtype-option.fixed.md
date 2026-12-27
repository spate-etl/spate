**The ClickHouse sink checks a newtype field as the value it holds** (`spate-clickhouse`)

A newtype struct around an `Option`, such as `struct Score(Option<u8>)`, now fits a `Nullable` column under both formats. In previous versions the pipeline stopped with a fatal error on the first record, although the crate's "Row types" table says that newtypes are transparent. An array or pair of newtypes in a fixed-width column is also accepted now, such as `[Id; 2]` with `struct Id(u8)` for `FixedString(2)`. If you put `#[serde(transparent)]` on a newtype to avoid the error, you can leave it there or remove it.

A newtype around an `Option` is now a fatal error for a column that is not `Nullable` and has a type the sink does not know, such as `Variant` or `BFloat16`. In previous versions `format: rowbinary` accepted it and sent a null byte that the column does not expect. A plain `Option` was already refused there. If the pipeline stops for this reason, use a field without the `Option`, and check the values stored in that column.

Under `format: rowbinary`, an `Option` around such a newtype is also a fatal error for a `Nullable` column of an unknown type. In previous versions a record that held a value there failed on its own, and a `None` was written as null. Use a single `Option`.
