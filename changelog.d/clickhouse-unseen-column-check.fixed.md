**The ClickHouse sink checks a column's type on the first record that shows it** (`spate-clickhouse`)

The encoder compares the row struct with the table on the first record, and in previous versions it never compared the type inside a value that was `None` or empty there. A later value of the wrong type was then written. A `Decimal64<4>` value in a `Nullable(Decimal(18, 2))` column was stored 100 times too large under both formats. Under `format: rowbinary`, a nested struct with too few fields could shift the values after it, and the rows were stored with wrong values and no error. Within one record, the encoder also compared only the first element of an array or map. The encoder now checks each type on the first record that shows it, and every element of that record.

A pipeline with such a mismatch now stops with a fatal error that names the field and the column. Correct the row struct, and check the rows that earlier versions stored in that column. This includes a field that the check refuses on a first record although its bytes can be right:

- Under `format: rowbinary`, an integer of the column's width and another type, such as an `Option<u8>` for a `Nullable(Enum8)` column or an `Option<u64>` for a `Nullable(DateTime64(3))` column. Use an `Option<i8>` or an `Option<i64>` there.
- Under both formats, raw bytes or an integer for a column that has its own Rust type, such as an `Option<[u8; 16]>` for a `Nullable(UUID)` column or an `Option<u128>` for a `Nullable(IPv6)` column. Use the types that the `spate-clickhouse` reference lists under "Row types".

Three other results change:

- An empty `Vec<Option<T>>`, or an empty map with `Option<T>` values, on the first record no longer stops the pipeline when the column matches.
- Under `format: rowbinary`, a newtype enum variant in a column of a known type other than `Variant`, such as `UInt32`, is a fatal error. It wrote one byte too many.
- Under `format: rowbinary`, a value that a `serde` helper refuses on the first record is a record-level error, as it already was on later records. The sink's error policy handles it, and the default policy skips the record and counts it.
