**Breaking:** **The ClickHouse sink compares a nested struct's field names with its `Tuple` column** (`spate-clickhouse`)

A nested struct that fills a `Tuple` with named elements must now have the same field names in the same order. A difference is a fatal error on the first record, and the error names the field and the element. In previous versions the names were not compared, so two fields of the same type in the wrong order stored each other's values with no error. An array, map or `Option` that is empty on the first record is still not checked, and only the first element of an array and the first entry of a map are compared. A `Tuple` with unnamed elements still takes any names.

A field that `#[serde(skip_serializing_if = "...")]` leaves out is now a fatal error that names the field, under both formats. This applies to the row struct and to a nested struct with named fields. In previous versions, a value skipped after the first record sent a nested struct one value short.

The sink also reads element names that ClickHouse writes in backticks. In previous versions, a name holding a space, comma, parenthesis or quote made `format: native` refuse the column. Under `format: rowbinary` it could turn off the type check for the column or refuse a correct struct.

To migrate:

- If a nested struct is in the right order and uses other names, add `#[serde(rename = "...")]` with the element's name to each field, or use a Rust tuple.
- Remove `skip_serializing_if` from the fields of a row or nested struct. If the column can be null, use an `Option<T>` field against a `Nullable` column.
- If a table was written by a nested struct with fields in another order than its `Tuple`, check the stored values.
