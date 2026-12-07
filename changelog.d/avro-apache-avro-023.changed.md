**Breaking:** **Avro decoding moves to apache-avro 0.23** (`spate-avro`)

`AvroValue` is apache-avro 0.23's `types::Value`. Code that builds a `Value::Decimal` uses `Decimal::new(bytes)`, which refuses empty bytes, in place of `Decimal::from(Vec<u8>)`.

Decoding changes with it:

- In `single_object` mode, the schema fingerprint leaves out a field's `order` attribute, as the Avro specification's Parsing Canonical Form asks. For a schema that sets `order`, the fingerprint changes. Frames written by apache-avro 0.22 or earlier with that schema are refused, and frames from producers that follow the specification are accepted.
- With a `reader_schema`, a decimal is checked against its precision by its number of digits. A decimal with fewer bytes than its precision allows is accepted, and one with more digits than the precision is refused. In previous versions the check counted bytes.
- With a `reader_schema`, resolution allows 32 levels of nesting and counts each union the reader schema adds. A datum the writer schema decodes can exceed it, and is refused as `avro datum decode failed`.
- On the value path, a zero-length decimal is refused as `avro datum decode failed`. In previous versions it decoded. The serde path refused it before and still does.
- A schema whose `doc` is not a string, or whose `aliases` is not an array of strings, is refused when it is parsed. In previous versions the value was ignored.
