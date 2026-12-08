**Breaking:** **Avro decoding moves to apache-avro 0.23** (`spate-avro`)

`AvroValue` is apache-avro 0.23's `types::Value`. Code that builds a `Value::Decimal` uses `Decimal::new(bytes)`, which refuses empty bytes, in place of `Decimal::from(Vec<u8>)`.

Decoding changes with it:

- In `single_object` mode, the schema fingerprint leaves out a field's `order` attribute, as the Avro specification's Parsing Canonical Form asks. For a schema that sets `order`, the fingerprint changes. Frames written by apache-avro 0.22 or earlier with that schema are refused, and frames from producers that follow the specification are accepted.
- With a `reader_schema`, a decimal is checked against its precision by its number of digits. A decimal whose digits fit the precision is accepted however few bytes it takes, and one with more digits than the precision is refused. In previous versions the check refused a decimal with too few bytes to hold every value of its precision, and accepted one with too many digits.
- With a `reader_schema`, resolution allows 32 levels of nesting and counts each union the reader schema adds. A datum the writer schema decodes can exceed it, and is refused. Spate refuses most such datums before resolving them. A small one meets the resolution limit first, and the reason names that limit. One large enough to pass it is refused with a reason that names the depth limit. The Avro format page lists the shapes it leaves to apache-avro, whose reason names the limit only when apache-avro reports it.
- On the value and serde paths, a zero-length decimal is refused as `avro datum decode failed`. In previous versions the value path decoded one when there was no `reader_schema`, and the serde path decoded one in a field the `reader_schema` leaves out.
- On the value and serde paths, a datum is refused with a reason that names the budget when its collections, strings and field names claim more than 512 MiB in total, counting each collection item at the size of the value it decodes to. In previous versions each collection was checked on its own.
- A schema whose `doc` or `namespace` is not a string, whose `aliases` is not an array of strings, or that has an entry of `fields` that is not an object, is refused when it is parsed. In previous versions the value was ignored, or the entry dropped.
- A schema with a `fixed` field whose default has the wrong length, or a decimal field whose default is empty, is refused when it is parsed. In previous versions it was accepted.
- In `confluent` mode, a registry schema refused by either of those two rules makes every record with its id fail as schema unavailable.
