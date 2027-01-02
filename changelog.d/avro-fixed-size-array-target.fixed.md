**A field after a fixed-size Avro array keeps its value** (`spate-avro`)

`AvroDatumDeserializer` now reads each array to its end, even when the Rust type stops earlier. In previous versions it did not, so the next value in the record was read from the wrong bytes. The record could be emitted with a wrong value and no error, or it could fail to decode.

This affected Avro arrays read into a fixed-size array such as `[i64; 2]`, a tuple, a tuple struct or a tuple enum variant, including arrays of exactly the right length. A hand-written serde visitor had the same problem if it returned before the end of an array, map or record. Arrays read into a `Vec` and maps read into a `HashMap` were not affected, and neither was `serde_deserializer`.

If an array has more items than the Rust type holds, the extra items are dropped, as `serde_deserializer` does. If the part of an array, map or record that the type does not use is malformed, the record now fails to decode and follows the `ErrorPolicy`.

If you use `serde_datum_deserializer` or `datum_deserializer` with one of these types or visitors, check the fields after it in the data you already wrote. To correct them, process the source data again. A hand-written visitor must still read the value of each key before it asks for the next key.
