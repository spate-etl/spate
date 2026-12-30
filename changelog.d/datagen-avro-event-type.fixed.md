**`StorefrontEvent` reads the Avro events of the Datagen source** (`spate-datagen`)

`StorefrontEvent` now reads the payloads of `encoding: avro` as well as those of `encoding: json`. In previous versions it read only JSON, although the Datagen page offered it for both encodings. Every Avro event was then a bad record. With the default `on_error`, the pipeline dropped them all, and a run with `count` could still end as `Completed`. An `enum` of your own that reads the Avro events continues to work.

The JSON form of the type does not change. If your own code writes a `StorefrontEvent` in another binary serde format, such as MessagePack or CBOR, the output no longer has a `type` field, and the type cannot read data that an earlier version wrote in that format. Write that data again with this version.

The ClickHouse sink is also a binary format. If a row is a `StorefrontEvent`, or has one in a `Tuple` column, the pipeline now stops with a fatal error on the first record and sends nothing. Copy the fields of the event into a row struct of your own.
