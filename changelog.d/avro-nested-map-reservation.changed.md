**Nested Avro maps share a limit on the memory they reserve** (`spate-avro`)

`AvroDatumDeserializer` now limits how much table space it reserves for the maps it has open in one record, to 8,192 entries in total. A map is open while its entries decode. Each map reserves at most half of what is left: up to 4,096 entries, then up to 2,048 for a map inside it. In previous versions there was a limit for each map, and none for all the open maps together. A malformed record with many nested maps could make the decoder hold a large, almost empty table for each of them.

The same records decode as before. A map with more entries than it reserved grows its table as it decodes, and this takes more CPU time. In a benchmark, a map of 10,000 entries took about 14% more instructions on aarch64 and 16% more on x86_64, and maps of 1,024 entries took the same number as before.

If you wrote a serde visitor that reads a map's `size_hint`, the hint can now be lower than the number of entries.
