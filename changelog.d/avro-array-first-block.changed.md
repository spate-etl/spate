**Avro arrays decode into a `Vec` that is allocated once** (`spate-avro`)

`AvroDatumDeserializer` now reads an array's first block count before serde builds the `Vec`, so the `Vec` starts at that size. In previous versions it grew as elements were decoded, and on glibc 2.41 that growth could leave many pipeline threads waiting for one allocator lock. In a benchmark pipeline with 32 threads and 128-byte events, throughput rose from about 30.5 million to 36.1 million rows/s. A `Vec` can still grow when the array has several blocks, or when its elements take more than 1 MiB.

A malformed count can now reserve memory before the record fails to decode. The count is limited to the number of bytes left in the record, and serde limits each of its own collections to 1 MiB.

If you wrote a serde visitor that returns without reading any element of an array, a malformed or over-budget count now fails the record. In previous versions the visitor returned normally. An empty array read into a zero-length target such as `[i64; 0]` no longer changes the value of the field after it.
