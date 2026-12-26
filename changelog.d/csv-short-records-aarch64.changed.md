**Short CSV records decode faster on aarch64 under Rust 1.101** (`spate-csv`)

On aarch64, a deserializer with `CsvFraming::Single` now searches a record of 16 to 63 bytes a 16-byte block at a time, where it called `memchr` for each field. Rust 1.101 made those calls slower. On AWS Graviton 4 with Rust 1.101.0, a record of nine one-digit columns decodes in 21% less time and a 50-byte record with two fields in 12% less. The fields a record is cut into are the same.
