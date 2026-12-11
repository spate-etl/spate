# spate-json

The JSON format (`spate-json`, feature `json` on the `spate` facade) decodes
JSON payloads from a source into records, either your own serde types or
dynamically-typed `serde_json::Value`s. One payload yields zero or more records,
depending on its framing. It also writes each record as one JSON payload for a
message sink. Parsing and writing use `serde_json` by default, or `simd-json`
for a deserializer or encoder whose format chooses it.

## Enable

Turn on feature `json` on the [`spate`](https://crates.io/crates/spate) facade.
The facade README has the Cargo snippet.

Four more facade features each turn on `json`, and all are off by default.
`json-simd` adds `JsonFormat::with_simd_json`, which makes the deserializers
and the encoder that format hands out use `simd-json`. `json-float-roundtrip`,
`json-arbitrary-precision` and `json-raw-value` turn on the `serde_json`
features `float_roundtrip`, `arbitrary_precision` and `raw_value`.

Both parsers decode from the payload already in memory, and the crate never
calls `from_reader`.

## Configuration

The format reads the pipeline's `deserializer: { json: ... }` section into
`JsonFormatConfig`. Every key has a default, so `json: {}` is a complete
section. An unknown key is rejected.

```yaml
deserializer:
  json:
    on_error: skip                # skip | fail
    reject_duplicate_keys: false  # true: a repeated object key is an error
```

Each value above is the default. Framing is set in code, with
`JsonFormat::with_framing`. A `framing` key in the section is rejected
as an unknown key.

With `reject_duplicate_keys: false`, `value_deserializer()` keeps the last
value of a repeated key. A `#[derive(Deserialize)]` struct rejects a repeated
field on its own, so under `serde_deserializer` that document is a `malformed`
record error even with the check off. With `true`, a repeated key at any depth
makes the document an error for `on_error` to handle. The check parses each
document a second time.

`JsonFormat` hands out each part of the format.
`JsonFormat::from_component_config` reads the section, `JsonFormat::new` takes
a `JsonFormatConfig` built in code from its `Default`, and
`JsonFormat::default()` uses the default config. `new` and
`from_component_config` return a `Result` and run the config's `validate`, and
`from_component_config` refuses a section that names another component, such as
`csv:`, or names a store, since the format reads no remote system.
`serde_deserializer::<T>()` decodes each document into your own
`T: DeserializeOwned`, `value_deserializer()` into `serde_json::Value`,
`framer_factory(max_record_bytes)` returns the factory a streaming source takes,
and `encoder::<F>()` hands out the encoder a message sink takes.
[`json_skip_bad_records.rs`](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/json_skip_bad_records.rs)
builds one from a config in code, and
[`s3_backfill.rs`](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/s3_backfill.rs)
builds one from the section.

The
[Configuration section of the JSON format page](https://spate.kainth.dev/docs/user-guide/connectors/formats/json#configuration)
has the full key table.

Only reading uses `on_error` and `reject_duplicate_keys`. `encoder()` refuses
either key when it is set away from its default, whatever section the format
was built from. The
[Writing JSON section](https://spate.kainth.dev/docs/user-guide/connectors/formats/json#writing-json)
covers the encoder.

## Framings

`JsonFormat::with_framing` takes a `JsonFraming`, which decides how many
records one payload yields. The default is `Single`.

- `Single` — the whole payload is one document and yields one record.
- `Lines` — newline-delimited JSON. Each `\n`-separated line is one document
  and yields one record. Blank lines are skipped.
- `Array` — the payload is one top-level JSON array, decoded in one pass. Each
  element yields one record.

Under every framing, an empty or whitespace-only payload is a tombstone: it
yields no records and no error. Every record decoded from one payload carries
that payload's offset.

A source that frames its own byte stream, such as the S3 source, takes the
factory `JsonFormat::framer_factory(max_record_bytes)` returns. Each call opens
a bounded, chunk-fed framer: the source feeds it an object in chunks, and it
cuts a record at each `\n`, strips one trailing `\r` and skips blank lines. A
line longer than `max_record_bytes`, not counting that `\r`, is an error.
`S3Source::new` opens one framer per object, and `s3_backfill.rs` wires the
factory in.

Exactly one side frames. A source with a framer hands over one record per
payload, and under it the deserializer refuses `Lines` and `Array` when the
pipeline starts, so the run returns an error before the source opens. A source
that hands over whole payloads, such as the Kafka source, leaves the framing set
on the format in force.
[Framing vs deserialization](https://spate.kainth.dev/docs/user-guide/connectors/formats#framing-vs-deserialization)
explains the split.

## Errors

A document that does not parse, does not match the target type, or repeats a key
under `reject_duplicate_keys` is a record error. `on_error` decides what the
decoder does with it:

- `skip` (the default) drops the record and decodes the rest of the payload.
  Under `Lines` the good lines around a bad one still produce records. Under
  `Array` one bad element drops the whole array.
- `fail` returns a decode error at the first bad record, and the decoder emits
  no record from that payload under any framing.

A decode error then meets the chain's deserializer error policy, set with
`with_deser_error_policy` and `Skip` by default:

- `Skip` drops the whole payload, good records included, and the pipeline
  continues.
- `Fail` stops the pipeline. The batch resolves as failed, the watermark stops
  there, and the payload replays after a restart.

A record that `on_error: skip` drops never reaches the sink. The source commits
past it once the rest of its batch is written.

Drops under `on_error: skip` log a rate-limited `WARN`. The line carries the
record's partition and offset, and an error text that holds the kind of failure,
with no content from the record. The text gives a position where the parser
reports one, counted within the refused line under `Lines`. The crate also
counts each drop, on a chain built with `with_metrics`. A dropped array counts
once. The framework's deserializer metrics on the same chain count each payload that
the chain's `Skip` policy drops, and never see these drops, because the decode
call succeeds.

The
[Error handling section of the JSON format page](https://spate.kainth.dev/docs/user-guide/connectors/formats/json#error-handling)
and the
[record-level policy](https://spate.kainth.dev/docs/user-guide/concepts/error-handling#record-level-policy-skip-or-fail--nothing-else)
cover both policies.

## Sharp edges

- **`on_error: fail` drops good records by default.** Under the chain's default
  `Skip` policy, one bad record drops its whole payload. Set
  `with_deser_error_policy(ErrorPolicy::Fail)` for a bad record to stop the pipeline.
  See
  [Error handling](https://spate.kainth.dev/docs/user-guide/connectors/formats/json#error-handling).
- **`json-arbitrary-precision` is crate-wide.** Cargo unifies the `serde_json`
  feature across the dependency graph, and it interacts with
  `#[serde(flatten)]`, `#[serde(untagged)]` and `RawValue`. See
  [Fidelity & features](https://spate.kainth.dev/docs/user-guide/connectors/formats/json#fidelity--features).
- **`with_simd_json` is a different parser and serializer.** The three
  `serde_json` features do not apply to it, and the two parsers differ on some
  numbers and on nesting limits. The duplicate-key check always runs on
  `serde_json`. The encoder writes an `f32` as the `f64` it widens to, and
  writes a `RawValue` wrong with no error. See
  [Backends](https://spate.kainth.dev/docs/user-guide/connectors/formats/json#backends).

## Metrics

The
[Metrics section of the JSON format page](https://spate.kainth.dev/docs/user-guide/connectors/formats/json#metrics)
lists the crate's drop counter and the framework's deserializer families, with
their labels.

## Related

- [`spate`](https://crates.io/crates/spate) — the facade an application depends
  on, with the Cargo snippet.
- [JSON format page](https://spate.kainth.dev/docs/user-guide/connectors/formats/json)
  — every key, the framings, both backends and the metric family.
- [API documentation on docs.rs](https://docs.rs/spate-json) — the format hub,
  both deserializers, the config types and the framer factory.
- [`json_skip_bad_records.rs`](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/json_skip_bad_records.rs)
  — one JSON Lines payload with a malformed line skipped and counted, with
  nothing installed
  (`cargo run -p spate --features json --example json_skip_bad_records`).
- [`s3_backfill.rs`](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/s3_backfill.rs)
  — the JSON framer factory wired into the S3 source over a staged local
  directory
  (`cargo run -p spate --features s3,json --example s3_backfill`).
- [Decoding records](https://spate.kainth.dev/docs/user-guide/connectors/sources/s3#decoding-records)
  — how the S3 source runs a format's framer.
- [Examples index](https://github.com/spate-etl/spate/blob/main/crates/spate/examples/README.md)
  — every example, with the features and infrastructure each needs.
- [`spate-test`](https://crates.io/crates/spate-test) — in-memory sources and
  sinks, for a test that drives a JSON pipeline with nothing running.
