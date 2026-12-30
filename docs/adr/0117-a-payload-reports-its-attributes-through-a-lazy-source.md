---
description: "A raw payload carries its source's headers, topic and object key through a lazy AttributeSource, so an attribute nobody reads costs nothing."
---

# ADR-0117 — A payload reports its headers, topic and object key through a lazy source the payload borrows

- **Status:** accepted
- **Date:** 2026-12-01
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

A chain could read a payload's bytes, key, partition, offset and event time,
and nothing else its source knew. A Kafka message's headers and topic and an S3
record's object key never reached the deserializer or the operators after it.
`RawPayload` (`spate-core`) was public and exhaustive, so any new field broke
every source built outside the workspace.

The shape had to serve deserializers that are connector-neutral, keep the
payload `Copy` and borrowed for one batch ([ADR-0013](0013-zero-copy-seam.md)),
keep every public type `spate-core`'s own
([INV-6](../developer/11-invariants.md#inv-6)), and add nothing per record for a
pipeline that reads no attribute. Reading a Kafka message's headers makes the
client parse them, with a few allocations per message and one per header.

## Considered options

- A lazy source behind a borrowed handle: a `Copy` `Attributes<'buf>` on
  `RawPayload` that points at a source's `AttributeSource`, read only when code
  asks
- Borrowed slices filled at poll: a header slice, a topic and an object key as
  fields of `RawPayload`
- A map from a string name to a value, built for each payload
- A payload type per connector, read by code that knows the connector
- The wide form: attributes on `RecordMeta`, carried with each record to the
  sink and its router

## Decision outcome

Chosen option: "a lazy source behind a borrowed handle", because a source
pays only for the attributes a chain reads, and a later attribute is a new
defaulted trait method.

`RawPayload` is `#[non_exhaustive]` and gains `attributes: Attributes<'buf>`,
built with `RawPayload::new` and `with_key` and `with_attributes`. A source
implements `AttributeSource`, whose methods all default to none: an indexed
header list, `topic()` and `object()`. A header is a name in bytes and an
optional value, in the source's order with repeats kept, and `last` returns the
last header of a name. A header name is untrusted input and need not be UTF-8,
so it is bytes. A refused or malformed header block reads as no headers.

`AttributeSource` is `Sync`, so a handle can sit in a record that crosses to
another thread, and each implementation must be sound under shared reads.
`Debug` on `Attributes`, `OwnedAttributes`, `Header` and `Headers` shows
counts, lengths and whether a topic or object is set, and no attribute
content.

The deserializer reads `raw.attributes` directly. `WithAttributes` wraps a
deserializer so each record it emits carries its payload's attributes as
`Attributed { attributes, value }`, for the operators after it. A deserializer
that returns `NotReady` replays its payload with an owned copy,
`OwnedAttributes`.

Borrowed slices were rejected because they make the source parse every
message's headers at poll, whether or not anything reads them. A map was
rejected because it allocates per payload and has no form for repeated or
null headers. A type per connector was rejected because the shipped
deserializers read payloads from any source. The wide form was rejected because
`RecordMeta` is lifetime-free and every router takes it by reference, and no
planned source needs an attribute past the chain.

### Consequences

- Good, because the Kafka source reports headers and topic, and the S3 source
  reports each record's object key, through one interface a custom source also
  implements.
- Good, because an attribute no code reads is never fetched. In a hand-made
  run with Kafka headers on and never read, the counted poll cost the same as
  with headers off.
- Good, because a new `RawPayload` field, or a new attribute, is additive.
- Bad, because the change is breaking: a source outside `spate-core` can no
  longer build a `RawPayload` with a struct literal.
- Bad, because `RawPayload` grows from 56 to 72 bytes.
- Bad, because `AttributeSource: Sync` makes each implementation guard its own
  lazy state. The Kafka source keeps a once-per-message parse flag beside each
  held message.
- Bad, because a `WithAttributes` record borrows its payload, so a chain over
  it offers `map` and `try_map` only after a `map_rec` maps each record to an
  owned value. Most chains map the attributes off before their sink, since a
  sink's encoder would otherwise take the borrowed record.
- Bad, because a parsed Kafka header list stays in memory until the lane's
  batch is released: about 50 bytes per header beyond its name and value, up to
  about 5 MB for one message at the client's cap of 100,000 headers. The
  source's queued-bytes metric does not count it.
- Bad, because a `NotReady` replay copies every header, which makes a Kafka
  message parse its header block.
- Neutral, because the two costs above are why the Kafka source reads headers
  only when its `headers` setting is on, which it is not by default.
- Neutral, because the S3 source reports only the object key. #2506 asks for
  the bucket.

### Confirmation

INV-6, by the public signatures of `spate_core::record`. Structural: a
`RawPayload` outside `spate-core` cannot be built without `RawPayload::new`.
`raw_payload_is_72_bytes_or_less` pins the size,
`debug_shows_no_attribute_content` pins `Debug`, and `attributed_rec_is_send`
fails to compile if the `Sync` bound goes. `attributes_reach_filter_and_map_rec`
and `not_ready_replay_keeps_attributes` pin the reach and the replay. In the
Kafka source, `headers_are_off_by_default` pins that no header block is read
with the setting off.

## Evidence

Instruction counts, base against head, in Docker on aarch64 with valgrind
3.24.0:

| Change | Case | Instructions |
| --- | --- | --- |
| The field and constructor (#2500) | `spate-core` `driver_gungraun` `batches_64_lanes` | +2.49%, about 3 per payload |
| The field and constructor (#2500) | every other case that builds a payload: `chain_gungraun`, `split_gungraun`, `spate-json` and `spate-avro` decode | −0.03% to +0.55% |
| Kafka attributes (#2504) | `spate-kafka` `poll_gungraun` `default_batch` | +3.3% |
| Kafka attributes (#2504) | `spate-kafka` `poll_gungraun` `headers`, four headers per record, read | +279%, about 5,140 per record |
| S3 object key (#2505) | `spate-s3` `lane_gungraun` | +2.3% |

The Kafka `headers` case went from 2,052 to 18,436 allocations, eight per
message. The S3 cases added one allocation per drain for `one_object` and five
for `small_objects`, as the lane's object list grew to its largest batch. No
other case's allocation count moved. These figures are measured by
`crates/spate-core/benches/driver_gungraun.rs`,
`crates/spate-kafka/benches/poll_gungraun.rs` and
`crates/spate-object-store/benches/lane_gungraun.rs`. No counted case reaches
the datagen per-record path, so its cost is unmeasured.

Most of the Kafka `default_batch` figure is the bench's own drain reading the
topic. A hand-made variant of `poll_gungraun` whose drain reads no attribute,
run on #2504's branch and not committed, counted the source at about 12
instructions per record over base, and its `headers` case counted the same as
`default_batch`.

## More information

- Landed in #2500 (the core types and `WithAttributes`), #2504 (Kafka headers
  and topic) and #2505 (the S3 object key), for #2088.
- [ADR-0013](0013-zero-copy-seam.md) — the borrowed batch the handle lives in.
- [INV-6](../developer/11-invariants.md#inv-6) — which types may appear in
  `spate-core`'s public API.
- [Custom sources](../user/06-extending/custom-source.mdx#report-what-the-source-knows-about-a-payload)
  — how a source reports attributes.
- [Custom operators](../user/06-extending/custom-operators.mdx#read-a-payloads-headers-with-withattributes)
  — how a chain reads them.
