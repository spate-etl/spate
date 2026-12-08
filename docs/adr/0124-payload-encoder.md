---
description: "A format writes one record as one self-contained payload through PayloadEncoder, and each message sink wraps that trait once to write any format."
---

# ADR-0124 — A format writes a message body through `PayloadEncoder`, which each message sink wraps once

- **Status:** accepted
- **Date:** 2026-12-08
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

`spate-core` has one encoder trait, `RowEncoder`, which appends a record to a
chunk that a sink writes whole. A message sink such as Kafka sends each record
as its own message, and today it writes each format through a type of its own
(`KafkaJsonEncoder`, `KafkaBytesEncoder`). The formats and message sinks
planned in [#2092](https://github.com/spate-etl/spate/issues/2092) would need
one such type for every pair. The question is which trait a format implements
so that any message sink can write it.

## Considered options

- A second core trait for one record as one payload, `PayloadEncoder`, which a
  format implements and each message sink wraps once
- `RowEncoder` for message bodies too, with the sink treating each call's
  output as one message
- One encoder type per format and message sink, as today

## Decision outcome

Chosen option: "a second core trait, `PayloadEncoder`", because a chunk row and
a message body differ for some formats, and the trait lets a format and a
message sink meet without knowing each other.

A Protobuf row in a chunk is length-prefixed and its message body is not. An
Avro row sits in a container file and its message body carries registry
framing. Parquet and other columnar formats have no per-record form. A
`RowEncoder` therefore cannot stand in for a message body.

The trait's rules:

- One call writes one payload that a reader decodes on its own. It writes no
  delimiter between records.
- The key and headers belong to the sink that sends the payload, and the
  trait carries neither.
- It writes into `BytesMut`, as `RowEncoder` does, so a format's write code
  serves both traits.
- Its errors are classed as `RowEncoder`'s are. The caller owns the buffer and
  discards what a failed call wrote.
- It does no I/O. An encoder that needs a schema registry id resolves it
  before the run, since the trait has no way to wait on one.

### Consequences

- Good, because a new format reaches every message sink and a new message
  sink writes every format, each with one implementation.
- Good, because the key, headers and tombstones stay with the sink, which is
  the only place that knows its protocol's form for them.
- Bad, because a format that also writes to object sinks implements a second
  trait or goes through an adapter. The adapter that turns a `PayloadEncoder`
  into a line-delimited `RowEncoder` lands with the object sink in
  [#1187](https://github.com/spate-etl/spate/issues/1187).
- Bad, because a registry-backed encoder cannot fetch a schema id on demand.

### Confirmation

Structural: `PayloadEncoder::encode` takes the record and a buffer and returns
a `SinkError`, so it has no handle to a key, a header or a runtime.

## More information

- Landed in the pull request that closes
  [#2642](https://github.com/spate-etl/spate/issues/2642), part of
  [#2641](https://github.com/spate-etl/spate/issues/2641).
- [ADR-0006](0006-per-shard-sink-workers.md) splits a sink into the encoder on
  pipeline threads and the writer on shard workers.
- [The v1 contracts](../user-guide/06-extending/contracts.mdx#sinks) state the
  trait for connector authors.
