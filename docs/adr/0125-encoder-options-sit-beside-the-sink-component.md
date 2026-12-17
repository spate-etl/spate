---
description: "A sink's format options sit in an encoder: block beside the sink component, which code claims, while a sink's own wire format stays in its body. ADR-0134 lets the block name a store."
---

# ADR-0125 — A sink's format options sit in an `encoder:` block beside the component, claimed by code

- **Status:** accepted
- **Date:** 2026-12-08
- **Supersedes:** —
- **Superseded by:** [ADR-0134](0134-a-sinks-encoder-block-names-a-store.md),
  for the block taking no `store`

## Context and problem statement

A sink that carries a payload, such as a Kafka message or an S3 object, writes
it in a format the program's code chooses, because the record type and its
serde impls are compiled in. The options of that format, such as a delimiter
or the text for a null, depend on what the downstream reader expects, so they
change without a rebuild. A sink section has no place for them. The question
is where in the pipeline file a sink's format options sit, and how code reads
them.

## Considered options

- An `encoder:` block beside the component key in a sink section, with the
  body shape of `deserializer:`, which code claims for its sink
- A key inside each sink's own body, which each sink parses
- No file form: code sets the options

## Decision outcome

Chosen option: "an `encoder:` block beside the component key", because every
sink that carries a payload then reads a format's options the same way, and
each `sinks:` entry can set its own.

Core parses the block's shape: one key naming the format, a null read as no
block, and no `store` on it or `chunk` inside it. It does not decode the body.
The code that builds a sink's encoder reads the block with
`Pipeline::claim_encoder`, and decodes it with
`ComponentConfig::deserialize_kind`, which refuses a block naming another
format. An installed sink whose block nothing claimed fails startup, as an
unclaimed lookup or store does, so a block is never silently ignored.
`PipelineConfig::with_encoder` sets the block in code with the paths the file
gives it.

A sink with a wire format of its own keeps it in its body. The ClickHouse
sink's `format: rowbinary | native` picks its insert protocol, which the sink
writes from the same rows, so it is a setting of that sink. Such a sink claims
no `encoder:`, and a block on it fails startup as unclaimed.

This extends
[ADR-0109](0109-framework-sink-keys-sit-beside-the-component-key.md), under
which a key beside the component is one the framework reads. The framework
reads this block's shape and hands its body to code by claim.

### Consequences

- Good, because a message sink planned in
  [#2092](https://github.com/spate-etl/spate/issues/2092) reads format options
  without parsing or documenting them itself.
- Good, because a block nothing reads fails startup on an installed sink.
- Bad, because reserving `encoder` beside the component breaks a custom
  component of that name.
- Bad, because a sink's output is configured in two places: its own wire
  format in its body, and a format crate's options in `encoder:`.

### Confirmation

`into_runtime_refuses_an_unclaimed_encoder_on_an_installed_sink` in
`crates/spate-core/src/pipeline/builder.rs`, and
`with_encoder_matches_the_yaml_form` in `crates/spate-core/src/config/mod.rs`.

## More information

- Landed in the pull request that closes
  [#2643](https://github.com/spate-etl/spate/issues/2643), part of
  [#2641](https://github.com/spate-etl/spate/issues/2641).
- [ADR-0124](0124-payload-encoder.md) is the trait a format implements to
  write a message body.
- [The configuration reference](../user-guide/07-reference/configuration.mdx#encoder)
  states the rules.
