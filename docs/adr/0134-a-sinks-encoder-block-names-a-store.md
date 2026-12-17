---
description: "A sink's encoder: block may name a store beside its format key, as deserializer: does, so a format that writes reaches a remote system through a named store. Supersedes ADR-0125's no-store clause."
---

# ADR-0134 — A sink's `encoder:` block names a store beside its format key

- **Status:** accepted
- **Date:** 2026-12-17
- **Supersedes:**
  [ADR-0125](0125-encoder-options-sit-beside-the-sink-component.md)
  (in part: the block takes no `store`)
- **Superseded by:** —

## Context and problem statement

[ADR-0125](0125-encoder-options-sit-beside-the-sink-component.md) puts a sink's
format options in an `encoder:` block beside the sink component, and gives the
block no `store`. [ADR-0126](0126-a-connection-is-a-named-store.md) declares
every connection once as a named store. The `deserializer:` section names one
with `store:` beside its format key, which is how the Avro format reads its
schema registry in mode `confluent`.

A format that writes can reach a remote system too. An encoder that registers
schemas with a registry needs the same `schema_registry` store a deserializer
reads. The connector tracker
([#2092](https://github.com/spate-etl/spate/issues/2092)) plans one for Avro
and Protobuf. Under ADR-0125 the block has nowhere to name that store. The
question is how a format built from an `encoder:` block reaches its store.

## Considered options

- `store:` beside the format key in the `encoder:` block, as on `deserializer:`
- The program's code claims the store by name with `Pipeline::claim_store` and
  hands it to the format
- The format reads the store the sink's own component names

## Decision outcome

Chosen option: "`store:` beside the format key in the `encoder:` block",
because a format section then names its store the same way whichever
direction it is built for. One format config serves reading and writing, so a
format reads its store from either section with `ComponentConfig::store_of`,
or refuses one with `ComponentConfig::refuse_store`.

Core parses the block as it parses `deserializer:`: one format key, and
`store` beside it. Core attaches the named store, counts it as used, and
refuses at load a name that no `stores:` entry declares, with an error at
`<section>.encoder.store`. The format decides whether it reads the store.

Claiming the store in code leaves the YAML unable to say which store each
sink's encoder uses, and the name has to live in code or in `custom:`. The
sink component's store connects to the sink's own system, such as a Kafka
cluster, which is a different system from the registry the format reaches.

### Consequences

- Good, because a registry-aware encoder reads its registry from a store the
  way the Avro deserializer does, with no new mechanism in core.
- Good, because each `sinks:` entry can name its own store for its format.
- Bad, because `store` beside the format key is now a store name, so an
  `encoder:` block whose only key is a format kind named `store` fails at load.
- Bad, because a store named on the encoder of a `sinks:` entry the program
  never installs counts as used and is never read, as a store named on that
  entry's component is.

### Confirmation

`a_store_beside_the_kind_key_resolves_on_each_section` and
`an_undeclared_store_fails_at_the_section_store_key` in
`crates/spate-core/src/config/mod.rs`, and
`a_claimed_encoder_block_carries_its_store` in
`crates/spate-core/src/pipeline/builder.rs`. Whether a format reads or refuses
the store is checked by review, under the store rule in
[the connector crate guide](../developer/06-connector-crate.md).

## More information

- Landed in the pull request that closes
  [#2694](https://github.com/spate-etl/spate/issues/2694).
- [ADR-0125](0125-encoder-options-sit-beside-the-sink-component.md) keeps the
  rest of its decision: the block's place beside the component, its claim by
  code, and a sink's own wire format in its body.
- [ADR-0126](0126-a-connection-is-a-named-store.md) is the store decision this
  extends to the encoder block.
- [The configuration reference](../user-guide/07-reference/configuration.mdx#encoder)
  states the rules.
