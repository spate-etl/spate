---
description: "A connection is declared once as a named store in stores:, and each source, sink and feed that reaches a remote system names one, with nothing inline."
---

# ADR-0126 — A connection is declared once as a named store, and every source, sink and feed that reaches a remote system names one

- **Status:** accepted
- **Date:** 2026-12-09 (recorded 2026-12-10)
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

Each connector carried its own connection settings and credentials, so a
pipeline that reached one system from several components wrote the same
endpoints, TLS settings and login once per component. A Kafka source, sink and
feed on one cluster wrote it three times, and an S3 source fed by SQS wrote its
AWS settings twice. Lookup tables
([#681](https://github.com/spate-etl/spate/issues/681)) need a connection of
their own, often with a read-only user on another cluster, which no source or
sink section supplies. The question is where a pipeline file declares a
connection to a remote system, and how the components that use it find it.

## Considered options

- A `stores:` section of named connections, each of one kind, which every
  source, sink and feed that reaches a remote system names, with no connection
  settings inline
- Named stores, with inline connection settings still allowed beside them
- A shared live client per store, which `spate-core` builds and hands to each
  component
- One `aws` store kind, read by both the S3 source and the SQS feed
- YAML anchors and aliases, with no new section

## Decision outcome

Chosen option: "a `stores:` section, with no connection settings inline",
because a connection and its credentials are then written once, in one place,
and a lookup source can take a connection of its own with only the grants it
needs.

A store is a config block. `spate-core` parses the section and hands a store's
body to the crate that reads it, which checks the kind and builds its own
client. A store holds where a system is and who the pipeline is when it reaches
it. What a component reads or writes, and how, stays in the component's body.
`store:` sits beside the component key, as a sink's framework keys do under
[ADR-0109](0109-framework-sink-keys-sit-beside-the-component-key.md). This
extends that rule to sources and feeds.

The decision covers sources, sinks and feeds, and lookup sources when they land
([#2597](https://github.com/spate-etl/spate/issues/2597)). The schema registry
that the Avro deserializer reaches still takes its connection inline, and
[#2689](https://github.com/spate-etl/spate/issues/2689) moves it onto a store
in v0.6.0. The ClickHouse sink's `distributed_check.endpoint` names a host on
the sink, which may sit outside the store's `shards`, and reaches it with the
store's login and TLS settings.

The other options were set aside for these reasons:

- Inline settings beside a store leave two ways to configure one connection,
  and the credentials of one system in more than one place.
- A shared live client puts client handles in `spate-core`, and core would
  build a client from a kind tag, the registry that
  [ADR-0014](0014-pipeline-builder-as-primary-assembly.md) set aside. Kafka
  consumers and producers are separate librdkafka clients, so the Kafka source
  and sink could not share one.
- One `aws` kind needs two clients to read the same keys the same way. The
  `s3` store takes `object_store`'s option map, and the `sqs` store takes typed
  `region` and `endpoint` keys for the AWS SDK.
- An alias repeats one whole value. The loader applies no merge key, so a
  `<<:` key reaches the connector as a literal key, which its
  `deny_unknown_fields` refuses. Shared settings cannot be extended with a
  topic.

### Consequences

- Good, because one system's endpoints and credentials are written once, and
  several sections can name the same store.
- Good, because a lookup source can name a store with its own read-only user,
  with no sink present.
- Good, because `spate-core` holds no clients: each crate reads its store as a
  config block, INV-6 is untouched, and nothing maps a kind to a constructor.
- Good, because each mistake fails startup: a store that no section names and
  no code claims, a section that names an undeclared store, and a store of the
  wrong kind.
- Bad, because v0.6.0 breaks every pipeline file that reaches a remote
  system.
- Bad, because kinds are per system, so an S3 source fed by SQS declares two
  stores for one AWS account.
- Bad, because a pipeline with one remote component writes two sections where
  it wrote one.
- Bad, because a schema registry credential sits outside `stores:` until
  [#2689](https://github.com/spate-etl/spate/issues/2689) lands.

### Confirmation

`into_runtime_refuses_an_unused_store` in
`crates/spate-core/src/pipeline/builder/tests/claims.rs`,
`an_undeclared_store_fails_at_the_section_store_key` in
`crates/spate-core/src/config/mod.rs`, and
`refuse_store_refuses_any_named_store` in
`crates/spate-core/src/config/component.rs`. Each store crate has
`a_store_of_another_kind_is_refused`: `crates/spate-kafka/src/store.rs`,
`crates/spate-sqs/src/store.rs`, `crates/spate-clickhouse/src/store.rs` and
`crates/spate-object-store/src/s3/config/tests.rs`.

## More information

- Landed in [#2620](https://github.com/spate-etl/spate/pull/2620) (the
  section) through [#2687](https://github.com/spate-etl/spate/pull/2687), the
  last connector to read a store, under
  [#2586](https://github.com/spate-etl/spate/issues/2586).
- [The configuration reference](../user/07-reference/configuration.mdx#stores)
  states the section's rules.
- [Adding a connector crate](../developer/06-connector-crate.md#take-the-connection-from-a-store-or-refuse-one)
  states how a connector reads its store.
