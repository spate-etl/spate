---
description: "A config field or map whose value is a credential holds spate_core::config::Secret, which prints <redacted> and has no Display or Serialize."
---

# ADR-0127 — A credential in a connector's config is held in `Secret`, so formatting or serializing the config cannot print it

- **Status:** accepted
- **Date:** 2026-12-10 (recorded 2026-12-11)
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

Connector configs held credentials in `pub` fields and `pub` maps of plain
`String`: the ClickHouse login password and query `settings`, the Kafka store's
`rdkafka` map, the `s3` store's `object_store` map and the schema registry's
password ([#2682](https://github.com/spate-etl/spate/issues/2682)). A
hand-written `Debug` that printed each value through
`spate_core::config::redact` was the only guard. Code that read such a field
and formatted it, or derived `Serialize` on a type holding it, printed the
secret. The question is what type a config field or map holds when its value is
a credential.

## Considered options

- Keep `String`, with a hand-written `Debug` through `redact` on every holder
- A core newtype, `spate_core::config::Secret`, whose `Debug` prints
  `<redacted>`, with no `Display` and no `Serialize`, read through one method
- The same newtype, also implementing a `Display` that prints `<redacted>`
- The same newtype, also clearing its memory on drop
- `secrecy`'s `SecretString`
- For a passthrough map: a `SecretMap` newtype with its own accessors, or
  `Secret` only on the named fields, leaving the maps `String`

## Decision outcome

Chosen option: "a core newtype with no `Display` and no `Serialize`", because
the type a field holds then keeps its value out of every formatting and
serializing path, and a holder needs no hand-written code to stay redacted.

A password is an `Option<Secret>`. A passthrough map whose keys can name a
credential, such as `sasl.password` in `rdkafka` or `aws_secret_access_key` in
`object_store`, holds `Secret` values, `BTreeMap<String, Secret>`. Its derived
`Debug` shows each key and redacts each value. A client reads the plaintext
with `Secret::expose` at the call that hands it over.

The rule covers a field or map whose value is a credential. A URL field is
outside it: a ClickHouse replica, the object-store source's `url`, the SQS
queue URL and the schema registry URL stay `String`. Each refuses userinfo at
load and prints through `redact::url` in a hand-written `Debug`. A ClickHouse
URL that carries a `user` or `password` query parameter is not refused yet;
[#2216](https://github.com/spate-etl/spate/issues/2216) tracks it.

The Kafka source, sink and feed keep their own `rdkafka` maps as `String`.
Each refuses every connection property at load (`security.protocol`,
`ssl.*`, `sasl.*` and their `enable.` forms), which belongs in the store, so
no credential reaches them. The client reads the store's `Secret` map merged
with the component's.

The other options were set aside for these reasons:

- A `Display` would let a `Secret` reach an API bound on `Display`, such as an
  HTTP client's basic-auth password, and send `<redacted>` in place of the
  password. With none, that call does not compile.
- Clearing memory protects only the copy Spate holds. The client libraries
  keep plaintext copies of their own: the `object_store` builder, rdkafka's
  `ClientConfig`, and the pipeline's raw config.
- `SecretString` has no `PartialEq`, which the config types derive, and its
  purpose is clearing memory. It is a 0.x crate, and a `pub` config field would
  put its type in `spate-core`'s public API, which INV-6 rules out.
- A `SecretMap` adds accessors that a map of `Secret` values already has.
  Typing only the named fields leaves the credentials a passthrough map carries
  in `String`.

### Consequences

- Good, because no formatting or serializing of a config prints a credential
  held in such a field or map.
- Good, because a holder can derive `Debug`, and a type holding a `Secret`
  fails to compile if it derives `Serialize`.
- Good, because the plaintext is read only through `Secret::expose`, which a
  search finds.
- Bad, because a value is not cleared from memory, and the client libraries
  hold plaintext copies for the life of the client.
- Bad, because every value in a passthrough map prints `<redacted>`, the
  harmless ones such as a region or a timeout included.
- Bad, because code that builds a config converts each value with `.into()`
  and reads it with `expose()`.
- Neutral, because a URL field still relies on a hand-written `Debug` and a
  load-time check.

### Confirmation

Two `compile_fail` doctests on `Secret` in
`crates/spate-core/src/config/secret.rs`: a type holding a `Secret` cannot
derive `Serialize`, and a `Secret` cannot reach an API that takes `Display`.
`a_section_decodes_into_secrets_whose_debug_matches_the_adapters` in the same
file pins the derived `Debug` of a map of `Secret` values.

Nothing mechanical makes a new credential field use `Secret`. That rests on the
rules [Spell a login `username` and `password`][login] and
[Name the client passthrough map][passthrough].

[login]: ../developer/06-connector-crate.md#spell-a-login-username-and-password
[passthrough]: ../developer/06-connector-crate.md#name-the-client-passthrough-map-for-the-system-that-defines-its-keys

## More information

- Landed in [#2695](https://github.com/spate-etl/spate/pull/2695) (the type),
  then [#2704](https://github.com/spate-etl/spate/pull/2704) (ClickHouse),
  [#2707](https://github.com/spate-etl/spate/pull/2707) (Kafka) and the pull
  request that closes [#2682](https://github.com/spate-etl/spate/issues/2682)
  (the `s3` store). The schema registry store from
  [#2706](https://github.com/spate-etl/spate/pull/2706) holds its password in
  `Secret` from the start.
- [ADR-0126](0126-a-connection-is-a-named-store.md) puts each connection's
  credentials in a store, where this rule types them.
- [Building a vendor client](../user-guide/06-extending/vendor-clients.mdx#redaction)
  shows a connector author how to hold a credential.
- [#2699](https://github.com/spate-etl/spate/issues/2699) reads a credential
  from a mounted file, and
  [#2684](https://github.com/spate-etl/spate/issues/2684) would add identity
  keys to the `sqs` store, which this rule covers.
