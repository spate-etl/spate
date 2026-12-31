---
description: "The published crates and the unpublished members, what belongs in spate-core, where the engine's properties are written down, and where everything else lives."
---

# The workspace

The workspace's members are listed in the root `Cargo.toml`, and every one of them shares its version and its minimum Rust version.

## The published crates

The framework crates are `spate`, `spate-core` and `spate-test`.
A connector crate holds one or more connectors, and features of the `spate` crate turn them on.
The table under "Connectors by role" in [`crates/spate/README.md`](repo:crates/spate/README.md) lists each connector with its feature and its crate.

One more crate is published and is not in that table: `spate-clickhouse-derive`, the proc macro behind `#[derive(ClickHouseRow)]` in `spate-clickhouse`.

Each published crate lives under `crates/<name>/`.
An application depends on `spate` alone, and turns a connector on by its feature.

## The unpublished members

These members set `publish = false`:

| Path | Package | What it holds |
| --- | --- | --- |
| `xtask/` | `spate-xtask` | The repository automation that `cargo xtask` runs: the gates, CI's change detection and the release tooling. Its library lets a test read a pinned container image without running `cargo` |
| `bench/` | `spate-bench` | The wall-clock A/B benchmark harness |
| `bench/pipeline/` | `spate-pipeline-bench` | Wall-clock benches of pipelines that run through more than one connector crate |
| `bench/threads/` | `spate-threads-bench` | The thread check's pipeline: Kafka to Avro to ClickHouse Native, run at 8 and 16 threads under the glibc arena probe |
| `fuzz/` | `spate-fuzz` | The libFuzzer targets, which build on nightly |
| `test-support/` | `spate-test-support` | Helpers that only this repository's tests and benches use, such as reading a pinned container image |
| `test-support/kafka-client/` | `spate-test-kafka-client` | Drives the Kafka source and sink against a broker, for the Kafka tests and the client that `tls_system_ca` builds in a container |
| `test-support/kafka-read/` | `spate-test-kafka-read` | Reads a topic's messages under `spate-test`'s wait, for the Kafka tests |
| `test-support/s3-feed/` | `spate-test-s3-feed` | The S3 feed-worker harness for the SQS and Kafka feed tests |
| `examples/lambda-s3/` | `spate-example-lambda-s3` | An AWS Lambda function that reads one SQS batch of S3 notifications per invocation |

## Put shared code in `spate-core`, unless its API names a connector type

When two crates need the same mechanism, it lives in `spate-core`, within the limits [INV-6](11-invariants.md) sets on its public API.
A mechanism with an API that names a vendor client's types is shared through `#[doc(hidden)]` items, outside the semver promise.
`spate-object-store` holds those items for `object_store` clients beside its object-storage sources.
A helper that only this repository's tests and benches need goes in `test-support/`.

**Why:** `spate-core`'s public API is part of Spate's semver promise.
A 0.x dependency can break its own API in a minor release, and a connector type changes with its connector.
INV-6 states where each is kept out of that API.

Do not copy code between crates.
A change that would add a second copy moves the first one to `spate-core`, the hidden items of the crate that owns the vendor client, or `test-support/`.
[Reuse before you add](08-code-and-comments.md#reuse-before-you-add) says how to find the first copy.

## Where the engine's properties are written down

- [`docs/developer/11-invariants.md`](11-invariants.md) numbers the properties the engine holds to, and is the only place they are stated in full.
  Cite a property by its number, such as INV-6.
  The pull request template asks which numbers a change touches.
- [`docs/adr/`](../adr/README.mdx) holds the architecture decision records, one file per decision.
  A record is revised in place until a release contains it.
  After that it is never rewritten: a later record supersedes it, and both stay.
  `cargo xtask adr new <slug>` starts a record from `docs/adr/_template.md`, which states when a decision needs one.
- [Architecture](../user/02-concepts/01-architecture.mdx) in the user guide describes how the engine is put together today.
- [`docs/user/07-reference/metrics.md`](../user/07-reference/metrics.md) lists every metric family and its labels.
- [Instrumenting connectors § Contracts](../user/06-extending/instrumenting-connectors.mdx#contracts) states how a metric family or label key is named, in the framework and in every connector.

## Where the rest of the repository lives

| Path | What it holds |
| --- | --- |
| `crates/spate/examples/` | The runnable examples, indexed in their `README.md` |
| `examples/docker/` | The container image a deployment builds from |
| `ci/` | The pinned service images the container suites run against, one directory per service |
| `toolchains/` | The dated nightly and the exact stable release that some CI jobs install, one `rust-toolchain.toml` each |
| `changelog.d/` | One changelog fragment per pull request, assembled into `CHANGELOG.md` at release |
| `docs/` | The user guide, this guide, the decision records, the invariants and the metrics |
| `website/` | The Docusaurus site that renders `docs/` |
| `handbook/` | The rules for writing outside the code, such as a blog post |
| `.github/` | The workflows, the shared actions, the issue forms and the pull request template |
| `.githooks/` | The `commit-msg` hook |
| `.config/nextest.toml` | The test profiles |
| `.cargo/` | The `cargo xtask` alias and the cargo-mutants settings |

## Related

- [`ci/README.md`](repo:ci/README.md) — the services, their lanes and what CI runs of each.
- [`changelog.d/README.md`](repo:changelog.d/README.md) — when a change needs a fragment, and how to write one.
- [Code and comments](08-code-and-comments.md) — the reuse rule in full.
