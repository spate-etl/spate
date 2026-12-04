---
description: "Pipeline is the only public way to assemble a pipeline. The layer it composes is crate-private, so one path is kept working."
---

# ADR-0119 — The `Pipeline` builder is the only public assembly path, and the layer below it is crate-private

- **Status:** accepted
- **Date:** 2026-12-03
- **Supersedes:** [ADR-0014](0014-pipeline-builder-as-primary-assembly.md) (in
  part: the lower layer staying public and semver-committed, and the builder
  documenting its exact desugaring);
  [ADR-0118](0118-admin-server-binds-when-the-pipeline-is-built.md) (in part:
  the bind kept in `PipelineRuntime::run` for manual assembly);
  [ADR-0109](0109-framework-sink-keys-sit-beside-the-component-key.md) (in part:
  `SinkOptions::resolve` being public for a pipeline assembled from the
  primitives)
- **Superseded by:** —

## Context and problem statement

`Pipeline` composes a lower layer that was public and semver-committed:
`PipelineRuntime::new`, `SinkPool`, `SinkRuntime`, `metrics_settings` and the
items that feed them. Since
[ADR-0118](0118-admin-server-binds-when-the-pipeline-is-built.md) the builder
does things that layer cannot: it binds the admin server before `run` and takes
readiness inputs. `SinkPool::spawn` also skipped `SinkPoolConfig::validate`,
which the builder runs. Keeping the layer public means adding public surface to
close each such gap, or keeping a growing list of things only the builder does.

## Considered options

- Keep the layer public and extend it until it matches the builder.
- Keep the layer public and document what only the builder does.
- Keep the layer for tests only, behind the `testing` feature and
  `#[doc(hidden)]`.
- Make the layer crate-private, so the builder is the only public path.

## Decision outcome

Chosen option: "Make the layer crate-private", because no user is known to
depend on it, and otherwise every builder feature has to be kept working on two
paths. Spate is at 0.x, so the change ships as a breaking change in a minor
release.

These leave the public API: `PipelineRuntime::{new, with_options,
with_io_runtime, with_feed, with_seeded_feed}`, `metrics_settings`,
`SinkRuntime`, `SinkDrainFn`, `SinkPool`, `SinkFailures`, `SinkShardMetrics`
with `FlushReason` and `BackoffGuard`, `SinkParts::effective_replica_labels`,
`ChainCtx::{new, with_sink}`, `SinkOptions::resolve` and `ResolvedSink`.
`PipelineRuntime` stays public as the type `Pipeline::into_runtime` returns,
with `shutdown_handle` and `run`.

The tests that used the layer from outside `spate-core` moved: the sink pool's
allocation test into `spate-core`'s unit tests, and the ClickHouse
`Distributed` parity tests onto the builder. Neither needs more than the public
API, so the `testing` feature keeps nothing for them.

An embedding host keeps its own `tracing` subscriber and metrics exporter.
`telemetry::init` keeps a global subscriber that is already installed, and the
builder's exporter install over another recorder warns and returns a detached
handle.

### Consequences

- Good, because one assembly path is kept working, and a builder feature needs
  no public counterpart.
- Good, because the only path that spawns a sink pool validates its
  configuration first.
- Bad, because five things only the lower layer allowed are gone: a tokio
  runtime the caller configures, a drain that is not a `SinkPool`, an in-flight
  budget the caller builds, a pool holding values `SinkPoolConfig::validate`
  refuses, and skipping `telemetry::init`, which installs Spate's subscriber
  process-wide when no global one exists. Each comes back as a builder option,
  on its own issue, when someone needs it.
- Bad, because comparable projects that ship as a library keep a committed
  lower layer, and this departs from that convention.

### Confirmation

Structural: the items are `pub(crate)`, so no crate outside `spate-core` can
name them, and the workspace's `unreachable_pub` lint flags a `pub` item left
inside one.

## Evidence

With the items crate-private, a check of the whole workspace over all targets
and features failed only in the `manual_assembly` example and the ClickHouse
parity tests. On crates.io, only Spate's own crates depend on `spate-core`, and
nothing depends on `spate`; this counts published crates only. No issue or
pull request records a user assembling a pipeline by hand. Found by the
compiler, the crates.io reverse-dependency list and a search of issues and pull
requests at the time of the decision.

Among comparable stream processors, those that ship as a library keep a
committed lower layer, and those that narrowed one later paid with a major
version or a deprecation cycle. Those that ship as a service keep assembly
internal or for tests only. Recorded from each project's source and changelog;
no rig.

## More information

- Landed in the pull request that closes issue #2519.
- [ADR-0014](0014-pipeline-builder-as-primary-assembly.md) — the builder as the
  primary assembly path.
- [ADR-0118](0118-admin-server-binds-when-the-pipeline-is-built.md) — the admin
  server binding when the pipeline is built.
- [Assembling a pipeline](../user-guide/03-guides/assembling-a-pipeline.mdx) —
  the builder in use.
