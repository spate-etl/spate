---
description: "The builder binds the admin server in Pipeline::from_config, so probes answer during assembly, and takes readiness inputs. ADR-0119 narrows it."
---

# ADR-0118 — The admin server binds when the pipeline is built, so probes answer during assembly

- **Status:** accepted
- **Date:** 2026-12-02
- **Supersedes:** [ADR-0014](0014-pipeline-builder-as-primary-assembly.md) (in
  part: the desugaring into public primitives being exact)
- **Superseded by:**
  [ADR-0119](0119-the-builder-is-the-only-public-assembly-path.md), for the
  bind kept in `PipelineRuntime::run` for manual assembly

## Context and problem statement

`PipelineRuntime::run` binds the admin server after the pipeline threads start.
Work done between `Pipeline::from_config` and `run`, such as a lookup table's
first load or a `Pipeline::block_on` call, runs with `/healthz`, `/readyz` and
`/metrics` unanswered. A Kubernetes liveness probe on `/healthz` then restarts
the pod if that work takes longer than the probe's failure budget. A connector
also has no way to hold `/readyz` at 503 until its own startup work is done.

## Considered options

- Bind in `Pipeline::from_config`, and keep the bind in `PipelineRuntime::run`
  for manual assembly.
- Bind in `from_config` through a public handoff that a manual assembly can also
  call.
- Keep the bind in `run` and document a `startupProbe` sized to the longest
  startup.

## Decision outcome

Chosen option: "Bind in `Pipeline::from_config`, and keep the bind in
`PipelineRuntime::run` for manual assembly", because it answers the probes
during assembly without adding public surface to a lower layer that no user is
known to depend on.

`from_config` binds `admin.listen` and starts the metrics upkeep. A taken
address fails the build as `BuildError::AdminBind`. Liveness answers 200 until
`run` starts the pipeline threads and arms it with their heartbeats. Readiness
is a set of named inputs: the source assignment, the sink connection, and any
input a caller registers with `Pipeline::readiness_input`. A 503 from `/readyz`
names each input that is not ready.

The handoff from the builder to the runtime is crate-private. A manual assembly
still binds in `run` and cannot register a readiness input. This is an exception
to [ADR-0014](0014-pipeline-builder-as-primary-assembly.md)'s rule that the
builder composes only public primitives, and the manual assembly guide states
it.

[ADR-0049](0049-coordination-section-in-the-pipeline-config.md)'s Confirmation
says `run` calls the coordination hook before the admin server binds. That
order holds under manual assembly. Under the builder the server is already
bound when `run` calls the hook, and a section the source refuses still fails
the start.

### Consequences

- Good, because a long load before `run` no longer trips a liveness probe, and
  `/metrics` serves the load's own series while it runs.
- Good, because an operator reading `/readyz` sees which condition holds a pod
  out of service.
- Good, because the public API gains only `Pipeline::admin_addr`,
  `Pipeline::readiness_input` and `ReadinessInput`.
- Bad, because the builder now does something no public primitive does, so the
  desugaring in the manual assembly guide is no longer exact.
- Bad, because two code paths start the admin server: the builder and the
  runtime under manual assembly. Both call one function.
- Bad, because a pipeline built and never run holds `admin.listen` until it is
  dropped, so a process that only lists or validates must set
  `admin.listen: none`.

### Confirmation

`crates/spate-core/tests/admin_before_run.rs` checks the probes answer before
`run` and that a readiness input holds `/readyz`.
`crates/spate-core/tests/admin_single_bind.rs` checks a builder run binds one
server. The manual-assembly path keeps the tests that bind in `run`.

## Evidence

Inside this repository, the only caller of `PipelineRuntime::new` outside
`spate-core`'s own unit tests is the `manual_assembly` example. No issue or pull
request records a user assembling a pipeline by hand. Found by searching the
source tree, issues and pull requests at the time of the decision.

Among comparable stream processors, those that ship as a library keep a
committed lower layer, and one of them leaves its HTTP server off in that layer
and lets the host supply its own. Those that ship as a service keep assembly
internal or for tests only. Recorded from each project's source and changelog;
no rig.

## More information

- Landed in the pull request that closes issue #684.
- [ADR-0014](0014-pipeline-builder-as-primary-assembly.md) — the builder as the
  primary assembly path.
- [Manual assembly][manual-assembly]
  — what only the builder does.
- [Docker](../user-guide/05-deployment/docker.mdx) — the probes and how to wire
  them.

[manual-assembly]: https://github.com/spate-etl/spate/blob/bed0b0c449e34f5c5be36a281c639451934425f9/docs/user-guide/03-guides/manual-assembly.mdx#what-only-the-builder-does
