---
description: "Object-storage sources live in spate-object-store, one module and one feature per backend, so they share one client builder without a hidden API between crates."
---

# ADR-0122 — Object-storage backends share one crate, with a module and a feature for each

- **Status:** accepted
- **Date:** 2026-12-06
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

The S3 source lived in `spate-s3`, and the `object_store` client builder it
calls lived in `spate-object-store` as `#[doc(hidden)]` items. GCS and Azure
sources are planned, and each would reuse that builder and the S3 source's
lister, unit reader, fetch and framing. Where those shared parts live decides
how many hidden cross-crate APIs the object-storage sources carry, and which
container lanes a change to one backend selects. Feed backends are out of scope:
[ADR-0069](0069-feed-backends-live-in-their-own-crates.md) gives each its own
crate.

## Considered options

- One crate, `spate-object-store`, with a feature per backend (`s3` now) and a
  `source` feature for the pipeline source, the way `object_store` itself is
  laid out
- A shared crate for the client builder, a second shared crate for the pipeline
  source, and a thin crate per store

## Decision outcome

Chosen option: "one crate", because the backends share most of their code, and
one crate holds it behind ordinary `pub(crate)` items where the other option
needs two hidden APIs kept in step by hand.

Each backend is a public module named for it, behind a feature of the same name,
and the crate root names no backend. `spate_object_store::s3` holds the S3
source, and the facade's `spate::s3` re-exports that module. A crate that builds
a client without the pipeline source, such as a lookup table over object
storage, turns on a backend's feature alone and calls the hidden `build` at the
root.

[ADR-0088](0088-a-connector-builds-its-vendor-client-in-one-place.md) still
holds: the S3 client's one `from_env` is in `s3::layered`, and `build` is the
one entry other crates call.

### Consequences

- Good, because the HTTP connector and the S3 client's helpers are `pub(crate)`,
  and only `build` and the types its caller names stay hidden `pub`.
- Good, because a test the split needed in each crate, so that cargo-mutants ran
  it against its own package, is one test.
- Good, because a new object-storage backend is a module and a feature, with no
  crate, publish setup or label of its own.
- Bad, because a change to one backend's config or notification decoder selects
  every object-storage container suite once a second store has lanes, since
  change detection goes by crate.
- Bad, because a mutant anywhere in the crate runs the whole crate's suite.
- Bad, because the `s3` commit area retires, and object-storage changes are
  titled `object-store:`.

### Confirmation

`cargo xtask hack` builds each feature alone under `-D warnings`, so the `s3`
feature without `source` keeps building as the client alone. The `spate`
facade's `the_s3_source_items_are_at_the_facade_path` names each S3 source item
through `spate::s3`.

## Evidence

Of the 143 commits that touched `spate-s3` in the 90 days to 2026-12-06, 7
touched only its config or notification decoder, and 11 with the commits that
changed only its docs. These would select other stores' lanes under one crate
and not under a crate per store. 16 more touched only tests, benches or the
manifest, and count as well if the S3 container suites would have stayed in a
per-store crate. 43 of the 143 also touched `spate-core`, which selects every
suite either way. Counted by hand from `git log` and the hunks; no committed
rig.

Each package's suite under the nextest `mutants` profile took 9 to 10 seconds,
and both packages in one run took 10 to 11 seconds, so one crate adds about a
second per mutant. Measured on one macOS machine, three runs each; local
wall-clock is noisy, and this shows the order of size only.

## More information

- Landed in the pull request that closes #2598.
- [ADR-0069](0069-feed-backends-live-in-their-own-crates.md) keeps each feed
  backend in a crate of its own.
- [ADR-0088](0088-a-connector-builds-its-vendor-client-in-one-place.md) records
  where the client is built.
- [Adding a connector crate](../developer/06-connector-crate.md) states the
  export rule for a crate with a feature per backend.
