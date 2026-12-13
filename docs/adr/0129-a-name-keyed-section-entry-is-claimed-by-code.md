---
description: "Code claims each entry of a name-keyed config section it reads, and a pipeline with an entry nothing claimed fails startup instead of warning."
---

# ADR-0129 — Code claims each name-keyed config entry it reads, and an unclaimed entry fails startup

- **Status:** accepted
- **Date:** 2026-12-06 (recorded 2026-12-13)
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

Some sections of a pipeline file hold entries that `spate-core` never reads
itself: the `lookups:` and `stores:` maps, a sink's `encoder:` block, and the
`custom:` map. The program's code, or a connector it builds, reads each entry
by name. An entry that nothing reads is most often a misspelled name or code
that was never wired in, and the pipeline would run without it. The question
is how the builder learns which entries were read, and what it does with one
that was not.

## Considered options

- Code claims an entry through a `Pipeline::claim_*` method, the builder
  records each claim, and `into_runtime` fails on a declared entry nothing
  claimed
- The same record, with a warning in place of the failure, as for a declared
  sink that nothing installed
- No record: an unread entry is silently ignored

## Decision outcome

Chosen option: "claim, and fail on an unclaimed entry", because an entry a file
declares and nothing reads is a mistake the operator can only find by its
absent effect, and a failure at startup names it.

The builder keeps one record of claims, keyed by section and entry name. Each
section has its own claim method: `claim_lookup`, `claim_store`,
`claim_encoder` and `claim_custom`. A claim of an undeclared name fails at
once, with the declared names. `into_runtime` checks every section before any
pipeline thread starts, and names the first unclaimed entry in its section's
order.

A second claim of a lookup fails with `BuildError::DuplicateLookup`, because
the claimer builds a table and its metrics from the entry, and those are built
once. A store, an encoder block and a `custom:` entry are config blocks the
claimer only reads, so they may be claimed any number of times. A store named
by a section with `store:` counts as claimed.

The nearer peer is `feed:`, which fails startup when the source reads no feed.
A declared sink that nothing installed only warns, and only when it sets
framework blocks, because one file may serve several binaries that install
different sinks.

### Consequences

- Good, because a misspelled entry name or an entry no code reads fails at
  startup with its path, such as `lookups.geo` or `custom.routing`.
- Good, because a new name-keyed section adds one claim method and one check,
  through the same record.
- Bad, because one file cannot serve two binaries when only one of them reads
  an entry. The other must claim it or the file must be split.
- Bad, because the rule differs from the one for an uninstalled sink, which
  warns.

### Confirmation

`into_runtime_refuses_an_unclaimed_lookup`,
`into_runtime_refuses_an_unused_store`,
`into_runtime_refuses_an_unclaimed_encoder_on_an_installed_sink` and
`into_runtime_refuses_an_unclaimed_custom_entry` in
`crates/spate-core/src/pipeline/builder.rs`.

## More information

- Landed with the `lookups:` section in
  [#2590](https://github.com/spate-etl/spate/pull/2590) (commit `e977ee77b`),
  which closes [#682](https://github.com/spate-etl/spate/issues/682). The
  `custom:` section joined it in the pull request that closes
  [#2570](https://github.com/spate-etl/spate/issues/2570).
- [ADR-0125](0125-encoder-options-sit-beside-the-sink-component.md) and
  [ADR-0126](0126-a-connection-is-a-named-store.md) apply this check to
  `encoder:` and `stores:`.
- [ADR-0130](0130-the-programs-own-settings-sit-in-custom.md) records the
  `custom:` section.
- [The configuration reference](../user-guide/07-reference/configuration.mdx#lookups)
  states the rules for each section.
