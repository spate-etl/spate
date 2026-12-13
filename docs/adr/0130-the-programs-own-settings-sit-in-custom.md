---
description: "Settings for the program's own non-connector code sit in a custom: section the framework never reads, decoded in main and handed to the chain factory."
---

# ADR-0130 — The program's own settings sit in a `custom:` section, decoded in `main` and handed to the chain factory

- **Status:** accepted
- **Date:** 2026-12-13
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

The program's own operators and other code that is not a connector have settings
that change per deployment: values to mask, a salt, a routing table.
[ADR-0009](0009-yaml-configuration-with-opaque-passthrough.md) chose YAML
because a rebuild to change a broker address is not viable in a container image,
and the same holds for these values. `PipelineConfig` and every connector body
refuse unknown keys, and `ChainCtx` carries no configuration, so the pipeline
file had no place for them. The question is where in the pipeline file these
settings sit, and how they reach the operators that use them.

## Considered options

- A top-level `custom:` map that the framework never reads, decoded in `main`
  with `Pipeline::claim_custom` and handed to the chain factory's closure
- `ChainCtx` carrying the section, decoded in the chain factory
- A key inside a connector's body, which the connector passes on
- No file form: environment variables or a second file the program reads

## Decision outcome

Chosen option: "a top-level `custom:` map decoded in `main`", because the
values then get what a connector section gets: `${VAR}` interpolation, errors
that name the key under `custom.<name>`, redacted `Debug` output and a startup
failure for an entry nothing read, under
[ADR-0129](0129-a-name-keyed-section-entry-is-claimed-by-code.md).

The framework interpolates the section with the rest of the file and applies
no rule to an entry's body. `claim_custom::<T>` decodes the entry into the
program's own type, so the type decides which keys it accepts. A value reaches
operators through the chain factory's closure: a read-only value behind an
`Arc`, and a stage with its own state built per thread from a clone.
`ChainCtx` stays as it was.

`ChainCtx` carrying the section was set aside for three reasons. The chain
factory cannot fail, so a decode error found inside it could only panic. It
runs inside `PipelineRuntime::run`, after the sink workers have started. And
it runs once per pipeline thread, so each body would be decoded once per
thread.

A key inside a connector's body would tie an operator's settings to a
connector they have nothing to do with, and every bundled connector refuses
unknown keys. Environment variables lose types, nesting and the refusal of a
misspelled key. A second file loses interpolation and adds a file per
deployment.

The section holds settings for code that is not a connector. Topology stays in
code: the program may branch on a value it reads, and the framework builds
nothing from the section, which keeps
[ADR-0014](0014-pipeline-builder-as-primary-assembly.md)'s choice against a
tag-to-constructor registry.

### Consequences

- Good, because a deployment changes an operator's settings without a rebuild,
  with the same interpolation and error paths as every other section.
- Good, because a bad entry fails in `main`, before any sink is installed, when
  the program claims it there.
- Bad, because the framework cannot refuse a misspelled key inside an entry.
  Only a type that sets `#[serde(deny_unknown_fields)]` does.
- Bad, because a message the program's own `Deserialize` builds with
  `Error::custom` reaches the error as written, so the framework's redaction of
  rejected values covers only serde's own messages.

### Confirmation

`a_misspelt_custom_key_is_named_under_its_entry`,
`a_custom_decode_error_omits_the_value` and
`custom_debug_shows_keys_and_hides_values` in
`crates/spate-core/src/config/mod.rs`, and
`into_runtime_refuses_an_unclaimed_custom_entry` in
`crates/spate-core/src/pipeline/builder.rs`.

## More information

- Landed in the pull request that closes
  [#2570](https://github.com/spate-etl/spate/issues/2570).
- [Configuring pipelines](../user-guide/03-guides/configuring-pipelines.mdx#custom)
  shows the section, and
  [the configuration reference](../user-guide/07-reference/configuration.mdx#custom)
  states its rules.
