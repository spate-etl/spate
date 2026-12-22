---
description: "A release keeps the names, values and behavior that code, configs, dashboards and policies depend on. Log lines and error text can change."
---

# ADR-0135 — Compatibility covers what a machine matches on, and no log or error text

- **Status:** accepted
- **Date:** 2026-12-22
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

A changelog fragment that opens with `**Breaking:**` announces a break
([ADR-0048](0048-changelog-fragments-are-the-release-signal.md)), and nothing
said what counts as one. Each pull request decided on its own. A renamed metric
label value and a changed `User-Agent` were marked. Two reworded warnings were
not, though their entries told operators to update log searches. One warning
whose cause moved into a field was.

The user guide quotes log messages, so an operator can reasonably alert on one.
Does the promise cover log lines, and does it cover a change in behavior that
renames nothing?

## Considered options

For log lines:

- No log line is covered.
- The log messages and field names that the docs quote are covered, each pinned
  by a test.
- Only the field names of those lines are covered.

For behavior:

- A change that an existing setup has to act on is breaking, whether or not a
  name changes.
- Only the listed names and values are covered.

## Decision outcome

Chosen options: "No log line is covered" and "A change that an existing setup
has to act on is breaking".

A log line and an error's text are written for a person, and rewording them is
how they improve. Covering the quoted lines would make quoting one in the docs a
commitment, and each would need a test that pins its words. Covering the field
names alone gives an operator little, because a query needs the message or the
target to find the line. Metrics and error kinds give a program bounded values
to match on.

A list of names alone would leave out breaks that already ship with the marker,
such as a config value that a new ceiling refuses.

### Consequences

- Good, because rewording a message is an ordinary changelog entry.
- Good, because a contributor and a reviewer read one page to choose the marker.
- Bad, because some failures appear only in the log
  ([#2873](https://github.com/spate-etl/spate/issues/2873)). One is a failed
  flush of stored commits, during a revocation or when a signal stops the run.
  Another is an idle replica that fails its readiness probe while its shard
  still answers.
- Bad, because a partition that stops fetching has a gauge of its own only with
  `metrics.per_partition_detail` on. By default its lag is the covered signal.
- Bad, because the behavior rule needs judgment for each change.

### Confirmation

`cargo xtask semver-checks` holds the Rust API, except hidden items and
proc-macro crates. Review holds the rest.

## More information

- [Compatibility](../user-guide/07-reference/compatibility.mdx) states the
  promise.
- [#2827](https://github.com/spate-etl/spate/issues/2827) raised the question.
- [ADR-0011](0011-msrv-and-dependency-policy.md) sets the minimum Rust version
  policy, and which dependency types the public API can carry.
