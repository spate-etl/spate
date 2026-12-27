---
description: "A release keeps the names, values and behavior that the last release's docs state. Undocumented behavior, log lines and error text can change."
---

# ADR-0135 — Compatibility covers what a machine matches on, and no log or error text

- **Status:** accepted
- **Date:** 2026-12-27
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

A fix can also stop a setup that worked by accident. Marking each of those hides
the entries that need care on an upgrade: 95 of the 172 entries in 0.6.0 carry
the marker.

## Considered options

For log lines:

- No log line is covered.
- The log messages and field names that the docs quote are covered, each pinned
  by a test.
- Only the field names of those lines are covered.

For behavior:

- The docs of the last release are the contract. A change to a documented name,
  value or default is breaking, and so is a change in documented behavior that a
  setup following the docs has to act on.
- A change that any existing setup has to act on is breaking, whether or not the
  docs described what the setup relied on.
- The docs are the contract, and refusing a config that used to work is breaking
  as well.
- Only the listed names and values are covered.
- Only the Rust API is covered.

## Decision outcome

Chosen options: "No log line is covered" and "The docs of the last release are
the contract".

A log line and an error's text are written for a person, and rewording them is
how they improve. Covering the quoted lines would make quoting one in the docs a
commitment, and each would need a test that pins its words. Covering the field
names alone gives an operator little, because a query needs the message or the
target to find the line. Metrics and error kinds give a program bounded values
to match on.

Counting every setup that has to act marks fixes to behavior that was never
supported. One example is a row type that the ClickHouse sink refuses on any
record, where it already refused the type when the first record held a value.
The marker then says little about which entries need care.

Marking a refusal because the config used to work has the same fault. Whether a
config worked depends on each deployment, and a reviewer cannot look it up. What
the docs said can be looked up at the release tag.

A list of names alone would let a documented retry or delivery behavior change
with no marker. The Rust API alone would let a renamed config key stop a
pipeline, or a renamed metric empty a dashboard, with no marker.

An entry without the marker can still ask for a change. Its last paragraph says
so, because a second marker could be overused in the same way.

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
- Good, because the marker names the entries that break what the docs promised.
- Bad, because a setup that relied on undocumented behavior can stop at an
  upgrade whose entry has no marker.
- Bad, because an author and a reviewer have to read the last release's docs to
  choose the marker, and a gap in the docs decides against it.

### Confirmation

`cargo xtask semver-checks` holds the Rust API, except hidden items and
proc-macro crates. Review holds the rest.

## More information

- [Compatibility](../user-guide/07-reference/compatibility.mdx) states the
  promise.
- [#2827](https://github.com/spate-etl/spate/issues/2827) raised the question
  about log lines, and
  [#3018](https://github.com/spate-etl/spate/issues/3018) the one about fixes to
  unsupported behavior.
- [Before you open a pull request](../developer/10-before-review.md#choose-the-breaking-marker)
  has worked examples.
- [ADR-0011](0011-msrv-and-dependency-policy.md) sets the minimum Rust version
  policy, and which dependency types the public API can carry.
