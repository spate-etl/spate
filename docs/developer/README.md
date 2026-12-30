---
description: "How this repository is built, tested and reviewed, for a Rust engineer who opens a first pull request here, with the documents that own the rest."
---

# Developer guide

This guide says how this repository is built, tested and reviewed, and states the properties that the engine holds to.

## Who this guide is for

It is written for a Rust engineer about to open a first pull request here.
It assumes you know async Rust, threads, cargo and git, and that this repository's tooling and test harnesses are new to you.

[`CONTRIBUTING.md`](repo:CONTRIBUTING.md) says how a change is proposed and how it lands.
This guide says how the work is done.

## Read in this order

1. [Set up your clone](01-getting-started.md) — install the toolchain and the tools the gates call, and run the gates once.
2. [The workspace](02-workspace.md) — the crates, what belongs in `spate-core`, and where the rest of the repository lives.
3. [Commands and CI](03-commands.md) — the working loop, what `cargo xtask ci` runs, what CI adds, and how CI picks what to run.
4. [Writing a test](04-writing-a-test.md) — where a test lives, which harness to use, and the tools that check a test reaches the code.
5. [Tests that do not flake](05-flaky-tests.md) — the rules that keep a test passing on every CI runner, and what to do when one fails there.
6. [Adding a connector crate](06-connector-crate.md) — the conventions a shipped connector's public surface follows, and what its crate carries beyond its source.
7. [Performance](07-performance.md) — the allocation-free per-record path, and the benchmark tiers that measure a change.
8. [Code and comments](08-code-and-comments.md) — what rustdoc and a comment state, the sentence rules for docs, rustdoc and comments, and the reuse rule.
9. [Documentation](09-documentation.md) — where a page under `docs/` belongs, how it is written, and how its code examples are rendered.
10. [Before you open a pull request](10-before-review.md) — the checks a review runs, so you can run them first.
11. [Spate invariants](11-invariants.md) — the numbered properties the engine holds to, which the other pages cite.

## Where the rest lives

A fact has one home.
A page here links the document that owns a fact, and does not restate it.

| Document | What it owns |
| --- | --- |
| [`CONTRIBUTING.md`](repo:CONTRIBUTING.md) | Issue assignment, the pull request title rule, the body template, the prose rule for commits and bodies, and the invariants cited by number |
| [`AI_POLICY.md`](repo:AI_POLICY.md) | What a contribution has to withstand, however it was produced, and the rules for agentic contributions |
| [`RELEASING.md`](repo:RELEASING.md) | Milestones, priorities and the release process |
| [`SECURITY.md`](repo:SECURITY.md) | The threat model and the disclosure route |
| [`ci/README.md`](repo:ci/README.md) | The pinned service images and their lanes |
| [`changelog.d/README.md`](repo:changelog.d/README.md) | When a change needs a changelog fragment, and how to write one |
