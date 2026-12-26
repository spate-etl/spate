---
description: "What rustdoc and an inline comment state, how code reads time, keeping a change to one purpose, and the reuse rule a change meets before it adds code."
---

# Code and comments

Write a comment for a senior Rust engineer who is new to this code.
A comment carries what the code beside it cannot show: the contract a caller relies on, or the reason a maintainer needs before changing a line.

Pull requests are squash-merged into `main` with an empty body, so a reason the next editor needs goes in the code.

## Rustdoc states the contract

Open an item's rustdoc with one sentence saying what the item does.
Add more only for what a caller relies on and the signature does not say: units, ordering, blocking, cancel safety, or an invariant the item upholds.

Add `# Errors`, `# Panics` and `# Safety` sections where they apply, and `# Examples` on a public entry point.
Open a module with a header that names what the module provides and its role in the crate.

The workspace lints warn on `missing_docs`, and `cargo xtask clippy` denies warnings, so it fails on a public item with no rustdoc.
The workspace lints also warn on `clippy::missing_errors_doc`, so the gate fails on a public function that returns `Result` and has no `# Errors` section.
The lint reads only a bare `Result` return type, so give a function that wraps its `Result` its section by hand, such as one that returns `Option<Result<…>>` or `impl Future<Output = Result<…>>`.

## An inline comment states why

Write an inline comment where the code cannot show its reason:

- A guard on a line that looks removable, such as a deliberate re-read, an `#[inline(never)]`, or an ordering that must hold.
- A constraint the code relies on and does not show, such as a lock held or an upstream behavior.
- A `// SAFETY:` comment on every `unsafe` block, naming the invariant that makes it sound.

The workspace lints warn on the clippy lint `undocumented_unsafe_blocks`, so `cargo xtask clippy` fails on an `unsafe` block with no `// SAFETY:` comment.
[Run `unsafe` code under Miri](04-writing-a-test.md#run-unsafe-code-under-miri) says which `unsafe` blocks also need a test that Miri runs.

Leave self-evident code without a comment.
When a change removes what a comment defended, remove the comment too.

## What never goes in a comment

Keep these out of every comment:

- History: old behavior, "now", upstream versions or advisory IDs.
- Callers: which ones, how many, how often.
- A tour of the control flow a reader can see.
- Line numbers.

The rejected alternative and how the change came about go in the pull request body.

A test's doc comment says what the test pins.
[Write the test's doc comment](04-writing-a-test.md#write-the-tests-doc-comment) gives the one line it may add.

## Read time through the clock module

Read the time through [`spate_core::clock`](repo:crates/spate-core/src/clock.rs), or `spate_core::clock::tokio` in code on the tokio runtime:

- Code with behaviour that depends on time takes an injected clock, so a test can move it.
- A read that must stay on real time, such as one that bounds a blocking vendor call, names `SystemClock`.
  In production code, a comment beside it says which wait it bounds.
- A duration that is only measured goes through `Stopwatch`.
- A wall-clock timestamp or an identifier comes from `wall_now`, and never feeds a deadline.

`clippy.toml` bans the direct reads, such as `Instant::now` and `SystemTime::now`, so `cargo xtask clippy` fails on one.
Test code follows the same rule and names `SystemClock`, with no comment needed.
[Tests that do not flake](05-flaky-tests.md#let-no-real-elapsed-time-decide-a-result-except-a-broker-timer) says when a test may depend on real time.

A site that cannot use the clock module, such as one in a crate that does without `spate-core`, keeps the direct read under an `#[expect(clippy::disallowed_methods, reason = "…")]` that says why.

Every banned method is one lint, so an `expect` for one ban hides every other banned call in its scope.
Put it on the smallest statement that holds the call.
When the call takes a closure or a future, bind that first:

```rust
let write = async move { /* … */ };
#[expect(clippy::disallowed_methods, reason = "the set aborts the task when it drops")]
let handle = tasks.spawn(write);
```

[ADR-0136](../adr/0136-clock-reads-go-through-spate-core-clock.md) has the reasons and what the ban does not reach.

## Keep a change to one purpose

Make one logical change per commit.
Implement the smallest change that solves the problem, and leave polish to a follow-up.
Change a dependency, the formatting or unrelated code only when the task needs it.

## Reuse before you add

Before you add a function, type, constant, check, default or seam, search `crates/*/src` and `test-support/` for one that does the same job.
Search by the trait it wraps, the type it holds and the words in its name.

When new code would repeat existing logic or a similar type, share the original:

- A copy within a crate moves onto one helper in the same change.
- A copy across crates moves to where [The workspace](02-workspace.md#put-shared-code-in-spate-core-unless-its-api-names-a-connector-type) says shared code lives.

## Related

- [Writing a test](04-writing-a-test.md) — where a test lives, and what its doc comment says.
- [The workspace](02-workspace.md) — what belongs in `spate-core`.
- [`CONTRIBUTING.md`](repo:CONTRIBUTING.md) — commit subjects, pull request titles and bodies, and the prose rules for comments, commit messages and pull request bodies.
