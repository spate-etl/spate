---
description: "Code reads the time through spate_core::clock, and clippy.toml bans the direct reads in every crate, tests included."
---

# ADR-0136 — Every clock read goes through `spate_core::clock`, and direct reads are banned

- **Status:** accepted
- **Date:** 2026-12-26
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

Code with behaviour that depends on time holds an injected clock from
`spate_core::clock`, so a test moves time instead of waiting for it. A direct
`Instant::now()` compiles anywhere and skips that clock. The only guard was a
test in `spate-core` that scanned the text of its own `src/` for direct reads.
Nothing checked the connectors, the test helpers, the benches or any test. #1507
asked for one rule across the workspace.

Some reads have to stay on real time: a deadline that bounds a blocking
librdkafka call, the hang bound of a test, and the clock types themselves.

## Considered options

For the check:

- Keep the text scan, in `spate-core` alone or widened to every crate
- Ban the direct reads in `clippy.toml`

For test code under a ban, which reads real time often and safely:

- Allow direct reads with an `expect` on each test module
- Allow them with an `expect` on each function or statement
- Read the system clock by name, through `SystemClock`, as production code does

## Decision outcome

Chosen option: "Ban the direct reads in `clippy.toml`", with test code naming
`SystemClock`, because clippy resolves each call to its path in every crate and
target, and one spelling for a real read means almost no site needs an
exemption.

The `disallowed-methods` entries cover `now` and `elapsed` on the `Instant`
types of std and tokio and on `SystemTime`, and the wall-clock reads of `chrono`
and `time` that compile in this workspace. `SystemClock.now()`, `Stopwatch` and
`wall_now()` replace them.

A direct read stays, under an `expect` that says why, in these places:

- `SystemClock::now` in both clock modules and `wall_now`, which every other
  read goes through.
- A test in `spate-core`'s `rng.rs` that checks `wall_nanos` against a read of
  its own.
- `xtask`, `spate-test-support` and `spate-test-kafka-read`, which do without
  `spate-core`.
- The Lambda example, where the handler compares the time with a deadline Lambda
  states in wall-clock time.
- The tests that pin that an entry in `clippy.toml` resolves.

An `expect` on each test module was rejected because all the bans are one lint:
it would also hide a raw spawn or a raw Kafka client in that module. An `expect`
on each function would have put a reason that says nothing on hundreds of sites.
The text scan was rejected because it reads spellings: a renamed import or a
method passed as a function gets past it.

For the same reason, an `expect` for any ban goes on the smallest statement that
holds the call. The production spawns with a longer body bind the future or the
closure first and put the `expect` on the spawn.

### Consequences

- Good, because a direct clock read fails `cargo xtask clippy` in any crate,
  test, bench or example.
- Good, because a read that stays on real time names `SystemClock`, so a search
  finds every one.
- Bad, because an `expect` for another ban still hides a clock read in its
  scope. That leaves test modules with an `expect` for raw spawns, statements
  and functions with one line of body, and the helpers, examples and bench
  support with an `expect` over a whole function or closure. `git grep
  disallowed_methods` finds them.
- Bad, because nothing stops a later edit from widening an `expect`.
- Bad, because clippy skips doctests and any code the lint build does not
  compile, such as code under `#[cfg(loom)]` or `#[cfg(not(unix))]`. The text
  scan read both of those in `spate-core`.
- Bad, because `SystemClock` compiles in any test. A reviewer still has to judge
  whether real time decides that test's result.
- Bad, because `time::UtcDateTime` and `time::Timestamp` are newer than the
  oldest `time` release the workspace supports, so no test can name them to pin
  that their entries resolve.

### Confirmation

The `disallowed-methods` entries in `clippy.toml`, run by `cargo xtask clippy`.
`disallowed_clock_reads_fail_the_gate` in `xtask/tests/clippy_gate.rs` pins the
std entries. An entry that resolves to nothing leaves an `expect` unfulfilled,
which fails the same gate: `banned_tokio_clock_path_resolves`,
`banned_chrono_clock_paths_resolve` and `banned_time_clock_path_resolves` pin
tokio's `elapsed`, the `chrono` entries and `OffsetDateTime::now_utc`, and the
`expect` on tokio's `SystemClock::now` pins `tokio::time::Instant::now`.

## More information

- Landed in the pull request that closed #1507, after #2940, which narrowed the
  production spawns.
- [Code and comments](../developer/08-code-and-comments.md#read-time-through-the-clock-module)
  — how to write a clock read and an `expect`.
- [ADR-0088](0088-a-connector-builds-its-vendor-client-in-one-place.md) and
  [ADR-0089](0089-std-maps-take-seeded-fast-or-quality-aliases.md) — other
  `clippy.toml` bans recorded as decisions.
