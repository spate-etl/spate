---
description: "An operator a closure cannot express implements Stage, which the builder wraps with the combinators' metrics, error policy and lifecycle."
---

# ADR-0120 — A user stage joins the chain through a `Stage` trait the framework wraps

- **Status:** accepted
- **Date:** 2026-12-04
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

Operators are closures over the chain builder's combinators. Some operators
have no closure form: one that releases state at the end of each batch, one
whose output borrows from state it holds, and a fallible step that emits zero
or several records. The guide told the author of such an operator to implement
`Collector` and `StageLifecycle`, but no public API put that type into a chain.
`ChainBuilder`'s parts, `TypedChain::new` and the operator meter are
crate-private, and
[ADR-0119](0119-the-builder-is-the-only-public-assembly-path.md) keeps
assembly on the builder. A lookup operator in a crate outside
`spate-core` needs this route.

## Considered options

- Make the layer below the builder public, so the author implements
  `Collector` and `StageLifecycle` and inserts the type as a raw part.
- A `Stage` trait the builder wraps, whose `push` returns the downstream
  `Flow`.
- The same trait, with an output handle that keeps the first `Blocked`, so
  `push` returns nothing.
- The same trait taking the whole `Record`, acknowledgment included.
- The same trait writing through `flat_map`'s `Emitter`.
- Change the guide only.

## Decision outcome

Chosen option: "an output handle that keeps the first `Blocked`", with the
stage receiving the payload, because an operator in another crate then gets
the combinators' metrics, error policy and lifecycle through the public builder
alone. The acknowledgment and the back-pressure contract stay in framework
code.

A raw part makes `StageLifecycle`, the operator meter and the fatal slot public
API. Each stage would also repeat what the combinators share: dropping records
after a fatal, draining fatal slots downstream first, and keeping the first
`Blocked`. A `push` that returns `Flow` lets a stage drop a `Blocked` it
ignored. A stage that receives the `Record` holds an `AckRef`. One it keeps
stalls the watermark until it drops, and it then resolves as delivered.
`Emitter` costs a virtual call per emit and has no error path. A change to the
guide alone leaves the lookup operator with no way into a chain.

The handle attaches the record's metadata and a clone of its acknowledgment to
each emitted payload, as `Emitter` does. `error` applies the stage's
`ErrorPolicy` and counts a skipped record once. `fail` stops the pipeline under
either policy. After either, later emits for the record are dropped. Payloads
emitted before it have already gone downstream, since emits push inline. The
stage names its metric type with an associated `COMPONENT_TYPE` constant, as a
connector names its own, and `ChainBuilder::stage` takes the policy last, as
`try_map` does.

The change moves the fatal latch, the skip count, the flow latch, the
downstream-first fatal drain and the builder's part rebuild onto one helper
each, since the wrapper would otherwise add a copy of each.

### Consequences

- Good, because a stage needs only the builder, and its series follow the
  label scheme the combinators use.
- Good, because Skip and Fail count each record once, whatever the stage
  calls, which INV-7 asks of every policy.
- Good, because the layer below the builder stays crate-private.
- Bad, because a stage can keep a payload past `push` and emit it later. Its
  record has already been released as delivered by then, so a stop in between
  loses it, as with a `flat_map` closure. The guide says not to. Holding
  records across batches with the checkpoint tracking them is separate work.
- Bad, because the wrapper clones the acknowledgment for each emitted payload,
  where `filter` moves it. The measured cost is under Evidence.

### Confirmation

Structural: `StageOutput` keeps the acknowledgment in a private field, so a
stage cannot hold one. The user-stage tests in
`crates/spate-core/src/ops/tests.rs` hold the count-once rule, the first fatal
reported and the records dropped after one.
`crates/spate-core/tests/chain_alloc.rs` holds the wrapper to no per-record
allocation, and `crates/spate-core/tests/stage_skip_warn.rs` holds the skip
warning to its rate limit.

## Evidence

`crates/spate/examples/custom_operator.rs` builds a stage from outside
`spate-core` over a borrowing family. Its output borrows from the record and
from a table the stage holds until the end of the batch, and the example runs
as a test.

`borrowed_stage` against `borrowed` in
`crates/spate-core/benches/chain_gungraun.rs`, a `filter` written as a stage
against the closure: 12.8% more instructions per batch on CI's x86_64
instruction counts, and 10.9% more on its aarch64 counts, with no added
allocation. With one codegen unit, on aarch64 under valgrind 3.24 in a
container, the difference is 5.1%.

## More information

- Landed in the pull request that closes issue #680.
- [ADR-0004](0004-static-operator-chain.md) — the statically composed
  operator chain the wrapper joins.
- [ADR-0013](0013-zero-copy-seam.md) — borrowed payloads that a stage's output
  may borrow from.
- [ADR-0119](0119-the-builder-is-the-only-public-assembly-path.md) — the
  builder as the only public assembly path.
- [Custom operators](../user-guide/06-extending/custom-operators.mdx) — writing
  a stage.
