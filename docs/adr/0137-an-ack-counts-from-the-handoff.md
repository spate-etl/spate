---
description: "A batch's acknowledgment resolves as failed until an operator chain takes the batch, and when its last handle drops during a panic."
---

# ADR-0137 — An ack counts as delivered only from the handoff to a chain, and never on a panic

- **Status:** accepted
- **Date:** 2026-12-28
- **Supersedes:** [ADR-0005](0005-refcounted-per-batch-acknowledgements.md), for
  a drop before a chain takes the batch and a last drop during a panic
- **Superseded by:** —

## Context and problem statement

[ADR-0005](0005-refcounted-per-batch-acknowledgements.md) resolves a batch as
delivered when its last `AckRef` drops, because a record that drops inside the
operator chain ended its life legitimately. A source lane issues the `AckRef`
inside `SourceLane::poll`, before the pipeline has the batch. A lane that
panicked, or returned an error, after it issued one dropped the handle too. The
batch then resolved as delivered, and the partition committed past records that
nothing read.

The same default applies to any code that holds the last handle when its thread
panics.

## Considered options

- Resolve a batch as failed when its last handle drops during a panic, and
  change nothing else
- Resolve a batch as failed until the pipeline takes it, and as delivered on
  drop from then on
- Both
- Document that a lane must fail a handle it does not return

## Decision outcome

Chosen option: "Both", because each covers a loss the other does not. The panic
check misses a lane that returns an error or no batch. The handoff rule misses a
thread that panics with the last handle after the chain took the batch.

The operator chain accepts the batch in `RunnableChain::push_batch`, on the
first call for it. A chain driven by hand in a test therefore behaves as it does
under the runtime. Accepting in the pipeline's driver would have left such a
chain committing nothing.

Accepting is not part of the public API. A lane that could accept its own batch
could bring the loss back, and nothing outside the workspace needs to. Tests in
the workspace's other crates reach it through the `testing` feature of
`spate-core`.

Inside the chain, ADR-0005 stands: a drop means delivered, and an `AckSet` fails
its handles on drop.

### Consequences

- Good, because a lane cannot commit past a batch it never returned, however it
  lost the handle.
- Good, because the cost is one atomic per batch and nothing per record.
- Bad, because a lane that drops a handle on purpose stalls its partition. It
  returns a batch with no payloads instead.
- Bad, because a test that polls a lane and drops the batch sees no commit. It
  pushes the batch through a chain, or runs the source in a pipeline.
- Bad, because a handle that outlives a panic on another thread still resolves
  as delivered when it drops. Code that shares handles between threads fails
  them itself, as the pipeline thread does for the batch in hand.

### Confirmation

INV-1. A loom model covers a failure that races the handoff. Pipeline tests
cover a lane that loses its handle to a panic, an error or an empty poll. A lane
that loses one logs a warning that names the partition.

## More information

- Landed in the pull request that closed #3045.
- [Delivery guarantees](../user/02-concepts/02-delivery-guarantees.mdx) —
  the acknowledgment chain from record to watermark.
- [Custom sources](../user/06-extending/custom-source.mdx) — when a
  lane issues the handle.
