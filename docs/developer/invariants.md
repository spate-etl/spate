---
description: "Numbered properties the engine holds to, such as at-least-once delivery and non-blocking sources, stated once for citation."
---

# Spate invariants

These are the properties that the engine holds to.
The code and the other documents cite a property by its number.
A change that touches a property says how the property still holds.

Code that departs from a property has an `INV-N exemption` comment, which gives the reason.
[Mark an exemption from an invariant](08-code-and-comments.md#mark-an-exemption-from-an-invariant) says how to write one.
The page of each source and feed says when a record can be lost.

Numbers are never reused.
A retired property keeps its number and is marked as retired.

- <Anchor id="inv-1" />**INV-1 — delivery is at-least-once.** A source watermark is never committed past unacknowledged data.
  This holds across rebalances and shutdown.
  A unit in a dead-letter destination is unacknowledged until it is redriven.
  Data that the source system or the feed deletes or overwrites before Spate reads it is outside the property.
- <Anchor id="inv-2" />**INV-2 — source threads never block on a channel send.** When a queue is full, the source pauses its lanes and continues to poll.
- <Anchor id="inv-3" />**INV-3 — the checkpoint tracker is synchronous.** It uses no async runtime.
- <Anchor id="inv-4" />**INV-4 — acks never block behind data.** The ack path is unbounded and atomic.
- <Anchor id="inv-5" />**INV-5 — the sink worker's intake path never awaits outside its `select!`.** Each wait is a branch beside the drain-deadline branch.
- <Anchor id="inv-6" />**INV-6 — `spate-core`'s public API has no connector types and no 0.x dependency types.** No public trait bound in any crate has a 0.x dependency type.
  An item marked `#[doc(hidden)]` is not part of the public API.
- <Anchor id="inv-7" />**INV-7 — a record error policy is Skip or Fail.** Metrics count both.
- <Anchor id="inv-8" />**INV-8 — metric handles are registered when the pipeline is built.** A handle for a broker or a partition is registered when the broker or the partition first appears.
  The per-record path resolves no metric name or label.
- <Anchor id="inv-9" />**INV-9 — every metric registered through Spate is under `spate_`.** The framework owns the reserved stage roots.
  A `Meter` adds the prefix for connectors and users, and refuses a namespace that shadows a reserved root.
- <Anchor id="inv-10" />**INV-10 — a gauge series has one live owner in a process.** A second claim on the series is refused.
  The build fails, or the second holder publishes no gauge.

## Related

- [Decision records](../adr/README.mdx) — why each property was chosen, and what confirms it.
