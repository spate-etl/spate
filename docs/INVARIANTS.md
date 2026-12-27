---
description: "Numbered properties the engine holds to, such as at-least-once delivery and non-blocking sources, stated once for citation."
---

# Spate invariants

The properties the engine is arranged around, and the only place they are stated
in full. Everywhere else cites them by number, so a disagreement is a mismatched
identifier rather than a difference in phrasing somebody has to notice. The
pull request template asks which numbers a change touches.

Nothing anywhere cites a number this file does not define. A citation carries
the identifier and none of the wording, so any exception to a property belongs
in its statement below rather than only where it is cited.

Most changes touch none of these. A change that touches one is not thereby
wrong; it needs to say how the property still holds, and that is the review.

Numbering is append-only. A property that is ever retired keeps its number and
is marked retired rather than freeing it for reuse, so a pull request from a
year ago still means what it said.

- <Anchor id="inv-1" />**INV-1 — delivery is at-least-once.** A source watermark
  is never committed past unacknowledged data, including across rebalances and
  shutdown. A unit moved to a dead-letter destination counts as unacknowledged
  until it is redriven. Data the source system or the feed deletes before it is
  read, by retention or by an overwrite, is outside the property. So are the
  records a Kafka source group skips by starting a partition at its end the
  first time under `auto.offset.reset: latest`. Under
  [that policy](user-guide/04-connectors/sources/kafka/README.mdx#how-offsets-are-committed)
  a partition added to the topic and a partition whose committed offset the
  broker expired are exceptions: the group starts at the end, past records
  written before that start, and no metric counts them. A
  notification unit acknowledged at its
  [re-enqueue cap](user-guide/04-connectors/sources/s3/README.mdx#reading-a-notifications-object)
  is an exception, counted in `spate_s3_source_overwrites_dropped_total`. A
  unit a
  [Kafka feed](user-guide/04-connectors/feeds/kafka/README.mdx#when-retention-deletes-a-units-message)
  worker holds when retention deletes its message is an exception once a
  rebalance moves it before the worker finishes: the next owner starts past it,
  and a bounded job counts the offsets it starts past in
  `spate_kafka_feed_offsets_skipped_total`
  ([ADR-0102](adr/0102-a-kafka-feed-counts-a-commit-below-the-log-start-as-lag.md)).
  A unit a Kafka feed worker
  [parked](user-guide/04-connectors/feeds/kafka/README.mdx#backpressure) while
  its attempt partition could not be read is an exception when retention
  deletes its message before the worker reads it back: the worker finishes its
  offset unread and counts it in `spate_kafka_feed_offsets_skipped_total`
  ([ADR-0121](adr/0121-a-kafka-feed-parks-the-units-of-an-unreadable-attempt-partition.md)).
  A Kafka partition that an unclean leader election truncated below the group's
  commit is an exception when a
  [source](user-guide/04-connectors/sources/kafka/README.mdx#how-offsets-are-committed)
  or [feed](user-guide/04-connectors/feeds/kafka/README.mdx#transaction-markers)
  member starts at that commit without checking it: the commit carries no
  leader epoch, the read of the committed offsets failed, or the seek that
  checks it failed. The member never reads the records written to the reused
  offsets below that commit
  ([ADR-0103](adr/0103-kafka-commits-carry-the-leader-epoch.md)).
  Everything else exists to make this one affordable.
- <Anchor id="inv-2" />**INV-2 — source threads never block on a channel send.**
  Backpressure is `try_send` plus `Source::pause` plus continuing to poll. A
  blocked poll loop gets the consumer evicted from its group, which is a worse
  failure than the one it was avoiding.
- <Anchor id="inv-3" />**INV-3 — the checkpoint tracker stays synchronous and
  free of async runtimes.** It is loom-tested, and loom can only model what
  stays this shape.
- <Anchor id="inv-4" />**INV-4 — acks never block behind data.** The ack path is
  unbounded and atomic. An ack queued behind the data it acknowledges is a
  deadlock waiting for backpressure to arrive.
- <Anchor id="inv-5" />**INV-5 — the sink worker's intake path never awaits
  outside its `select!`.** Anything it blocks on sits in a branch alongside the
  drain-deadline branch, or the deadline is not polled while it waits and
  shutdown deadlocks.
- <Anchor id="inv-6" />**INV-6 — no connector types and no 0.x dependency types
  in `spate-core`'s public API**, and no 0.x dependency types in any public
  trait bound. Those cannot enter our semver surface. The rule covers documented
  items, so an item marked `#[doc(hidden)]` is outside it. Exceptions:
  `metrics`, `yaml_serde::Value` and `yaml_serde::Error`. The `metrics` facade
  is one because the instrumentation API *is* that facade. The YAML crate's
  value and parse error are the others, because a component body is a YAML
  document.
- <Anchor id="inv-7" />**INV-7 — record error policies are Skip or Fail only**,
  and both are surfaced through metrics rather than only logged. There is no
  third policy that drops a record without counting it.
- <Anchor id="inv-8" />**INV-8 — metrics handles are pre-registered at build
  time.** A metric name or label resolved on the per-record path is a
  per-record allocation and a lookup in the one place neither is affordable.
- <Anchor id="inv-9" />**INV-9 — every metric lives under the `spate_`
  umbrella.** The framework owns the reserved stage roots; connector and user
  families register through a `Meter`, which prefixes them and rejects a
  namespace shadowing a reserved root. The one sanctioned exception is a metric
  registered on the raw `metrics` facade, which is the deliberate opt-out for a
  name that must sit outside `spate_`, for example an exporter's own series or
  one a downstream contract fixes.
- <Anchor id="inv-10" />**INV-10 — a gauge series has exactly one live owner
  per process.** A duplicate claim on the same key is refused rather than
  shared. Assembly makes it fatal (`BuildError`/`StartError`); direct
  construction cannot fail a build, so it logs and the loser becomes a *shadow*.
  It still counts, since counters sum, but it publishes no gauge. Two live
  owners would be two writers racing to describe one piece of state, and the
  exposition cannot show that happened.

## Where the reasoning lives

An invariant states a property; it does not argue for it. The argument is in the
decision record that established it. [`adr/`](adr/README.mdx) indexes them, and
each record's `Confirmation` section names the invariant, test or gate that
holds it.
