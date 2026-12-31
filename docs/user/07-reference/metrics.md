---
description: "Every metric family and its labels, plus alerting starting points for sink and source signals."
---

import SourceMetrics from '../../_metrics/source.mdx';
import DeserializerMetrics from '../../_metrics/deser.mdx';
import OperatorMetrics from '../../_metrics/operator.mdx';
import QueueMetrics from '../../_metrics/queue.mdx';
import BackpressureMetrics from '../../_metrics/backpressure.mdx';
import SinkMetrics from '../../_metrics/sink.mdx';
import CheckpointMetrics from '../../_metrics/checkpoint.mdx';
import FeedMetrics from '../../_metrics/feed.mdx';
import EndToEndMetrics from '../../_metrics/e2e.mdx';
import PipelineMetrics from '../../_metrics/pipeline.mdx';

# Metrics

Spate instruments every pipeline stage through the
[`metrics`](https://crates.io/crates/metrics) facade. The `metrics` config
section selects the exporter:

- `prometheus` serves `/metrics` on the admin server, which the `admin` section
  binds.
- `none` disables export, and that endpoint answers 404.

## Metrics of connectors and pipelines

Pipeline authors and connectors register their own metrics through the same
facade. The exporter exports them beside the metrics of the framework. Use a
`Meter` to register them. It attaches the three standard labels below and adds
the prefix `spate_<namespace>_` to each name, so an operator finds every metric
under one root.

You declare each metric with `metric!`, under a local name such as
`schema_fetches_total`.
[Declare a metric](../06-extending/instrumenting-connectors.mdx#declare-a-metric)
shows how.

The prefix shows who registered the metric:

| Registered by | Prefix |
|---|---|
| A pipeline author | `spate_custom_*` |
| A `Meter` with a namespace that you set | `spate_<namespace>_*` |
| A source | `spate_<component_type>_source_*` |
| A sink | `spate_<component_type>_sink_*` |
| A feed backend | `spate_<component_type>_feed_*` |
| A deserializer | `spate_<component_type>_deser_*` |

The runtime gives each of the last four its `Meter`. The prefix holds the role,
so a connector with more than one role keeps its metrics apart. A deserializer
receives its `Meter` when a chain starts from it. Its metrics carry the labels
of its `spate_deser_*` stage, so the two join on `pipeline` and `component`.

A namespace cannot be or begin with a root that the framework reserves, so your
metrics cannot collide with a framework metric. The reserved roots are `source`,
`deser`, `operator`, `queue`, `backpressure`, `sink`, `checkpoint`,
`coordination`, `feed`, `e2e` and `pipeline`.

A component receives no `Meter` in these cases:

- Its `component_type` is `custom` or a reserved root.
- Its `component_type` begins with a reserved root, such as `queue_reader`. The
  runtime logs a warning.
- Its `component_type` cannot be part of a metric name, such as `clickhouse-v2`.
  The runtime logs a warning.

A name follows these rules:

- A local name uses only lowercase `[a-z0-9_]`, because the exporter rewrites
  any other character to `_`.
- A local name does not begin with a role (`source_`, `sink_`, `feed_`,
  `deser_`), because the runtime adds the role.
- If the `Meter` comes from `ChainCtx::meter`, `Meter::new` or `with_namespace`,
  neither the namespace nor a local name holds a role at any position. Such a
  name could be the name of a component's metric, and the two would then share a
  series.

The compiler refuses a declaration that breaks one of the first two rules. The
`Meter` panics on a name that breaks the third.

To register a metric outside the `spate_` prefix, use the `metrics` macros
directly.
[Dropping to the raw facade](../06-extending/instrumenting-connectors.mdx#dropping-to-the-raw-facade)
shows an example.

## Conventions

- All framework metrics are prefixed `spate_`. Process metrics
  (`process_*`) follow their own standard and are unprefixed.
- A name ending in `_total` is a counter. The one exception is
  `spate_backpressure_paused_seconds_total`, a gauge that only rises. A unit
  suffix (`_seconds`, `_bytes`, `_rows`) names the unit of the value.
  [Instrumenting connectors § Contracts](../06-extending/instrumenting-connectors.mdx#contracts)
  states how a name is chosen.
- **Standard labels on every framework metric:** `pipeline` (pipeline name),
  `component` (instance id from config/builder, e.g. `orders_kafka`),
  `component_type` (implementation, e.g. `kafka`, `clickhouse`, `map`).
- Additional labels are listed per metric, with the values of each label that
  takes a fixed set. A `partition` label can add many series, so it appears only
  when `metrics.per_partition_detail: true` (default `false`). ⚠ marks such a
  label on the page of a connector. `shard` and `replica` are bounded by cluster
  topology and always on. **`spate_source_lag_records` is the one exception.**
  Its `partition` label always appears because consumer lag is always published.
  It is the family's only representation, and a cardinality knob that could
  delete a golden signal is how a maximally backlogged consumer ends up
  reporting nothing.
- `/metrics` carries the description of each framework metric as its `HELP`
  text. It does the same for a metric that a connector or a pipeline declares
  with `metric!`. The metrics of the Kafka, S3, SQS, CSV, TSV and datagen
  connectors have no `HELP` text.
- Hot-path discipline: all handles are pre-registered at pipeline build time;
  counters are incremented at **batch** boundaries; per-record duration
  histograms are observed per batch (duration ÷ n reported as batch means),
  never per record.

## Connector families

This file documents the framework's taxonomy and its own families. A
connector's families are documented **on that connector's page**, under its
`## Metrics` heading. The `Meter` API enforces the same split in code, where
the framework owns the reserved stage roots and a connector claims a namespace
beneath `spate_`.

| Prefix | Documented in |
|---|---|
| `spate_kafka_source_*` | [Kafka source](../04-connectors/sources/kafka/README.mdx#metrics) |
| `spate_kafka_sink_*` | [Kafka sink](../04-connectors/sinks/kafka/README.mdx#metrics) |
| `spate_kafka_feed_*` | [Kafka feed](../04-connectors/feeds/kafka/README.mdx#metrics) |
| `spate_s3_source_*` | [S3 source](../04-connectors/sources/s3/README.mdx#metrics) |
| `spate_csv_deser_*`, `spate_tsv_deser_*` | [CSV and TSV format](../04-connectors/formats/csv/README.mdx#metrics) |
| `spate_json_deser_*` | [JSON format](../04-connectors/formats/json/README.mdx#metrics) |
| `spate_datagen_source_*` | [Datagen source](../04-connectors/sources/datagen/README.mdx#metrics) |
| `spate_sqs_feed_*` | [SQS feed](../04-connectors/feeds/sqs/README.mdx#metrics) |
| `spate_custom_*` | Whatever registered it — the default namespace for pipeline-author metrics. |

A connector that registers no families of its own is fully described by the
framework families below, labeled with its `component_type`.

## Source (`spate_source_*`)

<SourceMetrics />

`spate_source_lag_records` is always per partition, and there is no aggregate
series. Use `sum` for the total backlog, which you can compare with the group
lag of the broker, and `max` for the worst partition.

`spate_source_rebalances_total` counts two events:

- `event="assign"` counts each new set of lanes that replaces the previous one,
  an empty set included.
- `event="revoke"` counts each drain of live lanes that the source asks for. A
  rebalance or the source itself can start it.

Lanes that are added to the current set or retired from it are not counted. If
an assignment arrives over live lanes, the runtime drains them, and that drain
is not counted either.

`spate_source_errors_total` separates the two calls that can fail. `op="poll"`
is the read of a lane on a pipeline thread, and `op="poll_events"` is the
control plane of the source. An error is not counted if the source handles it
itself or replaces it with an event in the same call.

`spate_source_revocation_timeouts_total` counts drains against
`checkpoint.drain_timeout`, or against the stop reserve if the drain starts
during a graceful stop. A revocation drains its lanes, and so does an assignment
that replaces live lanes. A drain that finishes as the deadline passes counts
too.

### Alerting on consumer lag

```promql
# Total backlog for a pipeline — the figure to compare with the broker's
# group lag. Every member's owned partitions sum into one number.
sum by (pipeline) (spate_source_lag_records)

# The worst single partition, which a total can hide.
max by (pipeline) (spate_source_lag_records)

# Lag was never measured: statistics are disabled, the consumer has not
# committed yet, or the source is not publishing. Absence is deliberate — a
# `0` here would be indistinguishable from "caught up".
absent(spate_source_lag_records{pipeline="orders"})

# Only *some* partitions have reported. The sum above silently omits the
# rest, so it under-reports with no other signal. `active_lanes` is the
# assignment size, so a shortfall here means the total is partial.
count by (pipeline) (spate_source_lag_records)
  < sum by (pipeline) (spate_source_active_lanes)
```

Alert on the total, on absence, **and** on the partial-measurement check.
Rate-of-change matters more than level for a backfill: a large lag that is
shrinking is a catch-up working as intended, while a small lag that is not
shrinking is a stalled pipeline, or a reading the
[connector's page](../04-connectors/sources/kafka/README.mdx#metrics)
describes.

Give the absence and partial-measurement alerts a `for:` window of a minute or
so. Both are legitimately true at startup. A partition's series appears once the
source has measured its lag
([Kafka source](../04-connectors/sources/kafka/README.mdx#metrics)),
so a bare `absent()` pages on every deploy.

### Absent, zero, and stale

The exporter has no way to delete a series, and no idle timeout is configured,
so a series renders for the life of the process once registered. The three
states are therefore distinguished by value, not by presence:

- **absent** — never measured. No commit yet, measurement turned off, or the
  source does not publish lag at all.
- **`0`** — measured. Either the consumer is caught up, or the member no
  longer owns that partition: on losing a partition a member zeroes it, so
  that `sum` across members stays equal to the real backlog rather than
  double-counting a partition that has moved.
- **stale** — cannot happen for a partition a member lost, which is what the
  zeroing buys. A frozen non-zero value means the member still owns the
  partition and the source has stopped measuring it
  ([Kafka source](../04-connectors/sources/kafka/README.mdx#metrics)),
  or it is a
  [reading that holds still](../04-connectors/sources/kafka/README.mdx#metrics);
  the last known value is held deliberately, because dropping it to `0` would
  look like a drain that never happened.

### Series ownership

The same "no deletion, no idle timeout" fact has a second consequence: a gauge
series is backed by one shared atomic in the recorder, so two handle sets that
resolve the *same* `(name, labels)` are two writers on one cell. Counters
survive that, because they only ever add, so a duplicate degrades into a sum a
reader can still make sense of. Gauges do not: the interesting ones here are
**edge-triggered** (sink shard health flips on a breaker transition, retry
backoff on a retry), so a second writer's reading stands until the owner's next
transition, which for a quarantined shard may be never. A duplicated gauge
degrades into a lie.

So every framework handle struct that owns gauges **claims** its series at
construction, keyed by its stage root and the standard labels (plus `shard` or
the queue name where those identify the instance). One claim per series per
process:

- The **owner**, the first to claim, publishes normally.
- A **shadow**, any later handle set on the same key, still records its
  counters and histograms (they aggregate), but every gauge write is dropped,
  so the owner's readings are never overwritten. This is what lets each pipeline
  thread keep its own `SourceMetrics` for counting polls while only the
  controller's instance publishes lag and active lanes.

A connector or a pipeline author claims a single gauge through
`Meter::try_claim_gauge` or `Meter::claim_gauge_or_shadow`. That claim is keyed
by the gauge's own series: its full name, the standard labels and its extra
labels in any order. The owner and shadow rules apply to it as they do to a
handle struct, and the claim is held by the returned `ClaimedGauge` until it
drops. A collision inside the `attach_metrics` hook of a pipeline's source,
feed or sink fails the build or the start, the same way as a collision between
the framework's own series.

On the assembly path (`Pipeline`) a collision is a hard `BuildError` /
`StartError`. Two pipelines, or two components, sharing a name in one process
is a wiring mistake caught before any data flows. Constructing a handle struct
directly (a hand-built harness, a test fixture) logs an error and shadows
instead, because a metrics label collision must never take down a healthy data
path.

Consequences worth stating outright:

- **A shadow is never promoted.** The claim frees when the owner is dropped, so
  a pipeline rebuilt *sequentially* (drop the old one, then build) re-owns its
  series cleanly. But an *overlapping* rebuild (build the replacement while the
  original still runs) leaves the newcomer a permanent shadow: on the assembly
  path it fails to build; on the direct path it runs gauge-silent for its whole
  life. In-process blue-green is therefore drop-then-build, not build-then-drop.
- **A close left running keeps the claims it holds.** When a source or feed has
  not closed by the time `run` gives up on it, the close goes on in the
  background. It keeps the feed's series claimed, and the source's when the
  source kept the `SourceMetricsCtx::stage_metrics` handle, as the Kafka source
  does. It also keeps any gauge the source or the feed claimed. A pipeline
  rebuilt in the same process with the same name fails to start until that close
  ends.
- **A source call left running keeps every claim of its pipeline.** Its gauges
  keep their last values until that call returns.
- **Ownership is process-local.** Horizontal replicas never collide: each pod is
  its own recorder and Prometheus attaches `instance` at scrape, so identical
  label sets from different pods are different TSDB series. The one way to
  re-create the collision across pods is an aggregation layer that *strips*
  `instance` (a Pushgateway with `honor_labels`, or a recording rule / remote
  write relabeling that drops it), which is outside the framework's reach.

## Deserializer (`spate_deser_*`)

A chain started with `chain(deser, pipeline, component)` labels its
deserializer stage `component="<component>.deserializer"`. The `component_type`
label is the type the deserializer declares.

<DeserializerMetrics />

One payload can yield any number of records, so
`spate_deser_records_total{outcome="ok"}` counts records and `outcome="error"`
counts payloads.

`spate_deser_batch_duration_seconds` and
[`spate_operator_batch_duration_seconds`](#operators-spate_operator_) record the
same time, because Spate does not time the stages of a chain apart. A batch that
stops for backpressure or for a dependency is tried again, and each try that
reaches the deserializer is observed. A retry that finds the queue of the sink
still full is not. A batch with no payloads is observed too. A source returns
one to retire offsets that hold no record.

## Operators (`spate_operator_*`)

Each operator stage reports under `component="<component>.<idx>_<type>"`,
where `<idx>` is the stage's position in the chain from 0. `<type>` is its
`component_type`: the combinator's name, such as `map`, or a user stage's
`COMPONENT_TYPE`.

<OperatorMetrics />

The number of records out differs from the number in when a filter drops
records, a `flat_map` or a stage of your own emits zero or several, or a split
sends one record to several branches.

`reason="unrouted"` counts records that matched no split branch under the policy
`unmatched: Skip`.

A stage has no error class to retry on, so no operator error is retryable.
`spate_sink_errors_total` reports that class. A `fatal` error counts once for
each stage instance that stopped, so one cause can read as one for each pipeline
thread.

## Queues (pipeline → sink handoff) (`spate_queue_*`)

Queues are labeled by edge: `queue` = `<upstream>-><downstream>` (e.g.
`chain->sink/shard-3`).

<QueueMetrics />

The senders sample `spate_queue_depth` on each send, and the shard worker
samples it after each intake pass. While a sealed batch waits for an
`inflight.max_per_shard` slot the worker reads nothing, so the gauge holds the
last sample of the senders, typically the capacity. A closed queue keeps its
last reading through the shutdown drain.

`spate_queue_capacity` is the `queue.max_bytes` of the sink divided by its
`chunk.target_bytes`, rounded up. It is 8 when `queue.max_bytes` is unset.

A full queue pauses the source at once while a shard waits for an
`inflight.max_per_shard` slot. Otherwise it pauses the source only after
rejections have lasted `backpressure.min_pause` with no push or flush
completing. Each retry of a rejected chunk that finds the queue still full adds
to `spate_queue_full_events_total`, so one long stall counts many times.

## Backpressure (`spate_backpressure_*`)

<BackpressureMetrics />

`spate_backpressure_paused_seconds_total` is a gauge because the counter of the
`metrics` facade takes only integers. `rate()` works on it.

`spate_backpressure_pause_events_total` is high when pauses flap. It is also
high when a sink at its limit has many write permits, because the source pauses
and resumes as they free.

`spate_backpressure_inflight_bytes` has one series for each pipeline, under
`component="runtime"` and `component_type="pipeline"`, because the pipeline has
one budget.

## Sink (`spate_sink_*`)

In a [multi-sink](../02-concepts/06-multi-sink.mdx) pipeline each sink's
series carry its name as the `component` label (a single sink uses
`component="sink"`), so per-table sink metrics never collide.

<SinkMetrics />

### Batches and queued writes

- `spate_sink_batch_rows` counts rows as `batch.max_rows` does, so a reading
  compares directly with that limit.
- `spate_sink_inflight_batches` can read one above `inflight.max_per_shard`
  while a batch waits for a slot. It can read higher if a single chunk is larger
  than `batch.max_bytes`. Use it to see that the shard is at the cap.
- `spate_sink_permit_wait_duration_seconds` is observed for every sealed batch
  that starts a write, so a sink with free slots shows waits near zero. A batch
  that the drain deadline drops before it gets a slot is not observed.
- `spate_sink_write_duration_seconds` leaves out an attempt that the drain
  deadline aborts. Attempts that ended before the deadline are observed.
- `spate_sink_drain_overruns_total` counts workers that lost their part of the
  drain report. The shutdown still ends and the records still replay, but
  `spate_sink_abandoned_batches_total` and the drain counts of the `ExitReport`
  leave out the batches of that shard. Alert on `> 0`.

### Replica health and readiness

`spate_sink_replica_healthy` follows writes, and the readiness probe does not
set it. A replica that no write reaches keeps its last value while it fails its
probe, and `spate_sink_replica_probe_failing` reads `1` for it.

The readiness probe asks a shard that no write has reached for 30 seconds. A
round that skips a shard sets `spate_sink_replica_probe_failing` to `0` for its
replicas. A replica that a round asks and does not reach before the round ends
keeps its value. Only a sink with a probe publishes the gauge, as `0` from the
start.

`/readyz` reads each shard in one of two ways:

- While the shard writes, `spate_sink_shard_healthy` decides, and `0` reads not
  ready.
- After 30 seconds with no write, the readiness probe decides. The shard stays
  ready while one of its replicas answers.

A half-open replica takes at most `breaker.half_open_probes` probes at a time in
one probe episode. A failure that an earlier attempt reports ends the episode,
so a probe that is still in flight can overlap the next one. Size a replica for
that overlap.

`spate_sink_check_failing` comes only from a sink that attaches a check, as `0`
from the start:

- The
  [ClickHouse sink](../04-connectors/sinks/clickhouse/distributed-parity.mdx)
  with a `distributed` block.
- The [Kafka sink](../04-connectors/sinks/kafka/README.mdx#failed-batches) while
  its `misplaced_partition_timeout` check is on. That check asks no broker, so
  its gauge stays `0`.

A check that finds that the sink needs a restart fails the run, and leaves the
gauge as its last round set it. `/readyz` does not follow the gauge, because a
check that cannot tell leaves the sink writing.

### What a flush contains

A flush is a batch's whole journey from the moment it was sealed to the moment
it settled, and only the last leg of that is the sink writing:

```text
seal ────────────────────────────────────────────────────────► settle
└──────────────── spate_sink_flush_duration_seconds ─────────────────┘

  waiting for an inflight slot  spate_sink_permit_wait_duration_seconds
  attempt 1, failed             spate_sink_write_duration_seconds{outcome="error"}
  sleeping before the retry     spate_sink_retry_backoff_seconds  (gauge)
  every replica quarantined,
    waiting for a probe         spate_sink_shard_healthy == 0     (gauge)
  attempt 2, succeeded          spate_sink_write_duration_seconds{outcome="ok"}
```

Note where the span starts. `linger` and the chunk's time in the shard queue
both elapse *before* the seal, so neither is in this histogram. If you are
budgeting end-to-end freshness rather than commit lag,
`spate_e2e_latency_seconds` is the family that spans them.

So a rising flush p99 is not evidence about the sink. It is equally consistent
with a sink that has not slowed down at all while the shard queues behind its
`inflight.max_per_shard` cap. Ask the questions separately:

```promql
# Is the sink slow? Successful attempts only, so a fast fatal reject cannot
# flatter it and a timeout cannot wreck it.
histogram_quantile(0.99, sum by (le, pipeline, component) (
  rate(spate_sink_write_duration_seconds_bucket{outcome="ok"}[5m])))

# Am I queueing? If this carries the flush p99, the permits are the limit: add
# shards or raise inflight.max_per_shard. When write p99 is several times the
# median, a few slow writes hold the permits, and a deeper queue.max_bytes
# absorbs them (see Queues in the deployment tuning guide).
histogram_quantile(0.99, sum by (le, pipeline, component) (
  rate(spate_sink_permit_wait_duration_seconds_bucket[5m])))

# What is my commit-lag budget? The whole journey, which is what a watermark
# actually waits on.
histogram_quantile(0.99, sum by (le, pipeline, component) (
  rate(spate_sink_flush_duration_seconds_bucket[5m])))
```

Keep `component` in the `by` clause. A pipeline with several sinks puts them
all on these families, distinguished only by that label, and aggregating it
away blends a fast sink's distribution with a slow one's. The tail you are
looking for gets diluted below the threshold, and the quantile cannot tell you
*which* sink it came from. Aggregating `shard` away is fine: those are one
population.

The two legs with no histogram are both sleeps, and deliberately so: a shard
parked is a *level*, not an event. They are published by different gauges,
and reading the wrong one is how the residual becomes a mystery:

- **Backing off between attempts on an available replica** —
  `spate_sink_retry_backoff_seconds` publishes the step live.
- **Every replica quarantined, waiting for a probe** —
  `spate_sink_retry_backoff_seconds` reads **`0`** here, because no attempt is
  being backed off. `spate_sink_shard_healthy == 0` covers this state. It is a
  covering signal, not an equivalent one: the write loop waits only when no
  replica is circuit-closed, but a shard with none can still be handing out a
  half-open probe rather than waiting.

So a flush p99 that exceeds write + permit wait is a shard sleeping rather than
a shard writing. Check `spate_sink_shard_healthy` before you check the
backoff gauge. A quarantined shard can hold a flush open for a whole `open_for`
window with the backoff gauge flat at zero throughout.

Asymmetries worth knowing before you subtract one family from another.
Flush is observed once per **batch** and only for batches that settled. Write
is observed once per **attempt**, so a batch that retried contributes several
observations, including a batch that is later abandoned, whose completed
attempts stay in `{outcome="error"}` with no matching flush. And "abandoned" is
not only a drain-deadline event: a fatal class, exhausted `retry.max_attempts`,
a panicking write task, or a sink check that stopped the sink all abandon in
steady state with no drain in sight
(`spate_sink_abandoned_batches_total` counts them all). The decomposition is a
way to reason about where a flush went, not an identity to compute.

## Checkpointing (`spate_checkpoint_*`)

<CheckpointMetrics />

`spate_checkpoint_pending_batches` carries `partition` only if
`metrics.per_partition_detail` is `true`. Every partition that the checkpointer
tracks then has a series, including one with nothing pending. When a partition
leaves the assignment, the next commit cycle sets its series to `0`, for the
reason in [Absent, zero, and stale](#absent-zero-and-stale). Select the maximum
with `{partition=""}`, because a `sum` over the bare name adds it to the
partitions. A reading above `checkpoint.max_pending_batches` is a defect.

A source can store the positions of a commit and make them durable later, so
commits and flushes are counted apart. The final commit of a stop counts as one
commit. A source with nothing to flush counts `ok`. The process can exit before
a scrape reads the flush at the end of a run, so read
`ExitReport::final_commit_error` for that one.

A partition counts in `spate_checkpoint_ceiling_pauses_total` once it has stayed
at the limit for `backpressure.min_pause`. A source can stop fetching some time
after its lanes are paused.

`spate_checkpoint_watermark_age_seconds` is the first signal to alert on for a
stuck pipeline. It restarts when the watermark moves. A partition that is
revoked with batches in flight keeps counting until they settle, so the age can
read above `0` while `spate_checkpoint_pending_batches` reads `0`.

Cardinality note: a feed reader mints a checkpoint partition for each lane it
runs, and a partition id is never reused. Per-partition series under
`metrics.per_partition_detail: true` therefore grow over a long job; the
default (off) is unaffected. A retired lane's checkpoint series is zeroed once
the checkpointer stops tracking it, which keeps a `sum` over the family honest.
Zeroing bounds nothing else. The exporter holds the series and its labels for
the life of the process, so scrape size and memory both grow by one series per
retired lane and never shrink, and the figure to budget against is the number
of lanes a job retires rather than the number it holds at once.
`spate_source_lag_records` is ungated, so a source that both publishes lag and
mints monotonic partition ids would grow without bound. No shipped source
does: each has a bounded set of partitions or publishes no lag. A new connector
must not either.

## Feed (`spate_feed_*`)

A source that reads a [work feed](../02-concepts/09-work-feed.mdx) reads
it through the runtime, which records the calls that receive, renew, settle,
hand back and publish units, on any backend. The series carry `component="feed"`
and the backend's key in the `feed:` section as `component_type`. Calls on a
feed handed to the source directly, and on a handle kept after passing the feed
to `Pipeline::with_feed` or `Pipeline::with_seeded_feed`, are not recorded.

<FeedMetrics />

A delivery stops counting in `spate_feed_held_units` when the feed accepts an
acknowledge, a fail or a hand-back for it, or answers `Gone`. A publish counts
when the publisher first checks or awaits its confirmation. A publisher that
checks on a schedule therefore adds up to one interval to
`spate_feed_publish_duration_seconds`.

`op="renew",error_type="gone"` in `spate_feed_errors_total` counts deliveries
that the feed took back while the source still read them, as when a lease
lapses. The unit is read again from its start under a newer delivery, on this
instance or another.

Readings of `spate_feed_call_duration_seconds` belong in the lowest bucket.

The runtime reads `spate_feed_dead_letter_units` once a minute. The reading adds
up the visible, delayed and in-flight counts of the destination. A failed read
leaves the last reading in place, and a backend that cannot count has no series.
Every instance on a feed reads the same destination, so aggregate with `max`,
because `sum` counts it once for each instance. On some backends the count never
falls, because it holds every unit ever moved there. The page of such a backend
says so.

## End-to-end

<EndToEndMetrics />

`metrics.e2e_basis` sets the start of the measurement:

- `ingest`, the default, starts when the record enters the terminal stage. Clock
  skew does not affect it.
- `event` starts at the event time of the record, so clock skew affects it. A
  record with no event time falls back to `ingest`.

## Pipeline / process

<PipelineMetrics />

`spate_pipeline_io_busy_ratio` is updated every 5 seconds, and covers the time
since the start while that is shorter than 5 minutes. It reads `0` until the
first sample and holds its last value during the shutdown drain. It does not
count the blocking pool.

A worker records its busy time about every 31 polls, so a reading can be off by
the busy time of 31 polls. Over 5 minutes that is a few percent for polls under
about 500 ms, and about 10% for polls of 1 s. Longer polls read late and
unevenly.

The exporter also publishes the CPU time, memory and file descriptors of the
process, through [`metrics-process`](https://crates.io/crates/metrics-process).

## Histogram buckets

Configured on the exporter, by name suffix or full name:

- `*_duration_seconds` and `spate_e2e_latency_seconds`: exponential
  `0.001 .. 60` (1ms, 2.5ms, 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms,
  1s, 2.5s, 5s, 10s, 30s, 60s).
- `spate_sink_batch_rows`: powers of 4 from `64` to `1_048_576`.
- `spate_sink_batch_bytes`: powers of 4 from `4 KiB` to `256 MiB`.

## Alerting starting points

- `spate_checkpoint_watermark_age_seconds > 5m` — a watermark has waited
  five minutes on one batch. An idle pipeline reads 0 because nothing is
  pending. A healthy pipeline at low volume reads up to `checkpoint.interval`
  plus the longest sink `batch.linger` plus the write, so keep the threshold
  above that.
- `increase(spate_checkpoint_commit_flushes_total{outcome="error"}[15m]) > 0` —
  a revocation ended without its commits stored, and the partitions' next owner
  replays the records past the last committed position. The controller logs
  `flush of stored commits failed during revocation` at `WARN`, with the error.
- `rate(spate_source_errors_total{error_type!="fatal"}[5m]) > 0` sustained —
  the source keeps failing and the runtime keeps polling it. Both probes can
  stay green. The runtime logs `retryable source poll error`, at a limited
  rate, or `retryable source control-plane error` at `WARN`, with the error.
- `increase(spate_source_revocation_timeouts_total[15m]) > 0` — a pipeline
  thread could not flush within `checkpoint.drain_timeout`, usually because the
  sink is too slow, and the partitions' next owner replays its records.
- `spate_backpressure_paused == 1` sustained — the sink cannot keep up, or a
  shard queue is too shallow to ride out slow writes. Pauses with
  `spate_queue_full_events_total` rising and `spate_sink_inflight_batches`
  below the cap on every shard point at a shard worker that has stopped taking
  chunks, or at a queue too shallow for the threads that fill it
  ([Queues](../05-deployment/tuning.mdx#queues)).
- `spate_pipeline_io_busy_ratio > 0.9` sustained while the sink queues fill —
  the I/O runtime's workers are the limit. Raise `pipeline.io_threads` before
  reading it as a slow sink. The pipeline also logs one warning when a full
  5-minute window averages 0.9 or above. It logs it again only after the
  average has read below 0.9 for a full 5 minutes.
- `rate(spate_deser_records_dropped_total[5m]) > 0` — schema drift or poison
  messages being skipped.
- `max by (pipeline) (spate_feed_dead_letter_units) > 0` — work units have
  reached the feed's dead-letter destination and are not delivered again. A
  bounded job ends stalled over them, and a job that runs until a shutdown keeps
  running past them. On some backends this gauge and the job's dead-letter
  read can both miss them for a time
  ([Kafka feed](../04-connectors/feeds/kafka/README.mdx#a-broker-cut-off-from-its-cluster)).
  A run on a seeded in-process feed can end `Completed` with them. On a backend
  whose count never falls, alert on a rise instead.
- `spate_sink_replica_healthy == 0` — replica down; sustained across all
  replicas of a shard means the shard channel will fill and pause the source.
- `spate_sink_replica_probe_failing == 1` for more than 10m — a replica of an
  idle shard does not answer, so the shard has one replica fewer when writes
  come back. The sink logs `sink replica failed its readiness probe` at `WARN`
  when the replica starts failing, with the error. Alert on
  `spate_sink_replica_healthy == 0` as well: on a shard that writes about once a
  minute, this gauge drops to `0` at the probe round after each write, and
  `spate_sink_replica_healthy` reads `0` once the replica's breaker opens.
- `spate_sink_shard_healthy == 0` — no replica of the shard is circuit-closed;
  intake stalls and the shard back-pressures the source (the whole-shard
  escalation of the per-replica `replica_healthy` signal). Recovery probes keep
  firing every `open_for` plus the failing probe's own duration, since the
  re-open deadline is stamped when the failure is reported, so the gauge stays
  0 through failed probe cycles until one succeeds. Pair with a rising
  `spate_sink_replica_errors_total{replica}` to identify the failing endpoints.
- `spate_sink_check_failing == 1` for more than 10m — the sink's check has not
  been able to tell whether the sink can still write correctly without a
  restart, so a change on the sink's remote, for example, would go unseen. The
  sink logs the first failing round at `WARN` under `sink check could not tell
  whether the sink needs a restart`, with the error.
- `spate_sink_retry_backoff_seconds` sustained near `retry.max` — the shard is
  parked between attempts, not idle. Threshold at `(1 - retry.jitter) *
  retry.max`, **not** at `retry.max`: jitter only ever shortens a delay, so at
  the ceiling the published step is spread over `[(1 - jitter) * max, max]`
  and an `== retry.max` rule never fires. With a patient policy
  (`max_attempts: 0` and a `retry.max` over 5m, the combination the sink
  warns about at startup) this is the *only* live signal:
  `spate_sink_retries_total` goes flat because it moves on attempts,
  `spate_sink_inflight_batches` stays pinned, and `spate_sink_shard_healthy` can
  read `1` throughout *as long as no replica's breaker opens*, because a batch
  can keep failing retryably while other batches keep the breakers closed. Pair
  with `spate_sink_errors_total{error_type="retryable"}` for the cause.
  Complementary, not overlapping: a shard whose every replica *is* quarantined
  also sleeps, and this gauge reads `0` there because no attempt is being
  backed off. `spate_sink_shard_healthy == 0` covers that state. The write loop
  waits only when no replica is circuit-closed, though a shard with none can
  still be handing out a half-open probe rather than waiting, so the gauge is
  the wider of the two. Alert on both to cover every parked state.
- `histogram_quantile(0.99, sum by (le, pipeline, component) (rate(spate_sink_write_duration_seconds_bucket{outcome="ok"}[5m])))`
  above your write budget — the sink itself is slow. Alert on this rather than
  on `spate_sink_flush_duration_seconds`, which also carries the permit wait and
  the backoff sleeps and so fires on a saturated *pipeline* as readily as on a
  slow *sink* ([What a flush contains](#what-a-flush-contains)). If write
  duration is flat while flush p99 climbs, read
  `spate_sink_permit_wait_duration_seconds` next, and `spate_sink_shard_healthy`
  after it: the answer is shards, `inflight.max_per_shard`, or a quarantined
  replica set, not the server. Keep a flush-duration alert too if you have a
  commit-lag SLO, since that is the family the watermark waits on, but do not
  read it as sink latency. Each connector adds alerts over its own families;
  those live in the connector's `## Metrics` section, indexed under
  [Connector families](#connector-families).
