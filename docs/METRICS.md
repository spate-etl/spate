---
description: "Every metric family and its labels, plus alerting starting points for sink and source signals."
---

# Metrics

Spate instruments every pipeline stage through the
[`metrics`](https://crates.io/crates/metrics) facade. The framework installs an
exporter selected by the `metrics` config section: `prometheus` exposes a scrape
endpoint on the admin server, which the `admin` section binds; `none` disables
export, and that endpoint answers 404. Pipeline authors and connectors register
their own metrics through the same facade, and anything recorded is exported
alongside the framework's. The recommended path is a `Meter`: it attaches the
three standard labels below and **auto-prefixes the name `spate_<namespace>_`**,
so custom series live under the same `spate_` umbrella and an operator finds
everything under one root. You pass a local name (`schema_fetches_total`); the
`Meter` adds the prefix. The namespace is `custom` for pipeline-author metrics
(`spate_custom_*`) or a segment a connector claims (`spate_kafka_*`). A
namespace can never be or begin with one of the framework's reserved stage roots
(`source`, `deser`, `operator`, `queue`, `backpressure`, `sink`, `checkpoint`,
`coordination`, `feed`, `e2e`, `pipeline`), so custom families cannot collide
with a framework metric. A built-in source or sink receives its `Meter` from the
runtime, scoped by its declared `component_type` and its role
(`spate_<component_type>_source_*` / `_sink_*`). A feed backend receives one
scoped by its `component_type` (`spate_<component_type>_feed_*`), so a connector
that plays more than one role keeps its families apart. A deserializer receives
one when a chain starts from it, scoped `spate_<component_type>_deser_*` and
labeled like its `spate_deser_*` stage, so the two join on `pipeline` and
`component`. A component whose `component_type` is a reserved root or `custom`
receives none. One whose `component_type` begins with a reserved root receives
none either, and the runtime logs a warning naming the root.

A `Meter` local name may not begin with a role segment (`source_`, `sink_`,
`feed_`, `deser_`), because the framework reserves those to scope a component
by role. A `Meter` built by hand with `Meter::new` or `with_namespace` holds no
role segment at any position of its namespace or its local names, because such
a name could spell a component's role-scoped family and sum into its
series. A local name uses only lowercase `[a-z0-9_]`, because the exporter
rewrites any other character to `_`. Dropping to the raw
`metrics` macros is the escape hatch for
a metric you deliberately want *outside* the `spate_` namespace. See
[Instrumenting connectors](user-guide/06-extending/instrumenting-connectors.mdx).

## Conventions

- All framework metrics are prefixed `spate_`. Process metrics
  (`process_*`) follow their own standard and are unprefixed.
- A name ending in `_total` is a counter. The one exception is
  `spate_backpressure_paused_seconds_total`, a gauge that only rises. A unit
  suffix (`_seconds`, `_bytes`, `_rows`) names the unit of the value.
  [Instrumenting connectors § Contracts](user-guide/06-extending/instrumenting-connectors.mdx#contracts)
  states how a name is chosen.
- **Standard labels on every framework metric:** `pipeline` (pipeline name),
  `component` (instance id from config/builder, e.g. `orders_kafka`),
  `component_type` (implementation, e.g. `kafka`, `clickhouse`, `map`).
- Additional labels are listed per metric. Labels marked ⚠ are
  cardinality-sensitive: `partition` labels appear only when
  `metrics.per_partition_detail: true` (default `false`); `shard` and
  `replica` are bounded by cluster topology and always on.
  **`spate_source_lag_records` is the one exception.** Its `partition` label is
  unmarked because consumer lag is always published. It is the family's only
  representation, and a cardinality knob that could delete a golden signal is
  how a maximally backlogged consumer ends up reporting nothing.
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
| `spate_kafka_source_*` | [Kafka source](user-guide/04-connectors/sources/kafka/README.mdx#metrics) |
| `spate_kafka_sink_*` | [Kafka sink](user-guide/04-connectors/sinks/kafka/README.mdx#metrics) |
| `spate_kafka_feed_*` | [Kafka feed](user-guide/04-connectors/feeds/kafka/README.mdx#metrics) |
| `spate_s3_source_*` | [S3 source](user-guide/04-connectors/sources/s3/README.mdx#metrics) |
| `spate_csv_deser_*`, `spate_tsv_deser_*` | [CSV and TSV format](user-guide/04-connectors/formats/csv/README.mdx#metrics) |
| `spate_json_deser_*` | [JSON format](user-guide/04-connectors/formats/json/README.mdx#metrics) |
| `spate_datagen_source_*` | [Datagen source](user-guide/04-connectors/sources/datagen/README.mdx#metrics) |
| `spate_sqs_feed_*` | [SQS feed](user-guide/04-connectors/feeds/sqs/README.mdx#metrics) |
| `spate_custom_*` | Whatever registered it — the default namespace for pipeline-author metrics. |

A connector that registers no families of its own is fully described by the
framework families below, labeled with its `component_type`.

## Source (`spate_source_*`)

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_source_records_total` | counter | | Records emitted by the source (post-poll, pre-deserialization). |
| `spate_source_bytes_total` | counter | | Payload bytes emitted. |
| `spate_source_poll_duration_seconds` | histogram | | Time spent inside `poll` per call. |
| `spate_source_lag_records` | gauge | `partition` | Consumer lag (the end of what the source can read − committed), **always per partition** — there is no aggregate series. Aggregate in the query layer: `sum` for total backlog (comparable with the broker's group lag), `max` for the worst partition. A partition whose lag the client has not measured yet is **absent**; a partition the member no longer owns reads `0`. |
| `spate_source_rebalances_total` | counter | `event` (`assign`\|`revoke`) | Lane-set events the source reported. `assign` counts each new set of lanes that replaces the previous one, an empty set included. `revoke` counts each drain of live lanes the source asks for, whether a rebalance or the source itself started it. One event counts once, however many lanes it carries. Lanes added to or retired from the current set count nothing, and neither does the drain the runtime runs when an assignment arrives over live lanes. |
| `spate_source_errors_total` | counter | `op` (`poll`\|`poll_events`), `error_type` (`retryable`\|`record_level`\|`fatal`) | Errors the source returned. `op="poll"` is a lane's read on a pipeline thread, and `op="poll_events"` is the source's control plane. `error_type` is the class the source gave the error. A `fatal` error stops the pipeline, and the runtime polls again after any other. An error that a source handles itself, or replaces with an event in the same call, is not counted. |
| `spate_source_revocation_timeouts_total` | counter | | Drains of live lanes that reached their deadline: `checkpoint.drain_timeout`, or the stop reserve for a drain that starts during a graceful stop. A revocation drains its lanes, and so does an assignment that replaces lanes still live. Records still unflushed at the deadline replay on the partitions' next owner. A drain that finishes as the deadline passes counts too. |
| `spate_source_active_lanes` | gauge | | Currently assigned lanes (partitions). |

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
[connector's page](user-guide/04-connectors/sources/kafka/README.mdx#transaction-markers)
describes.

Give the absence and partial-measurement alerts a `for:` window of a minute or
so. Both are legitimately true at startup. A partition's series appears at the
first statistics tick once it has a committed offset, which under `latest` is
when it is assigned. Under `earliest`, a partition never committed before
has one after the first commit (with the defaults, `5s + 5s`, longer if
the first assignment is slow), so a bare `absent()` pages on every deploy.

### Absent, zero, and stale

The exporter has no way to delete a series, and no idle timeout is configured,
so a series renders for the life of the process once registered. The three
states are therefore distinguished by value, not by presence:

- **absent** — never measured. No commit yet, statistics disabled, or the
  source does not publish lag at all.
- **`0`** — measured. Either the consumer is caught up, or the member no
  longer owns that partition: on losing a partition a member zeroes it, so
  that `sum` across members stays equal to the real backlog rather than
  double-counting a partition that has moved.
- **stale** — cannot happen for a partition a member lost, which is what the
  zeroing buys. A frozen non-zero value means the member still owns the
  partition and librdkafka has stopped measuring it (a leader change, say), or
  it is a
  [reading that holds still](user-guide/04-connectors/sources/kafka/README.mdx#transaction-markers);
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
- **A close left running keeps the claims it holds.** When a source or feed
  has not closed by the time `run` gives up on it, the close goes on in the
  background. It keeps the feed's series claimed, and the source's when the
  source kept the `SourceMetricsCtx::stage_metrics` handle, as the Kafka
  source does. It also keeps any gauge the source or the feed claimed.
  A pipeline rebuilt in the same process with the same name fails to start
  until that close ends.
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

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_deser_records_total` | counter | `outcome` (`ok`\|`error`) | Deserialization attempts by outcome. One input payload may yield 0..N records; this counts outputs, plus one `error` per failed payload. |
| `spate_deser_records_dropped_total` | counter | `reason` (`skip_policy`) | Payloads dropped by the Skip error policy. |
| `spate_deser_not_ready_replays_total` | counter | | Payload replays waiting on an upstream dependency (e.g. a schema-registry fetch), one per `NotReady` answer. Neither an error nor backpressure — the batch retries and completes once the dependency arrives. |
| `spate_deser_batch_duration_seconds` | histogram | | Deserialization time per source batch, including a batch with no payloads, which a source returns to retire offsets that hold no record. |

## Operators (`spate_operator_*`)

Each operator stage reports under `component="<component>.<idx>_<type>"`,
where `<idx>` is the stage's position in the chain from 0. `<type>` is its
`component_type`: the combinator's name, such as `map`, or a user stage's
`COMPONENT_TYPE`.

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_operator_records_in_total` | counter | | Records entering the operator. |
| `spate_operator_records_out_total` | counter | | Records emitted downstream (filter drops, flat_map fan-out, a user stage emitting zero or several records, and a split record emitted to several branches make this differ from in). |
| `spate_operator_records_dropped_total` | counter | `reason` (`filtered`\|`skip_policy`\|`unrouted`) | Records intentionally removed (`unrouted`: matched no split-sink branch under an `unmatched: Skip` policy). |
| `spate_operator_errors_total` | counter | `error_type` (`record_level`\|`fatal`) | Errors by what the stage did with them: `record_level` for a record a Skip policy dropped, `fatal` for a failure that stopped the pipeline. No error here is retryable: an operator stage carries no error class to retry on, and `spate_sink_errors_total` is where that class is reported. A `fatal` counts once per stage instance that tripped, so one cause reads as one per pipeline thread. |
| `spate_operator_batch_duration_seconds` | histogram | | Processing time per batch through this operator, including a batch with no payloads. |

## Queues (pipeline → sink handoff) (`spate_queue_*`)

Queues are labeled by edge: `queue` = `<upstream>-><downstream>` (e.g.
`chain->sink/shard-3`).

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_queue_depth` | gauge | `queue` | Chunks currently queued, sampled by the senders on each send and by the shard worker after each intake pass. Two writers set it, so a reading can trail the channel by one write until the next send or intake pass. While a sealed batch waits for an `inflight.max_per_shard` slot the worker reads nothing, and the gauge holds the senders' sample, typically `capacity`. A closed queue keeps its last reading through the shutdown drain. The live resume decision uses the channel directly, not this gauge. |
| `spate_queue_capacity` | gauge | `queue` | The queue's bound in chunks: the sink's `queue.max_bytes` divided by its `chunk.target_bytes`, rounded up, or 8 when `queue.max_bytes` is unset. |
| `spate_queue_full_events_total` | counter | `queue` | `try_send` rejections, never a block. A rejection pauses the source at once while a shard waits for an `inflight.max_per_shard` slot, and otherwise only once rejections have lasted `backpressure.min_pause` with no push or flush completing. A rejected chunk is parked and retried, and every retry that still finds the queue full counts again. A blocked push, or a flush while lanes stop or the pipeline shuts down, retries after a wait that starts at 200 µs and doubles up to 2 ms by default. An idle flush, or a flush the controller asks for before a checkpoint commit or at a source's hint, is tried again later from the thread's loop. So during a sustained stall the count follows the retries, and one fill episode counts many times. |

## Backpressure (`spate_backpressure_*`)

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_backpressure_paused` | gauge | | 1 while the source is paused by the watermark controller. |
| `spate_backpressure_paused_seconds_total` | gauge (monotonic) | | Cumulative paused time. Exported as a gauge because the `metrics` facade's counter is integer-only; treat as a counter in queries (`rate()` works). |
| `spate_backpressure_pause_events_total` | counter | | Pause transitions. High when pauses flap, or when a sink at its limit with many write permits cycles them as permits free. |
| `spate_backpressure_inflight_bytes` | gauge | | Current in-flight byte budget usage. One series per pipeline, under `component="runtime"`, `component_type="pipeline"`, because the budget is one counter per pipeline. |

## Sink (`spate_sink_*`)

In a [multi-sink](user-guide/02-concepts/06-multi-sink.mdx) pipeline each sink's
series carry its name as the `component` label (a single sink uses
`component="sink"`), so per-table sink metrics never collide.

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_sink_records_total` | counter | `shard` | Records durably written (acknowledged flushes only). |
| `spate_sink_bytes_total` | counter | `shard` | Bytes durably written, counted before the sink's frame codec. |
| `spate_sink_batch_rows` | histogram | | Rows per sealed batch. Counted in rows, as `batch.max_rows` is, so a reading compares directly with that limit and the `rows` flush reason. |
| `spate_sink_batch_bytes` | histogram | | Bytes per sealed batch, counted before the sink's frame codec. |
| `spate_sink_flushes_total` | counter | `shard`, `reason` (`rows`\|`bytes`\|`linger`\|`drain`) | Flushes by trigger. |
| `spate_sink_flush_duration_seconds` | histogram | `shard` | **Seal→settle** per durably written batch: the wait for an `inflight.max_per_shard` slot, every attempt, every retry-backoff sleep and quarantine probe wait, and the write that finally succeeded. The right input for a commit-lag budget and the **wrong** first reach for "is the sink slow" — see [What a flush contains](#what-a-flush-contains). Only settled batches are observed; an abandoned one is counted by `spate_sink_abandoned_batches_total` instead. |
| `spate_sink_write_duration_seconds` | histogram | `shard`, `outcome` (`ok`\|`error`) | One **attempt**, wrapping the sink write and nothing else *of the framework's* — no permit wait, no retry backoff, no probe wait. This is the "how fast is the sink system" signal. Note what that does include: a connector that sleeps *inside* its write puts that sleep here (the Kafka sink does, on a full producer queue), and the wall-clock charges whatever the sink's I/O runtime was busy with at each await point. Every attempt is observed, retries included, so the count is per attempt rather than per batch. Split by outcome because a fatal reject in a millisecond and a timeout after thirty seconds are both attempts, and mixing them moves the distribution in opposite directions; the error's taxonomy class stays on `spate_sink_errors_total{error_type}`. An attempt aborted at the drain deadline is never observed — but attempts that completed before the abort are. |
| `spate_sink_permit_wait_duration_seconds` | histogram | `shard` | Time a sealed batch waited for one of its shard's `inflight.max_per_shard` slots before its first write attempt — the queueing share of a flush. Observed for every sealed batch **that starts a write**, the healthy near-zero case included: a family that appeared only under contention would read as absent exactly when you want to confirm there is none. A batch the drain deadline drops before it ever gets a permit is not observed, so during a rough shutdown this count runs *below* the number of batches sealed. The queue is FIFO and normally holds one batch, in which case the wait is roughly one in-flight write's remaining time; it can hold more — up to one intake pass, plus the drain force-seal — and a batch behind others is then observed with a wait spanning several write completions. Reaching more than one requires a single chunk to cross `batch.max_bytes` on its own, so on a sane `chunk.target_bytes` this stays at one. |
| `spate_sink_retries_total` | counter | `shard` | Flush attempts beyond the first. |
| `spate_sink_retry_backoff_seconds` | gauge | `shard` | Retry backoff the shard is currently sleeping between write attempts **on an available replica**; `0` when no write is backing off. The step being served, **not** the time left in it — it does not count down, and jitter puts it in `[(1 - retry.jitter) × step, step]`. A shard writes up to `inflight.max_per_shard` batches at once, each backing off independently, so this is the max across them: it answers "is this shard asleep right now, and for how long", which the counters cannot (`spate_sink_retries_total` only moves on an *attempt*, so a shard parked in a long backoff looks flat and idle). A shard whose every replica is quarantined also sleeps — waiting for the earliest of a probe window and an in-flight probe reporting — and reads `0` here, because no attempt is being backed off; `spate_sink_shard_healthy == 0` covers that state. The implication runs one way: the write loop waits only when no replica is circuit-closed, but a shard with none can still be handing out a half-open probe rather than waiting. That is the safe direction — alerting on shard health cannot miss a parked shard. |
| `spate_sink_errors_total` | counter | `shard`, `error_type` | Write errors by taxonomy class. |
| `spate_sink_inflight_batches` | gauge | `shard` | Sealed batches not yet settled — those being written **plus** any sealed batch still queueing for one of the shard's `inflight.max_per_shard` slots. It can therefore sit one above the cap while a batch waits, and further above it in the pathological case where a single chunk crosses `batch.max_bytes` on its own (see `spate_sink_permit_wait_duration_seconds`). Read it against the cap for saturation, not as an equality. |
| `spate_sink_replica_healthy` | gauge | `shard`, `replica` | 1 = circuit closed, 0 = not usable — open (quarantined) **or** half-open, where a replica is being probed but is not yet carrying ordinary writes. The distinction matters when reading `spate_sink_shard_healthy`, which is `≥1 replica closed` by the same rule. The gauge follows writes, and the readiness probe does not set it: a replica that no write reaches keeps its last value while it fails its probe, and `spate_sink_replica_probe_failing` reads `1` for it. |
| `spate_sink_replica_probe_failing` | gauge | `shard`, `replica` | 1 while the replica fails the sink's readiness probe, 0 once it answers. A probe round asks a shard that no write has reached for 30 seconds. A round that skips a shard sets its replicas to `0`, and `spate_sink_replica_healthy` covers them while the shard writes. So `0` means the replica answered its last probe, or no round is asking it. A replica that a round asks and does not reach before the round ends keeps its value. Published as `0` from build, and only by a sink with a probe. `/readyz` stays ready while another replica of the shard answers. |
| `spate_sink_breaker_opens_total` | counter | `shard`, `replica` | Circuit-breaker open transitions. |
| `spate_sink_replica_errors_total` | counter | `shard`, `replica` | Failed write attempts attributed to a replica — which endpoint is erroring (`spate_sink_errors_total` gives the class breakdown per shard). |
| `spate_sink_shard_healthy` | gauge | `shard` | 1 = the shard has ≥1 circuit-closed replica; 0 = no replica is circuit-closed (every one quarantined or half-open probing) — intake stalls and the shard back-pressures the source while recovery probes keep firing. The probe cadence is `open_for` **plus** the probe's own duration — the re-open deadline is stamped when a failure is reported, not when the attempt began. Concurrency while half-open is budgeted by `breaker.half_open_probes` (default 1) per probe episode, not globally: a failure reported by an earlier attempt re-opens the replica and ends the episode, so a probe still in flight from it can overlap the next one. Size a replica's capacity for that, not for exactly one. While the shard writes, this gauge decides the shard's half of `/readyz`: `0` reads not ready. A shard that no write has reached for 30 seconds reads its readiness probe instead. |
| `spate_sink_check_failing` | gauge | | 1 while the sink's check cannot tell whether its remote still matches what the sink read at build, 0 once a round passes. Published as `0` from build, and only by a sink that attaches a check, such as a ClickHouse sink with a `distributed` block. A check that finds a change refuses the sink and fails the run, and leaves this gauge as its last round set it. `/readyz` does not follow it: a check that cannot tell leaves the sink writing and ready. |
| `spate_sink_abandoned_batches_total` | counter | `shard` | Batches whose acknowledgments failed, so the data replays after restart — a fatal error class, exhausted `retry.max_attempts`, a panicking write task, a sink check that stopped the sink, or a drain deadline expiring at shutdown. Only the last is a shutdown event; see [What a flush contains](#what-a-flush-contains). |
| `spate_sink_drain_overruns_total` | counter | `shard` | Shard workers force-aborted for failing to return by the drain deadline. **Non-zero is a framework bug, not an operating condition** — a worker is supposed to abandon at the deadline under its own power. Shutdown still terminated and the data still replays (the acknowledgments fail with the worker), but that shard's batches are missing from `abandoned` above and from the `ExitReport`'s drain counts, so the two disagree by an unknown amount. Alert on `> 0`. |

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
`inflight.max_per_shard` cap. That is how a healthy ClickHouse cluster
(40% CPU, merges keeping up) came to be investigated as a slow one. Ask the
questions separately:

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

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_checkpoint_pending_batches` | gauge | `partition` ⚠ | Unacknowledged batches tracked. The unlabeled series is the max across partitions; a labeled series is published for every partition the checkpointer tracks, including one with nothing unacknowledged. A partition that leaves the assignment is zeroed rather than deleted, on the first commit cycle after it goes, for the reason in [Absent, zero, and stale](#absent-zero-and-stale). Select the aggregate with `{partition=""}`. A `sum` over the bare name adds the max to the per-partition counts. Bounded by `checkpoint.max_pending_batches` — a reading above the limit is a defect. |
| `spate_checkpoint_commits_total` | counter | `outcome` (`ok`\|`error`) | Source commit calls. The final commit of a stop counts as one call. A source can store the positions and make them durable later, so `spate_checkpoint_commit_flushes_total` counts the flush apart. |
| `spate_checkpoint_commit_flushes_total` | counter | `outcome` (`ok`\|`error`) | Flushes of the source's stored commits: one for each revocation, after its lanes drain, and one at the end of a run. After an `error`, the records past the last committed position replay. The process can exit before a scrape reads the flush at the end of a run, so read `ExitReport::final_commit_error` for that one. A source with nothing to flush counts `ok`. |
| `spate_checkpoint_commit_duration_seconds` | histogram | | Commit round-trip. |
| `spate_checkpoint_ceiling_pauses_total` | counter | | Times a partition held at `checkpoint.max_pending_batches` for `backpressure.min_pause` had its lanes paused at the source. A source can stop fetching some time after its lanes are paused. |
| `spate_checkpoint_watermark_age_seconds` | gauge | | How long the longest-waiting partition watermark has waited on its head batch, pending or failed. It restarts when the watermark moves and reads 0 when nothing is pending. A partition revoked with batches still in flight keeps counting until they resolve, so it can read above 0 while `spate_checkpoint_pending_batches` reads 0. The primary "stuck pipeline" alert signal. |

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
mints monotonic partition ids would grow without bound. No shipped source does
(Kafka's partitions are bounded by the topic; the S3 source publishes no lag),
but a new connector must not.

## Feed (`spate_feed_*`)

A source that reads a [work feed](user-guide/02-concepts/09-work-feed.mdx) reads
it through the runtime, which records the calls that receive, renew, settle,
hand back and publish units, on any backend. The series carry `component="feed"`
and the backend's key in the `feed:` section as `component_type`. Calls on a
feed handed to the source directly, and on a handle kept after passing the feed
to `Pipeline::with_feed` or `Pipeline::with_seeded_feed`, are not recorded.

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_feed_units_received_total` | counter | | Deliveries the source received. A redelivery counts again. |
| `spate_feed_held_units` | gauge | | Deliveries the source holds: received, and neither settled by an acknowledge, fail or hand-back the feed accepted nor answered `Gone`. |
| `spate_feed_units_acknowledged_total` | counter | | Acknowledges the feed accepted. |
| `spate_feed_units_failed_total` | counter | | Fails the feed accepted. Each returns the unit for redelivery or, at the feed's delivery cap, moves it to the dead-letter destination. |
| `spate_feed_units_handed_back_total` | counter | | Hand-backs the feed accepted during a graceful stop. |
| `spate_feed_renewals_total` | counter | | Renewals the feed accepted. |
| `spate_feed_units_published_total` | counter | | Publishes the feed confirmed it stored, counted when the publisher first checks or awaits the confirmation. |
| `spate_feed_errors_total` | counter | `op` (`receive`\|`renew`\|`acknowledge`\|`fail`\|`hand_back`\|`publish`), `error_type` (`gone`\|`refused`\|`retryable`\|`fatal`) | Calls answered with an error, and publishes whose confirmation settled with one. `error_type` is the feed's error kind, and the error's text is never a label. `op="renew",error_type="gone"` counts deliveries the feed took back while the source still read them, as when a lease lapses: the unit is read again from its start under a newer delivery, on this instance or another. |
| `spate_feed_call_duration_seconds` | histogram | `op` | Time spent inside one call. A feed call never waits on I/O, so readings belong in the lowest bucket, and a heavier tail is a backend blocking its caller. |
| `spate_feed_publish_duration_seconds` | histogram | | Time from a publish to the first check or await that found its confirmation settled, either outcome. A publisher that checks on a schedule adds up to one interval of its own. |
| `spate_feed_dead_letter_units` | gauge | | Units in the feed's dead-letter destination: the visible, delayed and in-flight counts of a depth read the runtime makes once a minute. Absent until the first read settles, and on a backend that cannot count. A failed read leaves the last reading in place. Every instance on a feed reads the same destination, so aggregate with `max`, not `sum`. A backend whose count never falls, because it counts every unit ever moved there, says so on its page. |

## End-to-end

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_e2e_latency_seconds` | histogram | | Source-to-durable-write latency, observed by the sink worker at each durable flush from the batch's **oldest** record. Time basis is `metrics.e2e_basis`: `ingest` (default, skew-free: time since the record entered the terminal stage) or `event` (against the record's event time; clock-skew sensitive, falls back to ingest when no event time exists). |

## Pipeline / process

| Metric | Type | Extra labels | Description |
|---|---|---|---|
| `spate_pipeline_info` | gauge | `version` | Constant 1; carries build metadata. |
| `spate_pipeline_state` | gauge | `state` (`starting`\|`running`\|`draining`\|`failed`) | 1 for the current state, 0 otherwise. |
| `spate_pipeline_threads` | gauge | | Pipeline thread count. |
| `spate_pipeline_io_busy_ratio` | gauge | | Mean fraction of time the I/O runtime's async workers spent running tasks, from 0 to 1, averaged over the trailing 5 minutes (since start while shorter) and updated every 5s. A worker records its busy time about every 31 polls, so once the window is full a reading can be off by up to 31 polls' worth of busy time over the 5 minutes: a few percent for polls under about 500 ms and about 10% at 1 s polls. Longer polls read late and unevenly. The blocking pool is not counted. Reads 0 until the first sample, and holds its last value during the shutdown drain. |
| `process_*` | — | | CPU, memory, fds via `metrics-process`. |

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
  sink is too slow, and the partitions' next owner replays its records. If
  `spate_deser_not_ready_replays_total` rises at the same time, the cause can be
  a thread that waited on a schema for a partition the revocation left in place.
- `spate_backpressure_paused == 1` sustained — the sink cannot keep up, or a
  shard queue is too shallow to ride out slow writes. Pauses with
  `spate_queue_full_events_total` rising and `spate_sink_inflight_batches`
  below the cap on every shard point at a shard worker that has stopped taking
  chunks, or at a queue too shallow for the threads that fill it
  ([Queues](user-guide/05-deployment/tuning.mdx#queues)).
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
  running past them. On Apache Kafka, while a broker is cut off from its
  cluster, this gauge and the job's dead-letter read can both miss them
  ([Kafka feed](user-guide/04-connectors/feeds/kafka/README.mdx#a-broker-cut-off-from-its-cluster)).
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
  been able to tell whether its remote still matches what the sink read at
  build, so a change there would go unseen. The sink logs the first failing
  round at `WARN` under `sink check could not tell whether its remote still
  matches`, with the error.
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
