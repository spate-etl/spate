---
description: "A ClickHouse sink asks its replicas up to 32 at a time, so a large store with silent or slow replicas can read cannot tell."
---

# ADR-0137 — A ClickHouse sink asks its replicas up to 32 at a time

- **Status:** accepted
- **Date:** 2026-12-19
- **Supersedes:**
  [ADR-0136](0136-a-clickhouse-re-read-ends-within-the-check-round.md) (in
  part: one request and one timing thread per replica at once with no cap,
  `connect` and a short round asking one at a time, and a swap behind a silent
  node failing the run in its first round),
  [ADR-0134](0134-a-moved-clickhouse-replica-fails-the-run-while-another-fails.md)
  (in part: a replica that names another shard failing the run while any
  number of others do not answer, and `connect` and a short round stopping at
  the first failed replica with no other asked)
- **Superseded by:**
  [ADR-0140](0140-a-clickhouse-re-read-reads-ready-while-every-shard-has-a-replica-that-answers.md)
  (in part: the replicas asked in store order, and a replica asked after the
  share failing the round)

## Context and problem statement

The ClickHouse sink asks every replica of its store at four points:
`connect`, the readiness probe, the placement re-read
([ADR-0134](0134-a-moved-clickhouse-replica-fails-the-run-while-another-fails.md)),
and the re-read's round while the cluster lists fewer shards
([ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md)).
The re-read and the round without the endpoint asked every replica at once,
each request with a timing thread of its own, so a store of 1000 replicas
started about 1000 threads and sockets each round. `connect` and the short
round asked one replica at a time, so at 1000 replicas that each answer in
40 ms `connect` took over two minutes, and a short round reached only about
450 replicas before its 20-second share ended. `spate_core::task::try_at_once`
and `spate_core::sink::REPLICAS_AT_ONCE`, 32, already bound the probe.

## Considered options

- Keep every re-read at once and `connect` and the short round one at a time.
- Ask up to `REPLICAS_AT_ONCE` replicas at a time everywhere, and keep one
  timing thread per request.
- Ask up to `REPLICAS_AT_ONCE` at a time, and time every request on one
  runtime timer.
- For `connect`: one task per replica that runs its schema read, settings
  check and listing in turn.
- For `connect`: each of the three stages at once, one after another.

## Decision outcome

Chosen options: "up to `REPLICAS_AT_ONCE` at a time, one timing thread per
request", and "each stage at once", because the cap bounds threads and
sockets by 32 whatever the store's size, and it reuses the probe's code.

The re-read and the round without the endpoint keep every answer and judge
in store order once all are in. `connect`'s three stages and the short round
end at the first request that fails, and abort the requests still running.
The short round compares the replicas' counts in store order once every one
has answered, so a failed request wins over a count that differs.

`connect` reads the first replica's schema alone, then the others at once,
and each task compares its columns with the first's. It keeps only the lists
that differ, and refuses the first in store order.

A slot frees only when its request ends, and a request that never answers
holds its slot until the replicas' share of the round ends, 20 seconds from
its start. With k replicas silent among the first 32, the other N − k go
through 32 − k slots, so they are all asked within the share when
⌈(N − k) / (32 − k)⌉ × t, plus the endpoint's three reads, is at most 20
seconds, where t is one listing's time. A replica asked after the share
fails at once. That limit is 30 silent replicas at 1000 replicas and 40 ms,
27 at 1000 replicas and 100 ms, and 27 at 2400 replicas and 40 ms. With none
silent, a store reads in time while one listing takes at most 20 s ÷ ⌈N /
32⌉: 0.62 seconds at 1000 replicas and 0.27 seconds at 2400, half that with
the endpoint at its 10-second bound.

The timing thread stays, as the core's request bound has it. The probe has
asked this way since `spate_core::sink::endpoint_probe` moved onto
`try_at_once`.

### Consequences

- Good, because the probe, `connect` and every re-read start at most 32
  requests and timing threads at once, whatever the store's size.
- Good, because `connect` at 1000 replicas answering in 40 ms takes seconds,
  and a short round at that size reaches its comparison inside its share.
- Good, because one helper runs every listing, and the one-at-a-time loops
  and the re-read's own spawn loop are gone.
- Bad, because with more silent replicas than the limit above, the replicas
  asked after the share fail, a swap among them is not found that round, and
  the round cannot tell, which holds readiness.
- Bad, because a store slower per listing than 20 s ÷ ⌈N / 32⌉ reads cannot
  tell every round and holds readiness, where asking every replica at once
  read it in time.
- Bad, because `connect` and a short round now send every request of a stage
  before a failure ends it, and with several replicas failing the error names
  the first to fail, which can be another kind than the first in store order.
- Bad, because `connect` runs its requests as tokio tasks, so it is awaited
  where spawned tasks run, such as `pipeline.block_on`.

### Confirmation

`crates/spate-clickhouse/src/config.rs`:
`the_first_failure_ends_each_connect_stage` and
`a_silent_replica_holds_no_other_while_shards_are_missing`, which replace
ADR-0134's `connect_stops_at_the_first_failed_replica` and
`fewer_shards_stop_at_the_first_failed_replica`. The second also takes over
the failing answer among ADR-0133's tests in `tests/mock.rs`,
`fewer_shards_while_a_replica_does_not_answer_cannot_tell`;
`the_schema_refusal_names_the_first_replica_in_store_order`,
`a_table_missing_on_the_first_replica_is_refused_before_the_others_are_asked`,
`a_short_round_reports_a_failure_over_a_count_seen_first` and
`a_round_with_every_slot_silent_ends_within_the_round`.
`crates/spate-clickhouse/src/http.rs`:
`a_request_started_past_its_share_ends_at_once`.
`crates/spate-clickhouse/tests/replicas_scale.rs`:
`no_phase_asks_more_than_32_replicas_at_once` and
`the_phases_run_against_a_cluster`.

## Evidence

Measured by `crates/spate-clickhouse/benches/replicas_scale.rs`, before and
after this change, on an 18-core Apple silicon laptop and in an arm64 Linux
container (`rust:1.100.0-bookworm`, `--ulimit nofile=256:65536`), one run
each. At 1000 replicas in 1000 shards answering in 40 ms, on macOS:

| phase | before | after |
| --- | --- | --- |
| `connect` | ok, 131,082 ms, 1 in flight | ok, 4,354 ms, 32 in flight |
| re-read | ok, 1,511 threads, 323 in flight | ok, 34 threads, 32 in flight |
| short | a fetch error at the 20 s share, 20,012 ms, after 455 listings | the count comparison, 999 of 1000 shards, 1,502 ms, 32 in flight |
| failing | cannot tell, 1,329 threads, 335 in flight | cannot tell, 32 threads, 32 in flight |

In the Linux container, the same rows went from 133,009 ms to 4,598 ms for
`connect`, from 1,017 threads and 1,000 in flight to 32 and 32 for the
re-read, from a fetch error at 20,009 ms after 451 listings to the count
comparison at 1,610 ms for the short round, and from 1,000 threads and 948 in
flight to 32 and 32 for the failing round.

Every other row of the sweep (10, 100 and 1000 replicas, one and three per
shard, 0 and 40 ms) kept its outcome, and every row held at most 32 requests
in flight. The re-read and the failing round held at most 34 threads above
the phase's start. `connect` held at most 65, its requests' timing threads
and the resolver's blocking threads together. The rig answers on loopback,
so these figures say nothing of a store with silent replicas, which the
limits above cover by arithmetic.

## More information

- Landed in the second pull request for
  [#2797](https://github.com/spate-etl/spate/issues/2797), after the one that
  added `try_at_once` and moved the probe onto it.
- [ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md)
  still decides how long a cluster that lists fewer shards holds readiness.
- [ClickHouse Distributed parity](../user-guide/04-connectors/sinks/clickhouse/distributed-parity.mdx)
  describes the re-read and what the cap costs a large store.
