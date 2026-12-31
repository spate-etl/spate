---
description: "A Kafka feed parks the units of an attempt partition it cannot read once its buffer fills, and reads them back on a client of its own."
---

# ADR-0121 — A Kafka feed parks the units of an unreadable attempt partition and reads them back on a client of its own

- **Status:** accepted
- **Date:** 2026-12-05
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

The Kafka feed's gate records each unit's attempt on the attempt topic before
the unit reaches the reader
([ADR-0070](0070-on-kafka-a-units-attempt-is-recorded-before-the-unit-is-read.md)).
A unit whose attempt partition the gate cannot read waits at the gate and counts
against the 128 units the worker buffers for its reader. Every work partition
carries units of every attempt partition, because a unit's attempt partition is
a hash of its position, so pausing some work partitions cannot hold back one
attempt partition's units. Once the waiting units fill the buffer, the consumer
pauses every work partition, and units whose attempt partitions answer stop
reaching the reader until the one partition returns. ADR-0070 recorded this as a
cost.

Releasing a waiting unit without finishing its offset frees the buffer. Reading
the unit again later needs its message, which only the work or retry topic
holds, and the group member is the client that reads those topics.

## Considered options

- Keep the units at the gate, as ADR-0070 recorded.
- Park the units without their bodies, and read them back by seeking the group
  member to their offsets once their attempt partition answers.
- Park the units without their bodies, and read them back on an assign-only
  client of their own once their attempt partition answers.
- Raise the buffer, or size it from the attempt partition count.

## Decision outcome

Chosen option: "Park the units, and read them back on an assign-only client of
their own", because it keeps the other attempt partitions reading without
touching the group member's position.

A seek on the group member was weighed first and set aside. librdkafka applies a
seek that timed out, so a seek reported as failed still moves the position and
every unit from its target is delivered again. librdkafka also seeks the
partition itself when it detects a truncation, which moves the position inside a
refetch the feed did not start. A call on the consumer thread does not hear a
stop. A reader of its own, built as the attempt follower is, has none of these
effects on the group, and blocking on it costs no group membership.

A larger buffer delays the stall without removing it, and holds every waiting
unit's body in memory.

### Consequences

- Good, because the units of the attempt partitions that answer keep reaching
  the reader through an outage of one attempt partition, up to 65,536 parked
  units.
- Good, because a parked unit keeps its offset unfinished, so no commit passes
  it, and its attempt is recorded once when it returns.
- Good, because an attempt write waiting to be sent again counts against a bound
  of its own, so writes stuck in flight to a broker that went down do not hold
  the buffer either.
- Bad, because a parked unit whose message retention deletes before the feed
  reads it back is lost with no rebalance. The feed finishes its offset unread,
  logs it and counts it in `spate_kafka_feed_offsets_skipped_total`. INV-1
  records the exception.
- Bad, because a parked unit holds its partition's commit for the outage, so a
  rebalance during it reads every unit after that offset again, as for a slow
  unit.
- Bad, because the feed runs one more client and one more thread, and each
  refetch reads its partition from its lowest parked offset to its highest.
- Bad, because past 65,536 parked units the feed pauses as it did before.

### Confirmation

INV-1 states the retention exception. Tests in
`crates/spate-kafka/src/feed/tests/cluster/parking.rs`:

- `an_unreadable_attempt_partition_leaves_the_others_reading` shows the other
  attempt partitions keep reading.
- `parked_units_reach_the_reader_once_their_attempt_partition_returns` shows
  every parked unit returns once, counted as its first delivery.
- `attempt_writes_stuck_in_an_outage_leave_the_others_reading` shows the resend
  bound at work.

A test in `crates/spate-kafka/src/feed/tests/cluster/refetch.rs`:

- `a_refetch_job_skips_parked_units_deleted_below_the_log_start` runs on the
  mock cluster and shows the log-start read that decides a skip.

## More information

- Landed in the pull request that closes #1258.
- [ADR-0070](0070-on-kafka-a-units-attempt-is-recorded-before-the-unit-is-read.md)
  records the gate and the cost this decision addresses.
- [Kafka feed: Backpressure](https://github.com/spate-etl/spate/blob/c5b5ce0ddb52085aefa5118216a253982bf5e148/docs/user/04-connectors/feeds/kafka/README.mdx#backpressure)
  describes the behavior.
