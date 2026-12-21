---
description: "A sink check that cannot tell leaves /readyz as the probe sets it and sets a gauge, and one that finds a change refuses the sink and reads not ready until exit."
---

# ADR-0140 — A sink check that cannot tell leaves `/readyz` alone

- **Status:** accepted
- **Date:** 2026-12-21
- **Supersedes:**
  [ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)
  (in part: a check that cannot tell holds `/readyz` not ready),
  [ADR-0133](0133-a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound.md)
  (in part: a cluster listing fewer shards holds readiness within its bound),
  [ADR-0134](0134-a-moved-clickhouse-replica-fails-the-run-while-another-fails.md)
  (in part: a failed request holds readiness),
  [ADR-0136](0136-a-clickhouse-re-read-ends-within-the-check-round.md)
  (in part: a moved replica holds readiness while the endpoint is down),
  [ADR-0137](0137-a-clickhouse-sink-asks-its-replicas-up-to-32-at-once.md)
  (in part: a round that cannot tell holds readiness),
  [ADR-0139](0139-a-sink-reads-ready-while-every-shard-has-a-replica-that-answers.md)
  (in part: the placement re-read holds `/readyz` on its own condition)
- **Superseded by:** —

## Context and problem statement

A sink check (`SinkCheckFn` in `spate-core`) reads again something a sink read
from its remote at build, and the only one is the ClickHouse sink's re-read of
its `distributed` placement. ADR-0132 gave each check a `/readyz` condition:
not ready before its first round, and not ready while a round could not tell.
A check that cannot tell stops no write, so the condition only signalled. To
keep that signal from holding a rollout through a restart or a silent replica,
ADR-0133, ADR-0134, ADR-0136 and ADR-0137 each bounded when a partial re-read
could still vouch for readiness, and each bound left a case where replicas went
unheard. Readiness for a sink's shards belongs to its probe (ADR-0139).

## Considered options

- A check that cannot tell leaves `/readyz` alone. It logs the first round of
  a streak and sets a gauge, and a check that finds a change refuses the sink
  and holds its condition not ready until the process exits.
- Keep the hold, and bound again when a partial re-read can vouch for
  readiness.
- Read readiness from the write path, with the check unchanged.
- A marker on a check's error that asks for the 5-second pace only while the
  check decides within a bound, with a plain "cannot tell" at the 30-second
  pace.

## Decision outcome

Chosen option: "A check that cannot tell leaves `/readyz` alone", because a
hold changes no write and steers only the orchestrator, and the one decision
in the core removes the bounds each connector would otherwise need. The
refusal keeps its condition, so a pod whose run is failing stops counting as
ready before it exits. The probe loop keeps today's pace, 5 seconds while a
probe or a check fails. A marker would need a public constructor and a
decision by an error source's type, which `SinkError::with_source` tells
callers not to make. The write path cannot see a changed placement, since a
misplaced insert succeeds and commits, and it is left to its own issue.

### Consequences

- Good, because a check needs no readiness logic: a later connector attaches
  one with `Ok`, `Fatal` and "cannot tell" as its whole contract.
- Good, because a discovery node's restart, a revoked grant or a silent
  replica no longer holds a rollout.
- Good, because `spate_sink_check_failing` alerts on a blind check, beside a
  `WARN` when the streak starts and an `INFO` when it ends.
- Good, because a pipeline reads ready at start without waiting for the first
  check round, up to 30 seconds.
- Bad, because a deploy goes on while a check cannot tell, so a placement
  change during a blind window shows only on the gauge until a round sees it.
- Bad, because an operator who alerted on `/readyz` for a blind check has to
  alert on the gauge.
- Neutral, because the 5-minute bounds of ADR-0133 and ADR-0134 still fail the
  run, at the same pace.

### Confirmation

`crates/spate-core/src/pipeline/tests.rs`:
`a_check_that_cannot_tell_leaves_readiness_and_sets_its_gauge` (replacing
`a_check_that_cannot_tell_holds_readiness_until_it_passes`),
`a_check_that_never_answers_sets_its_gauge_and_not_the_probe` (replacing
`a_check_that_never_answers_holds_its_sink_and_not_the_probe`),
`a_fatal_check_refuses_its_sink_for_the_rest_of_the_run` and
`a_fatal_check_after_a_failing_round_leaves_its_gauge`.
`crates/spate-core/src/metrics/mod.rs`:
`a_sink_check_gauge_starts_at_zero_and_has_one_owner` (INV-10).
`crates/spate-core/src/pipeline/builder.rs`:
`only_a_checked_sink_publishes_its_check_gauge`.

The ClickHouse tests that ADR-0133 and ADR-0136 cite are renamed with their
assertions unchanged: `a_restarted_discovery_node_cannot_tell` (replacing
`a_restarted_discovery_node_holds_readiness`),
`a_swap_behind_a_silent_endpoint_cannot_tell` (replacing
`a_swap_behind_a_silent_endpoint_holds`) and
`a_moved_replica_cannot_tell_while_the_endpoint_does_not_answer` (replacing
`a_moved_replica_holds_while_the_endpoint_does_not_answer`).

## More information

- Landed in the pull request that closes
  [#2836](https://github.com/spate-etl/spate/issues/2836).
- [Custom sink](../user-guide/06-extending/custom-sink.mdx) states the
  check's contract, and
  [While the sink runs](../user-guide/04-connectors/sinks/clickhouse/distributed-parity.mdx#while-the-sink-runs)
  the ClickHouse re-read's.
- Readiness from the write path is
  [#2837](https://github.com/spate-etl/spate/issues/2837).
