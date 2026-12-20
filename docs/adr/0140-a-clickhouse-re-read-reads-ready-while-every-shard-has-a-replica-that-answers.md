---
description: "A ClickHouse re-read holds readiness only for a shard with no replica that answers, and passes a transient endpoint failure when every shard is covered."
---

# ADR-0140 — A ClickHouse re-read reads ready while every shard has a replica that answers

- **Status:** accepted
- **Date:** 2026-12-20
- **Supersedes:**
  [ADR-0132](0132-a-changed-clickhouse-placement-fails-the-run-through-a-sink-check.md)
  (in part: a failed request holding readiness),
  [ADR-0134](0134-a-moved-clickhouse-replica-fails-the-run-while-another-fails.md)
  (in part: a failed request with no moved replica holding readiness),
  [ADR-0136](0136-a-clickhouse-re-read-ends-within-the-check-round.md)
  (in part: an endpoint request that needs more than its share holding
  readiness),
  [ADR-0137](0137-a-clickhouse-sink-asks-its-replicas-up-to-32-at-once.md)
  (in part: the replicas asked in store order, and a replica asked after the
  share failing the round)
- **Superseded by:** —

## Context and problem statement

[ADR-0139](0139-a-sink-reads-ready-while-every-shard-has-a-replica-that-answers.md)
made a sink read ready while every shard has a replica that answers its probe.
A ClickHouse sink with a `distributed` block also runs a placement re-read
after each probe round, through `Recheck` in
`crates/spate-clickhouse/src/distributed.rs`. The re-read could not tell, which
holds `/readyz` not ready, as soon as one replica failed to list the cluster or
the block's endpoint failed. The endpoint defaults to shard 0's first replica.
One replica down therefore still held the pod not ready while its shard had
another replica that took writes, which the probe no longer does.

ADR-0132 decided that "a read that cannot tell, such as a failed request, a
revoked grant or a cluster the endpoint no longer lists, holds readiness".
ADR-0134 kept that "a failed request with no moved replica still holds
readiness, and its error stays the round's source". ADR-0136 accepted that "a
request that needs more than its share, such as a slow endpoint chain, now
cannot tell". ADR-0137 had the re-read "keep every answer and judge in store
order once all are in", and decided that "a replica asked after the share fails
at once".

## Considered options

For a replica that fails the re-read:

- Keep every failure holding readiness, and say so in the user guide.
- Hold readiness only for a shard with no replica that answers, as the probe
  does.

For a re-read whose endpoint fails:

- Keep it holding readiness whatever the replicas answer.
- Pass while every shard has a replica that answers its own listing.
- Pass only for a transient failure, while every shard has a replica whose
  listing holds the weights `connect` read and places it, and outside a streak
  that already holds readiness.

For the order the replicas are asked in:

- Store order, as before.
- The probe's order, `spate_core::sink::AskOrder`, learned from the rounds
  before.

For a replica the re-read does not reach within the replicas' share:

- Hold readiness until a round reaches it, unless it failed when last asked.
- Hold nothing, and ask it early in the next round.

For a replica that starts failing the re-read:

- No log line, since the probe logs its own.
- A warning when it joins the set of failing replicas, as the drifted-replica
  warning does.
- The probe's `RoundLog`, shared from `spate-core`.

## Decision outcome

Chosen options: "hold readiness only for a shard with no replica that
answers", "pass only for a transient failure", "the probe's order", "hold
nothing, and ask it early" and "a warning when it joins the set", because
`/readyz` then means one thing for every sink, and a down replica or a
transient endpoint failure no longer stalls a rollout while the sink writes.

The main re-read still asks every replica it reaches and judges every answer,
so a replica that answers it is another shard fails the run whatever else
fails. It stops for the first shard in store order with no replica that
answered. The error names the shard and carries the last error among its
replicas. A replica that lists the cluster differently from the endpoint
counts as an answer, as at `connect`, and keeps its drifted mark until it
answers in place.

When the endpoint fails, each replica is asked for its own listing as before.
A replica that names another shard holds readiness and fails the run after 5
minutes, as ADR-0136 decided. Otherwise the round passes when the endpoint's
failure is Retryable, every shard has a replica whose listing holds `connect`'s
weights and does not name another shard, and no re-read since the endpoint
last answered found a moved replica or the endpoint listing fewer shards than
the store. A refusal, such as an unknown user, a revoked grant or a failed
login, still cannot tell, and so does a round inside either streak, so
`/readyz` does not flip within it. The first round that passes this way logs a
warning with the endpoint's error. Later rounds log nothing more until the
endpoint has answered.

The re-read keeps an `AskOrder` across rounds. A request that would start
after the replicas' 20-second share is not sent. One the share cuts off
records nothing on the order when it had less than half of the share left
when the round began asking the replicas: 10 seconds when the endpoint
answers at once, and 5 when the endpoint's own 10 seconds run out. Neither
replica was reached. One the share cuts off after half the share has failed.
The bound is relative so that a silent endpoint does not leave every request
too short to show a silent replica.

A replica a round does not reach holds nothing. Each round asks first one
replica of each shard that answered when last asked, then the replicas the
last round did not reach, those left unreached for the most rounds first, then
the rest in the order's own order. The first group keeps the replicas not
reached from crowding out a shard's answer. The second keeps a store too large
or slow to ask in full from leaving the same replicas unheard in every round,
since the replicas that answered last time would otherwise fill the share. The
first round that leaves replicas unreached warns, and so does the first after
a round that reached every replica that did not fail when last asked.

Holding readiness until a round reaches each replica was weighed against this.
Each silent replica holds one of the 32 places for the whole share, so a round
can find at most 32 of them failing. A zone of `k` silent replicas would then
hold `/readyz` for about `k / 32` rounds while every shard has a replica that
answers: two rounds for 64 silent replicas, and about 31 for a zone of a
1000-shard store. A store past the limits would read not ready for as long as
it stays there. Under the chosen option a moved replica in such a store is
found by the round that reaches it, a round or more later, and then holds
readiness and fails the run after 5 minutes as before.

A replica that keeps failing covers nothing, and goes last. A silent zone that
takes the same replica of every shard costs one round. `connect` and a round
that finds fewer shards keep store order, since the first needs every replica
and the second never reads ready.

A replica that fails warns when it joins the set of failing replicas, with
its shard, URL and error. It leaves the set with no line when it answers, and
a replica a round does not ask keeps its place. `RoundLog` is crate-private to
`spate-core` with the probe's text, and sharing it would change its API for
one caller.

### Consequences

- Good, because one replica down, or a zone down, keeps a sink with a
  `distributed` block ready while each shard has a replica that answers.
- Good, because a transient endpoint failure, including the default endpoint
  being shard 0's first replica, no longer holds readiness while the replicas
  confirm the placement.
- Good, because a moved replica still fails the run in the round that hears
  it, and a refused endpoint still holds readiness.
- Bad, because while the endpoint fails transiently the definition, columns
  and weights are not read again. A change to them is found once the endpoint
  answers, and the sink writes by the placement `connect` read until then.
- Bad, because the re-read must hear every replica it asks to find one that
  names another shard. With a silent replica in a covered shard, `/readyz`
  turns ready up to the replicas' 20-second share later than the probe alone
  would make it, at start and after each failing streak.
- Bad, because in a store that cannot be asked in full within the share, a
  replica that names another shard is found only by the round that reaches
  it, which can be a round or more after it moved.
- Bad, because an outage that takes different replicas in different shards
  can cost more than one round, as for the probe.
- Bad, because a proxy in front of the endpoint that answers 401 or 403 with
  no ClickHouse code is Retryable, so it reads ready behind the warning.
- Bad, because a round that passes while the endpoint fails is followed by the
  next 30 seconds later, where a failing round is followed 5 seconds later.
- Neutral, because a replica that is down logs once from the probe and once
  from the re-read, each when it starts failing.

### Confirmation

`crates/spate-clickhouse/tests/mock.rs`:
`a_failed_replica_warns_once_while_it_keeps_failing`,
`an_unasked_replica_keeps_its_failing_state`,
`a_transient_endpoint_failure_with_every_shard_covered_passes_and_warns_once`,
`a_short_streak_holds_without_the_endpoint`,
`the_first_moved_replica_in_store_order_is_named_whatever_the_ask_order`,
`a_refused_endpoint_cannot_tell_with_every_shard_covered`,
`an_unanswered_endpoint_with_a_shard_uncovered_cannot_tell`,
`a_drifted_replica_that_misses_a_round_stays_unasked_without_the_endpoint`,
`a_failed_replica_in_a_one_replica_shard_cannot_tell` and
`the_first_uncovered_shard_is_the_reason`, the last two replacing
`a_failed_replica_beside_confirmed_ones_cannot_tell` and
`the_first_failed_replica_is_the_reason`.
`crates/spate-clickhouse/src/config.rs`:
`a_silent_zone_costs_the_re_read_one_round`,
`a_wide_silent_zone_costs_one_re_read`,
`a_store_past_the_share_reads_ready_and_warns`,
`a_store_past_the_share_without_the_endpoint_reads_ready`,
`a_replica_silent_for_half_the_share_fails`,
`a_replica_that_fails_late_in_the_share_fails`,
`a_replica_not_reached_warns_once_and_fails_once_asked_early`,
`the_replicas_not_reached_go_before_other_answering_ones`,
`a_replica_that_stops_answering_no_longer_covers_its_shard`,
`a_silent_endpoint_beside_a_silent_replica_reads_ready`,
`failed_replicas_past_the_slots_are_asked_in_turn`, and
`a_silent_endpoint_ends_at_its_share`, which now passes with one warning.
`crates/spate-clickhouse/src/distributed.rs`:
`views_land_at_their_places_in_any_order`,
`the_longest_unreached_replicas_go_first` and
`a_replica_left_unreached_again_goes_ahead_of_one_left_once`.

## More information

- Landed in the pull request that closes
  [#2807](https://github.com/spate-etl/spate/issues/2807).
- [ADR-0139](0139-a-sink-reads-ready-while-every-shard-has-a-replica-that-answers.md)
  sets the per-shard rule and `AskOrder`'s order for the probe.
- [Distributed parity](../user-guide/04-connectors/sinks/clickhouse/distributed-parity.mdx#while-the-sink-runs)
  describes the re-read.
