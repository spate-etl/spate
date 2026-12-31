---
description: "A sink shard reads its breakers while it writes and its probe while idle. A check fails the run when only a restart helps and leaves /readyz alone otherwise."
---

# ADR-0134 — A sink reads ready by shard, and its check fails the run when only a restart helps

- **Status:** accepted
- **Date:** 2026-12-29
- **Supersedes:**
  [ADR-0006](0006-per-shard-sink-workers.md) (in part: readiness confirmed by
  the sink's probe alone),
  [ADR-0096](0096-a-seeded-run-fails-back-a-unit-the-sink-abandoned.md) (in
  part: a batch a sink check abandons on a seeded feed),
  [ADR-0133](0133-a-sinks-probe-names-and-bounds-each-replica.md) (in part: a
  silent replica failing the probe at 10 seconds, and the `sink probe failed`
  warning naming a failed replica each round)
- **Superseded by:** —

## Context and problem statement

A sink's readiness probe, built by `spate_core::sink::endpoint_probe`, passed
only while every replica of every shard answered. The write path asks less: a
shard counts as healthy while one of its replicas has a closed breaker. One
replica down out of three therefore held `/readyz` at 503 while the store took
every write. For a pipeline pod, readiness gates a rolling update's count of
available pods and a disruption budget's count of healthy pods, so one replica
down stalled deploys and node drains.

The ClickHouse sink reads its `Distributed` table's placement once, at
`connect`
([ADR-0131](0131-the-distributed-tables-ddl-declares-the-sinks-placement.md)).
ClickHouse reloads `remote_servers` without a restart, and a table can be
dropped and recreated while the pipeline runs. The sink then places new rows by
a placement the table no longer has, and a read pruned with
`optimize_skip_unused_shards` misses them. The store lists each replica's HTTP
URL, so the sink cannot take a new shard, or a replica moved to another shard,
from the server. Under cluster discovery a restarting node drops out of
`system.clusters` until it registers again, and a node that leaves while
another joins can renumber the shards with the count unchanged.

librdkafka can leave a producer's partition on a broker that no longer leads it
after a leader move, and does not move it back
(confluentinc/librdkafka#5629). Each write of the Kafka sink to that partition
then times out as retryable, so the sink writes the batch again without end on
the client that cannot deliver it. A new client writes to the leader.

The questions are what `/readyz` reads for a sink with replicas, where a sink
notices a changed placement while it runs, what a check that cannot tell does,
and how a sink ends its run when its own client cannot recover.

## Considered options

For readiness:

- Every replica of every shard answers.
- Every shard has a replica that answers, reported to the runtime mid-round
  through a handle, `ProbeRound`.
- The same rule, with a degraded `/readyz` body naming each failed replica
  while it answers 200.
- Each shard reads its breakers' shard health while it writes, and its probe
  once no write has ended for 30 seconds.

For a changed placement:

- A sink check in `spate-core`, run beside the readiness probe, that fails the
  run on a change. The ClickHouse sink attaches one that reads its
  `distributed` block again.
- The ClickHouse probe reads the block again, and a change reports the sink not
  ready while it goes on writing.
- The ClickHouse sink reads the block on a timer of its own.
- The sink follows a weight change in place, and reports a change to the shard
  count or to a replica's shard.
- Nothing changes, and the user guide says to restart after a change.

For a check that cannot tell:

- Hold `/readyz` not ready, and bound when a partial re-read can still vouch
  for readiness.
- Leave `/readyz` alone, log the first round of a streak, and set a gauge.
- A marker on a check's error that asks for the 5-second pace only while the
  check decides within a bound.

For a client that cannot recover:

- The sink's check answers `Fatal` for it, as for a changed placement.
- `write_batch` returns a `Fatal` error once the partition is stuck.
- The sink replaces its producer while it runs.

## Decision outcome

Chosen options: "each shard reads its breakers while it writes, and its probe
once no write has ended for 30 seconds", with "every shard has a replica that
answers" as the probe's rule, "a sink check in `spate-core` that fails the run
on a change", "leave `/readyz` alone", and "the sink's check answers `Fatal`"
for a client that cannot recover.

### Readiness

A shard reads its freshest evidence: its breakers while it writes, and its
probe while it writes nothing. A shard counts as healthy on the write path while
one of its replicas has a closed breaker, the rule `spate_sink_shard_healthy`
follows, so `/readyz` reads not ready when a shard's rows cannot be written. The
breakers say nothing before the first write, and a breaker left open by an
outage goes stale once the shard stops writing, so the probe answers for a shard
no write has reached for a while. The degraded body adds a second state an
orchestrator does not read.

Each shard keeps the time of its last write outcome, of its last successful
write, and of its last probe verdict, which carries the start of the round that
gave it. A write that picks a replica, or finds none, while no replica has a
closed breaker counts as an outcome with no success, because a half-open trial
write or a wait produces none until it ends. Without that, a shard that went
idle on open breakers and was covered by a round would read ready while its
next batch tries or waits on them.

- While the verdict is newer than the last write outcome, or no write has
  ended, the shard reads the verdict. A shard of a sink with a probe and no
  evidence yet reads not ready.
- Otherwise the shard reads ready while it has a replica with a closed breaker,
  and either its verdict covered it or a write has succeeded since its round
  started. A failed write never makes a shard ready, so a sink down at start
  stays not ready while its writes fail below the breaker's threshold.

A sink reads ready while every shard does. A task of its own sets the
sinks-connected condition of `/readyz` each time a shard's readiness changes, so
a shard reaches `/readyz` at once when its breakers open, whatever probe round
or check is running.

A probe round asks a shard when no write has ended for it, or its last write
ended 30 seconds ago or more, unless the shard holds a sealed batch and none of
its replicas has a closed breaker. The 30 seconds is the probe's pace while
every shard reads ready, `IDLE_AFTER`, with no configuration key. A shard that
writes is not asked, so a replica that misses a round holds no readiness while
writes succeed, and a replica open in its breaker does not read ready because it
answers the probe. A held batch with every breaker open is never asked, whatever
`open_for` is. A held batch with a write that has not returned, with a closed
breaker, is asked like an idle shard, because the core puts no bound on a write.
A sink with no probe covers each shard a round asks, so its shards follow their
breakers while they write, and read ready again once idle. The probe never
writes a breaker.

`endpoint_probe` asks every replica of each shard the round asks, up to
`REPLICAS_AT_ONCE` (32) at a time, and keeps every answer. It calls
`ProbeRound::covered` for a shard once one of its replicas answers, and
`ProbeRound::uncovered` once the shard has no replica left, so a shard's
readiness changes as soon as the round knows. The round ends `Ok` when every
asked shard is covered. Otherwise it ends with the error of the last replica to
fail in the first asked shard with no answer, its class and source kept. A
shard with no replica fails the round `Fatal`, since the builder refuses such a
topology only after `into_parts` has built the probe, and so does a shard the
round asks past the probe's endpoints. A probe that returned early would leave
requests running into the next round. A shard the round does not ask keeps the
replica it starts at for the next round that asks it.

`shared_endpoint_probe` serves a sink that writes every shard through one
client. It probes the client once a round and answers for each shard the round
asks, so a failed answer warns once for each of them. The Kafka sink uses it.

The runtime runs every sink's round at once, each under `CHECK_TIMEOUT` (30
seconds). A shard the probe left undecided reads covered when the probe ends
`Ok`, and uncovered when it ends `Err` or is cut off. A shard covered before the
cut stays covered, and a shard uncovered stays uncovered for the round. A
decision for a shard the round does not ask is dropped, so a hand-written probe
cannot vouch for a shard that writes. A probe that never calls the handle keeps
its meaning. `ProbeRound::unreported` runs a probe outside a pipeline and asks
every shard. A panic in the probe task reads the sinks not connected for the
rest of the run, since nothing asks an idle shard after it.

Each replica's probe ends at 10 seconds, so one round gets past at most 96
replicas that never answer. The probe remembers each replica's last answer and
asks first the replicas that answered, then those not yet asked, then those
that failed from where the last round stopped. Each shard starts at the replica
that answered first for it in the last round, and a shard with no answer starts
one replica further on. An outage of more than 96 replicas that takes the same
replica index in every shard costs a round for each index it takes, however
many shards the store has. One that takes a different index in different shards
can cost more rounds, since a shard the cut-off round never reached also moves
one replica on, and that can be its own silent replica.

The runtime logs a replica at `WARN` when it starts failing and at `INFO` when
it answers again, with the sink, the shard and the replica's label. The probe
does not write `spate_sink_replica_healthy`: INV-10 gives each gauge series one
owner, and that owner is the breaker.

### The sink check

A sink check (`SinkCheckFn`) runs in the probe loop after every sink's probe,
each round under `CHECK_TIMEOUT`, so a connector other than ClickHouse can
attach one and none repeats the loop. A changed layout cannot be written
correctly by the old one, so the sink has to stop writing, and a sink only
reported not ready goes on misplacing rows.

The check answers whether the sink can still write correctly without a restart.
A changed layout is one reason it cannot, and a client that has stopped writing
and does not recover is the other. Both end the same way: the batches the sink
holds cannot be written by this process, and a restart reads them again.

- `Ok`: the sink can.
- `Fatal`: the sink is refused. It starts no further write, each batch it holds
  or receives is abandoned without another attempt so its data replays after a
  restart, and the run fails with the check's error. A condition,
  ``sink `<name>` refused by its check``, reads not ready until the run ends,
  so a pod with a failing run stops counting as ready.
- Any other error, a panic, or no answer within 30 seconds: the check cannot
  tell. The sink goes on writing, `/readyz` reads as its shards leave it, the
  first round of the streak logs at `WARN`, `spate_sink_check_failing` reads
  `1`, and an `INFO` marks the round that passes again.

A check that cannot tell changes no write, so a hold on `/readyz` only steered
the orchestrator. Bounding when a partial re-read could vouch for readiness took
a rule per case, and each rule left a case where replicas went unheard. The loop
runs every 30 seconds, and every 5 seconds while a shard reads not ready or a
check fails. A marker for the faster pace would need a public constructor and a
decision by an error source's type, which `SinkError::with_source` tells callers
not to make.

On a seeded feed
([ADR-0096](0096-a-seeded-run-fails-back-a-unit-the-sink-abandoned.md)), a
batch the check abandons fails the run, and no unit fails back. Each later
batch of the run would be abandoned too, so failing back its units would read
each one again into the same refusal before dead-lettering it.

### The Kafka sink's client

The Kafka sink's check reports a partition stuck off its leader. The producer's
statistics callback judges each snapshot by the rule the Kafka source and feed
follow under `misplaced_partition_timeout`, and leaves its verdict where the
check reads it. The check sends no request, so it can always tell. A partition
back on its leader before a round clears the verdict, and the sink writes on.

A `Fatal` error from `write_batch` abandons one batch, and the run fails only
once the watermark has stalled for `checkpoint.stalled_fail_after`. On a seeded
feed the run does not fail at all, and each unit fails back into the same stuck
client until it is dead-lettered. The check ends the run within one check round
in both cases. Replacing the producer in place would need the old one to give up
its messages first, and a restart already does that.

### The ClickHouse re-read

The ClickHouse sink's check reads the block again from its endpoint, then asks
each replica of the store which shard it is. Every change fails the run: the
shard count, a replica's shard, the weights, the sharding expression, a key
column's type, the table's engine, its local table and database, and its
cluster. A weight change counts although a restart follows it, because it
re-homes keys, and following it in place would put a swap of the router's
weights on the per-record path.

A cluster that lists fewer shards than the store fails the run only when every
replica lists that same count, or once the lower count has lasted 5 minutes, a
constant with no configuration key. Agreement lets a discovery node's restart
pass, and the bound ends the one removal that never agrees: a shard removed
from `remote_servers` on the other nodes while its own server stays up with its
old config. A re-read that finds as many shards as the store clears the time
the lower count was first seen, so each step of a rolling restart has its own
bound when a re-read lands between two steps. The time starts before the
replicas are asked, and a re-read past the bound fails the run without asking
them.

A re-read asks every replica even after one fails, so a renumbered replica is
read while the node that left refuses requests. While the endpoint does not
answer, each replica is asked for its own listing of the cluster `connect`
read, which needs no grant beyond `SELECT ON system.clusters`. A replica that
lists the same weights and names another shard than its place cannot tell
alone, since a replica can list the cluster as it was while the endpoint
restarts. The run fails once that has lasted 5 minutes, and only a round where
the endpoint answers starts the count again. The round that finds it logs one
`WARN`, since the core logs only the first round of a streak, and that round is
usually the endpoint's plain failure. Reading the whole block from a replica
would fail the run on a routine restart of a front-node endpoint, where a
replica's table is missing or defined differently.

A re-read splits the round into thirds from its start. Requests to the endpoint
end by 10 seconds and requests to the replicas by 20 seconds, each at the
sooner of that share and `startup_timeout`. The last third leaves room for the
judgement and the lateness of the timing thread.

`connect`, the probe and every re-read ask up to `REPLICAS_AT_ONCE` replicas at
a time through `spate_core::task::try_at_once`, each request with a timing
thread of its own. The re-read and the round without the endpoint keep every
answer and judge in store order once all are in. `connect`'s three stages and a
round that finds fewer shards end at the first request that fails, and abort
the requests still running, since `connect` refuses the store on any failure
and the 5-minute bound covers the short round. The short round compares the
counts in store order once every replica has answered, so a failed request wins
over a count that differs. `connect` reads the first replica's schema alone,
then the others at once, and refuses the first difference in store order.

A slot frees only when its request ends, and a request that never answers holds
its slot until the replicas' share ends. With k replicas silent among the first
32, the other N − k go through 32 − k slots, so they are all asked within the
share when ⌈(N − k) / (32 − k)⌉ × t, plus the endpoint's three reads, is at
most 20 seconds, where t is one listing's time. A replica asked after the share
fails at once. That limit is 30 silent replicas at 1000 replicas and 40 ms, 27
at 1000 replicas and 100 ms, and 27 at 2400 replicas and 40 ms. With none
silent, a store reads in time while one listing takes at most 20 s ÷ ⌈N / 32⌉.

### Consequences

- Good, because one replica down keeps the pod ready while its shard has another
  replica, so deploys and drains proceed while the sink writes.
- Good, because `/readyz` and `spate_sink_shard_healthy` agree for a shard that
  writes, and readiness turns off at once when a shard's breakers open.
- Good, because a sink with no probe reports a shard with every breaker
  open.
- Good, because readiness turns on as soon as every shard has an answer, and a
  lost shard turns it off before the round ends.
- Good, because a round asks no replica of a shard that writes, so a busy sink
  sends fewer probes.
- Good, because a sink stops misplacing rows within one round and the write in
  progress, and the error names what changed, with the old and new values.
- Good, because a check needs no readiness logic: a connector attaches one with
  `Ok`, `Fatal` and "cannot tell" as its whole contract, and the router's
  per-record path is unchanged.
- Good, because a discovery node's restart, a revoked grant or a silent replica
  writes on and holds no rollout, and `spate_sink_check_failing` alerts on a
  blind check.
- Good, because every lower count and every moved replica still fails the run,
  within 5 minutes and one round.
- Good, because every phase starts at most 32 requests and timing threads at
  once, whatever the store's size, and each re-read ends within the core's
  round whatever `startup_timeout` is set to.
- Good, because a Kafka sink with a stuck partition ends its run with an error
  that names the partition and both brokers, on a seeded feed as well.
- Bad, because a stuck partition is reported only while librdkafka emits
  statistics, so the check does not see a client that has stopped altogether.
- Bad, because `SinkProbeFn` takes a `ProbeRound`, which breaks every probe
  closure and every caller.
- Bad, because the sinks' probes run at once, so a pipeline with `n` sinks
  holds up to `32 × n` probe requests in flight, and one blocking thread per
  Kafka sink.
- Bad, because `spate_sink_replica_healthy` follows writes only, so a replica no
  write reaches shows its failure in a log line and nowhere else.
- Bad, because an idle shard's readiness can trail an outage. The shard becomes
  askable 30 seconds after its last write. A round that starts just before that
  skips it and runs up to 30 seconds, each check after it up to 30 seconds more,
  then the loop sleeps 30 seconds, and the next round fails a replica at 10
  seconds, or at 30 for a store too large to ask in time. That is 100 to 120
  seconds with no check, and 30 seconds more for each check that runs its whole
  bound. A shard with a write that has not returned trails by the same.
- Bad, because the first write after an idle spell can still try a replica that
  went down while nothing wrote.
- Bad, because a shard with writes that fail after a covered round reads ready
  until its breakers open, as the gauge does: `failure_threshold` failures on
  each replica, each under 30 seconds after the last, plus the backoff between
  them. That is 6 failures for 2 replicas at the default threshold of 3, and has
  no bound at a very high threshold. Failures 30 seconds apart or more let a
  round ask the shard between them.
- Bad, because the readiness rule does not consider `insert_quorum`: a shard
  with one replica that answers reads ready whatever quorum its inserts ask for.
- Bad, because a deploy goes on while a check cannot tell, so a placement change
  during a blind window shows only on the gauge until a round sees it.
- Bad, because rows written between a change and the round that reads it follow
  the old placement, for up to 5 minutes and one round while a removed shard or
  a moved replica waits on its bound.
- Bad, because a weight change, which a restart follows, still fails the run,
  and a server upgrade that prints `engine_full` or a column type differently
  reads as a change.
- Bad, because a discovery node that takes longer than 5 minutes to restart
  fails the run, and restarts with no re-read between them that finds every
  shard count as one.
- Bad, because each round sends up to 11 queries to the endpoint and one to each
  replica, and with more silent replicas than the limit above, or a store slower
  per listing than 20 s ÷ ⌈N / 32⌉, a round cannot tell.
- Bad, because a seeded run that a check stops ends `Failed`, and the code that
  seeded the feed reads every unit as failed, including those the sink wrote.
- Neutral, because a node that takes a departed endpoint's address without the
  table answers that the table is gone, which starts the count again each
  round, so that wait does not end until the store is updated.

### Confirmation

`crates/spate-core/src/sink/probe/tests.rs`:
`a_failing_replica_of_a_covered_shard_passes`,
`a_shard_with_no_replica_that_answers_fails_the_round`,
`a_lost_shard_is_told_before_the_round_ends`,
`a_silent_replica_holds_no_readiness`, `a_silent_replica_fails_at_its_bound`,
`a_shard_with_no_replica_fails_the_round`,
`a_round_asks_past_a_silent_replica_index`,
`a_shard_starts_at_its_first_answer`,
`a_round_resumes_the_failed_replicas_where_the_last_stopped`,
`a_round_that_reaches_no_failed_replica_keeps_the_resume_point`,
`probe_labels_of_another_shape_are_refused`,
`a_round_asks_only_the_shards_it_is_given`, `a_shard_not_asked_keeps_its_place`,
`each_shard_is_told_when_it_is_covered`, `a_lost_shard_is_told_alone`,
`an_asked_shard_outside_the_probes_topology_is_uncovered`,
`a_shared_probe_asks_once_and_answers_each_asked_shard`,
`a_shared_probe_answers_no_shard_it_was_not_asked` and
`a_shared_probe_fails_a_silent_endpoint_at_its_bound`.
`crates/spate-core/src/sink/breaker.rs`:
`a_pick_with_no_closed_breaker_outranks_a_covered_verdict` and
`a_pick_on_a_closed_breaker_is_no_outcome`.
`crates/spate-core/src/sink/readiness.rs`: one test for each branch of the rule,
the 30-second window and the wake. `crates/spate-core/src/sink/pool_tests.rs`:
`a_shard_holds_while_a_batch_waits_on_open_breakers`,
`a_settled_shard_holds_nothing` and
`an_abandoned_batch_leaves_its_shard_holding_nothing`.
`crates/spate-kafka/tests/sink_mock_cluster.rs`:
`a_three_shard_sinks_probe_covers_each_shard`.

`crates/spate-core/src/pipeline/tests/sink_checks.rs`:
`the_sinks_are_ready_once_every_sink_is_covered`,
`a_lost_shard_clears_readiness_at_once`,
`a_covered_round_cut_off_at_its_bound_stays_ready`,
`an_error_uncovers_only_the_shards_a_round_left_undecided`,
`a_failing_replica_logs_on_change`,
`a_replica_a_round_does_not_reach_keeps_its_state`,
`a_zone_of_answering_replicas_going_silent_costs_one_round`,
`a_probe_that_panics_after_covering_is_not_ready`,
`a_fatal_check_refuses_its_sink_for_the_rest_of_the_run`,
`a_fatal_check_after_a_failing_round_leaves_its_gauge`,
`a_check_that_cannot_tell_leaves_readiness_and_sets_its_gauge` and
`a_check_that_never_answers_sets_its_gauge_and_not_the_probe`.

`crates/spate-core/src/pipeline/tests/shard_readiness.rs`:
`a_writing_shard_with_every_breaker_open_is_not_ready_while_its_probe_answers`,
`a_batch_parked_on_open_breakers_after_an_idle_cover_reads_not_ready`,
`a_hanging_half_open_write_after_an_idle_cover_reads_not_ready`,
`an_idle_shard_does_not_vouch_for_a_held_quarantined_one`,
`a_writing_shard_is_ready_while_its_probe_fails`,
`a_sink_down_at_start_stays_not_ready_through_failed_writes`,
`a_success_during_a_round_outranks_its_verdict`,
`a_shard_health_edge_reaches_readyz_during_a_check`,
`an_idle_shard_is_probed_and_a_writing_shard_is_not`,
`a_round_with_no_idle_shard_does_not_call_the_probe`,
`a_sink_with_no_probe_is_not_ready_while_a_writing_shard_is_quarantined`,
`an_idle_shard_of_a_sink_with_no_probe_reads_ready_again`,
`a_shard_whose_writes_hang_reads_not_ready_once_its_replicas_stop_answering`,
`a_verdict_for_an_unasked_shard_is_dropped`,
`a_shard_not_ready_by_its_breakers_keeps_the_5_second_pace`,
`a_breaker_edge_after_a_probe_panic_leaves_the_sinks_not_ready` and
`a_sink_whose_writes_hang_shuts_down_by_its_deadline_with_readiness_running`.
`crates/spate-core/src/metrics/mod.rs`:
`a_sink_check_gauge_starts_at_zero_and_has_one_owner` (INV-10).
`crates/spate-core/src/pipeline/builder/tests/sink_metrics.rs`:
`only_a_checked_sink_publishes_its_check_gauge`.

`crates/spate-kafka/src/sink/context.rs`:
`a_partition_stuck_off_its_leader_fills_the_slot` and
`a_partition_back_on_its_leader_clears_the_slot`.
`crates/spate-kafka/src/sink/config.rs`:
`the_check_refuses_the_sink_for_a_stuck_partition`,
`a_zero_in_either_key_attaches_no_check`,
`the_check_does_not_keep_the_producer` and
`a_stuck_partition_fails_the_run`.

`crates/spate-clickhouse/src/config/tests/recheck.rs`:
`fewer_shards_fail_the_check_once_past_the_bound`,
`a_passing_round_restarts_the_bound`,
`a_rolling_restart_holds_each_node_to_its_own_bound`,
`the_bound_starts_before_a_silent_replica_is_asked`,
`a_round_that_reads_no_count_keeps_the_bound`,
`only_fewer_shards_start_the_bound`,
`a_silent_replica_holds_no_other_from_the_round`,
`a_silent_replica_holds_no_other_without_the_endpoint`,
`a_silent_endpoint_ends_at_its_share`,
`a_silent_replica_ends_at_its_share_while_shards_are_missing`,
`a_silent_replica_holds_no_other_while_shards_are_missing`,
`a_short_round_reports_a_failure_over_a_count_seen_first` and
`a_round_with_every_slot_silent_ends_within_the_round`.
`crates/spate-clickhouse/src/config/tests/startup.rs`:
`the_first_failure_ends_each_connect_stage`,
`the_schema_refusal_names_the_first_replica_in_store_order` and
`a_table_missing_on_the_first_replica_is_refused_before_the_others_are_asked`.
`crates/spate-clickhouse/src/http.rs`:
`a_reread_request_ends_at_the_sooner_bound` and
`a_request_started_past_its_share_ends_at_once`.
`crates/spate-clickhouse/tests/mock.rs`: one test per change and per read that
cannot tell, `fewer_shards_are_refused_at_connect`,
`a_moved_replica_fails_the_check_beside_a_failed_one`,
`a_moved_replica_after_a_failed_one_fails_the_check`,
`a_drifted_replica_is_not_asked_without_the_endpoint`,
`a_moved_replica_cannot_tell_while_the_endpoint_does_not_answer`,
`a_moved_replica_fails_the_run_once_held_past_five_minutes`,
`rounds_without_the_endpoint_keep_the_count`,
`a_round_the_endpoint_answers_clears_the_count`,
`a_short_round_the_endpoint_answers_clears_the_count` and
`a_moved_replica_warns_when_it_is_found`.
`crates/spate-clickhouse/tests/replicas_scale.rs`:
`no_phase_asks_more_than_32_replicas_at_once` and
`the_phases_run_against_a_cluster`.

`crates/spate-clickhouse/tests/container/distributed_placement.rs`:
`a_reloaded_weight_change_fails_the_check`,
`a_recreated_table_with_another_expression_fails_the_check` and
`a_revoked_key_column_grant_cannot_tell`.
`crates/spate-clickhouse/tests/container/distributed_discovery.rs`:
`a_restarted_discovery_node_cannot_tell`,
`a_rolling_restart_holds_each_discovery_node_to_its_own_bound`,
`a_shard_swapped_under_the_store_fails_the_run`,
`a_swap_behind_a_departed_endpoint_fails_the_run`,
`a_swap_behind_a_silent_node_fails_the_run` and
`a_swap_behind_a_silent_endpoint_cannot_tell`. The container tests run on each
ClickHouse release lane.

## Evidence

A restarted discovery node refused HTTP for 0.4 to 0.7 seconds after its
container's start returned. In 4 of 9 restarts it then answered with no rows for
the cluster for 26 to 46 milliseconds, while the other node still listed one
shard. In every restart both nodes then listed both shards at the same poll,
0.43 to 0.74 seconds after the container's start returned. Spike-measured on the
`lts`, `lts-previous` and `stable` ClickHouse lanes, three restarts each, by a
probe the repository does not carry. It polled `system.clusters` about every 20
milliseconds, so a shorter state can be missed. It restarted only the node that
was not the check's endpoint, and stopped each node gracefully.

Before a re-read asked every replica after one failed, a container test with a
discovery shard swapped under the store could not tell for every round of 20
seconds, between 1,330 and 3,327 rounds, on the `lts`, `lts-previous` and
`stable` lanes: once with the replica that moved first in the store, once with
the node that left as the endpoint. Each ran once per lane, by a probe the
repository does not carry. In each run the node that left refused its requests
through a relay.

Before each request had its share of the round, the same two swaps with the node
that left behind an address that takes requests and never answers ended every
round with the check not answering, until `spate_test::HANG`. Each ran once on
the `lts` lane, by a probe the repository does not carry. With
`startup_timeout: 10s`, each failed the run in its first round.

Measured by `crates/spate-clickhouse/benches/replicas_scale.rs`, before and
after the cap of 32 at a time, on an 18-core Apple silicon laptop and in an
arm64 Linux container (`rust:1.100.0-bookworm`, `--ulimit nofile=256:65536`),
one run each. At 1000 replicas in 1000 shards answering in 40 ms, on macOS:

| phase | before | after |
| --- | --- | --- |
| `connect` | ok, 131,082 ms, 1 in flight | ok, 4,354 ms, 32 in flight |
| re-read | ok, 1,511 threads, 323 in flight | ok, 34 threads, 32 in flight |
| short | a fetch error at the 20 s share, 20,012 ms, after 455 listings | the count comparison, 999 of 1000 shards, 1,502 ms, 32 in flight |
| failing | cannot tell, 1,329 threads, 335 in flight | cannot tell, 32 threads, 32 in flight |

In the Linux container, the same rows went from 133,009 ms to 4,598 ms for
`connect`, from 1,017 threads and 1,000 in flight to 32 and 32 for the re-read,
from a fetch error at 20,009 ms after 451 listings to the count comparison at
1,610 ms for the short round, and from 1,000 threads and 948 in flight to 32 and
32 for the failing round. Every other row of the sweep (10, 100 and 1000
replicas, one and three per shard, 0 and 40 ms) kept its outcome, and every row
held at most 32 requests in flight. The rig answers on loopback, so these
figures say nothing of a store with silent replicas, which the limits above
cover by arithmetic.

## More information

- Landed across the pull requests that close
  [#2761](https://github.com/spate-etl/spate/issues/2761),
  [#2781](https://github.com/spate-etl/spate/issues/2781),
  [#2784](https://github.com/spate-etl/spate/issues/2784),
  [#2790](https://github.com/spate-etl/spate/issues/2790),
  [#2797](https://github.com/spate-etl/spate/issues/2797),
  [#2807](https://github.com/spate-etl/spate/issues/2807),
  [#2836](https://github.com/spate-etl/spate/issues/2836) and
  [#2837](https://github.com/spate-etl/spate/issues/2837). This record replaces
  the one each of them wrote, which were removed before any was released.
- [ADR-0131](0131-the-distributed-tables-ddl-declares-the-sinks-placement.md)
  still declares the placement. Its consequence that the sink reads the cluster
  once no longer holds: a change fails the run, and the restart reads the new
  placement.
- [ADR-0096](0096-a-seeded-run-fails-back-a-unit-the-sink-abandoned.md) still
  holds for a batch abandoned after a write error.
- [ADR-0133](0133-a-sinks-probe-names-and-bounds-each-replica.md) names and
  bounds each replica, which this record keeps.
- [Docker, probes and the admin server](../user/05-deployment/docker.mdx#probes-and-the-admin-server)
  describes what `/readyz` reports,
  [Custom sink](../user/06-extending/custom-sink.mdx) states the check's
  contract, and
  [ClickHouse Distributed parity](../user/04-connectors/sinks/clickhouse/distributed-parity.mdx)
  lists the changes that fail the run.
