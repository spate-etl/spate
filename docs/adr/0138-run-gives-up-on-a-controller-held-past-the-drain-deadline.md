---
description: "Pipeline::run gives up on a source call that outlasts the drain deadline and a grace, then fails the run and returns while the controller runs on."
---

# ADR-0138 — `run` gives up on a controller held past the drain deadline

- **Status:** accepted
- **Date:** 2026-12-30
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

The controller thread makes every call on the source, and sees a stop only
between two calls. `Pipeline::run` waited for the controller's report with no
deadline, so a source blocked in `poll_events` or in the final `flush_commits`
kept `run` from returning
([#2214](https://github.com/spate-etl/spate/issues/2214)).

ADR-0106 bounded the close after the final commit, and ADR-0114 the pipeline
threads. The controller was the wait that was left.

## Considered options

Which holds `run` gives up on:

- Any source call, once a stop or a drain has begun
- The final commit alone

How long the grace is:

- No shorter than the longest single call a shipped source makes
- The 3 s that ADR-0106 gives a close
- A configuration key

What the report says:

- `Failed` on the source, with the positions committed before the final commit
- `Failed` on the source, with no positions, as after a controller panic
- A new `ExitState` variant

What happens to the feed:

- Close it, and wait for a bounded time
- Leave it to the held controller

## Decision outcome

Chosen option: "Any source call, once a stop or a drain has begun", with a
grace "no shorter than the longest single call a shipped source makes". The
report is "`Failed` on the source, with the positions committed before the final
commit", and `run` chooses to "close the feed, and wait for a bounded time".
Together they end the wait whatever the source does, and never fail a run while
a shipped source is inside its own bounds.

`CONTROLLER_GRACE` in `crates/spate-core/src/pipeline/runtime.rs` holds the
grace. It counts from the drain deadline, or from the controller's last report
when `run` handled that later. The controller reports when the drain begins,
when the lanes have drained, and just before the final commit. The last of these
carries what the run has committed and left behind, and `run` returns it when
the commit does not end. The controller, the pipeline threads, the sinks' checks
and `run` record a failure in one register, which keeps the first. `run` reads
it when it gives up, so the exit report carries an earlier failure whichever
thread found it. A failure passed along in the controller's reports would be
lost when a call held the controller before its next one.

Bounding the final commit alone left a hang in `poll_events`. A grace of 3 s
would fail a Kafka run on a coordinator that takes 3 to 10 s to answer, and that
run completes when the commit lands. A key would be public for a wait that only
a source without its own bounds reaches. A new variant would mean the same as
`Failed` to every caller.

The feed is closed because the held controller keeps it from dropping. A Kafka
feed that is neither closed nor dropped keeps its partitions until the process
exits.

### Consequences

- Good, because `run` returns whatever a source call does, and the log line says
  whether the final commit had started.
- Good, because another worker can take the feed's units while this process
  stays up.
- Bad, because the controller can outlive `run`. It keeps the source, the feed's
  handle, the I/O runtime and the pipeline's metric claims, so a second pipeline
  with the same name fails to build in that process, as INV-10 requires.
- Bad, because a commit that lands after `run` returned is not in the report.
- Bad, because a source outside this repository with a final commit longer than
  the grace now fails a run that used to complete.
- Bad, because a controller that stalls just short of the grace after each of
  its reports adds the grace each time.
- Bad, because Kubernetes' default grace period ends first, so the report is
  lost there.
- Bad, because a hold before the drain leaves the report with no positions.
- Neutral, because the give-up drains the sink with no budget, and that drain
  does not return when a writer blocks every I/O worker, as in any drain.
- Neutral, because INV-1 holds. `run` commits nothing itself, a late commit
  covers only acknowledged batches, and a feed finishes a unit only once the
  source has acknowledged it.

### Confirmation

The tests in `crates/spate-core/src/pipeline/tests/giving_up.rs`:
`a_final_flush_that_never_returns_does_not_hold_run`,
`a_final_commit_that_never_returns_can_still_land`,
`a_poll_that_never_returns_does_not_hold_a_stop`,
`an_open_that_never_returns_does_not_hold_a_stop`,
`a_failed_run_gives_up_on_a_source_call_in_its_drain`,
`the_grace_of_the_final_commit_counts_from_a_late_sink_drain`,
`giving_up_on_the_source_closes_the_feed`,
`a_refused_teardown_thread_does_not_hold_run`,
`a_run_that_gives_up_before_the_drain_keeps_a_failed_commit` and
`a_run_that_gives_up_on_its_final_flush_keeps_a_failed_final_commit`, and
`a_run_nothing_asked_to_end_is_not_bounded` in
`crates/spate-core/src/pipeline/runtime.rs`.

## More information

- Landed in the pull request that bounded the controller wait for #2214.
- Related: [ADR-0106](0106-run-gives-up-on-a-close-past-its-grace.md) — the
  bound on the close after the final commit.
- Related:
  [ADR-0114](0114-run-gives-up-on-a-pipeline-thread-past-its-deadline.md) — the
  bound on the pipeline threads.
- The behaviour is described in
  [Graceful shutdown](../user/03-guides/graceful-shutdown.mdx#a-source-call-that-does-not-return).
