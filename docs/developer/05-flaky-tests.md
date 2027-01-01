---
description: "Rules that keep a test passing on every CI runner, how CI differs from your machine, and what to do when a test fails there."
---

# Tests that do not flake

A flaky test passes on one run and fails on another with no change to the code.
The rules below keep a test deterministic.
The sections after them say how CI differs from your machine, and what to do when a test fails there.
[Writing a test](04-writing-a-test.md) covers where a test lives and which harness to use.

## Rules

### Wait for a signal the code publishes

Before a test acts or asserts, wait for a signal that only the expected state can produce.
The code under test publishes it as a watch, a notify, a channel, a metric or a log line.
Await the signal, or poll it with `spate_test::wait_until`.
In an async test, poll with `spate_test::wait_until_async`, or under paused time with `spate_test::yield_until`, as [Move a test clock only after the code has read it](#move-a-test-clock-only-after-the-code-has-read-it) shows.

**Why:** the test and the code run at the same time.
On another machine the code reaches the state at a different moment, so a test that did not wait for the signal acts too early.

A reading that can also be true while the code is still working is not such a signal.
In this sketch, the backpressure gauge reads 1 when the sink is down, and also when a healthy sink is full:

```rust
h.pause_clickhouse();
h.produce(&topic, second_wave);
wait_until(HANG, "backpressure", || paused_gauge(&pipeline) == 1.0);
pipeline.stop(); // the gauge also reads 1 under a healthy sink
```

A total can also be reached early.
One partition can write 10,000 rows before another starts, so a test that needs rows on every partition waits for both the count and the partitions:

```rust
wait_until(HANG, "mid-stream rows on every partition", || {
    h.count_once(&table).is_ok_and(|rows| rows >= 10_000)
        && h.partitions_written_once(&table) == Ok(partitions)
});
```

When a test needs several consumers in one state, wait for each consumer's signal.
The Kafka mock's group timers run on real time.
A test in [`mock_cluster.rs`](repo:crates/spate-kafka/tests/mock_cluster.rs) needs every consumer in a stable group, so it waits for the signal the source publishes:

```rust
wait_until(HANG, "every consumer in a stable group", || {
    driver.step(Duration::from_millis(100));
    let healthy = metric_series(&driver.statistics(), "spate_kafka_source_group_healthy", &[]);
    driver.partitions() == want
        && healthy.len() == consumers
        && healthy.iter().all(|s| s.value == 1.0)
});
```

When the code returns a retryable error, read again, as a real caller would.
Assert on the first answer that is not retryable.
For a deserializer that returns `NotReady`, `spate_test::deserialize_until_ready` replays the payload until it gets another answer.
A test that checks for the retryable error itself asserts on it directly.

When a wait reads a broker, a database or a queue, give each read a bound well inside the wait's own.
Count a failed answer as "not yet".
Pass the read and the check to `spate_test::wait_for_value`, which prints the last answer when the wait reaches its bound:

```rust
wait_for_value(
    HANG,
    "the unit is deleted",
    || mq.approximate_counts(queue),
    |counts| *counts == Ok((0, 0)),
)
.expect("the wait ends on a read");
```

A read that panics on its first failed answer fails the test while the wait still has time to read again.
A read with no bound can hold the wait past its own bound, because `wait_for_value` checks its bound only between reads.
For an async read, `spate_test::wait_for_value_async` also bounds each read, so a read that never resolves ends at the bound.

Outside a wait, read again until `HANG` passes, so one failed answer does not fail the test.

After you create a topic, wait until every broker lists it.
Each broker of a cluster learns of a new topic on its own, and reports it as missing until then.
A client can ask any of the brokers, so an answer from one of them is not enough.
The Kafka test support's `create_visible` creates the topics and waits until every broker you name lists each one.

### Store the state before you send the signal

When you write a fake, store the state a test will read before you publish the signal that announces it.

**Why:** a test that sees the signal acts on the state at once.
If the fake sent the signal first, the test could find nothing to read.

The hand-back feed fake in [`spate-core/src/pipeline/fakes.rs`](repo:crates/spate-core/src/pipeline/fakes.rs) fills `held` before it pushes to `closes`, because a test takes a non-empty `closes` as its signal to use `held`:

```rust
// A test takes a non-empty `closes` as its signal to use `held`, so `held`
// fills first.
if self.hold_close {
    self.held.lock().unwrap().push(confirmer);
} else {
    confirmer.confirm();
}
self.closes.lock().unwrap().push(within);
```

### Check that something did not happen by waiting past it

To check that something did not happen, wait for an event that shows the code is past the point where it would have happened.
Then check the result once.

**Why:** a fixed wait proves nothing on a slow machine.
The thing the test rules out may not have had time to happen.

The Kafka test [`pause_stops_delivery_and_resume_recovers_gapless`](repo:crates/spate-kafka/tests/mock_cluster.rs) counts the Fetch requests the mock cluster receives.
Each broker connection in librdkafka sends one Fetch at a time and handles its reply before it sends the next.
This means that once two more Fetch requests arrive after the test produces its records, at least one fetch is complete.
The test can then check that the paused lane received nothing:

```rust
// One Fetch is in flight per broker, and its reply is handled before the
// next is sent, so the second Fetch after a produce was sent after the
// produce was answered.
let mut produce_and_fetch = |source: &mut KafkaSource, prefix: &str| {
    produce(&brokers, TOPIC, 5, 1, prefix);
    let fetched = cluster.received(RDKafkaApiKey::Fetch);
    wait_until(HANG, "a Fetch sent after the produce is answered", || {
        serve_events(source, &mut errors);
        cluster.received(RDKafkaApiKey::Fetch) >= fetched + 2
    });
};
produce_and_fetch(&mut source, "c");
assert!(lanes[paused].poll(64, Duration::ZERO).expect("poll").is_none());
```

### Let no real elapsed time decide a result, except a broker timer

Pass `spate_test::HANG` as the bound of every wait, and never assert on how long something took on the real clock.
The one exception is a librdkafka or broker timer, at the end of this section.

**Why:** a bound sized for your machine fails on a slower one with nothing wrong.
`HANG` sits far above any latency a test should see, so reaching it means the test hung.

Pass `HANG` to `wait_until` and the other `spate-test` waits, and to the waits on the `spate-test` handles.
Never sleep a fixed interval and then assume the code got there.
This sketch passes on an idle machine and fails on a loaded one:

```rust
let deadline = SystemClock.now() + Duration::from_secs(10);
while !fetched() && SystemClock.now() < deadline {
    thread::sleep(Duration::from_millis(5));
}
assert!(fetched());
```

Test a timing property of the code on a clock the test moves.
Code on OS threads or a multi-thread runtime holds a shared clock, and the test hands it the `TestClock` from the same module.
That is `spate_core::clock::TestClock` for a `spate_core::clock::SharedClock`, and `spate_core::clock::tokio::TestClock` for a `spate_core::clock::tokio::SharedClock`.
Code on a current-thread tokio runtime that reads `tokio::time` runs under `#[tokio::test(start_paused = true)]`.
In [`spate-kafka/src/source/tests/rebalance.rs`](repo:crates/spate-kafka/src/source/tests/rebalance.rs), the Kafka source's hold runs on a frozen clock.
The test moves the clock to one millisecond before the hold's end, and then to the end:

```rust
let clock = freeze(&mut source);
push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
poll_quiet(&mut source);

clock.advance(ASSIGN_HOLD - Duration::from_millis(1));
poll_quiet(&mut source);
assert!(matches!(source.members[0].phase, Phase::Held(_)));

clock.advance(Duration::from_millis(1));
poll_quiet(&mut source);
assert!(matches!(source.members[0].phase, Phase::Assigned));
```

The public seam for the same injection is `KafkaSource::with_clock`, behind the crate's `testing` feature.

Real time is allowed in one case: the property is that a librdkafka or broker timer runs out.
Examples are `session.timeout.ms`, a broker's `segment.ms` and an SQS queue's visibility timeout.
No test clock controls those timers, so the test has to let real time pass.
It may wait past the timer, and a comment that starts with `Elapsed time is the property` names the timer.

If the server times the period on a monotonic clock, the test may also assert that at least that much time passed.
A slow machine can only make elapsed time longer.
This means that such a minimum fails only when the code is wrong.

If the server times the period on its wall clock, assert no minimum on elapsed time.
A wall clock can step forward during the test, and the server's timer then runs out early by the test's clock.
ElasticMQ times a message's visibility this way, so the SQS container tests assert no minimum.
The SQS unit test `a_receive_asks_for_the_configured_visibility` checks the period the feed asks for.

Kafka times a consumer's session on a monotonic clock.
The Kafka feed test [`a_unit_whose_worker_is_killed_mid_read_is_delivered_again`](repo:crates/spate-kafka/tests/feed_kafka.rs) asserts that worker B read the unit only after worker A's session lapsed:

```rust
// Elapsed time is the property: B is assigned the partition only once A's
// session lapses on the broker.
let waited = killed.elapsed(&SystemClock);
assert!(waited >= SESSION - HEARTBEAT, "B read the unit inside A's session");
```

Raising a wait's bound to `HANG` or above does not help while a shorter client timer can end what it waits for.
The Kafka feed's close tests also raise `session.timeout.ms`.
If the broker does not answer for that long, librdkafka gives up its group membership, and the commit under test then fails.

A maximum on elapsed time is still not allowed, and neither is a fixed wait that assumes nothing happened.
On a slow machine the first fails with nothing wrong, and the second can pass without checking anything.

### Set the code's own deadlines out of reach

When the code under test has a deadline of its own, set it far beyond `HANG`.
There are two exceptions: the deadline is what the test checks, or the test checks nothing that changes when the deadline runs out.

**Why:** the code's deadline can end the wait first.
Its error can then look like the one the test waits for, so the test passes and checks nothing.

The Kafka source's startup deadline reports the last consumer error, so the TLS handshake tests in [`spate-kafka/src/source/tests/errors.rs`](repo:crates/spate-kafka/src/source/tests/errors.rs) set the deadline to an hour:

```rust
// Out of real time's reach: the startup deadline's error carries the last
// consumer error, so only the handshake error may end it.
cfg.startup_timeout = Duration::from_hours(1);
```

When a wait fails on a thread that may be inside such a deadline, leave the thread running.
A join waits out the deadline, so the test runs to nextest's kill and ends as a timeout, after the wait's own failure.
In [`spate-kafka/src/feed/gate.rs`](repo:crates/spate-kafka/src/feed/gate.rs), a test gate's watermark read can wait an hour.
A test can drop the handle that `Gate::start_pass` returns, and the drop never waits for the pass.

If the test checks nothing that changes when a deadline runs out, the deadline may sit below `HANG`.
A gate test that loops until its unit is buffered, and counts nothing a failed read changes, can bound its watermark reads at the step.
While the reader's buffer has room, a read that times out puts the unit back, and the next pass reads again.
[Wait for a signal the code publishes](#wait-for-a-signal-the-code-publishes) gives the same rule for the reads a wait makes itself.

### Move a test clock only after the code has read it

Before you advance a test clock, wait until the code arms the timer you mean to move.

**Why:** the code reads the clock when it arms a timer.
If the advance lands before that read, the code sets its deadline from the later time, and the timer does not fire.

On the tokio clock, `has_slept_until` says the timer is armed, so check it before you advance:

```rust
let t0 = clock.now();
let drain = tokio::spawn(pool.drain(deadline));
wait_until(HANG, "the worker arms its deadline", || {
    clock.has_slept_until(t0 + deadline)
});
clock.advance(deadline);
```

When the deadline is a jittered draw the test cannot compute, `slept_until` lists every deadline armed so far.

Where the clock has no such probe, wait for the pass the code makes after it reads the clock.
A controller test waits for one poll after a hint before it moves time:

```rust
let before = h.shared.lock().unwrap().hinted_at;
h.script.lock().unwrap().push_back(Script::CommitReady(vec![partition]));
wait_until(HANG, "a poll after the hint", || {
    let log = h.shared.lock().unwrap();
    log.hinted_at != before && log.hinted_at.is_some_and(|at| log.poll_timeouts.len() > at + 1)
});
clock.advance(window);
```

Code that restarts can set its next deadline from the time after your advance, and one step then never reaches it.
A unit delivered to a bounded job restarts its end check this way.
The harness method `Worker::step_to_read` in [`test-support/s3-feed/src/lib.rs`](repo:test-support/s3-feed/src/lib.rs) therefore moves the clock one more step each time it finds that the worker took a delivery.

Under paused tokio time, `tokio::time::advance` moves every timer at once.
The SQS feed tests in [`spate-sqs/src/feed/tests/renewal.rs`](repo:crates/spate-sqs/src/feed/tests/renewal.rs) wait for the code's step, then advance:

```rust
feed.fail(first.receipt, "handed back").unwrap();
until("the fail is sent", || queue.visibility().len() == 1).await;
tokio::time::advance(HOLD - secs(70)).await;
```

To wait for such a step, use `spate_test::yield_until`, which yields to the runtime and never moves tokio time.
A wait that sleeps between checks, such as `spate_test::wait_until_async`, moves the paused clock.

### Answer a client in process under paused tokio time

Under paused tokio time, answer the client under test in process, through the transport seam its library offers.
The one exception is a test with a result that does not depend on when the reply arrives, at the end of this section.

**Why:** when no task can run, paused tokio moves its clock to the next timer.
A reply that is still on its way through a socket does not count as work, so the clock can reach the client's timeout before the reply arrives.
A loaded runner delays the reply further, so the test fails there more often than on your machine.

The SQS tests hand the SDK a client built by `in_process` in [`spate-sqs/src/test_stub.rs`](repo:crates/spate-sqs/src/test_stub.rs).
Each request goes to a closure that returns the answer at once.
The denied-send test fails its first call as a timeout and answers the second with a 403:

```rust
let http = crate::test_stub::in_process(move |_| {
    if seen.fetch_add(1, Ordering::SeqCst) == 0 {
        // Ends the attempt as the client's read timeout does, inside the
        // SDK's retry loop.
        return HttpConnectorFuture::ready(Err(ConnectorError::timeout(
            "read timed out".into(),
        )));
    }
    crate::test_stub::reply(
        403,
        &[("x-amzn-query-error", "AccessDenied;Sender")],
        r#"{"__type":"com.amazon.coral.service#AccessDeniedException","message":"denied"}"#
            .to_owned(),
    )
});
```

If a test has the same result whether or not the reply arrives before the next timer, it may use a socket.
A test against a server that never answers is one.
A test where the client treats the reply the same way as a timeout is another.
In the Avro registry tests in [`spate-avro/src/registry.rs`](repo:crates/spate-avro/src/registry.rs), a 500 and a timeout both end as a transient failure.
A test that waits through a timeout and then needs the reply still answers in process.

### Own every name, port and metric label

Give every topic, table, group, bucket, port and metric label in a test a value that no other test uses.

**Why:** nextest runs many tests at once, and a binary's tests share one process under `cargo test`.
A fixed name or port can be held by another test, or by the host.

This sketch takes a fixed port and reads a metric that every pipeline in the process writes:

```rust
let listener = TcpListener::bind("127.0.0.1:39184").unwrap();
let series = metric_series(&body, "spate_sink_inflight_batches", &[]);
```

Use a port the kernel chose.
Where a refused connection is the point, bind a port and release it before use, as [`spate-kafka/src/testutil.rs`](repo:crates/spate-kafka/src/testutil.rs) does:

```rust
let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
let addr = listener.local_addr().expect("addr");
drop(listener);
```

Map a container's port to a host port from `spate_test_support::free_port`, as [Add a container suite](06-connector-crate.md#add-a-container-suite-and-its-lanes) describes.

Name a Kafka topic or group, a ClickHouse table, and anything that stays inside the test process with `spate_test::unique_name`.
This function, in [`spate-test/src/fixtures.rs`](repo:crates/spate-test/src/fixtures.rs), never returns the same name twice in one process:

```rust
let group = spate_test::unique_name("two-workers");
```

Name a Docker network or container with `spate_test_support::docker_name`, from [`test-support/src/docker_name.rs`](repo:test-support/src/docker_name.rs).
Every process on the host shares Docker's names, and an aborted run leaves its containers and networks behind.
A name that is distinct within one process can therefore still collide.
That helper adds the process id and the time to the name.

A queue, a bucket and a ClickHouse password must also differ between runs, so make each with `docker_name`.
A test that ends while a client is still calling its container can leave a request behind, and Docker can deliver that request to the next container.
A server that acts on a single HTTP request applies it when the name and the login match.
A leftover receive then hides a message, and a leftover write adds a row or an object.
`ElasticMq` names its queues this way for you, and the ClickHouse fixtures make their own password.

A Kafka client waits for the broker's reply to a first request before it sends any other.
A leftover connection therefore changes nothing on the next broker.

A gauge series has one live owner per process ([INV-10](11-invariants.md)).
Give each fixture its own `pipeline` and `component` labels from `unique_name`, and filter an exposition on your own label before you read a value from it.

Rely on nothing the host provides, such as kernel behavior or an image pulled earlier.
Where a test needs a premise, assert it.
The bounded-job test in [`spate-kafka/tests/feed_kafka.rs`](repo:crates/spate-kafka/tests/feed_kafka.rs) needs work on both partitions, so it asserts that its units reached both:

```rust
assert!(
    (0..2).all(|p| support::log_end(&brokers, WORK, p) > 0),
    "the units span both partitions"
);
```

### Keep other work out of the window under test

Before the window a test checks, stop or hold every other actor that could act in it, such as a periodic timer or a background task.

**Why:** a timer or task that runs inside the window can do the work the test expects from the code under test.
The test then fails, or passes for the wrong reason.

A test of the revocation drain sets the commit interval out of reach, so that only the drain can commit:

```rust
// No commit tick fires during the test, so only the revocation drain can
// commit.
config.checkpoint.interval = Duration::from_hours(1);
```

### Assert only what the code promises

When the code allows more than one outcome, accept each one it allows.

**Why:** an outcome that depends on timing inside a client or a broker can change from run to run.
A test that asserts one of them fails whenever the other happens.

With `topic.metadata.propagation.max.ms` below the sink's delivery timeout, a write to a missing topic fails as `Fatal` or as `Retryable`.
The class depends on when librdkafka's metadata answer arrives.
The sink test in [`spate-kafka/tests/sink_mock_cluster.rs`](repo:crates/spate-kafka/tests/sink_mock_cluster.rs) accepts both and checks the text that goes with each:

```rust
let first = write().await;
let hint = match first.class() {
    ErrorClass::Fatal => "does not exist",
    ErrorClass::Retryable => "Unknown topic",
    other => panic!("first: {other:?}: {first}"),
};
assert!(
    spate_core::error::chain(&first).contains(hint),
    "first: {first}"
);
```

A child process can exit before the test writes to it.
The gungraun harness in [`xtask/tests/gungraun.rs`](repo:xtask/tests/gungraun.rs) accepts a broken pipe on that write, and checks what the child received through another channel:

```rust
if let Err(e) = child.stdin.take().unwrap().write_all(SENTINEL.as_bytes()) {
    assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe, "{e}");
}
```

Work that runs concurrently, such as partitions or tasks, finishes in no fixed order unless the code promises one.
Wait for each piece of work you need.

## How CI differs from your machine

CI runs the workspace suite in up to four jobs:

| Job | Runner | Command |
|---|---|---|
| `Test and coverage` | `ubuntu-latest` | `cargo llvm-cov nextest --profile ci --workspace --all-features --locked` |
| `Test (arm64)` | `ubuntu-26.04-arm` | `cargo nextest run --profile ci --workspace --all-features --locked` |
| `Test (macOS)` | `macos-26` | `cargo nextest run --profile ci --workspace --all-features --locked` |
| `Feature matrix and default-feature tests` | `ubuntu-latest` | `cargo xtask hack tests` |

The `cargo xtask hack tests` command runs the suite on default features under the `default` nextest profile, so it runs the tests that `--all-features` skips.

On a pull request, `Test (macOS)` runs only when the change touches a build input such as `Cargo.lock` or the nextest config.
In the merge queue it runs on every entry that builds.
This means a test can pass on your pull request and fail on macOS in the merge queue.

`Test and coverage` runs a build with coverage instrumentation, so its timing differs from the other jobs.
Each test runs in a process of its own under nextest, which by default runs as many tests at once as the runner has logical CPUs.

Each of these changes when a thread gets to run.
A test that waits on signals passes in every job.
A test that depends on timing fails in whichever job times it differently.

No profile terminates a test before `HANG` runs out, so a wait that reaches `HANG` panics first.
The panic has the message `hung after 60s waiting for:` and the wait's description.
The container suites run in their own jobs under the `docker` profile.
[The test profiles](03-commands.md#the-test-profiles) has each profile's timeouts.

To run a crate's tests the way the coverage job does:

```sh
cargo llvm-cov nextest --profile ci -p spate-kafka --all-features --locked
```

## When a test fails on CI

### Read it for a product defect first

Read a failing test before you call it flaky.
The first question is which side is wrong: the test assumed something the code never promised, or the code broke a promise.

**Why:** a wider bound, a retry or an `#[ignore]` answers neither question.
Each one can hide a real defect as well as a flake.

### Reproduce it

Run the test repeatedly with the stress runner to reproduce the failure:

```sh
cargo nextest run -p spate-kafka --all-features --locked \
  -E 'test(a_later_assignment_does_not_extend_the_hold)' --stress-count 200
```

A stress run reproduces a failure.
A stress run that passes proves nothing about a fix.

### Fix it through a seam

Fix the test by giving it a signal or a clock it controls.
Add no retry, no `#[ignore]` and no wider bound.

**Why:** the `ci` profile does not retry a failed test, so each flake fails the pull request or merge-queue entry it lands in.

### Report it

If you cannot fix it in your pull request, open an issue.
Name the state the test acted on and the signal that should have come first.
The fix goes to whichever side was wrong.

## Related

- [Writing a test](04-writing-a-test.md) — where a test lives, the harnesses, and what each tool proves.
- [Commands and CI](03-commands.md) — the test profiles and the container suites.
- [Spate invariants](11-invariants.md) — INV-10, which the metric-label rule answers to.
