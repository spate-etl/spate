---
description: "Where a test lives, which harness to choose, what a test binary shares, the tools that check a test reaches the code, and how to read a failing test."
---

# Writing a test

A test pins one property of the code and passes on every run in which that property holds.
This guide's other test page, [Tests that do not flake](05-flaky-tests.md), gives the rules that keep it passing on every CI runner.
Read that page before your first test.

## Answer these questions for each test

Answer the questions in order.
The section that an answer links to holds the full rule.

1. **Does a test cover the behavior already?**
   [Where a test lives](#where-a-test-lives) says when to extend a test and when to add one.
2. **Which kind of test is it?**
   If it checks one module, write a unit test.
   If it checks a whole crate, needs a real server or needs its own binary, write an integration test.
   If it shows a reader how to use a public item, write a doc test.
   [Where a test lives](#where-a-test-lives) lists every case.
3. **Which file does a unit test go in?**
   If the module's tests are inline, add it to them.
   If they are split, add it to the file for its concern.
   [Split a module's tests by concern](#split-a-modules-tests-by-concern) says when a concern gets a new file.
4. **Which harness does it use?**
   Take the first one in [Choose the harness](#choose-the-harness) that can run the code.
   If that is a container, write an integration test.
5. **Can it flake?**
   If it waits, reads a clock, opens a port or shares a name, read [Tests that do not flake](05-flaky-tests.md#rules).
6. **Does it catch the defect?**
   If it pins a fix, [show that it fails at base](10-before-review.md#show-the-test-fails-at-base).
   If it covers a new condition, match arm or bound, [kill the mutant](10-before-review.md#kill-or-name-each-mutant).

## Where a test lives

Before you write a test, search the module's tests for the behavior.
If a test covers it, extend that test.
If none does, put yours beside the tests of related behavior.

Put a unit test in a `#[cfg(test)]` module beside the code it tests.
A unit test checks one module, and the items it calls can be private or public.
It never needs a real server.
It can use an in-process fake, such as the Kafka mock cluster.

If a unit test needs its own environment variables, run it in a child process with `spate_test_support::run_in_child`.
The test then stays beside the code.

Put an integration test in the crate's `tests/` directory.
Write an integration test when one of these is true:

- The test drives the crate end to end through its public API.
- The test runs against a real system, such as Kafka or ClickHouse.
- The test needs a binary of its own, because it changes state that every test in the process shares, such as the global subscriber.
- The test checks the crate as a whole, such as its manifest or its bench corpora.

Put a doc test on the public item it shows.

A helper that only this repository's tests need, such as reading a pinned image, goes in the unpublished `spate-test-support` crate under `test-support/`.
A helper that needs `spate-core` or a connector crate goes in a crate of its own under `test-support/`, as the S3 feed-worker harness in `spate-test-s3-feed` does.
Only the crates that use it in their tests then depend on it.
A helper that needs `spate-test` goes in a crate of its own too, as the topic reader in `spate-test-kafka-read` does.
The tests of `spate-test` depend on `spate-test-support`, so a `spate-test` dependency there would close a cycle that builds `spate-test` twice.

The tests of `spate-core` use the helpers in `spate-test`, such as `wait_until` and `capture_logs`, through a dev-dependency with no version.
The `spate-test` crate depends on `spate-core`, so this edge closes a cycle.
Packaging drops a dev-dependency that has no version, so the cycle never reaches crates.io.
The tests of `spate-test-support` also take `spate-test` as a dev-dependency, for its waits and `HANG`, so this edge closes a second cycle.
That crate is never published, so its edge keeps the version that `[workspace.dependencies]` gives `spate-test`.

In `spate-core`, gate a test module that uses `spate-test` with `not(loom)` as well as `test`, because the dev-dependency is off under `--cfg loom`.
Write the gate as two attributes:

```rust
#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
```

Add the `#[cfg(test)]` line to every module and function that has a `#[cfg(all(test, ...))]` gate, in any crate.
The other condition can be `not(loom)`, `loom` or a feature.
Do not add the line to a `#[cfg(any(test, ...))]` gate, because that code also compiles outside a test build.

**Why:** cargo-mutants skips test code only under exactly `#[cfg(test)]`.
Without that line, it reports mutants of the test helpers in the module and in the files below it.

In a `spate-core` unit test, use only `spate-test` items that neither name nor call a `spate-core` item.
A unit test links a second copy of `spate-core` through `spate-test`.
A `spate-core` type that a `spate-test` item names is the second copy's type.
It does not match the type the test holds, so the test fails to compile.
A `spate-test` function that calls `spate-core`, such as `render_metrics`, compiles and runs the second copy's code and statics.
An integration test under `tests/` links one copy, so it can use any `spate-test` item.

The tests of `spate-kafka` depend on `spate-test-kafka-client`, which depends on `spate-kafka`, so the same rule holds there.
In a `spate-kafka` unit test, use nothing from `spate-test-kafka-client`.

### Split a module's tests by concern

Start with an inline `tests` module.
When it passes about 1,000 lines, it is due for a split into one file for each concern.
A concern is one behavior of the module, such as its commits or its seeks.

**Why:** a reader finds the tests for a behavior by the name of the file.
An edit to an inline test also rebuilds the library and every crate that depends on it.
An edit to a test in a file of its own does not.

A maintainer makes the split, in a pull request that only moves code.
If your test takes a module past that size, leave the module as it is.
The size does not hold up your pull request.

If your change adds several hundred lines of tests on a new concern, give them their own file.

A split module has this layout:

```text
src/lane.rs                the code, then `#[cfg(test)] mod tests;`
src/lane/tests.rs          shared helpers and `mod` lines, and no tests
src/lane/tests/commits.rs  the tests for one concern
src/lane/tests/seeks.rs    the tests for another
```

If the module's own file is a `mod.rs`, `tests.rs` goes in the same directory.

Name a file for the behavior that its tests check.
The way a test runs, such as on a test clock, does not decide its file.

If one file uses a helper, keep the helper in that file.
If several files use it, keep it in `tests.rs`.
A large fake can have a file of its own.

If `mod tests` has a `#[cfg(all(test, ...))]` gate, the `mod tests;` declaration keeps both attributes that [Where a test lives](#where-a-test-lives) gives.

## Choose the harness

Use the first harness in this list that can run the code under test:

1. The in-memory doubles
2. Paused tokio time
3. A test clock
4. The Kafka mock cluster
5. A container

**Why:** the later harnesses bring in parts the test does not control: a multi-thread runtime, a vendor client's real-time timers, and then a real server.
A test that can run on an earlier harness is written there.
There is one exception, for code that holds a `spate_core::clock::tokio::SharedClock`.
A test of that code runs on a test clock when it compares the instant a timer fired with an instant less than a millisecond away.
[Paused tokio time](#paused-tokio-time) gives the reason.

### The in-memory doubles

Use `spate-test`'s scripted source and capture sink for pipeline behavior.
A test written against them needs no infrastructure and runs in milliseconds.
[Testing pipelines](../user/03-guides/testing-pipelines.mdx) walks through the source handle, the sink script, and the committed watermark as the assertion.

The crate also has these helpers:

- The `scripted_feed` helper plays a feed backend with no queue and no clock.
- The `LogCapture` type returns a log line once the code writes it.
- The `render_metrics` helper renders a metrics exposition under a recorder of the test's own.
  A connector test that asserts its families builds its `Meter` with `Meter::runtime_scope` and the component's role, behind `spate-core`'s `testing` feature.
  It then asserts the names production emits.
  That `Meter` panics on a metric that is declared for another scope.
- The `drain_batch` helper collects a polled batch and panics once it yields more than the poll asked for.
  A test that drains a lane's batch goes through it, so a batch that never ends fails the test before it fills memory.

#### Name a test double

A double you add, in `spate-test` or in a crate's own tests, follows the names its peers use.

- Name a role double for how the test drives it.
  A `Scripted*` double yields what its script gives it, a `Capture*` double records what it is handed, and a `Test*` stage has fixed behavior and no handle.
  Name a helper for a stage's seam for that seam, as `EmitCollector` is for `EmitRecord`.
- Name a double private to one crate's tests after the doubles that crate already has.
  `spate-core`'s sink writer double is `FakeWriter`, because its other private doubles are `FakeSource`, `FakeLane` and `FakeChain`.
- End a `Feed` double's name in `Feed`, as `ScriptedFeed` does.
- If a double has a handle, build it with a function named for the double.
  The function returns the double with a `<Role>Script`, as `scripted_source` does.
- Name a count of calls to a method `<method>_calls`, as `FeedScript::read_depth_calls` is.
  Name a log of what a call acted on with a participle, as `FeedScript::acknowledged` is.
  Name a log of the calls themselves with the call's plural noun, as `FeedScript::closes` is.
  Name what is in a state now with a participle or a noun phrase, as `FeedScript::held` and `SinkScript::held_writes` are.
- Start holding calls with `hold_<call>s`, and let them go with `release_<call>s`.
  To hold one call, use `hold_<call>` or a scripted outcome such as `WriteOutcome::held`.
- Name a setter on a scripted value `with_<noun>`, as `WriteOutcome::with_delay` is, and a flag with no value with a participle.
- Give a wait its timeout first, and make its panic name what it waited for, as `wait_until` and `SourceScript::wait_committed` do.
  `PipelineRun::wait_exit` returns an `Option`, because it hands back the run's result.
  `None` on a zero timeout tells a test the run is still going.
- Take a double's `pipeline` and `component` labels from `unique_name`, as [Own every name, port and metric label](05-flaky-tests.md#own-every-name-port-and-metric-label) says.

### Paused tokio time

Use `#[tokio::test(start_paused = true)]` for code on a current-thread runtime that reads `tokio::time`.
The clock moves only when the test advances it, or when the runtime has no work and jumps to the next timer.
A reply that is still on its way through a socket is not work.
For a test that calls a server, [Answer a client in process under paused tokio time](05-flaky-tests.md#answer-a-client-in-process-under-paused-tokio-time) gives the rule.

Tokio's `time::advance` completes every timer it moves past at once, in no fixed order.
To have the timers fire in order, call `tokio::time::sleep` in the test, and the paused runtime moves the clock to each timer in turn.
[Move a test clock only after the code has read it](05-flaky-tests.md#move-a-test-clock-only-after-the-code-has-read-it) says how to wait for a task's step without moving the clock.

The paused runtime moves the clock to the end of each timer's millisecond, because tokio rounds every timer up to a whole millisecond.
A timer due less than a millisecond before a deadline can therefore fire at the deadline.
A test can therefore go wrong when it compares the instant a timer fired with an instant less than a millisecond away.
If the code under such a test holds a `spate_core::clock::tokio::SharedClock`, give it the tokio `TestClock`.
Advance that clock to each deadline the code arms.

### A test clock

Use `spate_core::clock::TestClock` for code that holds a `spate_core::clock::SharedClock` on OS threads or on a multi-thread runtime.
Use `spate_core::clock::tokio::TestClock` for code that holds a `spate_core::clock::tokio::SharedClock`, such as a sink worker.
Tokio time cannot be paused on OS threads or on a multi-thread runtime.
A `TestClock` moves only when the test moves it.
The tokio one records each deadline the code sleeps until, so a test can wait for the timer before it advances.

If a file imports the same name from both clock modules, such as `TestClock`, import the tokio one with an `Io` prefix, as `TestClock as IoTestClock`.
Keep the plain name for the other.

A test clock does not reach a vendor client's own timers.
A test of what librdkafka does with time goes on the next harness.

### The Kafka mock cluster

Use the Kafka mock cluster for behavior that lives in the broker protocol: assignment, rebalance, offsets and fetch errors.
It is a broker that runs inside the test process, with no container.

Build it with [`MockKafka`](repo:crates/spate-kafka/tests/support/mock.rs).
Clippy rejects a direct call to rdkafka's `MockCluster::new`.

By default, librdkafka's mock waits 3 s before a new group's first rebalance, so that consumers that start together join one generation.
The `MockKafka` helper turns that wait off.
The first consumer then forms the group alone, and each later consumer rebalances it.
If a test needs its consumers to join one generation, it turns the wait back on with `hold_first_rebalance`.
The wait lasts 3 s of real time.
A consumer that joins after the wait ends starts another rebalance and joins a later generation.

Use one consumer in a mock test unless the test is about several members of one group.
The mock refuses a follower's `SyncGroup` that arrives after the leader's.
That follower rejoins, and the group waits `session.timeout.ms` minus one second before it forms again.
A group of one has no follower, so no `SyncGroup` can arrive after the leader's.
When a test needs several members, write its waits to accept a stable group in any generation, because each lost race adds one such wait.
[Wait for a signal the code publishes](05-flaky-tests.md#wait-for-a-signal-the-code-publishes) says how a test settles a group of several consumers.

When a test's path depends on which member's offer arrives first, lead the group from the test with `MockKafka::lead_group` in [`support/group.rs`](repo:crates/spate-kafka/tests/support/group.rs).
The test's member joins before the consumers, so the mock elects it leader.
In each generation it waits until the mock receives a `SyncGroup` from every other member, and then sends its own.
None of theirs therefore arrives after the leader's.

The ClickHouse sink's harness at this step is the `clickhouse` crate's mock server, `clickhouse::test::Mock`.
A sink that is being built sends each replica two requests: it reads `system.columns`, then sends a `SELECT 1` that carries the insert settings.
Answer the first with the rows from `spate_clickhouse::testing::system_columns` and the second with any row, as `answer_build` in [`spate-clickhouse/tests/mock.rs`](repo:crates/spate-clickhouse/tests/mock.rs) does.

A `distributed` block sends each replica a third request after the block's own reads: it reads `system.clusters`, to learn which shard the replica is.
Answer it with `spate_clickhouse::testing::system_clusters`, which marks the row of the shard the replica is, as `answer_views` in the same file does.
The check the block attaches sends the block's reads again.
Take it from `into_parts().check` after `connect`, and queue the re-read's answers before you call it, as `connected_check` in the same file does.

Both `connect` and the re-read ask up to 32 replicas at a time, and a mock answers requests in the order they arrive.
Put each replica on a mock of its own, and queue each replica's answers on its mock, as `Replicas` in the same file does.
When one of the endpoint's requests fails, the check sends its `system.clusters` read to each replica at another URL than the endpoint's.
A test that fails the endpoint puts it on a mock of its own, as `check_beside` in the same file does.

### A container

Use a container for what no double can show: a client's wire behavior, a store's semantics, or a drain against a paused sink.
Put the test in the crate's `tests/` directory.
Mark it `#[ignore = "requires Docker"]`, so that a normal run skips it.
Start its image through `spate_test_support::container_image`, which reads the image pinned under `ci/<service>/`.
[Run the container suites](03-commands.md#run-the-container-suites) says how to run them.

Start a container fixture through an associated `start` function, as `SingleBroker::start` and `ElasticMq::start` do.
Name its Docker network or container, and any bucket or ClickHouse password inside it, with `spate_test_support::docker_name`, as [Own every name, port and metric label](05-flaky-tests.md#own-every-name-port-and-metric-label) says.

## Know what a test binary shares

Under nextest each test runs in a process of its own.
Under `cargo test` a binary's tests share one process.
Nextest runs under `cargo xtask test`, `cargo xtask integration-test` and cargo-mutants.
The `cargo xtask loom` command runs `cargo test`.
Write each test to pass under both.

Three kinds of state are process-wide:

- A metric gauge series has one live owner per process ([INV-10](11-invariants.md)).
  The `render_metrics` helper renders under a recorder local to the calling thread, and the gauge claim still spans the process.
- A listener's port and a `tracing` subscriber belong to the process.
  [Testing pipelines](../user/03-guides/testing-pipelines.mdx) says how to take a kernel-chosen port, or no port, and when a subscriber needs a binary of its own.
- The end-to-end scenarios under `crates/spate/tests` start their servers once per binary and share them across that binary's tests.
  The connector suites start a server inside each test.

[Own every name, port and metric label](05-flaky-tests.md#own-every-name-port-and-metric-label) gives the rule that keeps tests apart.

## Show that a guard is tested

Run `cargo xtask mutants --since origin/main` before you push.
It mutates the code your diff changes and runs the suite once per mutant.
A mutant that survives is a branch no test can tell apart from the original.

The mutants config in `.cargo/mutants.toml` leaves out the `testing`-feature doubles that no shipped path reaches.
The run's summary names the mutant forms the tool does not generate, and those stay a review step.
[Run the mutants](03-commands.md#run-the-mutants) has the options.

## Check every interleaving

Use loom for a synchronization primitive.
A loom model runs the threads under loom's scheduler and asserts what must hold in every interleaving.
Run the models with `cargo xtask loom`.
The acknowledgment handle's model in [`spate-core/src/checkpoint/loom_tests.rs`](repo:crates/spate-core/src/checkpoint/loom_tests.rs) is one.
In every interleaving of a fail and three drops on three threads, a batch the chain accepted resolves exactly once, as `Failed`:

```rust
loom::model(|| {
    let (ack, recorder) = recorded_ack();
    ack.accept();
    let failing = ack.clone();
    let passing = ack.clone();

    let t1 = loom::thread::spawn(move || {
        failing.fail();
        drop(failing);
    });
    let t2 = loom::thread::spawn(move || drop(passing));
    drop(ack);
    t1.join().unwrap();
    t2.join().unwrap();

    let msgs = recorder.lock().unwrap();
    assert_eq!(msgs.len(), 1, "batch must resolve exactly once");
    assert_eq!(msgs[0].status, AckStatus::Failed, "worst status must win");
});
```

## Check an invariant over generated input

Use proptest for an invariant over generated inputs.
Check the code against a reference model that is too simple to be wrong.
The checkpoint tracker in [`spate-core/src/checkpoint/tracker.rs`](repo:crates/spate-core/src/checkpoint/tracker.rs) is held to one.
This is the test's shape, with the loop body left out:

```rust
proptest! {
    #[test]
    fn tracker_matches_reference_model(ops in ops()) {
        let mut tracker = PartitionTracker::new();
        let mut reference = Reference::default();
        for op in ops {
            // Apply `op` to both, and compare each answer the tracker gives.
        }
        prop_assert_eq!(tracker.advance(), reference.expected_advance());
        prop_assert_eq!(tracker.stalled(), reference.stalled);
    }
}
```

## Fuzz a parser

Give each parser of outside bytes a fuzz target.
The [cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz.html) crate in `fuzz/` has one libFuzzer target per boundary where the pipeline turns bytes into records or records into bytes.
Each target asserts a property, beyond the absence of a panic.
The harness is a workspace member, so `--workspace` compiles it, and the root `Cargo.lock` pins what it builds against.

```sh
cargo xtask fuzz install
cargo xtask fuzz build
cargo xtask fuzz run avro_wire_confluent --secs 60
```

The `cargo fuzz list` command prints the targets.
Building and running them needs a nightly toolchain, for the libFuzzer instrumentation.

A decoder that its crate keeps private is reached through the crate's off-by-default `testing` feature, in a `fuzz_seams` module.
The harness manifest, `fuzz/Cargo.toml`, enables the feature on each crate that a target reaches this way.

CI builds every target and runs none when a pull request touches one of these:

- `fuzz/`, `xtask/` or `.github/actions/`.
- The root `Cargo.toml` or `Cargo.lock`.
- `ci.yml` or `fuzz.yml`.
- The toolchain pins.
- A workspace crate the harness depends on directly.

The nightly workflow fuzzes each target for five minutes and keeps `fuzz/corpus` between nights.
Each new target makes that run five minutes longer, and a test in `xtask/tests/ci_changes.rs` fails when the targets no longer fit the time limit of the fuzz step.
A night that cannot build the targets, or that stops before the last one ends, opens an issue.
A crash uploads its input as the `fuzz-artifacts` artifact and opens an issue titled `[bug] A fuzz target found a crashing input`.
Keep that input under `fuzz/corpus/<target>/` with the fix, so the case stays covered.

## Run `unsafe` code under Miri

When a lib test can enter an `unsafe` block without a foreign call, give the block a test that enters it.
Then add a row to `TARGETS` in [`xtask/src/commands/miri.rs`](repo:xtask/src/commands/miri.rs).
`cargo xtask miri` runs each row's lib tests under [Miri](https://github.com/rust-lang/miri), with strict provenance.

**Why:** an out-of-bounds read or write that leaves the output intact passes the ordinary suite, and Miri reports it.

A row names a package and a nextest filterset, such as `test(/^native::leaf::/)`.
Point the filter at tests that enter the block, because a filter that matches only other tests passes without checking the block.
A filter that matches no test fails the run, so a renamed module shows up as a failure.

A row can also name a target and flags for `RUSTFLAGS`:

- When the `unsafe` code is for one architecture, name a target.
  Miri interprets that target on any host, so CI and your machine check the same code.
- When the code runs only on a CPU with a given feature, set `-C target-feature=+<feature>`.
  Under Miri, `is_x86_feature_detected!` is true only for a feature enabled at compile time.

The rows for `spate-csv` are x86_64 with AVX2 enabled, and aarch64.

Miri cannot run a foreign call, so a block that only runs after one has no row.
Each `unsafe` block in `spate-kafka` needs librdkafka, so that crate has none.
`spate_test_support::arena` has no row either.
Its `unsafe` blocks read glibc's chunk headers, and Miri's allocator does not write them.

```sh
rustup component add --toolchain <channel> miri rust-src
cargo xtask miri --nightly <channel>
```

`<channel>` is the dated nightly that `toolchains/nightly/` pins.
The `Miri over unsafe code` job runs the same command whenever CI runs the test suite.

## Read a failing test's output

On CI, read the failure in the job's test report.
Each job that runs the workspace suite publishes a check named `Test results`, with a suffix for the arm64 and macOS jobs.
It also uploads its `junit.xml` as an artifact named `junit-nextest`, `junit-nextest-arm64` or `junit-nextest-macos`.
The container jobs publish checks named for their suite, such as `S3 <lane> test results`.
Every other CI job, such as `Feature matrix and default-feature tests` or `Loom models (spate-core)`, publishes no report, so read the failure in its log.

The `ci` profile prints a failing test's output as soon as it fails, and again in the summary at the end.
A wait that reaches `HANG` panics with `hung after 60s waiting for:` and the description passed to it, so write that description as the state you expected.
The panic names the line that called the wait.
The async waits name a line inside `spate-test`, so find those by their description.
Put `#[track_caller]` on a test helper that wraps a wait, and the panic names the line that called the helper.

When the value a wait polls would explain a hang, wait with `spate_test::wait_for_value`, or with `wait_for_value_async` or `yield_for_value` in an async test.
The panic of each also prints the last value it read.

To see a component's logs in a failing test, run the code under `spate_test::show_logs`.
The harness prints those lines when the test fails.
The `capture_logs` function also returns the lines, for a test that asserts on them.
To read the lines while the code still runs, make a `LogCapture` and run the code under its `during` method.
A test needs this when it waits for a line before it stops a pipeline.
The closure can read the capture itself, or the test thread can read a clone of it while `during` runs on a thread the test spawned.

Each of these helpers sets its subscriber on the calling thread.
Another thread logs to it only when `spate_core::task::spawn_thread` started that thread inside the helper's closure.
To assert on lines from any other thread, such as one a client library starts, call `LogCapture::install_global`.
Give that test a binary of its own, because the process has one global subscriber.

## Write the test's doc comment

A test's doc comment says what the test pins.
Add `Regression for #N.` when issue #N reports a defect in the code the test exercises, and the test fails without the fix.
A change that fixes the test itself, such as a flaky setup, adds no such line.

## Related

- [Tests that do not flake](05-flaky-tests.md) — the rules a test follows to pass on every runner.
- [Testing pipelines](../user/03-guides/testing-pipelines.mdx) — the `spate-test` doubles from a user's side.
- [Commands and CI](03-commands.md) — the test runner, its profiles and the container suites.
