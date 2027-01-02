---
description: "Keep the per-record path allocation-free, choose a benchmark tier, add a bench, measure a ClickHouse sink at cluster scale, and land the benchmark first."
---

# Performance

This page answers one question about a change: did it cost anything?

## Keep the per-record path allocation-free

Do not allocate on the per-record path.
The per-record path is the code a connector runs once for every record or message.
That covers a deserializer, an encoder, the operator chain, and the work a sink writer does to prepare each message of a batch.

**Why:** an allocation on the per-record path costs time on every record, on a pipeline thread.
Hold a sink writer's per-message work to the same rule.

Code that runs once per batch, poll or object may allocate a bounded amount.
The allocation count that grows with the records stays flat.

### Reuse a buffer across calls

Clear a buffer and fill it again for the next record.
The Kafka sink's encoder in [`encoder.rs`](repo:crates/spate-kafka/src/sink/encoder.rs) keeps its message buffer and each header slot between records.
Its allocation snapshot reads zero for every case that encodes a record.

### Borrow from the bytes you were given

A sink batch arrives as `Bytes` frames, and a source batch lends its payloads.
A slice into either costs nothing, and one slice can stand for a variable-length part of a record.
A collection built per record to hold borrowed slices is still an allocation per record.

### Size a collection from a count you already hold

A batch knows its row count before parsing starts, so allocate a list of its messages once, at that size.
When the count comes from the input, cap the capacity at what the remaining bytes could hold.
When such collections can nest, also limit the sum of what the open ones reserve, because the same remaining bytes pass that cap at every level.

**Why:** a corrupt count near `u32::MAX` would otherwise ask the allocator for gigabytes and abort the process.

### Resolve metrics handles at build time

Register every metrics handle when the pipeline is built, as [INV-8](11-invariants.md) requires.

## Choose the benchmark tier

Each tier answers a different question:

| Tier | Command | What it answers | Runs on | Gates a pull request |
| --- | --- | --- | --- | --- |
| Counted | `cargo xtask bench counted` | How many instructions a case executes | Linux with valgrind | The region guard gates; the counts are advisory, and a flagged count starts the thread check. The weekly run compares beta with stable and files an issue on a flagged count |
| Allocation snapshots | `cargo xtask bench alloc` | How many allocations and bytes a case requests | Linux x86_64 and aarch64 | Yes: any difference fails |
| Wall clock | `cargo xtask bench ab`, `cargo xtask bench arms` | Whether a change moved the time on a machine you control | Unix | No |
| Thread check | `cargo xtask bench threads` | Whether many pipeline threads contend on glibc's allocator | Linux with glibc, and Docker | Advisory on a pull request; the weekly run fails on it |
| ClickHouse scale | `cargo bench -p spate-clickhouse --bench replicas_scale --locked` | What `connect`, the readiness probe and the placement re-read cost a ClickHouse sink as its cluster grows | macOS and Linux | No |

Every tier but the thread check measures inside one component.
None of them sweeps Spate's own settings against each other end to end.
The [benchmark repository](https://github.com/spate-etl/benchmark) runs one fixed pipeline across several frameworks, and publishes the [results](https://spate.kainth.dev/benchmarks).
State a claim that no tier can measure as unmeasured.

## Run the counted tier

The counted tier, `cargo xtask bench counted`, counts instructions under valgrind instead of measuring time.
Its numbers are comparable across machines of one architecture.
In CI, each architecture compares its own merge base and head.

It needs Linux, valgrind 3.24 or later, and a `gungraun-runner` at the version that `Cargo.lock` pins for `gungraun`.
A version mismatch is a hard error.
On macOS, `cargo xtask bench gungraun --check` checks only that the benches build.

### Add a counted bench

Name the file `benches/<something>_gungraun.rs`, and declare it in the crate's `Cargo.toml` as a `[[bench]]` with `harness = false`.
Nothing else registers it.
The bench commands, both CI legs and the CI selector all find it by that name.
Run `cargo xtask bench gungraun` with no argument to print what would run.

Without the `harness = false` stanza, cargo builds the file under the default libtest harness.
The bench then runs no case and exits 0.
The `gungraun-benches` tidy check catches the missing stanza.

### Put the measured work in a named `#[inline(never)]` function

Put the work you measure in a named `#[inline(never)]` function, and have the benchmark function call it.

**Why:** a callgrind toggle bounds collection, on the module that the `#[library_benchmark]` macro wraps the function in.
The toggle flips collection instead of forcing it on.
The optimizer can reshape work written inline in that function until it falls outside the collected region.
Whatever runs while collection is on is then counted instead.
The result is a wrong number, never an error.

### Pass the region guard

The region guard, `cargo xtask bench region`, checks each case's callgrind profile.
A case must attribute at least 10% of its collected instructions to the binary under measurement, and must collect at least 1,000 instructions.
A lost region can leave only the C runtime's work, or almost nothing, so the guard checks for both.
When the guard was added, all forty cases were measured.
The lowest share was 33.35% on x86_64 and 28.67% on aarch64, and a reproduced lost region held 0.47%.

The `bench counted` command runs the guard after the benches.
CI runs it on each shard as a gate, while the counts themselves stay advisory.
The guard's tests run under `cargo xtask tidy self-test`, against captured profiles of both shapes, and need no valgrind.

### Rerun a moved case at one codegen unit

When a counted case moves on a change that did not touch its code, run that case's bench at base and at head again with one codegen unit.
Set `CARGO_PROFILE_BENCH_CODEGEN_UNITS=1` on the bench's own command, as this command does for the checkpoint bench:

```sh
CARGO_PROFILE_BENCH_CODEGEN_UNITS=1 cargo bench -p spate-core --locked --bench checkpoint_gungraun
```

If base and head agree at one codegen unit, the case did not regress.
The difference then came from how rustc divided the crate into codegen units.

**Why:** the bench profile builds each crate as 16 codegen units, and whether a call is inlined can depend on which unit each function lands in.
A function added anywhere in a crate can move that split.
A change that added functions to `spate-core`'s `feed` and `pipeline` modules moved the `narrow_ticks` case of `checkpoint_gungraun` by 5.2% on aarch64 in CI.
The cause was that two `crossbeam-channel` `send` calls on the ack path stopped being inlined.
At one codegen unit in an aarch64 container, base and head counted within 0.06% of each other.

Leave the bench profile at the default number of codegen units.

**Why:** a downstream build uses the default unless the user's own build sets one, so a bench at one codegen unit would count code that users do not run.

### Add a feature arm only when a feature changes the code the benches run

CI runs one counted job per package, feature arm and architecture, on Linux x86_64 and aarch64.
The arms are listed in `feature_arms_for` in [`xtask/src/ci/classify.rs`](repo:xtask/src/ci/classify.rs).
Add an arm only when a build with the feature changes the code the benches execute.
The change can come from the library or from the bench rig.
For example, spate-json's `simd` arm turns on `simd-json`, and its rig then calls `with_simd_json` for every case but the two that keep `serde_json`.

**Why:** each arm adds a pair of builds and valgrind runs on each architecture.

A test under `cargo xtask tidy self-test` checks that every arm names a feature its package declares.

### Compare two toolchains

A pull request's two legs run under one toolchain, so a compiler that generates more instructions moves both legs and the delta reads zero.
The weekly workflow measures that case: it counts one commit of `main` under stable and then under beta, on x86_64 and aarch64.
When a count crosses a threshold, the run files an issue with the rows that crossed it.
It gates nothing.
A leg that fails to build or run files an issue of its own.

**Why beta:** it becomes stable within six weeks, which leaves time to report a rise to rust-lang/rust before the release.

Run the same comparison by hand on one crate, with both toolchains installed:

```sh
GUNGRAUN_SAVE_BASELINE=base cargo +stable xtask bench gungraun --run spate-core
GUNGRAUN_BASELINE=base cargo +beta xtask bench gungraun --run spate-core
```

Then run the case that moved [at one codegen unit](#rerun-a-moved-case-at-one-codegen-unit) under both toolchains.
A rise that goes away there came from how rustc divided the crate.
A rise that stays is a change in the code the compiler generates.

The comparison sees one step, from stable to beta.
It does not show a rise that builds up below the threshold over several releases.
It also misses a rise that first appears in a point release, and one that both toolchains already have.

## Run the allocation snapshots

The command `cargo xtask bench alloc` runs each `benches/<name>_alloc.rs` target in the release profile, once per feature arm.
It builds them on the stable release pinned in [`toolchains/stable/`](repo:toolchains/stable/).
It compares each target's output with `benches/alloc/<name>_alloc.<arm>.<arch>.tsv`, and any difference fails CI.
The `--bless` flag rewrites the files for the host's architecture.
The command runs on Linux x86_64 and aarch64 only, and refuses any other host.

Each figure is defined in [`spate_test_support::alloc`](repo:test-support/src/alloc.rs).
The figures leave out allocations that C code makes through `malloc`, as libzstd and librdkafka do.
They also leave out what a case allocates on any thread other than the one that runs it.
The counted tier's DHAT rows include C allocations made on the case's own thread.
They leave out other threads too, because gungraun keeps an allocation only when the benchmark function is on its stack.

### Accept a count that moved

A failing run uploads the files it would have written, as the `alloc-snapshots-<arch>` artifact.
To accept a change that moves a count, commit those files from both architectures to its pull request.
Do the same for a dependency or toolchain bump.

Dependabot stops rebasing a pull request once someone else pushes to it.
A bump that needed new files is rebased by hand from then on.

### Add a snapshot

Name the file `benches/<name>_alloc.rs`, declare it as a `[[bench]]` with `harness = false`, and call `spate_test_support::alloc::main_with` from its `main`.
The command finds it by that name.
Run each case's work on the thread that calls it, because only that thread's allocations are counted.
Leave out a case in which a clock read decides whether the pass allocates, such as a pass through a rate-limited warning.
A case can keep a clock read that only feeds a measurement, such as a poll-duration histogram, because that read cannot move a count.

## Run the wall-clock tier

The wall-clock tier is the `spate-bench` harness in [`bench/`](repo:bench/README.md), plus `*_wall.rs` targets in the crates and in `bench/pipeline/`.
It stores nothing and gates nothing.
A wall-clock number answers whether a change moved the time, on a machine you control.
CI's weekly workflow runs the same comparison, `main` against the `main` of a week earlier, on two hosted runners.
One runs `bench/pipeline/`, and the other runs every other target.
Each writes its report to its job summary.

```sh
cargo xtask bench list                                    # every case, with its flags
cargo xtask bench ab --ref main --replicates 20           # this tree against a reference
cargo xtask bench ab --ref main --package spate-avro      # only one crate's targets
cargo xtask bench arms --head-features spate-json/simd-json    # two feature arms of this tree
```

The `--package` flag narrows the build as well as the report.
Use it while you write or debug one crate's cases, and leave it off for the run a change is accepted on.

### Add a wall-clock bench

Name the file `benches/<name>_wall.rs`, and declare it as a `[[bench]]` with `harness = false`.
Without the stanza, cargo builds the target under libtest, which rejects the harness's arguments.
To check a new target, run `cargo xtask bench list --package <crate>`.
That command builds the crate's targets and asks each one for its cases, so the driver names the stanza to add when it is missing.
A `bench ab` run does not show the error for a target that only your tree declares, because it builds only the targets both trees declare.

Put a bench that runs a pipeline through more than one connector crate in [`bench/pipeline/`](repo:bench/pipeline/Cargo.toml).
**Why:** it belongs to none of the crates it runs.

The recorder of the recovery runs is the exception.
It sits in [`crates/spate/benches/`](repo:crates/spate/benches/recovery_runs.rs), beside the end-to-end harness it starts its servers with.

### Interleave the arms you measure by hand

Run every arm once per repetition, and throw the first pass away.

**Why:** a drift over the run otherwise lands on whichever arm goes last.
The first repetition also hands one arm the cold-start cost.
That cost was large enough here to decide which arm looked faster.

Report an interval and the repetition count beside the value, so a reader can tell a difference from a spread.
Both `cargo xtask bench ab` and `cargo xtask bench arms` do all of this.

### Use `bench ab` for a tree and `bench arms` for features

The `ab` command varies the tree.
It builds and measures the targets both trees declare, and its report names the others.

For each workspace package a target links on both legs, `ab` then compares the features cargo compiled.
When both trees declare a feature and only one leg compiled it, `ab` leaves out the target.
When that covers every target, `ab` refuses the run.
When a target links a package on one leg only, `ab` still compares the target.
The report does not name the features of that package that both trees declare.

The `arms` command varies the Cargo features and holds the tree still.
It builds each arm into a directory of its own.

Two legs measured apart and joined with `cargo xtask bench compare` are no substitute for either.

**Why:** a lone leg calibrates its own iteration count, so two legs can settle on two different counts for one case.
Every such case is dropped.
Nothing interleaves the two legs either.

## Record the recovery runs

The [Delivery guarantees](../user/02-concepts/02-delivery-guarantees.mdx#shutdown-and-crashes) page charts three recorded runs: an outage of the destination, a kill, and a stop.
One command records them again and rewrites `website/src/data/recovery/`:

```sh
cargo xtask bench recovery
```

After a change to how the pipeline pauses, commits, drains or starts, record them again.
Commit the change first, because the recorder refuses uncommitted changes to the engine, the example or their dependencies.
Run nothing else on the machine meanwhile.
Record from `main`, or from a branch that leaves the engine and the example as they are on `main`.

**Why:** the recording names the last commit that changed them, and a squash merge drops a branch's own commits.

The recorder exits non-zero when a record never reaches the table, and leaves the committed recordings as they were.
Treat that as a delivery bug: keep the recording it names, and file it.

## Run the thread check

The thread check runs one build of a pipeline at 8 threads and at 16, and fails when the 16-thread runs contend on glibc's allocator.
No other tier sees that contention.
Valgrind runs one thread at a time, and the allocation snapshots count one thread's allocations.
Wall time on a 4-CPU machine did not separate a build that contends from one that does not.

```sh
cargo xtask bench threads                     # judge the build
cargo xtask bench threads --advisory          # report a failed gate, exit 0
```

The thread-check target [`bench/threads/benches/arena_threads.rs`](repo:bench/threads/benches/arena_threads.rs) starts a Kafka broker in a container.
It produces 200,000 messages of the benchmark's sensor workload over 32 partitions.
The pipeline reads them from Kafka and runs Avro decoding, a `flat_map` into rows and the ClickHouse Native encoder.
Its sink counts what it is handed and drops it.
The driver runs one warm-up pair and then three measured pairs at 8 and 16 threads.
It alternates which count runs first.

Each run reports four figures, and the driver judges two of them:

| Figure | Gate | Healthy build | Build that contends |
| --- | --- | --- | --- |
| Foreign free share, each 16-thread run | At most 16% | 6.96% to 6.97% | 29.97% to 58.32% |
| Foreign growth share, each 16-thread run | None, reported | 9.54% to 9.60% | 24.75% to 54.48% |
| Voluntary context switches per million rows, 16 threads over 8 | At most 1.5 | 1.27 to 1.30 | 1.33 to 1.58 |
| System time per million rows, 16 threads over 8 | None, reported | 1.00 to 1.14 | 1.02 to 1.17 |

The figures were measured on `ubuntu-24.04` (x86_64, 4 CPUs, glibc 2.39).
The shares come from one run of the check for each build, and the two ratios from four.
The build that contends keys the ClickHouse LowCardinality dictionary with a `hashbrown::HashTable`, the change [#2083](https://github.com/spate-etl/spate/pull/2083) made and [#2782](https://github.com/spate-etl/spate/pull/2782) reverted.

The foreign free share covers the frees too large for glibc's per-thread cache, each of which takes an arena lock.
It is the share of those frees where another thread's arena owns the block.
The foreign growth share is the same figure for the `realloc` calls that glibc serves under an arena lock.
[`spate_test_support::arena`](repo:test-support/src/arena.rs) reads both from glibc's chunk headers.

**Why the growth share is not gated:** a build that grows fewer blocks reads a higher share from the same number of foreign growths.
Reading an Avro array's length before its `Vec` is allocated removed 95% of this pipeline's growths, and a healthy build then read 9.6%.

**What the check does not show:** since that change, the `hashbrown` encoder no longer contends in this pipeline.
The contending figures come from a build without it.

One run over the bound fails the gate.
The switch ratio failed one of the four runs that contend, so the foreign free share is the gate that catches the regression.
System time overlapped between the two builds, so it stays ungated.
Pass `--system-bound` to gate it on a machine where it separates.

**Why 16 threads:** at 8, a healthy build often has one thread with blocks in another arena.
That raises the foreign free share to about 18%, and costs nothing measurable.
The contention comes from many threads in one arena.
The runs at 16 threads all showed it, on 4 and 11 CPUs and on glibc 2.39 and 2.41.

**Why 16%:** the bound sits between one thread with blocks in another arena and two.
From a healthy 7.0%, one such thread of 16 works out at about 12.8% and two at about 18.6%.
These two figures are calculated.
No recorded run had exactly one.

**Why glibc only:** the probe reads glibc's own heap layout.
The target refuses to run anywhere else, and refuses a `GLIBC_TUNABLES` setting that moves a bound the probe relies on.
It exits 5 then, and the driver reports that the probe could not read the process.

[`spate_bench::threads`](repo:bench/src/threads.rs) states the protocol a target follows and every exit code.

### When CI runs it

[`threads.yml`](repo:.github/workflows/threads.yml) runs the check on `ubuntu-24.04`, which the bounds were measured on.
`perf.yml` calls it with `--advisory` on a pull request when the counted tier flagged a regression.
A failed gate there is written to the job summary and passes, and a check that cannot judge the build fails the job.
`weekly.yml` calls it on `main` without `--advisory`, so a failed gate files the weekly issue.
A run takes 10 to 15 minutes.

## Measure a ClickHouse sink at cluster scale

If a change touches what a ClickHouse sink asks its replicas, run the scale bench before and after it.
That covers `connect`, the readiness probe, and the placement re-read of a `distributed` block.
The bench reports what each costs the sink's process at 10, 100 and 1000 replicas, with one replica per shard.
With three replicas per shard it runs at 12, 102 and 1002, because the shard count rounds up.

```sh
cargo bench -p spate-clickhouse --bench replicas_scale --locked
cargo bench -p spate-clickhouse --bench replicas_scale --locked -- --replicas 1000 --delay-ms 40 --phase probe,re-read
```

Each flag takes a comma list and narrows the sweep: `--replicas`, `--per-shard`, `--delay-ms` and `--phase`.

Each cell of the sweep starts a fake cluster in a child process.
It has one loopback listener per replica and one for the block's endpoint.
The cluster answers the sink's queries as a ClickHouse server does, and counts what each listener is asked.
The server's threads and memory belong to the child, so every figure in the table is the sink's.

The sink runs five phases once each, back to back:

- `connect` reads every replica's schema, then sends each the settings check, then reads each replica's cluster listing, up to 32 replicas at a time in each step.
- `probe` asks every replica `SELECT 1`, up to 32 at a time.
- `re-read` asks the endpoint, then every replica's listing, up to 32 at a time.
- `short` is a re-read where the endpoint lists one shard fewer than the store, so each replica is asked how many shards it lists, up to 32 at a time.
- `failing` is a re-read where the endpoint answers `503`, so each replica is asked for its own listing, up to 32 at a time.

The probe and each re-read run under `CHECK_TIMEOUT`, as a pipeline runs them.
The bench probes one sink.
A pipeline probes its sinks at the same time, so a pipeline with `n` sinks holds up to `32 × n` probe requests in flight.

A re-read that takes longer than 30 seconds ends as it would in production, and the outcome column shows its error.
A probe that takes longer than 30 seconds shows `Bound`, even when every shard had a replica that answered in time.
If every shard had an answer by then, a pipeline reads the sink as ready.
Nothing bounds `connect` as a whole, so it runs to its end however long that takes.

| Column | What it shows |
| --- | --- |
| `wall ms` | One run's elapsed time. Read it as a shape across 10, 100 and 1000, because a shared machine adds noise. |
| `cpu ms` | The process's CPU time, user and system |
| `threads` | The most threads alive at once, above the count before the phase, sampled every millisecond |
| `heap MiB` | The most live heap, above the figure before the phase, counted at every allocation |
| `resident MiB` | The most resident memory, above the figure before the phase, sampled every millisecond |
| `in flight` | The most requests the replicas held at once |
| `endpoint requests`, `replica requests (listings)` | What the server was asked, with the cluster listings among the replica requests |
| `connections` | The TCP connections every listener accepted |

The `--delay-ms` value holds every answer, for the time the network and the server would take.
The default sweep runs 0 and 40.
The listeners are on loopback and speak plain HTTP, so TCP connect round trips and TLS handshakes are not in the figures.

[`tests/replicas_scale.rs`](repo:crates/spate-clickhouse/tests/replicas_scale.rs) runs every phase against a cluster of two shards with two replicas each, in the crate's test suite.
It pins what each listener is asked in each phase.
A change to what the sink asks fails it, so update the test's counts in the same pull request.

## Measure a change to the per-record path

Read both figures an allocation snapshot reports: allocator calls and requested bytes.
They move independently.
One buffer that grows by doubling can request more bytes than many small allocations of exact size, so a change that cuts the calls can still raise the bytes.

Read the counted tier as well.
It shows the instructions a change adds, such as a second pass over bytes it no longer copies.
Its DHAT rows also see the allocations the snapshots leave out.

If the cost of a shape scales with a count, give that shape a case of its own, such as records with and without headers.
A regression in one shape is then not averaged away by the others.

## Land the benchmark before the change

Land a bench, and any seam it needs, in a pull request before the change it measures.

**Why:** the change's pull request then shows the counts moving against a committed baseline.

A bench reaches code outside the public API through a seam behind the crate's `testing` feature.
[Put test-only access behind `testing`](06-connector-crate.md#put-test-only-access-behind-testing) gives the rules a seam follows.

## Related

- [Adding a connector crate](06-connector-crate.md) — the `testing` feature and the bench targets a connector adds.
- [`bench/README.md`](repo:bench/README.md) — the wall-clock harness in full.
- [Spate invariants](11-invariants.md) — INV-8 and the other properties the hot path holds to.
