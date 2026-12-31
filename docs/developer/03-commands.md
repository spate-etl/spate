---
description: "The working loop, what cargo xtask ci runs and what CI adds, the test profiles, the container suites, the mutants run, and how CI picks what to run."
---

# Commands and CI

Each command has a `--help` of its own, and `cargo xtask --help` lists them all.

## The working loop

Run these after each edit, narrowest first:

```sh
cargo xtask clippy
cargo nextest run -p spate-object-store --all-features --locked   # the crate you touched
cargo xtask ci --since
cargo xtask mutants --since origin/main
```

The first two answer fastest for the crate you are changing.
Run the last two before you push.
A pull request must pass `cargo xtask ci` with no argument.

### What `ci --since` covers

With `--since [REF]`, the command reads the diff from the merge base of REF and `HEAD`, where REF defaults to `origin/main`.
The diff holds commits, staged and unstaged edits, and untracked files.
It selects each crate the diff changes and every package that depends on that crate, over normal and dev edges.

On that set it runs clippy, the tests, doctests, rustdoc and the feature matrix.
It checks formatting across the whole workspace.
It runs the loom models when `spate-core` is in the set.
When the set holds any package, it runs `cargo xtask public-deps`, which reads every publishable library crate.
It runs every `tidy` member and the changelog check whatever the set holds.

It skips the type check, `cargo deny`, the fuzz harness and the packages outside the set.
CI still runs all of them.

A diff runs the full `ci` when it touches a manifest, `Cargo.lock`, or any file under `xtask/`, `bench/`, `fuzz/` or `scripts/`.
With a few exceptions, any other file outside `crates/` has the same effect.
The exceptions are Markdown, `docs/`, `website/`, and a few files that reach no Rust job, such as `.gitignore`, `LICENSE`, `.nvmrc` and the issue templates under `.github/`.
If git cannot produce the diff, the full `ci` runs too.
A change to the root `README.md` selects `spate`, which compiles it as a doctest.

### What a clippy failure lists

`cargo xtask clippy` keeps going after a warning, so one run lists the warnings of the whole workspace and then fails.
A compile error or a lint at `deny` stops the crates that depend on the failed one, and their lints are missing from that run.

## Verify every gate by its exit code

Check a command's exit code, never the last lines of its output.

**Why:** a pipeline such as `cargo test | tail` exits with the status of its last command, and pipelines like it hid failures in this repository.
No `xtask` command contains a pipe.

## What `cargo xtask ci` runs

It runs these in order, and stops at the first failure:

1. Formatting and clippy
2. The type check
3. The loom models
4. The test suite
5. Doctests
6. Rustdoc
7. The 0.x dependency types in public APIs
8. The feature matrix
9. `cargo deny`
10. Every `tidy` member, then the changelog check

The test suite runs under nextest and leaves out the container suites.
Nextest does not run doctests, so `cargo xtask doctest` runs them.

Rustdoc runs as `cargo xtask doc`, with warnings denied, so a broken intra-doc link fails the build.
It does not reach bench support modules, because `cargo doc` never builds them.
One run lists the lints of every crate that compiles, and then fails.

The `cargo xtask public-deps` command holds [INV-6](11-invariants.md#inv-6) on 0.x dependency types.
It fails when `spate-core`'s public API names a 0.x crate, or when a public trait bound in any publishable library crate does.
The exemptions are the `EXEMPT` list in [`public_deps.rs`](repo:xtask/src/checks/public_deps.rs).
The command also fails on an exemption that `spate-core` no longer uses.
It reads rustdoc's JSON, a format that changes between Rust releases, so it builds on the stable release pinned in [`toolchains/stable/`](repo:toolchains/stable/).

The feature matrix runs as `cargo xtask hack`.
It checks every feature alone and the feature-off combinations, type-checks every target, and runs the tests on default features.
Its checks deny warnings, so a warning that appears on one feature set alone fails the command.
To run one part, name it: `cargo xtask hack features`, `targets` or `tests`.

The `cargo deny` step fails on a license, ban or source finding.
It reports an advisory without failing.
CI fails on an advisory only when a pull request changes the dependency inputs.

The repository checks run under `cargo xtask tidy`.
Its `--list` flag names them, and `cargo xtask tidy <name>` runs one.

The `markdown` check runs `rumdl check`, so it needs `rumdl` on your `PATH`.
It fails a page under `docs/` that runs past the width `rumdl.toml` sets, and `rumdl fmt` rewraps the page.
Under `docs/developer/` each sentence sits on a line of its own, and `rumdl fmt` splits a line that holds two.

## What CI runs beyond it

CI runs the same commands for lint, the type check, doctests, the public API dependencies, the feature matrix, licenses and every `tidy` member.
Its other jobs run commands of their own, so a green `cargo xtask ci` on your machine does not mean CI will pass.

| Job | What it runs |
| --- | --- |
| `Test and coverage` | The suite under `cargo llvm-cov` on Linux x86_64 |
| `Test (arm64)`, `Test (macOS)` | The suite on Linux arm64, and on macOS when a build input changes |
| `Rustdoc as docs.rs builds it` | Rustdoc per crate on the latest nightly, as docs.rs builds it |
| `Miri over unsafe code` | The lib tests that enter an `unsafe` block, under Miri on nightly |
| `Check (MSRV)` | The type check on the declared minimum Rust version |
| `Allocation assertions`, `Allocation snapshots` | The per-record allocation tests and the committed counts |
| `Container suites (<suite>, <arch>)`, `ClickHouse <lane>`, `S3 <lane>`, `Kafka <lane>` | The container suites the change can reach |
| `Instruction counts` | The counted benches the change can reach |
| `Semver` | `cargo semver-checks` on the crates whose public API the change can move |
| `Declared version floors build` | The type check with each direct dependency at its lowest declared version, when a manifest changes |
| `Fuzz targets build`, `Build site` | The fuzz harness and the website |
| `Release dry run` | A rehearsal of the release, of about five minutes, when a pull request changes something the release runs, such as xtask's source, a release workflow or `about.toml` |
| `Example image` | `cargo xtask example-image`, when a pull request changes the example image's inputs or its dependencies |
| `Analyze (<language>)` | CodeQL's analysis, on every pull request |

[How CI differs from your machine](05-flaky-tests.md#how-ci-differs-from-your-machine) says what changes for a test on those runners.

The `Rustdoc as docs.rs builds it` job installs the latest nightly on every run, so a new nightly can fail it when the pull request changes nothing it builds.
The job's summary names the rustc it ran.

The `Semver` job runs `cargo xtask semver-checks`, which reads rustdoc's JSON as `cargo xtask public-deps` does.
It builds on the same pinned stable release, on your machine and in CI.
A new Rust release can therefore fail it only on the pull request that moves the pin.

Most Rust jobs install the latest stable, so a new Rust release can fail them on every pull request at once.
The weekly workflow gives notice of that.
It runs lint, the tests, doctests, rustdoc, the feature matrix, the loom models and the allocation assertions on beta, and files an issue when one fails.
When you add a gate of that kind to pull requests, add it to the `beta` job in `weekly.yml` too.

The jobs that build the website take their Node major from `.nvmrc`, and the runner image supplies the minor and patch versions.
A new runner image can therefore fail them when the pull request changes nothing they build.

`Mutants over the diff` runs in a workflow of its own on each pull request.
It is advisory, and `CI gate` does not wait for it.

## Commands outside `ci`

These sit outside `ci`, by cost or by what they need:

| Command | Why it is outside |
| --- | --- |
| `cargo xtask integration-test` | Needs Docker and pulls real images |
| `cargo xtask docs` | Needs Node; runs nightly and on documentation changes |
| `cargo xtask bench check` | Builds the whole tree again in the release profile |
| `cargo xtask bench counted` | Needs Linux and valgrind |
| `cargo xtask bench alloc` | Builds each snapshotted crate in the release profile; its committed counts are for Linux x86_64 and aarch64 |
| `cargo xtask bench gungraun --check` | Proves only that the benches build, not what they count |
| `cargo xtask bench ab`, `cargo xtask bench arms`, `cargo xtask bench list`, `cargo xtask bench compare` | Wall clock; never a gate |
| `cargo xtask bench threads` | Runs each thread-check target four times at 8 threads and four at 16 by default; Linux glibc only |
| `cargo xtask bench recovery` | Needs Docker and about five minutes; rewrites the recordings the site charts |
| `cargo xtask attribution` | `THIRD-PARTY.md` is regenerated at release; the nightly tier and `Release dry run` check that it still generates |
| `cargo xtask fuzz build`, `cargo xtask fuzz run` | Needs a nightly toolchain; the nightly tier fuzzes |
| `cargo xtask example-image` | Needs Docker and builds the image, several minutes cold; CI runs it on pull requests that change the image's inputs |
| `cargo xtask miri` | Needs a nightly toolchain with the `miri` and `rust-src` components; CI runs it whenever it runs the test suite |
| `cargo xtask mutants` | Runs a package's suite once per mutant; CI runs it on each pull request, advisory |
| `cargo xtask powerset` | Every combination of features; the weekly workflow runs it in shards, since one run takes longer than a job may |

## Pass `--locked`, except where cargo cannot take it

Pass `--locked` on every cargo command you run by hand, as CI does.

**Why:** without it, cargo can resolve a different dependency graph from the one CI builds, and hide a failure that CI then finds.

These commands cannot take it:

- Running `cargo hack --no-dev-deps` rewrites each `Cargo.toml` as it runs, and a locked build refuses the rewrite.
- The formatter, `cargo fmt`, resolves nothing, because it reads only `.rs` files.
- The subcommands `cargo fuzz`, `cargo semver-checks` and `cargo cyclonedx` accept no `--locked`.
- Both `cargo update` and `cargo generate-lockfile` write the lockfile on purpose.

## The test profiles

Tests run under [cargo-nextest](https://nexte.st), which runs each test in a process of its own and runs them concurrently.
A plain `cargo test --workspace` also works, and is many times slower.

The profiles live in `.config/nextest.toml`:

| Profile | Used by | Slow warning | Killed after |
| --- | --- | --- | --- |
| `default` | `cargo xtask test` and a plain `cargo nextest run` | 30 s | 120 s |
| `ci` | `Test and coverage`, `Test (arm64)`, `Test (macOS)` | 60 s | 240 s |
| `docker` | The container suites | 120 s | Never |
| `mutants` | cargo-mutants | 30 s | 120 s |

`cargo xtask miri` runs nextest under Miri, and nextest then uses a `default-miri` profile with the `default` profile's limits.

No profile retries a failed test.

The `docker` profile never kills a test.

**Why:** a cold image pull can take longer than any limit worth setting.
A killed test reports as a timeout, which looks the same as a hang.

The `mutants` profile stops at the first failing test, because one failure decides a mutant.
The other profiles run every test after one fails.
The `ci` and `docker` profiles write a JUnit report to `junit.xml`.

## Run the container suites

The container suites need Docker.
Their tests are marked `#[ignore]`, so a normal run skips them.
Run them with `cargo xtask integration-test`.
If Docker does not hold the image of a service's selected lane, the command pulls it.
It then runs the suites under the `docker` profile.

A suite that boots a real server runs it at a pinned version.
A `SPATE_<SERVICE>_LANE` variable selects the lane:

```sh
SPATE_CLICKHOUSE_LANE=stable cargo xtask integration-test
```

When the selected S3 store declares no notifications, the command leaves out the notification suite.
When it declares no throttling, the command leaves out the throttling suite.
When the selected Kafka broker is not the primary one, it leaves out the suites that run only on the primary broker.
See [`ci/README.md`](repo:ci/README.md) for the services, their lanes and what CI runs of each.

The `e2e_examples` suite in `spate` runs each example that has no `test = true` in its stanza, as the shipped binary against real servers.
If an example has no stop condition, the suite stops it with `SIGTERM` and requires it to exit 0 within the drain deadline.
It takes minutes and reports nightly, so the `docker` profile's `default-filter` leaves it out of every other run.
Select it by name:

```sh
cargo nextest run --profile docker -p spate --all-features --locked \
  --run-ignored ignored-only -E 'binary(e2e_examples)' \
  --ignore-default-filter --test-threads 1
```

Keep `--all-features` in the command.
The suite builds each example it runs with `--all-features`, so a narrower feature set makes the first test compile the examples again.
That includes OpenSSL for `spate-kafka/tls`.

## Run the mutants

The command `cargo xtask mutants --since REF` runs cargo-mutants over the diff from the merge base of REF and `HEAD` to your working tree.
REF defaults to `origin/main`.
The command takes its settings from `.cargo/mutants.toml`, and the tests run under the `mutants` profile.

The diff leaves out untracked files, so commit a new file before the run.
A renamed file brings only its edited lines.

The command exits 2 when a mutant survives.
The container suites do not run under it, so a mutant that only they would catch reports as missed.
Mutate that guard by hand and run its container suite.

The `--budget MINUTES` flag stops cargo-mutants after that many minutes, and the command exits non-zero.
The summary then lists the survivors and timeouts among the mutants it tested, and names each mutant it did not reach.

CI runs the command on each pull request with a budget below the job's timeout.
It caps the writable memory of each process the run starts, so a mutant that allocates in an endless loop fails its test.

## How CI picks what to run

CI's `Detect changes` job reads the paths a pull request changed, and selects the jobs and suites those paths can reach.

- **Container suites.**
  A change to a crate selects the container suites of that crate and of every crate that depends on it, over normal and dev edges.
  The `spate-kafka` suites run in a job of their own, and the other selected suites share a second job.
- **Counted benches.**
  The same closure selects the crates that own a counted bench.
  A change to the root `Cargo.toml`, which holds the build profiles, selects every one.
- **Semver.**
  A change to a crate checks the published crates that depend on it over normal edges, because a dev-dependency reaches no public signature.
  A connector change checks that connector and `spate`, and a `spate-core` change checks every published crate.
  A change to the pinned stable release also checks every published crate.
- **macOS tests.**
  A pull request runs them when a build input changes, and every merge-queue entry that builds runs them.

The tests of xtask itself run under `cargo xtask tidy self-test`, and check each classifier against the crate graph.

## Related

- [Writing a test](04-writing-a-test.md) — the harnesses and tools these commands run.
- [Tests that do not flake](05-flaky-tests.md) — what a test needs to pass on every CI runner.
- [`ci/README.md`](repo:ci/README.md) — the pinned services and their lanes.
