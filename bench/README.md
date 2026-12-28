# spate-bench

The wall-clock A/B benchmark harness for the
[Spate](https://github.com/spate-etl/spate) framework. **Not published** — it
exists inside the repository to measure it, and is `publish = false`.

Benchmarks here answer one question — *did this change move it* — by measuring
two builds against each other in one sitting, on one machine. Nothing is stored:
a comparison is produced, read, and thrown away. Nothing in that comparison is
a gate. The thread check, `cargo xtask bench threads`, is the exception: it
runs one build at 8 and 16 threads and fails when a gate does
(`spate_bench::threads`). A weekly CI job runs `cargo xtask bench ab` against
last week's `main` on two hosted runners, one for `spate-pipeline-bench` and one
for every other target, and writes each report to its job summary. The
instruction-count tier and the allocation snapshots gate a pull request, because
counting is comparable across shared machines and timing is not.

```sh
cargo xtask bench list                              # every case, with its flags
cargo xtask bench ab --ref main --replicates 20               # compare this tree against a ref
cargo xtask bench ab --ref main --filter decode         # only cases whose id contains this
cargo xtask bench ab --ref main --package spate-avro    # only that crate's targets
cargo xtask bench ab --ref main --exclude spate-pipeline-bench  # every crate's targets but that one's
cargo xtask bench arms --head-features spate-json/simd-json   # compare two feature arms
cargo xtask bench compare <base-dir> <head-dir> --format markdown
```

`--package` narrows the *build*, by exact crate name and repeatable;
`--exclude` drops one crate's targets from it the same way, and cannot be given
with `--package`; `--filter` narrows the case list within whatever was built.

`bench ab` builds the targets both trees declare, and its report names the ones
only one tree has. It then compares the features cargo compiled for the
workspace packages each target links on both legs:

- When both trees declare a feature and only one leg compiled it, the targets
  that link its package are left out and named. When that is every target, the
  run is refused. `--allow features` measures them anyway, and the report's
  header says the guard was waived.
- When only one tree declares a feature, the targets are compared and the
  header names the feature.

When a target links a package on one leg only, the target is still compared. The
report does not name the features of that package that both trees declare,
because the other leg compiled nothing to hold them against.

`--allow` takes any guard's name and repeats.

`bench ab` builds the reference in a detached worktree, builds this tree, and
interleaves the two — expect two full bench-profile builds before the first
measurement. `bench arms` is the same comparison over the other axis: one tree,
two feature sets, each arm in its own build directory. Both legs are written
under `$TMPDIR/spate-bench`, or `SPATE_BENCH_CACHE` when that is set, never
inside the repository.

Two `bench run`s and a `bench compare` are not a substitute for either. A single
leg has no partner to inherit an iteration count from, so it calibrates its own;
two of them pin two counts for the same case, and the comparator drops every
case that happens to — leaving an empty table and a non-zero exit. Nor does
anything interleave them.

Targets live at `crates/<pkg>/benches/<name>_wall.rs`. A target that runs a pipeline
through more than one connector crate belongs to none of them, and lives in
`bench/pipeline/benches/`. The recorder behind `cargo xtask bench recovery` is
the exception: it lives in `crates/spate/benches/`, beside the end-to-end harness
it runs on. `cargo xtask bench list` is
what says which exist — the case list comes from the compiled target rather than
from a manifest, which is what stops the list and the run ever disagreeing.

## Where things are written down

The crate docs are the account of how the tier works — what is measured, what
makes two legs comparable, how a difference is decided, and the rules a case has
to satisfy. Each rule sits with the code that enforces it:

```sh
cargo doc -p spate-bench --all-features --no-deps --open
```

Each bench target's own `//!` header is the account of what *that* target
measures and the traps particular to it. `benches/selftest_wall.rs` carries every
shape the case builder supports, and is what the A/A acceptance run drives:
`cargo xtask bench ab --ref HEAD --replicates 6 --package spate-bench` compares it against itself
and must flag nothing. Both narrowings are part of the claim. Without
`--package`, the run covers every `_wall` target in the workspace at a count
chosen for these four cases. A run too short for a case declines a verdict on
it and names the count that case needs.
