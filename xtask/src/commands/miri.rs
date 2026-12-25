//! Runs the lib tests that enter an `unsafe` block under Miri, which reports
//! an out-of-bounds access or an invalid pointer that leaves the output intact.

use std::path::Path;

use crate::run::{self, Outcome, Step};

/// One package's lib tests to run under Miri.
struct Row {
    package: &'static str,
    /// A nextest filterset.
    filter: &'static str,
    /// The target Miri interprets, or the host when `None`.
    target: Option<&'static str>,
    /// Added to `RUSTFLAGS`.
    rustflags: &'static str,
}

impl Row {
    /// A row for code that is the same on every target.
    const fn new(package: &'static str, filter: &'static str) -> Self {
        Self {
            package,
            filter,
            target: None,
            rustflags: "",
        }
    }

    /// The package, with the target when the row names one.
    fn label(&self) -> String {
        match self.target {
            Some(target) => format!("{} ({target})", self.package),
            None => self.package.to_owned(),
        }
    }
}

/// The lib tests that enter an `unsafe` block.
///
/// A row names a target when its `unsafe` code is for one architecture, so
/// that every host checks it. It sets a target feature when the code runs only
/// where the CPU has it: Miri detects the features enabled at compile time and
/// no others.
///
/// An `unsafe` block that a lib test can enter without a foreign call gets a
/// row here. spate-kafka has none: every `unsafe` block it ships, or that its
/// lib tests enter, needs librdkafka, and Miri cannot run a foreign call. The
/// spate-bench row leaves out its `libc` calls for the same reason.
/// spate-test-support's `arena` module has no row: it reads glibc's chunk
/// header and heap, which Miri's allocator does not lay out.
const TARGETS: &[Row] = &[
    Row::new("spate-clickhouse", "test(/^native::leaf::/)"),
    // The SSE2 and AVX2 blocks.
    Row {
        target: Some("x86_64-unknown-linux-gnu"),
        rustflags: "-C target-feature=+avx2",
        ..Row::new("spate-csv", "test(/^scan::block::/)")
    },
    // The NEON block.
    Row {
        target: Some("aarch64-unknown-linux-gnu"),
        ..Row::new("spate-csv", "test(/^scan::block::/)")
    },
    Row::new("spate-test-support", "test(/^alloc::/)"),
    Row::new("spate-bench", "test(/^alloc::/)"),
];

/// Appended to any `MIRIFLAGS` already set. Miri then also reports a pointer
/// made from an integer, which has no provenance.
const FLAGS: &str = "-Zmiri-strict-provenance";

pub(crate) fn run(root: &Path, explain: bool, nightly: &str) -> Outcome {
    let toolchain = format!("+{nightly}");
    run::require(
        root,
        explain,
        &Step::new("cargo", [toolchain.as_str(), "miri", "--version"]),
        &format!("Miri on {nightly} (rustup component add --toolchain {nightly} miri rust-src)"),
    )?;

    let miriflags = std::env::var("MIRIFLAGS").unwrap_or_default();
    let rustflags = std::env::var("RUSTFLAGS").unwrap_or_default();
    let rows: Vec<_> = TARGETS
        .iter()
        .map(|row| {
            let step = test_step(&toolchain, row, &miriflags, &rustflags);
            (row.label(), step)
        })
        .collect();
    if explain {
        for (_, step) in &rows {
            println!("{}", step.display());
        }
        return Ok(());
    }

    let failed = run_rows(&rows, |step| run::run(root, false, step).is_ok());
    run::tally(
        TARGETS.len(),
        failed,
        "row(s)",
        "no row is listed; this run checked nothing",
    )?;
    println!("miri: {} row(s) passed under Miri.", TARGETS.len());
    Ok(())
}

/// Runs each row's step through `passes`, names each row that fails, and
/// returns how many failed.
fn run_rows(rows: &[(String, Step<'_>)], mut passes: impl FnMut(&Step<'_>) -> bool) -> usize {
    let mut failed = 0;
    for (label, step) in rows {
        println!("miri: {label}");
        if !passes(step) {
            println!("::error::Miri failed for {label}");
            failed += 1;
        }
    }
    failed
}

/// One row's filtered lib tests under Miri, with the environment's
/// `MIRIFLAGS` and `RUSTFLAGS` carried through.
///
/// `--no-tests fail` is nextest's default, and stated so that `NEXTEST_NO_TESTS`
/// in the environment cannot pass a row whose filter matches nothing.
fn test_step(toolchain: &str, row: &Row, miriflags: &str, rustflags: &str) -> Step<'static> {
    let mut step = Step::new("cargo", [toolchain])
        .args(["miri", "nextest", "run", "-p", row.package])
        .args(["--lib", "--locked"])
        .env("MIRIFLAGS", run::join_flags(miriflags, FLAGS));
    if let Some(target) = row.target {
        step = step.args(["--target", target]);
    }
    if !row.rustflags.is_empty() {
        step = step.env("RUSTFLAGS", run::join_flags(rustflags, row.rustflags));
    }
    step.args(["--no-tests", "fail", "-E", row.filter])
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: Row = Row::new("a", "test(/^m::/)");
    const TARGETED: Row = Row {
        target: Some("t"),
        rustflags: "-C target-feature=+f",
        ..PLAIN
    };

    fn labelled(package: &'static str) -> (String, Step<'static>) {
        let row = Row::new(package, "test(/^m::/)");
        (row.label(), test_step("+nightly", &row, "", ""))
    }

    #[test]
    fn a_row_runs_its_filtered_lib_tests_under_miri() {
        let step = test_step("+nightly", &PLAIN, "", "-C debuginfo=0");
        assert_eq!(
            step.display(),
            concat!(
                r#"MIRIFLAGS="-Zmiri-strict-provenance" "#,
                "cargo +nightly miri nextest run -p a --lib --locked ",
                "--no-tests fail -E 'test(/^m::/)'"
            )
        );
    }

    #[test]
    fn a_row_s_target_and_flags_reach_the_run() {
        let step = test_step("+nightly", &TARGETED, "", "");
        assert_eq!(
            step.display(),
            concat!(
                r#"MIRIFLAGS="-Zmiri-strict-provenance" "#,
                r#"RUSTFLAGS="-C target-feature=+f" "#,
                "cargo +nightly miri nextest run -p a --lib --locked --target t ",
                "--no-tests fail -E 'test(/^m::/)'"
            )
        );
    }

    /// `RUSTFLAGS` already in the environment reaches the run, ahead of the
    /// row's own.
    #[test]
    fn the_environment_s_rustflags_are_carried_through() {
        let step = test_step("+nightly", &TARGETED, "", "-C debuginfo=0");
        assert!(
            step.display()
                .contains(r#"RUSTFLAGS="-C debuginfo=0 -C target-feature=+f" "#),
            "{}",
            step.display()
        );
    }

    /// Two rows for one package are told apart by their targets.
    #[test]
    fn a_label_names_the_target_a_row_sets() {
        assert_eq!(PLAIN.label(), "a");
        assert_eq!(TARGETED.label(), "a (t)");
    }

    /// A row that lost its target would run on the host alone, and pass there
    /// without entering the block it is for.
    #[test]
    fn a_package_with_several_rows_names_a_different_target_in_each() {
        for (i, a) in TARGETS.iter().enumerate() {
            for b in &TARGETS[i + 1..] {
                if a.package == b.package {
                    assert!(
                        a.target.is_some() && b.target.is_some() && a.target != b.target,
                        "{} and {}",
                        a.label(),
                        b.label()
                    );
                }
            }
        }
    }

    /// Every row runs whatever an earlier one did, and each failure counts.
    #[test]
    fn each_failing_row_counts_and_later_rows_still_run() {
        let rows = [labelled("a"), labelled("b"), labelled("c")];
        let mut ran = Vec::new();
        let failed = run_rows(&rows, |step| {
            ran.push(step.display());
            !step.display().contains(" -p b ")
        });
        assert_eq!(failed, 1);
        assert_eq!(ran.len(), 3);
    }

    #[test]
    fn rows_that_all_pass_count_no_failure() {
        assert_eq!(run_rows(&[labelled("a")], |_| true), 0);
    }

    /// `MIRIFLAGS` already in the environment reaches the run, ahead of the
    /// flag this command adds.
    #[test]
    fn the_environment_s_miriflags_are_carried_through() {
        let step = test_step("+nightly", &PLAIN, "-Zmiri-seed=1", "");
        assert!(
            step.display()
                .starts_with(r#"MIRIFLAGS="-Zmiri-seed=1 -Zmiri-strict-provenance" "#),
            "{}",
            step.display()
        );
    }
}
