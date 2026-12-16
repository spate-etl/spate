//! The two benchmark tiers: instruction counts under valgrind, and wall clock.

use std::path::Path;

use clap::Subcommand;

use crate::checks::{alloc_snapshot, collected_region, gungraun, perf_report};
use crate::run::{self, Outcome, Step};

/// Cases carry their own flags, so the driver's `--package` repeats instead of
/// splitting a value.
#[derive(clap::Args)]
pub(crate) struct Selection {
    /// Narrow to one crate's targets; repeat for several
    #[arg(long, value_name = "CRATE")]
    package: Vec<String>,
    /// Leave out one crate's targets; repeat for several
    #[arg(long, value_name = "CRATE", conflicts_with = "package")]
    exclude: Vec<String>,
    /// Narrow to cases whose name contains this
    #[arg(long, value_name = "SUBSTR")]
    filter: Option<String>,
}

#[derive(clap::Args)]
pub(crate) struct Replication {
    #[arg(long, default_value_t = 20)]
    replicates: u32,
    #[arg(long, default_value = "table")]
    format: String,
}

#[derive(Subcommand)]
pub(crate) enum Bench {
    /// Every bench target still compiles (release profile, slow)
    Check,

    /// The counted tier: run every instruction-count bench, then guard the
    /// collected regions
    Counted,

    /// The allocation snapshots: compare each committed count (Linux x86_64
    /// and aarch64, release profile)
    Alloc {
        /// Rewrite this architecture's files from the run
        #[arg(long)]
        bless: bool,
    },

    /// The instruction-count benches alone (needs Linux, valgrind)
    Gungraun {
        /// Run the benches for these packages, or all of them when none is named
        #[arg(long, num_args = 0.., value_name = "CRATE", conflicts_with = "check")]
        run: Option<Vec<String>>,
        /// Build these packages' targets and run none
        #[arg(long, num_args = 0.., value_name = "CRATE")]
        check: Option<Vec<String>>,
        /// Cargo features to build the arm under
        #[arg(long, value_name = "FEATURES")]
        features: Option<String>,
        /// Print the benched packages as JSON
        #[arg(long)]
        pkgs_json: bool,
    },

    /// The guard rejecting a bench whose collected region measured the runtime
    Region {
        #[arg(long, value_name = "LABEL")]
        shard: Option<String>,
        #[arg(value_name = "DIR")]
        dir: Option<String>,
    },

    /// Render the counted-tier summary as a report
    Report {
        #[arg(long, value_name = "FILE")]
        regressions_out: Option<String>,
        #[arg(value_name = "ARG", trailing_var_arg = true)]
        args: Vec<String>,
    },

    /// Every wall-clock bench case, with its flags
    List {
        #[command(flatten)]
        select: Selection,
    },

    /// Compare this tree against a ref
    Ab {
        #[arg(long, default_value = "main", value_name = "REF")]
        r#ref: String,
        #[command(flatten)]
        reps: Replication,
        #[command(flatten)]
        select: Selection,
        /// Write the legs to DIR/base and DIR/head
        #[arg(long, value_name = "DIR")]
        out: Option<String>,
        /// Waive a comparability guard, by name
        #[arg(long, value_name = "FIELD")]
        allow: Vec<String>,
    },

    /// Compare two feature arms of this tree
    Arms {
        #[arg(long, default_value = "", value_name = "FEATURES")]
        base_features: String,
        #[arg(long, default_value = "", value_name = "FEATURES")]
        head_features: String,
        #[command(flatten)]
        reps: Replication,
        #[command(flatten)]
        select: Selection,
        /// Waive a comparability guard, by name
        #[arg(long, value_name = "FIELD")]
        allow: Vec<String>,
    },

    /// Run each thread-check target at a few threads and at many, and judge
    /// it (Linux glibc)
    Threads {
        /// Narrow to one crate's targets; repeat for several
        #[arg(long, value_name = "CRATE")]
        package: Vec<String>,
        /// Measured pairs of runs, after one warm-up pair
        #[arg(long, default_value_t = 3)]
        replicates: u32,
        /// Report a failed gate and exit 0; a broken check still fails
        #[arg(long)]
        advisory: bool,
        /// The largest foreign growth share a many-thread run may read
        #[arg(long, value_name = "FRACTION")]
        share_bound: Option<f64>,
        /// The largest switch ratio, many threads over few
        #[arg(long, value_name = "RATIO")]
        switch_bound: Option<f64>,
        /// Gate system time at this ratio, many threads over few
        #[arg(long, value_name = "RATIO")]
        system_bound: Option<f64>,
    },

    /// Re-render two legs that have already been measured
    Compare {
        #[arg(value_name = "BASE")]
        base: String,
        #[arg(value_name = "HEAD")]
        head: String,
        #[arg(long, default_value = "table")]
        format: String,
        /// Waive a comparability guard, by name
        #[arg(long, value_name = "FIELD")]
        allow: Vec<String>,
    },
}

pub(crate) fn dispatch(root: &Path, explain: bool, cmd: Bench) -> Outcome {
    match cmd {
        Bench::Check => run::run(
            root,
            explain,
            &Step::new(
                "cargo",
                [
                    "bench",
                    "--no-run",
                    "--workspace",
                    "--all-features",
                    "--locked",
                ],
            ),
        ),
        Bench::Counted => {
            gungraun::run(root, explain, gungraun::Mode::Run, &[], "")?;
            collected_region::check(root, explain, None, None)
        }
        Bench::Alloc { bless } => alloc_snapshot::run(root, explain, bless),
        Bench::Gungraun {
            run: pkgs,
            check,
            features,
            pkgs_json,
        } => {
            let features = features.unwrap_or_default();
            if pkgs_json {
                return gungraun::print_pkgs_json(root, explain);
            }
            if let Some(pkgs) = &check {
                return gungraun::run(root, explain, gungraun::Mode::Check, pkgs, &features);
            }
            match &pkgs {
                Some(pkgs) => gungraun::run(root, explain, gungraun::Mode::Run, pkgs, &features),
                None => gungraun::print_listing(root, explain),
            }
        }
        Bench::Region { shard, dir } => {
            collected_region::check(root, explain, shard.as_deref(), dir.as_deref())
        }
        Bench::Report {
            regressions_out,
            args,
        } => perf_report::report(explain, regressions_out.as_deref(), &args),
        Bench::List { select } => {
            let s = driver(["list", "--cases"]).args(select.flags());
            run::run(root, explain, &s)
        }
        Bench::Ab {
            r#ref,
            reps,
            select,
            out,
            allow,
        } => {
            let mut s = driver(["ab"])
                .arg(&r#ref)
                .args(reps.flags())
                .args(select.flags());
            if let Some(out) = &out {
                s = s.arg("--out").arg(out);
            }
            run::run(root, explain, &s.args(allow_flags(&allow)))
        }
        Bench::Arms {
            base_features,
            head_features,
            reps,
            select,
            allow,
        } => {
            let s = driver(["arms"])
                .args(["--base-features", &base_features])
                .args(["--head-features", &head_features])
                .args(reps.flags())
                .args(select.flags())
                .args(allow_flags(&allow));
            run::run(root, explain, &s)
        }
        Bench::Threads {
            package,
            replicates,
            advisory,
            share_bound,
            switch_bound,
            system_bound,
        } => {
            let s = driver(["threads"]).args(threads_flags(
                &package,
                replicates,
                advisory,
                [
                    ("--share-bound", share_bound),
                    ("--switch-bound", switch_bound),
                    ("--system-bound", system_bound),
                ],
            ));
            run::run(root, explain, &s)
        }
        Bench::Compare {
            base,
            head,
            format,
            allow,
        } => {
            let s = driver(["compare"])
                .args([&base, &head])
                .args(["--format", &format])
                .args(allow_flags(&allow));
            run::run(root, explain, &s)
        }
    }
}

/// The wall-clock driver, which lives behind `spate-bench`'s `driver` feature.
fn driver<'a>(sub: impl IntoIterator<Item = &'a str>) -> Step<'a> {
    Step::new(
        "cargo",
        [
            "run",
            "-p",
            "spate-bench",
            "--features",
            "driver",
            "--locked",
            "--bin",
            "bench",
            "--",
        ],
    )
    .args(sub)
}

/// The driver's `threads` flags: each package, the replicate count, the
/// advisory switch, and each bound that was given.
fn threads_flags(
    packages: &[String],
    replicates: u32,
    advisory: bool,
    bounds: [(&str, Option<f64>); 3],
) -> Vec<String> {
    let mut out = Vec::new();
    for package in packages {
        out.push("--package".to_owned());
        out.push(package.clone());
    }
    out.push("--replicates".to_owned());
    out.push(replicates.to_string());
    if advisory {
        out.push("--advisory".to_owned());
    }
    for (flag, bound) in bounds {
        if let Some(bound) = bound {
            out.push(flag.to_owned());
            out.push(bound.to_string());
        }
    }
    out
}

fn allow_flags(allow: &[String]) -> Vec<String> {
    allow
        .iter()
        .flat_map(|field| ["--allow".to_owned(), field.clone()])
        .collect()
}

impl Selection {
    fn flags(&self) -> Vec<String> {
        let mut out = Vec::new();
        for p in &self.package {
            out.push("--package".to_owned());
            out.push(p.clone());
        }
        for p in &self.exclude {
            out.push("--exclude".to_owned());
            out.push(p.clone());
        }
        if let Some(f) = &self.filter {
            out.push("--filter".to_owned());
            out.push(f.clone());
        }
        out
    }
}

impl Replication {
    fn flags(&self) -> Vec<String> {
        vec![
            "--replicates".to_owned(),
            self.replicates.to_string(),
            "--format".to_owned(),
            self.format.clone(),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::{Selection, threads_flags};

    /// Only the bounds that were given reach the driver, so a bound left out
    /// takes the driver's default.
    #[test]
    fn threads_forwards_what_was_given() {
        assert_eq!(
            threads_flags(
                &["spate-threads-bench".to_owned()],
                3,
                true,
                [
                    ("--share-bound", Some(0.2)),
                    ("--switch-bound", None),
                    ("--system-bound", Some(1.75)),
                ],
            ),
            [
                "--package",
                "spate-threads-bench",
                "--replicates",
                "3",
                "--advisory",
                "--share-bound",
                "0.2",
                "--system-bound",
                "1.75",
            ]
        );
        assert_eq!(
            threads_flags(&[], 1, false, [("--share-bound", None); 3]),
            ["--replicates", "1"]
        );
    }

    /// Each selector reaches the driver as one flag per value, in the order
    /// given, so a dropped `--exclude` cannot pass for a run over everything.
    #[test]
    fn the_selection_reaches_the_driver_one_flag_per_value() {
        let narrowed = Selection {
            package: vec!["a".to_owned(), "b".to_owned()],
            exclude: Vec::new(),
            filter: Some("decode".to_owned()),
        };
        assert_eq!(
            narrowed.flags(),
            ["--package", "a", "--package", "b", "--filter", "decode"]
        );

        let excluded = Selection {
            package: Vec::new(),
            exclude: vec!["c".to_owned(), "d".to_owned()],
            filter: None,
        };
        assert_eq!(excluded.flags(), ["--exclude", "c", "--exclude", "d"]);
    }
}
