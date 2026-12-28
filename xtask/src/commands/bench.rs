//! The two benchmark tiers: instruction counts under valgrind, and wall clock.

use std::path::Path;

use clap::Subcommand;

use crate::checks::{alloc_snapshot, collected_region, gungraun, perf_report};
use crate::run::{self, Outcome, Step};

/// Which crates' targets a command builds. Cases carry their own flags, so
/// the driver's `--package` repeats instead of splitting a value.
#[derive(clap::Args)]
pub(crate) struct Packages {
    /// Narrow to one crate's targets; repeat for several
    #[arg(long, value_name = "CRATE")]
    package: Vec<String>,
    /// Leave out one crate's targets; repeat for several
    #[arg(long, value_name = "CRATE", conflicts_with = "package")]
    exclude: Vec<String>,
}

/// [`Packages`], and the cases within them.
#[derive(clap::Args)]
pub(crate) struct Selection {
    #[command(flatten)]
    packages: Packages,
    /// Narrow to cases whose name contains this
    #[arg(long, value_name = "SUBSTR")]
    filter: Option<String>,
}

/// What `bench threads` passes to the driver. Each value is forwarded as it
/// was typed, and the driver parses and checks it, so a bound is refused in
/// one place.
#[derive(clap::Args)]
pub(crate) struct ThreadsOptions {
    #[command(flatten)]
    packages: Packages,
    /// Measured pairs of runs, after one warm-up pair
    #[arg(long, value_name = "N")]
    replicates: Option<String>,
    /// Report a failed gate and exit 0; a broken check still fails
    #[arg(long)]
    advisory: bool,
    /// The largest foreign growth share a many-thread run may read
    #[arg(long, value_name = "FRACTION")]
    share_bound: Option<String>,
    /// The largest switch ratio, many threads over few
    #[arg(long, value_name = "RATIO")]
    switch_bound: Option<String>,
    /// Gate system time at this ratio, many threads over few
    #[arg(long, value_name = "RATIO")]
    system_bound: Option<String>,
    /// Cargo features to build the targets with
    #[arg(long, value_name = "FEATURES")]
    features: Option<String>,
    /// Build the targets with every feature
    #[arg(long)]
    all_features: bool,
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
        #[command(flatten)]
        options: perf_report::Options,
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
        #[command(flatten)]
        options: ThreadsOptions,
    },

    /// Record the outage, kill and stop runs the documentation site charts
    /// (about five minutes; needs Docker)
    Recovery,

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
        Bench::Report { options, args } => perf_report::report(explain, &options, &args),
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
        Bench::Threads { options } => {
            let s = driver(["threads"]).args(options.flags());
            run::run(root, explain, &s)
        }
        Bench::Recovery => run::run(root, explain, &recovery(root)),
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

/// The recorder of the runs the site charts. The path is absolute because
/// cargo starts a bench in its package's directory.
fn recovery(root: &Path) -> Step<'static> {
    Step::new(
        "cargo",
        [
            "bench",
            "-p",
            "spate",
            "--bench",
            "recovery_runs",
            "--features",
            "kafka,clickhouse,avro",
            "--locked",
            "--",
            "--out",
        ],
    )
    .arg(root.join("website/src/data/recovery").to_string_lossy())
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

fn allow_flags(allow: &[String]) -> Vec<String> {
    allow
        .iter()
        .flat_map(|field| ["--allow".to_owned(), field.clone()])
        .collect()
}

impl Packages {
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
        out
    }
}

impl Selection {
    fn flags(&self) -> Vec<String> {
        let mut out = self.packages.flags();
        if let Some(f) = &self.filter {
            out.push("--filter".to_owned());
            out.push(f.clone());
        }
        out
    }
}

impl ThreadsOptions {
    /// Each flag that was given, in the driver's spelling. One left out takes
    /// the driver's default.
    fn flags(&self) -> Vec<String> {
        let mut out = self.packages.flags();
        let valued = [
            ("--replicates", &self.replicates),
            ("--share-bound", &self.share_bound),
            ("--switch-bound", &self.switch_bound),
            ("--system-bound", &self.system_bound),
            ("--features", &self.features),
        ];
        for (flag, value) in valued {
            if let Some(value) = value {
                out.push(flag.to_owned());
                out.push(value.clone());
            }
        }
        for (flag, set) in [
            ("--advisory", self.advisory),
            ("--all-features", self.all_features),
        ] {
            if set {
                out.push(flag.to_owned());
            }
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
    use std::path::Path;

    use super::{Packages, Selection, ThreadsOptions, recovery};

    /// The site imports the recordings from this directory, and a bench starts
    /// in its package's directory, so the path is whole.
    #[test]
    fn recovery_records_into_the_sites_data() {
        assert_eq!(
            recovery(Path::new("/repo")).display(),
            "cargo bench -p spate --bench recovery_runs --features kafka,clickhouse,avro \
             --locked -- --out /repo/website/src/data/recovery"
        );
    }

    /// Only what was given reaches the driver, as it was typed, so a value
    /// left out takes the driver's default and a bad one meets the driver's
    /// parser.
    #[test]
    fn threads_forwards_what_was_given() {
        let given = ThreadsOptions {
            packages: Packages {
                package: Vec::new(),
                exclude: vec!["spate-pipeline-bench".to_owned()],
            },
            replicates: Some("2".to_owned()),
            advisory: true,
            share_bound: Some("0.2".to_owned()),
            switch_bound: None,
            system_bound: Some("NaN".to_owned()),
            features: Some("spate-json/simd".to_owned()),
            all_features: true,
        };
        assert_eq!(
            given.flags(),
            [
                "--exclude",
                "spate-pipeline-bench",
                "--replicates",
                "2",
                "--share-bound",
                "0.2",
                "--system-bound",
                "NaN",
                "--features",
                "spate-json/simd",
                "--advisory",
                "--all-features",
            ]
        );
        let none = ThreadsOptions {
            packages: Packages {
                package: vec!["a".to_owned()],
                exclude: Vec::new(),
            },
            replicates: None,
            advisory: false,
            share_bound: None,
            switch_bound: None,
            system_bound: None,
            features: None,
            all_features: false,
        };
        assert_eq!(none.flags(), ["--package", "a"]);
    }

    #[test]
    fn the_selection_reaches_the_driver_one_flag_per_value() {
        let narrowed = Selection {
            packages: Packages {
                package: vec!["a".to_owned(), "b".to_owned()],
                exclude: Vec::new(),
            },
            filter: Some("decode".to_owned()),
        };
        assert_eq!(
            narrowed.flags(),
            ["--package", "a", "--package", "b", "--filter", "decode"]
        );

        let excluded = Selection {
            packages: Packages {
                package: Vec::new(),
                exclude: vec!["c".to_owned(), "d".to_owned()],
            },
            filter: None,
        };
        assert_eq!(excluded.flags(), ["--exclude", "c", "--exclude", "d"]);
    }
}
