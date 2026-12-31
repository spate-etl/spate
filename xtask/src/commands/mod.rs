//! The command surface: every task CI and a contributor can invoke, and the
//! dispatch that runs one.

mod bench;
mod deny;
mod doc_tables;
mod docs;
mod example_image;
mod fuzz;
mod hooks;
mod issue_form;
mod lint;
mod metric_docs;
mod miri;
mod mutants;
mod option_docs;
mod powerset;
mod step_summary;

use std::collections::BTreeSet;
use std::path::Path;

use clap::{Subcommand, ValueEnum};

use crate::checks::container_image::{
    Capability, Mode, pull_all, selected_capabilities, selected_is_primary,
};
use crate::checks::{
    adr, attribution, changelog, docsrs, public_deps, site_check, subject, sync_labels,
};
use crate::release::version::version_lt;
use crate::run::{self, Error, Outcome, Step};

pub(crate) use lint::TidyCheck;

use crate::ci::Scope;
use crate::ci::outputs::{NOTIFICATION_SUITE, THROTTLING_SUITE, primary_broker_suites};

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Everything a pull request must pass
    Ci {
        /// Run only what the diff against REF can affect (default
        /// origin/main), leaving the rest to CI. Not the pull request bar.
        #[arg(long, value_name = "REF", num_args = 0..=1, default_missing_value = "origin/main")]
        since: Option<String>,
    },

    /// Formatting and clippy together
    Lint,

    /// Format the workspace
    Fmt {
        /// Report what would change and write nothing
        #[arg(long)]
        check: bool,
    },

    /// Lint the workspace and fail on any warning, without stopping at the
    /// first
    Clippy,

    /// Type-check the workspace
    Check,

    /// Unit and integration tests, no containers
    Test,

    /// Doc tests, which nextest does not run
    Doctest,

    /// Rustdoc for every crate, listing every lint and failing on any
    Doc,

    /// No 0.x dependency type in a public API, outside INV-6's exemptions
    PublicDeps,

    /// Rustdoc as docs.rs builds it: per crate, on nightly
    Docsrs {
        #[command(flatten)]
        toolchain: fuzz::Toolchain,
    },

    /// Lib tests that enter `unsafe` code, under Miri on nightly
    Miri {
        #[command(flatten)]
        toolchain: fuzz::Toolchain,
    },

    /// Container-backed suites (needs Docker; lanes per ci/README.md)
    IntegrationTest,

    /// cargo-mutants over the diff against REF; survivors exit 2 (needs
    /// cargo-mutants; untracked files are not in the diff)
    Mutants {
        /// The base whose merge base with HEAD starts the diff
        #[arg(long, value_name = "REF", default_value = "origin/main")]
        since: String,
        /// Mutate the checkout itself, for a disposable CI runner
        #[arg(long)]
        in_place: bool,
        /// Stop cargo-mutants after this many minutes, from 1 to 1440, and
        /// summarise the mutants it tested by then
        #[arg(long, value_name = "MINUTES", value_parser = clap::value_parser!(u64).range(1..=1440))]
        budget: Option<u64>,
    },

    /// Loom concurrency models for the checkpoint and backpressure primitives
    Loom,

    /// Every feature alone, the feature-off combinations, every target, and
    /// the tests on default features; name a part to run it alone
    Hack {
        #[arg(value_enum)]
        part: Option<HackPart>,
    },

    /// Every combination of features, in shards the weekly workflow runs in
    /// parallel
    Powerset {
        #[command(subcommand)]
        cmd: powerset::Powerset,
    },

    /// Benchmarks, counted and wall-clock
    Bench {
        #[command(subcommand)]
        cmd: bench::Bench,
    },

    /// Licenses, advisories, bans, sources; `policy` or `advisories` runs one half
    Deny {
        #[arg(value_enum)]
        check: Option<deny::DenyCheck>,
        /// With `advisories`: `false` reports findings without failing
        #[arg(long, value_name = "BOOL")]
        dependency_change: Option<String>,
    },

    /// Regenerate THIRD-PARTY.md
    Attribution,

    /// Repository consistency checks; name one to run it alone
    Tidy {
        #[arg(value_enum)]
        check: Option<TidyCheck>,
        /// Print the check names and run none
        #[arg(long)]
        list: bool,
    },

    /// Decision records
    Adr {
        #[command(subcommand)]
        cmd: AdrCommand,
    },

    /// Changelog fragments
    Changelog {
        #[command(subcommand)]
        cmd: ChangelogCommand,
    },

    /// Check a commit message's subject; the commit-msg hook runs this
    CommitMsg {
        #[arg(value_name = "FILE")]
        file: std::path::PathBuf,
    },

    /// The git hooks under .githooks
    Hooks {
        #[command(subcommand)]
        cmd: HooksCommand,
    },

    /// Write an issue body laid out as the bug form
    BugReport(issue_form::BugReport),

    /// Fuzz targets
    Fuzz {
        #[command(subcommand)]
        cmd: fuzz::Fuzz,
    },

    /// Assert the built site is complete and each sitemap page is described
    SiteCheck,

    /// Write the option tables the site imports, from the config structs
    OptionDocs,

    /// Write the metric tables the site imports, from the metric declarations
    MetricDocs,

    /// The documentation site
    Docs {
        /// Serve locally with hot reload instead of building
        #[arg(long)]
        serve: bool,
    },

    /// The release sequence
    Release {
        #[command(subcommand)]
        cmd: crate::release::ReleaseCommand,
    },

    /// Decide which CI jobs a change needs
    CiChanges {
        /// Classify a NUL-separated path list instead of a diff
        #[arg(long, value_name = "FILE")]
        classify_paths: Option<String>,
    },

    /// The semver gate against the published release
    SemverChecks {
        #[arg(long, conflicts_with = "cache_key")]
        against_registry: bool,
        #[arg(long, value_name = "LIST", requires = "against_registry")]
        packages: Option<String>,
        #[arg(long)]
        cache_key: bool,
    },

    /// The digest-pinned container image for a lane
    ContainerImage(ImageArgs),

    /// Build the example image and start it, failing when the binary cannot load
    ExampleImage,

    /// Apply .github/labels.yml to the repository
    SyncLabels {
        #[arg(long)]
        dry_run: bool,
        #[arg(long, value_name = "OWNER/NAME")]
        repo: Option<String>,
    },
}

/// Which lane to resolve, and what to do with it.
#[derive(clap::Args)]
pub(crate) struct ImageArgs {
    #[arg(long, group = "mode")]
    r#ref: bool,
    #[arg(long, group = "mode")]
    pull: bool,
    #[arg(long, group = "mode")]
    pull_all: bool,
    #[arg(long, value_name = "SERVICE", group = "mode")]
    extra_lanes: Option<String>,
    /// Print the lane a service's suites run against
    #[arg(long, value_name = "SERVICE", group = "mode")]
    selected_lane: Option<String>,
    /// The service the mode applies to, and optionally the lane
    #[arg(value_name = "SERVICE")]
    service: Option<String>,
    #[arg(value_name = "LANE")]
    lane: Option<String>,
}

#[derive(Subcommand)]
pub(crate) enum AdrCommand {
    /// Scaffold the next record
    New {
        #[arg(value_name = "SLUG")]
        slug: String,
    },
}

#[derive(Subcommand)]
pub(crate) enum ChangelogCommand {
    /// Scaffold a fragment
    New {
        #[arg(value_name = "TYPE")]
        kind: String,
        #[arg(value_name = "SLUG")]
        slug: String,
    },
    /// Assemble CHANGELOG.md for a version
    Build {
        #[arg(value_name = "VERSION")]
        version: String,
    },
    /// Print the release notes for a version
    Notes {
        #[arg(value_name = "VERSION")]
        version: String,
    },
}

#[derive(Subcommand)]
pub(crate) enum HooksCommand {
    /// Point this clone's core.hooksPath at .githooks
    Install,
}

/// One part of the feature matrix, in the order they run.
///
/// `cargo hack` restores each Cargo.toml only when it is finished, so every
/// locked part goes after it.
#[derive(Copy, Clone, Debug, ValueEnum)]
pub(crate) enum HackPart {
    /// Every feature alone and the feature-off combinations
    Features,
    /// Every target, on default features
    Targets,
    /// The test suite, on default features
    Tests,
}

/// Runs one command.
pub(crate) fn dispatch(root: &Path, explain: bool, cmd: Command) -> Outcome {
    match cmd {
        Command::Ci { since } => ci(root, explain, since.as_deref()),
        Command::Lint => lint_group(root, explain),
        Command::Fmt { check } => {
            let mut s = Step::new("cargo", ["fmt", "--all"]);
            if check {
                s = s.arg("--check");
            }
            run::run(root, explain, &s)
        }
        Command::Clippy => clippy(root, explain, &Select::Workspace),
        Command::Check => run::run(
            root,
            explain,
            &Step::new("cargo", ["check"])
                .args(Select::Workspace.args())
                .args(["--all-features", "--locked"]),
        ),
        Command::Test => test(root, explain, &Select::Workspace),
        Command::Doctest => doctest(root, explain, &Select::Workspace),
        Command::Doc => doc(root, explain, &Select::Workspace),
        Command::PublicDeps => public_deps::run(root, explain),
        Command::Docsrs { toolchain } => docsrs::run(root, explain, toolchain.nightly()),
        Command::Miri { toolchain } => miri::run(root, explain, toolchain.nightly()),
        Command::IntegrationTest => {
            print_lines(&pull_all(root, explain)?);
            let capabilities = selected_capabilities(root, "s3")?;
            let primary_broker = selected_is_primary(root, "kafka")?;
            run::run(
                root,
                explain,
                &integration_test(&capabilities, primary_broker),
            )
        }
        // `--lib` matters: the models are unit tests inside the crate, and a
        // `--test` run builds integration targets the cfg leaves empty.
        Command::Loom => run::run(
            root,
            explain,
            &Step::new(
                "cargo",
                ["test", "-p", "spate-core", "--release", "--lib", "--locked"],
            )
            .env("RUSTFLAGS", "--cfg loom"),
        ),
        Command::Hack { part } => hack(root, explain, &Select::Workspace, part),
        Command::Powerset { cmd } => powerset::dispatch(root, explain, cmd),
        Command::Bench { cmd } => bench::dispatch(root, explain, cmd),
        Command::Deny {
            check,
            dependency_change,
        } => deny::run(root, explain, check, dependency_change.as_deref()),
        Command::Attribution => attribution::generate(root, explain),
        Command::Tidy { check, list } => lint::tidy(root, explain, check, list),
        Command::Adr { cmd } => match cmd {
            AdrCommand::New { slug } => adr::new(root, explain, &slug),
        },
        Command::Changelog { cmd } => match &cmd {
            ChangelogCommand::New { kind, slug } => changelog::new(root, explain, kind, slug),
            ChangelogCommand::Build { version } => changelog::build(root, explain, version),
            ChangelogCommand::Notes { version } => changelog::notes(root, explain, version),
        },
        Command::CommitMsg { file } => subject::commit_msg(root, explain, &file),
        Command::Hooks { cmd } => match cmd {
            HooksCommand::Install => hooks::install(root, explain),
        },
        Command::BugReport(args) => issue_form::bug_report(root, explain, &args),
        Command::Fuzz { cmd } => fuzz::dispatch(root, explain, cmd),
        Command::Mutants {
            since,
            in_place,
            budget,
        } => mutants::run(
            root,
            explain,
            &since,
            in_place,
            budget.map(std::time::Duration::from_mins),
        ),
        Command::SiteCheck => site_check::check(root, explain),
        Command::OptionDocs => option_docs::run(root, explain),
        Command::MetricDocs => metric_docs::run(root, explain),
        Command::Docs { serve } => docs::dispatch(root, explain, serve),
        Command::Release { cmd } => crate::release::dispatch(root, explain, cmd),
        Command::CiChanges { classify_paths } => {
            if explain {
                println!("(classifies the current event in process)");
                return Ok(());
            }
            let args: Vec<String> = classify_paths
                .map(|f| vec!["--classify-paths".to_owned(), f])
                .unwrap_or_default();
            crate::ci::changes(&args).map_err(Into::into)
        }
        Command::SemverChecks {
            against_registry,
            packages,
            cache_key,
        } => {
            use crate::checks::semver_checks;

            if cache_key {
                semver_checks::print_cache_key(root, explain)
            } else if against_registry {
                semver_checks::registry(root, explain, packages.as_deref())
            } else {
                Err(Error::msg(
                    "usage: cargo xtask semver-checks --against-registry [--packages \"a b\"] \
                     | --cache-key",
                ))
            }
        }
        Command::ContainerImage(args) => {
            print_lines(&container_image(root, explain, &args)?);
            Ok(())
        }
        Command::ExampleImage => example_image::run(root, explain),
        Command::SyncLabels { dry_run, repo } => {
            // `DRY_RUN=true` is how the workflow selects it on a pull request.
            let dry_run = dry_run || std::env::var("DRY_RUN").as_deref() == Ok("true");
            sync_labels::sync(root, explain, dry_run, repo.as_deref())
        }
    }
}

fn print_lines(lines: &[String]) {
    for line in lines {
        println!("{line}");
    }
}

/// Resolves or pulls a pinned container image, and returns the lines to print.
///
/// Each mode takes a fixed number of positional arguments, and clap holds the
/// modes apart, so only their arity is checked here.
pub(crate) fn container_image(
    root: &Path,
    explain: bool,
    args: &ImageArgs,
) -> Result<Vec<String>, Error> {
    use crate::checks::container_image as image;

    let spare = args.service.is_some();
    if args.pull_all {
        if spare {
            return Err(Error::msg("usage: cargo xtask container-image --pull-all"));
        }
        return image::pull_all(root, explain);
    }
    if let Some(svc) = &args.extra_lanes {
        if spare {
            return Err(Error::msg(
                "usage: cargo xtask container-image --extra-lanes <service>",
            ));
        }
        return image::report_extra_lanes(root, explain, svc);
    }
    if let Some(svc) = &args.selected_lane {
        if spare {
            return Err(Error::msg(
                "usage: cargo xtask container-image --selected-lane <service>",
            ));
        }
        return image::report_selected_lane(root, explain, svc);
    }
    let Some(svc) = &args.service else {
        return Err(Error::msg(
            "usage: cargo xtask container-image [--ref|--pull] <service> [lane]",
        ));
    };
    let mode = image_mode(args.r#ref, args.pull);
    image::run(root, explain, mode, svc, args.lane.as_deref())
}

/// The mode a pair of flags selects.
fn image_mode(r#ref: bool, pull: bool) -> Mode {
    if pull {
        Mode::Pull
    } else if r#ref {
        Mode::Reference
    } else {
        Mode::Tagged
    }
}

/// Everything a pull request must pass.
fn ci(root: &Path, explain: bool, since: Option<&str>) -> Outcome {
    if let Some(base) = since {
        return match crate::ci::scope_since(root, base)? {
            Scope::Packages(pkgs) => scoped_ci(root, explain, base, &pkgs),
            Scope::Full => {
                println!(
                    "note: the diff reaches shared files or cannot be read; running everything."
                );
                full_ci(root, explain)
            }
        };
    }
    full_ci(root, explain)
}

fn full_ci(root: &Path, explain: bool) -> Outcome {
    lint_group(root, explain)?;
    dispatch(root, explain, Command::Check)?;
    // Nothing else in this chain compiles the `--cfg loom` arm.
    dispatch(root, explain, Command::Loom)?;
    dispatch(root, explain, Command::Test)?;
    dispatch(root, explain, Command::Doctest)?;
    dispatch(root, explain, Command::Doc)?;
    dispatch(root, explain, Command::PublicDeps)?;
    dispatch(root, explain, Command::Hack { part: None })?;
    // The blocking half first. Locally an advisory is reported, as on a pull
    // request that leaves the dependency inputs alone.
    deny::run(root, explain, Some(deny::DenyCheck::Policy), None)?;
    deny::run(
        root,
        explain,
        Some(deny::DenyCheck::Advisories),
        Some("false"),
    )?;
    tidy_gates(root, explain)
}

/// The tidy members, then the changelog gate.
fn tidy_gates(root: &Path, explain: bool) -> Outcome {
    lint::tidy(root, explain, None, false)?;
    // Outside the default set because CI splits it into a job that carries the
    // pull request's fields. On a laptop it orients against the upstream, so
    // the gate answers before a push.
    lint::tidy(root, explain, Some(TidyCheck::Changelog), false)
}

/// The Rust gates over the packages a diff can affect, and every tidy member.
/// The type check, `cargo deny`, the packages outside the set and the
/// workspace-wide builds are left to CI.
fn scoped_ci(root: &Path, explain: bool, base: &str, pkgs: &BTreeSet<String>) -> Outcome {
    let listed = pkgs.iter().cloned().collect::<Vec<_>>().join(", ");
    println!(
        "scoped ci against {base}: {}",
        if pkgs.is_empty() {
            "no Rust package affected".to_owned()
        } else {
            listed
        }
    );
    if !pkgs.is_empty() {
        let sel = Select::Packages(pkgs.iter().cloned().collect());
        dispatch(root, explain, Command::Fmt { check: true })?;
        clippy(root, explain, &sel)?;
        if pkgs.contains("spate-core") {
            dispatch(root, explain, Command::Loom)?;
        }
        test(root, explain, &sel)?;
        doctest(root, explain, &sel)?;
        doc(root, explain, &sel)?;
        dispatch(root, explain, Command::PublicDeps)?;
        hack(root, explain, &sel, None)?;
    }
    tidy_gates(root, explain)?;
    if explain {
        return Ok(());
    }
    println!(
        "scoped ci passed. Not run: cargo deny, spate-fuzz and the packages outside the set. \
         `cargo xtask ci` is the pull request bar."
    );
    Ok(())
}

/// Which packages a cargo invocation covers.
enum Select {
    Workspace,
    Packages(Vec<String>),
}

impl Select {
    fn args(&self) -> Vec<String> {
        match self {
            Self::Workspace => vec!["--workspace".to_owned()],
            Self::Packages(pkgs) => pkgs
                .iter()
                .flat_map(|p| ["-p".to_owned(), p.clone()])
                .collect(),
        }
    }
}

fn lint_group(root: &Path, explain: bool) -> Outcome {
    dispatch(root, explain, Command::Fmt { check: true })?;
    clippy(root, explain, &Select::Workspace)
}

/// Lints the selection and fails on any warning. `-D warnings` would leave the
/// crates that depend on a crate with a lint unchecked.
fn clippy(root: &Path, explain: bool, sel: &Select) -> Outcome {
    probe_deny_warnings(root, explain)?;
    run::run(
        root,
        explain,
        &Step::new("cargo", ["clippy"])
            .args(sel.args())
            .args([
                "--all-targets",
                "--all-features",
                "--locked",
                "--keep-going",
            ])
            .env(DENY_WARNINGS.0, DENY_WARNINGS.1),
    )
}

fn test(root: &Path, explain: bool, sel: &Select) -> Outcome {
    run::run(
        root,
        explain,
        &Step::new("cargo", ["nextest", "run"])
            .args(sel.args())
            .args(["--all-features", "--locked"]),
    )
}

fn doctest(root: &Path, explain: bool, sel: &Select) -> Outcome {
    run::run(
        root,
        explain,
        &Step::new("cargo", ["test"]).args(sel.args()).args([
            "--all-features",
            "--locked",
            "--doc",
        ]),
    )
}

fn doc(root: &Path, explain: bool, sel: &Select) -> Outcome {
    run::run(
        root,
        explain,
        &Step::new("cargo", ["doc"])
            .args(sel.args())
            .args(["--no-deps", "--all-features", "--locked", "--keep-going"])
            .env("RUSTDOCFLAGS", "-D warnings"),
    )
}

/// Fails a build on any warning. Unlike `RUSTFLAGS`, it leaves the build cache
/// valid.
const DENY_WARNINGS: (&str, &str) = ("CARGO_BUILD_WARNINGS", "deny");

/// The first cargo release that reads `build.warnings`. An older cargo ignores
/// it without a word and passes the build.
const DENY_WARNINGS_SINCE: &str = "1.97";

/// The packages the feature checks leave out. `spate-xtask` has no features,
/// and `spate-fuzz` builds under nightly with libFuzzer in `fuzz.yml`.
const FEATURE_EXCLUDES: [&str; 4] = ["--exclude", "spate-xtask", "--exclude", "spate-fuzz"];

/// The feature checks deny rustc's warnings. `RUSTFLAGS` rather than
/// `build.warnings`, so a warning from a dev-only workspace dependency that
/// `--no-dev-deps` strips stays a warning.
const FEATURE_RUSTFLAGS: (&str, &str) = ("RUSTFLAGS", "-D warnings");

/// The feature matrix, and the test suite on default features.
fn hack(root: &Path, explain: bool, sel: &Select, part: Option<HackPart>) -> Outcome {
    probe_deny_warnings(root, explain)?;
    run::steps(root, explain, &hack_steps(sel, part))
}

/// Stops before a build whose cargo ignores [`DENY_WARNINGS`].
fn probe_deny_warnings(root: &Path, explain: bool) -> Outcome {
    let probe = Step::new("cargo", ["--version"]);
    if explain {
        println!("{}", probe.display());
        return Ok(());
    }
    require_deny_warnings(&run::capture(root, &probe)?)
}

/// Refuses the cargo that printed `version` when it ignores `build.warnings`.
fn require_deny_warnings(version: &str) -> Outcome {
    let unreadable = || Error::msg(format!("cannot read a cargo version from {version:?}"));
    // `cargo 1.100.0-nightly (…)` names its release before the hyphen.
    let release = version
        .split_whitespace()
        .nth(1)
        .and_then(|word| word.split('-').next())
        .ok_or_else(unreadable)?;
    if !version_lt(release, DENY_WARNINGS_SINCE).map_err(|_| unreadable())? {
        return Ok(());
    }
    Err(Error::msg(format!(
        "denying warnings needs cargo {DENY_WARNINGS_SINCE} or later (rustup update stable)"
    )))
}

/// The step of the named part, or every part's when none is named.
fn hack_steps(sel: &Select, part: Option<HackPart>) -> Vec<Step<'static>> {
    // `--exclude` needs `--workspace`, so a package selection already names
    // what to leave out.
    let (fuzz, fuzz_and_xtask): (&[&str], &[&str]) = match sel {
        Select::Workspace => (&["--exclude", "spate-fuzz"], &FEATURE_EXCLUDES[..]),
        Select::Packages(_) => (&[], &[]),
    };
    part.as_ref()
        .map_or(HackPart::value_variants(), std::slice::from_ref)
        .iter()
        .map(|part| match part {
            // `cargo hack --no-dev-deps` rewrites each Cargo.toml as it runs,
            // which a locked build refuses. Do not add `--locked`; it fails.
            // The stripped manifests inherit no dev-only workspace dependency,
            // and cargo warns that each is unused. `RUSTFLAGS` denies rustc's
            // warnings and leaves that false one a warning.
            HackPart::Features => Step::new("cargo", ["hack", "check"])
                .args(sel.args())
                .args(["--each-feature", "--no-dev-deps"])
                .args(fuzz_and_xtask)
                .env(FEATURE_RUSTFLAGS.0, FEATURE_RUSTFLAGS.1),
            // Stripping dev-dependencies drops test and bench targets, so the
            // features part reaches no test target in any crate. spate-fuzz is
            // excluded because the `fuzz` CI job builds it under nightly with
            // libFuzzer instrumentation.
            HackPart::Targets => Step::new("cargo", ["check"])
                .args(sel.args())
                .args(["--all-targets", "--locked"])
                .args(fuzz)
                .env(DENY_WARNINGS.0, DENY_WARNINGS.1),
            // Runs the feature-off arm of tests that `--all-features` skips.
            // spate-fuzz has no tests, and spate-xtask has no features. The
            // targets part already checked these targets, so this one has no
            // warning to deny.
            HackPart::Tests => Step::new("cargo", ["nextest", "run"])
                .args(sel.args())
                .args(["--locked"])
                .args(fuzz_and_xtask),
        })
        .collect()
}

/// Every Docker-gated suite, leaving out those the selected S3 store's
/// `capabilities` do not declare, and those only the primary Kafka broker
/// runs when it is not `primary_broker`.
fn integration_test(capabilities: &[Capability], primary_broker: bool) -> Step<'static> {
    let step = Step::new(
        "cargo",
        [
            "nextest",
            "run",
            "--profile",
            "docker",
            "--workspace",
            "--all-features",
            "--locked",
            "--run-ignored",
            "ignored-only",
        ],
    );
    let mut left_out = Vec::new();
    if !capabilities.contains(&Capability::Notifications) {
        left_out.push(NOTIFICATION_SUITE.to_owned());
    }
    if !capabilities.contains(&Capability::Throttling) {
        left_out.push(THROTTLING_SUITE.to_owned());
    }
    if !primary_broker {
        left_out.push(primary_broker_suites());
    }
    if left_out.is_empty() {
        return step;
    }
    let filter: Vec<String> = left_out.iter().map(|c| format!("not ({c})")).collect();
    step.args(["-E".to_owned(), filter.join(" & ")])
}

#[cfg(test)]
mod tests {
    use clap::{Parser, ValueEnum};

    use super::{HackPart, TidyCheck};
    use crate::Cli;
    use crate::checks::container_image::Capability;

    /// A selected S3 store runs every Docker-gated suite but those needing a
    /// capability it does not declare, and one with every capability runs all.
    #[test]
    fn integration_test_leaves_out_the_suites_a_lane_does_not_declare() {
        let all = "cargo nextest run --profile docker --workspace --all-features --locked \
                   --run-ignored ignored-only";
        assert_eq!(
            super::integration_test(&[Capability::Notifications, Capability::Throttling], true)
                .display(),
            all
        );
        let notifications = "not (package(spate-kafka) & binary(feed_notifications))";
        let throttling = "not (package(spate-object-store) & binary(store_throttling))";
        assert_eq!(
            super::integration_test(&[Capability::Throttling], true).display(),
            format!("{all} -E '{notifications}'")
        );
        assert_eq!(
            super::integration_test(&[Capability::Notifications], true).display(),
            format!("{all} -E '{throttling}'")
        );
        assert_eq!(
            super::integration_test(&[], true).display(),
            format!("{all} -E '{notifications} & {throttling}'")
        );
    }

    /// A Kafka broker other than the primary one leaves out the suites only
    /// the primary broker runs, beside what the S3 store leaves out.
    #[test]
    fn integration_test_leaves_out_the_primary_broker_suites_on_another_broker() {
        let all = "cargo nextest run --profile docker --workspace --all-features --locked \
                   --run-ignored ignored-only";
        let broker = "not ((package(spate-kafka) & (binary(feed_leader_move) | binary(feed_notifications) \
                      | binary(tls_system_ca) | binary(tls_root_ca))) | (package(spate) & binary(e2e_leader_move)))";
        assert_eq!(
            super::integration_test(&[Capability::Notifications, Capability::Throttling], false)
                .display(),
            format!("{all} -E '{broker}'")
        );
        assert_eq!(
            super::integration_test(&[], false).display(),
            format!(
                "{all} -E 'not (package(spate-kafka) & binary(feed_notifications)) \
                 & not (package(spate-object-store) & binary(store_throttling)) & {broker}'"
            )
        );
    }

    /// Cargo reads `build.warnings` from 1.97, and an older one is refused
    /// because it would pass a build with warnings.
    #[test]
    fn a_cargo_that_ignores_build_warnings_is_refused() {
        let refusal = |v: &str| super::require_deny_warnings(v).err().map(|e| e.message);
        assert_eq!(
            refusal("cargo 1.96.1 (356927216 2026-06-26)").as_deref(),
            Some("denying warnings needs cargo 1.97 or later (rustup update stable)")
        );
        assert_eq!(refusal("cargo 1.97.0 (0a1b2c3d4 2026-08-07)"), None);
        assert_eq!(
            refusal("cargo 1.100.0-nightly (5f94df478 2026-11-01)"),
            None
        );
        assert_eq!(refusal("cargo 2.0.0"), None);
        for unreadable in ["cargo", "cargo 1.x.0", "cargo 1"] {
            assert_eq!(
                refusal(unreadable),
                Some(format!("cannot read a cargo version from {unreadable:?}"))
            );
        }
    }

    /// Whether what precedes an occurrence puts it where a shell would run it.
    ///
    /// A whitelist, because prose names commands too and every way of quoting
    /// prose also appears around a real invocation.
    fn in_command_position(before: &str) -> bool {
        let b = before.trim_end();
        if b.is_empty() {
            return true;
        }
        // A YAML scalar may quote the whole command.
        if let Some(rest) = b.strip_suffix(['"', '\'']) {
            return rest.trim_end().ends_with("run:");
        }
        [
            "run:", "&&", "||", ";", "|", "(", "elif", "if", "then", "else",
        ]
        .iter()
        .any(|p| b.ends_with(p))
    }

    /// The tokens a workflow line passes to this binary, where it invokes it.
    ///
    /// A shell expansion cannot be resolved here, so its token is dropped and
    /// the line is marked as carrying one.
    fn invocations(line: &str) -> Vec<(Vec<String>, bool)> {
        // A comment naming a command is prose, and prose does not parse as
        // argv. Both YAML and shell comments open with `#`.
        if line.trim_start().starts_with('#') {
            return Vec::new();
        }
        let mut rests: Vec<&str> = Vec::new();
        let mut cursor = line;
        // A line may chain more than one invocation.
        while let Some((before, r)) = cursor.split_once("cargo xtask ") {
            if in_command_position(before) {
                rests.push(r);
            }
            cursor = r;
        }
        if rests.is_empty() {
            if !line.contains("spate-xtask") {
                return Vec::new();
            }
            match line.split_once(" -- ") {
                Some((_, r)) => rests.push(r),
                None => return Vec::new(),
            }
        }
        rests.into_iter().map(tokenise).collect()
    }

    /// The argv a single invocation passes, and whether a shell expansion was
    /// dropped from it.
    fn tokenise(rest: &str) -> (Vec<String>, bool) {
        let mut expanded = false;
        let mut out = Vec::new();
        for tok in rest.split_whitespace() {
            // Shell syntax ends the argv. A line continuation ends what can be
            // read from this line, and the command parses without its tail.
            if tok.starts_with(['|', ';', '&', '<', '>']) || tok.contains('>') {
                break;
            }
            if tok.contains("${") || tok.contains("$(") {
                expanded = true;
                continue;
            }
            let tok = tok.strip_suffix(')').unwrap_or(tok);
            // `split_whitespace` yields no empty token, so an empty result
            // came from a quoted empty string and is a value.
            out.push(tok.trim_matches(['"', '\'']).to_owned());
        }
        (out, expanded)
    }

    /// Every invocation in `.github/workflows/` parses against this binary's
    /// own command surface, so a command, flag or check name that CI names and
    /// xtask does not accept fails here.
    #[test]
    fn the_workflows_name_only_commands_that_exist() {
        let dir = crate::repo_root().unwrap().join(".github/workflows");
        let mut checked = 0;
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_none_or(|e| e != "yml") {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap().replace("\\\n", " ");
            for line in text.lines() {
                for (tokens, expanded) in invocations(line) {
                    checked += 1;
                    let argv = std::iter::once("cargo xtask".to_owned()).chain(tokens);
                    if let Err(e) = Cli::try_parse_from(argv) {
                        use clap::error::ErrorKind;
                        // `--help` and `--version` are reported as errors, and a
                        // dropped expansion can take a required value with it.
                        if matches!(e.kind(), ErrorKind::DisplayHelp | ErrorKind::DisplayVersion)
                            || (expanded && e.kind() == ErrorKind::MissingRequiredArgument)
                        {
                            continue;
                        }
                        panic!("{}: {e}\n  in: {}", path.display(), line.trim());
                    }
                }
            }
        }
        assert!(checked > 0, "no workflow invokes this binary");
    }

    /// A part with no step in the `features` job would stop running in CI with
    /// every check green.
    #[test]
    fn ci_runs_every_part_of_the_feature_matrix() {
        let path = crate::repo_root()
            .unwrap()
            .join(".github/workflows/tests.yml");
        let workflow: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let runs: Vec<&str> = workflow["jobs"]["features"]["steps"]
            .as_sequence()
            .unwrap()
            .iter()
            .filter_map(|step| step["run"].as_str())
            .collect();
        let parts: Vec<String> = HackPart::value_variants()
            .iter()
            .map(|part| {
                let value = part.to_possible_value().unwrap();
                format!("cargo xtask hack {}", value.get_name())
            })
            .collect();
        assert_eq!(runs, parts);
    }

    /// Each non-comment line of a YAML file as `(indent, key, value)`, with a
    /// list item's `- ` counted as indent and a trailing ` # comment` dropped.
    /// Enough for the flat files the tests below read.
    fn entries(text: &str) -> Vec<(usize, &str, &str)> {
        text.lines()
            .filter(|line| !line.trim().is_empty() && !line.trim_start().starts_with('#'))
            .map(|line| {
                let body = line.trim_start();
                let indent = line.len() - body.len();
                let (indent, body) = match body.strip_prefix("- ") {
                    Some(item) => (indent + 2, item),
                    None => (indent, body),
                };
                let body = body.split_once(" #").map_or(body, |(b, _)| b);
                let (key, value) = body.split_once(':').unwrap_or((body, ""));
                (indent, key.trim(), value.trim())
            })
            .collect()
    }

    /// `title.yml` runs on `pull_request_target`, with the default branch's
    /// token and cache scope. This pins that it checks out no pull request
    /// code, holds no permission, uses no cache, and passes the title only
    /// through `env:`, in the workflow and in the `setup-rust` action it uses.
    #[test]
    fn the_title_workflow_keeps_its_pull_request_target_posture() {
        let root = crate::repo_root().unwrap();
        let text = std::fs::read_to_string(root.join(".github/workflows/title.yml")).unwrap();
        let all = entries(&text);
        let values = |key: &str| -> Vec<&str> {
            all.iter()
                .filter(|(_, k, _)| *k == key)
                .map(|(_, _, v)| *v)
                .collect()
        };

        // Any other key, `ref`, `repository`, `allow-unsafe-pr-checkout`,
        // `shared-key` and `contents` among them, fails here.
        let allowed = [
            "name",
            "on",
            "pull_request_target",
            "types",
            "concurrency",
            "group",
            "cancel-in-progress",
            "permissions",
            "jobs",
            "title",
            "runs-on",
            "timeout-minutes",
            "steps",
            "uses",
            "with",
            "persist-credentials",
            "env",
            "EVENT_NAME",
            "PR_TITLE",
            "PR_NUMBER",
            "PR_AUTHOR",
            "run",
        ];
        for (_, key, value) in &all {
            assert!(
                allowed.contains(key),
                "title.yml sets `{key}: {value}`, a key this test does not allow"
            );
        }

        let on = all.iter().position(|(_, k, _)| *k == "on").unwrap();
        let triggers: Vec<_> = all[on + 1..]
            .iter()
            .take_while(|(indent, _, _)| *indent > 0)
            .map(|(_, k, v)| (*k, *v))
            .collect();
        assert_eq!(
            triggers,
            [
                ("pull_request_target", ""),
                ("types", "[opened, edited, reopened]")
            ],
            "title.yml runs on another trigger"
        );

        let permissions: Vec<_> = all.iter().filter(|(_, k, _)| *k == "permissions").collect();
        assert_eq!(
            permissions,
            [&(0, "permissions", "{}")],
            "title.yml grants its token a permission"
        );

        let uses = values("uses");
        assert!(
            uses.len() == 2
                && uses[0].starts_with("actions/checkout@")
                && uses[1] == "./.github/actions/setup-rust",
            "title.yml uses {uses:?}, not only the checkout and setup-rust"
        );
        assert_eq!(values("with").len(), 1, "only the checkout takes inputs");
        assert_eq!(
            values("persist-credentials"),
            ["false"],
            "the checkout persists its credential"
        );

        let expressions: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter(|line| line.contains("${{"))
            .collect();
        assert_eq!(
            expressions,
            [
                "group: title-${{ github.event.pull_request.number }}",
                "PR_TITLE: ${{ github.event.pull_request.title }}",
                "PR_NUMBER: ${{ github.event.pull_request.number }}",
                "PR_AUTHOR: ${{ github.event.pull_request.user.login }}",
            ],
            "title.yml evaluates an expression outside `env:`"
        );
        assert_eq!(
            values("EVENT_NAME"),
            ["pull_request"],
            "`tidy title` passes without checking unless EVENT_NAME is `pull_request`"
        );
        assert_eq!(values("run"), ["cargo xtask tidy title"]);

        // setup-rust runs an action only for an input this workflow leaves
        // empty, and neither it nor its toolchain script reads anything of the
        // pull request.
        let dir = root.join(".github/actions/setup-rust");
        let text = std::fs::read_to_string(dir.join("action.yml")).unwrap();
        let script = std::fs::read_to_string(dir.join("install-toolchain.sh")).unwrap();
        for (file, body) in [("action.yml", &text), ("install-toolchain.sh", &script)] {
            for forbidden in [
                "github.event",
                "github.head_ref",
                "github.token",
                "secrets.",
                "GITHUB_EVENT_PATH",
                "GITHUB_HEAD_REF",
            ] {
                assert!(
                    !body.contains(forbidden),
                    "setup-rust's {file} reads `{forbidden}`"
                );
            }
        }
        let composite = entries(&text);
        for (i, (_, key, value)) in composite.iter().enumerate() {
            if *key != "uses" {
                continue;
            }
            let guard = if value.starts_with("Swatinem/rust-cache@") {
                "inputs.shared-key != ''"
            } else if value.starts_with("taiki-e/install-action@") {
                "inputs.tools != ''"
            } else {
                panic!("setup-rust uses `{value}`, which title.yml would run");
            };
            assert_eq!(
                composite[i - 1],
                (composite[i].0, "if", guard),
                "setup-rust runs `{value}` without `if: {guard}`"
            );
        }
        // The guards hold only while the inputs title.yml leaves unset stay
        // empty by default.
        for input in ["shared-key", "tools"] {
            assert_eq!(
                input_default(&text, input),
                Some("\"\""),
                "setup-rust's `{input}` input no longer defaults to empty"
            );
        }
    }

    /// The `default:` of one input of a composite action, as written.
    fn input_default<'a>(action: &'a str, input: &str) -> Option<&'a str> {
        let header = format!("  {input}:");
        let mut lines = action.lines().skip_while(|line| *line != header).skip(1);
        lines
            .by_ref()
            .take_while(|line| line.is_empty() || line.starts_with("    "))
            .find_map(|line| line.trim_start().strip_prefix("default:"))
            .map(str::trim)
    }

    /// Each mode takes a fixed number of positional arguments, and a spare one
    /// is a usage error.
    #[test]
    fn a_spare_positional_argument_is_a_usage_error() {
        let root = crate::repo_root().unwrap();
        let call = |pull_all,
                    extra: Option<&str>,
                    selected: Option<&str>,
                    service: Option<&str>,
                    lane: Option<&str>| {
            let args = super::ImageArgs {
                r#ref: false,
                pull: false,
                pull_all,
                extra_lanes: extra.map(str::to_owned),
                selected_lane: selected.map(str::to_owned),
                service: service.map(str::to_owned),
                lane: lane.map(str::to_owned),
            };
            super::container_image(&root, true, &args)
                .unwrap_err()
                .message
        };
        assert_eq!(
            call(true, None, None, Some("clickhouse"), None),
            "usage: cargo xtask container-image --pull-all"
        );
        assert_eq!(
            call(false, Some("clickhouse"), None, Some("lts"), None),
            "usage: cargo xtask container-image --extra-lanes <service>"
        );
        assert_eq!(
            call(false, None, Some("clickhouse"), Some("lts"), None),
            "usage: cargo xtask container-image --selected-lane <service>"
        );
        assert_eq!(
            call(false, None, None, None, Some("lts")),
            "usage: cargo xtask container-image [--ref|--pull] <service> [lane]"
        );
        assert_eq!(
            call(false, None, None, None, None),
            "usage: cargo xtask container-image [--ref|--pull] <service> [lane]"
        );
    }

    #[test]
    fn each_image_flag_selects_its_own_mode() {
        use crate::checks::container_image::Mode;
        assert_eq!(super::image_mode(false, false), Mode::Tagged);
        assert_eq!(super::image_mode(true, false), Mode::Reference);
        assert_eq!(super::image_mode(false, true), Mode::Pull);
    }

    /// A pending count that is not a non-negative integer is refused before
    /// anything uploads.
    #[test]
    fn upload_refuses_a_pending_count_that_is_not_a_number() {
        for bad in ["abc", "-1"] {
            assert!(
                Cli::try_parse_from([
                    "cargo xtask",
                    "release",
                    "upload",
                    &format!("--pending={bad}")
                ])
                .is_err(),
                "{bad}"
            );
        }
    }

    /// A budget outside 1 to 1440 minutes is refused by the parser, so zero
    /// cannot stop a run before it starts and a large value cannot overflow
    /// the conversion to a duration.
    #[test]
    fn mutants_refuses_a_budget_outside_a_day() {
        let parse =
            |budget: &str| Cli::try_parse_from(["cargo xtask", "mutants", "--budget", budget]);
        for bad in ["0", "1441", "18446744073709551615"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        for good in ["1", "1440"] {
            assert!(parse(good).is_ok(), "{good}");
        }
    }

    #[test]
    fn every_check_is_reachable_from_tidy() {
        let listed = super::lint::ALL;
        for check in TidyCheck::value_variants() {
            let count = listed.iter().filter(|c| *c == check).count();
            let expected = usize::from(!matches!(check, TidyCheck::Changelog | TidyCheck::Title));
            assert_eq!(
                count,
                expected,
                "`{}` appears {count} time(s) in the set `tidy` runs, expected {expected}",
                check.to_possible_value().unwrap().get_name()
            );
        }
    }
}
