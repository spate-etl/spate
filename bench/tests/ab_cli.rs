//! `bench ab` and `bench arms` end to end, against a throwaway workspace whose
//! wall-clock targets answer the runner protocol with fixed readings.
//!
//! The workspace has no dependencies outside itself, so building it takes
//! seconds. An `ab` compares its two commits.

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

/// Declares one case, `one`, and reports 100 ns for every run of it.
const TARGET: &str = r##"
fn main() {
    let args: Vec<String> = std::env::args().collect();
    let krate = env!("CARGO_PKG_NAME");
    let target = env!("CARGO_CRATE_NAME");
    let after = |flag: &str| args.iter().position(|a| a == flag).map(|i| args[i + 1].clone()).unwrap();
    match args[1].as_str() {
        "--protocol-version" => println!(r#"{{"protocol":1}}"#),
        "--list-cases" => println!(
            r#"{{"protocol":1,"crate":"{krate}","target":"{target}","cases":[{{"id":"one"}}]}}"#
        ),
        "--calibrate" => println!(r#"{{"iters":1}}"#),
        "--run" => println!(
            r#"{{"schema":1,"case":{{"crate":"{krate}","target":"{target}","case":"one"}},"replicate":{},"priming":{},"iters":1,"erratic":false,"seed":{},"corpus_digest":"c","metrics":{{"wall_ns_per_iter":{{"value":100.0,"unit":"ns","higher_is_better":false}}}},"build":{},"host":{{"os":"o","cpu":"c","cores":1,"label":"l"}},"ts_ms":1}}"#,
            after("--replicate"),
            args.iter().any(|a| a == "--priming"),
            after("--seed"),
            std::env::var("SPATE_BENCH_FINGERPRINT").unwrap(),
        ),
        other => panic!("{other}"),
    }
}
"##;

/// One package of the workspace. A package with `wall` owns the target
/// `<name>_wall`.
#[derive(Clone, Copy)]
struct Package {
    name: &'static str,
    wall: bool,
    declares: &'static [&'static str],
    /// Dependencies, each with the features it turns on.
    deps: &'static [(&'static str, &'static [&'static str])],
    dev_deps: &'static [(&'static str, &'static [&'static str])],
}

/// A package that owns a target and declares no feature.
const fn owner(
    name: &'static str,
    deps: &'static [(&'static str, &'static [&'static str])],
) -> Package {
    Package {
        name,
        wall: true,
        declares: &[],
        deps,
        dev_deps: &[],
    }
}

/// The package the others depend on.
const fn shared(wall: bool, declares: &'static [&'static str]) -> Package {
    Package {
        name: "shared",
        wall,
        declares,
        deps: &[],
        dev_deps: &[],
    }
}

fn git(dir: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args(["-c", "user.name=test", "-c", "user.email=test@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "git {args:?}: {stderr}");
}

fn dependencies(section: &str, deps: &[(&str, &[&str])]) -> String {
    let mut out = format!("[{section}]\n");
    for (name, features) in deps {
        writeln!(
            out,
            "{name} = {{ path = \"../{name}\", features = {features:?} }}"
        )
        .unwrap();
    }
    out
}

/// Writes one package's manifest, library and target.
fn write_package(repo: &Path, package: &Package) {
    let dir = repo.join(package.name);
    let mut manifest = format!(
        "[package]\nname = {:?}\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        package.name
    );
    manifest.push_str(&dependencies("dependencies", package.deps));
    manifest.push_str(&dependencies("dev-dependencies", package.dev_deps));
    manifest.push_str("[features]\n");
    for feature in package.declares {
        writeln!(manifest, "{feature} = []").unwrap();
    }
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "").unwrap();
    if package.wall {
        write!(
            manifest,
            "[[bench]]\nname = \"{}_wall\"\nharness = false\n",
            package.name
        )
        .unwrap();
        fs::create_dir_all(dir.join("benches")).unwrap();
        let target = format!("benches/{}_wall.rs", package.name);
        fs::write(dir.join(target), TARGET).unwrap();
    }
    fs::write(dir.join("Cargo.toml"), manifest).unwrap();
}

/// Replaces the workspace with `packages` and commits it.
fn commit(repo: &Path, packages: &[Package]) {
    for entry in fs::read_dir(repo).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() && entry.file_name() != ".git" {
            fs::remove_dir_all(entry.path()).unwrap();
        }
    }
    let members: Vec<&str> = packages.iter().map(|p| p.name).collect();
    fs::write(
        repo.join("Cargo.toml"),
        format!("[workspace]\nresolver = \"2\"\nmembers = {members:?}\n"),
    )
    .unwrap();
    for package in packages {
        write_package(repo, package);
    }
    let locked = Command::new(env!("CARGO"))
        .args(["generate-lockfile", "--offline", "--quiet"])
        .current_dir(repo)
        .status()
        .unwrap();
    assert!(locked.success(), "generate-lockfile failed");
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-qm", "tree"]);
}

struct Bench {
    root: tempfile::TempDir,
}

impl Bench {
    /// A repository whose last two commits are `base` and `head`.
    fn new(base: &[Package], head: &[Package]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let bench = Self { root };
        fs::create_dir(bench.repo()).unwrap();
        git(&bench.repo(), &["init", "-q"]);
        commit(&bench.repo(), base);
        // Git refuses an empty commit, and a test can compare two trees of the
        // same packages.
        fs::write(bench.repo().join("README"), "head").unwrap();
        commit(&bench.repo(), head);
        bench
    }

    fn repo(&self) -> PathBuf {
        self.root.path().join("repo")
    }

    fn cache(&self) -> PathBuf {
        self.root.path().join("cache")
    }

    fn legs(&self) -> PathBuf {
        self.root.path().join("legs")
    }

    fn bench(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_bench"))
            .args(args)
            .args(["--format", "json"])
            .current_dir(self.repo())
            .env("CARGO_TARGET_DIR", self.root.path().join("target"))
            .env("SPATE_BENCH_CACHE", self.cache())
            .output()
            .unwrap()
    }

    fn ab(&self, extra: &[&str]) -> Output {
        let legs = self.legs();
        let mut args = vec!["ab", "HEAD~1", "--replicates", "2", "--out"];
        args.push(legs.to_str().unwrap());
        args.extend_from_slice(extra);
        self.bench(&args)
    }

    /// Renders the legs the last run kept.
    fn compare(&self, extra: &[&str]) -> Output {
        let (base, head) = (self.legs().join("base"), self.legs().join("head"));
        let mut args = vec!["compare", base.to_str().unwrap(), head.to_str().unwrap()];
        args.extend_from_slice(extra);
        self.bench(&args)
    }
}

/// The JSON report of a run that exited 0.
fn report(output: &Output) -> Value {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// The error a run that exited 1 printed.
fn refusal(output: &Output) -> String {
    let stderr = format!("\n{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    let at = stderr.find("\nbench: ").expect("an error line");
    stderr[at..].to_owned()
}

/// The packages whose case has a row, one per case since each case has one
/// metric.
fn measured(report: &Value) -> Vec<&str> {
    let rows = report["rows"].as_array().unwrap();
    rows.iter()
        .map(|row| row["case"]["crate"].as_str().unwrap())
        .collect()
}

/// Each entry the report lists as not comparable, with its cause.
fn left_out(report: &Value) -> Vec<(&str, &str)> {
    let entries = report["not_comparable"].as_array().unwrap();
    entries
        .iter()
        .map(|e| (e["what"].as_str().unwrap(), e["cause"].as_str().unwrap()))
        .collect()
}

const X: &[(&str, &[&str])] = &[("shared", &["x"])];
const XY: &[(&str, &[&str])] = &[("shared", &["x", "y"])];
const Y: &[(&str, &[&str])] = &[("shared", &["y"])];

/// A target only the head declares is named and not built, so the feature it
/// turns on in `shared` does not reach the targets both commits have.
#[test]
fn a_target_added_since_the_base_is_named_and_the_rest_compare() {
    let shared = shared(true, &["x", "y"]);
    let bench = Bench::new(
        &[shared, owner("aa", X)],
        &[shared, owner("aa", X), owner("bb", Y)],
    );
    let report = report(&bench.ab(&[]));
    assert_eq!(measured(&report), ["aa", "shared"]);
    assert_eq!(left_out(&report), [("bb/bb_wall", "other")]);
    for leg in ["base", "head"] {
        let build = &report[leg]["build"];
        assert_eq!(build["features"], serde_json::json!(["shared/x"]));
        assert_eq!(build["undeclared_features"], Value::Null);
    }
}

/// The base cannot turn on a feature its tree does not declare, so the targets
/// compare and the leg names the feature.
#[test]
fn a_feature_only_the_head_declares_is_named_and_compared() {
    let bench = Bench::new(
        &[shared(true, &["x"]), owner("aa", X)],
        &[shared(true, &["x", "y"]), owner("aa", XY)],
    );
    let report = report(&bench.ab(&[]));
    assert_eq!(measured(&report), ["aa", "shared"]);
    assert!(left_out(&report).is_empty());
    let undeclared = |leg: &str| report[leg]["build"]["undeclared_features"].clone();
    assert_eq!(undeclared("base"), Value::Null);
    assert_eq!(undeclared("head"), serde_json::json!(["shared/y"]));
}

/// A feature turned on in a package every target links leaves nothing to
/// compare. The waiver measures it anyway, and the kept legs answer the same
/// way when they are compared again.
#[test]
fn a_feature_turned_on_under_every_target_is_refused_and_waivable() {
    let shared = shared(true, &["x", "y"]);
    let bench = Bench::new(&[shared, owner("aa", X)], &[shared, owner("aa", XY)]);

    let refused = refusal(&bench.ab(&[]));
    assert!(refused.contains("not the same build"), "{refused}");
    assert!(
        refused.contains("features: base 'shared/x' vs head 'shared/x,shared/y'"),
        "{refused}"
    );
    assert!(refused.contains("--allow"), "{refused}");
    assert!(
        !bench.legs().try_exists().unwrap(),
        "a refused run measured something"
    );

    let waived = report(&bench.ab(&["--allow", "features"]));
    assert_eq!(measured(&waived), ["aa", "shared"]);
    assert_eq!(waived["divergences"][0]["field"], "features");

    let again = refusal(&bench.compare(&[]));
    assert!(again.contains("not the same build"), "{again}");
    let again = report(&bench.compare(&["--allow", "features"]));
    assert_eq!(measured(&again), ["aa", "shared"]);
}

/// A package that owns no target is guarded like one that does.
#[test]
fn a_feature_turned_on_in_a_package_with_no_target_is_refused() {
    let shared = shared(false, &["x", "y"]);
    let bench = Bench::new(&[shared, owner("aa", X)], &[shared, owner("aa", XY)]);
    let refused = refusal(&bench.ab(&[]));
    assert!(refused.contains("head 'shared/x,shared/y'"), "{refused}");
}

/// Only the target that links the changed package is left out, and the waiver
/// measures it. The kept legs re-render without one.
#[test]
fn a_feature_turned_on_under_one_target_leaves_out_that_target() {
    let shared = shared(false, &["x", "y"]);
    let alone = owner("alone", &[]);
    let bench = Bench::new(
        &[shared, alone, owner("aa", X)],
        &[shared, alone, owner("aa", XY)],
    );
    let first = report(&bench.ab(&[]));
    assert_eq!(measured(&first), ["alone"]);
    assert_eq!(left_out(&first), [("aa/aa_wall", "features_left_out")]);
    let why = first["not_comparable"][0]["why"].as_str().unwrap();
    assert!(why.contains("'shared/y' on the head leg only"), "{why}");
    assert!(!why.contains("the base leg only"), "{why}");

    let again = report(&bench.compare(&[]));
    assert_eq!(measured(&again), ["alone"]);
    let waived = report(&bench.ab(&["--allow", "features"]));
    assert_eq!(measured(&waived), ["aa", "alone"]);
    assert!(left_out(&waived).is_empty());
}

/// A bench target links its package's dev-dependencies, so a feature turned on
/// through one is compiled into it.
#[test]
fn a_feature_turned_on_through_a_dev_dependency_is_refused() {
    let shared = shared(false, &["x", "y"]);
    let with = |dev_deps| Package {
        dev_deps,
        ..owner("aa", &[])
    };
    let bench = Bench::new(&[shared, with(X)], &[shared, with(XY)]);
    let refused = refusal(&bench.ab(&[]));
    assert!(refused.contains("head 'shared/x,shared/y'"), "{refused}");
}

/// A target only the base declares is named, and it does not turn a feature on
/// in the package the shared targets link.
#[test]
fn a_target_removed_since_the_base_is_named_and_the_rest_compare() {
    let shared = shared(true, &["x", "y"]);
    let bench = Bench::new(
        &[shared, owner("aa", X), owner("bb", Y)],
        &[shared, owner("aa", X)],
    );
    let report = report(&bench.ab(&[]));
    assert_eq!(measured(&report), ["aa", "shared"]);
    assert_eq!(left_out(&report), [("bb/bb_wall", "other")]);
}

/// Two trees with no target in common are refused before either is built.
#[test]
fn trees_that_share_no_target_are_refused_before_a_build() {
    let bench = Bench::new(&[owner("aa", &[])], &[owner("bb", &[])]);
    let refused = refusal(&bench.ab(&[]));
    assert!(refused.contains("share no wall-clock target"), "{refused}");
    let target = bench.root.path().join("target");
    assert!(!target.try_exists().unwrap(), "the head built");
}

/// A second run finds both legs built. Cargo reports the same features for a
/// package it did not rebuild, so the guard still sees them.
#[test]
fn a_cached_build_reports_the_features_it_was_compiled_with() {
    let shared = shared(false, &["x"]);
    let bench = Bench::new(&[shared, owner("aa", X)], &[shared, owner("aa", X)]);
    for _ in 0..2 {
        let report = report(&bench.ab(&[]));
        assert_eq!(
            report["head"]["build"]["features"],
            serde_json::json!(["shared/x"])
        );
    }
}

/// The features are what two arms vary, so a difference leaves nothing out.
#[test]
fn two_arms_compare_across_their_features() {
    let tree = [
        shared(false, &["x"]),
        Package {
            deps: &[("shared", &[])],
            ..owner("aa", &[])
        },
    ];
    let bench = Bench::new(&tree, &tree);
    let output = bench.bench(&[
        "arms",
        "--head-features",
        "shared/x",
        "--replicates",
        "2",
        "--out",
        bench.legs().to_str().unwrap(),
    ]);
    let report = report(&output);
    assert_eq!(measured(&report), ["aa"]);
    assert!(left_out(&report).is_empty());
    assert_eq!(report["base"]["build"]["features"], Value::Null);
    assert_eq!(
        report["head"]["build"]["features"],
        serde_json::json!(["shared/x"])
    );
}
