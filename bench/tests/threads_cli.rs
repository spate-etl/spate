//! `bench threads` end to end, against a throwaway workspace whose one
//! thread-check target prints the readings the test chooses.
//!
//! The workspace has no dependencies, so building it takes seconds, and it
//! carries its own lock file and git repository, as the driver requires.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

/// The target prints one reading per run. `FAKE_FOREIGN` sets the
/// foreign large frees at 16 threads, out of 1000. With `FAKE_SHORT_FIRST` set, the
/// target's first run in the directory delivers 999 rows of 1000; the driver
/// makes that run the warm-up.
const TARGET: &str = r#"
fn main() {
    let threads: u64 = std::env::args().nth(2).unwrap().parse().unwrap();
    let foreign: u64 = if threads == 16 {
        std::env::var("FAKE_FOREIGN").map_or(2, |v| v.parse().unwrap())
    } else {
        2
    };
    let first = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open("ran-once")
        .is_ok();
    let short = first && std::env::var_os("FAKE_SHORT_FIRST").is_some();
    let rows = if short { 999 } else { 1000 };
    println!("warming up");
    println!("spate-threads\t{threads}\t{rows}\t1000\t1000000\t1000\t1000\t2\t1000\t{foreign}");
}
"#;

const MANIFEST: &str = r#"[package]
name = "fake"
version = "0.1.0"
edition = "2021"

[[bench]]
name = "fake_threads"
harness = false
"#;

const LOCK: &str = "version = 4\n\n[[package]]\nname = \"fake\"\nversion = \"0.1.0\"\n";

fn workspace(dir: &Path) {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("benches")).unwrap();
    fs::write(dir.join("Cargo.toml"), MANIFEST).unwrap();
    fs::write(dir.join("Cargo.lock"), LOCK).unwrap();
    fs::write(dir.join("src/lib.rs"), "").unwrap();
    fs::write(dir.join("benches/fake_threads.rs"), TARGET).unwrap();
    let git = Command::new("git")
        .args(["init", "-q"])
        .current_dir(dir)
        .status()
        .unwrap();
    assert!(git.success(), "git init failed");
}

/// Adds a second target, `zzz_threads`, that reads healthy whatever
/// `FAKE_FOREIGN` says. Targets run in name order, so it runs last.
fn second_target(dir: &Path) {
    let manifest = format!("{MANIFEST}\n[[bench]]\nname = \"zzz_threads\"\nharness = false\n");
    fs::write(dir.join("Cargo.toml"), manifest).unwrap();
    fs::write(
        dir.join("benches/zzz_threads.rs"),
        TARGET.replace("FAKE_FOREIGN", "FAKE_FOREIGN_UNSET"),
    )
    .unwrap();
}

fn threads(dir: &Path, foreign: u64, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_bench"))
        .arg("threads")
        .args(extra)
        .current_dir(dir)
        .env("CARGO_TARGET_DIR", dir.join("target"))
        .env("FAKE_FOREIGN", foreign.to_string())
        .env_remove("FAKE_SHORT_FIRST")
        .output()
        .unwrap()
}

fn code_and_stderr(output: &Output) -> (Option<i32>, String) {
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// A healthy target passes with every measured run in the report and the
/// warm-up left out. A target whose 16-thread runs read a 40% foreign share
/// fails the gate, and passes with `--advisory`.
#[test]
fn threads_judges_a_target_and_exits_by_its_verdict() {
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path());

    let healthy = threads(dir.path(), 2, &[]);
    let stdout = String::from_utf8_lossy(&healthy.stdout);
    let stderr = String::from_utf8_lossy(&healthy.stderr);
    assert_eq!(healthy.status.code(), Some(0), "{stdout}{stderr}");
    assert!(stdout.contains("Every gate held."), "{stdout}");
    assert!(
        !stderr.contains("bench:"),
        "a pass printed an error: {stderr}"
    );
    let runs = stdout
        .lines()
        .filter(|line| line.starts_with("| 8 |") || line.starts_with("| 16 |"))
        .count();
    assert_eq!(runs, 6, "three measured pairs, no warm-up: {stdout}");

    let (code, stderr) = code_and_stderr(&threads(dir.path(), 400, &[]));
    assert_eq!(code, Some(3), "{stderr}");
    assert!(stderr.contains("a thread-check gate failed"), "{stderr}");

    let advisory = threads(dir.path(), 400, &["--advisory"]);
    assert_eq!(advisory.status.code(), Some(0));
}

/// A failed gate in the first of two targets fails the run, though the second
/// target passes.
#[test]
fn threads_keeps_the_worst_verdict_across_targets() {
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path());
    second_target(dir.path());
    let output = threads(dir.path(), 400, &[]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(3), "{stdout}");
    assert!(stdout.contains("## `fake/zzz_threads`"), "{stdout}");
}

/// A warm-up run that delivers 999 rows of 1000 breaks the check, though the
/// warm-up is never judged.
#[test]
fn threads_refuses_a_warm_up_that_did_not_deliver() {
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path());
    let output = Command::new(env!("CARGO_BIN_EXE_bench"))
        .arg("threads")
        .arg("--advisory")
        .current_dir(dir.path())
        .env("CARGO_TARGET_DIR", dir.path().join("target"))
        .env("FAKE_SHORT_FIRST", "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(4), "{stdout}");
    assert!(
        stdout.contains("a run at 8 threads delivered 999 rows of 1000"),
        "{stdout}"
    );
}

/// What stops the check before any run keeps the meaning the CLI gives it
/// elsewhere, with or without `--advisory`: 1 for a target that does not
/// build, 2 for a selection that names nothing to run.
#[test]
fn threads_keeps_the_cli_codes_for_what_stops_it_before_a_run() {
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path());

    let (code, stderr) = code_and_stderr(&threads(dir.path(), 2, &["--package", "nope"]));
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("no `*_threads` bench target in"),
        "{stderr}"
    );

    let (code, stderr) = code_and_stderr(&threads(dir.path(), 2, &["--exclude", "fake"]));
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("leaves no thread-check target"), "{stderr}");

    let (code, stderr) = code_and_stderr(&threads(dir.path(), 2, &["--share-bound", "NaN"]));
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("not a fraction from 0 to 1"), "{stderr}");

    fs::write(dir.path().join("benches/fake_threads.rs"), "fn main() {").unwrap();
    for extra in [&[][..], &["--advisory"][..]] {
        let (code, stderr) = code_and_stderr(&threads(dir.path(), 2, extra));
        assert_eq!(code, Some(1), "{extra:?}: {stderr}");
    }
}

/// A tree with no thread-check target exits 2 and names the convention.
#[test]
fn threads_without_a_target_names_the_convention() {
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path());
    fs::remove_file(dir.path().join("benches/fake_threads.rs")).unwrap();
    fs::write(
        dir.path().join("Cargo.toml"),
        MANIFEST.replace("fake_threads", "fake_wall"),
    )
    .unwrap();
    fs::write(dir.path().join("benches/fake_wall.rs"), "fn main() {}").unwrap();
    let output = threads(dir.path(), 2, &[]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("no thread-check targets"), "{stderr}");
}
