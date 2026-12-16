//! `bench threads` end to end, against a throwaway workspace whose one
//! thread-check target prints the readings the test chooses.
//!
//! The workspace has no dependencies, so building it takes seconds, and it
//! carries its own lock file and git repository, as the driver requires.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

/// The target prints one reading per run. `FAKE_FOREIGN` sets the foreign
/// growths at 16 threads, out of 1000.
const TARGET: &str = r#"
fn main() {
    let threads: u64 = std::env::args().nth(2).unwrap().parse().unwrap();
    let foreign: u64 = if threads == 16 {
        std::env::var("FAKE_FOREIGN").map_or(2, |v| v.parse().unwrap())
    } else {
        2
    };
    println!("warming up");
    println!("spate-threads\t{threads}\t1000\t1000\t1000000\t1000\t1000\t{foreign}\t1\t0");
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

fn threads(dir: &Path, foreign: u64, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_bench"))
        .arg("threads")
        .args(extra)
        .current_dir(dir)
        .env("CARGO_TARGET_DIR", dir.join("target"))
        .env("FAKE_FOREIGN", foreign.to_string())
        .output()
        .unwrap()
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

    let captured = threads(dir.path(), 400, &[]);
    let stderr = String::from_utf8_lossy(&captured.stderr);
    assert_eq!(captured.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("a thread-check gate failed"), "{stderr}");

    let advisory = threads(dir.path(), 400, &["--advisory"]);
    assert_eq!(advisory.status.code(), Some(0));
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
