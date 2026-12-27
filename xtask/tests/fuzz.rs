//! The process-level contract of `cargo xtask fuzz build`: what it runs, and
//! that a harness with no target fails. `cargo` is a recording shim, so
//! nothing here needs a nightly toolchain.
#![cfg(unix)]

use std::process::Output;

mod support;

const BUILD: [&str; 4] = ["fuzz", "build", "--nightly", "nightly-x"];

/// One `fuzz build` against a `cargo` that lists `targets`, exits `list` for
/// the list and `build` for the build, with the calls it received.
fn build(name: &str, targets: &str, list: u8, build: u8) -> (Output, String) {
    let dir = support::Scratch::new(&format!("spate-xtask-fuzz-{name}")).unwrap();
    let argv = dir.join("argv");
    support::shim(
        dir.dir(),
        "cargo",
        &format!(
            "#!/bin/sh\n\
             echo \"$*\" >>'{}'\n\
             case \"$3\" in\n\
             list) printf '{targets}'; exit {list} ;;\n\
             build) exit {build} ;;\n\
             esac\n\
             exit 97\n",
            argv.display()
        ),
    );
    let path = support::path_with(dir.dir());
    let got = support::run(&BUILD, &[], &[("PATH", path.to_str().unwrap())]);
    (got, std::fs::read_to_string(argv).unwrap())
}

const LISTED: &str = "+nightly-x fuzz list\n";
const BUILT: &str = "+nightly-x fuzz list\n+nightly-x fuzz build\n";

#[test]
fn it_counts_the_targets_and_builds_them() {
    let (got, calls) = build("ok", "a\\nb\\n", 0, 0);
    support::held(&BUILD, &got, 0, "building 2 target(s)\n", "");
    assert_eq!(calls, BUILT);
}

/// A build of nothing would pass and prove nothing.
#[test]
fn a_harness_with_no_target_fails_before_the_build() {
    let (got, calls) = build("empty", "", 0, 0);
    let stderr = String::from_utf8_lossy(&got.stderr);
    assert_eq!(got.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("declares no target"), "{stderr}");
    assert_eq!(calls, LISTED);
}

#[test]
fn a_failed_step_keeps_its_status() {
    let (got, calls) = build("list", "a\\n", 101, 0);
    assert_eq!(got.status.code(), Some(101));
    assert_eq!(calls, LISTED);
    let (got, calls) = build("build", "a\\n", 0, 102);
    assert_eq!(got.status.code(), Some(102));
    assert_eq!(calls, BUILT);
}

#[test]
fn explain_prints_both_commands_and_runs_neither() {
    let args = [&["--explain"][..], &BUILD].concat();
    let got = support::run(&args, &[], &[("PATH", "")]);
    let commands = "cargo +nightly-x fuzz list\ncargo +nightly-x fuzz build\n";
    support::held(&args, &got, 0, commands, "");
}
