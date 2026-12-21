//! The process-level contract of `cargo xtask hack`: the commands each form
//! runs, and the cargo versions it refuses.

mod support;

const VERSION: &str = "cargo --version\n";
const FEATURES: &str = "RUSTFLAGS=\"-D warnings\" cargo hack check --workspace --each-feature \
                        --no-dev-deps --exclude spate-xtask --exclude spate-fuzz\n";
const TARGETS: &str = "CARGO_BUILD_WARNINGS=\"deny\" cargo check --workspace --all-targets \
                       --locked --exclude spate-fuzz\n";
const TESTS: &str =
    "cargo nextest run --workspace --locked --exclude spate-xtask --exclude spate-fuzz\n";

/// Both builds deny warnings. The test run builds targets the second command
/// already checked.
#[test]
fn hack_runs_the_part_it_names_or_all_of_them() {
    for (args, commands) in [
        (&["--explain", "hack"][..], &[FEATURES, TARGETS, TESTS][..]),
        (&["--explain", "hack", "features"], &[FEATURES]),
        (&["--explain", "hack", "targets"], &[TARGETS]),
        (&["--explain", "hack", "tests"], &[TESTS]),
    ] {
        let got = support::run(args, &[], &[]);
        support::held(
            args,
            &got,
            0,
            &format!("{VERSION}{}", commands.concat()),
            "",
        );
    }
}

#[test]
fn the_local_bar_runs_every_part() {
    let got = support::run(&["--explain", "ci"], &[], &[]);
    assert_eq!(got.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&got.stdout);
    let all = [VERSION, FEATURES, TARGETS, TESTS].concat();
    assert!(stdout.contains(&all), "{stdout}");
}

/// A cargo that ignores `build.warnings` would pass a build with warnings, so
/// every form stops before it builds.
#[cfg(unix)]
#[test]
fn every_form_refuses_an_old_cargo() {
    let dir = support::Scratch::new("spate-hack-old-cargo").unwrap();
    support::shim(
        dir.dir(),
        "cargo",
        "#!/bin/sh\n\
         [ \"$1\" = --version ] || { echo \"unexpected: cargo $*\" >&2; exit 97; }\n\
         echo 'cargo 1.96.1 (356927216 2026-06-26)'\n",
    );
    let path = support::path_with(dir.dir());
    for args in [
        &["hack"][..],
        &["hack", "features"],
        &["hack", "targets"],
        &["hack", "tests"],
    ] {
        let got = support::run(args, &[], &[("PATH", path.to_str().unwrap())]);
        let stderr = String::from_utf8_lossy(&got.stderr);
        assert_eq!(got.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(
            stderr.contains("the feature matrix needs cargo 1.97 or later"),
            "{args:?}: {stderr}"
        );
        assert!(!stderr.contains("unexpected"), "{args:?}: {stderr}");
    }
}
