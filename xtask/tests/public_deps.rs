//! The process-level contract of `cargo xtask public-deps`: the build it runs,
//! the exit status and output of each outcome, and its place in the local bar.
//!
//! `cargo` and `git` are shell-script shims on `PATH`, so nothing here builds
//! rustdoc and this binary is empty off unix.
#![cfg(unix)]

use std::process::Output;

mod support;

/// Records each call, then copies the prepared JSON to where rustdoc writes
/// it. A crate with no file of its own gets the empty API.
const CARGO: &str = r#"#!/bin/sh
printf '%s|%s|%s\n' "$RUSTC_BOOTSTRAP" "$RUSTDOCFLAGS" "$*" >>"$SPATE_FIX/calls"
[ "$2" = "--version" ] && exit "${SPATE_PROBE_CODE:-0}"
prev= target=
for a in "$@"; do
  [ "$prev" = "--target-dir" ] && target=$a && mkdir -p "$target/doc"
  if [ "$prev" = "-p" ]; then
    json=$(printf '%s' "$a" | tr - _).json
    if [ -f "$SPATE_FIX/$json" ]; then
      cp "$SPATE_FIX/$json" "$target/doc/$json"
    elif [ "$a" != "$SPATE_NO_JSON" ]; then
      cp "$SPATE_FIX/empty.json" "$target/doc/$json"
    fi
  fi
  prev=$a
done
cat "$SPATE_FIX/messages"
exit "${SPATE_DOC_CODE:-0}"
"#;

const MESSAGES: &str = r#"{"reason":"compiler-artifact","package_id":"registry+https://i#metrics@0.24.6","filenames":["/t/metrics"]}
{"reason":"compiler-artifact","package_id":"registry+https://i#yaml_serde@0.10.4","filenames":["/t/yaml"]}
{"reason":"compiler-artifact","package_id":"registry+https://i#rdkafka@0.40.0","filenames":["/t/rdkafka"]}
"#;

/// A crate with one function per `(name, foreign id)`, each bounded on the
/// foreign item.
fn api(functions: &[(&str, u32)]) -> String {
    let mut ids = Vec::new();
    let mut index = String::new();
    for (n, (name, foreign)) in functions.iter().enumerate() {
        ids.push((n + 1).to_string());
        index.push_str(&format!(
            r#""{}":{{"crate_id":0,"name":"{name}","inner":{{"function":{{"bounds":[{{"path":"X","id":{foreign},"args":null}}]}}}}}},"#,
            n + 1
        ));
    }
    format!(
        r#"{{"format_version":61,"root":0,
        "index":{{{index}"0":{{"crate_id":0,"name":"api","inner":{{"module":{{"items":[{}]}}}}}}}},
        "paths":{{"100":{{"crate_id":1,"path":["metrics","Counter"]}},
                  "101":{{"crate_id":2,"path":["yaml_serde","value","Value"]}},
                  "102":{{"crate_id":2,"path":["yaml_serde","error","Error"]}},
                  "103":{{"crate_id":3,"path":["rdkafka","Context"]}}}},
        "external_crates":{{"1":{{"name":"metrics","path":"/t/metrics"}},
                            "2":{{"name":"yaml_serde","path":"/t/yaml"}},
                            "3":{{"name":"rdkafka","path":"/t/rdkafka"}}}}}}"#,
        ids.join(",")
    )
}

struct Shim(support::Scratch);

impl Shim {
    /// A tree where the core uses each exception the committed INV-6 names.
    fn new(name: &str) -> Self {
        let dir = support::Scratch::new(&format!("spate-xtask-public-deps-{name}")).unwrap();
        std::fs::create_dir(dir.join("bin")).unwrap();
        support::shim(&dir.join("bin"), "cargo", CARGO);
        let me = Self(dir);
        me.holds("messages", MESSAGES);
        me.holds("empty.json", &api(&[]));
        me.holds(
            "spate_core.json",
            &api(&[("a", 100), ("b", 101), ("c", 102)]),
        );
        me
    }

    fn holds(&self, name: &str, body: &str) {
        std::fs::write(self.0.join(name), body).unwrap();
    }

    fn run(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let mut command = support::xtask();
        command
            .args(args)
            .env("PATH", support::path_with(&self.0.join("bin")))
            .env("SPATE_FIX", self.0.dir())
            .env("CARGO_TARGET_DIR", self.0.join("target"))
            .env_remove("RUSTC_BOOTSTRAP")
            .env_remove("RUSTDOCFLAGS")
            .env_remove("GITHUB_ACTIONS")
            .envs(env.iter().copied());
        command.output().unwrap()
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The channel the stable pin names, which Dependabot moves.
fn pin() -> String {
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../toolchains/stable/rust-toolchain.toml"
    );
    let text = std::fs::read_to_string(file).unwrap();
    let (_, rest) = text.split_once("channel = \"").unwrap();
    rest.split_once('"').unwrap().0.to_owned()
}

/// One build on the pinned toolchain documents every crate, and only it gets
/// `RUSTC_BOOTSTRAP`.
#[test]
fn one_build_on_the_pinned_toolchain_covers_every_crate() {
    let shim = Shim::new("argv");
    let got = shim.run(&["public-deps"], &[]);
    assert_eq!(got.status.code(), Some(0), "{}", text(&got.stderr));

    let pin = pin();
    let calls = std::fs::read_to_string(shim.0.join("calls")).unwrap();
    let calls: Vec<&str> = calls.lines().collect();
    let [probe, build] = calls[..] else {
        panic!("{calls:?}");
    };
    assert_eq!(probe, format!("||+{pin} --version"));
    let (head, packages) = build.split_once(" -p ").unwrap();
    assert_eq!(
        head,
        format!(
            "1|-Z unstable-options --output-format json|+{pin} doc --no-deps --all-features \
             --locked --message-format=json-render-diagnostics --target-dir {}",
            shim.0.join("target/public-deps").display()
        )
    );
    let packages: Vec<&str> = packages.split(" -p ").collect();
    assert!(packages.contains(&"spate-core") && packages.contains(&"spate-kafka"));
    assert_eq!(
        text(&got.stdout),
        format!(
            "public-deps: {} crate(s) hold INV-6 on 0.x dependency types.\n",
            packages.len()
        )
    );
}

#[test]
fn a_violation_is_annotated_and_fails() {
    let shim = Shim::new("violation");
    shim.holds("spate_kafka.json", &api(&[("consume", 103)]));
    let args = ["public-deps"];
    support::held(
        &args,
        &shim.run(&args, &[]),
        1,
        "::error::api::consume names rdkafka::Context in a trait bound, from rdkafka 0.40.0, \
         a 0.x crate (INV-6)\n",
        "xtask: 1 INV-6 check(s) failed\n",
    );
}

/// A failed build reports cargo's status, and a crate rustdoc wrote no JSON
/// for is not skipped.
#[test]
fn a_build_that_gives_nothing_to_read_fails() {
    let shim = Shim::new("build");
    let got = shim.run(&["public-deps"], &[("SPATE_DOC_CODE", "101")]);
    assert_eq!(got.status.code(), Some(101), "{}", text(&got.stderr));
    assert_eq!(text(&got.stdout), "");

    let shim = Shim::new("no-json");
    let got = shim.run(&["public-deps"], &[("SPATE_NO_JSON", "spate-kafka")]);
    assert_eq!(got.status.code(), Some(1));
    let missing = shim.0.join("target/public-deps/doc/spate_kafka.json");
    assert!(
        text(&got.stderr).starts_with(&format!("xtask: {}: ", missing.display())),
        "{}",
        text(&got.stderr)
    );
}

#[test]
fn a_missing_toolchain_names_its_install_command() {
    let shim = Shim::new("toolchain");
    let pin = pin();
    let args = ["public-deps"];
    support::held(
        &args,
        &shim.run(&args, &[("SPATE_PROBE_CODE", "1")]),
        1,
        "",
        &format!("xtask: needs the {pin} toolchain (rustup toolchain install {pin})\n"),
    );
}

/// The full bar runs the check, and so does the scoped one for a diff that
/// touches a crate.
#[test]
fn the_local_bar_runs_the_check() {
    const GIT: &str = "#!/bin/sh\ncase \"$1\" in\nmerge-base) echo base ;;\n\
                       diff) printf 'crates/spate-kafka/src/lib.rs\\0' ;;\nesac\n";
    let shim = Shim::new("bar");
    support::shim(&shim.0.join("bin"), "git", GIT);
    let build = format!("cargo +{} doc --no-deps --all-features", pin());
    for args in [
        &["--explain", "ci"][..],
        &["--explain", "ci", "--since", "origin/main"],
    ] {
        let got = shim.run(args, &[]);
        assert_eq!(got.status.code(), Some(0), "{}", text(&got.stderr));
        let stdout = text(&got.stdout);
        assert_eq!(stdout.matches(&build).count(), 1, "{args:?}: {stdout}");
    }
}
