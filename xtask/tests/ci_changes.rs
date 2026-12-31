//! The process-level contract of `cargo xtask ci-changes`: the event each run
//! classifies under, the note it prints when a diff cannot be resolved, the
//! bytes it appends to `$GITHUB_OUTPUT`, and the keys `ci.yml` reads back.
//! Also the structure of `ci.yml`, the units it calls and the scheduled
//! workflows.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

mod support;

/// The variables the classifier and its `git` invocations read, cleared so
/// nothing on the host reaches the child.
const READS: [&str; 9] = [
    "EVENT_NAME",
    "BASE_SHA",
    "HEAD_SHA",
    "MERGE_BASE_SHA",
    "MERGE_HEAD_SHA",
    "EVENT_BEFORE",
    "PR_AUTHOR",
    "GITHUB_OUTPUT",
    "GITHUB_ACTIONS",
];

/// The keys the workflow reads, in the order the block writes them.
const KEYS: [&str; 17] = [
    "rust",
    "site",
    "fuzz",
    "container-suites",
    "container-args",
    "semver",
    "semver-pkgs",
    "bench",
    "manifests",
    "advisories",
    "release-tooling",
    "example-image",
    "macos",
    "bench-shards",
    "clickhouse-lanes",
    "s3-lanes",
    "kafka-lanes",
];

/// The block one documentation page selects. Nothing here builds or tests
/// Rust.
const SITE_ONLY: &str = "rust=false\n\
     site=true\n\
     fuzz=false\n\
     container-suites=[]\n\
     container-args=\n\
     semver=false\n\
     semver-pkgs=\n\
     bench=false\n\
     manifests=false\n\
     advisories=false\n\
     release-tooling=false\n\
     example-image=false\n\
     macos=false\n\
     bench-shards=[]\n\
     clickhouse-lanes=[]\n\
     s3-lanes=[]\n\
     kafka-lanes=[]\n";

fn xtask(args: &[&str], env: &[(&str, &str)]) -> Output {
    support::run(args, &READS, env)
}

#[track_caller]
fn held(args: &[&str], env: &[(&str, &str)], code: i32, out: &str, err: &str) {
    support::held(args, &xtask(args, env), code, out, err);
}

/// One key's value in a classification block.
#[track_caller]
fn field<'a>(block: &'a str, key: &str) -> &'a str {
    block
        .lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))
        .unwrap_or_else(|| panic!("no '{key}=' line in:\n{block}"))
}

/// The block a run with no diff to reason about writes, held to the keys the
/// workflow reads and to the jobs it turns on.
fn force_all() -> String {
    let got = xtask(&["ci-changes"], &[("EVENT_NAME", "workflow_dispatch")]);
    assert_eq!(String::from_utf8_lossy(&got.stderr), "", "stderr");
    assert_eq!(got.status.code(), Some(0));
    let block = String::from_utf8(got.stdout).unwrap();
    let keys: Vec<&str> = block
        .lines()
        .map(|line| line.split_once('=').expect("key=value").0)
        .collect();
    assert_eq!(keys, KEYS);
    assert_eq!(field(&block, "rust"), "true");
    assert_eq!(field(&block, "manifests"), "true");
    assert_eq!(field(&block, "advisories"), "true");
    assert_eq!(field(&block, "macos"), "true");
    block
}

/// A pull request whose merge base cannot be resolved says so and classifies
/// as the event that runs everything.
#[test]
fn an_unresolvable_diff_reports_the_fallback_and_runs_everything() {
    held(
        &["ci-changes"],
        &[("EVENT_NAME", "pull_request")],
        0,
        &format!("note: no usable diff; running everything.\n{}", force_all()),
        "",
    );
}

/// A push with no `before..HEAD` to read says so and leaves the manifest and
/// advisories gates on. Nothing else in a push run checks either.
#[test]
fn a_push_with_no_before_fails_the_manifest_gate_closed() {
    held(
        &["ci-changes"],
        &[("EVENT_NAME", "push")],
        0,
        &format!(
            "note: no usable before..HEAD diff; the manifest and advisories gates fail closed.\n{}",
            force_all()
        ),
        "",
    );
}

/// Runs git in `repo` with an identity and no signing, returning trimmed stdout.
fn git(repo: &Path, args: &[&str]) -> String {
    let got = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(got.status.success(), "git {args:?}");
    String::from_utf8(got.stdout).unwrap().trim().to_owned()
}

/// Classifies a push of `before..HEAD` in a scratch repository whose last
/// commit writes `changed`, or nothing when `changed` is `None`.
fn push_of(name: &str, changed: Option<&str>) -> String {
    let scratch = support::Scratch::new(&format!("spate-push-{name}")).unwrap();
    let repo = scratch.dir();
    git(repo, &["init", "-q"]);
    std::fs::write(repo.join("README.md"), "a\n").unwrap();
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "one"]);
    let before = git(repo, &["rev-parse", "HEAD"]);
    if let Some(path) = changed {
        std::fs::write(repo.join(path), "\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", "two"]);
    }
    let git_dir = repo.join(".git");
    let got = xtask(
        &["ci-changes"],
        &[
            ("EVENT_NAME", "push"),
            ("EVENT_BEFORE", &before),
            ("GIT_DIR", git_dir.to_str().unwrap()),
        ],
    );
    let stdout = String::from_utf8(got.stdout).unwrap();
    assert_eq!(got.status.code(), Some(0), "{stdout}");
    stdout
}

/// A push that changes `deny.toml` alone turns the advisories gate on and
/// leaves the manifest gate off, and a push that changes nothing turns both
/// off.
#[test]
fn a_push_selects_the_advisories_gate_on_its_own_diff() {
    let block = push_of("deny", Some("deny.toml"));
    assert_eq!(field(&block, "manifests"), "false");
    assert_eq!(field(&block, "advisories"), "true");
    let block = push_of("empty", None);
    assert_eq!(field(&block, "manifests"), "false");
    assert_eq!(field(&block, "advisories"), "false");
}

/// A path list is classified as a pull request whatever the environment names,
/// so a push run over a documentation page selects the site alone.
#[test]
fn a_path_list_classifies_as_a_pull_request_under_any_event() {
    let dir = Dir::new("a_path_list_classifies_as_a_pull_request_under_any_event");
    let list = dir.write("paths", b"docs/a.md\0");
    held(
        &["ci-changes", "--classify-paths", &list],
        &[("EVENT_NAME", "push")],
        0,
        SITE_ONLY,
        "",
    );
}

/// A pull request's labels select nothing: a documentation page selects the
/// site alone whatever `PR_LABELS` carries.
#[test]
fn a_label_in_the_environment_selects_nothing() {
    let dir = Dir::new("a_label_in_the_environment_selects_nothing");
    let list = dir.write("paths", b"docs/a.md\0");
    held(
        &["ci-changes", "--classify-paths", &list],
        &[("PR_LABELS", "ci: docker,ci: bench")],
        0,
        SITE_ONLY,
        "",
    );
}

/// A merge-queue entry whose base cannot be resolved runs everything, the
/// macOS lane included.
#[test]
fn an_unresolvable_merge_group_runs_everything() {
    held(
        &["ci-changes"],
        &[("EVENT_NAME", "merge_group")],
        0,
        &format!("note: no usable diff; running everything.\n{}", force_all()),
        "",
    );
}

/// A lockfile change selects the macOS lane on a pull request, and a crate
/// source change leaves it to the merge queue.
#[test]
fn a_lockfile_path_reaches_the_macos_block() {
    let dir = Dir::new("a_lockfile_path_reaches_the_macos_block");
    for (paths, macos) in [
        (&b"Cargo.lock\0"[..], "true"),
        (&b"crates/spate-core/src/lib.rs\0"[..], "false"),
    ] {
        let list = dir.write("paths", paths);
        let got = xtask(&["ci-changes", "--classify-paths", &list], &[]);
        assert_eq!(got.status.code(), Some(0));
        let block = String::from_utf8(got.stdout).unwrap();
        assert_eq!(field(&block, "macos"), macos, "{block}");
    }
}

/// A path list that cannot be read names the file and the reason, and writes
/// no block a job could act on.
#[test]
fn a_path_list_that_cannot_be_read_is_refused() {
    let dir = Dir::new("a_path_list_that_cannot_be_read_is_refused");
    let missing = dir.path().join("absent").to_string_lossy().into_owned();
    held(
        &["ci-changes", "--classify-paths", &missing],
        &[("EVENT_NAME", "push")],
        1,
        "",
        &format!("xtask: {missing}: No such file or directory (os error 2)\n"),
    );
}

/// `$GITHUB_OUTPUT` receives the block stdout carried, appended to what the
/// steps before this one wrote.
#[test]
fn the_github_output_file_gains_the_block_that_was_printed() {
    let dir = Dir::new("the_github_output_file_gains_the_block_that_was_printed");
    let list = dir.write("paths", b"docs/a.md\0");
    let earlier = "an-earlier-step=value\n";
    let output = dir.write("github-output", earlier.as_bytes());

    held(
        &["ci-changes", "--classify-paths", &list],
        &[("EVENT_NAME", "push"), ("GITHUB_OUTPUT", &output)],
        0,
        SITE_ONLY,
        "",
    );
    assert_eq!(
        std::fs::read_to_string(&output).unwrap(),
        format!("{earlier}{SITE_ONLY}")
    );
}

/// The `changes` outputs `ci.yml` reads and the keys the classifier writes are
/// the same set. A job gated on a key nothing writes compares the empty string
/// to `'true'` and skips every run; a key nothing reads selects nothing.
///
/// The key runs to the end of its identifier, `_` and digits included, so a
/// `bench_shards` typo fails here rather than truncating to a `bench` that is
/// in `KEYS`.
#[test]
fn the_workflow_and_the_classifier_agree_on_the_output_keys() {
    let text = ci_yml();

    let mut seen: Vec<&str> = Vec::new();
    for prefix in ["needs.changes.outputs.", "steps.classify.outputs."] {
        for (at, _) in text.match_indices(prefix) {
            let rest = &text[at + prefix.len()..];
            let end = rest
                .find(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
                .unwrap_or(rest.len());
            let key = &rest[..end];
            assert!(
                KEYS.contains(&key),
                "{prefix}{key} is read by ci.yml and written by nothing"
            );
            seen.push(key);
        }
    }
    assert!(!seen.is_empty(), "ci.yml reads no classifier output");
    for key in KEYS {
        assert!(
            seen.contains(&key),
            "the classifier writes {key} and ci.yml reads it nowhere"
        );
    }
}

/// Every key reaches the `changes` job's `outputs:` mapping, so a job's `if:`
/// never reads a key the job does not export.
#[test]
fn every_key_is_exported_by_the_changes_job() {
    let text = ci_yml();
    for key in KEYS {
        let line = format!("      {key}: ${{{{ steps.classify.outputs.{key} }}}}");
        assert!(
            text.lines().any(|l| l == line),
            "the changes job does not export {key}"
        );
    }
}

/// `CI gate` needs every other job, so a failing job cannot pass the gate.
#[test]
fn ci_gate_needs_every_job() {
    let text = ci_yml();
    let body = &text[text.find("\njobs:\n").unwrap()..];
    let jobs: Vec<&str> = body
        .lines()
        .filter_map(|l| l.strip_prefix("  ")?.strip_suffix(':'))
        .filter(|k| !k.starts_with(' ') && !k.starts_with('#') && *k != "ci-gate")
        .collect();
    let gate = &body[body.find("\n  ci-gate:\n").unwrap()..];
    let needs = gate
        .lines()
        .find_map(|l| l.trim().strip_prefix("needs: ["))
        .unwrap()
        .trim_end_matches(']');
    let needs: Vec<&str> = needs.split(", ").collect();
    assert!(!jobs.is_empty());
    for job in &jobs {
        assert!(needs.contains(job), "CI gate does not need {job}");
    }
}

/// The text of `ci.yml`.
fn ci_yml() -> String {
    std::fs::read_to_string(workflows().join("ci.yml")).unwrap()
}

/// `.github/workflows` in this checkout.
fn workflows() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join(".github/workflows")
}

fn yaml(text: &str) -> serde_yaml::Value {
    serde_yaml::from_str(text).unwrap()
}

/// One job of `ci.yml` that calls a workflow in this directory.
struct Unit {
    caller: String,
    caller_job: serde_yaml::Value,
    file: String,
    text: String,
}

/// Each workflow `ci.yml` calls by local path, with the job that calls it.
fn ci_units() -> Vec<Unit> {
    let ci = yaml(&ci_yml());
    let jobs = ci["jobs"].as_mapping().unwrap();
    jobs.iter()
        .filter_map(|(caller, job)| {
            let uses = job["uses"].as_str()?;
            let file = uses.strip_prefix("./.github/workflows/")?.to_owned();
            let text = std::fs::read_to_string(workflows().join(&file)).unwrap();
            Some(Unit {
                caller: caller.as_str().unwrap().to_owned(),
                caller_job: job.clone(),
                file,
                text,
            })
        })
        .collect()
}

/// Each `inputs.<key>` the text reads, the key running to the end of its
/// identifier.
fn inputs_read(text: &str) -> Vec<&str> {
    text.match_indices("inputs.")
        .map(|(at, _)| {
            let rest = &text[at + "inputs.".len()..];
            let end = rest
                .find(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
                .unwrap_or(rest.len());
            &rest[..end]
        })
        .collect()
}

/// The inputs a unit declares for a caller other than `ci.yml`, each with a
/// default `ci.yml` leaves in place.
const DEFAULTED_INPUTS: [(&str, &str); 2] =
    [("perf.yml", "toolchain"), ("perf.yml", "base-toolchain")];

/// Every input a unit reads is a string input it declares as required, named
/// for a classifier key, and passed by its caller from that key. A boolean
/// input compared with `'true'` is always false, and a dropped `with:` line
/// reads as the empty string; either skips the job with `CI gate` green.
#[test]
fn every_unit_input_is_declared_passed_and_read() {
    let units = ci_units();
    assert!(!units.is_empty(), "ci.yml calls no unit");
    for unit in &units {
        let file = &unit.file;
        let parsed = yaml(&unit.text);
        let declared = parsed["on"]["workflow_call"]["inputs"]
            .as_mapping()
            .cloned()
            .unwrap_or_default();
        let read = inputs_read(&unit.text);
        for key in &read {
            assert!(
                declared.contains_key(*key),
                "{file} reads inputs.{key} and does not declare it"
            );
        }
        for (key, spec) in &declared {
            let key = key.as_str().unwrap();
            if DEFAULTED_INPUTS.contains(&(file.as_str(), key)) {
                assert_eq!(spec["type"].as_str(), Some("string"), "{file}: {key}");
                assert!(spec["default"].is_string(), "{file}: {key}");
                assert!(read.contains(&key), "{file}: {key}");
                assert!(unit.caller_job["with"].get(key).is_none(), "{key}");
                continue;
            }
            assert!(
                KEYS.contains(&key),
                "{file} declares {key}, not a classifier key"
            );
            assert_eq!(spec["type"].as_str(), Some("string"), "{file}: {key}");
            assert_eq!(spec["required"].as_bool(), Some(true), "{file}: {key}");
            assert!(
                read.contains(&key),
                "{file} declares {key} and reads it nowhere"
            );
            assert_eq!(
                unit.caller_job["with"][key].as_str(),
                Some(format!("${{{{ needs.changes.outputs.{key} }}}}").as_str()),
                "{} does not pass {key} to {file}",
                unit.caller
            );
        }
        if !declared.is_empty() {
            let needs = &unit.caller_job["needs"];
            let waits = needs.as_str() == Some("changes")
                || needs
                    .as_sequence()
                    .is_some_and(|n| n.iter().any(|j| j.as_str() == Some("changes")));
            assert!(
                waits,
                "{} reads needs.changes.outputs without needing changes",
                unit.caller
            );
        }
        if let Some(with) = unit.caller_job["with"].as_mapping() {
            for key in with.keys() {
                assert!(
                    declared.contains_key(key),
                    "{} passes an undeclared {key:?}",
                    unit.caller
                );
            }
        }
    }
}

/// A unit runs only as a call, and every callable workflow here has a caller.
/// `concurrency` stays on `ci.yml`, whose group every unit shares.
#[test]
fn every_unit_is_called_from_ci_and_runs_only_there() {
    let units = ci_units();
    assert!(!units.is_empty(), "ci.yml calls no unit");
    for unit in &units {
        let parsed = yaml(&unit.text);
        let on: Vec<&str> = parsed["on"]
            .as_mapping()
            .unwrap()
            .keys()
            .map(|k| k.as_str().unwrap())
            .collect();
        assert_eq!(on, ["workflow_call"], "{} has another trigger", unit.file);
        assert!(
            !unit.text.contains("concurrency:"),
            "{} sets its own concurrency",
            unit.file
        );
    }
    let mut texts = Vec::new();
    for entry in std::fs::read_dir(workflows()).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        texts.push((name, std::fs::read_to_string(&path).unwrap()));
    }
    for (name, text) in &texts {
        if yaml(text)["on"].get("workflow_call").is_none() {
            continue;
        }
        let call = format!("uses: ./.github/workflows/{name}");
        assert!(
            texts.iter().any(|(_, t)| t.contains(&call)),
            "nothing calls {name}"
        );
    }
}

/// Whether a `permissions:` value hands out an OIDC token, by name or through
/// `write-all`.
fn grants_id_token(permissions: &serde_yaml::Value) -> bool {
    match permissions {
        serde_yaml::Value::String(all) => all == "write-all",
        serde_yaml::Value::Mapping(map) => map.contains_key("id-token"),
        _ => false,
    }
}

/// No job `ci.yml` runs holds a deployment credential: none enters an
/// environment, is granted an OIDC token at the job or the workflow level, or
/// reads a Cloudflare secret, and no unit takes the name of a workflow that
/// does.
#[test]
fn no_ci_unit_enters_an_environment() {
    let deployers = [
        "release.yml",
        "release-build.yml",
        "nightly.yml",
        "weekly.yml",
    ];
    for name in deployers {
        assert!(workflows().join(name).is_file(), "{name} does not exist");
    }
    let units = ci_units();
    assert!(!units.is_empty(), "ci.yml calls no unit");
    let mut files = vec![("ci.yml".to_owned(), ci_yml())];
    files.extend(units.into_iter().map(|u| (u.file, u.text)));
    for (file, text) in &files {
        assert!(!deployers.contains(&file.as_str()), "ci.yml calls {file}");
        assert!(
            !text.contains("secrets.CLOUDFLARE_"),
            "{file} reads a Cloudflare secret"
        );
        let parsed = yaml(text);
        assert!(
            !grants_id_token(&parsed["permissions"]),
            "{file} grants every job an OIDC token"
        );
        for (job, body) in parsed["jobs"].as_mapping().unwrap() {
            let job = job.as_str().unwrap();
            assert!(
                body.get("environment").is_none(),
                "{file}: {job} enters an environment"
            );
            assert!(
                !grants_id_token(&body["permissions"]),
                "{file}: {job} requests an OIDC token"
            );
        }
    }
}

/// The changelog and licence checks run in a unit only `CI gate` waits on, so a
/// missing release note fails the gate without skipping the test tier.
#[test]
fn tier_two_does_not_wait_on_the_changelog() {
    let units = ci_units();
    let jobs_of = |u: &Unit| -> Vec<String> {
        yaml(&u.text)["jobs"]
            .as_mapping()
            .unwrap()
            .keys()
            .map(|k| k.as_str().unwrap().to_owned())
            .collect()
    };
    let policy = units
        .iter()
        .find(|u| jobs_of(u).iter().any(|j| j == "changelog"))
        .expect("no unit holds the changelog job");
    assert!(
        jobs_of(policy).iter().any(|j| j == "deny"),
        "deny is not beside changelog"
    );
    for unit in &units {
        let needs = &unit.caller_job["needs"];
        let waits = match needs {
            serde_yaml::Value::String(one) => one == &policy.caller,
            serde_yaml::Value::Sequence(all) => all
                .iter()
                .any(|n| n.as_str() == Some(policy.caller.as_str())),
            _ => false,
        };
        assert!(!waits, "{} waits on {}", unit.caller, policy.caller);
    }
}

/// `CI gate` keeps the context name the ruleset requires, runs whatever its
/// dependencies did unless the run was cancelled, and fails on `cancelled`.
#[test]
fn the_gate_keeps_its_name_condition_and_cancel_rule() {
    let ci = yaml(&ci_yml());
    let gate = &ci["jobs"]["ci-gate"];
    assert_eq!(gate["name"].as_str(), Some("CI gate"));
    assert_eq!(gate["if"].as_str(), Some("${{ !cancelled() }}"));
    let script = gate["steps"][0]["run"].as_str().unwrap();
    assert!(
        script.contains(r#".value.result == "cancelled""#),
        "{script}"
    );
    let bad = script
        .split(r#"if [ -n "$bad" ]; then"#)
        .nth(1)
        .expect("the gate tests no bad result");
    assert!(
        bad.lines()
            .take_while(|l| l.trim() != "fi")
            .any(|l| l.trim() == "exit 1"),
        "the gate does not fail on a bad result"
    );
}

/// `setup-rust` sets the debuginfo level every job builds with before the
/// cache step hashes `CARGO*` variables into its key, and no workflow it serves
/// sets them at the top, where a called workflow would not see them.
#[test]
fn setup_rust_exports_the_profile_env_before_the_cache() {
    let action =
        std::fs::read_to_string(workflows().join("../actions/setup-rust/action.yml")).unwrap();
    let steps = yaml(&action)["runs"]["steps"]
        .as_sequence()
        .unwrap()
        .clone();
    let export = steps
        .iter()
        .position(|s| {
            s["run"].as_str().is_some_and(|r| {
                r.contains(r#">>"$GITHUB_ENV""#)
                    && r.contains("CARGO_TERM_COLOR=always")
                    && r.contains("CARGO_PROFILE_DEV_DEBUG=line-tables-only")
                    && r.contains("CARGO_PROFILE_TEST_DEBUG=line-tables-only")
            })
        })
        .expect("setup-rust exports no CARGO_PROFILE_* debuginfo level");
    let cache = steps
        .iter()
        .position(|s| {
            s["uses"]
                .as_str()
                .is_some_and(|u| u.starts_with("Swatinem/rust-cache@"))
        })
        .expect("setup-rust has no rust-cache step");
    assert!(export < cache, "the export follows the cache step");
    let mut files = vec![("ci.yml".to_owned(), ci_yml())];
    files.extend(ci_units().into_iter().map(|u| (u.file, u.text)));
    files.extend(SCHEDULED.map(|f| (f.to_owned(), read_workflow(f))));
    for (file, text) in &files {
        assert!(
            yaml(text).get("env").is_none(),
            "{file} sets a workflow-level env"
        );
    }
}

/// The `containers` job frees the disk after its checkout and before anything
/// writes to it: the cache restore, the image pulls and the nested build in
/// `tls_system_ca` all share the runner's disk.
#[test]
fn containers_job_frees_disk_before_its_suites() {
    let parsed = yaml(&read_workflow("containers.yml"));
    let steps = parsed["jobs"]["containers"]["steps"]
        .as_sequence()
        .expect("containers has no steps");
    let checkout = step_at(steps, "checkout", |s| {
        s["uses"]
            .as_str()
            .is_some_and(|u| u.starts_with("actions/checkout@"))
    });
    let free = step_at(steps, "free-disk", |s| {
        s["uses"].as_str() == Some("./.github/actions/free-disk")
    });
    let setup = step_at(steps, "setup-rust", |s| {
        s["uses"].as_str() == Some("./.github/actions/setup-rust")
    });
    let suites = step_at(steps, "Container suites", |s| {
        s["name"].as_str() == Some("Container suites")
    });
    assert!(
        checkout < free && free < setup && setup < suites,
        "containers runs checkout, free-disk, setup-rust and the suites at {checkout}, {free}, {setup}, {suites}"
    );

    let action = yaml(
        &std::fs::read_to_string(workflows().join("../actions/free-disk/action.yml")).unwrap(),
    );
    let removes = action["runs"]["steps"]
        .as_sequence()
        .unwrap()
        .iter()
        .any(|s| s["run"].as_str().is_some_and(|r| r.contains("sudo rm -rf")));
    assert!(
        removes,
        "free-disk does not remove the preinstalled toolchains"
    );
}

/// The position of the first step matching `wanted` in a job, panicking with
/// `what` when none does.
fn step_at(
    steps: &[serde_yaml::Value],
    what: &str,
    wanted: impl Fn(&serde_yaml::Value) -> bool,
) -> usize {
    steps
        .iter()
        .position(wanted)
        .unwrap_or_else(|| panic!("containers has no {what} step"))
}

/// The workflows that run on a cron.
const SCHEDULED: [&str; 2] = ["nightly.yml", "weekly.yml"];

/// The repository workflow a job calls, when it calls one.
fn called_workflow(job: &serde_yaml::Value) -> Option<&str> {
    job["uses"].as_str()?.strip_prefix("./.github/workflows/")
}

/// The text of one file in `.github/workflows`.
fn read_workflow(name: &str) -> String {
    let path = workflows().join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// Each job key of a parsed workflow, with its body.
fn jobs(parsed: &serde_yaml::Value) -> Vec<(String, serde_yaml::Value)> {
    parsed["jobs"]
        .as_mapping()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.as_str().unwrap().to_owned(), v.clone()))
        .collect()
}

/// The steps of a job, which must have some.
fn steps(job: &serde_yaml::Value) -> &[serde_yaml::Value] {
    job["steps"].as_sequence().expect("the job has steps")
}

/// The step that carries `wanted` as its `id` or `name`.
#[track_caller]
fn step_named<'a>(steps: &'a [serde_yaml::Value], wanted: &str) -> &'a serde_yaml::Value {
    steps
        .iter()
        .find(|s| {
            [&s["id"], &s["name"]]
                .iter()
                .any(|k| k.as_str() == Some(wanted))
        })
        .unwrap_or_else(|| panic!("the job has no step {wanted}"))
}

/// Whether a step files an issue through the shared action.
fn files_issue(step: &serde_yaml::Value) -> bool {
    step["uses"].as_str() == Some("./.github/actions/file-issue")
}

/// The gate and the title of each step that files an issue, in order.
fn filings(steps: &[serde_yaml::Value]) -> Vec<(&str, &str)> {
    steps
        .iter()
        .filter(|s| files_issue(s))
        .map(|s| {
            (
                s["if"].as_str().unwrap(),
                s["with"]["title"].as_str().unwrap(),
            )
        })
        .collect()
}

/// A job's `needs`, whether written as one name or a list.
fn needs(job: &serde_yaml::Value) -> Vec<String> {
    match &job["needs"] {
        serde_yaml::Value::String(one) => vec![one.clone()],
        serde_yaml::Value::Sequence(all) => {
            all.iter().map(|n| n.as_str().unwrap().to_owned()).collect()
        }
        _ => Vec::new(),
    }
}

/// The step of `job` that installs the Rust toolchain.
#[track_caller]
fn setup_rust<'a>(label: &str, job: &'a serde_yaml::Value) -> &'a serde_yaml::Value {
    job["steps"]
        .as_sequence()
        .unwrap()
        .iter()
        .find(|s| s["uses"].as_str() == Some("./.github/actions/setup-rust"))
        .unwrap_or_else(|| panic!("the {label} job runs setup-rust"))
}

/// The docs.rs job builds on the latest nightly, as docs.rs does, so a nightly
/// that breaks rustdoc fails CI before a release publishes against it.
#[test]
fn the_docsrs_job_builds_on_the_latest_nightly() {
    let tests = yaml(&read_workflow("tests.yml"));
    let docsrs = &tests["jobs"]["docsrs"];
    assert_eq!(docsrs["if"].as_str(), Some("inputs.rust == 'true'"));
    assert!(docsrs["timeout-minutes"].as_u64().is_some());
    lets_no_failure_through("docsrs", docsrs, None);
    let steps = docsrs["steps"].as_sequence().unwrap();
    let setup = setup_rust("docsrs", docsrs);
    assert_eq!(setup["with"]["toolchain"].as_str(), Some("nightly"));
    assert!(setup["with"].get("toolchain-file").is_none(), "{setup:?}");
    assert!(
        steps
            .iter()
            .any(|s| s["run"].as_str() == Some("cargo xtask docsrs")),
        "{steps:?}"
    );
}

/// The INV-6 job builds on the pinned stable toolchain, because the format it
/// reads changes between Rust releases.
#[test]
fn the_public_deps_job_builds_on_the_pinned_stable() {
    let tests = yaml(&read_workflow("tests.yml"));
    let job = &tests["jobs"]["public-deps"];
    assert_eq!(job["if"].as_str(), Some("inputs.rust == 'true'"));
    assert!(job["timeout-minutes"].as_u64().is_some());
    lets_no_failure_through("public-deps", job, None);
    let steps = job["steps"].as_sequence().unwrap();
    let setup = setup_rust("public-deps", job);
    assert_eq!(
        setup["with"]["toolchain-file"].as_str(),
        Some("toolchains/stable/rust-toolchain.toml")
    );
    assert!(
        steps
            .iter()
            .any(|s| s["run"].as_str() == Some("cargo xtask public-deps")),
        "{steps:?}"
    );
}

/// Both semver jobs install the toolchain `cargo xtask semver-checks` runs on.
/// They read the build cache `public-deps` writes on that toolchain, and never
/// write it. The baseline job runs on no pull request, so a mistake in it would
/// first fail after the merge.
#[test]
fn the_semver_jobs_build_on_the_pinned_stable() {
    let checks = yaml(&read_workflow("release-checks.yml"));
    for name in ["semver", "semver-baseline"] {
        let setup = setup_rust(name, &checks["jobs"][name]);
        for (key, value) in [
            ("toolchain-file", "toolchains/stable/rust-toolchain.toml"),
            ("shared-key", "public-deps"),
            ("cache-save", "never"),
        ] {
            assert_eq!(setup["with"][key].as_str(), Some(value), "{name}: {key}");
        }
    }
}

/// Each toolchain pin a workflow step names is a file in the repository.
/// `nightly.yml` runs on no pull request, so a wrong path there would first
/// fail after the merge.
#[test]
fn every_toolchain_file_a_step_names_exists() {
    let root = workflows().join("../..");
    let mut named = 0;
    for entry in std::fs::read_dir(workflows()).unwrap() {
        let file = entry.unwrap().file_name().into_string().unwrap();
        for (job, body) in jobs(&yaml(&read_workflow(&file))) {
            for step in body["steps"].as_sequence().into_iter().flatten() {
                let Some(pin) = step["with"]["toolchain-file"].as_str() else {
                    continue;
                };
                assert!(root.join(pin).is_file(), "{file} {job}: {pin}");
                named += 1;
            }
        }
    }
    assert!(named > 0, "no step names a toolchain file");
}

/// Neither `job` nor a step of it carries `continue-on-error`, which turns a
/// failure into a success `CI gate` cannot see. The step whose `id` is
/// `exempt` alone may.
#[track_caller]
fn lets_no_failure_through(label: &str, job: &serde_yaml::Value, exempt: Option<&str>) {
    assert!(job.get("continue-on-error").is_none(), "{label}");
    if let Some(file) = called_workflow(job) {
        for (name, called) in jobs(&yaml(&read_workflow(file))) {
            lets_no_failure_through(&format!("{label}: {file} {name}"), &called, None);
        }
        return;
    }
    for step in job["steps"].as_sequence().unwrap() {
        if exempt.is_some_and(|id| step["id"].as_str() == Some(id)) {
            continue;
        }
        assert!(step.get("continue-on-error").is_none(), "{label}: {step:?}");
    }
}

/// Each scheduled workflow fires on one cron or a manual dispatch, so no job
/// has to work out which cron started the run.
#[test]
fn each_scheduled_workflow_has_one_cron_and_a_dispatch() {
    for file in SCHEDULED {
        let text = read_workflow(file);
        let parsed = yaml(&text);
        let on: Vec<&str> = parsed["on"]
            .as_mapping()
            .unwrap()
            .keys()
            .map(|k| k.as_str().unwrap())
            .collect();
        assert_eq!(on, ["schedule", "workflow_dispatch"], "{file}");
        assert_eq!(
            parsed["on"]["schedule"].as_sequence().map(Vec::len),
            Some(1),
            "{file} has more than one cron"
        );
        assert!(
            !text.contains("github.event.schedule"),
            "{file} reads which cron fired"
        );
        assert!(
            parsed["jobs"].get("plan").is_none(),
            "{file} has a plan job"
        );
    }
}

/// A cron run leaves `inputs.tier` empty, so every nightly job is gated on not
/// being a `docs` dispatch. A gate on `== 'nightly'` would skip the whole night
/// and report green.
#[test]
fn the_nightly_jobs_run_when_the_cron_leaves_the_tier_empty() {
    let parsed = yaml(&read_workflow("nightly.yml"));
    let tier = &parsed["on"]["workflow_dispatch"]["inputs"]["tier"];
    assert_eq!(tier["default"].as_str(), Some("nightly"));
    let options: Vec<&str> = tier["options"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|o| o.as_str().unwrap())
        .collect();
    assert_eq!(options, ["nightly", "docs"]);
    let ungated = [
        "docs-build",
        "docs-deploy",
        "publish-dry-run-report",
        "report",
    ];
    assert!(
        parsed["jobs"]["docs-build"].get("if").is_none(),
        "docs-build does not run on every trigger"
    );
    for (name, job) in jobs(&parsed) {
        let cond = job["if"].as_str().unwrap_or("").trim();
        if ungated.contains(&name.as_str()) {
            assert!(
                !cond.contains("inputs.tier"),
                "nightly.yml: {name} reads the tier"
            );
        } else {
            assert_eq!(cond, "inputs.tier != 'docs'", "nightly.yml: {name}");
        }
    }
    assert!(
        !read_workflow("weekly.yml").contains("inputs."),
        "weekly.yml reads an input"
    );
}

/// Each scheduled job runs in the file whose cadence its purpose needs.
#[test]
fn each_scheduled_job_runs_in_one_file() {
    let keys = |file| -> Vec<String> {
        let mut k: Vec<String> = jobs(&yaml(&read_workflow(file)))
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        k.sort();
        k
    };
    assert_eq!(
        keys("nightly.yml"),
        [
            "advisories",
            "attribution",
            "docs-build",
            "docs-deploy",
            "examples-containers",
            "fuzz",
            "long-run-containers",
            "loom",
            "minimal-versions",
            "osv",
            "publish-dry-run",
            "publish-dry-run-report",
            "release-verify",
            "report",
        ]
    );
    assert_eq!(
        keys("weekly.yml"),
        [
            "bench",
            "beta",
            "beta-counts",
            "beta-counts-plan",
            "beta-counts-report",
            "coverage-containers",
            "features-powerset",
            "powerset-plan",
            "report",
            "threads",
        ]
    );
}

/// The thread check runs in two places. On a pull request the counted tier
/// flags, it runs advisory, so a verdict passes and a broken check fails
/// `CI gate`. Weekly it gates, and the weekly report files its failure. The
/// workflow itself files nothing and holds no write permission.
#[test]
fn the_thread_check_runs_on_the_flag_and_weekly() {
    let perf = yaml(&read_workflow("perf.yml"));
    let flagged = &perf["jobs"]["perf-threads"];
    assert_eq!(called_workflow(flagged), Some("threads.yml"));
    assert_eq!(needs(flagged), ["perf-report"]);
    assert_eq!(flagged["with"]["advisory"].as_bool(), Some(true));
    let cond = flagged["if"]
        .as_str()
        .expect("perf-threads has a condition");
    for part in [
        "!cancelled()",
        "github.event_name == 'pull_request'",
        "needs.perf-report.outputs.has_regressions == 'true'",
        "inputs.base-toolchain == ''",
    ] {
        assert!(
            cond.contains(part),
            "perf-threads runs without {part}: {cond}"
        );
    }
    assert_eq!(
        perf["jobs"]["perf-report"]["outputs"]["has_regressions"].as_str(),
        Some("${{ steps.flag.outputs.has_regressions }}")
    );

    let weekly = yaml(&read_workflow("weekly.yml"));
    let gating = &weekly["jobs"]["threads"];
    assert_eq!(called_workflow(gating), Some("threads.yml"));
    assert_eq!(gating["with"]["advisory"].as_bool(), Some(false));
    assert!(needs(&weekly["jobs"]["report"]).contains(&"threads".to_owned()));

    let threads = read_workflow("threads.yml");
    let parsed = yaml(&threads);
    assert_eq!(parsed["permissions"]["contents"].as_str(), Some("read"));
    assert_eq!(parsed["permissions"].as_mapping().map(|m| m.len()), Some(1));
    assert!(!threads.contains("secrets."), "threads.yml reads a secret");
}

/// In each scheduled workflow a failed job files one issue: its own, the one
/// the job that needs it files, or the `report` job's, under a title that
/// names the workflow.
#[test]
fn every_scheduled_job_reports_its_failure_once() {
    let mut titles = Vec::new();
    for file in SCHEDULED {
        let parsed = yaml(&read_workflow(file));
        let all = jobs(&parsed);
        // A job that calls a workflow has no steps of its own, so the called
        // workflow must file nothing.
        for (name, job) in &all {
            if let Some(called) = called_workflow(job) {
                let text = read_workflow(called);
                for filing in ["file-issue", "gh issue", "issues: write"] {
                    assert!(
                        !text.contains(filing),
                        "{file}: {name} calls {called}: {filing}"
                    );
                }
            }
        }
        let files_own = |job: &serde_yaml::Value| {
            job["steps"].as_sequence().is_some_and(|steps| {
                steps.iter().any(|s| {
                    files_issue(s)
                        || s["run"]
                            .as_str()
                            .is_some_and(|r| r.contains("gh issue create"))
                })
            })
        };
        let mut reported: Vec<String> = Vec::new();
        for (name, job) in &all {
            if name != "report" && files_own(job) {
                reported.push(name.clone());
                reported.extend(needs(job));
            }
        }
        let report = &parsed["jobs"]["report"];
        let report_needs = needs(report);
        for (name, _) in &all {
            if name == "report" {
                continue;
            }
            let in_report = report_needs.contains(name);
            let elsewhere = reported.contains(name);
            assert!(
                in_report != elsewhere,
                "{file}: {name} is reported {}",
                if in_report { "twice" } else { "nowhere" }
            );
        }
        for need in &report_needs {
            assert!(
                all.iter().any(|(n, _)| n == need),
                "{file}: report needs {need}"
            );
        }
        let title = report["steps"]
            .as_sequence()
            .unwrap()
            .iter()
            .find_map(|s| s["with"]["title"].as_str())
            .unwrap()
            .to_owned();
        let tier = file.trim_end_matches(".yml");
        assert!(title.to_lowercase().contains(tier), "{file}: {title}");
        titles.push(title);
    }
    assert_ne!(titles[0], titles[1]);
}

/// A job that files an issue about the jobs it needs runs when one of them
/// failed. Without `always()` its `if` is ANDed with `success()`, so it would
/// skip exactly then.
#[test]
fn each_scheduled_reporter_runs_when_a_need_failed() {
    for file in SCHEDULED {
        for (name, job) in jobs(&yaml(&read_workflow(file))) {
            // A job that calls a workflow has no steps, and files nothing itself.
            let Some(steps) = job["steps"].as_sequence() else {
                continue;
            };
            if needs(&job).is_empty() {
                continue;
            }
            if !steps.iter().any(files_issue) {
                continue;
            }
            let cond = job["if"].as_str().unwrap_or("");
            assert!(
                cond.trim_start().starts_with("always() &&"),
                "{file}: {name} skips when a job it needs fails"
            );
        }
    }
}

/// A limit written as a number, or as `${{ matrix.<key> }}` read from `row`.
fn minutes(limit: &serde_yaml::Value, row: &serde_yaml::Value) -> u64 {
    if let Some(n) = limit.as_u64() {
        return n;
    }
    let expr = limit
        .as_str()
        .expect("a limit is a number or an expression");
    let key = expr
        .trim()
        .strip_prefix("${{ matrix.")
        .and_then(|k| k.strip_suffix(" }}"))
        .unwrap_or_else(|| panic!("{expr} names no matrix key"));
    row[key]
        .as_u64()
        .unwrap_or_else(|| panic!("the row has no number at {key}"))
}

/// The step that runs `bench ab` times out below its job in every matrix row,
/// and the step that writes the job summary runs under `always()`, so a failed
/// or cut measurement still reports what the kept legs hold.
#[test]
fn the_weekly_summary_runs_after_a_cut_measurement() {
    let parsed = yaml(&read_workflow("weekly.yml"));
    let job = &parsed["jobs"]["bench"];
    let steps = job["steps"].as_sequence().unwrap();
    let run = |s: &serde_yaml::Value| s["run"].as_str().unwrap_or("").to_owned();
    let measure = steps
        .iter()
        .find(|s| run(s).contains("cargo xtask bench ab "))
        .expect("a step runs bench ab");
    let summary = steps
        .iter()
        .find(|s| run(s).contains("GITHUB_STEP_SUMMARY"))
        .expect("a step writes the summary");
    let rows = job["strategy"]["matrix"]["include"]
        .as_sequence()
        .expect("the job runs a matrix of rows");
    assert!(!rows.is_empty());
    for row in rows {
        let job_limit = minutes(&job["timeout-minutes"], row);
        let step_limit = minutes(&measure["timeout-minutes"], row);
        assert!(
            step_limit < job_limit,
            "{row:?}: {step_limit} >= {job_limit}"
        );
    }
    let cond = summary["if"].as_str().unwrap_or("");
    assert!(cond.trim_start().starts_with("always() &&"), "{cond}");
    assert!(
        run(summary).contains("bench compare"),
        "the summary re-renders from the legs"
    );
}

/// The weekly bench's rows split the targets on one package: exactly one row
/// measures only that package and another measures everything else, so no
/// target is measured twice or left out. Each row's side is read through the
/// row name the script branches on, so a renamed row cannot drop a side. The
/// `bench check` step names a row that exists.
#[test]
fn the_weekly_bench_rows_split_on_one_package() {
    let parsed = yaml(&read_workflow("weekly.yml"));
    let job = &parsed["jobs"]["bench"];
    let package = job["env"]["PIPELINE"]
        .as_str()
        .expect("the job names the package");
    assert!(!package.is_empty());
    let rows: Vec<&str> = job["strategy"]["matrix"]["include"]
        .as_sequence()
        .expect("the job runs a matrix of rows")
        .iter()
        .map(|row| row["name"].as_str().expect("each row is named"))
        .collect();
    let steps = job["steps"].as_sequence().unwrap();
    let run = |s: &serde_yaml::Value| s["run"].as_str().unwrap_or("").to_owned();
    let measure = steps
        .iter()
        .map(run)
        .find(|r| r.contains("cargo xtask bench ab "))
        .expect("a step runs bench ab");
    let lines: Vec<&str> = measure.lines().map(str::trim).collect();
    let at = lines
        .iter()
        .position(|l| l.starts_with(r#"if [ "$ROW" = "#))
        .expect("the script branches on the row");
    let narrowed = lines[at]
        .strip_prefix(r#"if [ "$ROW" = "#)
        .and_then(|rest| rest.strip_suffix(" ]; then"))
        .expect("the branch compares the row with one name");
    assert_eq!((lines[at + 2], lines[at + 4]), ("else", "fi"));
    let side = |line: &str| {
        assert!(line.starts_with("cargo xtask bench ab "), "{line}");
        if line.contains(r#"--package "$PIPELINE""#) {
            "package"
        } else if line.contains(r#"--exclude "$PIPELINE""#) {
            "exclude"
        } else {
            panic!("an invocation selects no side of the split: {line}")
        }
    };
    let (then, otherwise) = (side(lines[at + 1]), side(lines[at + 3]));
    let mut sides: Vec<&str> = rows
        .iter()
        .map(|&row| if row == narrowed { then } else { otherwise })
        .collect();
    sides.sort_unstable();
    assert_eq!(sides, ["exclude", "package"], "rows {rows:?}");

    let check = steps
        .iter()
        .find(|s| run(s).trim() == "cargo xtask bench check")
        .expect("a step runs bench check");
    let only = check["if"]
        .as_str()
        .and_then(|cond| cond.trim().strip_prefix("matrix.name == '"))
        .and_then(|rest| rest.strip_suffix('\''))
        .expect("bench check runs in one named row");
    assert!(rows.contains(&only), "{only} is not a row of {rows:?}");
}

/// Each scheduled workflow queues a second run behind the first and never
/// cancels one: a cancelled run ends `cancelled`, which its `report` job does
/// not file, and a release's docs dispatch waits for a running night.
#[test]
fn each_scheduled_workflow_queues_and_never_cancels() {
    for file in SCHEDULED {
        let parsed = yaml(&read_workflow(file));
        let group = format!("{}-${{{{ github.ref }}}}", file.trim_end_matches(".yml"));
        assert_eq!(
            parsed["concurrency"]["group"].as_str(),
            Some(group.as_str()),
            "{file}"
        );
        assert_eq!(
            parsed["concurrency"]["cancel-in-progress"].as_bool(),
            Some(false),
            "{file}"
        );
    }
}

/// The site deploy is the one job that enters `cloudflare-workers`, and it keeps
/// the posture a production credential needs: read-only token, `main` only,
/// serialised and never cancelled, no checkout or restored cache, an artifact
/// from its own run, and npm lifecycle scripts off around the token.
#[test]
fn the_docs_deploy_holds_its_credential_alone() {
    let mut deployers = Vec::new();
    for entry in std::fs::read_dir(workflows()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("yml") {
            continue;
        }
        let file = path.file_name().unwrap().to_str().unwrap().to_owned();
        let parsed = yaml(&std::fs::read_to_string(&path).unwrap());
        for (name, job) in jobs(&parsed) {
            let env = job["environment"]["name"]
                .as_str()
                .or_else(|| job["environment"].as_str());
            if env == Some("cloudflare-workers") {
                deployers.push((file.clone(), name.clone(), job.clone()));
            } else {
                assert!(
                    !serde_yaml::to_string(&job)
                        .unwrap()
                        .contains("secrets.CLOUDFLARE_"),
                    "{file}: {name} reads a Cloudflare secret"
                );
            }
        }
    }
    assert_eq!(deployers.len(), 1, "jobs entering cloudflare-workers");
    let (file, name, job) = &deployers[0];
    assert_eq!(
        (file.as_str(), name.as_str()),
        ("nightly.yml", "docs-deploy")
    );
    assert_eq!(job["permissions"], yaml("contents: read"));
    assert_eq!(
        job["if"].as_str().map(str::trim),
        Some("github.ref == 'refs/heads/main'"),
        "the deploy runs off main"
    );
    assert!(needs(job).contains(&"docs-build".to_owned()));
    assert_eq!(
        job["concurrency"],
        yaml("group: cloudflare-workers\ncancel-in-progress: false")
    );
    let steps = job["steps"].as_sequence().unwrap();
    for step in steps {
        let uses = step["uses"].as_str().unwrap_or("");
        let action = uses.split('@').next().unwrap();
        assert!(
            ![
                "actions/checkout",
                "actions/cache",
                "actions/cache/restore",
                "./.github/actions/setup-rust",
            ]
            .contains(&action),
            "the deploy uses {action}"
        );
        if action == "actions/download-artifact" {
            assert!(step["with"].get("run-id").is_none());
            assert!(step["with"].get("github-token").is_none());
        }
        if action == "cloudflare/wrangler-action" {
            assert_eq!(
                step["env"]["NPM_CONFIG_IGNORE_SCRIPTS"].as_str(),
                Some("true")
            );
        }
    }
    assert!(
        steps.iter().any(|s| s["uses"]
            .as_str()
            .is_some_and(|u| u.starts_with("cloudflare/wrangler-action@"))),
        "the deploy has no wrangler step"
    );
}

/// A directory of this run's own, removed with its contents.
struct Dir(support::Scratch);

impl Dir {
    fn new(name: &str) -> Self {
        Self(support::Scratch::new(&format!("spate-xtask-ci-changes-{name}")).unwrap())
    }

    fn path(&self) -> &Path {
        self.0.dir()
    }

    /// Writes one file, answering the path to give the child.
    fn write(&self, name: &str, body: &[u8]) -> String {
        let path = self.0.join(name);
        std::fs::write(&path, body).unwrap();
        path.to_string_lossy().into_owned()
    }
}

/// The advisories check alone waits on a dependency change: the policy half
/// blocks on every event, the advisories half reads the classifier's key
/// through `env:`, and nothing in the unit lets a failure through.
#[test]
fn the_advisory_check_alone_waits_on_a_dependency_change() {
    let unit = ci_units()
        .into_iter()
        .find(|u| u.file == "policy.yml")
        .expect("ci.yml calls policy.yml");
    let parsed = yaml(&unit.text);
    for (name, job) in jobs(&parsed) {
        lets_no_failure_through(&name, &job, None);
    }
    let steps = parsed["jobs"]["deny"]["steps"].as_sequence().unwrap();
    let at = steps
        .iter()
        .position(|s| s["run"].as_str() == Some("cargo xtask deny policy"))
        .expect("a policy step");
    assert_eq!(steps[at].get("if"), None);
    assert_eq!(steps[at].get("env"), None);
    let advisories = &steps[at + 1];
    assert_eq!(
        advisories["run"].as_str(),
        Some(r#"cargo xtask deny advisories --dependency-change "$DEPENDENCY_CHANGE""#)
    );
    assert_eq!(
        advisories["env"],
        yaml("DEPENDENCY_CHANGE: ${{ inputs.advisories }}")
    );
    assert_eq!(advisories["if"].as_str(), Some("${{ !cancelled() }}"));
    let deny_steps = steps
        .iter()
        .filter(|s| s["run"].as_str().is_some_and(|r| r.contains("xtask deny")))
        .count();
    assert_eq!(deny_steps, 2);
}

/// The arm64 lane runs what the x64 jobs run: the container suites through the
/// one matrix job, and the workspace suite with the `test` job's condition and
/// nextest arguments, less the coverage wrapper. No job or step of the lane
/// lets a failure through to `CI gate`.
#[test]
fn the_arm64_lane_runs_what_the_x64_jobs_run() {
    for (file, name) in [
        ("tests.yml", "test-arm64"),
        ("containers.yml", "containers"),
    ] {
        let parsed = yaml(&read_workflow(file));
        lets_no_failure_through(file, &parsed["jobs"][name], None);
    }

    let containers = yaml(&read_workflow("containers.yml"));
    let job = &containers["jobs"]["containers"];
    assert_eq!(
        job["runs-on"].as_str(),
        Some("${{ matrix.platform.runner }}")
    );
    assert_eq!(job["if"].as_str(), Some("inputs.container-suites != '[]'"));
    let matrix = &job["strategy"]["matrix"];
    assert_eq!(
        matrix["suite"].as_str(),
        Some("${{ fromJSON(inputs.container-suites) }}")
    );
    let steps = job["steps"].as_sequence().unwrap();
    let suites = &steps[step_at(steps, "Container suites", |s| {
        s["name"].as_str() == Some("Container suites")
    })];
    assert_eq!(
        suites["env"]["FILTER"].as_str(),
        Some("${{ matrix.suite.filter }}")
    );
    let run = suites["run"].as_str().unwrap();
    assert!(run.contains(r#" -E "$FILTER""#), "{run}");
    let legs = matrix["platform"].as_sequence().unwrap();
    assert_eq!(
        *legs,
        vec![
            yaml("{arch: x64, runner: ubuntu-latest}"),
            yaml("{arch: arm64, runner: ubuntu-26.04-arm}"),
        ]
    );

    let tests = yaml(&read_workflow("tests.yml"));
    let x64 = &tests["jobs"]["test"];
    let arm64 = &tests["jobs"]["test-arm64"];
    assert_eq!(arm64["runs-on"].as_str(), Some("ubuntu-26.04-arm"));
    assert_eq!(arm64["if"], x64["if"]);
    let nextest = |job: &serde_yaml::Value| -> Vec<String> {
        let runs: Vec<&str> = job["steps"]
            .as_sequence()
            .unwrap()
            .iter()
            .filter_map(|s| s["run"].as_str())
            .filter(|r| r.contains("nextest"))
            .collect();
        assert_eq!(runs.len(), 1, "{runs:?}");
        runs[0].split_whitespace().map(str::to_owned).collect()
    };
    let x64 = nextest(x64);
    // `cargo llvm-cov nextest` is `cargo nextest run` under coverage.
    assert_eq!(x64[..3], ["cargo", "llvm-cov", "nextest"]);
    let mut expected = vec!["cargo".to_owned(), "nextest".to_owned(), "run".to_owned()];
    let mut words = x64.into_iter().skip(3);
    while let Some(word) = words.next() {
        match word.as_str() {
            "--lcov" => {}
            "--output-path" | "--ignore-filename-regex" => drop(words.next()),
            _ => expected.push(word),
        }
    }
    assert_eq!(nextest(arm64), expected);
}

/// The counted tier runs each shard on the runner the classifier names for its
/// architecture, keys both caches and each artifact by that architecture, and
/// warms one cache entry per architecture the shards carry.
#[test]
fn the_counted_tier_runs_on_each_architecture() {
    let dir = Dir::new("the_counted_tier_runs_on_each_architecture");
    let list = dir.write("paths", b".github/workflows/perf.yml\0");
    let got = xtask(&["ci-changes", "--classify-paths", &list], &[]);
    assert_eq!(got.status.code(), Some(0));
    let block = String::from_utf8(got.stdout).unwrap();
    let shards: Vec<serde_json::Value> =
        serde_json::from_str(field(&block, "bench-shards")).unwrap();
    let pair = |leg: &dyn Fn(&str) -> String| (leg("arch"), leg("runner"));
    let emitted: std::collections::BTreeSet<(String, String)> = shards
        .iter()
        .map(|s| pair(&|k| s[k].as_str().unwrap().to_owned()))
        .collect();
    assert_eq!(emitted.len(), 2, "{block}");

    let perf = yaml(&read_workflow("perf.yml"));
    let counters = &perf["jobs"]["perf-counters"];
    assert_eq!(counters["runs-on"].as_str(), Some("${{ matrix.runner }}"));
    assert_eq!(
        counters["strategy"]["matrix"]["include"].as_str(),
        Some("${{ fromJSON(inputs.bench-shards) }}")
    );
    let steps = counters["steps"].as_sequence().unwrap();
    let with_of = |action: &str| -> Vec<&serde_yaml::Value> {
        steps
            .iter()
            .filter(|s| s["uses"].as_str().unwrap_or_default().starts_with(action))
            .map(|s| &s["with"])
            .collect()
    };
    let keys = with_of("actions/cache@");
    assert_eq!(keys.len(), 2);
    for with in keys {
        let key = with["key"].as_str().unwrap();
        assert!(key.contains("${{ runner.arch }}"), "{key}");
    }
    let uploads = with_of("actions/upload-artifact@");
    assert_eq!(uploads.len(), 1);
    let name = uploads[0]["name"].as_str().unwrap();
    assert!(name.starts_with("perf-summaries-"), "{name}");
    assert!(name.contains("${{ matrix.arch }}"), "{name}");

    let warm = &perf["jobs"]["perf-warm"];
    assert_eq!(warm["runs-on"].as_str(), Some("${{ matrix.runner }}"));
    let legs: std::collections::BTreeSet<(String, String)> = warm["strategy"]["matrix"]["include"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|l| pair(&|k| l[k].as_str().unwrap().to_owned()))
        .collect();
    assert_eq!(legs, emitted);
}

/// No counted-tier job or step lets a failure through to `CI gate` except the
/// merge-base leg, which builds historical code. A report that cannot read the
/// summaries fails its job, and the regression flag uploads only after a
/// report that succeeded.
#[test]
fn every_counted_tier_failure_reaches_the_gate() {
    let perf = yaml(&read_workflow("perf.yml"));
    for (name, job) in jobs(&perf) {
        let exempt = (name == "perf-counters").then_some("base");
        lets_no_failure_through(&name, &job, exempt);
    }
    let upload = perf["jobs"]["perf-report"]["steps"]
        .as_sequence()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some("Upload the regression flag"))
        .expect("perf-report uploads the regression flag");
    assert_eq!(
        upload["if"].as_str(),
        Some("github.event_name == 'pull_request'")
    );
}

/// The step of `perf.yml`'s `job` that carries `id` or `name`.
fn perf_step(job: &str, wanted: &str) -> serde_yaml::Value {
    let perf = yaml(&read_workflow("perf.yml"));
    step_named(steps(&perf["jobs"][job]), wanted).clone()
}

/// Given a base toolchain, the base leg measures this commit under it and saves
/// what the head leg compares with. The head's toolchain is installed last,
/// which makes it the default.
#[test]
fn a_base_toolchain_is_the_baseline_the_head_leg_reads() {
    let perf = yaml(&read_workflow("perf.yml"));
    let ids: Vec<String> = perf["jobs"]["perf-counters"]["steps"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|s| {
            let key = if s["id"].is_string() { "id" } else { "name" };
            s[key].as_str().unwrap_or_default().to_owned()
        })
        .collect();
    let at = |id: &str| ids.iter().position(|i| i == id).unwrap();
    assert!(at("base-rust") < at("rust"), "{ids:?}");
    assert!(at("rust") < at("base-toolchain"), "{ids:?}");
    assert!(at("base-toolchain") < at("Instruction counts"), "{ids:?}");

    let installs = |id: &str| perf_step("perf-counters", id)["with"]["toolchain"].clone();
    assert_eq!(
        installs("base-rust").as_str(),
        Some("${{ inputs.base-toolchain }}")
    );
    assert_eq!(installs("rust").as_str(), Some("${{ inputs.toolchain }}"));

    let base = perf_step("perf-counters", "base-toolchain");
    assert!(base.get("continue-on-error").is_none(), "{base:?}");
    assert_eq!(
        base["env"]["RUSTUP_TOOLCHAIN"].as_str(),
        Some("${{ steps.base-rust.outputs.toolchain }}")
    );
    let saved = base["env"]["GUNGRAUN_SAVE_BASELINE"].as_str().unwrap();
    let run = base["run"].as_str().unwrap();
    let clear = run.find("rm -rf target/gungraun").expect("clears the tree");
    let bench = run.find("cargo xtask bench gungraun").expect("measures");
    let done = run.find("measured=true").expect("reports the measurement");
    assert!(clear < bench && bench < done, "{run}");

    let head = perf_step("perf-counters", "Instruction counts");
    let limits: u64 = [&base, &head]
        .iter()
        .map(|step| step["timeout-minutes"].as_u64().unwrap())
        .sum();
    let job = perf["jobs"]["perf-counters"]["timeout-minutes"].as_u64();
    assert_step_inside_job(limits, job.unwrap());

    let read = head["env"]["GUNGRAUN_BASELINE"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        read,
        format!(
            "${{{{ (steps.base.outputs.measured == 'true' || \
             steps.base-toolchain.outputs.measured == 'true') && '{saved}' || '' }}}}"
        )
    );
}

/// A run compares with the merge base or with a base toolchain, never both,
/// and only a base toolchain uploads the rows an issue quotes.
#[test]
fn the_two_baselines_exclude_each_other() {
    let cond = |job: &str, step: &str| perf_step(job, step)["if"].as_str().unwrap().to_owned();
    assert_eq!(
        cond("perf-counters", "base"),
        "github.event_name == 'pull_request' && inputs.base-toolchain == ''"
    );
    for (job, step) in [
        ("perf-counters", "base-rust"),
        ("perf-counters", "base-toolchain"),
        ("perf-report", "Upload the flagged rows"),
    ] {
        assert_eq!(cond(job, step), "inputs.base-toolchain != ''", "{step}");
    }
    let perf = yaml(&read_workflow("perf.yml"));
    let inputs = &perf["on"]["workflow_call"]["inputs"];
    assert_eq!(inputs["toolchain"]["default"].as_str(), Some("stable"));
    assert_eq!(inputs["base-toolchain"]["default"].as_str(), Some(""));
    // The caller reads a missing output as empty, which files no issue.
    assert_eq!(
        perf["on"]["workflow_call"]["outputs"]["has_regressions"]["value"].as_str(),
        Some("${{ jobs.perf-report.outputs.has_regressions }}")
    );
    let report = perf_step("perf-report", "report");
    assert_eq!(
        report["env"]["BASE_TOOLCHAIN"].as_str(),
        Some("${{ inputs.base-toolchain }}")
    );
    let rows = perf_step("perf-report", "Upload the flagged rows")["with"]["path"]
        .as_str()
        .unwrap()
        .to_owned();
    let run = report["run"].as_str().unwrap();
    let mode = format!(
        "if [[ -n \"$BASE_TOOLCHAIN\" ]]; then\n  mode=(--toolchains --flagged-out {rows})\nfi"
    );
    assert!(run.contains(&mode), "{run}");
}

/// The weekly comparison builds beta against stable over the classifier's own
/// shards, and its reporter files a flagged count and a failed leg under two
/// titles. The reporter alone may write issues.
#[test]
fn the_weekly_counts_compare_beta_with_stable_and_report() {
    let weekly = yaml(&read_workflow("weekly.yml"));
    let counts = &weekly["jobs"]["beta-counts"];
    assert_eq!(called_workflow(counts), Some("perf.yml"));
    assert_eq!(needs(counts), ["beta-counts-plan"]);
    assert_eq!(counts["with"]["toolchain"].as_str(), Some("beta"));
    assert_eq!(counts["with"]["base-toolchain"].as_str(), Some("stable"));
    let plan = &weekly["jobs"]["beta-counts-plan"];
    for key in ["bench", "bench-shards"] {
        assert_eq!(
            counts["with"][key].as_str(),
            Some(format!("${{{{ needs.beta-counts-plan.outputs.{key} }}}}").as_str())
        );
        assert_eq!(
            plan["outputs"][key].as_str(),
            Some(format!("${{{{ steps.plan.outputs.{key} }}}}").as_str())
        );
    }

    let report = &weekly["jobs"]["beta-counts-report"];
    assert_eq!(needs(report), ["beta-counts-plan", "beta-counts"]);
    let cond = report["if"].as_str().unwrap();
    let failed = "contains(needs.*.result, 'failure')";
    let flagged = "needs.beta-counts.outputs.has_regressions == 'true'";
    assert!(cond.contains(failed) && cond.contains(flagged), "{cond}");
    assert_eq!(report["permissions"]["issues"].as_str(), Some("write"));
    assert_eq!(plan["permissions"].as_mapping().map(|m| m.len()), Some(1));
    assert!(counts.get("permissions").is_none());
    let filings = filings(steps(report));
    assert_eq!(filings.len(), 2, "{filings:?}");
    assert!(filings[0].0.contains(flagged) && filings[1].0.contains(failed));
    assert_ne!(filings[0].1, filings[1].1);
}

/// The nightly release check files a failed build of the tag's xtask and a
/// failed `verify` under two titles, each gated on its own step. A gate on an
/// `id` no step carries reads empty, so the issue would never be filed.
#[test]
fn the_release_check_files_a_failed_build_and_a_failed_verify_apart() {
    let nightly = yaml(&read_workflow("nightly.yml"));
    let steps = steps(&nightly["jobs"]["release-verify"]);
    assert_eq!(
        filings(steps),
        [
            (
                "failure() && steps.build.conclusion == 'failure'",
                "[bug] The latest release's xtask no longer builds"
            ),
            (
                "failure() && steps.verify.conclusion == 'failure'",
                "[bug] The latest release no longer verifies"
            ),
        ]
    );

    assert_eq!(
        step_named(steps, "rust")["uses"].as_str(),
        Some("./.github/actions/setup-rust")
    );
    for (id, command) in [
        ("build", "cargo build -p spate-xtask --locked"),
        ("verify", "cargo xtask release verify"),
    ] {
        let step = step_named(steps, id);
        assert_eq!(step["working-directory"].as_str(), Some("release"), "{id}");
        let run = step["run"].as_str().unwrap();
        assert!(run.contains(command), "{id}: {run}");
        // The command pipes into `tee`, and the runner's default shell sets no
        // `pipefail`, so without these the step reports `tee`'s status.
        assert!(run.starts_with("set -o pipefail\n"), "{id}: {run}");
        assert!(run.trim_end().ends_with("exit \"$rc\""), "{id}: {run}");
    }
}

/// The nightly fuzz job files a harness that does not install or build, and a
/// fuzz run that fails, each gated on its own steps. A gate on an `id` no step
/// carries reads empty, so the issue would never be filed.
#[test]
fn the_fuzz_job_files_a_failed_build_and_a_failed_run_apart() {
    let nightly = yaml(&read_workflow("nightly.yml"));
    let steps = steps(&nightly["jobs"]["fuzz"]);
    let build = "failure() && (steps.install.conclusion == 'failure' || \
                 steps.build.conclusion == 'failure')";
    let run = "failure() && steps.run.conclusion == 'failure'";
    let filings = filings(steps);
    assert_eq!(
        filings,
        [
            (build, "[bug] The nightly fuzz build fails"),
            (
                run,
                "${{ steps.body.outputs.crashed == 'true'\n  \
                 && '[bug] A fuzz target found a crashing input'\n  \
                 || '[bug] The nightly fuzz run does not finish' }}"
            ),
        ]
    );
    for (body, gate) in [
        ("Write the issue body for the build", build),
        ("Write the issue body", run),
    ] {
        assert_eq!(step_named(steps, body)["if"].as_str(), Some(gate), "{body}");
    }
    let command = |id: &str| step_named(steps, id)["run"].as_str().unwrap();
    assert!(command("install").contains("cargo xtask fuzz install"));
    assert!(command("build").contains("cargo xtask fuzz build"));
    assert!(command("run").contains("fuzz run"));
    assert_eq!(
        step_named(steps, "Write the issue body")["id"].as_str(),
        Some("body")
    );
    // A cut run still grew the corpus.
    assert_eq!(
        step_named(steps, "Save this night's corpus")["if"].as_str(),
        Some("always() && steps.build.conclusion == 'success'")
    );
}

/// Every declared target fits the fuzz step, and the build and fuzz steps fit
/// the job, each with five minutes over. A step cut at its limit files an
/// issue, and a job cut at its limit files nothing.
#[test]
fn the_fuzz_targets_fit_the_nightly_limits() {
    let manifest = workflows().join("../../fuzz/Cargo.toml");
    let targets = std::fs::read_to_string(manifest)
        .unwrap()
        .lines()
        .filter(|l| l.trim() == "[[bin]]")
        .count() as u64;
    assert!(targets > 0);
    let nightly = yaml(&read_workflow("nightly.yml"));
    let job = &nightly["jobs"]["fuzz"];
    let seconds: u64 = job["env"]["MAX_TOTAL_TIME"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let limit = |id: &str| {
        step_named(steps(job), id)["timeout-minutes"]
            .as_u64()
            .unwrap_or_else(|| panic!("the {id} step has no limit"))
    };
    let fuzzing = (targets * seconds).div_ceil(60);
    assert!(
        fuzzing + 5 <= limit("run"),
        "{targets} targets need {fuzzing} minutes"
    );
    let job_limit = job["timeout-minutes"].as_u64().unwrap();
    assert_step_inside_job(limit("build") + limit("run") + 4, job_limit);
}

/// The workflow file and job key of the nightly fuzz job.
#[cfg(unix)]
const FUZZ: (&str, &str) = ("nightly.yml", "fuzz");

/// The workflow file and job key of the weekly beta job.
#[cfg(unix)]
const BETA: (&str, &str) = ("weekly.yml", "beta");

/// One job's scripts, run as the runner runs them: `bash -e`, with a shim
/// `cargo` ahead of the real one and `$RUNNER_TEMP` in a scratch directory.
#[cfg(unix)]
struct JobScripts {
    dir: support::Scratch,
    job: (&'static str, &'static str),
}

#[cfg(unix)]
impl JobScripts {
    fn new(job: (&'static str, &'static str), name: &str, cargo: &str) -> Self {
        let dir = support::Scratch::new(&format!("spate-xtask-{}-{name}", job.1)).unwrap();
        std::fs::create_dir(dir.join("bin")).unwrap();
        support::shim(
            &dir.join("bin"),
            "cargo",
            &format!("#!/usr/bin/env bash\n{cargo}"),
        );
        Self { dir, job }
    }

    fn run(&self, step: &str, env: &[(&str, &str)]) -> Output {
        let (file, job) = self.job;
        let workflow = yaml(&read_workflow(file));
        let script = step_named(steps(&workflow["jobs"][job]), step)["run"]
            .as_str()
            .unwrap()
            .to_owned();
        Command::new("bash")
            .args(["-e", "-c", &script])
            .current_dir(self.dir.dir())
            .env("PATH", support::path_with(&self.dir.join("bin")))
            .env("RUNNER_TEMP", self.dir.dir())
            .env("GITHUB_OUTPUT", self.dir.join("output"))
            .env("NIGHTLY", "nightly-x")
            .env("MAX_TOTAL_TIME", "300")
            .env("SHA", "0123abc")
            .env("RUN_URL", "https://example.invalid/runs/1")
            .env("COMPILER", "rustc 1.0-nightly")
            .envs(env.iter().copied())
            .output()
            .unwrap()
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.dir.join(name), text).unwrap();
    }

    /// A file the scripts wrote, empty when there is none.
    fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.dir.join(name)).unwrap_or_default()
    }
}

/// A `cargo` that runs this tree's xtask, so a body is rendered as in CI.
#[cfg(unix)]
fn real_xtask() -> String {
    format!(
        "[ \"$1\" = xtask ] || exit 97\nshift\nexec '{}' \"$@\"\n",
        env!("CARGO_BIN_EXE_spate-xtask")
    )
}

/// A failed install or build fails its step with the command's own status, and
/// leaves what it printed for the issue.
#[cfg(unix)]
#[test]
fn a_failed_fuzz_build_keeps_its_status_and_its_output() {
    for (step, command) in [
        ("install", "xtask fuzz install"),
        ("build", "xtask fuzz build --nightly nightly-x"),
    ] {
        let night = JobScripts::new(FUZZ, step, "echo \"broke: $*\" >&2\nexit 101\n");
        let out = night.run(step, &[]);
        assert_eq!(out.status.code(), Some(101), "{step}");
        assert_eq!(night.read("build.log"), format!("broke: {command}\n"));

        let night = JobScripts::new(FUZZ, &format!("{step}-ok"), "exit 0\n");
        assert_eq!(night.run(step, &[]).status.code(), Some(0), "{step}");
    }
}

/// A crash and the count of finished targets are on disk before the next
/// target starts, so a step cut later still reports them.
#[cfg(unix)]
#[test]
fn a_crash_is_recorded_before_the_next_target_starts() {
    let night = JobScripts::new(
        FUZZ,
        "crash",
        "case \"$2 $3\" in\n\
         'fuzz list') printf 'a\\nb\\nc\\n' ;;\n\
         'fuzz run')\n\
           cat crashed finished running >\"seen-$4\"\n\
           echo \"ran $4\"\n\
           [ \"$4\" != a ] ;;\n\
         esac\n",
    );
    let out = night.run("run", &[]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(night.read("seen-a"), "a\n");
    assert_eq!(night.read("seen-b"), "a\na\nb\n");
    assert_eq!(night.read("seen-c"), "a\na\nb\nc\n");
    assert_eq!(night.read("finished"), "a\nb\nc\n");
    assert_eq!(night.read("fuzz.log"), "==> a <==\nran a\n");
    assert!(!night.dir.join("running").try_exists().unwrap());
}

/// A night with no crash passes, and one that cannot list the targets fails.
#[cfg(unix)]
#[test]
fn a_fuzz_run_passes_only_when_every_target_did() {
    let night = JobScripts::new(FUZZ, "clean", "[ \"$3\" != list ] || printf 'a\\nb\\n'\n");
    let out = night.run("run", &[]);
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(night.read("finished"), "a\nb\n");

    let night = JobScripts::new(FUZZ, "no-list", "exit 101\n");
    assert_eq!(night.run("run", &[]).status.code(), Some(101));
}

/// The issue about a failed run names the crashed targets when there are any,
/// and otherwise says how far the run got and what was running.
#[cfg(unix)]
#[test]
fn the_fuzz_issue_tells_a_crash_from_a_cut_run() {
    let body = "Write the issue body";
    for (name, crashed, finished, running, output, says, never) in [
        (
            "crashes",
            "a\nb\n",
            "a\nb\nc\n",
            None,
            "crashed=true\n",
            &["Fuzz target(s) `a`, `b` exited non-zero", "crash output"][..],
            "stopped after",
        ),
        (
            "crash-then-cut",
            "a\n",
            "a\nb\n",
            Some("c\n"),
            "crashed=true\n",
            &[
                "Fuzz target(s) `a` exited",
                "stopped after 2 of 3 target(s)",
            ],
            "was running",
        ),
        (
            "cut",
            "",
            "a\nb\n",
            Some("c\n"),
            "",
            &[
                "stopped after 2 of 3 target(s)",
                "`c` was running",
                "cut output",
            ],
            "exited non-zero",
        ),
        (
            "nothing-ran",
            "",
            "",
            None,
            "",
            &["stopped after 0 of 3 target(s)"],
            "was running",
        ),
    ] {
        let night = JobScripts::new(FUZZ, name, &real_xtask());
        night.write("targets.txt", "a\nb\nc\n");
        night.write("crashed", crashed);
        night.write("finished", finished);
        night.write("fuzz.log", "crash output\n");
        night.write("fuzz-target.log", "cut output\n");
        if let Some(target) = running {
            night.write("running", target);
        }
        let out = night.run(body, &[]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{name}: {stderr}");
        assert_eq!(night.read("output"), output, "{name}");
        for file in ["body.md", "comment.md"] {
            let text = night.read(file);
            for part in says {
                assert!(text.contains(part), "{name} {file}: {part}: {text}");
            }
            assert!(!text.contains(never), "{name} {file}: {text}");
        }
    }

    // A toolchain that cannot build xtask leaves no body, and the crash still
    // picks the title.
    let night = JobScripts::new(FUZZ, "no-xtask", "exit 101\n");
    night.write("targets.txt", "a\n");
    night.write("crashed", "a\n");
    night.write("finished", "a\n");
    assert_eq!(night.run(body, &[]).status.code(), Some(101));
    assert_eq!(night.read("output"), "crashed=true\n");
}

/// The issue about a failed build names the command that failed and carries
/// its output.
#[cfg(unix)]
#[test]
fn the_fuzz_build_issue_names_the_failed_command() {
    for (failed, command) in [
        ("true", "`cargo xtask fuzz install`"),
        ("false", "`cargo xtask fuzz build --nightly nightly-x`"),
    ] {
        let night = JobScripts::new(FUZZ, &format!("build-body-{failed}"), &real_xtask());
        night.write("build.log", "error: it broke\n");
        let out = night.run(
            "Write the issue body for the build",
            &[("INSTALL_FAILED", failed)],
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{stderr}");
        for file in ["body.md", "comment.md"] {
            let text = night.read(file);
            assert!(text.contains(command), "{file}: {text}");
            assert!(text.contains("error: it broke"), "{file}: {text}");
        }
    }
}

/// The issue about a beta failure says that its list of lints may be
/// incomplete when clippy's own log shows a target that did not build.
#[cfg(unix)]
#[test]
fn the_beta_issue_says_when_the_lint_list_may_be_incomplete() {
    let lint = "warning: a lint\n";
    // The escapes sit where cargo puts them with color on.
    let broken = "\u{1b}[1m\u{1b}[91merror\u{1b}[0m: could not compile `a` (lib)\n";
    let clippy = "[bug] Clippy fails on the beta toolchain";
    let tests = "[bug] Tests fail on the beta toolchain";
    for (name, failed, clippy_log, test_log, title, incomplete) in [
        ("lints", &["clippy", "test"][..], lint, "", clippy, false),
        ("no-build", &["clippy", "test"], broken, "", clippy, true),
        ("tests-no-build", &["test"], "", broken, tests, false),
        (
            "lints-tests-no-build",
            &["clippy", "test"],
            lint,
            broken,
            clippy,
            false,
        ),
        (
            "build-script",
            &["clippy", "test"],
            "error: failed to run custom build command for `a v0.1.0`\n",
            "",
            clippy,
            true,
        ),
    ] {
        let beta = JobScripts::new(BETA, name, &real_xtask());
        beta.write("clippy.log", clippy_log);
        beta.write("test.log", test_log);
        let out = beta.run(
            "Write the issue body",
            &[("OUTCOMES", &outcomes(&beta_ids(), failed, "success"))],
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{name}: {stderr}");
        assert_eq!(beta.read("output"), format!("title={title}\n"), "{name}");
        for file in ["body.md", "comment.md"] {
            let text = beta.read(file);
            assert!(text.contains("### Output"), "{name} {file}: {text}");
            assert_eq!(
                text.contains("so this list of lints may be incomplete"),
                incomplete,
                "{name} {file}: {text}"
            );
        }
    }
}

/// The beta job's gates, in the order they run.
const BETA_GATES: [&str; 10] = [
    "clippy",
    "doc",
    "test",
    "doctest",
    "loom",
    "alloc",
    "hack-targets",
    "hack-tests",
    "hack-features",
    "fmt",
];

/// The id of each step of the beta job that runs before its issue is written.
#[cfg(unix)]
fn beta_ids() -> Vec<String> {
    let weekly = yaml(&read_workflow("weekly.yml"));
    steps(&weekly["jobs"]["beta"])
        .iter()
        .take_while(|s| s["name"].as_str() != Some("Write the issue body"))
        .filter_map(|s| s["id"].as_str().map(str::to_owned))
        .collect()
}

/// The `steps` context as `toJSON` prints it for steps that ended `failure`
/// when `failed` names them and `other` when it does not.
#[cfg(unix)]
fn outcomes(ids: &[String], failed: &[&str], other: &str) -> String {
    let steps: Vec<String> = ids
        .iter()
        .map(|id| {
            let outcome = if failed.contains(&id.as_str()) {
                "failure"
            } else {
                other
            };
            format!("\"{id}\": {{\"outputs\": {{}}, \"outcome\": \"{outcome}\"}}")
        })
        .collect();
    format!("{{{}}}", steps.join(", "))
}

/// The minutes a beta gate may run and the command it runs, read from its step.
fn beta_gate(steps: &[serde_yaml::Value], id: &str) -> (u64, String) {
    let run = step_named(steps, id)["run"].as_str().unwrap();
    let tee = format!(" 2>&1 | tee \"$RUNNER_TEMP/{id}.log\" || rc=$?");
    let line = run
        .lines()
        .find_map(|line| line.trim().strip_suffix(tee.as_str()))
        .unwrap_or_else(|| panic!("{id} writes no {id}.log: {run}"));
    line.strip_prefix("timeout --kill-after=30s ")
        .and_then(|rest| rest.split_once("m "))
        .and_then(|(minutes, command)| Some((minutes.parse().ok()?, command.to_owned())))
        .unwrap_or_else(|| panic!("{id} runs under no limit: {line}"))
}

/// The issue about a beta failure takes its title, its command and its log
/// from the first gate that failed, and names every other gate by how it
/// ended.
#[cfg(unix)]
#[test]
fn the_beta_issue_reports_the_outcome_of_every_step() {
    let weekly = yaml(&read_workflow("weekly.yml"));
    let steps = steps(&weekly["jobs"]["beta"]);
    let ids = beta_ids();
    let body = "Write the issue body";
    let titles = [
        "Clippy fails",
        "Rustdoc fails",
        "Tests fail",
        "Doctests fail",
        "Loom models fail",
        "Allocation assertions fail",
        "The feature matrix fails",
        "The feature matrix fails",
        "The feature matrix fails",
        "Formatting differs",
    ];
    let titled = |what: &str| format!("title=[bug] {what} on the beta toolchain\n");
    let list = |gates: &[&str]| -> String {
        let named: Vec<String> = gates
            .iter()
            .map(|id| format!("`{}`", beta_gate(steps, id).1))
            .collect();
        named.join(", ")
    };
    let job = |name: &str, cargo: &str| {
        let beta = JobScripts::new(BETA, name, cargo);
        for id in BETA_GATES {
            beta.write(&format!("{id}.log"), &format!("output of {id}.\n"));
        }
        beta
    };
    let shown = |text: &str| -> Vec<&str> {
        BETA_GATES
            .into_iter()
            .filter(|id| text.contains(&format!("output of {id}.")))
            .collect()
    };

    for (at, (gate, title)) in BETA_GATES.into_iter().zip(titles).enumerate() {
        // The gate alone, then with every gate after it.
        for (name, failed) in [
            ("alone", &BETA_GATES[at..=at]),
            ("first", &BETA_GATES[at..]),
        ] {
            let name = format!("{gate}-{name}");
            let beta = job(&name, &real_xtask());
            let out = beta.run(body, &[("OUTCOMES", &outcomes(&ids, failed, "success"))]);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(0), "{name}: {stderr}");
            assert_eq!(beta.read("output"), titled(title), "{name}");

            let passed: Vec<&str> = BETA_GATES
                .into_iter()
                .filter(|id| !failed.contains(id))
                .collect();
            let mut rest = String::new();
            if failed.len() > 1 {
                rest += &format!(" Also failed on the same run: {}.", list(&failed[1..]));
            }
            if !passed.is_empty() {
                rest += &format!(" Passed on the same run: {}.", list(&passed));
            }
            for file in ["body.md", "comment.md"] {
                let text = beta.read(file);
                assert_eq!(shown(&text), [gate], "{name} {file}: {text}");
                assert!(text.contains(&rest), "{name} {file}: {rest}: {text}");
                assert_eq!(
                    text.matches("on the same run").count(),
                    rest.matches("on the same run").count(),
                    "{name} {file}: {text}"
                );
                assert!(!text.contains("Neither passed"), "{name} {file}: {text}");
            }
            let text = beta.read("body.md");
            let failure = format!("`{}` failed on beta", beta_gate(steps, gate).1);
            assert!(text.contains(&failure), "{name}: {text}");
        }
    }

    // An outcome that is neither is shown as it is.
    let beta = job("cancelled", &real_xtask());
    let cut = outcomes(&ids[..3], &["doc"], "success").replace(
        "\"clippy\": {\"outputs\": {}, \"outcome\": \"success\"}",
        "\"clippy\": {\"outputs\": {}, \"outcome\": \"cancelled\"}",
    );
    assert_eq!(beta.run(body, &[("OUTCOMES", &cut)]).status.code(), Some(0));
    for file in ["body.md", "comment.md"] {
        let text = beta.read(file);
        let rest = " Neither passed nor failed: `cargo xtask clippy` (cancelled).";
        assert!(text.contains(rest), "{file}: {text}");
    }

    // A gate the script has no title for is named by its id.
    let beta = job("untitled", &real_xtask());
    beta.write("later.log", "output of a later gate\n");
    let later = [ids.clone(), vec!["later".to_owned()]].concat();
    let env = outcomes(&later, &["later"], "success");
    assert_eq!(beta.run(body, &[("OUTCOMES", &env)]).status.code(), Some(0));
    assert_eq!(beta.read("output"), titled("later fails"));
    let text = beta.read("body.md");
    assert!(text.contains("output of a later gate"), "{text}");

    // A failed setup skips every gate and leaves no log.
    let skipped = outcomes(&ids, &["setup"], "skipped");
    let beta = JobScripts::new(BETA, "setup", &real_xtask());
    let out = beta.run(body, &[("OUTCOMES", &skipped)]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "setup: {stderr}");
    assert_eq!(beta.read("output"), titled("Setup fails"));
    let text = beta.read("body.md");
    assert!(text.contains("The setup step failed on beta"), "{text}");
    assert!(!text.contains("### Output"), "{text}");
    for file in ["body.md", "comment.md"] {
        let text = beta.read(file);
        assert_eq!(text.matches("(skipped)").count(), 10, "{file}: {text}");
    }

    // A beta that cannot build xtask leaves no body, and the title still names
    // what failed.
    for (name, env, title) in [
        (
            "gate",
            outcomes(&ids, &["doc", "test"], "success"),
            "Rustdoc fails",
        ),
        ("setup", skipped, "Setup fails"),
    ] {
        let beta = job(&format!("no-xtask-{name}"), "exit 101\n");
        let out = beta.run(body, &[("OUTCOMES", &env)]);
        assert_eq!(out.status.code(), Some(101), "{name}");
        assert_eq!(beta.read("output"), titled(title), "{name}");
    }
}

/// Each step of the beta job that runs a gate keeps the gate's exit status and
/// lets the next one run. A step that fails, the setup included, writes the
/// issue, files it and fails the job.
#[test]
fn every_beta_gate_reaches_the_issue_and_the_verdict() {
    let weekly = yaml(&read_workflow("weekly.yml"));
    let steps = steps(&weekly["jobs"]["beta"]);
    let gates: Vec<&str> = steps
        .iter()
        .filter(|s| s["continue-on-error"].as_bool() == Some(true))
        .map(|s| s["id"].as_str().expect("a gate has an id"))
        .collect();
    assert_eq!(gates, BETA_GATES);
    for id in gates {
        let run = step_named(steps, id)["run"].as_str().unwrap();
        // Without these the step reports `tee`'s status.
        assert!(run.starts_with("set -o pipefail\n"), "{id}: {run}");
        assert!(run.trim_end().ends_with("exit \"$rc\""), "{id}: {run}");
    }

    // A component or a tool left out would fail its gate every week.
    let setup = step_named(steps, "setup");
    assert_eq!(setup["uses"].as_str(), Some("./.github/actions/setup-rust"));
    for (key, value) in [
        ("toolchain", "beta"),
        ("components", "rustfmt, clippy"),
        ("tools", "nextest,cargo-hack"),
    ] {
        assert_eq!(setup["with"][key].as_str(), Some(value), "{key}");
    }

    for name in [
        "Write the issue body",
        "Report the failure as an issue",
        "Fail the job when any step failed",
    ] {
        assert_eq!(
            step_named(steps, name)["if"].as_str(),
            Some("always() && contains(steps.*.outcome, 'failure')"),
            "{name}"
        );
    }
    assert_eq!(
        step_named(steps, "Write the issue body")["env"]["OUTCOMES"].as_str(),
        Some("${{ toJSON(steps) }}")
    );
}

/// Every gate of the beta job can run to its own limit, and the script that
/// writes the issue to its own, inside the job's. `timeout` holds a gate's
/// limit, since the runner's own stops the shell and leaves cargo holding the
/// build lock.
#[test]
fn the_beta_gates_limits_fit_in_the_job() {
    let weekly = yaml(&read_workflow("weekly.yml"));
    let job = &weekly["jobs"]["beta"];
    let steps = steps(job);
    // A gate that ignores the first signal is killed 30 seconds later.
    let gates: u64 = BETA_GATES
        .into_iter()
        .map(|id| beta_gate(steps, id).0 + 1)
        .sum();
    let body = step_named(steps, "Write the issue body")["timeout-minutes"]
        .as_u64()
        .expect("the issue body has a limit");
    let setup = 10;
    assert_step_inside_job(
        setup + gates + body,
        job["timeout-minutes"].as_u64().unwrap(),
    );
}

/// The macOS lane runs the arm64 lane's workspace suite on its own runner,
/// gated by the classifier's `macos` key alone, and lets no failure through
/// to `CI gate`.
#[test]
fn the_macos_lane_runs_what_the_arm64_lane_runs() {
    let tests = yaml(&read_workflow("tests.yml"));
    let arm64 = &tests["jobs"]["test-arm64"];
    let macos = &tests["jobs"]["test-macos"];
    assert_eq!(macos["runs-on"].as_str(), Some("macos-26"));
    assert_eq!(macos["if"].as_str(), Some("inputs.macos == 'true'"));
    assert!(macos["timeout-minutes"].as_u64().is_some());
    lets_no_failure_through("test-macos", macos, None);
    // Every step matches once the check and artifact names, which differ per
    // lane, are set aside.
    let steps = |job: &serde_yaml::Value| -> Vec<serde_yaml::Value> {
        let mut steps = job["steps"].as_sequence().unwrap().clone();
        for step in &mut steps {
            let uses = step["uses"].as_str().unwrap_or_default().to_owned();
            if let Some(with) = step.get_mut("with").and_then(|w| w.as_mapping_mut()) {
                if uses.starts_with("mikepenz/action-junit-report@") {
                    with.remove("check_name");
                } else if uses.starts_with("actions/upload-artifact@") {
                    with.remove("name");
                }
            }
        }
        steps
    };
    assert_eq!(steps(macos), steps(arm64));
}

/// The Miri job runs `cargo xtask miri` on the pinned nightly for every Rust
/// change, and lets no failure through to `CI gate`.
#[test]
fn the_miri_job_gates_every_rust_change() {
    let tests = yaml(&read_workflow("tests.yml"));
    let miri = &tests["jobs"]["miri"];
    assert_eq!(miri["if"].as_str(), Some("inputs.rust == 'true'"));
    assert!(miri["timeout-minutes"].as_u64().is_some());
    lets_no_failure_through("miri", miri, None);
    let steps = miri["steps"].as_sequence().unwrap();
    assert!(
        steps
            .iter()
            .any(|s| s["run"].as_str() == Some(r#"cargo xtask miri --nightly "$NIGHTLY""#)),
        "{steps:?}"
    );
}

/// Each JUnit check and artifact in a CI run has its own name: upload-artifact
/// rejects a duplicate within one run, and two checks sharing a name cannot be
/// told apart. A matrix job's name carries a value from each axis the matrix
/// declares, since every leg publishes one.
#[test]
fn each_report_and_artifact_in_a_ci_run_has_its_own_name() {
    let mut texts = vec![ci_yml()];
    texts.extend(ci_units().into_iter().map(|u| u.text));
    let mut seen = std::collections::BTreeSet::new();
    for text in &texts {
        for (job_name, job) in jobs(&yaml(text)) {
            let axes: Vec<String> = job["strategy"]["matrix"]
                .as_mapping()
                .into_iter()
                .flat_map(|m| m.keys())
                .map(|axis| match axis.as_str().unwrap() {
                    "include" => "${{ matrix.".to_owned(),
                    axis => format!("${{{{ matrix.{axis}"),
                })
                .collect();
            for step in job["steps"].as_sequence().into_iter().flatten() {
                let uses = step["uses"].as_str().unwrap_or_default();
                let key = if uses.starts_with("mikepenz/action-junit-report@") {
                    "check_name"
                } else if uses.starts_with("actions/upload-artifact@") {
                    "name"
                } else {
                    continue;
                };
                let name = step["with"][key].as_str().unwrap().to_owned();
                for axis in &axes {
                    assert!(name.contains(axis), "{job_name}: {name:?} lacks {axis}");
                }
                assert!(seen.insert((key, name.clone())), "{job_name}: {name:?}");
            }
        }
    }
}

/// The mutants run sits outside `CI gate`: no job of `ci.yml` or a unit it
/// calls runs it, and its own workflow starts on a pull request's pushes alone.
/// The run's budget stops it inside its step's timeout, and that step ends
/// inside the job's.
#[test]
fn the_mutants_run_is_off_the_gate_and_stops_inside_its_limits() {
    let mut gated = vec![("ci.yml".to_owned(), ci_yml())];
    gated.extend(ci_units().into_iter().map(|u| (u.file, u.text)));
    for (file, text) in &gated {
        assert!(!text.contains("xtask mutants"), "{file} runs mutants");
    }

    let parsed = yaml(&read_workflow("mutants.yml"));
    let on = parsed["on"].as_mapping().unwrap();
    let triggers: Vec<&str> = on.keys().map(|k| k.as_str().unwrap()).collect();
    assert_eq!(triggers, ["pull_request"]);
    let types = parsed["on"]["pull_request"]["types"].as_sequence();
    assert!(types.is_none(), "a listed type set can admit `edited`");

    let job = &parsed["jobs"]["mutants"];
    let step = job["steps"]
        .as_sequence()
        .unwrap()
        .iter()
        .find(|s| {
            s["run"]
                .as_str()
                .is_some_and(|r| r.contains("xtask mutants"))
        })
        .expect("a step runs mutants");
    let run = step["run"].as_str().unwrap();
    // The checkout of a `pull_request` run is the merge ref, whose first
    // parent is the base the merge was built on. The event's `base.sha` can
    // be older, and a diff from it takes in other pull requests.
    assert!(
        run.contains("--since 'HEAD^1'"),
        "the diff starts at the merge ref's first parent: {run}"
    );
    let budget: u64 = run
        .split_once("--budget ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .expect("the run passes a budget")
        .parse()
        .unwrap();
    let step_limit = step["timeout-minutes"].as_u64().unwrap();
    let job_limit = job["timeout-minutes"].as_u64().unwrap();
    assert!(budget < step_limit, "{budget} >= {step_limit}");
    assert_step_inside_job(step_limit, job_limit);
}

/// A step's limit sits below its job's. A timed-out step ends `failure`, which
/// `report` files, and a timed-out job ends `cancelled`, which it does not.
#[track_caller]
fn assert_step_inside_job(step_limit: u64, job_limit: u64) {
    assert!(step_limit < job_limit, "{step_limit} >= {job_limit}");
}

/// The minutes a `timeout NNm` at the head of a step's run allows.
fn shell_limit(run: &str) -> u64 {
    run.strip_prefix("timeout ")
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|minutes| minutes.strip_suffix('m'))
        .and_then(|minutes| minutes.parse().ok())
        .expect("the step runs under `timeout NNm`")
}

/// The powerset's legs take their shards from the planner's output, so no count
/// is written twice. A leg's check stops inside its job's limit with room for
/// the checkout and toolchain before it, and the planner stops inside its own.
#[test]
fn the_powerset_legs_take_derived_shards_and_stop_inside_their_limit() {
    let parsed = yaml(&read_workflow("weekly.yml"));
    let plan = &parsed["jobs"]["powerset-plan"];
    let legs = &parsed["jobs"]["features-powerset"];

    assert_eq!(needs(legs), ["powerset-plan"]);
    assert_eq!(
        legs["if"].as_str(),
        Some("needs.powerset-plan.outputs.shards != ''")
    );
    assert_eq!(legs["strategy"]["fail-fast"].as_bool(), Some(false));
    assert_eq!(
        legs["strategy"]["matrix"]["shard"].as_str(),
        Some("${{ fromJSON(needs.powerset-plan.outputs.shards) }}")
    );
    assert_eq!(
        plan["outputs"]["shards"].as_str(),
        Some("${{ steps.plan.outputs.shards }}")
    );

    // The planner reads nothing but the repository.
    assert_eq!(plan["permissions"]["contents"].as_str(), Some("read"));
    assert_eq!(plan["permissions"].as_mapping().unwrap().len(), 1);

    // The legs share one key and race to write it, and the planner has no cache
    // of its own to save.
    for (name, job) in [("powerset-plan", plan), ("features-powerset", legs)] {
        let setup = setup_rust(name, job);
        assert_eq!(setup["with"]["cache-save"].as_str(), Some("never"));
    }

    let run_of = |job: &serde_yaml::Value, needle: &str| {
        job["steps"]
            .as_sequence()
            .unwrap()
            .iter()
            .find_map(|s| s["run"].as_str().filter(|r| r.contains(needle)))
            .map(str::to_owned)
            .unwrap_or_else(|| panic!("a step runs `{needle}`"))
    };
    let leg = run_of(legs, "powerset run");
    assert!(!leg.contains("${{"), "{leg}");
    let leg_shard = legs["steps"]
        .as_sequence()
        .unwrap()
        .iter()
        .find(|s| s["run"].as_str() == Some(leg.as_str()))
        .unwrap();
    assert_eq!(
        leg_shard["env"]["SHARD"].as_str(),
        Some("${{ matrix.shard }}")
    );

    let plan_limit = shell_limit(&run_of(plan, "powerset plan"));
    let leg_limit = shell_limit(&leg);
    assert!(
        plan_limit + 5 <= plan["timeout-minutes"].as_u64().unwrap(),
        "the planner's {plan_limit} minutes leave less than its setup"
    );
    assert!(
        leg_limit + 15 <= legs["timeout-minutes"].as_u64().unwrap(),
        "the leg's {leg_limit} minutes leave less than its setup"
    );
}
