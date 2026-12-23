//! The process-level contract of `cargo xtask container-image`: which lane it
//! resolves, which stream each line lands on, and the argv it hands `docker`.
//!
//! `docker` is a recording shim on `PATH`, so nothing here contacts a daemon.
//! The shim is a shell script, so this binary is empty off unix.
#![cfg(unix)]

use std::ffi::OsStr;
use std::path::PathBuf;
use std::process::Output;

mod support;

/// The service every case resolves.
const SERVICE: &str = "clickhouse";

/// A lane name no tree holds.
const GHOST: &str = "ghost-lane";

/// What the shim writes on a `pull`, standing in for the digest line docker
/// prints there.
const PULLED: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";

/// The shell body of an `image inspect` for an image docker does not hold.
const ABSENT: &str = "exit 1";

/// A directory holding a `docker` that records its argv and pulls nothing.
struct Shim(support::Scratch);

impl Shim {
    fn new(name: &str) -> Self {
        Self::pulling(name, &format!("echo '{PULLED}'"))
    }

    /// A shim holding no image, which runs `pull` as the shell body of each
    /// `docker pull`.
    fn pulling(name: &str, pull: &str) -> Self {
        Self::answering(name, ABSENT, pull)
    }

    /// A shim that runs `inspect` as the shell body of each `docker image
    /// inspect` and `pull` as that of each `docker pull`, and exits 0 from
    /// every invocation neither body ends.
    fn answering(name: &str, inspect: &str, pull: &str) -> Self {
        let dir = support::Scratch::new(&format!("spate-xtask-docker-{name}")).unwrap();
        // One NUL-terminated field per argument, one line per invocation.
        support::shim(
            dir.dir(),
            "docker",
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do printf '%s\\0' \"$a\" >>\"$SPATE_DOCKER_LOG\"; done\n\
                 printf '\\n' >>\"$SPATE_DOCKER_LOG\"\n\
                 if [ \"$1\" = image ]; then\n{inspect}\nfi\n\
                 if [ \"$1\" = pull ]; then\n{pull}\nfi\n\
                 exit 0\n"
            ),
        );
        Self(dir)
    }

    fn log(&self) -> PathBuf {
        self.0.join("argv")
    }

    /// Every invocation of the shim so far, in order.
    fn calls(&self) -> Vec<Vec<String>> {
        let Ok(text) = std::fs::read_to_string(self.log()) else {
            return Vec::new();
        };
        text.lines()
            .map(|line| {
                line.split('\0')
                    .filter(|a| !a.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .collect()
    }
}

/// One run of the task runner, with the shim ahead of anything else on `PATH`
/// and the lane variable under the case's control.
fn xtask(shim: &Shim, lane: Option<&OsStr>, args: &[&str]) -> Output {
    let mut command = support::xtask();
    command
        .arg("container-image")
        .args(args)
        .env("PATH", support::path_with(shim.0.dir()))
        .env("SPATE_DOCKER_LOG", shim.log())
        // The annotation prefix would otherwise depend on the host.
        .env_remove("GITHUB_ACTIONS");
    match lane {
        Some(lane) => command.env("SPATE_CLICKHOUSE_LANE", lane),
        None => command.env_remove("SPATE_CLICKHOUSE_LANE"),
    };
    command.output().unwrap()
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// The `name:tag` the primary lane pins, taken from the runner itself so a
/// bump moving the pin moves the expectation with it.
fn primary_tag(shim: &Shim) -> String {
    let out = xtask(shim, None, &[SERVICE]);
    assert!(out.status.success(), "{}", stderr(&out));
    stdout(&out).trim().to_owned()
}

/// A pull fetches the digest and re-tags it locally. stdout holds the local
/// tag alone, and docker's own line lands on stderr.
#[test]
fn a_pull_reaches_the_digest_and_prints_the_local_tag_alone() {
    let shim = Shim::new("pull");
    let tagged = primary_tag(&shim);

    let out = xtask(&shim, None, &["--pull", SERVICE]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), format!("{tagged}\n"));
    assert_eq!(stderr(&out), format!("{PULLED}\n"));

    let calls = shim.calls();
    assert_eq!(calls.len(), 3, "{calls:?}");
    let by_digest = calls[1].get(2).cloned().unwrap_or_default();
    assert!(by_digest.contains("@sha256:"), "{calls:?}");
    assert_eq!(calls[0], inspecting(&by_digest));
    assert_eq!(calls[1], ["pull", "--quiet", &by_digest]);
    assert_eq!(calls[2], ["tag", &by_digest, &tagged]);
}

/// The argv that asks docker whether it holds an image.
fn inspecting(by_digest: &str) -> [&str; 5] {
    ["image", "inspect", "--format", "{{.Id}}", by_digest]
}

/// An image docker already holds under the pinned digest is re-tagged and not
/// pulled, so the registry is not asked. stdout holds the local tag alone.
#[test]
fn an_image_docker_holds_is_retagged_and_not_pulled() {
    let shim = Shim::answering(
        "present",
        &format!("echo '{PULLED}'\necho 'from inspect' >&2"),
        "exit 1",
    );
    let tagged = primary_tag(&shim);
    let out = xtask(&shim, None, &["--ref", SERVICE]);
    assert!(out.status.success(), "{}", stderr(&out));
    let reference = stdout(&out);
    let digest = reference.trim().rsplit_once('@').expect("a digest").1;
    let name = tagged.rsplit_once(':').expect("a tag").0;
    let by_digest = format!("{name}@{digest}");

    let out = xtask(&shim, None, &["--pull", SERVICE]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), format!("{tagged}\n"));
    assert_eq!(
        stderr(&out),
        format!("container-image: {by_digest} is already here; not pulled\n")
    );
    let calls = shim.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0], inspecting(&by_digest));
    assert_eq!(calls[1], ["tag", &by_digest, &tagged]);
}

/// Any failed inspect leads to a pull, whichever status docker gave.
#[test]
fn an_inspect_that_fails_in_any_way_leads_to_a_pull() {
    for code in [1, 125] {
        let shim = Shim::answering(
            &format!("inspect-{code}"),
            &format!("exit {code}"),
            &format!("echo '{PULLED}'"),
        );
        let out = xtask(&shim, None, &["--pull", SERVICE]);
        assert!(out.status.success(), "{code}: {}", stderr(&out));
        let calls = shim.calls();
        let run: Vec<&str> = calls.iter().map(|call| call[0].as_str()).collect();
        assert_eq!(run, ["image", "pull", "tag"], "{code}");
    }
}

/// The lane variable selects the lane every mode resolves. A lane no tree holds
/// fails, so the primary lane's image cannot stand in for it.
#[test]
fn the_lane_variable_selects_the_lane() {
    let shim = Shim::new("variable");
    let ghost = OsStr::new(GHOST);
    let missing = format!("no such lane: ci/{SERVICE}/{GHOST}/Dockerfile");
    for args in [
        vec![SERVICE],
        vec!["--ref", SERVICE],
        vec!["--pull", SERVICE],
        vec!["--pull-all"],
        vec!["--selected-lane", SERVICE],
    ] {
        let out = xtask(&shim, Some(ghost), &args);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {}", stderr(&out));
        let reported = stderr(&out);
        assert!(
            reported.ends_with(&format!("xtask: {missing}\n")),
            "{args:?}: {reported}"
        );
        assert_eq!(stdout(&out), "", "{args:?}");
    }
    assert!(shim.calls().is_empty(), "{:?}", shim.calls());
}

/// With no lane variable, `--selected-lane` prints the lane `PRIMARY` names.
#[test]
fn the_selected_lane_mode_prints_the_primary_lane_when_unset() {
    let shim = Shim::new("selected-primary");
    let primary = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../ci/{SERVICE}/PRIMARY")),
    )
    .unwrap();
    let out = xtask(&shim, None, &["--selected-lane", SERVICE]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), format!("{}\n", primary.trim()));
    assert!(shim.calls().is_empty(), "{:?}", shim.calls());
}

/// `--selected-lane` prints the lane the variable names, so a test harness
/// learns which lane it runs without parsing the variable itself.
#[test]
fn the_selected_lane_mode_prints_the_lane_the_variable_names() {
    let shim = Shim::new("selected-named");
    let lanes = lanes_of(SERVICE);
    let primary = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../ci/{SERVICE}/PRIMARY")),
    )
    .unwrap();
    let other = lanes
        .iter()
        .find(|lane| **lane != primary.trim())
        .expect("a service with a second lane");
    let out = xtask(
        &shim,
        Some(OsStr::new(other)),
        &["--selected-lane", SERVICE],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), format!("{other}\n"));
}

/// The lane directories of one service, sorted.
fn lanes_of(service: &str) -> Vec<String> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../ci/{service}"));
    let mut out: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().join("Dockerfile").is_file())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    out.sort();
    out
}

/// A value that is not UTF-8 names no lane, and fails rather than resolving.
#[test]
fn a_lane_variable_that_is_not_utf8_fails() {
    use std::os::unix::ffi::OsStrExt;

    let shim = Shim::new("variable-bytes");
    let out = xtask(&shim, Some(OsStr::from_bytes(b"lt\xffs")), &[SERVICE]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(stderr(&out), "xtask: SPATE_CLICKHOUSE_LANE is not UTF-8\n");
    assert_eq!(stdout(&out), "");
}

/// The services the tree declares, sorted as `--pull-all` walks them.
fn services() -> Vec<String> {
    let ci = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../ci");
    let mut out: Vec<String> = std::fs::read_dir(ci)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|name| !name.starts_with('.'))
        .collect();
    out.sort();
    out
}

/// `--pull-all` names each service and the lane it took on stderr, and pulls
/// that lane.
#[test]
fn pull_all_names_each_service_and_pulls_its_selected_lane() {
    let shim = Shim::new("pull-all");
    let services = services();
    let tagged: Vec<String> = services
        .iter()
        .map(|service| {
            let out = xtask(&shim, None, &[service]);
            assert!(out.status.success(), "{}", stderr(&out));
            stdout(&out).trim().to_owned()
        })
        .collect();

    let out = xtask(&shim, None, &["--pull-all"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "");
    let reported = stderr(&out);
    let lines: Vec<&str> = reported.lines().collect();
    let calls = shim.calls();
    assert_eq!(lines.len(), 2 * services.len(), "{lines:?}");
    assert_eq!(calls.len(), 3 * services.len(), "{calls:?}");
    for (i, service) in services.iter().enumerate() {
        // The lane a service selects is the tree's to choose, so its line is
        // held to the service it names.
        assert!(
            lines[2 * i].starts_with(&format!("{service}: ")),
            "{lines:?}"
        );
        assert_eq!(lines[2 * i + 1], PULLED, "{lines:?}");
        assert_eq!(calls[3 * i][0], "image");
        assert_eq!(calls[3 * i + 1][0], "pull");
        assert_eq!(
            calls[3 * i + 2],
            ["tag", &calls[3 * i + 1][2], &tagged[i]],
            "{calls:?}"
        );
    }
}

/// `--explain` prints the plan and runs none of it.
#[test]
fn explain_prints_the_plan_and_runs_nothing() {
    let shim = Shim::new("explain");
    let out = xtask(&shim, None, &["--pull", SERVICE, "--explain"]);
    assert!(out.status.success(), "{}", stderr(&out));

    let printed = stdout(&out);
    let lines: Vec<&str> = printed.lines().collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(
        lines[0].starts_with("docker image inspect --format "),
        "{lines:?}"
    );
    assert!(lines[1].starts_with("docker pull --quiet "), "{lines:?}");
    assert!(lines[2].starts_with("docker tag "), "{lines:?}");
    assert!(shim.calls().is_empty(), "{:?}", shim.calls());

    // Resolving reads a manifest and runs nothing, so `--explain` names the
    // file instead of the reference it holds.
    let out = xtask(&shim, None, &[SERVICE, "--explain"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let printed = stdout(&out);
    assert!(
        printed.starts_with(&format!("(reads ci/{SERVICE}/")),
        "stdout: {printed:?}"
    );
    assert!(printed.ends_with("/Dockerfile)\n"), "stdout: {printed:?}");
}

/// The stderr docker printed when the registry's token endpoint reset the
/// connection.
const RESET: &str = "Error response from daemon: failed to resolve reference \"docker.io/apache/kafka-native@sha256:11fde816adf384402de9f3e57aeaf2c3722ba0671610247817688d07441714b4\": failed to authorize: failed to fetch oauth token: Post \"https://auth.docker.io/token\": read tcp 10.1.0.201:50708->172.64.144.78:443: read: connection reset by peer";

/// A pull that fails once on a connection reset runs again and succeeds.
/// stdout still holds the local tag alone.
#[test]
fn a_pull_reset_once_is_tried_again() {
    let shim = Shim::pulling(
        "reset-once",
        &format!(
            "if [ ! -e \"$SPATE_DOCKER_LOG.failed\" ]; then\n\
               : >\"$SPATE_DOCKER_LOG.failed\"\n\
               echo '{RESET}' >&2\n\
               exit 1\n\
             fi\n\
             echo '{PULLED}'"
        ),
    );
    let tagged = primary_tag(&shim);

    let out = xtask(&shim, None, &["--pull", SERVICE]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), format!("{tagged}\n"));
    assert_eq!(
        stderr(&out),
        format!(
            "{RESET}\n\
             container-image: the pull failed on an error that can pass; pull 2 of 3 in 2s\n\
             {PULLED}\n"
        )
    );
    let calls = shim.calls();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert_eq!(calls[1], calls[2]);
    assert_eq!(calls[2][0], "pull");
    assert_eq!(calls[3], ["tag", &calls[1][2], &tagged]);
}

/// A pull the registry refuses fails on its first run, and nothing is tagged.
#[test]
fn a_refused_pull_fails_at_once() {
    let unknown = "Error response from daemon: manifest unknown";
    let shim = Shim::pulling("refused", &format!("echo '{unknown}' >&2\nexit 1"));

    let out = xtask(&shim, None, &["--pull", SERVICE]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(stdout(&out), "");
    let calls = shim.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    let by_digest = &calls[1][2];
    assert_eq!(
        stderr(&out),
        format!("{unknown}\nxtask: `docker pull --quiet {by_digest}` exited 1\n")
    );
}
