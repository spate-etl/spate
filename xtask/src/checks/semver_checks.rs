//! The semver gate: the tree's public API against the release the registry
//! serves, and the key the parsed baselines are cached under.
//!
//! `--packages` restricts the comparison to a named set. An empty set is an
//! error, so a workflow expression that resolves to nothing fails the gate.
//!
//! The published release is the baseline a version number is a claim about, and
//! it moves only at a release. A break is expected once one is announced, so a
//! finding passes when the release being prepared announces a breaking change:
//! a fragment opening with `**Breaking:**`. That excuse is workspace-wide:
//! after the first announced break of a release cycle, a later pull request
//! breaking a different crate passes with no fragment of its own. The version
//! still derives as a minor, and the release note for that second break is
//! given up.
//!
//! Pre-1.0 a breaking change ships in a minor bump, so the gate exists to force
//! the announcement. A finding with nothing announcing a break fails.
//!
//! The tool reads rustdoc's JSON, a format that changes between Rust releases,
//! and one version of the tool reads only some formats. The gate therefore
//! builds on the pinned stable toolchain.
//!
//! A proc-macro crate is skipped with a notice, since the tool reads no API
//! from one. A change is breaking, and needs a `**Breaking:**` fragment by
//! review, when code using the macro stops compiling or an item it generates
//! for the same input changes or goes away.

use std::path::Path;

use serde_json::Value;

use crate::checks::scratch::Scratch;
use crate::checks::{alloc_snapshot, changelog};
use crate::run::{self, Completed, Error, Outcome, Step, Streams};

/// The prefix on every line this check writes for itself.
const TOOL: &str = "semver-checks";

/// The agent the sparse index sees.
pub(crate) const UA: &str = "spate-release (github.com/spate-etl/spate)";

/// The tool's verdict for a run.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Verdict {
    Clean,
    Breaking,
    Error,
}

/// The tool's exit codes, from its own documentation: 0 is clean, 100 is
/// "required bump not satisfied", 101 is "could not complete". Every other code
/// is could-not-complete, since a gate that cannot evaluate must not pass.
fn classify_exit(code: i32) -> Verdict {
    match code {
        0 => Verdict::Clean,
        100 => Verdict::Breaking,
        _ => Verdict::Error,
    }
}

/// A crate's path in the sparse index. The scheme keys on name length, and the
/// short arms keep a future short name from probing a URL that answers 404 for
/// the wrong reason.
pub(crate) fn index_path(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    let slice = |from: usize, len: usize| -> String { chars.iter().skip(from).take(len).collect() };
    match chars.len() {
        1 => format!("1/{name}"),
        2 => format!("2/{name}"),
        3 => format!("3/{}/{name}", slice(0, 1)),
        _ => format!("{}/{}/{name}", slice(0, 2), slice(2, 2)),
    }
}

/// The version the tree is compared against, from a crate's sparse-index entry.
///
/// The index lists one JSON object per published version in publish order, so
/// the newest live version is the last entry that is not yanked. A crate whose
/// every version is yanked has no baseline, and neither does one whose newest
/// live entry names an empty version. An entry of any other JSON shape is a
/// parse failure, so a body the gate cannot read never reports a pass.
fn baseline_version(body: &str) -> Result<Option<String>, String> {
    let mut latest = None;
    for entry in serde_json::Deserializer::from_str(body).into_iter::<Value>() {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.is_object() {
            return Err("an entry is not a JSON object".to_owned());
        }
        if yanked(&entry) {
            continue;
        }
        latest = Some(version_field(&entry));
    }
    Ok(latest.filter(|v| !v.is_empty()))
}

/// Whether an index entry is withdrawn. Only `false` and `null` leave a version
/// live, so a `yanked` of any other shape withdraws it.
fn yanked(entry: &Value) -> bool {
    !matches!(
        entry.get("yanked"),
        None | Some(Value::Null) | Some(Value::Bool(false))
    )
}

/// An entry's `vers`, rendered as a raw JSON filter renders it: a string bare,
/// anything else in its JSON spelling, and an absent field as `null`.
fn version_field(entry: &Value) -> String {
    match entry.get("vers") {
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
        None => "null".to_owned(),
    }
}

/// The workspace version, from the root manifest's own `version` key. Several
/// matching lines join on newlines, as a capture of the same search would.
pub(crate) fn workspace_version(manifest: &str) -> String {
    manifest
        .split('\n')
        .filter_map(|line| line.strip_prefix("version = \"")?.strip_suffix('"'))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The fields a shell word split yields under the default separators.
fn fields(list: &str) -> impl Iterator<Item = &str> {
    list.split([' ', '\t', '\n']).filter(|f| !f.is_empty())
}

/// Whether a `--packages` value names crates this tree holds.
///
/// The value arrives from a workflow expression, so a name is matched against a
/// character class and never used as a pattern. A name that is not a crate
/// directory means the closure table went stale, and checking nothing would
/// report a pass over an unexamined surface.
fn packages_valid(root: &Path, list: &str) -> bool {
    if list.replace(' ', "").is_empty() {
        return false;
    }
    fields(list).all(|name| {
        name.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            && root.join("crates").join(name).is_dir()
    })
}

/// The cache key for the parsed baselines under `target/semver-checks/cache`.
///
/// The release tag names the versions the registry serves. A rustdoc format is
/// tied to the compiler that emitted it and the reader is tied to the tool
/// version, so both join the key and never produce a hit the reader rejects.
fn cache_key(uname: &str, tag: &str, rustc: &str, tool: &str) -> String {
    format!(
        "semver-baseline-{uname}-{tag}-{}-{}",
        sanitize(rustc),
        sanitize(tool)
    )
}

/// Every byte outside `A-Za-z0-9.` becomes a hyphen, then one trailing hyphen
/// is dropped.
fn sanitize(raw: &str) -> String {
    let mut out: String = raw
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b == b'.' {
                char::from(b)
            } else {
                '-'
            }
        })
        .collect();
    if out.ends_with('-') {
        out.pop();
    }
    out
}

/// The invocation one group takes: every package it names, then the release
/// type where the group pins one. `toolchain` is the pinned stable, which the
/// tool's own cargo and rustdoc calls inherit.
fn group_step(toolchain: &str, release_type: Option<&str>, pkgs: &[String]) -> Step<'static> {
    let mut step = Step::new("cargo", [&format!("+{toolchain}"), "semver-checks"]);
    for pkg in pkgs {
        step = step.args(["--package", pkg]);
    }
    if let Some(rt) = release_type {
        step = step.args(["--release-type", rt]);
    }
    step
}

/// Whether a manifest declares a proc-macro library: `proc-macro = true`,
/// `proc_macro = true`, or a `crate-type` listing `"proc-macro"`.
fn proc_macro(manifest: &str) -> Result<bool, String> {
    let table: toml::Table = toml::from_str(manifest).map_err(|e| e.to_string())?;
    let Some(lib) = table.get("lib").and_then(toml::Value::as_table) else {
        return Ok(false);
    };
    let flagged = ["proc-macro", "proc_macro"]
        .iter()
        .any(|key| lib.get(*key).and_then(toml::Value::as_bool) == Some(true));
    let typed = lib
        .get("crate-type")
        .and_then(toml::Value::as_array)
        .is_some_and(|types| types.iter().any(|t| t.as_str() == Some("proc-macro")));
    Ok(flagged || typed)
}

/// Whether the crate under `crates/<name>` is a proc-macro crate.
pub(crate) fn is_proc_macro(root: &Path, name: &str) -> Result<bool, Error> {
    let path = root.join("crates").join(name).join("Cargo.toml");
    let manifest = std::fs::read_to_string(&path)
        .map_err(|e| Error::msg(format!("{}: {e}", path.display())))?;
    proc_macro(&manifest).map_err(|e| Error::msg(format!("{}: {e}", path.display())))
}

/// The publishable crates, by directory name under `crates/`, sorted.
fn crates_now(root: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(root.join("crates")) else {
        return Vec::new();
    };
    let mut out: Vec<String> = entries
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|name| !name.starts_with('.'))
        .collect();
    out.sort();
    out
}

/// The newest release tag, which names the versions the registry serves.
pub(crate) fn last_tag(root: &Path) -> Result<String, Error> {
    let step = Step::new("git", ["tag", "--list", "v[0-9]*", "--sort=-v:refname"]);
    let listing = run::capture(root, &step)?;
    Ok(listing.split('\n').next().unwrap_or_default().to_owned())
}

/// One batched comparison over the named crates, accumulating into `checked`
/// and `breaking`.
///
/// One invocation per group: the tool shares a rustdoc build across the
/// packages of a single run and shares nothing between runs. A break re-runs
/// the group one crate at a time to name which crates broke. The findings are
/// already on the log from the batch, so a re-run prints its output only when
/// it fails to complete.
fn check_group(
    root: &Path,
    toolchain: &str,
    release_type: Option<&str>,
    pkgs: &[String],
    checked: &mut usize,
    breaking: &mut Vec<String>,
) -> Outcome {
    if pkgs.is_empty() {
        return Ok(());
    }
    println!(
        "{TOOL}: checking {} crate(s) against their published baseline",
        pkgs.len()
    );
    let code = run::complete(
        root,
        &group_step(toolchain, release_type, pkgs),
        Streams::Inherit,
    )?
    .code;
    match classify_exit(code) {
        Verdict::Clean => *checked += pkgs.len(),
        Verdict::Breaking => {
            *checked += pkgs.len();
            for pkg in pkgs {
                attribute(root, toolchain, release_type, pkg, breaking)?;
            }
        }
        Verdict::Error => {
            return Err(Error::msg(format!(
                "cargo semver-checks exited {code} without a verdict. That is the\n  \
                 tool failing to complete, not an API judgement; read its output above."
            )));
        }
    }
    Ok(())
}

/// Re-runs one crate of a broken batch and records its verdict.
fn attribute(
    root: &Path,
    toolchain: &str,
    release_type: Option<&str>,
    pkg: &str,
    breaking: &mut Vec<String>,
) -> Outcome {
    let alone = [pkg.to_owned()];
    let run = run::complete(
        root,
        &group_step(toolchain, release_type, &alone),
        Streams::Capture,
    )?;
    match classify_exit(run.code) {
        Verdict::Breaking => breaking.push(pkg.to_owned()),
        Verdict::Clean => {}
        Verdict::Error => return Err(attribution_failed(pkg, &run)),
    }
    Ok(())
}

/// The error for a re-run that did not complete, carrying the tool's output.
fn attribution_failed(pkg: &str, run: &Completed) -> Error {
    let output: String = [run.stdout.trim_end(), run.stderr.trim_end()]
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| format!("\n{s}"))
        .collect();
    Error::msg(format!(
        "cargo semver-checks exited {} for {pkg} while attributing a break.\n  \
         The batch already reported the findings. The re-run's output:{output}",
        run.code
    ))
}

/// Fetches a crate's sparse-index entry, answering the status code and body.
///
/// Only 200 and 404 are answers. A transport failure fails the run before it
/// can claim anything.
pub(crate) fn fetch_index(root: &Path, name: &str) -> Result<(String, String), Error> {
    fetch(
        root,
        &format!("https://index.crates.io/{}", index_path(name)),
    )
    .map_err(|_| {
        Error::msg(format!(
            "the index request for {name} failed outright; the check cannot evaluate"
        ))
    })
}

/// The status code and body of a GET. The body goes through a file, which curl
/// truncates before each retry, so only the last attempt's body is read.
fn fetch(root: &Path, url: &str) -> Result<(String, String), Error> {
    let scratch = Scratch::new("spate-index")?;
    let out = scratch.join("body");
    let step = Step::new(
        "curl",
        [
            "-sS",
            "--retry",
            "3",
            "--max-time",
            "30",
            "-w",
            "%{http_code}",
            "-o",
        ],
    )
    .arg(out.to_string_lossy())
    .arg("-H")
    .arg(format!("User-Agent: {UA}"))
    .arg(url);
    let code = run::capture(root, &step)?;
    // curl creates no file for an empty body.
    let body = match std::fs::read_to_string(&out) {
        Ok(body) => body,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(Error::msg(format!("{}: {e}", out.display()))),
    };
    Ok((code.trim().to_owned(), body))
}

/// Compares the tree against what is published.
pub(crate) fn registry(root: &Path, explain: bool, packages: Option<&str>) -> Outcome {
    let selected = match packages {
        Some(list) => {
            if !packages_valid(root, list) {
                return Err(Error::msg(format!(
                    "--packages needs a space-separated list of crate directory names under crates/,\n  \
                     and got '{list}'. An empty or unrecognized value is a wiring fault in the\n  \
                     caller, and passing it would check the wrong set or nothing at all."
                )));
            }
            fields(list).map(str::to_owned).collect()
        }
        None => crates_now(root),
    };
    let toolchain = alloc_snapshot::pinned(root)?;
    if explain {
        println!(
            "(reads the sparse index for {} crate(s), then runs cargo +{toolchain} semver-checks)",
            selected.len()
        );
        return Ok(());
    }

    let manifest = std::fs::read_to_string(root.join("Cargo.toml"))
        .map_err(|e| Error::msg(format!("Cargo.toml: {e}")))?;
    let current = workspace_version(&manifest);
    let mut plain: Vec<String> = Vec::new();
    let mut pinned: Vec<String> = Vec::new();
    let mut skipped = 0usize;
    for name in &selected {
        if is_proc_macro(root, name)? {
            println!(
                "::notice::{name} is a proc-macro crate, which cargo semver-checks reads no API from."
            );
            println!(
                "  A change is breaking, and needs a **Breaking:** fragment by review, when code using the macro stops compiling or an item it generates for the same input changes or goes away."
            );
            skipped += 1;
            continue;
        }
        let (code, body) = fetch_index(root, name)?;
        match code.as_str() {
            "200" => {}
            "404" => {
                println!(
                    "::notice::{name} has no published baseline, so there is nothing to diff against."
                );
                println!(
                    "  Its name is claimed by hand at the first release including it; see RELEASING.md."
                );
                skipped += 1;
                continue;
            }
            other => {
                return Err(Error::msg(format!(
                    "the sparse index answered {other} for {name}; refusing to report a pass it cannot evaluate"
                )));
            }
        }
        let Some(latest) = baseline_version(&body)
            .map_err(|e| Error::msg(format!("the index entry for {name} does not parse: {e}")))?
        else {
            println!(
                "::notice::every published version of {name} is yanked; nothing to diff against."
            );
            skipped += 1;
            continue;
        };
        // Between a release merge and its publish the tree's version is ahead
        // of the registry, and the default classification then drops every
        // lint. Pinning the expectation to a minor keeps the major-breaking
        // lints running across that window.
        if latest == current {
            plain.push(name.clone());
        } else {
            pinned.push(name.clone());
        }
    }

    let mut checked = 0usize;
    let mut breaking: Vec<String> = Vec::new();
    if !(plain.is_empty() && pinned.is_empty()) {
        alloc_snapshot::require_pinned(root, false, &toolchain)?;
    }
    check_group(root, &toolchain, None, &plain, &mut checked, &mut breaking)?;
    check_group(
        root,
        &toolchain,
        Some("minor"),
        &pinned,
        &mut checked,
        &mut breaking,
    )?;

    if checked + skipped == 0 {
        return Err(Error::msg(
            "the selection named no crate to check, so the check evaluated nothing",
        ));
    }

    breaking.extend(removed_since(root, &last_tag(root)?));

    if !breaking.is_empty() {
        return verdict(root, &breaking);
    }
    if checked == 0 {
        println!("{TOOL}: every selected crate was skipped, as the notices above say;");
        println!("  nothing was compared.");
        return Ok(());
    }
    println!("{TOOL}: {checked} crate(s) hold their published API surface.");
    Ok(())
}

/// The crates a tag published that the tree no longer holds, each marked as a
/// removal.
///
/// A removal is breaking whatever the tool says about what remains. It needs no
/// build, so it is judged over every crate. The listing is read whatever status
/// `git` reports, so a tag naming no tree yields nothing.
fn removed_since(root: &Path, tag: &str) -> Vec<String> {
    let step = Step::new("git", ["ls-tree", "--name-only"]).arg(format!("{tag}:crates"));
    let Ok(Completed { stdout, .. }) = run::complete(root, &step, Streams::Collect) else {
        return Vec::new();
    };
    fields(&stdout)
        .filter(|name| !root.join("crates").join(name).is_dir())
        .map(|name| format!("{name}(removed)"))
        .collect()
}

/// Reports a break, passing it where the release being prepared announces one.
fn verdict(root: &Path, breaking: &[String]) -> Outcome {
    let list: String = breaking.iter().map(|b| format!(" {b}")).collect();
    if changelog::breaking_announced(root)? {
        println!("{TOOL}: breaking against the registry:{list}");
        println!(
            "  A changelog fragment announces a break in this release; the next release derives as a minor."
        );
        return Ok(());
    }

    println!(
        "::error::Breaking against the registry, and nothing in this release announces a break:{list}"
    );
    println!(
        "::error::The release derivation reads changelog.d/ for a fragment opening with \
         **Breaking:**, so this break would under-bump the next version. Add one saying what \
         breaks and what somebody upgrading has to change."
    );
    Err(Error::status(1))
}

/// Prints the baseline cache key, on `$GITHUB_OUTPUT` where a runner named one.
pub(crate) fn print_cache_key(root: &Path, explain: bool) -> Outcome {
    let toolchain = alloc_snapshot::pinned(root)?;
    if explain {
        println!(
            "(reads the newest release tag, and the rustc {toolchain} and cargo-semver-checks versions)"
        );
        return Ok(());
    }
    let tag = last_tag(root)?;
    if tag.is_empty() {
        return Err(Error::msg(
            "no vX.Y.Z tag, so there is no published baseline to key on",
        ));
    }
    alloc_snapshot::require_pinned(root, false, &toolchain)?;
    let on_pin = format!("+{toolchain}");
    let uname = run::capture(root, &Step::new("uname", ["-s"]))?;
    let rustc = run::capture(root, &Step::new("rustc", [&on_pin, "-V"]))?;
    let tool = run::capture(
        root,
        &Step::new("cargo", [&on_pin, "semver-checks", "--version"]),
    )?;
    let key = cache_key(uname.trim_end_matches('\n'), &tag, &rustc, &tool);
    eprintln!("{TOOL}: {key}");
    match crate::ci::output_file() {
        Some(path) => append_output(&path, &key),
        None => {
            println!("{key}");
            Ok(())
        }
    }
}

/// Appends one `key=value` line to a workflow's step-output file.
fn append_output(path: &Path, key: &str) -> Outcome {
    crate::ci::append_to(path, &format!("key={key}\n"))
        .map_err(|e| Error::msg(format!("{}: {e}", path.display())))
}

#[cfg(test)]
mod tests;
