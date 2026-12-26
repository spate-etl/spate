//! The process-level contract of `cargo xtask bench report` and
//! `cargo xtask tidy perf-report`: the exit status each outcome reports, which
//! stream carries what, and the bytes the flag file holds.
//!
//! The flag file crosses into `perf-label.yml`, so one case here reads that
//! workflow and holds the bytes to the arms it matches on.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

mod support;

/// One summary whose instruction count crossed its threshold.
const HOT: &str = r#"{"version":"7","package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":107000,"old":100000},"change":{"diff_pct":"7.0"}}}}}}]}"#;

/// One summary that moved nothing past a threshold.
const QUIET: &str = r#"{"version":"7","package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":100000,"old":99000},"change":{"diff_pct":"1.0"}}}}}}]}"#;

/// [`HOT`] in the summary layout before the one this report reads.
const HOT_V6: &str = r#"{"version":"6","package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","summaries":{"total":{"summary":{"Callgrind":{"Ir":{"metrics":{"Both":[{"Int":107000},{"Int":100000}]},"diffs":{"diff_pct":"7.0"}}}}}}}]}"#;

/// The whole report [`HOT`] renders.
const HOT_REPORT: &str = "\
## Instruction counts

Callgrind instructions (`Ir`) per bench: pull request vs baseline.
Advisory: numbers never block a merge; a bench that stops running does.
A **bold** delta crossed a provisional threshold, which syncs the
`affects-performance` label and starts the thread check.

| Shard | Arch | Bench | PR | baseline | Δ |
| --- | --- | --- | ---: | ---: | ---: |
| spate-json |  | decode::decode_value flat_record | 107000 | 100000 | **+7%** (over threshold) |

<details><summary>All metrics</summary>

**spate-json — decode::decode_value flat_record** — callgrind

| Metric | PR | baseline | Δ |
| --- | ---: | ---: | ---: |
| Ir | 107000 | 100000 | +7% |

</details>
";

/// The usage line every invocation naming no readable summaries file reports.
const USAGE: &str = "xtask: usage: cargo xtask bench report [--regressions-out FILE] \
                     [--flagged-out FILE] [--toolchains] <summaries> [<baseline-label>]. Needs a \
                     non-empty, readable summaries file\n";

/// A directory holding this case's fixtures and whatever flag file it writes.
struct Scratch(support::Scratch);

impl Scratch {
    fn new(name: &str) -> Self {
        Self(support::Scratch::new(&format!("spate-xtask-perf-report-test-{name}")).unwrap())
    }

    /// Writes one summaries file and answers its path.
    fn summaries(&self, body: &str) -> PathBuf {
        let path = self.0.join("summaries.jsonl");
        std::fs::write(&path, body).unwrap();
        path
    }

    fn flag(&self) -> PathBuf {
        self.0.join("has_regressions")
    }

    /// The flag file's bytes, or nothing where none was written.
    fn flag_body(&self) -> Option<String> {
        std::fs::read_to_string(self.flag()).ok()
    }
}

fn xtask(args: &[&str]) -> Output {
    // The annotation prefix would otherwise depend on the host.
    support::run(args, &["GITHUB_ACTIONS"], &[])
}

fn report(args: &[&str]) -> Output {
    let mut all = vec!["bench", "report"];
    all.extend_from_slice(args);
    xtask(&all)
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn path(p: &Path) -> String {
    p.display().to_string()
}

/// The rendered report reaches stdout whole, nothing reaches stderr, and the
/// flag file holds the bare boolean.
#[test]
fn a_rendered_report_is_stdout_and_the_flag_is_its_own_file() {
    let scratch = Scratch::new("rendered");
    let summaries = scratch.summaries(HOT);
    let out = report(&[
        "--regressions-out",
        &path(&scratch.flag()),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(stdout(&out), HOT_REPORT);
    assert_eq!(stderr(&out), "");
    assert_eq!(scratch.flag_body().as_deref(), Some("true\n"));
}

/// A run that names no flag file writes none, and renders the same report.
#[test]
fn naming_no_flag_file_writes_none() {
    let scratch = Scratch::new("no-flag");
    let summaries = scratch.summaries(HOT);
    let out = report(&[&path(&summaries)]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(stdout(&out), HOT_REPORT);
    assert_eq!(stderr(&out), "");
    assert_eq!(scratch.flag_body(), None);
}

/// A run that crossed no threshold still writes the flag, so a pull request
/// that moves nothing has the label taken off it.
#[test]
fn a_run_that_crossed_no_threshold_writes_false() {
    let scratch = Scratch::new("quiet");
    let summaries = scratch.summaries(QUIET);
    let out = report(&[
        "--regressions-out",
        &path(&scratch.flag()),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(stderr(&out), "");
    assert_eq!(
        stdout(&out)
            .lines()
            .filter(|l| l.starts_with("| spate-json |"))
            .collect::<Vec<_>>(),
        ["| spate-json |  | decode::decode_value flat_record | 100000 | 99000 | +1% |"]
    );
    assert_eq!(scratch.flag_body().as_deref(), Some("false\n"));
}

/// The baseline label names the old column, and an empty one falls back to the
/// generic word, so no row claims its shard measured nothing.
#[test]
fn the_baseline_label_names_the_old_column() {
    let scratch = Scratch::new("label");
    let summaries = scratch.summaries(QUIET);
    for (label, header) in [
        (Some("main @ abcdef"), "main @ abcdef"),
        (Some(""), "baseline"),
        (None, "baseline"),
    ] {
        let mut args = vec![path(&summaries)];
        if let Some(label) = label {
            args.push(label.to_owned());
        }
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let out = report(&refs);
        assert_eq!(out.status.code(), Some(0), "{label:?}: {}", stderr(&out));
        assert_eq!(stderr(&out), "", "{label:?}");
        assert_eq!(
            stdout(&out)
                .lines()
                .filter(|l| l.starts_with("| Shard |"))
                .collect::<Vec<_>>(),
            [format!("| Shard | Arch | Bench | PR | {header} | Δ |")],
            "{label:?}"
        );
    }
}

/// Arguments past the summaries file and the label are ignored.
#[test]
fn arguments_past_the_label_are_ignored() {
    let scratch = Scratch::new("extra");
    let summaries = scratch.summaries(HOT);
    let out = report(&[&path(&summaries), "baseline", "extra", "--more"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(stdout(&out), HOT_REPORT);
    assert_eq!(stderr(&out), "");
}

/// An invocation naming no readable, non-empty summaries file reports the usage
/// line alone and writes no flag.
#[test]
fn an_unusable_summaries_file_reports_the_usage_line() {
    let scratch = Scratch::new("usage");
    std::fs::write(scratch.0.join("empty.jsonl"), "").unwrap();
    let flag = path(&scratch.flag());
    let cases: Vec<Vec<String>> = vec![
        vec![],
        vec!["--regressions-out".to_owned(), flag.clone()],
        vec![
            "--regressions-out".to_owned(),
            flag.clone(),
            path(&scratch.0.join("absent.jsonl")),
        ],
        vec![
            "--regressions-out".to_owned(),
            flag.clone(),
            path(&scratch.0.join("empty.jsonl")),
        ],
    ];
    for args in cases {
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let out = report(&refs);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {}", stderr(&out));
        assert_eq!(stderr(&out), USAGE, "{args:?}");
        assert_eq!(stdout(&out), "", "{args:?}");
        assert_eq!(scratch.flag_body(), None, "{args:?}");
    }
}

/// A summaries file the process cannot open reports the usage line, so a
/// permission problem does not read as a summary that cannot be parsed.
#[cfg(unix)]
#[test]
fn an_unopenable_summaries_file_reports_the_usage_line() {
    use std::os::unix::fs::PermissionsExt;

    let scratch = Scratch::new("unopenable");
    let summaries = scratch.summaries(HOT);
    std::fs::set_permissions(&summaries, std::fs::Permissions::from_mode(0o000)).unwrap();
    // Root opens a file whatever its mode, so there is nothing to hold there.
    if std::fs::File::open(&summaries).is_ok() {
        return;
    }
    let out = report(&[
        "--regressions-out",
        &path(&scratch.flag()),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(stderr(&out), USAGE);
    assert_eq!(stdout(&out), "");
    assert_eq!(scratch.flag_body(), None);
}

/// A flag file with no name is rejected before anything is read.
#[test]
fn an_empty_flag_file_name_is_rejected() {
    let scratch = Scratch::new("empty-flag-name");
    let summaries = scratch.summaries(HOT);
    let out = report(&["--regressions-out", "", &path(&summaries)]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(
        stderr(&out),
        "xtask: --regressions-out needs a file argument\n"
    );
    assert_eq!(stdout(&out), "");
}

/// A schema this report was not written against is an error naming every
/// version seen, and no flag file is left for the label to read. A summary in
/// the layout gungraun wrote before the one this report reads is one such.
#[test]
fn a_drifted_schema_is_an_error_and_writes_no_flag() {
    let scratch = Scratch::new("drift");
    let summaries = scratch.summaries(&format!(
        "{HOT_V6}\n{}\n{HOT}\n",
        HOT.replace(r#""version":"7""#, r#""version":"5""#),
    ));
    let out = report(&[
        "--regressions-out",
        &path(&scratch.flag()),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(
        stderr(&out),
        "xtask: gungraun summary schema is v5 6, this report is written against v7. \
         Update xtask/src/checks/perf_report.rs against the new schema before trusting \
         its output\n"
    );
    assert_eq!(stdout(&out), "");
    assert_eq!(scratch.flag_body(), None);
}

/// A summary this report cannot walk leaves no flag behind, so a dead report
/// cannot be read as a run that found nothing.
#[test]
fn a_summary_that_cannot_be_walked_writes_no_flag() {
    let scratch = Scratch::new("malformed");
    let summaries = scratch.summaries(r#"{"version":"7","#);
    let out = report(&[
        "--regressions-out",
        &path(&scratch.flag()),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(stdout(&out), "");
    assert_eq!(scratch.flag_body(), None);
    // The tail is serde_json's own diagnostic, which names the column it
    // stopped at.
    let reported = stderr(&out);
    assert!(
        reported.starts_with("xtask: cannot read a gungraun summary: "),
        "{reported}"
    );
    assert!(reported.ends_with('\n'), "{reported}");
}

/// A report that cannot be rendered writes no flag, even where the flag itself
/// could have been decided. A stale flag beside a dead report would label the
/// pull request off numbers nobody can see.
#[test]
fn a_report_that_cannot_be_rendered_writes_no_flag() {
    let scratch = Scratch::new("render-fails");
    // `Ir` is readable, so the flag pass would succeed; the fold reaches `Dr`,
    // whose percentage it cannot read.
    let summaries = scratch.summaries(&HOT.replace(
        r#""change":{"diff_pct":"7.0"}}"#,
        r#""change":{"diff_pct":"7.0"}},"Dr":{"values":{"new":5,"old":4},"change":{"diff_pct":"abc"}}"#,
    ));
    let out = report(&[
        "--regressions-out",
        &path(&scratch.flag()),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(stdout(&out), "");
    assert_eq!(stderr(&out), "xtask: cannot read `abc` as a percentage\n");
    assert_eq!(scratch.flag_body(), None);
}

/// On a runner the diagnostic carries the annotation prefix, so a failure the
/// step swallows still shows up.
#[test]
fn a_failure_on_a_runner_carries_the_annotation_prefix() {
    let out = support::run(&["bench", "report"], &[], &[("GITHUB_ACTIONS", "true")]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(stderr(&out), format!("::error::{USAGE}"));
    assert_eq!(stdout(&out), "");
}

/// `--explain` names what it would read and write, and touches neither. It
/// precedes the summaries path, which opens a trailing argument list.
#[test]
fn explain_names_what_it_reads_and_writes() {
    let scratch = Scratch::new("explain");
    let summaries = scratch.0.join("absent.jsonl");
    let out = report(&[
        "--explain",
        "--regressions-out",
        &path(&scratch.flag()),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(
        stdout(&out),
        format!(
            "(reads {}, writes {})\n",
            path(&summaries),
            path(&scratch.flag())
        )
    );
    assert_eq!(stderr(&out), "");
    assert_eq!(scratch.flag_body(), None);

    let out = report(&["--explain", &path(&summaries)]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(stdout(&out), format!("(reads {})\n", path(&summaries)));
}

/// The tidy check runs the fixtures it carries and reports what it held.
#[test]
fn the_tidy_check_runs_the_fixtures() {
    let out = xtask(&["tidy", "perf-report"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(
        stdout(&out),
        "perf-report: self-test ok: the flag file is the bare boolean perf-label.yml parses, \
         markers track the thresholds, and merged jobs keep their shard identity\n"
    );
    assert_eq!(stderr(&out), "");

    let out = xtask(&["tidy", "perf-report", "--explain"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(stdout(&out), "(renders the fixtures this check carries)\n");
}

/// The flag file's bytes match an arm of the `case` `perf-label.yml` runs them
/// through, after that workflow's own whitespace strip. A third value there
/// leaves the label at whatever an earlier push set.
#[test]
fn the_flag_file_matches_an_arm_the_label_workflow_acts_on() {
    let workflow = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join(".github/workflows/perf-label.yml"),
    )
    .unwrap();
    let arms: Vec<&str> = workflow
        .lines()
        .map(str::trim)
        .skip_while(|l| !l.starts_with("case \"$flag\" in"))
        .skip(1)
        .take_while(|l| *l != "esac")
        .filter_map(|l| l.split_once(") "))
        .map(|(head, _)| head)
        .collect();
    assert_eq!(arms, ["true", "false", "*"], "{workflow}");

    let scratch = Scratch::new("contract");
    for (body, want) in [(HOT, "true"), (QUIET, "false")] {
        let summaries = scratch.summaries(body);
        let out = report(&[
            "--regressions-out",
            &path(&scratch.flag()),
            &path(&summaries),
        ]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
        assert_eq!(stderr(&out), "", "{want}");
        // `tr -d '[:space:]'`: space, tab, newline, vertical tab, form feed
        // and carriage return.
        let stripped: String = scratch
            .flag_body()
            .unwrap()
            .chars()
            .filter(|c| !matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r'))
            .collect();
        assert_eq!(stripped, want);
        assert!(arms.contains(&stripped.as_str()), "{stripped}");
    }
}

/// The stamp `perf.yml` writes carries every key the report reads from
/// `spate_shard`, the architecture included.
#[test]
fn the_stamp_perf_yml_writes_names_every_key_the_report_reads() {
    let workflow = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join(".github/workflows/perf.yml"),
    )
    .unwrap();
    let (_, rest) = workflow
        .split_once("spate_shard: {")
        .expect("perf.yml stamps a spate_shard object");
    let (object, _) = rest.split_once('}').unwrap();
    let keys: Vec<&str> = object
        .split(',')
        .map(|field| field.split_once(':').unwrap().0.trim())
        .collect();
    assert_eq!(keys, ["package", "features", "baseline", "rustc", "arch"]);
}

/// The stamp step writes the matrix leg's own architecture, arm and package
/// into `spate_shard`.
#[test]
fn the_stamp_step_writes_the_legs_architecture() {
    let shard = stamp("arch", "");
    assert_eq!(shard["package"], "spate-json");
    assert_eq!(shard["features"], "simd");
    assert_eq!(shard["arch"], "aarch64");
}

/// The old column is named after the merge base, or after the base toolchain's
/// compiler where one built it. The new column's compiler is the head's.
#[test]
fn the_stamp_step_names_what_the_baseline_was_built_from() {
    let merge_base = stamp("merge-base", "");
    assert_eq!(merge_base["baseline"], "main @ 0123456789ab");
    let toolchain = stamp("toolchain", "rustc 0.9");
    assert_eq!(toolchain["baseline"], "rustc 0.9");
    for shard in [merge_base, toolchain] {
        assert_eq!(shard["rustc"], "rustc 1.0");
    }
}

/// The `spate_shard` object the stamp step writes, run as `perf.yml` holds it.
/// `base_rustc` is empty where no base toolchain was installed.
fn stamp(case: &str, base_rustc: &str) -> serde_json::Value {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let text = std::fs::read_to_string(root.join(".github/workflows/perf.yml")).unwrap();
    let wf: serde_yaml::Value = serde_yaml::from_str(&text).unwrap();
    let step = wf["jobs"]["perf-counters"]["steps"]
        .as_sequence()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some("Stamp this shard's summaries"))
        .expect("the stamp step");
    let context = [
        ("matrix.package", "spate-json"),
        ("matrix.arm", "simd"),
        ("matrix.arch", "aarch64"),
        ("steps.base.outputs.measured", "true"),
        ("steps.base.outputs.merge-base", "0123456789abcdef"),
        ("steps.rust.outputs.rustc", "rustc 1.0"),
        ("steps.base-rust.outputs.rustc", base_rustc),
    ];
    let expand = |v: &str| -> String {
        let mut out = v.to_owned();
        while let Some(start) = out.find("${{") {
            let end = start + out[start..].find("}}").unwrap() + 2;
            let expr = out[start + 3..end - 2].trim();
            let val = context
                .iter()
                .find(|(k, _)| *k == expr)
                .unwrap_or_else(|| panic!("unknown expression {expr}"))
                .1;
            out.replace_range(start..end, val);
        }
        out
    };
    let scratch = support::Scratch::new(&format!("spate-xtask-perf-report-stamp-{case}")).unwrap();
    let dir = scratch.dir();
    std::fs::create_dir_all(dir.join("target/gungraun/b")).unwrap();
    std::fs::write(
        dir.join("target/gungraun/b/summary.json"),
        "{\"version\":\"7\"}\n",
    )
    .unwrap();
    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(step["run"].as_str().unwrap())
        .current_dir(dir);
    for (k, v) in step["env"].as_mapping().unwrap() {
        cmd.env(k.as_str().unwrap(), expand(v.as_str().unwrap()));
    }
    let out = cmd.output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line = std::fs::read_to_string(dir.join("shard/spate-json.simd.jsonl")).unwrap();
    let got: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
    got["spate_shard"].clone()
}

/// Two toolchains over one commit: a heap row and an instruction row over their
/// thresholds, a peak that fell, and a second bench that moved nothing.
fn two_toolchains() -> String {
    let stamp = r#""spate_shard":{"package":"spate-json","features":"default","baseline":"rustc 1.0","rustc":"rustc 1.1","arch":"aarch64"},"package_dir""#;
    let hot = r#"{"version":"7","package_dir":"/w/crates/spate-json","module_path":"d::g::hot","id":"one","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Dr":{"values":{"new":9,"old":1},"change":{"diff_pct":"800.0"}},"Ir":{"values":{"new":107000,"old":100000},"change":{"diff_pct":"7.0"}}}}}},{"tool":"DHAT","data":{"total":{"metrics":{"TotalBlocks":{"values":{"new":38,"old":40},"change":{"diff_pct":"-5.0"}},"AtTGmaxBytes":{"values":{"new":4342,"old":4096},"change":{"diff_pct":"6.0"}}}}}}]}"#;
    let quiet = r#"{"version":"7","package_dir":"/w/crates/spate-json","module_path":"d::g::quiet","id":"one","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":100000,"old":99000},"change":{"diff_pct":"1.0"}}}}}}]}"#;
    [quiet, hot]
        .map(|s| s.replace(r#""package_dir""#, stamp))
        .join("\n")
}

/// The flagged table holds each metric over its threshold once and nothing
/// else, with both compilers as its headers.
#[test]
fn the_flagged_file_holds_only_the_rows_over_a_threshold() {
    let scratch = Scratch::new("flagged");
    let summaries = scratch.summaries(&two_toolchains());
    let flagged = scratch.0.join("flagged.md");
    let out = report(&[
        "--toolchains",
        "--regressions-out",
        &path(&scratch.flag()),
        "--flagged-out",
        &path(&flagged),
        &path(&summaries),
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert_eq!(scratch.flag_body().as_deref(), Some("true\n"));
    assert_eq!(
        std::fs::read_to_string(&flagged).unwrap(),
        "\
| Shard | Arch | Bench | Metric | rustc 1.1 | rustc 1.0 | Δ |
| --- | --- | --- | --- | ---: | ---: | ---: |
| spate-json (default) | aarch64 | g::hot one | Ir | 107000 | 100000 | +7% |
| spate-json (default) | aarch64 | g::hot one | TotalBlocks | 38 | 40 | -5% |
| spate-json (default) | aarch64 | g::hot one | AtTGmaxBytes | 4342 | 4096 | +6% |
"
    );
}

/// A report over two toolchains names each column's compiler, and says nothing
/// of a pull request, its label or its thread check.
#[test]
fn a_toolchain_report_names_both_compilers() {
    let scratch = Scratch::new("toolchains");
    let summaries = scratch.summaries(&two_toolchains());
    let out = report(&["--toolchains", &path(&summaries)]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.starts_with(
            "## Instruction counts\n\n\
             Callgrind instructions (`Ir`) per bench: rustc 1.1 vs rustc 1.0.\n\
             Both columns are the same commit.\n\
             A **bold** delta crossed a provisional threshold.\n\n\
             | Shard | Arch | Bench | rustc 1.1 | rustc 1.0 | Δ |\n"
        ),
        "{text}"
    );
    for absent in ["pull request", "| PR |", "affects-performance", "Built by"] {
        assert!(!text.contains(absent), "{absent}: {text}");
    }
}

/// Shards built by different compilers name each of them in the header, in the
/// report and in the flagged table. Summaries with no stamp name none.
#[test]
fn a_header_names_every_compiler_the_shards_used() {
    let scratch = Scratch::new("split-toolchains");
    let flagged = scratch.0.join("flagged.md");
    let split = two_toolchains()
        .replacen("rustc 1.1", "rustc 1.2", 1)
        .replacen("rustc 1.0", "rustc 0.9", 1);
    for (body, columns) in [
        (
            split.as_str(),
            "rustc 1.1, rustc 1.2 | rustc 0.9, rustc 1.0",
        ),
        (HOT, "new toolchain | baseline"),
    ] {
        let out = report(&[
            "--toolchains",
            "--flagged-out",
            &path(&flagged),
            &path(&scratch.summaries(body)),
        ]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
        let header = format!("| Shard | Arch | Bench | {columns} | Δ |");
        assert!(stdout(&out).contains(&header), "{}", stdout(&out));
        let table = std::fs::read_to_string(&flagged).unwrap();
        let header = format!("| Shard | Arch | Bench | Metric | {columns} | Δ |\n");
        assert!(table.starts_with(&header), "{table}");
    }
}

/// A flagged file with no name is rejected before anything is read.
#[test]
fn an_empty_flagged_file_name_is_rejected() {
    let scratch = Scratch::new("empty-flagged-name");
    let summaries = scratch.summaries(HOT);
    let out = report(&["--flagged-out", "", &path(&summaries)]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(stderr(&out), "xtask: --flagged-out needs a file argument\n");
}
