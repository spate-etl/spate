//! The counted-tier summaries rendered as a Markdown report, and the flag file
//! the performance label is synced from.
//!
//! The input is a concatenation of the `summary.json` files one or more CI runs
//! wrote under `target/gungraun` (`GUNGRAUN_SAVE_SUMMARY=json`), each a single
//! JSON object. Concatenation is the only merge operation.
//!
//! The output is one table of callgrind instruction counts and, when any
//! summary carries a DHAT profile, one of heap counts, with every other metric
//! behind a `<details>` fold. A named flag file receives the bare string `true`
//! or `false`. On a pull request `perf-label.yml` and `perf.yml`'s `perf-threads`
//! job act on it. In the weekly comparison of two toolchains it files an issue,
//! and a second named file receives the rows over a threshold for that issue's
//! body. A metric moving is still a success.
//!
//! # Shard identity
//!
//! A summary carries neither the package, the feature arm nor the
//! architecture, so over a matrix of (package, feature arm, architecture)
//! nothing tells two rows apart. Each job stamps its own summaries with one
//! object this module reads and gungraun never writes:
//!
//! ```text
//! {"spate_shard": {"package": "spate-json",
//!                  "features": "simd",
//!                  "baseline": "main @ 0123456789ab",
//!                  "rustc": "rustc 1.98.1 (48a229cea 2026-09-01)",
//!                  "arch": "aarch64"}}
//! ```
//!
//! `package` is the cargo package built. `features` labels the feature arm, and
//! the empty string or an absent key renders the bare package name. `baseline`
//! names what that job's old column holds; the empty string means the job
//! measured none and its rows read *no baseline*, and an absent key falls back
//! to the label the caller passes. `rustc` names the compiler the new column was
//! built by, since codegen moves a count; every distinct value is named. On a
//! pull request the old column was built by it too. A comparison of two
//! toolchains names the old column's compiler in `baseline`.
//! `arch` names the CI runner's architecture and renders as the `Arch` column;
//! the empty string or an absent key leaves the cell blank.
//!
//! Without the stamp, `package` falls back to the last segment of `package_dir`
//! and the feature arm and architecture stay blank. Two rows landing on one identity are
//! rendered with a warning naming the key they share.

use std::fmt;
use std::path::Path;

use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::checks::scratch::Scratch;
use crate::run::{Error, Outcome};

/// The summary schema the field paths below walk. Bumping the gungraun
/// dependency across a major version of the format changes those paths
/// silently, and the symptom is a report that went quietly blank, so a version
/// this report was not written against fails here.
const SCHEMA_VERSION: &str = "7";

/// Instruction counts flag on a percentage increase.
const IR_THRESHOLD_PCT: f64 = 5.0;

/// Heap blocks flag on an absolute move in either direction.
const BLOCKS_THRESHOLD_ABS: f64 = 1.0;

/// Peak heap bytes flag on a percentage increase.
const PEAK_THRESHOLD_PCT: f64 = 5.0;

/// What a row with no baseline at all reports in place of a delta.
const NO_BASELINE: &str = "*no baseline*";

/// What a bench with no comparison reports when its shard did measure a
/// baseline.
const NEW: &str = "*new*";

/// The column body an absent value renders as.
const DASH: &str = "—";

/// What an invocation this module cannot act on reports.
const USAGE: &str = "usage: cargo xtask bench report [--regressions-out FILE] [--flagged-out FILE] \
                     [--toolchains] <summaries> [<baseline-label>]. Needs a non-empty, readable \
                     summaries file";

/// The DHAT metrics the heap table carries, in the order it renders them.
const HEAP_METRICS: [&str; 2] = ["TotalBlocks", "AtTGmaxBytes"];

/// What the new and old columns of a report compare.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Subject {
    /// A pull request's head and its merge base, under one toolchain.
    PullRequest,
    /// One commit under two toolchains.
    Toolchains,
}

/// The flags of `cargo xtask bench report`.
#[derive(clap::Args)]
pub(crate) struct Options {
    /// Write `true` when a metric crossed its threshold, else `false`
    #[arg(long, value_name = "FILE")]
    regressions_out: Option<String>,
    /// Write the rows over a threshold as one table
    #[arg(long, value_name = "FILE")]
    flagged_out: Option<String>,
    /// The two columns are one commit under two toolchains
    #[arg(long)]
    toolchains: bool,
}

/// Renders one summaries file, writing each output file that is named.
///
/// `args` is the summaries path followed by the baseline label any row that
/// names no baseline of its own takes. An absent or empty label is `baseline`,
/// and anything past those two arguments is ignored. A relative path resolves
/// against the current directory.
pub(crate) fn report(explain: bool, options: &Options, args: &[String]) -> Outcome {
    let summaries = args.first().map_or("", String::as_str);
    let outputs = [
        ("--regressions-out", options.regressions_out.as_deref()),
        ("--flagged-out", options.flagged_out.as_deref()),
    ];
    if explain {
        let writes: Vec<&str> = outputs.iter().filter_map(|(_, path)| *path).collect();
        if writes.is_empty() {
            println!("(reads {summaries})");
        } else {
            println!("(reads {summaries}, writes {})", writes.join(", "));
        }
        return Ok(());
    }
    for (name, path) in outputs {
        if path.is_some_and(str::is_empty) {
            return Err(Error::msg(format!("{name} needs a file argument")));
        }
    }
    // An empty label names no baseline. A row carrying none of its own would
    // then read *no baseline* off an argument.
    let base = args
        .get(1)
        .map(String::as_str)
        .filter(|label| !label.is_empty())
        .unwrap_or("baseline");
    let subject = if options.toolchains {
        Subject::Toolchains
    } else {
        Subject::PullRequest
    };
    let markdown = produce(
        Path::new(summaries),
        base,
        subject,
        options.regressions_out.as_deref().map(Path::new),
        options.flagged_out.as_deref().map(Path::new),
    )?;
    println!("{markdown}");
    Ok(())
}

/// Renders one summaries file and writes the flag file and the flagged rows
/// where each is named.
///
/// Everything is built whole before a file is touched, so a summary this module
/// cannot walk leaves no flag behind to act on.
fn produce(
    summaries: &Path,
    base: &str,
    subject: Subject,
    flag: Option<&Path>,
    flagged: Option<&Path>,
) -> Result<String, Error> {
    if !readable(summaries) {
        return Err(Error::msg(USAGE));
    }
    let text = std::fs::read_to_string(summaries)
        .map_err(|e| Error::msg(format!("{}: {e}", summaries.display())))?;
    let parsed = parse(&text).map_err(Error::msg)?;
    let markdown = render(&parsed, base, subject).map_err(Error::msg)?;
    let any = regressions(&parsed).map_err(Error::msg)?;
    let table = render_flagged(&parsed, base, subject).map_err(Error::msg)?;
    for (path, body) in [(flag, flag_text(any)), (flagged, table.as_str())] {
        if let Some(path) = path {
            std::fs::write(path, body)
                .map_err(|e| Error::msg(format!("{}: {e}", path.display())))?;
        }
    }
    Ok(markdown)
}

/// Whether the path opens for reading and holds any bytes; a directory passes
/// both tests.
fn readable(path: &Path) -> bool {
    std::fs::File::open(path).is_ok() && std::fs::metadata(path).is_ok_and(|m| m.len() > 0)
}

/// The flag file's whole contents: the bare boolean `perf-label.yml` matches on,
/// and a newline.
fn flag_text(flagged: bool) -> &'static str {
    if flagged { "true\n" } else { "false\n" }
}

// ── The summary shape ──────────────────────────────────────────────────

/// One `summary.json` object, with the fields this report walks.
#[derive(Deserialize)]
struct Summary {
    spate_shard: Option<Shard>,
    package_dir: Option<String>,
    module_path: String,
    id: Option<String>,
    profiles: Vec<Profile>,
}

/// The stamp a collecting job adds; see the module header.
#[derive(Deserialize)]
struct Shard {
    package: Option<String>,
    features: Option<String>,
    baseline: Option<String>,
    rustc: Option<String>,
    arch: Option<String>,
}

#[derive(Deserialize)]
struct Profile {
    tool: Option<String>,
    data: Option<ProfileData>,
}

#[derive(Deserialize)]
struct ProfileData {
    total: Option<ProfileTotal>,
}

/// The aggregate over every part of one tool's run. A tool that extracts no
/// metrics carries an empty map.
#[derive(Deserialize)]
struct ProfileTotal {
    metrics: Option<Metrics>,
}

/// One metric's two sides and the comparison between them.
#[derive(Deserialize)]
struct MetricDiff {
    values: Option<Sides>,
    change: Option<Change>,
}

/// The new and the old metric, each a bare JSON number. Either may be absent.
#[derive(Deserialize)]
struct Sides {
    new: Option<Box<RawValue>>,
    old: Option<Box<RawValue>>,
}

/// Present only when both sides are. The percentage is a string so that it can
/// carry `inf`, `-inf` and `NaN`.
#[derive(Deserialize)]
struct Change {
    diff_pct: String,
}

/// A metric map in the order the summary carries it. The all-metrics fold
/// renders that order.
struct Metrics(Vec<(String, MetricDiff)>);

impl Metrics {
    fn get(&self, key: &str) -> Option<&MetricDiff> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
}

impl<'de> Deserialize<'de> for Metrics {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Entries;

        impl<'de> Visitor<'de> for Entries {
            type Value = Metrics;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of metric name to comparison")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Metrics, A::Error> {
                let mut out: Vec<(String, MetricDiff)> = Vec::new();
                // A repeated key takes the later value at the earlier
                // position, as a JSON object parse does.
                while let Some((key, value)) = map.next_entry::<String, MetricDiff>()? {
                    match out.iter_mut().find(|(k, _)| *k == key) {
                        Some(slot) => slot.1 = value,
                        None => out.push((key, value)),
                    }
                }
                Ok(Metrics(out))
            }
        }

        de.deserialize_map(Entries)
    }
}

// ── Parsing ────────────────────────────────────────────────────────────

/// Reads every concatenated object, rejecting a schema version this report was
/// not written against.
fn parse(text: &str) -> Result<Vec<Summary>, String> {
    if let Some(drifted) = drifted_versions(text)? {
        return Err(format!(
            "gungraun summary schema is v{drifted}, this report is written against \
             v{SCHEMA_VERSION}. Update xtask/src/checks/perf_report.rs against the new \
             schema before trusting its output"
        ));
    }
    let mut out = Vec::new();
    for item in serde_json::Deserializer::from_str(text).into_iter::<Summary>() {
        out.push(item.map_err(|e| format!("cannot read a gungraun summary: {e}"))?);
    }
    Ok(out)
}

/// Every version string present that is not [`SCHEMA_VERSION`], sorted and
/// space-separated, or nothing when they all match.
fn drifted_versions(text: &str) -> Result<Option<String>, String> {
    let want = serde_json::Value::String(SCHEMA_VERSION.to_owned());
    let mut seen: Vec<String> = Vec::new();
    for item in serde_json::Deserializer::from_str(text).into_iter::<VersionOnly>() {
        let item = item.map_err(|e| format!("cannot read a gungraun summary: {e}"))?;
        let version = item.version.unwrap_or(serde_json::Value::Null);
        if version != want {
            seen.push(match version {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            });
        }
    }
    seen.sort();
    seen.dedup();
    Ok((!seen.is_empty()).then(|| seen.join(" ")))
}

#[derive(Deserialize)]
struct VersionOnly {
    version: Option<serde_json::Value>,
}

// ── Metric values ──────────────────────────────────────────────────────

/// The new side, as the literal the summary holds.
fn new_side(metric: &MetricDiff) -> Option<String> {
    let new = metric.values.as_ref()?.new.as_ref()?;
    Some(new.get().to_owned())
}

/// The old side, as the literal the summary holds.
fn old_side(metric: &MetricDiff) -> Option<String> {
    let old = metric.values.as_ref()?.old.as_ref()?;
    Some(old.get().to_owned())
}

/// A side as a number, for the absolute comparison.
fn as_number(side: &str) -> Result<f64, String> {
    side.parse::<f64>()
        .map_err(|_| format!("cannot read `{side}` as a number"))
}

/// A percentage string as a number.
fn to_number(pct: &str) -> Result<f64, String> {
    pct.parse::<f64>()
        .ok()
        .filter(|n| n.is_finite())
        .ok_or_else(|| format!("cannot read `{pct}` as a percentage"))
}

// ── Thresholds ─────────────────────────────────────────────────────────

/// The delta a metric reports, taking `absent` when it has no comparison.
///
/// `inf` and `-inf` render as infinity symbols and `NaN` as `n/a`, so neither
/// reaches the rounding below. Everything else rounds to two decimal places.
fn delta(metric: &MetricDiff, absent: &str) -> Result<String, String> {
    let Some(change) = &metric.change else {
        return Ok(absent.to_owned());
    };
    let pct = change.diff_pct.as_str();
    if pct.contains("inf") {
        return Ok(if pct.starts_with('-') {
            "-∞%"
        } else {
            "+∞%"
        }
        .to_owned());
    }
    if pct == "NaN" {
        return Ok("n/a".to_owned());
    }
    let rounded = (to_number(pct)? * 100.0).round() / 100.0;
    Ok(if rounded > 0.0 {
        format!("+{rounded}%")
    } else {
        format!("{rounded}%")
    })
}

/// Whether a metric increased by at least `threshold` percent.
///
/// `+inf` counts as flagged; `-inf` and `NaN` do not, and no comparison means
/// no baseline to have moved from.
fn flag_pct_increase(metric: &MetricDiff, threshold: f64) -> Result<bool, String> {
    let Some(change) = &metric.change else {
        return Ok(false);
    };
    let pct = change.diff_pct.as_str();
    if pct.contains("inf") {
        return Ok(!pct.starts_with('-'));
    }
    if pct == "NaN" {
        return Ok(false);
    }
    Ok(to_number(pct)? >= threshold)
}

/// Whether a metric moved by more than `threshold` in either direction, read
/// from the two sides. A one-block change on any baseline is the same fact.
fn flag_abs_delta(metric: &MetricDiff, threshold: f64) -> Result<bool, String> {
    let Some(old) = old_side(metric) else {
        return Ok(false);
    };
    let new = new_side(metric).ok_or_else(|| {
        format!("a metric with an old side of `{old}` carries no new side to compare")
    })?;
    Ok((as_number(&new)? - as_number(&old)?).abs() > threshold)
}

/// Whether `key` crossed the threshold it is flagged on. A metric with no
/// threshold never does.
fn crossed(tool: Tool, key: &str, metric: &MetricDiff) -> Result<bool, String> {
    match (tool, key) {
        (Tool::Callgrind, "Ir") => flag_pct_increase(metric, IR_THRESHOLD_PCT),
        (Tool::Dhat, "TotalBlocks") => flag_abs_delta(metric, BLOCKS_THRESHOLD_ABS),
        (Tool::Dhat, "AtTGmaxBytes") => flag_pct_increase(metric, PEAK_THRESHOLD_PCT),
        _ => Ok(false),
    }
}

/// A delta, emboldened and annotated when it crossed its threshold.
fn marked(rendered: String, flagged: bool) -> String {
    if flagged {
        format!("**{rendered}** (over threshold)")
    } else {
        rendered
    }
}

// ── Row identity ───────────────────────────────────────────────────────

/// One summary's place in the report.
struct Row<'a> {
    summary: &'a Summary,
    shard: String,
    bench: String,
    baseline: String,
    rustc: String,
    arch: String,
}

impl Row<'_> {
    /// The identity no two rows may share. An empty architecture is left out,
    /// so an unstamped row keeps its two-part key.
    fn key(&self) -> String {
        if self.arch.is_empty() {
            format!("{} — {}", self.shard, self.bench)
        } else {
            format!("{} — {} — {}", self.shard, self.arch, self.bench)
        }
    }

    /// What a metric with no comparison reads as: a bench with no baseline at
    /// all where its shard produced none, and a new bench where it did.
    fn absent(&self) -> &'static str {
        if self.baseline.is_empty() {
            NO_BASELINE
        } else {
            NEW
        }
    }

    fn tool(&self, tool: Tool) -> Option<&Metrics> {
        tool_metrics(self.summary, tool)
    }
}

/// A valgrind tool, named as the summary names it and as the fold labels it.
#[derive(Clone, Copy)]
enum Tool {
    Callgrind,
    Dhat,
}

impl Tool {
    fn name(self) -> &'static str {
        match self {
            Self::Callgrind => "Callgrind",
            Self::Dhat => "DHAT",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Callgrind => "callgrind",
            Self::Dhat => "DHAT",
        }
    }
}

/// One tool's metrics, from the first profile the summary carries for it.
///
/// Absent where the summary carries no such profile. The tables then carry an
/// explicit row for that bench and the report stays whole.
fn tool_metrics(summary: &Summary, tool: Tool) -> Option<&Metrics> {
    let profile = summary
        .profiles
        .iter()
        .find(|p| p.tool.as_deref() == Some(tool.name()))?;
    profile.data.as_ref()?.total.as_ref()?.metrics.as_ref()
}

fn row<'a>(summary: &'a Summary, base: &str) -> Row<'a> {
    let shard = summary.spate_shard.as_ref();
    let package = shard
        .and_then(|s| s.package.clone())
        .unwrap_or_else(|| package_from_dir(summary.package_dir.as_deref().unwrap_or("")));
    let features = shard.and_then(|s| s.features.clone()).unwrap_or_default();
    Row {
        summary,
        shard: if features.is_empty() {
            package
        } else {
            format!("{package} ({features})")
        },
        bench: bench_name(summary),
        baseline: shard
            .and_then(|s| s.baseline.clone())
            .unwrap_or_else(|| base.to_owned()),
        rustc: shard.and_then(|s| s.rustc.clone()).unwrap_or_default(),
        arch: shard.and_then(|s| s.arch.clone()).unwrap_or_default(),
    }
}

/// The last non-empty segment of a package directory.
fn package_from_dir(dir: &str) -> String {
    dir.split('/')
        .rfind(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_owned()
}

/// The module path past its bench-file segment, and the case name when there is
/// one.
fn bench_name(summary: &Summary) -> String {
    let mut out = summary
        .module_path
        .split("::")
        .skip(1)
        .collect::<Vec<_>>()
        .join("::");
    if let Some(id) = summary.id.as_deref().filter(|id| !id.is_empty()) {
        out.push(' ');
        out.push_str(id);
    }
    out
}

// ── Rendering ──────────────────────────────────────────────────────────

/// Every summary's row, sorted by shard, bench and architecture. Jobs merge by
/// concatenation and artifacts download in no particular order, so input order
/// is not an order.
fn sorted_rows<'a>(summaries: &'a [Summary], base: &str) -> Vec<Row<'a>> {
    let mut rows: Vec<Row<'a>> = summaries.iter().map(|s| row(s, base)).collect();
    rows.sort_by(|a, b| (&a.shard, &a.bench, &a.arch).cmp(&(&b.shard, &b.bench, &b.arch)));
    rows
}

/// Every distinct compiler the rows were stamped with, sorted.
fn compilers(rows: &[Row<'_>]) -> Vec<String> {
    unique(
        rows.iter()
            .map(|r| r.rustc.clone())
            .filter(|r| !r.is_empty()),
    )
}

/// The headers of a table's two value columns.
struct Columns {
    new: String,
    old: String,
}

/// Names both columns. A pull request's shards that disagree about the baseline
/// take a generic header, and the legend names each. Two toolchains name every
/// compiler in the header, since a floating channel can move between shards.
fn columns(rows: &[Row<'_>], subject: Subject) -> Columns {
    let bases = unique(rows.iter().map(|r| r.baseline.clone()));
    let old = match bases.as_slice() {
        [only] if only.is_empty() => "no baseline".to_owned(),
        [only] => only.clone(),
        many if subject == Subject::Toolchains => many.join(", "),
        _ => "baseline".to_owned(),
    };
    let new = match (subject, compilers(rows).as_slice()) {
        (Subject::PullRequest, _) => "PR".to_owned(),
        (Subject::Toolchains, []) => "new toolchain".to_owned(),
        (Subject::Toolchains, named) => named.join(", "),
    };
    Columns { new, old }
}

/// Renders every summary as one Markdown report.
fn render(summaries: &[Summary], base: &str, subject: Subject) -> Result<String, String> {
    let rows = sorted_rows(summaries, base);
    let bases = unique(rows.iter().map(|r| r.baseline.clone()));
    let rustcs = compilers(&rows);
    let Columns { new, old: header } = columns(&rows, subject);
    let compared = match subject {
        Subject::PullRequest => "pull request",
        Subject::Toolchains => new.as_str(),
    };
    let dupes = duplicates(rows.iter().map(Row::key));

    let mut out: Vec<String> = vec!["## Instruction counts".to_owned(), String::new()];
    if subject == Subject::PullRequest && !rustcs.is_empty() {
        out.push(format!("Built by {}.", rustcs.join(", ")));
        out.push(String::new());
    }
    out.push(format!(
        "Callgrind instructions (`Ir`) per bench: {compared} vs {header}."
    ));
    match subject {
        Subject::PullRequest => {
            out.push(
                "Advisory: numbers never block a merge; a bench that stops running does."
                    .to_owned(),
            );
            out.push(
                "A **bold** delta crossed a provisional threshold, which syncs the".to_owned(),
            );
            out.push("`affects-performance` label and starts the thread check.".to_owned());
        }
        Subject::Toolchains => {
            out.push("Both columns are the same commit.".to_owned());
            out.push("A **bold** delta crossed a provisional threshold.".to_owned());
        }
    }
    if !dupes.is_empty() {
        let named = dupes
            .iter()
            .map(|d| format!("`{d}`"))
            .collect::<Vec<_>>()
            .join(", ");
        out.push(String::new());
        out.push(format!(
            "**Duplicate shard identity**: {named} appears more than once. Either two jobs \
             stamped themselves alike, or one package has two bench files whose group, bench \
             and case names coincide (the bench-file stem is not part of the name). Either way \
             the rows below cannot be told apart."
        ));
    }
    if bases.len() > 1 {
        out.push(String::new());
        out.push("Baseline per shard:".to_owned());
        for (baseline, shard, arch) in legend(&rows) {
            let named = if baseline.is_empty() {
                "*none measured*"
            } else {
                baseline.as_str()
            };
            if arch.is_empty() {
                out.push(format!("- `{shard}` — {named}"));
            } else {
                out.push(format!("- `{shard}` on {arch} — {named}"));
            }
        }
    }
    out.push(String::new());
    out.push(format!("| Shard | Arch | Bench | {new} | {header} | Δ |"));
    out.push("| --- | --- | --- | ---: | ---: | ---: |".to_owned());
    for r in &rows {
        out.push(match r.tool(Tool::Callgrind).and_then(|m| m.get("Ir")) {
            None => format!(
                "| {} | {} | {} | {DASH} | {DASH} | *no callgrind profile* |",
                r.shard, r.arch, r.bench
            ),
            Some(ir) => format!(
                "| {} | {} | {} | {} | {} | {} |",
                r.shard,
                r.arch,
                r.bench,
                cell(new_side(ir)),
                old_side(ir).unwrap_or_else(|| DASH.to_owned()),
                marked(delta(ir, r.absent())?, crossed(Tool::Callgrind, "Ir", ir)?),
            ),
        });
    }

    if rows.iter().any(|r| r.tool(Tool::Dhat).is_some()) {
        out.push(String::new());
        out.push("## Heap (DHAT)".to_owned());
        out.push(String::new());
        out.push(format!(
            "DHAT heap blocks and peak bytes per bench: {compared} vs {header}."
        ));
        out.push(String::new());
        out.push(format!(
            "| Shard | Arch | Bench | Metric | {new} | {header} | Δ |"
        ));
        out.push("| --- | --- | --- | --- | ---: | ---: | ---: |".to_owned());
        for r in &rows {
            let Some(dhat) = r.tool(Tool::Dhat) else {
                continue;
            };
            for key in HEAP_METRICS {
                let Some(metric) = dhat.get(key) else {
                    continue;
                };
                let flagged = crossed(Tool::Dhat, key, metric)?;
                out.push(format!(
                    "| {} | {} | {} | {key} | {} | {} | {} |",
                    r.shard,
                    r.arch,
                    r.bench,
                    cell(new_side(metric)),
                    old_side(metric).unwrap_or_else(|| DASH.to_owned()),
                    marked(delta(metric, r.absent())?, flagged),
                ));
            }
        }
    }

    out.push(String::new());
    out.push("<details><summary>All metrics</summary>".to_owned());
    out.push(String::new());
    for tool in [Tool::Callgrind, Tool::Dhat] {
        for r in &rows {
            let Some(metrics) = r.tool(tool) else {
                continue;
            };
            out.push(format!("**{}** — {}", r.key(), tool.label()));
            out.push(String::new());
            out.push(format!("| Metric | {new} | {header} | Δ |"));
            out.push("| --- | ---: | ---: | ---: |".to_owned());
            for (key, metric) in &metrics.0 {
                out.push(format!(
                    "| {key} | {} | {} | {} |",
                    cell(new_side(metric)),
                    old_side(metric).unwrap_or_else(|| DASH.to_owned()),
                    delta(metric, r.absent())?,
                ));
            }
            out.push(String::new());
        }
    }
    out.push("</details>".to_owned());
    Ok(out.join("\n"))
}

/// A metric side, with an absent one rendered as `null`.
fn cell(side: Option<String>) -> String {
    side.unwrap_or_else(|| "null".to_owned())
}

/// Sorted, with repeats collapsed.
fn unique(items: impl Iterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = items.collect();
    out.sort();
    out.dedup();
    out
}

/// Every key carried by more than one row, sorted.
fn duplicates(keys: impl Iterator<Item = String>) -> Vec<String> {
    let mut all: Vec<String> = keys.collect();
    all.sort();
    let mut out = Vec::new();
    for window in all.chunk_by(|a, b| a == b) {
        if window.len() > 1 {
            out.push(window[0].clone());
        }
    }
    out
}

/// The per-shard baseline legend, ordered by baseline, shard and architecture.
fn legend(rows: &[Row<'_>]) -> Vec<(String, String, String)> {
    let mut out: Vec<(String, String, String)> = rows
        .iter()
        .map(|r| (r.baseline.clone(), r.shard.clone(), r.arch.clone()))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Every metric of `row` that crossed its threshold, in the summary's order.
fn crossings<'a>(row: &Row<'a>) -> Result<Vec<(&'a str, &'a MetricDiff)>, String> {
    let mut out = Vec::new();
    for tool in [Tool::Callgrind, Tool::Dhat] {
        let Some(metrics) = tool_metrics(row.summary, tool) else {
            continue;
        };
        for (key, metric) in &metrics.0 {
            if crossed(tool, key, metric)? {
                out.push((key.as_str(), metric));
            }
        }
    }
    Ok(out)
}

/// Whether any metric crossed its threshold.
fn regressions(summaries: &[Summary]) -> Result<bool, String> {
    let mut any = false;
    for row in sorted_rows(summaries, "") {
        any |= !crossings(&row)?.is_empty();
    }
    Ok(any)
}

/// The metrics over a threshold as one table, and nothing else.
fn render_flagged(summaries: &[Summary], base: &str, subject: Subject) -> Result<String, String> {
    let rows = sorted_rows(summaries, base);
    let Columns { new, old } = columns(&rows, subject);
    let mut out = format!(
        "| Shard | Arch | Bench | Metric | {new} | {old} | Δ |\n\
         | --- | --- | --- | --- | ---: | ---: | ---: |\n"
    );
    for r in &rows {
        for (key, metric) in crossings(r)? {
            out.push_str(&format!(
                "| {} | {} | {} | {key} | {} | {} | {} |\n",
                r.shard,
                r.arch,
                r.bench,
                cell(new_side(metric)),
                cell(old_side(metric)),
                delta(metric, r.absent())?,
            ));
        }
    }
    Ok(out)
}

// ── The self-test ──────────────────────────────────────────────────────

/// One summary carrying an instruction count over its threshold and a DHAT
/// profile over both of its own.
const HOT: &str = r#"{"version":"7","package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":107000,"old":100000},"change":{"diff_pct":"7.0"}}}}}},{"tool":"DHAT","data":{"total":{"metrics":{"TotalBlocks":{"values":{"new":38,"old":40},"change":{"diff_pct":"-5.0"}},"AtTGmaxBytes":{"values":{"new":4342,"old":4096},"change":{"diff_pct":"6.0"}}}}}}]}"#;

/// One summary that moved nothing past a threshold.
const QUIET: &str = r#"{"version":"7","package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":100000,"old":99000},"change":{"diff_pct":"1.0"}}}}}}]}"#;

/// Three jobs of one matrix run. The first two are the same package and the
/// same bench built two ways, indistinguishable without the stamp; the third
/// measured no baseline.
const MATRIX: &str = concat!(
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"default","baseline":"main @ 0123456789ab"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":100000,"old":99000},"change":{"diff_pct":"1.0"}}}}}}]}"#,
    "\n",
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"default","baseline":"main @ 0123456789ab"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"nested_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":211000}}}}}}]}"#,
    "\n",
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"simd","baseline":"main @ 0123456789ab"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":61000,"old":60000},"change":{"diff_pct":"1.67"}}}}}}]}"#,
    "\n",
    r#"{"version":"7","spate_shard":{"package":"spate-core","features":"default","baseline":""},"package_dir":"/w/crates/spate-core","module_path":"chain_gungraun::chain::forward","id":"one_stage","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":50000}}}}}}]}"#,
    "\n",
);

/// Two jobs that agree on the compiler.
const STAMPED: &str = concat!(
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"default","baseline":"","rustc":"rustc 1.98.1 (48a229cea 2026-09-01)"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":100000}}}}}}]}"#,
    "\n",
    r#"{"version":"7","spate_shard":{"package":"spate-core","features":"default","baseline":"","rustc":"rustc 1.98.1 (48a229cea 2026-09-01)"},"package_dir":"/w/crates/spate-core","module_path":"chain_gungraun::chain::forward","id":"one_stage","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":50000}}}}}}]}"#,
    "\n",
);

/// Two jobs that disagree about the compiler. Every distinct value is named, so
/// a split matrix shows as one.
const SPLIT_RUSTC: &str = concat!(
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"default","baseline":"","rustc":"rustc 1.98.1 (48a229cea 2026-09-01)"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":100000}}}}}}]}"#,
    "\n",
    r#"{"version":"7","spate_shard":{"package":"spate-core","features":"default","baseline":"","rustc":"rustc 1.99.0 (aaaaaaaaa 2026-10-13)"},"package_dir":"/w/crates/spate-core","module_path":"chain_gungraun::chain::forward","id":"one_stage","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":50000}}}}}}]}"#,
    "\n",
);

/// Two jobs that stamped themselves identically, an aggregation bug the report
/// has to name.
const COLLIDE: &str = concat!(
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"simd","baseline":"main @ 0123456789ab"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":61000,"old":60000},"change":{"diff_pct":"1.67"}}}}}}]}"#,
    "\n",
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"simd","baseline":"main @ 0123456789ab"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":62000,"old":60000},"change":{"diff_pct":"3.33"}}}}}}]}"#,
    "\n",
);

/// One shard measured on two architectures: alike in package, feature arm and
/// bench, told apart by the stamp's `arch` alone.
const CROSS_ARCH: &str = concat!(
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"simd","baseline":"main @ 0123456789ab","arch":"x86_64"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":61000,"old":60000},"change":{"diff_pct":"1.67"}}}}}}]}"#,
    "\n",
    r#"{"version":"7","spate_shard":{"package":"spate-json","features":"simd","baseline":"main @ 0123456789ab","arch":"aarch64"},"package_dir":"/w/crates/spate-json","module_path":"decode_gungraun::decode::decode_value","id":"flat_record","profiles":[{"tool":"Callgrind","data":{"total":{"metrics":{"Ir":{"values":{"new":52000,"old":51000},"change":{"diff_pct":"1.96"}}}}}}]}"#,
    "\n",
);

/// The write side of the `perf-label.yml` contract, executable: the flag file
/// must hold the bare `true` or `false` the label workflow's `case` accepts, and
/// threshold crossings must mark rows.
///
/// The fixtures pin schema v7, so bumping [`SCHEMA_VERSION`] fails at the
/// version gate until they are rebuilt.
pub(crate) fn self_test(explain: bool) -> Outcome {
    if explain {
        println!("(renders the fixtures this check carries)");
        return Ok(());
    }
    let scratch = Scratch::new("spate-xtask-perf-report")?;
    run_self_test(scratch.dir())?;
    println!(
        "perf-report: self-test ok: the flag file is the bare boolean perf-label.yml parses, \
         markers track the thresholds, and merged jobs keep their shard identity"
    );
    Ok(())
}

/// The diagnostic every self-test failure carries.
fn fail(what: &str) -> Error {
    Error::msg(format!("perf-report --self-test: {what}"))
}

/// Asserts that exactly `want` lines of the report carry `needle`.
///
/// A merged report's failure mode is a row appearing twice; presence alone
/// cannot see that, so this is a count and an equality.
fn count_is(report: &str, want: usize, needle: &str, desc: &str) -> Outcome {
    let got = report.lines().filter(|l| l.contains(needle)).count();
    if got == want {
        return Ok(());
    }
    Err(fail(&format!(
        "{desc}: expected {want} line(s) matching '{needle}', found {got}"
    )))
}

fn run_self_test(dir: &Path) -> Outcome {
    let render_fixture = |name: &str, body: &str| -> Result<(String, String), Error> {
        let summaries = dir.join(format!("{name}.jsonl"));
        let flag = dir.join("flag");
        std::fs::write(&summaries, body)
            .map_err(|e| Error::msg(format!("{}: {e}", summaries.display())))?;
        let report = produce(
            &summaries,
            "self-test",
            Subject::PullRequest,
            Some(&flag),
            None,
        )?;
        let held = std::fs::read_to_string(&flag)
            .map_err(|e| Error::msg(format!("{}: {e}", flag.display())))?;
        Ok((report, held))
    };

    let (report, flag) = render_fixture("hot", HOT)?;
    if flag != "true\n" {
        return Err(fail(&format!(
            "hot fixture: flag file holds '{}', not the bare string 'true'",
            flag.trim_end()
        )));
    }
    if !report.contains("(over threshold)") {
        return Err(fail(
            "hot fixture: no row carries the over-threshold marker",
        ));
    }
    // The unstamped path a single-job run takes: the package still has to be
    // named, from `package_dir`, with no feature arm invented.
    count_is(
        &report,
        1,
        "| spate-json |  | decode::decode_value flat_record | 107000 |",
        "hot fixture",
    )?;

    let (report, flag) = render_fixture("quiet", QUIET)?;
    if flag != "false\n" {
        return Err(fail(&format!(
            "quiet fixture: flag file holds '{}', not the bare string 'false'",
            flag.trim_end()
        )));
    }
    if report.contains("(over threshold)") {
        return Err(fail("quiet fixture: a row is marked over threshold"));
    }

    let (report, flag) = render_fixture("matrix", MATRIX)?;
    if flag != "false\n" {
        return Err(fail(&format!(
            "matrix fixture: flag file holds '{}', not the bare string 'false'",
            flag.trim_end()
        )));
    }
    // One bench, two feature arms, two rows that name which is which.
    count_is(
        &report,
        1,
        "| spate-json (default) |  | decode::decode_value flat_record | 100000 |",
        "matrix fixture",
    )?;
    count_is(
        &report,
        1,
        "| spate-json (simd) |  | decode::decode_value flat_record | 61000 |",
        "matrix fixture",
    )?;
    // A job whose merge-base leg failed must not read like a bench that is new,
    // and a new bench in a job that did measure one must not read like a
    // missing baseline.
    count_is(
        &report,
        1,
        "| spate-core (default) |  | chain::forward one_stage | 50000 | — | *no baseline* |",
        "matrix fixture",
    )?;
    count_is(
        &report,
        1,
        "| spate-json (default) |  | decode::decode_value nested_record | 211000 | — | *new* |",
        "matrix fixture",
    )?;
    if !report.contains("Baseline per shard") {
        return Err(fail(
            "matrix fixture: shards disagree about the baseline and no legend says so",
        ));
    }
    if report.contains("Duplicate shard identity") {
        return Err(fail(
            "matrix fixture: distinct shards were reported as a collision",
        ));
    }
    // An unstamped run names no compiler at all.
    count_is(&report, 0, "Built by", "matrix fixture")?;

    // The compiler both legs ran under, named once when every shard agrees.
    let (report, _) = render_fixture("stamped", STAMPED)?;
    count_is(
        &report,
        1,
        "Built by rustc 1.98.1 (48a229cea 2026-09-01).",
        "stamped fixture",
    )?;

    let (report, _) = render_fixture("split-rustc", SPLIT_RUSTC)?;
    count_is(
        &report,
        1,
        "Built by rustc 1.98.1 (48a229cea 2026-09-01), rustc 1.99.0 (aaaaaaaaa 2026-10-13).",
        "split-rustc fixture",
    )?;

    let (report, _) = render_fixture("collide", COLLIDE)?;
    if !report.contains("Duplicate shard identity") {
        return Err(fail(
            "collision fixture: two identically stamped jobs are reported as one shard, unremarked",
        ));
    }

    // Twins on two architectures are two shards, each with its own row.
    let (report, _) = render_fixture("cross-arch", CROSS_ARCH)?;
    count_is(
        &report,
        1,
        "| spate-json (simd) | x86_64 | decode::decode_value flat_record | 61000 |",
        "cross-arch fixture",
    )?;
    count_is(
        &report,
        1,
        "| spate-json (simd) | aarch64 | decode::decode_value flat_record | 52000 |",
        "cross-arch fixture",
    )?;
    if report.contains("Duplicate shard identity") {
        return Err(fail(
            "cross-arch fixture: one shard on two architectures was reported as a collision",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
