//! Which CI jobs a set of changed paths needs.
//!
//! Classification is an ignore-list: anything not recognised as documentation
//! counts as code. An allow-list fails open, so a new source directory would
//! silently stop being tested.

use std::collections::BTreeSet;

use super::graph::Graph;
use super::outputs::{BrokerLane, Lane, Outputs, Shard, StoreLane};

/// The webhook event a run was started from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    PullRequest,
    MergeGroup,
    /// push, schedule and workflow_dispatch: no diff to reason about.
    ForceAll,
}

/// What a run knows about its pull request.
#[derive(Debug, Default)]
pub(crate) struct Context {
    pub(crate) author: String,
}

/// `default` labels the unmodified build. It is not a cargo feature name:
/// packages need not declare a `default` key, and cargo rejects
/// `--features default` when absent.
pub(crate) fn feature_arms_for(pkg: &str) -> Vec<(&'static str, &'static str)> {
    match pkg {
        // The `simd-json` feature makes the decode rig call `with_simd_json`:
        // one set of benches over two parsers.
        "spate-json" => vec![("default", ""), ("simd", "simd-json")],
        _ => vec![("default", "")],
    }
}

/// The `(arch, runner)` legs every counter shard runs on, spelled as the
/// `alloc-snapshots` matrix in `tests.yml` spells them.
const BENCH_LEGS: [(&str, &str); 2] =
    [("x86_64", "ubuntu-latest"), ("aarch64", "ubuntu-26.04-arm")];

/// True when `path` matches a bash `case` glob, where `*` spans `/` as well.
fn glob(path: &str, pattern: &str) -> bool {
    debug_assert!(
        pattern.matches('*').count() <= 1,
        "one `*` per pattern: a second is treated as a literal and silently never matches"
    );
    match pattern.split_once('*') {
        None => path == pattern,
        Some((head, tail)) => {
            path.len() >= head.len() + tail.len() && path.starts_with(head) && path.ends_with(tail)
        }
    }
}

fn any_glob(path: &str, patterns: &[&str]) -> bool {
    patterns.iter().any(|p| glob(path, p))
}

/// Pages a Rust gate reads, each with the crate it reads them for. `spate`
/// compiles the root README as a doctest.
pub(super) const GATED_PAGES: [(&str, &str); 1] = [("README.md", "spate")];

/// The crate a `crates/<name>/...` path belongs to.
pub(super) fn crate_of(path: &str) -> Option<&str> {
    path.strip_prefix("crates/")?.split('/').next()
}

/// Where a path sits before the code questions are asked.
enum Kind {
    /// Documentation or repo furniture: no job needs it.
    Skip,
    /// Rebuilds the site and needs no Rust build.
    SiteOnly,
    /// Code, and it rebuilds the site too.
    CodeAndSite,
    /// Code.
    Code,
}

/// First match wins, and the order matters.
fn kind_of(path: &str) -> Kind {
    // `crates/*` selects the site as well: a docs page's Rust snippets are
    // regions of files under it, so an edit there can change a rendered page
    // without touching `docs/`. The whole tree, because a `file=` attribute may
    // point anywhere under it and a narrower list goes stale by failing open.
    if glob(path, "crates/*") {
        return Kind::CodeAndSite;
    }
    // Transcludable, so an edit here can change a rendered page. Ahead of the
    // `*.md` arm below, which would otherwise drop the site rebuild.
    if glob(path, "examples/*.md") {
        return Kind::SiteOnly;
    }
    if glob(path, "examples/*") {
        return Kind::CodeAndSite;
    }
    if any_glob(path, &["scripts/*", "bench/*", "xtask/*"]) {
        return Kind::Code;
    }
    // CI definitions decide what every other job does.
    if any_glob(path, &[".github/workflows/*", ".github/actions/*"]) {
        return Kind::Code;
    }
    if glob(path, ".github/*") {
        return Kind::Skip;
    }
    // Ahead of the `*.md` arm, which would otherwise take fuzz/README.md.
    if glob(path, "fuzz/*") {
        return Kind::Code;
    }
    // `.gitmodules` pins the benchmark data the site renders. `.nvmrc` names
    // the Node major the site builds on. The site takes the release date from
    // `CHANGELOG.md` and does not build without one.
    if any_glob(
        path,
        &[
            "docs/*",
            "website/*",
            ".gitmodules",
            ".nvmrc",
            "CHANGELOG.md",
        ],
    ) {
        return Kind::SiteOnly;
    }
    if any_glob(path, &["*.md", "LICENSE", ".gitignore", ".dockerignore"]) {
        return Kind::Skip;
    }
    Kind::Code
}

/// Whether a path changes what a Rust build or test sees.
pub(super) fn is_rust_change(path: &str) -> bool {
    matches!(kind_of(path), Kind::Code | Kind::CodeAndSite)
}

/// Files that can change whether `cargo package` succeeds or whether the
/// declared floors still resolve. Changes to the gate apparatus listed here
/// select the gated jobs, and classifier tests pin those paths.
pub(crate) fn is_manifest(path: &str) -> bool {
    is_dependency_manifest(path)
        || any_glob(
            path,
            &[
                "fuzz/Cargo.toml",
                "xtask/*",
                ".github/workflows/ci.yml",
                ".github/workflows/release-checks.yml",
                "toolchains/*",
            ],
        )
}

/// The workspace manifests and the lockfile that the dependency selectors share.
/// `fuzz/Cargo.toml` and the tooling manifests stay in the selectors that read
/// them, and a manifest listed here is listed once.
fn is_dependency_manifest(path: &str) -> bool {
    any_glob(
        path,
        &[
            "Cargo.toml",
            "Cargo.lock",
            "crates/*/Cargo.toml",
            "bench/Cargo.toml",
            "bench/*/Cargo.toml",
            "test-support/Cargo.toml",
            "test-support/*/Cargo.toml",
            "xtask/Cargo.toml",
        ],
    )
}

/// Files that can change what the advisories check finds, or whether it
/// blocks: the dependency graph, `deny.toml`, the workflows that run the check,
/// the action that installs cargo-deny and the command's own file. The selector's
/// own files are included, so an edit that drops an entry blocks on its own
/// pull request, and `the_advisory_selector_covers_the_graph_and_its_own_policy`
/// pins the list.
pub(crate) fn is_advisory_input(path: &str) -> bool {
    is_dependency_manifest(path)
        || any_glob(
            path,
            &[
                "fuzz/Cargo.toml",
                "deny.toml",
                ".github/workflows/ci.yml",
                ".github/workflows/policy.yml",
                ".github/actions/setup-rust/*",
                "xtask/src/ci/*",
                "xtask/src/commands/deny.rs",
            ],
        )
}

/// Files that can break a macOS build or test run while the Linux lanes pass:
/// the dependency graph, a native build script, cargo and nextest config, and
/// the workflow and action that run the lane. The selector's own files are
/// included, so an edit that drops an entry runs the lane on its own pull
/// request, and `a_build_input_change_runs_the_macos_lane_on_a_pull_request`
/// pins the list.
pub(crate) fn is_macos_input(path: &str) -> bool {
    is_dependency_manifest(path)
        || any_glob(
            path,
            &[
                "*/build.rs",
                ".cargo/*",
                ".config/*",
                ".github/workflows/ci.yml",
                ".github/workflows/tests.yml",
                ".github/actions/setup-rust/*",
                "xtask/src/ci/*",
            ],
        )
}

/// Files that can change whether a release assembles: the release workflows,
/// the action that installs its tools, xtask's source, and the cargo-about
/// config and template that `THIRD-PARTY.md` is generated from. xtask is listed
/// whole because the release sequence calls code across it. The selector's own
/// files and the workflow holding the rehearsal job are included, so a change
/// to either runs the rehearsal on its pull request. An edit that drops those
/// entries can deselect its own pull request, so
/// `release_tooling_selects_the_release_rehearsal` pins the list.
pub(crate) fn is_release_tooling(path: &str) -> bool {
    any_glob(
        path,
        &[
            ".github/workflows/release.yml",
            ".github/workflows/release-build.yml",
            ".github/actions/setup-rust/*",
            "xtask/src/*",
            "about.toml",
            "about/md.hbs",
            ".github/workflows/ci.yml",
            ".github/workflows/release-checks.yml",
        ],
    )
}

/// Files that can change whether the example image builds or starts: its
/// Dockerfile and build context, the example it packages, the build scripts and
/// dependency inputs its graph reads, and the job's own plumbing. The selector's
/// own files are included, so an edit that drops an entry runs the job on its
/// own pull request, and `the_example_image_selects_its_inputs_and_plumbing`
/// pins the list.
pub(crate) fn is_example_image_input(path: &str) -> bool {
    is_dependency_manifest(path)
        || any_glob(
            path,
            &[
                "examples/docker/*",
                ".dockerignore",
                ".cargo/*",
                "crates/spate/examples/*",
                "*/build.rs",
                ".github/workflows/ci.yml",
                ".github/workflows/example-image.yml",
                ".github/actions/setup-rust/*",
                "xtask/src/ci/*",
                "xtask/src/run.rs",
                "xtask/src/commands/mod.rs",
                "xtask/src/commands/example_image.rs",
            ],
        )
}

/// The lanes of each multi-lane service that need a CI job beyond the one
/// covering its primary lane.
#[derive(Debug, Default)]
pub(crate) struct ExtraLanes {
    /// ClickHouse server lanes, by name.
    pub(crate) clickhouse: Vec<String>,
    /// S3 store lanes, each with the tests its store supports.
    pub(crate) s3: Vec<StoreLane>,
    /// Kafka broker lanes, each with the tests a second broker runs.
    pub(crate) kafka: Vec<BrokerLane>,
}

/// The container suites that boot an S3 store.
const S3_STORE_SUITES: [&str; 3] = ["spate-kafka", "spate-object-store", "spate-test-support"];

/// The suites whose selection schedules the extra S3 store lanes. The shared
/// helpers' suite is also selected by an image bump that boots no store.
const S3_LANE_SUITES: [&str; 2] = ["spate-kafka", "spate-object-store"];

/// The suites whose selection schedules the extra Kafka broker lanes. The
/// shared helpers' suite is also selected by an image bump that boots no
/// broker.
const KAFKA_LANE_SUITES: [&str; 2] = ["spate", "spate-kafka"];

/// Classify a change. Pure: no git, no environment, no filesystem beyond the
/// graph handed in.
pub(crate) fn classify(
    paths: &[String],
    event: Event,
    ctx: &Context,
    graph: &Graph,
    extra_lanes: &ExtraLanes,
) -> Outputs {
    let mut out = Outputs::default();
    let mut bench_pkgs: BTreeSet<String> = BTreeSet::new();
    // Held apart from the suite list because the Dependabot deferral empties
    // that one, and an image bump is exempt from it.
    let mut image_suites: BTreeSet<String> = BTreeSet::new();

    if event == Event::ForceAll {
        out.rust = true;
        out.site = true;
        out.fuzz = true;
        out.bench = true;
        out.manifests = true;
        out.advisories = true;
        out.release_tooling = true;
        out.example_image = true;
        out.macos = true;
        bench_pkgs = graph.all_bench_pkgs().clone();
        out.container_pkgs = graph.all_container_pkgs().clone();
        out.semver_pkgs = graph.all_semver_pkgs().clone();
    } else {
        for path in paths {
            let path = path.as_str();
            out.manifests |= is_manifest(path);
            out.advisories |= is_advisory_input(path);
            out.release_tooling |= is_release_tooling(path);
            out.example_image |= is_example_image_input(path);
            out.macos |= is_macos_input(path);
            // Outside `kind_of` because `scope` widens any crate-less Rust path
            // to the whole workspace.
            out.rust |= GATED_PAGES.iter().any(|(page, _)| *page == path);
            match kind_of(path) {
                Kind::Skip => continue,
                Kind::SiteOnly => {
                    out.site = true;
                    continue;
                }
                Kind::CodeAndSite => out.site = true,
                Kind::Code => {}
            }
            out.rust = true;

            // Which container suites can this file reach?
            if let Some(name) = crate_of(path) {
                out.container_pkgs.extend(graph.container_suites_for(name));
            }
            if glob(path, "test-support/*") {
                out.container_pkgs
                    .extend(graph.container_suites_for("spate-test-support"));
            }
            // The pinned server image one suite runs against. Booting the
            // others for it proves nothing.
            if glob(path, "ci/clickhouse/*") {
                image_suites.extend(graph.container_suites_for("spate-clickhouse"));
                out.container_pkgs.extend(image_suites.iter().cloned());
            }
            // The broker the Kafka suites run against, the end-to-end suites
            // through them, and the shared helpers' smoke test.
            if glob(path, "ci/kafka/*") {
                image_suites.extend(graph.container_suites_for("spate-kafka"));
                image_suites.insert("spate-test-support".to_string());
                out.container_pkgs.extend(image_suites.iter().cloned());
            }
            // The S3 store lanes the spate-object-store suites run against, and the
            // store the shared helpers start. The Kafka feed's notification
            // suite boots one beside the broker.
            if glob(path, "ci/s3/*") {
                image_suites.extend(S3_STORE_SUITES.map(String::from));
                out.container_pkgs.extend(image_suites.iter().cloned());
            }
            // The queue the SQS feed's suite runs against, and the shared
            // helpers' smoke tests.
            if glob(path, "ci/elasticmq/*") {
                image_suites.extend(["spate-sqs", "spate-test-support"].map(String::from));
                out.container_pkgs.extend(image_suites.iter().cloned());
            }
            // The client image `spate-kafka`'s TLS suite runs its clients in.
            if glob(path, "ci/debian/*") {
                image_suites.insert("spate-kafka".to_string());
                out.container_pkgs.extend(image_suites.iter().cloned());
            }
            // The image `spate-kafka`'s TLS suite builds and runs its system
            // OpenSSL client in.
            if glob(path, "ci/rust/*") {
                image_suites.insert("spate-kafka".to_string());
                out.container_pkgs.extend(image_suites.iter().cloned());
            }
            // A dependency, lint or apparatus change moves the whole graph.
            if any_glob(
                path,
                &[
                    "Cargo.lock",
                    "Cargo.toml",
                    "deny.toml",
                    "rust-toolchain.toml",
                    ".cargo/*",
                    ".config/*",
                    ".github/workflows/*",
                    ".github/actions/*",
                    "scripts/*",
                    "xtask/*",
                ],
            ) {
                out.container_pkgs
                    .extend(graph.all_container_pkgs().iter().cloned());
                out.site = true;
            }

            // Whose published API can this file move? A narrower question: a
            // lint or tooling change cannot move a signature.
            if let Some(name) = crate_of(path) {
                out.semver_pkgs.extend(graph.semver_closure_for(name));
            }
            if any_glob(
                path,
                &[
                    "Cargo.lock",
                    "Cargo.toml",
                    ".github/workflows/ci.yml",
                    ".github/workflows/release-checks.yml",
                    ".github/actions/*",
                    "xtask/*",
                    // The toolchain the gate builds on. A release the tool
                    // cannot read then fails on the bump that brings it in.
                    "toolchains/stable/*",
                ],
            ) {
                out.semver_pkgs
                    .extend(graph.all_semver_pkgs().iter().cloned());
            }

            // Which files can move an instruction count? The unit is the whole
            // crate, because codegen is crate-global.
            if let Some(name) = crate_of(path) {
                let selected = graph.bench_pkgs_for(name);
                if !selected.is_empty() {
                    out.bench = true;
                    bench_pkgs.extend(selected);
                }
            }
            // The measuring apparatus: a change to what is discovered, which
            // crates are chosen, or how results are read alters every crate's
            // outcome. Without this, the change rewriting bench selection is
            // the one that never runs them. The root manifest holds the build
            // profiles and the workspace pins that every crate's codegen
            // follows.
            if any_glob(
                path,
                &[
                    "Cargo.toml",
                    "xtask/*",
                    ".github/workflows/ci.yml",
                    ".github/workflows/perf.yml",
                    ".github/actions/*",
                ],
            ) {
                out.bench = true;
                bench_pkgs.extend(graph.all_bench_pkgs().iter().cloned());
            }

            // The harness itself, the fuzz job's apparatus, the crates the
            // harness depends on, and the root manifest and lockfile that pin
            // the rest of its graph.
            if any_glob(
                path,
                &[
                    "Cargo.lock",
                    "Cargo.toml",
                    "fuzz/*",
                    "xtask/*",
                    ".github/workflows/ci.yml",
                    ".github/workflows/fuzz.yml",
                    ".github/actions/*",
                    "toolchains/*",
                ],
            ) {
                out.fuzz = true;
            }
            if crate_of(path).is_some_and(|c| graph.is_fuzz_dependency(c)) {
                out.fuzz = true;
            }
        }
        // The merge queue is the macOS lane's gate: every entry that builds
        // runs it, whatever its paths.
        if event == Event::MergeGroup {
            out.macos = out.rust;
        }
    }

    apply_deferrals(&mut out, event, ctx, &image_suites);

    out.bench_shards = bench_pkgs
        .iter()
        .flat_map(|pkg| {
            feature_arms_for(pkg)
                .into_iter()
                .flat_map(move |(arm, feats)| {
                    BENCH_LEGS.iter().map(move |(arch, runner)| Shard {
                        package: pkg.clone(),
                        arm: arm.to_string(),
                        cargo_features: feats.to_string(),
                        arch: (*arch).to_string(),
                        runner: (*runner).to_string(),
                    })
                })
        })
        .collect();
    // An empty `include:` fails the workflow, so the boolean and the array
    // have to agree.
    if out.bench_shards.is_empty() {
        out.bench = false;
    }

    if out.container_pkgs.contains("spate-clickhouse") {
        out.clickhouse_lanes = extra_lanes
            .clickhouse
            .iter()
            .map(|l| Lane { lane: l.clone() })
            .collect();
    }
    if S3_LANE_SUITES
        .iter()
        .any(|suite| out.container_pkgs.contains(*suite))
    {
        out.s3_lanes.clone_from(&extra_lanes.s3);
    }
    if KAFKA_LANE_SUITES
        .iter()
        .any(|suite| out.container_pkgs.contains(*suite))
    {
        out.kafka_lanes.clone_from(&extra_lanes.kafka);
    }

    out
}

/// A dependency bump touches `Cargo.lock`, which reaches every container
/// suite: one boot of every service per bump and per rebase. These keep the
/// cheap tier and give up the suites, which the push-to-main run re-runs.
///
/// The release pull request is the same trade: its diff is generated artefacts
/// only, and its source tree is byte-identical to the `main` commit that just
/// ran the suites on push.
fn apply_deferrals(
    out: &mut Outputs,
    event: Event,
    ctx: &Context,
    image_suites: &BTreeSet<String>,
) {
    if event != Event::PullRequest {
        return;
    }
    match ctx.author.as_str() {
        "dependabot[bot]" => {
            out.container_pkgs.clear();
            // A bump to a pinned server image changes what the suite runs
            // against, so deferring it defers the only check that would object.
            out.container_pkgs.extend(image_suites.iter().cloned());
        }
        "spate-release[bot]" => {
            out.container_pkgs.clear();
            // The semver gate skips it for the same reason and needs no
            // backstop: the published API is a property of the source tree, and
            // this tree already passed the gate as the `main` commit above. A
            // Dependabot bump is not the same trade, so it is absent there.
            out.semver_pkgs.clear();
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No extra lanes for any service.
    const NONE: &ExtraLanes = &ExtraLanes {
        clickhouse: Vec::new(),
        s3: Vec::new(),
        kafka: Vec::new(),
    };

    fn graph() -> Graph {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap();
        Graph::load(root).expect("the workspace graph loads")
    }

    fn run(paths: &[&str]) -> Outputs {
        let owned: Vec<String> = paths.iter().map(|p| (*p).to_string()).collect();
        classify(
            &owned,
            Event::PullRequest,
            &Context::default(),
            &graph(),
            NONE,
        )
    }

    fn suites(out: &Outputs) -> Vec<&str> {
        out.container_pkgs.iter().map(String::as_str).collect()
    }

    #[test]
    fn documentation_needs_no_build() {
        let out = run(&["docs/user/07-reference/metrics.md", ".github/labels.yml"]);
        assert!(!out.rust, "prose compiles nothing");
        assert!(!out.fuzz);
        assert!(out.container_pkgs.is_empty());
    }

    /// The root `README.md`, which `spate` compiles as a doctest, selects the
    /// Rust jobs and nothing tied to a crate. Regression for #908.
    #[test]
    fn the_root_readme_selects_the_doctests() {
        let out = run(&["README.md"]);
        assert!(out.rust);
        assert!(!out.site);
        assert!(out.container_pkgs.is_empty());
        assert!(out.semver_pkgs.is_empty());
    }

    #[test]
    fn the_changelog_rebuilds_the_site() {
        assert!(run(&["CHANGELOG.md"]).site);
    }

    #[test]
    fn the_node_version_rebuilds_the_site() {
        let out = run(&[".nvmrc"]);
        assert!(out.site);
        assert!(!out.rust);
    }

    #[test]
    fn a_docs_page_rebuilds_the_site() {
        assert!(run(&["docs/guide.md"]).site);
    }

    #[test]
    fn a_crate_source_rebuilds_the_site() {
        // Docs pages transclude regions of files under `crates/`.
        assert!(run(&["crates/spate-core/src/lib.rs"]).site);
    }

    #[test]
    fn a_nested_readme_is_not_root_prose() {
        // `#![doc = include_str!(...)]` can compile a crate README into the
        // library, so the `*.md` arm must not reach it.
        assert!(run(&["crates/spate/README.md"]).rust);
    }

    #[test]
    fn a_connector_change_selects_its_own_suite() {
        assert_eq!(
            suites(&run(&["crates/spate-kafka/src/lib.rs"])),
            ["spate", "spate-kafka"]
        );
    }

    #[test]
    fn a_core_change_selects_every_suite() {
        let out = run(&["crates/spate-core/src/lib.rs"]);
        assert_eq!(
            suites(&out),
            [
                "spate",
                "spate-clickhouse",
                "spate-kafka",
                "spate-object-store",
                "spate-sqs",
                "spate-test-support"
            ]
        );
    }

    #[test]
    fn a_lockfile_change_reaches_every_public_signature() {
        let out = run(&["Cargo.lock"]);
        assert_eq!(out.semver_pkgs.len(), graph().all_semver_pkgs().len());
    }

    #[test]
    fn spate_test_moves_no_other_published_api() {
        // Nothing depends on it outside dev-dependencies.
        let out = run(&["crates/spate-test/src/lib.rs"]);
        assert_eq!(
            out.semver_pkgs
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["spate-test"]
        );
    }

    /// The shared test helpers reach their own smoke tests and the suites that
    /// dev-depend on them, and no published API.
    #[test]
    fn a_test_support_change_selects_its_dependent_suites() {
        let out = run(&["test-support/src/lib.rs"]);
        assert_eq!(
            suites(&out),
            [
                "spate",
                "spate-clickhouse",
                "spate-kafka",
                "spate-object-store",
                "spate-sqs",
                "spate-test-support"
            ]
        );
        assert!(out.semver_pkgs.is_empty());
    }

    #[test]
    fn the_test_support_manifest_is_a_manifest() {
        assert!(run(&["test-support/Cargo.toml"]).manifests);
    }

    #[test]
    fn documentation_moves_no_published_api() {
        assert!(
            run(&["docs/developer/11-invariants.md"])
                .semver_pkgs
                .is_empty()
        );
    }

    #[test]
    fn a_server_image_bump_selects_that_suite_alone() {
        // Booting Kafka and the object store for it proves nothing.
        assert_eq!(
            suites(&run(&["ci/clickhouse/lts/Dockerfile"])),
            ["spate", "spate-clickhouse"]
        );
    }

    #[test]
    fn an_unbenched_crate_runs_no_shards() {
        let out = run(&["crates/spate-sqs/src/lib.rs"]);
        assert!(!out.bench);
        assert!(
            out.bench_shards.is_empty(),
            "the boolean and the array have to agree"
        );
    }

    #[test]
    fn a_benched_crate_runs_its_own_shards() {
        let out = run(&["crates/spate-kafka/src/lib.rs"]);
        assert!(out.bench);
        assert_eq!(
            out.bench_shards
                .iter()
                .map(|s| s.package.as_str())
                .collect::<Vec<_>>(),
            ["spate-kafka", "spate-kafka"]
        );
    }

    /// A change to the core is measured wherever a bench exists.
    #[test]
    fn a_core_change_selects_every_bench() {
        let out = run(&["crates/spate-core/src/lib.rs"]);
        assert!(out.bench);
        assert_eq!(
            out.bench_shards.len(),
            2 * (graph().all_bench_pkgs().len() + 1)
        );
    }

    /// A change to a crate selects the benched crates that depend on it, over
    /// normal and dev edges.
    #[test]
    fn a_dependency_of_a_benched_crate_selects_its_benches() {
        let pkgs = |path| {
            run(&[path])
                .bench_shards
                .iter()
                .map(|s| s.package.clone())
                .collect::<BTreeSet<_>>()
        };
        assert!(pkgs("crates/spate-json/src/lib.rs").contains("spate-object-store"));
        assert_eq!(
            pkgs("crates/spate-clickhouse-derive/src/lib.rs"),
            BTreeSet::from(["spate-clickhouse".to_string()])
        );
        assert_eq!(
            pkgs("crates/spate-test/src/lib.rs"),
            BTreeSet::from(
                [
                    "spate-avro",
                    "spate-clickhouse",
                    "spate-core",
                    "spate-csv",
                    "spate-json",
                    "spate-kafka",
                    "spate-object-store"
                ]
                .map(String::from)
            )
        );
    }

    #[test]
    fn every_arm_names_a_feature_its_package_declares() {
        let g = graph();
        for pkg in g.all_bench_pkgs() {
            let declared = g.features_of(pkg).expect("a workspace member");
            let arms = feature_arms_for(pkg);
            for (label, feats) in &arms {
                for feat in feats.split(',').filter(|f| !f.is_empty()) {
                    assert!(
                        declared.contains(feat),
                        "{pkg}'s `{label}` arm names `{feat}`, which it does not declare"
                    );
                }
            }
            assert_eq!(
                arms.iter().filter(|(_, f)| f.is_empty()).count(),
                1,
                "{pkg} needs exactly one arm building its default features"
            );
            let labels: BTreeSet<&str> = arms.iter().map(|(l, _)| *l).collect();
            assert_eq!(labels.len(), arms.len(), "{pkg} has a duplicate arm label");
        }
    }

    #[test]
    fn at_least_one_crate_is_measured_under_two_arms() {
        let g = graph();
        assert!(
            g.all_bench_pkgs()
                .iter()
                .any(|p| feature_arms_for(p).len() > 1),
            "the second dimension of the counter matrix has no member left"
        );
    }

    #[test]
    fn the_second_arm_gets_its_own_shard() {
        let shards = run(&["crates/spate-json/src/lib.rs"]).bench_shards;
        let arms: Vec<&str> = shards
            .iter()
            .filter(|s| s.package == "spate-json" && s.arch == "x86_64")
            .map(|s| s.arm.as_str())
            .collect();
        assert_eq!(arms, ["default", "simd"]);
    }

    #[test]
    fn the_apparatus_selects_every_bench() {
        let out = run(&["xtask/src/ci/classify.rs"]);
        assert!(
            out.bench,
            "the change rewriting bench selection must run them"
        );
        assert_eq!(
            out.bench_shards.len(),
            2 * (graph().all_bench_pkgs().len() + 1)
        );
    }

    /// Every (package, arm) of the counter tier runs once on each
    /// architecture, on that architecture's runner.
    #[test]
    fn every_shard_runs_on_each_architecture() {
        let shards = run(&[".github/workflows/perf.yml"]).bench_shards;
        let mut legs: std::collections::BTreeMap<(&str, &str), Vec<(&str, &str)>> =
            std::collections::BTreeMap::new();
        for s in &shards {
            legs.entry((s.package.as_str(), s.arm.as_str()))
                .or_default()
                .push((s.arch.as_str(), s.runner.as_str()));
        }
        assert!(!legs.is_empty());
        for (shard, mut got) in legs {
            got.sort_unstable();
            assert_eq!(
                got,
                [("aarch64", "ubuntu-26.04-arm"), ("x86_64", "ubuntu-latest")],
                "{shard:?}"
            );
        }
    }

    /// The workflow that passes the counted tier its inputs, and the unit that
    /// runs it, both select every bench; another unit selects none.
    #[test]
    fn a_bench_apparatus_change_selects_every_bench() {
        for path in [".github/workflows/ci.yml", ".github/workflows/perf.yml"] {
            let out = run(&[path]);
            assert!(out.bench, "{path}");
            assert_eq!(
                out.bench_shards.len(),
                2 * (graph().all_bench_pkgs().len() + 1),
                "{path}"
            );
        }
        assert!(!run(&[".github/workflows/site.yml"]).bench);
    }

    /// The root manifest selects every bench; a lockfile, a policy file or a
    /// page selects none. A bot's manifest bump keeps its benches while its
    /// container suites are deferred.
    #[test]
    fn a_manifest_change_selects_every_bench() {
        let out = run(&["Cargo.toml"]);
        assert!(out.bench);
        assert_eq!(
            out.bench_shards.len(),
            2 * (graph().all_bench_pkgs().len() + 1)
        );
        for path in [
            "Cargo.lock",
            "deny.toml",
            ".github/workflows/site.yml",
            "docs/a.md",
        ] {
            assert!(!run(&[path]).bench, "{path}");
        }

        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let bump = vec!["Cargo.toml".to_string(), "Cargo.lock".to_string()];
        let out = classify(&bump, Event::PullRequest, &ctx, &graph(), NONE);
        assert!(out.bench);
        assert!(out.container_pkgs.is_empty());
    }

    /// The semver gate's workflows and its toolchain pin reach every published
    /// API. Another unit, or the nightly pin, reaches none.
    #[test]
    fn a_semver_apparatus_change_reaches_every_public_signature() {
        for path in [
            ".github/workflows/ci.yml",
            ".github/workflows/release-checks.yml",
            "toolchains/stable/rust-toolchain.toml",
        ] {
            assert_eq!(
                run(&[path]).semver_pkgs,
                *graph().all_semver_pkgs(),
                "{path}"
            );
        }
        for path in [
            ".github/workflows/site.yml",
            "toolchains/nightly/rust-toolchain.toml",
        ] {
            assert!(run(&[path]).semver_pkgs.is_empty(), "{path}");
        }
    }

    /// Dependabot moves the stable pin, so its own pull request runs the gate.
    #[test]
    fn a_dependabot_bump_of_the_stable_pin_runs_the_semver_gate() {
        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let paths = vec!["toolchains/stable/rust-toolchain.toml".to_string()];
        let out = classify(&paths, Event::PullRequest, &ctx, &graph(), NONE);
        assert_eq!(out.semver_pkgs, *graph().all_semver_pkgs());
    }

    /// The fuzz job's workflows and its toolchain pin build the harness;
    /// another unit does not.
    #[test]
    fn the_fuzz_unit_builds_the_harness() {
        assert!(run(&[".github/workflows/ci.yml"]).fuzz);
        assert!(run(&[".github/workflows/fuzz.yml"]).fuzz);
        assert!(run(&["toolchains/nightly/rust-toolchain.toml"]).fuzz);
        assert!(!run(&[".github/workflows/site.yml"]).fuzz);
    }

    /// A fuzz target is a workspace member's source, so it builds the harness
    /// and everything `--workspace` reaches, and moves no manifest.
    #[test]
    fn a_fuzz_target_builds_the_harness_and_the_workspace() {
        let out = run(&["fuzz/fuzz_targets/s3_split_id.rs"]);
        assert!(out.fuzz, "the harness has to build");
        assert!(out.rust, "`--workspace` compiles it");
        assert!(!out.manifests, "a target moves no dependency graph");
        assert!(out.container_pkgs.is_empty());
        assert!(out.semver_pkgs.is_empty());
        assert!(out.bench_shards.is_empty());
    }

    /// The root manifest and lockfile pin what the harness builds against, so
    /// a dependency bump builds it.
    #[test]
    fn a_dependency_bump_builds_the_harness() {
        assert!(run(&["Cargo.lock"]).fuzz);
        assert!(run(&["Cargo.toml"]).fuzz);
    }

    /// The harness resolves from the root lockfile, so its manifest reaches the
    /// gates that read declared floors.
    #[test]
    fn the_fuzz_manifest_is_a_manifest() {
        let out = run(&["fuzz/Cargo.toml"]);
        assert!(out.manifests);
        assert!(out.fuzz);
        assert!(out.rust);
    }

    #[test]
    fn a_fuzz_dependency_builds_the_harness() {
        assert!(run(&["crates/spate-core/src/lib.rs"]).fuzz);
        assert!(!run(&["crates/spate-test/src/lib.rs"]).fuzz);
    }

    #[test]
    fn a_workflow_change_selects_every_suite() {
        assert_eq!(
            run(&[".github/workflows/containers.yml"]).container_pkgs,
            *graph().all_container_pkgs()
        );
    }

    /// A dependency or cargo configuration change selects every container
    /// suite, which is the route a dependency swap takes.
    #[test]
    fn a_dependency_change_selects_every_suite() {
        for path in ["Cargo.lock", "Cargo.toml", ".cargo/config.toml"] {
            assert_eq!(
                run(&[path]).container_pkgs,
                *graph().all_container_pkgs(),
                "{path}"
            );
        }
    }

    #[test]
    fn dependabot_defers_the_suites_but_not_an_image_bump() {
        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let lock = vec!["Cargo.lock".to_string()];
        assert!(
            classify(&lock, Event::PullRequest, &ctx, &graph(), NONE)
                .container_pkgs
                .is_empty()
        );

        let image = vec!["ci/clickhouse/lts/Dockerfile".to_string()];
        let out = classify(&image, Event::PullRequest, &ctx, &graph(), NONE);
        assert_eq!(suites(&out), ["spate", "spate-clickhouse"]);
    }

    /// Only `spate-kafka`'s suite runs in the client image, so a bump boots
    /// nothing else, on a Dependabot pull request too.
    #[test]
    fn a_client_image_bump_selects_the_kafka_suite_alone() {
        assert_eq!(
            suites(&run(&["ci/debian/trixie/Dockerfile"])),
            ["spate-kafka"]
        );

        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let image = vec!["ci/debian/trixie/Dockerfile".to_string()];
        let out = classify(&image, Event::PullRequest, &ctx, &graph(), NONE);
        assert_eq!(suites(&out), ["spate-kafka"]);
    }

    /// A builder image bump selects the Kafka suite alone, on a Dependabot
    /// pull request too, and with the example image in the same bump.
    #[test]
    fn a_builder_image_bump_selects_the_kafka_suite_alone() {
        assert_eq!(
            suites(&run(&["ci/rust/stable/Dockerfile"])),
            ["spate-kafka"]
        );

        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let image = vec!["ci/rust/stable/Dockerfile".to_string()];
        let out = classify(&image, Event::PullRequest, &ctx, &graph(), NONE);
        assert_eq!(suites(&out), ["spate-kafka"]);

        let both = vec![
            "examples/docker/Dockerfile".to_string(),
            "ci/rust/stable/Dockerfile".to_string(),
        ];
        let out = classify(&both, Event::PullRequest, &ctx, &graph(), NONE);
        assert_eq!(suites(&out), ["spate-kafka"]);
    }

    /// A broker bump selects the Kafka suite, `spate`'s end-to-end suites and
    /// the broker smoke test, on a Dependabot pull request too.
    #[test]
    fn a_broker_image_bump_selects_the_suites_that_boot_kafka() {
        assert_eq!(
            suites(&run(&["ci/kafka/apache/Dockerfile"])),
            ["spate", "spate-kafka", "spate-test-support"]
        );

        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let image = vec!["ci/kafka/apache/Dockerfile".to_string()];
        let out = classify(&image, Event::PullRequest, &ctx, &graph(), NONE);
        assert_eq!(suites(&out), ["spate", "spate-kafka", "spate-test-support"]);
    }

    /// A bump of any S3 store lane, or a change of the primary store, selects
    /// the suites that boot an S3 store, and an ElasticMQ bump the SQS feed's
    /// suite and the shared helpers' suite, on a Dependabot pull request too.
    #[test]
    fn a_test_store_image_bump_selects_the_suites_that_boot_it() {
        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        for (image, expected) in [
            (
                "ci/s3/rustfs/Dockerfile",
                &["spate-kafka", "spate-object-store", "spate-test-support"][..],
            ),
            (
                "ci/s3/other/Dockerfile",
                &["spate-kafka", "spate-object-store", "spate-test-support"][..],
            ),
            (
                "ci/s3/PRIMARY",
                &["spate-kafka", "spate-object-store", "spate-test-support"][..],
            ),
            (
                "ci/elasticmq/stable/Dockerfile",
                &["spate-sqs", "spate-test-support"][..],
            ),
        ] {
            assert_eq!(suites(&run(&[image])), expected, "{image}");
            let image = vec![image.to_string()];
            let out = classify(&image, Event::PullRequest, &ctx, &graph(), NONE);
            assert_eq!(suites(&out), expected, "{image:?}");
        }
    }

    #[test]
    fn the_release_pull_request_defers_the_semver_gate_too() {
        let ctx = Context {
            author: "spate-release[bot]".into(),
        };
        let paths = vec!["Cargo.lock".to_string()];
        let out = classify(&paths, Event::PullRequest, &ctx, &graph(), NONE);
        assert!(out.container_pkgs.is_empty());
        assert!(out.semver_pkgs.is_empty());
    }

    #[test]
    fn a_deferral_applies_to_pull_requests_alone() {
        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let paths = vec!["Cargo.lock".to_string()];
        let out = classify(&paths, Event::MergeGroup, &ctx, &graph(), NONE);
        assert!(!out.container_pkgs.is_empty());
    }

    #[test]
    fn force_all_selects_everything() {
        let out = classify(&[], Event::ForceAll, &Context::default(), &graph(), NONE);
        assert!(
            out.rust
                && out.site
                && out.fuzz
                && out.bench
                && out.manifests
                && out.advisories
                && out.release_tooling
                && out.example_image
                && out.macos
        );
        assert_eq!(out.container_pkgs, *graph().all_container_pkgs());
        assert_eq!(out.semver_pkgs, *graph().all_semver_pkgs());
    }

    /// On a pull request the macOS lane follows the paths that can break a
    /// macOS build, and a crate source change leaves it to the merge queue.
    #[test]
    fn a_build_input_change_runs_the_macos_lane_on_a_pull_request() {
        for path in [
            "Cargo.toml",
            "Cargo.lock",
            "crates/spate-object-store/Cargo.toml",
            "crates/spate-kafka/build.rs",
            "bench/build.rs",
            "test-support/build.rs",
            "xtask/build.rs",
            "bench/Cargo.toml",
            "bench/pipeline/Cargo.toml",
            "test-support/Cargo.toml",
            "xtask/Cargo.toml",
            ".cargo/config.toml",
            ".config/nextest.toml",
            ".github/workflows/ci.yml",
            ".github/workflows/tests.yml",
            ".github/actions/setup-rust/action.yml",
            "xtask/src/ci/classify.rs",
        ] {
            assert!(run(&[path]).macos, "{path}");
        }
        for path in [
            "crates/spate-core/src/lib.rs",
            "fuzz/Cargo.toml",
            ".github/workflows/containers.yml",
            "xtask/src/commands/lint.rs",
            "docs/a.md",
        ] {
            assert!(!run(&[path]).macos, "{path}");
        }
    }

    /// Every merge-queue entry that builds runs the macOS lane, and one that
    /// changes only prose does not.
    #[test]
    fn the_merge_queue_runs_the_macos_lane_on_every_rust_change() {
        let queue = |path: &str| {
            classify(
                &[path.to_string()],
                Event::MergeGroup,
                &Context::default(),
                &graph(),
                NONE,
            )
        };
        assert!(queue("crates/spate-core/src/lib.rs").macos);
        assert!(!queue("docs/a.md").macos);
        // A pull-request selector path that builds nothing leaves it off too.
        assert!(run(&[".config/README.md"]).macos);
        assert!(!queue(".config/README.md").macos);
    }

    /// The Dependabot deferral gives up the container suites and keeps the
    /// macOS lane, so a lockfile bump builds on macOS before it queues.
    #[test]
    fn a_bot_lock_bump_runs_the_macos_lane() {
        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let paths = vec!["Cargo.lock".to_string()];
        let out = classify(&paths, Event::PullRequest, &ctx, &graph(), NONE);
        assert!(out.macos);
        assert!(out.container_pkgs.is_empty());
        assert!(out.to_string().contains("\ncontainer-suites=[]\n"));
    }

    #[test]
    fn the_macos_selection_reaches_the_output() {
        assert!(run(&["Cargo.lock"]).to_string().contains("\nmacos=true\n"));
        assert!(
            run(&["crates/spate-core/src/lib.rs"])
                .to_string()
                .contains("\nmacos=false\n")
        );
    }

    #[test]
    fn clickhouse_lanes_follow_the_suite() {
        let lanes = ExtraLanes {
            clickhouse: vec!["lts-previous".to_string()],
            s3: Vec::new(),
            kafka: Vec::new(),
        };
        let paths = vec!["crates/spate-clickhouse/src/lib.rs".to_string()];
        let out = classify(
            &paths,
            Event::PullRequest,
            &Context::default(),
            &graph(),
            &lanes,
        );
        assert_eq!(out.clickhouse_lanes.len(), 1);

        let other = vec!["crates/spate-kafka/src/lib.rs".to_string()];
        let out = classify(
            &other,
            Event::PullRequest,
            &Context::default(),
            &graph(),
            &lanes,
        );
        assert!(out.clickhouse_lanes.is_empty());
    }

    /// An ElasticMQ image bump boots no S3 store, so it schedules no S3 store
    /// lane.
    #[test]
    fn an_elasticmq_bump_runs_no_s3_store_lane() {
        let lanes = ExtraLanes {
            clickhouse: Vec::new(),
            s3: vec![StoreLane::new("other", &[])],
            kafka: Vec::new(),
        };
        for author in ["", "dependabot[bot]"] {
            let ctx = Context {
                author: author.into(),
            };
            let out = classify(
                &["ci/elasticmq/Dockerfile".to_string()],
                Event::PullRequest,
                &ctx,
                &graph(),
                &lanes,
            );
            assert!(out.s3_lanes.is_empty(), "{author}: {:?}", out.s3_lanes);
        }
    }

    /// The extra S3 store lanes run whenever a suite that boots a store runs,
    /// on a Dependabot store bump too, and never on a change no such suite
    /// reaches.
    #[test]
    fn s3_lanes_follow_the_suites_that_boot_a_store() {
        let lanes = ExtraLanes {
            clickhouse: vec!["lts-previous".to_string()],
            s3: vec![StoreLane::new("other", &[])],
            kafka: Vec::new(),
        };
        let classified = |path: &str, author: &str| {
            let ctx = Context {
                author: author.into(),
            };
            let out = classify(
                &[path.to_string()],
                Event::PullRequest,
                &ctx,
                &graph(),
                &lanes,
            );
            let s3: Vec<String> = out.s3_lanes.iter().map(|l| l.lane.clone()).collect();
            let clickhouse: Vec<String> = out
                .clickhouse_lanes
                .iter()
                .map(|l| l.lane.clone())
                .collect();
            (s3, clickhouse)
        };
        let s3_only = (vec!["other".to_string()], Vec::new());
        for path in [
            "crates/spate-object-store/src/lib.rs",
            "crates/spate-kafka/src/feed/consumer.rs",
        ] {
            assert_eq!(classified(path, ""), s3_only, "{path}");
        }
        // The shared helpers reach every container suite, ClickHouse's too.
        assert_eq!(classified("test-support/src/s3.rs", "").0, s3_only.0);
        assert_eq!(
            classified("ci/s3/other/Dockerfile", "dependabot[bot]"),
            s3_only
        );
        assert_eq!(
            classified("crates/spate-clickhouse/src/lib.rs", ""),
            (Vec::new(), vec!["lts-previous".to_string()])
        );
        assert_eq!(
            classified("crates/spate-sqs/src/lib.rs", ""),
            (Vec::new(), Vec::new())
        );
    }

    /// The extra Kafka broker lanes run whenever a suite that boots a broker
    /// runs, on a Dependabot broker bump too. An ElasticMQ bump selects only
    /// the SQS suite and the shared helpers' smoke tests, so it runs none.
    #[test]
    fn kafka_lanes_follow_the_suites_that_boot_a_broker() {
        let lanes = ExtraLanes {
            clickhouse: Vec::new(),
            s3: Vec::new(),
            kafka: vec![BrokerLane::new("other")],
        };
        let classified = |path: &str, author: &str| {
            let ctx = Context {
                author: author.into(),
            };
            let out = classify(
                &[path.to_string()],
                Event::PullRequest,
                &ctx,
                &graph(),
                &lanes,
            );
            out.kafka_lanes
                .iter()
                .map(|l| l.lane.clone())
                .collect::<Vec<_>>()
        };
        for path in [
            "crates/spate-kafka/src/feed/consumer.rs",
            "crates/spate/src/lib.rs",
            "test-support/src/kafka.rs",
        ] {
            assert_eq!(classified(path, ""), ["other"], "{path}");
        }
        assert_eq!(
            classified("ci/kafka/other/Dockerfile", "dependabot[bot]"),
            ["other"]
        );
        for path in ["ci/elasticmq/Dockerfile", "docs/developer/README.md"] {
            assert!(classified(path, "").is_empty(), "{path}");
        }
    }

    /// The release workflows, xtask's source and the attribution inputs select
    /// the release rehearsal. Other workflows and xtask's own tests do not.
    #[test]
    fn release_tooling_selects_the_release_rehearsal() {
        for path in [
            ".github/workflows/release.yml",
            ".github/workflows/release-build.yml",
            ".github/actions/setup-rust/action.yml",
            "xtask/src/release/io.rs",
            "xtask/src/checks/changelog.rs",
            "xtask/src/checks/changelog/requirements.rs",
            "xtask/src/checks/changelog/tests.rs",
            "xtask/src/checks/attribution.rs",
            "xtask/src/checks/semver_checks.rs",
            "xtask/src/checks/adr.rs",
            "xtask/src/commands/mod.rs",
            "xtask/src/run.rs",
            "about.toml",
            "about/md.hbs",
            ".github/workflows/ci.yml",
            ".github/workflows/release-checks.yml",
            "xtask/src/ci/classify.rs",
        ] {
            assert!(run(&[path]).release_tooling, "{path}");
        }
        for path in [
            ".github/workflows/nightly.yml",
            ".github/workflows/weekly.yml",
            ".github/workflows/site.yml",
            ".github/actions/file-issue/action.yml",
            "xtask/tests/release.rs",
            "crates/spate-core/src/lib.rs",
            "docs/a.md",
        ] {
            assert!(!run(&[path]).release_tooling, "{path}");
        }
    }

    /// A release path selects the rehearsal whatever path the diff lists after it.
    #[test]
    fn a_release_path_keeps_the_selection_past_later_paths() {
        let out = run(&[
            ".github/actions/setup-rust/action.yml",
            ".github/workflows/ci.yml",
            ".github/workflows/nightly.yml",
            ".github/workflows/weekly.yml",
        ]);
        assert!(out.release_tooling);
    }

    /// A Dependabot bump of the tool pin is the change the rehearsal exists
    /// for, so the bot deferral leaves the selection alone.
    #[test]
    fn a_dependabot_tool_bump_keeps_the_release_rehearsal() {
        let ctx = Context {
            author: "dependabot[bot]".into(),
        };
        let paths = vec![".github/actions/setup-rust/action.yml".to_string()];
        let out = classify(&paths, Event::PullRequest, &ctx, &graph(), NONE);
        assert!(out.release_tooling);
    }

    /// The selection reaches the `$GITHUB_OUTPUT` block the workflow reads.
    #[test]
    fn the_release_selection_reaches_the_output() {
        for (path, line) in [
            (
                ".github/actions/setup-rust/action.yml",
                "release-tooling=true",
            ),
            ("docs/a.md", "release-tooling=false"),
        ] {
            let rendered = run(&[path]).to_string();
            assert!(rendered.lines().any(|l| l == line), "{path}: {rendered}");
        }
    }

    /// The image's inputs and the job's plumbing select the example image job,
    /// and the rest of `examples/`, `crates/` and `.github/` does not.
    #[test]
    fn the_example_image_selects_its_inputs_and_plumbing() {
        for path in [
            "examples/docker/Dockerfile",
            ".dockerignore",
            ".cargo/config.toml",
            "crates/spate/examples/kafka_avro_to_clickhouse.rs",
            "crates/spate-kafka/build.rs",
            "Cargo.lock",
            "crates/spate-kafka/Cargo.toml",
            ".github/workflows/ci.yml",
            ".github/workflows/example-image.yml",
            ".github/actions/setup-rust/action.yml",
            "xtask/src/ci/classify.rs",
            "xtask/src/run.rs",
            "xtask/src/commands/mod.rs",
            "xtask/src/commands/example_image.rs",
        ] {
            assert!(run(&[path]).example_image, "{path}");
        }
        for path in [
            "crates/spate/src/lib.rs",
            "examples/pipeline/src/main.rs",
            "ci/kafka/apache/Dockerfile",
            "fuzz/Cargo.toml",
            ".github/workflows/nightly.yml",
            "docs/a.md",
        ] {
            assert!(!run(&[path]).example_image, "{path}");
        }
    }

    /// The eight workspace manifests reach each selector that reads them, and
    /// `fuzz/Cargo.toml` reaches the two selectors that always read it, not the
    /// macOS lane or the image job.
    #[test]
    fn the_dependency_manifests_reach_each_selector() {
        for path in [
            "Cargo.toml",
            "Cargo.lock",
            "crates/spate/Cargo.toml",
            "bench/Cargo.toml",
            "bench/alloc/Cargo.toml",
            "test-support/Cargo.toml",
            "test-support/s3-feed/Cargo.toml",
            "xtask/Cargo.toml",
        ] {
            assert!(
                is_manifest(path)
                    && is_advisory_input(path)
                    && is_macos_input(path)
                    && is_example_image_input(path),
                "{path}"
            );
        }
        assert!(is_manifest("fuzz/Cargo.toml") && is_advisory_input("fuzz/Cargo.toml"));
        assert!(!is_macos_input("fuzz/Cargo.toml"));
        assert!(!is_example_image_input("fuzz/Cargo.toml"));
    }

    /// A Dependabot bump of an image pin and a release pull request's lockfile
    /// both select the image job, which the bot deferrals leave in place.
    #[test]
    fn a_bot_bump_keeps_the_example_image_job() {
        for (author, path) in [
            ("dependabot[bot]", "examples/docker/Dockerfile"),
            ("spate-release[bot]", "Cargo.lock"),
        ] {
            let ctx = Context {
                author: author.into(),
            };
            let paths = vec![path.to_string()];
            let out = classify(&paths, Event::PullRequest, &ctx, &graph(), NONE);
            assert!(out.example_image, "{author}: {path}");
        }
    }

    /// The selection reaches the `$GITHUB_OUTPUT` block the workflow reads.
    #[test]
    fn the_example_image_selection_reaches_the_output() {
        for (path, line) in [
            ("examples/docker/Dockerfile", "example-image=true"),
            ("docs/a.md", "example-image=false"),
        ] {
            let rendered = run(&[path]).to_string();
            assert!(rendered.lines().any(|l| l == line), "{path}: {rendered}");
        }
    }

    /// A committed snapshot file and the toolchain it was taken with each
    /// select the Rust jobs, which carry the snapshot job.
    #[test]
    fn a_snapshot_file_selects_rust() {
        for path in [
            "crates/spate-json/benches/alloc/decode_alloc.default.x86_64.tsv",
            "toolchains/stable/rust-toolchain.toml",
        ] {
            assert!(run(&[path]).rust, "{path}");
        }
    }

    /// The manifest selector covers each build input without absorbing nearby files.
    /// Regression for #1240.
    #[test]
    fn the_manifest_selector_covers_its_build_and_gate_inputs() {
        for path in [
            "Cargo.toml",
            "Cargo.lock",
            "crates/spate-object-store/Cargo.toml",
            "bench/Cargo.toml",
            "bench/pipeline/Cargo.toml",
            "fuzz/Cargo.toml",
            "test-support/Cargo.toml",
            "xtask/Cargo.toml",
            "xtask/src/ci/classify.rs",
            "xtask/src/release/mod.rs",
            ".github/workflows/ci.yml",
            ".github/workflows/release-checks.yml",
            "toolchains/nightly/rust-toolchain.toml",
        ] {
            assert!(run(&[path]).manifests, "{path}");
        }
        for path in [
            "bench/src/lib.rs",
            "test-support/src/lib.rs",
            ".github/workflows/nightly.yml",
            ".github/workflows/weekly.yml",
            ".github/workflows/site.yml",
            "deny.toml",
            "docs/a.md",
        ] {
            assert!(!run(&[path]).manifests, "{path}");
        }
    }

    /// The advisories gate blocks on the dependency graph, its policy and its
    /// own apparatus, and on nothing else in the tree.
    #[test]
    fn the_advisory_selector_covers_the_graph_and_its_own_policy() {
        for path in [
            "Cargo.toml",
            "Cargo.lock",
            "crates/spate-object-store/Cargo.toml",
            "bench/Cargo.toml",
            "bench/pipeline/Cargo.toml",
            "fuzz/Cargo.toml",
            "test-support/Cargo.toml",
            "xtask/Cargo.toml",
            "deny.toml",
            ".github/workflows/policy.yml",
            ".github/workflows/ci.yml",
            ".github/actions/setup-rust/action.yml",
            "xtask/src/ci/classify.rs",
            "xtask/src/commands/deny.rs",
        ] {
            assert!(run(&[path]).advisories, "{path}");
        }
        for path in [
            "xtask/src/commands/lint.rs",
            "crates/spate-object-store/src/lib.rs",
            ".github/workflows/site.yml",
            ".github/workflows/release-checks.yml",
            "toolchains/nightly/rust-toolchain.toml",
            "docs/a.md",
        ] {
            assert!(!run(&[path]).advisories, "{path}");
        }
    }

    #[test]
    fn a_matrix_entry_is_escaped_rather_than_concatenated() {
        let out = run(&["crates/spate-json/src/lib.rs"]);
        let rendered = out.to_string();
        let line = rendered
            .lines()
            .find(|l| l.starts_with("bench-shards="))
            .unwrap();
        assert_eq!(
            line.lines().count(),
            1,
            "a multi-line value breaks $GITHUB_OUTPUT"
        );
        assert!(line.contains(r#""package":"spate-json""#));
    }
}
