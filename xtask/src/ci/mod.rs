//! The `ci-changes` entry point and the four modules it drives.

pub(crate) mod classify;
mod event;
pub(crate) mod graph;
pub(crate) mod outputs;
mod scope;

use std::path::{Path, PathBuf};

use event::Diff;
pub(crate) use scope::Scope;

use crate::checks::container_image;
use crate::repo_root;

/// Classifies the current event and writes the job selections to stdout and,
/// when the runner provides one, to `$GITHUB_OUTPUT`.
pub(crate) fn changes(args: &[String]) -> Result<(), String> {
    let root = repo_root()?;
    let graph = graph::Graph::load(&root)?;
    let lanes = extra_lanes(&root)?;
    let (ev, ctx) = event::from_environment();

    // An argument, so no exported variable can turn a real classification
    // into a synthetic one.
    let (ev, diff): (classify::Event, Box<dyn Diff>) = match args.first().map(String::as_str) {
        Some("--classify-paths") => {
            let file = args.get(1).ok_or("--classify-paths needs a file")?;
            let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
            // The list stands in for a diff, so it classifies as one whatever
            // event the environment names.
            (
                classify::Event::PullRequest,
                Box::new(event::PathList::from_nul_separated(&text)),
            )
        }
        Some(other) => return Err(format!("unknown option '{other}'")),
        None => (ev, Box::new(event::GitDiff::new(&root, ev))),
    };

    let (ev, paths, fell_back) = event::resolve(ev, diff.as_ref());
    if fell_back {
        println!("note: no usable diff; running everything.");
    }

    let mut out = classify::classify(&paths, ev, &ctx, &graph, &lanes);

    // Push mode force-runs every other job as the last line of defence, while
    // the packaging and floors gates select on their own diff.
    if std::env::var("EVENT_NAME").as_deref() == Ok("push") {
        match event::reach(diff.as_ref(), classify::is_manifest) {
            Some(reached) => {
                out.manifests = reached;
                out.advisories =
                    event::reach(diff.as_ref(), classify::is_advisory_input).unwrap_or(true);
            }
            None => {
                println!(
                    "note: no usable before..HEAD diff; the manifest and advisories gates fail closed."
                );
                out.manifests = true;
                out.advisories = true;
            }
        }
    }

    print!("{out}");
    if let Some(path) = output_file() {
        append_to(&path, &out.to_string()).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    Ok(())
}

/// The file a workflow reads its step outputs from, when the runner names one.
/// An unset or empty `GITHUB_OUTPUT` names none.
pub(crate) fn output_file() -> Option<PathBuf> {
    std::env::var_os("GITHUB_OUTPUT")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

/// Appends `text` to the step-output file at `path`, creating it when absent.
pub(crate) fn append_to(path: &Path, text: &str) -> std::io::Result<()> {
    use std::io::Write;

    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(text.as_bytes())
}

/// What a local run needs to cover for the changes since `base`, falling back
/// to everything when the diff cannot be read.
pub(crate) fn scope_since(root: &Path, base: &str) -> Result<Scope, String> {
    let git = event::GitDiff::new(root, classify::Event::PullRequest);
    let Some(paths) = git.since(base) else {
        return Ok(Scope::Full);
    };
    Ok(scope::scope(&paths, &graph::Graph::load(root)?))
}

/// The merge base of `base` and `HEAD`. `None` when `base` does not resolve or
/// shares no history with `HEAD`.
pub(crate) fn merge_base(root: &Path, base: &str) -> Option<String> {
    event::GitDiff::new(root, classify::Event::PullRequest).merge_base(base, "HEAD")
}

/// The ClickHouse server lanes, S3 store lanes and Kafka broker lanes needing
/// a job beyond the primary one, each S3 lane with its store's capabilities.
/// The lanes live in the repository's `ci/clickhouse/`, `ci/s3/` and
/// `ci/kafka/`, so adding or repointing one needs no edit here.
fn extra_lanes(root: &Path) -> Result<classify::ExtraLanes, String> {
    let clickhouse = container_image::extra_lanes(root, "clickhouse").map_err(|e| e.message)?;
    let s3 = container_image::extra_lanes(root, "s3")
        .map_err(|e| e.message)?
        .iter()
        .map(|lane| {
            container_image::lane_capabilities(root, "s3", lane)
                .map(|caps| outputs::StoreLane::new(lane, &caps))
                .map_err(|e| e.message)
        })
        .collect::<Result<_, _>>()?;
    let kafka = container_image::extra_lanes(root, "kafka")
        .map_err(|e| e.message)?
        .iter()
        .map(|lane| outputs::BrokerLane::new(lane))
        .collect();
    Ok(classify::ExtraLanes {
        clickhouse,
        s3,
        kafka,
    })
}

#[cfg(test)]
mod tests {
    /// Each extra S3 lane carries its own capabilities into its filter, and
    /// the extra ClickHouse and Kafka lanes come through beside them.
    #[test]
    fn extra_lanes_reads_each_s3_lane_with_its_capabilities() {
        use super::outputs::{BrokerLane, StoreLane};
        use crate::checks::container_image::Capability;
        use crate::checks::scratch::Scratch;

        let tmp = Scratch::new("spate-xtask-extra-lanes").unwrap();
        let root = tmp.dir();
        let pin = |service: &str, lane: &str, tag: &str| {
            let dir = root.join("ci").join(service).join(lane);
            std::fs::create_dir_all(&dir).unwrap();
            let digest = "a".repeat(64);
            std::fs::write(
                dir.join("Dockerfile"),
                format!("FROM vendor/{service}:{tag}@sha256:{digest}\n"),
            )
            .unwrap();
        };
        pin("clickhouse", "lts", "2");
        pin("clickhouse", "old", "1");
        std::fs::write(root.join("ci/clickhouse/PRIMARY"), "lts\n").unwrap();
        pin("s3", "main", "1");
        pin("s3", "notifying", "2");
        pin("s3", "plain", "3");
        std::fs::write(root.join("ci/s3/PRIMARY"), "main\n").unwrap();
        std::fs::write(root.join("ci/s3/notifying/CAPABILITIES"), "notifications\n").unwrap();
        pin("kafka", "first", "1");
        pin("kafka", "second", "2");
        std::fs::write(root.join("ci/kafka/PRIMARY"), "first\n").unwrap();

        let lanes = super::extra_lanes(root).unwrap();
        assert_eq!(lanes.clickhouse, ["old"]);
        assert_eq!(lanes.kafka, [BrokerLane::new("second")]);
        assert_eq!(
            lanes.s3,
            [
                StoreLane::new("notifying", &[Capability::Notifications]),
                StoreLane::new("plain", &[]),
            ]
        );
    }

    /// The `rgw` lane declares `notifications` and `throttling`, so its leg
    /// runs both suites. A missing or misspelt word in `CAPABILITIES` drops
    /// that suite from the leg and leaves it green.
    #[test]
    fn the_rgw_lane_runs_the_notification_and_throttling_suites() {
        use super::outputs::StoreLane;
        use crate::checks::container_image::Capability;

        let root = crate::repo_root().unwrap();
        let lanes = super::extra_lanes(&root).unwrap();
        assert!(
            lanes.s3.contains(&StoreLane::new(
                "rgw",
                &[Capability::Notifications, Capability::Throttling]
            )),
            "{:?}",
            lanes.s3
        );
    }

    /// The `redpanda` lane runs as a Kafka broker lane beside the primary
    /// `apache` one.
    #[test]
    fn the_redpanda_lane_runs_as_a_broker_lane() {
        use super::outputs::BrokerLane;

        let root = crate::repo_root().unwrap();
        let lanes = super::extra_lanes(&root).unwrap();
        assert_eq!(lanes.kafka, [BrokerLane::new("redpanda")]);
    }

    /// The `garage` lane declares no capability, so its leg leaves out the
    /// notification and throttling suites: Garage sends no bucket
    /// notifications and has no request limit.
    #[test]
    fn the_garage_lane_declares_no_capability() {
        use super::outputs::StoreLane;

        let root = crate::repo_root().unwrap();
        let lanes = super::extra_lanes(&root).unwrap();
        assert!(
            lanes.s3.contains(&StoreLane::new("garage", &[])),
            "{:?}",
            lanes.s3
        );
    }

    /// Each argument arm refuses what it does not define. The command line
    /// parser answers both shapes first, so neither refusal is reachable
    /// through the binary.
    #[test]
    fn an_argument_the_classifier_does_not_define_is_refused() {
        assert_eq!(
            super::changes(&["--classify-paths".to_owned()]),
            Err("--classify-paths needs a file".to_owned())
        );
        assert_eq!(
            super::changes(&["--paths".to_owned(), "list".to_owned()]),
            Err("unknown option '--paths'".to_owned())
        );
    }
}
