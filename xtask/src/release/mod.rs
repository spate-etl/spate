//! The release: the workspace version and the literals that carry it, and the
//! sequence that assembles, publishes and closes out a version.

#[cfg(test)]
mod fakes;
mod io;
mod milestone;
pub(crate) mod post;
mod sequence;
pub(crate) mod version;

use std::path::{Path, PathBuf};

use clap::Subcommand;

use crate::checks::changelog;
use crate::checks::scratch::{Scratch, unique_name};
use crate::run::{self, Error, Outcome, Step, Streams};
use io::{
    CratesIo, DryForge, DryGit, Gh, Git, Host, LocalWorkspace, ProcessGit, SBOM_SPEC, Workspace,
};
use version::Version;

#[derive(Subcommand)]
pub(crate) enum ReleaseCommand {
    /// The workspace version and the literals that carry it
    Version {
        #[command(subcommand)]
        cmd: version::VersionCommand,
    },
    /// Build the release commit and open the pull request
    Assemble {
        #[arg(long, value_name = "X.Y.Z")]
        version: String,
        /// Build the commit, and print the pushes and pull request changes
        /// instead of making them
        #[arg(long)]
        dry_run: bool,
    },
    /// Verify the release commit, select the pending crates and package them
    Prepare {
        /// Also generate the SBOMs, and print what a real run would do next
        #[arg(long)]
        dry_run: bool,
        /// The commit any already-published crate must have come from
        #[arg(long, env = "EXPECTED_SHA", value_name = "SHA")]
        expected_sha: Option<String>,
        /// Stage the packaged crates, their SBOMs and SHA256SUMS here
        #[arg(long, value_name = "DIR")]
        out: Option<PathBuf>,
    },
    /// Verify staged artifacts against their checksums and attestations
    VerifyArtifacts {
        /// The directory `prepare --out` staged, with the attestation bundles
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,
        /// The workflow that must have signed every attestation, as
        /// OWNER/REPO/.github/workflows/FILE
        #[arg(long, value_name = "WORKFLOW")]
        signer_workflow: Option<String>,
        /// The release commit every attestation must name
        #[arg(long, env = "EXPECTED_SHA", value_name = "SHA")]
        expected_sha: Option<String>,
    },
    /// Package and verify-build every publishable crate, as prepare does
    Package,
    /// Upload the crates the registry does not yet hold, with CARGO_REGISTRY_TOKEN
    Upload {
        /// The staged artifacts; every crate uploaded must be among them
        #[arg(long, value_name = "DIR")]
        artifacts: PathBuf,
    },
    /// Verify the registry, then tag, release and deploy the docs
    Finish {
        #[arg(long, env = "VERSION", value_name = "X.Y.Z")]
        version: Option<String>,
        /// The release commit
        #[arg(long, env = "EXPECTED_SHA", value_name = "SHA")]
        expected_sha: Option<String>,
        /// The staged artifacts and their attestation bundles
        #[arg(long, value_name = "DIR")]
        artifacts: PathBuf,
    },
    /// Judge a published release from the registry, the attestations and GitHub
    Verify {
        #[arg(value_name = "X.Y.Z")]
        version: String,
        /// The repository, as OWNER/NAME
        #[arg(long, env = "GITHUB_REPOSITORY", default_value = "spate-etl/spate")]
        repo: String,
    },
    /// After `finish`: put what the release shipped on its milestone, move or
    /// return its open issues, and close it
    Milestone {
        #[arg(value_name = "X.Y.Z")]
        version: String,
        /// Make the changes, which are otherwise only printed
        #[arg(long)]
        apply: bool,
    },
    /// The whole release in a throwaway worktree, nothing pushed or uploaded
    DryRun {
        #[arg(long, value_name = "X.Y.Z")]
        version: String,
        /// Keep the worktree after a successful run
        #[arg(long)]
        keep: bool,
        #[command(flatten)]
        stand_ins: StandIns,
    },
}

/// What a rehearsal commits in its worktree before `assemble`, standing in for
/// what the maintainer commits by hand before a real release.
#[derive(clap::Args, Clone, Copy, Default)]
pub(crate) struct StandIns {
    /// When the version is a minor with no post yet, commit a draft
    /// stand-in post in the worktree first
    #[arg(long)]
    stand_in_post: bool,
    /// When the release would have nothing in it, commit a stand-in changelog
    /// fragment in the worktree first
    #[arg(long)]
    stand_in_fragment: bool,
}

pub(crate) fn dispatch(root: &Path, explain: bool, cmd: ReleaseCommand) -> Outcome {
    if let ReleaseCommand::Version { cmd } = &cmd {
        return version::dispatch(root, explain, cmd);
    }
    if explain {
        println!("{}", describe(&cmd));
        return Ok(());
    }

    // `verify` reads the named repository; every other step reads the checkout's.
    let verified_repo = match &cmd {
        ReleaseCommand::Verify { repo, .. } => Some(repo.clone()),
        _ => None,
    };
    let git = ProcessGit {
        root,
        remote: remote(verified_repo.as_deref()),
    };
    let forge = Gh {
        root,
        repo: verified_repo.as_deref(),
    };
    let registry = CratesIo { root };
    let workspace = LocalWorkspace { root };
    let pause = |d| std::thread::sleep(d);
    let host = Host {
        git: &git,
        forge: &forge,
        registry: &registry,
        workspace: &workspace,
        pause: &pause,
    };

    match cmd {
        ReleaseCommand::Version { .. } => Ok(()),
        ReleaseCommand::Assemble { version, dry_run } => {
            if !dry_run {
                require_env(&["GH_TOKEN", "GITHUB_REPOSITORY"], "assemble")?;
            }
            preflight(root, false)?;
            if dry_run {
                // The release commit is real even in a rehearsal, so it is made
                // only on a detached head, as `dry-run`'s worktree has.
                if !head_is_detached(root)? {
                    return Err(Error::msg(
                        "assemble --dry-run commits the release, so it runs on a detached head;\n  \
                         use `cargo xtask release dry-run`, which makes one in a throwaway worktree",
                    ));
                }
                let strict = strict_listing(std::env::var("GH_REPO").ok().as_deref());
                let (git, forge) = (DryGit(&git), DryForge(&forge, strict));
                sequence::assemble(
                    &Host {
                        git: &git,
                        forge: &forge,
                        ..host
                    },
                    &version,
                )?;
                println!("release: dry run; nothing was pushed and no pull request was changed.");
                Ok(())
            } else {
                sequence::assemble(&host, &version)
            }
        }
        ReleaseCommand::Prepare {
            dry_run,
            expected_sha,
            out,
        } => {
            if dry_run || out.is_some() {
                preflight_sbom(root, SBOM_SPEC)?;
            }
            let expected = expected_sha.filter(|s| !s.is_empty());
            let prepared = sequence::prepare(&host, expected.as_deref())?;
            sequence::write_outputs(&prepared)?;
            match (&out, dry_run) {
                (Some(dir), _) => sequence::stage(&host, &prepared, dir)?,
                (None, true) => {
                    let scratch = Scratch::new("spate-release-stage")?;
                    sequence::stage(&host, &prepared, scratch.dir())?;
                }
                (None, false) => {}
            }
            if dry_run {
                sequence::print_next(&prepared);
            }
            Ok(())
        }
        ReleaseCommand::VerifyArtifacts {
            dir,
            signer_workflow,
            expected_sha,
        } => {
            let expected = expected_sha
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::msg("verify-artifacts needs EXPECTED_SHA"))?;
            require_gh(root, GH_EXACT_SIGNER)?;
            let signer = match signer_workflow.filter(|s| !s.is_empty()) {
                Some(s) => s,
                None => format!(
                    "{}/.github/workflows/release-build.yml",
                    std::env::var("GITHUB_REPOSITORY")
                        .unwrap_or_else(|_| "spate-etl/spate".to_owned())
                ),
            };
            sequence::verify_artifacts(&host, &dir, &signer, &expected)
        }
        ReleaseCommand::Package => workspace.package(&[]),
        ReleaseCommand::Upload { artifacts } => {
            let token = std::env::var("CARGO_REGISTRY_TOKEN").is_ok_and(|t| !t.is_empty());
            sequence::upload(&host, token, &artifacts)
        }
        ReleaseCommand::Finish {
            version,
            expected_sha,
            artifacts,
        } => {
            let version = version
                .filter(|v| !v.is_empty())
                .ok_or_else(|| Error::msg("finish needs VERSION"))?;
            let version = Version::parse(&version)
                .ok_or_else(|| Error::msg(format!("'{version}' is not X.Y.Z")))?;
            let expected_sha = expected_sha
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::msg("finish needs EXPECTED_SHA"))?;
            require_env(
                &["GH_TOKEN", "DISPATCH_TOKEN", "GITHUB_REPOSITORY"],
                "finish",
            )?;
            require_gh(root, GH_EXACT_SIGNER)?;
            let repo = std::env::var("GITHUB_REPOSITORY").unwrap_or_default();
            sequence::finish(&host, version, &expected_sha, &artifacts, &repo)
        }
        ReleaseCommand::Verify { version, repo } => {
            let version = Version::parse(&version)
                .ok_or_else(|| Error::msg(format!("'{version}' is not X.Y.Z")))?;
            require_gh(root, GH_EXACT_SIGNER)?;
            sequence::verify(&host, version, &repo)
        }
        ReleaseCommand::Milestone { version, apply } => {
            let version = Version::parse(&version)
                .ok_or_else(|| Error::msg(format!("'{version}' is not X.Y.Z")))?;
            require_tools(&["gh"], run::on_path)?;
            milestone::run(&host, version, apply)
        }
        ReleaseCommand::DryRun {
            version,
            keep,
            stand_ins,
        } => dry_run(root, &version, keep, stand_ins),
    }
}

/// The git remote tags are read from: `repo` on GitHub, or the checkout's
/// `origin`.
fn remote(repo: Option<&str>) -> String {
    repo.map_or_else(
        || "origin".to_owned(),
        |r| format!("https://github.com/{r}.git"),
    )
}

/// Whether a refused pull request or `security` issue listing fails a dry
/// run. With `GH_REPO` naming the repository, gh does not read the clone's
/// remotes, so a refusal is a real error.
fn strict_listing(gh_repo: Option<&str>) -> bool {
    gh_repo.is_some_and(|r| !r.is_empty())
}

fn head_is_detached(root: &Path) -> Result<bool, Error> {
    let attached = run::complete(
        root,
        &Step::new("git", ["symbolic-ref", "-q", "HEAD"]),
        Streams::Discard,
    )?;
    Ok(attached.code != 0)
}

/// Fails naming the first of `keys` that is unset or empty.
fn require_env(keys: &[&str], step: &str) -> Outcome {
    match keys
        .iter()
        .find(|k| std::env::var(k).unwrap_or_default().is_empty())
    {
        Some(key) => Err(Error::msg(format!("{step} needs {key}"))),
        None => Ok(()),
    }
}

fn describe(cmd: &ReleaseCommand) -> &'static str {
    match cmd {
        ReleaseCommand::Version { .. } => "",
        ReleaseCommand::Assemble { .. } => {
            "(guards, generates the release commit, and opens or refreshes its pull request)"
        }
        ReleaseCommand::Prepare { .. } => {
            "(verifies the release commit against the registry, then packages the pending crates)"
        }
        ReleaseCommand::VerifyArtifacts { .. } => {
            "(checks SHA256SUMS, then gh attestation verify on each staged artifact)"
        }
        ReleaseCommand::Package => {
            "cargo package --workspace --locked --exclude <each unpublished member>"
        }
        ReleaseCommand::Upload { .. } => {
            "cargo publish --workspace --locked --no-verify --exclude <each crate already published>"
        }
        ReleaseCommand::Finish { .. } => {
            "(verifies the registry, tags, opens the GitHub release with its assets, deploys the docs)"
        }
        ReleaseCommand::Verify { .. } => {
            "(checks the tag, the registry, every attestation and the GitHub release)"
        }
        ReleaseCommand::Milestone { .. } => {
            "(stamps what the release shipped on its milestone, moves or returns its open issues, closes it)"
        }
        ReleaseCommand::DryRun { .. } => {
            "(runs assemble --dry-run and prepare --dry-run in a throwaway worktree)"
        }
    }
}

/// The first `gh` whose `--signer-workflow` matches the whole workflow path
/// rather than a prefix of it.
const GH_EXACT_SIGNER: (u64, u64, u64) = (2, 102, 0);

/// Fails unless the `gh` on the path is at least `min`.
fn require_gh(root: &Path, min: (u64, u64, u64)) -> Outcome {
    let out = run::capture(root, &Step::new("gh", ["--version"]))?;
    let found = gh_version(&out)
        .ok_or_else(|| Error::msg(format!("cannot read a version from `gh --version`: {out}")))?;
    if !gh_at_least(found, min) {
        return Err(Error::msg(format!(
            "gh {}.{}.{} matches --signer-workflow as a prefix; {}.{}.{} or later is required",
            found.0, found.1, found.2, min.0, min.1, min.2
        )));
    }
    Ok(())
}

fn gh_at_least(found: (u64, u64, u64), min: (u64, u64, u64)) -> bool {
    found >= min
}

/// The version on the first line of `gh --version`, `gh version X.Y.Z (date)`.
fn gh_version(out: &str) -> Option<(u64, u64, u64)> {
    let word = out.lines().next()?.split_whitespace().nth(2)?;
    let mut parts = word.split('.').map(|p| p.parse::<u64>().ok());
    Some((parts.next()??, parts.next()??, parts.next()??))
}

/// Fails naming each of `tools` that `on_path` does not find.
fn require_tools(tools: &[&str], on_path: impl Fn(&str) -> bool) -> Outcome {
    let missing: Vec<&str> = tools.iter().copied().filter(|t| !on_path(t)).collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(Error::msg(format!(
        "missing tool(s): {}",
        missing.join(" ")
    )))
}

/// Names whatever a local release run is missing before any step starts.
fn preflight(root: &Path, sbom: bool) -> Outcome {
    require_tools(&["gh", "curl"], run::on_path)?;
    // The changelog assembly resolves pull-request numbers through the API;
    // unauthenticated, every derived reference degrades.
    let authenticated = std::env::var("GH_TOKEN").is_ok_and(|t| !t.is_empty())
        || run::complete(root, &Step::new("gh", ["auth", "status"]), Streams::Discard)?.code == 0;
    if !authenticated {
        return Err(Error::msg("gh is not authenticated and GH_TOKEN is unset"));
    }
    run::require(
        root,
        false,
        &Step::new("cargo", ["about", "--version"]),
        "cargo-about (cargo install cargo-about --locked --features cli)",
    )?;
    if sbom {
        preflight_sbom(root, SBOM_SPEC)?;
    }
    Ok(())
}

/// Fails unless the installed `cargo-cyclonedx` can write CycloneDX `spec`.
/// The tool parses `--spec-version` before it answers `--version`.
fn preflight_sbom(root: &Path, spec: &str) -> Outcome {
    run::require(
        root,
        false,
        &Step::new("cargo", ["cyclonedx", "--spec-version", spec, "--version"]),
        &format!(
            "a cargo-cyclonedx that writes CycloneDX {spec} \
             (cargo install cargo-cyclonedx --locked)"
        ),
    )
}

/// Runs `assemble --dry-run` and `prepare --dry-run` in a detached worktree of
/// `HEAD`, after [`stage_stand_ins`] in the worktree. The worktree is removed
/// after a successful run unless `keep` is set, and kept after a failure.
fn dry_run(root: &Path, version: &str, keep: bool, stand_ins: StandIns) -> Outcome {
    preflight(root, true)?;
    // The worktree is made from HEAD, so uncommitted work would be silently
    // left out of the rehearsal.
    if !run::capture(root, &Step::new("git", ["status", "--porcelain"]))?.is_empty() {
        return Err(Error::msg(
            "the working tree is not clean; a release is assembled from committed state only",
        ));
    }
    let parent = std::env::temp_dir().join(unique_name("spate-release-dry-run"));
    let tree = parent.join(format!("v{version}"));
    std::fs::create_dir_all(&parent)
        .map_err(|e| Error::msg(format!("{}: {e}", parent.display())))?;
    let tree_arg = tree.to_string_lossy().into_owned();
    run::quiet(
        root,
        false,
        &Step::new("git", ["worktree", "add", "--detach", &tree_arg, "HEAD"]),
    )?;
    println!("release: dry run in {tree_arg}");
    // The `xtask` binary bakes in its checkout's path, so the worktree's build
    // must not land in a target directory the main checkout shares.
    let target = tree.join("target").to_string_lossy().into_owned();

    let outcome = stage_stand_ins(&tree, version, stand_ins)
        .and_then(|()| {
            run::run(
                root,
                false,
                &Step::new(
                    "cargo",
                    [
                        "xtask",
                        "release",
                        "assemble",
                        "--version",
                        version,
                        "--dry-run",
                    ],
                )
                .env("CARGO_TARGET_DIR", target.clone())
                .dir(&tree_arg),
            )
        })
        .and_then(|()| {
            run::run(
                root,
                false,
                &Step::new("cargo", ["xtask", "release", "prepare", "--dry-run"])
                    .env("EXPECTED_SHA", "")
                    .env("CARGO_TARGET_DIR", target)
                    .dir(&tree_arg),
            )
        });

    let remove = format!(
        "git worktree remove --force {tree_arg} && rm -rf {}",
        parent.display()
    );
    let removed = outcome.is_ok()
        && !keep
        && run::quiet(
            root,
            false,
            &Step::new("git", ["worktree", "remove", "--force", &tree_arg]),
        )
        .is_ok();
    if removed {
        drop(std::fs::remove_dir_all(&parent));
        println!("\nrelease: dry run complete; the worktree is removed.");
    } else {
        println!(
            "\nrelease: the worktree is at:\n  {tree_arg}\n\
             Inspect it with:\n  git -C {tree_arg} log --stat -1\n\
             Remove it with:\n  {remove}"
        );
    }
    outcome
}

/// The file a rehearsal's stand-in post is written to, under [`post::BLOG`].
const STAND_IN: &str = "rehearsal-stand-in.md";

/// The draft post a rehearsal of `version` needs, or `None` when `version` is
/// a patch or a post under `blog` already carries its slug. The search is the
/// one `post::required` makes, so the two agree on whether a post exists.
fn stand_in_post(blog: &Path, version: Version) -> Result<Option<String>, Error> {
    let Some(slug) = version.post_slug() else {
        return Ok(None);
    };
    if !post::posts_with_slug(blog, &slug)?.is_empty() {
        return Ok(None);
    }
    Ok(Some(format!(
        "---\ntitle: Release rehearsal stand-in\ndescription: \"A rehearsal's stand-in for the \
         release post, committed to a throwaway worktree.\"\nslug: {slug}\ndraft: true\n---\n"
    )))
}

/// Commits [`stand_in_post`]'s post in the checkout at `tree` as the release
/// identity, or leaves the checkout as it is when `version` needs none. The
/// commit stays in the throwaway worktree and is never pushed.
fn commit_stand_in_post(tree: &Path, version: &str) -> Outcome {
    let parsed =
        Version::parse(version).ok_or_else(|| Error::msg(format!("'{version}' is not X.Y.Z")))?;
    let Some(text) = stand_in_post(&tree.join(post::BLOG), parsed)? else {
        return Ok(());
    };
    let path = tree.join(post::BLOG).join(STAND_IN);
    std::fs::write(&path, text).map_err(|e| Error::msg(format!("{}: {e}", path.display())))?;
    let relative = format!("{}/{STAND_IN}", post::BLOG);
    run::quiet(tree, false, &Step::new("git", ["add", "--", &relative]))?;
    let git = ProcessGit {
        root: tree,
        remote: remote(None),
    };
    git.commit_all(
        &format!("website: stand in for the {parsed} release post"),
        "A rehearsal commit, never pushed. A minor release needs its post committed first.",
    )
}

/// The file a rehearsal's stand-in fragment is written to, under
/// [`changelog::FRAGMENTS`].
pub(crate) const STAND_IN_FRAGMENT: &str = "rehearsal-stand-in.changed.md";

/// The entry the stand-in fragment carries. The assembly refuses a fragment
/// with no prose.
pub(crate) const STAND_IN_ENTRY: &str =
    "**Release rehearsal stand-in**\n\nA rehearsal commit, never pushed.\n";

/// The fragment a rehearsal needs, or `None` when the tree at `root` has
/// something to release. [`changelog::nothing_to_release`] answers, so a
/// stand-in is written exactly where [`changelog::build`] would refuse.
///
/// # Errors
///
/// When `changelog.d/` cannot be read, or the tag lookup or the requirement
/// comparison fails.
fn stand_in_fragment(root: &Path) -> Result<Option<&'static str>, Error> {
    if !changelog::nothing_to_release(root)? {
        return Ok(None);
    }
    Ok(Some(STAND_IN_ENTRY))
}

/// Commits [`stand_in_fragment`]'s fragment in the checkout at `tree`, or
/// leaves the checkout as it is when it has something to release. The commit
/// stays in the throwaway worktree and is never pushed.
fn commit_stand_in_fragment(tree: &Path) -> Outcome {
    let Some(text) = stand_in_fragment(tree)? else {
        return Ok(());
    };
    let relative = format!("{}/{STAND_IN_FRAGMENT}", changelog::FRAGMENTS);
    let path = tree.join(&relative);
    std::fs::write(&path, text).map_err(|e| Error::msg(format!("{}: {e}", path.display())))?;
    run::quiet(tree, false, &Step::new("git", ["add", "--", &relative]))?;
    let git = ProcessGit {
        root: tree,
        remote: remote(None),
    };
    git.commit_all(
        "ci: stand in for the release's changelog fragments",
        "A rehearsal commit, never pushed. A release with nothing in it refuses to assemble.",
    )
}

/// Commits the stand-ins `stand_ins` asks for in the checkout at `tree`, the
/// post before the fragment.
fn stage_stand_ins(tree: &Path, version: &str, stand_ins: StandIns) -> Outcome {
    if stand_ins.stand_in_post {
        commit_stand_in_post(tree, version)?;
    }
    if stand_ins.stand_in_fragment {
        commit_stand_in_fragment(tree)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checks::scratch::Scratch;

    /// `verify --repo` reads tags from that repository on GitHub; every other
    /// step reads the checkout's `origin`.
    #[test]
    fn a_named_repository_is_read_over_https() {
        assert_eq!(
            remote(Some("spate-etl/spate")),
            "https://github.com/spate-etl/spate.git"
        );
        assert_eq!(remote(None), "origin");
    }

    /// Only a non-empty `GH_REPO` makes a refused listing fail a rehearsal.
    #[test]
    fn only_a_named_repository_makes_the_listing_strict() {
        assert!(!strict_listing(None));
        assert!(!strict_listing(Some("")));
        assert!(strict_listing(Some("spate-etl/spate")));
    }

    fn git(root: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .current_dir(root)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    fn post(blog: &Path, name: &str, slug: &str) {
        std::fs::write(
            blog.join(name),
            format!("---\ntitle: t\nslug: {slug}\ndraft: true\n---\n"),
        )
        .unwrap();
    }

    /// A stand-in is written only for a minor that has no post, and the post it
    /// writes is the one `post::required` then finds. A slug line with a YAML
    /// comment counts as a post.
    #[test]
    fn a_stand_in_post_is_written_only_for_a_minor_without_one() {
        let scratch = Scratch::new("spate-xtask-stand-in").unwrap();
        let blog = scratch.dir();
        post(blog, "a.md", "releases/0.4 # the minor post");

        assert_eq!(stand_in_post(blog, v("0.4.0")).unwrap(), None);
        assert_eq!(stand_in_post(blog, v("0.5.1")).unwrap(), None);
        let text = stand_in_post(blog, v("0.5.0")).unwrap().unwrap();
        std::fs::write(blog.join(STAND_IN), text).unwrap();
        assert_eq!(
            post::required(blog, v("0.5.0")).unwrap(),
            Some(blog.join(STAND_IN))
        );
        assert_eq!(stand_in_post(blog, v("0.5.0")).unwrap(), None);
        assert!(stand_in_post(&blog.join("missing"), v("0.5.0")).is_err());
    }

    fn v(s: &str) -> Version {
        Version::parse(s).unwrap()
    }

    fn head(root: &Path, format: &str) -> String {
        run::capture(root, &Step::new("git", ["log", "-1", format]))
            .unwrap()
            .trim_end()
            .to_owned()
    }

    /// The stand-in is committed as the release identity and leaves a clean
    /// tree; a patch, or a minor whose post exists, commits nothing.
    #[test]
    fn a_rehearsal_commits_its_stand_in_post_as_the_release_identity() {
        let scratch = Scratch::new("spate-xtask-stand-in-commit").unwrap();
        let root = scratch.dir();
        let blog = root.join(post::BLOG);
        std::fs::create_dir_all(&blog).unwrap();
        post(&blog, "a.md", "releases/0.3");
        git(root, &["init", "-q"]);
        git(root, &["add", "."]);
        git(root, &["commit", "-q", "-m", "base"]);
        let base = head(root, "--format=%H");

        commit_stand_in_post(root, "0.4.1").unwrap();
        commit_stand_in_post(root, "0.3.0").unwrap();
        assert_eq!(head(root, "--format=%H"), base);
        assert!(commit_stand_in_post(root, "0.4").is_err());
        assert!(
            commit_stand_in_post(&blog, "0.4.0").is_err(),
            "no blog under it"
        );

        commit_stand_in_post(root, "0.4.0").unwrap();
        assert_eq!(
            head(root, "--format=%s"),
            "website: stand in for the 0.4.0 release post"
        );
        assert_eq!(head(root, "--format=%an <%ae>"), BOT);
        assert_eq!(
            head(root, "--format=%P"),
            base,
            "one commit on top of the base"
        );
        assert!(
            run::capture(root, &Step::new("git", ["status", "--porcelain"]))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            post::required(&blog, v("0.4.0")).unwrap(),
            Some(blog.join(STAND_IN))
        );
    }

    const BOT: &str = "spate-release[bot] <spate-release[bot]@users.noreply.github.com>";

    /// A stand-in fragment is written only while `changelog.d/` holds no
    /// fragment, and a README there is not one. Regression for #1640.
    #[test]
    fn a_stand_in_fragment_is_written_only_when_none_is_present() {
        let scratch = Scratch::new("spate-xtask-stand-in-fragment").unwrap();
        let root = scratch.dir();
        git(root, &["init", "-q"]);
        assert!(stand_in_fragment(root).is_err(), "no changelog.d/");

        let dir = root.join(changelog::FRAGMENTS);
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(stand_in_fragment(root).unwrap(), Some(STAND_IN_ENTRY));
        std::fs::write(dir.join("README.md"), "# Changelog fragments\n").unwrap();
        assert_eq!(stand_in_fragment(root).unwrap(), Some(STAND_IN_ENTRY));

        std::fs::write(dir.join(STAND_IN_FRAGMENT), STAND_IN_ENTRY).unwrap();
        assert_eq!(stand_in_fragment(root).unwrap(), None);
        std::fs::remove_file(dir.join(STAND_IN_FRAGMENT)).unwrap();
        std::fs::write(dir.join("x.fixed.md"), "A fix.\n").unwrap();
        assert_eq!(stand_in_fragment(root).unwrap(), None);
    }

    /// The stand-in fragment is committed as the release identity, leaves a
    /// clean tree, and is what the assembly then reads; a tree holding a
    /// fragment commits nothing. Regression for #1640.
    #[test]
    fn a_rehearsal_commits_its_stand_in_fragment_as_the_release_identity() {
        let scratch = Scratch::new("spate-xtask-stand-in-fragment-commit").unwrap();
        let root = scratch.dir();
        let dir = root.join(changelog::FRAGMENTS);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("README.md"), "# Changelog fragments\n").unwrap();
        git(root, &["init", "-q"]);
        git(root, &["add", "."]);
        git(root, &["commit", "-q", "-m", "base"]);
        let base = head(root, "--format=%H");

        commit_stand_in_fragment(root).unwrap();
        assert_eq!(
            head(root, "--format=%s"),
            "ci: stand in for the release's changelog fragments"
        );
        assert_eq!(head(root, "--format=%an <%ae>"), BOT);
        assert_eq!(
            head(root, "--format=%P"),
            base,
            "one commit on top of the base"
        );
        assert!(
            run::capture(root, &Step::new("git", ["status", "--porcelain"]))
                .unwrap()
                .is_empty()
        );
        assert!(!changelog::nothing_to_release(root).unwrap());

        let stood_in = head(root, "--format=%H");
        commit_stand_in_fragment(root).unwrap();
        assert_eq!(
            head(root, "--format=%H"),
            stood_in,
            "nothing to stand in for"
        );
        assert!(
            commit_stand_in_fragment(&dir).is_err(),
            "no changelog.d/ under it"
        );
    }

    /// Each flag commits its own stand-in and nothing else, the post before the
    /// fragment.
    #[test]
    fn each_stand_in_flag_commits_only_its_own_stand_in() {
        let scratch = Scratch::new("spate-xtask-stage-stand-ins").unwrap();
        let root = scratch.dir();
        let blog = root.join(post::BLOG);
        std::fs::create_dir_all(&blog).unwrap();
        post(&blog, "a.md", "releases/0.3");
        let dir = root.join(changelog::FRAGMENTS);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("README.md"), "# Changelog fragments\n").unwrap();
        git(root, &["init", "-q"]);
        git(root, &["add", "."]);
        git(root, &["commit", "-q", "-m", "base"]);
        let base = head(root, "--format=%H");
        let subjects = |root: &Path| {
            run::capture(
                root,
                &Step::new("git", ["log", "--format=%s", &format!("{base}..HEAD")]),
            )
            .unwrap()
        };

        stage_stand_ins(root, "0.4.0", StandIns::default()).unwrap();
        assert_eq!(head(root, "--format=%H"), base);

        let fragment_only = StandIns {
            stand_in_fragment: true,
            ..StandIns::default()
        };
        stage_stand_ins(root, "0.4.0", fragment_only).unwrap();
        assert_eq!(
            subjects(root),
            "ci: stand in for the release's changelog fragments\n"
        );

        let post_only = StandIns {
            stand_in_post: true,
            ..StandIns::default()
        };
        stage_stand_ins(root, "0.4.0", post_only).unwrap();
        assert_eq!(
            subjects(root),
            "website: stand in for the 0.4.0 release post\n\
             ci: stand in for the release's changelog fragments\n"
        );
    }

    /// A checked-out branch is an attached head, and `checkout --detach` is not.
    #[test]
    fn a_branch_checkout_is_not_a_detached_head() {
        let scratch = Scratch::new("spate-xtask-detached").unwrap();
        let root = scratch.dir();
        git(root, &["init", "-q"]);
        git(root, &["commit", "-q", "--allow-empty", "-m", "x"]);
        assert!(!head_is_detached(root).unwrap());
        git(root, &["checkout", "-q", "--detach"]);
        assert!(head_is_detached(root).unwrap());
    }

    /// Every missing tool is named; with none missing, nothing is refused.
    #[test]
    fn each_missing_tool_is_named() {
        assert!(require_tools(&["gh", "curl"], |_| true).is_ok());
        let err = require_tools(&["gh", "curl"], |t| t == "curl").unwrap_err();
        assert_eq!(err.message, "missing tool(s): gh");
        let err = require_tools(&["gh", "curl"], |_| false).unwrap_err();
        assert_eq!(err.message, "missing tool(s): gh curl");
    }

    /// `--explain` says what the milestone step does.
    #[test]
    fn the_milestone_step_explains_itself() {
        let cmd = ReleaseCommand::Milestone {
            version: "0.4.0".to_owned(),
            apply: false,
        };
        assert!(describe(&cmd).contains("milestone"), "{}", describe(&cmd));
    }

    /// `release milestone` only prints its changes until `--apply` is given.
    #[test]
    fn the_milestone_step_applies_only_when_asked() {
        use clap::Parser;
        let apply = |argv: &[&str]| match crate::Cli::try_parse_from(argv).unwrap().command {
            crate::commands::Command::Release {
                cmd: ReleaseCommand::Milestone { version, apply },
            } => (version, apply),
            _ => panic!("not the milestone step"),
        };
        assert_eq!(
            apply(&["cargo xtask", "release", "milestone", "0.4.0"]),
            ("0.4.0".to_owned(), false)
        );
        assert_eq!(
            apply(&["cargo xtask", "release", "milestone", "0.4.0", "--apply"]),
            ("0.4.0".to_owned(), true)
        );
    }

    /// No `cargo-cyclonedx` writes CycloneDX 0.0, so the probe fails with the
    /// tool installed and without it.
    #[test]
    fn a_cyclonedx_version_the_tool_cannot_write_is_refused() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let err = preflight_sbom(root, "0.0").unwrap_err();
        assert_eq!(
            err.message,
            "needs a cargo-cyclonedx that writes CycloneDX 0.0 \
             (cargo install cargo-cyclonedx --locked)"
        );
    }

    /// The version is the third word of `gh --version`'s first line.
    #[test]
    fn the_gh_version_is_read_from_its_banner() {
        assert_eq!(
            gh_version(
                "gh version 2.102.0 (2026-09-29)\nhttps://github.com/cli/cli/releases/tag/v2.102.0\n"
            ),
            Some((2, 102, 0))
        );
        assert!(gh_version("gh version 2.89.0 (2026-03-01)").unwrap() < (2, 102, 0));
        assert_eq!(gh_version("garbage"), None);
    }

    /// 2.102.0 is the first `gh` accepted for verification.
    #[test]
    fn gh_from_2_102_0_matches_the_signer_exactly() {
        assert!(gh_at_least((2, 102, 0), GH_EXACT_SIGNER));
        assert!(gh_at_least((3, 0, 0), GH_EXACT_SIGNER));
        assert!(!gh_at_least((2, 101, 9), GH_EXACT_SIGNER));
    }
}
