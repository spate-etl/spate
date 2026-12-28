//! Running a leg, and running two of them against each other.
//!
//! # Two axes, one comparison
//!
//! Two legs can differ in the tree they were built from or in the features they
//! were built with, and both are worth measuring. [`ab`] takes
//! the first, checking the reference out into a worktree; [`arms`] takes the
//! second, building one tree twice into two directories. Everything after "both
//! legs exist" is `two_legs`, so the properties below hold on both axes.
//!
//! # The order things happen in, and why
//!
//! 1. **Resolve the reference**, on the commit axis. A mistyped one costs
//!    nothing if it is caught here, and ten minutes of building if it is not.
//! 2. **Keep the targets both trees declare.** A target on one side only is
//!    reported as not comparable and not built. Built, it could turn on a
//!    feature in a package the shared targets link, on that leg alone.
//! 3. **Build both legs, completely, before measuring anything.** A build
//!    interleaved with measurement would put a compile on one leg's replicate
//!    and not the other's, and the machine is never quieter than while it is
//!    not compiling.
//! 4. **Leave out the targets whose features differ**, on the commit axis. The
//!    two legs compiled different code for a package such a target links. When
//!    every target differs the run is refused.
//! 5. **List both legs and intersect.** A case that exists on one side only is
//!    reported as not comparable rather than silently skipped.
//! 6. **Calibrate once, on the base leg, and pin the count for both.** A
//!    self-calibrating head leg would answer a slowdown by running fewer
//!    iterations, which hides it, and would make the resident-set and
//!    allocation totals incomparable, since those are per-region rather than
//!    per-iteration.
//! 7. **Prime each (leg, case) once and mark the record `priming: true`.** The
//!    first execution of a freshly written binary pays for page faults and, on
//!    macOS, a first-run security scan. Unprimed, that cost lands entirely on
//!    whichever leg happens to run replicate 0 first.
//! 8. **Interleave, flipping the leg order on replicate parity.** Replicate *k*
//!    of both legs runs adjacent in time, so whatever the machine was doing at
//!    that moment is common to the pair and cancels when the pair is
//!    differenced. Flipping the order stops a systematic "second one is
//!    warmer" effect accruing to one leg.
//!
//! # Where the run puts things
//!
//! Legs, worktrees and every build directory a run of its own makes live under
//! `$TMPDIR/spate-bench`, or under `SPATE_BENCH_CACHE` when that is set, never
//! inside the repository, where cargo and git would both find them. The worktree
//! is removed when a run ends; the legs and the target directories are kept, and
//! nothing prunes either.
//!
//! A target directory is keyed by what makes its build distinct: the
//! reference's commit for an [`ab`] base, the feature flags for either
//! [`arms`] arm. A second run of the same pair reuses the compiled
//! dependencies. `ab`'s base recompiles the workspace's own crates either way,
//! since the worktree is recreated; `arms` recompiles only what its features
//! changed. They are caches in the ordinary sense: `rm -rf` costs a rebuild and
//! nothing else.
//!
//! Because a leg is a directory of self-describing records, a run that took
//! twenty minutes can be re-rendered as Markdown, or as JSON for a script,
//! without repeating it. Both leg paths are printed when a run finishes, and a
//! leg carries which axis produced it, so a re-render applies the rule the run
//! was measured under.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use crate::cargo::{self, BenchTarget, Built, Discovery, Selection};
use crate::compare::{
    Cause, Comparison, Leg, LegFeatures, LinkedFeatures, NotComparable, guard_fingerprints,
    linked_features, load_leg,
};
pub use crate::fingerprint::{Axis, BASE_LEG, HEAD_LEG};
use crate::fingerprint::{BuildFingerprint, FIELD_FEATURES};
use crate::note;
use crate::protocol::Listing;
use crate::record::{CaseId, Record};
use crate::runner::{Measurement, Runner, slow_period};
use crate::worktree::{self, Worktree};

/// What one leg is asked to measure.
#[derive(Debug, Clone)]
pub struct Plan {
    /// Which tree to build.
    pub dir: PathBuf,
    /// Where to put its build artifacts.
    pub target_dir: PathBuf,
    /// Where to write its records.
    pub out: PathBuf,
    /// `base`, `head`, or a name a bare `run` was given.
    pub leg: String,
    /// Packages whose targets to build and measure.
    ///
    /// Applied to discovery before the build, where `filter` is applied to the
    /// case list after it.
    pub selection: Selection,
    /// Substring a case id must contain, if any.
    pub filter: Option<String>,
    /// Corpus seed, identical across legs and replicates.
    pub seed: u64,
    /// How many measured replicates per case.
    ///
    /// A comparison needs an even count, since the two legs alternate which one
    /// goes first; [`ab`] and [`arms`] refuse an odd one before they build.
    pub replicates: u32,
    /// How long a calibrated region should take.
    pub target_ms: u64,
    /// Unmeasured warm-up before each region.
    pub warmup_ms: u64,
    /// Feature flags, forwarded verbatim to cargo.
    ///
    /// The one field an `arms` run deliberately differs on between the two
    /// plans; every other mode passes the same value to both.
    pub feature_args: Vec<String>,
    /// What the comparison this leg belongs to varies.
    pub axis: Axis,
}

/// One leg, built and interrogated, ready to measure.
#[derive(Debug)]
struct Prepared {
    name: String,
    out: PathBuf,
    runners: BTreeMap<BenchTarget, Runner>,
    cases: BTreeSet<CaseId>,
    listings: Vec<(BenchTarget, Listing)>,
    fingerprint: BuildFingerprint,
}

/// The selected targets of a leg's tree.
fn find(plan: &Plan) -> Result<Discovery, String> {
    let mut discovery = cargo::discover(&plan.dir, &plan.feature_args)?;
    if discovery.targets.is_empty() {
        return Err(format!(
            "{} declares no wall-clock bench targets. They are named \
             `benches/<name>{}.rs` in a workspace member and need `harness = false`.",
            plan.dir.display(),
            cargo::WALL_SUFFIX
        ));
    }
    discovery.select(
        &plan.selection,
        &format!("the {} leg at {}", plan.leg, plan.dir.display()),
    )?;
    Ok(discovery)
}

/// Builds the targets `discovery` holds.
fn compile(plan: &Plan, discovery: &Discovery) -> Result<Built, String> {
    note(&format!(
        "building {} target(s) for the {} leg in {}",
        discovery.targets.len(),
        plan.leg,
        plan.dir.display()
    ));
    cargo::build(&plan.dir, &plan.target_dir, discovery, &plan.feature_args)
}

/// Builds a leg that has no partner and asks it what it can measure.
fn prepare(plan: &Plan, git_describe: Option<String>, dirty: bool) -> Result<Prepared, String> {
    let discovery = find(plan)?;
    let built = compile(plan, &discovery)?;
    let features = own_features(&discovery, &built);
    open(plan, &discovery, &built, features, git_describe, dirty)
}

/// What a leg's tree declares and its build compiled.
fn features_of<'a>(discovery: &'a Discovery, built: &'a Built) -> LegFeatures<'a> {
    LegFeatures {
        declared: &discovery.declared,
        compiled: &built.features,
        links: &discovery.links,
    }
}

/// The packages that own `targets`.
fn owners(targets: &[BenchTarget]) -> BTreeSet<&str> {
    targets.iter().map(|t| t.package.as_str()).collect()
}

/// Every feature a leg compiled for its targets, with no other leg to judge it
/// against.
fn own_features(discovery: &Discovery, built: &Built) -> LinkedFeatures {
    let leg = features_of(discovery, built);
    features_against(leg, leg, &owners(&discovery.targets))
}

/// The features `leg` compiled for the targets of `owners`, judged against the
/// other leg.
fn features_against(
    leg: LegFeatures<'_>,
    against: LegFeatures<'_>,
    owners: &BTreeSet<&str>,
) -> LinkedFeatures {
    let mut out = LinkedFeatures::default();
    for owner in owners {
        out.merge(linked_features(leg, against, owner));
    }
    out
}

/// Drops the targets only one tree declares, and says which they were.
///
/// # Errors
///
/// When the two trees share no target.
fn keep_shared_targets(
    base: &mut Discovery,
    head: &mut Discovery,
    chosen: &Selection,
) -> Result<Vec<NotComparable>, String> {
    let shared: BTreeSet<BenchTarget> = base
        .targets
        .iter()
        .filter(|target| head.targets.contains(target))
        .cloned()
        .collect();
    if shared.is_empty() {
        return Err(format!(
            "the two legs share no wall-clock target{}. base has {}, head has {}.",
            selection(chosen),
            base.targets.len(),
            head.targets.len()
        ));
    }
    let mut dropped = Vec::new();
    for (side, discovery) in [(BASE_LEG, base), (HEAD_LEG, head)] {
        discovery.targets.retain(|target| {
            let keep = shared.contains(target);
            if !keep {
                note(&format!(
                    "'{target}' exists on the {side} leg only; it will be listed as not comparable"
                ));
                dropped.push(NotComparable {
                    what: target.to_string(),
                    why: format!("present only in the {side} leg, so it was not built on either"),
                    cause: Cause::Other,
                });
            }
            keep
        });
    }
    Ok(dropped)
}

/// Drops the shared targets whose features differ between the legs, and says
/// which they were.
///
/// Drops nothing when every target differs. The fingerprints then disagree, and
/// [`guard_fingerprints`] refuses the run.
fn leave_out_differing_targets(
    base: (&mut Discovery, &Built),
    head: (&mut Discovery, &Built),
) -> Vec<NotComparable> {
    let mut differing: BTreeMap<String, String> = BTreeMap::new();
    let (base_leg, head_leg) = (features_of(base.0, base.1), features_of(head.0, head.1));
    let owners = owners(&base.0.targets);
    for owner in &owners {
        let ours = linked_features(base_leg, head_leg, owner).guarded;
        let theirs = linked_features(head_leg, base_leg, owner).guarded;
        if ours != theirs {
            let on = |only: Vec<&String>| crate::quoted(only.into_iter().map(String::as_str));
            let mut sides = Vec::new();
            for (side, only) in [
                (BASE_LEG, ours.difference(&theirs).collect::<Vec<_>>()),
                (HEAD_LEG, theirs.difference(&ours).collect()),
            ] {
                if !only.is_empty() {
                    sides.push(format!("{} on the {side} leg only", on(only)));
                }
            }
            differing.insert((*owner).to_owned(), sides.join(", "));
        }
    }
    if differing.len() == owners.len() {
        return Vec::new();
    }
    let mut dropped = Vec::new();
    for target in &base.0.targets {
        if let Some(sides) = differing.get(&target.package) {
            note(&format!("'{target}' is left out: it links {sides}"));
            dropped.push(NotComparable {
                what: target.to_string(),
                why: format!(
                    "the legs compiled different features for a package it links: {sides}. \
                     `--allow {FIELD_FEATURES}` measures it anyway"
                ),
                cause: Cause::FeaturesLeftOut,
            });
        }
    }
    for discovery in [base.0, head.0] {
        discovery
            .targets
            .retain(|target| !differing.contains_key(&target.package));
    }
    dropped
}

/// Asks each built target of a leg what it can measure.
fn open(
    plan: &Plan,
    discovery: &Discovery,
    built: &Built,
    features: LinkedFeatures,
    git_describe: Option<String>,
    dirty: bool,
) -> Result<Prepared, String> {
    let (rustc, host_triple) = cargo::toolchain(&plan.dir)?;
    let fingerprint = BuildFingerprint {
        protocol: crate::protocol::PROTOCOL_VERSION,
        leg: plan.leg.clone(),
        axis: plan.axis,
        rustc: Some(rustc),
        host_triple: Some(host_triple),
        profile: Some("bench".to_owned()),
        codegen: Some(cargo::codegen_digest(&plan.dir)),
        features: features.guarded.into_iter().collect(),
        undeclared_features: features.undeclared.into_iter().collect(),
        feature_args: plan.feature_args.clone(),
        git_describe,
        dirty,
    };

    let mut runners = BTreeMap::new();
    let mut cases = BTreeSet::new();
    let mut listings = Vec::new();
    // One period for every child of this leg: it is derived from the plan, and
    // the plan does not change while the leg is measured.
    let period = slow_period(plan.target_ms, plan.warmup_ms);
    for target in &discovery.targets {
        let binary = built
            .executables
            .get(target)
            .ok_or_else(|| format!("no binary for '{target}'"))?;
        let runner = Runner::open(binary, target, &plan.dir, &fingerprint, period)?;
        let mut listing = runner.list()?;
        if let Some(filter) = &plan.filter {
            listing
                .cases
                .retain(|case| case.id.contains(filter.as_str()));
        }
        for case in &listing.cases {
            cases.insert(CaseId {
                krate: listing.krate.clone(),
                target: listing.target.clone(),
                case: case.id.clone(),
            });
        }
        runners.insert(target.clone(), runner);
        listings.push((target.clone(), listing));
    }

    Ok(Prepared {
        name: plan.leg.clone(),
        out: plan.out.clone(),
        runners,
        cases,
        listings,
        fingerprint,
    })
}

/// Builds every wall-clock target in a tree and asks each what it declares.
///
/// What `bench list --cases` prints. It builds, because the case list lives in
/// the compiled target rather than in a manifest, which is what stops the list
/// and the run ever disagreeing.
///
/// # Errors
///
/// When the tree cannot be built or a binary does not speak the protocol.
pub fn listings(plan: &Plan) -> Result<Vec<(BenchTarget, Listing)>, String> {
    let (describe, dirty) = worktree::describe(&plan.dir);
    Ok(prepare(plan, describe, dirty)?.listings)
}

/// Measures one tree, with no reference to compare it against.
///
/// # Errors
///
/// When the tree cannot be built, a binary does not speak the protocol, or the
/// output directory cannot be written.
pub fn run(plan: &Plan) -> Result<PathBuf, String> {
    // Installed here as well as in `ab`. A `run` has no worktree to leak, but a
    // half-written record does the same damage: `load_leg` refuses a leg whose
    // last line will not parse, and that discards every completed replicate.
    worktree::install_interrupt_handler();
    let (describe, dirty) = worktree::describe(&plan.dir);
    let leg = prepare(plan, describe, dirty)?;
    if leg.cases.is_empty() {
        return Err(no_cases(&plan.selection, plan.filter.as_deref()));
    }

    let cases: Vec<CaseId> = leg.cases.iter().cloned().collect();
    let iters = calibrate(&leg, &cases, plan)?;
    let mut writer = Writer::create(&leg.out)?;
    note(&format!("leg written to {}", leg.out.display()));

    for case in &leg.cases {
        measure_one(&leg, case, plan, iters[case], 0, true, &mut writer)?;
    }
    for replicate in 0..plan.replicates {
        note(&format!("replicate {}/{}", replicate + 1, plan.replicates));
        for case in &leg.cases {
            check_interrupt()?;
            measure_one(&leg, case, plan, iters[case], replicate, false, &mut writer)?;
        }
    }

    writer.finish()?;
    Ok(leg.out)
}

/// Everything an `ab` run produced.
#[derive(Debug)]
pub struct AbOutcome {
    /// The comparison, ready to render.
    pub comparison: Comparison,
    /// Where the base leg's records were written.
    pub base_dir: PathBuf,
    /// Where the head leg's records were written.
    pub head_dir: PathBuf,
}

/// Compares the working tree against a reference.
///
/// `base_plan.dir` is ignored, since the reference decides it, and `head_plan.dir`
/// is the working tree as it stands, dirty or not. `head_plan.replicates` is
/// what both legs run: a comparison has one replicate count by definition.
///
/// # Errors
///
/// When the reference names no commit, when either leg fails to build, or when
/// the two legs turn out not to be comparable.
pub fn ab(
    repo: &Path,
    git_ref: &str,
    base_plan: &Plan,
    head_plan: &Plan,
    allow: &[String],
) -> Result<AbOutcome, String> {
    guard_out(base_plan, head_plan)?;
    guard_parity(head_plan.replicates)?;

    // Before anything is built: a mistyped reference must not cost a
    // compilation.
    let commit = Worktree::resolve(repo, git_ref)?;
    worktree::install_interrupt_handler();

    let checkout =
        worktree::cache_root().join(format!("worktree-{}", &commit[..12.min(commit.len())]));
    let tree = Worktree::add(repo, &commit, &checkout)?;
    note(&format!(
        "base leg: {git_ref} -> {} checked out at {}",
        &commit[..12.min(commit.len())],
        tree.path().display()
    ));

    let base_plan = Plan {
        dir: tree.path().to_owned(),
        ..base_plan.clone()
    };
    two_legs(&base_plan, head_plan, allow)
}

/// Compares two feature arms of one tree.
///
/// Both plans name the same directory and differ in `feature_args` and
/// `target_dir`. The second target directory is required, since cargo holds
/// one build per directory and two arms sharing one would rebuild each other
/// away between the legs.
///
/// Everything that makes a comparison a comparison is `two_legs`, shared with
/// [`ab`] rather than restated: one calibration pinned across both, a priming
/// pass, and interleaving with the leg order flipped on replicate parity.
///
/// # Errors
///
/// When either arm fails to build, or when the two arms turn out not to be
/// comparable.
pub fn arms(base_plan: &Plan, head_plan: &Plan, allow: &[String]) -> Result<AbOutcome, String> {
    guard_out(base_plan, head_plan)?;
    guard_parity(head_plan.replicates)?;
    if base_plan.target_dir == head_plan.target_dir {
        return Err(format!(
            "both arms would build into {}. Cargo keeps one build per target directory, \
             so the second arm would overwrite the first and both legs would measure it.",
            head_plan.target_dir.display()
        ));
    }
    // Guarded rather than only documented: the axis claims the two legs
    // differ in their features and in nothing else, and two different trees
    // under `axis: Arm` would carry that claim while varying the code as well,
    // with the feature guard stepped aside, so nothing downstream notices.
    if base_plan.dir != head_plan.dir {
        return Err(format!(
            "the two arms name different trees: {} and {}. An arm comparison varies the \
             features and holds the tree still; two trees is what `ab` measures.",
            base_plan.dir.display(),
            head_plan.dir.display()
        ));
    }
    worktree::install_interrupt_handler();
    two_legs(base_plan, head_plan, allow)
}

/// Refuses two legs that would be written to one directory.
fn guard_out(base_plan: &Plan, head_plan: &Plan) -> Result<(), String> {
    if base_plan.out == head_plan.out {
        return Err(format!(
            "both legs would be written to {}. Two runs' records in one directory pair \
             half of themselves away.",
            head_plan.out.display()
        ));
    }
    Ok(())
}

/// Builds two legs and measures them against each other.
///
/// What both [`ab`] and [`arms`] are, once each has decided what its two legs
/// *are*. The properties that make the result a comparison (build the shared
/// targets, build both legs before measuring, intersect the cases, calibrate
/// once and pin, prime, interleave) live here and are therefore the same on
/// both axes by construction.
fn two_legs(base_plan: &Plan, head_plan: &Plan, allow: &[String]) -> Result<AbOutcome, String> {
    // Both callers guard this, each before the setup a bad count should not
    // cost. Asserted again here, beside the interleave the guard exists for.
    debug_assert!(
        guard_parity(head_plan.replicates).is_ok(),
        "an odd replicate count reached the interleave"
    );

    // Both legs built before either is measured.
    let (head_describe, head_dirty) = worktree::describe(&head_plan.dir);
    if head_dirty {
        note("the working tree has uncommitted changes; the head leg records dirty: true");
    }
    // Described from the directory that was built rather than from the
    // reference it was made for, so a leg's provenance names the tree it
    // measured. It also makes an A/A run, the base and the head at the same
    // commit, produce two fingerprints that differ in nothing but `leg`, which
    // is what makes an empty significant table mean something.
    let (base_describe, base_dirty) = worktree::describe(&base_plan.dir);
    let mut base_found = find(base_plan)?;
    let mut head_found = find(head_plan)?;
    let mut left_out = keep_shared_targets(&mut base_found, &mut head_found, &base_plan.selection)?;
    let base_built = compile(base_plan, &base_found)?;
    let head_built = compile(head_plan, &head_found)?;

    let (base_features, head_features) = match head_plan.axis {
        Axis::Commit => {
            if !allow.iter().any(|field| field == FIELD_FEATURES) {
                left_out.extend(leave_out_differing_targets(
                    (&mut base_found, &base_built),
                    (&mut head_found, &head_built),
                ));
            }
            let base_leg = features_of(&base_found, &base_built);
            let head_leg = features_of(&head_found, &head_built);
            let owners = owners(&base_found.targets);
            (
                features_against(base_leg, head_leg, &owners),
                features_against(head_leg, base_leg, &owners),
            )
        }
        Axis::Arm => (
            own_features(&base_found, &base_built),
            own_features(&head_found, &head_built),
        ),
    };
    let base = open(
        base_plan,
        &base_found,
        &base_built,
        base_features,
        base_describe,
        base_dirty,
    )?;
    let head = open(
        head_plan,
        &head_found,
        &head_built,
        head_features,
        head_describe,
        head_dirty,
    )?;

    // The comparability guard runs here, before a single replicate, rather than
    // on the records afterwards. Both fingerprints exist the moment both legs
    // are built, and a difference that will refuse the comparison should not
    // first cost the whole measurement.
    guard_fingerprints(&base.fingerprint, &head.fingerprint, allow)?;

    let shared: Vec<CaseId> = base.cases.intersection(&head.cases).cloned().collect();
    if shared.is_empty() {
        return Err(format!(
            "the two legs share no case{}. base has {}, head has {}. \
             A filter that matches nothing and a case renamed on one side both \
             look like this.",
            selection(&base_plan.selection),
            base.cases.len(),
            head.cases.len()
        ));
    }
    let only_base: Vec<&CaseId> = base.cases.difference(&head.cases).collect();
    let only_head: Vec<&CaseId> = head.cases.difference(&base.cases).collect();
    for (side, cases) in [("base", &only_base), ("head", &only_head)] {
        for case in cases {
            note(&format!(
                "'{case}' exists on the {side} leg only; it will be listed as not comparable"
            ));
        }
    }
    // Recorded now, because nothing downstream can recover them: a one-sided
    // case is never measured, so no record for it reaches either leg directory
    // and the comparator's own "present only in one leg" branch cannot fire.
    // An empty significant table has to mean "nothing moved", not "the case you
    // added was silently skipped".
    let one_sided: Vec<NotComparable> = [("base", only_base), ("head", only_head)]
        .into_iter()
        .flat_map(|(side, cases)| {
            cases.into_iter().map(move |case| NotComparable {
                what: case.to_string(),
                why: format!("present only in the {side} leg, so it was not measured on either"),
                cause: Cause::Other,
            })
        })
        .collect();

    // Calibrated on the base leg alone, pinned for both, and only over the
    // cases both legs share, since a base-only case is never measured and
    // calibrating it costs a subprocess that could fail the run.
    let iters = calibrate(&base, &shared, base_plan)?;

    let mut base_writer = Writer::create(&base.out)?;
    let mut head_writer = Writer::create(&head.out)?;

    // Announced before anything is measured, not after. Everything from here on
    // can fail: a case, a guard, a digest. Every one of those errors
    // gives advice that starts with re-reading these two directories, whose
    // names carry a timestamp the operator has no other way to learn.
    note(&format!(
        "legs are being written to\n  {}\n  {}",
        base.out.display(),
        head.out.display()
    ));

    note("priming pass (discarded)");
    for case in &shared {
        measure_one(
            &base,
            case,
            base_plan,
            iters[case],
            0,
            true,
            &mut base_writer,
        )?;
        measure_one(
            &head,
            case,
            head_plan,
            iters[case],
            0,
            true,
            &mut head_writer,
        )?;
    }

    // `head_plan.replicates` for both legs. `base_plan`'s is ignored rather
    // than reconciled: two counts would mean two runs.
    for replicate in 0..head_plan.replicates {
        note(&format!(
            "replicate {}/{}",
            replicate + 1,
            head_plan.replicates
        ));
        for case in &shared {
            check_interrupt()?;
            let legs: [(&Prepared, &Plan, &mut Writer); 2] = if base_first(replicate) {
                [
                    (&base, base_plan, &mut base_writer),
                    (&head, head_plan, &mut head_writer),
                ]
            } else {
                [
                    (&head, head_plan, &mut head_writer),
                    (&base, base_plan, &mut base_writer),
                ]
            };
            for (leg, plan, writer) in legs {
                measure_one(leg, case, plan, iters[case], replicate, false, writer)?;
            }
        }
    }

    base_writer.finish()?;
    head_writer.finish()?;

    let base_leg: Leg = load_leg(&base.out)?;
    let head_leg: Leg = load_leg(&head.out)?;
    let mut comparison = crate::compare::compare(base_leg, head_leg, allow)?;
    comparison.not_comparable.extend(left_out);
    comparison.not_comparable.extend(one_sided);
    comparison.not_comparable.sort();
    comparison.not_comparable.dedup();

    Ok(AbOutcome {
        comparison,
        base_dir: base.out.clone(),
        head_dir: head.out.clone(),
    })
}

/// One iteration count per case, calibrated on this leg.
fn calibrate(
    leg: &Prepared,
    cases: &[CaseId],
    plan: &Plan,
) -> Result<BTreeMap<CaseId, u64>, String> {
    let mut out = BTreeMap::new();
    for case in cases {
        check_interrupt()?;
        let runner = runner_for(leg, case)?;
        let iters = runner.calibrate(&case.case, plan.seed, plan.target_ms)?;
        note(&format!("calibrated {case}: {iters} iteration(s)"));
        out.insert(case.clone(), iters);
    }
    Ok(out)
}

fn measure_one(
    leg: &Prepared,
    case: &CaseId,
    plan: &Plan,
    iters: u64,
    replicate: u32,
    priming: bool,
    writer: &mut Writer,
) -> Result<(), String> {
    let runner = runner_for(leg, case)?;
    let record = runner.measure(&Measurement {
        case: &case.case,
        seed: plan.seed,
        iters,
        replicate,
        priming,
        warmup_ms: plan.warmup_ms,
    })?;
    writer.write(&record)
}

fn runner_for<'a>(leg: &'a Prepared, case: &CaseId) -> Result<&'a Runner, String> {
    let target = BenchTarget::from(case);
    leg.runners
        .get(&target)
        .ok_or_else(|| format!("the {} leg has no binary for target '{target}'", leg.name))
}

/// " within 'a', 'b'" and " outside 'c'" for a narrowed selection, and
/// nothing for an unnarrowed one.
///
/// Appended to a message about an empty case set, where the selection is one of
/// the reasons the set can be empty.
fn selection(selection: &Selection) -> String {
    let mut out = String::new();
    let Selection { packages, excluded } = selection;
    if !packages.is_empty() {
        out.push_str(" within ");
        out.push_str(&crate::quoted(packages.iter().map(String::as_str)));
    }
    if !excluded.is_empty() {
        out.push_str(" outside ");
        out.push_str(&crate::quoted(excluded.iter().map(String::as_str)));
    }
    out
}

fn no_cases(chosen: &Selection, filter: Option<&str>) -> String {
    let within = selection(chosen);
    match filter {
        Some(filter) => format!("no case id{within} contains '{filter}'"),
        None => format!("no cases were declared by any wall-clock target{within}"),
    }
}

/// Whether the base leg runs first at this replicate.
///
/// Flipped on parity, so neither leg is systematically the one that ran
/// second. A machine that warms up over a pair would otherwise hand the same
/// leg the cold half every time.
const fn base_first(replicate: u32) -> bool {
    replicate.is_multiple_of(2)
}

/// Refuses a replicate count the two legs cannot share evenly.
///
/// An alternating order of odd length gives one leg `ceil(n / 2)` of the first
/// positions. The statistic is the mean of per-pair differences, so a cost of
/// running second survives as that cost over `n`, with a definite sign, and adds
/// to whatever the change did. Only an even count balances. An odd one is
/// refused rather than rounded, so the count a caller asked for is the count
/// that runs.
///
/// A single-leg `run` has no partner to be second to and is not subject to this.
///
/// # Errors
///
/// When `replicates` is odd.
fn guard_parity(replicates: u32) -> Result<(), String> {
    if replicates.is_multiple_of(2) {
        return Ok(());
    }
    // Both neighbours are checked rather than computed: one is absent at the
    // ends of the range, and `u32::MAX` is odd, so an unchecked `+ 1` reaches
    // this line and panics on the input it exists to reject.
    let even_neighbours: Vec<String> = [replicates.checked_sub(1), replicates.checked_add(1)]
        .into_iter()
        .flatten()
        .filter(|count| *count >= 2)
        .map(|count| count.to_string())
        .collect();
    Err(format!(
        "--replicates is {replicates}, and a comparison needs an even count. The two legs \
         alternate which goes first, so {replicates} runs one leg first {} times and the other \
         {}, and a cost of running second lands on one leg rather than canceling. Use {}.",
        replicates.div_ceil(2),
        replicates / 2,
        even_neighbours.join(" or "),
    ))
}

fn check_interrupt() -> Result<(), String> {
    if worktree::interrupted() {
        // No mention of the worktree: a `run` and an `arms` reach this too and
        // neither made one, so naming it would describe cleanup that is not
        // happening. An `ab`'s worktree is removed by its own `Drop` regardless.
        return Err("interrupted".to_owned());
    }
    Ok(())
}

/// Appends records to one leg's JSONL file.
#[derive(Debug)]
struct Writer {
    path: PathBuf,
    file: std::fs::File,
}

impl Writer {
    fn create(dir: &Path) -> Result<Self, String> {
        std::fs::create_dir_all(dir)
            .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        let path = dir.join("records.jsonl");
        let file = std::fs::File::create(&path)
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        Ok(Self { path, file })
    }

    fn write(&mut self, record: &Record) -> Result<(), String> {
        // One `write_all` of the line *and* its newline. `writeln!` issues two,
        // and an interrupt between them leaves a record without its
        // terminator, which `load_leg` reads as a corrupt leg and refuses
        // whole, taking every completed replicate with it.
        let mut line = record.to_line().map_err(|e| e.to_string())?;
        line.push('\n');
        self.file
            .write_all(line.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", self.path.display()))
    }

    /// Flushes, so a reader started immediately afterwards sees every record.
    fn finish(&mut self) -> Result<(), String> {
        self.file
            .flush()
            .map_err(|e| format!("cannot flush {}: {e}", self.path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::{Selection, base_first, guard_parity, no_cases, selection};

    /// An empty case set's message names the selection that could have caused
    /// it, kept packages and excluded ones alike, and nothing when there was
    /// none.
    #[test]
    fn the_empty_set_message_names_the_selection() {
        let names = |list: &[&str]| list.iter().map(|&n| n.to_owned()).collect();
        assert_eq!(selection(&Selection::default()), "");
        assert_eq!(
            selection(&Selection {
                packages: names(&["a", "b"]),
                excluded: Vec::new(),
            }),
            " within 'a', 'b'"
        );
        assert_eq!(
            selection(&Selection {
                packages: Vec::new(),
                excluded: names(&["c"]),
            }),
            " outside 'c'"
        );
    }

    /// An empty case set names the filter when there was one, and the
    /// selection either way.
    #[test]
    fn an_empty_case_set_names_the_filter_and_the_selection() {
        let without = Selection {
            packages: Vec::new(),
            excluded: vec!["p".to_owned()],
        };
        assert_eq!(
            no_cases(&without, Some("gz")),
            "no case id outside 'p' contains 'gz'"
        );
        assert_eq!(
            no_cases(&without, None),
            "no cases were declared by any wall-clock target outside 'p'"
        );
    }

    /// Neither leg may be systematically second. Asserted rather than read off
    /// the expression, because the property is about the sequence and the
    /// expression is one character from being wrong in a way nothing else
    /// notices: `replicate % 2 == 1` would swap which leg is cold, and
    /// `true` would put one leg second every time.
    #[test]
    fn the_leg_order_alternates_and_starts_with_the_base() {
        let order: Vec<bool> = (0..6).map(base_first).collect();
        assert_eq!(order, [true, false, true, false, true, false]);

        // At every count a comparison accepts. `guard_parity` refuses the odd
        // ones before a leg is built, which is what makes this assertion the
        // right one to make.
        for count in (2..=64).step_by(2) {
            let first = (0..count)
                .filter(|replicate| base_first(*replicate))
                .count();
            assert_eq!(
                first,
                count as usize / 2,
                "one leg ran first more often than the other at {count} replicate(s)"
            );
        }
    }

    #[test]
    fn an_odd_replicate_count_is_refused_and_names_the_counts_either_side() {
        let err = guard_parity(5).expect_err("odd");
        assert!(err.contains("even count"), "{err}");
        assert!(err.contains("first 3 times and the other 2"), "{err}");
        assert!(err.contains("Use 4 or 6."), "{err}");

        // One replicate has no count below it to suggest, and the largest odd
        // count has none above it. Both reach the message rather than the
        // arithmetic that would produce it.
        assert!(guard_parity(1).expect_err("odd").contains("Use 2."),);
        let err = guard_parity(u32::MAX).expect_err("odd");
        assert!(err.contains(&format!("Use {}.", u32::MAX - 1)), "{err}");

        for even in (2..=20).step_by(2) {
            assert!(guard_parity(even).is_ok(), "at {even}");
        }
    }
}
