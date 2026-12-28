//! Holds INV-6 on the publishable crates: no 0.x dependency type in
//! `spate-core`'s public API, and none in any public trait bound.
//!
//! The API is read from rustdoc's JSON, walked from the crate root, so an item
//! marked `#[doc(hidden)]` is left out. In `spate-core` every reference to
//! another crate is judged. In the other crates only a trait bound is, and
//! `impl Trait` and `dyn Trait` count as one. `docs/developer/invariants.md` names the
//! exceptions, and nothing else lists them.
//!
//! Three things are out of reach: an item another target or `cfg` compiles, a
//! type that only the body of a `macro_rules!` macro names, and an `impl` of a
//! foreign trait for a foreign type.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::Value;

use crate::checks::{alloc_snapshot, semver_checks};
use crate::ci::graph::Graph;
use crate::run::{self, Error, Outcome, Step};

/// The page that states INV-6 and its exceptions.
pub(crate) const INVARIANTS: &str = "docs/developer/invariants.md";

/// The crate judged on its whole public API.
const CORE: &str = "spate-core";

/// The rustdoc JSON format this reads. The format is unstable and changes
/// between Rust releases, so the build runs on the pinned stable toolchain.
const FORMAT: u32 = 61;

pub(crate) fn run(root: &Path, explain: bool) -> Outcome {
    let read = |path: &str| {
        std::fs::read_to_string(root.join(path)).map_err(|e| Error::msg(format!("{path}: {e}")))
    };
    let pin = alloc_snapshot::channel(&read(alloc_snapshot::PIN)?)?;
    let exceptions = exceptions(&read(INVARIANTS)?)?;
    let crates = libraries(root)?;
    let target = target_dir(std::env::var("CARGO_TARGET_DIR").ok().as_deref());

    run::require(
        root,
        explain,
        &Step::new("cargo", [&format!("+{pin}"), "--version"]),
        &format!("the {pin} toolchain (rustup toolchain install {pin})"),
    )?;
    let step = doc_step(&pin, &target, &crates);
    if explain {
        println!("{}", step.display());
        return Ok(());
    }

    let versions = versions(&run::capture(root, &step)?)?;
    let docs = root.join(&target).join("doc");
    let mut references = BTreeMap::new();
    for name in &crates {
        let path = docs.join(format!("{}.json", name.replace('-', "_")));
        let text = std::fs::read_to_string(&path)
            .map_err(|e| Error::msg(format!("{}: {e}", path.display())))?;
        let found = references_in(&text, &versions)
            .map_err(|e| Error::msg(format!("{}: {e}", path.display())))?;
        references.insert(name.clone(), found);
    }

    let problems = judge(&references, &exceptions);
    for problem in &problems {
        println!("::error::{problem}");
    }
    run::tally(
        crates.len(),
        problems.len(),
        "INV-6 check(s)",
        "no publishable library crate found; this run checked nothing",
    )?;
    println!(
        "public-deps: {} crate(s) hold INV-6 on 0.x dependency types.",
        crates.len()
    );
    Ok(())
}

/// The publishable crates that have an API to read. A proc-macro crate exports
/// macros alone.
fn libraries(root: &Path) -> Result<Vec<String>, Error> {
    let mut out = Vec::new();
    for name in Graph::load(root)?.all_semver_pkgs() {
        if !semver_checks::is_proc_macro(root, name)? {
            out.push(name.clone());
        }
    }
    Ok(out)
}

/// A target directory of its own. Build scripts rerun when `RUSTC_BOOTSTRAP`
/// changes, so in a shared one this build and the others would each undo the
/// other's cache.
fn target_dir(inherited: Option<&str>) -> PathBuf {
    Path::new(run::cargo_target(inherited)).join("public-deps")
}

/// The build that writes one JSON file per crate. `RUSTC_BOOTSTRAP` lets a
/// stable rustdoc write the unstable format. Cargo's messages go to stdout,
/// and `json-render-diagnostics` keeps compiler errors readable on stderr.
fn doc_step(pin: &str, target: &Path, crates: &[String]) -> Step<'static> {
    let mut step = Step::new("cargo", [&format!("+{pin}"), "doc"])
        .args(["--no-deps", "--all-features", "--locked"])
        .arg("--message-format=json-render-diagnostics")
        .args(["--target-dir", &target.to_string_lossy()]);
    for name in crates {
        step = step.args(["-p", name]);
    }
    step.env("RUSTC_BOOTSTRAP", "1")
        .env("RUSTDOCFLAGS", "-Z unstable-options --output-format json")
}

/// One name INV-6 excuses: a whole crate, or one item of it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Exception {
    krate: String,
    item: Option<String>,
}

impl Exception {
    /// Matches the item on its last path segment, because rustdoc gives the
    /// path of the module that defines an item and not the one it is used by.
    fn covers(&self, reference: &Reference) -> bool {
        self.krate == reference.krate
            && self
                .item
                .as_deref()
                .is_none_or(|item| reference.foreign.rsplit("::").next() == Some(item))
    }

    fn name(&self) -> String {
        match &self.item {
            Some(item) => format!("{}::{item}", self.krate),
            None => self.krate.clone(),
        }
    }
}

/// The marker that opens the sentence listing the exceptions.
const MARKER: &str = "Exceptions:";

/// The code spans of the `Exceptions:` sentence in INV-6.
fn exceptions(page: &str) -> Result<BTreeSet<Exception>, String> {
    let bullet = page
        .split("- <Anchor id=\"")
        .find(|b| b.starts_with("inv-6\""))
        .ok_or_else(|| format!("{INVARIANTS} has no INV-6"))?;
    let [_, rest] = bullet.split(MARKER).collect::<Vec<_>>()[..] else {
        return Err(format!(
            "INV-6 in {INVARIANTS} needs one `{MARKER}` sentence, which lists the excused names"
        ));
    };
    let sentence = rest.split_once('.').map_or(rest, |(s, _)| s);
    let found = sentence
        .split('`')
        .skip(1)
        .step_by(2)
        .map(exception)
        .collect::<Result<BTreeSet<_>, _>>()?;
    if found.is_empty() {
        return Err(format!(
            "the `{MARKER}` sentence of INV-6 in {INVARIANTS} names nothing in backticks"
        ));
    }
    Ok(found)
}

/// Reads `crate` or `crate::Item`.
fn exception(name: &str) -> Result<Exception, String> {
    let word = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_alphanumeric() || c == '_');
    let parts: Vec<&str> = name.split("::").collect();
    let (krate, item) = match parts[..] {
        [krate] if word(krate) => (krate, None),
        [krate, item] if word(krate) && word(item) => (krate, Some(item.to_owned())),
        _ => {
            return Err(format!(
                "INV-6 excuses `{name}`, which is neither `crate` nor `crate::Item`"
            ));
        }
    };
    Ok(Exception {
        krate: krate.to_owned(),
        item,
    })
}

/// What built a crate that the API names.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Origin {
    Workspace,
    Version(String),
}

#[derive(Deserialize)]
struct Message {
    reason: String,
    #[serde(default)]
    package_id: String,
    #[serde(default)]
    filenames: Vec<String>,
}

/// Each file cargo reports building, with the package it came from. The file
/// name tells two versions of one crate apart, which the crate's name does not.
fn versions(messages: &str) -> Result<BTreeMap<String, Origin>, String> {
    let mut out = BTreeMap::new();
    for line in messages.lines() {
        let message: Message =
            serde_json::from_str(line).map_err(|e| format!("cargo's messages: {e}"))?;
        if message.reason != "compiler-artifact" {
            continue;
        }
        let origin = origin(&message.package_id)?;
        for file in message.filenames {
            out.insert(file, origin.clone());
        }
    }
    Ok(out)
}

/// Reads a package id: `<source>#<name>@<version>`, or `<source>#<version>`
/// where the source ends in the name.
fn origin(id: &str) -> Result<Origin, String> {
    if id.starts_with("path+") {
        return Ok(Origin::Workspace);
    }
    let (_, tail) = id
        .rsplit_once('#')
        .ok_or_else(|| format!("cargo's package id `{id}` holds no version"))?;
    let version = tail.rsplit_once('@').map_or(tail, |(_, v)| v);
    Ok(Origin::Version(version.to_owned()))
}

/// A third-party item that a public item names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Reference {
    /// The public item.
    item: String,
    /// The third-party item, by the path that defines it.
    foreign: String,
    krate: String,
    version: String,
    /// Whether a trait bound names it.
    bound: bool,
}

#[derive(Deserialize)]
struct Header {
    format_version: u32,
}

#[derive(Deserialize)]
struct Doc {
    root: u32,
    index: BTreeMap<u32, Item>,
    paths: BTreeMap<u32, Summary>,
    external_crates: BTreeMap<u32, External>,
}

#[derive(Deserialize)]
struct Item {
    crate_id: u32,
    name: Option<String>,
    /// One entry, the item's kind and its body.
    inner: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
struct Summary {
    crate_id: u32,
    path: Vec<String>,
}

#[derive(Deserialize)]
struct External {
    name: String,
    path: String,
}

/// The third-party items one crate's public API names.
fn references_in(
    json: &str,
    versions: &BTreeMap<String, Origin>,
) -> Result<BTreeSet<Reference>, String> {
    let header: Header = serde_json::from_str(json).map_err(|e| e.to_string())?;
    if header.format_version != FORMAT {
        return Err(format!(
            "rustdoc wrote JSON format {}, and this check reads {FORMAT}. Compare the two in \
             rustdoc's `rustdoc-json-types`, then change `FORMAT` in \
             xtask/src/checks/public_deps.rs",
            header.format_version
        ));
    }
    let doc: Doc = serde_json::from_str(json).map_err(|e| e.to_string())?;
    let local = doc
        .index
        .get(&doc.root)
        .ok_or("the crate root is not in the index")?
        .crate_id;
    let mut walk = Walk {
        doc: &doc,
        local,
        versions,
        seen: BTreeSet::new(),
        found: BTreeSet::new(),
    };
    walk.visit(doc.root, "")?;
    Ok(walk.found)
}

/// Keys that open a trait bound. `bounds` also holds a trait's supertraits.
const BOUNDS: [&str; 4] = ["bounds", "where_predicates", "impl_trait", "dyn_trait"];

struct Walk<'a> {
    doc: &'a Doc,
    local: u32,
    versions: &'a BTreeMap<String, Origin>,
    seen: BTreeSet<u32>,
    found: BTreeSet<Reference>,
}

impl Walk<'_> {
    /// Reads the item `id` and everything public under it. `parent` is the
    /// path the item is reached by.
    fn visit(&mut self, id: u32, parent: &str) -> Result<(), String> {
        let doc = self.doc;
        let Some(item) = doc.index.get(&id) else {
            return Ok(());
        };
        if item.crate_id != self.local || !self.seen.insert(id) {
            return Ok(());
        }
        let (kind, body) = item
            .inner
            .first_key_value()
            .ok_or_else(|| format!("item {id} under {parent} has no kind"))?;
        let path = match &item.name {
            Some(name) if parent.is_empty() => name.clone(),
            Some(name) => format!("{parent}::{name}"),
            None => parent.to_owned(),
        };
        match kind.as_str() {
            "use" => {
                // A re-export of a primitive has no id.
                if let Some(target) = id_in(&body["id"]) {
                    let name = body["name"].as_str().unwrap_or_default();
                    self.note(target, &format!("{parent}::{name}"), false)?;
                    self.visit(target, parent)?;
                }
                return Ok(());
            }
            "extern_crate" => return self.note_crate(body, &path),
            // Rustdoc writes a copy of each blanket impl, foreign ones
            // included, on every type. The original is on its trait.
            "impl" if body["is_synthetic"] == true || !body["blanket_impl"].is_null() => {
                return Ok(());
            }
            // A `for` type with an id nothing resolves names a private item,
            // so no other crate can name the type or use the impl.
            "impl" if self.names_a_private_item(&body["for"]) => return Ok(()),
            _ => {}
        }
        self.read(body, &path, false)?;
        for child in children(body) {
            self.visit(child, &path)?;
        }
        Ok(())
    }

    /// Notes every path written inside `value`.
    fn read(&mut self, value: &Value, item: &str, bound: bool) -> Result<(), String> {
        match value {
            Value::Object(map) => {
                if let Some(id) = path_id(value) {
                    self.note(id, item, bound)?;
                }
                for (key, inner) in map {
                    self.read(inner, item, bound || BOUNDS.contains(&key.as_str()))?;
                }
                Ok(())
            }
            Value::Array(list) => list.iter().try_for_each(|v| self.read(v, item, bound)),
            _ => Ok(()),
        }
    }

    /// Records `id` when a third-party crate defines it.
    fn note(&mut self, id: u32, item: &str, bound: bool) -> Result<(), String> {
        let doc = self.doc;
        let Some(summary) = doc.paths.get(&id) else {
            // An associated item or an impl is indexed and has no path.
            return if doc.index.contains_key(&id) {
                Ok(())
            } else {
                Err(format!(
                    "{item} names an item that rustdoc's JSON leaves out (id {id}). It leaves \
                     out a `#[doc(hidden)]` item, so document that item or hide {item} too"
                ))
            };
        };
        if summary.crate_id == self.local {
            return Ok(());
        }
        let krate = doc
            .external_crates
            .get(&summary.crate_id)
            .ok_or_else(|| format!("{item} names a crate rustdoc does not describe"))?;
        self.record(krate, summary.path.join("::"), item, bound)
    }

    /// Notes the crate a `pub extern crate` re-exports. Rustdoc gives its name
    /// and no id, so each version of a crate by that name is recorded.
    fn note_crate(&mut self, body: &Value, item: &str) -> Result<(), String> {
        let doc = self.doc;
        let name = body["name"].as_str().unwrap_or_default();
        let mut described = false;
        for krate in doc.external_crates.values().filter(|k| k.name == name) {
            described = true;
            self.record(krate, name.to_owned(), item, false)?;
        }
        if described {
            Ok(())
        } else {
            Err(format!(
                "{item} re-exports `{name}`, a crate rustdoc does not describe"
            ))
        }
    }

    /// Records `foreign` when `krate` is a third-party one.
    fn record(
        &mut self,
        krate: &External,
        foreign: String,
        item: &str,
        bound: bool,
    ) -> Result<(), String> {
        match self.versions.get(&krate.path) {
            Some(Origin::Workspace) => {}
            Some(Origin::Version(version)) => {
                self.found.insert(Reference {
                    item: item.to_owned(),
                    foreign,
                    krate: krate.name.clone(),
                    version: version.clone(),
                    bound,
                });
            }
            None if in_sysroot(&krate.path) => {}
            None => {
                return Err(format!(
                    "{item} names `{}`, and cargo reported no package that built {}",
                    krate.name, krate.path
                ));
            }
        }
        Ok(())
    }

    fn names_a_private_item(&self, value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                path_id(value).is_some_and(|id| {
                    !self.doc.paths.contains_key(&id) && !self.doc.index.contains_key(&id)
                }) || map.values().any(|v| self.names_a_private_item(v))
            }
            Value::Array(list) => list.iter().any(|v| self.names_a_private_item(v)),
            _ => false,
        }
    }
}

/// Whether a crate file is one the toolchain ships, such as `std`.
fn in_sysroot(path: &str) -> bool {
    path.contains("/lib/rustlib/")
}

fn id_in(value: &Value) -> Option<u32> {
    value.as_u64().and_then(|id| u32::try_from(id).ok())
}

/// The id of a written path. Nothing else in the bodies [`Walk::read`] sees has
/// an `id`.
fn path_id(value: &Value) -> Option<u32> {
    value.get("id").and_then(id_in)
}

/// The ids an item's body lists as its own members. A stripped tuple field is
/// null.
fn children(body: &Value) -> Vec<u32> {
    let kind = &body["kind"];
    [
        &body["items"],
        &body["fields"],
        &body["variants"],
        &body["impls"],
        &body["implementations"],
        &kind["plain"]["fields"],
        &kind["struct"]["fields"],
        &kind["tuple"],
    ]
    .into_iter()
    .filter_map(Value::as_array)
    .flatten()
    .filter_map(id_in)
    .collect()
}

/// What breaks INV-6, and each exception `spate-core` no longer needs.
fn judge(
    references: &BTreeMap<String, BTreeSet<Reference>>,
    exceptions: &BTreeSet<Exception>,
) -> Vec<String> {
    let mut problems = Vec::new();
    let mut unused = exceptions.clone();
    for (name, found) in references {
        for reference in found.iter().filter(|r| r.version.starts_with("0.")) {
            if name == CORE {
                unused.retain(|e| !e.covers(reference));
            } else if !reference.bound {
                continue;
            }
            if exceptions.iter().any(|e| e.covers(reference)) {
                continue;
            }
            problems.push(format!(
                "{} names {} in {}, from {} {}, a 0.x crate (INV-6)",
                reference.item,
                reference.foreign,
                if reference.bound {
                    "a trait bound"
                } else {
                    "its public API"
                },
                reference.krate,
                reference.version,
            ));
        }
    }
    problems.extend(unused.iter().map(|e| {
        format!(
            "INV-6 excuses `{}`, and {CORE}'s public API names no such 0.x item",
            e.name()
        )
    }));
    problems
}

#[cfg(test)]
mod tests;
