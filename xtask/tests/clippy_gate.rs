//! The `absolute_paths` and `missing_errors_doc` lints, the thread spawn and
//! clock bans and the std and `hashbrown` map bans as the workspace configures them, and
//! the denied warnings of the clippy gate, which a warn-level entry relies on.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

mod support;

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap()
}

fn xtask(args: &[&str]) -> Output {
    support::run(args, &["GITHUB_ACTIONS"], &[])
}

/// The entries under `[workspace.lints.clippy]` in the root manifest, as the
/// lines the manifest holds.
fn workspace_clippy_lints() -> String {
    let manifest = fs::read_to_string(repo_root().join("Cargo.toml")).unwrap();
    let section = manifest
        .split_once("[workspace.lints.clippy]\n")
        .expect("the root manifest has a [workspace.lints.clippy] table")
        .1;
    let end = section.find("\n[").map_or(section.len(), |at| at + 1);
    section[..end].to_owned()
}

/// The line, counted from 1, of the first line of `source` holding `needle`.
fn line_of(source: &str, needle: &str) -> usize {
    source
        .lines()
        .position(|line| line.contains(needle))
        .unwrap_or_else(|| panic!("no line holds {needle}"))
        + 1
}

/// Asserts that `stderr` reports the banned method `path` at the line of
/// `source` holding `needle`.
fn assert_disallowed_method(source: &str, stderr: &str, needle: &str, path: &str) {
    let line = line_of(source, needle);
    let reported = format!("src/lib.rs:{line}:");
    let message = format!("use of a disallowed method `{path}`");
    assert!(
        stderr
            .lines()
            .any(|l| l.starts_with(&reported) && l.contains(&message)),
        "no `{path}` finding at line {line}\n{stderr}"
    );
}

/// Runs `cargo clippy` with warnings denied over a crate holding `source` as its
/// library, which takes the workspace's clippy lint table and the
/// repository's `clippy.toml`, and returns whether it passed and its stderr.
fn clippy_probe(name: &str, source: &str) -> (bool, String) {
    clippy_probe_with_stub(name, source, None)
}

/// As [`clippy_probe`], with `stub` as a dependency: a crate of that name
/// whose library is that source. The stub is built offline from the scratch
/// directory and is not linted itself.
fn clippy_probe_with_stub(name: &str, source: &str, stub: Option<(&str, &str)>) -> (bool, String) {
    let scratch = support::Scratch::new(&format!("spate-{name}")).unwrap();
    let root = scratch.dir();
    fs::create_dir_all(root.join("src")).unwrap();

    let (dependencies, locked) = match stub {
        None => (String::new(), String::new()),
        Some((dep, lib)) => {
            fs::create_dir_all(root.join(dep).join("src")).unwrap();
            fs::write(
                root.join(dep).join("Cargo.toml"),
                format!("[package]\nname = \"{dep}\"\nversion = \"0.0.0\"\nedition = \"2024\"\n"),
            )
            .unwrap();
            fs::write(root.join(dep).join("src/lib.rs"), lib).unwrap();
            (
                format!(
                    "exclude = [\"{dep}\"]\n\n[dependencies]\n{dep} = {{ path = \"{dep}\" }}\n"
                ),
                format!("dependencies = [\n \"{dep}\",\n]\n"),
            )
        }
    };
    let manifest = format!(
        "[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2024\"\n\n\
         [workspace]\n{dependencies}\n[lints.clippy]\n{}",
        workspace_clippy_lints()
    );
    fs::write(root.join("Cargo.toml"), manifest).unwrap();
    // Cargo writes packages sorted by name, and `--locked` refuses a lockfile
    // it would write differently.
    let mut packages = vec![format!(
        "[[package]]\nname = \"{name}\"\nversion = \"0.0.0\"\n{locked}"
    )];
    if let Some((dep, _)) = stub {
        packages.push(format!(
            "[[package]]\nname = \"{dep}\"\nversion = \"0.0.0\"\n"
        ));
    }
    packages.sort();
    fs::write(
        root.join("Cargo.lock"),
        format!("version = 4\n\n{}", packages.join("\n")),
    )
    .unwrap();
    fs::copy(repo_root().join("clippy.toml"), root.join("clippy.toml")).unwrap();
    fs::write(root.join("src/lib.rs"), source).unwrap();

    let got = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args(["clippy", "--locked", "--message-format", "short"])
        .env("CARGO_BUILD_WARNINGS", "deny")
        .current_dir(root)
        .env("CARGO_TARGET_DIR", root.join("target"))
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("RUSTC_WRAPPER")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .output()
        .unwrap();
    (
        got.status.success(),
        String::from_utf8_lossy(&got.stderr).into_owned(),
    )
}

/// A crate that takes the workspace's clippy lint table and the repository's
/// `clippy.toml` calls one standard library item through a three-segment path
/// and another through a four-segment path. The four-segment path fails
/// the gate and the three-segment path does not, which pins both
/// the `absolute_paths` entry and the limit in `clippy.toml`.
#[test]
fn absolute_paths_limit_is_three() {
    let source = "\
pub fn three_segments() -> std::sync::Mutex<u8> {
    std::sync::Mutex::new(0)
}

pub fn four_segments() -> u8 {
    std::sync::atomic::AtomicU8::new(0).into_inner()
}
";
    let (passed, stderr) = clippy_probe("limit-probe", source);

    assert!(!passed, "{stderr}");
    assert!(
        stderr.contains("consider bringing this path into scope"),
        "{stderr}"
    );
    let four = line_of(source, "atomic::AtomicU8");
    assert!(stderr.contains(&format!("src/lib.rs:{four}:")), "{stderr}");
    for line in [
        line_of(source, "-> std::sync::Mutex"),
        line_of(source, "Mutex::new"),
    ] {
        assert!(
            !stderr.contains(&format!("src/lib.rs:{line}:")),
            "line {line} is a three-segment path\n{stderr}"
        );
    }
}

/// A crate under the workspace's clippy lint table and the repository's
/// `clippy.toml` holds a public and a private function that return `Result`
/// with no `# Errors` section. The public one fails the gate and
/// the private one does not, which pins the `missing_errors_doc` entry and
/// keeps the lint to exported items.
#[test]
fn missing_errors_doc_refuses_public_functions_only() {
    let source = "\
/// Parse one digit.
pub fn public_digit(text: &str) -> Result<u8, String> {
    private_digit(text)
}

/// Parse one digit.
fn private_digit(text: &str) -> Result<u8, String> {
    text.parse().map_err(|_| text.to_owned())
}
";
    let (passed, stderr) = clippy_probe("errors-doc-probe", source);

    assert!(!passed, "{stderr}");
    assert!(stderr.contains("missing `# Errors` section"), "{stderr}");
    let public = line_of(source, "pub fn public_digit");
    assert!(
        stderr.contains(&format!("src/lib.rs:{public}:")),
        "{stderr}"
    );
    let private = line_of(source, "fn private_digit");
    assert!(
        !stderr.contains(&format!("src/lib.rs:{private}:")),
        "line {private} is a private function\n{stderr}"
    );
}

/// A crate under the repository's `clippy.toml` that starts a thread through
/// `std::thread::spawn` and through `std::thread::Builder::spawn` fails
/// the gate with `disallowed_methods` at each call, which pins
/// both thread entries.
#[test]
fn disallowed_thread_spawns_fail_the_gate() {
    let source = "\
use std::thread;

pub fn plain() {
    thread::spawn(|| ()).join().unwrap();
}

pub fn built() {
    thread::Builder::new().spawn(|| ()).unwrap().join().unwrap();
}

pub fn unchecked() {
    // SAFETY: the closure borrows nothing, so it outlives no reference.
    let handle = unsafe { thread::Builder::new().spawn_unchecked(|| ()) };
    handle.unwrap().join().unwrap();
}
";
    let (passed, stderr) = clippy_probe("spawn-probe", source);

    assert!(!passed, "{stderr}");
    for (needle, path) in [
        ("thread::spawn(", "std::thread::spawn"),
        (".spawn(|| ())", "std::thread::Builder::spawn"),
        (".spawn_unchecked(", "std::thread::Builder::spawn_unchecked"),
    ] {
        assert_disallowed_method(source, &stderr, needle, path);
    }
}

/// A crate under the repository's `clippy.toml` that reads std's clocks, by
/// call or by passing the method as a function, fails the gate
/// with `disallowed_methods` at each read, which pins the four std entries.
#[test]
fn disallowed_clock_reads_fail_the_gate() {
    let source = "\
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime};

pub fn instant() -> Instant {
    Instant::now()
}

pub fn since(start: Instant) -> Duration {
    start.elapsed()
}

pub fn wall() -> SystemTime {
    SystemTime::now()
}

pub fn wall_since(start: &SystemTime) -> bool {
    SystemTime::elapsed(start).is_ok()
}

pub fn passed(cell: &OnceLock<Instant>) -> Instant {
    *cell.get_or_init(Instant::now)
}
";
    let (passed, stderr) = clippy_probe("clock-probe", source);

    assert!(!passed, "{stderr}");
    for (needle, path) in [
        ("    Instant::now()", "std::time::Instant::now"),
        ("start.elapsed()", "std::time::Instant::elapsed"),
        ("    SystemTime::now()", "std::time::SystemTime::now"),
        ("SystemTime::elapsed(", "std::time::SystemTime::elapsed"),
        ("get_or_init(Instant::now)", "std::time::Instant::now"),
    ] {
        assert_disallowed_method(source, &stderr, needle, path);
    }
}

/// A crate under the repository's `clippy.toml` that names std's
/// `HashMap` or `HashSet`, by import, by annotation, by a type-relative call
/// or through the `hash_map` module, fails the gate with
/// `disallowed_types` at each line, which pins both entries.
#[test]
fn disallowed_std_maps_fail_the_gate() {
    let source = "\
use std::collections::HashMap;
use std::collections::HashSet;

pub fn annotated() -> usize {
    let set: std::collections::HashSet<u8> = [1].into_iter().collect();
    set.len()
}

pub fn constructed() -> usize {
    HashMap::<u8, u8>::new().len()
}

pub fn through_module(map: &std::collections::hash_map::HashMap<u8, u8>) -> usize {
    map.len()
}

pub fn imported(set: &HashSet<u8>) -> usize {
    set.len()
}
";
    let (passed, stderr) = clippy_probe("map-probe", source);

    assert!(!passed, "{stderr}");
    for (needle, path) in [
        (
            "use std::collections::HashMap;",
            "std::collections::HashMap",
        ),
        (
            "use std::collections::HashSet;",
            "std::collections::HashSet",
        ),
        (
            "let set: std::collections::HashSet",
            "std::collections::HashSet",
        ),
        ("HashMap::<u8, u8>::new()", "std::collections::HashMap"),
        ("hash_map::HashMap<u8, u8>", "std::collections::HashMap"),
    ] {
        let line = line_of(source, needle);
        let reported = format!("src/lib.rs:{line}:");
        let message = format!("use of a disallowed type `{path}`");
        assert!(
            stderr
                .lines()
                .any(|l| l.starts_with(&reported) && l.contains(&message)),
            "no `{path}` finding at line {line}\n{stderr}"
        );
    }
}

/// A crate under the repository's `clippy.toml` that names `hashbrown`'s
/// `HashMap` or `HashSet`, by import, by annotation or through the `set`
/// module, fails the gate with `disallowed_types` at each line,
/// which pins both entries. The stub has the crate's name and re-exports
/// both types from modules at its root, as `hashbrown` does.
#[test]
fn disallowed_hashbrown_maps_fail_the_gate() {
    let stub = "\
pub mod map {
    pub struct HashMap<K, V>(core::marker::PhantomData<(K, V)>);
}
pub mod set {
    pub struct HashSet<T>(core::marker::PhantomData<T>);
}
pub use map::HashMap;
pub use set::HashSet;
";
    let source = "\
use hashbrown::HashMap;

pub fn imported(_map: &HashMap<u8, u8>) {}

pub fn annotated(_set: &hashbrown::HashSet<u8>) {}

pub fn through_module(_set: &hashbrown::set::HashSet<u8>) {}
";
    let (passed, stderr) =
        clippy_probe_with_stub("hashbrown-probe", source, Some(("hashbrown", stub)));

    assert!(!passed, "{stderr}");
    for (needle, path) in [
        ("use hashbrown::HashMap;", "hashbrown::HashMap"),
        ("_map: &HashMap<u8, u8>", "hashbrown::HashMap"),
        ("_set: &hashbrown::HashSet", "hashbrown::HashSet"),
        ("set::HashSet<u8>", "hashbrown::HashSet"),
    ] {
        let line = line_of(source, needle);
        let reported = format!("src/lib.rs:{line}:");
        let message = format!("use of a disallowed type `{path}`");
        assert!(
            stderr
                .lines()
                .any(|l| l.starts_with(&reported) && l.contains(&message)),
            "no `{path}` finding at line {line}\n{stderr}"
        );
    }
}

/// An alias over std's map with another hasher, defined under an `expect`,
/// passes the gate when it is used as an annotation, through `default`,
/// through `collect` and through a method call, which is the shape
/// `spate_core::hash` takes.
#[test]
fn std_map_aliases_pass_the_gate() {
    let source = "\
use std::hash::{BuildHasherDefault, DefaultHasher};

#[expect(clippy::disallowed_types, reason = \"the alias is the one sanctioned spelling\")]
pub type Map<K, V> = std::collections::HashMap<K, V, BuildHasherDefault<DefaultHasher>>;

#[expect(clippy::disallowed_types, reason = \"the alias is the one sanctioned spelling\")]
pub type Set<T> = std::collections::HashSet<T, BuildHasherDefault<DefaultHasher>>;

pub fn used() -> usize {
    let mut map: Map<u8, u8> = Map::default();
    map.insert(1, 1);
    let set = [1u8].into_iter().collect::<Set<_>>();
    map.len() + set.len()
}
";
    let (passed, stderr) = clippy_probe("alias-probe", source);

    assert!(passed, "{stderr}");
}

/// The gate denies warnings through cargo's own setting and keeps going, so
/// one run lists the lints of every crate and then fails.
#[test]
fn clippy_denies_warnings_and_keeps_going() {
    let args = &["--explain", "clippy"];
    support::held(
        args,
        &xtask(args),
        0,
        "cargo --version\n\
         CARGO_BUILD_WARNINGS=\"deny\" cargo clippy --workspace --all-targets --all-features \
         --locked --keep-going\n",
        "",
    );
}

/// A cargo that ignores `build.warnings` would pass a workspace with lints, so
/// the gate stops before it builds.
#[cfg(unix)]
#[test]
fn clippy_refuses_an_old_cargo() {
    let dir = support::Scratch::new("spate-clippy-old-cargo").unwrap();
    support::old_cargo(dir.dir());
    let path = support::path_with(dir.dir());
    let args = &["clippy"];
    let got = support::run(
        args,
        &["GITHUB_ACTIONS"],
        &[("PATH", path.to_str().unwrap())],
    );
    support::held(
        args,
        &got,
        1,
        "",
        "xtask: denying warnings needs cargo 1.97 or later (rustup update stable)\n",
    );
}
