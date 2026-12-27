use serde_json::{Value, json};

use super::*;

/// Ids in the fixture: the crate root, then what each test adds.
const ROOT: u32 = 0;
/// `foldhash::fast::FixedState`, from a 0.x crate.
const FOLDHASH: u32 = 100;
/// `metrics::handles::Counter`, from a 0.x crate INV-6 excuses.
const METRICS: u32 = 101;
/// `yaml_serde::value::Value`, the item INV-6 excuses.
const YAML_VALUE: u32 = 102;
/// `yaml_serde::mapping::Mapping`, an item of the same crate it does not.
const YAML_MAPPING: u32 = 103;
/// `serde_core::ser::Serialize`, from a 1.x crate.
const SERDE: u32 = 104;
/// `core::fmt::Debug`, from the toolchain.
const DEBUG: u32 = 105;
/// `spate_core::record::Record`, from the workspace.
const RECORD: u32 = 106;
/// `metrics::Counter` again, from a second version of that crate.
const METRICS_1: u32 = 107;
/// An id rustdoc describes nowhere.
const MISSING: u32 = 999;

/// A written path to `id`, as rustdoc gives one.
fn path(id: u32) -> Value {
    json!({"path": "Written", "id": id, "args": null})
}

/// A type that is a path to `id`.
fn typed(id: u32) -> Value {
    json!({"resolved_path": path(id)})
}

/// A trait bound on `id`.
fn bound(id: u32) -> Value {
    json!({"trait_bound": {"trait": path(id), "generic_params": [], "modifier": "none"}})
}

fn function(output: Value, params: Value, predicates: Value) -> Value {
    json!({"function": {
        "sig": {"inputs": [], "output": output},
        "generics": {"params": params, "where_predicates": predicates},
    }})
}

/// An impl of `trait_id` for `target`.
fn implementation(trait_id: u32, target: Value) -> Value {
    json!({"impl": {
        "generics": {"params": [], "where_predicates": []},
        "trait": path(trait_id),
        "for": target,
        "items": [],
        "is_synthetic": false,
        "blanket_impl": null,
    }})
}

/// One crate's rustdoc JSON. Each entry is an id, a name and an `inner`, and
/// `top` lists the ids in the root module.
fn doc(top: &[u32], items: &[(u32, &str, Value)]) -> Value {
    let mut index = serde_json::Map::new();
    let root = json!({"module": {"items": top, "is_crate": true}});
    for (id, name, inner) in items.iter().chain([&(ROOT, "krate", root)]) {
        let name = (!name.is_empty()).then_some(*name);
        index.insert(
            id.to_string(),
            json!({"crate_id": 0, "name": name, "inner": inner}),
        );
    }
    json!({
        "format_version": FORMAT,
        "root": ROOT,
        "index": index,
        "paths": {
            "100": {"crate_id": 1, "path": ["foldhash", "fast", "FixedState"]},
            "101": {"crate_id": 2, "path": ["metrics", "handles", "Counter"]},
            "102": {"crate_id": 3, "path": ["yaml_serde", "value", "Value"]},
            "103": {"crate_id": 3, "path": ["yaml_serde", "mapping", "Mapping"]},
            "104": {"crate_id": 4, "path": ["serde_core", "ser", "Serialize"]},
            "105": {"crate_id": 5, "path": ["core", "fmt", "Debug"]},
            "106": {"crate_id": 6, "path": ["spate_core", "record", "Record"]},
            "107": {"crate_id": 7, "path": ["metrics", "Counter"]},
        },
        "external_crates": {
            "1": {"name": "foldhash", "path": "/t/libfoldhash.rmeta"},
            "2": {"name": "metrics", "path": "/t/libmetrics-a.rmeta"},
            "3": {"name": "yaml_serde", "path": "/t/libyaml_serde.rmeta"},
            "4": {"name": "serde_core", "path": "/t/libserde_core.rmeta"},
            "5": {"name": "core", "path": "/r/lib/rustlib/host/lib/libcore.rmeta"},
            "6": {"name": "spate_core", "path": "/t/libspate_core.rmeta"},
            "7": {"name": "metrics", "path": "/t/libmetrics-b.rmeta"},
        },
    })
}

/// Cargo's messages for the crates `doc` names.
const MESSAGES: &str = r#"{"reason":"build-script-executed","package_id":"x"}
{"reason":"compiler-artifact","package_id":"registry+https://i#foldhash@0.2.0","filenames":["/t/libfoldhash.rlib","/t/libfoldhash.rmeta"]}
{"reason":"compiler-artifact","package_id":"registry+https://i#metrics@0.24.6","filenames":["/t/libmetrics-a.rmeta"]}
{"reason":"compiler-artifact","package_id":"registry+https://i#metrics@1.0.0","filenames":["/t/libmetrics-b.rmeta"]}
{"reason":"compiler-artifact","package_id":"registry+https://i#yaml_serde@0.10.4","filenames":["/t/libyaml_serde.rmeta"]}
{"reason":"compiler-artifact","package_id":"registry+https://i#serde_core@1.0.230","filenames":["/t/libserde_core.rmeta"]}
{"reason":"compiler-artifact","package_id":"path+file:///w/crates/spate-core#0.6.0","filenames":["/t/libspate_core.rmeta"]}
{"reason":"build-finished","success":true}
"#;

/// The page `judged` reads its exceptions from.
const PAGE: &str = "- <Anchor id=\"inv-6\" />**INV-6 — a rule.** Exceptions:\n  \
                    `metrics` and `yaml_serde::Value`. The rest is prose.\n";

fn read(doc: &Value) -> Result<BTreeSet<Reference>, String> {
    references_in(&doc.to_string(), &versions(MESSAGES).unwrap())
}

/// The problems with `doc` as the API of `name`. The exceptions no item uses
/// are left out, since most fixtures hold one item.
fn judged(name: &str, doc: &Value) -> Vec<String> {
    let references = BTreeMap::from([(name.to_owned(), read(doc).unwrap())]);
    judge(&references, &exceptions(PAGE).unwrap())
        .into_iter()
        .filter(|p| !p.starts_with("INV-6 excuses"))
        .collect()
}

/// The problem text for `item` naming the foldhash type.
fn foldhash(item: &str, place: &str) -> Vec<String> {
    vec![format!(
        "{item} names foldhash::fast::FixedState in {place}, from foldhash 0.2.0, a 0.x crate \
         (INV-6)"
    )]
}

const API: &str = "its public API";
const BOUND: &str = "a trait bound";

/// Each place a core item can name a type outside a trait bound.
#[test]
fn the_core_is_judged_on_every_place_an_item_names_a_type() {
    let none = json!([]);
    let cases = [
        (
            "a return type",
            doc(
                &[1],
                &[(1, "f", function(typed(FOLDHASH), none.clone(), none))],
            ),
            "krate::f",
        ),
        (
            "a type alias",
            doc(
                &[1],
                &[(1, "Alias", json!({"type_alias": {"type": typed(FOLDHASH)}}))],
            ),
            "krate::Alias",
        ),
        (
            "a struct field",
            doc(
                &[1],
                &[
                    (
                        1,
                        "S",
                        json!({"struct": {"kind": {"plain": {"fields": [2]}}, "impls": []}}),
                    ),
                    (2, "field", json!({"struct_field": typed(FOLDHASH)})),
                ],
            ),
            "krate::S::field",
        ),
        (
            "a tuple field after a private one",
            doc(
                &[1],
                &[
                    (
                        1,
                        "S",
                        json!({"struct": {"kind": {"tuple": [null, 2]}, "impls": []}}),
                    ),
                    (2, "1", json!({"struct_field": typed(FOLDHASH)})),
                ],
            ),
            "krate::S::1",
        ),
        (
            "a union field",
            doc(
                &[1],
                &[
                    (1, "U", json!({"union": {"fields": [2], "impls": []}})),
                    (2, "field", json!({"struct_field": typed(FOLDHASH)})),
                ],
            ),
            "krate::U::field",
        ),
        (
            "a tuple variant",
            doc(
                &[1],
                &[
                    (1, "E", json!({"enum": {"variants": [2], "impls": []}})),
                    (2, "V", json!({"variant": {"kind": {"tuple": [3]}}})),
                    (3, "0", json!({"struct_field": typed(FOLDHASH)})),
                ],
            ),
            "krate::E::V::0",
        ),
        (
            "a struct variant",
            doc(
                &[1],
                &[
                    (1, "E", json!({"enum": {"variants": [2], "impls": []}})),
                    (
                        2,
                        "V",
                        json!({"variant": {"kind": {"struct": {"fields": [3]}}}}),
                    ),
                    (3, "field", json!({"struct_field": typed(FOLDHASH)})),
                ],
            ),
            "krate::E::V::field",
        ),
        (
            "a trait's associated type",
            doc(
                &[1],
                &[
                    (
                        1,
                        "T",
                        json!({"trait": {"items": [2], "bounds": [], "implementations": []}}),
                    ),
                    (2, "Out", json!({"assoc_type": {"type": typed(FOLDHASH)}})),
                ],
            ),
            "krate::T::Out",
        ),
        (
            "a trait implemented on a type",
            doc(
                &[1],
                &[
                    (1, "S", json!({"struct": {"kind": "unit", "impls": [2]}})),
                    (2, "", implementation(FOLDHASH, typed(RECORD))),
                ],
            ),
            "krate::S",
        ),
        (
            "a method",
            doc(
                &[1],
                &[
                    (1, "S", json!({"struct": {"kind": "unit", "impls": [2]}})),
                    (
                        2,
                        "",
                        json!({"impl": {
                            "trait": null, "for": typed(RECORD), "items": [3],
                            "is_synthetic": false, "blanket_impl": null,
                        }}),
                    ),
                    (3, "m", function(typed(FOLDHASH), json!([]), json!([]))),
                ],
            ),
            "krate::S::m",
        ),
        (
            "a re-export",
            doc(
                &[1],
                &[(
                    1,
                    "",
                    json!({"use": {"name": "State", "id": FOLDHASH, "is_glob": false}}),
                )],
            ),
            "krate::State",
        ),
        (
            "a nested module",
            doc(
                &[1],
                &[
                    (1, "m", json!({"module": {"items": [2]}})),
                    (2, "f", function(typed(FOLDHASH), json!([]), json!([]))),
                ],
            ),
            "krate::m::f",
        ),
    ];
    for (label, doc, item) in cases {
        assert_eq!(judged(CORE, &doc), foldhash(item, API), "{label}");
        assert_eq!(judged("spate-kafka", &doc), [""; 0], "{label}");
    }
}

/// Each way to write a trait bound is judged in the core and in a connector.
#[test]
fn every_crate_is_judged_on_its_trait_bounds() {
    let params =
        json!([{"name": "T", "kind": {"type": {"bounds": [bound(FOLDHASH)], "default": null}}}]);
    let predicate =
        json!([{"bound_predicate": {"type": {"generic": "T"}, "bounds": [bound(FOLDHASH)]}}]);
    let dynamic = json!({"dyn_trait": {"traits": [{"trait": path(FOLDHASH)}], "lifetime": null}});
    let cases = [
        ("T: Trait", function(Value::Null, params, json!([]))),
        (
            "a where clause",
            function(Value::Null, json!([]), predicate),
        ),
        (
            "impl Trait",
            function(
                json!({"impl_trait": [bound(FOLDHASH)]}),
                json!([]),
                json!([]),
            ),
        ),
        ("dyn Trait", function(dynamic, json!([]), json!([]))),
        (
            "a supertrait",
            json!({"trait": {"items": [], "bounds": [bound(FOLDHASH)], "implementations": []}}),
        ),
    ];
    for (label, inner) in cases {
        let doc = doc(&[1], &[(1, "x", inner)]);
        for name in [CORE, "spate-kafka"] {
            assert_eq!(
                judged(name, &doc),
                foldhash("krate::x", BOUND),
                "{label} in {name}"
            );
        }
    }
}

/// A blanket impl of a local trait is on the trait, and its bound is judged.
#[test]
fn a_local_blanket_impl_is_reached_through_its_trait() {
    let mut blanket = implementation(1, json!({"generic": "T"}));
    blanket["impl"]["generics"]["params"] =
        json!([{"name": "T", "kind": {"type": {"bounds": [bound(FOLDHASH)]}}}]);
    let doc = doc(
        &[1],
        &[
            (
                1,
                "Local",
                json!({"trait": {"items": [], "bounds": [], "implementations": [2]}}),
            ),
            (2, "", blanket),
        ],
    );
    assert_eq!(judged("spate-kafka", &doc), foldhash("krate::Local", BOUND));
}

/// The index also holds items no public path leads to.
#[test]
fn an_item_the_root_does_not_reach_is_not_judged() {
    let leak = || function(typed(FOLDHASH), json!([]), json!([]));
    assert_eq!(judged(CORE, &doc(&[], &[(1, "hidden", leak())])), [""; 0]);
    let listed = doc(&[1], &[(1, "leak", leak())]);
    assert_eq!(judged(CORE, &listed), foldhash("krate::leak", API));
}

/// Rustdoc gives a re-exported crate by name, with no id. Two versions of a
/// crate share the name, so each is judged.
#[test]
fn a_re_exported_crate_is_judged() {
    let naming = |name: &str| {
        doc(
            &[1],
            &[(
                1,
                "alias",
                json!({"extern_crate": {"name": name, "rename": "alias"}}),
            )],
        )
    };
    assert_eq!(
        judged(CORE, &naming("foldhash")),
        [
            "krate::alias names foldhash in its public API, from foldhash 0.2.0, a 0.x crate \
             (INV-6)"
        ]
    );
    assert_eq!(judged("spate-kafka", &naming("foldhash")), [""; 0]);
    assert_eq!(judged(CORE, &naming("metrics")), [""; 0]);
    assert_eq!(judged(CORE, &naming("core")), [""; 0]);
    let versions: Vec<String> = read(&naming("metrics"))
        .unwrap()
        .into_iter()
        .map(|r| r.version)
        .collect();
    assert_eq!(versions, ["0.24.6", "1.0.0"]);
    assert_eq!(
        read(&naming("absent")),
        Err("krate::alias re-exports `absent`, a crate rustdoc does not describe".to_owned())
    );
}

/// Rustdoc writes auto traits and copies of blanket impls on every type.
#[test]
fn a_generated_impl_is_not_judged() {
    for (key, value) in [
        ("is_synthetic", json!(true)),
        ("blanket_impl", json!({"generic": "T"})),
    ] {
        let mut generated = implementation(FOLDHASH, typed(RECORD));
        generated["impl"][key] = value;
        let doc = doc(
            &[1],
            &[
                (1, "S", json!({"struct": {"kind": "unit", "impls": [2]}})),
                (2, "", generated),
            ],
        );
        assert_eq!(judged(CORE, &doc), [""; 0], "{key}");
    }
}

/// An item another crate defines is indexed under that crate's id.
#[test]
fn an_indexed_foreign_item_is_not_walked() {
    let mut doc = doc(
        &[1],
        &[(1, "f", function(typed(FOLDHASH), json!([]), json!([])))],
    );
    doc["index"]["1"]["crate_id"] = json!(1);
    assert_eq!(judged(CORE, &doc), [""; 0]);
}

/// A 1.x crate, the toolchain's crates and the workspace's crates pass. The
/// workspace is itself at 0.x.
#[test]
fn only_a_third_party_0x_crate_is_a_problem() {
    for id in [SERDE, DEBUG, RECORD] {
        let doc = doc(&[1], &[(1, "f", function(typed(id), json!([]), json!([])))]);
        assert_eq!(judged(CORE, &doc), [""; 0], "{id}");
    }
}

/// A crate name excuses the crate, and `crate::Item` that item alone.
#[test]
fn an_exception_covers_what_it_names() {
    let naming = |id| doc(&[1], &[(1, "f", function(typed(id), json!([]), json!([])))]);
    assert_eq!(judged(CORE, &naming(METRICS)), [""; 0]);
    assert_eq!(judged(CORE, &naming(YAML_VALUE)), [""; 0]);
    assert_eq!(
        judged(CORE, &naming(YAML_MAPPING)),
        [
            "krate::f names yaml_serde::mapping::Mapping in its public API, from yaml_serde \
             0.10.4, a 0.x crate (INV-6)"
        ]
    );
}

/// An exception the core no longer needs is a problem. A use in another crate
/// does not keep it, and neither does a 1.x version of the crate.
#[test]
fn an_exception_the_core_does_not_use_is_a_problem() {
    let naming = |ids: &[u32]| {
        let outputs: Vec<Value> = ids.iter().map(|id| typed(*id)).collect();
        read(&doc(
            &[1],
            &[(
                1,
                "f",
                function(json!({"tuple": outputs}), json!([]), json!([])),
            )],
        ))
        .unwrap()
    };
    let listed = exceptions(PAGE).unwrap();
    let judge_with = |core: &[u32]| {
        judge(
            &BTreeMap::from([
                (CORE.to_owned(), naming(core)),
                ("spate-kafka".to_owned(), naming(&[METRICS])),
            ]),
            &listed,
        )
    };
    assert_eq!(judge_with(&[METRICS, YAML_VALUE]), [""; 0]);
    let metrics = "INV-6 excuses `metrics`, and spate-core's public API names no such 0.x item";
    assert_eq!(judge_with(&[YAML_VALUE]), [metrics]);
    assert_eq!(judge_with(&[YAML_VALUE, METRICS_1]), [metrics]);
    assert_eq!(
        judge_with(&[METRICS]),
        ["INV-6 excuses `yaml_serde::Value`, and spate-core's public API names no such 0.x item"]
    );
}

/// Two versions of one crate are told apart by the file each was built to.
#[test]
fn a_version_comes_from_the_file_that_was_built() {
    let naming = |id| {
        let found = read(&doc(
            &[1],
            &[(1, "f", function(typed(id), json!([]), json!([])))],
        ));
        found.unwrap().pop_first().unwrap().version
    };
    assert_eq!(naming(METRICS), "0.24.6");
    assert_eq!(naming(METRICS_1), "1.0.0");
}

#[test]
fn a_package_id_gives_its_version_in_either_form() {
    let version = |v: &str| Ok(Origin::Version(v.to_owned()));
    assert_eq!(origin("registry+https://i#a@1.2.3"), version("1.2.3"));
    assert_eq!(origin("git+https://h/a?rev=1#0.4.0"), version("0.4.0"));
    assert_eq!(origin("path+file:///w/a#0.6.0"), Ok(Origin::Workspace));
    assert_eq!(
        origin("a 1.2.3"),
        Err("cargo's package id `a 1.2.3` holds no version".to_owned())
    );
}

/// An id nothing describes is an error, except in the `for` type of an impl,
/// where it names a private item.
#[test]
fn an_id_rustdoc_does_not_describe_is_an_error() {
    let returned = doc(
        &[1],
        &[(1, "f", function(typed(MISSING), json!([]), json!([])))],
    );
    assert_eq!(
        read(&returned),
        Err(
            "krate::f names an item that rustdoc's JSON leaves out (id 999). It \
             leaves out a `#[doc(hidden)]` item, so \
             document that item or hide krate::f too"
                .to_owned()
        )
    );

    let implemented = |trait_id, target| {
        doc(
            &[1],
            &[
                (
                    1,
                    "Local",
                    json!({"trait": {"items": [], "bounds": [], "implementations": [2]}}),
                ),
                (2, "", implementation(trait_id, target)),
            ],
        )
    };
    let boxed = json!({"resolved_path": {"path": "Box", "id": RECORD, "args":
        {"angle_bracketed": {"args": [{"type": typed(MISSING)}]}}}});
    assert_eq!(read(&implemented(FOLDHASH, boxed)), Ok(BTreeSet::new()));
    assert_eq!(
        read(&implemented(MISSING, typed(RECORD))),
        Err(
            "krate::Local names an item that rustdoc's JSON leaves out (id 999). It \
             leaves out a `#[doc(hidden)]` item, so \
             document that item or hide krate::Local too"
                .to_owned()
        )
    );
}

/// A path to an item that is indexed and has no path of its own is local.
#[test]
fn an_indexed_item_without_a_path_is_described() {
    let doc = doc(
        &[1],
        &[
            (1, "f", function(typed(2), json!([]), json!([]))),
            (2, "Private", json!({"struct": {"kind": "unit"}})),
        ],
    );
    assert_eq!(read(&doc), Ok(BTreeSet::new()));
}

#[test]
fn a_crate_cargo_did_not_report_is_an_error() {
    let naming = doc(
        &[1],
        &[(1, "f", function(typed(FOLDHASH), json!([]), json!([])))],
    );
    assert_eq!(
        references_in(&naming.to_string(), &BTreeMap::new()),
        Err(
            "krate::f names `foldhash`, and cargo reported no package that built \
             /t/libfoldhash.rmeta"
                .to_owned()
        )
    );
}

/// The format is read before the rest, which another format may not hold.
#[test]
fn another_json_format_is_refused() {
    assert_eq!(
        references_in(r#"{"format_version":60}"#, &BTreeMap::new()),
        Err(
            "rustdoc wrote JSON format 60, and this check reads 61. Compare the two in \
             rustdoc's `rustdoc-json-types`, then change `FORMAT` in \
             xtask/src/checks/public_deps.rs"
                .to_owned()
        )
    );
}

#[test]
fn the_exceptions_are_the_code_spans_of_their_sentence() {
    let names = |page: &str| -> Result<Vec<String>, String> {
        Ok(exceptions(page)?.iter().map(Exception::name).collect())
    };
    let inv = |text: &str| format!("- <Anchor id=\"inv-6\" />{text}\n- <Anchor id=\"inv-7\" />");
    assert_eq!(names(PAGE).unwrap(), ["metrics", "yaml_serde::Value"]);

    let none = "INV-6 in docs/developer/invariants.md needs one `Exceptions:` sentence, which lists the \
                excused names";
    let elsewhere = format!("{} Exceptions: `metrics`.", inv("A rule."));
    for page in [
        inv("A rule."),
        inv("Exceptions: `a`. Exceptions: `b`."),
        elsewhere,
    ] {
        assert_eq!(names(&page).unwrap_err(), none, "{page}");
    }
    assert_eq!(
        names(&inv("Exceptions: none. `metrics` is prose.")).unwrap_err(),
        "the `Exceptions:` sentence of INV-6 in docs/developer/invariants.md names nothing in backticks"
    );
    for name in ["a::b::C", "a b", "a::", ""] {
        assert_eq!(
            names(&inv(&format!("Exceptions: `{name}`."))).unwrap_err(),
            format!("INV-6 excuses `{name}`, which is neither `crate` nor `crate::Item`")
        );
    }
    assert_eq!(
        names("").unwrap_err(),
        "docs/developer/invariants.md has no INV-6"
    );
}

/// The committed page names at least one exception in the form this reads.
#[test]
fn the_committed_invariant_parses() {
    let page = std::fs::read_to_string(crate::repo_root().unwrap().join(INVARIANTS)).unwrap();
    assert!(!exceptions(&page).unwrap().is_empty());
}

/// The library crates are read, and the proc-macro crate and the unpublished
/// members are not.
#[test]
fn the_publishable_library_crates_are_read() {
    let crates = libraries(&crate::repo_root().unwrap()).unwrap();
    for name in [CORE, "spate", "spate-kafka"] {
        assert!(crates.iter().any(|c| c == name), "{crates:?}");
    }
    for name in ["spate-clickhouse-derive", "spate-xtask"] {
        assert!(!crates.iter().any(|c| c == name), "{crates:?}");
    }
}

#[test]
fn the_build_has_a_target_directory_of_its_own() {
    for (inherited, dir) in [
        (None, "target/public-deps"),
        (Some(""), "target/public-deps"),
        (Some("/elsewhere"), "/elsewhere/public-deps"),
    ] {
        assert_eq!(target_dir(inherited), Path::new(dir));
    }
}
