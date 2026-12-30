//! The process-level contract of `cargo xtask doc`: the command it runs.

mod support;

/// Rustdoc denies warnings and keeps going, so one run lists the lints of
/// every crate and then fails.
#[test]
fn doc_denies_warnings_and_keeps_going() {
    let args = &["--explain", "doc"];
    support::held(
        args,
        &support::run(args, &[], &[]),
        0,
        "RUSTDOCFLAGS=\"-D warnings\" cargo doc --workspace --no-deps --all-features --locked \
         --keep-going\n",
        "",
    );
}
