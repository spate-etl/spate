//! `${VAR}` environment interpolation and `${file:/path}` file reads,
//! applied to the raw config text before YAML parsing.
//!
//! Supported forms:
//!
//! | Form | Behavior |
//! |---|---|
//! | `${VAR}` | Substitute the variable; **error** if unset (empty is allowed). |
//! | `${VAR:-default}` | Substitute the variable; use `default` if unset **or empty**. |
//! | `${VAR:?message}` | Substitute the variable; **error** with `message` if unset **or empty**. |
//! | `${file:/path}` | Substitute the file's contents, less one trailing `\n` or `\r\n`; **error** if the file cannot be read or the value is empty. |
//! | `$$` | A literal `$`. |
//!
//! A `$` not followed by `$` or `{` passes through literally. Substitution
//! is applied to the whole text, including YAML comments and quoted
//! strings; there is no YAML-aware skipping.
//! Variable names are `[A-Za-z0-9_]+`; a default, message or path runs to
//! the first `}` (no nesting). A `${file:…}` path is absolute, so `${file}`,
//! `${file:-default}` and `${file:?message}` stay forms of a variable named
//! `file`. A file is read each time its form occurs, during the load.
//!
//! # Verbatim splicing and YAML-special characters
//!
//! Substitution happens on the raw text *before* YAML parsing, so a
//! substituted value is not escaped for YAML, and is not interpolated
//! again. A value that contains a
//! **newline or carriage return** is rejected with an
//! [`InterpolationError`](ConfigError::Interpolation). It would change the
//! document structure (start a sibling key, break out of a quoted scalar) and
//! quoting the site cannot rescue it. Multi-line material such as a PEM key
//! goes in a key that takes a file path.
//!
//! Other YAML-significant characters (`#`, `:`, `"`, leading `-`, `{`, `}`,
//! ...) inside a value are **your** responsibility to contain; quote the
//! interpolation site so the value lands in a quoted scalar. For example a
//! password `p@ss #1` must be written `password: "${PASSWORD}"`, not
//! `password: ${PASSWORD}` (where ` #1` would become a YAML comment).

use super::ConfigError;

/// Interpolate against the process environment.
pub(super) fn interpolate(input: &str) -> Result<String, ConfigError> {
    interpolate_with(input, |name| std::env::var(name).ok())
}

/// Interpolate with an explicit lookup function.
pub(super) fn interpolate_with<F>(input: &str, lookup: F) -> Result<String, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;

    while i < bytes.len() {
        // Copy everything up to the next `$` in one shot.
        let Some(rel) = input[i..].find('$') else {
            out.push_str(&input[i..]);
            break;
        };
        let dollar = i + rel;
        out.push_str(&input[i..dollar]);

        // `$$` escape.
        if bytes.get(dollar + 1) == Some(&b'$') {
            out.push('$');
            i = dollar + 2;
            continue;
        }
        // Bare `$` (not an interpolation opener) passes through.
        if bytes.get(dollar + 1) != Some(&b'{') {
            out.push('$');
            i = dollar + 1;
            continue;
        }

        // `${NAME ...`
        let name_start = dollar + 2;
        let mut j = name_start;
        while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
            j += 1;
        }
        if j == name_start {
            return Err(err_at(
                input,
                dollar,
                "empty or invalid variable name after `${`",
            ));
        }
        let name = &input[name_start..j];

        let (value, close, file) = match bytes.get(j) {
            // `${NAME}` is required, and empty is allowed.
            Some(b'}') => match lookup(name) {
                Some(v) => (v, j, None),
                None => {
                    return Err(err_at(
                        input,
                        dollar,
                        format!(
                            "undefined environment variable `{name}` (use `${{{name}:-default}}` to provide a fallback)"
                        ),
                    ));
                }
            },
            Some(b':') => {
                let op = *bytes
                    .get(j + 1)
                    .ok_or_else(|| unclosed(input, dollar, name))?;
                match op {
                    b'/' if name == FILE => {
                        let path_start = j + 1;
                        let close = closing_brace(input, path_start, dollar, name)?;
                        let path = &input[path_start..close];
                        (read_file(input, dollar, path)?, close, Some(path))
                    }
                    // For `${NAME:-default}` and `${NAME:?message}`, unset or
                    // empty triggers the operator.
                    b'-' | b'?' => {
                        let arg_start = j + 2;
                        let close = closing_brace(input, arg_start, dollar, name)?;
                        let arg = &input[arg_start..close];
                        match (op, lookup(name).filter(|v| !v.is_empty())) {
                            (_, Some(v)) => (v, close, None),
                            (b'-', None) => (arg.to_owned(), close, None),
                            (_, None) => {
                                return Err(err_at(
                                    input,
                                    dollar,
                                    format!(
                                        "required environment variable `{name}` is not set: {arg}"
                                    ),
                                ));
                            }
                        }
                    }
                    _ if name == FILE => {
                        return Err(err_at(
                            input,
                            dollar,
                            "`${file:…}` needs an absolute path, starting with `/`",
                        ));
                    }
                    _ => {
                        return Err(err_at(
                            input,
                            dollar,
                            format!("malformed interpolation for `{name}`: expected `:-` or `:?`"),
                        ));
                    }
                }
            }
            _ => return Err(unclosed(input, dollar, name)),
        };

        // A newline or carriage return spliced verbatim into the raw text
        // changes the YAML structure (it can start a sibling key or break out
        // of a quoted scalar), so an injected value could add or alter config
        // keys. Quoting the interpolation site cannot save a value containing
        // these, so reject them outright.
        if value.contains(['\n', '\r']) {
            let subject = file.map_or_else(|| format!("`{name}`"), |p| format!("file `{p}`"));
            return Err(err_at(
                input,
                dollar,
                format!(
                    "interpolated value for {subject} contains a newline or carriage \
                     return, which would corrupt the YAML structure; a multi-line \
                     value goes in a key that takes a file path"
                ),
            ));
        }

        out.push_str(&value);
        i = close + 1;
    }

    Ok(out)
}

/// The `${file:…}` scheme name.
const FILE: &str = "file";

/// The offset of the first `}` at or after `from`.
fn closing_brace(
    input: &str,
    from: usize,
    dollar: usize,
    name: &str,
) -> Result<usize, ConfigError> {
    input[from..]
        .find('}')
        .map(|o| from + o)
        .ok_or_else(|| unclosed(input, dollar, name))
}

/// Read a `${file:…}` value. The error names the path and never the contents.
fn read_file(input: &str, dollar: usize, path: &str) -> Result<String, ConfigError> {
    let mut value = std::fs::read_to_string(path)
        .map_err(|e| err_at(input, dollar, format!("cannot read file `{path}`: {e}")))?;
    // `echo secret > file` ends the file with a line break.
    if value.ends_with('\n') {
        value.pop();
        if value.ends_with('\r') {
            value.pop();
        }
    }
    if value.is_empty() {
        return Err(err_at(input, dollar, format!("file `{path}` is empty")));
    }
    Ok(value)
}

fn unclosed(input: &str, offset: usize, name: &str) -> ConfigError {
    err_at(
        input,
        offset,
        format!("unclosed interpolation for `{name}` (missing `}}`)"),
    )
}

fn err_at(input: &str, offset: usize, reason: impl Into<String>) -> ConfigError {
    let before = &input[..offset];
    let line = before.matches('\n').count() + 1;
    let column = offset - before.rfind('\n').map_or(0, |p| p + 1) + 1;
    ConfigError::Interpolation {
        line,
        column,
        reason: reason.into(),
    }
}

/// A temporary file holding `contents`, and the `${file:…}` form naming it.
#[cfg(test)]
pub(super) fn secret_file(contents: &[u8]) -> (tempfile::NamedTempFile, String) {
    use std::io::Write as _;
    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    file.write_all(contents).expect("write temp file");
    let form = format!("${{file:{}}}", file.path().display());
    (file, form)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::FastMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: FastMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| map.get(name).cloned()
    }

    fn run(input: &str, pairs: &[(&str, &str)]) -> Result<String, ConfigError> {
        interpolate_with(input, env(pairs))
    }

    #[test]
    fn substitutes_set_variables() {
        assert_eq!(
            run("brokers: ${KAFKA}", &[("KAFKA", "k1:9092")]).unwrap(),
            "brokers: k1:9092"
        );
    }

    #[test]
    fn bare_requires_variable_but_allows_empty() {
        assert_eq!(run("x: '${E}'", &[("E", "")]).unwrap(), "x: ''");
        let err = run("x: ${MISSING}", &[]).unwrap_err();
        assert!(
            err.to_string()
                .contains("undefined environment variable `MISSING`")
        );
        assert!(err.to_string().contains("line 1, column 4"));
    }

    #[test]
    fn default_applies_when_unset_or_empty() {
        assert_eq!(run("${P:-9090}", &[]).unwrap(), "9090");
        assert_eq!(run("${P:-9090}", &[("P", "")]).unwrap(), "9090");
        assert_eq!(run("${P:-9090}", &[("P", "8080")]).unwrap(), "8080");
        assert_eq!(run("${P:-}", &[]).unwrap(), "");
    }

    #[test]
    fn required_operator_errors_with_message() {
        let err = run("key: ${SECRET:?set SECRET in the pod env}", &[]).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("SECRET"));
        assert!(text.contains("set SECRET in the pod env"));
        assert_eq!(run("${S:?msg}", &[("S", "v")]).unwrap(), "v");
    }

    #[test]
    fn dollar_escapes_and_passthrough() {
        assert_eq!(run("cost: $$5", &[]).unwrap(), "cost: $5");
        assert_eq!(run("regex: ^a$ then", &[]).unwrap(), "regex: ^a$ then");
        assert_eq!(run("$", &[]).unwrap(), "$");
        assert_eq!(run("$$$$", &[]).unwrap(), "$$");
    }

    #[test]
    fn substitutes_inside_quoted_strings_and_comments() {
        assert_eq!(
            run("a: \"${V}\" # uses ${V:-fallback}", &[("V", "x")]).unwrap(),
            "a: \"x\" # uses x"
        );
    }

    #[test]
    fn multiple_and_adjacent_interpolations() {
        assert_eq!(run("${A}${B:-b}/${A}", &[("A", "a")]).unwrap(), "ab/a");
    }

    #[test]
    fn malformed_forms_error_with_position() {
        for (input, needle) in [
            ("x:\n  y: ${}", "empty or invalid variable name"),
            ("${VAR", "unclosed interpolation for `VAR`"),
            ("${VAR:-no_close", "unclosed interpolation for `VAR`"),
            ("${VAR:x}", "expected `:-` or `:?`"),
            ("${VAR:", "unclosed interpolation for `VAR`"),
            ("${file:/run/secrets/x", "unclosed interpolation for `file`"),
        ] {
            let err = run(input, &[("VAR", "v")]).unwrap_err();
            assert!(
                err.to_string().contains(needle),
                "input {input:?}: expected {needle:?} in {err}"
            );
        }
        // Position points at the `$`, 1-based.
        let err = run("x:\n  y: ${}", &[]).unwrap_err();
        assert!(err.to_string().contains("line 2, column 6"), "{err}");
    }

    #[test]
    fn default_may_contain_any_text_up_to_first_brace() {
        assert_eq!(
            run("${U:-http://h:9000/p?q=1}", &[]).unwrap(),
            "http://h:9000/p?q=1"
        );
        // No nesting: the default ends at the FIRST `}`.
        assert_eq!(run("${A:-${B}}", &[]).unwrap(), "${B}");
    }

    #[test]
    fn values_with_newline_or_cr_are_rejected() {
        // A newline in the value would inject sibling keys / break the scalar.
        let err = run("password: ${SECRET}", &[("SECRET", "p@ss\n  evil: 1")]).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("newline or carriage return"), "{text}");
        assert!(text.contains("a key that takes a file path"), "{text}");
        // A variable keeps a trailing newline, which is refused; only a file
        // value loses one.
        let err = run("password: ${SECRET}", &[("SECRET", "secret\n")]).unwrap_err();
        assert!(
            err.to_string()
                .contains("value for `SECRET` contains a newline"),
            "{err}"
        );
        // A carriage return is rejected too.
        let err = run("password: ${SECRET}", &[("SECRET", "a\rb")]).unwrap_err();
        assert!(
            err.to_string().contains("newline or carriage return"),
            "{err}"
        );
        // A default value carrying a newline is rejected as well.
        let err = run("x: ${MISSING:-a\nb}", &[]).unwrap_err();
        assert!(
            err.to_string().contains("newline or carriage return"),
            "{err}"
        );
        // Single-line values with other special characters still substitute
        // (the config author must quote the site; see the module docs).
        assert_eq!(
            run("x: \"${OK}\"", &[("OK", "p@ss #1")]).unwrap(),
            "x: \"p@ss #1\""
        );
    }

    #[test]
    fn utf8_text_survives() {
        assert_eq!(
            run("name: caf\u{e9} ${V:-\u{1f680} default}", &[]).unwrap(),
            "name: caf\u{e9} \u{1f680} default"
        );
    }

    #[test]
    fn file_form_substitutes_contents() {
        let (_file, form) = secret_file(b"s3cr3t");
        assert_eq!(
            run(&format!("password: \"{form}\""), &[]).unwrap(),
            "password: \"s3cr3t\""
        );
    }

    #[test]
    fn file_form_strips_one_trailing_newline() {
        for (contents, expected) in [
            (&b"a\n"[..], "a"),
            (b"a\r\n", "a"),
            (b"a", "a"),
            (b"a  \n", "a  "),
        ] {
            let (_file, form) = secret_file(contents);
            assert_eq!(run(&form, &[]).unwrap(), expected, "{contents:?}");
        }
    }

    #[test]
    fn file_form_refuses_an_empty_value() {
        for contents in [&b""[..], b"\n", b"\r\n"] {
            let (file, form) = secret_file(contents);
            let err = run(&form, &[]).unwrap_err().to_string();
            let named = format!("file `{}` is empty", file.path().display());
            assert!(err.contains(&named), "{contents:?}: {err}");
        }
    }

    /// A line break left after the one trailing newline is refused, and the
    /// error names the file without its contents.
    #[test]
    fn file_form_refuses_any_other_newline() {
        for contents in [&b"hunter2\n\n"[..], b"hunter2\nb", b"hunter2\r"] {
            let (file, form) = secret_file(contents);
            let err = run(&format!("x: {form}"), &[]).unwrap_err().to_string();
            let named = format!("file `{}` contains a newline", file.path().display());
            assert!(err.contains(&named), "{contents:?}: {err}");
            assert!(!err.contains("hunter2"), "{err}");
        }
    }

    #[test]
    fn file_form_errors_name_path_and_position() {
        let dir = tempfile::tempdir().unwrap();
        let (invalid_file, invalid) = secret_file(b"\xffhunter2");
        let missing = "/nonexistent/spate-secret";
        for (form, path) in [
            (format!("${{file:{missing}}}"), missing.to_owned()),
            (
                format!("${{file:{}}}", dir.path().display()),
                dir.path().display().to_string(),
            ),
            (invalid, invalid_file.path().display().to_string()),
        ] {
            let err = run(&format!("x:\n  y: {form}"), &[])
                .unwrap_err()
                .to_string();
            assert!(err.contains(&format!("cannot read file `{path}`")), "{err}");
            assert!(err.contains("line 2, column 6"), "{err}");
            assert!(!err.contains("hunter2"), "{err}");
        }
    }

    #[test]
    fn file_form_needs_an_absolute_path() {
        for input in ["${file:run/secrets/x}", "${file:}"] {
            let err = run(input, &[]).unwrap_err().to_string();
            assert!(err.contains("needs an absolute path"), "{input}: {err}");
        }
        let err = run("${OTHER:/x}", &[]).unwrap_err().to_string();
        assert!(err.contains("expected `:-` or `:?`"), "{err}");
    }

    /// A Kubernetes Secret volume presents each key as a symlink.
    #[cfg(unix)]
    #[test]
    fn file_form_follows_a_symlink() {
        use std::os::unix::fs::symlink;
        let (target, _) = secret_file(b"s3cr3t\n");
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("password");
        symlink(target.path(), &link).unwrap();
        let form = format!("${{file:{}}}", link.display());
        assert_eq!(run(&form, &[]).unwrap(), "s3cr3t");
    }

    #[test]
    fn file_contents_are_spliced_verbatim() {
        let (_file, form) = secret_file(b"${HOME}$$");
        assert_eq!(run(&form, &[]).unwrap(), "${HOME}$$");
    }

    #[test]
    fn a_variable_named_file_keeps_its_forms() {
        assert_eq!(run("${file}", &[("file", "v")]).unwrap(), "v");
        assert_eq!(run("${file:-d}", &[]).unwrap(), "d");
        assert_eq!(run("${file:?m}", &[("file", "v")]).unwrap(), "v");
        let err = run("${FILE:/x}", &[]).unwrap_err().to_string();
        assert!(err.contains("expected `:-` or `:?`"), "{err}");
    }

    mod properties {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            /// For text containing no `$`, interpolation is the identity.
            #[test]
            fn dollar_free_text_is_identity(s in "[^$]*") {
                prop_assert_eq!(run(&s, &[]).unwrap(), s);
            }

            /// Escaping every `$` as `$$` round-trips arbitrary text.
            #[test]
            fn escaped_text_round_trips(s in ".*") {
                let escaped = s.replace('$', "$$");
                prop_assert_eq!(run(&escaped, &[]).unwrap(), s);
            }
        }
    }
}
