//! What the table generators of the documentation site share: finding the pages
//! and the source, reading a doc comment and a type, and writing the files.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use pulldown_cmark::{Event, LinkType, Parser, Tag};
use syn::{Attribute, Expr, Lit, Meta, Type};

use crate::run::{Error, Outcome};

/// This module, as an error names it.
const HERE: &str = "xtask/src/commands/doc_tables.rs";

/// The site's docs root, as a doc comment links it.
const SITE_DOCS: &str = "https://spate.kainth.dev/docs/";

/// Every file under `dir` with the extension `ext`, sorted within a directory.
pub(super) fn files(dir: &Path, ext: &str) -> Result<Vec<PathBuf>, Error> {
    let mut out = Vec::new();
    for path in entries(dir)? {
        if path.is_dir() {
            out.extend(files(&path, ext)?);
        } else if path.extension().is_some_and(|e| e == ext) {
            out.push(path);
        }
    }
    Ok(out)
}

/// The paths directly under `dir`, sorted.
pub(super) fn entries(dir: &Path) -> Result<Vec<PathBuf>, Error> {
    let io = |e: std::io::Error| Error::msg(format!("{}: {e}", dir.display()));
    let mut out = std::fs::read_dir(dir)
        .map_err(io)?
        .map(|entry| entry.map(|e| e.path()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(io)?;
    out.sort();
    Ok(out)
}

/// The names that the `import` lines of one page take from the generated
/// directory `dir`. A name becomes a file name, so it has to be a Rust
/// identifier. `what` says in an error what the file is named after.
pub(super) fn imports(page: &str, dir: &str, what: &str) -> Result<Vec<String>, String> {
    page.lines()
        .filter(|line| line.starts_with("import "))
        .filter_map(|line| line.split_once(&format!("/{dir}/")))
        .map(|(_, rest)| {
            let target = rest.split(['\'', '"']).next().unwrap_or(rest);
            target
                .strip_suffix(".mdx")
                .filter(|name| syn::parse_str::<syn::Ident>(name).is_ok())
                .map(str::to_owned)
                .ok_or_else(|| format!("imports `{dir}/{target}`, which is not `<{what}>.mdx`"))
        })
        .collect()
}

/// Writes `tables` under `dir`, then removes every other file there.
pub(super) fn write(dir: &Path, tables: &BTreeMap<String, String>) -> Outcome {
    let io = |path: &Path, e: std::io::Error| Error::msg(format!("{}: {e}", path.display()));
    std::fs::create_dir_all(dir).map_err(|e| io(dir, e))?;
    let mut kept = BTreeSet::new();
    for (name, text) in tables {
        let path = dir.join(format!("{name}.mdx"));
        std::fs::write(&path, text).map_err(|e| io(&path, e))?;
        kept.insert(path);
    }
    for path in entries(dir)? {
        if !kept.contains(&path) {
            std::fs::remove_file(&path).map_err(|e| io(&path, e))?;
        }
    }
    Ok(())
}

pub(super) fn at(root: &Path, file: &Path, why: &str) -> Error {
    let file = file.strip_prefix(root).unwrap_or(file);
    Error::msg(format!("{}: {why}", file.display()))
}

/// A doc comment as one table cell.
pub(super) fn description(attrs: &[Attribute]) -> Result<String, String> {
    let mut lines = Vec::new();
    for attr in attrs.iter().filter(|a| a.path().is_ident("doc")) {
        let Meta::NameValue(meta) = &attr.meta else {
            return Err(unread("`#[doc(…)]`", HERE));
        };
        let Expr::Lit(syn::ExprLit {
            lit: Lit::Str(line),
            ..
        }) = &meta.value
        else {
            return Err(unread("a `#[doc]` that is not text", HERE));
        };
        lines.push(line.value().trim().to_owned());
    }
    let text = lines.join("\n");
    if text.trim().is_empty() {
        return Err("has no doc comment, which the site shows as its description".to_owned());
    }

    let mut paragraphs = 0;
    for event in Parser::new(&text) {
        match event {
            Event::Start(Tag::Paragraph) => paragraphs += 1,
            Event::Start(Tag::Link {
                link_type: LinkType::Autolink | LinkType::Email,
                dest_url,
                ..
            }) => {
                return Err(format!(
                    "links `<{dest_url}>`; write `[text](url)`, because MDX reads a `<` as code"
                ));
            }
            Event::Start(Tag::Link { dest_url, .. }) if !dest_url.starts_with("https://") => {
                return Err(format!(
                    "links `{dest_url}`; write a full URL, because the site cannot resolve \
                     a rustdoc link"
                ));
            }
            Event::Start(Tag::Link { .. } | Tag::Emphasis | Tag::Strong)
            | Event::End(_)
            | Event::Code(_)
            | Event::SoftBreak => {}
            Event::Text(part) => {
                if part.contains(['{', '<']) {
                    return Err(
                        "holds a `{` or a `<` outside a code span, which MDX reads as code"
                            .to_owned(),
                    );
                }
                // A link in brackets alone, such as [`Type`], reads as text.
                if part.contains('[') {
                    return Err("holds a `[` that starts no link with a full URL".to_owned());
                }
            }
            _ => {
                return Err(
                    "holds more than plain text, code spans and links; write one paragraph"
                        .to_owned(),
                );
            }
        }
    }
    if paragraphs != 1 {
        return Err("has more than one paragraph; the site shows one".to_owned());
    }
    Ok(text
        .replace('\n', " ")
        .replace(&format!("]({SITE_DOCS}"), "](/docs/")
        .replace('|', "\\|"))
}

/// The last segment of a type's path.
pub(super) fn ident(ty: &Type) -> Option<String> {
    match ty {
        Type::Path(path) => path.path.segments.last().map(|s| s.ident.to_string()),
        _ => None,
    }
}

/// The type arguments of `ty` when it is the generic type `name`.
pub(super) fn generic(ty: &Type, name: &str) -> Option<Vec<Type>> {
    let Type::Path(path) = ty else { return None };
    let last = path.path.segments.last().filter(|s| s.ident == name)?;
    let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };
    Some(
        args.args
            .iter()
            .filter_map(|arg| match arg {
                syn::GenericArgument::Type(ty) => Some(ty.clone()),
                _ => None,
            })
            .collect(),
    )
}

/// The error for source that a generator does not read. `file` is the module
/// to extend.
pub(super) fn unread(what: &str, file: &str) -> String {
    format!("{what} is not read; extend {file}")
}

#[cfg(test)]
mod tests {
    use super::{description, imports};

    #[test]
    fn only_an_import_of_a_struct_name_is_read() {
        let page = "import A from '../../_options/Demo.mdx';\n\
                    import B from \"../../_options/Other.mdx\"\n\
                    import C from '../_shared/auth.mdx';\n\
                    \x20 import D from '../_options/Indented.mdx';\n\
                    See /_options/Prose.mdx.";
        assert_eq!(
            imports(page, "_options", "Struct"),
            Ok(vec!["Demo".to_owned(), "Other".to_owned()])
        );
        for target in ["../x.mdx", "a/B.mdx", "Demo.md", ".mdx"] {
            assert_eq!(
                imports(
                    &format!("import A from '../_options/{target}';"),
                    "_options",
                    "Struct"
                ),
                Err(format!(
                    "imports `_options/{target}`, which is not `<Struct>.mdx`"
                ))
            );
        }
    }

    #[test]
    fn a_doc_attribute_that_is_not_text_names_this_file() {
        for (attribute, what) in [
            ("#[doc(hidden)]", "`#[doc(…)]`"),
            (
                "#[doc = include_str!(\"a.md\")]",
                "a `#[doc]` that is not text",
            ),
        ] {
            let item: syn::ItemStruct =
                syn::parse_str(&format!("{attribute} struct Demo;")).expect("parses");
            assert_eq!(
                description(&item.attrs),
                Err(format!(
                    "{what} is not read; extend xtask/src/commands/doc_tables.rs"
                ))
            );
        }
    }
}
