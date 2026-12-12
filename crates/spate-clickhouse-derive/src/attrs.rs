//! Syntactic `#[serde(...)]` and `#[clickhouse(...)]` attribute parsing.
//!
//! This reads attribute syntax only, never serde's own attribute types (this
//! crate does not depend on `serde` or `serde_derive`), and tolerates any
//! `serde` key it has no opinion on (`with`, `default`, `deserialize_with`,
//! `bound`, ...): a row struct routinely carries those for its `Deserialize`
//! half or for a custom wire-type conversion, and this derive only cares
//! about naming and serialized presence.

use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{Attribute, Expr, ExprLit, Lit, LitStr, Meta, Path, Token};

/// What this derive needs from a field's `#[serde(...)]` attributes.
#[derive(Default)]
pub(crate) struct FieldAttrs {
    pub(crate) rename: Option<LitStr>,
    pub(crate) skip: bool,
    pub(crate) skip_serializing_if: bool,
    pub(crate) flatten: bool,
}

fn serde_metas(attrs: &[Attribute]) -> syn::Result<Vec<Meta>> {
    let mut metas = Vec::new();
    for attr in attrs {
        if !attr.path().is_ident("serde") {
            continue;
        }
        metas.extend(attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?);
    }
    Ok(metas)
}

fn lit_str(expr: &Expr) -> syn::Result<LitStr> {
    match expr {
        Expr::Lit(ExprLit {
            lit: Lit::Str(s), ..
        }) => Ok(s.clone()),
        other => Err(syn::Error::new_spanned(other, "expected a string literal")),
    }
}

pub(crate) fn parse_field_attrs(attrs: &[Attribute]) -> syn::Result<FieldAttrs> {
    let mut out = FieldAttrs::default();
    for meta in serde_metas(attrs)? {
        match &meta {
            Meta::Path(p) if p.is_ident("skip") || p.is_ident("skip_serializing") => {
                out.skip = true;
            }
            Meta::Path(p) if p.is_ident("flatten") => out.flatten = true,
            Meta::NameValue(nv) if nv.path.is_ident("skip_serializing_if") => {
                out.skip_serializing_if = true;
            }
            Meta::NameValue(nv) if nv.path.is_ident("rename") => {
                out.rename = Some(lit_str(&nv.value)?);
            }
            // `rename(serialize = "...", deserialize = "...")`: only the
            // serialize half names a wire column.
            Meta::List(list) if list.path.is_ident("rename") => {
                let inner =
                    list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
                for m in inner {
                    if let Meta::NameValue(nv) = &m
                        && nv.path.is_ident("serialize")
                    {
                        out.rename = Some(lit_str(&nv.value)?);
                    }
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

/// Struct-level `serde` keys that change which fields serde writes, each with
/// the fix its compile error names. Honoring `rename_all` would mean
/// reimplementing serde's naming-convention table; `tag` adds a field and
/// `transparent` and `into` write another value in place of the struct.
const REJECTED_CONTAINER_KEYS: &[(&str, &str)] = &[
    (
        "rename_all",
        "rename each column individually with `#[serde(rename = \"...\")]`",
    ),
    (
        "tag",
        "declare the tag as a field, since serde writes it as an extra first field",
    ),
    (
        "transparent",
        "remove it, because a transparent struct serializes as its field's value with no \
         column names",
    ),
    (
        "into",
        "serde writes the `into` type, so derive `ClickHouseRow` on that type and hand it \
         to the sink",
    ),
];

/// One error per struct-level `#[serde(...)]` key in
/// [`REJECTED_CONTAINER_KEYS`], in any of its forms.
pub(crate) fn rejected_container_keys(attrs: &[Attribute]) -> syn::Result<Vec<syn::Error>> {
    let mut errors = Vec::new();
    for meta in serde_metas(attrs)? {
        let path = meta.path();
        if let Some((key, fix)) = REJECTED_CONTAINER_KEYS
            .iter()
            .find(|(key, _)| path.is_ident(key))
        {
            errors.push(syn::Error::new(
                path.span(),
                format!(
                    "#[derive(ClickHouseRow)] does not support a container-level `{key}`; {fix}"
                ),
            ));
        }
    }
    Ok(errors)
}

/// An explicit `#[clickhouse(crate = "path::to::spate_clickhouse")]` escape
/// hatch, for a crate that reaches `spate-clickhouse` through a facade of its
/// own rather than depending on `spate-clickhouse` or `spate` directly.
///
/// `crate` is the only key. Every other key, a `crate` without a string path,
/// a second `crate` and a malformed attribute are reported together in one
/// error, so a typo cannot fall back to automatic resolution unnoticed.
pub(crate) fn crate_override(attrs: &[Attribute]) -> syn::Result<Option<Path>> {
    let mut found = None;
    let mut seen_crate = false;
    let mut errors = Vec::new();
    for attr in attrs
        .iter()
        .filter(|attr| attr.path().is_ident("clickhouse"))
    {
        let metas = match attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) {
            Ok(metas) => metas,
            Err(e) => {
                errors.push(e);
                continue;
            }
        };
        for meta in metas {
            let path = meta.path();
            if !path.is_ident("crate") {
                errors.push(syn::Error::new(
                    path.span(),
                    format!(
                        "#[derive(ClickHouseRow)] does not support the `#[clickhouse]` key `{}`; \
                         the only supported key is `crate`",
                        path_name(path)
                    ),
                ));
                continue;
            }
            if seen_crate {
                errors.push(syn::Error::new(
                    path.span(),
                    "`crate` is set more than once; keep one `#[clickhouse(crate = \"...\")]`",
                ));
                continue;
            }
            seen_crate = true;
            match crate_path(&meta) {
                Ok(p) => found = Some(p),
                Err(e) => errors.push(e),
            }
        }
    }
    match crate::combine(errors) {
        Some(combined) => Err(combined),
        None => Ok(found),
    }
}

fn crate_path(meta: &Meta) -> syn::Result<Path> {
    lit_str(&meta.require_name_value()?.value)?.parse()
}

fn path_name(path: &Path) -> String {
    path.segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect::<Vec<_>>()
        .join("::")
}

/// One error per `#[clickhouse]` attribute on a field, in any form. The derive
/// reads `#[clickhouse]` on the struct only, so one on a field would otherwise
/// compile and change nothing.
pub(crate) fn clickhouse_on_field(attrs: &[Attribute]) -> Vec<syn::Error> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("clickhouse"))
        .map(|attr| {
            syn::Error::new_spanned(
                attr,
                "#[derive(ClickHouseRow)] reads `#[clickhouse(...)]` on the struct only; \
                 name a column with `#[serde(rename = \"...\")]`",
            )
        })
        .collect()
}
