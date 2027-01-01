//! Building a store from a URL and its `object_store` options.

use crate::connector::{StoreRoots, UnaddressableKeys};
use object_store::list::PaginatedListStore;
use object_store::{ObjectStore, ObjectStoreScheme};
use spate_core::config::{Secret, redact};
use spate_core::tls::{CertificateDer, ClientRoots, SystemRoots, client_roots};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use url::Url;

/// What a connector builds a store from.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct StoreSpec<'a> {
    /// The store's URL: its scheme picks the client, and its host or path the
    /// bucket and the listing prefix.
    pub url: &'a Url,
    /// The `object_store` options, applied over the environment and the
    /// client defaults.
    pub options: &'a BTreeMap<String, Secret>,
    /// A CA file the client trusts beside the system trust store.
    pub root_ca: Option<&'a Path>,
    /// Where the store's settings sit in the configuration, which its errors
    /// name, such as `stores.exports.s3`. `root_ca` sits at its `tls.root_ca`.
    pub store_at: &'a str,
    /// The key the hint for a rejected certificate names, such as
    /// `tls.root_ca`.
    pub root_ca_hint: &'static str,
    /// The `User-Agent` the client sends unless `options` sets one. It names
    /// the connector, so a store's access logs tell its requests apart.
    pub user_agent: &'a str,
}

impl StoreSpec<'_> {
    /// Where `root_ca` sits in the configuration, which its errors name.
    pub(crate) fn root_ca_at(&self) -> String {
        format!("{}.tls.root_ca", self.store_at)
    }
}

// Hand-written: a URL can carry userinfo or a fragment. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl std::fmt::Debug for StoreSpec<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let StoreSpec {
            url,
            options,
            root_ca,
            store_at,
            root_ca_hint,
            user_agent,
        } = self;
        f.debug_struct("StoreSpec")
            .field("url", &redact::url(url.as_str()))
            .field("options", options)
            .field("root_ca", root_ca)
            .field("store_at", store_at)
            .field("root_ca_hint", root_ca_hint)
            .field("user_agent", user_agent)
            .finish()
    }
}

/// What [`build`] returns.
#[doc(hidden)]
pub struct BuiltStore {
    /// The store.
    pub store: Box<dyn ObjectStore>,
    /// The listing prefix within the store.
    pub prefix: object_store::path::Path,
    /// The objects the S3 client takes out of each listing; `None` for any
    /// other scheme.
    pub unaddressable: Option<UnaddressableKeys>,
    /// The bucket the store reads; `None` for any other scheme.
    pub bucket: Option<String>,
    /// Whether `object_store` lists after an offset with `start-after`,
    /// which a lister needs to resume from its checkpoint.
    pub resumable: bool,
    /// The same client as `store`, listing one page per call, so a caller can
    /// ask for a failed page again; `None` for any other scheme.
    pub pages: Option<Arc<dyn PaginatedListStore>>,
}

// The client's own `Debug` prints its options whole, a `proxy_url` password
// included, so the store shows as its `Display`.
impl std::fmt::Debug for BuiltStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltStore")
            .field("store", &format_args!("{}", self.store))
            .field("prefix", &self.prefix)
            .field("unaddressable", &self.unaddressable)
            .field("bucket", &self.bucket)
            .field("resumable", &self.resumable)
            .field("pages", &self.pages.is_some())
            .finish()
    }
}

/// Build the store `spec` names, with its client verifying TLS against the
/// roots `store_roots` decides from `system` and `spec.root_ca`.
///
/// # Errors
///
/// - The URL's scheme is neither S3 nor `file://`.
/// - `root_ca` is set for a `file://` store.
/// - An S3 store's options name a key the S3 client does not know.
/// - A URL option or the region of an S3 store, from its options or the
///   `AWS_` environment, fails the rule that option meets at load. The refusal
///   names the option or the variables that set it, under `store_at`.
/// - An S3 store would call an `http://` endpoint with `allow_http` not set to
///   true, or an `http://` STS endpoint for a web identity role. The refusal
///   names what set the endpoint in the same way.
/// - The text of `object_store`'s error, or of a `store_roots` failure
///   anchored at `root_ca` under `store_at`.
#[doc(hidden)]
pub fn build(
    spec: &StoreSpec<'_>,
    system: impl FnOnce() -> SystemRoots,
) -> Result<BuiltStore, String> {
    // `ObjectStoreScheme::parse` returns the scheme and the in-store `Path` —
    // the very call `parse_url_opts` makes, so `path` is the exact listing
    // prefix it would return and every planned descriptor that depends on it
    // stays valid.
    let (scheme, path) = ObjectStoreScheme::parse(spec.url).map_err(|e| e.to_string())?;
    match scheme {
        ObjectStoreScheme::AmazonS3 => crate::s3::build(spec, path, system),
        ObjectStoreScheme::Local => local(spec),
        // Any other client would be built with none of the connector, roots,
        // defaults or agent a backend module sets.
        _ => Err(format!(
            "{} is not an s3:// or file:// store",
            redact::url(spec.url.as_str())
        )),
    }
}

/// The `file://` store `spec` names, for infrastructure-free runs and tests,
/// built the stock way. It sends no request, so takes no roots or agent, and
/// `object_store` reads no option for it.
fn local(spec: &StoreSpec<'_>) -> Result<BuiltStore, String> {
    if spec.root_ca.is_some() {
        return Err(format!(
            "{}: is set, but the store is not S3",
            spec.root_ca_at()
        ));
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "builds only a `file://` store, which sends no request"
    )]
    let (store, prefix) = object_store::parse_url(spec.url).map_err(|e| e.to_string())?;
    Ok(BuiltStore {
        store,
        prefix,
        unaddressable: None,
        bucket: None,
        // `LocalFileSystem` walks a directory unsorted and skips the keys at
        // or before an offset, so a resume there loses keys.
        resumable: false,
        pages: None,
    })
}

/// The certificates a client trusts, as [`client_roots`] decides from
/// `system` and `root_ca`. Where
/// [`PLATFORM_VERIFIER`](spate_core::tls::PLATFORM_VERIFIER) is unset and the
/// options leave the system store on, `needs_root` with no certificate fails,
/// since the client could verify no server.
///
/// With `no_system` the client reads no system root and trusts `root_ca`'s
/// alone. With none it fails each `https` call at the handshake unless
/// certificate checks are off.
///
/// # Errors
///
/// `root_ca` cannot be used, or, in the case above, `needs_root` is set and no
/// certificate loads.
pub(crate) fn store_roots(
    system: impl FnOnce() -> SystemRoots,
    root_ca: Option<&Path>,
    needs_root: bool,
    no_system: bool,
) -> Result<StoreRoots, String> {
    // `NoRoots` would blame a system store that was never read.
    let system = || {
        if no_system {
            SystemRoots::default()
        } else {
            system()
        }
    };
    let roots =
        client_roots(system, root_ca, needs_root && !no_system).map_err(|e| e.to_string())?;
    to_store_roots(roots)
}

/// `roots` as the certificates `object_store` takes, and whether they replace
/// the system trust store.
fn to_store_roots(roots: ClientRoots) -> Result<StoreRoots, String> {
    let (certs, only) = match roots {
        ClientRoots::Add(certs) => (certs, false),
        ClientRoots::Only(certs) => (certs, true),
    };
    Ok(StoreRoots {
        certs: certificates(&certs)?,
        only,
    })
}

/// `certs` as the certificates `object_store` takes.
fn certificates(
    certs: &[CertificateDer<'static>],
) -> Result<Vec<object_store::Certificate>, String> {
    certs
        .iter()
        .map(|cert| object_store::Certificate::from_der(cert).map_err(|e| e.to_string()))
        .collect()
}

#[cfg(test)]
mod tests;
