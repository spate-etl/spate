//! What the crate's unit tests share: a spec over fixed config keys and
//! agent, and the trust stores they build over.

use crate::build::{BuiltStore, StoreSpec, build};
use spate_core::tls::SystemRoots;
use spate_test_support::TestCa;
use std::collections::BTreeMap;
use url::Url;

/// The agent and config keys every spec in these tests names.
pub(crate) const AGENT: &str = "agent/1";

pub(crate) const ROOT_CA_AT: &str = "at.root_ca";

pub(crate) const ROOT_CA_HINT: &str = "hint.root_ca";

/// A spec for `url` and `options`, with no `root_ca`.
pub(crate) fn spec<'a>(url: &'a Url, options: &'a BTreeMap<String, String>) -> StoreSpec<'a> {
    StoreSpec {
        url,
        options,
        root_ca: None,
        root_ca_at: ROOT_CA_AT,
        root_ca_hint: ROOT_CA_HINT,
        user_agent: AGENT,
    }
}

/// [`build`] with no `root_ca`, over a system trust store of one test CA.
pub(crate) fn build_at(
    url: &Url,
    options: &BTreeMap<String, String>,
) -> Result<BuiltStore, String> {
    build(&spec(url, options), || {
        SystemRoots::from_certs(vec![TestCa::new("system").der()])
    })
}

/// A system trust store holding no certificate.
pub(crate) fn empty_system() -> SystemRoots {
    SystemRoots::from_certs(Vec::new())
}

/// A system trust store the client must leave unread.
pub(crate) fn unread() -> SystemRoots {
    panic!("this client reads no system root")
}

pub(crate) fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// The listing prefix `object_store`'s own URL parser gives `url`.
pub(crate) fn stock_prefix(url: &Url) -> object_store::path::Path {
    #[expect(
        clippy::disallowed_methods,
        reason = "the stock parser, as the reference `build`'s prefix must match"
    )]
    let (_, prefix) =
        object_store::parse_url_opts(url, std::iter::empty::<(String, String)>()).unwrap();
    prefix
}
