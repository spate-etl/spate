//! What the crate's unit tests share: a spec over fixed config keys and
//! agent, the trust stores they build over, a stub store behind the client
//! connector, the listing pages a stub serves, and a loaded `source:` section
//! naming an `s3` store.

use crate::build::{BuiltStore, StoreSpec, build};
use crate::connector::StoreConnector;
use object_store::aws::AmazonS3Builder;
use spate_core::config::{ComponentConfig, PipelineConfig, Secret};
use spate_core::tls::SystemRoots;
use spate_test_support::TestCa;
use std::collections::BTreeMap;
use url::Url;

/// The agent and config keys every spec in these tests names.
pub(crate) const AGENT: &str = "agent/1";

pub(crate) const ROOT_CA_AT: &str = "at.root_ca";

pub(crate) const ROOT_CA_HINT: &str = "hint.root_ca";

/// A spec for `url` and `options`, with no `root_ca`.
pub(crate) fn spec<'a>(url: &'a Url, options: &'a BTreeMap<String, Secret>) -> StoreSpec<'a> {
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
    options: &BTreeMap<String, Secret>,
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

/// `pairs` as a map of options.
/// `pairs` as a map, of [`Secret`] values for store options or of `String`
/// values where a test wants plain text.
pub(crate) fn map<V: for<'a> From<&'a str>>(pairs: &[(&str, &str)]) -> BTreeMap<String, V> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), V::from(v)))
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

/// A builder for the S3 stub at `endpoint`, signing with static credentials
/// and sending through `connector`.
pub(crate) fn stub_store_through(endpoint: &str, connector: StoreConnector) -> AmazonS3Builder {
    spate_test_support::stub_store_builder(endpoint)
        .with_access_key_id("AKIDTEST")
        .with_secret_access_key("secret")
        .with_http_connector(connector)
}

/// The `<Contents>` element of a listing page for the object `key` of
/// `size` bytes, its ETag naming the key. `key` is written as given.
pub(crate) fn listed(key: &str, size: u64) -> String {
    format!(
        "<Contents><Key>{key}</Key><LastModified>2026-10-11T13:38:17.000Z</LastModified>\
         <ETag>&quot;e-{key}&quot;</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass>\
         </Contents>"
    )
}

/// A ListObjectsV2 page of `objects`, each a key and a size, truncated with
/// `token` when it has one.
pub(crate) fn list_page(objects: &[(&str, u64)], token: Option<&str>) -> String {
    let body: String = objects
        .iter()
        .map(|(key, size)| listed(key, *size))
        .collect();
    let token = token.map_or_else(String::new, |t| {
        format!("<NextContinuationToken>{t}</NextContinuationToken>")
    });
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult \
         xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>probe</Name>\
         <Prefix></Prefix><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys>\
         <IsTruncated>{}</IsTruncated>{body}{token}</ListBucketResult>",
        objects.len(),
        !token.is_empty(),
    )
}

/// The `source:` section of a loaded pipeline whose `s3` body is `source`,
/// naming the `s3` store `data` with body `store` when given. Both bodies are
/// block YAML, indented as `spate_test::component_config` takes them; an
/// empty `store` is an `s3` store with no settings.
///
/// # Panics
///
/// When the pipeline does not load.
pub(crate) fn source_naming(source: &str, store: Option<&str>) -> ComponentConfig {
    let indent = |body: &str, by: &str| -> String {
        body.lines().map(|line| format!("{by}{line}\n")).collect()
    };
    let mut yaml = String::from("pipeline: { name: demo }\nsink: { memory: {} }\n");
    if let Some(body) = store {
        yaml.push_str("stores:\n  data:\n    s3:\n");
        yaml.push_str(&indent(body, "      "));
    }
    yaml.push_str("source:\n  s3:\n");
    yaml.push_str(&indent(source, "    "));
    if store.is_some() {
        yaml.push_str("  store: data\n");
    }
    PipelineConfig::from_str(&yaml)
        .unwrap_or_else(|e| panic!("the pipeline does not load: {e}\n{yaml}"))
        .source
}
