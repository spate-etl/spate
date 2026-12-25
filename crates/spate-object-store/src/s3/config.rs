//! The `s3` store: the settings an S3 client is built from, read from a
//! `stores:` entry that a section names with `store:`.

use serde::Deserialize;
use spate_core::config::{ComponentConfig, ConfigError, Denylist, Secret, SectionPath};
use spate_core::tls::{TlsSection, is_https};
use std::borrow::Cow;
use std::collections::BTreeMap;

use super::{STORE_KIND, check_value, endpoint, option_key};

/// `object_store` option keys the framework owns, refused in the
/// `object_store` map at load. A client is built from the URL of the component
/// that reads the store, so a bucket here could never take effect; refusing it
/// keeps the configuration honest instead of silently ignoring it.
///
/// Keys compare by [`store_key`], so the one entry refuses every spelling and
/// case `object_store` accepts for the bucket option.
const DENYLIST: Denylist<'static> = Denylist::new(&[(
    "bucket",
    "owned by the `url` of the component that reads the store",
)])
.normalized_by(store_key, "object_store option");

/// The name `object_store` gives the S3 option `key` sets, or `key`
/// lowercased when it is not one.
fn store_key(key: &str) -> Cow<'_, str> {
    match option_key(key) {
        Some(option) => Cow::Owned(option.as_ref().to_owned()),
        None => Cow::Owned(key.to_ascii_lowercase()),
    }
}

/// An `s3` store's settings: the S3 client's `object_store` options and its
/// trust roots. The bucket comes from the URL of the component that reads the
/// store, such as the S3 source's `url`.
///
/// Read one from a `stores:` entry with
/// [`from_component_config`](Self::from_component_config), or build one in
/// code with [`new`](Self::new) and set its fields. A store with no options
/// reads its credentials and region from the `AWS_` environment.
///
/// ```
/// use spate_object_store::s3::S3StoreConfig;
///
/// let mut store = S3StoreConfig::new();
/// store.object_store.insert("region".into(), "eu-west-2".into());
/// store.validate()?;
/// # Ok::<(), spate_core::config::ConfigError>(())
/// ```
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct S3StoreConfig {
    /// Raw `object_store` S3 options, applied over the `AWS_` environment and
    /// the client defaults: credentials, region, endpoint, timeouts and the
    /// like. Bucket keys and keys the S3 client does not know are refused.
    #[serde(default)]
    pub object_store: BTreeMap<String, Secret>,
    /// Trust settings: `tls.root_ca`, refused when `object_store` sets an
    /// endpoint that is not `https://`.
    #[serde(default)]
    pub tls: TlsSection,
}

impl S3StoreConfig {
    /// A store with no options and no trust roots of its own, which reads its
    /// credentials and region from the `AWS_` environment, as `s3: {}` does.
    #[must_use]
    pub fn new() -> S3StoreConfig {
        S3StoreConfig::default()
    }

    /// Read and validate the `stores:` entry `store`, such as the store a
    /// section names, which [`ComponentConfig::store_of`] returns. Errors name
    /// the entry's keys, such as `stores.exports.s3.object_store."endpont"`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when `store` is not an `s3` store, when its
    /// body does not deserialize into this type, or when a rule of
    /// [`validate`](Self::validate) refuses it.
    pub fn from_component_config(store: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: S3StoreConfig = store.deserialize_kind(STORE_KIND)?;
        cfg.check(&store.path())?;
        Ok(cfg)
    }

    /// Validate a store built in code. Errors name the keys under `s3`, as a
    /// store that no config holds has no name, such as
    /// `s3.object_store."endpont"`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] naming the refused key, for:
    ///
    /// - a bucket key in `object_store`, under any spelling;
    /// - a key in `object_store` the S3 client does not know;
    /// - an endpoint, `metadata_endpoint` or `endpoint_url_sts` in
    ///   `object_store` that is not an `http` or `https` URL, or carries
    ///   userinfo, a query or a fragment;
    /// - a `container_credentials_full_uri` in `object_store` that is not an
    ///   `http` or `https` URL, or carries userinfo or a fragment;
    /// - a region or any of those URLs that holds whitespace or a control
    ///   character;
    /// - `tls.root_ca` beside an endpoint that is not `https://`.
    ///
    /// An `http://` endpoint without `allow_http` passes, because
    /// `AWS_ALLOW_HTTP` can allow it. Building the client refuses one that
    /// neither allows.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.check(&SectionPath::unplaced(STORE_KIND))
    }

    /// The rules of [`validate`](Self::validate), with errors under `at`.
    pub(crate) fn check(&self, at: &SectionPath) -> Result<(), ConfigError> {
        DENYLIST
            .check("object_store", self.object_store.keys())
            .map_err(|e| at.error(e.to_string()))?;
        if let Some(key) = self.object_store.keys().find(|k| option_key(k).is_none()) {
            return Err(at.invalid(
                &format!("object_store.\"{key}\""),
                "is not an object_store S3 option",
            ));
        }
        for (key, value) in &self.object_store {
            if let Some(option) = option_key(key) {
                check_value(&option, value.expose())
                    .map_err(|e| at.invalid(&format!("object_store.\"{key}\""), e))?;
            }
        }
        if self.tls.root_ca.is_some() && endpoint(&self.object_store).is_some_and(|e| !is_https(e))
        {
            return Err(at.invalid(
                "tls.root_ca",
                "is set, but the endpoint `object_store` sets is not https://",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
