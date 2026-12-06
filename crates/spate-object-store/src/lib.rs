//! The `object_store` client builder that Spate's object-storage connectors
//! share.
//!
//! Applications depend on the [`spate`](https://crates.io/crates/spate) facade
//! with feature `s3`. Every item here is hidden and outside semver: the
//! connectors that use it move with it.
//!
//! `build` picks the client from the URL's scheme. Items at the root serve
//! every backend: the spec a connector passes, the built store, and the HTTP
//! connector each client sends through, which trusts the system roots and the
//! connector's `root_ca`, cuts a failure answer's body to 64 KiB, and guards
//! listings. A backend module holds what only its client has. `s3` layers
//! an S3 store's settings in ADR-0088's order: the `AWS_` environment, then
//! the client defaults with the connector's `User-Agent`, then the
//! connector's options.

mod build;
mod connector;
#[doc(hidden)]
pub mod s3;
#[cfg(test)]
mod testutil;

#[doc(hidden)]
pub use build::{BuiltStore, StoreSpec, build};
#[doc(hidden)]
pub use connector::{
    Hinted, ListedObject, ListingStalled, StoreConnector, TrustHint, UnaddressableKeys, addressable,
};
