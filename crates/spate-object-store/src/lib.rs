//! The types that the object-storage sources share.
//!
//! The crate also holds the `object_store` client builder that those sources
//! use.
//!
//! Applications depend on the [`spate`](https://crates.io/crates/spate) facade
//! with feature `s3`, which turns on this crate's `s3` and `source` features.
//! Each backend is a module named for it, behind a feature of the same name:
//! [`s3`] holds the S3 client, the `s3` store it is built from, and the S3
//! source. The `source` feature adds the pipeline source over each backend
//! turned on.
//!
//! A crate that reads object storage without the pipeline source reads a
//! backend's store, such as [`s3::S3StoreConfig`], and builds its client
//! through the hidden items at the root, with the backend's feature alone.
//! `build` picks the client from the URL's scheme, and the HTTP connector every
//! client sends through trusts the system roots and the connector's `root_ca`,
//! cuts a failure answer's body to 64 KiB, and guards listings. Those items are
//! outside semver.
// The shared source types exist only with `source`, so their paragraph is
// documented only then.
#![cfg_attr(
    feature = "source",
    doc = r"
The types every backend's source shares are at the root, so a pipeline
names the same types whichever store it reads: [`ObjectSourceConfig`], the
[`ObjectLane`] and [`ObjectBatch`] it reads through, [`ObjectCompression`],
and the work-unit types such as [`SplitDescriptor`]. A backend's module
holds its source role and the unit ids minted under that backend's tags."
)]

#[cfg(feature = "s3")]
mod build;
#[cfg(feature = "s3")]
mod connector;
#[cfg(feature = "s3")]
pub mod s3;
#[cfg(all(feature = "s3", feature = "source"))]
mod source;
#[cfg(all(test, feature = "s3"))]
#[cfg(test)]
mod testutil;

#[cfg(all(feature = "s3", feature = "source"))]
pub use source::{
    DESCRIPTOR_VERSION, DescriptorObject, MAX_UNIT_MEMBERS, ObjectBatch, ObjectCompression,
    ObjectLane, ObjectSourceConfig, SplitDescriptor, SplitError, SplitRange,
};

// The definitions carry `#[doc(hidden)]` too, because rustdoc ignores it on a
// re-export when `spate` inlines this crate.
#[cfg(feature = "s3")]
#[doc(hidden)]
pub use build::{BuiltStore, StoreSpec, build};
#[cfg(feature = "s3")]
#[doc(hidden)]
pub use connector::{Hinted, ListedObject, ListingStalled, TrustHint, UnaddressableKeys};
