//! Spate's object-storage sources, and the `object_store` client builder
//! they share.
//!
//! Applications depend on the [`spate`](https://crates.io/crates/spate) facade
//! with feature `s3`, which turns on this crate's `s3` and `source` features.
//! Each backend is a module named for it, behind a feature of the same name:
//! [`s3`] holds the S3 source and the S3 client. The `source` feature adds the
//! pipeline source over each backend turned on.
//!
//! The types every backend's source shares are at the root, so a pipeline
//! names the same types whichever store it reads: [`ObjectSourceConfig`], the
//! [`ObjectLane`] and [`ObjectBatch`] it reads through, [`ObjectCompression`],
//! and the work-unit types such as [`SplitDescriptor`]. A backend's module
//! holds its source role and the unit ids minted under that backend's tags.
//!
//! A crate that reads object storage without the pipeline source builds its
//! client through the hidden items at the root, with a backend's feature
//! alone. `build` picks the client from the URL's scheme, and the HTTP
//! connector every client sends through trusts the system roots and the
//! connector's `root_ca`, cuts a failure answer's body to 64 KiB, and guards
//! listings. Those items are outside semver.

#[cfg(feature = "s3")]
mod build;
#[cfg(feature = "s3")]
mod connector;
#[cfg(all(feature = "s3", feature = "source"))]
pub mod s3;
#[cfg(all(feature = "s3", not(feature = "source")))]
mod s3;
#[cfg(all(feature = "s3", feature = "source"))]
mod source;
#[cfg(all(test, feature = "s3"))]
mod testutil;

#[cfg(all(feature = "s3", feature = "source"))]
pub use source::{
    DESCRIPTOR_VERSION, DescriptorObject, MAX_UNIT_MEMBERS, ObjectBatch, ObjectCompression,
    ObjectLane, ObjectSourceConfig, SplitDescriptor, SplitError, SplitRange,
};

#[cfg(feature = "s3")]
#[doc(hidden)]
pub use build::{BuiltStore, StoreSpec, build};
#[cfg(feature = "s3")]
#[doc(hidden)]
pub use connector::{Hinted, ListedObject, ListingStalled, TrustHint, UnaddressableKeys};
