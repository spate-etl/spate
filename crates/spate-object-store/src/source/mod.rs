//! The pipeline source: the lister, the unit reader, fetch and framing, and
//! the S3 source and its notification decoder. The crate root exports the
//! names every backend shares, and `crate::s3` exports the S3 role.

#[cfg(feature = "testing")]
pub mod bench_seams;
mod config;
mod error;
mod fetch;
mod framer;
#[cfg(feature = "testing")]
pub mod fuzz_seams;
mod job_end;
mod lane;
mod lane_ctx;
mod lister;
mod location;
mod metrics;
mod offset;
mod s3_source;
mod split;
#[cfg(test)]
mod test_servers;
#[cfg(test)]
mod testutil;
mod trim;
mod unit;
mod unit_reader;

pub use config::{ObjectCompression, ObjectSourceConfig};
pub use lane::{ObjectBatch, ObjectLane};
pub use s3_source::S3Source;
pub use split::{
    DESCRIPTOR_VERSION, DescriptorObject, MAX_UNIT_MEMBERS, SplitDescriptor, SplitError,
    SplitRange, split_id_for, split_id_for_range,
};

#[cfg(test)]
mod tests {
    /// The public types keep their auto traits: the lane and the source are
    /// each `Send`.
    #[test]
    fn public_types_keep_their_auto_traits() {
        fn send<T: Send>() {}
        send::<crate::source::ObjectLane>();
        send::<crate::source::S3Source>();
    }

    /// Pins that the chrono clock entries in `clippy.toml` resolve: clippy
    /// reports a banned call only at a path it resolves, so an entry naming no
    /// item leaves its `expect` here unfulfilled.
    #[test]
    fn banned_chrono_clock_paths_resolve() {
        #[expect(
            clippy::disallowed_methods,
            reason = "proves the `Utc::now` entry resolves"
        )]
        let utc = chrono::Utc::now();
        #[expect(
            clippy::disallowed_methods,
            reason = "proves the `Local::now` entry resolves"
        )]
        let local = chrono::Local::now();
        assert!(utc > chrono::DateTime::UNIX_EPOCH && local > chrono::DateTime::UNIX_EPOCH);
    }
}
