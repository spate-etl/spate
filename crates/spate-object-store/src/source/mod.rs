//! The pipeline source: the lister, the unit reader, fetch and framing, and
//! the S3 source and its notification decoder. `crate::s3` exports its
//! public names.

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

pub use config::{S3Compression, S3SourceConfig};
pub use lane::{S3Batch, S3Lane};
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
        send::<crate::source::S3Lane>();
        send::<crate::source::S3Source>();
    }
}
