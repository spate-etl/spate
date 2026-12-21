//! Test helpers shared across this workspace's crates. Not published: some
//! depend on this repository's layout and its `cargo xtask` task runner.

mod admin;
pub mod alloc;
#[cfg(all(
    feature = "arena",
    target_os = "linux",
    target_env = "gnu",
    target_pointer_width = "64"
))]
pub mod arena;
#[cfg(feature = "avro")]
mod avro;
#[cfg(feature = "cargo")]
mod cargo;
mod child;
#[cfg(any(feature = "kafka", feature = "container"))]
mod container_log;
mod corpus;
#[cfg(all(unix, feature = "descriptors"))]
pub mod descriptors;
#[cfg(feature = "container")]
mod docker_name;
#[cfg(feature = "elasticmq")]
mod elasticmq;
#[cfg(feature = "events")]
pub mod events;
mod http;
#[cfg(feature = "kafka")]
mod kafka;
#[cfg(feature = "kafka-client")]
mod kafka_client;
#[cfg(feature = "kafka-config")]
mod kafka_config;
#[cfg(feature = "kafka-config")]
mod openssl;
mod registry_stub;
mod returns;
#[cfg(feature = "s3")]
mod s3;
mod s3_stub;
#[cfg(feature = "sensor")]
pub mod sensor;
mod serve;
#[cfg(any(feature = "container", feature = "kafka-client"))]
mod started;
#[cfg(feature = "tls")]
mod tls;

pub use admin::admin_addr;
#[cfg(feature = "avro")]
pub use avro::avro_datum;
#[cfg(feature = "cargo")]
pub use cargo::reported_executable;
pub use child::{ChildTest, run_in_child};
pub use corpus::{fnv1a, pin};
#[cfg(feature = "container")]
pub use docker_name::docker_name;
#[cfg(feature = "elasticmq")]
pub use elasticmq::{ElasticMq, QUERY_PORT, Received};
pub use http::{http, http_with_body, http_with_headers};
#[cfg(feature = "kafka-client")]
pub use kafka::PartitionState;
#[cfg(feature = "kafka")]
pub use kafka::{
    BROKER_FROM_INSIDE, Broker, CLUSTER_NODES, KAFKA_PORT, KafkaBroker, KafkaCluster, SingleBroker,
};
#[cfg(feature = "kafka-client")]
pub use kafka_client::{
    committed, committed_offsets, committed_offsets_once, committed_once, consumer, create_topics,
    from_start, high_watermark, high_watermark_once, producer, send, topic_partitions_once,
    transactional_producer,
};
#[cfg(feature = "kafka-config")]
pub use kafka_config::{Raw, raw_config};
#[cfg(feature = "kafka-tls")]
pub use openssl::assert_openssl_runs_through_exit;
#[cfg(feature = "kafka-config")]
pub use openssl::leave_openssl_running;
pub use registry_stub::{RegistryRequest, RegistryStub};
pub use returns::{assert_returns, returns_within};
#[cfg(feature = "s3")]
pub use s3::{ACCESS_KEY, REGION, RGW_OPAQUE_DATA, S3Store, SECRET_KEY, Store, stub_store_builder};
pub use s3_stub::{
    ACCESS_DENIED, RequestHeads, bucket_server, listing_server, oversized_failure_server,
    recording_reply_server, reply_server,
};
pub use serve::{serve_each, serve_each_on, silent_server};
#[cfg(feature = "container")]
pub use started::{ready, ready_async};
#[cfg(feature = "tls")]
pub use tls::{TestCa, closing_https_server, native_certs, pem, serve_tls};

use std::path::Path;
use std::process::Command;

/// Runs `cargo xtask container-image` with `args` and returns the image it
/// prints, as `name` and `tag`.
///
/// `ci/<service>/` pins each image by tag and digest, and the task runner is
/// its one parser. testcontainers references an image as `name:tag` only, so
/// the digest is dropped; `--pull` fetches by digest and re-tags locally first.
///
/// # Panics
///
/// Panics when the task runner fails, with its stderr, or prints no tag.
#[must_use]
pub fn container_image(args: &[&str]) -> (String, String) {
    split_reference(&xtask_container_image(args))
}

/// Runs `cargo xtask container-image --selected-lane <service>` and returns the
/// lane the service's suites run against: the one `SPATE_<SERVICE>_LANE`
/// names, or its primary lane.
///
/// # Panics
///
/// Panics when the task runner fails, with its stderr.
#[must_use]
pub fn selected_lane(service: &str) -> String {
    xtask_container_image(&["--selected-lane", service])
}

/// The line `cargo xtask container-image` prints for `args`.
fn xtask_container_image(args: &[&str]) -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let out = Command::new("cargo")
        .args(["xtask", "container-image"])
        .args(args)
        .current_dir(&root)
        .output()
        .unwrap_or_else(|e| panic!("run cargo xtask container-image {args:?}: {e}"));
    assert!(
        out.status.success(),
        "cargo xtask container-image {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// The lane directories under `ci/<service>/`. Only directories are listed;
/// the task runner stays the one parser of the pins.
#[cfg(all(test, any(feature = "kafka", feature = "s3")))]
fn lane_dirs(service: &str) -> Vec<String> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../ci")
        .join(service);
    std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

fn split_reference(reference: &str) -> (String, String) {
    let (name, tag) = reference
        .rsplit_once(':')
        .unwrap_or_else(|| panic!("no tag in {reference}"));
    (name.to_owned(), tag.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tag is split at the last colon, so a registry port stays in the name.
    #[test]
    fn split_reference_keeps_a_registry_port_in_the_name() {
        assert_eq!(
            split_reference("registry.local:5000/vendor/db:9.4"),
            ("registry.local:5000/vendor/db".to_owned(), "9.4".to_owned())
        );
    }
}
