//! Test helpers shared across this workspace's crates. Not published: some
//! depend on this repository's layout and its `xtask` package.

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
#[cfg(feature = "kafka")]
mod container_exec;
#[cfg(any(feature = "kafka", feature = "container"))]
mod container_log;
#[cfg(any(feature = "kafka", feature = "container"))]
mod container_pause;
mod corpus;
#[cfg(all(unix, feature = "descriptors"))]
pub mod descriptors;
#[cfg(feature = "container")]
mod docker_name;
#[cfg(feature = "elasticmq")]
mod elasticmq;
#[cfg(feature = "events")]
pub mod events;
#[cfg(any(feature = "kafka", feature = "container"))]
mod host_port;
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
#[cfg(feature = "runtime")]
mod runtime;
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
#[cfg(any(feature = "kafka", feature = "container"))]
pub use container_pause::{pause_container, unpause_container};
pub use corpus::{fnv1a, pin};
#[cfg(feature = "container")]
pub use docker_name::docker_name;
#[cfg(feature = "elasticmq")]
pub use elasticmq::{ElasticMq, QUERY_PORT, Received};
#[cfg(any(feature = "kafka", feature = "container"))]
pub use host_port::{free_port, free_ports};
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
#[cfg(feature = "runtime")]
pub use runtime::one_worker_runtime;
#[cfg(feature = "s3")]
pub use s3::{ACCESS_KEY, REGION, RGW_OPAQUE_DATA, S3Store, SECRET_KEY, Store, stub_store_builder};
pub use s3_stub::{
    ACCESS_DENIED, RequestHeads, bucket_server, interrupted_listing_server, listing_server,
    oversized_failure_server, recording_reply_server, reply_server,
};
pub use serve::{serve_each, serve_each_on, silent_server};
#[cfg(feature = "container")]
pub use started::{ready, ready_async};
#[cfg(feature = "tls")]
pub use tls::{TestCa, closing_https_server, native_certs, pem, serve_tls};

/// The monotonic clock. This crate does without `spate-core`, which holds
/// `SystemClock`, so its waits read the time here.
#[cfg(any(feature = "container", feature = "kafka-client"))]
#[expect(
    clippy::disallowed_methods,
    reason = "the one place this crate reads the monotonic clock"
)]
fn now() -> std::time::Instant {
    std::time::Instant::now()
}

/// The image `cargo xtask container-image` prints for `args`, as `name` and
/// `tag`.
///
/// `ci/<service>/` pins each image by tag and digest, and the task runner is
/// its one parser. testcontainers references an image as `name:tag` only, so
/// the digest is dropped; `--pull` fetches by digest, unless Docker already
/// holds the image, and re-tags locally first.
///
/// The task runner's code runs in this process. On macOS each `cargo xtask`
/// call replaces the binary it runs, so a call made while another starts can
/// find no file there.
///
/// # Panics
///
/// Panics when the lookup or the pull fails, or the image carries no tag.
/// Docker's own error goes to stderr.
#[cfg(any(feature = "kafka", feature = "container"))]
#[must_use]
pub fn container_image(args: &[&str]) -> (String, String) {
    split_reference(&xtask_container_image(args))
}

/// The lane the service's suites run against: the one `SPATE_<SERVICE>_LANE`
/// names, or its primary lane.
///
/// # Panics
///
/// Panics when that lane has no pinned `Dockerfile`.
#[cfg(any(feature = "kafka", feature = "container"))]
#[must_use]
pub fn selected_lane(service: &str) -> String {
    xtask_container_image(&["--selected-lane", service])
}

/// The line `cargo xtask container-image` prints for `args`.
#[cfg(any(feature = "kafka", feature = "container"))]
fn xtask_container_image(args: &[&str]) -> String {
    spate_xtask::container_image(args)
        .unwrap_or_else(|e| panic!("cargo xtask container-image {args:?} failed: {e}"))
}

/// The lane directories under `ci/<service>/`. Only directories are listed;
/// the task runner stays the one parser of the pins.
#[cfg(all(test, any(feature = "kafka", feature = "s3")))]
#[cfg(test)]
fn lane_dirs(service: &str) -> Vec<String> {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../ci")
        .join(service);
    std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

#[cfg(any(feature = "kafka", feature = "container"))]
fn split_reference(reference: &str) -> (String, String) {
    let (name, tag) = reference
        .rsplit_once(':')
        .unwrap_or_else(|| panic!("no tag in {reference}"));
    (name.to_owned(), tag.to_owned())
}

#[cfg(all(test, any(feature = "kafka", feature = "container")))]
#[cfg(test)]
mod tests {
    use super::*;

    /// Set in the child [`an_image_is_looked_up_without_cargo`] starts.
    const CHILD: &str = "SPATE_TEST_SUPPORT_NO_CARGO";

    /// An image and a lane are read with no `cargo` to run, as they must be:
    /// tests look them up at once, and `cargo xtask` replaces its own binary.
    /// Regression for #2793.
    #[test]
    fn an_image_is_looked_up_without_cargo() {
        if std::env::var_os(CHILD).is_some() {
            let (name, tag) = container_image(&["elasticmq"]);
            assert!(!name.is_empty() && !tag.is_empty(), "{name}:{tag}");
            assert_eq!(selected_lane("s3"), "rustfs");
            return;
        }
        run_in_child("tests::an_image_is_looked_up_without_cargo", |child| {
            child
                .env(CHILD, "1")
                .env("PATH", "")
                .env_remove("SPATE_S3_LANE")
        });
    }

    /// The tag is split at the last colon, so a registry port stays in the name.
    #[test]
    fn split_reference_keeps_a_registry_port_in_the_name() {
        assert_eq!(
            split_reference("registry.local:5000/vendor/db:9.4"),
            ("registry.local:5000/vendor/db".to_owned(), "9.4".to_owned())
        );
    }
}
