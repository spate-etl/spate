//! The S3 store `SPATE_S3_LANE` selects, in a container: the real-S3-API
//! fixture shared by the Docker-gated suites, with one bucket and a signed
//! client for seeding.

use object_store::aws::AmazonS3;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};
use spate_test_support::{S3Store, Store, docker_name};
use std::sync::Arc;

pub(crate) struct Gateway {
    container: S3Store,
    pub(crate) bucket: String,
    /// One runtime and client for all seeding/assertion I/O. Some helpers
    /// are polled in `wait_until` loops, so per-call construction would
    /// build a runtime per iteration.
    pub(crate) rt: tokio::runtime::Runtime,
    pub(crate) client: Arc<dyn ObjectStore>,
}

impl Gateway {
    /// Start the selected store and create the test bucket, named for `name`
    /// by [`docker_name`]. A write left over from another run's store can
    /// reach this one, which has no bucket of that run's name.
    pub(crate) fn start(name: &str) -> Gateway {
        let store = S3Store::start(None)
            .expect("start the S3 store (is Docker running? first run pulls the image)");
        Gateway::over(store, name)
    }

    /// [`Gateway::start`] with a store that [`Gateway::limit_reads`] can limit.
    pub(crate) fn start_throttling(name: &str) -> Gateway {
        let store = S3Store::start_throttling()
            .expect("start the S3 store (is Docker running? first run pulls the image)");
        Gateway::over(store, name)
    }

    fn over(container: S3Store, name: &str) -> Gateway {
        let bucket = docker_name(name);
        container.create_bucket(&bucket).expect("create the bucket");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let client = build_client(&container, &bucket);
        Gateway {
            container,
            bucket,
            rt,
            client,
        }
    }

    /// Limit the bucket's requests, as [`S3Store::limit_bucket_reads`] does.
    pub(crate) fn limit_reads(&self) {
        self.container
            .limit_bucket_reads(&self.bucket)
            .unwrap_or_else(|e| panic!("{e}"));
    }

    /// A client that sends each request once and reports the store's answer.
    pub(crate) fn client_without_retries(&self) -> AmazonS3 {
        self.container
            .client_builder(&self.bucket)
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..object_store::RetryConfig::default()
            })
            .build()
            .expect("client builds")
    }

    /// The store this gateway runs.
    pub(crate) fn store(&self) -> Store {
        self.container.store()
    }

    /// The `object_store` options an `s3` store needs to reach this store,
    /// as YAML map entries indented eight spaces.
    pub(crate) fn object_store_yaml(&self) -> String {
        self.container.object_store_yaml()
    }

    pub(crate) fn seed(&self, objects: Vec<(String, Vec<u8>)>) {
        use futures_util::StreamExt as _;
        let client = &self.client;
        self.rt.block_on(async {
            futures_util::stream::iter(objects.into_iter().map(|(key, body)| {
                let client = Arc::clone(client);
                async move {
                    client
                        .put(&StorePath::from(key.as_str()), PutPayload::from(body))
                        .await
                        .expect("seed object");
                }
            }))
            .buffer_unordered(32)
            .collect::<Vec<()>>()
            .await;
        });
    }

    /// The bucket's client as its concrete type, for its paginated listing.
    pub(crate) fn s3(&self) -> AmazonS3 {
        self.container
            .client_builder(&self.bucket)
            .build()
            .expect("client builds")
    }

    /// PUT `body` at the raw `key`, which `object_store`'s `Path` cannot
    /// hold, such as a folder marker ending in `/`.
    pub(crate) fn put_raw(&self, key: &str, body: &str) {
        self.container
            .put_raw(&self.bucket, key, body)
            .unwrap_or_else(|e| panic!("PUT {key}: {e}"));
    }
}

/// A signed `object_store` client for seeding and assertions.
fn build_client(container: &S3Store, bucket: &str) -> Arc<dyn ObjectStore> {
    Arc::new(
        container
            .client_builder(bucket)
            .build()
            .expect("client builds"),
    )
}
