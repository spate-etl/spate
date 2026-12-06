//! Local HTTP and TLS servers for the crate's unit tests, and S3 stores that
//! point at them. The plain-HTTP stubs come from test-support.

pub(crate) use spate_test_support::{
    ACCESS_DENIED, closing_https_server, listing_server, oversized_failure_server,
    recording_reply_server, reply_server, stub_store_builder,
};

/// [`stub_store_builder`] with static credentials.
pub(crate) fn store_at(endpoint: &str) -> object_store::aws::AmazonS3 {
    stub_store_builder(endpoint)
        .with_access_key_id("AKIDTEST")
        .with_secret_access_key("secret")
        .build()
        .expect("build the S3 store")
}

/// [`stub_store_builder`] with static credentials, trusting `ca` and no
/// system root.
pub(crate) fn tls_store_at(endpoint: &str, ca: &TestCa) -> object_store::aws::AmazonS3 {
    stub_store_builder(endpoint)
        .with_client_options(tls_trusting(ca))
        .with_access_key_id("AKIDTEST")
        .with_secret_access_key("secret")
        .build()
        .expect("build the S3 store")
}

/// [`store_at`] sending through the client connector the source's stores
/// use, which cuts a failure answer's body.
pub(crate) fn connected_store_at(endpoint: &str) -> object_store::aws::AmazonS3 {
    stub_store_builder(endpoint)
        .with_http_connector(spate_object_store::StoreConnector::new(
            spate_object_store::UnaddressableKeys::default(),
        ))
        .with_access_key_id("AKIDTEST")
        .with_secret_access_key("secret")
        .build()
        .expect("build the S3 store")
}

/// Client options that trust `ca` and no system root.
pub(crate) fn tls_trusting(ca: &TestCa) -> object_store::ClientOptions {
    object_store::ClientOptions::new()
        .with_no_system_certificates(true)
        .with_root_certificate(
            object_store::Certificate::from_der(&ca.der()).expect("parse the CA certificate"),
        )
}

pub(crate) use spate_test_support::TestCa;

/// An error whose text is 1 MiB, with a TLS rejection behind it.
#[derive(Debug)]
pub(crate) struct LongTls(pub(crate) rustls::Error);

impl std::fmt::Display for LongTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&"x".repeat(1 << 20))
    }
}

impl std::error::Error for LongTls {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
