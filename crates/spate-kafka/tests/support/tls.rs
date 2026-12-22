//! A broker that speaks TLS on its host listener, and the clients run against
//! it.

#[allow(unused_imports, reason = "each target uses a different subset")]
pub(crate) use spate_test_kafka_client::tls::{
    SYSTEM_CLIENT_DONE, connector_clients, create_topic, raw, system_ca_clients, tls_source,
    verifies,
};
use spate_test_support::{KafkaBroker, SingleBroker, TestCa, pem};
use testcontainers::ImageExt as _;

/// Boots a TLS broker signed by a fresh CA, and returns the CA as PEM and the
/// container.
pub(crate) fn start_tls_broker() -> (String, SingleBroker) {
    let ca = TestCa::new("spate-kafka-test CA");
    let (chain, key) = ca.leaf(&["127.0.0.1", "localhost"]);
    // Kafka reads these as properties, where `\n` is a newline.
    let inline = |pem: String| pem.replace('\n', "\\n");
    let kafka = SingleBroker::start(
        KafkaBroker::selected()
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "BROKER:PLAINTEXT,PLAINTEXT:SSL,CONTROLLER:PLAINTEXT",
            )
            .with_env_var("KAFKA_SSL_KEYSTORE_TYPE", "PEM")
            .with_env_var(
                "KAFKA_SSL_KEYSTORE_KEY",
                inline(pem("PRIVATE KEY", key.secret_pkcs8_der())),
            )
            .with_env_var(
                "KAFKA_SSL_KEYSTORE_CERTIFICATE_CHAIN",
                inline(pem("CERTIFICATE", &chain)),
            ),
    )
    .expect("start kafka container");
    (pem("CERTIFICATE", &ca.der()), kafka)
}
