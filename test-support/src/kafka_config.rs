//! The builder for a client a test makes itself, outside every role: a seeding
//! producer, a reading consumer, an admin client, the mock cluster's own client.

use rdkafka::ClientConfig;
use rdkafka::client::ClientContext;
use rdkafka::config::{FromClientConfig, FromClientConfigAndContext};
use rdkafka::error::KafkaResult;

/// A client configuration a test builds itself, outside every role.
#[expect(
    clippy::disallowed_methods,
    reason = "a test client is configured outside every role"
)]
pub fn raw_config() -> ClientConfig {
    ClientConfig::new()
}

/// Builds a client from a [`raw_config`].
pub trait Raw {
    /// Builds a client with the default context.
    ///
    /// # Errors
    ///
    /// Returns librdkafka's refusal of the configuration.
    fn build<T: FromClientConfig>(&self) -> KafkaResult<T>;

    /// Builds a client with `context`.
    ///
    /// # Errors
    ///
    /// Returns librdkafka's refusal of the configuration.
    fn build_with<C, T>(&self, context: C) -> KafkaResult<T>
    where
        C: ClientContext,
        T: FromClientConfigAndContext<C>;
}

impl Raw for ClientConfig {
    #[expect(
        clippy::disallowed_methods,
        reason = "a test client is built outside every role"
    )]
    fn build<T: FromClientConfig>(&self) -> KafkaResult<T> {
        crate::leave_openssl_running();
        self.create()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "a test client is built outside every role"
    )]
    fn build_with<C, T>(&self, context: C) -> KafkaResult<T>
    where
        C: ClientContext,
        T: FromClientConfigAndContext<C>,
    {
        crate::leave_openssl_running();
        self.create_with_context(context)
    }
}
