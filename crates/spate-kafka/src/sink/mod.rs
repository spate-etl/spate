//! Kafka producer sink: pipelines terminate in a Kafka topic. The crate
//! docs describe its two halves and its delivery semantics.

mod config;
mod context;
mod encoder;
pub(crate) mod frame;
pub(crate) mod metrics;
mod writer;

#[cfg(test)]
pub(crate) use config::Producer as SinkRole;
pub use config::{KafkaCompression, KafkaSink, KafkaSinkConfig};
pub(crate) use context::{SinkContext, SinkHooks};
pub use encoder::{
    BytesKeyFn, KafkaEncoder, KafkaFormatEncoder, KafkaJsonEncoder, KafkaMessage, KeyFn,
    MessageEncoder,
};
pub(crate) use writer::owned_headers;
pub use writer::{KafkaEndpoint, KafkaWriter};
#[cfg(feature = "testing")]
pub(crate) use writer::{message_headers, parse_messages};
