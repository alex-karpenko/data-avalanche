//! The Kafka sink (`sink.type: kafka`, DA-SINK-17): a table's change events as Debezium messages
//! in its topic.
//!
//! One transactional producer per pipeline. Each table's append is one Kafka transaction, which
//! carries the table's marker record in the pipeline's compacted markers topic; consumers read
//! with `isolation.level=read_committed`. [`KafkaClient`] is `data-avalanche-kafka`'s, shared with
//! the source.

mod admin;
mod config;
mod error;
mod markers;
mod record;
mod registry;
mod sink;
#[cfg(test)]
mod tests;

pub use config::{
    Compression, DEBEZIUM_VERSION, KafkaSinkConfig, MARKERS_SUFFIX, MessageEncoding, TOPIC_DEFAULT,
};
pub use data_avalanche_kafka::{
    KafkaClient, RESERVED, Sasl, SaslMechanism, Security, TOPIC_NAME_MAX, Tls, topic_name_error,
};
pub use error::Errors;
pub use record::{MARKER_VERSION, MarkerRecord, PinDoc, StepDoc, marker_key, parse_marker_key};
pub use registry::{
    BasicAuth, REGISTRY_TIMEOUT, RegistryConfig, RegistryError, SchemaRegistry, SchemaType,
    SubjectStrategy,
};
pub use sink::KafkaSink;
