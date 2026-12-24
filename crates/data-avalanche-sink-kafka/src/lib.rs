//! The Kafka sink (`sink.type: kafka`, DA-SINK-17): a table's change events as Debezium messages
//! in its topic.
//!
//! One transactional producer per pipeline. Each table's append is one Kafka transaction, which
//! carries the table's marker record in the pipeline's compacted markers topic; consumers read
//! with `isolation.level=read_committed`. [`KafkaClient`] is shared with the 1.5 source.

mod client;
mod config;
// Task 4's `sink.rs` calls the classification and `Errors::reason`/`clear`; until it lands they
// are unused in the lib. Remove this allow with it.
#[allow(dead_code)]
mod error;
mod record;

pub use client::{
    KafkaClient, RESERVED, Sasl, SaslMechanism, Security, TOPIC_NAME_MAX, Tls, topic_name_error,
};
pub use config::{Compression, DEBEZIUM_VERSION, KafkaSinkConfig, MARKERS_SUFFIX, TOPIC_DEFAULT};
pub use error::Errors;
pub use record::{MARKER_VERSION, MarkerRecord, PinDoc, StepDoc, marker_key, parse_marker_key};
