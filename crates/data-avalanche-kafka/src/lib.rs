//! What the Kafka sink and the Kafka source share (D-M20c.18): [`KafkaClient`], the settings any
//! Kafka client of data-avalanche connects with, and Kafka's topic names.

mod client;
mod registry;
mod topic;

pub use client::{KafkaClient, RESERVED, Sasl, SaslMechanism, Security, Tls};
pub use data_avalanche_core::position::{TOPIC_NAME_MAX, topic_name_error};
pub use registry::{
    BasicAuth, MAX_REFERENCES, REGISTRY_TIMEOUT, RegisteredSchema, RegistryConfig, RegistryError,
    SchemaReference, SchemaRegistry, SchemaType, SubjectStrategy,
};
pub use topic::table_topic;
