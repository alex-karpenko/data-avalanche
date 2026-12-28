//! What the Kafka sink is built from (config §9.4.5), and the librdkafka settings it makes of
//! it. The runtime fills it from the resolved config.

use std::collections::BTreeMap;
use std::time::Duration;

use data_avalanche_core::{TableRef, WriteMode};
use rdkafka::config::ClientConfig;

use data_avalanche_kafka::RegistryConfig;
use data_avalanche_kafka::{KafkaClient, RESERVED, topic_name_error};

/// The suffix of the default markers topic, after the sink's prefix:
/// `<prefix>._data_avalanche_markers`. It has [`RESERVED`], which no table's topic has. Core's
/// constant, shared with the config's rules and the console.
pub use data_avalanche_core::KAFKA_MARKERS_SUFFIX as MARKERS_SUFFIX;

/// The default topic template: one topic per table, Debezium's name (D-M20c.15).
pub const TOPIC_DEFAULT: &str = "{prefix}.{schema}.{table}";

/// The Debezium release a database source's envelope claims (`source.version`): the one its
/// golden tests were captured from (M20b, K7).
pub const DEBEZIUM_VERSION: &str = "3.8.0.Final";

/// `sink.kafka.compression`, the producer's `compression.type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Compression {
    None,
    Gzip,
    Snappy,
    Lz4,
    #[default]
    Zstd,
}

impl Compression {
    fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }
}

/// `sink.kafka.encoding`: the messages' format (M20d, M20e).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum MessageEncoding {
    /// Debezium's `JsonConverter`; `schemas` says whether each message carries its schema.
    #[default]
    Json,
    /// Confluent's `AvroConverter`: each key and value framed with its schema's registry id.
    Avro(RegistryConfig),
    /// Confluent's `ProtobufConverter` (`optional.for.nullables`): each key and value framed
    /// with its schema's registry id and the message index `[0]`.
    Protobuf(RegistryConfig),
}

impl MessageEncoding {
    /// The name a table's marker record keeps: `json`, `avro` or `protobuf`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Avro(_) => "avro",
            Self::Protobuf(_) => "protobuf",
        }
    }

    /// The registry the messages' schemas are registered with: `None` for JSON.
    pub fn registry(&self) -> Option<&RegistryConfig> {
        match self {
            Self::Json => None,
            Self::Avro(r) | Self::Protobuf(r) => Some(r),
        }
    }
}

/// The pipeline's Kafka sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSinkConfig {
    pub pipeline_id: String,
    /// `sink.prefix`: Debezium's topic prefix (`source.name`, the schemas' names), `{prefix}` in
    /// the topic template, and the default markers topic's.
    pub prefix: String,
    pub client: KafkaClient,
    /// `sink.kafka.topic`: the template of a table's topic, `{prefix}`, `{schema}` and `{table}`
    /// filled in (config V-153 checked its literal text).
    pub topic: String,
    /// `sink.kafka.markers_topic`; `None` = `<prefix>._data_avalanche_markers`.
    pub markers_topic: Option<String>,
    pub tombstones: bool,
    /// With [`MessageEncoding::Json`]: each message wrapped with its Connect schema.
    pub schemas: bool,
    pub encoding: MessageEncoding,
    pub compression: Compression,
    pub max_message_bytes: u64,
    pub transaction_timeout: Duration,
    pub create_topics: bool,
    pub partitions: Option<u32>,
    pub replication_factor: Option<u32>,
    pub topic_config: BTreeMap<String, String>,
    /// `sink.write_mode`: each change as a Debezium event (`changelog`), or each table's topic an
    /// upsert topic (`mirror`, M20f: the row alone, a delete a tombstone).
    pub write_mode: WriteMode,
}

impl KafkaSinkConfig {
    /// A config with the defaults of config §9.4.5 (SASL over TLS, no credentials), for tests
    /// and tools.
    pub fn new(pipeline_id: &str, prefix: &str, brokers: Vec<String>) -> Self {
        Self {
            pipeline_id: pipeline_id.to_owned(),
            prefix: prefix.to_owned(),
            client: KafkaClient::new(brokers),
            topic: TOPIC_DEFAULT.to_owned(),
            markers_topic: None,
            tombstones: true,
            schemas: true,
            encoding: MessageEncoding::Json,
            compression: Compression::Zstd,
            max_message_bytes: 1 << 20,
            transaction_timeout: Duration::from_secs(60),
            create_topics: true,
            partitions: None,
            replication_factor: None,
            topic_config: BTreeMap::new(),
            write_mode: WriteMode::Changelog,
        }
    }

    /// The producer's `transactional.id`: one per pipeline, so that a new owner's
    /// `init_transactions` fences the old one's producer (probe K2).
    pub fn transactional_id(&self) -> String {
        data_avalanche_core::kafka_transactional_id(&self.pipeline_id)
    }

    /// The compacted topic that holds each table's marker record.
    pub fn markers_topic(&self) -> String {
        self.markers_topic
            .clone()
            .unwrap_or_else(|| format!("{}.{MARKERS_SUFFIX}", self.prefix))
    }

    /// Whether tables share a topic: the template lacks `{schema}` or `{table}`. Their keys then
    /// name the table (the codec's `table_in_key`, D-M20c.15).
    pub fn shares_topics(&self) -> bool {
        !(self.topic.contains("{schema}") && self.topic.contains("{table}"))
    }

    /// A table's topic: the template with `{prefix}`, `{schema}` and `{table}` filled in, in one
    /// pass (a name that has a placeholder's text isn't filled again).
    ///
    /// # Errors
    /// Why the name can't be a table's topic: not a Kafka topic name, or it has [`RESERVED`].
    pub fn topic(&self, table: &TableRef) -> Result<String, String> {
        let mut name = String::with_capacity(self.topic.len() + 32);
        let mut rest = self.topic.as_str();
        while let Some(open) = rest.find('{') {
            name.push_str(&rest[..open]);
            let tail = &rest[open..];
            let (value, len) = match tail {
                t if t.starts_with("{prefix}") => (self.prefix.as_str(), "{prefix}".len()),
                t if t.starts_with("{schema}") => (table.schema.as_str(), "{schema}".len()),
                t if t.starts_with("{table}") => (table.name.as_str(), "{table}".len()),
                _ => ("{", 1),
            };
            name.push_str(value);
            rest = &tail[len..];
        }
        name.push_str(rest);
        if let Some(why) = topic_name_error(&name) {
            return Err(format!("its topic {why}"));
        }
        if name.contains(RESERVED) {
            return Err(format!(
                "its topic {name:?} has {RESERVED:?}, which only a markers topic's name has"
            ));
        }
        Ok(name)
    }

    /// What every client of the sink shares.
    pub fn client(&self) -> ClientConfig {
        self.client.config()
    }

    /// The transactional producer: idempotent, every replica's ack, the Java client's
    /// partitioner (murmur2 of the key), at most `max_message_bytes` a message.
    pub fn producer(&self) -> ClientConfig {
        let mut c = self.client();
        c.set("transactional.id", self.transactional_id())
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("partitioner", "murmur2_random")
            .set("compression.type", self.compression.as_str())
            .set("message.max.bytes", self.max_message_bytes.to_string())
            .set(
                "transaction.timeout.ms",
                self.transaction_timeout.as_millis().to_string(),
            );
        c
    }

    /// The markers' reader: committed records only, the end of the partition reported.
    pub fn consumer(&self) -> ClientConfig {
        let mut c = self.client();
        c.set("group.id", format!("{}-markers", self.transactional_id()))
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .set("enable.partition.eof", "true");
        c
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_producer_is_transactional_per_pipeline_and_partitions_as_java_does() {
        let cfg = KafkaSinkConfig::new("orders", "shop", vec!["k1:9092".into(), "k2:9092".into()]);
        let p = cfg.producer();
        assert_eq!(p.get("bootstrap.servers"), Some("k1:9092,k2:9092"));
        assert_eq!(p.get("transactional.id"), Some("data-avalanche-orders"));
        assert_eq!(p.get("enable.idempotence"), Some("true"));
        assert_eq!(p.get("acks"), Some("all"));
        assert_eq!(p.get("partitioner"), Some("murmur2_random"));
        assert_eq!(p.get("compression.type"), Some("zstd"));
        assert_eq!(p.get("message.max.bytes"), Some("1048576"));
        assert_eq!(p.get("transaction.timeout.ms"), Some("60000"));
        assert_eq!(p.get("security.protocol"), Some("sasl_ssl"), "the default");
        let c = cfg.consumer();
        assert_eq!(c.get("isolation.level"), Some("read_committed"));
        assert_eq!(c.get("enable.partition.eof"), Some("true"));
        assert_eq!(c.get("transactional.id"), None);
    }

    #[test]
    fn the_markers_topic_follows_the_prefix_unless_it_is_named() {
        let mut cfg = KafkaSinkConfig::new("orders", "shop", vec!["k:9092".into()]);
        assert_eq!(cfg.markers_topic(), "shop._data_avalanche_markers");
        cfg.markers_topic = Some("ops._data_avalanche_markers.orders".into());
        assert_eq!(cfg.markers_topic(), "ops._data_avalanche_markers.orders");
    }

    #[test]
    fn a_table_s_topic_fills_the_template_once() {
        let mut cfg = KafkaSinkConfig::new("p", "shop", vec!["k:9092".into()]);
        let orders = TableRef::new("public", "orders");
        assert_eq!(cfg.topic(&orders).unwrap(), "shop.public.orders");
        assert!(!cfg.shares_topics());
        cfg.topic = "cdc-{table}".into();
        assert_eq!(cfg.topic(&orders).unwrap(), "cdc-orders");
        assert!(cfg.shares_topics(), "two schemas' orders would share it");
        cfg.topic = "{prefix}.all".into();
        assert_eq!(cfg.topic(&orders).unwrap(), "shop.all");
        assert!(cfg.shares_topics());
        cfg.topic = "{schema}.{table}".into();
        let odd = TableRef::new("{table}", "x");
        assert!(
            cfg.topic(&odd).is_err(),
            "braces aren't a topic's characters"
        );
        let e = cfg.topic(&TableRef::new("public", "a b")).unwrap_err();
        assert!(e.contains("' '"), "{e}");
        let e = cfg
            .topic(&TableRef::new("public", "x_data_avalanche_y"))
            .unwrap_err();
        assert!(e.contains("_data_avalanche_"), "{e}");
        let e = cfg
            .topic(&TableRef::new("public", "a".repeat(250)))
            .unwrap_err();
        assert!(e.contains("249"), "{e}");
    }
}
