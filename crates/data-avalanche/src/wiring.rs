//! Each pipeline's source and sink, built for every worker run.

use std::sync::Arc;

use data_avalanche_cluster::{Parts, WorkerFactory};
use data_avalanche_codec::Encoding;
use data_avalanche_config::{
    Globals, MergeConcurrency, ObjectCompression, ObjectEncoding, Pipeline, SinkType, SourceType,
    TimestampNtzAs,
};
use data_avalanche_core::{Sink, SourceConnector};
use data_avalanche_pipeline::{Hooks, NoHooks};
use data_avalanche_sink_delta::{
    DeltaLocation, DeltaSink, DeltaSinkConfig, MergeGate, MergeLimit, NtzAs, TableDefaults,
    node_memory,
};
use data_avalanche_sink_object::{Compression, ObjectSink, ObjectSinkConfig};
use data_avalanche_source_mysql::MySqlConnector;
use data_avalanche_source_pg::PgConnector;
use data_avalanche_storage::{Backend, BucketSpec, Timeouts, join, open_bucket};

use crate::startup::backend;

/// A build without the `kafka` feature refuses a Kafka source's pipelines, as it does the sink's.
#[cfg(not(feature = "kafka"))]
const NO_KAFKA_SOURCE: &str =
    "this build has no Kafka source (the `kafka` feature); other pipelines run";

/// The Iceberg sink's refusal, for a worker's parts and a reader alike.
const ICEBERG_IN_V2: &str = "the Iceberg sink ships in v2 (D-V1.4); other pipelines run";

/// A build without the Kafka sink refuses its pipelines, for a worker's parts and a reader alike.
#[cfg(not(feature = "kafka"))]
const NO_KAFKA: &str = "this build has no Kafka sink (the `kafka` feature); other pipelines run";

/// The Kafka sink of `p` (`sink.kafka`, config §9.4.5): the topics `sink.kafka.topic` names, the
/// pipeline's transactional id and markers topic.
///
/// # Errors
/// The pipeline's sink isn't Kafka.
#[cfg(feature = "kafka")]
pub fn kafka_config(p: &Pipeline) -> Result<data_avalanche_sink_kafka::KafkaSinkConfig, String> {
    use data_avalanche_config::KafkaCompression;
    use data_avalanche_sink_kafka as k;
    let Some(c) = &p.sink.kafka else {
        return Err(format!("pipeline {}: the sink isn't Kafka", p.name));
    };
    let mut out = k::KafkaSinkConfig::new(&p.id, &p.sink.prefix, vec![]);
    out.client = kafka_client(&c.client);
    out.topic = c.topic.clone();
    out.markers_topic = c.markers_topic.clone();
    out.tombstones = c.tombstones;
    out.schemas = c.schemas;
    out.encoding = match (c.encoding, &c.schema_registry) {
        (data_avalanche_config::KafkaEncoding::Json, _) => k::MessageEncoding::Json,
        (data_avalanche_config::KafkaEncoding::Avro, Some(r)) => {
            k::MessageEncoding::Avro(registry_config(r))
        }
        (data_avalanche_config::KafkaEncoding::Protobuf, Some(r)) => {
            k::MessageEncoding::Protobuf(registry_config(r))
        }
        (
            encoding @ (data_avalanche_config::KafkaEncoding::Avro
            | data_avalanche_config::KafkaEncoding::Protobuf),
            None,
        ) => {
            return Err(format!(
                "pipeline {}: sink.kafka.encoding {} without a schema_registry",
                p.name,
                encoding.as_str()
            ));
        }
    };
    out.compression = match c.compression {
        KafkaCompression::None => k::Compression::None,
        KafkaCompression::Gzip => k::Compression::Gzip,
        KafkaCompression::Snappy => k::Compression::Snappy,
        KafkaCompression::Lz4 => k::Compression::Lz4,
        KafkaCompression::Zstd => k::Compression::Zstd,
    };
    out.max_message_bytes = c.max_message_bytes;
    out.transaction_timeout = c.transaction_timeout;
    out.create_topics = c.create_topics;
    out.partitions = c.partitions;
    out.replication_factor = c.replication_factor;
    out.topic_config = c.topic_config.clone();
    out.write_mode = match p.sink.write_mode {
        data_avalanche_config::WriteMode::Mirror => data_avalanche_core::WriteMode::Mirror,
        data_avalanche_config::WriteMode::Changelog => data_avalanche_core::WriteMode::Changelog,
    };
    Ok(out)
}

/// A PEM's text, for a client's settings.
#[cfg(feature = "kafka")]
fn pem(p: &Option<data_avalanche_config::Pem>) -> Option<String> {
    p.as_ref().map(|p| p.text.expose().to_owned())
}

/// A registry's settings (`sink.kafka.schema_registry`, `source.kafka.schema_registry`).
#[cfg(feature = "kafka")]
fn registry_config(
    r: &data_avalanche_config::SchemaRegistry,
) -> data_avalanche_sink_kafka::RegistryConfig {
    use data_avalanche_config::SubjectStrategy;
    use data_avalanche_sink_kafka as k;
    k::RegistryConfig {
        url: r.url.clone(),
        auth: r.credentials.as_ref().map(|c| k::BasicAuth {
            user: c.user().to_owned(),
            password: c.password().expose().to_owned(),
        }),
        tls: k::Tls {
            ca: pem(&r.tls.ca),
            cert: pem(&r.tls.cert),
            key: pem(&r.tls.key),
        },
        subject_strategy: match r.subject_strategy {
            SubjectStrategy::Topic => k::SubjectStrategy::Topic,
            SubjectStrategy::Record => k::SubjectStrategy::Record,
            SubjectStrategy::TopicRecord => k::SubjectStrategy::TopicRecord,
        },
    }
}

/// The Kafka source of `p` (`source.kafka`): its topics' messages read in its `encoding` and
/// `envelope` (D-M21c.1, D-M21c.3), with the pipeline's `tables` settings; a changelog pipeline
/// reads a keyless topic (D-M21c.5). Building it connects to nothing.
///
/// # Errors
/// The pipeline's source isn't Kafka, or the source can't be built.
#[cfg(feature = "kafka")]
fn kafka_source(p: &Pipeline) -> Result<Arc<dyn SourceConnector>, String> {
    use data_avalanche_codec::decode::{DecodeOptions, Envelope, NumericOverflow};
    use data_avalanche_config::{KafkaEncoding, KafkaEnvelope, NumericOverflowAction, WriteMode};
    use data_avalanche_source_kafka as s;
    let Some(k) = &p.source.kafka else {
        return Err(format!("pipeline {}: the source isn't Kafka", p.name));
    };
    let registry = || {
        k.schema_registry
            .as_ref()
            .map(registry_config)
            .ok_or_else(|| {
                format!(
                    "pipeline {}: source.kafka.encoding {} without a schema_registry",
                    p.name,
                    k.encoding.as_str()
                )
            })
    };
    let encoding = match k.encoding {
        KafkaEncoding::Json => s::Encoding::Json,
        KafkaEncoding::Avro => s::Encoding::Avro(registry()?),
        // Its decoder lands with M21c's Task 7.
        KafkaEncoding::Protobuf => return Err("the Kafka source reads no Protobuf yet".into()),
    };
    let decoder = s::KafkaDecoder::new(s::DecoderConfig {
        encoding,
        options: DecodeOptions {
            envelope: match k.envelope {
                KafkaEnvelope::Debezium => Envelope::Debezium,
                KafkaEnvelope::Upsert => Envelope::Upsert,
            },
            numeric_overflow: match p.tables.numeric_overflow_action {
                NumericOverflowAction::String => NumericOverflow::String,
                NumericOverflowAction::Error => NumericOverflow::Error,
            },
            // Each table's, from `column_types` below.
            column_types: Default::default(),
        },
        primary_key: p.tables.primary_key.clone(),
        column_types: p.tables.column_type_overrides.clone(),
        keyless: p.sink.write_mode == WriteMode::Changelog,
    })
    .map_err(|e| e.to_string())?;
    let connector = s::KafkaConnector::new(p, Arc::new(decoder)).map_err(|e| e.to_string())?;
    Ok(Arc::new(connector))
}

/// A Kafka client's settings (the config's `KafkaClient`): the sink's and the source's.
#[cfg(feature = "kafka")]
pub fn kafka_client(
    c: &data_avalanche_config::KafkaClient,
) -> data_avalanche_sink_kafka::KafkaClient {
    data_avalanche_sink_kafka::KafkaClient::from_config(c)
}

/// The Delta sink of `p` (`sink.delta`, config §9.4.3): tables at `<bucket>/<prefix>/…`.
///
/// # Errors
/// The pipeline's sink isn't Delta.
pub fn delta_config(backend: &Backend, p: &Pipeline) -> Result<DeltaSinkConfig, String> {
    let Some(d) = &p.sink.delta else {
        return Err(format!("pipeline {}: the sink isn't Delta", p.name));
    };
    Ok(DeltaSinkConfig {
        pipeline_id: p.id.clone(),
        location: DeltaLocation::Bucket {
            backend: backend.clone(),
            bucket: p.sink.store_bucket().to_owned(),
            prefix: p.sink.prefix.clone(),
            options: vec![],
        },
        table: TableDefaults {
            checkpoint_interval: d.checkpoint_interval,
            log_retention: d.log_retention,
            timestamp_ntz_as: match d.timestamp_ntz_as {
                TimestampNtzAs::TimestampNtz => NtzAs::TimestampNtz,
                TimestampNtzAs::Timestamp => NtzAs::Timestamp,
                TimestampNtzAs::String => NtzAs::String,
            },
            table_properties: d.table_properties.clone(),
        },
        merge_memory_limit: d
            .merge_memory_limit
            .map(|b| usize::try_from(b).unwrap_or(usize::MAX)),
        write_mode: match p.sink.write_mode {
            data_avalanche_config::WriteMode::Mirror => data_avalanche_core::WriteMode::Mirror,
            data_avalanche_config::WriteMode::Changelog => {
                data_avalanche_core::WriteMode::Changelog
            }
        },
    })
}

/// [`delta_config`] on the read timeouts (`Timeouts::READ`): the table page's sink, whose every
/// request is bounded (DA-API-22).
///
/// # Errors
/// The pipeline's sink isn't Delta.
pub fn delta_reader_config(backend: &Backend, p: &Pipeline) -> Result<DeltaSinkConfig, String> {
    let mut config = delta_config(backend, p)?;
    config.location = config.location.with_timeouts(&Timeouts::READ);
    Ok(config)
}

/// The object-store sink of `p` (`sink.object_store`, config §9.4.4): change files at
/// `<bucket>/<prefix>/<schema>/<table>/dt=<day>/…`.
///
/// # Errors
/// The pipeline's sink isn't the object store.
pub fn object_config(backend: &Backend, p: &Pipeline) -> Result<ObjectSinkConfig, String> {
    let Some(o) = &p.sink.object_store else {
        return Err(format!(
            "pipeline {}: the sink isn't the object store",
            p.name
        ));
    };
    let scheme = match backend {
        Backend::S3 => "s3",
        Backend::Gcs => "gs",
        Backend::Azure { .. } => "az",
    };
    let root = join(&[p.sink.store_bucket(), &p.sink.prefix]);
    Ok(ObjectSinkConfig {
        pipeline_id: p.id.clone(),
        prefix: p.sink.prefix.clone(),
        encoding: match o.encoding {
            ObjectEncoding::Parquet => Encoding::Parquet,
            ObjectEncoding::Jsonl => Encoding::Jsonl,
            ObjectEncoding::Jsona => Encoding::Jsona,
            ObjectEncoding::Cbor => Encoding::Cbor,
            ObjectEncoding::Avro => Encoding::Avro,
            ObjectEncoding::Csv => Encoding::Csv,
        },
        compression: match o.compression {
            ObjectCompression::None => Compression::None,
            ObjectCompression::Gzip => Compression::Gzip,
            ObjectCompression::Zstd => Compression::Zstd,
        },
        location: format!("{scheme}://{root}/"),
    })
}

/// `globals.sink.delta.merge_concurrency` (config §6.9) as the Delta sink's gate takes it.
fn merge_limit(c: MergeConcurrency) -> MergeLimit {
    match c {
        MergeConcurrency::Off => MergeLimit::Off,
        MergeConcurrency::Count(n) => MergeLimit::Count(n),
        MergeConcurrency::Auto => MergeLimit::Auto,
    }
}

/// Builds the pipeline's source (`source.type`: PostgreSQL, or MySQL / MariaDB) and its sink
/// (`sink.type`: Delta, or the object store). Every Delta sink MERGEs through the node's one gate.
#[derive(Debug)]
pub struct Factory {
    /// The store `globals.cloud` (and `azure.account_name`) names: both PROC (config §1.2), so
    /// resolved once.
    backend: Backend,
    hooks: Arc<dyn Hooks>,
    gate: Arc<MergeGate>,
}

impl Factory {
    /// # Errors
    /// With the `e2e-hooks` feature: a `DATA_AVALANCHE_E2E_CRASH` that names no crash point.
    pub fn new(globals: &Globals) -> Result<Self, String> {
        let limit = merge_limit(globals.sink.delta.merge_concurrency);
        let gate = MergeGate::new(limit, node_memory());
        if limit == MergeLimit::Auto {
            match gate.budget() {
                Some(b) => tracing::info!(
                    budget_bytes = b,
                    "MERGEs admitted within half the node's memory"
                ),
                None => tracing::warn!(
                    "merge_concurrency: auto, but the node's memory can't be read: MERGEs run unlimited"
                ),
            }
        }
        Ok(Self {
            backend: backend(globals),
            hooks: hooks()?,
            gate: Arc::new(gate),
        })
    }

    /// The node's MERGE gate.
    pub fn gate(&self) -> Arc<MergeGate> {
        Arc::clone(&self.gate)
    }

    /// A reload's globals: the MERGE limit applies to the MERGEs waiting and the next ones.
    pub fn reload(&self, globals: &Globals) {
        self.gate
            .set(merge_limit(globals.sink.delta.merge_concurrency));
    }

    /// The Delta sink of `p`, on the node's gate.
    ///
    /// # Errors
    /// The pipeline's sink isn't Delta.
    pub fn delta_sink(&self, p: &Pipeline) -> Result<DeltaSink, String> {
        Ok(DeltaSink::new(delta_config(&self.backend, p)?).with_merge_gate(self.gate()))
    }

    /// The object-store sink of `p`, its bucket opened with the data timeouts.
    ///
    /// # Errors
    /// The pipeline's sink isn't the object store, or its bucket can't be opened.
    pub fn object_sink(&self, p: &Pipeline) -> Result<ObjectSink, String> {
        self.object_sink_with(p, Timeouts::DATA)
    }

    fn object_sink_with(&self, p: &Pipeline, timeouts: Timeouts) -> Result<ObjectSink, String> {
        let config = object_config(&self.backend, p)?;
        let store = open_bucket(&BucketSpec {
            backend: self.backend.clone(),
            bucket: p.sink.store_bucket().to_owned(),
            options: vec![],
            timeouts,
        })
        .map_err(|e| e.to_string())?;
        ObjectSink::new(store, config).map_err(|e| e.to_string())
    }
}

#[cfg(feature = "e2e-hooks")]
fn hooks() -> Result<Arc<dyn Hooks>, String> {
    match std::env::var(crate::crash::CRASH_VAR) {
        Ok(v) if !v.is_empty() => Ok(Arc::new(crate::crash::CrashAt::parse(&v)?)),
        _ => Ok(Arc::new(NoHooks)),
    }
}

#[cfg(not(feature = "e2e-hooks"))]
#[allow(clippy::unnecessary_wraps)]
fn hooks() -> Result<Arc<dyn Hooks>, String> {
    Ok(Arc::new(NoHooks))
}

impl WorkerFactory for Factory {
    fn build(&self, p: &Pipeline) -> Result<Parts, String> {
        // The sink first: an Iceberg pipeline is refused before its source is built.
        let sink: Arc<dyn Sink> = match p.sink.kind {
            SinkType::Delta => Arc::new(self.delta_sink(p)?),
            SinkType::ObjectStore => Arc::new(self.object_sink(p)?),
            #[cfg(feature = "kafka")]
            SinkType::Kafka => {
                Arc::new(data_avalanche_sink_kafka::KafkaSink::new(kafka_config(p)?))
            }
            #[cfg(not(feature = "kafka"))]
            SinkType::Kafka => return Err(NO_KAFKA.into()),
            SinkType::Iceberg => {
                return Err(ICEBERG_IN_V2.into());
            }
        };
        let source: Arc<dyn SourceConnector> = match p.source.kind {
            SourceType::Postgres => Arc::new(PgConnector::new(p).map_err(|e| e.to_string())?),
            SourceType::Mysql => Arc::new(MySqlConnector::new(p).map_err(|e| e.to_string())?),
            #[cfg(feature = "kafka")]
            SourceType::Kafka => kafka_source(p)?,
            #[cfg(not(feature = "kafka"))]
            SourceType::Kafka => return Err(NO_KAFKA_SOURCE.into()),
        };
        Ok(Parts {
            source,
            sink,
            hooks: Arc::clone(&self.hooks),
        })
    }

    fn reader(&self, p: &Pipeline) -> Result<Arc<dyn Sink>, String> {
        Ok(match p.sink.kind {
            SinkType::Delta => Arc::new(DeltaSink::new(delta_reader_config(&self.backend, p)?)),
            SinkType::ObjectStore => Arc::new(self.object_sink_with(p, Timeouts::READ)?),
            // A reader never builds a producer: that would fence the pipeline's writer.
            #[cfg(feature = "kafka")]
            SinkType::Kafka => Arc::new(data_avalanche_sink_kafka::KafkaSink::reader(
                kafka_config(p)?,
            )),
            #[cfg(not(feature = "kafka"))]
            SinkType::Kafka => return Err(NO_KAFKA.into()),
            SinkType::Iceberg => return Err(ICEBERG_IN_V2.into()),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use data_avalanche_storage::Backend;

    use data_avalanche_config::MergeConcurrency;
    use data_avalanche_sink_delta::{MergeLimit, node_memory};

    use super::*;
    use crate::run::tests::config;

    #[test]
    fn the_delta_sink_takes_the_pipelines_sink_settings() {
        let c = config();
        let p = &c.pipelines["orders"];
        let d = delta_config(&backend(&c.globals), p).unwrap();
        assert_eq!(d.pipeline_id, "orders");
        assert_eq!(
            d.location,
            DeltaLocation::Bucket {
                backend: Backend::S3,
                bucket: "lake".into(),
                prefix: "shop".into(),
                options: vec![],
            }
        );
        assert_eq!(d.table.checkpoint_interval, 20);
        assert_eq!(d.table.log_retention, Duration::from_secs(30 * 24 * 3600));
        assert_eq!(d.table.timestamp_ntz_as, NtzAs::String);
        assert_eq!(d.merge_memory_limit, Some(64 << 20));
    }

    /// A `type: mysql` pipeline gets the MySQL source (the PostgreSQL connector refuses it).
    #[test]
    fn a_mysql_pipeline_gets_its_parts() {
        let yaml = r#"
config_version: 1
globals: { state: { bucket: app-state } }
pipelines:
  shop:
    id: shop
    source:
      type: mysql
      host: db.example.com
      db: shop
      user: cdc
      password: pw
      mysql: { replication_type: gtid }
    tables:
      include: [orders]
    sink: { type: delta, bucket: lake, delta: {} }
"#;
        let c = data_avalanche_config::load_str(
            yaml,
            &std::collections::BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{r:?}"))
        .config;
        let factory = Factory::new(&c.globals).unwrap();
        factory
            .build(&c.pipelines["shop"])
            .expect("the MySQL parts");
        factory
            .build(&config().pipelines["orders"])
            .expect("the PostgreSQL parts");
    }

    /// A `type: kafka` pipeline of `source.kafka` settings `kafka` and `write_mode`.
    fn kafka_source_config(kafka: &str, write_mode: &str) -> data_avalanche_config::ResolvedConfig {
        let yaml = format!(
            r#"
config_version: 1
globals: {{ state: {{ bucket: app-state }} }}
pipelines:
  shop:
    id: shop
    source:
      type: kafka
      kafka: {{ brokers: ["k1:9092"], prefix: dbz, security_protocol: plaintext{kafka} }}
    tables:
      include: [public.*]
    sink: {{ type: delta, bucket: lake, write_mode: {write_mode}, delta: {{}} }}
"#
        );
        data_avalanche_config::load_str(
            &yaml,
            &std::collections::BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{r:?}"))
        .config
    }

    /// A `type: kafka` source builds its connector (M21c lifts M21b's refusal), in JSON and in
    /// Avro, mirror and changelog; building connects to nothing. Protobuf waits for its decoder.
    #[cfg(feature = "kafka")]
    #[test]
    fn a_kafka_source_builds_its_connector() {
        let registry = ", encoding: avro, schema_registry: { url: \"http://registry:8081\" }";
        for (kafka, write_mode) in [("", "mirror"), (registry, "changelog")] {
            let c = kafka_source_config(kafka, write_mode);
            let factory = Factory::new(&c.globals).unwrap();
            let parts = factory
                .build(&c.pipelines["shop"])
                .unwrap_or_else(|e| panic!("{kafka}: {e}"));
            assert!(!parts.source.capabilities().fetch_rows, "{kafka}");
        }
        let protobuf = ", encoding: protobuf, schema_registry: { url: \"http://registry:8081\" }";
        let c = kafka_source_config(protobuf, "mirror");
        let Err(e) = Factory::new(&c.globals)
            .unwrap()
            .build(&c.pipelines["shop"])
        else {
            panic!("a Protobuf Kafka source's parts")
        };
        assert_eq!(e, "the Kafka source reads no Protobuf yet");
    }

    /// A build without the `kafka` feature refuses a Kafka source with one sentence, as it does
    /// the sink.
    #[cfg(not(feature = "kafka"))]
    #[test]
    fn a_build_without_kafka_refuses_a_kafka_source() {
        let c = kafka_source_config("", "mirror");
        let Err(e) = Factory::new(&c.globals)
            .unwrap()
            .build(&c.pipelines["shop"])
        else {
            panic!("a Kafka source's parts")
        };
        assert_eq!(e, NO_KAFKA_SOURCE);
    }

    /// A `kafka` pipeline's sink settings reach the Kafka sink; the factory's writer and reader
    /// are Kafka sinks, and neither connects when built.
    #[cfg(feature = "kafka")]
    #[test]
    fn the_kafka_sink_takes_the_pipelines_sink_settings() {
        use data_avalanche_core::SinkKind;
        use data_avalanche_sink_kafka as k;
        let yaml = r#"
config_version: 1
globals: { state: { bucket: app-state } }
pipelines:
  events:
    id: events
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: pw
      postgres: { publication: p, slot: s }
    tables:
      include: [public.orders]
    sink:
      type: kafka
      prefix: shop
      kafka:
        brokers: ["k1:9092", "k2:9093"]
        topic: "{prefix}.cdc.{table}"
        markers_topic: ops._data_avalanche_markers.events
        security_protocol: sasl_plaintext
        sasl: { mechanism: scram-sha-256, user: cdc, password: pw }
        tombstones: false
        compression: lz4
        max_message_bytes: 2MiB
        transaction_timeout: 30s
        partitions: 6
        replication_factor: 3
        topic_config: { retention.ms: "86400000" }
        properties: { client.id: cdc }
    state: { bucket: state }
"#;
        let c = data_avalanche_config::load_str(
            yaml,
            &std::collections::BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{r:?}"))
        .config;
        let p = &c.pipelines["events"];
        let k = kafka_config(p).unwrap();
        assert_eq!(k.pipeline_id, "events");
        assert_eq!(k.prefix, "shop");
        assert_eq!(k.client.brokers, ["k1:9092", "k2:9093"]);
        assert_eq!(k.topic, "{prefix}.cdc.{table}");
        assert_eq!(
            k.topic(&data_avalanche_core::TableRef::new("public", "orders")),
            Ok("shop.cdc.orders".to_owned())
        );
        assert!(
            k.shares_topics(),
            "two schemas' tables of one name would share one"
        );
        assert_eq!(k.markers_topic(), "ops._data_avalanche_markers.events");
        assert_eq!(k.client.security, k::Security::SaslPlaintext);
        let sasl = k.client.sasl.as_ref().unwrap();
        assert_eq!(
            (sasl.mechanism, sasl.user.as_str(), sasl.password.as_str()),
            (k::SaslMechanism::ScramSha256, "cdc", "pw")
        );
        assert!(!k.tombstones && k.schemas);
        assert_eq!(k.compression, k::Compression::Lz4);
        assert_eq!(k.max_message_bytes, 2 << 20);
        assert_eq!(k.transaction_timeout, Duration::from_secs(30));
        assert!(k.create_topics);
        assert_eq!((k.partitions, k.replication_factor), (Some(6), Some(3)));
        assert_eq!(k.topic_config["retention.ms"], "86400000");
        assert_eq!(k.client.properties["client.id"], "cdc");
        assert_eq!(
            k.write_mode,
            data_avalanche_core::WriteMode::Changelog,
            "a Kafka sink's default"
        );
        let factory = Factory::new(&c.globals).unwrap();
        assert_eq!(factory.build(p).unwrap().sink.kind(), SinkKind::Kafka);
        assert_eq!(factory.reader(p).unwrap().kind(), SinkKind::Kafka);
    }

    /// An Avro `kafka` pipeline's registry reaches the Kafka sink; JSON is the default.
    #[cfg(feature = "kafka")]
    #[test]
    fn an_avro_or_protobuf_kafka_sink_takes_its_registry() {
        use data_avalanche_sink_kafka as k;
        let yaml = |encoding: &str| {
            format!(
                r#"
config_version: 1
globals: {{ state: {{ bucket: app-state }} }}
pipelines:
  events:
    id: events
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: pw
      postgres: {{ publication: p, slot: s }}
    tables:
      include: [public.orders]
    sink:
      type: kafka
      kafka:
        brokers: ["k1:9092"]
        security_protocol: plaintext
        {encoding}
    state: {{ bucket: state }}
"#
            )
        };
        let load = |text: String| {
            data_avalanche_config::load_str(
                &text,
                &std::collections::BTreeMap::new(),
                &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
            )
            .unwrap_or_else(|r| panic!("{r:?}"))
            .config
        };
        let c = load(yaml(""));
        assert_eq!(
            kafka_config(&c.pipelines["events"]).unwrap().encoding,
            k::MessageEncoding::Json
        );
        let c = load(yaml(
            "encoding: avro\n        schema_registry: { url: \"https://sr:8081\", user: sr, password: srpw, subject_strategy: topic_record }",
        ));
        let p = &c.pipelines["events"];
        let k::MessageEncoding::Avro(r) = kafka_config(p).unwrap().encoding else {
            panic!("avro");
        };
        assert_eq!(r.url, "https://sr:8081");
        let auth = r.auth.unwrap();
        assert_eq!((auth.user.as_str(), auth.password.as_str()), ("sr", "srpw"));
        assert_eq!(r.tls, k::Tls::default());
        assert_eq!(r.subject_strategy, k::SubjectStrategy::TopicRecord);
        let factory = Factory::new(&c.globals).unwrap();
        factory.build(p).unwrap();
        factory.reader(p).unwrap();
        let c = load(yaml(
            "encoding: protobuf\n        schema_registry: { url: \"https://sr:8081\" }",
        ));
        let p = &c.pipelines["events"];
        let k::MessageEncoding::Protobuf(r) = kafka_config(p).unwrap().encoding else {
            panic!("protobuf");
        };
        assert_eq!(r, k::RegistryConfig::new("https://sr:8081"));
        Factory::new(&c.globals).unwrap().build(p).unwrap();
    }

    /// A `kafka` pipeline in `write_mode: mirror` gets a sink of upsert topics (M20f), which
    /// declares the mode.
    #[cfg(feature = "kafka")]
    #[test]
    fn a_mirror_kafka_sink_writes_upsert_topics() {
        use data_avalanche_core::WriteMode;
        let yaml = r#"
config_version: 1
globals: { state: { bucket: app-state } }
pipelines:
  events:
    id: events
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: pw
      postgres: { publication: p, slot: s }
    tables:
      include: [public.orders]
    sink:
      type: kafka
      write_mode: mirror
      kafka: { brokers: ["k1:9092"], security_protocol: plaintext }
    state: { bucket: state }
"#;
        let c = data_avalanche_config::load_str(
            yaml,
            &std::collections::BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{r:?}"))
        .config;
        let p = &c.pipelines["events"];
        assert_eq!(kafka_config(p).unwrap().write_mode, WriteMode::Mirror);
        let sink = Factory::new(&c.globals).unwrap().build(p).unwrap().sink;
        assert!(sink.capabilities().write_modes.contains(&WriteMode::Mirror));
    }

    /// Every Delta sink the factory builds MERGEs through the node's one gate, at the limit
    /// `globals.sink.delta.merge_concurrency` sets (config §6.9); `auto`'s budget is half the node's
    /// memory.
    #[test]
    fn the_sinks_of_a_node_share_its_merge_gate() {
        let mut c = config();
        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Count(2);
        let factory = Factory::new(&c.globals).unwrap();
        assert_eq!(factory.gate().limit(), MergeLimit::Count(2));
        let p = &c.pipelines["orders"];
        let (a, b) = (
            factory.delta_sink(p).unwrap(),
            factory.delta_sink(p).unwrap(),
        );
        assert!(Arc::ptr_eq(a.merge_gate(), &factory.gate()));
        assert!(Arc::ptr_eq(b.merge_gate(), &factory.gate()));
        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Auto;
        let auto = Factory::new(&c.globals).unwrap().gate();
        assert_eq!(auto.limit(), MergeLimit::Auto);
        assert_eq!(auto.budget(), node_memory().map(|m| m / 2));
    }

    /// A reload's `merge_concurrency` reaches the gate the running sinks share.
    #[test]
    fn a_reload_sets_the_merge_limit() {
        let mut c = config();
        let factory = Factory::new(&c.globals).unwrap();
        assert_eq!(factory.gate().limit(), MergeLimit::Auto, "the default");
        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Count(1);
        factory.reload(&c.globals);
        assert_eq!(factory.gate().limit(), MergeLimit::Count(1));
        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Off;
        factory.reload(&c.globals);
        assert_eq!(factory.gate().limit(), MergeLimit::Off);
    }

    /// A `type: object_store` pipeline gets the object-store sink, with its encoding and
    /// compression, at `<bucket>/<prefix>/`.
    #[test]
    fn an_object_store_pipeline_gets_its_sink() {
        let yaml = r#"
config_version: 1
globals: { state: { bucket: app-state } }
pipelines:
  shop:
    id: shop
    source: { host: h, db: shop, user: u, password: pw, postgres: { publication: p, slot: s } }
    tables: { include: ["public.*"] }
    sink: { type: object_store, bucket: lake, prefix: cdc/shop, object_store: { encoding: jsonl, compression: zstd } }
"#;
        let c = data_avalanche_config::load_str(
            yaml,
            &std::collections::BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{r:?}"))
        .config;
        let p = &c.pipelines["shop"];
        let o = object_config(&Backend::Gcs, p).unwrap();
        assert_eq!(o.pipeline_id, "shop");
        assert_eq!(o.prefix, "cdc/shop");
        assert_eq!(o.encoding, Encoding::Jsonl);
        assert_eq!(o.compression, Compression::Zstd);
        assert_eq!(o.location, "gs://lake/cdc/shop/");
        let parts = Factory::new(&c.globals)
            .unwrap()
            .build(p)
            .expect("the parts");
        assert_eq!(
            parts.sink.kind(),
            data_avalanche_core::SinkKind::ObjectStore
        );
        assert!(delta_config(&Backend::S3, p).is_err());
        let reader = Factory::new(&c.globals).unwrap().reader(p).expect("reader");
        assert_eq!(reader.kind(), data_avalanche_core::SinkKind::ObjectStore);
    }

    #[test]
    fn the_delta_reader_is_bounded_by_the_read_timeouts() {
        let c = config();
        let p = &c.pipelines["orders"];
        let b = backend(&c.globals);
        let mut r = delta_reader_config(&b, p).unwrap();
        let DeltaLocation::Bucket { options, .. } = &r.location else {
            panic!("not a bucket");
        };
        let want = [
            ("timeout", "15000ms"),
            ("connect_timeout", "2000ms"),
            ("max_retries", "2"),
            ("retry_timeout", "10000ms"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));
        assert_eq!(options.as_slice(), want.as_slice());
        let DeltaLocation::Bucket { options, .. } = &mut r.location else {
            unreachable!()
        };
        options.clear();
        assert_eq!(r, delta_config(&b, p).unwrap());
    }

    #[test]
    fn the_reader_builds_no_source() {
        let c = config();
        let mut p = c.pipelines["orders"].clone();
        p.source.postgres = None;
        let factory = Factory::new(&c.globals).unwrap();
        assert!(factory.build(&p).is_err());
        let reader = factory.reader(&p).expect("a sink alone");
        assert_eq!(reader.kind(), data_avalanche_core::SinkKind::Delta);
    }

    #[test]
    fn an_iceberg_pipeline_gets_no_parts() {
        let c = config();
        let mut p = c.pipelines["orders"].clone();
        p.sink.kind = SinkType::Iceberg;
        let factory = Factory::new(&c.globals).unwrap();
        let e = factory.build(&p).unwrap_err();
        assert!(e.contains("v2"), "{e}");
        let Err(e) = factory.reader(&p) else {
            panic!("an Iceberg pipeline got a reader");
        };
        assert!(e.contains("v2"), "{e}");
    }
}
