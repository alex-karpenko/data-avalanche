//! The resolved config (config §11.1): every reference substituted, every file read, every default
//! applied. The only representation the runtime uses. Field names follow the spec's paths so the
//! reload diff (§12) can classify a change by its path. `Serialize` exists for that diff: secrets
//! serialize as fingerprints (see [`Secret`]).

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

use data_avalanche_core::LogicalType;
use serde::{Serialize, Serializer};

use crate::coerce::LogFilter;
use crate::enums::*;
use crate::material::{FileRef, Pem};
use crate::secret::Secret;
use crate::units::{HostPort, ser_duration};

fn ser_logical_map<S: Serializer>(
    map: &BTreeMap<String, LogicalType>,
    s: S,
) -> Result<S::Ok, S::Error> {
    s.collect_map(map.iter().map(|(k, v)| (k, v.to_string())))
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ResolvedConfig {
    pub config_version: u32,
    pub globals: Globals,
    /// Keyed by pipeline `id` (the immutable identity, §9.1), not by the human name.
    pub pipelines: BTreeMap<String, Pipeline>,
}

// ---- globals ----

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Globals {
    pub cloud: Cloud,
    pub state: GlobalState,
    pub api: Api,
    pub log: Log,
    pub cluster: Cluster,
    pub tracing: Tracing,
    pub azure: Azure,
    pub console: Console,
    pub sink: GlobalSink,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GlobalState {
    pub bucket: String,
    /// `""` = bucket root.
    pub prefix: String,
}

/// A `user`/`password` pair given inline or through a `credentials_file` (§4.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "from", rename_all = "snake_case")]
pub enum Credentials {
    Inline {
        user: String,
        password: Secret,
    },
    File {
        path: PathBuf,
        user: String,
        password: Secret,
    },
}

impl Credentials {
    pub fn user(&self) -> &str {
        match self {
            Self::Inline { user, .. } | Self::File { user, .. } => user,
        }
    }

    pub fn password(&self) -> &Secret {
        match self {
            Self::Inline { password, .. } | Self::File { password, .. } => password,
        }
    }
}

/// A TLS server identity (`cert` + `key`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TlsIdentity {
    pub cert: Pem,
    pub key: Pem,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Api {
    pub address: HostPort,
    /// Where the other nodes reach this node's API; `None` = derived from the gossip's
    /// advertised address, `address`'s port and `tls`.
    pub advertise_url: Option<String>,
    pub auth: ApiAuth,
    /// Set when `auth = basic`.
    pub credentials: Option<Credentials>,
    pub jwt: Option<Jwt>,
    pub oauth2: Option<ApiOauth2>,
    /// Empty = identity mapping (§6.3).
    pub role_mapping: BTreeMap<Role, Vec<String>>,
    /// `None` = TLS disabled.
    pub tls: Option<TlsIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Jwt {
    pub issuer: String,
    pub audience: Option<String>,
    pub jwks_url: String,
    pub roles_claim: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ApiOauth2 {
    pub issuer: String,
    pub audience: Option<String>,
    pub jwks_url: Option<String>,
    pub discovery_url: Option<String>,
    pub roles_claim: String,
    /// The web console's client at the provider (§6.3.1); token verification doesn't use it.
    pub client_id: Option<String>,
    /// Only for a client the provider registered as confidential.
    pub client_secret: Option<Secret>,
    pub scopes: Vec<String>,
    /// The provider's name on the sign-in page; `None` shows the issuer's host.
    pub idp_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Log {
    pub level: LogFilter,
    pub format: LogFormat,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Cluster {
    pub tokens: u32,
    pub lock_backend: LockBackend,
    #[serde(serialize_with = "ser_duration")]
    pub lease_duration: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub lease_renewal_interval: Duration,
    pub lease_safety_margin: f64,
    #[serde(serialize_with = "ser_duration")]
    pub rebalance_stabilization: Duration,
    pub max_concurrent_handoffs: u32,
    pub max_concurrent_takeovers: u32,
    #[serde(serialize_with = "ser_duration")]
    pub drain_timeout: Duration,
    pub discovery: Discovery,
    pub discovery_dns_name: Option<String>,
    pub memberlist: Memberlist,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Memberlist {
    pub join_members: Vec<HostPort>,
    /// `None` = the OS hostname, looked up by the runtime (§6.5.1).
    pub node_name: Option<String>,
    /// `""` = bind address or first private IP.
    pub advertise_addr: String,
    pub advertise_port: u16,
    pub bind_addr: Vec<IpAddr>,
    pub bind_port: u16,
    #[serde(serialize_with = "ser_duration")]
    pub gossip_interval: Duration,
    pub gossip_nodes: u32,
    #[serde(serialize_with = "ser_duration")]
    pub probe_interval: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub probe_timeout: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub push_pull_interval: Duration,
    pub retransmit_factor: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Tracing {
    /// `None` = tracing disabled.
    pub otlp_endpoint: Option<String>,
    pub sample_ratio: f64,
    /// Sent with each export (DA-OBS-7): a hosted collector's token or API key. Secrets: shown
    /// and diffed by fingerprint.
    pub headers: BTreeMap<String, Secret>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Azure {
    /// `None` = from the credential chain.
    pub account_name: Option<String>,
}

/// `globals.sink` (§6.9): what the sinks of every pipeline on a node share, by sink type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct GlobalSink {
    pub delta: GlobalDelta,
}

/// `globals.sink.delta` (§6.9): what the Delta sinks on a node share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct GlobalDelta {
    pub merge_concurrency: MergeConcurrency,
}

/// How many Delta MERGEs a node runs at once (§6.9): `auto` (as many as half the node's memory
/// holds, each MERGE weighed by its table's size; the default), a number, or `off` (no limit).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MergeConcurrency {
    Off,
    Count(u32),
    #[default]
    Auto,
}

impl Serialize for MergeConcurrency {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Off => s.serialize_str("off"),
            Self::Count(n) => s.serialize_u32(*n),
            Self::Auto => s.serialize_str("auto"),
        }
    }
}

/// `globals.console` (§6.8): the web console under `/ui/`, the retention of the events and the
/// chart history it reads (recorded whether it is on or off), and its attention thresholds.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Console {
    pub enabled: bool,
    /// Encrypts and signs the session cookie (`basic`, `oauth2`).
    pub session_key: Option<Secret>,
    pub public_url: Option<String>,
    #[serde(serialize_with = "ser_duration")]
    pub session_ttl: Duration,
    pub username_claim: String,
    pub history: Retention,
    pub events: Retention,
    /// `None`: the built-in history only.
    pub prometheus: Option<Prometheus>,
    pub attention: Attention,
}

/// `globals.console.attention` (§6.8): when the Overview lists a pipeline, a slot, a lease, a
/// job or a removal as needing attention. Each pipeline's lag target is its own `lag_target`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Attention {
    #[serde(serialize_with = "ser_duration")]
    pub lag_rising_over: Duration,
    /// Of the server's `max_slot_wal_keep_size`: over 0, at most 1.
    pub wal_share: f64,
    /// Bytes, for a server that sets no `max_slot_wal_keep_size`.
    pub wal_without_limit: u64,
    #[serde(serialize_with = "ser_duration")]
    pub paused_for: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub failed_jobs_within: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub lease_losses_within: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub unheld_for: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub removal_pending_for: Duration,
}

impl Attention {
    /// The WAL a PostgreSQL slot may hold before it needs attention: `wal_share` of the server's
    /// `max_slot_wal_keep_size`, or `wal_without_limit` when the server sets none.
    pub fn wal_threshold(&self, max_slot_wal_keep_size: Option<u64>) -> u64 {
        match max_slot_wal_keep_size {
            // Exact below 2^53 bytes (8 PiB); the product is at most the limit.
            Some(limit) => (limit as f64 * self.wal_share) as u64,
            None => self.wal_without_limit,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Retention {
    #[serde(serialize_with = "ser_duration")]
    pub retention: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Prometheus {
    pub url: String,
    pub auth: PrometheusAuth,
    /// Sent with every query; the values are secrets.
    pub headers: BTreeMap<String, Secret>,
    /// `None`: the system's roots.
    pub ca: Option<Pem>,
    /// Matchers added to every query: `name="value"`.
    pub extra_labels: BTreeMap<String, String>,
    #[serde(serialize_with = "ser_duration")]
    pub timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PrometheusAuth {
    None,
    Basic { user: String, password: Secret },
    Bearer { token: Secret },
}

// ---- pipelines ----

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Pipeline {
    /// The human name: the key under `pipelines` (`_pipeline` lineage value, metric label).
    pub name: String,
    pub id: String,
    pub source: Source,
    pub tables: Tables,
    pub sink: Sink,
    pub state: StateLocation,
    pub schema_evolution: SchemaEvolution,
    /// The lag the pipeline should stay under (§9.8): the console marks it against it and the
    /// node that runs it exports it.
    #[serde(serialize_with = "ser_duration")]
    pub lag_target: Duration,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Source {
    #[serde(rename = "type")]
    pub kind: SourceType,
    /// `None` iff `type = kafka`: a Kafka source reaches brokers, not a database (V-162).
    pub host: Option<String>,
    pub port: u16,
    /// `None` iff `type = kafka` (V-162).
    pub db: Option<String>,
    /// `None` iff `type = kafka` (V-162): its SASL credentials are `kafka.sasl`'s.
    pub credentials: Option<Credentials>,
    pub ssl_mode: SslMode,
    pub ssl_cert: Option<Pem>,
    pub ssl_key: Option<Pem>,
    pub ssl_ca: Option<Pem>,
    pub timeouts: Timeouts,
    pub toast_strategy: ToastStrategy,
    /// Set iff `type = postgres`.
    pub postgres: Option<Postgres>,
    /// Set iff `type = mysql`.
    pub mysql: Option<Mysql>,
    /// Set iff `type = kafka`.
    pub kafka: Option<SourceKafka>,
}

impl Source {
    /// A database source's host; `""` for a Kafka source, which has none (V-162).
    pub fn host(&self) -> &str {
        self.host.as_deref().unwrap_or_default()
    }

    /// A database source's database; `""` for a Kafka source, which has none (V-162).
    pub fn db(&self) -> &str {
        self.db.as_deref().unwrap_or_default()
    }

    /// A database source's credentials. `Err` for a Kafka source, whose SASL credentials are
    /// `kafka.sasl`'s (V-162): a database connector built for it refuses it.
    pub fn credentials(&self) -> Result<&Credentials, String> {
        self.credentials.as_ref().ok_or_else(|| {
            format!(
                "a {} source has no database credentials",
                self.kind.as_str()
            )
        })
    }

    /// Where the source reads, for logs and the lineage's `_source_db`: a database source's
    /// `host/db`, a Kafka source's first broker and its topic prefix (`k1:9092/shop`).
    pub fn location(&self) -> String {
        let (host, db) = self.location_parts();
        format!("{host}/{db}")
    }

    /// [`Self::location`]'s two halves: the host (a Kafka source's first broker) and the
    /// database (its topic prefix). The metric labels `source_host` and `source_db` are these.
    pub fn location_parts(&self) -> (String, String) {
        match &self.kafka {
            Some(k) => (
                k.client
                    .brokers
                    .first()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                k.prefix.clone().unwrap_or_default(),
            ),
            None => (self.host().to_owned(), self.db().to_owned()),
        }
    }
}

/// `source.kafka` (§9.2.3): the client, and which topics are the pipeline's tables.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceKafka {
    #[serde(flatten)]
    pub client: KafkaClient,
    /// The tables' topics: a template of `{prefix}`, `{schema}` and `{table}`, both of the last
    /// two in it (V-164).
    pub topic: String,
    /// `{prefix}` in `topic`; `None` when the template has none (V-165).
    pub prefix: Option<String>,
    /// The consumer group the stream's offsets are committed to; never joined (manual assignment).
    pub group_id: String,
    pub commit_offsets: bool,
    pub offset_reset_action: OffsetResetAction,
    #[serde(serialize_with = "ser_duration")]
    pub heartbeat: Duration,
    pub envelope: KafkaEnvelope,
    pub encoding: KafkaEncoding,
    /// Set iff `encoding` is `avro` or `protobuf` (V-156): where the writers' schemas are read.
    pub schema_registry: Option<SchemaRegistry>,
}

/// The default `source.kafka.topic`: Debezium's topic names.
pub const KAFKA_SOURCE_TOPIC_DEFAULT: &str = "{prefix}.{schema}.{table}";

/// The default `source.kafka.group_id` of pipeline `id`.
pub fn kafka_group_default(id: &str) -> String {
    format!("data-avalanche.{id}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Timeouts {
    #[serde(serialize_with = "ser_duration")]
    pub connect: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub command: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub snapshot: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Postgres {
    pub publication: String,
    pub slot: String,
    pub auto_cleanup: bool,
    #[serde(serialize_with = "ser_duration")]
    pub heartbeat: Duration,
    pub slot_management: SlotManagement,
    pub slot_on_orphan: SlotOnOrphan,
    /// What a start does when the server isn't the one the checkpoint was read on (another system
    /// identifier, or another timeline after a promotion): `error` halts `WAL_SOURCE_CHANGED`.
    pub source_change_action: SourceChangeAction,
    /// `None` = alert only (§9.2.1).
    pub max_wal_lag_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Mysql {
    pub replication_type: ReplicationType,
    pub tinyint1_as_bool: bool,
    pub tinyint1_detection: Tinyint1Detection,
    pub binlog_purge_action: BinlogPurgeAction,
    /// The replica id the binlog dump registers with: set, or [`derived_server_id`] of the
    /// pipeline `id` (§9.2.2, V-120).
    ///
    /// [`derived_server_id`]: crate::derived_server_id
    pub server_id: u32,
    /// `@master_heartbeat_period`, and the stream watchdog's pace (§9.2.2, V-121).
    #[serde(serialize_with = "ser_duration")]
    pub heartbeat: Duration,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Tables {
    pub include: Vec<String>,
    pub exclude: Vec<String>,
    pub snapshots: Snapshots,
    #[serde(serialize_with = "ser_logical_map")]
    pub column_type_overrides: BTreeMap<String, LogicalType>,
    pub numeric_overflow_action: NumericOverflowAction,
    pub primary_key: BTreeMap<String, Vec<String>>,
    pub partitioning: BTreeMap<String, Vec<PartitionField>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Snapshots {
    pub mode: SnapshotMode,
    pub parallelism: u32,
    pub chunk_size: u64,
    pub overrides: BTreeMap<String, SnapshotMode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PartitionField {
    pub column: String,
    pub transform: PartitionTransform,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionTransform {
    Identity,
    Bucket { n: u32 },
    Truncate { width: u32 },
    Year,
    Month,
    Day,
    Hour,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Sink {
    #[serde(rename = "type")]
    pub kind: SinkType,
    pub write_mode: WriteMode,
    /// `None` iff `type = kafka`: a Kafka sink writes topics, not a bucket (V-146).
    pub bucket: Option<String>,
    /// Defaults to the pipeline `id`.
    pub prefix: String,
    pub flush: Flush,
    /// `None` = never split (§9.4).
    pub max_transaction_batch_rows: Option<u64>,
    pub max_transaction_buffer_bytes: u64,
    pub buffer_capacity_rows: u64,
    pub metrics: SinkMetrics,
    /// Set iff `type = iceberg`.
    pub iceberg: Option<Iceberg>,
    /// Set iff `type = delta`.
    pub delta: Option<Delta>,
    /// Set iff `type = object_store`.
    pub object_store: Option<ObjectStore>,
    /// Set iff `type = kafka`.
    pub kafka: Option<Kafka>,
}

impl Sink {
    /// The bucket of a store-backed sink; `""` for a Kafka sink, which has none (V-146) and whose
    /// state is never co-located (V-145).
    pub fn store_bucket(&self) -> &str {
        self.bucket.as_deref().unwrap_or_default()
    }
}

/// How a Kafka client reaches its brokers: the keys the Kafka sink's block and (from 1.5) the Kafka
/// source's share, at the top of their block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KafkaClient {
    pub brokers: Vec<HostPort>,
    pub security_protocol: KafkaSecurity,
    /// Set iff `security_protocol` is `sasl_plaintext` or `sasl_ssl`.
    pub sasl: Option<Sasl>,
    /// In effect iff `security_protocol` is `ssl` or `sasl_ssl`.
    pub tls: KafkaTls,
    pub properties: BTreeMap<String, String>,
}

/// The markers topic's default name after the sink's prefix: `<prefix>._data_avalanche_markers`.
pub const KAFKA_MARKERS_SUFFIX: &str = "_data_avalanche_markers";

/// The default `sink.kafka.topic`: one topic per table, Debezium's names.
pub const KAFKA_TOPIC_DEFAULT: &str = "{prefix}.{schema}.{table}";

/// `sink.kafka` (§9.4.5): the client, and what the sink produces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Kafka {
    #[serde(flatten)]
    pub client: KafkaClient,
    /// The table topics' template: `{prefix}`, `{schema}` and `{table}` replaced (V-153).
    pub topic: String,
    /// `None` = `<prefix>._data_avalanche_markers`.
    pub markers_topic: Option<String>,
    pub tombstones: bool,
    pub schemas: bool,
    pub encoding: KafkaEncoding,
    /// Set iff `encoding` is `avro` or `protobuf` (V-156).
    pub schema_registry: Option<SchemaRegistry>,
    pub compression: KafkaCompression,
    pub max_message_bytes: u64,
    #[serde(serialize_with = "ser_duration")]
    pub transaction_timeout: Duration,
    pub create_topics: bool,
    /// `None` = the broker's `num.partitions`.
    pub partitions: Option<u32>,
    /// `None` = the broker's `default.replication.factor`.
    pub replication_factor: Option<u32>,
    pub topic_config: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Sasl {
    pub mechanism: SaslMechanism,
    pub credentials: Credentials,
}

/// `sink.kafka.schema_registry` (§9.4.5): where an Avro sink registers its schemas, a Confluent
/// Schema Registry's REST API (V-157).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SchemaRegistry {
    /// `http(s)://host[:port][/path]`: no user in it, no query (V-157).
    pub url: String,
    /// Basic authentication; `None` = none.
    pub credentials: Option<Credentials>,
    /// In effect iff `url` is `https://` (V-157).
    pub tls: KafkaTls,
    pub subject_strategy: SubjectStrategy,
}

/// `sink.kafka.tls` (§4.4): `None` fields are absent. Without `ca` the system's roots are used.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct KafkaTls {
    pub ca: Option<Pem>,
    pub cert: Option<Pem>,
    pub key: Option<Pem>,
}

/// `sink.object_store` (§9.4.4): every field has a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ObjectStore {
    pub encoding: ObjectEncoding,
    pub compression: ObjectCompression,
}

/// Flush triggers (§9.4.1); `None` = that trigger is disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Flush {
    pub seconds: Option<u64>,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct SinkMetrics {
    pub per_table: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Iceberg {
    pub strategy: IcebergStrategy,
    pub catalog: Catalog,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Catalog {
    #[serde(rename = "type")]
    pub kind: CatalogKind,
    /// Exactly the block matching `type` is set.
    pub glue: Option<Glue>,
    pub hive: Option<Hive>,
    pub rest: Option<Rest>,
    pub retry: Retry,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Glue {
    pub name: String,
    /// Defaults to `source.db`.
    pub database: String,
    pub strip_schema: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Hive {
    pub url: String,
    pub auth: HiveAuth,
    /// Set when `auth = ldap`.
    pub credentials: Option<Credentials>,
    /// Set when `auth = kerberos`.
    pub kerberos: Option<Kerberos>,
    pub tls: HiveTls,
    /// Defaults to `source.db`.
    pub database: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Kerberos {
    pub principal: String,
    pub keytab: FileRef,
    pub service_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HiveTls {
    pub enabled: bool,
    pub ca: Option<Pem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Rest {
    pub url: String,
    pub warehouse: Option<String>,
    pub prefix: Option<String>,
    pub auth: RestAuth,
    /// Set when `auth = bearer`.
    pub token: Option<BearerToken>,
    /// Set when `auth = oauth2`.
    pub oauth2: Option<RestOauth2>,
    /// Set when `auth = sigv4`.
    pub sigv4: Option<Sigv4>,
    pub tls_ca: Option<Pem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "from", rename_all = "snake_case")]
pub enum BearerToken {
    Inline { token: Secret },
    File { path: PathBuf, token: Secret },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestOauth2 {
    pub client: OauthClient,
    pub token_url: String,
    pub scope: Option<String>,
}

/// `client_id`/`client_secret` inline or from `oauth2.credentials_file` (§4.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "from", rename_all = "snake_case")]
pub enum OauthClient {
    Inline {
        client_id: String,
        client_secret: Secret,
    },
    File {
        path: PathBuf,
        client_id: String,
        client_secret: Secret,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Sigv4 {
    pub region: String,
    pub service: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Retry {
    pub max_attempts: u32,
    #[serde(serialize_with = "ser_duration")]
    pub base_backoff: Duration,
    #[serde(serialize_with = "ser_duration")]
    pub max_backoff: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Delta {
    pub column_mapping: ColumnMapping,
    pub checkpoint_interval: u64,
    #[serde(serialize_with = "ser_duration")]
    pub log_retention: Duration,
    pub timestamp_ntz_as: TimestampNtzAs,
    pub table_properties: BTreeMap<String, String>,
    pub catalog_type: DeltaCatalogType,
    /// The memory one MERGE may take (DataFusion's pool, R-6); `None`: no ceiling. A MERGE that
    /// needs more halts its table.
    pub merge_memory_limit: Option<u64>,
}

/// Where the pipeline's operational state lives (§9.6, §10).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "location", rename_all = "snake_case")]
pub enum StateLocation {
    /// `<sink.bucket>/<sink.prefix>/.pipeline-state/`: no `state.bucket` on the pipeline or in
    /// `defaults`. `defaults.state.prefix` has no effect here.
    CoLocated,
    /// `<bucket>/[<parent_prefix>/]<prefix>/`: `parent_prefix` is `defaults.state.prefix`,
    /// `prefix` is the pipeline's `state.prefix` or its `id`.
    Explicit {
        bucket: String,
        parent_prefix: Option<String>,
        prefix: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct SchemaEvolution {
    pub enabled: bool,
    /// `0` = idle rescan disabled.
    #[serde(serialize_with = "ser_duration")]
    pub rescan_interval: Duration,
}
