//! The `Sink` realization (D-M20c.2–6). Each table's append is one Kafka transaction: its events
//! as Debezium messages in its topic, then its marker record in the markers topic, then the
//! commit. The commit is the append's commit point; a crash before it leaves nothing a
//! `read_committed` reader sees, and the next owner's `init_transactions` aborts it (probe K2).
//!
//! The writer starts lazily, at the first call that needs it: it builds the producer, runs
//! `init_transactions` (which fences any older producer of the pipeline and ends its open
//! transaction), checks the markers topic, then reads it to its end into a cache. The pipeline
//! writes its tables one call at a time, so the cache is the truth while the producer lives. Any
//! failure after a transaction began drops the producer: the next call starts again, and the
//! markers it reads say whether the failed commit landed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use data_avalanche_codec::{
    Connector, DebeziumAvro, DebeziumJson, DebeziumProtobuf, DebeziumSource, KafkaMessage,
    UpsertAvro, UpsertJson, UpsertProtobuf, debezium_avro, debezium_avro_schemas, debezium_json,
    debezium_protobuf, debezium_protobuf_schemas, upsert_avro, upsert_avro_schemas, upsert_json,
    upsert_protobuf, upsert_protobuf_schemas,
};
use data_avalanche_core::{
    CommitCost, CommitMarker, CommitOutcome, EvolveOutcome, KafkaOffsets, KafkaSinkDetail,
    KafkaTableFacts, SchemaDelta, SchemaOp, Sink, SinkCapabilities, SinkDetail, SinkError,
    SinkIncident, SinkKind, SinkTableState, SourceEngine, SourceOrigin, SourcePosition,
    TableChangeLog, TableChangeSet, TableFacts, TableRef, TableSinkFacts, TableSpec, WriteMode,
    appended_schema, check_log_columns, check_set_columns,
};
use rdkafka::admin::{NewTopic, TopicReplication};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};

use crate::admin::{TopicMeta, is_compact, topic_in, upsert_topic_warning};
use crate::config::{DEBEZIUM_VERSION, KafkaSinkConfig, MessageEncoding};
use crate::error::{Class, Errors, classify, classify_code};
use crate::record::{MarkerRecord, marker_key};
use data_avalanche_kafka::{RegistryError, SchemaRegistry, SchemaType, SubjectStrategy};

/// How long the start's `init_transactions`, an admin call or a read of the markers may take.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a table's facts may read its topic and its subject beyond its marker: the table's
/// page shows what was read by then (its marker's facts always), well within the API's wait.
pub(crate) const FACTS_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a send waits for room in librdkafka's queue before it tries again.
const QUEUE_WAIT: Duration = Duration::from_millis(10);

pub(crate) fn permanent(reason: impl Into<String>) -> SinkError {
    SinkError::Permanent {
        reason: reason.into(),
    }
}

pub(crate) fn transient(reason: impl Into<String>) -> SinkError {
    SinkError::Transient {
        reason: reason.into(),
    }
}

/// A blocking librdkafka call on tokio's blocking pool. Its panic goes on here: as an error it
/// would pass for an outage, retried for ever (DA-CLUS-18).
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, SinkError> {
    match tokio::task::spawn_blocking(f).await {
        Ok(done) => Ok(done),
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(transient(format!("a Kafka call didn't finish: {e}"))),
    }
}

/// A librdkafka client dropped on tokio's blocking pool: a producer's drop purges its queue,
/// flushes for up to 500 ms and joins its threads, an admin client's joins its own. Outside a
/// runtime it drops where it is.
pub(crate) struct OffRuntime<T: Send + 'static>(Option<T>);

impl<T: Send + 'static> OffRuntime<T> {
    pub(crate) fn new(client: T) -> Self {
        Self(Some(client))
    }
}

impl<T: Send + 'static> std::ops::Deref for OffRuntime<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.0.as_ref().expect("taken only by the drop")
    }
}

impl<T: Send + 'static> Drop for OffRuntime<T> {
    fn drop(&mut self) {
        let Some(client) = self.0.take() else { return };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            // Not awaited: the drop goes on while the caller does.
            drop(runtime.spawn_blocking(move || drop(client)));
        }
    }
}

/// What the sink knows of a table's topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TopicFacts {
    /// `cleanup.policy` includes `compact`: no null key (a truncate's, a keyless table's).
    compacted: bool,
}

/// The pipeline's marker records, by table: the last one each table has.
type Markers = BTreeMap<TableRef, MarkerRecord>;

/// The live producer and what it has read.
struct Writer {
    producer: OffRuntime<FutureProducer<Errors>>,
    markers: BTreeMap<TableRef, MarkerRecord>,
    topics: BTreeMap<String, TopicFacts>,
}

/// What a writer's state is between calls.
enum State {
    /// No producer yet, or the last one was dropped after a failure.
    Idle,
    Live(Box<Writer>),
    /// A newer producer fenced ours: every append and evolve is `Fenced` from now on
    /// (D-M20c.5), the epoch reported the call's own plus one (the calls don't all have the same
    /// one). An `ensure_table`, which has no epoch to report, starts the writer again.
    Fenced,
}

/// The pipeline's tables as Kafka topics, `<prefix>.<schema>.<table>`.
pub struct KafkaSink {
    pub(crate) config: KafkaSinkConfig,
    capabilities: SinkCapabilities,
    pub(crate) errors: Errors,
    /// `false` for a reader (the API's table facts): it never builds a producer, which would
    /// fence the writer, and reads the markers afresh, but for calls made at once.
    writes: bool,
    /// A reader's last markers read and when it ended. A call that asked before that end takes
    /// it, so calls made at once share one read (the table page's facts and columns, read
    /// together); a later call reads again. A read that failed leaves nothing: the calls queued
    /// behind it (the lock is held while it reads) each read again in turn, so a reader's two
    /// calls wait at most twice `markers_timeout`.
    last_read: tokio::sync::Mutex<Option<(Instant, Arc<Markers>)>>,
    source: Mutex<Option<DebeziumSource>>,
    /// The registry client, with [`MessageEncoding::Avro`] and [`MessageEncoding::Protobuf`]:
    /// the writer's, and a reader's for the table facts' subject. Built with the sink, so a
    /// config it can't build (a PEM) halts each table at its first append.
    registry: Result<Option<SchemaRegistry>, RegistryError>,
    /// The writer's transactions and last failures since it was built: the console's Sink
    /// panel ([`Sink::detail`]).
    detail: Mutex<KafkaSinkDetail>,
    state: tokio::sync::Mutex<State>,
    /// Tests: what happens just before an append's commit.
    #[cfg(test)]
    pub(crate) before_commit: Mutex<BeforeCommit>,
    /// Tests: how long the markers read may wait for the partition's end.
    #[cfg(test)]
    pub(crate) markers_timeout: Mutex<Duration>,
    /// Tests: how many times the markers topic was read.
    #[cfg(test)]
    pub(crate) markers_reads: std::sync::atomic::AtomicUsize,
}

/// Tests: just before an append's `commit_transaction`, the process dies (the producer is
/// leaked with its transaction open), or the commit goes out but its answer is lost.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BeforeCommit {
    Continue,
    Crash,
    LoseAnswer,
    /// The call never reaches the commit (a session aborted it).
    HangBefore,
    /// The commit goes out, and the call never returns (a session aborted it).
    HangAfter,
}

impl std::fmt::Debug for KafkaSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSink")
            .field("config", &self.config)
            .field("writes", &self.writes)
            .finish_non_exhaustive()
    }
}

impl KafkaSink {
    /// The pipeline's writer. Nothing connects until the first call.
    pub fn new(config: KafkaSinkConfig) -> Self {
        Self::build(config, true)
    }

    /// A reader of the markers only, for the table facts any node serves.
    pub fn reader(config: KafkaSinkConfig) -> Self {
        Self::build(config, false)
    }

    fn build(config: KafkaSinkConfig, writes: bool) -> Self {
        let registry = config
            .encoding
            .registry()
            .map(SchemaRegistry::new)
            .transpose();
        let detail = Mutex::new(KafkaSinkDetail {
            transactional_id: config.transactional_id(),
            ..KafkaSinkDetail::default()
        });
        Self {
            config,
            registry,
            detail,
            capabilities: SinkCapabilities {
                write_modes: [WriteMode::Changelog, WriteMode::Mirror].into(),
                schema_ops: [SchemaOp::AddColumn].into(),
                partition_transforms: BTreeSet::new(),
            },
            errors: Errors::default(),
            writes,
            last_read: tokio::sync::Mutex::new(None),
            source: Mutex::new(None),
            state: tokio::sync::Mutex::new(State::Idle),
            #[cfg(test)]
            before_commit: Mutex::new(BeforeCommit::Continue),
            #[cfg(test)]
            markers_timeout: Mutex::new(CALL_TIMEOUT),
            #[cfg(test)]
            markers_reads: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub fn config(&self) -> &KafkaSinkConfig {
        &self.config
    }

    /// A table's topic: `sink.kafka.topic` filled in (D-M20c.15).
    ///
    /// # Errors
    /// `Permanent` when the name isn't a Kafka topic name (longer than 249 characters, or a
    /// character other than ASCII letters, digits, `.`, `_` and `-`: none is replaced, unlike
    /// Debezium does), or has `_data_avalanche_`, which only a markers topic's name has.
    pub fn topic(&self, table: &TableRef) -> Result<String, SinkError> {
        self.config
            .topic(table)
            .map_err(|why| permanent(format!("table {table}: {why}")))
    }

    /// How long the markers read may wait for the partition's high watermark.
    #[cfg(not(test))]
    pub(crate) fn markers_timeout(&self) -> Duration {
        CALL_TIMEOUT
    }

    #[cfg(test)]
    pub(crate) fn markers_timeout(&self) -> Duration {
        *self.markers_timeout.lock().expect("not poisoned")
    }

    /// The writer, started if it isn't; `None` when a newer producer fenced it.
    async fn live<'a>(&self, state: &'a mut State) -> Result<Option<&'a mut Writer>, SinkError> {
        if matches!(state, State::Fenced) {
            return Ok(None);
        }
        if matches!(state, State::Idle) {
            *state = State::Live(Box::new(self.start().await?));
        }
        match state {
            State::Live(w) => Ok(Some(w)),
            _ => unreachable!("started above"),
        }
    }

    /// A reader never writes: its producer would fence the writer.
    fn writer_only(&self, what: &str) -> Result<(), SinkError> {
        if self.writes {
            Ok(())
        } else {
            Err(permanent(format!(
                "{what}: a reader doesn't write (it never builds a producer)"
            )))
        }
    }

    /// Builds the producer, fences the older ones, checks the markers topic and reads it.
    async fn start(&self) -> Result<Writer, SinkError> {
        self.errors.clear();
        let producer: FutureProducer<Errors> = self
            .config
            .producer()
            .create_with_context(self.errors.clone())
            .map_err(|e| permanent(self.errors.reason("the Kafka producer's settings", &e)))?;
        let producer = OffRuntime::new(producer);
        let p = producer.clone();
        blocking(move || p.init_transactions(CALL_TIMEOUT))
            .await?
            .map_err(|e| match classify(&e) {
                Class::Permanent => permanent(self.errors.reason("init_transactions", &e)),
                _ => transient(self.errors.reason("init_transactions", &e)),
            })?;
        self.ensure_markers_topic().await?;
        let markers = self.read_markers().await?;
        tracing::info!(
            pipeline = %self.config.pipeline_id,
            tables = markers.len(),
            "Kafka producer started"
        );
        Ok(Writer {
            producer,
            markers,
            topics: BTreeMap::new(),
        })
    }

    /// `f` of the markers: the writer's cache, or a fresh read (a reader's, shared by the calls
    /// made at once, or a fenced writer's: what the newer owner wrote).
    async fn with_markers<T>(
        &self,
        f: impl FnOnce(&BTreeMap<TableRef, MarkerRecord>) -> T,
    ) -> Result<T, SinkError> {
        if !self.writes {
            let asked = Instant::now();
            let mut last = self.last_read.lock().await;
            if let Some((ended, markers)) = last.as_ref()
                && *ended >= asked
            {
                return Ok(f(markers));
            }
            let markers = Arc::new(self.read_markers().await?);
            *last = Some((Instant::now(), Arc::clone(&markers)));
            return Ok(f(&markers));
        }
        let mut state = self.state.lock().await;
        match self.live(&mut state).await? {
            Some(w) => Ok(f(&w.markers)),
            None => Ok(f(&self.read_markers().await?)),
        }
    }

    /// The table's marker record.
    async fn marker_of(&self, table: &TableRef) -> Result<Option<MarkerRecord>, SinkError> {
        self.with_markers(|m| m.get(table).cloned()).await
    }

    /// The facts of a table's topic, read once per producer.
    async fn topic_facts(&self, w: &mut Writer, topic: &str) -> Result<TopicFacts, SinkError> {
        if let Some(f) = w.topics.get(topic) {
            return Ok(*f);
        }
        let policy = self.cleanup_policy(topic).await?;
        let facts = TopicFacts {
            compacted: is_compact(&policy),
        };
        if self.config.write_mode == WriteMode::Mirror
            && let Some(warning) = upsert_topic_warning(topic, &policy)
        {
            tracing::warn!(pipeline = %self.config.pipeline_id, "{warning}");
        }
        w.topics.insert(topic.to_owned(), facts);
        Ok(facts)
    }

    /// The `source` block's facts: what `bind_source` was told, under the sink's prefix.
    pub(crate) fn debezium_source(&self, table: &TableRef) -> Result<DebeziumSource, SinkError> {
        self.source
            .lock()
            .expect("not poisoned")
            .clone()
            .ok_or_else(|| {
                permanent(format!(
                    "table {table}: the Kafka sink wasn't told the source's server (bind_source)"
                ))
            })
    }

    /// The table's marker record is this pipeline's, and its topic the one the template names
    /// now: a table's topic doesn't move (its events would be split across two topics).
    fn check_record(&self, table: &TableRef, r: &MarkerRecord) -> Result<(), SinkError> {
        if r.pipeline != self.config.pipeline_id {
            return Err(permanent(format!(
                "table {table}: the marker is pipeline {:?}'s, this sink writes for {:?}",
                r.pipeline, self.config.pipeline_id
            )));
        }
        let topic = self.topic(table)?;
        if r.topic != topic {
            return Err(permanent(format!(
                "table {table}: its events are in topic {}, and sink.kafka.topic now names {topic}: \
                 a table's topic doesn't change (set sink.kafka.topic back, or re-seed the pipeline)",
                r.topic
            )));
        }
        let mode = self.config.write_mode.as_str();
        if r.write_mode != mode {
            return Err(permanent(format!(
                "table {table}: its topic {} was written in write_mode {}, and sink.write_mode is \
                 {mode}: a table keeps the mode it was created with (write to another sink.prefix \
                 (and sink.kafka.markers_topic, if it is set), or re-seed the pipeline)",
                r.topic, r.write_mode
            )));
        }
        let encoding = self.config.encoding.name();
        if r.encoding != encoding {
            return Err(permanent(format!(
                "table {table}: its messages in topic {} are {}, and sink.kafka.encoding is \
                 {encoding}: a table's encoding doesn't change, since its consumers read one \
                 format (set sink.kafka.encoding back, or write to another sink.prefix \
                 (and sink.kafka.markers_topic, if it is set))",
                r.topic, r.encoding
            )));
        }
        Ok(())
    }

    /// The log's events as Debezium messages in the sink's encoding. In Avro and Protobuf, the
    /// key's and the value's schemas are registered first (once per schema and subject); a
    /// schema the registry refuses halts the table, one it can't reach now is retried.
    async fn messages(
        &self,
        log: &TableChangeLog,
        topic: &str,
    ) -> Result<Vec<KafkaMessage>, SinkError> {
        let table = &log.table;
        let source = self.debezium_source(table)?;
        let codec = |e: data_avalanche_codec::CodecError| permanent(format!("table {table}: {e}"));
        let shared = self.config.shares_topics();
        let now_micros = now_micros();
        let tombstones = self.config.tombstones;
        match &self.config.encoding {
            MessageEncoding::Json => debezium_json(
                log,
                &source,
                &DebeziumJson {
                    schemas: self.config.schemas,
                    tombstones,
                    table_in_key: shared,
                    now_micros,
                },
            ),
            MessageEncoding::Avro(_) => {
                let s = debezium_avro_schemas(log, &source, shared).map_err(codec)?;
                let (key_schema_id, value_schema_id) = self
                    .register(
                        table,
                        topic,
                        SchemaType::Avro,
                        (&s.key, &s.key_name),
                        (&s.value, &s.value_name),
                    )
                    .await?;
                debezium_avro(
                    log,
                    &source,
                    &DebeziumAvro {
                        tombstones,
                        now_micros,
                        key_schema_id,
                        value_schema_id,
                        table_in_key: shared,
                    },
                )
            }
            MessageEncoding::Protobuf(_) => {
                let s = debezium_protobuf_schemas(log, &source, shared).map_err(codec)?;
                let (key_schema_id, value_schema_id) = self
                    .register(
                        table,
                        topic,
                        SchemaType::Protobuf,
                        (&s.key, &s.key_name),
                        (&s.value, &s.value_name),
                    )
                    .await?;
                debezium_protobuf(
                    log,
                    &source,
                    &DebeziumProtobuf {
                        tombstones,
                        now_micros,
                        key_schema_id,
                        value_schema_id,
                        table_in_key: shared,
                    },
                )
            }
        }
        .map_err(codec)
    }

    /// A mirror's change set as its upsert topic's messages in the sink's encoding (D-M20f.1):
    /// each delete a tombstone, then each upserted row alone, in the set's own columns
    /// (D-M20f.5). The schemas are registered as in [`Self::messages`].
    async fn upserts(
        &self,
        cs: &TableChangeSet,
        topic: &str,
    ) -> Result<Vec<KafkaMessage>, SinkError> {
        let table = &cs.table;
        let source = self.debezium_source(table)?;
        let codec = |e: data_avalanche_codec::CodecError| permanent(format!("table {table}: {e}"));
        let shared = self.config.shares_topics();
        match &self.config.encoding {
            MessageEncoding::Json => upsert_json(
                cs,
                &source,
                &UpsertJson {
                    schemas: self.config.schemas,
                    table_in_key: shared,
                },
            ),
            MessageEncoding::Avro(_) => {
                let s = upsert_avro_schemas(cs, &source, shared).map_err(codec)?;
                let (key_schema_id, value_schema_id) = self
                    .register(
                        table,
                        topic,
                        SchemaType::Avro,
                        (&s.key, &s.key_name),
                        (&s.value, &s.value_name),
                    )
                    .await?;
                upsert_avro(
                    cs,
                    &source,
                    &UpsertAvro {
                        key_schema_id,
                        value_schema_id,
                        table_in_key: shared,
                    },
                )
            }
            MessageEncoding::Protobuf(_) => {
                let s = upsert_protobuf_schemas(cs, &source, shared).map_err(codec)?;
                let (key_schema_id, value_schema_id) = self
                    .register(
                        table,
                        topic,
                        SchemaType::Protobuf,
                        (&s.key, &s.key_name),
                        (&s.value, &s.value_name),
                    )
                    .await?;
                upsert_protobuf(
                    cs,
                    &source,
                    &UpsertProtobuf {
                        key_schema_id,
                        value_schema_id,
                        table_in_key: shared,
                    },
                )
            }
        }
        .map_err(codec)
    }

    /// Registers a table's key schema (`None`: a keyless table's, id 0) and value schema under
    /// the subjects the registry's strategy names, and returns their ids. A schema the registry
    /// refuses halts the table; one it can't reach now is retried.
    async fn register(
        &self,
        table: &TableRef,
        topic: &str,
        kind: SchemaType,
        (key, key_name): (&Option<String>, &Option<String>),
        (value, value_name): (&String, &String),
    ) -> Result<(u32, u32), SinkError> {
        let registry = match &self.registry {
            Ok(Some(r)) => r,
            Ok(None) => {
                return Err(permanent(format!(
                    "table {table}: the {} writer has no schema registry client",
                    self.config.encoding.name()
                )));
            }
            Err(e) => return Err(permanent(format!("table {table}: {e}"))),
        };
        let strategy = registry.strategy();
        let key_id = match (key, key_name) {
            (Some(text), Some(name)) => registry
                .register(&strategy.subject(topic, name, true), kind, text)
                .await
                .map_err(|e| registry_error(table, &e))?,
            (None, _) => 0,
            (Some(_), None) => {
                return Err(permanent(format!(
                    "table {table}: the key's schema has no name"
                )));
            }
        };
        let value_id = registry
            .register(&strategy.subject(topic, value_name, false), kind, value)
            .await
            .map_err(|e| registry_error(table, &e))?;
        Ok((key_id, value_id))
    }

    /// A figure of a table's page that couldn't be read: left out, and logged.
    fn unread(&self, topic: &str, why: &str) {
        tracing::warn!(
            pipeline = %self.config.pipeline_id,
            topic,
            "a table's facts leave a figure out: {why}"
        );
    }

    /// A transaction that failed: its reason is the last failure, and one that began counts as
    /// aborted (or lost with its producer). A `begin_transaction` that failed began nothing.
    fn failed(&self, reason: String, fenced: bool, begun: bool) {
        let mut d = self.detail.lock().expect("not poisoned");
        d.aborted += aborted_count(begun);
        d.last_failure = Some(SinkIncident {
            fenced,
            ..SinkIncident::now(Some(reason))
        });
    }

    /// The table's topic as the cluster and the registry hold it, for the table's page, read
    /// within [`FACTS_TIMEOUT`]: its offsets first, then its `cleanup.policy` and its subject at
    /// once. A figure that can't be read in time is left out (`cleanup_policy`, the subject, its
    /// version); a topic the cluster doesn't hold has no partitions.
    ///
    /// # Errors
    /// The offsets can't be read in time, or the metadata lists the topic with an error other
    /// than `UnknownTopicOrPartition` (not authorized, no leader).
    async fn topic_page(&self, topic: &str) -> Result<KafkaTableFacts, SinkError> {
        let deadline = Instant::now() + FACTS_TIMEOUT;
        let admin = self.admin()?;
        let name = topic.to_owned();
        // Each blocking call waits at most what is left, so the read ends near the deadline.
        let offsets = blocking(move || {
            let c = admin.inner();
            let left = || {
                let d = deadline.saturating_duration_since(Instant::now());
                (!d.is_zero()).then_some(d).ok_or(KafkaError::MetadataFetch(
                    RDKafkaErrorCode::OperationTimedOut,
                ))
            };
            let ids = match topic_in(c, &name, left()?)? {
                TopicMeta::Absent => vec![],
                TopicMeta::Failed(code) => return Err(KafkaError::MetadataFetch(code)),
                TopicMeta::Partitions(ids) => ids,
            };
            let mut out = vec![];
            for id in ids {
                let (low, high) = c.fetch_watermarks(&name, id, left()?)?;
                out.push(KafkaOffsets {
                    partition: u32::try_from(id).unwrap_or_default(),
                    low: u64::try_from(low).unwrap_or_default(),
                    high: u64::try_from(high).unwrap_or_default(),
                });
            }
            out.sort_by_key(|o| o.partition);
            Ok::<_, KafkaError>(out)
        });
        let offsets_failed =
            |e: &KafkaError| transient(self.errors.reason(&format!("the offsets of {topic}"), e));
        let partitions = tokio::time::timeout_at(deadline.into(), offsets)
            .await
            .map_err(|_| {
                offsets_failed(&KafkaError::MetadataFetch(
                    RDKafkaErrorCode::OperationTimedOut,
                ))
            })??
            .map_err(|e| offsets_failed(&e))?;
        let offset_span = partitions
            .iter()
            .map(|p| p.high.saturating_sub(p.low))
            .sum();
        let policy = async {
            if partitions.is_empty() {
                return None;
            }
            match tokio::time::timeout_at(deadline.into(), self.cleanup_policy(topic)).await {
                Ok(Ok(p)) => Some(p),
                Ok(Err(e)) => {
                    self.unread(topic, &e.to_string());
                    None
                }
                Err(_) => {
                    self.unread(topic, "cleanup.policy: no answer in time");
                    None
                }
            }
        };
        let subject = async {
            let Ok(Some(r)) = &self.registry else {
                return (None, None);
            };
            let s = match tokio::time::timeout_at(deadline.into(), value_subject(r, topic)).await {
                Ok(Some(s)) => s,
                Ok(None) => return (None, None),
                Err(_) => {
                    self.unread(topic, "the registry's subjects: no answer in time");
                    return (None, None);
                }
            };
            let v = match tokio::time::timeout_at(deadline.into(), r.latest_version(&s)).await {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => {
                    self.unread(topic, &e.to_string());
                    None
                }
                Err(_) => {
                    self.unread(topic, &format!("subject {s}'s version: no answer in time"));
                    None
                }
            };
            (Some(s), v)
        };
        let (cleanup_policy, (subject, subject_version)) = tokio::join!(policy, subject);
        Ok(KafkaTableFacts {
            topic: topic.to_owned(),
            partitions,
            offset_span,
            cleanup_policy,
            subject,
            subject_version,
        })
    }

    /// One transaction: `messages` to `topic` (none for a reposition or an evolve), then the
    /// table's marker record. `Ok(false)` when it committed; `Ok(true)` when a newer producer
    /// fenced ours (the caller names the epoch). Any other failure drops the producer (the next
    /// call starts again and reads what landed).
    ///
    /// Cancel-safe: the writer is taken out of the state first and put back only after a
    /// commit, so a call dropped at any await (a session aborts its writer task on any error)
    /// leaves `Idle`, whatever the commit did: the next call's `init_transactions` ends an open
    /// transaction, and the markers read says whether the commit landed.
    async fn transact(
        &self,
        state: &mut State,
        topic: &str,
        table: &TableRef,
        messages: Vec<KafkaMessage>,
        record: &MarkerRecord,
    ) -> Result<bool, SinkError> {
        let key = marker_key(&self.config.pipeline_id, table);
        let value = record.to_bytes();
        let limit = self.config.max_message_bytes;
        if (key.len() + value.len()) as u64 > limit {
            return Err(permanent(format!(
                "table {table}: its marker record is {} bytes, over sink.kafka.max_message_bytes ({limit}), and it goes to the markers topic {}: raise the limit and the topic's max.message.bytes (a very wide schema, or a Kafka source with very many partitions?)",
                key.len() + value.len(),
                self.config.markers_topic()
            )));
        }
        let State::Live(mut w) = std::mem::replace(state, State::Idle) else {
            unreachable!("a transaction runs on a live writer")
        };
        let began = Instant::now();
        let outcome = match begin(&w.producer).await {
            Ok(()) => self
                .transact_on(&w.producer, topic, messages, &key, &value)
                .await
                .map_err(|f| (true, f)),
            Err(f) => Err((false, f)),
        };
        let (begun, what, e, cause) = match outcome {
            Ok(()) => {
                w.markers.insert(table.clone(), record.clone());
                *state = State::Live(w);
                self.detail.lock().expect("not poisoned").committed += 1;
                return Ok(false);
            }
            // Not a Kafka failure (a test's crash, a blocking call that didn't finish): the
            // producer goes, with whatever transaction it has open.
            Err((begun, Failure::Sink(e))) => {
                self.failed(e.to_string(), false, begun);
                return Err(e);
            }
            // Librdkafka rules this out: the marker would cover a message never written. Loud,
            // and `Permanent`, so it never passes as a quiet retry.
            Err((begun, Failure::PurgedCommitted(e))) => {
                let reason = self.errors.reason(
                    &format!(
                        "table {table}: a purged transaction committed: a message it purged is missing behind its marker"
                    ),
                    &e,
                );
                tracing::error!(pipeline = %self.config.pipeline_id, "{reason}");
                self.failed(reason.clone(), false, begun);
                return Err(permanent(reason));
            }
            Err((begun, Failure::Kafka(what, e))) => (begun, what, e, None),
            Err((begun, Failure::Purged(e, cause))) => (begun, "delivering a message", e, cause),
        };
        let reason = match cause {
            Some(cause) => self.errors.reason(
                &format!("table {table}: the transaction failed with {cause}; {what}"),
                &e,
            ),
            None => self.errors.reason(&format!("table {table}: {what}"), &e),
        };
        // A fenced producer fails what it still has queued as `PurgeQueue`: its fatal error,
        // not the call's, says it was fenced (measured, V8).
        let fatal = w.producer.client().fatal_error();
        let class = match &fatal {
            Some((code, _)) => classify_code(Some(*code)),
            None => classify(&e),
        };
        // A transaction older than its timeout is aborted by the broker the same way as a fence
        // (probe K4): that is no fence, the producer is rebuilt and the append retried.
        let fenced = is_fence(class, began.elapsed(), self.config.transaction_timeout);
        self.failed(reason.clone(), fenced, begun);
        // The state stays `Idle` below, but for a fence.
        match class {
            Class::Fenced if fenced => {
                tracing::error!(pipeline = %self.config.pipeline_id, "{reason}: fenced by a newer producer");
                *state = State::Fenced;
                Ok(true)
            }
            Class::Permanent => {
                // A producer with a fatal error can't abort. After an abort the producer is
                // dropped too: its next transaction's first message was purged (measured, the
                // broker's own size limit), and the next call's init starts clean.
                if fatal.is_none() && begun {
                    abort(&w.producer).await;
                }
                Err(permanent(reason))
            }
            Class::Fenced | Class::Transient => Err(transient(reason)),
        }
    }

    /// The writer and the table's marker record, for a commit or an append at `owner_epoch`; the
    /// outcome to return as it is when a newer producer has fenced this one.
    async fn open<'a>(
        &self,
        state: &'a mut State,
        table: &TableRef,
        owner_epoch: u64,
    ) -> Result<Result<(&'a mut Writer, MarkerRecord), CommitOutcome>, SinkError> {
        let Some(w) = self.live(state).await? else {
            return Ok(Err(CommitOutcome::Fenced {
                current_epoch: owner_epoch.saturating_add(1),
            }));
        };
        let Some(r) = w.markers.get(table).cloned() else {
            return Err(SinkError::NoTable {
                table: table.clone(),
            });
        };
        self.check_record(table, &r)?;
        if r.owner_epoch > owner_epoch {
            return Ok(Err(CommitOutcome::Fenced {
                current_epoch: r.owner_epoch,
            }));
        }
        Ok(Ok((w, r)))
    }

    /// A message over `sink.kafka.max_message_bytes` halts the table.
    fn check_sizes(&self, table: &TableRef, messages: &[KafkaMessage]) -> Result<(), SinkError> {
        let limit = self.config.max_message_bytes;
        match messages
            .iter()
            .map(message_size)
            .find(|&size| size as u64 > limit)
        {
            Some(size) => Err(permanent(format!(
                "table {table}: a message of {size} bytes is over sink.kafka.max_message_bytes ({limit}); raise it, and the topic's max.message.bytes with it"
            ))),
            None => Ok(()),
        }
    }

    /// The commit's transaction, and its outcome: `Fenced` when a newer producer got there.
    async fn finish(
        &self,
        state: &mut State,
        topic: &str,
        table: &TableRef,
        messages: Vec<KafkaMessage>,
        next: &MarkerRecord,
        owner_epoch: u64,
    ) -> Result<CommitOutcome, SinkError> {
        Ok(
            if self.transact(state, topic, table, messages, next).await? {
                CommitOutcome::Fenced {
                    current_epoch: owner_epoch.saturating_add(1),
                }
            } else {
                CommitOutcome::Committed {
                    version: next.sequence,
                    cost: CommitCost::default(),
                }
            },
        )
    }

    /// A begun transaction's messages and marker record, then its commit.
    async fn transact_on(
        &self,
        producer: &FutureProducer<Errors>,
        topic: &str,
        messages: Vec<KafkaMessage>,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Failure> {
        let mut sent = Vec::with_capacity(messages.len() + 1);
        for m in &messages {
            sent.push(send(producer, topic, None, m.key.as_deref(), m.value.as_deref()).await?);
        }
        let markers = self.config.markers_topic();
        sent.push(send(producer, &markers, Some(0), Some(key), Some(value)).await?);
        for d in sent {
            match d.await {
                Ok(Ok(_)) => {}
                Ok(Err((e, _))) if e.rdkafka_error_code() == Some(RDKafkaErrorCode::PurgeQueue) => {
                    let cause = transaction_error(producer, &e).await?;
                    return Err(Failure::Purged(e, cause));
                }
                Ok(Err((e, _))) => return Err(Failure::Kafka("delivering a message", e)),
                Err(_) => {
                    return Err(Failure::Kafka("delivering a message", KafkaError::Canceled));
                }
            }
        }
        #[cfg(test)]
        let hook = *self.before_commit.lock().expect("not poisoned");
        #[cfg(test)]
        match hook {
            BeforeCommit::Continue => {}
            BeforeCommit::Crash => {
                // The producer is never closed: its transaction stays open, as a dead
                // process's would.
                std::mem::forget(producer.clone());
                return Err(Failure::Sink(transient("crashed before the commit (test)")));
            }
            BeforeCommit::LoseAnswer => {
                let p = producer.clone();
                let committed = blocking(move || p.commit_transaction(CALL_TIMEOUT))
                    .await
                    .map_err(Failure::Sink)?;
                committed.map_err(|e| Failure::Kafka("commit_transaction", e))?;
                return Err(Failure::Sink(transient(
                    "the commit's answer was lost (test)",
                )));
            }
            BeforeCommit::HangBefore => std::future::pending().await,
            BeforeCommit::HangAfter => {
                let p = producer.clone();
                let committed = blocking(move || p.commit_transaction(CALL_TIMEOUT))
                    .await
                    .map_err(Failure::Sink)?;
                committed.map_err(|e| Failure::Kafka("commit_transaction", e))?;
                std::future::pending().await
            }
        }
        let p = producer.clone();
        let timeout = self.config.transaction_timeout;
        blocking(move || p.commit_transaction(timeout))
            .await
            .map_err(Failure::Sink)?
            .map_err(|e| Failure::Kafka("commit_transaction", e))
    }
}

/// The subject of `topic`'s values, as the registry's strategy names it: `<topic>-value`, or the
/// one subject `<topic>-<record>` that isn't the key's (`….Key`). `None` for the record strategy
/// (the writer's record names it), a subject list that can't be read, or more than one candidate:
/// topics `t` and `t-archive` both have subjects that start `t-`, so neither is guessed.
pub(crate) async fn value_subject(r: &SchemaRegistry, topic: &str) -> Option<String> {
    match r.strategy() {
        SubjectStrategy::Topic => Some(format!("{topic}-value")),
        SubjectStrategy::Record => None,
        SubjectStrategy::TopicRecord => {
            let key = format!("{topic}-");
            let mut values = r.subjects().await.ok()?.into_iter().filter(|s| {
                s.strip_prefix(&key)
                    .is_some_and(|rest| !rest.ends_with(".Key") && !rest.is_empty())
            });
            let one = values.next()?;
            values.next().is_none().then_some(one)
        }
    }
}

/// A message's bytes against `max_message_bytes`: key and value.
fn message_size(m: &KafkaMessage) -> usize {
    m.key.as_ref().map_or(0, Vec::len) + m.value.as_ref().map_or(0, Vec::len)
}

/// A keyless table can't write to a compacted topic: Kafka refuses a message without a key.
fn keyless_on_compacted(table: &TableRef, topic: &str, hint: &str) -> SinkError {
    permanent(format!(
        "table {table} has no key, and its topic {topic} is compacted (cleanup.policy compact): Kafka refuses a message without a key there{hint}"
    ))
}

/// How a transaction failed.
enum Failure {
    Sink(SinkError),
    Kafka(&'static str, KafkaError),
    /// A message the open transaction purged (`PurgeQueue`), and the transaction's own error when
    /// it names one ([`transaction_error`]): the purge alone doesn't say why (DA-SINK-25).
    Purged(KafkaError, Option<String>),
    /// A purged transaction that committed anyway ([`transaction_error`]): `Permanent`, loud.
    PurgedCommitted(KafkaError),
}

/// What failed the open transaction once one of its messages (`purged`) was purged:
/// `commit_transaction` answers with the transaction's own error, `TopicAuthorizationFailed` for
/// a topic whose `Write` is denied (measured, M21g). It never commits: librdkafka counts a failed
/// delivery before it reports it (`rd_kafka_dr_msgq0`) and refuses to commit a transaction with
/// one (`rd_kafka_txn_op_commit_transaction`), or one in an abortable state. `Ok(None)` when the
/// answer names nothing but the failed delivery (`Inconsistent`), or isn't a transaction's error.
///
/// A purge while the transaction is still in progress, other messages in flight, makes
/// `commit_transaction` flush them first: the answer (`Inconsistent`, so `Ok(None)`) may then take
/// up to `CALL_TIMEOUT` (30 s).
///
/// # Errors
/// [`Failure::PurgedCommitted`] if the transaction committed after all, which librdkafka rules
/// out: its marker would cover a message never written. `transact` makes it `Permanent` and logs
/// it as an error; it must never pass as a quiet retry.
async fn transaction_error(
    producer: &FutureProducer<Errors>,
    purged: &KafkaError,
) -> Result<Option<String>, Failure> {
    let p = producer.clone();
    match blocking(move || p.commit_transaction(CALL_TIMEOUT)).await {
        Ok(Ok(())) => Err(Failure::PurgedCommitted(purged.clone())),
        Ok(Err(KafkaError::Transaction(t))) if t.code() != RDKafkaErrorCode::Inconsistent => {
            Ok(Some(format!("{:?}: {}", t.code(), t.string())))
        }
        _ => Ok(None),
    }
}

/// Enqueues one message, waiting for room in the queue: the messages keep their order.
async fn send(
    producer: &FutureProducer<Errors>,
    topic: &str,
    partition: Option<i32>,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
) -> Result<DeliveryFuture, Failure> {
    loop {
        let mut r: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic);
        if let Some(k) = key {
            r = r.key(k);
        }
        if let Some(v) = value {
            r = r.payload(v);
        }
        if let Some(p) = partition {
            r = r.partition(p);
        }
        match producer.send_result(r) {
            Ok(d) => return Ok(d),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _)) => {
                tokio::time::sleep(QUEUE_WAIT).await;
            }
            Err((e, _)) => return Err(Failure::Kafka("sending a message", e)),
        }
    }
}

/// Begins a transaction.
async fn begin(producer: &FutureProducer<Errors>) -> Result<(), Failure> {
    let p = producer.clone();
    blocking(move || p.begin_transaction())
        .await
        .map_err(Failure::Sink)?
        .map_err(|e| Failure::Kafka("begin_transaction", e))
}

/// Aborts the open transaction; a failure is logged (the producer goes on to the next).
async fn abort(producer: &FutureProducer<Errors>) {
    let p = producer.clone();
    match blocking(move || p.abort_transaction(CALL_TIMEOUT)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!("abort_transaction: {e}"),
        Err(e) => tracing::warn!("abort_transaction: {e}"),
    }
}

/// A registry failure as the table's: a refusal halts it (a 409 is the subject's compatibility
/// check, K6), an outage is retried.
fn registry_error(table: &TableRef, e: &RegistryError) -> SinkError {
    let hint = match e {
        RegistryError::Refused { status: 409, .. } => {
            ". The registry's compatibility check refused the table's new schema: make the \
             change compatible, or set the subject's compatibility level"
        }
        _ => "",
    };
    let reason = format!("table {table}: {e}{hint}");
    if e.is_transient() {
        transient(reason)
    } else {
        permanent(reason)
    }
}

/// Whether a failed transaction was fenced by a newer producer: the class says fenced, and the
/// transaction was younger than its timeout (an older one the broker aborted for its timeout,
/// probe K4: no fence, the producer is rebuilt and the append retried).
fn is_fence(class: Class, elapsed: Duration, timeout: Duration) -> bool {
    class == Class::Fenced && elapsed < timeout
}

/// What a failed transaction adds to the aborted count: one that began, not a failed
/// `begin_transaction` (it began nothing).
fn aborted_count(begun: bool) -> u64 {
    u64::from(begun)
}

fn fenced_ensure(table: &TableRef) -> SinkError {
    transient(format!("table {table}: fenced by a newer owner"))
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

#[async_trait]
impl Sink for KafkaSink {
    fn kind(&self) -> SinkKind {
        SinkKind::Kafka
    }

    fn capabilities(&self) -> &SinkCapabilities {
        &self.capabilities
    }

    fn bind_source(&self, origin: &SourceOrigin) {
        let (connector, version) = match origin.engine {
            SourceEngine::Postgres => (Connector::Postgresql, DEBEZIUM_VERSION),
            SourceEngine::Mysql => (Connector::Mysql, DEBEZIUM_VERSION),
            SourceEngine::Mariadb => (Connector::Mariadb, DEBEZIUM_VERSION),
            // No Debezium connector writes a Kafka source's events: the version is ours.
            SourceEngine::Kafka => (Connector::Kafka, env!("CARGO_PKG_VERSION")),
        };
        *self.source.lock().expect("not poisoned") = Some(DebeziumSource {
            connector,
            name: self.config.prefix.clone(),
            version: version.to_owned(),
            server_id: origin.server_id,
            binlog_base: origin.binlog_base.clone(),
            topics: origin.topics.clone(),
        });
    }

    async fn table_state(&self, table: &TableRef) -> Result<SinkTableState, SinkError> {
        Ok(match self.marker_of(table).await? {
            None => SinkTableState {
                exists: false,
                schema: None,
                marker: None,
                identifier: vec![],
            },
            Some(r) => SinkTableState {
                exists: true,
                schema: Some(r.table_schema().map_err(permanent)?),
                marker: if r.pipeline == self.config.pipeline_id {
                    r.marker().map_err(permanent)?
                } else {
                    None
                },
                identifier: r.identifier.clone(),
            },
        })
    }

    async fn facts(&self, table: &TableRef) -> Result<Option<TableFacts>, SinkError> {
        let Some(r) = self.marker_of(table).await? else {
            return Ok(None);
        };
        // The topic's figures are best-effort: the marker's say where the table is and its
        // version whatever the cluster or the registry answers.
        let detail = match self.topic_page(&r.topic).await {
            Ok(f) => Some(TableSinkFacts::Kafka(f)),
            Err(e) => {
                self.unread(&r.topic, &e.to_string());
                None
            }
        };
        Ok(Some(TableFacts {
            location: Some(r.topic.clone()),
            version: r.sequence,
            files: None,
            bytes: None,
            rows: None,
            detail,
        }))
    }

    fn detail(&self) -> Option<SinkDetail> {
        self.writes.then(|| {
            let mut d = self.detail.lock().expect("not poisoned").clone();
            // The registry's last answer: a schema id the client kept asked it nothing.
            if let Ok(Some(r)) = &self.registry {
                d.registry = r.last_answer();
            }
            SinkDetail::Kafka(d)
        })
    }

    async fn held_tables(&self) -> Result<Vec<TableRef>, SinkError> {
        let mut out: Vec<TableRef> = self.with_markers(|m| m.keys().cloned().collect()).await?;
        out.sort_by_key(ToString::to_string);
        Ok(out)
    }

    async fn ensure_table(&self, spec: &TableSpec) -> Result<(), SinkError> {
        let table = &spec.table;
        self.writer_only(&format!("table {table}"))?;
        if !spec.partition_by.is_empty() {
            return Err(permanent(format!(
                "table {table}: the Kafka sink partitions by the key only"
            )));
        }
        if self.config.write_mode == WriteMode::Mirror && spec.identifier.is_empty() {
            return Err(permanent(format!(
                "table {table} has no key: an upsert topic's messages are keyed (write_mode mirror)"
            )));
        }
        let topic = self.topic(table)?;
        let mut state = self.state.lock().await;
        // The trait gives `ensure_table` no epoch to report a fence with, so nothing here would
        // ever leave `Fenced`: the writer starts again (its `init_transactions`, its markers
        // read). The lease says who owns the pipeline; a newer owner's marker still fences this
        // writer's next append or evolve by its epoch.
        if matches!(*state, State::Fenced) {
            *state = State::Idle;
        }
        let Some(w) = self.live(&mut state).await? else {
            unreachable!("not fenced: started above")
        };
        if let Some(r) = w.markers.get(table) {
            return self.check_record(table, r);
        }
        // With `{schema}` and `{table}` in the template, a topic is one table's: two names can
        // still fill it alike (`{schema}_{table}`: `a.b_c` and `a_b.c`).
        if !self.config.shares_topics()
            && let Some((other, _)) = w.markers.iter().find(|(_, r)| r.topic == topic)
        {
            return Err(permanent(format!(
                "table {table}: its topic {topic} is table {other}'s already: sink.kafka.topic fills both tables' names to one topic (use a separator their names don't have)"
            )));
        }
        if !self.exists(&topic).await? {
            if !self.config.create_topics {
                return Err(permanent(format!(
                    "table {table}: topic {topic} doesn't exist and sink.kafka.create_topics is false"
                )));
            }
            let partitions = self.config.partitions.map_or(-1, |p| p as i32);
            let rf = self.config.replication_factor.map_or(-1, |r| r as i32);
            let mut new = NewTopic::new(&topic, partitions, TopicReplication::Fixed(rf));
            // An upsert topic is compacted unless topic_config says otherwise (D-M20f.4).
            let compact = self.config.write_mode == WriteMode::Mirror
                && !self.config.topic_config.contains_key("cleanup.policy");
            if compact {
                new = new.set("cleanup.policy", "compact");
            }
            for (k, v) in &self.config.topic_config {
                new = new.set(k, v);
            }
            self.create(new).await?;
        }
        let State::Live(w) = &mut *state else {
            unreachable!("live above")
        };
        let facts = self.topic_facts(w, &topic).await?;
        if facts.compacted && spec.identifier.is_empty() {
            return Err(keyless_on_compacted(
                table,
                &topic,
                ". Use a topic with cleanup.policy=delete",
            ));
        }
        let record = MarkerRecord::new(
            &self.config.pipeline_id,
            &topic,
            self.config.encoding.name(),
            self.config.write_mode,
            &spec.schema,
            &spec.identifier,
        )
        .map_err(permanent)?;
        // A fence is a transient failure: the retry starts the writer again (above).
        if self
            .transact(&mut state, &topic, table, vec![], &record)
            .await?
        {
            return Err(fenced_ensure(table));
        }
        Ok(())
    }

    async fn evolve(
        &self,
        table: &TableRef,
        delta: &SchemaDelta,
        owner_epoch: u64,
    ) -> Result<EvolveOutcome, SinkError> {
        self.writer_only(&format!("table {table}"))?;
        let mut state = self.state.lock().await;
        let fenced = EvolveOutcome::Fenced {
            current_epoch: owner_epoch.saturating_add(1),
        };
        let Some(w) = self.live(&mut state).await? else {
            return Ok(fenced);
        };
        let Some(r) = w.markers.get(table).cloned() else {
            return Err(SinkError::NoTable {
                table: table.clone(),
            });
        };
        self.check_record(table, &r)?;
        if r.owner_epoch > owner_epoch {
            return Ok(EvolveOutcome::Fenced {
                current_epoch: r.owner_epoch,
            });
        }
        let schema = r.table_schema().map_err(permanent)?;
        let (schema, warnings) = match appended_schema(&schema, delta, "messages", "Kafka") {
            Ok(x) => x,
            Err(refusal) => return Ok(refusal),
        };
        let outcome = if warnings.is_empty() {
            EvolveOutcome::Applied
        } else {
            EvolveOutcome::Degraded {
                warning: warnings.join("; "),
            }
        };
        let Some(schema) = schema else {
            return Ok(outcome);
        };
        let mut next = MarkerRecord {
            owner_epoch,
            ..r.clone()
        };
        next.set_schema(&schema).map_err(permanent)?;
        let topic = r.topic.clone();
        Ok(
            if self
                .transact(&mut state, &topic, table, vec![], &next)
                .await?
            {
                fenced
            } else {
                outcome
            },
        )
    }

    /// A mirror's commit (`write_mode: mirror`, M20f): one transaction of the set's messages in
    /// the table's upsert topic, each delete a tombstone and each upserted row alone, then the
    /// table's marker record (Data-Flow Phase 4's contract). A truncate halts the table: Kafka
    /// can't clear a topic (D-M20f.2). An unchanged (TOAST) cell is Debezium's placeholder
    /// (D-M20f.3).
    async fn commit(
        &self,
        cs: TableChangeSet,
        marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        self.writer_only(&format!("table {}", cs.table))?;
        if self.config.write_mode != WriteMode::Mirror {
            return Err(permanent(format!(
                "table {}: the Kafka sink appends (write_mode changelog); a mirror's commit needs write_mode mirror",
                cs.table
            )));
        }
        cs.validate()?;
        if marker.committed_position != cs.position.end {
            return Err(permanent(format!(
                "the marker's position {} isn't the change set's end {}",
                marker.committed_position, cs.position.end
            )));
        }
        if marker.pipeline_id != self.config.pipeline_id {
            return Err(permanent(format!(
                "the marker is pipeline {:?}'s, this sink writes for {:?}",
                marker.pipeline_id, self.config.pipeline_id
            )));
        }
        let table = cs.table.clone();
        let mut state = self.state.lock().await;
        let (w, r) = match self.open(&mut state, &table, marker.owner_epoch).await? {
            Ok(opened) => opened,
            Err(outcome) => return Ok(outcome),
        };
        let stored = r.marker().map_err(permanent)?;
        if let Some(s) = &stored
            && s.covers(&cs)?
        {
            return Ok(CommitOutcome::SkippedCovered);
        }
        let schema = r.table_schema().map_err(permanent)?;
        check_set_columns(&r.identifier, &schema, &cs)?;
        let topic = r.topic.clone();
        if cs.truncate {
            return Err(permanent(format!(
                "table {table}: a truncate can't be written to its upsert topic {topic}: Kafka \
                 can't clear a topic, and the sink doesn't know every key it holds. To start the \
                 topic afresh, delete it and create it again, compacted, then copy the table with \
                 a snapshot job without truncate (on a topic tables share, every table on it)"
            )));
        }
        // Read once per producer: a topic that isn't compacted warns (D-M20f.4).
        self.topic_facts(w, &topic).await?;
        let messages = if cs.is_empty() {
            vec![]
        } else {
            self.upserts(&cs, &topic).await?
        };
        self.check_sizes(&table, &messages)?;
        // The stored position is the union of the prior one and this commit's, or a
        // reposition's own (Data-Flow Phase 4, step 7).
        let committed_position = merged_position(&stored, cs.reposition, &marker)?;
        let mut next = MarkerRecord {
            sequence: r.sequence + u64::from(!messages.is_empty()),
            ..r.clone()
        };
        next.set_marker(&CommitMarker {
            committed_position,
            ..marker
        });
        self.finish(
            &mut state,
            &topic,
            &table,
            messages,
            &next,
            marker.owner_epoch,
        )
        .await
    }

    async fn append(
        &self,
        log: TableChangeLog,
        marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        self.writer_only(&format!("table {}", log.table))?;
        if self.config.write_mode != WriteMode::Changelog {
            return Err(permanent(format!(
                "table {}: the Kafka sink commits upsert topics (write_mode mirror); an append needs write_mode changelog",
                log.table
            )));
        }
        log.validate()?;
        if marker.committed_position != log.position.end {
            return Err(permanent(format!(
                "the marker's position {} isn't the log's end {}",
                marker.committed_position, log.position.end
            )));
        }
        if marker.snapshot != log.step {
            return Err(permanent(format!(
                "the marker's snapshot step {:?} isn't the log's {:?}",
                marker.snapshot, log.step
            )));
        }
        if marker.pin != log.pin() {
            return Err(permanent(format!(
                "the marker's pin {:?} isn't the log's {:?}",
                marker.pin,
                log.pin()
            )));
        }
        if marker.pipeline_id != self.config.pipeline_id {
            return Err(permanent(format!(
                "the marker is pipeline {:?}'s, this sink writes for {:?}",
                marker.pipeline_id, self.config.pipeline_id
            )));
        }
        let table = log.table.clone();
        let mut state = self.state.lock().await;
        let (w, r) = match self.open(&mut state, &table, marker.owner_epoch).await? {
            Ok(opened) => opened,
            Err(outcome) => return Ok(outcome),
        };
        let stored = r.marker().map_err(permanent)?;
        let log = match &stored {
            Some(s) => log.after(s)?,
            None => log,
        };
        if log.events.is_empty() && !log.reposition {
            return Ok(CommitOutcome::SkippedCovered);
        }
        let schema = r.table_schema().map_err(permanent)?;
        check_log_columns(&r.identifier, &schema, &log)?;
        let topic = r.topic.clone();
        let facts = self.topic_facts(w, &topic).await?;
        if facts.compacted && r.identifier.is_empty() {
            return Err(keyless_on_compacted(&table, &topic, ""));
        }
        let mut messages = if log.events.is_empty() {
            vec![]
        } else {
            self.messages(&log, &topic).await?
        };
        if facts.compacted {
            // A keyed table's only message without a key is a truncate's (Q-M20c-3).
            let before = messages.len();
            messages.retain(|m| m.key.is_some());
            if messages.len() < before {
                tracing::warn!(
                    pipeline = %self.config.pipeline_id,
                    %table,
                    "a truncate isn't written to {topic}: the topic is compacted, and a truncate's message has no key"
                );
            }
        }
        self.check_sizes(&table, &messages)?;
        // The stored position is the union of the prior one and the log's end, or a
        // reposition's own; the pin is the log's; the snapshot step is the log's, else the
        // stored one carried on (DA-SINK-23).
        let committed_position = merged_position(&stored, log.reposition, &marker)?;
        let mut next = MarkerRecord {
            sequence: r.sequence + u64::from(!messages.is_empty()),
            ..r.clone()
        };
        next.set_marker(&CommitMarker {
            owner_epoch: marker.owner_epoch,
            committed_position,
            pipeline_id: marker.pipeline_id.clone(),
            pin: if log.reposition {
                None
            } else {
                marker.pin.clone()
            },
            snapshot: marker
                .snapshot
                .clone()
                .or_else(|| stored.and_then(|s| s.snapshot)),
        });
        self.finish(
            &mut state,
            &topic,
            &table,
            messages,
            &next,
            marker.owner_epoch,
        )
        .await
    }
}

/// The stored position is the union of the prior one and this commit's, or a reposition's own
/// (Data-Flow Phase 4, step 7).
fn merged_position(
    stored: &Option<CommitMarker>,
    reposition: bool,
    marker: &CommitMarker,
) -> Result<SourcePosition, SinkError> {
    Ok(match stored {
        Some(s) if !reposition => s.committed_position.union(&marker.committed_position)?,
        _ => marker.committed_position.clone(),
    })
}

#[cfg(test)]
mod decision_tests {
    use super::*;

    /// I3: a transaction the broker aborted for its timeout is no fence; a young one is.
    #[test]
    fn a_timeout_s_abort_is_not_a_fence() {
        let timeout = Duration::from_secs(60);
        assert!(is_fence(Class::Fenced, Duration::from_secs(1), timeout));
        assert!(!is_fence(Class::Fenced, timeout, timeout));
        assert!(!is_fence(Class::Fenced, timeout * 2, timeout));
        assert!(!is_fence(Class::Transient, Duration::ZERO, timeout));
        assert!(!is_fence(Class::Permanent, Duration::ZERO, timeout));
    }

    /// T1a: a `begin_transaction` that failed began nothing, so it is not counted as aborted.
    #[test]
    fn a_failed_begin_is_not_an_aborted_transaction() {
        assert_eq!(aborted_count(true), 1);
        assert_eq!(aborted_count(false), 0);
    }
}
