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
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use data_avalanche_codec::{Connector, DebeziumJson, DebeziumSource, KafkaMessage, debezium_json};
use data_avalanche_core::{
    CommitCost, CommitMarker, CommitOutcome, EvolveOutcome, SchemaDelta, SchemaOp, Sink,
    SinkCapabilities, SinkError, SinkKind, SinkTableState, SourceEngine, SourceOrigin,
    TableChangeLog, TableChangeSet, TableFacts, TableRef, TableSpec, WriteMode, appended_schema,
    check_log_columns,
};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};

use crate::config::{DEBEZIUM_VERSION, KafkaSinkConfig};
use crate::error::{Class, Errors, classify, classify_code};
use crate::record::{MarkerRecord, marker_key, parse_marker_key};

/// How long the start's `init_transactions`, an admin call or a read of the markers may take.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the sink waits before it asks again for a topic just created.
const VISIBLE_WAIT: Duration = Duration::from_millis(100);

/// How long a send waits for room in librdkafka's queue before it tries again.
const QUEUE_WAIT: Duration = Duration::from_millis(10);

fn permanent(reason: impl Into<String>) -> SinkError {
    SinkError::Permanent {
        reason: reason.into(),
    }
}

fn transient(reason: impl Into<String>) -> SinkError {
    SinkError::Transient {
        reason: reason.into(),
    }
}

/// A blocking librdkafka call on tokio's blocking pool.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, SinkError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| transient(format!("a Kafka call didn't finish: {e}")))
}

/// What the sink knows of a table's topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TopicFacts {
    /// `cleanup.policy` includes `compact`: no null key (a truncate's, a keyless table's).
    compacted: bool,
}

/// The live producer and what it has read.
struct Writer {
    producer: FutureProducer<Errors>,
    markers: BTreeMap<TableRef, MarkerRecord>,
    topics: BTreeMap<String, TopicFacts>,
}

/// What a writer's state is between calls.
enum State {
    /// No producer yet, or the last one was dropped after a failure.
    Idle,
    Live(Box<Writer>),
    /// A newer producer fenced ours: every write is `Fenced` from now on (D-M20c.5). The epoch
    /// reported is the call's own plus one: the calls don't all have the same one.
    Fenced,
}

/// The pipeline's tables as Kafka topics, `<prefix>.<schema>.<table>`.
pub struct KafkaSink {
    config: KafkaSinkConfig,
    capabilities: SinkCapabilities,
    errors: Errors,
    /// `false` for a reader (the API's table facts): it never builds a producer, which would
    /// fence the writer, and reads the markers afresh each call.
    writes: bool,
    source: Mutex<Option<DebeziumSource>>,
    state: tokio::sync::Mutex<State>,
    /// Tests: what happens just before an append's commit.
    #[cfg(test)]
    pub(crate) before_commit: Mutex<BeforeCommit>,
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
        Self {
            config,
            capabilities: SinkCapabilities {
                write_modes: [WriteMode::Changelog].into(),
                schema_ops: [SchemaOp::AddColumn].into(),
                partition_transforms: BTreeSet::new(),
            },
            errors: Errors::default(),
            writes,
            source: Mutex::new(None),
            state: tokio::sync::Mutex::new(State::Idle),
            #[cfg(test)]
            before_commit: Mutex::new(BeforeCommit::Continue),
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

    fn admin(&self) -> Result<AdminClient<Errors>, SinkError> {
        self.config
            .client()
            .create_with_context(self.errors.clone())
            .map_err(|e| permanent(self.errors.reason("the Kafka admin client's settings", &e)))
    }

    fn admin_options() -> AdminOptions {
        AdminOptions::new()
            .request_timeout(Some(CALL_TIMEOUT))
            .operation_timeout(Some(CALL_TIMEOUT))
    }

    /// Whether `topic` exists (the metadata, no auto-creation).
    async fn exists(&self, topic: &str) -> Result<bool, SinkError> {
        let admin = self.admin()?;
        let name = topic.to_owned();
        let md = blocking(move || admin.inner().fetch_metadata(Some(&name), CALL_TIMEOUT))
            .await?
            .map_err(|e| transient(self.errors.reason(&format!("the metadata of {topic}"), &e)))?;
        Ok(md
            .topics()
            .iter()
            .any(|t| t.name() == topic && t.error().is_none()))
    }

    /// Creates `topic` (another's creation first is fine), then waits until the metadata shows
    /// it: just after a create, a broker can still answer that it doesn't know the topic, and
    /// describe its config as empty (measured, V7).
    async fn create(&self, topic: NewTopic<'_>) -> Result<(), SinkError> {
        let name = topic.name.to_owned();
        let results = self
            .admin()?
            .create_topics(&[topic], &Self::admin_options())
            .await
            .map_err(|e| transient(self.errors.reason(&format!("creating {name}"), &e)))?;
        for r in results {
            match r {
                Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((_, code)) => {
                    use RDKafkaErrorCode as C;
                    let e = KafkaError::AdminOp(code);
                    let reason = self.errors.reason(&format!("creating topic {name}"), &e);
                    // A broker's refusal of the topic's settings won't change on a retry.
                    let refused = matches!(
                        code,
                        C::PolicyViolation
                            | C::InvalidConfig
                            | C::InvalidReplicationFactor
                            | C::InvalidPartitions
                    );
                    return Err(if refused || classify(&e) == Class::Permanent {
                        permanent(reason)
                    } else {
                        transient(reason)
                    });
                }
            }
        }
        let deadline = Instant::now() + CALL_TIMEOUT;
        while !self.exists(&name).await? {
            if Instant::now() >= deadline {
                return Err(transient(format!(
                    "topic {name} was created but isn't in the metadata after {CALL_TIMEOUT:?}"
                )));
            }
            tokio::time::sleep(VISIBLE_WAIT).await;
        }
        Ok(())
    }

    /// The topic's `cleanup.policy`. Every topic has one (the broker's default at least): an
    /// answer without it is a broker that doesn't know the topic yet, so it is asked again.
    async fn cleanup_policy(&self, topic: &str) -> Result<String, SinkError> {
        let deadline = Instant::now() + CALL_TIMEOUT;
        loop {
            let results = self
                .admin()?
                .describe_configs(&[ResourceSpecifier::Topic(topic)], &Self::admin_options())
                .await
                .map_err(|e| {
                    transient(self.errors.reason(&format!("the config of {topic}"), &e))
                })?;
            let resource = results
                .into_iter()
                .next()
                .ok_or_else(|| transient(format!("the config of {topic}: no answer")))?
                .map_err(|code| {
                    transient(self.errors.reason(
                        &format!("the config of {topic}"),
                        &KafkaError::AdminOp(code),
                    ))
                })?;
            if let Some(policy) = resource.get("cleanup.policy").and_then(|e| e.value.clone()) {
                return Ok(policy);
            }
            if Instant::now() >= deadline {
                return Err(transient(format!(
                    "the config of {topic}: no cleanup.policy after {CALL_TIMEOUT:?}"
                )));
            }
            tokio::time::sleep(VISIBLE_WAIT).await;
        }
    }

    /// The markers topic: created compacted with one partition, or checked to be compacted (a
    /// table's marker must outlive any retention).
    async fn ensure_markers_topic(&self) -> Result<(), SinkError> {
        let topic = self.config.markers_topic();
        if !self.exists(&topic).await? {
            if !self.config.create_topics {
                return Err(permanent(format!(
                    "the markers topic {topic} doesn't exist and sink.kafka.create_topics is false: create it with one partition and cleanup.policy=compact"
                )));
            }
            let rf = self.config.replication_factor.map_or(-1, |r| r as i32);
            self.create(
                NewTopic::new(&topic, 1, TopicReplication::Fixed(rf))
                    .set("cleanup.policy", "compact"),
            )
            .await?;
        }
        let policy = self.cleanup_policy(&topic).await?;
        if !is_compact(&policy) {
            return Err(permanent(format!(
                "the markers topic {topic} has cleanup.policy={policy}: it must be compact, or a table's marker would expire with the topic's retention"
            )));
        }
        Ok(())
    }

    /// The markers topic's records, read to its end, committed only: the last per table.
    async fn read_markers(&self) -> Result<BTreeMap<TableRef, MarkerRecord>, SinkError> {
        let topic = self.config.markers_topic();
        if !self.exists(&topic).await? {
            return Ok(BTreeMap::new());
        }
        let consumer: BaseConsumer<Errors> = self
            .config
            .consumer()
            .create_with_context(self.errors.clone())
            .map_err(|e| permanent(self.errors.reason("the Kafka consumer's settings", &e)))?;
        let errors = self.errors.clone();
        let pipeline = self.config.pipeline_id.clone();
        blocking(move || read_to_end(&consumer, &topic, &pipeline, &errors)).await?
    }

    /// `f` of the markers: the writer's cache, or a fresh read (a reader's, or a fenced
    /// writer's: what the newer owner wrote).
    async fn with_markers<T>(
        &self,
        f: impl FnOnce(&BTreeMap<TableRef, MarkerRecord>) -> T,
    ) -> Result<T, SinkError> {
        if !self.writes {
            return Ok(f(&self.read_markers().await?));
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
        w.topics.insert(topic.to_owned(), facts);
        Ok(facts)
    }

    /// The `source` block's facts: what `bind_source` was told, under the sink's prefix.
    fn debezium_source(&self, table: &TableRef) -> Result<DebeziumSource, SinkError> {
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
        Ok(())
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
                "table {table}: its marker record is {} bytes, over sink.kafka.max_message_bytes ({limit}), and it goes to the markers topic {}: raise the limit and the topic's max.message.bytes (a very wide schema?)",
                key.len() + value.len(),
                self.config.markers_topic()
            )));
        }
        let State::Live(mut w) = std::mem::replace(state, State::Idle) else {
            unreachable!("a transaction runs on a live writer")
        };
        let producer = w.producer.clone();
        let began = Instant::now();
        let outcome = self
            .transact_on(&producer, topic, messages, &key, &value)
            .await;
        let (what, e) = match outcome {
            Ok(()) => {
                w.markers.insert(table.clone(), record.clone());
                *state = State::Live(w);
                return Ok(false);
            }
            // Not a Kafka failure (a test's crash): the producer goes, its transaction open.
            Err(Failure::Sink(e)) => return Err(e),
            Err(Failure::Kafka(what, e)) => (what, e),
        };
        let reason = self.errors.reason(&format!("table {table}: {what}"), &e);
        // A fenced producer fails what it still has queued as `PurgeQueue`: its fatal error,
        // not the call's, says it was fenced (measured, V8).
        let fatal = producer.client().fatal_error();
        let class = match &fatal {
            Some((code, _)) => classify_code(Some(*code)),
            None => classify(&e),
        };
        // The state stays `Idle` below, but for a fence.
        match class {
            // A transaction older than its timeout is aborted by the broker the same way
            // (probe K4): the producer is rebuilt and the append retried.
            Class::Fenced if began.elapsed() < self.config.transaction_timeout => {
                tracing::error!(pipeline = %self.config.pipeline_id, "{reason}: fenced by a newer producer");
                *state = State::Fenced;
                Ok(true)
            }
            Class::Permanent => {
                // A producer with a fatal error can't abort. After an abort the producer is
                // dropped too: its next transaction's first message was purged (measured, the
                // broker's own size limit), and the next call's init starts clean.
                if fatal.is_none() {
                    abort(&producer).await;
                }
                Err(permanent(reason))
            }
            Class::Fenced | Class::Transient => Err(transient(reason)),
        }
    }

    async fn transact_on(
        &self,
        producer: &FutureProducer<Errors>,
        topic: &str,
        messages: Vec<KafkaMessage>,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Failure> {
        let p = producer.clone();
        blocking(move || p.begin_transaction())
            .await
            .map_err(Failure::Sink)?
            .map_err(|e| Failure::Kafka("begin_transaction", e))?;
        let mut sent = Vec::with_capacity(messages.len() + 1);
        for m in &messages {
            sent.push(send(producer, topic, None, m.key.as_deref(), m.value.as_deref()).await?);
        }
        let markers = self.config.markers_topic();
        sent.push(send(producer, &markers, Some(0), Some(key), Some(value)).await?);
        for d in sent {
            match d.await {
                Ok(Ok(_)) => {}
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

/// Whether a `cleanup.policy` value includes `compact`.
fn is_compact(policy: &str) -> bool {
    policy.split(',').any(|p| p.trim() == "compact")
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

/// Aborts the open transaction; a failure is logged (the producer goes on to the next).
async fn abort(producer: &FutureProducer<Errors>) {
    let p = producer.clone();
    match blocking(move || p.abort_transaction(CALL_TIMEOUT)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!("abort_transaction: {e}"),
        Err(e) => tracing::warn!("abort_transaction: {e}"),
    }
}

/// Reads partition 0 of the markers topic from its start to its end: `pipeline`'s records, the
/// last per table (another pipeline's are skipped: config V-155 refuses a shared markers topic,
/// but another deployment's config may not know of this one).
fn read_to_end(
    consumer: &BaseConsumer<Errors>,
    topic: &str,
    pipeline: &str,
    errors: &Errors,
) -> Result<BTreeMap<TableRef, MarkerRecord>, SinkError> {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)
        .and_then(|()| consumer.assign(&tpl))
        .map_err(|e| transient(errors.reason(&format!("reading {topic}"), &e)))?;
    let deadline = Instant::now() + CALL_TIMEOUT;
    let mut out = BTreeMap::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(transient(format!(
                "reading {topic}: its end wasn't reached in {CALL_TIMEOUT:?} (an open transaction holds it?)"
            )));
        }
        match consumer.poll(left) {
            None => {}
            Some(Err(KafkaError::PartitionEOF(0))) => return Ok(out),
            Some(Err(e)) => {
                return Err(transient(errors.reason(&format!("reading {topic}"), &e)));
            }
            Some(Ok(m)) => {
                let Some((owner, table)) = m.key().and_then(parse_marker_key) else {
                    tracing::warn!(
                        topic,
                        offset = m.offset(),
                        "a record that names no table, skipped"
                    );
                    continue;
                };
                if owner != pipeline {
                    tracing::debug!(
                        topic,
                        offset = m.offset(),
                        owner,
                        "another pipeline's marker, skipped"
                    );
                    continue;
                }
                match m.payload() {
                    None => {
                        out.remove(&table);
                    }
                    Some(v) => {
                        let r = MarkerRecord::parse(v)
                            .map_err(|e| permanent(format!("table {table}: {e}")))?;
                        out.insert(table, r);
                    }
                }
            }
        }
    }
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
        let connector = match origin.engine {
            SourceEngine::Postgres => Connector::Postgresql,
            SourceEngine::Mysql => Connector::Mysql,
            SourceEngine::Mariadb => Connector::Mariadb,
        };
        *self.source.lock().expect("not poisoned") = Some(DebeziumSource {
            connector,
            name: self.config.prefix.clone(),
            version: DEBEZIUM_VERSION.to_owned(),
            server_id: origin.server_id,
            binlog_base: origin.binlog_base.clone(),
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
        Ok(self.marker_of(table).await?.map(|r| TableFacts {
            location: Some(r.topic.clone()),
            version: r.sequence,
            files: None,
            bytes: None,
            rows: None,
        }))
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
        let topic = self.topic(table)?;
        let mut state = self.state.lock().await;
        match self.live(&mut state).await? {
            Some(ref w) if let Some(r) = w.markers.get(table) => {
                return self.check_record(table, r);
            }
            Some(_) => {}
            // A fenced writer creates nothing.
            None => return Err(fenced_ensure(table)),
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
            &spec.schema,
            &spec.identifier,
        )
        .map_err(permanent)?;
        // The trait gives `ensure_table` no epoch to report: a fence is a transient failure,
        // and the next call finds the writer fenced (the append's own call says `Fenced`).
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

    async fn commit(
        &self,
        cs: TableChangeSet,
        _marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        self.writer_only(&format!("table {}", cs.table))?;
        Err(permanent(format!(
            "table {}: the Kafka sink appends only (write_mode changelog)",
            cs.table
        )))
    }

    async fn append(
        &self,
        log: TableChangeLog,
        marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        self.writer_only(&format!("table {}", log.table))?;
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
        let fenced = CommitOutcome::Fenced {
            current_epoch: marker.owner_epoch.saturating_add(1),
        };
        let Some(w) = self.live(&mut state).await? else {
            return Ok(fenced);
        };
        let Some(r) = w.markers.get(&table).cloned() else {
            return Err(SinkError::NoTable { table });
        };
        self.check_record(&table, &r)?;
        if r.owner_epoch > marker.owner_epoch {
            return Ok(CommitOutcome::Fenced {
                current_epoch: r.owner_epoch,
            });
        }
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
            let source = self.debezium_source(&table)?;
            debezium_json(
                &log,
                &source,
                &DebeziumJson {
                    schemas: self.config.schemas,
                    tombstones: self.config.tombstones,
                    table_in_key: self.config.shares_topics(),
                    now_micros: now_micros(),
                },
            )
            .map_err(|e| permanent(format!("table {table}: {e}")))?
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
        let limit = self.config.max_message_bytes;
        if let Some(size) = messages
            .iter()
            .map(message_size)
            .find(|&size| size as u64 > limit)
        {
            return Err(permanent(format!(
                "table {table}: a message of {size} bytes is over sink.kafka.max_message_bytes ({limit}); raise it, and the topic's max.message.bytes with it"
            )));
        }
        // The stored position is the union of the prior one and the log's end, or a
        // reposition's own; the pin is the log's; the snapshot step is the log's, else the
        // stored one carried on (DA-SINK-23).
        let committed_position = match &stored {
            Some(s) if !log.reposition => s.committed_position.union(&marker.committed_position)?,
            _ => marker.committed_position.clone(),
        };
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
        Ok(
            if self
                .transact(&mut state, &topic, &table, messages, &next)
                .await?
            {
                fenced
            } else {
                CommitOutcome::Committed {
                    version: next.sequence,
                    cost: CommitCost::default(),
                }
            },
        )
    }
}
