//! The consumer's settings and the broker reads around it (probe K8): metadata, watermarks, the
//! cluster id, the messages at offsets. librdkafka's calls block, so they run on tokio's
//! blocking pool.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use data_avalanche_core::SourceError;
use data_avalanche_kafka::KafkaClient;
use rdkafka::admin::{AdminClient, AdminOptions, OwnedResourceSpecifier, ResourceSpecifier};
use rdkafka::client::{ClientContext, DefaultClientContext};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, OwnedMessage};
use rdkafka::statistics::Statistics;
use rdkafka::{Message, Offset, TopicPartitionList};

/// A partition's offsets as the broker last reported them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Marks {
    /// The oldest offset the log holds.
    pub low: u64,
    /// The end of the log.
    pub high: u64,
    /// The end a `read_committed` reader may read to.
    pub stable: u64,
}

/// The statistics librdkafka reports (`statistics.interval.ms`): each partition's [`Marks`].
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub marks: BTreeMap<(String, u32), Marks>,
}

/// The stream consumer's context: it keeps the last statistics for the source's detail.
#[derive(Clone, Default)]
pub(crate) struct StatsContext(pub Arc<Mutex<Stats>>);

impl ClientContext for StatsContext {
    fn stats(&self, s: Statistics) {
        let mut marks = BTreeMap::new();
        for (topic, t) in &s.topics {
            for (p, part) in &t.partitions {
                // librdkafka's internal partition is -1; offsets it doesn't know are negative.
                let (Ok(p), Ok(low), Ok(high), Ok(stable)) = (
                    u32::try_from(*p),
                    u64::try_from(part.lo_offset),
                    u64::try_from(part.hi_offset),
                    u64::try_from(part.ls_offset),
                ) else {
                    continue;
                };
                marks.insert((topic.clone(), p), Marks { low, high, stable });
            }
        }
        self.0.lock().unwrap_or_else(PoisonError::into_inner).marks = marks;
    }
}

impl ConsumerContext for StatsContext {
    /// The offsets are committed for lag tools only (D-M21b.10): a failure is logged.
    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        if let Err(e) = result {
            tracing::warn!(
                "committing the offsets to the consumer group failed ({e}): {offsets:?}; the pipeline's state holds the position it resumes from"
            );
        }
    }
}

/// The consumer's settings: the client's, then the source's own (config V-166 refuses these in
/// `properties`). The group is never joined (manual `assign`; librdkafka needs one for `assign`
/// at all, probe K8a); offsets are committed to it only when asked. A consumer that assigns
/// nothing (the control consumer: metadata, watermarks, the cluster id) has no `group`, so
/// librdkafka never looks for the group's coordinator for it. `auto.offset.reset=error` makes a
/// lost position an error, never a jump (K8b).
pub(crate) fn config(
    client: &KafkaClient,
    group: Option<&str>,
    stats: Option<Duration>,
) -> ClientConfig {
    let mut c = client.config();
    if let Some(group) = group {
        c.set("group.id", group);
    }
    c.set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "false");
    if let Some(every) = stats {
        c.set("statistics.interval.ms", every.as_millis().to_string());
    }
    c
}

/// An authentication or authorization failure: the pipeline halts.
fn denied(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::Authentication
            | RDKafkaErrorCode::SaslAuthenticationFailed
            | RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::GroupAuthorizationFailed
            | RDKafkaErrorCode::ClusterAuthorizationFailed
    )
}

/// A failure of the consumer group's coordinator, or of the group's authorization. The reads
/// never need the group (offsets are committed to it for lag tools only, D-M21b.10), but
/// librdkafka looks for its coordinator for any consumer with a `group.id`, and puts a failure
/// that it doesn't retry on the consumer's queue (`rdkafka_cgrp.c`, FindCoordinator).
fn group_failure(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::GroupAuthorizationFailed
            | RDKafkaErrorCode::CoordinatorNotAvailable
            | RDKafkaErrorCode::NotCoordinator
            | RDKafkaErrorCode::CoordinatorLoadInProgress
            | RDKafkaErrorCode::WaitingForCoordinator
    )
}

/// A broker failure as the pipeline handles it: an authentication or authorization failure
/// halts (`Permanent`), and so does a call librdkafka refuses as given (an invalid argument or
/// configuration, an assignment or a pause it can't make: retrying changes nothing); anything
/// else is retried (`Transient`). A read's lost position (K8b's `AutoOffsetReset`) is the
/// reader's to name ([`lost`]).
pub(crate) fn classify(e: &KafkaError, what: &str) -> SourceError {
    let refused = matches!(e, KafkaError::Subscription(_) | KafkaError::PauseResume(_))
        || matches!(
            e.rdkafka_error_code(),
            Some(
                RDKafkaErrorCode::InvalidArgument
                    | RDKafkaErrorCode::InvalidConfig
                    | RDKafkaErrorCode::Conflict
            )
        );
    match e.rdkafka_error_code() {
        Some(code) if denied(code) => SourceError::Permanent(format!("{what}: {e}")),
        _ if refused => SourceError::Permanent(format!("{what}: {e}")),
        _ => SourceError::Transient(format!("{what}: {e}")),
    }
}

/// Whether `e` is a read's lost position: `auto.offset.reset=error` (K8b).
pub(crate) fn is_lost(e: &KafkaError) -> bool {
    e.rdkafka_error_code() == Some(RDKafkaErrorCode::AutoOffsetReset)
}

/// A read's lost position: the stream's `position` (its text) is outside the log.
pub(crate) fn lost(e: &KafkaError, position: String) -> SourceError {
    SourceError::PositionUnreachable {
        position,
        detail: e.to_string(),
    }
}

/// Whether a read's error is one librdkafka recovers from by itself: a non-fatal error event
/// (a broker down, `_TRANSPORT`; a name that doesn't resolve, `_RESOLVE`), which a poll returns
/// as any other, and a failure of the consumer group the read doesn't need
/// ([`group_failure`]). The read goes on; whether the cluster answers is the heartbeat's read to
/// tell (`retained`). A lost position, another denial and a fatal error aren't.
pub(crate) fn recovers(e: &KafkaError) -> bool {
    matches!(e, KafkaError::MessageConsumption(code)
        if *code != RDKafkaErrorCode::AutoOffsetReset
            && (!denied(*code) || group_failure(*code)))
}

/// A consumer that is dropped on tokio's blocking pool. rdkafka's `Drop` of a consumer with a
/// group closes its queue and polls until it is closed (about 100 ms against a live broker),
/// which would block the runtime's thread. Without a runtime it is dropped where it is.
pub(crate) struct Detached<T: Send + 'static>(Option<T>);

impl<T: Send + 'static> Detached<T> {
    pub fn new(inner: T) -> Self {
        Self(Some(inner))
    }

    /// Drops the consumer on the blocking pool and waits for it to close.
    pub async fn close(mut self) {
        if let Some(inner) = self.0.take() {
            let _ = tokio::task::spawn_blocking(move || drop(inner)).await;
        }
    }
}

impl<T: Send + 'static> Deref for Detached<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_ref().expect("a consumer not yet dropped")
    }
}

impl<T: Send + 'static> Drop for Detached<T> {
    fn drop(&mut self) {
        let Some(inner) = self.0.take() else { return };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => drop(rt.spawn_blocking(move || drop(inner))),
            Err(_) => drop(inner),
        }
    }
}

/// Runs a blocking broker call on tokio's blocking pool. Its panic goes on here: as an error it
/// would pass for an outage, retried for ever (DA-CLUS-18).
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, SourceError> + Send + 'static,
) -> Result<T, SourceError> {
    match tokio::task::spawn_blocking(f).await {
        Ok(done) => done,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(SourceError::Transient(format!("a broker call ended: {e}"))),
    }
}

/// The broker-side facts of a control consumer: topics, partitions, watermarks, the cluster id.
/// It has no group ([`config`]), so its drop doesn't wait for one to close; it is [`Detached`]
/// all the same.
#[derive(Clone)]
pub(crate) struct Control {
    pub consumer: Arc<Detached<BaseConsumer>>,
    pub timeout: Duration,
}

/// At most this many watermark reads at once: each is a round trip of its own.
const WATERMARK_READS: usize = 16;

/// The cluster's topics as its metadata lists them: each one's partitions, and the topics it
/// couldn't describe (a topic-level error: a leader being elected, a topic being created). A
/// caller that reads such a topic fails for now ([`Self::readable`]), so a topic is never taken
/// for gone while the broker can't say; another topic's error stops nothing. An unknown topic
/// is left out.
#[derive(Debug, Default)]
pub(crate) struct Topics {
    pub partitions: BTreeMap<String, Vec<u32>>,
    errors: BTreeMap<String, RDKafkaErrorCode>,
}

impl Topics {
    /// The topics the metadata couldn't describe.
    pub fn failures(&self) -> impl Iterator<Item = &str> {
        self.errors.keys().map(String::as_str)
    }

    /// `Transient` when the metadata couldn't describe one of `topics`.
    pub fn readable<'a>(
        &self,
        topics: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), SourceError> {
        let failed: Vec<String> = topics
            .into_iter()
            .filter_map(|t| self.errors.get(t).map(|code| format!("topic {t}: {code}")))
            .collect();
        if failed.is_empty() {
            Ok(())
        } else {
            Err(SourceError::Transient(format!(
                "read the cluster's topics: {}",
                failed.join("; ")
            )))
        }
    }
}

/// [`Topics`] from the metadata's `(name, topic-level error, partitions)`.
pub(crate) fn listed(
    topics: impl IntoIterator<Item = (String, Option<RDKafkaErrorCode>, Vec<u32>)>,
) -> Topics {
    let mut out = Topics::default();
    for (name, error, partitions) in topics {
        match error {
            None => {
                out.partitions.insert(name, partitions);
            }
            Some(RDKafkaErrorCode::UnknownTopicOrPartition) => {}
            Some(code) => {
                out.errors.insert(name, code);
            }
        }
    }
    out
}

/// Serves the events queued on a consumer nobody polls (librdkafka's errors, logged and then
/// retried by it), so they don't pile up.
fn drain(c: &BaseConsumer) {
    for _ in 0..1000 {
        match c.poll(Duration::ZERO) {
            None => return,
            Some(Err(e)) => tracing::debug!("the Kafka control client: {e}"),
            Some(Ok(_)) => {}
        }
    }
}

impl Control {
    pub fn new(cfg: &ClientConfig, timeout: Duration) -> Result<Self, SourceError> {
        let consumer: BaseConsumer = cfg
            .create()
            .map_err(|e| SourceError::Permanent(format!("the Kafka client: {e}")))?;
        Ok(Self {
            consumer: Arc::new(Detached::new(consumer)),
            timeout,
        })
    }

    /// Every topic the cluster has, each with its partitions; `only` asks for one topic.
    pub async fn topics(&self, only: Option<String>) -> Result<Topics, SourceError> {
        let (c, t) = (Arc::clone(&self.consumer), self.timeout);
        blocking(move || {
            drain(&c);
            let md = c
                .fetch_metadata(only.as_deref(), t)
                .map_err(|e| classify(&e, "read the cluster's topics"))?;
            Ok(listed(md.topics().iter().map(|t| {
                let ps = t
                    .partitions()
                    .iter()
                    .filter_map(|p| u32::try_from(p.id()).ok())
                    .collect();
                (
                    t.name().to_owned(),
                    t.error().map(RDKafkaErrorCode::from),
                    ps,
                )
            })))
        })
        .await
    }

    /// The cluster's id (`None` when it doesn't say).
    pub async fn cluster_id(&self) -> Result<Option<String>, SourceError> {
        let (c, t) = (Arc::clone(&self.consumer), self.timeout);
        blocking(move || {
            drain(&c);
            Ok(c.client().fetch_cluster_id(t))
        })
        .await
    }

    /// `(low, end)` of each `(topic, partition)`: the oldest offset kept, and the end a
    /// `read_committed` reader reads to (its high watermark is the last stable offset, K8e).
    /// [`WATERMARK_READS`] at a time.
    pub async fn watermarks(
        &self,
        partitions: Vec<(String, u32)>,
    ) -> Result<BTreeMap<(String, u32), (u64, u64)>, SourceError> {
        let (c, t) = (Arc::clone(&self.consumer), self.timeout);
        blocking(move || {
            drain(&c);
            let mut out = BTreeMap::new();
            for batch in partitions.chunks(WATERMARK_READS) {
                let read = std::thread::scope(|scope| {
                    let reads: Vec<_> = batch
                        .iter()
                        .map(|(topic, p)| {
                            let c = &c;
                            scope.spawn(move || {
                                c.fetch_watermarks(topic, *p as i32, t).map_err(|e| {
                                    classify(&e, &format!("read {topic}/{p}'s offsets"))
                                })
                            })
                        })
                        .collect();
                    reads
                        .into_iter()
                        .map(|r| {
                            r.join().unwrap_or_else(|_| {
                                Err(SourceError::Transient("a watermark read panicked".into()))
                            })
                        })
                        .collect::<Vec<_>>()
                });
                for ((topic, p), r) in batch.iter().zip(read) {
                    let (lo, hi) = r?;
                    out.insert(
                        (topic.clone(), *p),
                        (
                            u64::try_from(lo).unwrap_or(0),
                            u64::try_from(hi).unwrap_or(0),
                        ),
                    );
                }
            }
            Ok(out)
        })
        .await
    }
}

/// Each topic's `cleanup.policy`, read by one admin request (`cfg`: the client's settings). A
/// topic whose policy can't be read (DESCRIBE_CONFIGS refused, a timeout, no policy in the
/// answer) is left out, logged: the caller decides nothing for it. The admin client is dropped on
/// the blocking pool: its drop joins its thread.
pub(crate) async fn cleanup_policies(
    cfg: ClientConfig,
    topics: Vec<String>,
    wait: Duration,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let admin: Detached<AdminClient<DefaultClientContext>> = match cfg.create() {
        Ok(a) => Detached::new(a),
        Err(e) => {
            tracing::warn!("the topics' cleanup.policy is unread: the Kafka admin client: {e}");
            return out;
        }
    };
    let specs: Vec<ResourceSpecifier<'_>> =
        topics.iter().map(|t| ResourceSpecifier::Topic(t)).collect();
    let opts = AdminOptions::new()
        .request_timeout(Some(wait))
        .operation_timeout(Some(wait));
    match admin.describe_configs(&specs, &opts).await {
        Ok(results) => {
            for r in results {
                match r {
                    Ok(resource) => {
                        if let (OwnedResourceSpecifier::Topic(topic), Some(policy)) = (
                            &resource.specifier,
                            resource.get("cleanup.policy").and_then(|e| e.value.clone()),
                        ) {
                            out.insert(topic.clone(), policy);
                        }
                    }
                    Err(code) => tracing::warn!("a topic's cleanup.policy is unread: {code}"),
                }
            }
        }
        Err(e) => tracing::warn!("the topics' cleanup.policy is unread: {e}"),
    }
    admin.close().await;
    out
}

/// What a read from an offset found first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Found {
    /// A message, at `offset` (the one asked for, or a later one when that is gone), with its
    /// timestamp.
    Message { offset: u64, timestamp: Option<i64> },
    /// No message, but the consumer read past the offset: it holds a transaction's marker (or a
    /// message compacted away or aborted), and nothing follows yet.
    Passed,
}

/// What a read of partitions on a consumer of its own keeps ([`read_partitions`]).
trait PartitionRead {
    /// A message the consumer returned.
    fn message(&mut self, c: &BaseConsumer, m: &BorrowedMessage<'_>);
    /// A partition's position after a poll: it moves past markers without a message.
    fn position(&mut self, c: &BaseConsumer, topic: &str, partition: u32, at: u64);
    /// Whether every partition is read.
    fn complete(&self) -> bool;
}

/// Reads `tpl`'s partitions on one consumer of its own (`cfg`) into `reader`, until it is
/// complete or `wait` passes; `what` names the read in its errors and warnings.
fn read_partitions<R: PartitionRead>(
    cfg: &ClientConfig,
    tpl: &TopicPartitionList,
    wait: Duration,
    what: &str,
    mut reader: R,
) -> Result<R, SourceError> {
    let c: BaseConsumer = cfg
        .create()
        .map_err(|e| SourceError::Permanent(format!("the Kafka client: {e}")))?;
    c.assign(tpl).map_err(|e| classify(&e, "assign"))?;
    let deadline = Instant::now() + wait;
    while !reader.complete() && Instant::now() < deadline {
        match c.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => reader.message(&c, &m),
            Some(Err(e)) if recovers(&e) => {
                tracing::warn!("reading {what}: {e}: librdkafka retries");
            }
            // Retention passed the offset since the watermarks were read: the start runs again
            // and reads them anew.
            Some(Err(e)) if is_lost(&e) => {
                return Err(SourceError::Transient(format!(
                    "read {what}: {e}: the log's start moved past them"
                )));
            }
            Some(Err(e)) => return Err(classify(&e, &format!("read {what}"))),
            None => {}
        }
        let positions = c
            .position()
            .map_err(|e| classify(&e, "read the positions"))?;
        for e in positions.elements() {
            let (Ok(p), Offset::Offset(at)) = (u32::try_from(e.partition()), e.offset()) else {
                continue;
            };
            reader.position(&c, e.topic(), p, u64::try_from(at).unwrap_or(0));
        }
    }
    Ok(reader)
}

/// The first message at or after each wanted offset, or [`Found::Passed`].
struct Firsts {
    want: BTreeMap<(String, u32), u64>,
    out: BTreeMap<(String, u32), Found>,
}

impl PartitionRead for Firsts {
    fn message(&mut self, _: &BaseConsumer, m: &BorrowedMessage<'_>) {
        if let Ok(p) = u32::try_from(m.partition()) {
            let key = (m.topic().to_owned(), p);
            if self.want.contains_key(&key) && !self.out.contains_key(&key) {
                let found = Found::Message {
                    offset: u64::try_from(m.offset()).unwrap_or(0),
                    timestamp: m.timestamp().to_millis(),
                };
                self.out.insert(key, found);
            }
        }
    }

    /// Only markers past an offset: the consumer's position moves without a message.
    fn position(&mut self, _: &BaseConsumer, topic: &str, partition: u32, at: u64) {
        let key = (topic.to_owned(), partition);
        if let Some(&offset) = self.want.get(&key)
            && at > offset
        {
            self.out.entry(key).or_insert(Found::Passed);
        }
    }

    fn complete(&self) -> bool {
        self.out.len() >= self.want.len()
    }
}

/// The first message at or after each `(topic, partition, offset)`, read by one consumer of its
/// own (`cfg`), or [`Found::Passed`]. A partition that gives no answer within `wait` is left out.
pub(crate) async fn first_messages(
    cfg: ClientConfig,
    reads: Vec<(String, u32, u64)>,
    wait: Duration,
) -> Result<BTreeMap<(String, u32), Found>, SourceError> {
    if reads.is_empty() {
        return Ok(BTreeMap::new());
    }
    blocking(move || {
        let mut tpl = TopicPartitionList::new();
        for (topic, p, offset) in &reads {
            tpl.add_partition_offset(topic, *p as i32, Offset::Offset(*offset as i64))
                .map_err(|e| classify(&e, "assign"))?;
        }
        let firsts = Firsts {
            want: reads
                .into_iter()
                .map(|(topic, p, offset)| ((topic, p), offset))
                .collect(),
            out: BTreeMap::new(),
        };
        Ok(read_partitions(&cfg, &tpl, wait, "the fingerprints", firsts)?.out)
    })
    .await
}

/// How many messages back from a partition's end [`newest_messages`] reads.
pub(crate) const NEWEST_WINDOW: u64 = 64;

/// A topic's newest messages in its windows ([`newest_messages`]): the one its schema comes
/// from, and the one its key schema comes from when that one has no key.
#[derive(Debug, Clone, Default)]
pub(crate) struct TopicNewest {
    /// Each partition's last message with a value, the newest by timestamp across them.
    pub value: Option<Arc<OwnedMessage>>,
    /// Each partition's last message with a key, the newest by timestamp across them.
    pub keyed: Option<Arc<OwnedMessage>>,
}

/// Each partition's last message with a value, and its last with a key, up to its end.
#[derive(Default)]
struct NewestRead {
    ends: BTreeMap<(String, u32), u64>,
    done: BTreeSet<(String, u32)>,
    value: BTreeMap<(String, u32), Arc<OwnedMessage>>,
    keyed: BTreeMap<(String, u32), Arc<OwnedMessage>>,
}

impl NewestRead {
    /// `key` read to its end: paused, so its later messages aren't fetched meanwhile.
    fn done(&mut self, c: &BaseConsumer, key: (String, u32)) {
        if self.done.contains(&key) {
            return;
        }
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&key.0, key.1 as i32);
        if let Err(e) = c.pause(&tpl) {
            tracing::warn!("reading the newest messages: pausing a partition read to its end: {e}");
        }
        self.done.insert(key);
    }

    /// `m`, a message of partition `at` before its end: its newest with a value, with a key, or
    /// both.
    fn keep(&mut self, at: (String, u32), m: Arc<OwnedMessage>) {
        if m.payload().is_some() {
            self.value.insert(at.clone(), Arc::clone(&m));
        }
        if m.key().is_some() {
            self.keyed.insert(at, m);
        }
    }

    /// Each topic's newest message with a value and with a key, across its partitions.
    fn topics(self) -> BTreeMap<String, TopicNewest> {
        let mut out: BTreeMap<String, TopicNewest> = BTreeMap::new();
        for (topic, m) in newest_by_topic(self.value) {
            out.entry(topic).or_default().value = Some(m);
        }
        for (topic, m) in newest_by_topic(self.keyed) {
            out.entry(topic).or_default().keyed = Some(m);
        }
        out
    }
}

impl PartitionRead for NewestRead {
    fn message(&mut self, c: &BaseConsumer, m: &BorrowedMessage<'_>) {
        let (Ok(p), Ok(offset)) = (u32::try_from(m.partition()), u64::try_from(m.offset())) else {
            return;
        };
        let at = (m.topic().to_owned(), p);
        let Some(&end) = self.ends.get(&at) else {
            return;
        };
        if offset < end && (m.payload().is_some() || m.key().is_some()) {
            self.keep(at.clone(), Arc::new(m.detach()));
        }
        if offset + 1 >= end {
            self.done(c, at);
        }
    }

    /// Only markers (or aborted messages) left before the end: the position reaches it without a
    /// message.
    fn position(&mut self, c: &BaseConsumer, topic: &str, partition: u32, at: u64) {
        let key = (topic.to_owned(), partition);
        if self.ends.get(&key).is_some_and(|&end| at >= end) {
            self.done(c, key);
        }
    }

    fn complete(&self) -> bool {
        self.done.len() >= self.ends.len()
    }
}

/// How many partitions' windows one read of [`newest_messages`] takes: each batch has its own
/// wait, so a pipeline of many partitions isn't held to one deadline for all of them.
pub(crate) const NEWEST_BATCH: usize = 256;

/// The newest messages of each topic in `reads` (`topic, partition, low, end`), read by
/// consumers of their own (`cfg`), [`NEWEST_BATCH`] partitions at a time: each partition from
/// [`NEWEST_WINDOW`] messages before its end (or its start) up to its end. Per topic,
/// [`TopicNewest`]: its newest message with a value (each partition's last, the newest by
/// timestamp across them, the Data-Flow spec's), and its newest with a key, the same way (a
/// Debezium truncate has no key). A topic with neither in its windows is left out. A partition
/// that doesn't reach its end within `wait` (its batch's) is `Transient`: its newest messages are
/// unknown, so the start is retried.
pub(crate) async fn newest_messages(
    cfg: ClientConfig,
    reads: Vec<(String, u32, u64, u64)>,
    wait: Duration,
) -> Result<BTreeMap<String, TopicNewest>, SourceError> {
    newest_messages_in(cfg, reads, wait, NEWEST_BATCH).await
}

/// [`newest_messages`], `batch` partitions at a time.
pub(crate) async fn newest_messages_in(
    cfg: ClientConfig,
    reads: Vec<(String, u32, u64, u64)>,
    wait: Duration,
    batch: usize,
) -> Result<BTreeMap<String, TopicNewest>, SourceError> {
    let reads: Vec<_> = reads
        .into_iter()
        .filter(|(_, _, low, end)| end > low)
        .collect();
    if reads.is_empty() {
        return Ok(BTreeMap::new());
    }
    blocking(move || {
        let mut all = NewestRead::default();
        for reads in reads.chunks(batch.max(1)) {
            let newest = newest_batch(&cfg, reads, wait)?;
            all.value.extend(newest.value);
            all.keyed.extend(newest.keyed);
        }
        Ok(all.topics())
    })
    .await
}

/// One batch of [`newest_messages_in`], within `wait`.
fn newest_batch(
    cfg: &ClientConfig,
    reads: &[(String, u32, u64, u64)],
    wait: Duration,
) -> Result<NewestRead, SourceError> {
    let mut tpl = TopicPartitionList::new();
    for (topic, p, low, end) in reads {
        let from = end.saturating_sub(NEWEST_WINDOW).max(*low);
        tpl.add_partition_offset(topic, *p as i32, Offset::Offset(from as i64))
            .map_err(|e| classify(&e, "assign"))?;
    }
    let newest = NewestRead {
        ends: reads
            .iter()
            .map(|(topic, p, _, end)| ((topic.clone(), *p), *end))
            .collect(),
        ..NewestRead::default()
    };
    let newest = read_partitions(cfg, &tpl, wait, "the newest messages", newest)?;
    if !newest.complete() {
        let silent: Vec<String> = newest
            .ends
            .keys()
            .filter(|k| !newest.done.contains(*k))
            .map(|(t, p)| format!("{t}/{p}"))
            .collect();
        return Err(SourceError::Transient(format!(
            "read the newest messages: {} didn't reach the end within {wait:?}",
            silent.join(", ")
        )));
    }
    Ok(newest)
}

/// Each topic's newest of its partitions' messages `per_partition`, by timestamp, the lower
/// partition on a tie.
fn newest_by_topic(
    per_partition: BTreeMap<(String, u32), Arc<OwnedMessage>>,
) -> BTreeMap<String, Arc<OwnedMessage>> {
    let ts = |m: &OwnedMessage| m.timestamp().to_millis().unwrap_or(i64::MIN);
    let mut out: BTreeMap<String, Arc<OwnedMessage>> = BTreeMap::new();
    for ((topic, _), m) in per_partition {
        if out.get(&topic).is_none_or(|have| ts(&m) > ts(have)) {
            out.insert(topic, m);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread::{self, ThreadId};

    use super::*;

    /// A topic's two newest messages: each partition's last with a value and its last with a
    /// key, each the newest by timestamp across the partitions. A truncate (a value, no key)
    /// after an insert is the value's, the insert the key's; an older keyed message on one
    /// partition and a newer unkeyed one on another split the same way; a tombstone (a key, no
    /// value) is only the key's.
    #[test]
    fn the_newest_messages_are_the_last_with_a_value_and_the_last_with_a_key() {
        use rdkafka::Timestamp;
        let m = |topic: &str, p: i32, offset: i64, ts: i64, key: bool, value: bool| {
            Arc::new(OwnedMessage::new(
                value.then(|| b"v".to_vec()),
                key.then(|| b"k".to_vec()),
                topic.to_owned(),
                Timestamp::CreateTime(ts),
                p,
                offset,
                None,
            ))
        };
        let mut r = NewestRead::default();
        let mut keep = |m: Arc<OwnedMessage>| {
            let at = (m.topic().to_owned(), u32::try_from(m.partition()).unwrap());
            r.keep(at, m);
        };
        // An insert, then a truncate.
        keep(m("a", 0, 0, 10, true, true));
        keep(m("a", 0, 1, 20, false, true));
        // An older keyed message on partition 0, a newer unkeyed one on partition 1.
        keep(m("b", 0, 0, 10, true, true));
        keep(m("b", 1, 0, 30, false, true));
        // A tombstone alone.
        keep(m("c", 0, 0, 5, true, false));
        let out = r.topics();
        let at = |m: &Option<Arc<OwnedMessage>>| m.as_ref().map(|m| (m.partition(), m.offset()));
        let got: Vec<_> = out
            .iter()
            .map(|(t, n)| (t.as_str(), at(&n.value), at(&n.keyed)))
            .collect();
        assert_eq!(
            got,
            [
                ("a", Some((0, 1)), Some((0, 0))),
                ("b", Some((1, 0)), Some((0, 0))),
                ("c", None, Some((0, 0))),
            ]
        );
    }

    #[test]
    fn only_what_librdkafka_recovers_from_is_read_past() {
        use KafkaError::{MessageConsumption, MessageConsumptionFatal, MetadataFetch};
        use RDKafkaErrorCode as C;
        for code in [
            C::BrokerTransportFailure,
            C::Resolve,
            C::AllBrokersDown,
            C::UnknownTopicOrPartition,
        ] {
            assert!(recovers(&MessageConsumption(code)), "{code:?}");
        }
        assert!(!recovers(&MessageConsumption(C::AutoOffsetReset)));
        for code in [
            C::Authentication,
            C::SaslAuthenticationFailed,
            C::TopicAuthorizationFailed,
            C::ClusterAuthorizationFailed,
        ] {
            assert!(!recovers(&MessageConsumption(code)), "{code:?}");
        }
        // The group the read never needs (R11).
        for code in [
            C::GroupAuthorizationFailed,
            C::CoordinatorNotAvailable,
            C::NotCoordinator,
            C::CoordinatorLoadInProgress,
            C::WaitingForCoordinator,
        ] {
            assert!(recovers(&MessageConsumption(code)), "{code:?}");
        }
        assert!(!recovers(&MessageConsumptionFatal(
            C::BrokerTransportFailure
        )));
        assert!(!recovers(&MetadataFetch(C::BrokerTransportFailure)));
    }

    /// A call librdkafka refuses as given halts: retrying it changes nothing (M9). A denial
    /// halts; the rest is retried.
    #[test]
    fn a_refused_call_and_a_denial_halt_the_rest_is_retried() {
        use KafkaError::{MetadataFetch, PauseResume, SetPartitionOffset, Subscription};
        use RDKafkaErrorCode as C;
        for e in [
            Subscription("Local: Invalid argument or configuration".into()),
            PauseResume("Local: Invalid argument or configuration".into()),
            SetPartitionOffset(C::InvalidArgument),
            MetadataFetch(C::InvalidConfig),
            MetadataFetch(C::Conflict),
            MetadataFetch(C::TopicAuthorizationFailed),
            MetadataFetch(C::GroupAuthorizationFailed),
        ] {
            assert!(
                matches!(classify(&e, "assign"), SourceError::Permanent(m) if m.starts_with("assign: ")),
                "{e:?}"
            );
        }
        for e in [
            MetadataFetch(C::BrokerTransportFailure),
            MetadataFetch(C::OperationTimedOut),
            MetadataFetch(C::AutoOffsetReset),
        ] {
            assert!(classify(&e, "read").is_transient(), "{e:?}");
        }
        assert!(is_lost(&KafkaError::MessageConsumption(C::AutoOffsetReset)));
        assert!(matches!(
            lost(&KafkaError::MessageConsumption(C::AutoOffsetReset), "kafka:t/0=2".into()),
            SourceError::PositionUnreachable { position, .. } if position == "kafka:t/0=2"
        ));
    }

    /// A topic-level metadata error fails only a read of that topic, so a topic is never taken
    /// for gone while the broker can't say, and another topic's error stops nothing; an unknown
    /// topic is left out (M3, R16).
    #[test]
    fn a_topic_the_broker_can_t_describe_fails_only_its_own_read() {
        use RDKafkaErrorCode as C;
        let t = listed([
            ("a".to_owned(), None, vec![0, 1]),
            ("gone".to_owned(), Some(C::UnknownTopicOrPartition), vec![]),
            ("b".to_owned(), Some(C::LeaderNotAvailable), vec![]),
        ]);
        assert_eq!(t.partitions, BTreeMap::from([("a".to_owned(), vec![0, 1])]));
        assert!(t.readable(["a", "gone"]).is_ok());
        let e = t.readable(["a", "b"]).unwrap_err();
        assert!(e.is_transient() && e.to_string().contains("topic b"), "{e}");
        assert_eq!(t.failures().collect::<Vec<_>>(), ["b"]);
    }

    /// Where a [`Probe`] was dropped, and whether its signal came.
    type Dropped = Arc<Mutex<Option<(ThreadId, bool)>>>;

    /// A value whose drop blocks until a signal comes (5 s at most), recording the thread it
    /// was dropped on and whether the signal came.
    struct Probe {
        signal: mpsc::Receiver<()>,
        dropped: Dropped,
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            let came = self.signal.recv_timeout(Duration::from_secs(5)).is_ok();
            *self.dropped.lock().unwrap() = Some((thread::current().id(), came));
        }
    }

    fn probe() -> (Detached<Probe>, mpsc::Sender<()>, Dropped) {
        let (tx, rx) = mpsc::channel();
        let dropped = Arc::default();
        let p = Probe {
            signal: rx,
            dropped: Arc::clone(&dropped),
        };
        (Detached::new(p), tx, dropped)
    }

    async fn dropped(at: &Mutex<Option<(ThreadId, bool)>>) -> (ThreadId, bool) {
        for _ in 0..600 {
            if let Some(d) = *at.lock().unwrap() {
                return d;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("never dropped");
    }

    /// A panic on the blocking pool goes on as one: as an error it would pass for an outage, and
    /// be retried for ever (DA-CLUS-18).
    #[tokio::test]
    async fn a_panic_in_a_blocking_call_goes_on() {
        let call = tokio::spawn(blocking(|| -> Result<(), SourceError> { panic!("boom") }));
        let e = call.await.expect_err("not an outage");
        assert_eq!(e.into_panic().downcast_ref::<&str>(), Some(&"boom"));
    }

    /// A call the runtime's end cancelled is no panic.
    #[test]
    fn a_cancelled_blocking_call_is_transient() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let ended = rt.handle().clone();
        rt.shutdown_background();
        let e = ended.block_on(blocking(|| Ok(()))).unwrap_err();
        assert!(e.is_transient(), "{e}");
    }

    /// On a current-thread runtime the signal comes from a task of the same runtime: it runs
    /// only while the drop (or the close) blocks another thread, not the runtime's.
    #[tokio::test]
    async fn a_consumer_is_dropped_off_the_runtime_s_thread() {
        let here = thread::current().id();
        let (d, tx, at) = probe();
        let signal = tokio::spawn(async move { tx.send(()).is_ok() });
        drop(d);
        signal.await.unwrap();
        let (on, came) = dropped(&at).await;
        assert!(came, "the runtime's task ran while the drop blocked");
        assert_ne!(on, here);

        let (d, tx, at) = probe();
        let signal = tokio::spawn(async move { tx.send(()).is_ok() });
        d.close().await;
        signal.await.unwrap();
        let (on, came) = *at
            .lock()
            .unwrap()
            .as_ref()
            .expect("closed when close returns");
        assert!(came, "the runtime's task ran while the close blocked");
        assert_ne!(on, here);
    }

    /// Without a runtime the drop runs where it is.
    #[test]
    fn without_a_runtime_a_consumer_is_dropped_in_place() {
        let (d, tx, at) = probe();
        tx.send(()).unwrap();
        drop(d);
        assert_eq!(*at.lock().unwrap(), Some((thread::current().id(), true)));
    }
}
