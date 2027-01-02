//! [`KafkaConnector`]: the start's checks, the tables, the position the stream resumes from.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_config::{
    OffsetResetAction, Pipeline, SnapshotMode, Snapshots, SourceKafka, SourceType, Tables,
    glob_match,
};
use data_avalanche_core::position::{KafkaOffsets, PartitionOffset};
use data_avalanche_core::{
    ChangeStream, Checkpoint, Chunk, HaltedTables, KafkaDetail, KafkaPartitionDetail,
    KafkaTopicDetail, KeysetCursor, Preflight, Prepared, Replay, RescanReport, ResolvedTables,
    RetainedLog, Row, SchemaChange, SchemaDelta, SchemaHint, ServerIdentity, SnapshotRead,
    SnapshotReason, SourceCapabilities, SourceConnector, SourceDetail, SourceEngine, SourceError,
    SourceOrigin, SourcePosition, StartPlan, TableRef, TableSchema,
};
use data_avalanche_kafka::{KafkaClient, RESERVED};
use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::message::OwnedMessage;

use crate::consumer::{self, Control, Found, Stats};
use crate::decode::{Decoder, Newest, RawMessage};
use crate::stream::{KafkaStream, REPLAY_POLL, StreamSetup};
use crate::template::TopicTemplate;
use crate::written::Written;

/// A start's halt when the stored offsets are no longer in their topics (retention deleted the
/// messages) and `offset_reset_action` is `error`.
pub use data_avalanche_core::KAFKA_OFFSET_OUT_OF_RANGE as OFFSET_OUT_OF_RANGE;

/// A start's halt when the topics aren't the ones the offsets were read from (another cluster,
/// or a topic deleted and created again, its fingerprint changed) and `offset_reset_action` is
/// `error`.
pub use data_avalanche_core::KAFKA_SOURCE_CHANGED as SOURCE_CHANGED;

/// The halt of a position that can't be resumed under `offset_reset_action: error`: `code`, then
/// what can't be resumed.
fn unresumable(code: &str, what: &[String]) -> SourceError {
    SourceError::Permanent(format!(
        "{code}: {}; set source.kafka.offset_reset_action: re_snapshot to read the topics again from their start",
        what.join("; ")
    ))
}

/// What a fingerprint's read decides about a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// The message at `next − 1` has the fingerprint's timestamp: the same topic.
    Same,
    /// Another timestamp there: the topic was deleted and created again.
    Changed(String),
    /// Nothing there to compare (compacted away, a transaction's marker): a warning.
    Unchecked(String),
    /// No message at the offset: the message before it may be the fingerprinted one, past a
    /// commit marker the stream's position passed (R9), and is read next ([`walked_back`]).
    /// `decides`: the read past the offset met only control records first, which is sound for a
    /// log that isn't compacted (on a compacted one, in theory, the cleaned-away message could be
    /// followed by a control record: a needless halt). With a later message first, the offset
    /// may as well be a message compacted away, and the topic's `cleanup.policy` decides
    /// ([`Verdict::UnlessCompacted`]). `why` is the warning when nothing does.
    Behind { why: String, decides: bool },
    /// Another timestamp at `next − 2`, with a later message past the empty offset: another
    /// source unless the topic is compacted (then the empty offset may be a message cleaned
    /// away, and the one read isn't the fingerprinted one). The topic's `cleanup.policy` decides
    /// (R18): `changed` is the halt's text so far; `why` the warning when the policy says
    /// compact, or can't be read.
    UnlessCompacted { changed: String, why: String },
    /// The broker gave no answer in time: the start is retried.
    NoAnswer,
}

/// Whether a `cleanup.policy` compacts (`compact`, `compact,delete`).
pub(crate) fn compacting(policy: &str) -> bool {
    policy.split(',').any(|p| p.trim() == "compact")
}

/// What reading `topic/p` at `last` (the position's `next − 1`, inside the log) found, against
/// the fingerprint `ts`.
pub(crate) fn verdict(topic: &str, p: u32, last: u64, ts: i64, found: Option<&Found>) -> Verdict {
    match found {
        Some(Found::Message {
            offset,
            timestamp: Some(t),
        }) if *offset == last && *t == ts => Verdict::Same,
        Some(Found::Message { offset, timestamp }) if *offset == last => {
            let t = timestamp.map_or_else(|| "none".to_owned(), |t| t.to_string());
            Verdict::Changed(format!(
                "{topic}/{p}: the message at offset {last} has timestamp {t}, not {ts}: the topic was deleted and created again"
            ))
        }
        Some(Found::Message { offset, .. }) => Verdict::Behind {
            why: format!(
                "{topic}/{p}: the message at offset {last} is gone (compacted?), the next is at {offset}: the topic's identity isn't checked"
            ),
            decides: false,
        },
        Some(Found::Passed) => Verdict::Behind {
            why: format!(
                "{topic}/{p}: offset {last} holds no message (a transaction's marker, or compacted away): the topic's identity isn't checked"
            ),
            decides: true,
        },
        None => Verdict::NoAnswer,
    }
}

/// What reading `topic/p` again at `last − 1` found, after [`Verdict::Behind`] at `last`. Every
/// offset between the fingerprinted message and the position was passed without a message (the
/// stream's position proves it), so a message exactly at `last − 1` is the fingerprinted one:
/// its timestamp is the same, or another source's (when `decides`; otherwise unless the topic is
/// compacted). Anything else is `why`, the warning: another offset without a message there too
/// (an aborted transaction's records, or a second marker).
pub(crate) fn walked_back(
    topic: &str,
    p: u32,
    last: u64,
    ts: i64,
    (why, decides): (String, bool),
    found: Option<&Found>,
) -> Verdict {
    let before = last - 1;
    match found {
        Some(Found::Message {
            offset,
            timestamp: Some(t),
        }) if *offset == before && *t == ts => Verdict::Same,
        Some(Found::Message { offset, timestamp }) if *offset == before => {
            let t = timestamp.map_or_else(|| "none".to_owned(), |t| t.to_string());
            let changed =
                format!("{topic}/{p}: the message at offset {before} has timestamp {t}, not {ts}");
            if decides {
                Verdict::Changed(format!(
                    "{changed}: the topic was deleted and created again"
                ))
            } else {
                Verdict::UnlessCompacted { changed, why }
            }
        }
        None => Verdict::NoAnswer,
        _ => Verdict::Unchecked(why),
    }
}

/// What the start's check found in a stored position.
#[derive(Debug, Default)]
struct Findings {
    /// Offsets outside their log: `KAFKA_OFFSET_OUT_OF_RANGE`.
    range: Vec<String>,
    /// Another topic under the name: `KAFKA_SOURCE_CHANGED`.
    changed: Vec<String>,
    warnings: Vec<String>,
}

/// What the source keeps of its stream for [`SourceConnector::detail`].
#[derive(Default)]
pub(crate) struct Progress {
    /// The stream's position; `None` while no stream is open.
    pub position: Option<KafkaOffsets>,
    /// The tables the stream reads, by topic.
    pub tables: BTreeMap<String, TableRef>,
    /// The topics of `tables` replayed and not streamed after: a dump's, a job's copy's.
    pub copying: BTreeSet<String>,
}

impl Progress {
    /// The topics the stream streams: not a dump's or a copy's.
    fn streamed(&self) -> BTreeSet<String> {
        let read = self.tables.keys();
        read.filter(|t| !self.copying.contains(*t))
            .cloned()
            .collect()
    }
}

/// The settings a reload changes while the connector runs (config §9.2.3, class R).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Live {
    /// How often the stream looks for added partitions, and the session reads the cluster and
    /// looks for new topics: from the next stream.
    pub heartbeat: Duration,
    /// At the next `acknowledge`, the open stream's too.
    pub commit_offsets: bool,
    /// From the next prepare.
    pub offset_reset_action: OffsetResetAction,
    /// `tables.include` and `tables.exclude`, from the next resolve: in place only while the
    /// table set they resolve to is the same (the pipeline restarts otherwise).
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

impl Live {
    fn of(kafka: &SourceKafka, tables: &Tables) -> Self {
        Self {
            heartbeat: kafka.heartbeat,
            commit_offsets: kafka.commit_offsets,
            offset_reset_action: kafka.offset_reset_action,
            include: tables.include.clone(),
            exclude: tables.exclude.clone(),
        }
    }

    /// Whether `tables.include` and `exclude` select `t`.
    fn selects(&self, t: &TableRef) -> bool {
        self.include.iter().any(|p| pattern_matches(p, t))
            && !self.exclude.iter().any(|p| pattern_matches(p, t))
    }
}

/// The Kafka source of one pipeline.
pub struct KafkaConnector {
    pipeline_id: String,
    /// As built: a reload's settings are in `live`.
    kafka: SourceKafka,
    client: KafkaClient,
    template: TopicTemplate,
    /// The pipeline's own Kafka sink, when it writes to the source's cluster.
    written: Option<Written>,
    decoder: Arc<dyn Decoder>,
    control: Control,
    /// Shared with the open stream, which reads `commit_offsets` at each `acknowledge`.
    live: Arc<Mutex<Live>>,
    progress: Arc<Mutex<Progress>>,
    stats: Arc<Mutex<Stats>>,
    /// How often an open stream's replays look at their partitions' positions.
    pub(crate) replay_poll: Duration,
    /// `tables.snapshots`, as built: which tables are `dump_*`, never resumed.
    snapshots: Snapshots,
}

impl std::fmt::Debug for KafkaConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConnector")
            .field("pipeline_id", &self.pipeline_id)
            .field("brokers", &self.client.brokers)
            .finish_non_exhaustive()
    }
}

fn pattern_matches(pattern: &str, table: &TableRef) -> bool {
    match pattern.split_once('.') {
        Some((s, t)) => glob_match(s, &table.schema) && glob_match(t, &table.name),
        None => false,
    }
}

impl KafkaConnector {
    /// The Kafka source of `pipeline` (`source.type: kafka`), its messages decoded by `decoder`.
    pub fn new(pipeline: &Pipeline, decoder: Arc<dyn Decoder>) -> Result<Self, SourceError> {
        let kafka = match (pipeline.source.kind, &pipeline.source.kafka) {
            (SourceType::Kafka, Some(k)) => k.clone(),
            _ => {
                return Err(SourceError::Permanent(format!(
                    "pipeline {}: the source isn't Kafka",
                    pipeline.name
                )));
            }
        };
        let client = KafkaClient::from_config(&kafka.client);
        let command = pipeline.source.timeouts.command;
        // The control consumer has no group: it never reads a partition.
        let control = Control::new(&consumer::config(&client, None, None), command)?;
        Ok(Self {
            pipeline_id: pipeline.id.clone(),
            template: TopicTemplate::new(&kafka.topic, kafka.prefix.as_deref()),
            written: Written::of(pipeline),
            client,
            decoder,
            control,
            live: Arc::new(Mutex::new(Live::of(&kafka, &pipeline.tables))),
            progress: Arc::default(),
            stats: Arc::default(),
            replay_poll: REPLAY_POLL,
            snapshots: pipeline.tables.snapshots.clone(),
            kafka,
        })
    }

    /// A `dump_*` table: its replay is a copy, and the stream never resumes it.
    fn is_dump(&self, t: &TableRef) -> bool {
        let mode = self
            .snapshots
            .overrides
            .get(&format!("{}.{}", t.schema, t.name))
            .copied()
            .unwrap_or(self.snapshots.mode);
        matches!(mode, SnapshotMode::DumpAlways | SnapshotMode::DumpInitial)
    }

    /// The reloadable settings in force.
    pub(crate) fn live(&self) -> Live {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn config(&self, stats: Option<Duration>) -> ClientConfig {
        consumer::config(&self.client, Some(&self.kafka.group_id), stats)
    }

    fn progress(&self) -> std::sync::MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The topic of `t`.
    pub(crate) fn topic(&self, t: &TableRef) -> String {
        self.template.topic(t)
    }

    /// The topics of `tables`.
    fn topics_of<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> BTreeSet<String> {
        tables.into_iter().map(|t| self.topic(t)).collect()
    }

    /// The topics of `tables`' `dump_*` tables.
    fn dump_topics(&self, tables: &[TableRef]) -> BTreeSet<String> {
        self.topics_of(tables.iter().filter(|t| self.is_dump(t)))
    }

    /// The table a topic is, or why it's none of the pipeline's: `None` when the name doesn't
    /// fill the template or is a markers topic; `Err` when it fills it more than one way.
    fn table_of(&self, topic: &str) -> Option<Result<TableRef, String>> {
        if topic.contains(RESERVED) {
            return None;
        }
        let mut tables = self.template.tables(topic);
        match tables.len() {
            0 => None,
            1 => Some(Ok(tables.remove(0))),
            _ => Some(Err(format!(
                "topic {topic} fills source.kafka.topic more than one way ({}): it is left out",
                tables
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ))),
        }
    }

    /// The topics the pipeline's own Kafka sink writes `tables` to on this cluster, each with why
    /// it is no table of the pipeline (S-M21j.6): read, its messages would be written again, one
    /// topic further at each look.
    fn own_topics<'a>(
        &self,
        tables: impl IntoIterator<Item = &'a TableRef>,
    ) -> BTreeMap<String, String> {
        let Some(written) = &self.written else {
            return BTreeMap::new();
        };
        written
            .topics(tables)
            .into_iter()
            .map(|(topic, t)| {
                let why = format!(
                    "topic {topic} is the one the pipeline's own Kafka sink writes table {t} to"
                );
                (topic, why)
            })
            .collect()
    }

    /// The partitions of `tables`' topics, and each one's `(low, end)`.
    async fn ends(&self, tables: &[TableRef]) -> Result<Ends, SourceError> {
        self.ends_of(self.topics_of(tables)).await
    }

    /// The partitions of `topics` the cluster has, and each one's `(low, end)`.
    async fn ends_of(&self, topics: BTreeSet<String>) -> Result<Ends, SourceError> {
        let all = self.control.topics(None).await?;
        all.readable(topics.iter().map(String::as_str))?;
        let mut partitions = BTreeMap::new();
        for topic in topics {
            if let Some(ps) = all.partitions.get(&topic) {
                partitions.insert(topic, ps.clone());
            }
        }
        let marks = self
            .control
            .watermarks(
                partitions
                    .iter()
                    .flat_map(|(t, ps)| ps.iter().map(move |p| (t.clone(), *p)))
                    .collect(),
            )
            .await?;
        Ok((partitions, marks))
    }

    /// Each table's schema at start, from its topic's newest messages (with a value, and with a
    /// key), else the registry (D-M21c.5): a table whose topic gives no schema is skipped, one
    /// that can't be replicated halted.
    async fn schemas(
        &self,
        found: Vec<(TableRef, String)>,
        out: &mut ResolvedTables,
    ) -> Result<(), SourceError> {
        if found.is_empty() {
            return Ok(());
        }
        let (_, marks) = self
            .ends_of(found.iter().map(|(_, topic)| topic.clone()).collect())
            .await?;
        let newest = consumer::newest_messages(
            self.config(None),
            marks
                .iter()
                .map(|((t, p), (low, end))| (t.clone(), *p, *low, *end))
                .collect(),
            self.control.timeout,
        )
        .await?;
        for (t, topic) in found {
            let at = newest.get(&topic);
            let newest = Newest {
                value: at.and_then(|n| raw(&topic, n.value.as_deref())),
                keyed: at.and_then(|n| raw(&topic, n.keyed.as_deref())),
            };
            match self.decoder.schema(&t, &topic, newest).await {
                Ok(Some(s)) => out.tables.push(s),
                Ok(None) => out.skipped.push((
                    t,
                    format!(
                        "its topic {topic} gives no schema: no message with a value, and no registered one"
                    ),
                )),
                Err(SourceError::TableHalt { table, reason }) => out.halted.push((table, reason)),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Each partition at its end: where a first start, or a recovery, streams from.
    fn at_ends(marks: &BTreeMap<(String, u32), (u64, u64)>) -> KafkaOffsets {
        let mut at = KafkaOffsets::new();
        for ((t, p), (_, end)) in marks {
            at.set(
                t,
                *p,
                PartitionOffset {
                    next: *end,
                    fingerprint: None,
                },
            );
        }
        at
    }

    /// Where a recovery on the same cluster streams from: the partitions in `marks` (of the
    /// `moved` topics) at their ends, and every other topic `stored` names where it stood
    /// (DA-SRC-51). The recovery copies no table of those: one the config leaves out goes on from
    /// its place when it is taken back, and what it lost meanwhile is found then.
    fn recovered(
        stored: &KafkaOffsets,
        moved: &BTreeSet<String>,
        marks: &BTreeMap<(String, u32), (u64, u64)>,
    ) -> KafkaOffsets {
        let others = stored.topics().filter(|t| !moved.contains(*t));
        stored.only(others).union(&Self::at_ends(marks))
    }

    /// `stored` past what retention deleted of the tables a snapshot job brings back from a halt,
    /// while their offsets stood still (S-M21j.5); `None` when it stays as it is. A partition whose
    /// offset is before its log's start goes on:
    /// - of a table copied again, from its end: the replay copies all it holds, and what comes
    ///   after streams. From its oldest message the replay would copy nothing, and what it holds
    ///   would come as live changes, which the sink skips up to its table's marker (past the
    ///   checkpoint after a crash between a commit and its checkpoint), though a `truncate` job
    ///   has emptied the table;
    /// - of one streamed without a copy (keyless), from its oldest message.
    ///
    /// With it, a warning for each partition that goes on: what expired there is in no copy.
    fn brought_back(
        stored: &KafkaOffsets,
        marks: &BTreeMap<(String, u32), (u64, u64)>,
        copied: &BTreeSet<String>,
        streamed: &BTreeSet<String>,
    ) -> (Option<KafkaOffsets>, Vec<String>) {
        let mut at = stored.clone();
        let mut warnings = Vec::new();
        for ((topic, p), (low, end)) in marks {
            // A topic new to the checkpoint is the stream's to place, at its open.
            let was = stored.next(topic, *p);
            if stored.topic(topic).is_none() || was >= *low {
                continue;
            }
            let next = if copied.contains(topic) {
                *end
            } else if streamed.contains(topic) {
                *low
            } else {
                continue;
            };
            warnings.push(format!(
                "{topic}/{p}: the messages from offset {was} up to offset {low}, where its log starts now, expired while its table was halted"
            ));
            at.set(
                topic,
                *p,
                PartitionOffset {
                    next,
                    fingerprint: None,
                },
            );
        }
        ((at != *stored).then_some(at), warnings)
    }

    async fn server(&self) -> Result<Option<ServerIdentity>, SourceError> {
        Ok(self
            .control
            .cluster_id()
            .await?
            .map(|cluster_id| ServerIdentity::Kafka { cluster_id }))
    }

    /// What can't be resumed in `stored`, per partition, in order (Data-Flow Phase 2c):
    /// - an offset past the log's end: retention never shortens a log, so the topic was created
    ///   again (`changed`), as it was when a partition it had is gone;
    /// - an offset before the log's start: retention deleted messages not yet read (`range`);
    /// - the fingerprint: the message at `next − 1`, read again by one consumer for every
    ///   partition, has another timestamp (`changed`). Where that offset holds no message (a
    ///   commit marker the stream's position passed), the message before it is read once more
    ///   (R15; with a later message there, the topic's `cleanup.policy` decides, R18). One that
    ///   can't decide, and a partition without a fingerprint, are warnings.
    ///
    /// An offset that stood still (`still`: a `dump_*` table's topic, which moves only when a copy
    /// of it ends, and one of a table a snapshot job brings back from a halt) is reported neither
    /// below the log's start nor without a fingerprint (R17, R19, S-M21j.5). A read the broker
    /// doesn't answer within the command timeout is `Transient`: the watermarks put the offset
    /// inside the log.
    async fn check(
        &self,
        stored: &KafkaOffsets,
        partitions: &BTreeMap<String, Vec<u32>>,
        marks: &BTreeMap<(String, u32), (u64, u64)>,
        still: &BTreeSet<String>,
    ) -> Result<Findings, SourceError> {
        let mut out = Findings::default();
        let mut reads = Vec::new();
        for (topic, ps) in partitions {
            let Some(had) = stored.topic(topic) else {
                continue; // new to the checkpoint: the stream reads it from its oldest message
            };
            for p in had.keys().filter(|p| !ps.contains(p)) {
                out.changed.push(format!(
                    "{topic}/{p}: the topic has no partition {p} now: the topic was deleted and created again"
                ));
            }
            for p in ps {
                let (low, end) = marks.get(&(topic.clone(), *p)).copied().unwrap_or_default();
                let at = stored.get(topic, *p).copied().unwrap_or(PartitionOffset {
                    next: 0,
                    fingerprint: None,
                });
                if at.next > end {
                    out.changed.push(format!(
                        "{topic}/{p}: no message at offset {} (the log ends at {end}): the topic was deleted and created again, or its log truncated",
                        at.next - 1
                    ));
                    continue;
                }
                if at.next < low {
                    // A dump's offset moves only when a copy of it ends: a finished dump isn't
                    // read again, and one restarted replays from the log's start at least (R19). A
                    // table brought back is copied from there, or streams from there.
                    if !still.contains(topic) {
                        out.range.push(format!(
                            "{topic}/{p} at offset {} is outside its log ({low}..{end})",
                            at.next
                        ));
                    }
                    continue;
                }
                let Some(last) = at.next.checked_sub(1).filter(|l| *l >= low) else {
                    continue; // the message is gone, the position still in the log
                };
                match at.fingerprint {
                    Some(ts) => reads.push((topic.clone(), *p, last, ts, low)),
                    // It stayed in the position, unread: nothing to warn of.
                    None if !still.contains(topic) => out.warnings.push(format!(
                        "{topic}/{p} has no fingerprint: the topic's identity isn't checked"
                    )),
                    None => {}
                }
            }
        }
        let wait = self.control.timeout;
        let found = consumer::first_messages(
            self.config(None),
            reads
                .iter()
                .map(|(t, p, o, ..)| (t.clone(), *p, *o))
                .collect(),
            wait,
        )
        .await?;
        let mut silent = Vec::new();
        let mut behind = Vec::new();
        for (topic, p, last, ts, low) in reads {
            match verdict(&topic, p, last, ts, found.get(&(topic.clone(), p))) {
                Verdict::Same => {}
                Verdict::Changed(why) => out.changed.push(why),
                // `verdict` gives no `UnlessCompacted`: that is the walk-back's.
                Verdict::Unchecked(why) | Verdict::UnlessCompacted { why, .. } => {
                    out.warnings.push(why);
                }
                Verdict::Behind { why, decides } if last > low => {
                    behind.push((topic, p, last, ts, (why, decides)));
                }
                Verdict::Behind { why, .. } => out.warnings.push(why),
                Verdict::NoAnswer => silent.push(format!("{topic}/{p} at offset {last}")),
            }
        }
        // The message before each offset that held none: once more, one consumer for all.
        let found = consumer::first_messages(
            self.config(None),
            behind
                .iter()
                .map(|(t, p, last, ..)| (t.clone(), *p, last - 1))
                .collect(),
            wait,
        )
        .await?;
        let mut unless = Vec::new();
        for (topic, p, last, ts, why) in behind {
            match walked_back(&topic, p, last, ts, why, found.get(&(topic.clone(), p))) {
                Verdict::Same => {}
                Verdict::Changed(why) => out.changed.push(why),
                Verdict::NoAnswer => silent.push(format!("{topic}/{p} at offset {}", last - 1)),
                Verdict::UnlessCompacted { changed, why } => unless.push((topic, changed, why)),
                Verdict::Unchecked(why) | Verdict::Behind { why, .. } => out.warnings.push(why),
            }
        }
        // Only on such a mismatch: the topics' cleanup.policy, one read for all. A policy that
        // can't be read leaves the warning. Not when a silent partition makes this a retry
        // anyway (`Transient` below): the outcome would be dropped.
        if !unless.is_empty() && silent.is_empty() {
            let topics: BTreeSet<String> = unless.iter().map(|(t, ..)| t.clone()).collect();
            let policies = consumer::cleanup_policies(
                self.client.config(),
                topics.into_iter().collect(),
                wait,
            )
            .await;
            for (topic, changed, why) in unless {
                match policies.get(&topic) {
                    Some(policy) if !policy.is_empty() && !compacting(policy) => out.changed.push(format!(
                        "{changed}, and the topic isn't compacted (cleanup.policy {policy}): the topic was deleted and created again"
                    )),
                    _ => out.warnings.push(why),
                }
            }
        }
        if !silent.is_empty() {
            return Err(SourceError::Transient(format!(
                "no answer within {} s reading the fingerprints' messages: {}",
                wait.as_secs(),
                silent.join(", ")
            )));
        }
        Ok(out)
    }
}

/// The partitions of some topics, and each one's `(low, end)`.
type Ends = (
    BTreeMap<String, Vec<u32>>,
    BTreeMap<(String, u32), (u64, u64)>,
);

#[async_trait]
impl SourceConnector for KafkaConnector {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            snapshot: SnapshotRead::Replay,
            fetch_rows: false,
            unchanged_values: true,
        }
    }

    async fn preflight(&self) -> Result<Preflight, SourceError> {
        let topics = self.control.topics(None).await?;
        let server = self.server().await?;
        let mut warnings = Vec::new();
        if server.is_none() {
            warnings.push(
                "the cluster gives no cluster id: a start can't tell another cluster answers"
                    .to_owned(),
            );
        }
        Ok(Preflight {
            server_version: match &server {
                Some(ServerIdentity::Kafka { cluster_id }) => {
                    format!(
                        "Kafka cluster {cluster_id}, {} topics",
                        topics.partitions.len()
                    )
                }
                _ => format!("Kafka, {} topics", topics.partitions.len()),
            },
            warnings,
            server,
            // The Kafka sink's `source` block names each event's topic, partition and offset.
            origin: Some(SourceOrigin {
                engine: SourceEngine::Kafka,
                server_id: None,
                binlog_base: None,
                topics: Some(self.template.text()),
            }),
        })
    }

    async fn resolve_tables(&self) -> Result<ResolvedTables, SourceError> {
        let topics = self.control.topics(None).await?;
        // A topic of the template the broker can't describe now: the tables wait for it.
        topics.readable(topics.failures().filter(|t| self.table_of(t).is_some()))?;
        let mut out = ResolvedTables::default();
        let mut found = Vec::new();
        for topic in topics.partitions.keys() {
            match self.table_of(topic) {
                None => {}
                Some(Err(why)) => out.warnings.push(why),
                Some(Ok(t)) => found.push((t, topic.clone())),
            }
        }
        let live = self.live();
        for p in &live.include {
            if !found.iter().any(|(t, _)| pattern_matches(p, t)) {
                out.warnings
                    .push(format!("tables.include {p} matches no topic"));
            }
        }
        found.retain(|(t, _)| live.selects(t));
        let own = self.own_topics(found.iter().map(|(t, _)| t));
        found.retain(|(_, topic)| match own.get(topic) {
            Some(why) => {
                out.warnings.push(format!("{why}: it is left out"));
                false
            }
            None => true,
        });
        self.schemas(found, &mut out).await?;
        warn_skipped(&out);
        Ok(out)
    }

    /// The selected topics a start didn't have, each with a schema or a reason to halt. One
    /// without either yet (created, its first message still to come) isn't named, or each
    /// heartbeat would run the start again for nothing; nor is one the pipeline's own sink
    /// writes, which a start leaves out. While the broker can't describe a topic
    /// of the template the look fails, as [`Self::resolve_tables`] would: a rerun of the start
    /// would hold every table until it can.
    async fn added_tables(&self, known: &BTreeSet<TableRef>) -> Result<Vec<TableRef>, SourceError> {
        let topics = self.control.topics(None).await?;
        topics.readable(topics.failures().filter(|t| self.table_of(t).is_some()))?;
        let live = self.live();
        let mut found: Vec<_> = topics
            .partitions
            .keys()
            .filter_map(|topic| Some((self.table_of(topic)?.ok()?, topic.clone())))
            .filter(|(t, _)| live.selects(t))
            .collect();
        let own = self.own_topics(found.iter().map(|(t, _)| t));
        found.retain(|(t, topic)| !known.contains(t) && !own.contains_key(topic));
        let mut out = ResolvedTables::default();
        self.schemas(found, &mut out).await?;
        Ok(out
            .tables
            .iter()
            .map(|s| s.table().clone())
            .chain(out.halted.into_iter().map(|(t, _)| t))
            .collect())
    }

    async fn describe_tables(&self, tables: &[TableRef]) -> Result<ResolvedTables, SourceError> {
        let topics = self.control.topics(None).await?;
        let wanted: Vec<String> = tables.iter().map(|t| self.topic(t)).collect();
        topics.readable(wanted.iter().map(String::as_str))?;
        // The sink writes the pipeline's tables and, for a job, these.
        let live = self.live();
        let read: Vec<TableRef> = topics
            .partitions
            .keys()
            .map(String::as_str)
            .chain(topics.failures())
            .filter_map(|topic| self.table_of(topic)?.ok())
            .filter(|t| live.selects(t))
            .collect();
        let own = self.own_topics(read.iter().chain(tables));
        let mut out = ResolvedTables::default();
        let mut found = Vec::new();
        for t in tables {
            let topic = self.topic(t);
            if let Some(why) = own.get(&topic) {
                out.skipped.push((t.clone(), why.clone()));
                continue;
            }
            if !topics.partitions.contains_key(&topic) {
                out.skipped.push((t.clone(), format!("no topic {topic}")));
                continue;
            }
            found.push((t.clone(), topic));
        }
        self.schemas(found, &mut out).await?;
        warn_skipped(&out);
        Ok(out)
    }

    async fn prepare(
        &self,
        checkpoint: Option<&Checkpoint>,
        tables: &[TableRef],
    ) -> Result<Prepared, SourceError> {
        self.prepare_marked(checkpoint, tables, None, &HaltedTables::default())
            .await
    }

    /// The marker the lake holds isn't asked for: another cluster is another source, whatever its
    /// offsets. A halted table's topic isn't checked; one of a table a snapshot job brings back
    /// is, but for what its offset missed while it stood still ([`Self::brought_back`]).
    async fn prepare_marked(
        &self,
        checkpoint: Option<&Checkpoint>,
        tables: &[TableRef],
        _marked: Option<&SourcePosition>,
        halted: &HaltedTables,
    ) -> Result<Prepared, SourceError> {
        let (mut partitions, marks) = self.ends(tables).await?;
        let server = self.server().await?;
        let ends = Self::at_ends(&marks);
        let Some(cp) = checkpoint else {
            return Ok(Prepared {
                plan: StartPlan::Snapshot {
                    from: SourcePosition::Kafka(ends),
                    reason: SnapshotReason::FirstStart,
                },
                added: vec![],
                resume_at: None,
                warnings: vec![],
                server,
            });
        };
        let SourcePosition::Kafka(stored) = &cp.position else {
            return Err(SourceError::Permanent(format!(
                "checkpoint {} isn't a Kafka position",
                cp.position
            )));
        };
        let action = self.live().offset_reset_action;
        // On another cluster the stored offsets mean nothing. On this one a stored topic of none of
        // `tables` (one the config leaves out, a job's copy) keeps its own.
        let another = matches!((&cp.server, &server), (Some(was), Some(now)) if was != now);
        let from = SourcePosition::Kafka(match another {
            true => ends,
            false => Self::recovered(stored, &self.topics_of(tables), &marks),
        });
        let recover = |reason: SnapshotReason, code: &str, what: Vec<String>| {
            let text = what.join("; ");
            match action {
                OffsetResetAction::Error => Err(unresumable(code, &what)),
                OffsetResetAction::ReSnapshot => Ok(Prepared {
                    plan: StartPlan::Snapshot {
                        from: from.clone(),
                        reason,
                    },
                    added: vec![],
                    resume_at: None,
                    warnings: vec![format!(
                        "{text}: the topics are read again from their start"
                    )],
                    server: server.clone(),
                }),
            }
        };
        if let (Some(was), Some(now)) = (&cp.server, &server)
            && was != now
        {
            return recover(
                SnapshotReason::SourceChanged,
                SOURCE_CHANGED,
                vec![format!(
                    "the checkpoint was read on {was}, the brokers are {now}"
                )],
            );
        }
        let stay = self.topics_of(&halted.stay);
        partitions.retain(|topic, _| !stay.contains(topic));
        let copied = self.topics_of(&halted.copied);
        let streamed = self.topics_of(&halted.streamed);
        let mut still = self.dump_topics(tables);
        still.extend(copied.iter().chain(&streamed).cloned());
        let Findings {
            range,
            changed,
            mut warnings,
        } = self.check(stored, &partitions, &marks, &still).await?;
        if !changed.is_empty() {
            return recover(SnapshotReason::SourceChanged, SOURCE_CHANGED, changed);
        }
        if !range.is_empty() {
            return recover(SnapshotReason::PositionLost, OFFSET_OUT_OF_RANGE, range);
        }
        let (resume_at, expired) = Self::brought_back(stored, &marks, &copied, &streamed);
        warnings.extend(expired);
        // None is `added`: the stream reads a topic the checkpoint doesn't name from its oldest
        // message, so no change of it is missing (D-M21j.5).
        Ok(Prepared {
            plan: StartPlan::Resume,
            added: vec![],
            resume_at: resume_at.map(SourcePosition::Kafka),
            warnings,
            server,
        })
    }

    fn own_part(&self, table: &TableRef, position: &SourcePosition) -> SourcePosition {
        match position {
            SourcePosition::Kafka(p) => SourcePosition::Kafka(p.only([self.topic(table).as_str()])),
            other => other.clone(),
        }
    }

    /// The stream lost its position (retention overtook it). On another cluster than the one
    /// `lost` was read on, nothing is replaced (DA-SRC-20): under `re_snapshot` the start runs
    /// again (`SourceChanged`), and its `prepare` recovers; under `error` this halts. Otherwise,
    /// under `offset_reset_action: error` this halts as the start's check does, with what the
    /// check finds; under `re_snapshot` the topics the stream streamed are at their ends, and
    /// their tables are snapshotted again. Every other stored topic keeps its place
    /// ([`Self::recovered`]): a halted table's, a finished dump's, one the config leaves out, and
    /// one being copied, which moves when its copy ends.
    async fn reset_position(&self, lost: &Checkpoint) -> Result<Checkpoint, SourceError> {
        let SourcePosition::Kafka(stored) = &lost.position else {
            return Err(SourceError::Permanent(format!(
                "checkpoint {} isn't a Kafka position",
                lost.position
            )));
        };
        let action = self.live().offset_reset_action;
        let server = self.server().await?;
        if let (Some(was), Some(now)) = (&lost.server, &server)
            && was != now
        {
            let what = format!("the checkpoint was read on {was}, the brokers are {now}");
            return Err(match action {
                OffsetResetAction::Error => unresumable(SOURCE_CHANGED, &[what]),
                OffsetResetAction::ReSnapshot => {
                    SourceError::SourceChanged(format!("{SOURCE_CHANGED}: {what}"))
                }
            });
        }
        if action == OffsetResetAction::Error {
            // The stream lost a topic it read: not a halted table's, a finished dump's or one
            // excluded since, which stay in the position (S-M21j.5).
            let read = self.progress().tables.keys().cloned().collect();
            let (partitions, marks) = self.ends_of(read).await?;
            let dumps: BTreeSet<String> = stored
                .topics()
                .filter(|t| matches!(self.table_of(t), Some(Ok(table)) if self.is_dump(&table)))
                .map(str::to_owned)
                .collect();
            let Findings { range, changed, .. } =
                self.check(stored, &partitions, &marks, &dumps).await?;
            return Err(if !changed.is_empty() {
                unresumable(SOURCE_CHANGED, &changed)
            } else if !range.is_empty() {
                unresumable(OFFSET_OUT_OF_RANGE, &range)
            } else {
                unresumable(
                    OFFSET_OUT_OF_RANGE,
                    &[format!("the stream lost its position {}", lost.position)],
                )
            });
        }
        // A streamed topic `lost` doesn't name yet stays out of it: it is new, and read from its
        // oldest message.
        let mut moved = self.progress().streamed();
        moved.retain(|topic| stored.topic(topic).is_some());
        let (_, marks) = self.ends_of(moved.clone()).await?;
        Ok(Checkpoint {
            position: SourcePosition::Kafka(Self::recovered(stored, &moved, &marks)),
            server,
        })
    }

    /// Nothing is retained for the pipeline: the topics keep their messages by their own
    /// retention. The read asks the cluster for its topics, so the session's watchdog hears
    /// whether it answers (a topic it can't describe is an answer).
    async fn retained(&self) -> Result<Option<RetainedLog>, SourceError> {
        self.control.topics(None).await?;
        Ok(None)
    }

    async fn detail(&self) -> Result<Option<SourceDetail>, SourceError> {
        let cluster_id = self.control.cluster_id().await?;
        let (position, tables) = {
            let progress = self.progress();
            (progress.position.clone(), progress.tables.clone())
        };
        let marks = self
            .stats
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .marks
            .clone();
        let mut topics = Vec::new();
        for (topic, table) in tables {
            let mut partitions: Vec<KafkaPartitionDetail> = marks
                .iter()
                .filter(|((t, _), _)| *t == topic)
                .map(|((_, p), m)| {
                    let at = position.as_ref().map(|pos| pos.next(&topic, *p));
                    KafkaPartitionDetail {
                        partition: *p,
                        position: at,
                        low_watermark: Some(m.low),
                        high_watermark: Some(m.high),
                        last_stable: Some(m.stable),
                        lag: at.map(|a| m.stable.saturating_sub(a)),
                    }
                })
                .collect();
            partitions.sort_by_key(|p| p.partition);
            topics.push(KafkaTopicDetail {
                topic,
                table: table.to_string(),
                partitions,
            });
        }
        Ok(Some(SourceDetail::Kafka(KafkaDetail {
            cluster_id,
            group: self
                .live()
                .commit_offsets
                .then(|| self.kafka.group_id.clone()),
            topics,
        })))
    }

    /// Each partition's end, of the topics the stream streams: not a dump's or a copy's. The
    /// stream's position reaches such a topic's end only when its copy ends, and never if it
    /// halts, so what waits for this position must not wait for them.
    async fn current_position(&self) -> Result<SourcePosition, SourceError> {
        let streamed = self.progress().streamed();
        let (_, marks) = self.ends_of(streamed).await?;
        Ok(SourcePosition::Kafka(Self::at_ends(&marks)))
    }

    async fn row_estimates(
        &self,
        tables: &[TableRef],
    ) -> Result<BTreeMap<TableRef, u64>, SourceError> {
        let (_, marks) = self.ends(tables).await?;
        let mut out = BTreeMap::new();
        for t in tables {
            let topic = self.topic(t);
            let held: u64 = marks
                .iter()
                .filter(|((tp, _), _)| *tp == topic)
                .map(|(_, (low, end))| end.saturating_sub(*low))
                .sum();
            if marks.keys().any(|(tp, _)| *tp == topic) {
                out.insert(t.clone(), held);
            }
        }
        Ok(out)
    }

    async fn read_chunk(
        &self,
        _table: &TableSchema,
        _after: Option<&KeysetCursor>,
        _limit: usize,
    ) -> Result<Chunk, SourceError> {
        Err(SourceError::Permanent(
            "a Kafka source's snapshot replays its topics: it reads no keyset chunk".into(),
        ))
    }

    async fn fetch_rows(
        &self,
        _table: &TableSchema,
        _keys: &[Row],
        _: Option<u64>,
    ) -> Result<Vec<Row>, SourceError> {
        Err(SourceError::Permanent(
            "a Kafka source can't read rows back by key".into(),
        ))
    }

    async fn open_stream(
        &self,
        from: &Checkpoint,
        tables: &[TableSchema],
    ) -> Result<Box<dyn ChangeStream>, SourceError> {
        self.open_replaying(from, tables, &[]).await
    }

    /// The replays run in the stream: each table's topic from its start (or after its cursor) up
    /// to the checkpoint's offsets, or for a topic the checkpoint doesn't name or one that isn't
    /// streamed after its replay, the last stable offsets now (D-M21b.12).
    async fn open_replaying(
        &self,
        from: &Checkpoint,
        tables: &[TableSchema],
        replays: &[Replay],
    ) -> Result<Box<dyn ChangeStream>, SourceError> {
        let SourcePosition::Kafka(position) = &from.position else {
            return Err(SourceError::Permanent(format!(
                "checkpoint {} isn't a Kafka position",
                from.position
            )));
        };
        let refs: Vec<TableRef> = tables
            .iter()
            .map(|s| s.table().clone())
            .chain(replays.iter().map(|r| r.schema.table().clone()))
            .collect();
        let (partitions, marks) = self.ends(&refs).await?;
        {
            let copying = replays.iter().filter(|r| !r.then_stream);
            let mut progress = self.progress();
            progress.tables = refs.iter().map(|t| (self.topic(t), t.clone())).collect();
            progress.copying = copying.map(|r| self.topic(r.schema.table())).collect();
        }
        let heartbeat = self.live().heartbeat;
        let stream = KafkaStream::open(StreamSetup {
            config: self.config(Some(heartbeat.min(Duration::from_secs(30)))),
            control: self.control.clone(),
            template: self.template.clone(),
            decoder: Arc::clone(&self.decoder),
            live_tables: tables.to_vec(),
            replays: replays.to_vec(),
            from: position.clone(),
            partitions,
            marks,
            heartbeat,
            replay_poll: self.replay_poll,
            live: Arc::clone(&self.live),
            progress: Arc::clone(&self.progress),
            stats: Arc::clone(&self.stats),
        })?;
        Ok(Box::new(stream))
    }

    /// A schema signal's columns as the table's new schema, with the cached identifier, and the
    /// change from `cached` by name (D-M21c.6).
    async fn augment(
        &self,
        cached: &TableSchema,
        hint: &SchemaHint,
    ) -> Result<(SchemaDelta, Option<TableSchema>), SourceError> {
        let SchemaHint::Columns(columns) = hint else {
            return Err(SourceError::Permanent(
                "a Kafka source's schema signal carries its columns".into(),
            ));
        };
        let new = TableSchema::new(
            cached.table().clone(),
            columns.clone(),
            cached.identifier().to_vec(),
        )
        .map_err(|reason| SourceError::TableHalt {
            table: cached.table().clone(),
            reason,
        })?;
        let delta = SchemaDelta {
            table: cached.table().clone(),
            changes: diff_by_name(cached, &new),
        };
        Ok((delta, Some(new)))
    }

    async fn rescan(&self, known: &[TableSchema]) -> Result<RescanReport, SourceError> {
        let topics = self.control.topics(None).await?;
        let wanted: Vec<String> = known.iter().map(|s| self.topic(s.table())).collect();
        topics.readable(wanted.iter().map(String::as_str))?;
        let mut out = RescanReport::default();
        for s in known {
            if !topics.partitions.contains_key(&self.topic(s.table())) {
                out.dropped.push(s.table().clone());
            }
        }
        Ok(out)
    }

    async fn teardown(&self) -> Result<(), SourceError> {
        Ok(())
    }

    fn reconfigure(&self, pipeline: &dyn Any) {
        if let Some(p) = pipeline.downcast_ref::<Pipeline>()
            && let Some(kafka) = p.source.kafka.as_ref()
        {
            *self.live.lock().unwrap_or_else(PoisonError::into_inner) = Live::of(kafka, &p.tables);
        }
    }
}

/// Logs the tables a start skips. A heartbeat's look ([`SourceConnector::added_tables`]) skips the
/// same ones every time, so it logs none.
fn warn_skipped(tables: &ResolvedTables) {
    for (t, why) in &tables.skipped {
        tracing::warn!("table {t} is skipped: {why}");
    }
}

/// `cached` → `new` as changes, columns matched by name: a message's schema carries no column
/// identity, so a rename reads as a drop and an add (D-M21c.6). §7.2 classifies them as for any
/// source. The stream's union signal never lacks a kept column, so from a live stream a rename
/// arrives as an add alone.
fn diff_by_name(cached: &TableSchema, new: &TableSchema) -> Vec<SchemaChange> {
    let mut changes = vec![];
    for c in cached.columns() {
        let Some(n) = new.column(&c.name) else {
            changes.push(SchemaChange::DropColumn(c.name.clone()));
            continue;
        };
        if n.value_type != c.value_type || n.logical != c.logical {
            changes.push(SchemaChange::ChangeType {
                column: n.name.clone(),
                from: c.clone(),
                to: n.clone(),
                narrowed: false,
            });
        }
        match (c.nullable, n.nullable) {
            (true, false) => changes.push(SchemaChange::SetNotNull(n.name.clone())),
            (false, true) => changes.push(SchemaChange::DropNotNull(n.name.clone())),
            _ => {}
        }
    }
    changes.extend(
        new.columns()
            .iter()
            .filter(|n| cached.column(&n.name).is_none())
            .map(|n| SchemaChange::AddColumn(n.clone())),
    );
    changes
}

/// A message a start read, as a decoder reads it.
fn raw<'a>(topic: &'a str, m: Option<&'a OwnedMessage>) -> Option<RawMessage<'a>> {
    let m = m?;
    Some(RawMessage {
        topic,
        partition: u32::try_from(m.partition()).ok()?,
        offset: u64::try_from(m.offset()).ok()?,
        timestamp_ms: m.timestamp().to_millis(),
        key: m.key(),
        value: m.payload(),
    })
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::{ColumnSchema, ColumnValueType as V};

    use super::*;

    /// D-M21c.6: a message's columns carry no identity, so they match by name (a rename is a
    /// drop and an add); a type and a nullability compare per column.
    #[test]
    fn augment_diffs_the_columns_by_name() {
        let schema = |columns: Vec<ColumnSchema>| {
            TableSchema::new(TableRef::new("public", "t"), columns, vec!["id".into()]).unwrap()
        };
        let id = || ColumnSchema::new("id", V::Int64, "int64").not_null();
        let cached = schema(vec![
            id(),
            ColumnSchema::new("v", V::Text, "string"),
            ColumnSchema::new("w", V::Int32, "int32"),
        ]);
        let new = schema(vec![
            id(),
            ColumnSchema::new("v", V::Int64, "int64"),
            ColumnSchema::new("x", V::Text, "string"),
        ]);
        let changes = diff_by_name(&cached, &new);
        assert!(
            matches!(&changes[..], [
                SchemaChange::ChangeType { column, narrowed: false, .. },
                SchemaChange::DropColumn(w),
                SchemaChange::AddColumn(x),
            ] if column == "v" && w == "w" && x.name == "x"),
            "{changes:?}"
        );
        let required = schema(vec![
            id(),
            ColumnSchema::new("w", V::Int32, "int32").not_null(),
        ]);
        let optional = schema(vec![id(), ColumnSchema::new("w", V::Int32, "int32")]);
        assert_eq!(
            diff_by_name(&required, &optional),
            [SchemaChange::DropNotNull("w".into())]
        );
        assert_eq!(
            diff_by_name(&optional, &required),
            [SchemaChange::SetNotNull("w".into())]
        );
    }

    /// Only a message read at the offset decides: its timestamp is the fingerprint's or another;
    /// a later message or only a marker decides nothing; no answer is the broker's silence, not
    /// "no message" (the watermarks put the offset inside the log), so the start is retried
    /// (R10).
    #[test]
    fn only_a_message_read_at_the_offset_decides() {
        let v = |found: Option<Found>| verdict("t", 3, 41, 1000, found.as_ref());
        let at = |offset, timestamp| Found::Message { offset, timestamp };
        assert_eq!(v(Some(at(41, Some(1000)))), Verdict::Same);
        assert_eq!(
            v(Some(at(41, Some(7)))),
            Verdict::Changed(
                "t/3: the message at offset 41 has timestamp 7, not 1000: the topic was deleted and created again"
                    .into()
            )
        );
        assert_eq!(
            v(Some(at(41, None))),
            Verdict::Changed(
                "t/3: the message at offset 41 has timestamp none, not 1000: the topic was deleted and created again"
                    .into()
            )
        );
        assert_eq!(
            v(Some(at(44, Some(1000)))),
            Verdict::Behind {
                why: "t/3: the message at offset 41 is gone (compacted?), the next is at 44: the topic's identity isn't checked"
                    .into(),
                decides: false
            }
        );
        assert!(
            matches!(v(Some(Found::Passed)), Verdict::Behind { why, decides: true } if why.contains("marker"))
        );
        assert_eq!(v(None), Verdict::NoAnswer);
    }

    /// Read again at `last − 1` after nothing at `last`: only a message exactly there decides,
    /// and another timestamp only when the consumer had read past `last` with no message after
    /// it (a commit marker). A mismatch behind a later message is decided by the topic's
    /// `cleanup.policy` (`Verdict::UnlessCompacted`, R15, R18).
    #[test]
    fn the_message_before_a_marker_is_the_fingerprinted_one() {
        let at = |offset, timestamp| Found::Message { offset, timestamp };
        let back = |decides: bool, found: Option<Found>| {
            walked_back("t", 3, 41, 1000, ("warned".into(), decides), found.as_ref())
        };
        for decides in [true, false] {
            assert_eq!(back(decides, Some(at(40, Some(1000)))), Verdict::Same);
            assert_eq!(back(decides, None), Verdict::NoAnswer);
            for other in [
                Some(at(41, Some(1000))),
                Some(at(43, Some(7))),
                Some(Found::Passed),
            ] {
                assert_eq!(back(decides, other), Verdict::Unchecked("warned".into()));
            }
        }
        assert_eq!(
            back(true, Some(at(40, Some(7)))),
            Verdict::Changed(
                "t/3: the message at offset 40 has timestamp 7, not 1000: the topic was deleted and created again"
                    .into()
            )
        );
        // A later message after the empty offset: another timestamp is another source only
        // for a topic that isn't compacted, which its cleanup.policy says (R18).
        assert_eq!(
            back(false, Some(at(40, Some(7)))),
            Verdict::UnlessCompacted {
                changed: "t/3: the message at offset 40 has timestamp 7, not 1000".into(),
                why: "warned".into()
            }
        );
    }

    /// A policy with `compact` in it compacts; one that can't be read decides nothing.
    #[test]
    fn a_cleanup_policy_compacts_when_it_says_compact() {
        for (policy, compacts) in [
            ("delete", false),
            ("compact", true),
            ("compact,delete", true),
            ("delete, compact", true),
            ("", false),
        ] {
            assert_eq!(compacting(policy), compacts, "{policy:?}");
        }
    }
}
