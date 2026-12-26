//! [`KafkaConnector`]: the start's checks, the tables, the position the stream resumes from.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_config::{
    OffsetResetAction, Pipeline, SourceKafka, SourceType, Tables, glob_match,
};
use data_avalanche_core::position::{KafkaOffsets, PartitionOffset};
use data_avalanche_core::{
    ChangeStream, Checkpoint, Chunk, KafkaDetail, KafkaPartitionDetail, KafkaTopicDetail,
    KeysetCursor, Preflight, Prepared, Replay, RescanReport, ResolvedTables, RetainedLog, Row,
    SchemaDelta, SchemaHint, ServerIdentity, SnapshotRead, SnapshotReason, SourceCapabilities,
    SourceConnector, SourceDetail, SourceError, SourcePosition, StartPlan, TableRef, TableSchema,
};
use data_avalanche_kafka::{KafkaClient, RESERVED};
use rdkafka::config::ClientConfig;

use crate::consumer::{self, Control, Stats};
use crate::decode::Decoder;
use crate::stream::{KafkaStream, StreamSetup};
use crate::template::TopicTemplate;

/// A start's halt when the stored offsets are no longer in their topics (retention deleted the
/// messages) and `offset_reset_action` is `error`.
pub const OFFSET_OUT_OF_RANGE: &str = "KAFKA_OFFSET_OUT_OF_RANGE";

/// A start's halt when the topics aren't the ones the offsets were read from (another cluster,
/// or a topic deleted and created again, its fingerprint changed) and `offset_reset_action` is
/// `error`.
pub const SOURCE_CHANGED: &str = "KAFKA_SOURCE_CHANGED";

/// The halt of a position that can't be resumed under `offset_reset_action: error`: `code`, then
/// what can't be resumed.
fn unresumable(code: &str, what: &[String]) -> SourceError {
    SourceError::Permanent(format!(
        "{code}: {}; set source.kafka.offset_reset_action: re_snapshot to read the topics again from their start",
        what.join("; ")
    ))
}

/// How long a start waits for the message a fingerprint names.
const FINGERPRINT_WAIT: Duration = Duration::from_secs(10);

/// What the source keeps of its stream for [`SourceConnector::detail`].
#[derive(Default)]
pub(crate) struct Progress {
    /// The stream's position; `None` while no stream is open.
    pub position: Option<KafkaOffsets>,
    /// The tables the stream reads, by topic.
    pub tables: BTreeMap<String, TableRef>,
}

/// The settings a reload changes while the connector runs (config §9.2.3, class R).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Live {
    /// How often the stream looks for added partitions and reads the cluster: from the next
    /// stream.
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
}

/// The Kafka source of one pipeline.
pub struct KafkaConnector {
    pipeline_id: String,
    /// As built: a reload's settings are in `live`.
    kafka: SourceKafka,
    client: KafkaClient,
    template: TopicTemplate,
    decoder: Arc<dyn Decoder>,
    control: Control,
    /// Shared with the open stream, which reads `commit_offsets` at each `acknowledge`.
    live: Arc<Mutex<Live>>,
    progress: Arc<Mutex<Progress>>,
    stats: Arc<Mutex<Stats>>,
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
        let control = Control::new(&consumer::config(&client, &kafka.group_id, None), command)?;
        Ok(Self {
            pipeline_id: pipeline.id.clone(),
            template: TopicTemplate::new(&kafka.topic, kafka.prefix.as_deref()),
            client,
            decoder,
            control,
            live: Arc::new(Mutex::new(Live::of(&kafka, &pipeline.tables))),
            progress: Arc::default(),
            stats: Arc::default(),
            kafka,
        })
    }

    /// The reloadable settings in force.
    pub(crate) fn live(&self) -> Live {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn config(&self, stats: Option<Duration>) -> ClientConfig {
        consumer::config(&self.client, &self.kafka.group_id, stats)
    }

    /// The topic of `t`.
    pub(crate) fn topic(&self, t: &TableRef) -> String {
        self.template.topic(t)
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

    /// The partitions of `tables`' topics, and each one's `(low, end)`.
    async fn ends(
        &self,
        tables: &[TableRef],
    ) -> Result<
        (
            BTreeMap<String, Vec<u32>>,
            BTreeMap<(String, u32), (u64, u64)>,
        ),
        SourceError,
    > {
        let all = self.control.topics(None).await?;
        let mut partitions = BTreeMap::new();
        for t in tables {
            let topic = self.topic(t);
            if let Some(ps) = all.get(&topic) {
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

    async fn server(&self) -> Result<Option<ServerIdentity>, SourceError> {
        Ok(self
            .control
            .cluster_id()
            .await?
            .map(|cluster_id| ServerIdentity::Kafka { cluster_id }))
    }

    /// What can't be resumed in `stored`: a partition whose offset is outside its log (`Range`),
    /// or whose fingerprint differs (`Changed`); and the partitions whose fingerprint can't be
    /// read back (compacted away), as warnings.
    async fn check(
        &self,
        stored: &KafkaOffsets,
        partitions: &BTreeMap<String, Vec<u32>>,
        marks: &BTreeMap<(String, u32), (u64, u64)>,
    ) -> Result<(Vec<String>, Vec<String>, Vec<String>), SourceError> {
        let (mut range, mut changed, mut warnings) = (Vec::new(), Vec::new(), Vec::new());
        for (topic, ps) in partitions {
            if stored.topic(topic).is_none() {
                continue; // a table new to the checkpoint: `added`
            }
            for p in ps {
                let (low, end) = marks.get(&(topic.clone(), *p)).copied().unwrap_or_default();
                let at = stored.get(topic, *p).copied().unwrap_or(PartitionOffset {
                    next: 0,
                    fingerprint: None,
                });
                if at.next < low || at.next > end {
                    range.push(format!(
                        "{topic}/{p} at offset {} is outside its log ({low}..{end})",
                        at.next
                    ));
                    continue;
                }
                let Some(ts) = at.fingerprint else { continue };
                let Some(last) = at.next.checked_sub(1).filter(|l| *l >= low) else {
                    continue; // the message is gone, the position still in the log
                };
                let read = consumer::message_at(
                    self.config(None),
                    topic.clone(),
                    *p,
                    last,
                    FINGERPRINT_WAIT,
                )
                .await?;
                match read {
                    Some((o, Some(t))) if o == last && t == ts => {}
                    Some((o, t)) if o == last => changed.push(format!(
                        "{topic}/{p}: the message at offset {last} has timestamp {t:?}, not {ts}: the topic was deleted and created again"
                    )),
                    Some((o, _)) => warnings.push(format!(
                        "{topic}/{p}: the message at offset {last} is gone (compacted?), the next is at {o}: the topic's identity isn't checked"
                    )),
                    None => changed.push(format!(
                        "{topic}/{p}: no message at offset {last}: the topic was deleted and created again"
                    )),
                }
            }
        }
        Ok((range, changed, warnings))
    }
}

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
                    format!("Kafka cluster {cluster_id}, {} topics", topics.len())
                }
                _ => format!("Kafka, {} topics", topics.len()),
            },
            warnings,
            server,
            origin: None,
        })
    }

    async fn resolve_tables(&self) -> Result<ResolvedTables, SourceError> {
        let topics = self.control.topics(None).await?;
        let live = self.live();
        let mut out = ResolvedTables::default();
        let mut found = Vec::new();
        for topic in topics.keys() {
            match self.table_of(topic) {
                None => {}
                Some(Err(why)) => out.warnings.push(why),
                Some(Ok(t)) => found.push((t, topic.clone())),
            }
        }
        for p in &live.include {
            if !found.iter().any(|(t, _)| pattern_matches(p, t)) {
                out.warnings
                    .push(format!("tables.include {p} matches no topic"));
            }
        }
        for (t, topic) in found {
            if !live.include.iter().any(|p| pattern_matches(p, &t))
                || live.exclude.iter().any(|p| pattern_matches(p, &t))
            {
                continue;
            }
            match self.decoder.schema(&t, &topic).await {
                Ok(s) => out.tables.push(s),
                Err(SourceError::TableHalt { table, reason }) => out.halted.push((table, reason)),
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    async fn describe_tables(&self, tables: &[TableRef]) -> Result<ResolvedTables, SourceError> {
        let topics = self.control.topics(None).await?;
        let mut out = ResolvedTables::default();
        for t in tables {
            let topic = self.topic(t);
            if !topics.contains_key(&topic) {
                out.skipped.push((t.clone(), format!("no topic {topic}")));
                continue;
            }
            match self.decoder.schema(t, &topic).await {
                Ok(s) => out.tables.push(s),
                Err(SourceError::TableHalt { table, reason }) => out.halted.push((table, reason)),
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    async fn prepare(
        &self,
        checkpoint: Option<&Checkpoint>,
        tables: &[TableRef],
    ) -> Result<Prepared, SourceError> {
        let (partitions, marks) = self.ends(tables).await?;
        let server = self.server().await?;
        let ends = SourcePosition::Kafka(Self::at_ends(&marks));
        let Some(cp) = checkpoint else {
            return Ok(Prepared {
                plan: StartPlan::Snapshot {
                    from: ends,
                    reason: SnapshotReason::FirstStart,
                },
                added: vec![],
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
        let recover = |reason: SnapshotReason, code: &str, what: Vec<String>| {
            let text = what.join("; ");
            match action {
                OffsetResetAction::Error => Err(unresumable(code, &what)),
                OffsetResetAction::ReSnapshot => Ok(Prepared {
                    plan: StartPlan::Snapshot {
                        from: ends.clone(),
                        reason,
                    },
                    added: vec![],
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
        let (range, changed, warnings) = self.check(stored, &partitions, &marks).await?;
        if !changed.is_empty() {
            return recover(SnapshotReason::SourceChanged, SOURCE_CHANGED, changed);
        }
        if !range.is_empty() {
            return recover(SnapshotReason::PositionLost, OFFSET_OUT_OF_RANGE, range);
        }
        let added = tables
            .iter()
            .filter(|t| stored.topic(&self.topic(t)).is_none())
            .cloned()
            .collect();
        Ok(Prepared {
            plan: StartPlan::Resume,
            added,
            warnings,
            server,
        })
    }

    /// The stream lost its position (retention overtook it): under `offset_reset_action:
    /// error` this halts as the start's check does, with what the check finds; under
    /// `re_snapshot` the stored topics are at their ends, and the tables are snapshotted again.
    async fn reset_position(&self, lost: &Checkpoint) -> Result<Checkpoint, SourceError> {
        let SourcePosition::Kafka(stored) = &lost.position else {
            return Err(SourceError::Permanent(format!(
                "checkpoint {} isn't a Kafka position",
                lost.position
            )));
        };
        let tables: Vec<TableRef> = stored
            .topics()
            .filter_map(|t| self.table_of(t).and_then(Result::ok))
            .collect();
        let (partitions, marks) = self.ends(&tables).await?;
        if self.live().offset_reset_action == OffsetResetAction::Error {
            let (range, changed, _) = self.check(stored, &partitions, &marks).await?;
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
        Ok(Checkpoint {
            position: SourcePosition::Kafka(Self::at_ends(&marks)),
            server: self.server().await?,
        })
    }

    /// Nothing is retained for the pipeline: the topics keep their messages by their own
    /// retention. The read asks the cluster for its topics, so the session's watchdog hears
    /// whether it answers.
    async fn retained(&self) -> Result<Option<RetainedLog>, SourceError> {
        self.control.topics(None).await?;
        Ok(None)
    }

    async fn detail(&self) -> Result<Option<SourceDetail>, SourceError> {
        let cluster_id = self.control.cluster_id().await?;
        let (position, tables) = {
            let progress = self.progress.lock().expect("progress");
            (progress.position.clone(), progress.tables.clone())
        };
        let marks = self.stats.lock().expect("stats").marks.clone();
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

    async fn current_position(&self) -> Result<SourcePosition, SourceError> {
        let tables: Vec<TableRef> = self
            .progress
            .lock()
            .expect("progress")
            .tables
            .values()
            .cloned()
            .collect();
        let (_, marks) = self.ends(&tables).await?;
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
    /// to the checkpoint's offsets, or for a topic the checkpoint doesn't name, the last stable
    /// offsets now (D-M21b.12).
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
            let mut progress = self.progress.lock().expect("progress");
            progress.tables = refs.iter().map(|t| (self.topic(t), t.clone())).collect();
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
            live: Arc::clone(&self.live),
            progress: Arc::clone(&self.progress),
            stats: Arc::clone(&self.stats),
        })?;
        Ok(Box::new(stream))
    }

    async fn augment(
        &self,
        _cached: &TableSchema,
        _hint: &SchemaHint,
    ) -> Result<(SchemaDelta, Option<TableSchema>), SourceError> {
        Err(SourceError::Permanent(
            "the Kafka source reads no schema change yet".into(),
        ))
    }

    async fn rescan(&self, known: &[TableSchema]) -> Result<RescanReport, SourceError> {
        let topics = self.control.topics(None).await?;
        let mut out = RescanReport::default();
        for s in known {
            if !topics.contains_key(&self.topic(s.table())) {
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
