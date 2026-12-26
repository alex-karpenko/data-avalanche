//! [`KafkaStream`]: the change stream of a Kafka source.
//!
//! Each message is one transaction: `Begin` (its identity the offset after it in its partition),
//! its change, then `Commit` at the stream's whole position.
//!
//! A replayed table's topic is read from its start (or after its cursor) up to the position the
//! stream opened at, in [`ReplayChunk`]s between transactions (D-M21b.12). That end is the
//! checkpoint's offset, or for a topic the checkpoint doesn't name, the last stable offset at
//! open; such a topic enters the position at its end, with a `KeepAlive` at open. A partition
//! that reaches its end is paused, and its later messages are held (a dump drops them), until
//! the table's last chunk. Every 200 ms the stream compares each replaying partition's position
//! with its end, so a tail of transaction markers alone finishes. Then a streamed table emits its
//! held messages and resumes its partitions, and a dump unassigns them. Offsets compare per
//! partition, so the other tables stream on meanwhile (the contract of
//! `SourceConnector::open_replaying`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_core::position::{KafkaOffsets, PartitionOffset};
use data_avalanche_core::{
    CdcEvent, ChangeStream, HaltReason, Replay, ReplayChunk, SourceError, SourcePosition,
    SourceSeq, StreamItem, TableSchema, TransactionBoundary,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{Message, Offset, TopicPartitionList};

use crate::connector::{Live, Progress};
use crate::consumer::{Control, Detached, Stats, StatsContext, classify, recovers};
use crate::decode::{Decoded, Decoder, RawMessage};
use crate::template::TopicTemplate;

/// How often a replay looks at its partitions' positions: past a partition's last message there
/// can be only transaction markers, which the consumer reads without returning (probe K8a).
const REPLAY_POLL: Duration = Duration::from_millis(200);

pub(crate) struct StreamSetup {
    pub config: ClientConfig,
    pub control: Control,
    pub template: TopicTemplate,
    pub decoder: Arc<dyn Decoder>,
    pub live_tables: Vec<TableSchema>,
    pub replays: Vec<Replay>,
    pub from: KafkaOffsets,
    pub partitions: BTreeMap<String, Vec<u32>>,
    /// Each partition's `(low, end)` when the stream opened.
    pub marks: BTreeMap<(String, u32), (u64, u64)>,
    pub heartbeat: Duration,
    /// The connector's reloadable settings: `commit_offsets` is read at each `acknowledge`.
    pub live: Arc<Mutex<Live>>,
    pub progress: Arc<Mutex<Progress>>,
    pub stats: Arc<Mutex<Stats>>,
}

/// A message's decoded change, kept until it can be emitted.
struct Held {
    partition: u32,
    offset: u64,
    timestamp_ms: Option<i64>,
    decoded: Result<Decoded, HaltReason>,
}

/// One table's replay.
struct Replaying {
    schema: TableSchema,
    then_stream: bool,
    limit: usize,
    /// Each partition's end: its replay is done once it reads up to it.
    ends: BTreeMap<u32, u64>,
    /// Each partition's next offset to replay.
    next: BTreeMap<u32, u64>,
    done: BTreeSet<u32>,
    events: Vec<CdcEvent>,
    /// Messages past a partition's end, emitted after the last chunk.
    held: Vec<Held>,
}

impl Replaying {
    /// The cursor after the events read so far: each partition's next offset.
    fn cursor(&self) -> String {
        self.next
            .iter()
            .map(|(p, o)| format!("{p}={o}"))
            .collect::<Vec<_>>()
            .join(",")
    }

    fn finished(&self) -> bool {
        self.done.len() == self.ends.len()
    }
}

/// A replay cursor (`0=42,1=7`): each partition's next offset, each partition once.
fn parse_cursor(text: &str) -> Result<BTreeMap<u32, u64>, SourceError> {
    let bad = |part: &str, why: &str| {
        SourceError::Permanent(format!(
            "replay cursor {text:?} isn't a Kafka one: {part:?} {why}"
        ))
    };
    let mut out = BTreeMap::new();
    for part in text.split(',').filter(|s| !s.is_empty()) {
        let not = || bad(part, "isn't <partition>=<next offset>");
        let (p, o) = part.split_once('=').ok_or_else(not)?;
        let (p, o) = (
            p.parse::<u32>().map_err(|_| not())?,
            o.parse::<u64>().map_err(|_| not())?,
        );
        if out.insert(p, o).is_some() {
            return Err(bad(part, "names its partition again"));
        }
    }
    Ok(out)
}

pub(crate) struct KafkaStream {
    /// Dropped on the blocking pool, at `close` or when the stream is dropped.
    consumer: Detached<StreamConsumer<StatsContext>>,
    control: Control,
    decoder: Arc<dyn Decoder>,
    /// The tables read, by topic: streamed, or replaying.
    schemas: BTreeMap<String, TableSchema>,
    /// The topics whose changes the stream delivers live now.
    streamed: BTreeSet<String>,
    replays: BTreeMap<String, Replaying>,
    assigned: BTreeMap<String, BTreeSet<u32>>,
    position: KafkaOffsets,
    pending: VecDeque<StreamItem>,
    xid: u64,
    heartbeat: tokio::time::Interval,
    replay_poll: tokio::time::Interval,
    live: Arc<Mutex<Live>>,
    progress: Arc<Mutex<Progress>>,
}

impl KafkaStream {
    pub(crate) fn open(s: StreamSetup) -> Result<Self, SourceError> {
        // Wrapped at once, so an error below drops it on the blocking pool too.
        let consumer: Detached<StreamConsumer<StatsContext>> = Detached::new(
            s.config
                .create_with_context(StatsContext(s.stats))
                .map_err(|e| SourceError::Permanent(format!("the Kafka consumer: {e}")))?,
        );
        let mut tpl = TopicPartitionList::new();
        let mut assigned: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
        let mut position = s.from.clone();
        let mut schemas = BTreeMap::new();
        let mut streamed = BTreeSet::new();
        let add = |tpl: &mut TopicPartitionList, topic: &str, p: u32, at: u64| {
            tpl.add_partition_offset(topic, p as i32, Offset::Offset(at as i64))
                .map_err(|e| classify(&e, "assign"))
        };
        // A table streamed after its replay comes in `live_tables` too (the session's call): its
        // replay assigns its partitions, once, and streams it after its last chunk.
        let replayed: BTreeSet<String> = s
            .replays
            .iter()
            .map(|r| s.template.topic(r.schema.table()))
            .collect();
        for schema in &s.live_tables {
            let topic = s.template.topic(schema.table());
            if replayed.contains(&topic) {
                continue;
            }
            for p in s.partitions.get(&topic).into_iter().flatten() {
                add(&mut tpl, &topic, *p, s.from.next(&topic, *p))?;
                assigned.entry(topic.clone()).or_default().insert(*p);
            }
            streamed.insert(topic.clone());
            schemas.insert(topic, schema.clone());
        }
        let mut replays = BTreeMap::new();
        for r in &s.replays {
            let topic = s.template.topic(r.schema.table());
            let cursor = r.after.as_deref().map(parse_cursor).transpose()?;
            let opened_at = s.from.topic(&topic).is_some();
            let mut rep = Replaying {
                schema: r.schema.clone(),
                then_stream: r.then_stream,
                limit: r.limit.max(1),
                ends: BTreeMap::new(),
                next: BTreeMap::new(),
                done: BTreeSet::new(),
                events: Vec::new(),
                held: Vec::new(),
            };
            for p in s.partitions.get(&topic).into_iter().flatten() {
                let (low, end_now) = s
                    .marks
                    .get(&(topic.clone(), *p))
                    .copied()
                    .unwrap_or_default();
                // The replay ends where the stream opens: the checkpoint's offset, or for a
                // table the checkpoint doesn't name, the last stable offset now.
                let end = if opened_at {
                    s.from.next(&topic, *p)
                } else {
                    end_now
                };
                let start = cursor
                    .as_ref()
                    .and_then(|c| c.get(p).copied())
                    .unwrap_or(0)
                    .max(low);
                rep.ends.insert(*p, end);
                rep.next.insert(*p, start);
                if start >= end {
                    rep.done.insert(*p);
                }
                if !opened_at {
                    position.set(
                        &topic,
                        *p,
                        PartitionOffset {
                            next: end,
                            fingerprint: None,
                        },
                    );
                }
                add(&mut tpl, &topic, *p, start)?;
                assigned.entry(topic.clone()).or_default().insert(*p);
            }
            schemas.insert(topic.clone(), r.schema.clone());
            replays.insert(topic, rep);
        }
        consumer.assign(&tpl).map_err(|e| classify(&e, "assign"))?;
        // Pause what a replay already finished, so it waits for the table's last chunk.
        for (topic, rep) in &replays {
            pause(&consumer, topic, &rep.done)?;
        }
        let mut pending = VecDeque::new();
        if position != s.from {
            // The frontier names every table at once, so a table the checkpoint didn't name
            // isn't taken for new at the next start.
            pending.push_back(StreamItem::KeepAlive(SourcePosition::Kafka(
                position.clone(),
            )));
        }
        let mut heartbeat = tokio::time::interval(s.heartbeat);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut replay_poll = tokio::time::interval(REPLAY_POLL);
        replay_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        s.progress.lock().expect("progress").position = Some(position.clone());
        let mut stream = Self {
            consumer,
            control: s.control,
            decoder: s.decoder,
            schemas,
            streamed,
            replays,
            assigned,
            position,
            pending,
            xid: 0,
            heartbeat,
            replay_poll,
            live: s.live,
            progress: s.progress,
        };
        stream.end_finished()?;
        Ok(stream)
    }

    fn next_xid(&mut self) -> u64 {
        self.xid += 1;
        self.xid
    }

    /// A live message's transaction: its change, a skip, or its table's halt.
    fn emit(&mut self, topic: &str, h: Held) {
        let Some(table) = self.schemas.get(topic).map(|s| s.table().clone()) else {
            return;
        };
        let at = PartitionOffset::after(h.offset, h.timestamp_ms);
        self.position.set(topic, h.partition, at);
        if let Ok(mut progress) = self.progress.lock() {
            progress.position = Some(self.position.clone());
        }
        let mut one = KafkaOffsets::new();
        one.set(topic, h.partition, at);
        let txn = SourcePosition::Kafka(one);
        let seq = SourceSeq::Kafka {
            partition: h.partition,
            offset: h.offset,
        };
        let ts = |c: Option<i64>| c.or(h.timestamp_ms.map(|m| m * 1000)).unwrap_or(0);
        let (body, commit_ts) = match h.decoded {
            Ok(Decoded::Skip) => {
                self.pending
                    .push_back(StreamItem::KeepAlive(SourcePosition::Kafka(
                        self.position.clone(),
                    )));
                return;
            }
            Ok(Decoded::Change {
                op,
                before,
                after,
                commit_ts_micros,
            }) => {
                let commit_ts = ts(commit_ts_micros);
                (
                    StreamItem::Change(CdcEvent {
                        op,
                        table,
                        before,
                        after,
                        source_pos: txn.clone(),
                        change_seq: seq,
                        xid: 0,
                        commit_ts_micros: commit_ts,
                    }),
                    commit_ts,
                )
            }
            Err(reason) => (StreamItem::TableHalt { table, seq, reason }, ts(None)),
        };
        let xid = self.next_xid();
        let body = match body {
            StreamItem::Change(mut e) => {
                e.xid = xid;
                StreamItem::Change(e)
            }
            other => other,
        };
        self.pending.push_back(StreamItem::Begin {
            xid,
            commit_ts_micros: commit_ts,
            txn,
        });
        self.pending.push_back(body);
        self.pending
            .push_back(StreamItem::Commit(TransactionBoundary {
                xid,
                commit_pos: SourcePosition::Kafka(self.position.clone()),
                commit_ts_micros: commit_ts,
                commit_seq: Some(seq),
            }));
    }

    /// A message of a replaying table: before its partition's end it is replayed, after it held.
    fn replayed(&mut self, topic: &str, h: Held) -> Result<(), SourceError> {
        let rep = self.replays.get_mut(topic).expect("a replaying topic");
        let end = rep.ends.get(&h.partition).copied().unwrap_or(0);
        if h.offset >= end || rep.done.contains(&h.partition) {
            if rep.then_stream {
                rep.held.push(h);
            }
            return Ok(());
        }
        rep.next.insert(h.partition, h.offset + 1);
        match h.decoded {
            Ok(Decoded::Change {
                op,
                before,
                after,
                commit_ts_micros,
            }) => {
                let mut one = KafkaOffsets::new();
                one.set(
                    topic,
                    h.partition,
                    PartitionOffset::after(h.offset, h.timestamp_ms),
                );
                rep.events.push(CdcEvent {
                    op,
                    table: rep.schema.table().clone(),
                    before,
                    after,
                    source_pos: SourcePosition::Kafka(one),
                    change_seq: SourceSeq::Kafka {
                        partition: h.partition,
                        offset: h.offset,
                    },
                    xid: 0,
                    commit_ts_micros: commit_ts_micros
                        .or(h.timestamp_ms.map(|m| m * 1000))
                        .unwrap_or(0),
                });
            }
            Ok(Decoded::Skip) => {}
            Err(reason) => {
                // The table halts; the session drops its later chunks.
                let table = rep.schema.table().clone();
                let xid = self.next_xid();
                let position = SourcePosition::Kafka(self.position.clone());
                self.pending.push_back(StreamItem::Begin {
                    xid,
                    commit_ts_micros: 0,
                    txn: position.clone(),
                });
                self.pending.push_back(StreamItem::TableHalt {
                    table,
                    seq: SourceSeq::Kafka {
                        partition: h.partition,
                        offset: h.offset,
                    },
                    reason,
                });
                self.pending
                    .push_back(StreamItem::Commit(TransactionBoundary {
                        xid,
                        commit_pos: position,
                        commit_ts_micros: 0,
                        commit_seq: None,
                    }));
                return Ok(());
            }
        }
        if h.offset + 1 >= end {
            rep.done.insert(h.partition);
            pause(&self.consumer, topic, &BTreeSet::from([h.partition]))?;
        }
        if rep.events.len() >= rep.limit {
            let chunk = ReplayChunk {
                table: rep.schema.table().clone(),
                events: std::mem::take(&mut rep.events),
                next: Some(rep.cursor()),
            };
            self.pending.push_back(StreamItem::Replay(chunk));
        }
        Ok(())
    }

    /// Marks done the replaying partitions whose position reached their end (only transaction
    /// markers were left). On the replay's tick only: `position()` is a round trip to
    /// librdkafka's thread, too dear for every message.
    fn poll_positions(&mut self) -> Result<(), SourceError> {
        if self.replays.is_empty() {
            return Ok(());
        }
        let positions = self
            .consumer
            .position()
            .map_err(|e| classify(&e, "read the positions"))?;
        for e in positions.elements() {
            let (topic, Ok(p)) = (e.topic(), u32::try_from(e.partition())) else {
                continue;
            };
            let Some(rep) = self.replays.get_mut(topic) else {
                continue;
            };
            if let (Offset::Offset(at), Some(end)) = (e.offset(), rep.ends.get(&p).copied())
                && u64::try_from(at).unwrap_or(0) >= end
                && rep.done.insert(p)
            {
                rep.next.insert(p, end);
                pause(&self.consumer, topic, &BTreeSet::from([p]))?;
            }
        }
        Ok(())
    }

    /// Ends each finished replay: its last events, its empty last chunk, then its held messages
    /// and its partitions streamed, or for a table that isn't streamed after its replay,
    /// unassigned.
    fn end_finished(&mut self) -> Result<(), SourceError> {
        let finished: Vec<String> = self
            .replays
            .iter()
            .filter(|(_, r)| r.finished())
            .map(|(t, _)| t.clone())
            .collect();
        for topic in finished {
            let mut rep = self.replays.remove(&topic).expect("listed");
            let table = rep.schema.table().clone();
            if !rep.events.is_empty() {
                let next = Some(rep.cursor());
                self.pending.push_back(StreamItem::Replay(ReplayChunk {
                    table: table.clone(),
                    events: std::mem::take(&mut rep.events),
                    next,
                }));
            }
            self.pending.push_back(StreamItem::Replay(ReplayChunk {
                table,
                events: vec![],
                next: None,
            }));
            let partitions: BTreeSet<u32> = rep.ends.keys().copied().collect();
            if rep.then_stream {
                self.streamed.insert(topic.clone());
                for h in std::mem::take(&mut rep.held) {
                    self.emit(&topic, h);
                }
                resume(&self.consumer, &topic, &partitions)?;
            } else {
                self.schemas.remove(&topic);
                self.assigned.remove(&topic);
                let mut tpl = TopicPartitionList::new();
                for p in &partitions {
                    tpl.add_partition(&topic, *p as i32);
                }
                self.consumer
                    .incremental_unassign(&tpl)
                    .map_err(|e| classify(&e, "unassign"))?;
            }
        }
        Ok(())
    }

    /// The partitions added to the stream's topics since it opened, each assigned from its start
    /// (a manually assigned consumer is told of none, K8d).
    async fn discover(&mut self) -> Result<(), SourceError> {
        let topics = self.control.topics(None).await?;
        let mut tpl = TopicPartitionList::new();
        for (topic, have) in &mut self.assigned {
            for p in topics.get(topic).into_iter().flatten() {
                if have.insert(*p) {
                    let at = self.position.next(topic, *p);
                    tpl.add_partition_offset(topic, *p as i32, Offset::Offset(at as i64))
                        .map_err(|e| classify(&e, "assign"))?;
                    if let Some(rep) = self.replays.get_mut(topic) {
                        // Added after the replay's end: all of it is live, held until the last
                        // chunk.
                        rep.ends.insert(*p, 0);
                        rep.next.insert(*p, 0);
                        rep.done.insert(*p);
                    }
                }
            }
        }
        if tpl.count() > 0 {
            tracing::info!("assigning partitions added since the stream opened: {tpl:?}");
            self.consumer
                .incremental_assign(&tpl)
                .map_err(|e| classify(&e, "assign"))?;
        }
        Ok(())
    }
}

fn pause(
    c: &StreamConsumer<StatsContext>,
    topic: &str,
    partitions: &BTreeSet<u32>,
) -> Result<(), SourceError> {
    if partitions.is_empty() {
        return Ok(());
    }
    let mut tpl = TopicPartitionList::new();
    for p in partitions {
        tpl.add_partition(topic, *p as i32);
    }
    c.pause(&tpl).map_err(|e| classify(&e, "pause"))
}

fn resume(
    c: &StreamConsumer<StatsContext>,
    topic: &str,
    partitions: &BTreeSet<u32>,
) -> Result<(), SourceError> {
    if partitions.is_empty() {
        return Ok(());
    }
    let mut tpl = TopicPartitionList::new();
    for p in partitions {
        tpl.add_partition(topic, *p as i32);
    }
    c.resume(&tpl).map_err(|e| classify(&e, "resume"))
}

#[async_trait]
impl ChangeStream for KafkaStream {
    async fn next(&mut self) -> Result<StreamItem, SourceError> {
        loop {
            if let Some(item) = self.pending.pop_front() {
                return Ok(item);
            }
            // The ticks first: each is ready once per interval, so a steady flow of messages
            // can't starve the partition discovery or a replay's end.
            tokio::select! {
                biased;
                _ = self.replay_poll.tick(), if !self.replays.is_empty() => {
                    self.poll_positions()?;
                    self.end_finished()?;
                }
                _ = self.heartbeat.tick() => {
                    self.discover().await?;
                }
                m = self.consumer.recv() => {
                    match m {
                        Ok(m) => {
                            let m = m.detach();
                            self.message_owned(&m)?;
                        }
                        Err(e) if recovers(&e) => {
                            tracing::warn!("reading the stream: {e}: librdkafka retries");
                        }
                        Err(e) => return Err(classify(&e, "read the stream")),
                    }
                }
            }
        }
    }

    async fn acknowledge(&mut self, durable: &SourcePosition) -> Result<(), SourceError> {
        let commit = self
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .commit_offsets;
        let (true, SourcePosition::Kafka(at)) = (commit, durable) else {
            return Ok(());
        };
        let mut tpl = TopicPartitionList::new();
        for (topic, p, o) in at.iter() {
            if self.assigned.get(topic).is_some_and(|ps| ps.contains(&p)) {
                tpl.add_partition_offset(topic, p as i32, Offset::Offset(o.next as i64))
                    .map_err(|e| classify(&e, "commit"))?;
            }
        }
        if tpl.count() > 0
            && let Err(e) = self.consumer.commit(&tpl, CommitMode::Async)
        {
            // For lag tools only: the pipeline's state holds the position it resumes from.
            tracing::warn!("committing the offsets to the consumer group failed: {e}");
        }
        Ok(())
    }

    async fn close(self: Box<Self>) -> Result<(), SourceError> {
        if let Ok(mut progress) = self.progress.lock() {
            progress.position = None;
        }
        self.consumer.close().await;
        Ok(())
    }
}

impl KafkaStream {
    fn message_owned(&mut self, m: &rdkafka::message::OwnedMessage) -> Result<(), SourceError> {
        let topic = m.topic().to_owned();
        let (Ok(partition), Ok(offset)) = (u32::try_from(m.partition()), u64::try_from(m.offset()))
        else {
            return Ok(());
        };
        let Some(schema) = self.schemas.get(&topic) else {
            return Ok(());
        };
        let raw = RawMessage {
            topic: &topic,
            partition,
            offset,
            timestamp_ms: m.timestamp().to_millis(),
            key: m.key(),
            value: m.payload(),
        };
        let held = Held {
            partition,
            offset,
            timestamp_ms: raw.timestamp_ms,
            decoded: self.decoder.decode(schema, &raw),
        };
        if self.replays.contains_key(&topic) {
            self.replayed(&topic, held)?;
            self.end_finished()
        } else if self.streamed.contains(&topic) {
            self.emit(&topic, held);
            Ok(())
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use data_avalanche_core::SourceError;

    use super::parse_cursor;

    /// A replay cursor is each partition's next offset, each partition once; a bad one names the
    /// part it can't read.
    #[test]
    fn a_replay_cursor_names_each_partition_once() {
        assert_eq!(parse_cursor("").unwrap(), BTreeMap::new());
        assert_eq!(
            parse_cursor("0=2,1=3").unwrap(),
            BTreeMap::from([(0, 2), (1, 3)])
        );
        for (text, part) in [
            ("x", "x"),
            ("0=", "0="),
            ("-1=2", "-1=2"),
            ("0=1,0=2", "0=2"),
        ] {
            match parse_cursor(text) {
                Err(SourceError::Permanent(m)) => assert!(
                    m.contains(&format!("{text:?}")) && m.contains(&format!("{part:?}")),
                    "{text}: {m}"
                ),
                other => panic!("{text}: {other:?}"),
            }
        }
    }
}
