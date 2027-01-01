//! [`KafkaStream`]: the change stream of a Kafka source.
//!
//! Each message is one transaction: `Begin` (its identity the offset after it in its partition),
//! its change, then `Commit` at the stream's whole position. A message whose writer's columns
//! the table's don't hold has a schema signal before its change (D-M21c.6), of its columns and the
//! table's non-identifier ones it lacks (S-M21d.3), so the table's columns only grow.
//!
//! A replayed table's topic is read from its start (or after its cursor) up to the position the
//! stream opened at, in [`ReplayChunk`]s between transactions (D-M21b.12), each row read into the
//! table's schema as it resolved (D-M21c.7). That end is the checkpoint's offset, or for a topic
//! the checkpoint doesn't name or a table not streamed after its replay (a dump, a job's copy),
//! the last stable offset at open. A table streamed after its replay whose topic the checkpoint
//! doesn't name enters the position at its end, with a `KeepAlive` at open, and one whose cursor
//! is past that end (a job's copy the config took) at its cursor. A table not streamed
//! after it enters the position, or moves in it (never back), only when its replay ends, with a
//! `KeepAlive` after the last chunk: a copy cut short or halted here leaves the position as it
//! was. (Where retention passed the offset of a table a job brings back, `prepare` has moved the
//! checkpoint to the partition's end, S-M21j.5.) A partition that reaches its end is paused, and
//! its later messages are held (a dump drops them), until the table's last chunk. Every 200 ms
//! the stream compares each replaying partition's position with its end, so a tail of transaction
//! markers alone finishes. Then a streamed table emits its held messages and resumes its
//! partitions, and a dump unassigns them. Offsets compare per partition, so the other tables
//! stream on meanwhile (the contract of `SourceConnector::open_replaying`).
//!
//! A streamed table's topic the checkpoint doesn't name starts at its oldest message (D-M21j.5),
//! and the position names each of its partitions from the open, with a `KeepAlive`.
//!
//! At each heartbeat the stream looks for partitions added to its topics, and moves a streamed
//! partition's position past the transaction markers its consumer read past (a `KeepAlive`), so
//! the position reaches the log's end, as the source's current position reads it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_core::position::{KafkaOffsets, PartitionOffset};
use data_avalanche_core::{
    CdcEvent, ChangeStream, ColumnSchema, ColumnValue, ColumnValueType, HaltReason, Replay,
    ReplayChunk, Row, SchemaHint, SourceError, SourcePosition, SourceSeq, StreamItem, TableRef,
    TableSchema, TransactionBoundary,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::OwnedMessage;
use rdkafka::{Message, Offset, TopicPartitionList};

use crate::connector::{Live, Progress};
use crate::consumer::{Control, Detached, Stats, StatsContext, classify, is_lost, lost, recovers};
use crate::decode::{DecodeFailure, Decoded, Decoder, RawMessage, Reading};
use crate::template::TopicTemplate;

/// How often a replay looks at its partitions' positions: past a partition's last message there
/// can be only transaction markers, which the consumer reads without returning (probe K8a).
pub(crate) const REPLAY_POLL: Duration = Duration::from_millis(200);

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
    /// [`REPLAY_POLL`], but for a test.
    pub replay_poll: Duration,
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
    decoded: Result<Reading, HaltReason>,
}

/// One table's replay.
struct Replaying {
    schema: TableSchema,
    then_stream: bool,
    limit: usize,
    /// The table halted in this replay: its copy isn't whole.
    halted: bool,
    /// Each partition's end: its replay is done once it reads up to it.
    ends: BTreeMap<u32, u64>,
    /// Each partition's next offset to replay.
    next: BTreeMap<u32, u64>,
    done: BTreeSet<u32>,
    events: Vec<CdcEvent>,
    /// Messages past a partition's end, emitted after the last chunk.
    held: Vec<Held>,
    /// Each partition's last message replayed in this stream: `(offset, timestamp)`.
    last: BTreeMap<u32, (u64, Option<i64>)>,
    /// A partition's replay ended on its last message, whose timestamp the position took as
    /// its fingerprint: a `KeepAlive` after the last chunk carries it.
    fingerprinted: bool,
    /// The replay's last message with a writer's schema, the newest by timestamp across the
    /// partitions: a column of its that `schema` lacks was added after the table resolved
    /// (D-M21c.7).
    last_writer: Option<Writer>,
}

/// A replayed message's writer columns, with its timestamp and place.
struct Writer {
    timestamp_ms: Option<i64>,
    seq: SourceSeq,
    columns: Arc<[ColumnSchema]>,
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

    /// Whether a message is past what this replay reads of its partition.
    fn past(&self, partition: u32, offset: u64) -> bool {
        offset >= self.ends.get(&partition).copied().unwrap_or(0) || self.done.contains(&partition)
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
    /// The writer columns last compared with the table's, by topic, and what they were found: a
    /// registry message's columns are shared per schema id, so the same `Arc` again needs no
    /// comparison.
    compared: BTreeMap<String, (Arc<[ColumnSchema]>, Fit)>,
    /// A message received and not decoded yet (D-M21c.9): kept until its decode returns, so a
    /// `next` cancelled while the decoder waits (for the registry) leaves it for the next call.
    undecoded: Option<OwnedMessage>,
    /// The topics whose message the decoder halted, and why: their later messages carry the same
    /// halt without asking it. A halted table's changes are dropped, and one the registry refuses
    /// would else cost a request per message, and a registry that fails one of them would end the
    /// stream for every table. Only a new stream brings a halted table back, so it starts empty.
    refused: BTreeMap<String, HaltReason>,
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
        // replay assigns its partitions, once, and streams it after its last chunk. A dump's
        // table given here too is skipped as well, and unassigned at the dump's end: the session
        // never gives one.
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
            // A topic the checkpoint doesn't name is new to the pipeline: read from its oldest
            // message, which retention may have moved past offset 0 (D-M21j.5). A partition
            // missing from one it names stays at 0: what expired there is a loss, reported.
            let new = s.from.topic(&topic).is_none();
            for p in s.partitions.get(&topic).into_iter().flatten() {
                let low = s.marks.get(&(topic.clone(), *p)).map_or(0, |(low, _)| *low);
                // The position names every partition of it from the open, one at 0 too: a
                // `KeepAlive` carries that, so what arrives and expires unread is a loss at the
                // next start, not a topic new again.
                if new {
                    position.set(
                        &topic,
                        *p,
                        PartitionOffset {
                            next: low,
                            fingerprint: None,
                        },
                    );
                }
                add(&mut tpl, &topic, *p, position.next(&topic, *p))?;
                assigned.entry(topic.clone()).or_default().insert(*p);
            }
            streamed.insert(topic.clone());
            schemas.insert(topic, schema.clone());
        }
        let mut replays = BTreeMap::new();
        for r in &s.replays {
            let topic = s.template.topic(r.schema.table());
            let cursor = r.after.as_deref().map(parse_cursor).transpose()?;
            // A table that isn't streamed after its replay (a dump, a job's copy) is copied whole:
            // the offsets a checkpoint names it at are where its last copy ended (DA-SRC-49).
            let opened_at = r.then_stream && s.from.topic(&topic).is_some();
            let mut rep = Replaying {
                schema: r.schema.clone(),
                then_stream: r.then_stream,
                limit: r.limit.max(1),
                halted: false,
                ends: BTreeMap::new(),
                next: BTreeMap::new(),
                done: BTreeSet::new(),
                events: Vec::new(),
                held: Vec::new(),
                last: BTreeMap::new(),
                fingerprinted: false,
                last_writer: None,
            };
            for p in s.partitions.get(&topic).into_iter().flatten() {
                let (low, end_now) = s
                    .marks
                    .get(&(topic.clone(), *p))
                    .copied()
                    .unwrap_or_default();
                // The replay ends where the stream opens: the checkpoint's offset, or for a
                // table the checkpoint doesn't name or one that isn't streamed, the last stable
                // offset now.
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
                // A table that isn't streamed after its replay enters the position when its copy
                // ends (`copied_to`).
                if !opened_at && r.then_stream {
                    position.set(
                        &topic,
                        *p,
                        PartitionOffset {
                            next: end,
                            fingerprint: None,
                        },
                    );
                }
                // A replay taken up past its end (the config took a table a job was copying) has
                // its live reads start at the cursor, so the position takes it: it is durable,
                // and a reopen reads nothing before it again.
                if let Some(&at) = cursor.as_ref().and_then(|c| c.get(p))
                    && r.then_stream
                    && at > end
                {
                    position.set(
                        &topic,
                        *p,
                        PartitionOffset {
                            next: at,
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
            // A table streamed that the checkpoint didn't name is named at once, so it isn't
            // taken for new at the next start (a copy's enters when it ends); a cursor taken
            // above goes with it.
            pending.push_back(StreamItem::KeepAlive(SourcePosition::Kafka(
                position.clone(),
            )));
        }
        let mut heartbeat = tokio::time::interval(s.heartbeat);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut replay_poll = tokio::time::interval(s.replay_poll);
        replay_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        s.progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .position = Some(position.clone());
        let mut stream = Self {
            consumer,
            control: s.control,
            decoder: s.decoder,
            schemas,
            compared: BTreeMap::new(),
            undecoded: None,
            refused: BTreeMap::new(),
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

    /// Sets a partition's place in the position, and in the detail's copy of it.
    fn place(&mut self, topic: &str, partition: u32, at: PartitionOffset) {
        self.position.set(topic, partition, at);
        self.progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .position
            .get_or_insert_with(KafkaOffsets::new)
            .set(topic, partition, at);
    }

    /// A live message's transaction: its change, its table's truncate, a skip, or its table's
    /// halt. A message of a writer the table's columns hold is read into them (DA-SRC-44). One of
    /// any other writer is preceded, in its transaction, by a schema signal of its columns and the
    /// table's non-identifier ones it lacks ([`signalled`], S-M21d.3), and it and the stream read
    /// on with them (D-M21c.6); a schema that can't be replicated halts the table in place of the
    /// message.
    fn emit(&mut self, topic: &str, h: Held) {
        let Some(table) = self.schemas.get(topic).map(|s| s.table().clone()) else {
            return;
        };
        let at = PartitionOffset::after(h.offset, h.timestamp_ms);
        self.place(topic, h.partition, at);
        let mut one = KafkaOffsets::new();
        one.set(topic, h.partition, at);
        let txn = SourcePosition::Kafka(one);
        let seq = SourceSeq::Kafka {
            partition: h.partition,
            offset: h.offset,
        };
        let ts = |c: Option<i64>| c.or(h.timestamp_ms.map(micros)).unwrap_or(0);
        // A change's or a truncate's writer columns are compared; a skip's change no schema, as
        // a skip sends no signal. A writer the table's schema holds is read into it (DA-SRC-44).
        let mut signal = None;
        let decoded = match h.decoded {
            Ok(Reading {
                decoded: decoded @ (Decoded::Change { .. } | Decoded::Truncate { .. }),
                columns: Some(columns),
            }) => match self.writer_changed(topic, &table, &columns) {
                Ok(Fit::Same) => Ok(decoded),
                Ok(Fit::Held) => self.read_into(topic, decoded),
                Ok(Fit::Changed { hint, then }) => {
                    signal = Some(StreamItem::SchemaSignal {
                        table: table.clone(),
                        seq,
                        hint,
                    });
                    match *then {
                        Fit::Held => self.read_into(topic, decoded),
                        _ => Ok(decoded),
                    }
                }
                Err(reason) => Err(reason),
            },
            Ok(Reading { decoded, .. }) => Ok(decoded),
            Err(reason) => Err(reason),
        };
        let (body, commit_ts) = match decoded {
            Ok(Decoded::Truncate { commit_ts_micros }) => (
                StreamItem::Truncate {
                    tables: vec![table],
                    seq,
                },
                ts(commit_ts_micros),
            ),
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
        self.pending.extend(signal);
        self.pending.push_back(body);
        self.pending
            .push_back(StreamItem::Commit(TransactionBoundary {
                xid,
                commit_pos: SourcePosition::Kafka(self.position.clone()),
                commit_ts_micros: commit_ts,
                commit_seq: Some(seq),
            }));
    }

    /// How `columns`, a live message's writer's, fit the columns the stream reads `table` with:
    /// the same; held by them ([`holds`], DA-SRC-44: an older writer's, read late from another
    /// partition), its rows read into them; or changed: the hint of the schema signal, the
    /// writer's columns and the table's non-identifier ones it lacks ([`signalled`], S-M21d.3),
    /// that the stream then reads on with, and how the writer fits them (the same, or held when
    /// they keep a column it lacks or a type they widen). A schema `TableSchema::new` refuses (an
    /// identifier column dropped, say) is the table's halt.
    fn writer_changed(
        &mut self,
        topic: &str,
        table: &TableRef,
        columns: &Arc<[ColumnSchema]>,
    ) -> Result<Fit, HaltReason> {
        let Some(current) = self.schemas.get(topic) else {
            return Ok(Fit::Same);
        };
        if let Some((c, fit)) = self.compared.get(topic)
            && Arc::ptr_eq(c, columns)
        {
            return Ok(fit.clone());
        }
        let fit = if same_columns(current.columns(), columns) {
            Fit::Same
        } else if holds(current.columns(), current.identifier(), columns) {
            Fit::Held
        } else {
            let new = TableSchema::new(
                table.clone(),
                signalled(current, columns),
                current.identifier().to_vec(),
            )?;
            let then = if same_columns(new.columns(), columns) {
                Fit::Same
            } else {
                Fit::Held
            };
            let hint = SchemaHint::Columns(new.columns().to_vec());
            self.schemas.insert(topic.to_owned(), new);
            self.compared
                .insert(topic.to_owned(), (Arc::clone(columns), then.clone()));
            return Ok(Fit::Changed {
                hint,
                then: Box::new(then),
            });
        };
        self.compared
            .insert(topic.to_owned(), (Arc::clone(columns), fit.clone()));
        Ok(fit)
    }

    /// A held writer's change in the columns `topic`'s table is read with ([`project`]); a
    /// truncate as it is.
    fn read_into(&self, topic: &str, decoded: Decoded) -> Result<Decoded, HaltReason> {
        let schema = self.schemas.get(topic).expect("a compared topic");
        match decoded {
            Decoded::Change {
                op,
                before,
                after,
                commit_ts_micros,
            } => Ok(Decoded::Change {
                op,
                before: before.map(|b| project(schema, b)).transpose()?,
                after: after.map(|a| project(schema, a)).transpose()?,
                commit_ts_micros,
            }),
            other => Ok(other),
        }
    }

    /// A message of a replaying table: before its partition's end it is replayed, after it held.
    /// A replayed row is read into the table's schema as it resolved (D-M21c.7, [`project`]).
    fn replayed(&mut self, topic: &str, h: Held) -> Result<(), SourceError> {
        let rep = self.replays.get_mut(topic).expect("a replaying topic");
        let end = rep.ends.get(&h.partition).copied().unwrap_or(0);
        if rep.past(h.partition, h.offset) {
            if rep.then_stream {
                rep.held.push(h);
            }
            return Ok(());
        }
        rep.next.insert(h.partition, h.offset + 1);
        rep.last.insert(h.partition, (h.offset, h.timestamp_ms));
        // The replay's last message is the one before the position: a streamed table's position
        // without a fingerprint takes its timestamp, which the next start checks (R12).
        let fingerprint = (rep.then_stream
            && h.offset + 1 == end
            && h.timestamp_ms.is_some()
            && self
                .position
                .get(topic, h.partition)
                .is_some_and(|at| at.next == end && at.fingerprint.is_none()))
        .then(|| PartitionOffset::after(h.offset, h.timestamp_ms));
        if let Some(at) = fingerprint {
            rep.fingerprinted = true;
            self.place(topic, h.partition, at);
        }
        let rep = self.replays.get_mut(topic).expect("a replaying topic");
        let seq = SourceSeq::Kafka {
            partition: h.partition,
            offset: h.offset,
        };
        let decoded = match h.decoded {
            Ok(Reading { decoded, columns }) => {
                // A change's or a truncate's writer columns, as the live path compares them.
                if let Some(columns) = columns
                    && matches!(decoded, Decoded::Change { .. } | Decoded::Truncate { .. })
                    && rep
                        .last_writer
                        .as_ref()
                        .is_none_or(|w| h.timestamp_ms >= w.timestamp_ms)
                {
                    rep.last_writer = Some(Writer {
                        timestamp_ms: h.timestamp_ms,
                        seq,
                        columns,
                    });
                }
                match decoded {
                    Decoded::Change {
                        op,
                        before,
                        after,
                        commit_ts_micros,
                    } => match (
                        before.map(|b| project(&rep.schema, b)).transpose(),
                        after.map(|a| project(&rep.schema, a)).transpose(),
                    ) {
                        (Ok(before), Ok(after)) => Ok(Decoded::Change {
                            op,
                            before,
                            after,
                            commit_ts_micros,
                        }),
                        (Err(reason), _) | (_, Err(reason)) => Err(reason),
                    },
                    other => Ok(other),
                }
            }
            Err(reason) => Err(reason),
        };
        let halt = match decoded {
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
                    change_seq: seq,
                    xid: 0,
                    commit_ts_micros: commit_ts_micros.or(h.timestamp_ms.map(micros)).unwrap_or(0),
                });
                None
            }
            Ok(Decoded::Skip) => None,
            // A replay's chunks carry rows only: a truncate can't be applied inside one, so the
            // table halts (D-M21c.8).
            Ok(Decoded::Truncate { .. }) => Some(HaltReason::NotReplicable {
                reason: format!(
                    "its topic holds a truncate (partition {}, offset {}), which a replay can't apply; the table can be replayed once the topic's retention has passed it",
                    h.partition, h.offset
                ),
            }),
            Err(reason) => Some(reason),
        };
        if let Some(reason) = halt {
            // The table halts; the session drops its later chunks.
            rep.halted = true;
            let table = rep.schema.table().clone();
            self.halt_table(table, seq, reason, h.timestamp_ms);
            return Ok(());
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

    /// `table` halts at `seq`, in a transaction of its own at the stream's position.
    fn halt_table(
        &mut self,
        table: TableRef,
        seq: SourceSeq,
        reason: HaltReason,
        timestamp_ms: Option<i64>,
    ) {
        let xid = self.next_xid();
        let position = SourcePosition::Kafka(self.position.clone());
        let commit_ts = timestamp_ms.map_or(0, micros);
        self.pending.push_back(StreamItem::Begin {
            xid,
            commit_ts_micros: commit_ts,
            txn: position.clone(),
        });
        self.pending
            .push_back(StreamItem::TableHalt { table, seq, reason });
        self.pending
            .push_back(StreamItem::Commit(TransactionBoundary {
                xid,
                commit_pos: position,
                commit_ts_micros: commit_ts,
                commit_seq: None,
            }));
    }

    /// Marks done the replaying partitions whose position reached their end (only transaction
    /// markers were left). On the replay's tick only: `position()` is a round trip to
    /// librdkafka's thread, too dear for every message. Every offset from the partition's last
    /// replayed message to the end was passed without a message, so a streamed table's position
    /// without a fingerprint takes that message's timestamp: a start finds the marker before the
    /// position and reads the message before it (R15).
    fn poll_positions(&mut self) -> Result<(), SourceError> {
        if self.replays.is_empty() {
            return Ok(());
        }
        let positions = self
            .consumer
            .position()
            .map_err(|e| classify(&e, "read the positions"))?;
        let mut fingerprints = Vec::new();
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
                if let (true, Some((_, Some(ts)))) = (rep.then_stream, rep.last.get(&p).copied())
                    && self
                        .position
                        .get(topic, p)
                        .is_some_and(|o| o.next == end && o.fingerprint.is_none())
                {
                    rep.fingerprinted = true;
                    fingerprints.push((topic.to_owned(), p, end, ts));
                }
            }
        }
        for (topic, p, next, ts) in fingerprints {
            self.place(
                &topic,
                p,
                PartitionOffset {
                    next,
                    fingerprint: Some(ts),
                },
            );
        }
        Ok(())
    }

    /// Ends each finished replay: its last events, its empty last chunk, then its held messages
    /// and its partitions streamed, or for a table that isn't streamed after its replay,
    /// unassigned. A replay whose last message carries a column the table's schema lacks halts
    /// the table in place of its last chunks: the column was added after the table resolved, so
    /// the replayed rows lack its values (D-M21c.7).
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
            let added = rep.last_writer.as_ref().and_then(|w| {
                w.columns
                    .iter()
                    .find(|c| rep.schema.column(&c.name).is_none())
                    .map(|c| (c.name.clone(), w.seq, w.timestamp_ms))
            });
            let whole = added.is_none() && !rep.halted;
            if let Some((column, seq, timestamp_ms)) = added {
                let reason = HaltReason::SchemaMismatch {
                    column,
                    detail: "the topic's newest messages carry it, and the table's schema resolved before them: a re-snapshot resolves it again".into(),
                };
                self.halt_table(table, seq, reason, timestamp_ms);
            } else {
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
            }
            let partitions: BTreeSet<u32> = rep.ends.keys().copied().collect();
            if rep.then_stream {
                if rep.fingerprinted {
                    self.pending
                        .push_back(StreamItem::KeepAlive(SourcePosition::Kafka(
                            self.position.clone(),
                        )));
                }
                self.streamed.insert(topic.clone());
                for h in std::mem::take(&mut rep.held) {
                    self.emit(&topic, h);
                }
                resume(&self.consumer, &topic, &partitions)?;
            } else {
                if whole {
                    self.copied_to(&topic, &rep.ends);
                }
                // Not read any more: the source's current position leaves it out.
                self.progress
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .tables
                    .remove(&topic);
                self.schemas.remove(&topic);
                self.compared.remove(&topic);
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

    /// A copy of `topic`, a table not streamed after its replay, ended: the position takes its
    /// ends, with a `KeepAlive` when that moved it, and never moves back (a topic made again may
    /// be shorter than the offset the checkpoint names). Only then, so a copy cut short leaves the
    /// table to stream from where its last finished one ended, or, never copied, from its topic's
    /// oldest message.
    fn copied_to(&mut self, topic: &str, ends: &BTreeMap<u32, u64>) {
        let mut moved = false;
        for (&p, &end) in ends {
            if self.position.get(topic, p).is_none_or(|at| at.next < end) {
                let at = PartitionOffset {
                    next: end,
                    fingerprint: None,
                };
                self.place(topic, p, at);
                moved = true;
            }
        }
        if moved {
            self.pending
                .push_back(StreamItem::KeepAlive(SourcePosition::Kafka(
                    self.position.clone(),
                )));
        }
    }

    /// The partitions added to the stream's topics since it opened, each assigned from its start
    /// (a manually assigned consumer is told of none, K8d). Every table's topic is looked at,
    /// one with no partition assigned yet too. A partition added to a replaying topic is all
    /// live: it is paused, its messages held from the start, until the replay's last chunk.
    async fn discover(&mut self) -> Result<(), SourceError> {
        let topics = self.control.topics(None).await?;
        let mut tpl = TopicPartitionList::new();
        let mut paused: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
        for topic in self.schemas.keys() {
            let have = self.assigned.entry(topic.clone()).or_default();
            // A topic the broker can't describe now: its partitions wait for the next tick.
            for p in topics.partitions.get(topic).into_iter().flatten() {
                if have.insert(*p) {
                    let at = self.position.next(topic, *p);
                    tpl.add_partition_offset(topic, *p as i32, Offset::Offset(at as i64))
                        .map_err(|e| classify(&e, "assign"))?;
                    if let Some(rep) = self.replays.get_mut(topic) {
                        rep.ends.insert(*p, 0);
                        rep.next.insert(*p, 0);
                        rep.done.insert(*p);
                        paused.entry(topic.clone()).or_default().insert(*p);
                    }
                }
            }
        }
        if tpl.count() > 0 {
            tracing::info!("assigning partitions added since the stream opened: {tpl:?}");
            self.consumer
                .incremental_assign(&tpl)
                .map_err(|e| classify(&e, "assign"))?;
            for (topic, ps) in &paused {
                pause(&self.consumer, topic, ps)?;
            }
        }
        Ok(())
    }

    /// Moves each streamed partition's position to its consumer's, where the consumer read past
    /// transaction markers (which it doesn't return, K8a): the position then reaches the log's
    /// end (R9). A replaying topic's partitions aren't moved: their replays end at their own
    /// tick. Every message the consumer returned is emitted by then (the stream emits each as it
    /// comes), so nothing past the old place is lost. The fingerprint stays the last message's.
    fn pass_markers(&mut self) -> Result<(), SourceError> {
        if self.streamed.is_empty() {
            return Ok(());
        }
        let positions = self
            .consumer
            .position()
            .map_err(|e| classify(&e, "read the positions"))?;
        let mut moved = false;
        for e in positions.elements() {
            let (topic, Ok(p), Offset::Offset(at)) =
                (e.topic(), u32::try_from(e.partition()), e.offset())
            else {
                continue;
            };
            let at = u64::try_from(at).unwrap_or(0);
            if !self.streamed.contains(topic)
                || self.replays.contains_key(topic)
                || at <= self.position.next(topic, p)
            {
                continue;
            }
            let fingerprint = self.position.get(topic, p).and_then(|o| o.fingerprint);
            let topic = topic.to_owned();
            self.place(
                &topic,
                p,
                PartitionOffset {
                    next: at,
                    fingerprint,
                },
            );
            moved = true;
        }
        if moved {
            self.pending
                .push_back(StreamItem::KeepAlive(SourcePosition::Kafka(
                    self.position.clone(),
                )));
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

/// Whether a writer's columns are the ones the stream reads the table with: each column's name,
/// type and nullability, in order (D-M21c.6).
fn same_columns(known: &[ColumnSchema], writer: &[ColumnSchema]) -> bool {
    known.len() == writer.len()
        && known.iter().zip(writer).all(|(k, w)| {
            k.name == w.name
                && k.value_type == w.value_type
                && k.logical == w.logical
                && k.nullable == w.nullable
        })
}

/// How a live message's writer columns fit the table's ([`KafkaStream::writer_changed`]).
#[derive(Debug, Clone)]
enum Fit {
    Same,
    Held,
    /// A schema signal of `hint`, then the writer's rows read as `then` says (`Same` or `Held`).
    Changed {
        hint: SchemaHint,
        then: Box<Fit>,
    },
}

/// Whether the table's columns `known` hold a writer's `writer` (DA-SRC-44, S-M21d.3): each writer
/// column is one of them by name, of its type or one it widens ([`widens`]), and nullable only
/// where that one is; and each column the writer lacks is none of the table's `identifier`
/// columns, whatever its nullability: any other target column takes a null (S-O).
fn holds(known: &[ColumnSchema], identifier: &[String], writer: &[ColumnSchema]) -> bool {
    writer
        .iter()
        .all(|w| known.iter().any(|k| k.name == w.name && holds_column(k, w)))
        && known
            .iter()
            .filter(|k| !writer.iter().any(|w| w.name == k.name))
            .all(|k| !identifier.contains(&k.name))
}

/// Whether the table's column `k` holds a writer's column `w` of its name: of its type or one it
/// widens, and nullable only where `k` is.
fn holds_column(k: &ColumnSchema, w: &ColumnSchema) -> bool {
    (k.nullable || !w.nullable) && holds_type(k, w)
}

/// Whether the table's column `k` takes `w`'s values: the same type, or one `k`'s widens.
fn holds_type(k: &ColumnSchema, w: &ColumnSchema) -> bool {
    (k.value_type == w.value_type && k.logical == w.logical) || widens(&w.value_type, &k.value_type)
}

/// The columns of the schema signal before a message of a writer `current` doesn't hold
/// (S-M21d.3), so the table's columns only grow:
/// - `current`'s columns in their order: one the writer has stays `current`'s when its type holds
///   the writer's (nullable if either is), else it is the writer's (`augment` then classifies the
///   type change); one the writer lacks is kept, nullable, unless it is an identifier column (left
///   out, so `TableSchema::new` refuses the schema and the table halts);
/// - then the writer's columns `current` lacks, in the writer's order.
fn signalled(current: &TableSchema, writer: &[ColumnSchema]) -> Vec<ColumnSchema> {
    let mut out: Vec<ColumnSchema> = current
        .columns()
        .iter()
        .filter_map(|k| match writer.iter().find(|w| w.name == k.name) {
            Some(w) if holds_type(k, w) => Some(ColumnSchema {
                nullable: k.nullable || w.nullable,
                ..k.clone()
            }),
            Some(w) => Some(w.clone()),
            None if current.identifier().contains(&k.name) => None,
            None => Some(ColumnSchema {
                nullable: true,
                ..k.clone()
            }),
        })
        .collect();
    out.extend(
        writer
            .iter()
            .filter(|w| current.column(&w.name).is_none())
            .cloned(),
    );
    out
}

/// Whether a value of `from` is read into a column of `to` by widening it: a narrower integer, or
/// `float32` into `float64` ([`project`]).
fn widens(from: &ColumnValueType, to: &ColumnValueType) -> bool {
    matches!(
        (from, to),
        (
            ColumnValueType::Int16,
            ColumnValueType::Int32 | ColumnValueType::Int64
        ) | (ColumnValueType::Int32, ColumnValueType::Int64)
            | (ColumnValueType::Float32, ColumnValueType::Float64)
    )
}

/// A replayed `row` in `schema`'s columns, by name (D-M21c.7): a column the row lacks is null,
/// one the schema lacks is left out (an older writer's, dropped since), and a value of a narrower
/// integer or of `float32` is widened; a value another type gives halts the table
/// (`SCHEMA_MISMATCH`).
fn project(schema: &TableSchema, row: Row) -> Result<Row, HaltReason> {
    // A row has few columns: each is found by a scan, and taken out.
    let mut values = row.0;
    schema
        .columns()
        .iter()
        .map(|c| {
            let v = values
                .iter()
                .position(|(name, _)| *name == c.name)
                .map_or(ColumnValue::Null, |i| values.swap_remove(i).1);
            let v = match (v, &c.value_type) {
                (ColumnValue::Int16(i), ColumnValueType::Int32) => ColumnValue::Int32(i.into()),
                (ColumnValue::Int16(i), ColumnValueType::Int64) => ColumnValue::Int64(i.into()),
                (ColumnValue::Int32(i), ColumnValueType::Int64) => ColumnValue::Int64(i.into()),
                (ColumnValue::Float32(f), ColumnValueType::Float64) => {
                    ColumnValue::Float64(f.into())
                }
                (v, t) if v.fits(t) => v,
                (v, t) => {
                    return Err(HaltReason::SchemaMismatch {
                        column: c.name.clone(),
                        detail: format!(
                            "a replayed message holds {v:?}, which the table's {t:?} column can't take"
                        ),
                    });
                }
            };
            Ok((c.name.clone(), v))
        })
        .collect::<Result<_, _>>()
        .map(Row)
}

#[async_trait]
impl ChangeStream for KafkaStream {
    async fn next(&mut self) -> Result<StreamItem, SourceError> {
        loop {
            if let Some(item) = self.pending.pop_front() {
                return Ok(item);
            }
            // A message received and not decoded yet: decoded before anything else, so no tick
            // moves the position past it.
            if self.undecoded.is_some() {
                self.message_owned().await?;
                continue;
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
                    // Synchronous, before the await: a cancelled `next` keeps its keep-alive.
                    self.pass_markers()?;
                    // The next tick tries again; whether the cluster answers is the watchdog's
                    // (`retained`).
                    match self.discover().await {
                        Ok(()) => {}
                        Err(e) if e.is_transient() => {
                            tracing::warn!("looking for partitions added to the topics: {e}");
                        }
                        Err(e) => return Err(e),
                    }
                }
                m = self.consumer.recv() => {
                    match m {
                        Ok(m) => self.undecoded = Some(m.detach()),
                        Err(e) if recovers(&e) => {
                            tracing::warn!("reading the stream: {e}: librdkafka retries");
                        }
                        Err(e) if is_lost(&e) => {
                            return Err(lost(
                                &e,
                                SourcePosition::Kafka(self.position.clone()).to_string(),
                            ));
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
        // For lag tools only: a failure is logged, and the pipeline's state holds the position
        // it resumes from. The commit's own result comes to the context's callback.
        let mut tpl = TopicPartitionList::new();
        for (topic, p, o) in at.iter() {
            if self.assigned.get(topic).is_some_and(|ps| ps.contains(&p))
                && let Err(e) =
                    tpl.add_partition_offset(topic, p as i32, Offset::Offset(o.next as i64))
            {
                tracing::warn!("committing {topic}/{p} to the consumer group: {e}");
            }
        }
        if tpl.count() > 0
            && let Err(e) = self.consumer.commit(&tpl, CommitMode::Async)
        {
            tracing::warn!("committing the offsets to the consumer group failed: {e}");
        }
        Ok(())
    }

    async fn close(self: Box<Self>) -> Result<(), SourceError> {
        self.progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .position = None;
        self.consumer.close().await;
        Ok(())
    }
}

impl KafkaStream {
    /// Decodes the [`undecoded`](Self::undecoded) message, then replays, holds or emits it.
    /// Nothing changes before the decode returns: a cancelled call leaves the message where it
    /// was, and a [`DecodeFailure::Retry`] ends the stream with the message still undecoded
    /// (the session reopens the stream from the durable position, before it).
    async fn message_owned(&mut self) -> Result<(), SourceError> {
        let Some(m) = &self.undecoded else {
            return Ok(());
        };
        let topic = m.topic().to_owned();
        let (Ok(partition), Ok(offset), Some(schema)) = (
            u32::try_from(m.partition()),
            u64::try_from(m.offset()),
            self.schemas.get(&topic),
        ) else {
            self.undecoded = None;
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
        let decoded = match self.refused.get(&topic) {
            Some(reason) => Err(reason.clone()),
            None => match self.decoder.decode(schema, &raw).await {
                Ok(r) => Ok(r),
                Err(DecodeFailure::Halt(reason)) => {
                    // Past a replaying partition's end the message is the stream's, held until
                    // the replay is over: its halt mustn't take the other partitions' rows.
                    let held = self
                        .replays
                        .get(&topic)
                        .is_some_and(|r| r.past(partition, offset));
                    if !held {
                        self.refused.insert(topic.clone(), reason.clone());
                    }
                    Err(reason)
                }
                Err(DecodeFailure::Retry(e)) => return Err(e),
            },
        };
        let held = Held {
            partition,
            offset,
            timestamp_ms: raw.timestamp_ms,
            decoded,
        };
        self.undecoded = None;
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

/// A message's timestamp in microseconds. The producer sets it: one past the range saturates.
fn micros(ms: i64) -> i64 {
    ms.saturating_mul(1000)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use data_avalanche_core::{
        ColumnSchema, ColumnValue as C, ColumnValueType as V, HaltReason, Row, SourceError,
        TableRef, TableSchema,
    };

    use super::{holds, micros, parse_cursor, project, signalled};

    /// DA-SRC-44 (S-M21d.3): the table's columns hold an older writer's (a subset, lacking any
    /// non-identifier column, NOT NULL or not; a narrower integer or float; NOT NULL where they're
    /// nullable), not a writer with a column they lack, of another or a wider type, nullable where
    /// they aren't, or lacking an identifier column.
    #[test]
    fn the_table_s_columns_hold_an_older_writer_s_not_a_newer_one_s() {
        let c = |name: &str, t: V| ColumnSchema::new(name, t, "x");
        let id = ["id".to_owned()];
        let known = [
            c("id", V::Int64).not_null(),
            c("n", V::Int64),
            c("f", V::Float64),
            c("v", V::Text),
        ];
        let held = |writer: &[ColumnSchema]| holds(&known, &id, writer);
        assert!(held(&known));
        assert!(held(&[c("id", V::Int64).not_null(), c("v", V::Text)]));
        assert!(held(&[
            c("id", V::Int64).not_null(),
            c("n", V::Int32),
            c("f", V::Float32),
            c("v", V::Text).not_null(),
        ]));
        assert!(!held(&[c("id", V::Int64).not_null(), c("w", V::Int32)]));
        assert!(!held(&[c("id", V::Int64).not_null(), c("n", V::Text)]));
        assert!(!held(&[c("id", V::Int64), c("v", V::Text)]));
        assert!(!held(&[c("v", V::Text)]));
        let narrow = [c("id", V::Int64).not_null(), c("n", V::Int16)];
        assert!(!holds(
            &narrow,
            &id,
            &[c("id", V::Int64).not_null(), c("n", V::Int32)]
        ));
        // The same type under another logical type is another column.
        let json = ColumnSchema {
            logical: data_avalanche_core::LogicalType::Json,
            ..c("v", V::Text)
        };
        assert!(!held(&[c("id", V::Int64).not_null(), json]));
        // A nullable writer column isn't held by a NOT NULL one that isn't the key.
        let strict = [c("id", V::Int64).not_null(), c("m", V::Int64).not_null()];
        assert!(holds(
            &strict,
            &id,
            &[c("id", V::Int64).not_null(), c("m", V::Int64).not_null()]
        ));
        assert!(!holds(
            &strict,
            &id,
            &[c("id", V::Int64).not_null(), c("m", V::Int64)]
        ));
        // A NOT NULL column the writer lacks is held unless it is an identifier column.
        assert!(holds(&strict, &id, &[c("id", V::Int64).not_null()]));
        assert!(!holds(&strict, &id, &[c("m", V::Int64).not_null()]));
        let both = ["id".to_owned(), "m".to_owned()];
        assert!(!holds(&strict, &both, &[c("id", V::Int64).not_null()]));
    }

    /// S-M21d.3: a schema signal carries the table's columns, then the writer's new ones: one the
    /// writer lacks kept, nullable (an identifier column left out); one whose type the table's
    /// holds stays the table's, nullable if either is; one of another type is the writer's.
    #[test]
    fn a_signal_keeps_the_table_s_columns_and_adds_the_writer_s() {
        let c = |name: &str, t: V| ColumnSchema::new(name, t, "x");
        let current = TableSchema::new(
            TableRef::new("public", "t"),
            vec![
                c("id", V::Int64).not_null(),
                c("k", V::Int64).not_null(),
                c("n", V::Int64).not_null(),
                c("v", V::Text),
                c("w", V::Int32).not_null(),
                c("t", V::Int32),
            ],
            vec!["id".into(), "k".into()],
        )
        .unwrap();
        let shape = |columns: Vec<ColumnSchema>| -> Vec<(String, V, bool)> {
            columns
                .into_iter()
                .map(|c| (c.name, c.value_type, c.nullable))
                .collect()
        };
        let col = |n: &str, t: V, nullable: bool| (n.to_owned(), t, nullable);
        let writer = [
            c("x", V::Text),
            c("t", V::Text),
            c("n", V::Int32),
            c("k", V::Int64).not_null(),
            c("id", V::Int64).not_null(),
            c("y", V::Bool).not_null(),
        ];
        assert_eq!(
            shape(signalled(&current, &writer)),
            [
                col("id", V::Int64, false),
                col("k", V::Int64, false),
                // Held, widened: the table's type, nullable as the writer's is.
                col("n", V::Int64, true),
                // Lacked: kept, nullable.
                col("v", V::Text, true),
                col("w", V::Int32, true),
                // Another type: the writer's.
                col("t", V::Text, true),
                // New, in the writer's order.
                col("x", V::Text, true),
                col("y", V::Bool, false),
            ]
        );
        // An identifier column the writer lacks is left out, so the schema is refused.
        let without_k = [c("id", V::Int64).not_null(), c("x", V::Text)];
        let columns = signalled(&current, &without_k);
        assert!(columns.iter().all(|c| c.name != "k"), "{columns:?}");
        assert!(
            TableSchema::new(
                current.table().clone(),
                columns,
                current.identifier().to_vec()
            )
            .is_err()
        );
    }

    /// D-M21c.7: a replayed row is read into the table's schema by name: a column it lacks is
    /// null, one the schema lacks is left out, a narrower integer or a `float32` is widened, and
    /// another type halts the table.
    #[test]
    fn a_replayed_row_is_read_into_the_table_s_schema_by_name() {
        let schema = TableSchema::new(
            TableRef::new("public", "t"),
            vec![
                ColumnSchema::new("id", V::Int64, "int64").not_null(),
                ColumnSchema::new("n", V::Int32, "int32"),
                ColumnSchema::new("f", V::Float64, "double"),
                ColumnSchema::new("v", V::Text, "string"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        let row = |values: Vec<(&str, C)>| {
            Row(values.into_iter().map(|(n, v)| (n.to_owned(), v)).collect())
        };
        assert_eq!(
            project(
                &schema,
                row(vec![
                    ("dropped", C::Text("x".into())),
                    ("f", C::Float32(1.5)),
                    ("n", C::Int16(7)),
                    ("id", C::Int32(1)),
                ])
            ),
            Ok(row(vec![
                ("id", C::Int64(1)),
                ("n", C::Int32(7)),
                ("f", C::Float64(1.5)),
                ("v", C::Null),
            ]))
        );
        assert_eq!(
            project(
                &schema,
                row(vec![("id", C::Int64(1)), ("n", C::Text("7".into()))])
            ),
            Err(HaltReason::SchemaMismatch {
                column: "n".into(),
                detail: "a replayed message holds Text(\"7\"), which the table's Int32 column \
                         can't take"
                    .into(),
            })
        );
    }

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

    /// A producer's timestamp past the range of microseconds saturates.
    #[test]
    fn a_message_s_timestamp_saturates() {
        assert_eq!(micros(1_700_000_000_000), 1_700_000_000_000_000);
        assert_eq!(micros(i64::MAX), i64::MAX);
        assert_eq!(micros(i64::MIN), i64::MIN);
    }
}
