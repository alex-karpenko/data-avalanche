//! [`KafkaStream`]: the change stream of a Kafka source.
//!
//! Each message is one transaction: `Begin` (its identity the offset after it in its partition),
//! its change, then `Commit` at the stream's whole position.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_core::position::{KafkaOffsets, PartitionOffset};
use data_avalanche_core::{
    CdcEvent, ChangeStream, HaltReason, SourceError, SourcePosition, SourceSeq, StreamItem,
    TableSchema, TransactionBoundary,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{Message, Offset, TopicPartitionList};

use crate::connector::{Live, Progress};
use crate::consumer::{Control, Detached, Stats, StatsContext, classify, recovers};
use crate::decode::{Decoded, Decoder, RawMessage};
use crate::template::TopicTemplate;

pub(crate) struct StreamSetup {
    pub config: ClientConfig,
    pub control: Control,
    pub template: TopicTemplate,
    pub decoder: Arc<dyn Decoder>,
    pub live_tables: Vec<TableSchema>,
    pub from: KafkaOffsets,
    pub partitions: BTreeMap<String, Vec<u32>>,
    pub heartbeat: Duration,
    /// The connector's reloadable settings: `commit_offsets` is read at each `acknowledge`.
    pub live: Arc<Mutex<Live>>,
    pub progress: Arc<Mutex<Progress>>,
    pub stats: Arc<Mutex<Stats>>,
}

/// A message's decoded change.
struct Held {
    partition: u32,
    offset: u64,
    timestamp_ms: Option<i64>,
    decoded: Result<Decoded, HaltReason>,
}

pub(crate) struct KafkaStream {
    /// Dropped on the blocking pool, at `close` or when the stream is dropped.
    consumer: Detached<StreamConsumer<StatsContext>>,
    control: Control,
    decoder: Arc<dyn Decoder>,
    /// The tables read, by topic.
    schemas: BTreeMap<String, TableSchema>,
    assigned: BTreeMap<String, BTreeSet<u32>>,
    position: KafkaOffsets,
    pending: VecDeque<StreamItem>,
    xid: u64,
    heartbeat: tokio::time::Interval,
    live: Arc<Mutex<Live>>,
    progress: Arc<Mutex<Progress>>,
}

impl KafkaStream {
    pub(crate) fn open(s: StreamSetup) -> Result<Self, SourceError> {
        let consumer: StreamConsumer<StatsContext> = s
            .config
            .create_with_context(StatsContext(s.stats))
            .map_err(|e| SourceError::Permanent(format!("the Kafka consumer: {e}")))?;
        let mut tpl = TopicPartitionList::new();
        let mut assigned: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
        let mut schemas = BTreeMap::new();
        for schema in &s.live_tables {
            let topic = s.template.topic(schema.table());
            for p in s.partitions.get(&topic).into_iter().flatten() {
                tpl.add_partition_offset(
                    &topic,
                    *p as i32,
                    Offset::Offset(s.from.next(&topic, *p) as i64),
                )
                .map_err(|e| classify(&e, "assign"))?;
                assigned.entry(topic.clone()).or_default().insert(*p);
            }
            schemas.insert(topic, schema.clone());
        }
        consumer.assign(&tpl).map_err(|e| classify(&e, "assign"))?;
        let mut heartbeat = tokio::time::interval(s.heartbeat);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        s.progress.lock().expect("progress").position = Some(s.from.clone());
        Ok(Self {
            consumer: Detached::new(consumer),
            control: s.control,
            decoder: s.decoder,
            schemas,
            assigned,
            position: s.from,
            pending: VecDeque::new(),
            xid: 0,
            heartbeat,
            live: s.live,
            progress: s.progress,
        })
    }

    fn next_xid(&mut self) -> u64 {
        self.xid += 1;
        self.xid
    }

    /// A message's transaction: its change, a skip, or its table's halt.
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

#[async_trait]
impl ChangeStream for KafkaStream {
    async fn next(&mut self) -> Result<StreamItem, SourceError> {
        loop {
            if let Some(item) = self.pending.pop_front() {
                return Ok(item);
            }
            // The tick first: it is ready once per interval, so a steady flow of messages can't
            // starve the partition discovery.
            tokio::select! {
                biased;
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
        self.emit(&topic, held);
        Ok(())
    }
}
