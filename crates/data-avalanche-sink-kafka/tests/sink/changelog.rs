//! M20c: a Kafka topic holds each change event once, in order, across a crash and its replay
//! (M19e's property, on the Kafka sink). Random transactions (puts, unchanged-TOAST updates,
//! deletes, key moves, truncates) run through the accumulator in changelog mode under random
//! flush and split schedules; the process "crashes" after some flush, maybe before that flush's
//! checkpoint was saved, and a fresh accumulator and a fresh sink (a new producer, a new owner)
//! replay the source from the checkpoint. The topic must then hold exactly the messages a run
//! without a crash writes: the same keys and values, in the same order (the encode time aside).

use std::collections::BTreeMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue, ColumnValueType, CommitMarker, CommitOutcome, Op, Row,
    Sink, SourceEngine, SourceOrigin, SourcePosition, SourceSeq, TableChanges, TableRef,
    TableSchema, TableSpec, TransactionBoundary, WriteMode,
};
use data_avalanche_pipeline::{
    Accumulator, AccumulatorError, Flush, FlushPolicy, FlushReason, Lineage, TxnLimits,
};
use data_avalanche_sink_kafka::{KafkaSink, KafkaSinkConfig, Security};
use data_avalanche_testkit::it_enabled;
use proptest::prelude::*;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde_json::Value;

const BROKER: &str = "localhost:59092";

fn items() -> TableRef {
    TableRef::new("public", "items")
}

fn schema() -> TableSchema {
    TableSchema::new(
        items(),
        vec![
            ColumnSchema::new("id", ColumnValueType::Int64, "bigint").not_null(),
            ColumnSchema::new("doc", ColumnValueType::Text, "text"),
        ],
        vec!["id".into()],
    )
    .unwrap()
}

fn unique() -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("prop{n}")
}

/// A sink of pipeline `pipeline`, its topics under the same prefix, its source PostgreSQL, on
/// the test broker's PLAINTEXT listener.
fn sink(pipeline: &str) -> KafkaSink {
    let mut config = KafkaSinkConfig::new(pipeline, pipeline, vec![BROKER.into()]);
    config.client.security = Security::Plaintext;
    let s = KafkaSink::new(config);
    s.bind_source(&SourceOrigin {
        engine: SourceEngine::Postgres,
        server_id: None,
        binlog_base: None,
        topics: None,
    });
    s
}

#[derive(Debug, Clone)]
enum Action {
    Put { key: i64, doc: u8 },
    Touch { key: i64 },
    Delete { key: i64 },
    Move { from: i64, to: i64, toast: bool },
    Truncate,
}

fn action() -> impl Strategy<Value = Action> {
    let key = 0..6i64;
    prop_oneof![
        4 => (key.clone(), any::<u8>()).prop_map(|(key, doc)| Action::Put { key, doc }),
        2 => key.clone().prop_map(|key| Action::Touch { key }),
        2 => key.clone().prop_map(|key| Action::Delete { key }),
        1 => (key.clone(), key, any::<bool>()).prop_map(|(from, to, toast)| Action::Move { from, to, toast }),
        1 => Just(Action::Truncate),
    ]
}

fn row(key: i64, doc: ColumnValue) -> Row {
    Row(vec![
        ("id".into(), ColumnValue::Int64(key)),
        ("doc".into(), doc),
    ])
}

/// What the source sends, recorded once so a replay sends the same.
#[derive(Debug, Clone)]
enum Item {
    Event(CdcEvent),
    Truncate(SourceSeq),
}

#[derive(Debug, Clone)]
struct Txn {
    xid: u64,
    /// The commit position; the identity is 5 below it (probe K11).
    commit: u64,
    items: Vec<Item>,
    flush_after: bool,
}

/// The transactions the actions make, with a source's `_seq` and `source_pos`.
fn script(txns: &[Vec<Action>], flush_after: &[bool]) -> Vec<Txn> {
    let mut db: BTreeMap<i64, String> = BTreeMap::new();
    let mut seq = 0;
    let mut out = Vec::new();
    for (i, actions) in txns.iter().enumerate() {
        let xid = i as u64 + 1;
        let commit = 100 * xid;
        let txn = SourcePosition::Pg(Lsn(commit - 5));
        let mut sent = Vec::new();
        for a in actions {
            seq += 1;
            let event = |op, before, after| {
                Item::Event(CdcEvent {
                    op,
                    table: items(),
                    before,
                    after,
                    source_pos: txn.clone(),
                    change_seq: SourceSeq::Pg(Lsn(seq)),
                    xid,
                    // Nine hours apart: the events' commit times differ (a topic has no day files).
                    commit_ts_micros: i as i64 * 9 * 3_600_000_000,
                })
            };
            sent.push(match *a {
                Action::Put { key, doc } => {
                    let doc = format!("d{doc}");
                    let op = if db.insert(key, doc.clone()).is_some() {
                        Op::Update
                    } else {
                        Op::Insert
                    };
                    event(op, None, Some(row(key, ColumnValue::Text(doc))))
                }
                Action::Touch { key } if db.contains_key(&key) => {
                    event(Op::Update, None, Some(row(key, ColumnValue::Unchanged)))
                }
                Action::Delete { key } if db.remove(&key).is_some() => event(
                    Op::Delete,
                    Some(Row(vec![("id".into(), ColumnValue::Int64(key))])),
                    None,
                ),
                Action::Move { from, to, toast }
                    if from != to && !db.contains_key(&to) && db.contains_key(&from) =>
                {
                    let doc = db.remove(&from).unwrap();
                    db.insert(to, doc.clone());
                    let (before, after) = if toast {
                        (
                            row(from, ColumnValue::Text(doc)),
                            row(to, ColumnValue::Unchanged),
                        )
                    } else {
                        (
                            Row(vec![("id".into(), ColumnValue::Int64(from))]),
                            row(to, ColumnValue::Text(doc)),
                        )
                    };
                    event(Op::Update, Some(before), Some(after))
                }
                Action::Truncate => {
                    db.clear();
                    Item::Truncate(SourceSeq::Pg(Lsn(seq)))
                }
                _ => continue,
            });
        }
        out.push(Txn {
            xid,
            commit,
            items: sent,
            flush_after: flush_after[i],
        });
    }
    out
}

/// Appends a flush's logs at `epoch`.
async fn append(sink: &KafkaSink, epoch: u64, flush: Flush) {
    for changes in flush.into_changes().0 {
        let TableChanges::Log(log) = changes else {
            panic!("a changelog pipeline flushes logs")
        };
        let marker = CommitMarker {
            owner_epoch: epoch,
            committed_position: log.position.end.clone(),
            pipeline_id: sink.config().pipeline_id.clone(),
            pin: log.pin(),
            snapshot: None,
        };
        let outcome = sink.append(log, marker).await.unwrap();
        assert!(
            !matches!(outcome, CommitOutcome::Fenced { .. }),
            "{outcome:?}"
        );
    }
}

/// Feeds `txns` to a fresh accumulator resuming at `from` and appends what it flushes, up to
/// `stop` flushes (a crash: what the accumulator still holds is lost). Returns each delivered
/// flush's checkpoint.
async fn feed(
    sink: &KafkaSink,
    epoch: u64,
    txns: &[Txn],
    from: SourcePosition,
    split_rows: Option<u64>,
    stop: Option<usize>,
) -> Vec<SourcePosition> {
    let never = FlushPolicy {
        seconds: None,
        rows: None,
        bytes: None,
    };
    let lineage = Lineage {
        source_db: "db".into(),
        pipeline: "p".into(),
    };
    let mut acc = Accumulator::new(lineage, never, from, WriteMode::Changelog);
    acc.set_txn_limits(TxnLimits {
        batch_rows: split_rows,
        buffer_bytes: 1 << 30,
    });
    acc.add_table(schema(), &[]).unwrap();
    let now = Instant::now();
    let mut done = Vec::new();
    macro_rules! deliver {
        ($flush:expr) => {{
            if stop.is_some_and(|s| done.len() >= s) {
                return done;
            }
            let flush: Flush = $flush;
            let checkpoint = flush.checkpoint.clone();
            append(sink, epoch, flush).await;
            done.push(checkpoint);
        }};
    }
    for t in txns {
        acc.begin(t.xid, SourcePosition::Pg(Lsn(t.commit - 5)))
            .unwrap();
        for item in &t.items {
            match item {
                Item::Truncate(seq) => loop {
                    match acc.truncate(&[items()], *seq, 0, now) {
                        Ok(()) => break,
                        Err(AccumulatorError::FlushRequired { .. }) => deliver!(acc.flush()),
                        Err(e) => panic!("{e}"),
                    }
                },
                Item::Event(e) => loop {
                    match acc.apply(e, now) {
                        Ok(()) => break,
                        Err(AccumulatorError::SplitRequired) => deliver!(acc.split().unwrap()),
                        Err(e) => panic!("{e}"),
                    }
                },
            }
            if acc.due(now) == Some(FlushReason::Split) {
                deliver!(acc.split().unwrap());
            }
        }
        acc.commit(
            &TransactionBoundary {
                xid: t.xid,
                commit_pos: SourcePosition::Pg(Lsn(t.commit)),
                commit_ts_micros: 0,
                commit_seq: None,
            },
            now,
        )
        .unwrap();
        if t.flush_after {
            deliver!(acc.flush());
        }
    }
    deliver!(acc.flush());
    done
}

/// The pipeline's topic, each message as its key and value with the prefix written `P` and the
/// envelope's encode times (`ts_ms`, `ts_us`, `ts_ns`) taken out; a tombstone's value `-`.
fn canonical(pipeline: &str) -> Vec<String> {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", BROKER)
        .set("group.id", "tests")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true");
    let consumer: BaseConsumer = c.create().unwrap();
    let topic = format!("{pipeline}.public.items");
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic, 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&tpl).unwrap();
    let text = |b: Option<&[u8]>| -> Option<Value> {
        b.map(|b| {
            let s = String::from_utf8(b.to_vec())
                .unwrap()
                .replace(pipeline, "P");
            serde_json::from_str(&s).unwrap()
        })
    };
    let mut out = vec![];
    loop {
        match consumer.poll(Duration::from_secs(20)) {
            None => panic!("{topic}: no end in 20 s"),
            Some(Err(KafkaError::PartitionEOF(_))) => return out,
            Some(Err(e)) => panic!("{topic}: {e}"),
            Some(Ok(m)) => {
                let key = text(m.key()).map_or("-".into(), |k| k["payload"].to_string());
                let value = match text(m.payload()) {
                    None => "-".into(),
                    Some(mut v) => {
                        let p = v["payload"].as_object_mut().unwrap();
                        for t in ["ts_ms", "ts_us", "ts_ns"] {
                            p.remove(t);
                        }
                        v["payload"].to_string()
                    }
                };
                out.push(format!("{key} {value}"));
            }
        }
    }
}

async fn run(
    txns: Vec<Vec<Action>>,
    flush_after: Vec<bool>,
    split_rows: Option<u64>,
    crash_after: usize,
    unsaved: bool,
) {
    let script = script(&txns, &flush_after);
    let spec = TableSpec::new(&schema(), vec![]).unwrap();
    // What the topic must hold: one run, no crash, on a pipeline of its own.
    let reference = unique();
    let r = sink(&reference);
    r.ensure_table(&spec).await.unwrap();
    feed(&r, 1, &script, SourcePosition::Pg(Lsn(0)), split_rows, None).await;
    let want = canonical(&reference);

    let pipeline = unique();
    let first = sink(&pipeline);
    first.ensure_table(&spec).await.unwrap();
    let start = SourcePosition::Pg(Lsn(0));
    let done = feed(
        &first,
        1,
        &script,
        start.clone(),
        split_rows,
        Some(crash_after),
    )
    .await;
    // The checkpoint the restart reads: the last delivered flush's, or the one before when the
    // crash came between the append and the save.
    let saved = match (done.len(), unsaved) {
        (0, _) | (1, true) => start,
        (n, true) => done[n - 2].clone(),
        (n, false) => done[n - 1].clone(),
    };
    let SourcePosition::Pg(Lsn(at)) = saved else {
        unreachable!()
    };
    let rest: Vec<Txn> = script.iter().filter(|t| t.commit > at).cloned().collect();
    // The restart: a new process, a new owner (epoch 2), a new producer that fences the old.
    let again = sink(&pipeline);
    again.ensure_table(&spec).await.unwrap();
    feed(&again, 2, &rest, saved, split_rows, None).await;
    assert_eq!(canonical(&pipeline), want, "each message once, in order");
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 8, ..ProptestConfig::default() })]

    #[test]
    fn a_kafka_topic_holds_each_event_once_across_a_crash(
        txns in prop::collection::vec(prop::collection::vec(action(), 0..6), 1..8),
        flush_after in prop::collection::vec(any::<bool>(), 8),
        split_rows in prop::option::of(1..4u64),
        crash_after in 0..6usize,
        unsaved in any::<bool>(),
    ) {
        if !it_enabled() {
            return Ok(());
        }
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        rt.block_on(run(txns, flush_after, split_rows, crash_after, unsaved));
    }
}
