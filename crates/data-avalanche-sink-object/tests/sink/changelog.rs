//! M19e: an object-store table holds exactly the events the reference sink (`MemorySink`)
//! holds, each once, across a crash and its replay (M19b's property, on the object-store sink).
//! Random transactions (puts, unchanged-TOAST updates, deletes, key moves, truncates) run through
//! the accumulator in changelog mode under random flush and split schedules; the process
//! "crashes" after some flush, maybe before that flush's checkpoint was saved, and a fresh
//! accumulator replays the source from the checkpoint. One append's marker commit may fail once,
//! leaving its files pending: the writer retries it, or the process crashes there and the
//! restart's first append cleans them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    BEFORE_IMAGE_COLUMN, CdcEvent, ColumnValue, CommitMarker, CommitOutcome, Op, Row, Sink,
    SourcePosition, SourceSeq, TableChanges, TransactionBoundary, UNCHANGED_COLUMN,
    UNCHANGED_MASK_PREFIX, WriteMode,
};
use data_avalanche_pipeline::{
    Accumulator, AccumulatorError, Flush, FlushPolicy, FlushReason, Lineage, TxnLimits,
};
use data_avalanche_sink_object::ObjectSink;
use data_avalanche_testkit::MemorySink;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use proptest::prelude::*;
use std::sync::Arc;

use crate::common::{events, items, schema, sink, spec};
use crate::faulty::Faulty;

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
                    // Nine hours apart: a run's events span days, so appends write a file per day.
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

struct Both {
    memory: MemorySink,
    object: ObjectSink,
    /// The store under `object`.
    faulty: Arc<Faulty>,
    /// The owner epoch of this process's appends.
    epoch: u64,
    /// The append (counted from 0) whose marker commit fails once.
    fail_at: Option<usize>,
    /// After that failure, the append is retried (as the writer does); else the process
    /// crashes there, its files pending.
    retry: bool,
    appends: AtomicUsize,
    /// The process crashed at the failed commit.
    crashed: AtomicBool,
}

impl Both {
    fn new(faulty: &Arc<Faulty>, epoch: u64, fail_at: Option<usize>, retry: bool) -> Self {
        let store: Arc<dyn ObjectStore> = faulty.clone();
        Self {
            memory: MemorySink::new(),
            object: sink(&store, "lake"),
            faulty: Arc::clone(faulty),
            epoch,
            fail_at,
            retry,
            appends: AtomicUsize::new(0),
            crashed: AtomicBool::new(false),
        }
    }

    /// Appends a flush's logs to both sinks; they must agree on what they skipped. `false` when
    /// the process crashed at a failed commit (the reference sink then hasn't the flush either).
    async fn append(&self, flush: Flush) -> bool {
        for changes in flush.into_changes().0 {
            let TableChanges::Log(log) = changes else {
                panic!("a changelog pipeline flushes logs")
            };
            let marker = CommitMarker {
                owner_epoch: self.epoch,
                committed_position: log.position.end.clone(),
                pipeline_id: "p".into(),
                pin: log.pin(),
                snapshot: None,
            };
            let armed = self.fail_at == Some(self.appends.fetch_add(1, Ordering::SeqCst));
            if armed {
                self.faulty.fail_commits.store(1, Ordering::SeqCst);
            }
            let d = self.object.append(log.clone(), marker.clone()).await;
            self.faulty.fail_commits.store(0, Ordering::SeqCst);
            let d = match d {
                Ok(d) => d,
                Err(e) if armed && e.is_transient() => {
                    if !self.retry {
                        self.crashed.store(true, Ordering::SeqCst);
                        return false;
                    }
                    self.object
                        .append(log.clone(), marker.clone())
                        .await
                        .unwrap()
                }
                Err(e) => panic!("{e}"),
            };
            let m = self.memory.append(log, marker).await.unwrap();
            let skipped = |o: &CommitOutcome| matches!(o, CommitOutcome::SkippedCovered);
            assert_eq!(skipped(&m), skipped(&d), "{m:?} vs {d:?}");
        }
        true
    }
}

/// Feeds `txns` to a fresh accumulator resuming at `from` and appends what it flushes, up to
/// `stop` flushes (a crash: what the accumulator still holds is lost). Returns each delivered
/// flush's checkpoint.
async fn feed(
    both: &Both,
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
            if !both.append(flush).await {
                return done;
            }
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

/// Each event as `_op|_seq|id|doc|before.id|before.doc|unchanged`, sorted by `_seq` as text (its
/// form is made to sort as text). The reference sink keeps the unchanged masks; the files, the
/// list of their names.
fn canonical(batches: &[RecordBatch]) -> Vec<String> {
    let opts = FormatOptions::default().with_null("-");
    let mut out = Vec::new();
    for b in batches {
        let before = b.column_by_name(BEFORE_IMAGE_COLUMN).unwrap().as_struct();
        let columns = [
            b.column_by_name("_op").unwrap().clone(),
            b.column_by_name("_seq").unwrap().clone(),
            b.column_by_name("id").unwrap().clone(),
            b.column_by_name("doc").unwrap().clone(),
            before.column_by_name("id").unwrap().clone(),
            before.column_by_name("doc").unwrap().clone(),
        ];
        let f: Vec<_> = columns
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
            .collect();
        let list = b.column_by_name(UNCHANGED_COLUMN);
        let masks: Vec<(String, &arrow_array::BooleanArray)> = b
            .schema()
            .fields()
            .iter()
            .zip(b.columns())
            .filter_map(|(f, c)| {
                f.name()
                    .strip_prefix(UNCHANGED_MASK_PREFIX)
                    .map(|n| (n.to_string(), c.as_boolean()))
            })
            .collect();
        for r in 0..b.num_rows() {
            let mut cells: Vec<String> = f.iter().map(|f| f.value(r).to_string()).collect();
            let unchanged = match list {
                Some(l) => ArrayFormatter::try_new(l.as_ref(), &opts)
                    .unwrap()
                    .value(r)
                    .to_string(),
                None => {
                    let names: Vec<&str> = masks
                        .iter()
                        .filter(|(_, m)| m.is_valid(r) && m.value(r))
                        .map(|(n, _)| n.as_str())
                        .collect();
                    if names.is_empty() {
                        "-".into()
                    } else {
                        format!("[{}]", names.join(", "))
                    }
                }
            };
            cells.push(unchanged);
            out.push(cells.join("|"));
        }
    }
    out.sort_by(|a, b| a.split('|').nth(1).cmp(&b.split('|').nth(1)));
    out
}

async fn run(
    txns: Vec<Vec<Action>>,
    flush_after: Vec<bool>,
    split_rows: Option<u64>,
    crash_after: usize,
    unsaved: bool,
    fail_at: Option<usize>,
    retry: bool,
) {
    let script = script(&txns, &flush_after);
    // What the table must hold: one run, no crash, on sinks of its own.
    let reference = Both::new(
        &Arc::new(Faulty::new(Arc::new(InMemory::new()))),
        1,
        None,
        false,
    );
    reference.memory.ensure_table(&spec()).await.unwrap();
    reference.object.ensure_table(&spec()).await.unwrap();
    feed(
        &reference,
        &script,
        SourcePosition::Pg(Lsn(0)),
        split_rows,
        None,
    )
    .await;
    let want = canonical(&reference.memory.log(&items()));

    let faulty = Arc::new(Faulty::new(Arc::new(InMemory::new())));
    let both = Both::new(&faulty, 1, fail_at, retry);
    both.memory.ensure_table(&spec()).await.unwrap();
    both.object.ensure_table(&spec()).await.unwrap();
    let start = SourcePosition::Pg(Lsn(0));
    let done = feed(&both, &script, start.clone(), split_rows, Some(crash_after)).await;
    if both.crashed.load(Ordering::SeqCst) {
        let (doc, _) = both.object.marker_doc(&items()).await.unwrap().unwrap();
        assert!(
            doc.pending.is_some(),
            "the failed commit left its files pending"
        );
    }
    // The checkpoint the restart reads: the last delivered flush's, or the one before when the
    // crash came between the append and the save.
    let saved = match (done.len(), unsaved) {
        (0, _) | (1, true) => start,
        (n, true) => done[n - 2].clone(),
        (n, false) => done[n - 1].clone(),
    };
    // The source replays every transaction that commits past the checkpoint (a split's
    // checkpoint is its transaction's start, so that transaction replays whole).
    let SourcePosition::Pg(Lsn(at)) = saved else {
        unreachable!()
    };
    let rest: Vec<Txn> = script.iter().filter(|t| t.commit > at).cloned().collect();
    // The restart is a new process, a new owner (epoch 2): a fresh sink over the same store
    // reads the position and the pin back from the table's marker.
    let both = Both {
        memory: both.memory,
        ..Both::new(&faulty, 2, None, false)
    };
    feed(&both, &rest, saved, split_rows, None).await;

    let memory = canonical(&both.memory.log(&items()));
    let object = canonical(&events(&both.object, &items()).await);
    assert_eq!(object, memory, "the two sinks");
    assert_eq!(memory, want, "each event once");
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    #[test]
    fn an_object_store_table_holds_each_event_once_across_a_crash(
        txns in prop::collection::vec(prop::collection::vec(action(), 0..6), 1..8),
        flush_after in prop::collection::vec(any::<bool>(), 8),
        split_rows in prop::option::of(1..4u64),
        crash_after in 0..6usize,
        unsaved in any::<bool>(),
        fail_at in prop::option::of(0..6usize),
        retry in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        rt.block_on(run(txns, flush_after, split_rows, crash_after, unsaved, fail_at, retry));
    }
}
