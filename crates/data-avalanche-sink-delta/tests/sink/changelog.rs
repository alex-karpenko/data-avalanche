//! M19b exit: a changelog Delta table holds exactly the events the reference sink (`MemorySink`)
//! holds, each once, across a crash and its replay. Random transactions (puts, unchanged-TOAST
//! updates, deletes, key moves, truncates) run through the accumulator in changelog mode under
//! random flush and split schedules; the process "crashes" after some flush, maybe before that
//! flush's checkpoint was saved, and a fresh accumulator replays the source from the checkpoint.

use std::collections::BTreeMap;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    BEFORE_IMAGE_COLUMN, CdcEvent, ColumnValue, CommitMarker, CommitOutcome, Op, Row, Sink,
    SourcePosition, SourceSeq, TableChanges, TransactionBoundary, UNCHANGED_MASK_PREFIX, WriteMode,
};
use data_avalanche_pipeline::{
    Accumulator, AccumulatorError, Flush, FlushPolicy, FlushReason, Lineage, TxnLimits,
};
use data_avalanche_sink_delta::{DeltaLocation, DeltaSink, DeltaSinkConfig, TableDefaults};
use data_avalanche_testkit::MemorySink;
use proptest::prelude::*;

use crate::common::{items, schema, spec};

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
                    commit_ts_micros: i as i64,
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
    delta: DeltaSink,
}

impl Both {
    /// Appends a flush's logs to both sinks; they must agree on what they skipped.
    async fn append(&self, flush: Flush) {
        for changes in flush.into_changes().0 {
            let TableChanges::Log(log) = changes else {
                panic!("a changelog pipeline flushes logs")
            };
            let marker = CommitMarker {
                owner_epoch: 1,
                committed_position: log.position.end.clone(),
                pipeline_id: "p".into(),
                pin: log.pin(),
                snapshot: None,
            };
            let m = self
                .memory
                .append(log.clone(), marker.clone())
                .await
                .unwrap();
            let d = self.delta.append(log, marker).await.unwrap();
            let skipped = |o: &CommitOutcome| matches!(o, CommitOutcome::SkippedCovered);
            assert_eq!(skipped(&m), skipped(&d), "{m:?} vs {d:?}");
        }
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
            both.append(flush).await;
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

/// Each event as `_op|_seq|id|doc|before.id|before.doc|unchanged`, in `_seq` order. The reference
/// sink keeps the unchanged masks; the Delta table, the list of their names.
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
        let list = b.column_by_name(data_avalanche_sink_delta::UNCHANGED_COLUMN);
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
) {
    let script = script(&txns, &flush_after);
    // What the table must hold: one run, no crash, on sinks of its own.
    let reference_dir = tempfile::tempdir().unwrap();
    let reference = Both {
        memory: MemorySink::new(),
        delta: changelog_sink(&reference_dir),
    };
    reference.memory.ensure_table(&spec()).await.unwrap();
    reference.delta.ensure_table(&spec()).await.unwrap();
    feed(
        &reference,
        &script,
        SourcePosition::Pg(Lsn(0)),
        split_rows,
        None,
    )
    .await;
    let want = canonical(&reference.memory.log(&items()));

    let dir = tempfile::tempdir().unwrap();
    let both = Both {
        memory: MemorySink::new(),
        delta: changelog_sink(&dir),
    };
    both.memory.ensure_table(&spec()).await.unwrap();
    both.delta.ensure_table(&spec()).await.unwrap();
    let start = SourcePosition::Pg(Lsn(0));
    let done = feed(&both, &script, start.clone(), split_rows, Some(crash_after)).await;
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
    // The restart is a new process: a fresh sink over the same location reads the position and
    // the pin back from the table's log.
    let both = Both {
        memory: both.memory,
        delta: changelog_sink(&dir),
    };
    feed(&both, &rest, saved, split_rows, None).await;

    let memory = canonical(&both.memory.log(&items()));
    let delta = canonical(&[both.delta.events(&items()).await.unwrap().unwrap()]);
    assert_eq!(delta, memory, "the two sinks");
    assert_eq!(memory, want, "each event once");
}

fn changelog_sink(dir: &tempfile::TempDir) -> DeltaSink {
    DeltaSink::new(DeltaSinkConfig {
        pipeline_id: "p".into(),
        location: DeltaLocation::Local {
            root: dir.path().to_path_buf(),
        },
        table: TableDefaults::default(),
        merge_memory_limit: None,
        write_mode: WriteMode::Changelog,
    })
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn a_changelog_table_holds_each_event_once_across_a_crash(
        txns in prop::collection::vec(prop::collection::vec(action(), 0..6), 1..8),
        flush_after in prop::collection::vec(any::<bool>(), 8),
        split_rows in prop::option::of(1..4u64),
        crash_after in 0..6usize,
        unsaved in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        rt.block_on(run(txns, flush_after, split_rows, crash_after, unsaved));
    }
}
