//! Scenarios on one store, under one prefix: what the store's conditional writes, listings and
//! multipart uploads must do for the protocol (probe O1). `stores.rs` runs them on RustFS,
//! Azurite and GCS, and in memory.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use data_avalanche_codec::Encoding;
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, CommitMarker, CommitOutcome,
    EvolveOutcome, Op, PositionRange, Row, SchemaChange, SchemaDelta, Sink, SinkError,
    SourcePosition, SourceSeq, TableChangeLog, TableRef, TableSchema, TableSpec,
};
use data_avalanche_pipeline::{Lineage, TableLog};
use data_avalanche_sink_object::{Compression, ObjectSink, ObjectSinkConfig};
use futures_util::TryStreamExt;
use object_store::ObjectStore;
use object_store::path::Path;

use crate::common::{committed_events, events, items, schema, sink, spec};
use crate::faulty::Faulty;

/// One committed transaction per `(commit, ids)`, each id an insert with `doc`, committed at
/// `commit` hours past the epoch; the identity is the commit − 5.
pub fn log(table: &TableSchema, txns: &[(u64, Vec<i64>)], doc: &str) -> TableChangeLog {
    let mut tl = TableLog::new(table.clone());
    let mut seq = 0;
    for (commit, ids) in txns {
        let txn = SourcePosition::Pg(Lsn(commit - 5));
        for id in ids {
            seq += 1;
            tl.apply(&CdcEvent {
                op: Op::Insert,
                table: table.table().clone(),
                before: None,
                after: Some(Row(vec![
                    ("id".into(), C::Int64(*id)),
                    ("doc".into(), C::Text(doc.into())),
                ])),
                source_pos: txn.clone(),
                change_seq: SourceSeq::Pg(Lsn(commit * 100_000 + seq)),
                xid: *commit,
                commit_ts_micros: *commit as i64 * 3_600_000_000,
            })
            .unwrap();
        }
        tl.commit_txn(&txn, &SourcePosition::Pg(Lsn(*commit)), true);
    }
    let end = txns.last().map_or(1, |t| t.0);
    tl.flush(
        &Lineage {
            source_db: "db".into(),
            pipeline: "p".into(),
        },
        PositionRange {
            start: SourcePosition::Pg(Lsn(1)),
            end: SourcePosition::Pg(Lsn(end)),
            last_change: SourcePosition::Pg(Lsn(end)),
        },
        None,
    )
}

pub async fn append(s: &ObjectSink, l: TableChangeLog, epoch: u64) -> CommitOutcome {
    try_append(s, l, epoch).await.unwrap()
}

async fn try_append(
    s: &ObjectSink,
    l: TableChangeLog,
    epoch: u64,
) -> Result<CommitOutcome, SinkError> {
    let m = CommitMarker {
        owner_epoch: epoch,
        committed_position: l.position.end.clone(),
        pipeline_id: "p".into(),
        pin: l.pin(),
        snapshot: l.step.clone(),
    };
    s.append(l, m).await
}

fn ids(batches: &[arrow_array::RecordBatch]) -> Vec<i64> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Appends across two days, a replay, a zombie fenced on append and on evolve, an added column,
/// a reposition.
pub async fn append_replay_fence_evolve(store: &Arc<dyn ObjectStore>, prefix: &str) {
    let s = sink(store, prefix);
    s.ensure_table(&spec()).await.unwrap();
    s.ensure_table(&spec()).await.unwrap();
    // Commits at 10:00 and 30:00 (the next day).
    let first = log(&schema(), &[(10, vec![1, 2]), (30, vec![3])], "a");
    assert!(matches!(
        append(&s, first.clone(), 1).await,
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(s.files(&items()).await.unwrap().len(), 2, "a file per day");
    assert_eq!(append(&s, first, 1).await, CommitOutcome::SkippedCovered);
    let owner = sink(store, prefix);
    append(&owner, log(&schema(), &[(40, vec![4])], "b"), 2).await;
    assert_eq!(
        append(&s, log(&schema(), &[(50, vec![5])], "z"), 1).await,
        CommitOutcome::Fenced { current_epoch: 2 }
    );
    let delta = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
            "note",
            V::Text,
            "text",
        ))],
    };
    let before = owner.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!(
        s.evolve(&items(), &delta, 1).await.unwrap(),
        EvolveOutcome::Fenced { current_epoch: 2 }
    );
    assert_eq!(
        owner.marker_doc(&items()).await.unwrap().unwrap(),
        before,
        "a fenced evolve writes nothing"
    );
    assert_eq!(
        owner.evolve(&items(), &delta, 2).await.unwrap(),
        EvolveOutcome::Applied
    );
    let fresh = sink(store, prefix);
    let state = fresh.table_state(&items()).await.unwrap();
    assert!(state.schema.unwrap().field_with_name("note").is_ok());
    assert_eq!(
        state.marker.unwrap().committed_position,
        SourcePosition::Pg(Lsn(40))
    );
    assert_eq!(ids(&events(&fresh, &items()).await), [1, 2, 3, 4]);
    // A reposition (back to 35) stores its own position and keeps the sequence: no file.
    let shape = log(&schema(), &[], "");
    let reposition = TableChangeLog::marker_only(
        items(),
        shape.schema.clone(),
        shape.identifier.clone(),
        SourcePosition::Pg(Lsn(35)),
        true,
    );
    let files = fresh.files(&items()).await.unwrap();
    assert!(matches!(
        append(&fresh, reposition, 2).await,
        CommitOutcome::Committed { version: 2, .. }
    ));
    let (doc, _) = fresh.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!((doc.sequence, doc.pending), (2, None));
    let marker = fresh.table_state(&items()).await.unwrap().marker.unwrap();
    assert_eq!(marker.committed_position, SourcePosition::Pg(Lsn(35)));
    assert_eq!(marker.pin, None);
    assert_eq!(
        fresh.files(&items()).await.unwrap(),
        files,
        "no file written"
    );
}

/// A file above the multipart threshold (16 MiB), written as a multipart upload: a failed one is
/// aborted, the retry writes it whole. And tables with names that need escaping, their keys on
/// the store in the Hive layout.
pub async fn multipart_and_escaped_names(store: &Arc<dyn ObjectStore>, prefix: &str) {
    let faulty = Arc::new(Faulty::new(Arc::clone(store)));
    let counted: Arc<dyn ObjectStore> = faulty.clone();
    let odd = TableRef::new("a/b ~c", "d.e%f");
    let table = TableSchema::new(
        odd.clone(),
        vec![
            ColumnSchema::new("id", V::Int64, "bigint").not_null(),
            ColumnSchema::new("doc", V::Text, "text"),
        ],
        vec!["id".into()],
    )
    .unwrap();
    let s = ObjectSink::new(
        Arc::clone(&counted),
        ObjectSinkConfig {
            pipeline_id: "p".into(),
            prefix: prefix.into(),
            encoding: Encoding::Jsonl,
            compression: Compression::None,
            location: String::new(),
        },
    )
    .unwrap();
    s.ensure_table(&TableSpec::new(&table, vec![]).unwrap())
        .await
        .unwrap();
    s.ensure_table(&spec()).await.unwrap();
    // 2,000 rows of 10 KiB: a 20 MiB JSON lines file, written in parts.
    let doc = "x".repeat(10 * 1024);
    let big = log(&table, &[(10, (0..2000).collect())], &doc);
    faulty.fail_parts.store(true, Ordering::SeqCst);
    let e = try_append(&s, big.clone(), 1).await.unwrap_err();
    assert!(e.is_transient(), "{e}");
    assert_eq!(faulty.multipart.load(Ordering::SeqCst), 1);
    assert_eq!(
        faulty.aborted.load(Ordering::SeqCst),
        1,
        "the upload is aborted"
    );
    assert!(
        s.files(&odd).await.unwrap().is_empty(),
        "no file is visible"
    );
    faulty.fail_parts.store(false, Ordering::SeqCst);
    assert!(matches!(
        append(&s, big, 1).await,
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(
        faulty.multipart.load(Ordering::SeqCst),
        2,
        "the file is written in parts"
    );
    // `/` and `~` escaped as `~XX` (and `%`, so no reader decodes a name), the rest kept.
    let key = "a~2Fb ~7Ec/d.e~25f/dt=1970-01-01/part-00000000000000000001-e0000000001.jsonl";
    let files = s.files(&odd).await.unwrap();
    assert_eq!(files, [key]);
    let stored: Vec<String> = store
        .list(Some(&Path::from(prefix)))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    assert!(
        stored.contains(&format!("{prefix}/{key}")),
        "the store's keys: {stored:?}"
    );
    assert!(
        stored.contains(&format!(
            "{prefix}/a~2Fb ~7Ec/d.e~25f/_data_avalanche/marker"
        )),
        "the store's keys: {stored:?}"
    );
    let bytes = s.read(&files[0]).await.unwrap();
    assert!(
        bytes.len() > 16 * 1024 * 1024,
        "{} bytes: past the multipart threshold",
        bytes.len()
    );
    assert_eq!(bytes.iter().filter(|b| **b == b'\n').count(), 2000);
    let mut held = s.held_tables().await.unwrap();
    held.sort_by_key(ToString::to_string);
    assert_eq!(held, [odd, items()]);
}

/// Our own commit, answered with an error, lands late: just after the writer's retry of the same
/// log claimed the marker and deleted the pending file. The claim raises the marker's claim count,
/// so its bytes change, and with them the version, on every store (S3's ETag is the content's
/// hash): the late commit loses, and the retry writes the events again (S-M19e.7).
pub async fn a_late_commit_of_our_own(store: &Arc<dyn ObjectStore>, prefix: &str) {
    let faulty = Arc::new(Faulty::new(Arc::clone(store)));
    let held: Arc<dyn ObjectStore> = faulty.clone();
    let s = sink(&held, prefix);
    s.ensure_table(&spec()).await.unwrap();
    append(&s, log(&schema(), &[(10, vec![1])], "a"), 1).await;
    faulty.hold_commits.store(1, Ordering::SeqCst);
    let l = log(&schema(), &[(20, vec![2])], "a");
    let e = try_append(&s, l.clone(), 1).await.unwrap_err();
    assert!(e.is_transient(), "{e}");
    let outcome = append(&s, l, 1).await;
    assert_eq!(
        *faulty.late_landed.lock().unwrap(),
        Some(false),
        "the late commit lost to the claim"
    );
    assert_eq!(ids(&events(&s, &items()).await), [1, 2], "each event once");
    assert!(
        matches!(outcome, CommitOutcome::Committed { version: 2, .. }),
        "{outcome:?}"
    );
    let (doc, _) = s.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!((doc.sequence, doc.pending), (2, None));
}

/// Two writers on one table: epoch 1, a node that lost its lease while stalled, and epoch 2, the
/// new owner, append the same source at once. Once the owner writes the marker, every append of
/// the zombie is fenced or loses, and the zombie must reach its fence; the table holds each event
/// once (by the reader's rule). The
/// owner reads 3 transactions past the zombie's, so it writes the marker at least once.
pub async fn two_writers(store: &Arc<dyn ObjectStore>, prefix: &str) {
    const ZOMBIE_TXNS: u64 = 12;
    const TXNS: u64 = 15;
    let zombie = Arc::new(sink(store, prefix));
    zombie.ensure_table(&spec()).await.unwrap();
    let owner = Arc::new(sink(store, prefix));
    // Transaction i inserts id i, committed at 10 i hours: the files span days.
    let txn = |i: u64| (10 * i, vec![i as i64]);
    let z = {
        let zombie = Arc::clone(&zombie);
        tokio::spawn(async move {
            let mut outcomes = vec![];
            'source: for i in 1..=ZOMBIE_TXNS {
                tokio::task::yield_now().await;
                let mut tries = 0;
                loop {
                    match try_append(&zombie, log(&schema(), &[txn(i)], "z"), 1).await {
                        Ok(o @ CommitOutcome::Fenced { .. }) => {
                            outcomes.push(o);
                            break 'source;
                        }
                        Ok(o) => {
                            outcomes.push(o);
                            continue 'source;
                        }
                        // A lost race; a run of them fails the test, it doesn't end the zombie.
                        Err(e) if e.is_transient() && tries < 20 => tries += 1,
                        Err(e) => panic!("the zombie's append: {e}"),
                    }
                }
            }
            // Its source done before the owner caught up (the owner's flushes the zombie
            // covered are skipped, unwritten), the stalled zombie sends its last flush again
            // until the owner's term reaches the marker: it must end fenced.
            let mut tries = 0;
            while !matches!(outcomes.last(), Some(CommitOutcome::Fenced { .. })) {
                match try_append(&zombie, log(&schema(), &[txn(ZOMBIE_TXNS)], "z"), 1).await {
                    Ok(o @ CommitOutcome::Fenced { .. }) => outcomes.push(o),
                    Ok(CommitOutcome::SkippedCovered) if tries < 2_000 => tries += 1,
                    Err(e) if e.is_transient() && tries < 2_000 => tries += 1,
                    Ok(o) => panic!("the zombie's replay, not fenced: {o:?}"),
                    Err(e) => panic!("the zombie's replay: {e}"),
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            outcomes
        })
    };
    let o = {
        let owner = Arc::clone(&owner);
        tokio::spawn(async move {
            // The owner takes over once the zombie committed twice, and replays the source
            // from the start, three transactions a flush.
            for _ in 0..10_000 {
                let (doc, _) = owner.marker_doc(&items()).await.unwrap().unwrap();
                if doc.sequence >= 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            for first in (1..=TXNS).step_by(3) {
                let txns: Vec<_> = (first..first + 3).map(txn).collect();
                let mut tries = 0;
                loop {
                    match try_append(&owner, log(&schema(), &txns, "o"), 2).await {
                        Ok(CommitOutcome::Fenced { current_epoch }) => {
                            panic!("the owner fenced by {current_epoch}")
                        }
                        Ok(_) => break,
                        Err(e) if e.is_transient() && tries < 20 => tries += 1,
                        Err(e) => panic!("the owner's append: {e}"),
                    }
                }
            }
        })
    };
    let outcomes = z.await.unwrap();
    o.await.unwrap();
    // The zombie is fenced, and stops at its first fence; nothing it did after is counted.
    assert!(
        matches!(outcomes.last(), Some(CommitOutcome::Fenced { .. })),
        "the zombie was never fenced: {outcomes:?}"
    );
    assert!(
        outcomes[..outcomes.len().saturating_sub(1)]
            .iter()
            .all(|o| !matches!(o, CommitOutcome::Fenced { .. })),
        "{outcomes:?}"
    );
    let (doc, _) = owner.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!((doc.owner_epoch, doc.pending), (2, None));
    let state = owner.table_state(&items()).await.unwrap();
    assert_eq!(
        state.marker.unwrap().committed_position,
        SourcePosition::Pg(Lsn(10 * TXNS))
    );
    let mut got = ids(&committed_events(&owner, &items()).await);
    got.sort_unstable();
    assert_eq!(
        got,
        (1..=TXNS as i64).collect::<Vec<_>>(),
        "each event once"
    );
}
