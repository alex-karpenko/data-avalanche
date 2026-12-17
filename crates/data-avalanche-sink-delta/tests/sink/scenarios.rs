//! The delta-capability probes (P1–P5, P7a) as scenarios of the sink, run on any location.

use data_avalanche_core::{
    ColumnSchema, ColumnValueType, CommitOutcome, EvolveOutcome, SchemaChange, SchemaDelta, Sink,
    TableRef, TableSchema, TableSpec,
};
use data_avalanche_sink_delta::{DeltaLocation, TableDefaults};
use deltalake::DeltaTable;
use deltalake::logstore::object_store::{ObjectStore, ObjectStoreExt};
use futures_util::TryStreamExt;

use crate::common::{commit, cs, deletes, items, lsn, owned, rows, schema, sink, spec, upserts};

/// A handle on the sink's table as another writer (an external engine) would open it.
async fn foreign(location: &DeltaLocation) -> DeltaTable {
    let url = location.table_url(&items()).unwrap();
    let mut t = DeltaTable::try_from_url_with_storage_options(
        url,
        location.storage_options(std::env::vars()),
    )
    .await
    .unwrap();
    t.load().await.unwrap();
    t
}

/// P1 and P2: updates, deletes and inserts land in one version; a replay is skipped by the guard,
/// and the same sets on a fresh table give the same content.
pub async fn mirror_and_replay(location: DeltaLocation) {
    let s = sink(location.clone(), TableDefaults::default());
    s.ensure_table(&spec()).await.unwrap();
    let first = cs(
        10,
        vec![upserts(
            &[(1, Some("a")), (2, Some("b")), (3, Some("c"))],
            None,
        )],
        vec![],
    );
    let second = cs(
        20,
        vec![upserts(&[(1, Some("A")), (4, Some("d"))], None)],
        vec![deletes(&[2])],
    );
    let CommitOutcome::Committed { version: v1, .. } = commit(&s, first.clone(), 1).await else {
        panic!("first commit")
    };
    assert!(matches!(
        commit(&s, second.clone(), 1).await,
        CommitOutcome::Committed { version, .. } if version == v1 + 1
    ));
    let want = owned(&[(1, Some("A")), (3, Some("c")), (4, Some("d"))]);
    assert_eq!(rows(&s).await, want);
    assert_eq!(commit(&s, first, 1).await, CommitOutcome::SkippedCovered);
    assert_eq!(rows(&s).await, want);
    let stats = s.stats();
    assert_eq!((stats.commits, stats.skipped), (2, 1));
    assert_eq!(
        (stats.rows_inserted, stats.rows_updated, stats.rows_deleted),
        (4, 1, 1)
    );
    // A new process (a fresh sink) reads the marker back.
    let state = sink(location, TableDefaults::default())
        .table_state(&items())
        .await
        .unwrap();
    let marker = state.marker.unwrap();
    assert_eq!(
        (marker.owner_epoch, marker.committed_position),
        (1, lsn(20))
    );
    assert_eq!(state.schema.unwrap(), spec().schema);
}

/// P3 and P4 (the M4 exit): a foreign OPTIMIZE doesn't disarm the fence or the guard.
pub async fn fence_and_guard_survive_a_foreign_optimize(location: DeltaLocation) {
    let owner = sink(location.clone(), TableDefaults::default());
    owner.ensure_table(&spec()).await.unwrap();
    for (end, id) in [(10, 1), (20, 2), (30, 3)] {
        commit(
            &owner,
            cs(end, vec![upserts(&[(id, Some("v"))], None)], vec![]),
            7,
        )
        .await;
    }
    let (optimized, metrics) = foreign(&location).await.optimize().await.unwrap();
    assert!(metrics.num_files_removed > 1, "{metrics:?}");
    drop(optimized);
    let fresh = sink(location, TableDefaults::default());
    let marker = fresh.table_state(&items()).await.unwrap().marker.unwrap();
    assert_eq!(
        (marker.owner_epoch, marker.committed_position),
        (7, lsn(30))
    );
    // A zombie of epoch 6 is fenced; a replay of an old range is skipped.
    let zombie = cs(40, vec![upserts(&[(9, Some("zombie"))], None)], vec![]);
    assert_eq!(
        commit(&fresh, zombie, 6).await,
        CommitOutcome::Fenced { current_epoch: 7 }
    );
    let replay = cs(20, vec![upserts(&[(2, Some("old"))], None)], vec![]);
    assert_eq!(
        commit(&fresh, replay, 7).await,
        CommitOutcome::SkippedCovered
    );
    assert_eq!(
        rows(&fresh).await,
        owned(&[(1, Some("v")), (2, Some("v")), (3, Some("v"))])
    );
}

/// P5: a truncate clears the table before the set's rows; a replay of it after later commits is
/// skipped.
pub async fn truncate_then_rows(location: DeltaLocation) {
    let s = sink(location, TableDefaults::default());
    s.ensure_table(&spec()).await.unwrap();
    commit(
        &s,
        cs(
            10,
            vec![upserts(&[(1, Some("a")), (2, Some("b"))], None)],
            vec![],
        ),
        1,
    )
    .await;
    let mut t = cs(
        20,
        vec![upserts(&[(3, Some("c"))], None)],
        vec![deletes(&[1])],
    );
    t.truncate = true;
    let before = s.stats();
    commit(&s, t.clone(), 1).await;
    assert_eq!(rows(&s).await, owned(&[(3, Some("c"))]));
    let after = s.stats();
    // The truncate's DELETE counts: it removed the one file holding rows 1 and 2.
    assert_eq!(
        (
            after.files_removed - before.files_removed,
            after.rows_deleted - before.rows_deleted,
            after.rows_inserted - before.rows_inserted,
        ),
        (1, 2, 1)
    );
    let mut clear = cs(30, vec![], vec![]);
    clear.truncate = true;
    commit(&s, clear, 1).await;
    assert_eq!(rows(&s).await, vec![]);
    commit(
        &s,
        cs(40, vec![upserts(&[(4, Some("d"))], None)], vec![]),
        1,
    )
    .await;
    assert_eq!(commit(&s, t, 1).await, CommitOutcome::SkippedCovered);
    assert_eq!(rows(&s).await, owned(&[(4, Some("d"))]));
}

/// P7a and the Delta evolution contract: ADD COLUMN applies and the pre-evolution set shape still
/// commits (the new column is NULL); a drop is a soft-drop, written NULL from then on.
pub async fn evolution(location: DeltaLocation) {
    let s = sink(location, TableDefaults::default());
    s.ensure_table(&spec()).await.unwrap();
    commit(
        &s,
        cs(10, vec![upserts(&[(1, Some("a"))], None)], vec![]),
        1,
    )
    .await;
    let add = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
            "n",
            ColumnValueType::Int32,
            "integer",
        ))],
    };
    assert_eq!(
        s.evolve(&items(), &add, 1).await.unwrap(),
        EvolveOutcome::Applied
    );
    commit(
        &s,
        cs(20, vec![upserts(&[(2, Some("b"))], None)], vec![]),
        1,
    )
    .await;
    let content = s.content(&items()).await.unwrap().unwrap();
    assert_eq!(
        content.schema().field(content.num_columns() - 1).name(),
        "n"
    );
    assert_eq!(content.column_by_name("n").unwrap().null_count(), 2);
    let drop = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::DropColumn("doc".into())],
    };
    assert!(matches!(
        s.evolve(&items(), &drop, 1).await.unwrap(),
        EvolveOutcome::Degraded { .. }
    ));
    let mut narrow = cs(30, vec![], vec![]);
    let fields: Vec<_> = narrow
        .schema
        .fields()
        .iter()
        .filter(|f| f.name() != "doc")
        .cloned()
        .collect();
    narrow.schema = std::sync::Arc::new(arrow_schema::Schema::new(fields));
    let batch = upserts(&[(1, None)], None);
    narrow.upserts = vec![batch.project(&[0, 2, 3, 4, 5, 6, 7]).unwrap()];
    commit(&s, narrow, 1).await;
    assert_eq!(rows(&s).await, owned(&[(1, None), (2, Some("b"))]));
}

/// Unchanged TOAST cells keep the stored value; a set that changes no row still moves the marker.
pub async fn masks_and_empty_sets(location: DeltaLocation) {
    let s = sink(location, TableDefaults::default());
    s.ensure_table(&spec()).await.unwrap();
    commit(
        &s,
        cs(10, vec![upserts(&[(1, Some("big"))], None)], vec![]),
        1,
    )
    .await;
    let masked = upserts(&[(1, None), (2, None)], Some(&[true, true]));
    commit(&s, cs(20, vec![masked], vec![]), 1).await;
    assert_eq!(rows(&s).await, owned(&[(1, Some("big")), (2, None)]));
    for (end, set) in [
        (30, cs(30, vec![], vec![])),
        (40, cs(40, vec![], vec![deletes(&[99])])),
    ] {
        assert!(matches!(
            commit(&s, set, 1).await,
            CommitOutcome::Committed { .. }
        ));
        let marker = s.table_state(&items()).await.unwrap().marker.unwrap();
        assert_eq!(marker.committed_position, lsn(end));
    }
}

/// The table name the escaped-name scenario uses by default: `%` and `/` are escaped (`~XX`,
/// Q-M4-5), a space and non-ASCII text are kept.
pub fn odd_names() -> TableRef {
    TableRef::new("sales 50%", "a/b.ü")
}

/// A table whose names need escaping: it is written and read back, and a fresh sink finds it.
pub async fn escaped_names(location: DeltaLocation, odd: TableRef) -> TableRef {
    let odd_schema =
        TableSchema::new(odd.clone(), schema().columns().to_vec(), vec!["id".into()]).unwrap();
    let s = sink(location.clone(), TableDefaults::default());
    s.ensure_table(&TableSpec::new(&odd_schema, vec![]).unwrap())
        .await
        .unwrap();
    let mut c = cs(10, vec![upserts(&[(1, Some("a"))], None)], vec![]);
    c.table = odd.clone();
    assert!(matches!(
        commit(&s, c, 1).await,
        CommitOutcome::Committed { .. }
    ));
    assert_eq!(s.content(&odd).await.unwrap().unwrap().num_rows(), 1);
    let state = sink(location, TableDefaults::default())
        .table_state(&odd)
        .await
        .unwrap();
    assert!(state.exists);
    assert_eq!(state.marker.unwrap().committed_position, lsn(10));
    odd
}

/// Removes every object of the table, as an operator dropping it does.
async fn drop_table(location: &DeltaLocation) {
    let store = foreign(location).await.log_store().object_store(None);
    let objects: Vec<_> = store.list(None).try_collect().await.unwrap();
    for o in objects {
        store.delete(&o.location).await.unwrap();
    }
}

/// Another writer drops the table, re-creates it and commits past the live handle's version.
/// Brought forward incrementally, the handle would hold the old table's files and miss the new
/// one's first commits (Q-M6b-8). The sink sees the log is another log and re-opens the table, so
/// an upsert of a key in a file the old view lacks updates it rather than adding it twice.
pub async fn recreated_past_a_live_handle(location: DeltaLocation) {
    let s = sink(location.clone(), TableDefaults::default());
    s.ensure_table(&spec()).await.unwrap();
    for (end, id) in [(10, 1), (20, 2), (30, 3)] {
        commit(
            &s,
            cs(end, vec![upserts(&[(id, Some("a"))], None)], vec![]),
            1,
        )
        .await;
    }
    drop_table(&location).await;
    let other = sink(location, TableDefaults::default());
    other.ensure_table(&spec()).await.unwrap();
    for id in 1..=6 {
        commit(
            &other,
            cs(
                id as u64 * 10,
                vec![upserts(&[(id, Some("o"))], None)],
                vec![],
            ),
            1,
        )
        .await;
    }
    let out = commit(
        &s,
        cs(
            1000,
            vec![upserts(&[(2, Some("re")), (9, Some("re"))], None)],
            vec![],
        ),
        1,
    )
    .await;
    assert!(matches!(out, CommitOutcome::Committed { .. }), "{out:?}");
    assert_eq!(
        rows(&s).await,
        owned(&[
            (1, Some("o")),
            (2, Some("re")),
            (3, Some("o")),
            (4, Some("o")),
            (5, Some("o")),
            (6, Some("o")),
            (9, Some("re")),
        ])
    );
}

/// One changelog transaction of `items`: inserts of `ids` (doc `d<id>`), identity 5 below its
/// commit. With `split`, the accumulator splits after that many rows: the slice comes first.
fn change_log(
    xid: u64,
    commit: u64,
    ids: &[i64],
    split: Option<u64>,
) -> Vec<data_avalanche_core::TableChangeLog> {
    use data_avalanche_core::{
        CdcEvent, ColumnValue, Op, Row, SourceSeq, TableChanges, TransactionBoundary, WriteMode,
    };
    use data_avalanche_pipeline::{
        Accumulator, AccumulatorError, Flush, FlushPolicy, FlushReason, Lineage, TxnLimits,
    };
    let now = std::time::Instant::now();
    let never = FlushPolicy {
        seconds: None,
        rows: None,
        bytes: None,
    };
    let lineage = Lineage {
        source_db: "db".into(),
        pipeline: "p".into(),
    };
    let mut acc = Accumulator::new(lineage, never, lsn(commit - 10), WriteMode::Changelog);
    acc.set_txn_limits(TxnLimits {
        batch_rows: split,
        buffer_bytes: 1 << 30,
    });
    acc.add_table(schema(), &[]).unwrap();
    let mut logs = Vec::new();
    let mut take = |f: Flush| {
        for c in f.into_changes().0 {
            let TableChanges::Log(log) = c else {
                panic!("a changelog pipeline flushes logs")
            };
            logs.push(log);
        }
    };
    acc.begin(xid, lsn(commit - 5)).unwrap();
    for (i, id) in ids.iter().enumerate() {
        let e = CdcEvent {
            op: Op::Insert,
            table: items(),
            before: None,
            after: Some(Row(vec![
                ("id".into(), ColumnValue::Int64(*id)),
                ("doc".into(), ColumnValue::Text(format!("d{id}"))),
            ])),
            source_pos: lsn(commit - 5),
            change_seq: SourceSeq::Pg(data_avalanche_core::position::Lsn(commit * 10 + i as u64)),
            xid,
            commit_ts_micros: 0,
        };
        loop {
            match acc.apply(&e, now) {
                Ok(()) => break,
                Err(AccumulatorError::SplitRequired) => take(acc.split().unwrap()),
                Err(e) => panic!("{e}"),
            }
        }
        if acc.due(now) == Some(FlushReason::Split) {
            take(acc.split().unwrap());
        }
    }
    acc.commit(
        &TransactionBoundary {
            xid,
            commit_pos: lsn(commit),
            commit_ts_micros: 0,
            commit_seq: None,
        },
        now,
    )
    .unwrap();
    take(acc.flush());
    logs
}

async fn append(
    s: &data_avalanche_sink_delta::DeltaSink,
    log: data_avalanche_core::TableChangeLog,
) -> CommitOutcome {
    let marker = data_avalanche_core::CommitMarker {
        owner_epoch: 1,
        committed_position: log.position.end.clone(),
        pipeline_id: "p".into(),
        pin: log.pin(),
        snapshot: None,
    };
    s.append(log, marker).await.unwrap()
}

fn changelog_sink(location: DeltaLocation) -> data_avalanche_sink_delta::DeltaSink {
    data_avalanche_sink_delta::DeltaSink::new(data_avalanche_sink_delta::DeltaSinkConfig {
        pipeline_id: "p".into(),
        location,
        table: TableDefaults::default(),
        merge_memory_limit: None,
        write_mode: data_avalanche_core::WriteMode::Changelog,
    })
}

/// M19b on a store: a slice, a foreign OPTIMIZE, then a fresh sink (no cached marker) that finds
/// the marker and its pin past it, skips the replayed slice and lands the rest once.
pub async fn changelog_append_and_replay(location: DeltaLocation) {
    let s = changelog_sink(location.clone());
    s.ensure_table(&spec()).await.unwrap();
    // An earlier, complete transaction: the OPTIMIZE below needs two files to compact.
    let earlier = change_log(0, 50, &[0], None).pop().unwrap();
    assert!(matches!(
        append(&s, earlier).await,
        CommitOutcome::Committed { .. }
    ));
    let first = change_log(1, 100, &[1, 2, 3], Some(2));
    assert_eq!(first.len(), 2, "a slice and the rest");
    assert!(first[0].split.is_some());
    assert!(matches!(
        append(&s, first[0].clone()).await,
        CommitOutcome::Committed { .. }
    ));
    let (optimized, metrics) = foreign(&location).await.optimize().await.unwrap();
    assert!(metrics.num_files_removed > 1, "{metrics:?}");
    drop(optimized);
    let fresh = changelog_sink(location);
    let pin = fresh
        .table_state(&items())
        .await
        .unwrap()
        .marker
        .unwrap()
        .pin;
    assert_eq!(pin.map(|p| p.events), Some(2), "the pin, past the OPTIMIZE");
    let mut replay = change_log(1, 100, &[1, 2, 3], Some(2)).into_iter();
    assert_eq!(
        append(&fresh, replay.next().unwrap()).await,
        CommitOutcome::SkippedCovered
    );
    let rest = replay.next().unwrap();
    assert!(matches!(
        append(&fresh, rest.clone()).await,
        CommitOutcome::Committed { .. }
    ));
    assert_eq!(append(&fresh, rest).await, CommitOutcome::SkippedCovered);
    let next = change_log(2, 200, &[4], None).pop().unwrap();
    assert!(matches!(
        append(&fresh, next).await,
        CommitOutcome::Committed { .. }
    ));
    let events = fresh.events(&items()).await.unwrap().unwrap();
    let ids = events
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(ids, [0, 1, 2, 3, 4]);
}
