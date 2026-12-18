//! Scenarios on one store, under one prefix: what the store's conditional writes, listings and
//! multipart uploads must do for the protocol (probe O1). `stores.rs` runs them on RustFS,
//! Azurite and GCS; `local` runs them in memory.

use std::sync::Arc;

use data_avalanche_codec::Encoding;
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, CommitMarker, CommitOutcome,
    EvolveOutcome, Op, PositionRange, Row, SchemaChange, SchemaDelta, Sink, SourcePosition,
    SourceSeq, TableChangeLog, TableRef, TableSchema, TableSpec,
};
use data_avalanche_pipeline::{Lineage, TableLog};
use data_avalanche_sink_object::{Compression, ObjectSink, ObjectSinkConfig};
use object_store::ObjectStore;

use crate::common::{events, items, schema, sink, spec};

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
    let m = CommitMarker {
        owner_epoch: epoch,
        committed_position: l.position.end.clone(),
        pipeline_id: "p".into(),
        pin: l.pin(),
        snapshot: l.step.clone(),
    };
    s.append(l, m).await.unwrap()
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

/// Appends across two days, a replay, a zombie, an added column.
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
}

/// A file above the multipart threshold (16 MiB), and tables with names that need escaping.
pub async fn multipart_and_escaped_names(store: &Arc<dyn ObjectStore>, prefix: &str) {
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
        Arc::clone(store),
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
    append(&s, big, 1).await;
    let files = s.files(&odd).await.unwrap();
    assert_eq!(files.len(), 1);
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
