//! M19b: a changelog pipeline into Delta. A transaction larger than a slice is appended in
//! slices; a crash after the first leaves it in part, and the restart appends the rest: every
//! event once, in source order. M19c: a snapshot chunk appended before a crash lands once
//! (DA-SINK-23): every row once, and the rows of the chunk that landed before a later delete of
//! one of them sort before it, in `_seq` order. This test doesn't pin where a snapshot row stands
//! (DA-FLOW-10): the chunks the restarted run reads race the stream's replay of what committed
//! while the pipeline was down, so whether a change to a row of a later chunk is applied before
//! the chunk is emitted isn't fixed. The placement is pinned where it is deterministic: the
//! worker tests of the GTID chain and the unit tests of `made_order`; the PostgreSQL
//! `(_lsn, _seq)` order isn't exercised here, the events are read by `_seq` alone. M20a: a
//! table without a primary key is logged from the stream on, never copied.

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use data_avalanche_testkit::require_it;

use crate::harness::{Doc, E2e, Options, Source, eventually};

/// The table's events as (`_op`, `id`), in `_seq` order.
async fn events(e: &E2e, table: &str) -> Vec<(String, i64)> {
    let Some(b) = e
        .lake()
        .events(&e.table(table))
        .await
        .expect("the lake reads")
    else {
        return vec![];
    };
    let ops = b.column_by_name("_op").expect("an _op column");
    let ops =
        ArrayFormatter::try_new(ops.as_ref(), &FormatOptions::default()).expect("a formatter");
    let ids = b.column_by_name("id").expect("an id column");
    let ids = ids.as_primitive::<Int64Type>();
    (0..b.num_rows())
        .map(|r| (ops.value(r).to_string(), ids.value(r)))
        .collect()
}

#[tokio::test]
async fn a_changelog_pipeline_appends_each_event_once_across_a_crash() {
    require_it!();
    let e = E2e::new(
        "changelog_crash",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: never }",
            sink: ", write_mode: changelog, max_transaction_batch_rows: 40",
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_CRASH", "sink_committed:1")]);
    p.ready().await;
    e.streaming().await;
    // One transaction of 100 inserts, 33 updates and 10 deletes: four slices of 40 or fewer.
    e.exec(&format!(
        "BEGIN; {}; UPDATE items SET doc = 'changed' WHERE id % 3 = 0; \
         DELETE FROM items WHERE id % 10 = 0; COMMIT",
        e.series("items", 100, Doc::Row)
    ))
    .await;
    let status = p.exit().await;
    assert!(!status.success(), "aborted at the crash point: {status}");
    let landed = events(&e, "items").await.len();
    assert_eq!(landed, 40, "the first slice landed");

    let mut p = e.start(&[]);
    p.ready().await;
    eventually("every event", Duration::from_secs(60), || async {
        events(&e, "items").await.len() >= 143
    })
    .await;
    e.exec("INSERT INTO items VALUES (101, 'after')").await;
    eventually("the next transaction", Duration::from_secs(60), || async {
        events(&e, "items").await.len() >= 144
    })
    .await;
    let all = events(&e, "items").await;
    assert_eq!(all.len(), 144, "each event once");
    let mut ops: BTreeMap<&str, usize> = BTreeMap::new();
    for (op, _) in &all {
        *ops.entry(op.as_str()).or_default() += 1;
    }
    assert_eq!(ops, BTreeMap::from([("D", 10), ("I", 101), ("U", 33)]));
    // Each key's events in its source order.
    let mut per_key: BTreeMap<i64, String> = BTreeMap::new();
    for (op, id) in &all {
        per_key.entry(*id).or_default().push_str(op);
    }
    for id in 1..=100 {
        let want = match (id % 3 == 0, id % 10 == 0) {
            (false, false) => "I",
            (true, false) => "IU",
            (false, true) => "ID",
            (true, true) => "IUD",
        };
        assert_eq!(per_key[&id], want, "key {id}");
    }
    // And across keys: on MySQL and MariaDB the rows of one binlog rows event take their index
    // in `_seq` (DA-FLOW-9).
    let inserted: Vec<i64> = all
        .iter()
        .filter(|(o, _)| o == "I")
        .map(|(_, id)| *id)
        .collect();
    assert_eq!(inserted, (1..=101).collect::<Vec<_>>(), "in source order");
    assert_eq!(all.last(), Some(&("I".to_owned(), 101)));
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

#[tokio::test]
async fn a_snapshot_chunk_lands_once_across_a_crash() {
    require_it!();
    let e = E2e::new(
        "changelog_chunk",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: initial, chunk_size: 4 }",
            sink: ", write_mode: changelog",
            ..Options::default()
        },
    )
    .await;
    e.exec(&e.series("items", 10, Doc::Row)).await;
    // The first commit is the first chunk's append; the crash comes before its progress is saved.
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_CRASH", "sink_committed:1")]);
    let status = p.exit().await;
    assert!(!status.success(), "aborted at the crash point: {status}");
    assert_eq!(events(&e, "items").await.len(), 4, "the first chunk landed");
    e.exec("DELETE FROM items WHERE id = 2").await;

    let mut p = e.start(&[]);
    p.ready().await;
    eventually(
        "every row and the delete",
        Duration::from_secs(60),
        || async { events(&e, "items").await.len() >= 11 },
    )
    .await;
    e.exec("INSERT INTO items VALUES (11, 'after')").await;
    eventually("the insert", Duration::from_secs(60), || async {
        events(&e, "items").await.len() >= 12
    })
    .await;
    let all = events(&e, "items").await;
    assert_eq!(all.len(), 12, "each row once: {all:?}");
    let snapshot: Vec<i64> = {
        let mut ids: Vec<i64> = all
            .iter()
            .filter(|(o, _)| o == "r")
            .map(|(_, id)| *id)
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(snapshot, (1..=10).collect::<Vec<_>>());
    // In `_seq` order the first chunk's rows come before the delete made after it, and the
    // insert after everything.
    let at = |op: &str, id: i64| all.iter().position(|(o, i)| o == op && *i == id).unwrap();
    for id in 1..=4 {
        assert!(at("r", id) < at("D", 2), "r {id}: {all:?}");
    }
    assert_eq!(all.last(), Some(&("I".to_owned(), 11)));
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// M20a: a table without a primary key in a changelog pipeline. The rows it held before the
/// pipeline started aren't copied; each change after is logged once, a duplicate row's included,
/// and so is a TRUNCATE. On PostgreSQL it needs REPLICA IDENTITY FULL (or USING INDEX): a keyless
/// table without it is left out of the publication, so its own UPDATEs still work at the source.
#[tokio::test]
async fn a_keyless_table_is_logged_from_the_stream_on() {
    require_it!();
    let e = E2e::new(
        "changelog_keyless",
        "CREATE TABLE items (id bigint, doc text);
         CREATE TABLE plain (id bigint, doc text);
         INSERT INTO plain VALUES (1, 'a');",
        Options {
            tables: ", snapshots: { mode: initial }",
            sink: ", write_mode: changelog",
            ..Options::default()
        },
    )
    .await;
    let pg = matches!(e.source, Source::Postgres { .. });
    if pg {
        e.exec("ALTER TABLE items REPLICA IDENTITY FULL").await;
    }
    e.exec("INSERT INTO items VALUES (1, 'before'), (2, 'before')")
        .await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;
    e.exec("INSERT INTO items VALUES (3, 'x'), (3, 'x')").await;
    e.exec("UPDATE items SET doc = 'y' WHERE id = 3").await;
    e.exec("DELETE FROM items WHERE id = 1").await;
    e.exec("TRUNCATE items").await;
    e.exec("INSERT INTO items VALUES (4, 'after')").await;
    if pg {
        // Published without a full identity, this would fail: "cannot update table".
        e.exec("UPDATE plain SET doc = 'b'").await;
    }
    eventually("every change", Duration::from_secs(60), || async {
        events(&e, "items").await.len() >= 7
    })
    .await;
    let all = events(&e, "items").await;
    let ops: Vec<&str> = all.iter().map(|(o, _)| o.as_str()).collect();
    assert_eq!(ops, ["I", "I", "U", "U", "D", "T", "I"], "{all:?}");
    let ids: Vec<i64> = all
        .iter()
        .filter(|(o, _)| o != "T")
        .map(|(_, id)| *id)
        .collect();
    assert_eq!(
        ids,
        [3, 3, 3, 3, 1, 4],
        "the rows from before weren't copied"
    );
    assert!(e.snapshot("items").await.is_none(), "no snapshot");
    if pg {
        let plain = e.lake().events(&e.table("plain")).await.expect("reads");
        assert!(plain.is_none(), "plain isn't tracked");
    }
    assert!(p.terminate().await.success());
    e.cleanup().await;
}
