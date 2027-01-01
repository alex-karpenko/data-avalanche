//! The binlog stream against the target server (Data-Flow Phase 2b): transactions, positions and
//! resume; statements routed to signals, truncates and halts; table maps and row images checked;
//! heartbeats; and on MySQL compressed payloads, partial JSON, tagged GTIDs and XA.

use std::time::Duration;

use data_avalanche_core::{
    ChangeStream, Checkpoint, ColumnValue, HaltReason, Op, SourceError, SourcePosition, SourceSeq,
    StreamItem, TableSchema,
};
use data_avalanche_source_mysql::{Flavour, MySqlConnector, MySqlStream};
use data_avalanche_testkit::require_it;
use mysql_async::prelude::Queryable;

use crate::common::{admin_in, binlog_file, cleanup, connector, fresh, pipeline, target};

/// Items until `commits` transactions committed (keep-alives left out).
async fn items(s: &mut MySqlStream, commits: usize) -> Vec<StreamItem> {
    let mut out = vec![];
    let mut seen = 0;
    let mut deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while seen < commits {
        let item = tokio::time::timeout_at(deadline, s.next())
            .await
            .expect("an item within 20 s")
            .expect("the stream");
        if !matches!(item, StreamItem::KeepAlive(_)) {
            deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        }
        match item {
            StreamItem::KeepAlive(_) => continue,
            StreamItem::Commit(_) => seen += 1,
            _ => {}
        }
        out.push(item);
    }
    out
}

/// The first stream error, within 20 s (keep-alives don't extend the wait).
async fn error(s: &mut MySqlStream) -> SourceError {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Err(e) = s.next().await {
                return e;
            }
        }
    })
    .await
    .expect("an error within 20 s")
}

async fn shut(s: MySqlStream) {
    Box::new(s).close().await.expect("close");
}

/// `position` on `c`'s server, as a checkpoint records it.
async fn at(c: &MySqlConnector, position: SourcePosition) -> Checkpoint {
    Checkpoint {
        position,
        server: Some(c.server_identity().await.expect("the server's identity")),
    }
}

async fn open(c: &MySqlConnector, tables: &[TableSchema]) -> MySqlStream {
    let from = c.checkpoint_now().await.expect("position");
    c.open_stream(&from, tables).await.expect("stream")
}

fn changes(items: &[StreamItem]) -> Vec<(Op, Option<ColumnValue>)> {
    items
        .iter()
        .filter_map(|i| match i {
            StreamItem::Change(e) => {
                let image = e.after.as_ref().or(e.before.as_ref()).unwrap();
                Some((e.op, image.get("id").cloned()))
            }
            _ => None,
        })
        .collect()
}

fn commits(items: &[StreamItem]) -> Vec<SourcePosition> {
    items
        .iter()
        .filter_map(|i| match i {
            StreamItem::Commit(b) => Some(b.commit_pos.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn changes_arrive_as_transactions_and_resume_after_a_commit() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_txn",
        "CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10)); CREATE TABLE other (id INT PRIMARY KEY);",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    a.query_drop(
        "BEGIN; INSERT INTO t VALUES (1, 'a'), (2, 'b'); COMMIT;
         INSERT INTO other VALUES (1);
         UPDATE t SET v = 'c' WHERE id = 1;
         DELETE FROM t WHERE id = 2;",
    )
    .await
    .unwrap();
    let got = items(&mut s, 3).await;
    let one = Some(ColumnValue::Int32(1));
    let two = Some(ColumnValue::Int32(2));
    assert_eq!(
        changes(&got),
        [
            (Op::Insert, one.clone()),
            (Op::Insert, two.clone()),
            (Op::Update, one.clone()),
            (Op::Delete, two)
        ]
    );
    assert!(matches!(got[0], StreamItem::Begin { .. }));
    // Each Begin names its transaction as its changes' `source_pos` (S-M19a.3).
    let named: Vec<bool> = got
        .windows(2)
        .filter_map(|w| match w {
            [StreamItem::Begin { txn, .. }, StreamItem::Change(e)] => Some(txn == &e.source_pos),
            _ => None,
        })
        .collect();
    assert!(!named.is_empty() && named.iter().all(|n| *n), "{got:?}");
    // The update carries both images; the order key grows, equal only within a transaction.
    let events: Vec<_> = got
        .iter()
        .filter_map(|i| match i {
            StreamItem::Change(e) => Some(e.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        events[2].before.as_ref().unwrap().get("v"),
        Some(&ColumnValue::Text("a".into()))
    );
    assert!(events[0].change_seq <= events[1].change_seq);
    assert!(events[1].change_seq < events[2].change_seq);
    assert!(events[2].change_seq < events[3].change_seq);
    // Each commit covers the one before it.
    let pos = commits(&got);
    assert!(pos[1].covers(&pos[0]).unwrap() && pos[2].covers(&pos[1]).unwrap());
    // A row's position is its transaction's own; the commit's covers it.
    assert!(pos[0].covers(&events[0].source_pos).unwrap());
    assert_eq!(events[0].source_pos, events[1].source_pos);
    shut(s).await;
    // Resume after the second commit: the third transaction, once.
    let mut s = c
        .open_stream(&at(&c, pos[1].clone()).await, &tables)
        .await
        .unwrap();
    let again = items(&mut s, 1).await;
    assert_eq!(changes(&again), [(Op::Delete, Some(ColumnValue::Int32(2)))]);
    shut(s).await;
    cleanup(&n).await;
}

#[tokio::test]
async fn statements_route_to_signals_truncates_and_halts() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_ddl",
        "CREATE TABLE t (id INT PRIMARY KEY, v INT);
         CREATE TABLE gone (id INT PRIMARY KEY);
         CREATE TABLE parts (id INT PRIMARY KEY) PARTITION BY RANGE (id)
             (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE);
         CREATE TABLE emptied (id INT PRIMARY KEY);",
    )
    .await;
    let c = connector(&pipeline(&n, &["t", "gone", "parts", "emptied"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let cached_t = tables
        .iter()
        .find(|s| s.table().name == "t")
        .unwrap()
        .clone();
    let mut s = open(&c, &tables).await;
    a.query_drop(
        "ALTER TABLE t ADD COLUMN w VARCHAR(5) AFTER id;
         INSERT INTO t VALUES (1, 'x', 2);
         TRUNCATE emptied;
         DROP TABLE gone;
         ALTER TABLE parts DROP PARTITION p0;",
    )
    .await
    .unwrap();
    let got = items(&mut s, 5).await;
    let signal = got.iter().find_map(|i| match i {
        StreamItem::SchemaSignal { table, hint, .. } => Some((table.name.clone(), hint.clone())),
        _ => None,
    });
    let (table, hint) = signal.expect("a schema signal");
    assert_eq!(table, "t");
    // The pipeline's augment gets the answer the stream read.
    let (delta, now) = c.augment(&cached_t, &hint).await.unwrap();
    assert_eq!(delta.changes.len(), 1, "{:?}", delta.changes);
    assert_eq!(now.unwrap().columns()[1].name, "w");
    let row = got
        .iter()
        .find_map(|i| match i {
            StreamItem::Change(e) => e.after.clone(),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        row.get("w"),
        Some(&ColumnValue::Text("x".into())),
        "decoded by the new schema"
    );
    assert_eq!(row.get("v"), Some(&ColumnValue::Int32(2)));
    let truncated = got
        .iter()
        .any(|i| matches!(i, StreamItem::Truncate { tables, .. } if tables[0].name == "emptied"));
    assert!(truncated);
    let halts: Vec<(String, &str)> = got
        .iter()
        .filter_map(|i| match i {
            StreamItem::TableHalt { table, reason, .. } => {
                Some((table.name.clone(), reason.code()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        halts,
        [
            ("gone".to_owned(), "TABLE_DROPPED"),
            ("parts".to_owned(), "UNSAFE_DDL")
        ]
    );
    shut(s).await;
    cleanup(&n).await;
}

#[tokio::test]
async fn a_cut_over_swap_is_followed() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_swap",
        "CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 1);",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    // gh-ost: the shadow table gets the rows and the new column, then swaps in.
    a.query_drop(
        "CREATE TABLE _t_gho (id INT PRIMARY KEY, v INT, w INT);
         INSERT INTO _t_gho SELECT id, v, 7 FROM t;
         RENAME TABLE t TO _t_del, _t_gho TO t;
         INSERT INTO t VALUES (2, 2, 8);",
    )
    .await
    .unwrap();
    let got = items(&mut s, 2).await;
    assert!(
        got.iter()
            .any(|i| matches!(i, StreamItem::SchemaSignal { table, .. } if table.name == "t"))
    );
    assert_eq!(
        changes(&got),
        [(Op::Insert, Some(ColumnValue::Int32(2)))],
        "the shadow's own rows aren't tracked"
    );
    let row = got.iter().find_map(|i| match i {
        StreamItem::Change(e) => e.after.clone(),
        _ => None,
    });
    assert_eq!(row.unwrap().get("w"), Some(&ColumnValue::Int32(8)));
    shut(s).await;
    cleanup(&n).await;
}

#[tokio::test]
async fn a_table_map_or_row_image_the_schema_doesnt_read_halts_the_table() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_map",
        "CREATE TABLE stale (id INT PRIMARY KEY, v INT); CREATE TABLE minimal (id INT PRIMARY KEY, v INT);
         INSERT INTO minimal VALUES (1, 1);",
    )
    .await;
    let c = connector(&pipeline(&n, &["stale", "minimal"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    // The schema is behind the server: its statement is before the stream's start.
    a.query_drop("ALTER TABLE stale ADD COLUMN w INT")
        .await
        .unwrap();
    let mut s = open(&c, &tables).await;
    a.query_drop(
        "INSERT INTO stale VALUES (1, 1, 1);
         SET SESSION binlog_row_image = MINIMAL; UPDATE minimal SET v = 2 WHERE id = 1;
         SET SESSION binlog_row_image = FULL;",
    )
    .await
    .unwrap();
    let got = items(&mut s, 2).await;
    let halts: Vec<(String, String)> = got
        .iter()
        .filter_map(|i| match i {
            StreamItem::TableHalt {
                table,
                reason: HaltReason::SchemaMismatch { detail, .. },
                ..
            } => Some((table.name.clone(), detail.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(halts.len(), 2, "{halts:?}");
    assert!(halts[0].1.contains("3 columns, the schema 2"), "{halts:?}");
    assert!(halts[1].1.contains("isn't FULL"), "{halts:?}");
    assert!(changes(&got).is_empty());
    shut(s).await;
    cleanup(&n).await;
}

#[tokio::test]
async fn an_idle_stream_keeps_alive() {
    require_it!();
    let (n, _a) = fresh("stream_idle", "CREATE TABLE t (id INT PRIMARY KEY)").await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    let from = c.position_now().await.unwrap();
    // Other tests write meanwhile: a keep-alive comes from a heartbeat or a skipped write.
    let item = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let StreamItem::KeepAlive(p) = s.next().await.unwrap() {
                return p;
            }
        }
    })
    .await
    .expect("a keep-alive within 5 s at a 1 s heartbeat");
    assert!(item.covers(&from).unwrap() || from.covers(&item).unwrap());
    shut(s).await;
    cleanup(&n).await;
}

/// The first keep-alive within `within` that `accept` takes.
async fn kept_alive(
    s: &mut MySqlStream,
    within: Duration,
    accept: impl Fn(&SourcePosition) -> bool,
) -> SourcePosition {
    tokio::time::timeout(within, async {
        loop {
            match s.next().await.unwrap() {
                StreamItem::KeepAlive(p) if accept(&p) => return p,
                StreamItem::Change(e) => panic!("an untracked change: {e:?}"),
                _ => {}
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("a keep-alive within {within:?}"))
}

/// Transactions without tracked rows move the position on in keep-alives, long before a
/// heartbeat would (60 s here).
#[tokio::test]
async fn untracked_writes_keep_alive_before_a_heartbeat() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_untracked",
        "CREATE TABLE t (id INT PRIMARY KEY); CREATE TABLE u (id INT AUTO_INCREMENT PRIMARY KEY);",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ", heartbeat: 60s"));
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    a.query_drop("INSERT INTO u VALUES ()").await.unwrap();
    let after = c.position_now().await.unwrap();
    // Keep writing: keep-alives are at most one a second, so the one covering `after` may wait
    // for a later write.
    let db = n.db.clone();
    let writer = tokio::spawn(async move {
        let mut w = admin_in(&db).await;
        loop {
            w.query_drop("INSERT INTO u VALUES ()").await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    });
    let p = kept_alive(&mut s, Duration::from_secs(5), |p| {
        p.covers(&after).unwrap()
    })
    .await;
    writer.abort();
    assert!(p.covers(&after).unwrap(), "{p} covers {after}");
    shut(s).await;
    cleanup(&n).await;
}

/// MariaDB logs the rows a rollback undid in a transaction with non-transactional changes, then
/// `ROLLBACK TO` (a savepoint) or `ROLLBACK` (the savepoint came before its first logged row):
/// the stream drops them, and only the rows that stand arrive (DA-SRC-26). The MyISAM table's
/// rows are logged in a transaction of their own, first, and stand. MySQL without GTIDs logs none
/// of the undone rows; with GTIDs it refuses the transaction (`enforce_gtid_consistency`).
/// Measured on MySQL 8.4 and MariaDB 10.11–11.8.
#[tokio::test]
async fn a_rollback_drops_the_rows_it_undid() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_rollback",
        "CREATE TABLE t (id INT PRIMARY KEY) ENGINE = InnoDB;
         CREATE TABLE m (id INT PRIMARY KEY) ENGINE = MyISAM;",
    )
    .await;
    let c = connector(&pipeline(&n, &["t", "m"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let to_savepoint = "BEGIN; INSERT INTO t VALUES (1); SAVEPOINT s; INSERT INTO t VALUES (2);
         INSERT INTO m VALUES (2); ROLLBACK TO s; COMMIT;";
    let whole = "BEGIN; SAVEPOINT s; INSERT INTO t VALUES (3); INSERT INTO m VALUES (3);
         ROLLBACK TO s; COMMIT;";
    let nested = "BEGIN; INSERT INTO t VALUES (4); SAVEPOINT a; INSERT INTO t VALUES (5);
         SAVEPOINT b; INSERT INTO t VALUES (6); INSERT INTO m VALUES (6); ROLLBACK TO a;
         INSERT INTO t VALUES (7); COMMIT;";
    if target().flavour == Flavour::Mysql && target().replication == "gtid" {
        match a.query_drop(whole).await {
            Err(mysql_async::Error::Server(e)) => assert_eq!(e.code, 1785, "{e}"),
            other => panic!("refused expected, got {other:?}"),
        }
        let _ = a.query_drop("ROLLBACK").await;
        cleanup(&n).await;
        return;
    }
    // The ids that stand, and their transactions: the MyISAM row's own, then the rest.
    for (sql, want, commits) in [
        (to_savepoint, &[2, 1, 9, 9][..], 4),
        (whole, &[3, 9, 9][..], 3),
        (nested, &[6, 4, 7, 9, 9][..], 4),
    ] {
        let mut s = open(&c, &tables).await;
        a.query_drop(sql).await.unwrap();
        a.query_drop("INSERT INTO t VALUES (9); DELETE FROM t WHERE id = 9")
            .await
            .unwrap();
        let got = changes(&items(&mut s, commits).await);
        let ids: Vec<_> = got.iter().map(|(_, id)| id.clone()).collect();
        let want: Vec<_> = want.iter().map(|i| Some(ColumnValue::Int32(*i))).collect();
        assert_eq!(ids, want, "{sql}");
        shut(s).await;
    }
    cleanup(&n).await;
}

/// Held rows past `sink.max_transaction_buffer_bytes` (its floor, 16 MiB, V-110) go out, so a
/// rollback over them halts the stream as it did before the hold (DA-SRC-26). Only MariaDB holds.
#[tokio::test]
async fn a_rollback_past_the_hold_limit_halts() {
    require_it!();
    if target().flavour != Flavour::Mariadb {
        return;
    }
    let (n, mut a) = fresh(
        "stream_rollback_limit",
        "CREATE TABLE t (id INT PRIMARY KEY, v LONGTEXT) ENGINE = InnoDB;
         CREATE TABLE m (id INT PRIMARY KEY) ENGINE = MyISAM;",
    )
    .await;
    let mut p = pipeline(&n, &["t", "m"], "", "");
    p.sink.max_transaction_buffer_bytes = 16 << 20;
    let c = connector(&p);
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    a.query_drop(
        "BEGIN; INSERT INTO m VALUES (1); INSERT INTO t VALUES (1, 'a'); SAVEPOINT s;
         INSERT INTO t SELECT seq + 1, REPEAT('x', 1000000) FROM seq_1_to_24;
         ROLLBACK TO s; COMMIT;",
    )
    .await
    .unwrap();
    let e = error(&mut s).await;
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.starts_with("a savepoint rollback")
            && m.contains("can't tell which rows stand")),
        "{e}"
    );
    cleanup(&n).await;
}

#[tokio::test]
async fn mysql_payloads_partial_json_and_tagged_gtids() {
    require_it!();
    if target().flavour != Flavour::Mysql {
        return;
    }
    let (n, mut a) = fresh(
        "stream_mysql",
        "CREATE TABLE t (id INT PRIMARY KEY, j JSON); INSERT INTO t VALUES (1, '{\"a\": 1, \"b\": [1, 2]}');",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    let tagged = target().replication == "gtid";
    a.query_drop(
        "SET SESSION binlog_transaction_compression = ON;
         INSERT INTO t VALUES (2, '[]'), (3, '{}');
         SET SESSION binlog_transaction_compression = OFF;
         SET SESSION binlog_row_value_options = 'PARTIAL_JSON';
         UPDATE t SET j = JSON_SET(j, '$.a', 5, '$.b[1]', 9) WHERE id = 1;
         SET SESSION binlog_row_value_options = '';",
    )
    .await
    .unwrap();
    if tagged {
        a.query_drop(
            "SET gtid_next = 'AUTOMATIC:m7a'; INSERT INTO t VALUES (4, 'null'); SET gtid_next = 'AUTOMATIC';",
        )
        .await
        .unwrap();
    }
    let got = items(&mut s, if tagged { 3 } else { 2 }).await;
    let ids: Vec<_> = changes(&got).into_iter().map(|(_, id)| id).collect();
    assert_eq!(
        ids[..3],
        [
            Some(ColumnValue::Int32(2)),
            Some(ColumnValue::Int32(3)),
            Some(ColumnValue::Int32(1))
        ]
    );
    let updated = got
        .iter()
        .filter_map(|i| match i {
            StreamItem::Change(e) if e.op == Op::Update => e.after.clone(),
            _ => None,
        })
        .next()
        .unwrap();
    assert_eq!(
        updated.get("j"),
        Some(&ColumnValue::Json(serde_json::json!({"a": 5, "b": [1, 9]})))
    );
    if tagged {
        let last = commits(&got).pop().unwrap();
        assert!(last.untagged().contains(":m7a:"), "{last}");
        shut(s).await;
        // A tagged set resumes.
        let mut s = c.open_stream(&at(&c, last).await, &tables).await.unwrap();
        a.query_drop("INSERT INTO t VALUES (5, 'null')")
            .await
            .unwrap();
        assert_eq!(
            changes(&items(&mut s, 1).await),
            [(Op::Insert, Some(ColumnValue::Int32(5)))]
        );
        shut(s).await;
    } else {
        shut(s).await;
    }
    cleanup(&n).await;
}

#[tokio::test]
async fn a_two_phase_xa_of_tracked_rows_halts_the_stream() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_xa",
        "CREATE TABLE t (id INT PRIMARY KEY); CREATE TABLE other (id INT PRIMARY KEY);",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    // Untracked two-phase XA, and a one-phase commit of tracked rows: both stream on.
    a.query_drop(
        "XA START 'u'; INSERT INTO other VALUES (1); XA END 'u'; XA PREPARE 'u'; XA COMMIT 'u';
         XA START 'one'; INSERT INTO t VALUES (1); XA END 'one'; XA COMMIT 'one' ONE PHASE;",
    )
    .await
    .unwrap();
    assert_eq!(
        changes(&items(&mut s, 1).await),
        [(Op::Insert, Some(ColumnValue::Int32(1)))]
    );
    a.query_drop(
        "XA START 'two'; INSERT INTO t VALUES (2); XA END 'two'; XA PREPARE 'two'; XA COMMIT 'two';",
    )
    .await
    .unwrap();
    if target().innodb_binlog {
        // MariaDB's InnoDB binlog logs a two-phase XA at its commit, as one transaction with no
        // XA PREPARE group (measured on 12.3.4): nothing can roll back after it is read.
        assert_eq!(
            changes(&items(&mut s, 1).await),
            [(Op::Insert, Some(ColumnValue::Int32(2)))]
        );
        shut(s).await;
    } else {
        let e = error(&mut s).await;
        assert!(
            matches!(&e, SourceError::Permanent(m) if m.contains("XA PREPARE")),
            "{e}"
        );
    }
    cleanup(&n).await;
}

#[tokio::test]
async fn a_row_change_logged_as_its_statement_halts_the_stream() {
    require_it!();
    let (n, mut a) = fresh("stream_statement", "CREATE TABLE t (id INT PRIMARY KEY);").await;
    let other = format!("{}_o", n.db);
    a.query_drop(format!(
        "CREATE DATABASE `{other}`; CREATE TABLE `{other}`.u (id INT PRIMARY KEY);"
    ))
    .await
    .unwrap();
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let mut s = open(&c, &tables).await;
    // In another database, inside a transaction: not the source's, and the stream goes on.
    a.query_drop(format!(
        "USE `{other}`; SET SESSION binlog_format = 'STATEMENT';
         BEGIN; INSERT INTO u VALUES (1); COMMIT;
         SET SESSION binlog_format = 'ROW'; USE `{db}`; INSERT INTO t VALUES (1);",
        db = n.db
    ))
    .await
    .unwrap();
    assert_eq!(
        changes(&items(&mut s, 1).await),
        [(Op::Insert, Some(ColumnValue::Int32(1)))]
    );
    // In the source's database: its rows aren't in the binlog.
    a.query_drop("SET SESSION binlog_format = 'STATEMENT'; INSERT INTO t VALUES (2);")
        .await
        .unwrap();
    let e = error(&mut s).await;
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.contains("logged as its statement")),
        "{e}"
    );
    a.query_drop(format!("DROP DATABASE `{other}`"))
        .await
        .unwrap();
    cleanup(&n).await;
}

/// A stream's changes keep their source order (`_seq`) across binlog files. On MariaDB's InnoDB
/// binlog (64 KiB files in test-infra) the events carry no file offsets, and a rotate may name
/// the current file again: one running offset for the session orders them.
#[tokio::test]
async fn changes_keep_their_order_across_binlog_files() {
    require_it!();
    let (n, mut a) = fresh(
        "stream_order",
        "CREATE TABLE t (id INT PRIMARY KEY, doc TEXT);",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let first = binlog_file(&mut a).await;
    let mut s = open(&c, &tables).await;
    for id in 0..100 {
        a.exec_drop("INSERT INTO t VALUES (?, REPEAT('x', 1024))", (id,))
            .await
            .unwrap();
        if id % 10 == 9 {
            a.query_drop("FLUSH BINARY LOGS").await.unwrap();
        }
    }
    let seqs: Vec<SourceSeq> = items(&mut s, 100)
        .await
        .iter()
        .filter_map(|i| match i {
            StreamItem::Change(e) => Some(e.change_seq),
            _ => None,
        })
        .collect();
    assert_eq!(seqs.len(), 100);
    let late: Vec<_> = seqs.windows(2).filter(|w| w[0] >= w[1]).collect();
    assert!(late.is_empty(), "out of order: {late:?}");
    if target().innodb_binlog {
        assert_ne!(
            binlog_file(&mut a).await,
            first,
            "the rows crossed a file boundary"
        );
    }
    shut(s).await;
    cleanup(&n).await;
}

/// Generated (`VIRTUAL`, `STORED`) and `INVISIBLE` columns, and MySQL's generated invisible
/// primary key, are columns like any other: resolved, in a chunk's rows and in a change's image,
/// with the same values.
#[tokio::test]
async fn generated_and_invisible_columns_are_read() {
    require_it!();
    let mysql = target().flavour == Flavour::Mysql;
    let (n, mut a) = fresh(
        "stream_hidden",
        "CREATE TABLE g (id INT PRIMARY KEY, a INT,
                         v INT GENERATED ALWAYS AS (a * 2) VIRTUAL,
                         s INT GENERATED ALWAYS AS (a + 1) STORED,
                         h INT INVISIBLE);",
    )
    .await;
    if mysql {
        a.query_drop("SET SESSION sql_generate_invisible_primary_key = ON")
            .await
            .expect("the setting");
        a.query_drop("CREATE TABLE p (a INT)").await.expect("p");
    }
    a.query_drop("INSERT INTO g (id, a, h) VALUES (1, 10, 7)")
        .await
        .expect("a row");
    let include: &[&str] = if mysql { &["g", "p"] } else { &["g"] };
    let c = connector(&pipeline(&n, include, "", ""));
    let r = c.resolve_tables().await.expect("resolve");
    assert!(r.halted.is_empty(), "{:?}", r.halted);
    let g = r.tables.iter().find(|t| t.table().name == "g").unwrap();
    let names: Vec<_> = g.columns().iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "a", "v", "s", "h"]);
    let values = |row: &data_avalanche_core::Row| -> Vec<ColumnValue> {
        names.iter().map(|c| row.get(c).cloned().unwrap()).collect()
    };
    let ints = |v: [i32; 5]| v.map(ColumnValue::Int32).to_vec();
    let chunk = c.read_chunk(g, None, 10).await.expect("a chunk");
    assert_eq!(values(&chunk.rows[0]), ints([1, 10, 20, 11, 7]));

    let mut s = open(&c, &r.tables).await;
    a.query_drop("INSERT INTO g (id, a, h) VALUES (2, 20, 8)")
        .await
        .expect("a row");
    if mysql {
        a.query_drop("INSERT INTO p (a) VALUES (5)")
            .await
            .expect("a row");
    }
    let got = items(&mut s, if mysql { 2 } else { 1 }).await;
    let rows: Vec<_> = got
        .iter()
        .filter_map(|i| match i {
            StreamItem::Change(e) => e.after.as_ref(),
            _ => None,
        })
        .collect();
    assert_eq!(values(rows[0]), ints([2, 20, 40, 21, 8]));
    if mysql {
        let p = r.tables.iter().find(|t| t.table().name == "p").unwrap();
        assert_eq!(p.identifier(), ["my_row_id"]);
        assert_eq!(rows[1].get("my_row_id"), Some(&ColumnValue::UInt64(1)));
        assert_eq!(rows[1].get("a"), Some(&ColumnValue::Int32(5)));
    }
    shut(s).await;
    cleanup(&n).await;
}

/// A commit's offset is the one the server's binlog has, also on MariaDB, which leaves the
/// `Annotate_rows` events out of a dump: the events between are counted short, the commit's header
/// sets them right.
#[tokio::test]
async fn commits_end_where_the_servers_binlog_does() {
    require_it!();
    if target().innodb_binlog {
        eprintln!("skipped: the InnoDB binlog has no file offsets");
        return;
    }
    let mariadb = target().flavour == Flavour::Mariadb;
    let (n, mut a) = fresh(
        "stream_offsets",
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT);",
    )
    .await;
    if mariadb {
        let on: Option<u8> = a
            .query_first("SELECT @@binlog_annotate_row_events")
            .await
            .unwrap();
        assert_eq!(on, Some(1), "the server's default");
    }
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.expect("resolve").tables;
    let mut s = open(&c, &tables).await;
    let start: mysql_async::Row = a
        .query_first(target().flavour.status_statement())
        .await
        .unwrap()
        .expect("the binlog status");
    let (file, from): (String, u64) = (start.get(0).unwrap(), start.get(1).unwrap());
    for id in [1, 2] {
        let long = "x".repeat(3_000);
        a.query_drop(format!("INSERT INTO t VALUES ({id}, '{long}')"))
            .await
            .expect("a row");
    }
    let got = items(&mut s, 2).await;
    // Another test may rotate the binlog meanwhile: each commit is looked up in its own file.
    let logs: Vec<mysql_async::Row> = a.query("SHOW BINARY LOGS").await.unwrap();
    let logs: Vec<String> = logs.iter().map(|r| r.get(0).unwrap()).collect();
    let mut commits = 0;
    for item in &got {
        let StreamItem::Commit(b) = item else {
            continue;
        };
        let Some(SourceSeq::Binlog {
            file_index,
            end_log_pos,
            ..
        }) = b.commit_seq
        else {
            panic!("no offset: {b:?}");
        };
        let log = logs
            .iter()
            .find(|l| {
                l.rsplit_once('.')
                    .is_some_and(|(_, i)| i.parse() == Ok(file_index))
            })
            .expect("the commit's file");
        let at = if *log == file { from } else { 4 };
        let events: Vec<mysql_async::Row> = a
            .query(format!("SHOW BINLOG EVENTS IN '{log}' FROM {at}"))
            .await
            .unwrap();
        let of = |kind: &'static str| {
            events
                .iter()
                .filter(move |r| r.get::<String, _>(2).as_deref() == Some(kind))
        };
        assert!(
            of("Xid").any(|r| r.get::<u64, _>(4) == Some(end_log_pos)),
            "no commit ends at {log}:{end_log_pos}"
        );
        assert!(!mariadb || of("Annotate_rows").next().is_some());
        commits += 1;
    }
    assert_eq!(commits, 2);
    shut(s).await;
    cleanup(&n).await;
}
