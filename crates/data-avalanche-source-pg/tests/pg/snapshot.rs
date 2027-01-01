//! Snapshot chunks and keyed re-reads against a live server (Snapshot_Resumability §1–§2).

use std::time::Duration;

use data_avalanche_core::{
    Chunk, ChunkVisibility, ColumnValue as V, HaltReason, KeysetCursor, Row, SourceError,
    TableSchema, identifier_values,
};
use data_avalanche_source_pg::{FETCH_BATCH, PgConnector};
use data_avalanche_testkit::require_it;

use crate::common::{Names, admin, cleanup, connector, fresh, pipeline, resolved};

/// DA-SNAP-9: a chunk is read in one REPEATABLE READ transaction with its snapshot, which doesn't
/// see a transaction still open; `in_flight` lists that transaction with the table it writes.
/// Once it commits, the next chunk sees it and its row.
#[tokio::test]
async fn a_chunk_carries_its_snapshot_and_in_flight_lists_open_writers() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "snapshot_visibility",
        "CREATE TABLE t (id int PRIMARY KEY, v int NOT NULL);
         INSERT INTO t VALUES (1, 0), (2, 0);",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let r = resolved(&c).await;
    let t = &r.tables[0];
    let oid = t.source_id().expect("PostgreSQL tables carry their OID");
    let w = admin().await;
    w.batch_execute(&format!(
        "BEGIN; UPDATE {}.t SET v = 1 WHERE id = 1",
        n.schema
    ))
    .await
    .unwrap();
    let xid: String = w
        .query_one("SELECT pg_current_xact_id()::text", &[])
        .await
        .unwrap()
        .get(0);
    let full: u64 = xid.parse().unwrap();
    let short = full & 0xFFFF_FFFF;

    let open = c.in_flight().await.unwrap().expect("PostgreSQL lists them");
    let writer = open
        .iter()
        .find(|x| x.xid == short)
        .unwrap_or_else(|| panic!("{short} in flight: {open:?}"));
    assert!(writer.tables.contains(&oid), "{writer:?} writes {oid}");
    let before = c.read_chunk(t, None, 10).await.unwrap();
    let Some(ChunkVisibility::Xids(s)) = &before.visibility else {
        panic!("a PostgreSQL chunk carries its snapshot: {before:?}")
    };
    assert!(!s.sees(short) && !s.sees(full), "{s:?} doesn't see {full}");
    assert_eq!(before.rows[0].get("v"), Some(&V::Int32(0)));

    w.batch_execute("COMMIT").await.unwrap();
    let after = c.read_chunk(t, None, 10).await.unwrap();
    let Some(ChunkVisibility::Xids(s)) = &after.visibility else {
        panic!("{after:?}")
    };
    assert!(s.sees(short), "{s:?} sees the committed {short}");
    assert_eq!(after.rows[0].get("v"), Some(&V::Int32(1)));
    let open = c.in_flight().await.unwrap().unwrap();
    assert!(open.iter().all(|x| x.xid != short), "{open:?}");
    cleanup(&a, &n).await;
}

/// A snapshot job's progress estimate (D-M13c.5): `reltuples` once the table is analyzed; a table
/// never analyzed (`-1`) or not there is left out.
#[tokio::test]
async fn row_estimates_are_the_catalog_s_once_a_table_is_analyzed() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "row_estimates",
        "CREATE TABLE t (id int PRIMARY KEY);
         CREATE TABLE never (id int PRIMARY KEY);
         INSERT INTO t SELECT generate_series(1, 1000);
         ANALYZE t;",
    )
    .await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let got = c
        .row_estimates(&[n.table("t"), n.table("never"), n.table("nope")])
        .await
        .unwrap();
    assert_eq!(got.get(&n.table("t")), Some(&1000), "{got:?}");
    assert_eq!(got.len(), 1, "never analyzed, or not there: {got:?}");
    assert!(c.row_estimates(&[]).await.unwrap().is_empty());
    cleanup(&a, &n).await;
}

/// Final review I3: a table dropped under the snapshot halts that table (`TABLE_DROPPED`), and so
/// does a key column that lost NOT NULL (`IDENTIFIER_NOT_USABLE`): a NULL key sorts after every
/// cursor, and its rows would be skipped. Neither stops the pipeline.
#[tokio::test]
async fn a_dropped_table_or_a_null_key_halts_only_its_table() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "snapshot_halts",
        "CREATE TABLE d (id int PRIMARY KEY);
         CREATE TABLE k (k int NOT NULL, v int);
         ALTER TABLE k REPLICA IDENTITY FULL;",
    )
    .await;
    let tables = format!("      primary_key: {{ {}.k: [k] }}", n.schema);
    let c = connector(&pipeline(&n, &["*"], &tables, ""));
    let r = resolved(&c).await;
    let table = |name: &str| r.tables.iter().find(|t| t.table().name == name).unwrap();
    let sc = &n.schema;
    a.batch_execute(&format!(
        "DROP TABLE {sc}.d;
         ALTER TABLE {sc}.k ALTER COLUMN k DROP NOT NULL;
         INSERT INTO {sc}.k VALUES (1, 1), (NULL, 2);"
    ))
    .await
    .unwrap();
    let dropped = |r: Result<(), SourceError>| {
        matches!(
            r,
            Err(SourceError::TableHalt {
                reason: HaltReason::TableDropped,
                ..
            })
        )
    };
    let chunk = c.read_chunk(table("d"), None, 10).await.map(|_| ());
    assert!(dropped(chunk.clone()), "read_chunk: {chunk:?}");
    let key = Row(vec![("id".into(), V::Int32(1))]);
    let rows = c.fetch_rows(table("d"), &[key], None).await.map(|_| ());
    assert!(dropped(rows.clone()), "fetch_rows: {rows:?}");
    // The NULL row is the last of three: a cursor never reaches it.
    a.execute(&format!("INSERT INTO {sc}.k VALUES (2, 3)"), &[])
        .await
        .unwrap();
    match c.read_chunk(table("k"), None, 1).await {
        Err(SourceError::TableHalt {
            reason: HaltReason::IdentifierNotUsable { column, .. },
            ..
        }) => assert_eq!(column, "k"),
        other => panic!("a nullable key halts the table: {other:?}"),
    }
    // The table's schema dropped: `to_regclass` finds nothing (the second round's re-review).
    a.batch_execute(&format!("DROP SCHEMA {sc} CASCADE"))
        .await
        .unwrap();
    let chunk = c.read_chunk(table("k"), None, 10).await.map(|_| ());
    assert!(dropped(chunk.clone()), "read_chunk, schema gone: {chunk:?}");
    let key = Row(vec![("k".into(), V::Int32(1))]);
    let rows = c.fetch_rows(table("k"), &[key], None).await.map(|_| ());
    assert!(dropped(rows.clone()), "fetch_rows, schema gone: {rows:?}");
    cleanup(&a, &n).await;
}

/// PostgreSQL 18 sets `attnotnull` under `NOT NULL … NOT VALID`, though older rows may still be
/// NULL: such a key column is nullable, at resolve and in a snapshot read (the second round's
/// re-review). Older servers have no such constraint; the test passes there without running.
#[tokio::test]
async fn a_not_null_constraint_not_validated_is_nullable() {
    require_it!();
    let a = admin().await;
    let version: i32 = a
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await
        .unwrap()
        .get(0);
    if version < 180_000 {
        return;
    }
    let n = fresh(
        &a,
        "snapshot_not_valid",
        "CREATE TABLE r (k int, v int);
         INSERT INTO r VALUES (1, 1), (NULL, 2);
         ALTER TABLE r ADD CONSTRAINT r_nn NOT NULL k NOT VALID;
         ALTER TABLE r REPLICA IDENTITY FULL;
         CREATE TABLE s (k int NOT NULL, v int);
         ALTER TABLE s REPLICA IDENTITY FULL;",
    )
    .await;
    let tables = format!("      primary_key: {{ {0}.r: [k], {0}.s: [k] }}", n.schema);
    let c = connector(&pipeline(&n, &["r", "s"], &tables, ""));
    let r = resolved(&c).await;
    assert!(
        r.halted.iter().any(|(t, h)| t.name == "r"
            && matches!(h, HaltReason::IdentifierNotUsable { column, .. } if column == "k")),
        "{:?}",
        r.halted
    );
    let s = r.tables.iter().find(|t| t.table().name == "s").unwrap();
    let sc = &n.schema;
    a.batch_execute(&format!(
        "ALTER TABLE {sc}.s ALTER COLUMN k DROP NOT NULL;
         INSERT INTO {sc}.s VALUES (1, 1), (2, 2), (NULL, 3);
         ALTER TABLE {sc}.s ADD CONSTRAINT s_nn NOT NULL k NOT VALID;"
    ))
    .await
    .unwrap();
    match c.read_chunk(s, None, 1).await {
        Err(SourceError::TableHalt {
            reason: HaltReason::IdentifierNotUsable { column, .. },
            ..
        }) => assert_eq!(column, "k"),
        other => panic!("a key under a constraint not validated halts the table: {other:?}"),
    }
    cleanup(&a, &n).await;
}

/// Every row of `table`, chunk by chunk.
async fn read_all(c: &PgConnector, table: &TableSchema, limit: usize) -> (Vec<Row>, usize) {
    let mut rows = vec![];
    let mut cursor: Option<KeysetCursor> = None;
    let mut chunks = 0;
    loop {
        let chunk = c
            .read_chunk(table, cursor.as_ref(), limit)
            .await
            .expect("chunk");
        chunks += 1;
        assert!(chunks <= 10_000, "the cursor doesn't advance");
        assert!(chunk.rows.len() <= limit);
        let Some(next) = chunk.next else {
            assert!(chunk.rows.is_empty());
            return (rows, chunks);
        };
        assert_eq!(
            Some(&next.key),
            identifier_values(table, chunk.rows.last().unwrap()).as_ref()
        );
        rows.extend(chunk.rows);
        cursor = Some(next);
    }
}

#[tokio::test]
async fn chunks_walk_the_table_in_key_order() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks",
        "CREATE TABLE t (id int PRIMARY KEY, v text);
         INSERT INTO t SELECT g, 'v' || g FROM generate_series(25, 1, -1) g;",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let t = &resolved(&c).await.tables[0];
    let (rows, chunks) = read_all(&c, t, 10).await;
    assert_eq!(chunks, 4, "10 + 10 + 5, then an empty chunk");
    let ids: Vec<&V> = rows.iter().map(|r| r.get("id").unwrap()).collect();
    assert_eq!(
        ids,
        (1..=25)
            .map(V::Int32)
            .collect::<Vec<_>>()
            .iter()
            .collect::<Vec<_>>()
    );
    assert_eq!(
        rows[0],
        Row(vec![
            ("id".into(), V::Int32(1)),
            ("v".into(), V::Text("v1".into()))
        ])
    );
    let first = c.read_chunk(t, None, 3).await.unwrap();
    assert_eq!(
        first.next.unwrap().collation,
        None,
        "no text key, no collation"
    );
    assert!(
        matches!(c.read_chunk(t, None, 0).await, Err(SourceError::Permanent(m)) if m.contains("0 rows")),
        "a chunk of no rows isn't the table's end"
    );
    cleanup(&a, &n).await;
}

fn texts(rows: &[Row]) -> Vec<String> {
    rows.iter()
        .map(|r| match r.get("code") {
            Some(V::Text(s)) => s.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// Snapshot_Resumability §2: a text key pages in its own collation when it is deterministic (its
/// index serves the order), in `"C"` when it isn't, with a warning at resolution. The cursor
/// records the collation; a cursor of another one halts the table.
#[tokio::test]
async fn text_keys_page_in_one_deterministic_collation() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_collation",
        "CREATE COLLATION folding (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
         CREATE TABLE \"Codes\" (code text COLLATE \"en_US.utf8\" PRIMARY KEY);
         CREATE TABLE folded (code text COLLATE folding PRIMARY KEY);
         INSERT INTO \"Codes\" VALUES ('b'), ('B'), ('a'), ('Z'), ('é'), ('a b'), ('ab');
         INSERT INTO folded VALUES ('b'), ('A'), ('é'), ('Z'), ('a b');
         CREATE TABLE indexed (id int PRIMARY KEY, code text COLLATE \"en_US.utf8\" NOT NULL);
         CREATE UNIQUE INDEX indexed_code ON indexed (code COLLATE \"C\");
         ALTER TABLE indexed REPLICA IDENTITY USING INDEX indexed_code;",
    )
    .await;
    let keyed = format!("      primary_key: {{ {}.indexed: [code] }}", n.schema);
    let c = connector(&pipeline(&n, &["*"], &keyed, ""));
    let r = resolved(&c).await;
    let table = |name: &str| {
        r.tables
            .iter()
            .find(|t| t.table().name == name)
            .unwrap()
            .clone()
    };
    let server = |sql: String| {
        let a = &a;
        async move {
            a.query(&sql, &[])
                .await
                .unwrap()
                .iter()
                .map(|r| r.get::<_, String>(0))
                .collect::<Vec<_>>()
        }
    };

    let codes = table("Codes");
    let (rows, _) = read_all(&c, &codes, 2).await;
    assert_eq!(
        texts(&rows),
        server(format!(
            "SELECT code FROM {}.\"Codes\" ORDER BY code",
            n.schema
        ))
        .await,
        "every row once, in the column's own collation"
    );
    let chunk = c.read_chunk(&codes, None, 2).await.unwrap();
    let cursor = chunk.next.unwrap();
    assert_eq!(cursor.collation.as_deref(), Some("en_US.utf8"));
    let stale = KeysetCursor {
        collation: Some("C".into()),
        ..cursor
    };
    match c.read_chunk(&codes, Some(&stale), 2).await {
        Err(SourceError::TableHalt {
            reason: HaltReason::SchemaMismatch { detail, .. },
            ..
        }) => assert!(detail.contains("re-snapshot"), "{detail}"),
        other => panic!("a cursor of another collation halts: {other:?}"),
    }

    let folded = table("folded");
    let (rows, _) = read_all(&c, &folded, 1).await;
    assert_eq!(
        texts(&rows),
        server(format!(
            "SELECT code FROM {}.folded ORDER BY code COLLATE \"C\"",
            n.schema
        ))
        .await,
        "a nondeterministic collation pages in byte order"
    );
    let chunk = c.read_chunk(&folded, None, 1).await.unwrap();
    assert_eq!(chunk.next.unwrap().collation.as_deref(), Some("C"));
    assert!(
        r.warnings
            .iter()
            .any(|w| w.contains(".folded.code") && w.contains("nondeterministic")),
        "{:?}",
        r.warnings
    );
    // A key whose index sorts it in another collation than its own (DA-SRC-15).
    assert!(
        r.warnings
            .iter()
            .any(|w| w.contains(".indexed.code: the key's index sorts it in C")),
        "{:?}",
        r.warnings
    );
    cleanup(&a, &n).await;
}

#[tokio::test]
async fn composite_keys_of_every_key_type_resume_exactly() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_keys",
        "CREATE TABLE t (d date, ts timestamptz, n numeric(10,2), u uuid, b bytea, c \"char\",
                         v varchar(5), PRIMARY KEY (d, ts, n, u, b, c, v));
         INSERT INTO t
         SELECT d, ts, n, u, b, c, v
           FROM (VALUES ('-infinity'::date), ('0044-03-15 BC'), ('2024-02-29'), ('infinity')) AS d(d),
                (VALUES ('-infinity'::timestamptz), ('2024-02-29 12:34:56.789012+00'), ('0001-01-01 00:00:00+00 BC')) AS ts(ts),
                (VALUES (-1.5), (0), (12345678.99)) AS n(n),
                (VALUES ('00000000-0000-0000-0000-000000000001'::uuid)) AS u(u),
                (VALUES ('\\x00'::bytea), ('\\xff')) AS b(b),
                (VALUES ('a'::\"char\"), ((-1)::int4::\"char\")) AS c(c),
                (VALUES ('x'), ('x y')) AS v(v);",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let t = &resolved(&c).await.tables[0];
    let expected: i64 = a
        .query_one(&format!("SELECT count(*) FROM {}.t", n.schema), &[])
        .await
        .unwrap()
        .get(0);
    let (one_by_one, _) = read_all(&c, t, 1).await;
    let (all, _) = read_all(&c, t, 1000).await;
    assert_eq!(
        one_by_one.len() as i64,
        expected,
        "the cursor never skips or repeats a row"
    );
    assert_eq!(one_by_one, all);
    let high = one_by_one
        .iter()
        .filter(|r| r.get("c") == Some(&V::Int16(255)))
        .count();
    assert_eq!(
        high as i64 * 2,
        expected,
        "the \"char\" byte 255 (PostgreSQL 14 prints it raw)"
    );
    cleanup(&a, &n).await;
}

/// A key of a domain over `"char"` travels as its byte too.
#[tokio::test]
async fn a_domain_over_char_key_resumes() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_domain",
        "CREATE DOMAIN flag AS \"char\";
         CREATE TABLE t (k flag PRIMARY KEY);
         INSERT INTO t VALUES ('a'), ('b'), ((-1)::int4::\"char\");",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let t = &resolved(&c).await.tables[0];
    let (rows, _) = read_all(&c, t, 1).await;
    let keys: Vec<&V> = rows.iter().map(|r| r.get("k").unwrap()).collect();
    assert_eq!(keys, [&V::Int16(97), &V::Int16(98), &V::Int16(255)]);
    let again = c.fetch_rows(t, &rows, None).await.unwrap();
    assert_eq!(again.len(), 3);
    cleanup(&a, &n).await;
}

/// A key column of a domain with its own collation, declared with another: the cursor carries
/// the column's collation, named with its schema, so the comparison has one (DA-SRC-15; 42P22
/// from the second chunk before).
#[tokio::test]
async fn a_domain_key_declared_with_another_collation_resumes() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_domain_collation",
        "CREATE DOMAIN code AS text COLLATE \"POSIX\";
         CREATE TABLE t (code code COLLATE \"C\" PRIMARY KEY);
         INSERT INTO t VALUES ('b'), ('a'), ('B'), ('c');",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let t = &resolved(&c).await.tables[0];
    let (rows, _) = read_all(&c, t, 1).await;
    assert_eq!(texts(&rows), ["B", "a", "b", "c"], "in C order");
    cleanup(&a, &n).await;
}

/// The `re_query` re-read of the same table: its key literals take the column's collation too
/// (DA-SRC-15, 42P22 otherwise).
#[tokio::test]
async fn a_domain_key_declared_with_another_collation_is_re_read() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "fetch_domain_collation",
        "CREATE DOMAIN code AS text COLLATE \"POSIX\";
         CREATE TABLE t (code code COLLATE \"C\" PRIMARY KEY);
         INSERT INTO t VALUES ('b'), ('a'), ('B'), ('c');",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let t = &resolved(&c).await.tables[0];
    let key = |k: &str| Row(vec![("code".into(), V::Text(k.into()))]);
    let rows = c.fetch_rows(t, &[key("a"), key("B")], None).await.unwrap();
    let mut got = texts(&rows);
    got.sort();
    assert_eq!(got, ["B", "a"]);
    cleanup(&a, &n).await;
}

#[tokio::test]
async fn fetch_rows_rereads_keys_in_batches() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "fetch_rows",
        "CREATE TABLE t (k text, id int, doc text, PRIMARY KEY (k, id));
         INSERT INTO t SELECT 'k''' || (g % 3), g, repeat('d', g) FROM generate_series(1, 2500) g;",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let t = &resolved(&c).await.tables[0];
    let key = |k: &str, id: i32| {
        Row(vec![
            ("k".into(), V::Text(k.into())),
            ("id".into(), V::Int32(id)),
        ])
    };
    let mut keys: Vec<Row> = (1..=2500)
        .map(|g| key(&format!("k'{}", g % 3), g))
        .collect();
    keys.push(key("k'1", 99_999));
    assert!(keys.len() > 2 * FETCH_BATCH);
    let rows = c.fetch_rows(t, &keys, None).await.unwrap();
    assert_eq!(rows.len(), 2500, "the missing key is left out");
    let r7 = rows
        .iter()
        .find(|r| r.get("id") == Some(&V::Int32(7)))
        .unwrap();
    assert_eq!(r7.get("doc"), Some(&V::Text("d".repeat(7))));
    assert!(c.fetch_rows(t, &[], None).await.unwrap().is_empty());
    cleanup(&a, &n).await;
}

#[tokio::test]
async fn a_table_changed_under_the_snapshot_is_retried() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_drift",
        "CREATE TABLE t (id int PRIMARY KEY, v int, w int);",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let t = resolved(&c).await.tables[0].clone();
    a.batch_execute(&format!("ALTER TABLE {}.t DROP COLUMN w", n.schema))
        .await
        .unwrap();
    match c.read_chunk(&t, None, 10).await {
        Err(SourceError::Transient(m)) => assert!(m.contains("column w is gone"), "{m}"),
        other => panic!("transient expected: {other:?}"),
    }
    a.batch_execute(&format!(
        "ALTER TABLE {}.t ALTER COLUMN v TYPE text",
        n.schema
    ))
    .await
    .unwrap();
    let t = resolved(&c).await.tables[0].clone();
    a.batch_execute(&format!(
        "ALTER TABLE {}.t ALTER COLUMN v TYPE bigint USING 0",
        n.schema
    ))
    .await
    .unwrap();
    match c.read_chunk(&t, None, 10).await {
        Err(SourceError::Transient(m)) => assert!(m.contains("column v is now"), "{m}"),
        other => panic!("transient expected: {other:?}"),
    }
    let t = resolved(&c).await.tables[0].clone();
    assert!(
        c.read_chunk(&t, None, 10).await.is_ok(),
        "the current schema reads"
    );
    cleanup(&a, &n).await;
}

/// The server cancels a chunk read past `timeouts.command`, so the catalog connection the reads
/// share is free right after: a client-side timeout alone would leave the statement running.
#[tokio::test]
async fn a_timed_out_chunk_frees_the_connection() {
    require_it!();
    let a = admin().await;
    let n = fresh(&a, "chunks_timeout", "CREATE TABLE t (id int PRIMARY KEY);").await;
    let mut p = pipeline(&n, &["*"], "", "");
    p.source.timeouts.command = Duration::from_secs(1);
    let c = connector(&p);
    let t = &resolved(&c).await.tables[0];
    let locker = admin().await;
    locker
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {}.t IN ACCESS EXCLUSIVE MODE",
            n.schema
        ))
        .await
        .unwrap();
    match c.read_chunk(t, None, 10).await {
        Err(SourceError::Transient(m)) => assert!(m.contains("57014"), "{m}"),
        other => panic!("a statement timeout is transient: {other:?}"),
    }
    tokio::time::timeout(Duration::from_secs(2), c.current_position())
        .await
        .expect("the connection is free while the lock is still held")
        .unwrap();
    locker.batch_execute("ROLLBACK").await.unwrap();
    cleanup(&a, &n).await;
}

/// Runs `ddl` in the test's schema in a transaction, reads a chunk of each of `tables` after
/// `after` while its locks are held, and commits once every read waits for one.
async fn read_across(
    a: &tokio_postgres::Client,
    n: &Names,
    c: &std::sync::Arc<PgConnector>,
    ddl: &str,
    tables: &[TableSchema],
    after: Option<&KeysetCursor>,
) -> Vec<Result<Chunk, SourceError>> {
    // Looked up before `ddl` runs: it may drop them.
    let mut oids = vec![];
    for t in tables {
        let name = format!("{}.{}", n.schema, t.table().name);
        let row = a
            .query_one("SELECT $1::text::regclass::oid", &[&name])
            .await
            .unwrap();
        oids.push(row.get::<_, u32>(0));
    }
    let other = admin().await;
    other
        .batch_execute(&format!(
            "BEGIN; SET LOCAL search_path = {}; {ddl}",
            n.schema
        ))
        .await
        .unwrap();
    let mut reads = vec![];
    for (t, oid) in tables.iter().zip(oids) {
        let (c, t, after) = (c.clone(), t.clone(), after.cloned());
        reads.push(tokio::spawn(async move {
            c.read_chunk(&t, after.as_ref(), 100).await
        }));
        tokio::time::timeout(Duration::from_secs(20), async {
            let waits = "SELECT EXISTS (SELECT FROM pg_catalog.pg_locks \
                         WHERE relation = $1 AND NOT granted)";
            while !a.query_one(waits, &[&oid]).await.unwrap().get::<_, bool>(0) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the chunk read waits for the lock");
    }
    other.batch_execute("COMMIT").await.unwrap();
    let mut chunks = vec![];
    for read in reads {
        chunks.push(read.await.unwrap());
    }
    chunks
}

/// An `ALTER` that rewrites the table and its partitions.
const REWRITE: &str = "ALTER TABLE t ADD COLUMN u uuid DEFAULT gen_random_uuid()";

/// DA-SNAP-36: a chunk that waits for a table rewrite takes its snapshot after it. With a snapshot
/// from before, PostgreSQL sees the rewritten table empty, and an empty chunk ends the table's
/// copy.
#[tokio::test]
async fn a_chunk_that_waited_for_a_rewrite_reads_the_rows() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_rewrite",
        "CREATE TABLE t (id int PRIMARY KEY, v int);
         INSERT INTO t SELECT i, i FROM generate_series(1, 1000) i;",
    )
    .await;
    let c = std::sync::Arc::new(connector(&pipeline(&n, &["t"], "", "")));
    let tables = resolved(&c).await.tables;
    for chunk in read_across(&a, &n, &c, REWRITE, &tables, None).await {
        let chunk = chunk.unwrap();
        assert_eq!(chunk.rows.len(), 100);
        assert!(chunk.next.is_some(), "the copy goes on");
    }
    cleanup(&a, &n).await;
}

/// The same under an `ALTER` of a partitioned table's root, for a partition (what a pipeline
/// reads) and for a read through the root.
#[tokio::test]
async fn a_partitioned_table_s_chunks_that_waited_for_a_rewrite_read_the_rows() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_rewrite_parts",
        "CREATE TABLE t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
         CREATE TABLE t_low PARTITION OF t FOR VALUES FROM (1) TO (501);
         CREATE TABLE t_high PARTITION OF t FOR VALUES FROM (501) TO (1001);
         INSERT INTO t SELECT i, i FROM generate_series(1, 1000) i;",
    )
    .await;
    let c = std::sync::Arc::new(connector(&pipeline(&n, &["t_low"], "", "")));
    let leaf = resolved(&c).await.tables[0].clone();
    // Resolution skips a partitioned parent (Q-M5-5), so its schema is made from the partition's.
    let root = TableSchema::new(
        n.table("t"),
        leaf.columns().to_vec(),
        leaf.identifier().to_vec(),
    )
    .unwrap();
    for chunk in read_across(&a, &n, &c, REWRITE, &[leaf, root], None).await {
        let chunk = chunk.unwrap();
        assert_eq!(chunk.rows.len(), 100);
        assert!(chunk.next.is_some(), "the copy goes on");
    }
    cleanup(&a, &n).await;
}

/// A chunk decodes with the plan read before it. A column's type changed by the time the chunk
/// read the table, in a way the old plan fails on or reads as another value, makes the read
/// transient: it is read again once the stream's schema caught up.
#[tokio::test]
async fn a_chunk_that_waited_for_a_type_change_is_read_again() {
    require_it!();
    let a = admin().await;
    let mut wrong = vec![];
    for (test, column, alter) in [
        // The old plan fails on these.
        ("retype_text", "v int", "v TYPE text USING 'x' || v"),
        (
            "retype_tz",
            "v timestamp DEFAULT '2020-01-01 10:00'",
            "v TYPE timestamptz",
        ),
        // The old plan reads these: `05` as 5, and `0.1234567890123` as a rounded float4.
        ("retype_silent", "v int", "v TYPE text USING '0' || v"),
        (
            "retype_float",
            "v real",
            "v TYPE float8 USING 0.1234567890123",
        ),
        (
            "retype_bpchar",
            "v char(8) DEFAULT 'ab'",
            "v TYPE text USING v || '  '",
        ),
        // The key: the cursor's literal is cast to the old type, which fails the read itself.
        ("retype_key", "v int", "id TYPE text"),
    ] {
        let n = fresh(
            &a,
            test,
            &format!(
                "CREATE TABLE t (id int PRIMARY KEY, {column});
                 INSERT INTO t (id) SELECT generate_series(1, 300);
                 UPDATE t SET v = DEFAULT;"
            ),
        )
        .await;
        if column == "v int" {
            a.batch_execute(&format!("UPDATE {}.t SET v = 5", n.schema))
                .await
                .unwrap();
        }
        let c = std::sync::Arc::new(connector(&pipeline(&n, &["t"], "", "")));
        let tables = resolved(&c).await.tables;
        let first = c.read_chunk(&tables[0], None, 100).await.unwrap();
        let ddl = format!("ALTER TABLE t ALTER COLUMN {alter}");
        let read = read_across(&a, &n, &c, &ddl, &tables, first.next.as_ref()).await;
        match &read[0] {
            Err(SourceError::Transient(m)) if m.contains("changed under the snapshot") => {}
            Err(e) => wrong.push(format!("{test}: {e:?}")),
            Ok(chunk) => wrong.push(format!("{test}: read {:?}", chunk.rows.first())),
        }
        cleanup(&a, &n).await;
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A table, or its schema, dropped while a chunk waits for its lock halts the table.
#[tokio::test]
async fn a_chunk_that_waited_for_a_drop_halts_its_table() {
    require_it!();
    let a = admin().await;
    for (test, drop) in [
        ("waited_drop_table", "DROP TABLE t"),
        (
            "waited_drop_schema",
            "DROP SCHEMA it_waited_drop_schema CASCADE",
        ),
    ] {
        let n = fresh(&a, test, "CREATE TABLE t (id int PRIMARY KEY);").await;
        let c = std::sync::Arc::new(connector(&pipeline(&n, &["t"], "", "")));
        let tables = resolved(&c).await.tables;
        let read = read_across(&a, &n, &c, drop, &tables, None).await;
        assert!(
            matches!(
                read[0],
                Err(SourceError::TableHalt {
                    reason: HaltReason::TableDropped,
                    ..
                })
            ),
            "{test}: {:?}",
            read[0]
        );
        cleanup(&a, &n).await;
    }
}

/// DA-SRC-59: a role whose transactions are REPEATABLE READ by default. A `SELECT` of such a
/// transaction takes its snapshot before it waits for its table's lock, and sees a table rewritten
/// meanwhile as empty: a `re_query` fetch reads at READ COMMITTED whatever the role says.
#[tokio::test]
async fn a_fetch_that_waited_for_a_rewrite_reads_the_rows() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "fetch_rewrite",
        "CREATE TABLE t (id int PRIMARY KEY, v int);
         INSERT INTO t VALUES (1, 1), (2, 2);",
    )
    .await;
    // The schema `fresh` dropped took a failed run's grants with it.
    a.batch_execute(&format!(
        "DROP ROLE IF EXISTS it_fetch_reader;
         CREATE ROLE it_fetch_reader LOGIN PASSWORD 'reader';
         ALTER ROLE it_fetch_reader SET default_transaction_isolation = 'repeatable read';
         GRANT USAGE ON SCHEMA {s} TO it_fetch_reader;
         GRANT SELECT ON {s}.t TO it_fetch_reader;",
        s = n.schema
    ))
    .await
    .expect("a reading role");
    let mut p = pipeline(&n, &["t"], "", "");
    let t = resolved(&connector(&p)).await.tables[0].clone();
    p.source.credentials = Some(data_avalanche_config::Credentials::Inline {
        user: "it_fetch_reader".into(),
        password: data_avalanche_config::Secret::new(
            "reader",
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        ),
    });
    let c = std::sync::Arc::new(connector(&p));
    let key = |id: i32| Row(vec![("id".into(), V::Int32(id))]);
    // Fallible, not panicking, so the role is dropped whatever happens.
    let run: Result<(bool, usize), Box<dyn std::error::Error + Send + Sync>> = async {
        let locker = admin().await;
        locker
            .batch_execute(&format!(
                "BEGIN; SET LOCAL search_path = {}; {REWRITE}",
                n.schema
            ))
            .await?;
        let read = tokio::spawn({
            let (c, t) = (c.clone(), t.clone());
            async move { c.fetch_rows(&t, &[key(1), key(2)], None).await }
        });
        // The fetch is waiting for the table the ALTER holds.
        let mut waiting = false;
        for _ in 0..100 {
            let blocked: i64 = a
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_locks
                      WHERE NOT granted AND relation = to_regclass($1)::oid",
                    &[&format!("{}.t", n.schema)],
                )
                .await?
                .get(0);
            waiting = blocked > 0;
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        locker.batch_execute("COMMIT").await?;
        Ok((waiting, read.await??.len()))
    }
    .await;
    drop(c);
    cleanup(&a, &n).await;
    a.batch_execute("DROP ROLE it_fetch_reader").await.unwrap();
    let (waiting, rows) = run.unwrap();
    assert!(waiting, "the fetch never waited for the rewrite");
    assert_eq!(rows, 2);
}

/// A role needs no `SELECT` on a whole table to copy it: grants on its columns are enough. A chunk
/// doesn't lock such a table, which `LOCK TABLE` would refuse; one it may read whole it locks.
#[tokio::test]
async fn a_role_with_column_grants_only_reads_a_chunk() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_grants",
        "CREATE TABLE by_column (id int PRIMARY KEY, v int);
         CREATE TABLE by_table (id int PRIMARY KEY, v int);
         INSERT INTO by_column VALUES (1, 1), (2, 2);
         INSERT INTO by_table VALUES (1, 1), (2, 2);",
    )
    .await;
    // The schema `fresh` dropped took a failed run's grants with it.
    a.batch_execute(&format!(
        "DROP ROLE IF EXISTS it_chunk_reader;
         CREATE ROLE it_chunk_reader LOGIN PASSWORD 'reader';
         GRANT USAGE ON SCHEMA {s} TO it_chunk_reader;
         GRANT SELECT (id, v) ON {s}.by_column TO it_chunk_reader;
         GRANT SELECT ON {s}.by_table TO it_chunk_reader;",
        s = n.schema
    ))
    .await
    .expect("a reading role");
    let mut p = pipeline(&n, &["*"], "", "");
    let tables = resolved(&connector(&p)).await.tables;
    p.source.credentials = Some(data_avalanche_config::Credentials::Inline {
        user: "it_chunk_reader".into(),
        password: data_avalanche_config::Secret::new(
            "reader",
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        ),
    });
    let c = connector(&p);
    // The role is dropped before anything is asserted, so a failure leaves none behind.
    let mut read = vec![];
    for t in &tables {
        let chunk = c.read_chunk(t, None, 10).await;
        read.push((t.table().name.clone(), chunk.map(|c| c.rows.len())));
    }
    cleanup(&a, &n).await;
    a.batch_execute("DROP ROLE it_chunk_reader").await.unwrap();
    read.sort_by(|x, y| x.0.cmp(&y.0));
    assert_eq!(
        read,
        [
            ("by_column".to_owned(), Ok(2)),
            ("by_table".to_owned(), Ok(2))
        ]
    );
}

/// DA-SNAP-12: chunk reads run on connections of their own, so a read that waits (here on a
/// lock) holds up neither another table's read nor a catalog call, and each read's timeout
/// starts when it runs. Idle read connections are kept for the next reads, up to IDLE_READS.
#[tokio::test]
async fn a_waiting_chunk_read_holds_up_no_other_read() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "chunks_parallel",
        "CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);
         INSERT INTO a VALUES (1); INSERT INTO b VALUES (1), (2);",
    )
    .await;
    let p = pipeline(&n, &["*"], "", "");
    let c = std::sync::Arc::new(connector(&p));
    let tables = resolved(&c).await.tables;
    let of = |name: &str| {
        tables
            .iter()
            .find(|t| t.table().name == name)
            .unwrap()
            .clone()
    };
    let (ta, tb) = (of("a"), of("b"));
    let locker = admin().await;
    locker
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {}.a IN ACCESS EXCLUSIVE MODE",
            n.schema
        ))
        .await
        .unwrap();
    let waiting = tokio::spawn({
        let c = c.clone();
        let ta = ta.clone();
        async move { c.read_chunk(&ta, None, 10).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let b = tokio::time::timeout(Duration::from_secs(2), c.read_chunk(&tb, None, 10))
        .await
        .expect("table b's read doesn't wait for table a's")
        .unwrap();
    assert_eq!(b.rows.len(), 2);
    tokio::time::timeout(Duration::from_secs(2), c.current_position())
        .await
        .expect("the catalog connection is free")
        .unwrap();
    assert!(
        !waiting.is_finished(),
        "table a's read still waits on the lock"
    );
    locker.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(waiting.await.unwrap().unwrap().rows.len(), 1);
    // This connector's read connections only: the other tests of this binary run at the same
    // time on the same database, under the same application name. An idle read connection's
    // last statement is a chunk read, which names its table with this test's schema.
    let own = format!("%\"{}\".%", n.schema);
    let connections = async || {
        a.query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE application_name = $1 AND datname = current_database() AND query LIKE $2",
            &[&data_avalanche_source_pg::APPLICATION_NAME, &own],
        )
        .await
        .unwrap()
        .get::<_, i64>(0)
    };
    let before = connections().await;
    assert!(
        before > 0,
        "the count finds this connector's read connections"
    );
    for _ in 0..3 {
        c.read_chunk(&tb, None, 10).await.unwrap();
    }
    assert_eq!(
        connections().await,
        before,
        "a read takes an idle connection"
    );
    cleanup(&admin().await, &n).await;
}
