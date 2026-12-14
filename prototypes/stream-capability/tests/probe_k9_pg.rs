//! K9, PostgreSQL (Sources_and_Sinks_Expansion.md §3.2, §11): is a transaction's change stream the
//! same when it is decoded again? The changelog path's split slices rest on it: a slice records
//! how many of its transaction's events it emitted, and a replay skips that many.
//!
//! The source reads pgoutput protocol v1 (`data-avalanche-source-pg`): a transaction arrives
//! whole, at its commit, out of the reorder buffer. The test server decodes with
//! `logical_decoding_work_mem = 64kB` (test-infra/compose.yaml), so a large transaction spills to
//! disk and is read back from there.
//!
//! The workload: a large transaction T1 (inserts into two tables, interleaved; a subtransaction
//! rolled back; updates; deletes), with T2 committed by another session in the middle of it, and
//! T3 after it. Then:
//! 1. the slot's changes are peeked twice (`pg_logical_slot_peek_binary_changes`, which doesn't
//!    consume): the two reads must be byte-identical;
//! 2. the slot is advanced past T2's commit, as a flush that committed T2 would confirm it, and
//!    peeked again: what follows must be the first read's suffix, byte for byte, except the
//!    Relation messages a new decoding session sends again (they describe a table, carry no row).

#![cfg(feature = "k9")]

use tokio_postgres::{Client, NoTls};

const PG: &str = "host=127.0.0.1 port=55419 user=avalanche password=avalanche dbname=avalanche";

async fn connect() -> anyhow::Result<Client> {
    let (client, conn) = tokio_postgres::connect(PG, NoTls).await?;
    tokio::spawn(conn);
    Ok(client)
}

type Change = (String, String, Vec<u8>);

async fn peek(c: &Client) -> anyhow::Result<Vec<Change>> {
    let rows = c
        .query(
            "SELECT lsn::text, xid::text, data FROM pg_logical_slot_peek_binary_changes(\
             'k9_slot', NULL, NULL, 'proto_version', '1', 'publication_names', 'k9_pub')",
            &[],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect())
}

fn lsn_text(v: u64) -> String {
    format!("{:X}/{:X}", v >> 32, v & 0xFFFF_FFFF)
}

fn parse_lsn(s: &str) -> u64 {
    let (hi, lo) = s.split_once('/').unwrap();
    (u64::from_str_radix(hi, 16).unwrap() << 32) | u64::from_str_radix(lo, 16).unwrap()
}

async fn cleanup(c: &Client) -> anyhow::Result<()> {
    c.batch_execute(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'k9_slot';
         DROP PUBLICATION IF EXISTS k9_pub;
         DROP TABLE IF EXISTS k9_a, k9_b;",
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn k9_pg_a_transaction_decodes_the_same_on_replay() -> anyhow::Result<()> {
    let c = connect().await?;
    let other = connect().await?;
    cleanup(&c).await?;
    c.batch_execute(
        "CREATE TABLE k9_a (id int PRIMARY KEY, v text, pad text);
         CREATE TABLE k9_b (id int PRIMARY KEY, v text, pad text);
         CREATE PUBLICATION k9_pub FOR TABLE k9_a, k9_b;",
    )
    .await?;
    // A slot can't be created in the implicit transaction that ran the DDL.
    c.batch_execute("SELECT pg_create_logical_replication_slot('k9_slot', 'pgoutput')")
        .await?;

    // T1, large and interleaved; T2 commits in its middle.
    c.batch_execute("BEGIN").await?;
    for chunk in 0..20 {
        let lo = chunk * 100;
        c.batch_execute(&format!(
            "INSERT INTO k9_a SELECT g, 'a', repeat('x', 2000) FROM generate_series({lo}, {lo} + 99) g;
             INSERT INTO k9_b SELECT g, 'b', repeat('y', 2000) FROM generate_series({lo}, {lo} + 99) g;"
        ))
        .await?;
        if chunk == 10 {
            other
                .batch_execute(
                    "BEGIN; INSERT INTO k9_a SELECT g, 't2', '' FROM generate_series(100000, 100009) g; COMMIT;",
                )
                .await?;
        }
    }
    c.batch_execute(
        "SAVEPOINT s1;
         INSERT INTO k9_b SELECT g, 'rolled back', '' FROM generate_series(50000, 50499) g;
         ROLLBACK TO SAVEPOINT s1;
         SAVEPOINT s2;
         UPDATE k9_a SET v = 'u' WHERE id % 3 = 0;
         RELEASE SAVEPOINT s2;
         DELETE FROM k9_b WHERE id % 5 = 0;
         COMMIT;",
    )
    .await?;
    other
        .batch_execute("INSERT INTO k9_b VALUES (200000, 't3', '')")
        .await?;

    let first = peek(&c).await?;
    let second = peek(&c).await?;
    assert_eq!(first.len(), second.len(), "the same number of messages");
    assert!(first == second, "a second decode of the same slot differs");

    // The commits, in stream order: T2, T1, T3 (pgoutput sends a transaction at its commit).
    let commits: Vec<usize> = (0..first.len())
        .filter(|&i| first[i].2[0] == b'C')
        .collect();
    assert_eq!(commits.len(), 3, "T2, T1 and T3");
    let t1 = (commits[0] + 1)..=commits[1];
    let t1_changes = first[t1.clone()]
        .iter()
        .filter(|m| matches!(m.2[0], b'I' | b'U' | b'D'))
        .count();
    // 4000 inserts; 667 + 3 updates (ids 0..1999 divisible by 3, and T2's 100002, 100005 and
    // 100008: committed before the UPDATE ran, so visible to it); 400 deletes. The rolled-back
    // subtransaction contributes nothing.
    assert_eq!(t1_changes, 4000 + 667 + 3 + 400);
    let rolled_back = first
        .iter()
        .any(|m| m.2[0] == b'I' && m.2.windows(11).any(|w| w == b"rolled back"));
    assert!(
        !rolled_back,
        "a rolled-back subtransaction's insert reached the stream"
    );
    // Within T1 the message LSNs never go backwards: the change order is the WAL order.
    let lsns: Vec<u64> = first[t1.clone()].iter().map(|m| parse_lsn(&m.0)).collect();
    assert!(
        lsns.windows(2).all(|w| w[0] <= w[1]),
        "T1's messages out of LSN order"
    );

    // A flush that committed T2 confirms its end; the replay from there is T1 then T3, unchanged.
    let t2_commit = &first[commits[0]].2;
    let t2_end = u64::from_be_bytes(t2_commit[10..18].try_into()?);
    c.execute(
        &format!(
            "SELECT pg_replication_slot_advance('k9_slot', '{}')",
            lsn_text(t2_end)
        ),
        &[],
    )
    .await?;
    // Relation messages ('R', 'Y') describe a table once per decoding session, before its first
    // change: a new session sends them again, so the replay may carry ones the first read sent
    // earlier (k9_a's went out in T2). They carry no row. Everything else, the transactions'
    // begins, changes and commits, must be the first read's suffix byte for byte.
    let replay = peek(&c).await?;
    let rows = |m: &[Change]| -> Vec<Change> {
        m.iter()
            .filter(|x| !matches!(x.2[0], b'R' | b'Y'))
            .cloned()
            .collect()
    };
    assert!(
        rows(&replay) == rows(&first[commits[0] + 1..]),
        "the replay's row messages after T2's commit aren't the first read's suffix"
    );
    let relations = |m: &[Change]| m.iter().filter(|x| x.2[0] == b'R').count();
    let resent = relations(&replay) - relations(&first[commits[0] + 1..]);
    assert_eq!(
        resent, 1,
        "k9_a's Relation message is sent again in the new session"
    );

    let spill = c
        .query_one(
            "SELECT spill_txns, spill_bytes FROM pg_stat_replication_slots WHERE slot_name = 'k9_slot'",
            &[],
        )
        .await?;
    let (spill_txns, spill_bytes): (i64, i64) = (spill.get(0), spill.get(1));
    let version: String = c.query_one("SHOW server_version", &[]).await?.get(0);
    println!(
        "K9 PostgreSQL {version}: {} messages, decoded twice identically; T1 {t1_changes} changes in \
         LSN order; replay after T2's commit = the suffix ({} messages, {resent} Relation message re-sent); spilled {spill_txns} \
         transactions, {spill_bytes} bytes",
        first.len(),
        replay.len()
    );
    cleanup(&c).await?;
    Ok(())
}
