//! K11, PostgreSQL (DA-SINK-20; Data-Flow, a transaction's identity, S-M19a.3): can a position the
//! stream has passed equal the identity of a transaction it hasn't delivered yet?
//!
//! A PostgreSQL transaction's identity is its Begin's `final_lsn`: where its commit record starts.
//! The stored marker is a frontier: a delivered transaction's commit position (pgoutput Commit
//! `end_lsn`, where its commit record ends) or a keep-alive's `wal_end`. S-M19a.3 says a stored
//! position has *landed* a transaction when it covers the identity (`≥`). That holds only if no
//! frontier reached before the transaction is delivered can equal its `final_lsn`.
//!
//! The case measured: two transactions whose commit records are adjacent in the WAL. Session A
//! begins U and writes a row; session B commits T (its row, then its commit record); A commits U.
//! Nothing else writing, U's commit record starts where T's ends, so T's `end_lsn` (the frontier
//! once T is delivered) equals U's `final_lsn` while U is still undelivered.
//!
//! The contrast: two autocommit inserts, where U's row record sits between the commit records.
//!
//! Decoded with `pg_logical_slot_peek_binary_changes` (pgoutput protocol v1, as the source reads
//! it): Begin `B` final_lsn at bytes 1..9; Commit `C` flags, commit_lsn 2..10, end_lsn 10..18.
#![cfg(feature = "k9")]

use tokio_postgres::{Client, NoTls};

const PG: &str = "host=127.0.0.1 port=55419 user=avalanche password=avalanche dbname=avalanche";

async fn connect() -> anyhow::Result<Client> {
    let (client, conn) = tokio_postgres::connect(PG, NoTls).await?;
    tokio::spawn(conn);
    Ok(client)
}

fn lsn(v: u64) -> String {
    format!("{:X}/{:X}", v >> 32, v & 0xFFFF_FFFF)
}

fn be(b: &[u8]) -> u64 {
    u64::from_be_bytes(b.try_into().unwrap())
}

#[derive(Debug, Clone, Copy)]
struct Txn {
    final_lsn: u64,
    commit_lsn: u64,
    end_lsn: u64,
}

/// The slot's transactions in delivery order, by their Begin and Commit messages.
async fn transactions(c: &Client) -> anyhow::Result<Vec<Txn>> {
    let rows = c
        .query(
            "SELECT data FROM pg_logical_slot_peek_binary_changes(\
             'k11_slot', NULL, NULL, 'proto_version', '1', 'publication_names', 'k11_pub')",
            &[],
        )
        .await?;
    let mut out = Vec::new();
    let mut open: Option<u64> = None;
    for r in &rows {
        let d: Vec<u8> = r.get(0);
        match d[0] {
            b'B' => open = Some(be(&d[1..9])),
            b'C' => out.push(Txn {
                final_lsn: open.take().expect("a Commit after its Begin"),
                commit_lsn: be(&d[2..10]),
                end_lsn: be(&d[10..18]),
            }),
            _ => {}
        }
    }
    Ok(out)
}

async fn cleanup(c: &Client) -> anyhow::Result<()> {
    c.batch_execute(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'k11_slot';
         DROP PUBLICATION IF EXISTS k11_pub;
         DROP TABLE IF EXISTS k11_t;",
    )
    .await?;
    Ok(())
}

const ROUNDS: i32 = 20;

#[tokio::test]
async fn k11_pg_a_delivered_commit_position_can_equal_the_next_transactions_identity()
-> anyhow::Result<()> {
    let a = connect().await?;
    let b = connect().await?;
    cleanup(&a).await?;
    a.batch_execute(
        "CREATE TABLE k11_t (id int PRIMARY KEY, v text);
         CREATE PUBLICATION k11_pub FOR TABLE k11_t;",
    )
    .await?;
    a.batch_execute("SELECT pg_create_logical_replication_slot('k11_slot', 'pgoutput')")
        .await?;

    // Interleaved: A's row, then B's whole transaction, then A's commit.
    let mut id = 0;
    for _ in 0..ROUNDS {
        id += 2;
        a.batch_execute(&format!("BEGIN; INSERT INTO k11_t VALUES ({id}, 'u')"))
            .await?;
        b.batch_execute(&format!("INSERT INTO k11_t VALUES ({}, 't')", id + 1))
            .await?;
        a.batch_execute("COMMIT").await?;
    }
    let interleaved = transactions(&a).await?;
    a.batch_execute("SELECT pg_replication_slot_advance('k11_slot', pg_current_wal_lsn())")
        .await?;

    // Autocommit, back to back: each transaction's row record precedes its commit record.
    for _ in 0..ROUNDS {
        id += 2;
        a.batch_execute(&format!("INSERT INTO k11_t VALUES ({id}, 't')"))
            .await?;
        a.batch_execute(&format!("INSERT INTO k11_t VALUES ({}, 'u')", id + 1))
            .await?;
    }
    let autocommit = transactions(&a).await?;
    cleanup(&a).await?;

    let report = |name: &str, txns: &[Txn]| -> (usize, usize) {
        let (mut equal, mut pairs) = (0, 0);
        for w in txns.windows(2) {
            let (t, u) = (w[0], w[1]);
            pairs += 1;
            let rel = if t.end_lsn == u.final_lsn {
                equal += 1;
                "== U.final_lsn  (>= says U landed: it hasn't)"
            } else if t.end_lsn < u.final_lsn {
                "<  U.final_lsn"
            } else {
                ">  U.final_lsn  (!)"
            };
            println!(
                "{name}: T end_lsn {} {rel}; U final_lsn {} end_lsn {}",
                lsn(t.end_lsn),
                lsn(u.final_lsn),
                lsn(u.end_lsn)
            );
        }
        println!("{name}: {equal} of {pairs} adjacent pairs have T.end_lsn == U.final_lsn");
        (equal, pairs)
    };
    let (eq_i, pairs_i) = report("interleaved", &interleaved);
    let (eq_a, _) = report("autocommit", &autocommit);

    // Every transaction: the commit LSN is the Begin's final_lsn, and the commit ends past it, so
    // any position reached once it is delivered is strictly past its identity.
    for t in interleaved.iter().chain(&autocommit) {
        assert_eq!(
            t.commit_lsn, t.final_lsn,
            "Commit.commit_lsn = Begin.final_lsn"
        );
        assert!(
            t.end_lsn > t.final_lsn,
            "the commit record ends past its start"
        );
    }
    // No delivered transaction's frontier passes a later one's identity.
    for w in interleaved.windows(2).chain(autocommit.windows(2)) {
        assert!(w[0].end_lsn <= w[1].final_lsn);
    }
    assert!(
        pairs_i >= (ROUNDS as usize) * 2 - 2,
        "both sessions' transactions decoded"
    );
    assert!(
        eq_i > 0,
        "the interleaved workload makes adjacent commit records"
    );
    assert_eq!(
        eq_a, 0,
        "an autocommit's row record separates the commit records"
    );
    Ok(())
}
