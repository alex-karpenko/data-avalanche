//! K9, MySQL and MariaDB (Sources_and_Sinks_Expansion.md §3.2, §11): is a transaction's change
//! stream the same when the binlog is read again? A binlog is a stored file, so this should hold
//! by construction; the probe checks what the source actually receives: the events of a binlog
//! dump (`mysql_async`, as `data-avalanche-source-mysql` reads it), read twice from the same
//! position, then once more from just after an earlier transaction, as a replay would.
//!
//! The workload: a large transaction T1 (2,000 inserts in batches; a savepoint rolled back;
//! updates; deletes) with T2 committed by another session in its middle, and T3 after it.
//! Servers: MySQL 9.7 and MariaDB 12.3 (the file binlog, test-infra's defaults).

#![cfg(feature = "k9")]

use futures::StreamExt;
use mysql_async::binlog::EventType;
use mysql_async::prelude::Queryable;
use mysql_async::{BinlogStreamRequest, Conn, Opts};

const MYSQL_97: &str = "mysql://root:avalanche@127.0.0.1:53397/avalanche";
const MARIADB_123: &str = "mysql://root:avalanche@127.0.0.1:53323/avalanche";

/// Type, end position, body: what a decoder sees of an event.
type Ev = (u8, u32, Vec<u8>);

async fn head(c: &mut Conn, mariadb: bool) -> anyhow::Result<(String, u64)> {
    let q = if mariadb {
        "SHOW BINLOG STATUS"
    } else {
        "SHOW BINARY LOG STATUS"
    };
    let row: mysql_async::Row = c.query_first(q).await?.expect("a binlog status");
    Ok((row.get(0).unwrap(), row.get(1).unwrap()))
}

async fn read(url: &str, server_id: u32, file: &str, pos: u64) -> anyhow::Result<Vec<Ev>> {
    let conn = Conn::new(Opts::from_url(url)?).await?;
    let mut stream = conn
        .get_binlog_stream(
            BinlogStreamRequest::new(server_id)
                .with_filename(file.as_bytes())
                .with_pos(pos)
                .with_non_blocking(),
        )
        .await?;
    let mut out = Vec::new();
    while let Some(e) = stream.next().await {
        let e = e?;
        let h = e.header();
        // The dump opens with a rotate and the format description, which a new session gets
        // again: not part of any transaction.
        if matches!(
            h.event_type(),
            Ok(EventType::ROTATE_EVENT | EventType::FORMAT_DESCRIPTION_EVENT)
        ) {
            continue;
        }
        out.push((h.event_type_raw(), h.log_pos(), e.data().to_vec()));
    }
    Ok(out)
}

async fn probe(url: &str, mariadb: bool, server_id: u32) -> anyhow::Result<()> {
    let opts = Opts::from_url(url)?;
    let mut c = Conn::new(opts.clone()).await?;
    let mut other = Conn::new(opts).await?;
    c.query_drop("DROP TABLE IF EXISTS k9").await?;
    c.query_drop("CREATE TABLE k9 (id int PRIMARY KEY, v varchar(32), pad text)")
        .await?;
    let (file, start) = head(&mut c, mariadb).await?;

    c.query_drop("BEGIN").await?;
    for chunk in 0..20 {
        let values: Vec<String> = (chunk * 100..chunk * 100 + 100)
            .map(|i| format!("({i}, 'a', REPEAT('x', 2000))"))
            .collect();
        c.query_drop(format!("INSERT INTO k9 VALUES {}", values.join(",")))
            .await?;
        if chunk == 10 {
            other.query_drop("BEGIN").await?;
            other
                .query_drop("INSERT INTO k9 VALUES (100000, 't2', '')")
                .await?;
            other.query_drop("COMMIT").await?;
        }
    }
    c.query_drop("SAVEPOINT s1").await?;
    c.query_drop("INSERT INTO k9 VALUES (50000, 'rolled back', '')")
        .await?;
    c.query_drop("ROLLBACK TO SAVEPOINT s1").await?;
    c.query_drop("UPDATE k9 SET v = 'u' WHERE id % 3 = 0")
        .await?;
    c.query_drop("DELETE FROM k9 WHERE id % 5 = 0").await?;
    c.query_drop("COMMIT").await?;
    other
        .query_drop("INSERT INTO k9 VALUES (200000, 't3', '')")
        .await?;

    let first = read(url, server_id, &file, start).await?;
    let second = read(url, server_id + 1, &file, start).await?;
    assert!(!first.is_empty());
    assert!(first == second, "a second read of the same binlog differs");

    // Transactions end with an XID event: T2's is the first after the table's DDL.
    let xids: Vec<usize> = (0..first.len())
        .filter(|&i| first[i].0 == EventType::XID_EVENT as u8)
        .collect();
    assert_eq!(xids.len(), 3, "T2, T1 and T3");
    let t2_end = first[xids[0]].1 as u64;
    let replay = read(url, server_id + 2, &file, t2_end).await?;
    assert!(
        replay[..] == first[xids[0] + 1..],
        "the read from T2's end isn't the first read's suffix"
    );
    let rows = first[xids[0] + 1..=xids[1]]
        .iter()
        .filter(|e| {
            // MySQL writes the v2 row events (30–32); MariaDB the v1 ones (23–25).
            matches!(
                EventType::try_from(e.0),
                Ok(EventType::WRITE_ROWS_EVENT
                    | EventType::UPDATE_ROWS_EVENT
                    | EventType::DELETE_ROWS_EVENT
                    | EventType::WRITE_ROWS_EVENT_V1
                    | EventType::UPDATE_ROWS_EVENT_V1
                    | EventType::DELETE_ROWS_EVENT_V1)
            )
        })
        .count();
    assert!(rows > 0, "T1's row events");
    let version: String = c.query_first("SELECT VERSION()").await?.unwrap();
    println!(
        "K9 {version}: {} events from {file}:{start}, read twice identically; T1 has {rows} row \
         events; the read from T2's end ({t2_end}) = the suffix ({} events)",
        first.len(),
        replay.len()
    );
    c.query_drop("DROP TABLE k9").await?;
    Ok(())
}

#[tokio::test]
async fn k9_mysql_97_a_transaction_reads_the_same_on_replay() -> anyhow::Result<()> {
    probe(MYSQL_97, false, 9901).await
}

#[tokio::test]
async fn k9_mariadb_123_a_transaction_reads_the_same_on_replay() -> anyhow::Result<()> {
    probe(MARIADB_123, true, 9911).await
}
