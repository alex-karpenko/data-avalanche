//! What K7 and K12 share: the source servers' addresses, the pipeline loader, the golden files'
//! common writers, the cleanup's error collector, the `k7`/`k12` object checks, and `run`, which
//! holds a process-wide lock (the probes share `k7_pg`/`k12_pg` and the servers, so they take
//! turns even without `--test-threads=1`).
#![allow(dead_code)] // each probe uses its part

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_config::{FingerprintKey, Pipeline, load_str};
use data_avalanche_core::{LINEAGE_COLUMNS, SourcePosition, TableChangeLog};
use serde_json::{Value, json};
use stream_capability::k7::Message;
use tokio_postgres::{Client, NoTls};

pub const PG_DSN: &str =
    "host=127.0.0.1 port=55419 user=avalanche password=avalanche dbname=avalanche";
pub const MYSQL_URL: &str = "mysql://root:avalanche@127.0.0.1:53397/avalanche";

/// One probe at a time in the process.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn pg() -> Result<Client> {
    let (client, conn) = tokio_postgres::connect(PG_DSN, NoTls).await?;
    tokio::spawn(conn);
    Ok(client)
}

pub fn pipeline(yaml: &str) -> Pipeline {
    let loaded = load_str(yaml, &BTreeMap::new(), &FingerprintKey::from_bytes([1; 32]))
        .unwrap_or_else(|r| panic!("probe pipeline: {r:?}"));
    loaded
        .config
        .pipelines
        .into_values()
        .next()
        .expect("one pipeline")
}

pub fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

pub fn merged(mut a: Value, b: Value) -> Value {
    let (Some(a_map), Value::Object(b)) = (a.as_object_mut(), b) else {
        unreachable!("objects")
    };
    a_map.extend(b);
    a
}

// ---------------------------------------------------------------------------------------------
// The golden files

/// `log.arrow` (the events, the log's schema) and `log.json` (what the loader needs beside the
/// events to rebuild the `TableChangeLog`) in `d`.
pub fn write_log(d: &Path, log: &TableChangeLog, source: &Value) -> Result<()> {
    std::fs::create_dir_all(d)?;
    let first = log
        .events
        .first()
        .ok_or_else(|| anyhow!("{}: no events", d.display()))?;
    let mut w = arrow_ipc::writer::FileWriter::try_new(
        std::fs::File::create(d.join("log.arrow"))?,
        &first.schema(),
    )?;
    for b in &log.events {
        w.write(b)?;
    }
    w.finish()?;
    let required: Vec<&str> = log
        .schema
        .fields()
        .iter()
        .filter(|f| !f.is_nullable() && !LINEAGE_COLUMNS.contains(&f.name().as_str()))
        .map(|f| f.name().as_str())
        .collect();
    let meta = json!({
        "table": { "schema": log.table.schema, "name": log.table.name },
        "identifier": log.identifier,
        "required": required,
        "position": {
            "start": log.position.start.to_tagged(),
            "end": log.position.end.to_tagged(),
            "last_change": log.position.last_change.to_tagged(),
        },
        "txns": log.txns.iter().map(|t| json!({
            "txn": t.txn.to_tagged(),
            "commit": t.commit.as_ref().map(SourcePosition::to_tagged),
            "first_event": t.first_event,
            "events": t.events,
        })).collect::<Vec<_>>(),
        "source": source,
    });
    std::fs::write(
        d.join("log.json"),
        serde_json::to_string_pretty(&meta)? + "\n",
    )?;
    Ok(())
}

/// Framed registry messages as lines of base64 `{"key","value"}`; a tombstone's value is null.
pub fn write_framed(path: &Path, messages: &[Message]) -> Result<()> {
    let b64 = |b: &Option<Vec<u8>>| b.as_ref().map(|b| B64.encode(b));
    let mut lines = String::new();
    for (k, v) in messages {
        lines += &serde_json::to_string(&json!({ "key": b64(k), "value": b64(v) }))?;
        lines.push('\n');
    }
    std::fs::write(path, lines)?;
    Ok(())
}

/// The registry's schemas of a topic's two subjects, as it holds them.
pub fn write_schemas(
    path: &Path,
    (key, value): &(Option<(u32, String)>, (u32, String)),
) -> Result<()> {
    let entry = |(id, schema): &(u32, String)| json!({ "id": id, "schema": schema });
    let schemas = json!({ "key": key.as_ref().map(entry), "value": entry(value) });
    std::fs::write(path, serde_json::to_string_pretty(&schemas)? + "\n")?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The servers

/// Slots, publications and schemas whose names start with `prefix` (`k7`, `k12`).
pub async fn pg_leftovers(c: &Client, prefix: &str) -> Result<Vec<String>> {
    let like = format!("{prefix}%");
    let mut left = Vec::new();
    for r in c
        .query(
            "SELECT 'slot ' || slot_name FROM pg_replication_slots WHERE slot_name LIKE $1 \
             UNION ALL SELECT 'publication ' || pubname FROM pg_publication WHERE pubname LIKE $1 \
             UNION ALL SELECT 'schema ' || nspname FROM pg_namespace WHERE nspname LIKE $1",
            &[&like],
        )
        .await?
    {
        left.push(r.get(0));
    }
    Ok(left)
}

/// Waits until the slots named `names` exist and are read.
pub async fn slots_active(admin: &Client, names: &[&str], t: Duration) -> Result<()> {
    let deadline = tokio::time::Instant::now() + t;
    loop {
        let n: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = ANY($1) AND active",
                &[&names],
            )
            .await?
            .get(0);
        if n == names.len() as i64 {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            bail!("Debezium's slots {names:?} aren't active after {t:?}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// A walsender still holding a slot named `prefix%` (ours dropped without close, or Debezium's
/// stopping) is ended; then the inactive slots are dropped, until none is left (30 s at most).
/// If some stay, the error names them and the last error of the statements.
pub async fn drop_slots(admin: &Client, prefix: &str) -> Result<()> {
    let like = format!("{prefix}%");
    let mut last_error = None;
    let mut left: Vec<String> = Vec::new();
    for _ in 0..60 {
        let dropped = admin
            .batch_execute(&format!(
                "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
                 WHERE slot_name LIKE '{like}' AND active_pid IS NOT NULL;
                 SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                 WHERE slot_name LIKE '{like}' AND NOT active;"
            ))
            .await;
        if let Err(e) = dropped {
            last_error = Some(e);
        }
        left = admin
            .query(
                "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE $1",
                &[&like],
            )
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect();
        if left.is_empty() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    match last_error {
        Some(e) => bail!("the slots {left:?} remain after 30 s; the last error: {e}"),
        None => bail!("the slots {left:?} remain after 30 s"),
    }
}

/// The connection ids of the server's binlog dumps.
pub async fn binlog_dumps(c: &mut mysql_async::Conn) -> Result<Vec<u64>> {
    use mysql_async::prelude::Queryable;
    Ok(
        c.query("SELECT id FROM performance_schema.processlist WHERE command LIKE 'Binlog Dump%'")
            .await?,
    )
}

// ---------------------------------------------------------------------------------------------
// The runs

/// The errors of steps that all run: each printed when it happens, all of them in the result.
#[derive(Default)]
pub struct Failures(Vec<String>);

impl Failures {
    pub fn note(&mut self, what: &str, r: Result<()>) {
        if let Err(e) = r {
            println!("{what}: {e:#}");
            self.0.push(format!("{what}: {e:#}"));
        }
    }

    pub fn result(self) -> Result<()> {
        match self.0.is_empty() {
            true => Ok(()),
            false => bail!("{}", self.0.join("; ")),
        }
    }
}

/// Prefixes each name with what it is, for a leftover list.
pub fn named(what: &str, names: Vec<String>) -> Vec<String> {
    names.into_iter().map(|n| format!("{what} {n}")).collect()
}

/// `check` until it lists nothing, at most 30 s (topic deletion is asynchronous); the last list.
pub async fn settle<F, Fut>(mut check: F) -> Result<Vec<String>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Vec<String>>>,
{
    let mut left = Vec::new();
    for _ in 0..60 {
        left = check().await?;
        if left.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Ok(left)
}

/// Runs `body` in its own task (a panic there is an error here), then `cleanup` whatever the
/// outcome, then the leftover `check` (see `settle`); fails with every one of their errors.
/// Returns what the body returned. Holds the process-wide lock throughout, and says `label`
/// (`K7`, `K12`) and `cleaned` (what the check covers) in its messages.
pub async fn run<B, R, K, F, Fut>(
    label: &str,
    cleaned: &str,
    body: B,
    cleanup: K,
    check: F,
) -> Result<R>
where
    B: Future<Output = Result<R>> + Send + 'static,
    R: Send + 'static,
    K: Future<Output = Result<()>>,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Vec<String>>>,
{
    let _turn = ONE_AT_A_TIME.lock().await;
    let mut failed = Failures::default();
    let result = match tokio::spawn(body).await {
        Ok(r) => r,
        Err(e) => Err(anyhow!("the probe panicked: {e}")),
    };
    let (value, result) = match result {
        Ok(v) => (Some(v), Ok(())),
        Err(e) => (None, Err(e)),
    };
    failed.note("the probe", result);
    failed.note("the cleanup", cleanup.await);
    let left = settle(check).await.and_then(|left| match left.is_empty() {
        true => Ok(()),
        false => Err(anyhow!("{label} left behind: {left:?}")),
    });
    failed.note("the leftover check", left);
    failed.result()?;
    println!("cleanup: no {cleaned} left");
    Ok(value.expect("a value when the probe passed"))
}
