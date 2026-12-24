//! K7 (M20b, DA-SINK-19). The capture: real Debezium 3.8 output and our own source's change log,
//! recorded on the same database changes, checked in as the codec's golden files
//! (`crates/data-avalanche-codec/tests/golden/debezium/{pg,pg-keyed,mysql}`).
//!
//! Per server, before the workload:
//! - two Debezium connectors on the fixture tables, `snapshot.mode=no_data`,
//!   `tombstones.on.delete=true`, the defaults otherwise: `k7-<srv>-json` (`JsonConverter`, schemas
//!   on, topic prefix `k7<srv>j`) and `k7-<srv>-avro` (Confluent's `AvroConverter`, `k7<srv>a`);
//! - our source (`PgConnector` with slot and publication `k7_pg_ours`, or `MySqlConnector`) on a
//!   changelog pipeline, its events fed into a `TableLog` per table, committed per transaction.
//!
//! The workload, one transaction per statement: insert row 1 with the edge values (NaN and the
//! infinities, a negative decimal, `u64::MAX`, a MySQL `time` below zero and past a day, a NULL
//! array element), insert row 2 with every nullable column NULL, update row 1, delete row 2; on
//! MySQL also a change of row 1's key. On PostgreSQL also, on `k7_pg.keyed`, whose identity is the
//! default (a delete's before-image is the key only), with two `NOT NULL` non-key columns and
//! six wide ones: an insert, an update of `v` (the wide values unchanged: TOAST), a change of the
//! key, and a delete.
//!
//! The consumers (`k7_jdbc_sink_rebuilds_from_our_topic`): our source on the workload again, the
//! `debezium` envelope's messages (JSON and Avro, tombstones off and on) on our own topics
//! (`k7ours…`), and Debezium's JDBC sink rebuilding each server's `types` table from them into
//! `k7_target` on test-infra's PostgreSQL.
//!
//! Cleanup runs on failure too (each probe runs in its own task, so a panic is caught): the
//! connectors (stopped, their offsets cleared), the slots and publications, the fixtures and the
//! target schema, the topics, the subjects and the sinks' consumer groups. Then the test asserts
//! that no K7 name is left (`leftovers`).
#![cfg(feature = "k7")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use data_avalanche_core::TableChangeLog;
use data_avalanche_pipeline::Lineage;
use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use stream_capability::k7::{
    Connect, Headers, Message, delete_subjects, delete_topics, groups, read_topic,
    read_topic_headers, subject_schema, subjects, topics,
};

#[path = "k7/harness.rs"]
mod harness;
#[path = "k7/ours.rs"]
mod ours;
#[path = "k7/sink.rs"]
mod sink;

use harness::{
    Failures, MYSQL_URL, binlog_dumps, drop_slots, install_crypto_provider, merged, named, pg,
    pg_leftovers, pipeline, write_framed, write_log, write_schemas,
};
use ours::{read_ours, start_ours};
use tokio_postgres::Client;

/// The replica ids of the two Debezium MySQL connectors and of ours: distinct, and far from the
/// ids test-infra's tests derive.
const DEBEZIUM_SERVER_IDS: [u32; 2] = [184_071, 184_072];
const OUR_SERVER_ID: u32 = 184_070;
const T: Duration = Duration::from_secs(90);

fn golden_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/data-avalanche-codec/tests/golden/debezium")
        .join(name)
}

/// The converters of a `json` or `avro` connector.
fn converters(encoding: &str) -> Value {
    match encoding {
        "json" => json!({
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "true",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "true",
        }),
        _ => json!({
            "key.converter": "io.confluent.connect.avro.AvroConverter",
            "key.converter.schema.registry.url": "http://schema-registry:8081",
            "value.converter": "io.confluent.connect.avro.AvroConverter",
            "value.converter.schema.registry.url": "http://schema-registry:8081",
        }),
    }
}

// ---------------------------------------------------------------------------------------------
// The golden files

/// One table's capture: our log, and Debezium's messages on the table's two topics.
struct Capture {
    log: TableChangeLog,
    json: Vec<Message>,
    /// The JSON messages' headers (the Avro topic's are the same names).
    json_headers: Vec<Headers>,
    avro: Vec<Message>,
    /// The registry's `(id, schema)` of the Avro topic's `-key` and `-value` subjects.
    avro_schemas: (Option<(u32, String)>, (u32, String)),
}

/// Debezium's `source` facts the log doesn't carry, from the first JSON message's `source` block:
/// the connector, its name, MySQL's `server_id` and the binlog file's base name.
fn golden_source(json_messages: &[Message]) -> Result<Value> {
    let v: Value = serde_json::from_slice(
        json_messages
            .first()
            .and_then(|(_, v)| v.as_deref())
            .ok_or_else(|| anyhow!("no Debezium message"))?,
    )?;
    let s = &v["payload"]["source"];
    Ok(json!({
        "connector": s["connector"],
        "name": s["name"],
        "server_id": s.get("server_id").cloned().unwrap_or(Value::Null),
        "binlog_base": s["file"].as_str().and_then(|f| f.rsplit_once('.')).map(|(b, _)| b),
    }))
}

/// A JSON message's text as it is, checked to be one line of JSON; `null` for a null.
fn raw_json(b: &Option<Vec<u8>>) -> Result<String> {
    let Some(b) = b else {
        return Ok("null".into());
    };
    let text = std::str::from_utf8(b)?;
    serde_json::from_str::<Value>(text)?;
    if text.contains('\n') {
        bail!("a JSON message spans lines");
    }
    Ok(text.to_string())
}

fn write_golden(dir: &str, c: &Capture, source: &Value) -> Result<()> {
    let d = golden_dir(dir);
    std::fs::create_dir_all(&d)?;
    let log = &c.log;
    // log.arrow and log.json.
    write_log(&d, log, source)?;
    // json.jsonl: Debezium's JSON messages as Kafka holds them, their text spliced in unchanged
    // (field order and number forms kept); a null is `null`. A message with headers also has
    // `headers`, each name and its value's text.
    let mut lines = String::new();
    for ((k, v), h) in c.json.iter().zip(&c.json_headers) {
        lines += &format!(r#"{{"key":{},"value":{}"#, raw_json(k)?, raw_json(v)?);
        if !h.is_empty() {
            let mut headers = serde_json::Map::new();
            for (name, value) in h {
                let text = match value {
                    Some(b) => Value::String(String::from_utf8(b.clone())?),
                    None => Value::Null,
                };
                headers.insert(name.clone(), text);
            }
            lines += &format!(r#","headers":{}"#, Value::Object(headers));
        }
        lines.push_str("}\n");
    }
    std::fs::write(d.join("json.jsonl"), lines)?;
    // avro.jsonl: the framed bytes, base64; avro-schemas.json: the registry's schemas.
    write_framed(&d.join("avro.jsonl"), &c.avro)?;
    write_schemas(&d.join("avro-schemas.json"), &c.avro_schemas)?;
    println!(
        "{dir}: {} events, {} JSON and {} Avro messages ({} tombstones) -> {}",
        log.events.iter().map(|b| b.num_rows()).sum::<usize>(),
        c.json.len(),
        c.avro.len(),
        c.json.iter().filter(|(_, v)| v.is_none()).count(),
        d.display()
    );
    Ok(())
}

/// Debezium's messages of one table: both topics, read once each holds `expected` messages, and
/// the Avro topic's subjects. Each Avro message must carry the subject's latest schema id.
async fn debezium(
    log: TableChangeLog,
    json_topic: &str,
    avro_topic: &str,
    expected: i64,
) -> Result<Capture> {
    let (json, json_headers) = read_topic_headers(json_topic, expected, T)
        .await?
        .into_iter()
        .unzip();
    let avro = read_topic(avro_topic, expected, T).await?;
    let key = subject_schema(&format!("{avro_topic}-key")).await?;
    let value = subject_schema(&format!("{avro_topic}-value"))
        .await?
        .ok_or_else(|| anyhow!("no {avro_topic}-value subject"))?;
    let framed = |b: &[u8], id: u32| b.len() > 5 && b[0] == 0 && b[1..5] == id.to_be_bytes();
    for (k, v) in &avro {
        if let (Some(k), Some((id, _))) = (k, &key)
            && !framed(k, *id)
        {
            bail!("{avro_topic}: a key not framed with schema id {id}");
        }
        if let Some(v) = v
            && !framed(v, value.0)
        {
            bail!(
                "{avro_topic}: a value not framed with schema id {}",
                value.0
            );
        }
    }
    Ok(Capture {
        log,
        json,
        json_headers,
        avro,
        avro_schemas: (key, value),
    })
}

// ---------------------------------------------------------------------------------------------
// PostgreSQL

const PG_FIXTURE: &str = "
DROP SCHEMA IF EXISTS k7_pg CASCADE;
CREATE SCHEMA k7_pg;
CREATE TABLE k7_pg.types (
    id int PRIMARY KEY,
    c_smallint smallint,
    c_bigint bigint,
    c_numeric numeric(12,3),
    c_numeric_any numeric,
    c_real real,
    c_double double precision,
    c_boolean boolean,
    c_text text,
    c_date date,
    c_time time,
    c_timestamp timestamp,
    c_timestamptz timestamptz,
    c_uuid uuid,
    c_jsonb jsonb,
    c_bytea bytea,
    c_int_array int[]
);
ALTER TABLE k7_pg.types REPLICA IDENTITY FULL;
CREATE TABLE k7_pg.keyed (
    id int PRIMARY KEY,
    v text,
    t text,
    n int NOT NULL,
    a int[] NOT NULL,
    ta text[],
    b bigint[],
    y bytea,
    j jsonb
);
-- Out of line and uncompressed, so the wide values are TOASTed and an update of `v` leaves them
-- unchanged.
ALTER TABLE k7_pg.keyed ALTER COLUMN t SET STORAGE EXTERNAL, ALTER COLUMN a SET STORAGE EXTERNAL,
    ALTER COLUMN ta SET STORAGE EXTERNAL, ALTER COLUMN b SET STORAGE EXTERNAL,
    ALTER COLUMN y SET STORAGE EXTERNAL, ALTER COLUMN j SET STORAGE EXTERNAL;
";

/// One transaction per statement.
const PG_WORKLOAD: [&str; 8] = [
    "INSERT INTO k7_pg.types VALUES (1, -32768, 9223372036854775807, 123456789.125, \
     -12345678901234567.123456789, 'NaN', 'Infinity', true, 'héllo ✓ \"q\" \\ 😀', '2026-12-23', \
     '23:59:59.999999', '2026-12-23 10:11:12.123456', '2026-12-23 10:11:12.123456+02', \
     'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{\"a\": [1, 2.5, null], \"b\": \"x\"}', \
     '\\x00ff10', '{1,NULL,3}')",
    "INSERT INTO k7_pg.types (id) VALUES (2)",
    "UPDATE k7_pg.types SET c_text = 'changed', c_numeric = -98765.432, c_real = '-Infinity' \
     WHERE id = 1",
    "DELETE FROM k7_pg.types WHERE id = 2",
    KEYED_INSERT,
    "UPDATE k7_pg.keyed SET v = 'b' WHERE id = 1",
    "UPDATE k7_pg.keyed SET id = 2 WHERE id = 1",
    "DELETE FROM k7_pg.keyed WHERE id = 2",
];

/// Every wide value about 10 kB or more: `t` text, `a` int[], `ta` text[], `b` bigint[], `y`
/// bytea, `j` jsonb.
const KEYED_INSERT: &str = "INSERT INTO k7_pg.keyed VALUES (1, 'a', repeat('t', 10000), 7, \
     ARRAY(SELECT generate_series(1, 3000)), ARRAY(SELECT repeat('s', 10) FROM generate_series(1, 1000)), \
     ARRAY(SELECT generate_series(1, 2000)::bigint), decode(repeat('ab', 10000), 'hex'), \
     jsonb_build_object('k', repeat('j', 10000)))";

const PG_PIPELINE: &str = r#"
config_version: 1
globals:
  state: { bucket: app-state }
pipelines:
  k7:
    id: k7
    source:
      host: 127.0.0.1
      port: 55419
      db: avalanche
      user: avalanche
      password: avalanche
      ssl_mode: disable
      postgres: { publication: k7_pg_ours, slot: k7_pg_ours, heartbeat: 1s }
    tables:
      include: [k7_pg.types, k7_pg.keyed]
    sink: { type: delta, bucket: lake, write_mode: changelog, delta: {} }
"#;

fn pg_connector(encoding: &str) -> Value {
    let e = &encoding[..1];
    merged(
        json!({
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": "host.docker.internal",
            "database.port": "55419",
            "database.user": "avalanche",
            "database.password": "avalanche",
            "database.dbname": "avalanche",
            "topic.prefix": format!("k7pg{e}"),
            "plugin.name": "pgoutput",
            "slot.name": format!("k7_pg_{encoding}"),
            "publication.name": format!("k7_pg_{encoding}"),
            "publication.autocreate.mode": "filtered",
            "table.include.list": "k7_pg.types,k7_pg.keyed",
            "snapshot.mode": "no_data",
            "tombstones.on.delete": "true",
        }),
        converters(encoding),
    )
}

async fn capture_pg() -> Result<()> {
    let admin = pg().await?;
    admin.batch_execute(PG_FIXTURE).await?;
    let connect = Connect::new();
    for enc in ["json", "avro"] {
        connect
            .start(&format!("k7-pg-{enc}"), pg_connector(enc))
            .await?;
    }
    for enc in ["json", "avro"] {
        connect.wait_running(&format!("k7-pg-{enc}"), T).await?;
    }
    // Debezium streams from its slot's start: wait until both slots exist and are read.
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let n: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_replication_slots \
                 WHERE slot_name IN ('k7_pg_json', 'k7_pg_avro') AND active",
                &[],
            )
            .await?
            .get(0);
        if n == 2 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            bail!("Debezium's slots aren't active after {T:?}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    install_crypto_provider();
    let p = pipeline(PG_PIPELINE);
    let c = data_avalanche_source_pg::PgConnector::new(&p)?;
    let (mut s, tables, from) = start_ours(&c).await?;
    for st in PG_WORKLOAD {
        admin.batch_execute(st).await?;
        if st == KEYED_INSERT {
            // The wide values are stored out of line, so the update of `v` leaves them unchanged.
            let inline: Vec<String> = admin
                .query(
                    "SELECT c FROM k7_pg.keyed, LATERAL (VALUES \
                     ('t', pg_column_toast_chunk_id(t)), ('a', pg_column_toast_chunk_id(a)), \
                     ('ta', pg_column_toast_chunk_id(ta)), ('b', pg_column_toast_chunk_id(b)), \
                     ('y', pg_column_toast_chunk_id(y)), ('j', pg_column_toast_chunk_id(j))) \
                     AS x(c, chunk) WHERE id = 1 AND chunk IS NULL",
                    &[],
                )
                .await?
                .iter()
                .map(|r| r.get(0))
                .collect();
            if !inline.is_empty() {
                bail!("k7_pg.keyed's {inline:?} aren't TOASTed out of line");
            }
        }
    }
    let lineage = Lineage {
        source_db: format!("{}/{}", p.source.host, p.source.db),
        pipeline: p.name.clone(),
    };
    let logs = read_ours(&mut s, &tables, &from, &lineage, PG_WORKLOAD.len(), T).await?;
    s.close().await?;

    let mut by_name: BTreeMap<String, TableChangeLog> = logs
        .into_iter()
        .map(|l| (l.table.name.clone(), l))
        .collect();
    let types = by_name
        .remove("types")
        .ok_or_else(|| anyhow!("no types log"))?;
    let keyed = by_name
        .remove("keyed")
        .ok_or_else(|| anyhow!("no keyed log"))?;
    // types: 4 events + 1 tombstone. keyed: 4 events, the key change split into a delete and a
    // create, 2 tombstones.
    let types = debezium(types, "k7pgj.k7_pg.types", "k7pga.k7_pg.types", 5).await?;
    let keyed = debezium(keyed, "k7pgj.k7_pg.keyed", "k7pga.k7_pg.keyed", 7).await?;
    let source = golden_source(&types.json)?;
    write_golden("pg", &types, &source)?;
    write_golden("pg-keyed", &keyed, &source)?;
    Ok(())
}

/// Every step is tried, its error printed; an error of any fails the cleanup at the end.
async fn cleanup_pg() -> Result<()> {
    let mut failed = Failures::default();
    let connect = Connect::new();
    for enc in ["json", "avro"] {
        let name = format!("k7-pg-{enc}");
        failed.note(&name, connect.remove(&name).await);
    }
    failed.note(
        "the slots, publications and schema",
        drop_pg_objects().await,
    );
    failed.note("the topics", delete_topics("k7pg").await);
    failed.note("the subjects", delete_subjects("k7pg").await);
    failed.result()
}

/// The `k7%` slots, publications and the fixture's schema: each step tried, its error noted, so
/// a failed one (a slot still held) doesn't leave the others behind.
async fn drop_pg_objects() -> Result<()> {
    let admin = pg().await?;
    let mut failed = Failures::default();
    failed.note("the slots", drop_slots(&admin, "k7").await);
    match admin
        .query(
            "SELECT pubname FROM pg_publication WHERE pubname LIKE 'k7%'",
            &[],
        )
        .await
    {
        Ok(rows) => {
            for r in rows {
                let name: String = r.get(0);
                let dropped = admin
                    .batch_execute(&format!("DROP PUBLICATION IF EXISTS \"{name}\""))
                    .await;
                failed.note(
                    &format!("the publication {name}"),
                    dropped.map_err(Into::into),
                );
            }
        }
        Err(e) => failed.note("the publications", Err(e.into())),
    }
    let schema = admin
        .batch_execute("DROP SCHEMA IF EXISTS k7_pg CASCADE")
        .await;
    failed.note("the schema k7_pg", schema.map_err(Into::into));
    failed.result()
}

// ---------------------------------------------------------------------------------------------
// MySQL

const MYSQL_FIXTURE: &str = "
DROP DATABASE IF EXISTS k7_my;
CREATE DATABASE k7_my;
CREATE TABLE k7_my.types (
    id int PRIMARY KEY,
    c_tinyint tinyint,
    c_bool tinyint(1),
    c_ubigint bigint unsigned,
    c_decimal decimal(12,3),
    c_float float,
    c_double double,
    c_varchar varchar(20) CHARACTER SET utf8mb4,
    c_date date,
    c_time time(6),
    c_datetime datetime(6),
    c_timestamp timestamp(6) NULL,
    c_json json,
    c_blob blob,
    c_enum enum('x','y'),
    c_set set('a','b'),
    c_bit bit(5),
    c_year year
);
";

/// One transaction per statement, in a session at UTC.
const MYSQL_WORKLOAD: [&str; 5] = [
    "INSERT INTO k7_my.types VALUES (1, -128, 1, 18446744073709551615, 123456789.125, 3.25, \
     1.5e300, 'héllo ✓ \"q\" \\\\ 😀', '2026-12-23', '-123:45:06.789012', \
     '2026-12-23 10:11:12.123456', '2026-12-23 10:11:12.123456', \
     '{\"a\": [1, 2.5, null], \"b\": \"x\"}', x'00ff10', 'y', 'a,b', b'10101', 2026)",
    "INSERT INTO k7_my.types (id) VALUES (2)",
    "UPDATE k7_my.types SET c_varchar = 'changed', c_decimal = -98765.432 WHERE id = 1",
    "UPDATE k7_my.types SET id = 3 WHERE id = 1",
    "DELETE FROM k7_my.types WHERE id = 2",
];

fn mysql_pipeline() -> String {
    format!(
        r#"
config_version: 1
globals:
  state: {{ bucket: app-state }}
pipelines:
  k7:
    id: k7_my
    source:
      type: mysql
      host: 127.0.0.1
      port: 53397
      db: k7_my
      user: root
      password: avalanche
      ssl_mode: disable
      mysql: {{ replication_type: gtid, heartbeat: 1s, server_id: {OUR_SERVER_ID} }}
    tables:
      include: [types]
    sink: {{ type: delta, bucket: lake, write_mode: changelog, delta: {{}} }}
"#
    )
}

fn mysql_connector(encoding: &str, server_id: u32) -> Value {
    let e = &encoding[..1];
    merged(
        json!({
            "connector.class": "io.debezium.connector.mysql.MySqlConnector",
            "database.hostname": "host.docker.internal",
            "database.port": "53397",
            "database.user": "root",
            "database.password": "avalanche",
            "database.server.id": server_id.to_string(),
            "topic.prefix": format!("k7my{e}"),
            "database.include.list": "k7_my",
            "table.include.list": "k7_my.types",
            "snapshot.mode": "no_data",
            "tombstones.on.delete": "true",
            "schema.history.internal.kafka.bootstrap.servers": "kafka-44:19092",
            "schema.history.internal.kafka.topic": format!("k7my{e}-history"),
        }),
        converters(encoding),
    )
}

async fn capture_mysql() -> Result<()> {
    let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
    admin.query_drop(MYSQL_FIXTURE).await?;
    // A dump of an earlier run may linger (MySQL notices a gone replica only when it next
    // sends): the new connectors' dumps are the ones not running yet.
    let before = binlog_dumps(&mut admin).await?;
    let connect = Connect::new();
    for (enc, id) in ["json", "avro"].into_iter().zip(DEBEZIUM_SERVER_IDS) {
        connect
            .start(&format!("k7-my-{enc}"), mysql_connector(enc, id))
            .await?;
    }
    for enc in ["json", "avro"] {
        connect.wait_running(&format!("k7-my-{enc}"), T).await?;
    }
    // Debezium reads the binlog from where its (schema-only) snapshot began: wait until both
    // connectors' binlog dumps run.
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let new = binlog_dumps(&mut admin).await?;
        if new.iter().filter(|id| !before.contains(id)).count() >= 2 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            bail!("Debezium's binlog dumps don't run after {T:?}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    install_crypto_provider();
    let p = pipeline(&mysql_pipeline());
    let c = data_avalanche_source_mysql::MySqlConnector::new(&p)?;
    let (mut s, tables, from) = start_ours(&c).await?;
    admin.query_drop("SET time_zone = '+00:00'").await?;
    for st in MYSQL_WORKLOAD {
        admin.query_drop(st).await?;
    }
    let lineage = Lineage {
        source_db: format!("{}/{}", p.source.host, p.source.db),
        pipeline: p.name.clone(),
    };
    let mut logs = read_ours(&mut s, &tables, &from, &lineage, MYSQL_WORKLOAD.len(), T).await?;
    s.close().await?;
    let log = logs.pop().ok_or_else(|| anyhow!("no types log"))?;
    // 5 events, the key change split into a delete and a create, 2 tombstones.
    let types = debezium(log, "k7myj.k7_my.types", "k7mya.k7_my.types", 8).await?;
    let source = golden_source(&types.json)?;
    write_golden("mysql", &types, &source)?;
    Ok(())
}

/// Every step is tried, its error printed; an error of any fails the cleanup at the end.
async fn cleanup_mysql() -> Result<()> {
    let mut failed = Failures::default();
    let connect = Connect::new();
    for enc in ["json", "avro"] {
        let name = format!("k7-my-{enc}");
        failed.note(&name, connect.remove(&name).await);
    }
    let db = async {
        let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
        admin.query_drop("DROP DATABASE IF EXISTS k7_my").await?;
        Ok(())
    };
    failed.note("the database", db.await);
    failed.note("the topics", delete_topics("k7my").await);
    failed.note("the subjects", delete_subjects("k7my").await);
    failed.result()
}

// ---------------------------------------------------------------------------------------------
// The tests

/// What a K7 run left behind: `k7-` connectors, `k7` topics and subjects, `connect-k7-`
/// consumer groups (a sink's), PostgreSQL's `k7%` slots, publications and schemas (the fixture,
/// the sink's target), and MySQL's `k7%` databases. K7's tests run one at a time, so every K7
/// name counts.
async fn leftovers() -> Result<Vec<String>> {
    let mut left = pg_leftovers(&pg().await?, "k7").await?;
    left.extend(named("connector", Connect::new().named("k7-").await?));
    left.extend(named("topic", topics("k7")?));
    left.extend(named("subject", subjects("k7").await?));
    left.extend(named("consumer group", groups("connect-k7-")?));
    let mut my = mysql_async::Conn::from_url(MYSQL_URL).await?;
    left.extend(named(
        "database",
        my.query("SHOW DATABASES LIKE 'k7%'").await?,
    ));
    Ok(left)
}

async fn run<B, R, K>(body: B, cleanup: K) -> Result<R>
where
    B: Future<Output = Result<R>> + Send + 'static,
    R: Send + 'static,
    K: Future<Output = Result<()>>,
{
    harness::run(
        "K7",
        "k7% slot, publication, schema, database, connector, topic, subject or consumer group",
        body,
        cleanup,
        leftovers,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn k7_capture_postgresql() -> Result<()> {
    run(capture_pg(), cleanup_pg()).await
}

#[tokio::test(flavor = "multi_thread")]
async fn k7_capture_mysql() -> Result<()> {
    run(capture_mysql(), cleanup_mysql()).await
}

/// K7, the consumers: Debezium's JDBC sink rebuilds each server's `types` table from our topic,
/// in JSON and in Avro; then, with our tombstones, records what the sink does (D-M20b.7).
#[tokio::test(flavor = "multi_thread")]
async fn k7_jdbc_sink_rebuilds_from_our_topic() -> Result<()> {
    let body = async {
        let mut outcomes = sink::sink_pg().await?;
        outcomes.extend(sink::sink_mysql().await?);
        Ok(outcomes)
    };
    let outcomes = run(body, sink::cleanup_sink()).await?;
    sink::report(&outcomes)
}
