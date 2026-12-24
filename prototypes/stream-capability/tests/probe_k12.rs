//! K12 (M20e). The Protobuf capture: Debezium 3.8 through Confluent's `ProtobufConverter`
//! (`optional.for.nullables=true`, D-M20e.1) and our own source's change log, recorded on the same
//! database changes, checked in as the codec's golden files
//! (`crates/data-avalanche-codec/tests/golden/debezium-protobuf/{pg,pg-keyed,mysql}`).
//!
//! K7's tables and workload (`probe_k7.rs`), with one change: row 1's `int[]` is `{1,2,3}`, since
//! a null element fails the converter (`k12_a_null_array_element_fails_the_converter`).
//!
//! Per server, before the workload: one Debezium connector on the fixture tables,
//! `snapshot.mode=no_data`, `tombstones.on.delete=true`, the Protobuf converter on key and value
//! (topic prefix `k12pgp` / `k12myp`, subjects `<topic>-key` and `-value`); and our source on a
//! changelog pipeline, as in K7 (`k7/ours.rs`). The `source` facts the log doesn't carry are
//! read from the server (MySQL's `@@server_id` and binlog base name), not from a JSON capture.
//!
//! Cleanup runs on failure too, then the test asserts that no K12 name is left.
#![cfg(feature = "k12")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use data_avalanche_core::TableChangeLog;
use data_avalanche_pipeline::Lineage;
use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use stream_capability::k7::{
    Connect, Message, delete_subjects, delete_topics, read_topic, subject_schema, subjects, topics,
};

#[path = "k7/harness.rs"]
mod harness;
#[path = "k7/ours.rs"]
mod ours;

use harness::{
    Failures, MYSQL_URL, binlog_dumps, drop_slots, install_crypto_provider, merged, named, pg,
    pg_leftovers, pipeline, slots_active, write_framed, write_log, write_schemas,
};
use ours::{read_ours, start_ours};

/// The replica ids of Debezium's MySQL connector and of ours: distinct from K7's and from the
/// ids test-infra's tests derive.
const DEBEZIUM_SERVER_ID: u32 = 184_081;
const OUR_SERVER_ID: u32 = 184_080;
const T: Duration = Duration::from_secs(90);

fn golden_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/data-avalanche-codec/tests/golden/debezium-protobuf")
        .join(name)
}

/// Confluent's Protobuf converter on key and value, nullable columns as proto3 `optional`.
fn converters() -> Value {
    json!({
        "key.converter": "io.confluent.connect.protobuf.ProtobufConverter",
        "key.converter.schema.registry.url": "http://schema-registry:8081",
        "key.converter.optional.for.nullables": "true",
        "value.converter": "io.confluent.connect.protobuf.ProtobufConverter",
        "value.converter.schema.registry.url": "http://schema-registry:8081",
        "value.converter.optional.for.nullables": "true",
    })
}

// ---------------------------------------------------------------------------------------------
// The golden files

/// One table's capture: our log, Debezium's messages, and the registry's `(id, schema)` of the
/// topic's `-key` and `-value` subjects.
struct Capture {
    log: TableChangeLog,
    messages: Vec<Message>,
    schemas: (Option<(u32, String)>, (u32, String)),
}

fn write_golden(dir: &str, c: &Capture, source: &Value) -> Result<()> {
    let d = golden_dir(dir);
    write_log(&d, &c.log, source)?;
    // protobuf.jsonl: the framed bytes (0x00, the schema id, the message indexes, the message).
    write_framed(&d.join("protobuf.jsonl"), &c.messages)?;
    write_schemas(&d.join("protobuf-schemas.json"), &c.schemas)?;
    println!(
        "{dir}: {} events, {} Protobuf messages ({} tombstones) -> {}",
        c.log.events.iter().map(|b| b.num_rows()).sum::<usize>(),
        c.messages.len(),
        c.messages.iter().filter(|(_, v)| v.is_none()).count(),
        d.display()
    );
    Ok(())
}

/// Debezium's messages of one table, read once the topic holds `expected`, and its subjects.
/// Every message is framed with the subject's latest id (a capture never changes a schema, so
/// the subject has one version) and the message index `[0]` (one `0x00`
/// byte: `Key` and `Envelope` are their files' first messages).
async fn debezium(log: TableChangeLog, topic: &str, expected: i64) -> Result<Capture> {
    let messages = read_topic(topic, expected, T).await?;
    let key = subject_schema(&format!("{topic}-key")).await?;
    let value = subject_schema(&format!("{topic}-value"))
        .await?
        .ok_or_else(|| anyhow!("no {topic}-value subject"))?;
    let framed =
        |b: &[u8], id: u32| b.len() > 6 && b[0] == 0 && b[1..5] == id.to_be_bytes() && b[5] == 0;
    for (k, v) in &messages {
        if let (Some(k), Some((id, _))) = (k, &key)
            && !framed(k, *id)
        {
            bail!("{topic}: a key not framed with schema id {id} and index [0]");
        }
        if let Some(v) = v
            && !framed(v, value.0)
        {
            bail!(
                "{topic}: a value not framed with schema id {} and index [0]",
                value.0
            );
        }
    }
    Ok(Capture {
        log,
        messages,
        schemas: (key, value),
    })
}

// ---------------------------------------------------------------------------------------------
// PostgreSQL

const PG_FIXTURE: &str = "
DROP SCHEMA IF EXISTS k12_pg CASCADE;
CREATE SCHEMA k12_pg;
CREATE TABLE k12_pg.types (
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
ALTER TABLE k12_pg.types REPLICA IDENTITY FULL;
CREATE TABLE k12_pg.keyed (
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
ALTER TABLE k12_pg.keyed ALTER COLUMN t SET STORAGE EXTERNAL, ALTER COLUMN a SET STORAGE EXTERNAL,
    ALTER COLUMN ta SET STORAGE EXTERNAL, ALTER COLUMN b SET STORAGE EXTERNAL,
    ALTER COLUMN y SET STORAGE EXTERNAL, ALTER COLUMN j SET STORAGE EXTERNAL;
";

/// One transaction per statement.
const PG_WORKLOAD: [&str; 8] = [
    "INSERT INTO k12_pg.types VALUES (1, -32768, 9223372036854775807, 123456789.125, \
     -12345678901234567.123456789, 'NaN', 'Infinity', true, 'héllo ✓ \"q\" \\ 😀', '2026-12-23', \
     '23:59:59.999999', '2026-12-23 10:11:12.123456', '2026-12-23 10:11:12.123456+02', \
     'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{\"a\": [1, 2.5, null], \"b\": \"x\"}', \
     '\\x00ff10', '{1,2,3}')",
    "INSERT INTO k12_pg.types (id) VALUES (2)",
    "UPDATE k12_pg.types SET c_text = 'changed', c_numeric = -98765.432, c_real = '-Infinity' \
     WHERE id = 1",
    "DELETE FROM k12_pg.types WHERE id = 2",
    KEYED_INSERT,
    "UPDATE k12_pg.keyed SET v = 'b' WHERE id = 1",
    "UPDATE k12_pg.keyed SET id = 2 WHERE id = 1",
    "DELETE FROM k12_pg.keyed WHERE id = 2",
];

/// Every wide value about 10 kB or more: `t` text, `a` int[], `ta` text[], `b` bigint[], `y`
/// bytea, `j` jsonb.
const KEYED_INSERT: &str = "INSERT INTO k12_pg.keyed VALUES (1, 'a', repeat('t', 10000), 7, \
     ARRAY(SELECT generate_series(1, 3000)), ARRAY(SELECT repeat('s', 10) FROM generate_series(1, 1000)), \
     ARRAY(SELECT generate_series(1, 2000)::bigint), decode(repeat('ab', 10000), 'hex'), \
     jsonb_build_object('k', repeat('j', 10000)))";

const PG_PIPELINE: &str = r#"
config_version: 1
globals:
  state: { bucket: app-state }
pipelines:
  k12:
    id: k12
    source:
      host: 127.0.0.1
      port: 55419
      db: avalanche
      user: avalanche
      password: avalanche
      ssl_mode: disable
      postgres: { publication: k12_pg_ours, slot: k12_pg_ours, heartbeat: 1s }
    tables:
      include: [k12_pg.types, k12_pg.keyed]
    sink: { type: delta, bucket: lake, write_mode: changelog, delta: {} }
"#;

fn pg_connector(name: &str, tables: &str) -> Value {
    merged(
        json!({
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": "host.docker.internal",
            "database.port": "55419",
            "database.user": "avalanche",
            "database.password": "avalanche",
            "database.dbname": "avalanche",
            "topic.prefix": name.replace('-', ""),
            "plugin.name": "pgoutput",
            "slot.name": name.replace('-', "_"),
            "publication.name": name.replace('-', "_"),
            "publication.autocreate.mode": "filtered",
            "table.include.list": tables,
            "snapshot.mode": "no_data",
            "tombstones.on.delete": "true",
        }),
        converters(),
    )
}

async fn capture_pg() -> Result<()> {
    let admin = pg().await?;
    admin.batch_execute(PG_FIXTURE).await?;
    let connect = Connect::new();
    connect
        .start(
            "k12-pgp",
            pg_connector("k12-pgp", "k12_pg.types,k12_pg.keyed"),
        )
        .await?;
    connect.wait_running("k12-pgp", T).await?;
    slots_active(&admin, &["k12_pgp"], T).await?;

    install_crypto_provider();
    let p = pipeline(PG_PIPELINE);
    let c = data_avalanche_source_pg::PgConnector::new(&p)?;
    let (mut s, tables, from) = start_ours(&c).await?;
    for st in PG_WORKLOAD {
        admin.batch_execute(st).await?;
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
    // As K7: types 4 events + 1 tombstone; keyed 4 events, the key change a delete, its
    // tombstone and a create, and the delete's tombstone.
    let types = debezium(types, "k12pgp.k12_pg.types", 5).await?;
    let keyed = debezium(keyed, "k12pgp.k12_pg.keyed", 7).await?;
    let source = json!({
        "connector": "postgresql", "name": "k12pgp", "server_id": null, "binlog_base": null,
    });
    write_golden("pg", &types, &source)?;
    write_golden("pg-keyed", &keyed, &source)?;
    Ok(())
}

/// The connector stops at the first row with a null `int[]` element: its task fails with a
/// `NullPointerException` in the converter, and nothing is written to the topic.
async fn null_element_pg() -> Result<String> {
    let admin = pg().await?;
    admin
        .batch_execute(
            "DROP SCHEMA IF EXISTS k12_pg CASCADE; CREATE SCHEMA k12_pg; \
             CREATE TABLE k12_pg.nulls (id int PRIMARY KEY, a int[]); \
             ALTER TABLE k12_pg.nulls REPLICA IDENTITY FULL;",
        )
        .await?;
    let connect = Connect::new();
    connect
        .start("k12-pgn", pg_connector("k12-pgn", "k12_pg.nulls"))
        .await?;
    connect.wait_running("k12-pgn", T).await?;
    slots_active(&admin, &["k12_pgn"], T).await?;
    admin
        .batch_execute("INSERT INTO k12_pg.nulls VALUES (1, '{1,NULL}')")
        .await?;
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let (state, trace) = connect.task_state("k12-pgn").await?;
        if state == "FAILED" {
            let trace = trace.unwrap_or_default();
            if !trace.contains("NullPointerException") {
                bail!("the task failed otherwise: {trace}");
            }
            // Nothing may have reached a data topic: it doesn't exist, or it is empty.
            let topic = "k12pgn.k12_pg.nulls";
            let nothing_written = topics(topic)?.is_empty()
                || read_topic(topic, 0, Duration::from_secs(5))
                    .await?
                    .is_empty();
            if !nothing_written {
                bail!("the topic holds a message");
            }
            let at = trace.find("Caused by").unwrap_or(0);
            return Ok(trace[at..].lines().take(3).collect::<Vec<_>>().join(" | "));
        }
        if tokio::time::Instant::now() > deadline {
            bail!("the task is {state} after {T:?}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn cleanup_pg() -> Result<()> {
    let mut failed = Failures::default();
    let connect = Connect::new();
    for name in ["k12-pgp", "k12-pgn"] {
        failed.note(name, connect.remove(name).await);
    }
    failed.note(
        "the slots, publications and schema",
        drop_pg_objects().await,
    );
    failed.note("the topics", delete_topics("k12pg").await);
    failed.note("the subjects", delete_subjects("k12pg").await);
    failed.result()
}

async fn drop_pg_objects() -> Result<()> {
    let admin = pg().await?;
    let mut failed = Failures::default();
    failed.note("the slots", drop_slots(&admin, "k12").await);
    match admin
        .query(
            "SELECT pubname FROM pg_publication WHERE pubname LIKE 'k12%'",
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
        .batch_execute("DROP SCHEMA IF EXISTS k12_pg CASCADE")
        .await;
    failed.note("the schema k12_pg", schema.map_err(Into::into));
    failed.result()
}

// ---------------------------------------------------------------------------------------------
// MySQL

const MYSQL_FIXTURE: &str = "
DROP DATABASE IF EXISTS k12_my;
CREATE DATABASE k12_my;
CREATE TABLE k12_my.types (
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
    "INSERT INTO k12_my.types VALUES (1, -128, 1, 18446744073709551615, 123456789.125, 3.25, \
     1.5e300, 'héllo ✓ \"q\" \\\\ 😀', '2026-12-23', '-123:45:06.789012', \
     '2026-12-23 10:11:12.123456', '2026-12-23 10:11:12.123456', \
     '{\"a\": [1, 2.5, null], \"b\": \"x\"}', x'00ff10', 'y', 'a,b', b'10101', 2026)",
    "INSERT INTO k12_my.types (id) VALUES (2)",
    "UPDATE k12_my.types SET c_varchar = 'changed', c_decimal = -98765.432 WHERE id = 1",
    "UPDATE k12_my.types SET id = 3 WHERE id = 1",
    "DELETE FROM k12_my.types WHERE id = 2",
];

fn mysql_pipeline() -> String {
    format!(
        r#"
config_version: 1
globals:
  state: {{ bucket: app-state }}
pipelines:
  k12:
    id: k12_my
    source:
      type: mysql
      host: 127.0.0.1
      port: 53397
      db: k12_my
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

fn mysql_connector() -> Value {
    merged(
        json!({
            "connector.class": "io.debezium.connector.mysql.MySqlConnector",
            "database.hostname": "host.docker.internal",
            "database.port": "53397",
            "database.user": "root",
            "database.password": "avalanche",
            "database.server.id": DEBEZIUM_SERVER_ID.to_string(),
            "topic.prefix": "k12myp",
            "database.include.list": "k12_my",
            "table.include.list": "k12_my.types",
            "snapshot.mode": "no_data",
            "tombstones.on.delete": "true",
            "schema.history.internal.kafka.bootstrap.servers": "kafka-44:19092",
            "schema.history.internal.kafka.topic": "k12myp-history",
        }),
        converters(),
    )
}

async fn capture_mysql() -> Result<()> {
    let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
    admin.query_drop(MYSQL_FIXTURE).await?;
    let before = binlog_dumps(&mut admin).await?;
    let connect = Connect::new();
    connect.start("k12-myp", mysql_connector()).await?;
    connect.wait_running("k12-myp", T).await?;
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let new = binlog_dumps(&mut admin).await?;
        if new.iter().any(|id| !before.contains(id)) {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            bail!("Debezium's binlog dump doesn't run after {T:?}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // Debezium's `source` facts, from the server: its id, and the binlog file's base name.
    let server_id: Option<u64> = admin.query_first("SELECT @@server_id").await?;
    let file: Option<String> = admin
        .query_first("SHOW BINARY LOG STATUS")
        .await?
        .map(|r: mysql_async::Row| r.get(0).expect("a file"));
    let binlog_base = file
        .as_deref()
        .and_then(|f| f.rsplit_once('.'))
        .map(|(b, _)| b.to_string());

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
    // As K7: 5 events, the key change split into a delete and a create, 2 tombstones.
    let types = debezium(log, "k12myp.k12_my.types", 8).await?;
    let source = json!({
        "connector": "mysql", "name": "k12myp", "server_id": server_id, "binlog_base": binlog_base,
    });
    write_golden("mysql", &types, &source)?;
    Ok(())
}

async fn cleanup_mysql() -> Result<()> {
    let mut failed = Failures::default();
    failed.note("k12-myp", Connect::new().remove("k12-myp").await);
    let db = async {
        let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
        admin.query_drop("DROP DATABASE IF EXISTS k12_my").await?;
        Ok(())
    };
    failed.note("the database", db.await);
    failed.note("the topics", delete_topics("k12my").await);
    failed.note("the subjects", delete_subjects("k12my").await);
    failed.result()
}

// ---------------------------------------------------------------------------------------------
// The tests

/// What a K12 run left behind: `k12-` connectors, `k12` topics and subjects, PostgreSQL's `k12%`
/// slots, publications and schemas, and MySQL's `k12%` databases.
async fn leftovers() -> Result<Vec<String>> {
    let mut left = pg_leftovers(&pg().await?, "k12").await?;
    left.extend(named("connector", Connect::new().named("k12-").await?));
    left.extend(named("topic", topics("k12")?));
    left.extend(named("subject", subjects("k12").await?));
    let mut my = mysql_async::Conn::from_url(MYSQL_URL).await?;
    left.extend(named(
        "database",
        my.query("SHOW DATABASES LIKE 'k12%'").await?,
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
        "K12",
        "k12% slot, publication, schema, database, connector, topic or subject",
        body,
        cleanup,
        leftovers,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn k12_capture_postgresql() -> Result<()> {
    run(capture_pg(), cleanup_pg()).await
}

#[tokio::test(flavor = "multi_thread")]
async fn k12_capture_mysql() -> Result<()> {
    run(capture_mysql(), cleanup_mysql()).await
}

#[tokio::test(flavor = "multi_thread")]
async fn k12_a_null_array_element_fails_the_converter() -> Result<()> {
    let cause = run(null_element_pg(), cleanup_pg()).await?;
    println!("k12-pgn: FAILED, {cause}");
    Ok(())
}
