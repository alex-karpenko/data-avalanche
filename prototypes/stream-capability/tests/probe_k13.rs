//! K13 (M20f). The upsert capture: Debezium 3.8 with its `ExtractNewRecordState` transform at its
//! defaults (D-M20f.1), through `JsonConverter`, Confluent's `AvroConverter` and its
//! `ProtobufConverter` (`optional.for.nullables=true`), and our own source's change log, recorded
//! on the same database changes, checked in as the codec's golden files
//! (`crates/data-avalanche-codec/tests/golden/debezium-unwrap/{pg,pg-keyed,mysql}`).
//!
//! K12's tables and workload (`probe_k12.rs`, row 1's `int[]` `{1,2,3}`), on `k13_*` tables.
//!
//! Per server, before the workload: three Debezium connectors on the fixture tables,
//! `snapshot.mode=no_data`, `tombstones.on.delete=true`, `transforms=unwrap` with
//! `io.debezium.transforms.ExtractNewRecordState` and nothing else set on it; one per converter
//! (topic prefixes `k13pgj` / `k13pga` / `k13pgp` and `k13myj` / `k13mya` / `k13myp`, subjects
//! `<topic>-key` and `-value`). Then our source on a changelog pipeline, as in K7 (`k7/ours.rs`).
//!
//! Cleanup runs on failure too, then the test asserts that no K13 name is left.
#![cfg(feature = "k13")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use data_avalanche_core::TableChangeLog;
use data_avalanche_pipeline::Lineage;
use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use stream_capability::k7::{
    Connect, Headers, Message, delete_subjects, delete_topics, read_topic, read_topic_headers,
    subject_schema, subjects, topics,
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

/// The replica ids of Debezium's three MySQL connectors (JSON, Avro, Protobuf) and of ours:
/// distinct from K7's, K12's and from the ids test-infra's tests derive.
const DEBEZIUM_SERVER_IDS: [u32; 3] = [184_091, 184_092, 184_093];
const OUR_SERVER_ID: u32 = 184_090;
const T: Duration = Duration::from_secs(120);

/// The converters, by the letter that ends a connector's name and topic prefix.
const FORMATS: [(&str, &str); 3] = [("j", "json"), ("a", "avro"), ("p", "protobuf")];

fn golden_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/data-avalanche-codec/tests/golden/debezium-unwrap")
        .join(name)
}

/// The converter on key and value, and the transform at its defaults.
fn converters(format: &str) -> Value {
    let mut c = match format {
        "json" => json!({
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "true",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "true",
        }),
        "avro" => json!({
            "key.converter": "io.confluent.connect.avro.AvroConverter",
            "key.converter.schema.registry.url": "http://schema-registry:8081",
            "value.converter": "io.confluent.connect.avro.AvroConverter",
            "value.converter.schema.registry.url": "http://schema-registry:8081",
        }),
        "protobuf" => json!({
            "key.converter": "io.confluent.connect.protobuf.ProtobufConverter",
            "key.converter.schema.registry.url": "http://schema-registry:8081",
            "key.converter.optional.for.nullables": "true",
            "value.converter": "io.confluent.connect.protobuf.ProtobufConverter",
            "value.converter.schema.registry.url": "http://schema-registry:8081",
            "value.converter.optional.for.nullables": "true",
        }),
        other => unreachable!("no converter {other}"),
    };
    c["transforms"] = json!("unwrap");
    c["transforms.unwrap.type"] = json!("io.debezium.transforms.ExtractNewRecordState");
    c
}

// ---------------------------------------------------------------------------------------------
// The golden files

/// A registry topic's messages and the `(id, schema)` of its `-key` and `-value` subjects.
struct Framed {
    messages: Vec<Message>,
    schemas: (Option<(u32, String)>, (u32, String)),
}

/// One table's capture: our log, and Debezium's messages in the three formats.
struct Capture {
    log: TableChangeLog,
    json: Vec<(Message, Headers)>,
    avro: Framed,
    protobuf: Framed,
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
    write_log(&d, &c.log, source)?;
    // json.jsonl: the messages' text spliced in unchanged; a message with headers also has
    // `headers`, each name and its value's text.
    let mut lines = String::new();
    for ((k, v), h) in &c.json {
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
    write_framed(&d.join("avro.jsonl"), &c.avro.messages)?;
    write_schemas(&d.join("avro-schemas.json"), &c.avro.schemas)?;
    write_framed(&d.join("protobuf.jsonl"), &c.protobuf.messages)?;
    write_schemas(&d.join("protobuf-schemas.json"), &c.protobuf.schemas)?;
    let tombstones = |m: &[Message]| m.iter().filter(|(_, v)| v.is_none()).count();
    let json: Vec<Message> = c.json.iter().map(|(m, _)| m.clone()).collect();
    println!(
        "{dir}: {} events; JSON {} messages ({} tombstones), Avro {} ({}), Protobuf {} ({}) -> {}",
        c.log.events.iter().map(|b| b.num_rows()).sum::<usize>(),
        json.len(),
        tombstones(&json),
        c.avro.messages.len(),
        tombstones(&c.avro.messages),
        c.protobuf.messages.len(),
        tombstones(&c.protobuf.messages),
        d.display()
    );
    Ok(())
}

/// A registry topic's messages, read once it holds `expected`, and its subjects. Every message
/// is framed with its subject's id (a capture never changes a schema, so the subject has one
/// version); Protobuf's also with the message index `[0]` (one `0x00` byte).
async fn framed(topic: &str, expected: i64, protobuf: bool) -> Result<Framed> {
    let messages = read_topic(topic, expected, T).await?;
    let key = subject_schema(&format!("{topic}-key")).await?;
    let value = subject_schema(&format!("{topic}-value"))
        .await?
        .ok_or_else(|| anyhow!("no {topic}-value subject"))?;
    let head = if protobuf { 6 } else { 5 };
    let ok = |b: &[u8], id: u32| {
        b.len() > head && b[0] == 0 && b[1..5] == id.to_be_bytes() && (!protobuf || b[5] == 0)
    };
    for (k, v) in &messages {
        if let (Some(k), Some((id, _))) = (k, &key)
            && !ok(k, *id)
        {
            bail!("{topic}: a key not framed with schema id {id}");
        }
        if let Some(v) = v
            && !ok(v, value.0)
        {
            bail!("{topic}: a value not framed with schema id {}", value.0);
        }
    }
    Ok(Framed {
        messages,
        schemas: (key, value),
    })
}

/// Debezium's messages of one table, in the three formats: `<prefix>{j,a,p}.<schema>.<table>`.
async fn debezium(
    log: TableChangeLog,
    prefix: &str,
    table: &str,
    expected: i64,
) -> Result<Capture> {
    let json = read_topic_headers(&format!("{prefix}j.{table}"), expected, T).await?;
    let avro = framed(&format!("{prefix}a.{table}"), expected, false).await?;
    let protobuf = framed(&format!("{prefix}p.{table}"), expected, true).await?;
    let counts = [json.len(), avro.messages.len(), protobuf.messages.len()];
    if counts.iter().any(|&n| n != counts[0]) {
        bail!("{table}: JSON, Avro and Protobuf hold {counts:?} messages");
    }
    Ok(Capture {
        log,
        json,
        avro,
        protobuf,
    })
}

// ---------------------------------------------------------------------------------------------
// PostgreSQL

const PG_FIXTURE: &str = "
DROP SCHEMA IF EXISTS k13_pg CASCADE;
CREATE SCHEMA k13_pg;
CREATE TABLE k13_pg.types (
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
ALTER TABLE k13_pg.types REPLICA IDENTITY FULL;
CREATE TABLE k13_pg.keyed (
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
ALTER TABLE k13_pg.keyed ALTER COLUMN t SET STORAGE EXTERNAL, ALTER COLUMN a SET STORAGE EXTERNAL,
    ALTER COLUMN ta SET STORAGE EXTERNAL, ALTER COLUMN b SET STORAGE EXTERNAL,
    ALTER COLUMN y SET STORAGE EXTERNAL, ALTER COLUMN j SET STORAGE EXTERNAL;
";

/// One transaction per statement.
const PG_WORKLOAD: [&str; 8] = [
    "INSERT INTO k13_pg.types VALUES (1, -32768, 9223372036854775807, 123456789.125, \
     -12345678901234567.123456789, 'NaN', 'Infinity', true, 'héllo ✓ \"q\" \\ 😀', '2026-12-23', \
     '23:59:59.999999', '2026-12-23 10:11:12.123456', '2026-12-23 10:11:12.123456+02', \
     'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{\"a\": [1, 2.5, null], \"b\": \"x\"}', \
     '\\x00ff10', '{1,2,3}')",
    "INSERT INTO k13_pg.types (id) VALUES (2)",
    "UPDATE k13_pg.types SET c_text = 'changed', c_numeric = -98765.432, c_real = '-Infinity' \
     WHERE id = 1",
    "DELETE FROM k13_pg.types WHERE id = 2",
    KEYED_INSERT,
    "UPDATE k13_pg.keyed SET v = 'b' WHERE id = 1",
    "UPDATE k13_pg.keyed SET id = 2 WHERE id = 1",
    "DELETE FROM k13_pg.keyed WHERE id = 2",
];

/// Every wide value about 10 kB or more: `t` text, `a` int[], `ta` text[], `b` bigint[], `y`
/// bytea, `j` jsonb.
const KEYED_INSERT: &str = "INSERT INTO k13_pg.keyed VALUES (1, 'a', repeat('t', 10000), 7, \
     ARRAY(SELECT generate_series(1, 3000)), ARRAY(SELECT repeat('s', 10) FROM generate_series(1, 1000)), \
     ARRAY(SELECT generate_series(1, 2000)::bigint), decode(repeat('ab', 10000), 'hex'), \
     jsonb_build_object('k', repeat('j', 10000)))";

const PG_PIPELINE: &str = r#"
config_version: 1
globals:
  state: { bucket: app-state }
pipelines:
  k13:
    id: k13
    source:
      host: 127.0.0.1
      port: 55419
      db: avalanche
      user: avalanche
      password: avalanche
      ssl_mode: disable
      postgres: { publication: k13_pg_ours, slot: k13_pg_ours, heartbeat: 1s }
    tables:
      include: [k13_pg.types, k13_pg.keyed]
    sink: { type: delta, bucket: lake, write_mode: changelog, delta: {} }
"#;

fn pg_connector(name: &str, format: &str) -> Value {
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
            "table.include.list": "k13_pg.types,k13_pg.keyed",
            "snapshot.mode": "no_data",
            "tombstones.on.delete": "true",
        }),
        converters(format),
    )
}

async fn capture_pg() -> Result<()> {
    let admin = pg().await?;
    admin.batch_execute(PG_FIXTURE).await?;
    let connect = Connect::new();
    let mut slots = Vec::new();
    for (letter, format) in FORMATS {
        let name = format!("k13-pg{letter}");
        connect.start(&name, pg_connector(&name, format)).await?;
        slots.push(name.replace('-', "_"));
    }
    for (letter, _) in FORMATS {
        connect.wait_running(&format!("k13-pg{letter}"), T).await?;
    }
    let slots: Vec<&str> = slots.iter().map(String::as_str).collect();
    slots_active(&admin, &slots, T).await?;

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
    // The least each topic holds: types two creates and an update; keyed a create, an update and
    // the key change's create. What a delete becomes is the measurement.
    let types = debezium(types, "k13pg", "k13_pg.types", 3).await?;
    let keyed = debezium(keyed, "k13pg", "k13_pg.keyed", 3).await?;
    let source = json!({
        "connector": "postgresql", "name": "k13pgj", "server_id": null, "binlog_base": null,
    });
    write_golden("pg", &types, &source)?;
    write_golden("pg-keyed", &keyed, &source)?;
    Ok(())
}

async fn cleanup_pg() -> Result<()> {
    let mut failed = Failures::default();
    let connect = Connect::new();
    for (letter, _) in FORMATS {
        let name = format!("k13-pg{letter}");
        failed.note(&name, connect.remove(&name).await);
    }
    failed.note(
        "the slots, publications and schema",
        drop_pg_objects().await,
    );
    failed.note("the topics", delete_topics("k13pg").await);
    failed.note("the subjects", delete_subjects("k13pg").await);
    failed.result()
}

async fn drop_pg_objects() -> Result<()> {
    let admin = pg().await?;
    let mut failed = Failures::default();
    failed.note("the slots", drop_slots(&admin, "k13").await);
    match admin
        .query(
            "SELECT pubname FROM pg_publication WHERE pubname LIKE 'k13%'",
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
        .batch_execute("DROP SCHEMA IF EXISTS k13_pg CASCADE")
        .await;
    failed.note("the schema k13_pg", schema.map_err(Into::into));
    failed.result()
}

// ---------------------------------------------------------------------------------------------
// MySQL

const MYSQL_FIXTURE: &str = "
DROP DATABASE IF EXISTS k13_my;
CREATE DATABASE k13_my;
CREATE TABLE k13_my.types (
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
    "INSERT INTO k13_my.types VALUES (1, -128, 1, 18446744073709551615, 123456789.125, 3.25, \
     1.5e300, 'héllo ✓ \"q\" \\\\ 😀', '2026-12-23', '-123:45:06.789012', \
     '2026-12-23 10:11:12.123456', '2026-12-23 10:11:12.123456', \
     '{\"a\": [1, 2.5, null], \"b\": \"x\"}', x'00ff10', 'y', 'a,b', b'10101', 2026)",
    "INSERT INTO k13_my.types (id) VALUES (2)",
    "UPDATE k13_my.types SET c_varchar = 'changed', c_decimal = -98765.432 WHERE id = 1",
    "UPDATE k13_my.types SET id = 3 WHERE id = 1",
    "DELETE FROM k13_my.types WHERE id = 2",
];

fn mysql_pipeline() -> String {
    format!(
        r#"
config_version: 1
globals:
  state: {{ bucket: app-state }}
pipelines:
  k13:
    id: k13_my
    source:
      type: mysql
      host: 127.0.0.1
      port: 53397
      db: k13_my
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

fn mysql_connector(letter: &str, format: &str, server_id: u32) -> Value {
    merged(
        json!({
            "connector.class": "io.debezium.connector.mysql.MySqlConnector",
            "database.hostname": "host.docker.internal",
            "database.port": "53397",
            "database.user": "root",
            "database.password": "avalanche",
            "database.server.id": server_id.to_string(),
            "topic.prefix": format!("k13my{letter}"),
            "database.include.list": "k13_my",
            "table.include.list": "k13_my.types",
            "snapshot.mode": "no_data",
            "tombstones.on.delete": "true",
            "schema.history.internal.kafka.bootstrap.servers": "kafka-44:19092",
            "schema.history.internal.kafka.topic": format!("k13my{letter}-history"),
        }),
        converters(format),
    )
}

async fn capture_mysql() -> Result<()> {
    let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
    admin.query_drop(MYSQL_FIXTURE).await?;
    let before = binlog_dumps(&mut admin).await?;
    let connect = Connect::new();
    for ((letter, format), id) in FORMATS.iter().zip(DEBEZIUM_SERVER_IDS) {
        connect
            .start(
                &format!("k13-my{letter}"),
                mysql_connector(letter, format, id),
            )
            .await?;
    }
    for (letter, _) in FORMATS {
        connect.wait_running(&format!("k13-my{letter}"), T).await?;
    }
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let new = binlog_dumps(&mut admin).await?;
        if new.iter().filter(|id| !before.contains(id)).count() >= FORMATS.len() {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            bail!("Debezium's binlog dumps don't all run after {T:?}");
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
    // At least two creates, an update and the key change's create.
    let types = debezium(log, "k13my", "k13_my.types", 4).await?;
    let source = json!({
        "connector": "mysql", "name": "k13myj", "server_id": null, "binlog_base": null,
    });
    write_golden("mysql", &types, &source)?;
    Ok(())
}

async fn cleanup_mysql() -> Result<()> {
    let mut failed = Failures::default();
    let connect = Connect::new();
    for (letter, _) in FORMATS {
        let name = format!("k13-my{letter}");
        failed.note(&name, connect.remove(&name).await);
    }
    let db = async {
        let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
        admin.query_drop("DROP DATABASE IF EXISTS k13_my").await?;
        Ok(())
    };
    failed.note("the database", db.await);
    failed.note("the topics", delete_topics("k13my").await);
    failed.note("the subjects", delete_subjects("k13my").await);
    failed.result()
}

// ---------------------------------------------------------------------------------------------
// The tests

/// What a K13 run left behind: `k13-` connectors, `k13` topics and subjects, PostgreSQL's `k13%`
/// slots, publications and schemas, and MySQL's `k13%` databases.
async fn leftovers() -> Result<Vec<String>> {
    let mut left = pg_leftovers(&pg().await?, "k13").await?;
    left.extend(named("connector", Connect::new().named("k13-").await?));
    left.extend(named("topic", topics("k13")?));
    left.extend(named("subject", subjects("k13").await?));
    let mut my = mysql_async::Conn::from_url(MYSQL_URL).await?;
    left.extend(named(
        "database",
        my.query("SHOW DATABASES LIKE 'k13%'").await?,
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
        "K13",
        "k13% slot, publication, schema, database, connector, topic or subject",
        body,
        cleanup,
        leftovers,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn k13_capture_postgresql() -> Result<()> {
    run(capture_pg(), cleanup_pg()).await
}

#[tokio::test(flavor = "multi_thread")]
async fn k13_capture_mysql() -> Result<()> {
    run(capture_mysql(), cleanup_mysql()).await
}
