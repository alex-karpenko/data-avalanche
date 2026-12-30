//! The E2E suite's Debezium (M21d, D-M21d.1): test-infra's Connect (profile `connect`, Debezium
//! 3.8 with Confluent's Avro and Protobuf converters) reads the test's PostgreSQL schema, or its
//! MySQL or MariaDB database (M21k), into topics prefixed [`E2e::topic_prefix`], the topics a
//! Kafka source pipeline reads. Each test puts its own connector, named by that prefix, and
//! [`remove`] deletes it, on PostgreSQL with its slot.

use std::time::Duration;

use serde_json::{Value, json};

use crate::harness::{E2e, eventually};
use crate::source::Source;
use crate::topics::{KAFKA_IN_DOCKER, REGISTRY_IN_DOCKER};

/// test-infra's Connect, its REST API.
pub const CONNECT: &str = "http://127.0.0.1:58083";

/// Whether this run has test-infra's Connect (`DATA_AVALANCHE_E2E_CONNECT=1`, the e2e-postgres
/// and e2e-mysql jobs'): a Debezium scenario without it is skipped, saying so.
pub fn available(test: &str) -> bool {
    let on = std::env::var("DATA_AVALANCHE_E2E_CONNECT").is_ok_and(|v| v == "1");
    if !on {
        eprintln!("skipped {test}: set DATA_AVALANCHE_E2E_CONNECT=1 with test-infra's connect up");
    }
    on
}

/// How the connector writes its messages: Kafka Connect's converters.
#[derive(Debug, Clone, Copy)]
pub enum Converter {
    /// `JsonConverter`, its schemas in each message (`schemas.enable`).
    Json,
    /// Confluent's `AvroConverter` through the registry.
    Avro,
    /// Confluent's `ProtobufConverter` through the registry, at its defaults
    /// (`optional.for.nullables=false`).
    Protobuf,
}

impl Converter {
    fn settings(self) -> Value {
        let registry = |class: &str| {
            json!({
                "key.converter": class, "key.converter.schema.registry.url": REGISTRY_IN_DOCKER,
                "value.converter": class, "value.converter.schema.registry.url": REGISTRY_IN_DOCKER,
            })
        };
        match self {
            Self::Json => json!({
                "key.converter": "org.apache.kafka.connect.json.JsonConverter",
                "key.converter.schemas.enable": "true",
                "value.converter": "org.apache.kafka.connect.json.JsonConverter",
                "value.converter.schemas.enable": "true",
            }),
            Self::Avro => registry("io.confluent.connect.avro.AvroConverter"),
            Self::Protobuf => registry("io.confluent.connect.protobuf.ProtobufConverter"),
        }
    }
}

/// The connector's slot and publication: the test's schema's, `_dbz`.
fn slot(e: &E2e) -> String {
    format!("{}_dbz", e.schema)
}

/// The replica id of the test's MySQL or MariaDB connector: one per run, from the run's digits,
/// since nothing waits for an earlier connector's binlog session to end, and a server ends the
/// older of two sessions of one id. In 10000…19999: above the servers' own (1), below the
/// pipelines' derived ones (2^31 and up).
fn server_id(e: &E2e) -> u64 {
    let prefix = e.topic_prefix();
    let run = prefix.rsplit('_').next().unwrap_or_default();
    10_000 + u64::from_str_radix(run, 16).expect("the run's digits") % 10_000
}

/// The connector of the test's source, on the server as Connect reaches it on test-infra's
/// network: PostgreSQL's service is `postgres-<major>` of host port `554<major>`.
fn source(e: &E2e) -> Value {
    match e.source {
        Source::Postgres { port } => json!({
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": format!("postgres-{}", port - 55400), "database.port": "5432",
            "database.user": "avalanche", "database.password": "avalanche",
            "database.dbname": "avalanche",
            "plugin.name": "pgoutput", "slot.name": slot(e),
            "publication.name": format!("{}_pub", slot(e)),
            "publication.autocreate.mode": "filtered",
            "schema.include.list": e.schema,
        }),
        Source::Mysql(t) => json!({
            "connector.class": if t.mariadb {
                "io.debezium.connector.mariadb.MariaDbConnector"
            } else {
                "io.debezium.connector.mysql.MySqlConnector"
            },
            "database.hostname": t.service, "database.port": "3306",
            "database.user": "root", "database.password": "avalanche",
            "database.server.id": server_id(e).to_string(),
            "database.include.list": e.schema,
            "include.schema.changes": "false",
            // Its record of the DDL: a topic the source's template doesn't name.
            "schema.history.internal.kafka.bootstrap.servers": KAFKA_IN_DOCKER,
            "schema.history.internal.kafka.topic": format!("{}_history", e.topic_prefix()),
        }),
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("an HTTP client")
}

/// Puts the test's connector: Debezium's, of the test's source, on its schema, its snapshot
/// first (`r` events), then its changes, into topics of `partitions` partitions, written by
/// `converter`, with `extra` settings. Connectors an earlier run of the test left are deleted
/// first. Returns once its task runs and each of `tables` has its topic, its snapshot's first
/// message in it: a pipeline resolves its tables at its start, so it must start after them.
pub async fn debezium(
    e: &E2e,
    converter: Converter,
    partitions: u32,
    extra: Value,
    tables: &[&str],
) {
    let name = e.topic_prefix();
    let c = client();
    // Every `e2e_*` connector: the tests run one at a time, so any is a leftover (a failed
    // scenario's connector keeps its slot active, and its WAL growing, until deleted).
    let stale = "e2e_";
    let listed = c
        .get(format!("{CONNECT}/connectors"))
        .send()
        .await
        .expect("Connect answers")
        .text()
        .await
        .expect("its answer");
    let listed: Vec<String> = serde_json::from_str(&listed).expect("a list of connectors");
    for old in listed.iter().filter(|n| n.starts_with(stale)) {
        delete(&c, old).await;
    }
    sweep(e).await;
    let mut config = json!({
        "topic.prefix": name,
        "topic.creation.default.replication.factor": "1",
        "topic.creation.default.partitions": partitions.to_string(),
    });
    let o = config.as_object_mut().expect("an object");
    for (k, v) in converter
        .settings()
        .as_object()
        .into_iter()
        .chain(source(e).as_object())
        .chain(extra.as_object())
        .flatten()
    {
        o.insert(k.clone(), v.clone());
    }
    let r = c
        .put(format!("{CONNECT}/connectors/{name}/config"))
        .header("Content-Type", "application/json")
        .body(config.to_string())
        .send()
        .await
        .expect("Connect answers");
    assert!(
        r.status().is_success(),
        "{name}: {}",
        r.text().await.unwrap_or_default()
    );
    eventually(
        "the connector's task runs",
        Duration::from_secs(60),
        async || {
            let Ok(r) = c
                .get(format!("{CONNECT}/connectors/{name}/status"))
                .send()
                .await
            else {
                return false;
            };
            let s: Value =
                serde_json::from_str(&r.text().await.unwrap_or_default()).unwrap_or_default();
            if s["tasks"][0]["state"] == "FAILED" {
                panic!("{name}: {}", s["tasks"][0]["trace"]);
            }
            s["connector"]["state"] == "RUNNING" && s["tasks"][0]["state"] == "RUNNING"
        },
    )
    .await;
    for table in tables {
        let topic = e.topic(table);
        eventually(
            &format!("Debezium's snapshot in {topic}"),
            Duration::from_secs(60),
            async || crate::topics::count(&topic) > 0,
        )
        .await;
    }
}

/// Deletes the test's connector and its slot and publication: before [`E2e::cleanup`], which
/// deletes the topics.
pub async fn remove(e: &E2e) {
    delete(&client(), &e.topic_prefix()).await;
    drop_slot(e).await;
}

async fn delete(c: &reqwest::Client, name: &str) {
    let _ = c
        .delete(format!("{CONNECT}/connectors/{name}"))
        .send()
        .await;
    eventually(
        "the connector is gone",
        Duration::from_secs(30),
        async || {
            c.get(format!("{CONNECT}/connectors/{name}"))
                .send()
                .await
                .is_ok_and(|r| r.status() == reqwest::StatusCode::NOT_FOUND)
        },
    )
    .await;
}

/// Drops every leftover connector slot (`e2e_*_dbz`) once no walsender holds it, and the
/// publications (`e2e_*_dbz_pub`) of slots that are gone, on the test's PostgreSQL server.
async fn sweep(e: &E2e) {
    if !e.source.is_postgres() {
        return;
    }
    eventually(
        "the connectors' slots are free",
        Duration::from_secs(30),
        async || {
            !e.db
                .any("SELECT 1 FROM pg_replication_slots WHERE slot_name LIKE 'e2e\\_%\\_dbz' AND active")
                .await
        },
    )
    .await;
    e.db.exec(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
         WHERE slot_name LIKE 'e2e\\_%\\_dbz' AND NOT active",
    )
    .await
    .expect("the leftover slots dropped");
    e.db.exec(
        "DO $$ DECLARE r record; BEGIN
           FOR r IN SELECT pubname FROM pg_publication WHERE pubname LIKE 'e2e\\_%\\_dbz\\_pub' LOOP
             EXECUTE format('DROP PUBLICATION %I', r.pubname);
           END LOOP;
         END $$",
    )
    .await
    .expect("the leftover publications dropped");
}

/// Drops the connector's slot once no walsender holds it (a deleted connector's task stops
/// within seconds), and its publication.
async fn drop_slot(e: &E2e) {
    if !e.source.is_postgres() {
        return;
    }
    let slot = slot(e);
    eventually(
        "the connector's slot is free",
        Duration::from_secs(30),
        async || {
            e.db.exec(&format!(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                 WHERE slot_name = '{slot}' AND NOT active"
            ))
            .await
            .is_ok()
                && !e
                    .db
                    .any(&format!(
                        "SELECT 1 FROM pg_replication_slots WHERE slot_name = '{slot}'"
                    ))
                    .await
        },
    )
    .await;
    e.db.exec(&format!("DROP PUBLICATION IF EXISTS {slot}_pub"))
        .await
        .expect("the publication dropped");
}
