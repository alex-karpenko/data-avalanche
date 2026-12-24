//! K6 (M20b, DA-SINK-17): the schema registry (Confluent Schema Registry 8.4.1, `compose.yaml`).
//!
//! - K6a: the registry's BACKWARD compatibility answers for the schema changes the sink will meet
//!   when a table gains, loses or widens a column.
//! - K6b: rows `arrow-avro` writes with Confluent framing (magic byte 0, a 4-byte big-endian
//!   schema id) are decoded by the registry's own `kafka-avro-console-consumer`.
//!
//! Every subject is named `k6-<run>-value` and deleted (soft, then permanently) at the end, on
//! success and on failure; topics go through the `Topics` guard.
#![cfg(feature = "k6")]

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_avro::schema::{AvroSchema, FingerprintStrategy};
use arrow_avro::writer::WriterBuilder;
use arrow_avro::writer::format::AvroSoeFormat;
use arrow_schema::{DataType, Field, Schema};
use rdkafka::producer::{FutureRecord, Producer};
use serde_json::{Value, json};
use stream_capability::kafka::{Topics, producer, uuid_like};

const REGISTRY: &str = "http://localhost:58181";
const REGISTRY_CONTAINER: &str = "stream-capability-schema-registry-1";
const KAFKA_44_HOST: &str = "localhost:59244";
const T: Duration = Duration::from_secs(30);
const CT: &str = "application/vnd.schemaregistry.v1+json";

struct Registry {
    http: reqwest::Client,
}

impl Registry {
    fn new() -> Self {
        Self {
            http: reqwest::Client::new(),
        }
    }

    async fn register(&self, subject: &str, schema: &str) -> Result<i64> {
        let r = self
            .http
            .post(format!("{REGISTRY}/subjects/{subject}/versions"))
            .header("content-type", CT)
            .json(&json!({ "schema": schema }))
            .send()
            .await?;
        let status = r.status();
        let body: Value = r.json().await?;
        body["id"]
            .as_i64()
            .ok_or_else(|| anyhow!("register {subject}: {status} {body}"))
    }

    async fn set_compatibility(&self, subject: &str, level: &str) -> Result<()> {
        let r = self
            .http
            .put(format!("{REGISTRY}/config/{subject}"))
            .header("content-type", CT)
            .json(&json!({ "compatibility": level }))
            .send()
            .await?;
        if !r.status().is_success() {
            bail!("config {subject}: {} {}", r.status(), r.text().await?);
        }
        Ok(())
    }

    /// The registry's raw answer for `schema` against the subject's latest version.
    async fn check(&self, subject: &str, schema: &str) -> Result<(bool, Value)> {
        let r = self
            .http
            .post(format!(
                "{REGISTRY}/compatibility/subjects/{subject}/versions/latest?verbose=true"
            ))
            .header("content-type", CT)
            .json(&json!({ "schema": schema }))
            .send()
            .await?;
        let status = r.status();
        let body: Value = r.json().await?;
        let ok = body["is_compatible"]
            .as_bool()
            .ok_or_else(|| anyhow!("check {subject}: {status} {body}"))?;
        Ok((ok, body))
    }

    /// Soft delete, then permanent; errors are printed, not raised, so cleanup always finishes.
    async fn delete(&self, subject: &str) {
        for suffix in ["", "?permanent=true"] {
            match self
                .http
                .delete(format!("{REGISTRY}/subjects/{subject}{suffix}"))
                .send()
                .await
            {
                Ok(r) => println!("cleanup DELETE {subject}{suffix}: {}", r.status()),
                Err(e) => println!("cleanup DELETE {subject}{suffix} failed: {e}"),
            }
        }
    }
}

fn field(name: &str, ty: Value, default: Option<Value>) -> Value {
    let mut f = json!({ "name": name, "type": ty });
    if let Some(d) = default {
        f["default"] = d;
    }
    f
}

fn schema(fields: Vec<Value>) -> String {
    json!({ "type": "record", "name": "Row", "fields": fields }).to_string()
}

async fn compatibility(reg: &Registry, subjects: &[String]) -> Result<()> {
    let (a, b) = (&subjects[0], &subjects[1]);
    // v1 of A: id long, name ["null","string"]; v1 of B: id int, s string.
    let a1 = schema(vec![
        field("id", json!("long"), None),
        field("name", json!(["null", "string"]), None),
    ]);
    let b1 = schema(vec![
        field("id", json!("int"), None),
        field("s", json!("string"), None),
    ]);
    reg.set_compatibility(a, "BACKWARD").await?;
    reg.set_compatibility(b, "BACKWARD").await?;
    println!(
        "\nregistered {a} v1 as id {}; {b} v1 as id {}",
        reg.register(a, &a1).await?,
        reg.register(b, &b1).await?
    );
    let id_long = field("id", json!("long"), None);
    let name = field("name", json!(["null", "string"]), None);
    let cases: Vec<(&str, &String, String, bool)> = vec![
        (
            "add a nullable field with default null",
            a,
            schema(vec![
                id_long.clone(),
                name.clone(),
                field("extra", json!(["null", "string"]), Some(Value::Null)),
            ]),
            true,
        ),
        (
            "add a field without a default",
            a,
            schema(vec![
                id_long.clone(),
                name.clone(),
                field("extra", json!(["null", "string"]), None),
            ]),
            false,
        ),
        ("drop `name`", a, schema(vec![id_long.clone()]), true),
        (
            "narrow `id` long to int",
            a,
            schema(vec![field("id", json!("int"), None), name.clone()]),
            false,
        ),
        (
            "widen `id` int to long",
            b,
            schema(vec![
                field("id", json!("long"), None),
                field("s", json!("string"), None),
            ]),
            true,
        ),
        (
            "change `s` string to int",
            b,
            schema(vec![
                field("id", json!("int"), None),
                field("s", json!("int"), None),
            ]),
            false,
        ),
    ];
    let mut wrong = Vec::new();
    for (what, subject, candidate, expected) in cases {
        let (got, body) = reg.check(subject, &candidate).await?;
        println!("{what:<42} expected {expected:<5} registry says {got:<5} {body}");
        if got != expected {
            wrong.push(what);
        }
    }
    assert!(
        wrong.is_empty(),
        "registry differs from the brief: {wrong:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k6_backward_compatibility() -> Result<()> {
    let reg = Registry::new();
    let run = uuid_like();
    let subjects = vec![format!("k6-{run}-a-value"), format!("k6-{run}-b-value")];
    let result = compatibility(&reg, &subjects).await;
    for s in &subjects {
        reg.delete(s).await;
        // the per-subject config is removed with the permanent delete; make sure
        let _ = reg
            .http
            .delete(format!("{REGISTRY}/config/{s}"))
            .send()
            .await;
    }
    result
}

fn batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("active", DataType::Boolean, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, i64::MAX, -3])),
        Arc::new(StringArray::from(vec!["plain", "quote \" \\ ü→😀", ""])),
        Arc::new(BooleanArray::from(vec![true, false, true])),
    ];
    RecordBatch::try_new(schema, cols).unwrap()
}

async fn framing(reg: &Registry, subject: &str, topic: &str, run: &str) -> Result<()> {
    let b = batch();
    let avro = AvroSchema::try_from(b.schema().as_ref())?;
    println!("\narrow-avro's schema for the batch: {}", avro.json_string);
    let id = reg.register(subject, &avro.json_string).await?;
    println!("registered as id {id}");
    let mut enc = WriterBuilder::new(b.schema().as_ref().clone())
        .with_fingerprint_strategy(FingerprintStrategy::Id(id as u32))
        .build_encoder::<AvroSoeFormat>()?;
    enc.encode(&b)?;
    let rows = enc.flush();
    assert_eq!(rows.len(), 3);
    let mut prefix = vec![0u8];
    prefix.extend((id as u32).to_be_bytes());
    for r in rows.iter() {
        assert_eq!(&r[..5], &prefix[..], "magic byte and big-endian id");
    }

    let p = producer(KAFKA_44_HOST, &format!("k6-{run}"))?;
    p.init_transactions(T)?;
    p.begin_transaction()?;
    let mut fs = Vec::new();
    for (i, r) in rows.iter().enumerate() {
        let key = format!("k{i}");
        let payload: &[u8] = r.as_ref();
        fs.push(
            p.send_result(FutureRecord::to(topic).key(&key).payload(payload))
                .map_err(|(e, _)| anyhow!("enqueue: {e}"))?,
        );
    }
    for f in fs {
        f.await?.map_err(|(e, _)| anyhow!("deliver: {e}"))?;
    }
    p.commit_transaction(T)?;

    let out = tokio::task::spawn_blocking({
        let topic = topic.to_string();
        move || {
            Command::new("docker")
                .args([
                    "exec",
                    REGISTRY_CONTAINER,
                    "kafka-avro-console-consumer",
                    "--bootstrap-server",
                    "kafka-44:19092",
                    "--topic",
                    &topic,
                    "--from-beginning",
                    "--max-messages",
                    "3",
                    "--timeout-ms",
                    "60000",
                    "--property",
                    "schema.registry.url=http://localhost:8081",
                ])
                .output()
        }
    })
    .await??;
    let stdout = String::from_utf8_lossy(&out.stdout);
    println!(
        "console consumer exit {:?}; stdout:\n{stdout}",
        out.status.code()
    );
    if !out.status.success() {
        println!(
            "stderr tail:\n{}",
            String::from_utf8_lossy(&out.stderr)
                .lines()
                .rev()
                .take(15)
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
    let got: Vec<Value> = stdout
        .lines()
        .filter(|l| l.starts_with('{'))
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let want = vec![
        json!({"id": 1, "name": "plain", "active": true}),
        json!({"id": i64::MAX, "name": "quote \" \\ ü→😀", "active": false}),
        json!({"id": -3, "name": "", "active": true}),
    ];
    assert_eq!(
        got, want,
        "the registry's consumer reads the batch's values"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k6_arrow_avro_writes_confluent_framing_the_registry_reads() -> Result<()> {
    let reg = Registry::new();
    let run = uuid_like();
    let subject = format!("k6-{run}-value");
    let topic = format!("k6-{run}");
    let topics = Topics::create(KAFKA_44_HOST, &[(topic.as_str(), 1)]).await;
    let result = match &topics {
        Ok(_) => framing(&reg, &subject, &topic, &run).await,
        Err(e) => Err(anyhow!("create topic: {e}")),
    };
    reg.delete(&subject).await;
    drop(topics);
    result
}
