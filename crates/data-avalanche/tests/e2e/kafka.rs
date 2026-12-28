//! M20g (D-M20g.1): pipelines into Kafka (`sink.type: kafka`) on test-infra's broker and schema
//! registry, on either source. A changelog topic holds each event once across a crash; in Avro an
//! added column registers the value's next schema; a mirror's upsert topic is compacted, the last
//! message of each key its row or a delete's tombstone; a truncate halts its table alone, and the
//! API refuses a mirror pipeline's truncating job.

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use data_avalanche_testkit::require_it;
use serde_json::{Value, json};

use crate::harness::{Doc, E2e, Options, Proc, eventually};
use crate::topics::{REGISTRY, cleanup_policy, events, json, last, raw, registry};

/// The table as the API's paths name it: `schema.table` on PostgreSQL, `table` on MySQL.
fn named(e: &E2e, table: &str) -> String {
    if e.source.is_postgres() {
        format!("{}.{table}", e.schema)
    } else {
        table.to_owned()
    }
}

/// `POST /v1/pipelines/<id>/snapshots` of `table`, truncating it first or not.
async fn ask(p: &Proc, e: &E2e, table: &str, truncate: bool) -> (u16, Value) {
    let body = json!({ "tables": [named(e, table)], "truncate": truncate }).to_string();
    let path = format!("/v1/pipelines/{}/snapshots", e.test);
    let (code, _, text) = p
        .send(None, "POST", &path, &body)
        .await
        .expect("the API answers");
    (
        code,
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}")),
    )
}

/// One transaction of 100 inserts, 33 updates and 10 deletes is appended in slices of 40; a
/// crash after the first slice's commit leaves 40 events in the topic, and the restart appends
/// the other 103 (143 in all); a row 101, inserted after the transaction, makes 144: every
/// event once, in source order, a tombstone after each delete.
#[tokio::test]
async fn a_kafka_pipeline_writes_each_event_once_across_a_crash() {
    require_it!();
    let e = E2e::new(
        "kafka_crash",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: never }",
            sink: ", max_transaction_batch_rows: 40",
            kafka: Some(""),
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_CRASH", "sink_committed:1")]);
    p.ready().await;
    e.streaming().await;
    e.exec(&format!(
        "BEGIN; {}; UPDATE items SET doc = 'changed' WHERE id % 3 = 0; \
         DELETE FROM items WHERE id % 10 = 0; COMMIT",
        e.series("items", 100, Doc::Row)
    ))
    .await;
    let status = p.exit().await;
    assert!(!status.success(), "aborted at the crash point: {status}");
    assert_eq!(events(&e, "items").len(), 40, "the first slice landed");
    let mut p = e.start(&[]);
    p.ready().await;
    eventually("every event", Duration::from_secs(60), || async {
        events(&e, "items").len() >= 143
    })
    .await;
    e.exec("INSERT INTO items VALUES (101, 'after')").await;
    eventually("the next transaction", Duration::from_secs(60), || async {
        events(&e, "items").len() >= 144
    })
    .await;
    let all = events(&e, "items");
    assert_eq!(all.len(), 144, "each event once");
    let mut ops: BTreeMap<&str, usize> = BTreeMap::new();
    for (op, _) in &all {
        *ops.entry(op.as_str()).or_default() += 1;
    }
    assert_eq!(ops, BTreeMap::from([("c", 101), ("d", 10), ("u", 33)]));
    let mut per_key: BTreeMap<i64, String> = BTreeMap::new();
    for (op, id) in &all {
        per_key.entry(*id).or_default().push_str(op);
    }
    for id in 1..=100 {
        let want = match (id % 3 == 0, id % 10 == 0) {
            (false, false) => "c",
            (true, false) => "cu",
            (false, true) => "cd",
            (true, true) => "cud",
        };
        assert_eq!(per_key[&id], want, "key {id}");
    }
    let created: Vec<i64> = all
        .iter()
        .filter(|(o, _)| o == "c")
        .map(|(_, id)| *id)
        .collect();
    assert_eq!(created, (1..=101).collect::<Vec<_>>(), "in source order");
    let tombstones = json(&e.topic("items"))
        .iter()
        .filter(|(_, v)| v.is_none())
        .count();
    assert_eq!(tombstones, 10, "one after each delete");
    // The table's page names the sink, its topic and its last append.
    let (code, page) = p
        .call(
            "GET",
            &format!("/v1/pipelines/{}/tables/{}", e.test, named(&e, "items")),
        )
        .await;
    assert_eq!(code, 200, "{page}");
    assert_eq!(page["sink_type"], "kafka", "{page}");
    assert_eq!(
        page["delta"]["location"],
        e.topic("items").as_str(),
        "{page}"
    );
    assert!(
        page["delta"]["version"].as_u64() >= Some(5),
        "4 slices and the insert: {page}"
    );
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// In Avro the table's key and value schemas are registered under `<topic>-key` and
/// `<topic>-value`; an added column registers the value's next version, and the next message
/// carries its id and the new column.
#[tokio::test]
async fn an_avro_pipeline_registers_the_value_s_next_schema_for_an_added_column() {
    require_it!();
    let entries = format!(", encoding: avro, schema_registry: {{ url: \"{REGISTRY}\" }}");
    let e = E2e::new(
        "kafka_avro",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: never }",
            kafka: Some(&entries),
            ..Options::default()
        },
    )
    .await;
    let topic = e.topic("items");
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;
    e.exec("INSERT INTO items VALUES (1, 'a')").await;
    eventually("the first message", Duration::from_secs(60), || async {
        !raw(&topic).is_empty()
    })
    .await;
    e.exec("ALTER TABLE items ADD COLUMN note text").await;
    e.exec("INSERT INTO items VALUES (2, 'b', 'n')").await;
    eventually("the second message", Duration::from_secs(60), || async {
        raw(&topic).len() >= 2
    })
    .await;
    assert_eq!(
        registry(&format!("/subjects/{topic}-value/versions")).await,
        json!([1, 2]),
        "the added column's schema is the value's next version"
    );
    assert_eq!(
        registry(&format!("/subjects/{topic}-key/versions")).await,
        json!([1]),
        "the key didn't change"
    );
    let messages = raw(&topic);
    assert_eq!(messages.len(), 2, "two inserts");
    let mut notes = vec![];
    for (_, value) in &messages {
        let value = value.as_ref().expect("an insert's value");
        assert_eq!(value[0], 0, "Confluent's magic byte");
        let id = u32::from_be_bytes(value[1..5].try_into().expect("an id"));
        let schema = registry(&format!("/schemas/ids/{id}")).await;
        let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
        store
            .set(
                Fingerprint::Id(id),
                AvroSchema::new(schema["schema"].as_str().expect("a schema").into()),
            )
            .expect("the schema stored");
        let mut d = ReaderBuilder::new()
            .with_writer_schema_store(store)
            .build_decoder()
            .expect("a decoder");
        assert_eq!(d.decode(value).expect("decoded"), value.len(), "one datum");
        let b = d.flush().expect("flushed").expect("a batch");
        let after = b.column_by_name("after").expect("an after");
        let after = arrow_array::cast::AsArray::as_struct(after.as_ref());
        notes.push(after.column_by_name("note").map(|c| {
            arrow_cast::display::ArrayFormatter::try_new(c.as_ref(), &Default::default())
                .expect("a formatter")
                .value(0)
                .to_string()
        }));
    }
    assert_eq!(
        notes,
        [None, Some("n".to_owned())],
        "the first value's schema has no note, the second's has"
    );
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// `write_mode: mirror`: the copy and each change land in a compacted upsert topic, keyed by
/// the table's key, each value the row alone; a delete is a tombstone, and a key change the old
/// key's tombstone, then the new key's row.
#[tokio::test]
async fn a_mirror_pipeline_keeps_an_upsert_topic() {
    require_it!();
    let e = E2e::new(
        "kafka_mirror",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        Options {
            tables: ", snapshots: { mode: initial }",
            sink: ", write_mode: mirror",
            kafka: Some(""),
            ..Options::default()
        },
    )
    .await;
    let row = |id: i64, doc: &str| Some(json!({ "id": id, "doc": doc }));
    let mut p = e.start(&[]);
    p.ready().await;
    eventually("the copy", Duration::from_secs(60), || async {
        last(&e.topic("items")).len() == 3
    })
    .await;
    assert_eq!(
        last(&e.topic("items")),
        BTreeMap::from([(1, row(1, "a")), (2, row(2, "b")), (3, row(3, "c"))])
    );
    e.streaming().await;
    e.exec("UPDATE items SET doc = 'changed' WHERE id = 1")
        .await;
    e.exec("DELETE FROM items WHERE id = 2").await;
    e.exec("UPDATE items SET id = 30 WHERE id = 3").await;
    let want = BTreeMap::from([
        (1, row(1, "changed")),
        (2, None),
        (3, None),
        (30, row(30, "c")),
    ]);
    eventually("the changes", Duration::from_secs(60), || async {
        last(&e.topic("items")) == want
    })
    .await;
    let all = json(&e.topic("items"));
    let at = |id: i64, tombstone: bool| {
        all.iter()
            .position(|(k, v)| k["id"].as_i64() == Some(id) && v.is_none() == tombstone)
            .unwrap_or_else(|| panic!("key {id}: {all:?}"))
    };
    assert!(at(3, true) < at(30, false), "the old key's tombstone first");
    assert_eq!(cleanup_policy(&e.topic("items")).await, "compact");
    let (code, v) = p.call("GET", &format!("/v1/pipelines/{}", e.test)).await;
    assert_eq!(code, 200, "{v}");
    assert_eq!(v["sink"]["type"], "kafka", "{v}");
    assert_eq!(v["sink"]["write_mode"], "mirror", "{v}");
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// Kafka can't empty an upsert topic: a TRUNCATE at the source halts its table
/// (`SINK_REJECTED`), with nothing written, while the other tables go on. A job that truncates
/// is refused (422); one that doesn't clears the halt, and the table streams again.
#[tokio::test]
async fn a_truncate_halts_its_upsert_topic_s_table_alone() {
    require_it!();
    let e = E2e::new(
        "kafka_truncate",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         CREATE TABLE others (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: never }",
            sink: ", write_mode: mirror",
            kafka: Some(""),
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;
    e.exec("INSERT INTO items VALUES (1, 'a')").await;
    e.exec("INSERT INTO others VALUES (1, 'a')").await;
    eventually("both tables' rows", Duration::from_secs(60), || async {
        last(&e.topic("items")).len() == 1 && last(&e.topic("others")).len() == 1
    })
    .await;
    e.exec("TRUNCATE items").await;
    e.exec("INSERT INTO others VALUES (2, 'b')").await;
    eventually("items halts", Duration::from_secs(60), async || {
        e.halts()
            .await
            .tables
            .iter()
            .any(|h| h.table.name == "items")
    })
    .await;
    let halts = e.halts().await;
    let h = halts
        .tables
        .iter()
        .find(|h| h.table.name == "items")
        .expect("items' halt");
    assert_eq!(h.reason.code(), "SINK_REJECTED", "{:?}", h.reason);
    assert_eq!(halts.tables.len(), 1, "items alone: {halts:?}");
    eventually("others goes on", Duration::from_secs(60), || async {
        last(&e.topic("others")).contains_key(&2)
    })
    .await;
    assert_eq!(
        raw(&e.topic("items")).len(),
        1,
        "the truncate wrote nothing"
    );
    let (code, v) = ask(&p, &e, "items", true).await;
    assert_eq!(code, 422, "{v}");
    assert!(
        v["error"]
            .as_str()
            .is_some_and(|m| m.contains("upsert topics")),
        "{v}"
    );
    let (code, v) = ask(&p, &e, "items", false).await;
    assert_eq!(code, 202, "{v}");
    let job = v["job_id"].as_str().expect("a job id").to_owned();
    eventually("the job ends", Duration::from_secs(120), async || {
        let status = p.call("GET", &format!("/v1/snapshots/{job}")).await.1["status"].clone();
        status == "completed" || status == "failed"
    })
    .await;
    let (_, j) = p.call("GET", &format!("/v1/snapshots/{job}")).await;
    assert_eq!(j["status"], "completed", "{j}");
    eventually(
        "the job cleared the halt",
        Duration::from_secs(30),
        || async { e.halts().await.tables.is_empty() },
    )
    .await;
    e.exec("INSERT INTO items VALUES (3, 'c')").await;
    eventually("items streams again", Duration::from_secs(60), || async {
        last(&e.topic("items")).contains_key(&3)
    })
    .await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}
