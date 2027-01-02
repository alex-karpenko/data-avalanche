//! M21d (D-M21d.1, D-M21d.2): pipelines that read Kafka (`source.type: kafka`), on test-infra's
//! broker and schema registry. Debezium (test-infra's Connect, on the suite's PostgreSQL, MySQL or
//! MariaDB) writes JSON with its schemas into a Delta mirror across a crash, Avro with a column
//! added while the pipeline reads behind on two partitions, and Protobuf at its converter's
//! defaults with a NULL decimal. Our own Kafka sink writes an upsert topic into an object-store
//! changelog, Avro while the registry is down and back, and JSON read past a consumer group the
//! broker denies.
//! M21k: a mirror copied again after a crash keeps its newest rows (DA-SRC-50).
//! M21h: a Kafka source into our Kafka sink, as a changelog across a crash and as a mirror.

use std::collections::BTreeMap;
use std::time::Duration;

use data_avalanche_testkit::require_it;
use serde_json::{Value, json};

use crate::connect::{self, Converter};
use crate::harness::{Doc, E2e, Options, Proc, eventually};
use crate::jobs::ended;
use crate::topics::{RegistryDown, acls, cleanup_policy, count, last, raw};

/// The test broker's PLAINTEXT listener, as `source.kafka` entries.
pub const PLAINTEXT: &str = r#"brokers: ["127.0.0.1:59092"], security_protocol: plaintext"#;

/// A pipeline `<test>_up` from the test's database into Kafka topics of the run's prefix
/// (`@TOPICS@`), with these more `sink.kafka` entries and `sink` keys.
pub fn upstream(test: &str, kafka: &str, sink: &str) -> String {
    format!(
        r#"  {test}_up:
    id: {test}_up
@SOURCE(_up)@
    tables: {{ include: ['@INCLUDE@'], snapshots: {{ mode: initial }} }}
    state: {{ bucket: @BUCKET@, prefix: @PREFIX@/state_up }}
    sink: {{ type: kafka, prefix: @TOPICS@, kafka: {{ brokers: ["127.0.0.1:59092"], security_protocol: plaintext{kafka} }}, flush: {{ seconds: 1 }}{sink} }}
"#
    )
}

/// The test's process started, and its Kafka pipeline restarted (`POST …/restart`) once the
/// upstream pipeline has committed a message to `table`'s topic (the upstream creates it at its
/// own start). A heartbeat would find the topic too; these scenarios restart instead of waiting
/// for one, which covers the restart's path. A `read_committed` read decides, not the
/// watermarks, which count the open transaction's messages too.
async fn started_after_the_topic(e: &E2e, table: &str) -> Proc {
    let mut p = e.start(&[]);
    p.ready().await;
    let topic = e.topic(table);
    eventually(
        "the upstream wrote its topic",
        Duration::from_secs(60),
        async || !raw(&topic).is_empty(),
    )
    .await;
    let (code, body) = p.ask(&e.test, "restart").await;
    assert_eq!(code, 202, "{body}");
    p
}

/// [`eventually`] for at most 60 s, failing at once, with its reason, if a table halts.
async fn without_a_halt<F, Fut>(e: &E2e, what: &str, cond: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    eventually(what, Duration::from_secs(60), async || {
        e.assert_chain_unhalted(&format!("before {what}")).await;
        cond().await
    })
    .await;
}

/// Debezium's JSON with its schemas (`schemas.enable`) into a Delta mirror: its snapshot's `r`
/// events and the changes after them, the pipeline crashing after its first commit. After the
/// restart the lake holds the source's rows, decimals included, and the changes made since.
#[tokio::test]
async fn debezium_json_into_a_delta_mirror_across_a_crash() {
    require_it!();
    if !connect::available("debezium_json_into_a_delta_mirror_across_a_crash") {
        return;
    }
    let e = E2e::new(
        "ksrc_json",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text, n numeric(10,2));",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(PLAINTEXT),
            ..Options::default()
        },
    )
    .await;
    e.insert_series("items", 20, Doc::Row).await;
    e.exec("UPDATE items SET n = id / 4.0").await;
    connect::debezium(&e, Converter::Json, 1, json!({}), &["items"]).await;
    e.exec(
        "UPDATE items SET doc = 'changed' WHERE id % 3 = 0;
         DELETE FROM items WHERE id % 5 = 0;
         INSERT INTO items VALUES (21, 'new', 1.5);",
    )
    .await;
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_CRASH", "sink_committed:1")]);
    let status = p.exit().await;
    assert!(!status.success(), "aborted at the crash point: {status}");
    let mut p = e.start(&[]);
    p.ready().await;
    e.mirrored("items", &["id", "doc", "n"]).await;
    e.exec("UPDATE items SET n = NULL WHERE id = 1; DELETE FROM items WHERE id = 2;")
        .await;
    e.mirrored("items", &["id", "doc", "n"]).await;
    assert!(e.halts().await.tables.is_empty(), "no halt");
    assert!(p.terminate().await.success());
    connect::remove(&e).await;
    e.cleanup().await;
}

/// Debezium's Avro through the registry, into topics of two partitions. The pipeline stops; the
/// rows change, a column is added (the value's next schema), and they change again; restarted,
/// it reads both partitions behind the `ALTER`, so their older and newer writers interleave
/// (DA-SRC-44). The table takes the column once (one `schema.applied` event) and holds the
/// source's rows.
#[tokio::test]
async fn debezium_avro_adds_a_column_read_behind_on_two_partitions() {
    require_it!();
    if !connect::available("debezium_avro_adds_a_column_read_behind_on_two_partitions") {
        return;
    }
    let e = E2e::new(
        "ksrc_avro",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(&format!(
                "{PLAINTEXT}, encoding: avro, schema_registry: {{ url: \"{}\" }}",
                crate::topics::REGISTRY
            )),
            ..Options::default()
        },
    )
    .await;
    e.insert_series("items", 40, Doc::Row).await;
    connect::debezium(&e, Converter::Avro, 2, json!({}), &["items"]).await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.mirrored("items", &["id", "doc"]).await;
    assert!(p.terminate().await.success());
    e.exec(
        "UPDATE items SET doc = 'before' WHERE id % 2 = 0;
         ALTER TABLE items ADD COLUMN notes text;
         UPDATE items SET doc = 'after', notes = CONCAT('n', id) WHERE id % 2 = 1;",
    )
    .await;
    let topic = e.topic("items");
    eventually(
        "Debezium wrote the changes",
        Duration::from_secs(60),
        async || count(&topic) >= 80,
    )
    .await;
    let p = e.start(&[]);
    e.mirrored("items", &["id", "doc", "notes"]).await;
    assert!(e.halts().await.tables.is_empty(), "no halt");
    // One schema change applied: the column added, not an add, a drop and an add again.
    let (code, v) = p
        .call("GET", &format!("/v1/events?kind=schema&object={}", e.test))
        .await;
    assert_eq!(code, 200, "{v}");
    let kinds: Vec<_> = v["events"]
        .as_array()
        .expect("events")
        .iter()
        .map(|e| e["kind"].as_str().unwrap_or_default().to_owned())
        .collect();
    assert_eq!(kinds, ["schema.applied"], "{v}");
    assert!(p.terminate().await.success());
    connect::remove(&e).await;
    e.cleanup().await;
}

/// Debezium's Protobuf at the converter's defaults (`optional.for.nullables=false`, M21c's
/// carried capture): a NULL decimal arrives unset and reads as null; a NULL text becomes its
/// type's default, `""` (`Type_Mapping.md`, Protobuf's losses).
#[tokio::test]
async fn debezium_protobuf_at_the_converter_s_defaults_reads_a_null_decimal_as_null() {
    require_it!();
    if !connect::available(
        "debezium_protobuf_at_the_converter_s_defaults_reads_a_null_decimal_as_null",
    ) {
        return;
    }
    let e = E2e::new(
        "ksrc_proto",
        "CREATE TABLE prices (id bigint PRIMARY KEY, amount numeric(10,2), note text);
         INSERT INTO prices VALUES (1, 1.50, 'a'), (2, NULL, NULL), (3, 0, 'z');",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(&format!(
                "{PLAINTEXT}, encoding: protobuf, schema_registry: {{ url: \"{}\" }}",
                crate::topics::REGISTRY
            )),
            ..Options::default()
        },
    )
    .await;
    connect::debezium(&e, Converter::Protobuf, 1, json!({}), &["prices"]).await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.exec(
        "UPDATE prices SET amount = NULL WHERE id = 1; INSERT INTO prices VALUES (4, NULL, 'd');",
    )
    .await;
    let want = [
        ["1", "NULL", "a"],
        ["2", "NULL", ""],
        ["3", "0.00", "z"],
        ["4", "NULL", "d"],
    ]
    .map(|r| r.map(str::to_owned).to_vec())
    .to_vec();
    eventually(
        "the lake holds the four rows",
        Duration::from_secs(60),
        async || {
            e.try_rows("prices", &["id", "amount", "note"])
                .await
                .as_ref()
                == Some(&want)
        },
    )
    .await;
    assert!(e.halts().await.tables.is_empty(), "no halt");
    assert!(p.terminate().await.success());
    connect::remove(&e).await;
    e.cleanup().await;
}

/// Our own Kafka sink's upsert topic (mirror mode) read as `envelope: upsert` into an
/// object-store changelog: the topic's rows replayed as upserts, then an update, and a delete's
/// tombstone as a delete of its key.
#[tokio::test]
async fn an_upsert_topic_into_an_object_store_changelog() {
    require_it!();
    let test = "ksrc_upsert";
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(&format!("{PLAINTEXT}, envelope: upsert")),
            object_store: Some("encoding: jsonl"),
            pipelines: &upstream(test, "", ", write_mode: mirror"),
            ..Options::default()
        },
    )
    .await;
    let p = started_after_the_topic(&e, "items").await;
    // The changelog's rows (the files') and their `(op, id)`, from one read.
    let rows = async || {
        let files = e.files("items").await;
        let all: Vec<_> = files
            .iter()
            .map(|v| {
                (
                    v["_op"].as_str().unwrap().to_owned(),
                    v["id"].as_i64().unwrap(),
                )
            })
            .collect();
        (files, all)
    };
    eventually(
        "the topic's rows replayed",
        Duration::from_secs(60),
        async || rows().await.1.len() >= 3,
    )
    .await;
    e.exec("UPDATE items SET doc = 'changed' WHERE id = 2; DELETE FROM items WHERE id = 3;")
        .await;
    eventually(
        "the update and the delete",
        Duration::from_secs(60),
        async || rows().await.1.len() >= 5,
    )
    .await;
    // An upsert topic's row is an upsert (`U`), its tombstone a delete (`D`): the replay's three
    // rows, in the upstream's copy's order, then the transaction's two (the sink writes a
    // flush's deletes before its upserts).
    let (files, all) = rows().await;
    let mut first: Vec<_> = all[..3].to_vec();
    first.sort();
    assert_eq!(
        first,
        [
            ("U".to_owned(), 1),
            ("U".to_owned(), 2),
            ("U".to_owned(), 3)
        ],
        "{all:?}"
    );
    let mut last: Vec<_> = all[3..].to_vec();
    last.sort();
    assert_eq!(last, [("D".to_owned(), 3), ("U".to_owned(), 2)], "{all:?}");
    let changed = files[3..]
        .iter()
        .find(|v| v["_op"] == "U")
        .expect("the update");
    assert_eq!(changed["doc"], "changed");
    e.assert_chain_unhalted("by the end").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// DA-SRC-45: a pipeline started before its topics exist reads each once it does, found at a
/// heartbeat, with no restart asked: the first topic of a pipeline that had none, copied
/// (`initial`), then a second while the first streams, under `never`: read from its oldest
/// message, so no gap is recorded or warned of (D-M21j.5).
#[tokio::test]
async fn topics_created_after_the_start_are_read_without_a_restart() {
    require_it!();
    let test = "ksrc_added";
    let more = format!("e2e_{test}.more");
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a'), (2, 'b');",
        Options {
            // A topic's table is `<schema>.<table>` on either database.
            tables: &format!(", snapshots: {{ mode: initial, overrides: {{ {more}: never }} }}"),
            kafka_source: Some(&format!("{PLAINTEXT}, heartbeat: 1s")),
            pipelines: &upstream(test, "", ""),
            ..Options::default()
        },
    )
    .await;
    let p = e.start(&[]);
    e.mirrored("items", &["id", "doc"]).await;
    e.exec("CREATE TABLE more (id bigint PRIMARY KEY, n int); INSERT INTO more VALUES (7, 70);")
        .await;
    // The upstream reads a database, whose tables it resolves at its own start.
    let (code, body) = p.ask(&format!("{test}_up"), "restart").await;
    assert_eq!(code, 202, "{body}");
    e.mirrored("more", &["id", "n"]).await;
    e.exec("INSERT INTO more VALUES (8, 80); UPDATE items SET doc = 'A' WHERE id = 1;")
        .await;
    e.mirrored("more", &["id", "n"]).await;
    e.mirrored("items", &["id", "doc"]).await;
    e.assert_chain_unhalted("by the end").await;
    let (code, v) = p.call("GET", "/v1/events?kind=table.gap").await;
    assert_eq!(code, 200, "{v}");
    assert_eq!(v["events"].as_array().map(Vec::len), Some(0), "{v}");
    // A start's warnings about a table (missing changes among them) are logged under its name.
    let log = p.log();
    assert!(!log.contains(&format!("table {more}:")), "{log}");
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// DA-SRC-49: each snapshot job of a topic the config excludes copies all the topic holds, what
/// came since its last copy too, a truncating one the same.
#[tokio::test]
async fn a_second_job_copies_what_a_topic_got_since_the_first() {
    require_it!();
    let test = "ksrc_copy2";
    let extra = format!("e2e_{test}.extra");
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a');
         CREATE TABLE extra (id bigint PRIMARY KEY, doc text);
         INSERT INTO extra VALUES (1, 'x'), (2, 'y');",
        Options {
            tables: &format!(", exclude: ['{extra}'], snapshots: {{ mode: initial }}"),
            kafka_source: Some(&format!("{PLAINTEXT}, heartbeat: 1s")),
            pipelines: &upstream(test, "", ""),
            ..Options::default()
        },
    )
    .await;
    let p = e.start(&[]);
    e.mirrored("items", &["id", "doc"]).await;
    let topic = e.topic("extra");
    let written = async |n: usize| {
        eventually(
            "the upstream wrote extra",
            Duration::from_secs(60),
            async || raw(&topic).len() >= n,
        )
        .await;
    };
    let copied = async |truncate: bool| {
        let body = serde_json::json!({ "tables": [extra], "truncate": truncate }).to_string();
        let path = format!("/v1/pipelines/{test}/snapshots");
        let (code, _, text) = p.send(None, "POST", &path, &body).await.expect("an answer");
        assert_eq!(code, 202, "{text}");
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        let job = ended(&p, v["job_id"].as_str().unwrap()).await;
        assert_eq!(job["status"], "completed", "{job}");
        e.ids("extra").await
    };
    written(2).await;
    assert_eq!(copied(false).await, [1, 2]);
    e.exec("INSERT INTO extra VALUES (3, 'z')").await;
    written(3).await;
    assert_eq!(
        copied(false).await,
        [1, 2, 3],
        "what came since the first copy"
    );
    e.exec("INSERT INTO extra VALUES (4, 'w')").await;
    written(4).await;
    assert_eq!(
        copied(true).await,
        [1, 2, 3, 4],
        "emptied, then copied whole"
    );
    e.exec("INSERT INTO items VALUES (2, 'b')").await;
    e.mirrored("items", &["id", "doc"]).await;
    e.assert_chain_unhalted("by the end").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// DA-SRC-50 on the broker: a crash between a commit and its checkpoint leaves a mirror table's
/// marker past the checkpoint. The next start, under `snapshots.mode: always`, replays the topic
/// up to the checkpoint, writing older row versions over newer ones: the marker goes back there,
/// so the changes after it land again.
#[tokio::test]
async fn a_mirror_copied_again_after_a_crash_keeps_its_newest_rows() {
    require_it!();
    let test = "ksrc_again";
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'old'), (2, 'old'), (3, 'old');",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(PLAINTEXT),
            pipelines: &upstream(test, "", ""),
            ..Options::default()
        },
    )
    .await;
    let p = started_after_the_topic(&e, "items").await;
    e.mirrored("items", &["id", "doc"]).await;
    // The first copy is done, and the marker is past the `old` rows.
    let copied = e.completed("items", None).await;
    let old = e.marker("items").await;

    // The update reaches the topic while the reader is stopped, and the upstream is done with it.
    let (code, body) = p.ask(&e.test, "stop").await;
    assert_eq!(code, 202, "{body}");
    p.shows(&e.test, "stopped").await;
    e.exec("UPDATE items SET doc = 'new'").await;
    let topic = e.topic("items");
    eventually(
        "the upstream wrote the update",
        Duration::from_secs(60),
        async || raw(&topic).len() >= 6,
    )
    .await;
    assert!(p.terminate().await.success());

    // The process's one commit is the reader's: it crashes before the checkpoint.
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_CRASH", "sink_committed:1")]);
    p.ready().await;
    let (code, body) = p.ask(&e.test, "resume").await;
    assert_eq!(code, 202, "{body}");
    let status = p.exit().await;
    assert!(!status.success(), "aborted at the crash point: {status}");
    assert_eq!(
        e.rows("items", &["id", "doc"]).await,
        [["1", "new"], ["2", "new"], ["3", "new"]]
    );
    let stored = e.docs().position().await.expect("the position reads");
    let stored = stored.expect("a checkpoint").doc.position;
    let marker = e.marker("items").await;
    // Between the two, so the next copy replays the `old` rows and stops before the `new` ones.
    assert!(
        stored.covers(&old).expect("two Kafka positions"),
        "the checkpoint {stored} is past the `old` rows at {old}"
    );
    assert!(
        !stored.covers(&marker).expect("two Kafka positions"),
        "the marker {marker} is past the checkpoint {stored}"
    );

    // The next start copies the table again, its first step past the crash: a restart alone runs
    // the generation in `globals.state`, not the file.
    // The first `initial` is the reader's: its pipeline comes before the upstream's.
    let always = e.config().replacen(
        "snapshots: { mode: initial }",
        "snapshots: { mode: always }",
        1,
    );
    e.write_config(&always);
    e.publish_config().await;
    let p = e.start(&[]);
    let again = e.completed("items", Some(&copied)).await;
    assert_eq!(
        again.row_count,
        Some(3),
        "the three `old` versions replayed"
    );
    e.exec("INSERT INTO items VALUES (4, 'later')").await;
    // The later change follows the replay and the update in the stream: once it is in, so is all
    // before it.
    e.converged("items").await;
    assert_eq!(
        e.rows("items", &["id", "doc"]).await,
        [["1", "new"], ["2", "new"], ["3", "new"], ["4", "later"]]
    );
    e.assert_chain_unhalted("by the end").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// DA-SNAP-29 on the broker: a job replays a mirror table's topic, writing each row's `old`
/// version over its `new` one, and is cancelled partway. The table halts, `COPY_CANCELLED`, and a
/// retry of the job copies it whole.
#[tokio::test]
async fn a_cancelled_replay_halts_a_mirror_table_and_a_retry_copies_it() {
    require_it!();
    let test = "ksrc_cancel";
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: initial, chunk_size: 50 }",
            kafka_source: Some(PLAINTEXT),
            pipelines: &upstream(test, "", ""),
            ..Options::default()
        },
    )
    .await;
    e.insert_series("items", 1_000, Doc::Row).await;
    e.exec("UPDATE items SET doc = 'old'").await;
    let p = started_after_the_topic(&e, "items").await;
    e.mirrored("items", &["id", "doc"]).await;
    e.exec("UPDATE items SET doc = 'new'").await;
    e.mirrored("items", &["id", "doc"]).await;

    let body = json!({ "tables": [format!("e2e_{test}.items")] }).to_string();
    let ask = async |path: &str, body: &str| {
        let (code, _, text) = p.send(None, "POST", path, body).await.expect("an answer");
        assert_eq!(code, 202, "{text}");
        serde_json::from_str::<Value>(&text).unwrap()
    };
    let job = ask(&format!("/v1/pipelines/{test}/snapshots"), &body).await;
    let id = job["job_id"].as_str().unwrap().to_owned();
    let path = format!("/v1/snapshots/{id}");
    eventually(
        "the replay runs, partway",
        Duration::from_secs(60),
        async || {
            let job = p.call("GET", &path).await.1;
            assert_ne!(job["status"], "completed", "too late to cancel: {job}");
            job["tables"][0]["rows_done"].as_u64().unwrap_or(0) > 0
        },
    )
    .await;
    let job = p.call("GET", &path).await.1;
    assert_eq!(job["tables"][0]["if_cancelled"], "halts", "{job}");
    ask(&format!("{path}/cancel"), "").await;
    let job = ended(&p, &id).await;
    assert_eq!(job["status"], "cancelled", "{job}");
    let halts = e.halts().await.tables;
    assert_eq!(halts.len(), 1, "{halts:?}");
    assert_eq!(halts[0].reason.code(), "COPY_CANCELLED", "{halts:?}");
    let rows = e.rows("items", &["id", "doc"]).await;
    assert!(
        rows.iter().any(|r| r[1] == "old"),
        "the replay's `old` rows"
    );

    let retry = ask(&format!("{path}/retry"), "").await;
    let job = ended(&p, retry["job_id"].as_str().unwrap()).await;
    assert_eq!(job["status"], "completed", "{job}");
    e.mirrored("items", &["id", "doc"]).await;
    e.assert_chain_unhalted("after the retry").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// Avro through the registry while the registry is down: the pipeline, paused, meets the value's
/// next schema (a column added) when it resumes, and can't read it. It halts nothing and lands
/// nothing of it; once the registry is back, the rows land with the column.
#[tokio::test]
async fn the_registry_down_and_back_loses_nothing() {
    require_it!();
    let test = "ksrc_registry";
    let registry = crate::topics::REGISTRY;
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a'), (2, 'b');",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(&format!(
                "{PLAINTEXT}, encoding: avro, schema_registry: {{ url: \"{registry}\" }}"
            )),
            pipelines: &upstream(
                test,
                &format!(", encoding: avro, schema_registry: {{ url: \"{registry}\" }}"),
                "",
            ),
            ..Options::default()
        },
    )
    .await;
    let p = started_after_the_topic(&e, "items").await;
    e.mirrored("items", &["id", "doc"]).await;
    let (code, body) = p.ask(&e.test, "pause").await;
    assert_eq!(code, 202, "{body}");
    let topic = e.topic("items");
    let before = raw(&topic).len();
    e.exec("ALTER TABLE items ADD COLUMN notes text; INSERT INTO items VALUES (3, 'c', 'n');")
        .await;
    eventually(
        "the upstream wrote the row",
        Duration::from_secs(60),
        async || raw(&topic).len() > before,
    )
    .await;
    {
        let _down = RegistryDown::new();
        let (code, body) = p.ask(&e.test, "resume").await;
        assert_eq!(code, 202, "{body}");
        // The reader met the outage: the log has the registry's failed fetch (the error's own
        // text, `RegistryError::Unreachable`), not only the passing of time.
        eventually(
            "the reader's failed registry fetch",
            Duration::from_secs(60),
            async || p.log().contains("the schema registry at"),
        )
        .await;
        e.assert_chain_unhalted("while the registry is down").await;
        assert_eq!(
            e.ids("items").await,
            [1, 2],
            "nothing of the new schema yet"
        );
    }
    e.mirrored("items", &["id", "doc", "notes"]).await;
    e.assert_chain_unhalted("by the end").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// A broker whose ACLs deny the pipeline's consumer group (M21b's R11): the reads never need the
/// group, so the table is mirrored; committing the offsets for lag tools fails, with a warning.
#[tokio::test]
async fn a_denied_consumer_group_doesn_t_stop_the_reads() {
    require_it!();
    let test = "ksrc_acl";
    acls(&["--list"]);
    let group = format!("data-avalanche.{test}");
    acls(&[
        "--add",
        "--deny-principal",
        "User:avalanche",
        "--operation",
        "All",
        "--group",
        &group,
    ]);
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a'), (2, 'b');",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(
                r#"brokers: ["127.0.0.1:59093"], security_protocol: sasl_plaintext, sasl: { mechanism: scram-sha-512, user: avalanche, password: avalanche }"#,
            ),
            pipelines: &upstream(test, "", ""),
            ..Options::default()
        },
    )
    .await;
    let p = started_after_the_topic(&e, "items").await;
    e.mirrored("items", &["id", "doc"]).await;
    e.exec("INSERT INTO items VALUES (3, 'c')").await;
    e.mirrored("items", &["id", "doc"]).await;
    eventually(
        "the commit's warning",
        Duration::from_secs(30),
        async || p.log().contains("Group authorization failed"),
    )
    .await;
    e.assert_chain_unhalted("by the end").await;
    assert!(p.terminate().await.success());
    acls(&[
        "--remove",
        "--force",
        "--deny-principal",
        "User:avalanche",
        "--operation",
        "All",
        "--group",
        &group,
    ]);
    e.cleanup().await;
}

/// A Kafka source into a Kafka changelog, crashing after an append and before its checkpoint:
/// the restart reads those messages again, and each change lands once. Each event's `source`
/// block names the message it was read from (the topic read, not the one written, and its offset).
#[tokio::test]
async fn a_kafka_source_into_a_kafka_changelog_names_each_message() {
    require_it!();
    let test = "ksrc_k2k";
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        Options {
            tables: ", snapshots: { mode: initial }",
            kafka_source: Some(PLAINTEXT),
            kafka: Some(""),
            pipelines: &upstream(test, "", ""),
            ..Options::default()
        },
    )
    .await;
    let p = started_after_the_topic(&e, "items").await;
    // The written topic's events as (`op`, `id`, `source`), in order; tombstones left out.
    let written = || -> Vec<(String, i64, Value)> {
        crate::topics::json(&e.out_topic("items"))
            .into_iter()
            .filter_map(|(k, v)| {
                let v = v?;
                Some((
                    v["op"].as_str().expect("an op").to_owned(),
                    k["id"].as_i64().expect("an id"),
                    v["source"].clone(),
                ))
            })
            .collect()
    };
    without_a_halt(&e, "the topic's rows written", async || {
        written().len() >= 3
    })
    .await;
    // Both pipelines are in one process and a crash point counts every pipeline's commits, so the
    // process that crashes has the upstream paused: its first commit is this pipeline's, of the
    // changes the upstream wrote while this one was paused.
    let up = format!("{test}_up");
    assert_eq!(p.ask(&e.test, "pause").await.0, 202);
    p.shows(&e.test, "paused").await;
    e.exec("UPDATE items SET doc = 'changed' WHERE id = 2; DELETE FROM items WHERE id = 3;")
        .await;
    let read = e.topic("items");
    without_a_halt(
        &e,
        "the update, the delete and its tombstone in the topic read",
        async || raw(&read).len() >= 6,
    )
    .await;
    assert_eq!(p.ask(&up, "pause").await.0, 202);
    p.shows(&up, "paused").await;
    assert!(p.terminate().await.success());
    assert_eq!(written().len(), 3, "the changes aren't written yet");
    let position = async || {
        let doc = e.docs().position().await.expect("the position reads");
        doc.expect("a position").doc.position
    };
    let checkpoint = position().await;
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_CRASH", "sink_committed:1")]);
    p.ready().await;
    assert_eq!(p.ask(&e.test, "resume").await.0, 202);
    let status = p.exit().await;
    assert!(!status.success(), "aborted at the crash point: {status}");
    let landed = written().len();
    assert!(landed > 3, "this pipeline's append landed: {landed}");
    assert_eq!(position().await, checkpoint, "and its checkpoint didn't");
    let mut p = e.start(&[]);
    p.ready().await;
    assert_eq!(p.ask(&up, "resume").await.0, 202);
    e.exec("INSERT INTO items VALUES (4, 'd')").await;
    without_a_halt(&e, "the insert after the crash", async || {
        written().len() >= 6
    })
    .await;
    let all = written();
    assert_eq!(all.len(), 6, "nothing repeated: {all:?}");
    let ops: Vec<_> = all.iter().map(|(op, id, _)| (op.as_str(), *id)).collect();
    let mut copied = ops[..3].to_vec();
    copied.sort();
    assert_eq!(copied, [("r", 1), ("r", 2), ("r", 3)], "{ops:?}");
    assert_eq!(ops[3..], [("u", 2), ("d", 3), ("c", 4)], "{ops:?}");
    for (_, _, source) in &all {
        assert_eq!(source["connector"], "kafka", "{source}");
        assert_eq!(source["name"], e.out_prefix(), "{source}");
        assert_eq!(source["db"], e.topic_prefix(), "{source}");
        assert_eq!(source["schema"], e.schema, "{source}");
        assert_eq!(source["table"], "items", "{source}");
        assert_eq!(source["topic"], e.topic("items"), "{source}");
        assert_eq!(source["partition"], 0, "{source}");
    }
    let offsets: Vec<_> = all
        .iter()
        .map(|(_, _, source)| source["offset"].as_i64().expect("an offset"))
        .collect();
    assert!(offsets.windows(2).all(|w| w[0] < w[1]), "{offsets:?}");
    e.assert_chain_unhalted("by the end").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// A Kafka source into a Kafka mirror, reading Avro through the registry: the compacted topic
/// written keeps each key's row, an update's new one and a delete's tombstone.
#[tokio::test]
async fn a_kafka_source_into_a_kafka_mirror_keeps_each_key_s_row() {
    require_it!();
    let test = "ksrc_k2km";
    let avro = format!(
        ", encoding: avro, schema_registry: {{ url: \"{}\" }}",
        crate::topics::REGISTRY
    );
    let e = E2e::new(
        test,
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        Options {
            tables: ", snapshots: { mode: initial }",
            sink: ", write_mode: mirror",
            kafka_source: Some(&format!("{PLAINTEXT}{avro}")),
            kafka: Some(""),
            pipelines: &upstream(test, &avro, ""),
            ..Options::default()
        },
    )
    .await;
    let p = started_after_the_topic(&e, "items").await;
    // Each key's last `doc` in the written topic, `None` after a tombstone.
    let docs = || -> BTreeMap<i64, Option<String>> {
        last(&e.out_topic("items"))
            .into_iter()
            .map(|(id, v)| (id, v.map(|v| v["doc"].as_str().expect("a doc").to_owned())))
            .collect()
    };
    let doc = |d: &str| Some(d.to_owned());
    let want = BTreeMap::from([(1, doc("a")), (2, doc("b")), (3, doc("c"))]);
    without_a_halt(&e, "the rows mirrored", async || docs() == want).await;
    e.exec("UPDATE items SET doc = 'changed' WHERE id = 2; DELETE FROM items WHERE id = 3;")
        .await;
    let want = BTreeMap::from([(1, doc("a")), (2, doc("changed")), (3, None)]);
    without_a_halt(&e, "the update and the delete", async || docs() == want).await;
    assert_eq!(cleanup_policy(&e.out_topic("items")).await, "compact");
    e.assert_chain_unhalted("by the end").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// A PostgreSQL update that leaves large values alone carries Debezium's placeholder in each
/// column type's own form, and the lake keeps the values it holds, in JSON, Avro and Protobuf.
#[tokio::test]
async fn debezium_s_placeholders_keep_every_type_s_value() {
    require_it!();
    crate::postgres_only!();
    if !connect::available("debezium_s_placeholders_keep_every_type_s_value") {
        return;
    }
    const COLUMNS: [&str; 8] = ["h", "u", "b", "j", "js", "t", "ts", "i"];
    let registry = |encoding: &str| {
        format!(
            "{PLAINTEXT}, encoding: {encoding}, schema_registry: {{ url: \"{}\" }}",
            crate::topics::REGISTRY
        )
    };
    for (name, converter, source, hstore) in [
        ("json", Converter::Json, PLAINTEXT.to_owned(), "json"),
        ("avro", Converter::Avro, registry("avro"), "map"),
        ("proto", Converter::Protobuf, registry("protobuf"), "json"),
    ] {
        // `EXTERNAL`: out of line and uncompressed, so each value is TOASTed.
        let external =
            COLUMNS.map(|c| format!("ALTER TABLE big ALTER COLUMN {c} SET STORAGE EXTERNAL;"));
        let e = E2e::new(
            &format!("ksrc_toast_{name}"),
            &format!(
                "CREATE EXTENSION IF NOT EXISTS hstore SCHEMA public;
                 CREATE TABLE big (id bigint PRIMARY KEY, n int, h public.hstore, u uuid[],
                     b bytea[], j jsonb[], js jsonb, t text, ts text[], i int[]);
                 {}
                 INSERT INTO big SELECT 1, 0,
                     public.hstore('k', repeat('h', 9000)),
                     (SELECT array_agg(gen_random_uuid()) FROM generate_series(1, 900)),
                     ARRAY[decode(repeat('ab', 9000), 'hex')],
                     ARRAY[jsonb_build_object('k', repeat('j', 9000))],
                     jsonb_build_object('k', repeat('s', 9000)),
                     repeat('t', 9000), ARRAY[repeat('a', 9000)],
                     (SELECT array_agg(x) FROM generate_series(1, 3000) x);",
                external.concat()
            ),
            Options {
                tables: ", snapshots: { mode: initial }",
                kafka_source: Some(&source),
                ..Options::default()
            },
        )
        .await;
        let extra = json!({ "hstore.handling.mode": hstore });
        connect::debezium(&e, converter, 1, extra, &["big"]).await;
        let mut p = e.start(&[]);
        p.ready().await;
        let lake = async |n: &str| {
            let cols = ["n", "h", "u", "b", "j", "js", "t", "ts", "i"];
            let held = async || match e.try_rows("big", &cols).await {
                Some(rows) if rows.len() == 1 && rows[0][0] == n => Some(rows[0][1..].to_vec()),
                _ => None,
            };
            let what = format!("{name}: the lake holds n = {n}");
            eventually(&what, Duration::from_secs(60), async || {
                held().await.is_some()
            })
            .await;
            held().await.expect("the row held")
        };
        let copied = lake("0").await;
        for (c, v) in COLUMNS.iter().zip(&copied) {
            assert!(v.len() > 2000, "{name}.{c}: {v:.100}");
        }
        e.exec("UPDATE big SET n = 1 WHERE id = 1").await;
        let updated = lake("1").await;
        for ((c, was), now) in COLUMNS.iter().zip(&copied).zip(&updated) {
            assert!(was == now, "{name}.{c} became {now:.200}");
        }
        assert!(e.halts().await.tables.is_empty(), "no halt");
        assert!(p.terminate().await.success());
        connect::remove(&e).await;
        e.cleanup().await;
    }
}
