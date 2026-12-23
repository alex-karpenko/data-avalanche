//! Probe K7's golden files (`tests/golden/debezium/{pg,pg-keyed,mysql}`, captured by
//! `prototypes/stream-capability/tests/probe_k7.rs`): Debezium 3.8's messages in JSON and Avro, and
//! our own source's change log, recorded on the same database changes. The `debezium` envelope is
//! compared against them (M20b Tasks 5 and 6); here, the loader and the checks that the files are
//! whole: the counts, the operations in the same order, and Avro values `arrow-avro` decodes.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use arrow_schema::{Field, Schema, SchemaRef};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_core::{
    BEFORE_IMAGE_COLUMN, LINEAGE_COLUMNS, LogTxn, PositionRange, SourcePosition, TableChangeLog,
    TableRef, log_schema,
};
use serde_json::Value;

/// Debezium's `source` facts the log doesn't carry, as the JSON capture reported them: the
/// connector, its name (the JSON connector's topic prefix; the Avro capture's ends in `a` where
/// this ends in `j`), MySQL's `server_id` and the binlog file's base name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoldenSource {
    pub connector: String,
    pub name: String,
    pub server_id: Option<u64>,
    pub binlog_base: Option<String>,
}

/// A Kafka message's key and value as bytes; `None` is a null (a tombstone's value).
pub type RawMessage = (Option<Vec<u8>>, Option<Vec<u8>>);

/// One table's capture.
#[derive(Debug)]
pub struct Golden {
    /// Our source's log of the changes.
    pub log: TableChangeLog,
    pub source: GoldenSource,
    /// Debezium's JSON messages, key and value each; `None` is a null (a tombstone's value).
    pub json: Vec<(Option<Value>, Option<Value>)>,
    /// The registry's key and value schemas of the Avro topic (`None`: no key subject).
    pub avro_schemas: (Option<String>, String),
    /// Debezium's Avro messages, as framed bytes (`0x00`, the schema id, the datum).
    pub avro: Vec<RawMessage>,
}

fn dir(server: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden/debezium")
        .join(server)
}

fn read(server: &str, file: &str) -> String {
    std::fs::read_to_string(dir(server).join(file))
        .unwrap_or_else(|e| panic!("{server}/{file}: {e}"))
}

fn lines(server: &str, file: &str) -> Vec<Value> {
    read(server, file)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{server}/{file}: {e}")))
        .collect()
}

fn position(v: &Value) -> SourcePosition {
    SourcePosition::parse_tagged(v.as_str().expect("a tagged position")).expect("a position")
}

fn text(v: &Value) -> Option<String> {
    v.as_str().map(str::to_string)
}

/// The log's upsert schema, from its events' schema: the fields before the before-image, the
/// source columns not `required` made nullable again ([`log_schema`] makes them all nullable).
fn upsert_schema(events: &Schema, required: &[String]) -> SchemaRef {
    let fields: Vec<Field> = events
        .fields()
        .iter()
        .take_while(|f| f.name() != BEFORE_IMAGE_COLUMN)
        .map(|f| {
            let f = f.as_ref().clone();
            match LINEAGE_COLUMNS.contains(&f.name().as_str()) {
                true => f,
                false => {
                    let nullable = !required.contains(f.name());
                    f.with_nullable(nullable)
                }
            }
        })
        .collect();
    let upsert = Arc::new(Schema::new(fields));
    let rebuilt = log_schema(&upsert);
    assert_eq!(
        rebuilt.fields()[..],
        events.fields()[..rebuilt.fields().len()],
        "the events' schema is the log schema of the rebuilt upsert schema"
    );
    upsert
}

/// The golden capture of `server` (`pg`, `pg-keyed` or `mysql`).
pub fn golden(server: &str) -> Golden {
    let meta: Value = serde_json::from_str(&read(server, "log.json")).expect("log.json");
    let file = std::fs::File::open(dir(server).join("log.arrow")).expect("log.arrow");
    let reader = arrow_ipc::reader::FileReader::try_new(file, None).expect("an Arrow IPC file");
    let events: Vec<RecordBatch> = reader
        .collect::<Result<_, _>>()
        .expect("log.arrow's batches");
    let strings = |v: &Value| -> Vec<String> {
        v.as_array()
            .expect("an array")
            .iter()
            .map(|s| text(s).expect("a string"))
            .collect()
    };
    let required = strings(&meta["required"]);
    let schema = upsert_schema(events[0].schema_ref(), &required);
    let txns = meta["txns"]
        .as_array()
        .expect("txns")
        .iter()
        .map(|t| LogTxn {
            txn: position(&t["txn"]),
            commit: (!t["commit"].is_null()).then(|| position(&t["commit"])),
            first_event: t["first_event"].as_u64().expect("first_event"),
            events: t["events"].as_u64().expect("events"),
        })
        .collect();
    let p = &meta["position"];
    let log = TableChangeLog {
        table: TableRef::new(
            text(&meta["table"]["schema"]).expect("table.schema"),
            text(&meta["table"]["name"]).expect("table.name"),
        ),
        schema,
        identifier: strings(&meta["identifier"]),
        events,
        txns,
        position: PositionRange {
            start: position(&p["start"]),
            end: position(&p["end"]),
            last_change: position(&p["last_change"]),
        },
        split: None,
        snapshot: false,
        reposition: false,
        step: None,
    };
    let s = &meta["source"];
    let source = GoldenSource {
        connector: text(&s["connector"]).expect("source.connector"),
        name: text(&s["name"]).expect("source.name"),
        server_id: s["server_id"].as_u64(),
        binlog_base: text(&s["binlog_base"]),
    };
    let some = |v: &Value| (!v.is_null()).then(|| v.clone());
    let json = lines(server, "json.jsonl")
        .iter()
        .map(|m| (some(&m["key"]), some(&m["value"])))
        .collect();
    let bytes = |v: &Value| text(v).map(|b| B64.decode(b).expect("base64"));
    let avro = lines(server, "avro.jsonl")
        .iter()
        .map(|m| (bytes(&m["key"]), bytes(&m["value"])))
        .collect();
    let schemas: Value =
        serde_json::from_str(&read(server, "avro-schemas.json")).expect("avro-schemas.json");
    let avro_schemas = (
        text(&schemas["key"]["schema"]),
        text(&schemas["value"]["schema"]).expect("a value schema"),
    );
    Golden {
        log,
        source,
        json,
        avro_schemas,
        avro,
    }
}

const SERVERS: [&str; 3] = ["pg", "pg-keyed", "mysql"];

/// Our `_op`s, as Debezium's `op`s.
fn our_ops(log: &TableChangeLog) -> Vec<String> {
    let mut ops = Vec::new();
    for b in &log.events {
        let col = b.column_by_name("_op").expect("an _op column");
        let col = col.as_string::<i32>();
        for i in 0..col.len() {
            ops.push(
                match col.value(i) {
                    "I" => "c",
                    "U" => "u",
                    "D" => "d",
                    other => panic!("an _op {other} the workload doesn't make"),
                }
                .to_string(),
            );
        }
    }
    ops
}

/// The golden files load, and their counts are the workload's: PostgreSQL 7 events and 2
/// tombstones (`types` 4 and 1, `keyed` 3 and 1), MySQL 4 and 1. Debezium's messages, in both
/// encodings, are one per event plus a tombstone after each delete, in our log's order.
#[test]
fn golden_loads() {
    let mut pg = (0, 0);
    for (server, events, tombstones) in [("pg", 4, 1), ("pg-keyed", 3, 1), ("mysql", 4, 1)] {
        let g = golden(server);
        let rows: usize = g.log.events.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, events, "{server}: our events");
        let in_txns: u64 = g.log.txns.iter().map(|t| t.events).sum();
        assert_eq!(
            in_txns, events as u64,
            "{server}: one transaction per event"
        );
        assert_eq!(g.log.identifier, ["id"], "{server}");
        assert_eq!(g.json.len(), events + tombstones, "{server}: JSON messages");
        assert_eq!(g.avro.len(), events + tombstones, "{server}: Avro messages");
        assert_eq!(
            g.json.iter().filter(|(_, v)| v.is_none()).count(),
            tombstones,
            "{server}: JSON tombstones"
        );
        for (i, ((jk, jv), (ak, av))) in g.json.iter().zip(&g.avro).enumerate() {
            assert!(
                jk.is_some() && ak.is_some(),
                "{server} #{i}: every message has a key"
            );
            assert_eq!(
                jv.is_none(),
                av.is_none(),
                "{server} #{i}: the same tombstones"
            );
        }
        // Debezium's ops, the tombstones left out, are ours in order; each tombstone follows a
        // delete.
        let theirs: Vec<String> = g
            .json
            .iter()
            .filter_map(|(_, v)| v.as_ref())
            .map(|v| text(&v["payload"]["op"]).expect("an op"))
            .collect();
        assert_eq!(theirs, our_ops(&g.log), "{server}: the same operations");
        for (i, (_, v)) in g.json.iter().enumerate() {
            if v.is_none() {
                let before = g.json[i - 1]
                    .1
                    .as_ref()
                    .expect("a delete before a tombstone");
                assert_eq!(before["payload"]["op"], "d", "{server} #{i}");
            }
        }
        let (connector, name) = match server {
            "mysql" => ("mysql", "k7myj"),
            _ => ("postgresql", "k7pgj"),
        };
        assert_eq!(g.source.connector, connector, "{server}");
        assert_eq!(g.source.name, name, "{server}");
        assert_eq!(
            g.source.server_id.is_some() && g.source.binlog_base.is_some(),
            server == "mysql",
            "{server}: MySQL's server id and binlog name, PostgreSQL's neither"
        );
        assert!(g.avro_schemas.0.is_some(), "{server}: a key schema");
        if server != "mysql" {
            pg = (pg.0 + events, pg.1 + tombstones);
        }
    }
    assert_eq!(pg, (7, 2), "PostgreSQL in all");
}

/// The schema id a Confluent-framed message carries.
fn schema_id(framed: &[u8]) -> u32 {
    assert_eq!(framed[0], 0, "Confluent's magic byte");
    u32::from_be_bytes(framed[1..5].try_into().expect("4 bytes"))
}

/// Every message of `messages` (`None` skipped), decoded with `schema` by `arrow-avro`.
fn decode(schema: &str, messages: &[&Vec<u8>]) -> RecordBatch {
    let id = schema_id(messages[0]);
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    store
        .set(Fingerprint::Id(id), AvroSchema::new(schema.to_string()))
        .expect("the writer schema");
    let mut decoder = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .build_decoder()
        .expect("arrow-avro takes Debezium's schema");
    for m in messages {
        assert_eq!(schema_id(m), id, "one schema id per subject");
        let mut at = 0;
        while at < m.len() {
            let n = decoder.decode(&m[at..]).expect("a datum");
            assert!(n > 0, "the decoder moves on");
            at += n;
        }
    }
    decoder.flush().expect("a batch").expect("rows")
}

/// The Avro golden decodes with `arrow-avro` and Debezium's writer schemas (Step 3), so Task 6
/// compares Arrow values: a key per message, a value per event, the same `op`s as the JSON's.
#[test]
fn avro_golden_decodes() {
    for server in SERVERS {
        let g = golden(server);
        let keys: Vec<&Vec<u8>> = g.avro.iter().filter_map(|(k, _)| k.as_ref()).collect();
        let values: Vec<&Vec<u8>> = g.avro.iter().filter_map(|(_, v)| v.as_ref()).collect();
        let key_schema = g.avro_schemas.0.as_deref().expect("a key schema");
        let k = decode(key_schema, &keys);
        assert_eq!(k.num_rows(), g.avro.len(), "{server}: keys");
        let v = decode(&g.avro_schemas.1, &values);
        assert_eq!(v.num_rows(), values.len(), "{server}: values");
        let ops = v.column_by_name("op").expect("an op field");
        let ops: Vec<String> = (0..ops.len())
            .map(|i| ops.as_string::<i32>().value(i).to_string())
            .collect();
        assert_eq!(ops, our_ops(&g.log), "{server}: the Avro values' ops");
    }
}
