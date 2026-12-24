//! Probe K7's golden files (`tests/golden/debezium/{pg,pg-keyed,mysql}`, captured by
//! `prototypes/stream-capability/tests/probe_k7.rs`): Debezium 3.8's messages in JSON and Avro, and
//! our own source's change log, recorded on the same database changes. The `debezium` envelope is
//! compared against them (M20b Tasks 5 and 6): the loader and the checks that the files are whole
//! (the counts, the operations in the same order, Avro values `arrow-avro` decodes), then the
//! JSON envelope against Debezium's messages, field by field, and the Avro envelope against
//! Debezium's Avro: the schemas as the registry holds them, and each datum decoded.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal128Type, DecimalType, Float32Type, Float64Type, Int32Type, Int64Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_codec::{
    Connector, DebeziumAvro, DebeziumJson, DebeziumSource, debezium_avro, debezium_avro_schemas,
    debezium_json,
};
use data_avalanche_core::{
    BEFORE_IMAGE_COLUMN, LINEAGE_COLUMNS, LogTxn, PositionRange, SourcePosition, TableChangeLog,
    TableRef, log_schema,
};
use serde_json::{Value, json};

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
    /// Each JSON message's headers, by name: their values' text.
    pub json_headers: Vec<BTreeMap<String, Option<String>>>,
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
    let json_lines = lines(server, "json.jsonl");
    let json = json_lines
        .iter()
        .map(|m| (some(&m["key"]), some(&m["value"])))
        .collect();
    let json_headers = json_lines
        .iter()
        .map(|m| match m.get("headers") {
            Some(Value::Object(h)) => h.iter().map(|(k, v)| (k.clone(), text(v))).collect(),
            None => BTreeMap::new(),
            Some(other) => panic!("{server}: headers {other}"),
        })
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
        json_headers,
        avro_schemas,
        avro,
    }
}

const SERVERS: [&str; 3] = ["pg", "pg-keyed", "mysql"];

/// One Debezium message, as the workload tells them apart: its `op` (`None` for a tombstone), its
/// key's `id`, and the key header a key change adds (`__debezium.newkey` or `oldkey`, and the
/// other key's `id`).
type Shape = (Option<&'static str>, i64, Option<(&'static str, i64)>);

const NEW_KEY: &str = "__debezium.newkey";
const OLD_KEY: &str = "__debezium.oldkey";

/// Debezium's messages for our log, as K7 measured them. An insert is a `c`; an update a `u`,
/// but one that changes the key is a `d` under the old key and its tombstone, both with the new
/// key in `__debezium.newkey`, then a `c` under the new key with the old in `__debezium.oldkey`;
/// a delete is a `d`, then its tombstone.
fn expected_messages(log: &TableChangeLog) -> Vec<Shape> {
    let mut out = Vec::new();
    for b in &log.events {
        let ops = b.column_by_name("_op").expect("an _op column");
        let ops = ops.as_string::<i32>();
        let ids = b.column_by_name("id").expect("an id column");
        let ids = ids.as_primitive::<Int32Type>();
        let before = b
            .column_by_name(BEFORE_IMAGE_COLUMN)
            .expect("a before-image");
        let before = before.as_struct();
        let old = before.column_by_name("id").expect("a before id");
        let old = old.as_primitive::<Int32Type>();
        for i in 0..b.num_rows() {
            let id = i64::from(ids.value(i));
            let old = (before.is_valid(i) && old.is_valid(i)).then(|| i64::from(old.value(i)));
            match ops.value(i) {
                "I" => out.push((Some("c"), id, None)),
                "U" => match old {
                    Some(old) if old != id => out.extend([
                        (Some("d"), old, Some((NEW_KEY, id))),
                        (None, old, Some((NEW_KEY, id))),
                        (Some("c"), id, Some((OLD_KEY, old))),
                    ]),
                    _ => out.push((Some("u"), id, None)),
                },
                "D" => out.extend([(Some("d"), id, None), (None, id, None)]),
                other => panic!("an _op {other} the workload doesn't make"),
            }
        }
    }
    out
}

/// Debezium's messages, as [`Shape`]s. Every one also carries Debezium's four
/// `__debezium.context.*` headers, its connector named.
fn golden_messages(g: &Golden) -> Vec<Shape> {
    g.json
        .iter()
        .zip(&g.json_headers)
        .map(|((k, v), headers)| {
            let op = v.as_ref().map(|v| match v["payload"]["op"].as_str() {
                Some("c") => "c",
                Some("u") => "u",
                Some("d") => "d",
                other => panic!("an op {other:?} the workload doesn't make"),
            });
            let id = k.as_ref().expect("a key")["payload"]["id"]
                .as_i64()
                .expect("an id key");
            let context: Vec<&str> = headers
                .keys()
                .filter_map(|h| h.strip_prefix("__debezium.context."))
                .collect();
            assert_eq!(
                context,
                ["connectorLogicalName", "connectorName", "runId", "taskId"],
                "Debezium's context headers"
            );
            assert_eq!(
                headers["__debezium.context.connectorLogicalName"].as_deref(),
                Some(g.source.name.as_str())
            );
            let mut key_headers = [NEW_KEY, OLD_KEY].into_iter().filter_map(|name| {
                let text = headers.get(name)?.as_deref().expect("a key header's text");
                let key: Value = serde_json::from_str(text).expect("a key header is JSON");
                Some((name, key["id"].as_i64().expect("an id")))
            });
            let key_header = key_headers.next();
            assert!(key_headers.next().is_none(), "one key header at most");
            assert_eq!(
                headers.len(),
                4 + usize::from(key_header.is_some()),
                "no other header: {headers:?}"
            );
            (op, id, key_header)
        })
        .collect()
}

/// The golden files load, and their counts are the workload's: PostgreSQL 8 events and 3
/// tombstones (`types` 4 and 1, `keyed` 4 and 2), MySQL 5 and 2. Debezium's messages, in both
/// encodings, are our log's events in order, with a tombstone after each delete and an update
/// that changes the key split in two, its headers naming the other key ([`expected_messages`]).
/// `KafkaMessage` has no headers, so the envelope writes none of them (Task 5's review).
#[test]
fn golden_loads() {
    let mut pg = (0, 0);
    for (server, events, messages, tombstones) in
        [("pg", 4, 5, 1), ("pg-keyed", 4, 7, 2), ("mysql", 5, 8, 2)]
    {
        let g = golden(server);
        g.log
            .validate()
            .unwrap_or_else(|e| panic!("{server}: the log is whole: {e}"));
        let rows: usize = g.log.events.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, events, "{server}: our events");
        assert_eq!(
            g.log.txns.len(),
            events,
            "{server}: one transaction per event"
        );
        for (i, t) in g.log.txns.iter().enumerate() {
            assert_eq!(
                (t.first_event, t.events),
                (0, 1),
                "{server} txn #{i}: one event"
            );
            assert!(t.commit.is_some(), "{server} txn #{i}: committed");
        }
        assert_eq!(g.log.identifier, ["id"], "{server}");
        assert_eq!(g.json.len(), messages, "{server}: JSON messages");
        assert_eq!(g.avro.len(), messages, "{server}: Avro messages");
        assert_eq!(g.json_headers.len(), messages, "{server}: JSON headers");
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
        assert_eq!(
            golden_messages(&g),
            expected_messages(&g.log),
            "{server}: Debezium's messages are our events'"
        );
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
    assert_eq!(pg, (8, 3), "PostgreSQL in all");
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
        let ops: Vec<&str> = (0..ops.len())
            .map(|i| ops.as_string::<i32>().value(i))
            .collect();
        let expected: Vec<&str> = expected_messages(&g.log)
            .into_iter()
            .filter_map(|(op, _, _)| op)
            .collect();
        assert_eq!(ops, expected, "{server}: the Avro values' ops");
        edge_values(server, &v);
    }
}

/// `field` of the `after` struct of `values`.
fn after(values: &RecordBatch, field: &str) -> ArrayRef {
    let a = values.column_by_name("after").expect("an after field");
    a.as_struct()
        .column_by_name(field)
        .unwrap_or_else(|| panic!("after.{field}"))
        .clone()
}

/// The edge values come back from Debezium's Avro as Arrow values Task 6 can compare: value
/// rows 0 (row 1's insert) and 2 (its update).
fn edge_values(server: &str, v: &RecordBatch) {
    let decimal = |field: &str| {
        let c = after(v, field);
        assert_eq!(
            c.data_type(),
            &DataType::Decimal128(12, 3),
            "{server}: {field}"
        );
        let c = c.as_primitive::<Decimal128Type>();
        (c.value(0), c.value(2))
    };
    match server {
        "pg" => {
            let real = after(v, "c_real");
            let real = real.as_primitive::<Float32Type>();
            assert!(real.value(0).is_nan(), "pg: c_real NaN");
            assert_eq!(real.value(2), f32::NEG_INFINITY, "pg: c_real -Infinity");
            let double = after(v, "c_double");
            let double = double.as_primitive::<Float64Type>();
            assert_eq!(double.value(0), f64::INFINITY, "pg: c_double Infinity");
            // 123456789.125, then -98765.432 (two's complement in the datum).
            assert_eq!(decimal("c_numeric"), (123_456_789_125, -98_765_432));
            // VariableScaleDecimal: a struct of the scale and the unscaled bytes.
            let any = after(v, "c_numeric_any");
            let any = any.as_struct();
            let scale = any.column_by_name("scale").expect("scale");
            assert_eq!(scale.as_primitive::<Int32Type>().value(0), 9, "pg: scale");
            let value = any.column_by_name("value").expect("value");
            assert_eq!(value.data_type(), &DataType::Binary, "pg: unscaled bytes");
        }
        "mysql" => {
            assert_eq!(decimal("c_decimal"), (123_456_789_125, -98_765_432));
            // Debezium's default: `bigint unsigned` as `long`, u64::MAX as -1.
            let u = after(v, "c_ubigint");
            assert_eq!(
                u.as_primitive::<Int64Type>().value(0),
                -1,
                "mysql: c_ubigint"
            );
            let t = after(v, "c_time");
            assert_eq!(
                t.as_primitive::<Int64Type>().value(0),
                -445_506_789_012,
                "mysql: c_time"
            );
        }
        _ => {}
    }
}

/// The golden's source as the envelope's [`DebeziumSource`]: the connector and the facts
/// `log.json` records, and the Debezium version of the golden messages' `source.version`.
fn debezium_source(g: &Golden) -> DebeziumSource {
    let connector = match g.source.connector.as_str() {
        "postgresql" => Connector::Postgresql,
        "mysql" => Connector::Mysql,
        "mariadb" => Connector::Mariadb,
        other => panic!("a connector {other} the capture doesn't make"),
    };
    let version = g
        .json
        .iter()
        .find_map(|(_, v)| v.as_ref())
        .and_then(|v| text(&v["payload"]["source"]["version"]))
        .expect("a source.version");
    DebeziumSource {
        connector,
        name: g.source.name.clone(),
        version,
        server_id: g.source.server_id,
        binlog_base: g.source.binlog_base.clone(),
    }
}

/// D-M20b.9's normalization, applied to both sides: the fields that vary per run, or that the
/// log can't reproduce, are nulled where they are present (an absent one stays absent). Every
/// float is rewritten in one canonical text: the workspace's `serde_json` keeps a number's text
/// (`arbitrary_precision`), and Java writes `1.5E300` where Rust writes `1.5e300`, the same
/// double.
fn normalize(v: &mut Value) {
    canonical_floats(v);
    let Some(payload) = v.get_mut("payload") else {
        return;
    };
    for k in ["ts_ms", "ts_us", "ts_ns"] {
        if let Some(f) = payload.get_mut(k) {
            *f = Value::Null;
        }
    }
    if let Some(source) = payload.get_mut("source") {
        for k in [
            "version", "sequence", "txId", "xmin", "thread", "query", "pos",
        ] {
            if let Some(f) = source.get_mut(k) {
                *f = Value::Null;
            }
        }
    }
}

fn canonical_floats(v: &mut Value) {
    match v {
        Value::Number(n) if !(n.is_i64() || n.is_u64()) => {
            let f = n.as_f64().expect("a float");
            *n = serde_json::Number::from_f64(f).expect("a finite float");
        }
        Value::Array(items) => items.iter_mut().for_each(canonical_floats),
        Value::Object(fields) => fields.values_mut().for_each(canonical_floats),
        _ => {}
    }
}

/// A difference of D-M20b.3 (or a deviation of Task 5) on one column: Debezium's Connect schema
/// of the field and ours, each as measured, and how the two values carry the same datum.
struct Divergence {
    field: &'static str,
    /// What Debezium writes where ours is null: the fallback of a required column, in a
    /// key-only before-image (K7).
    null_as: Option<Value>,
    theirs: Value,
    ours: Value,
    /// Debezium's Avro field (`name`, `type`, `default`) and ours, `connect.version` removed;
    /// `None` where the two are the same field (`jsonb`: only the text differs).
    avro: Option<(Value, Value)>,
    same: fn(&Value, &Value) -> bool,
}

/// A two's complement big-endian integer, base64 (Connect's `Decimal`, Debezium's
/// `VariableScaleDecimal` value).
fn unscaled(b64: &Value) -> i128 {
    let bytes = B64
        .decode(b64.as_str().expect("base64 text"))
        .expect("base64");
    assert!(!bytes.is_empty() && bytes.len() <= 16, "fits an i128");
    let fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0 };
    let mut be = [fill; 16];
    be[16 - bytes.len()..].copy_from_slice(&bytes);
    i128::from_be_bytes(be)
}

fn decimal_schema(field: &str, precision: u8, scale: i8) -> Value {
    json!({"type": "bytes", "optional": true, "name": "org.apache.kafka.connect.data.Decimal",
        "version": 1, "parameters": {"scale": scale.to_string(),
        "connect.decimal.precision": precision.to_string()}, "field": field})
}

fn named(field: &str, ty: &str, name: &str) -> Value {
    json!({"type": ty, "optional": true, "name": name, "version": 1, "field": field})
}

fn plain(field: &str, ty: &str) -> Value {
    json!({"type": ty, "optional": true, "field": field})
}

/// An optional Avro field, as Confluent's converter writes it: `["null", ty]`, default null.
fn optional_avro(name: &str, ty: Value) -> Value {
    json!({"name": name, "type": ["null", ty], "default": null})
}

/// An `int[]` in Avro: an array of optional ints.
fn int_array() -> Value {
    json!({"type": "array", "items": ["null", "int"]})
}

/// PostgreSQL's divergences (D-M20b.3 3 and 4).
fn pg_divergences() -> Vec<Divergence> {
    vec![
        // An unconstrained `numeric`: Debezium's VariableScaleDecimal, our log's Utf8 text.
        Divergence {
            field: "c_numeric_any",
            null_as: None,
            theirs: json!({"type": "struct", "fields": [
                    {"type": "int32", "optional": false, "field": "scale"},
                    {"type": "bytes", "optional": false, "field": "value"}],
                "optional": true, "name": "io.debezium.data.VariableScaleDecimal", "version": 1,
                "doc": "Variable scaled decimal", "field": "c_numeric_any"}),
            ours: plain("c_numeric_any", "string"),
            avro: Some((
                optional_avro(
                    "c_numeric_any",
                    json!({"type": "record", "name": "VariableScaleDecimal",
                        "namespace": "io.debezium.data", "fields": [
                            {"name": "scale", "type": "int"}, {"name": "value", "type": "bytes"}],
                        "connect.doc": "Variable scaled decimal",
                        "connect.name": "io.debezium.data.VariableScaleDecimal"}),
                ),
                optional_avro("c_numeric_any", json!("string")),
            )),
            same: |theirs, ours| {
                let scale = theirs["scale"].as_i64().expect("a scale");
                let text = Decimal128Type::format_decimal(
                    unscaled(&theirs["value"]),
                    38,
                    i8::try_from(scale).expect("a small scale"),
                );
                ours.as_str() == Some(text.as_str())
            },
        },
        // `jsonb`: the same Json type, PostgreSQL's spaced text against our compact text.
        Divergence {
            field: "c_jsonb",
            null_as: None,
            theirs: named("c_jsonb", "string", "io.debezium.data.Json"),
            ours: named("c_jsonb", "string", "io.debezium.data.Json"),
            avro: None,
            same: |theirs, ours| {
                let parse = |v: &Value| -> Value {
                    serde_json::from_str(v.as_str().expect("json text")).expect("json")
                };
                theirs != ours && parse(theirs) == parse(ours)
            },
        },
    ]
}

/// `k7_pg.keyed`'s divergences: its `NOT NULL` non-key columns. Our log keeps a source column's
/// `NOT NULL` only for the identifier, so ours are optional, and a key-only before-image (a
/// default-identity delete, the old row of a key change) has them null where Debezium writes
/// their type's fallback (Task 5's review). Their values are otherwise the same, the unchanged
/// `a`'s placeholder (the placeholder's bytes as numbers) included.
fn keyed_divergences() -> Vec<Divergence> {
    let a = |optional: bool| {
        json!({"type": "array", "items": {"type": "int32", "optional": true},
            "optional": optional, "field": "a"})
    };
    vec![
        Divergence {
            field: "n",
            null_as: Some(json!(0)),
            theirs: json!({"type": "int32", "optional": false, "field": "n"}),
            ours: plain("n", "int32"),
            avro: Some((
                json!({"name": "n", "type": "int"}),
                optional_avro("n", json!("int")),
            )),
            same: |theirs, ours| theirs == ours,
        },
        Divergence {
            field: "a",
            null_as: Some(json!([])),
            theirs: a(false),
            ours: a(true),
            avro: Some((
                json!({"name": "a", "type": int_array()}),
                optional_avro("a", int_array()),
            )),
            same: |theirs, ours| theirs == ours,
        },
        // `jsonb` (D-M20b.3 4): compared parsed, its unchanged placeholder as text.
        Divergence {
            field: "j",
            null_as: None,
            theirs: named("j", "string", "io.debezium.data.Json"),
            ours: named("j", "string", "io.debezium.data.Json"),
            avro: None,
            same: |theirs, ours| {
                let parse = |v: &Value| -> Option<Value> {
                    serde_json::from_str(v.as_str().expect("json text")).ok()
                };
                theirs == ours || parse(theirs).is_some_and(|t| Some(t) == parse(ours))
            },
        },
    ]
}

/// MySQL's divergences: D-M20b.3 1 and 5, the `set` our log doesn't mark (the seventh), and
/// the `enum`, `bit` and `year` columns our log doesn't mark either (Task 5's deviations): the
/// same values, without Debezium's semantic names.
fn mysql_divergences() -> Vec<Divergence> {
    vec![
        // `bigint unsigned`: Debezium's int64 (u64::MAX is -1), our decimal(20,0).
        Divergence {
            field: "c_ubigint",
            null_as: None,
            theirs: plain("c_ubigint", "int64"),
            ours: decimal_schema("c_ubigint", 20, 0),
            avro: Some((
                optional_avro("c_ubigint", json!("long")),
                optional_avro(
                    "c_ubigint",
                    json!({"type": "bytes", "scale": 0, "precision": 20,
                        "connect.parameters": {"scale": "0", "connect.decimal.precision": "20"},
                        "connect.name": "org.apache.kafka.connect.data.Decimal",
                        "logicalType": "decimal"}),
                ),
            )),
            same: |theirs, ours| {
                let theirs = theirs.as_i64().expect("an int64") as u64;
                unscaled(ours) == i128::from(theirs) && theirs == u64::MAX
            },
        },
        // `tinyint(1)`: Debezium's int8, our boolean.
        Divergence {
            field: "c_bool",
            null_as: None,
            theirs: plain("c_bool", "int8"),
            ours: plain("c_bool", "boolean"),
            avro: Some((
                optional_avro("c_bool", json!({"type": "int", "connect.type": "int8"})),
                optional_avro("c_bool", json!("boolean")),
            )),
            same: |theirs, ours| theirs.as_i64() == ours.as_bool().map(i64::from),
        },
        // `tinyint`: Debezium's int8, our int16.
        Divergence {
            field: "c_tinyint",
            null_as: None,
            theirs: plain("c_tinyint", "int8"),
            ours: plain("c_tinyint", "int16"),
            avro: Some((
                optional_avro("c_tinyint", json!({"type": "int", "connect.type": "int8"})),
                optional_avro("c_tinyint", json!({"type": "int", "connect.type": "int16"})),
            )),
            same: |theirs, ours| theirs == ours && theirs.as_i64() == Some(-128),
        },
        // `set`: Debezium's EnumSet text, our list (the log doesn't mark a set).
        Divergence {
            field: "c_set",
            null_as: None,
            theirs: json!({"type": "string", "optional": true, "name": "io.debezium.data.EnumSet",
                "version": 1, "parameters": {"allowed": "a,b"}, "field": "c_set"}),
            ours: json!({"type": "array", "items": {"type": "string", "optional": true},
                "optional": true, "field": "c_set"}),
            avro: Some((
                optional_avro(
                    "c_set",
                    json!({"type": "string", "connect.parameters": {"allowed": "a,b"},
                        "connect.name": "io.debezium.data.EnumSet"}),
                ),
                optional_avro(
                    "c_set",
                    json!({"type": "array", "items": ["null", "string"]}),
                ),
            )),
            same: |theirs, ours| {
                let items: Vec<&str> = ours
                    .as_array()
                    .expect("a list")
                    .iter()
                    .map(|i| i.as_str().expect("a string"))
                    .collect();
                theirs.as_str() == Some(items.join(",").as_str())
            },
        },
        // `enum`: Debezium's Enum with its allowed values, our plain string.
        Divergence {
            field: "c_enum",
            null_as: None,
            theirs: json!({"type": "string", "optional": true, "name": "io.debezium.data.Enum",
                "version": 1, "parameters": {"allowed": "x,y"}, "field": "c_enum"}),
            ours: plain("c_enum", "string"),
            avro: Some((
                optional_avro(
                    "c_enum",
                    json!({"type": "string", "connect.parameters": {"allowed": "x,y"},
                        "connect.name": "io.debezium.data.Enum"}),
                ),
                optional_avro("c_enum", json!("string")),
            )),
            same: |theirs, ours| theirs == ours,
        },
        // `bit(5)`: Debezium's Bits with its length, our plain bytes.
        Divergence {
            field: "c_bit",
            null_as: None,
            theirs: json!({"type": "bytes", "optional": true, "name": "io.debezium.data.Bits",
                "version": 1, "parameters": {"length": "5"}, "field": "c_bit"}),
            ours: plain("c_bit", "bytes"),
            avro: Some((
                optional_avro(
                    "c_bit",
                    json!({"type": "bytes", "connect.parameters": {"length": "5"},
                        "connect.name": "io.debezium.data.Bits"}),
                ),
                optional_avro("c_bit", json!("bytes")),
            )),
            same: |theirs, ours| theirs == ours,
        },
        // `year`: Debezium's Year, our plain int32.
        Divergence {
            field: "c_year",
            null_as: None,
            theirs: named("c_year", "int32", "io.debezium.time.Year"),
            ours: plain("c_year", "int32"),
            avro: Some((
                optional_avro(
                    "c_year",
                    json!({"type": "int", "connect.name": "io.debezium.time.Year"}),
                ),
                optional_avro("c_year", json!("int")),
            )),
            same: |theirs, ours| theirs == ours,
        },
    ]
}

/// The struct schema of the envelope's `before` or `after` field.
fn image_schema<'v>(value: &'v mut Value, image: &str) -> &'v mut Vec<Value> {
    value["schema"]["fields"]
        .as_array_mut()
        .expect("the envelope's fields")
        .iter_mut()
        .find(|f| f["field"] == image)
        .unwrap_or_else(|| panic!("a {image} field"))["fields"]
        .as_array_mut()
        .expect("the image's fields")
}

/// Takes `field` out of `value`'s schema and payload, both images.
fn take(value: &mut Value, field: &str) -> (Vec<Value>, Vec<Value>) {
    let mut schemas = Vec::new();
    for image in ["before", "after"] {
        let fields = image_schema(value, image);
        let at = fields
            .iter()
            .position(|f| f["field"] == field)
            .unwrap_or_else(|| panic!("{image}.{field} in the schema"));
        schemas.push(fields.remove(at));
    }
    (schemas, take_data(&mut value["payload"], field))
}

/// Takes `field` out of both images of an envelope's payload: its value in `before` and in
/// `after`, null for an image that is null.
fn take_data(payload: &mut Value, field: &str) -> Vec<Value> {
    ["before", "after"]
        .into_iter()
        .map(|image| match payload[image].as_object_mut() {
            Some(row) => row.remove(field).expect("the field in the image"),
            None => Value::Null,
        })
        .collect()
}

/// Whether our payload's `before` holds the key alone (a default-identity delete, a key change's
/// old row): the only image where Debezium's fallback may stand against our null.
fn key_only(log: &TableChangeLog, payload: &Value) -> bool {
    payload["before"].as_object().is_some_and(|b| {
        b.iter()
            .all(|(k, v)| log.identifier.contains(k) || v.is_null())
    })
}

/// One divergence's values in message `i`, `before` then `after`: equal by `d.same`, null on
/// both sides, or our null against Debezium's fallback in a key-only before-image. A field whose
/// values met `d.same` goes into `seen`.
fn diverged(
    server: &str,
    i: usize,
    d: &Divergence,
    (theirs, ours): (&[Value], &[Value]),
    key_only: bool,
    seen: &mut std::collections::BTreeSet<&'static str>,
) {
    for (image, (t, o)) in ["before", "after"].into_iter().zip(theirs.iter().zip(ours)) {
        if o.is_null() && !t.is_null() && d.null_as.is_some() {
            assert!(
                image == "before" && key_only,
                "{server} #{i}: our {image}.{} is null, Debezium's {t}, outside a key-only \
                 before-image",
                d.field
            );
            assert_eq!(
                Some(t),
                d.null_as.as_ref(),
                "{server} #{i}: Debezium's fallback of {} where ours is null",
                d.field
            );
        } else if t.is_null() || o.is_null() {
            assert_eq!(t, o, "{server} #{i}: {} null on both sides", d.field);
        } else {
            assert!(
                (d.same)(t, o),
                "{server} #{i}: {}: Debezium's {t} and our {o} differ",
                d.field
            );
            seen.insert(d.field);
        }
    }
}

/// The keys of the object at `path` in a JSON text, in the text's order.
fn keys_at(text: &[u8], path: &[&str]) -> Vec<String> {
    use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, Visitor};
    struct At<'p>(&'p [&'p str]);
    impl<'de> DeserializeSeed<'de> for At<'_> {
        type Value = Vec<String>;
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Vec<String>, D::Error> {
            d.deserialize_map(self)
        }
    }
    impl<'de> Visitor<'de> for At<'_> {
        type Value = Vec<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("an object")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Vec<String>, A::Error> {
            let mut keys = Vec::new();
            while let Some(k) = map.next_key::<String>()? {
                match self.0.split_first() {
                    Some((first, rest)) if *first == k => keys = map.next_value_seed(At(rest))?,
                    Some(_) => drop(map.next_value::<IgnoredAny>()?),
                    None => {
                        map.next_value::<IgnoredAny>()?;
                        keys.push(k);
                    }
                }
            }
            Ok(keys)
        }
    }
    let mut d = serde_json::Deserializer::from_slice(text);
    At(path).deserialize(&mut d).expect("a JSON object")
}

/// Our envelope of `server`'s log against Debezium's messages: the same count, each key equal,
/// each value equal after [`normalize`], with `divergences` asserted field by field. The
/// envelope's top-level keys are in Debezium's order in our bytes.
fn json_matches(server: &str, divergences: &[Divergence]) {
    let g = golden(server);
    let ours = debezium_json(
        &g.log,
        &debezium_source(&g),
        &DebeziumJson {
            schemas: true,
            tombstones: true,
            table_in_key: false,
            now_micros: 0,
        },
    )
    .unwrap_or_else(|e| panic!("{server}: {e}"));
    assert_eq!(ours.len(), g.json.len(), "{server}: the messages");
    let golden_lines: Vec<String> = read(server, "json.jsonl")
        .lines()
        .map(str::to_string)
        .collect();
    let parse = |b: &Option<Vec<u8>>| -> Option<Value> {
        b.as_ref()
            .map(|b| serde_json::from_slice(b).expect("our JSON parses"))
    };
    let mut seen = std::collections::BTreeSet::new();
    for (i, (m, (key, value))) in ours.iter().zip(&g.json).enumerate() {
        let mut our_key = parse(&m.key);
        let mut their_key = key.clone();
        our_key.iter_mut().for_each(canonical_floats);
        their_key.iter_mut().for_each(canonical_floats);
        assert_eq!(our_key, their_key, "{server} #{i}: the key");
        let (Some(mut theirs), Some(mut mine)) = (value.clone(), parse(&m.value)) else {
            assert_eq!(
                m.value.is_none(),
                value.is_none(),
                "{server} #{i}: a tombstone"
            );
            continue;
        };
        let raw = m.value.as_deref().expect("a value");
        assert_eq!(keys_at(raw, &[]), ["schema", "payload"], "{server} #{i}");
        assert_eq!(
            keys_at(raw, &["payload"]),
            keys_at(golden_lines[i].as_bytes(), &["value", "payload"]),
            "{server} #{i}: the envelope's keys in Debezium's order"
        );
        normalize(&mut theirs);
        normalize(&mut mine);
        let key_only = key_only(&g.log, &mine["payload"]);
        for d in divergences {
            let (their_schemas, their_data) = take(&mut theirs, d.field);
            let (our_schemas, our_data) = take(&mut mine, d.field);
            for s in &their_schemas {
                assert_eq!(
                    s, &d.theirs,
                    "{server} #{i}: Debezium's type of {}",
                    d.field
                );
            }
            for s in &our_schemas {
                assert_eq!(s, &d.ours, "{server} #{i}: our type of {}", d.field);
            }
            let data = (their_data.as_slice(), our_data.as_slice());
            diverged(server, i, d, data, key_only, &mut seen);
        }
        assert_eq!(mine, theirs, "{server} #{i}: the value");
    }
    let all: std::collections::BTreeSet<_> = divergences.iter().map(|d| d.field).collect();
    assert_eq!(seen, all, "{server}: every divergence met a value");
    // D-M20b.3's second divergence (micro time types at every precision) has no column here:
    // every time column of the fixtures is precision 6, so Debezium's `adaptive` mode writes the
    // micro types too.
    for line in &golden_lines {
        for millis in [
            "\"io.debezium.time.Time\"",
            "\"io.debezium.time.Timestamp\"",
        ] {
            assert!(!line.contains(millis), "{server}: a millisecond time type");
        }
    }
}

/// PostgreSQL, both tables: `types` (`REPLICA IDENTITY FULL`, the edge values) and `keyed` (the
/// default identity: the unchanged TOAST placeholder, a delete's key-only before-image).
#[test]
fn json_matches_debezium_on_postgresql() {
    json_matches("pg", &pg_divergences());
    json_matches("pg-keyed", &keyed_divergences());
}

#[test]
fn json_matches_debezium_on_mysql() {
    json_matches("mysql", &mysql_divergences());
}

// ---------------------------------------------------------------------------------------------
// Avro (Task 6)

/// The golden's source for the Avro comparison: [`debezium_source`] under the Avro capture's
/// name (`k7pga`, `k7mya`: each connector has its own topic prefix).
fn avro_source(g: &Golden) -> DebeziumSource {
    let mut source = debezium_source(g);
    let base = source
        .name
        .strip_suffix('j')
        .expect("a JSON prefix ends in j");
    source.name = format!("{base}a");
    source
}

/// An Avro schema's text, parsed, without what the comparison leaves out: every
/// `connect.version`, and Debezium's column parameters (`__debezium.source.column.*`).
fn avro_schema_json(text: &str) -> Value {
    fn strip(v: &mut Value) {
        match v {
            Value::Object(o) => {
                o.remove("connect.version");
                if let Some(Value::Object(p)) = o.get_mut("connect.parameters") {
                    p.retain(|k, _| !k.starts_with("__debezium.source.column."));
                    if p.is_empty() {
                        o.remove("connect.parameters");
                    }
                }
                o.values_mut().for_each(strip);
            }
            Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    let mut v: Value = serde_json::from_str(text).expect("an Avro schema is JSON");
    strip(&mut v);
    v
}

/// The fields of the image record (`Value`), defined in the envelope's `before` field; `after`
/// refers to it by name.
fn avro_image_fields(envelope: &mut Value) -> &mut Vec<Value> {
    let before = envelope["fields"]
        .as_array_mut()
        .expect("the envelope's fields")
        .iter_mut()
        .find(|f| f["name"] == "before")
        .expect("a before field");
    before["type"][1]["fields"]
        .as_array_mut()
        .expect("the image record's fields")
}

/// Takes the Avro field `name` out of the image record.
fn take_avro_field(envelope: &mut Value, name: &str) -> Value {
    let fields = avro_image_fields(envelope);
    let at = fields
        .iter()
        .position(|f| f["name"] == name)
        .unwrap_or_else(|| panic!("an image field {name}"));
    fields.remove(at)
}

/// Our Avro schemas of `server`'s log against the registry's (Debezium's through Confluent's
/// converter): equal as JSON after [`avro_schema_json`], with each divergence's field asserted
/// on both sides by name, then taken out.
fn avro_schemas_match(server: &str, divergences: &[Divergence]) {
    let g = golden(server);
    let ours = debezium_avro_schemas(&g.log, &avro_source(&g), false)
        .unwrap_or_else(|e| panic!("{server}: {e}"));
    let our_key = ours.key.as_deref().map(avro_schema_json);
    let their_key = g.avro_schemas.0.as_deref().map(avro_schema_json);
    assert_eq!(our_key, their_key, "{server}: the key schema");
    let mut mine = avro_schema_json(&ours.value);
    let mut theirs = avro_schema_json(&g.avro_schemas.1);
    for d in divergences {
        let (t, o) = (
            take_avro_field(&mut theirs, d.field),
            take_avro_field(&mut mine, d.field),
        );
        match &d.avro {
            Some((their_field, our_field)) => {
                assert_eq!(&t, their_field, "{server}: Debezium's Avro {}", d.field);
                assert_eq!(&o, our_field, "{server}: our Avro {}", d.field);
            }
            None => assert_eq!(o, t, "{server}: the same Avro {}", d.field),
        }
    }
    assert_eq!(mine, theirs, "{server}: the value schema");
}

#[test]
fn avro_schemas_match_debezium() {
    avro_schemas_match("pg", &pg_divergences());
    avro_schemas_match("pg-keyed", &keyed_divergences());
    avro_schemas_match("mysql", &mysql_divergences());
}

/// A two's complement big-endian integer in the fewest bytes that keep its sign, base64: a
/// decoded `Decimal128` in Connect's JSON form of `Decimal`.
fn decimal_b64(v: i128) -> Value {
    let bytes = v.to_be_bytes();
    let mut start = 0;
    while start < 15
        && ((bytes[start] == 0 && bytes[start + 1] & 0x80 == 0)
            || (bytes[start] == 0xFF && bytes[start + 1] & 0x80 != 0))
    {
        start += 1;
    }
    Value::String(B64.encode(&bytes[start..]))
}

fn float_json(f: f64) -> Value {
    match serde_json::Number::from_f64(f) {
        Some(n) => Value::Number(n),
        None if f.is_nan() => json!("NaN"),
        None if f > 0.0 => json!("Infinity"),
        None => json!("-Infinity"),
    }
}

/// A decoded Avro value in Connect's JSON form (`JsonConverter`'s), so Task 5's divergences
/// apply: bytes and decimals as base64, NaN and the infinities as strings, records as objects.
fn arrow_json(a: &ArrayRef, row: usize) -> Value {
    if a.is_null(row) {
        return Value::Null;
    }
    match a.data_type() {
        DataType::Boolean => json!(a.as_boolean().value(row)),
        DataType::Int32 => json!(a.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => json!(a.as_primitive::<Int64Type>().value(row)),
        DataType::Float32 => float_json(f64::from(a.as_primitive::<Float32Type>().value(row))),
        DataType::Float64 => float_json(a.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => json!(a.as_string::<i32>().value(row)),
        DataType::Binary => json!(B64.encode(a.as_binary::<i32>().value(row))),
        DataType::Decimal128(_, _) => decimal_b64(a.as_primitive::<Decimal128Type>().value(row)),
        DataType::List(_) => {
            let items = a.as_list::<i32>().value(row);
            Value::Array((0..items.len()).map(|i| arrow_json(&items, i)).collect())
        }
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let mut o = serde_json::Map::new();
            for (f, c) in fields.iter().zip(s.columns()) {
                o.insert(f.name().clone(), arrow_json(c, row));
            }
            Value::Object(o)
        }
        other => panic!("a decoded Avro type {other} the envelope doesn't make"),
    }
}

/// Row `row` of a decoded batch, its fields by name.
fn row_json(b: &RecordBatch, row: usize) -> Value {
    let mut o = serde_json::Map::new();
    for (f, c) in b.schema().fields().iter().zip(b.columns()) {
        o.insert(f.name().clone(), arrow_json(c, row));
    }
    Value::Object(o)
}

/// Our Avro messages of `server`'s log against Debezium's: the same count and tombstones, each
/// key and value framed with the given schema id (the golden's), and each datum, decoded with
/// our schema by `arrow-avro`, equal to Debezium's decoded with the registry's, after
/// [`normalize`], with `divergences` asserted field by field as in the JSON comparison.
fn avro_matches(server: &str, divergences: &[Divergence]) {
    let g = golden(server);
    let source = avro_source(&g);
    let first = |pick: fn(&RawMessage) -> Option<&Vec<u8>>| {
        g.avro.iter().find_map(pick).map(|b| schema_id(b))
    };
    let key_id = first(|(k, _)| k.as_ref()).expect("a keyed golden");
    let value_id = first(|(_, v)| v.as_ref()).expect("a value");
    let ours = debezium_avro(
        &g.log,
        &source,
        &DebeziumAvro {
            tombstones: true,
            now_micros: 0,
            key_schema_id: key_id,
            value_schema_id: value_id,
            table_in_key: false,
        },
    )
    .unwrap_or_else(|e| panic!("{server}: {e}"));
    let schemas = debezium_avro_schemas(&g.log, &source, false).expect("our schemas");
    assert_eq!(ours.len(), g.avro.len(), "{server}: the messages");
    for (i, (m, (_, v))) in ours.iter().zip(&g.avro).enumerate() {
        let key = m.key.as_deref().expect("a key");
        assert_eq!(key[0], 0, "{server} #{i}: the key's magic byte");
        assert_eq!(schema_id(key), key_id, "{server} #{i}: the key's schema id");
        assert_eq!(m.value.is_none(), v.is_none(), "{server} #{i}: a tombstone");
        if let Some(value) = &m.value {
            assert_eq!(schema_id(value), value_id, "{server} #{i}: the value's id");
        }
    }
    // The keys, one per message.
    let keys = |ms: Vec<&Vec<u8>>, schema: &str| {
        let b = decode(schema, &ms);
        (0..b.num_rows())
            .map(|i| row_json(&b, i))
            .collect::<Vec<_>>()
    };
    let our_keys = keys(
        ours.iter().filter_map(|m| m.key.as_ref()).collect(),
        schemas.key.as_deref().expect("our key schema"),
    );
    let their_keys = keys(
        g.avro.iter().filter_map(|(k, _)| k.as_ref()).collect(),
        g.avro_schemas.0.as_deref().expect("a key schema"),
    );
    assert_eq!(our_keys, their_keys, "{server}: the keys");
    // The values, tombstones left out on both sides.
    let our_values = decode(
        &schemas.value,
        &ours
            .iter()
            .filter_map(|m| m.value.as_ref())
            .collect::<Vec<_>>(),
    );
    let their_values = decode(
        &g.avro_schemas.1,
        &g.avro
            .iter()
            .filter_map(|(_, v)| v.as_ref())
            .collect::<Vec<_>>(),
    );
    assert_eq!(our_values.num_rows(), their_values.num_rows(), "{server}");
    let mut seen = std::collections::BTreeSet::new();
    for i in 0..our_values.num_rows() {
        let mut mine = json!({ "payload": row_json(&our_values, i) });
        let mut theirs = json!({ "payload": row_json(&their_values, i) });
        normalize(&mut mine);
        normalize(&mut theirs);
        let key_only = key_only(&g.log, &mine["payload"]);
        for d in divergences {
            let their_data = take_data(&mut theirs["payload"], d.field);
            let our_data = take_data(&mut mine["payload"], d.field);
            let data = (their_data.as_slice(), our_data.as_slice());
            diverged(server, i, d, data, key_only, &mut seen);
        }
        assert_eq!(mine, theirs, "{server} value #{i}");
    }
    let all: std::collections::BTreeSet<_> = divergences.iter().map(|d| d.field).collect();
    assert_eq!(seen, all, "{server}: every divergence met a value");
}

#[test]
fn avro_matches_debezium() {
    avro_matches("pg", &pg_divergences());
    avro_matches("pg-keyed", &keyed_divergences());
    avro_matches("mysql", &mysql_divergences());
}
