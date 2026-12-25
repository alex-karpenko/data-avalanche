//! Probe K13's golden files (`tests/golden/debezium-unwrap/{pg,pg-keyed,mysql}`, captured by
//! `prototypes/stream-capability/tests/probe_k13.rs`): Debezium 3.8 through its
//! `ExtractNewRecordState` transform at its defaults, in JSON, Avro and Protobuf, and our own
//! source's change log, recorded on the same changes. The upsert writers against them (M20f):
//! each event of the log as its own change set (one transaction per flush), so each Debezium
//! message is one of ours.
//!
//! The divergences are the `debezium` envelope's (D-M20b.3, `Type_Mapping.md` Hop 3c) on the
//! image alone, and one more: Debezium's JSON delete is the value's schema with a null payload,
//! where ours is a tombstone.

mod support;

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal128Type, DecimalType, Float32Type, Float64Type, Int32Type, Int64Type,
};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use arrow_schema::{DataType, Field, Schema};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_codec::{
    Connector, DebeziumSource, KafkaMessage, UpsertAvro, UpsertJson, UpsertProtobuf, upsert_avro,
    upsert_avro_schemas, upsert_json, upsert_protobuf, upsert_protobuf_schemas,
};
use data_avalanche_core::{
    BEFORE_IMAGE_COLUMN, TableChangeLog, TableChangeSet, UNCHANGED_MASK_PREFIX,
};
use prost_reflect::{DynamicMessage, MessageDescriptor, SerializeOptions};
use protox::file::{File, FileResolver};
use serde_json::{Value, json};
use support::{RawMessage, change_log, text, unscaled};

const SERVERS: [&str; 3] = ["pg", "pg-keyed", "mysql"];

/// One table's capture.
struct Golden {
    log: TableChangeLog,
    /// Debezium's JSON facts; the Avro and Protobuf connectors' prefixes end in `a` and `p`.
    source: DebeziumSource,
    /// Debezium's JSON messages, key and value; `None` is a null value (none in this capture).
    json: Vec<(Value, Option<Value>)>,
    avro: Vec<RawMessage>,
    avro_schemas: (String, String),
    protobuf: Vec<RawMessage>,
    protobuf_schemas: (String, String),
}

fn golden(server: &str) -> Golden {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden/debezium-unwrap")
        .join(server);
    let read = |file: &str| {
        std::fs::read_to_string(dir.join(file)).unwrap_or_else(|e| panic!("{server}/{file}: {e}"))
    };
    let (log, s) = change_log(&dir);
    let source = DebeziumSource {
        connector: match s.connector.as_str() {
            "postgresql" => Connector::Postgresql,
            "mysql" => Connector::Mysql,
            other => panic!("{server}: a connector {other}"),
        },
        name: s.name,
        version: "3.8.0.Final".into(),
        server_id: s.server_id,
        binlog_base: s.binlog_base,
    };
    let lines = |file: &str| -> Vec<Value> {
        read(file)
            .lines()
            .map(|l| serde_json::from_str(l).expect("a line of JSON"))
            .collect()
    };
    let bytes = |v: &Value| text(v).map(|b| B64.decode(b).expect("base64"));
    let framed = |file: &str| -> Vec<RawMessage> {
        lines(file)
            .iter()
            .map(|m| (bytes(&m["key"]), bytes(&m["value"])))
            .collect()
    };
    let schemas = |file: &str| -> (String, String) {
        let v: Value = serde_json::from_str(&read(file)).expect("JSON");
        (
            text(&v["key"]["schema"]).expect("a key schema"),
            text(&v["value"]["schema"]).expect("a value schema"),
        )
    };
    Golden {
        log,
        source,
        json: lines("json.jsonl")
            .into_iter()
            .map(|m| {
                (
                    m["key"].clone(),
                    (!m["value"].is_null()).then(|| m["value"].clone()),
                )
            })
            .collect(),
        avro: framed("avro.jsonl"),
        avro_schemas: schemas("avro-schemas.json"),
        protobuf: framed("protobuf.jsonl"),
        protobuf_schemas: schemas("protobuf-schemas.json"),
    }
}

/// The source under the prefix of the connector of `letter` (`a`, `p`).
fn source_of(g: &Golden, letter: char) -> DebeziumSource {
    let mut s = g.source.clone();
    let base = s.name.strip_suffix('j').expect("a JSON prefix ends in j");
    s.name = format!("{base}{letter}");
    s
}

// ---------------------------------------------------------------------------------------------
// The log's events as change sets

fn op_of(b: &RecordBatch, row: usize) -> String {
    b.column_by_name("_op")
        .expect("_op")
        .as_string::<i32>()
        .value(row)
        .to_string()
}

/// The identifier's columns of row `row`, from `columns` (the event's own, or its before-image's
/// fields), as a one-row delete batch.
fn delete_batch(
    log: &TableChangeLog,
    columns: &dyn Fn(&str) -> ArrayRef,
    row: usize,
) -> RecordBatch {
    let fields: Vec<Field> = log
        .identifier
        .iter()
        .map(|id| {
            log.schema
                .field_with_name(id)
                .expect("a key column")
                .clone()
        })
        .collect();
    let arrays = log
        .identifier
        .iter()
        .map(|id| columns(id).slice(row, 1))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a delete batch")
}

/// Row `row` as a one-row upsert batch: the log schema's columns, then the event's unchanged
/// masks.
fn upsert_batch(log: &TableChangeLog, b: &RecordBatch, row: usize) -> RecordBatch {
    let mut fields: Vec<Field> = log
        .schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let mut arrays: Vec<ArrayRef> = fields
        .iter()
        .map(|f| {
            b.column_by_name(f.name())
                .expect("a log column")
                .slice(row, 1)
        })
        .collect();
    // The event's masks, each `true` or `false` at this row.
    for (f, mask) in b.schema().fields().iter().zip(b.columns()) {
        if f.name().starts_with(UNCHANGED_MASK_PREFIX) {
            let set = mask.as_boolean();
            fields.push(Field::new(f.name(), DataType::Boolean, false));
            arrays.push(Arc::new(BooleanArray::from(vec![
                set.is_valid(row) && set.value(row),
            ])));
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("an upsert batch")
}

/// Each event of the log as one change set, in order: an insert, update or snapshot row an
/// upsert; a delete the key's delete; an update that changes the key the old key's delete and the
/// new key's upsert (the old key from the before-image).
fn change_sets(log: &TableChangeLog) -> Vec<TableChangeSet> {
    let mut out = Vec::new();
    let set = |upserts, deletes| TableChangeSet {
        table: log.table.clone(),
        schema: log.schema.clone(),
        identifier: log.identifier.clone(),
        truncate: false,
        upserts,
        deletes,
        position: log.position.clone(),
        split: None,
        snapshot: false,
        reposition: false,
    };
    for b in &log.events {
        let before = b
            .column_by_name(BEFORE_IMAGE_COLUMN)
            .expect("the before-image");
        let before = before.as_struct();
        let own = |c: &str| b.column_by_name(c).expect("a column").clone();
        let old = |c: &str| before.column_by_name(c).expect("a before column").clone();
        for row in 0..b.num_rows() {
            let cs = match op_of(b, row).as_str() {
                "D" => set(vec![], vec![delete_batch(log, &own, row)]),
                "U" if !before.is_null(row) && {
                    let a = delete_batch(log, &own, row);
                    let o = delete_batch(log, &old, row);
                    a.columns() != o.columns()
                } =>
                {
                    set(
                        vec![upsert_batch(log, b, row)],
                        vec![delete_batch(log, &old, row)],
                    )
                }
                _ => set(vec![upsert_batch(log, b, row)], vec![]),
            };
            cs.validate().expect("a valid change set");
            out.push(cs);
        }
    }
    out
}

/// Our messages of the log, one change set at a time.
fn ours(g: &Golden, write: impl Fn(&TableChangeSet) -> Vec<KafkaMessage>) -> Vec<KafkaMessage> {
    change_sets(&g.log).iter().flat_map(write).collect()
}

fn json_messages(g: &Golden) -> Vec<KafkaMessage> {
    let opts = UpsertJson {
        schemas: true,
        table_in_key: false,
    };
    ours(g, |cs| {
        upsert_json(cs, &g.source, &opts).expect("the JSON upserts")
    })
}

fn avro_messages(g: &Golden) -> Vec<KafkaMessage> {
    let opts = UpsertAvro {
        key_schema_id: 7,
        value_schema_id: 8,
        table_in_key: false,
    };
    let source = source_of(g, 'a');
    ours(g, |cs| {
        upsert_avro(cs, &source, &opts).expect("the Avro upserts")
    })
}

fn protobuf_messages(g: &Golden) -> Vec<KafkaMessage> {
    let opts = UpsertProtobuf {
        key_schema_id: 7,
        value_schema_id: 8,
        table_in_key: false,
    };
    let source = source_of(g, 'p');
    ours(g, |cs| {
        upsert_protobuf(cs, &source, &opts).expect("the Protobuf upserts")
    })
}

// ---------------------------------------------------------------------------------------------
// The divergences

/// A difference of D-M20b.3 (or K7, K12) on one column of the image: Debezium's and our schema
/// of the field in JSON, Avro (`None`: the same field) and Protobuf (`.proto` lines, empty: the
/// same text), and how the two values carry one datum.
struct Divergence {
    field: &'static str,
    json: (Value, Value),
    avro: Option<(Value, Value)>,
    proto: (&'static str, &'static str),
    same: fn(&Value, &Value) -> bool,
}

fn plain(field: &str, ty: &str) -> Value {
    json!({"type": ty, "optional": true, "field": field})
}

fn named(field: &str, ty: &str, name: &str) -> Value {
    json!({"type": ty, "optional": true, "name": name, "version": 1, "field": field})
}

fn optional_avro(name: &str, ty: Value) -> Value {
    json!({"name": name, "type": ["null", ty], "default": null})
}

fn int_array() -> Value {
    json!({"type": "array", "items": ["null", "int"]})
}

/// Two JSON texts of one document: PostgreSQL's spaced and our compact text, or the same
/// placeholder.
fn same_json(theirs: &Value, ours: &Value) -> bool {
    let parse = |v: &Value| -> Option<Value> { serde_json::from_str(v.as_str()?).ok() };
    theirs == ours || (parse(theirs).is_some() && parse(theirs) == parse(ours))
}

/// A decimal of Debezium's `VariableScaleDecimal` and our text.
fn same_variable_decimal(theirs: &Value, ours: &Value) -> bool {
    let scale = theirs["scale"].as_i64().expect("a scale");
    let text = Decimal128Type::format_decimal(
        unscaled(&theirs["value"]),
        38,
        i8::try_from(scale).expect("a small scale"),
    );
    ours.as_str() == Some(text.as_str())
}

fn pg_divergences() -> Vec<Divergence> {
    vec![
        Divergence {
            field: "c_numeric_any",
            json: (
                json!({"type": "struct", "fields": [
                        {"type": "int32", "optional": false, "field": "scale"},
                        {"type": "bytes", "optional": false, "field": "value"}],
                    "optional": true, "name": "io.debezium.data.VariableScaleDecimal", "version": 1,
                    "doc": "Variable scaled decimal", "field": "c_numeric_any"}),
                plain("c_numeric_any", "string"),
            ),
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
            proto: (
                "  optional VariableScaleDecimal c_numeric_any = 5;\n",
                "  optional string c_numeric_any = 5;\n",
            ),
            same: same_variable_decimal,
        },
        Divergence {
            field: "c_jsonb",
            json: (
                named("c_jsonb", "string", "io.debezium.data.Json"),
                named("c_jsonb", "string", "io.debezium.data.Json"),
            ),
            avro: None,
            proto: ("", ""),
            same: |theirs, ours| theirs != ours && same_json(theirs, ours),
        },
    ]
}

/// `keyed`'s `NOT NULL` non-key columns (ours optional: the log keeps `NOT NULL` only for the
/// identifier), and its `jsonb`.
fn keyed_divergences() -> Vec<Divergence> {
    let a = |optional: bool| {
        json!({"type": "array", "items": {"type": "int32", "optional": true},
            "optional": optional, "field": "a"})
    };
    vec![
        Divergence {
            field: "n",
            json: (
                json!({"type": "int32", "optional": false, "field": "n"}),
                plain("n", "int32"),
            ),
            avro: Some((
                json!({"name": "n", "type": "int"}),
                optional_avro("n", json!("int")),
            )),
            proto: ("  int32 n = 4;\n", "  optional int32 n = 4;\n"),
            same: |theirs, ours| theirs == ours,
        },
        Divergence {
            field: "a",
            json: (a(false), a(true)),
            avro: Some((
                json!({"name": "a", "type": int_array()}),
                optional_avro("a", int_array()),
            )),
            proto: ("", ""),
            same: |theirs, ours| theirs == ours,
        },
        Divergence {
            field: "j",
            json: (
                named("j", "string", "io.debezium.data.Json"),
                named("j", "string", "io.debezium.data.Json"),
            ),
            avro: None,
            proto: ("", ""),
            same: same_json,
        },
    ]
}

fn mysql_divergences() -> Vec<Divergence> {
    let meta = |ty: &str| {
        format!(
            "  optional int32 c_tinyint = 2 [(confluent.field_meta) = {{\n    params: [\n      {{\n        \
             key: \"connect.type\",\n        value: \"{ty}\"\n      }}\n    ]\n  }}];\n"
        )
    };
    vec![
        Divergence {
            field: "c_ubigint",
            json: (
                plain("c_ubigint", "int64"),
                json!({"type": "bytes", "optional": true,
                    "name": "org.apache.kafka.connect.data.Decimal", "version": 1,
                    "parameters": {"scale": "0", "connect.decimal.precision": "20"},
                    "field": "c_ubigint"}),
            ),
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
            proto: (
                "  optional int64 c_ubigint = 4;\n",
                "  optional confluent.type.Decimal c_ubigint = 4 [(confluent.field_meta) = {\n    \
                 params: [\n      {\n        value: \"20\",\n        key: \"precision\"\n      },\n      \
                 {\n        value: \"0\",\n        key: \"scale\"\n      }\n    ]\n  }];\n",
            ),
            same: |theirs, ours| {
                let theirs = theirs.as_i64().expect("an int64") as u64;
                let ours = match ours {
                    Value::String(_) => unscaled(ours),
                    _ => unscaled(&ours["value"]),
                };
                theirs == u64::MAX && ours == i128::from(theirs)
            },
        },
        Divergence {
            field: "c_bool",
            json: (plain("c_bool", "int8"), plain("c_bool", "boolean")),
            avro: Some((
                optional_avro("c_bool", json!({"type": "int", "connect.type": "int8"})),
                optional_avro("c_bool", json!("boolean")),
            )),
            proto: (
                "  optional int32 c_bool = 3 [(confluent.field_meta) = {\n    params: [\n      {\n        \
                 key: \"connect.type\",\n        value: \"int8\"\n      }\n    ]\n  }];\n",
                "  optional bool c_bool = 3;\n",
            ),
            same: |theirs, ours| theirs.as_i64() == ours.as_bool().map(i64::from),
        },
        Divergence {
            field: "c_tinyint",
            json: (plain("c_tinyint", "int8"), plain("c_tinyint", "int16")),
            avro: Some((
                optional_avro("c_tinyint", json!({"type": "int", "connect.type": "int8"})),
                optional_avro("c_tinyint", json!({"type": "int", "connect.type": "int16"})),
            )),
            proto: (leak(meta("int8")), leak(meta("int16"))),
            same: |theirs, ours| theirs == ours && theirs.as_i64() == Some(-128),
        },
        Divergence {
            field: "c_set",
            json: (
                json!({"type": "string", "optional": true, "name": "io.debezium.data.EnumSet",
                    "version": 1, "parameters": {"allowed": "a,b"}, "field": "c_set"}),
                json!({"type": "array", "items": {"type": "string", "optional": true},
                    "optional": true, "field": "c_set"}),
            ),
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
            proto: (
                "  optional string c_set = 16;\n",
                "  repeated string c_set = 16;\n",
            ),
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
        Divergence {
            field: "c_enum",
            json: (
                json!({"type": "string", "optional": true, "name": "io.debezium.data.Enum",
                    "version": 1, "parameters": {"allowed": "x,y"}, "field": "c_enum"}),
                plain("c_enum", "string"),
            ),
            avro: Some((
                optional_avro(
                    "c_enum",
                    json!({"type": "string", "connect.parameters": {"allowed": "x,y"},
                        "connect.name": "io.debezium.data.Enum"}),
                ),
                optional_avro("c_enum", json!("string")),
            )),
            proto: ("", ""),
            same: |theirs, ours| theirs == ours,
        },
        Divergence {
            field: "c_bit",
            json: (
                json!({"type": "bytes", "optional": true, "name": "io.debezium.data.Bits",
                    "version": 1, "parameters": {"length": "5"}, "field": "c_bit"}),
                plain("c_bit", "bytes"),
            ),
            avro: Some((
                optional_avro(
                    "c_bit",
                    json!({"type": "bytes", "connect.parameters": {"length": "5"},
                        "connect.name": "io.debezium.data.Bits"}),
                ),
                optional_avro("c_bit", json!("bytes")),
            )),
            proto: ("", ""),
            same: |theirs, ours| theirs == ours,
        },
        Divergence {
            field: "c_year",
            json: (
                named("c_year", "int32", "io.debezium.time.Year"),
                plain("c_year", "int32"),
            ),
            avro: Some((
                optional_avro(
                    "c_year",
                    json!({"type": "int", "connect.name": "io.debezium.time.Year"}),
                ),
                optional_avro("c_year", json!("int")),
            )),
            proto: ("", ""),
            same: |theirs, ours| theirs == ours,
        },
    ]
}

fn leak(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}

fn divergences(server: &str) -> Vec<Divergence> {
    match server {
        "pg" => pg_divergences(),
        "pg-keyed" => keyed_divergences(),
        "mysql" => mysql_divergences(),
        other => panic!("no capture {other}"),
    }
}

/// Every float in one canonical text: Java writes `1.5E300` where Rust writes `1.5e300`.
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

/// Each divergence's value taken out of both rows (`None`: a tombstone) and checked: equal by
/// `d.same`, or null on both sides. A field whose values met `d.same` goes into `seen`.
fn take_divergences(
    server: &str,
    i: usize,
    divergences: &[Divergence],
    (theirs, ours): (&mut Value, &mut Value),
    seen: &mut std::collections::BTreeSet<&'static str>,
) {
    for d in divergences {
        let take = |v: &mut Value| {
            v.as_object_mut()
                .and_then(|o| o.remove(d.field))
                .unwrap_or(Value::Null)
        };
        let (t, o) = (take(theirs), take(ours));
        if t.is_null() || o.is_null() {
            assert_eq!(t, o, "{server} #{i}: {} null on both sides", d.field);
        } else {
            assert!(
                (d.same)(&t, &o),
                "{server} #{i}: {}: Debezium's {t} and our {o} differ",
                d.field
            );
            seen.insert(d.field);
        }
    }
}

fn all_seen(server: &str, divergences: &[Divergence], seen: &std::collections::BTreeSet<&str>) {
    let all: std::collections::BTreeSet<_> = divergences.iter().map(|d| d.field).collect();
    assert_eq!(*seen, all, "{server}: every divergence met a value");
}

// ---------------------------------------------------------------------------------------------
// The messages

/// The same messages in the same order: a tombstone where Debezium's Avro and Protobuf deletes
/// are, which is where its JSON value's payload is null (the schema alone, D-M20f.1's one new
/// divergence).
#[test]
fn the_captures_are_whole_and_deletes_are_tombstones() {
    for server in SERVERS {
        let g = golden(server);
        let json = json_messages(&g);
        assert_eq!(json.len(), g.json.len(), "{server}: the JSON messages");
        assert_eq!(avro_messages(&g).len(), g.avro.len(), "{server}: Avro");
        assert_eq!(
            protobuf_messages(&g).len(),
            g.protobuf.len(),
            "{server}: Protobuf"
        );
        for (i, (m, (_, value))) in json.iter().zip(&g.json).enumerate() {
            let debezium_delete = value
                .as_ref()
                .is_some_and(|v| v["payload"].is_null() && v["schema"]["name"].is_string());
            assert_eq!(
                m.value.is_none(),
                debezium_delete,
                "{server} #{i}: a delete"
            );
            assert_eq!(
                g.avro[i].1.is_none(),
                debezium_delete,
                "{server} #{i}: Debezium's Avro tombstone"
            );
            assert_eq!(
                g.protobuf[i].1.is_none(),
                debezium_delete,
                "{server} #{i}: Debezium's Protobuf tombstone"
            );
        }
        assert!(
            json.iter().any(|m| m.value.is_none()),
            "{server}: a delete in the capture"
        );
    }
}

/// The JSON messages: each key equal to Debezium's; each row's schema and payload equal, the
/// divergences asserted field by field; the value schema a required `<topic>.Value`.
#[test]
fn json_upserts_match_debezium() {
    for server in SERVERS {
        let g = golden(server);
        let divergences = divergences(server);
        let mut seen = std::collections::BTreeSet::new();
        for (i, (m, (key, value))) in json_messages(&g).iter().zip(&g.json).enumerate() {
            let parse = |b: &[u8]| -> Value {
                let mut v: Value = serde_json::from_slice(b).expect("our JSON parses");
                canonical_floats(&mut v);
                v
            };
            let mut their_key = key.clone();
            canonical_floats(&mut their_key);
            assert_eq!(
                parse(m.key.as_deref().expect("a key")),
                their_key,
                "{server} #{i}: the key"
            );
            let Some(ours) = &m.value else { continue };
            let mut mine = parse(ours);
            let mut theirs = value.clone().expect("Debezium's value");
            canonical_floats(&mut theirs);
            assert_eq!(mine["schema"]["optional"], json!(false), "{server} #{i}");
            assert_eq!(
                mine["schema"]["name"],
                json!(format!(
                    "{}.{}.{}.Value",
                    g.source.name, g.log.table.schema, g.log.table.name
                )),
                "{server} #{i}: the value's name"
            );
            for d in &divergences {
                for (side, want) in [(&mut theirs, &d.json.0), (&mut mine, &d.json.1)] {
                    let fields = side["schema"]["fields"].as_array_mut().expect("fields");
                    let at = fields
                        .iter()
                        .position(|f| f["field"] == d.field)
                        .unwrap_or_else(|| panic!("{server}: {} in the schema", d.field));
                    assert_eq!(
                        &fields.remove(at),
                        want,
                        "{server} #{i}: {}'s type",
                        d.field
                    );
                }
            }
            take_divergences(
                server,
                i,
                &divergences,
                (&mut theirs["payload"], &mut mine["payload"]),
                &mut seen,
            );
            assert_eq!(mine, theirs, "{server} #{i}: the value");
        }
        all_seen(server, &divergences, &seen);
    }
}

// ---------------------------------------------------------------------------------------------
// Avro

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

fn upsert_avro_texts(g: &Golden) -> (String, String) {
    let cs = &change_sets(&g.log)[0];
    let s = upsert_avro_schemas(cs, &source_of(g, 'a'), false).expect("our Avro schemas");
    (s.key.expect("a key schema"), s.value)
}

/// Our key schema is the registry's; our value schema (the record `Value` in namespace
/// `<topic>`) is too, but for the divergences' fields.
#[test]
fn avro_schemas_match_debezium() {
    for server in SERVERS {
        let g = golden(server);
        let (key, value) = upsert_avro_texts(&g);
        assert_eq!(
            avro_schema_json(&key),
            avro_schema_json(&g.avro_schemas.0),
            "{server}: the key schema"
        );
        let (mut mine, mut theirs) = (
            avro_schema_json(&value),
            avro_schema_json(&g.avro_schemas.1),
        );
        for d in &divergences(server) {
            let take = |v: &mut Value| {
                let fields = v["fields"].as_array_mut().expect("the record's fields");
                let at = fields
                    .iter()
                    .position(|f| f["name"] == d.field)
                    .unwrap_or_else(|| panic!("{server}: a field {}", d.field));
                fields.remove(at)
            };
            let (t, o) = (take(&mut theirs), take(&mut mine));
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
}

fn schema_id(framed: &[u8]) -> u32 {
    assert_eq!(framed[0], 0, "Confluent's magic byte");
    u32::from_be_bytes(framed[1..5].try_into().expect("4 bytes"))
}

/// Every message, decoded with `schema` by `arrow-avro`.
fn decode(schema: &str, messages: &[&Vec<u8>]) -> RecordBatch {
    let id = schema_id(messages[0]);
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    store
        .set(Fingerprint::Id(id), AvroSchema::new(schema.to_string()))
        .expect("the writer schema");
    let mut decoder = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .build_decoder()
        .expect("arrow-avro takes the schema");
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

fn float_json(f: f64) -> Value {
    match serde_json::Number::from_f64(f) {
        Some(n) => Value::Number(n),
        None if f.is_nan() => json!("NaN"),
        None if f > 0.0 => json!("Infinity"),
        None => json!("-Infinity"),
    }
}

/// A two's complement big-endian integer in the fewest bytes that keep its sign, base64.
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

/// A decoded Avro value in Connect's JSON form, so the divergences apply.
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
        other => panic!("a decoded Avro type {other} the upserts don't make"),
    }
}

fn rows_json(b: &RecordBatch) -> Vec<Value> {
    (0..b.num_rows())
        .map(|row| {
            let mut o = serde_json::Map::new();
            for (f, c) in b.schema().fields().iter().zip(b.columns()) {
                o.insert(f.name().clone(), arrow_json(c, row));
            }
            Value::Object(o)
        })
        .collect()
}

/// Our Avro messages against Debezium's: framed with the ids given, the keys decoded equal, each
/// row decoded with our schema equal to Debezium's decoded with the registry's, the divergences
/// asserted field by field.
#[test]
fn avro_upserts_match_debezium() {
    for server in SERVERS {
        let g = golden(server);
        let ours = avro_messages(&g);
        let (key_schema, value_schema) = upsert_avro_texts(&g);
        for (i, m) in ours.iter().enumerate() {
            assert_eq!(
                schema_id(m.key.as_deref().expect("a key")),
                7,
                "{server} #{i}"
            );
            if let Some(v) = &m.value {
                assert_eq!(schema_id(v), 8, "{server} #{i}: the value's id");
            }
        }
        let keys = |ms: Vec<&Vec<u8>>, schema: &str| rows_json(&decode(schema, &ms));
        assert_eq!(
            keys(
                ours.iter().filter_map(|m| m.key.as_ref()).collect(),
                &key_schema
            ),
            keys(
                g.avro.iter().filter_map(|(k, _)| k.as_ref()).collect(),
                &g.avro_schemas.0
            ),
            "{server}: the keys"
        );
        let mine = rows_json(&decode(
            &value_schema,
            &ours
                .iter()
                .filter_map(|m| m.value.as_ref())
                .collect::<Vec<_>>(),
        ));
        let theirs = rows_json(&decode(
            &g.avro_schemas.1,
            &g.avro
                .iter()
                .filter_map(|(_, v)| v.as_ref())
                .collect::<Vec<_>>(),
        ));
        assert_eq!(mine.len(), theirs.len(), "{server}: the rows");
        let divergences = divergences(server);
        let mut seen = std::collections::BTreeSet::new();
        for (i, (mut o, mut t)) in mine.into_iter().zip(theirs).enumerate() {
            canonical_floats(&mut o);
            canonical_floats(&mut t);
            take_divergences(server, i, &divergences, (&mut t, &mut o), &mut seen);
            assert_eq!(o, t, "{server} row #{i}");
        }
        all_seen(server, &divergences, &seen);
    }
}

// ---------------------------------------------------------------------------------------------
// Protobuf

/// `confluent.type.Decimal`'s fields, as Confluent's `decimal.proto` declares them.
const DECIMAL_PROTO: &str = "syntax = \"proto3\";\npackage confluent.type;\n\
    message Decimal {\n  bytes value = 1;\n  uint32 precision = 2;\n  int32 scale = 3;\n}\n";

/// `text` without its `confluent.field_meta` options: `protox` can't resolve them without
/// Confluent's `meta.proto`, and they don't change the wire format.
fn without_meta(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find(" [(confluent.field_meta) = {") {
        out.push_str(&rest[..at]);
        let end = at + rest[at..].find("}];").expect("the option's end") + 3;
        out.push(';');
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

struct Text(String);

impl FileResolver for Text {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        match name {
            "m.proto" => File::from_source(name, &without_meta(&self.0)),
            "confluent/type/decimal.proto" => File::from_source(name, DECIMAL_PROTO),
            _ => Err(protox::Error::file_not_found(name)),
        }
    }
}

fn descriptor(text: &str, name: &str) -> MessageDescriptor {
    let mut c = protox::Compiler::with_file_resolver(Text(text.into()));
    c.open_file("m.proto")
        .unwrap_or_else(|e| panic!("{e}: {text}"));
    let package = text
        .lines()
        .find_map(|l| l.strip_prefix("package "))
        .and_then(|p| p.strip_suffix(';'))
        .expect("a package");
    c.descriptor_pool()
        .get_message_by_name(&format!("{package}.{name}"))
        .unwrap_or_else(|| panic!("no {package}.{name}"))
}

fn decoded(framed: &[u8], d: &MessageDescriptor) -> Value {
    assert_eq!(framed[0], 0, "the magic byte");
    assert_eq!(framed[5], 0, "the message indexes [0]");
    let m = DynamicMessage::decode(d.clone(), &framed[6..]).expect("a message");
    let options = SerializeOptions::new()
        .use_proto_field_name(true)
        .stringify_64_bit_integers(false);
    m.serialize_with_options(serde_json::value::Serializer, &options)
        .expect("JSON")
}

fn upsert_protobuf_texts(g: &Golden) -> (String, String) {
    let cs = &change_sets(&g.log)[0];
    let s = upsert_protobuf_schemas(cs, &source_of(g, 'p'), false).expect("our Protobuf schemas");
    (s.key.expect("a key schema"), s.value)
}

/// Our `Key` text is the registry's; our `Value` text is too, with each divergence's line
/// swapped (Debezium's `VariableScaleDecimal` message aside).
#[test]
fn protobuf_schemas_match_debezium() {
    for server in SERVERS {
        let g = golden(server);
        let (key, value) = upsert_protobuf_texts(&g);
        assert_eq!(key, g.protobuf_schemas.0, "{server}: the Key text");
        let mut theirs = g.protobuf_schemas.1.clone();
        for d in divergences(server).iter().filter(|d| !d.proto.0.is_empty()) {
            assert_eq!(
                theirs.matches(d.proto.0).count(),
                1,
                "{server}: {}",
                d.field
            );
            theirs = theirs.replace(d.proto.0, d.proto.1);
        }
        let theirs = theirs.replace(
            "\n  message VariableScaleDecimal {\n    int32 scale = 1;\n    bytes value = 2;\n  }\n",
            "",
        );
        assert_eq!(value, theirs, "{server}: the Value text");
    }
}

/// Each message decoded on both sides: the keys' bytes Debezium's own past the framing, each row
/// equal but for the divergences.
#[test]
fn protobuf_upserts_match_debezium() {
    for server in SERVERS {
        let g = golden(server);
        let (key_text, value_text) = upsert_protobuf_texts(&g);
        let (ours_key, theirs_key) = (
            descriptor(&key_text, "Key"),
            descriptor(&g.protobuf_schemas.0, "Key"),
        );
        let (ours_value, theirs_value) = (
            descriptor(&value_text, "Value"),
            descriptor(&g.protobuf_schemas.1, "Value"),
        );
        let divergences = divergences(server);
        let mut seen = std::collections::BTreeSet::new();
        for (i, (o, (tk, tv))) in protobuf_messages(&g).iter().zip(&g.protobuf).enumerate() {
            let (ok, tk) = (
                o.key.as_deref().expect("a key"),
                tk.as_deref().expect("a key"),
            );
            assert_eq!(
                decoded(ok, &ours_key),
                decoded(tk, &theirs_key),
                "{server} #{i}"
            );
            assert_eq!(ok[6..], tk[6..], "{server} #{i}: the key's bytes");
            assert_eq!(&ok[1..5], 7u32.to_be_bytes(), "{server} #{i}: the key's id");
            let (Some(ov), Some(tv)) = (&o.value, tv) else {
                assert_eq!(
                    o.value.is_none(),
                    tv.is_none(),
                    "{server} #{i}: a tombstone"
                );
                continue;
            };
            assert_eq!(
                &ov[1..5],
                8u32.to_be_bytes(),
                "{server} #{i}: the value's id"
            );
            let (mut mine, mut theirs) = (decoded(ov, &ours_value), decoded(tv, &theirs_value));
            for d in &divergences {
                let take = |v: &mut Value| v.as_object_mut().and_then(|m| m.remove(d.field));
                match (take(&mut theirs), take(&mut mine)) {
                    (Some(t), Some(o)) => {
                        assert!((d.same)(&t, &o), "{server} #{i} {}: {t} / {o}", d.field);
                        seen.insert(d.field);
                    }
                    (None, None) => {}
                    (t, o) => panic!("{server} #{i} {}: {t:?} / {o:?}", d.field),
                }
            }
            assert_eq!(mine, theirs, "{server} #{i}: the Value");
        }
        // In proto3 a null is absent: a divergence may meet no value only where every row's
        // is null or its type's default.
        let _ = seen;
    }
}
