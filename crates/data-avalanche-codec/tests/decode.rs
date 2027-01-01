//! Messages read back (1.5.0 M21c, JSON, Avro and Protobuf): Debezium's captured messages beside
//! ours, the upsert topics, and the semantic layer's rules.

#[allow(dead_code)] // the helpers this test doesn't use
mod support;

use std::path::{Path, PathBuf};

use data_avalanche_codec::decode::{
    AvroSchema, Body, ChangeMessage, DecodeError, DecodeOptions, Envelope, NumericOverflow,
    ProtobufSchema, UNAVAILABLE, avro_message, json_message, json_schema, protobuf_message,
    row_columns,
};
use data_avalanche_codec::{
    Connector, DebeziumJson, DebeziumProtobuf, DebeziumSource, debezium_json, debezium_protobuf,
    debezium_protobuf_schemas,
};
use data_avalanche_core::{
    ColumnSchema, ColumnValue, ColumnValueType, Decimal, LogicalType as L, Op, Row,
};
use serde_json::{Value, json};
use support::change_log;

fn golden(set: &str, server: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(set)
        .join(server)
}

fn lines(dir: &Path) -> Vec<Value> {
    std::fs::read_to_string(dir.join("json.jsonl"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn bytes(v: &Value) -> Option<Vec<u8>> {
    (!v.is_null()).then(|| v.to_string().into_bytes())
}

fn read(dir: &Path, opts: &DecodeOptions) -> Vec<ChangeMessage> {
    lines(dir)
        .iter()
        .map(|m| {
            json_message(
                bytes(&m["key"]).as_deref(),
                bytes(&m["value"]).as_deref(),
                opts,
            )
            .unwrap_or_else(|e| panic!("{}: {e}: {m}", dir.display()))
        })
        .collect()
}

/// Our `debezium_json` of the capture's change log, read back.
fn ours(server: &str) -> Vec<ChangeMessage> {
    let dir = golden("debezium", server);
    let (log, src) = change_log(&dir);
    let version = lines(&dir)[0]["value"]["payload"]["source"]["version"]
        .as_str()
        .unwrap()
        .to_owned();
    let source = DebeziumSource {
        connector: match src.connector.as_str() {
            "postgresql" => Connector::Postgresql,
            _ => Connector::Mysql,
        },
        name: src.name.clone(),
        version,
        server_id: src.server_id,
        binlog_base: src.binlog_base.clone(),
        topics: None,
    };
    debezium_json(
        &log,
        &source,
        &DebeziumJson {
            schemas: true,
            tombstones: true,
            table_in_key: false,
            now_micros: 0,
        },
    )
    .unwrap()
    .into_iter()
    .map(|m| {
        json_message(
            m.key.as_deref(),
            m.value.as_deref(),
            &DecodeOptions::default(),
        )
        .unwrap()
    })
    .collect()
}

fn same(a: &ColumnValue, b: &ColumnValue) -> bool {
    match (a, b) {
        (ColumnValue::Float64(x), ColumnValue::Float64(y)) => {
            x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan())
        }
        (ColumnValue::Float32(x), ColumnValue::Float32(y)) => {
            x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan())
        }
        _ => a == b,
    }
}

/// The columns whose values differ between two images, as `(column, theirs, ours)`.
fn differences(
    theirs: &Option<Row>,
    ours: &Option<Row>,
) -> Vec<(String, ColumnValue, ColumnValue)> {
    match (theirs, ours) {
        (Some(a), Some(b)) => {
            assert_eq!(
                a.columns().collect::<Vec<_>>(),
                b.columns().collect::<Vec<_>>()
            );
            a.0.iter()
                .zip(&b.0)
                .filter(|(x, y)| !same(&x.1, &y.1))
                .map(|(x, y)| (x.0.clone(), x.1.clone(), y.1.clone()))
                .collect()
        }
        (None, None) => vec![],
        _ => panic!("one side has an image, the other none: {theirs:?} vs {ours:?}"),
    }
}

fn change(m: &ChangeMessage) -> (Op, &Option<Row>, &Option<Row>) {
    match &m.body {
        Body::Change { op, before, after } => (*op, before, after),
        other => panic!("not a change: {other:?}"),
    }
}

#[test]
fn debezium_json_reads_back_as_our_own() {
    for server in ["pg", "pg-keyed", "mysql"] {
        let theirs = read(&golden("debezium", server), &DecodeOptions::default());
        let ours = ours(server);
        assert_eq!(theirs.len(), ours.len(), "{server}: the message count");
        let mut found: Vec<String> = vec![];
        for (i, (t, o)) in theirs.iter().zip(&ours).enumerate() {
            let at = format!("{server} #{i}");
            assert_eq!(t.key, o.key, "{at}: the key");
            assert_eq!(
                t.commit_ts_micros.is_some(),
                o.commit_ts_micros.is_some(),
                "{at}: the commit time"
            );
            let (Body::Change { .. }, Body::Change { .. }) = (&t.body, &o.body) else {
                assert_eq!(t.body, o.body, "{at}");
                continue;
            };
            let ((top, tb, ta), (oop, ob, oa)) = (change(t), change(o));
            assert_eq!(top, oop, "{at}: the op");
            for (side, d) in [
                ("before", differences(tb, ob)),
                ("after", differences(ta, oa)),
            ] {
                for (column, theirs, ours) in d {
                    found.push(format!("{server} {side} {column}"));
                    let known = match (server, side, column.as_str()) {
                        ("mysql", _, "c_bool") => {
                            // MySQL's BOOLEAN is a tinyint: 1 is true.
                            matches!(
                                (&theirs, &ours),
                                (ColumnValue::Int16(i), ColumnValue::Bool(b)) if (*i != 0) == *b
                            )
                        }
                        ("mysql", _, "c_ubigint") => {
                            theirs == ColumnValue::Int64(-1)
                                && matches!(ours, ColumnValue::Numeric(_))
                        }
                        ("mysql", _, "c_set") => matches!(
                            (&theirs, &ours),
                            (ColumnValue::Text(_), ColumnValue::Array { .. })
                        ),
                        // Debezium's delete before-image carries `n` 0 and `a` [] for the columns
                        // it didn't have; ours is null.
                        ("pg-keyed", "before", "n") => {
                            top == Op::Delete
                                && ours == ColumnValue::Null
                                && theirs == ColumnValue::Int32(0)
                        }
                        ("pg-keyed", "before", "a") => {
                            top == Op::Delete
                                && ours == ColumnValue::Null
                                && matches!(&theirs, ColumnValue::Array { values, .. } if values.is_empty())
                        }
                        _ => false,
                    };
                    assert!(known, "{at}: {side} {column}: {theirs:?} vs {ours:?}");
                }
            }
        }
        // The divergences exist: the list is the whole difference, not a superset.
        match server {
            "pg" => assert!(
                found.is_empty(),
                "every PostgreSQL type is identical: {found:?}"
            ),
            "mysql" => {
                for c in ["c_bool", "c_ubigint", "c_set"] {
                    assert!(
                        found.iter().any(|f| f.ends_with(c)),
                        "{server}: {c} is expected to differ"
                    );
                }
            }
            _ => {
                assert!(found.iter().all(|f| f.contains("before")));
                for c in ["n", "a"] {
                    assert!(
                        found.iter().any(|f| f.ends_with(&format!(" {c}"))),
                        "{server}: {c} is expected to differ"
                    );
                }
            }
        }
    }
}

#[test]
fn json_upserts_read_back() {
    let opts = DecodeOptions {
        envelope: Envelope::Upsert,
        ..DecodeOptions::default()
    };
    for server in ["pg", "pg-keyed", "mysql"] {
        let dir = golden("debezium-unwrap", server);
        let messages = read(&dir, &opts);
        assert!(!messages.is_empty(), "{server}");
        let (mut rows, mut deletes) = (0, 0);
        for (raw, m) in lines(&dir).iter().zip(&messages) {
            assert_eq!(m.key.as_deref(), Some(&["id".to_owned()][..]), "{server}");
            let (op, before, after) = change(m);
            if raw["value"]["payload"].is_null() {
                // A tombstone: the key's fields as the before-image.
                assert_eq!(op, Op::Delete);
                assert!(after.is_none());
                let before = before.as_ref().unwrap();
                assert_eq!(before.columns().collect::<Vec<_>>(), ["id"], "{server}");
                let id = &raw["key"]["payload"]["id"];
                let got = match before.get("id") {
                    Some(ColumnValue::Int16(i)) => i64::from(*i),
                    Some(ColumnValue::Int32(i)) => i64::from(*i),
                    Some(ColumnValue::Int64(i)) => *i,
                    other => panic!("{server}: the id is {other:?}"),
                };
                assert_eq!(got, id.as_i64().unwrap(), "{server}: the key's id");
                deletes += 1;
            } else {
                assert_eq!(op, Op::Update, "{server}");
                assert!(before.is_none());
                assert!(after.is_some());
                rows += 1;
            }
        }
        assert!(
            rows > 0 && deletes > 0,
            "{server}: {rows} rows, {deletes} deletes"
        );
    }
}

fn err(key: Option<Value>, value: Option<Value>) -> DecodeError {
    json_message(
        key.map(|v| v.to_string().into_bytes()).as_deref(),
        value.map(|v| v.to_string().into_bytes()).as_deref(),
        &DecodeOptions::default(),
    )
    .unwrap_err()
}

#[test]
fn schemaless_json_is_refused() {
    let text = |e: DecodeError| match e {
        DecodeError::Malformed(t) => t,
        other => panic!("{other:?}"),
    };
    let value = json!({
        "schema": {"type": "struct", "optional": false, "fields": [
            {"type": "int64", "optional": false, "field": "id"},
        ]},
        "payload": {"id": 1},
    });
    assert_eq!(
        text(err(None, Some(json!({"id": 1})))),
        "the value has no schema: a JSON topic needs its messages' schemas (JsonConverter's schemas.enable)"
    );
    assert!(
        text(err(
            None,
            Some(json!({"schema": null, "payload": {"id": 1}}))
        ))
        .starts_with("the value has no schema")
    );
    // A scalar key, beside a value that has its schema: the key is what is refused.
    let key = text(err(Some(json!(1)), Some(value)));
    assert!(key.starts_with("the key has no schema"), "{key}");
    assert!(key.contains("schemas.enable"), "{key}");
    let tombstone = json_message(
        None,
        Some(br#"{"schema": {"type": "struct", "fields": []}, "payload": null}"#),
        &DecodeOptions::default(),
    )
    .unwrap();
    assert_eq!(tombstone.body, Body::Tombstone);
}

/// An upsert topic's value with the given `(schema field, payload)` pairs.
fn upsert_row(fields: &[(Value, Value)]) -> Vec<u8> {
    let schema: Vec<Value> = fields.iter().map(|(f, _)| f.clone()).collect();
    let payload: serde_json::Map<String, Value> = fields
        .iter()
        .map(|(f, p)| (f["field"].as_str().unwrap().to_owned(), p.clone()))
        .collect();
    json!({
        "schema": {"type": "struct", "optional": false, "name": "t.Value", "fields": schema},
        "payload": payload,
    })
    .to_string()
    .into_bytes()
}

fn upsert_opts() -> DecodeOptions {
    DecodeOptions {
        envelope: Envelope::Upsert,
        ..DecodeOptions::default()
    }
}

fn after(m: &ChangeMessage) -> &Row {
    change(m).2.as_ref().unwrap()
}

#[test]
fn a_placeholder_is_unchanged() {
    use base64::Engine;
    let text = |t: &str| json!({"type": "string", "optional": true, "field": t});
    let b64 = base64::engine::general_purpose::STANDARD.encode(UNAVAILABLE);
    let bytes_field = json!({"type": "bytes", "optional": true, "field": "b"});
    let strings = json!({
        "type": "array", "optional": true, "field": "s",
        "items": {"type": "string", "optional": true},
    });
    let ints = json!({
        "type": "array", "optional": true, "field": "i",
        "items": {"type": "int8", "optional": false},
    });
    let value = upsert_row(&[
        (text("t"), json!(UNAVAILABLE)),
        (bytes_field, json!(b64)),
        (strings, json!([UNAVAILABLE])),
        (
            ints,
            json!(
                UNAVAILABLE
                    .as_bytes()
                    .iter()
                    .map(|b| *b as i8)
                    .collect::<Vec<_>>()
            ),
        ),
    ]);
    let m = json_message(None, Some(&value), &upsert_opts()).unwrap();
    for c in ["t", "b", "s", "i"] {
        assert_eq!(after(&m).get(c), Some(&ColumnValue::Unchanged), "{c}");
    }
}

/// The forms Debezium 3.8 gives the placeholder in the other types (measured against a real
/// connector): `hstore` as JSON text and as a map, and arrays of `uuid`, `bytea`, `jsonb`.
/// Protobuf has no semantic types, so its `uuid[]` and `hstore` are plain strings.
#[test]
fn every_type_s_placeholder_is_unchanged() {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD.encode(UNAVAILABLE);
    let uuid = "b68a35a7-17ad-35b3-af2a-ae46edb4545a";
    let pair = json!({ UNAVAILABLE: UNAVAILABLE });
    let named =
        |f: &str, name: &str| json!({"type": "string", "optional": true, "field": f, "name": name});
    let plain = |f: &str| json!({"type": "string", "optional": true, "field": f});
    let list = |f: &str, items: Value| json!({"type": "array", "optional": true, "field": f, "items": items});
    let item = |t: &str, name: Option<&str>| {
        let mut i = json!({"type": t, "optional": true});
        if let Some(n) = name {
            i["name"] = json!(n);
        }
        i
    };
    let (json_type, uuid_type) = ("io.debezium.data.Json", "io.debezium.data.Uuid");
    let quoted = json!(UNAVAILABLE).to_string();
    let value = upsert_row(&[
        (named("hstore_json", json_type), json!(pair.to_string())),
        (plain("hstore_text"), json!(pair.to_string())),
        (
            json!({
                "type": "map", "optional": true, "field": "hstore_map",
                "keys": {"type": "string", "optional": false},
                "values": {"type": "string", "optional": true},
            }),
            pair.clone(),
        ),
        (
            list("uuids", item("string", Some(uuid_type))),
            json!([uuid]),
        ),
        (list("uuid_texts", item("string", None)), json!([uuid])),
        (list("byteas", item("bytes", None)), json!([b64])),
        (
            list("jsonbs", item("string", Some(json_type))),
            json!([UNAVAILABLE]),
        ),
        (
            list("jsonbs_quoted", item("string", Some(json_type))),
            json!([quoted]),
        ),
    ]);
    let m = json_message(None, Some(&value), &upsert_opts()).unwrap();
    let row = after(&m);
    for (c, v) in &row.0 {
        assert_eq!(v, &ColumnValue::Unchanged, "{c}");
    }
    assert_eq!(row.0.len(), 8);
}

/// A value that only holds the placeholder's text is data.
#[test]
fn a_value_that_names_the_placeholder_is_data() {
    let json_field =
        json!({"type": "string", "optional": true, "field": "j", "name": "io.debezium.data.Json"});
    for data in [
        json!({ UNAVAILABLE: "x" }),
        json!({ UNAVAILABLE: UNAVAILABLE, "k": "v" }),
        json!([UNAVAILABLE]),
    ] {
        let value = upsert_row(&[(json_field.clone(), json!(data.to_string()))]);
        let m = json_message(None, Some(&value), &upsert_opts()).unwrap();
        assert_eq!(after(&m).get("j"), Some(&ColumnValue::Json(data)));
    }
}

fn decimal(precision: Option<&str>) -> Vec<u8> {
    let mut parameters = json!({"scale": "0"});
    if let Some(p) = precision {
        parameters["connect.decimal.precision"] = json!(p);
    }
    upsert_row(&[(
        json!({
            "type": "bytes", "optional": true, "field": "d",
            "name": "org.apache.kafka.connect.data.Decimal", "version": 1,
            "parameters": parameters,
        }),
        json!("AQ=="),
    )])
}

#[test]
fn a_decimal_beyond_38_digits_follows_the_overflow_action() {
    let read = |p: Option<&str>, action| {
        let opts = DecodeOptions {
            numeric_overflow: action,
            ..upsert_opts()
        };
        json_message(None, Some(&decimal(p)), &opts)
    };
    let m = read(Some("40"), NumericOverflow::String).unwrap();
    assert_eq!(after(&m).get("d"), Some(&ColumnValue::Text("1".into())));
    assert_eq!(m.columns.unwrap()[0].value_type, ColumnValueType::Text);
    assert_eq!(
        read(Some("40"), NumericOverflow::Error).unwrap_err(),
        DecodeError::Overflow { column: "d".into() }
    );
    // No precision: 38.
    for action in [NumericOverflow::String, NumericOverflow::Error] {
        let m = read(None, action).unwrap();
        assert_eq!(
            after(&m).get("d"),
            Some(&ColumnValue::Numeric(Decimal::parse("1").unwrap()))
        );
        assert!(matches!(
            m.columns.clone().unwrap()[0].value_type,
            ColumnValueType::Numeric {
                precision: 38,
                scale: 0
            }
        ));
    }
}

#[test]
fn column_type_overrides_apply() {
    let line = &lines(&golden("debezium", "pg"))[0];
    let value = bytes(&line["value"]).unwrap();
    let read = |over: &[(&str, L)]| {
        let opts = DecodeOptions {
            column_types: over
                .iter()
                .map(|(c, l)| ((*c).to_owned(), l.clone()))
                .collect(),
            ..DecodeOptions::default()
        };
        json_message(None, Some(&value), &opts)
    };
    let m = read(&[
        ("c_smallint", L::Int64),
        ("c_numeric", L::String),
        ("c_date", L::TimestampNtz),
        ("c_timestamptz", L::String),
        ("c_int_array", L::String),
    ])
    .unwrap();
    let image = after(&m);
    assert_eq!(image.get("c_smallint"), Some(&ColumnValue::Int64(-32768)));
    assert_eq!(
        image.get("c_numeric"),
        Some(&ColumnValue::Text("123456789.125".into()))
    );
    assert_eq!(
        image.get("c_date"),
        Some(&ColumnValue::Timestamp {
            micros: 1_797_984_000_000_000,
            with_tz: false
        })
    );
    assert_eq!(
        image.get("c_timestamptz"),
        Some(&ColumnValue::Text("2026-12-23T08:11:12.123456Z".into()))
    );
    assert_eq!(
        image.get("c_int_array"),
        Some(&ColumnValue::Text("[1,null,3]".into()))
    );
    let types: Vec<_> = m
        .columns
        .unwrap()
        .iter()
        .map(|c| (c.name.clone(), c.value_type.clone()))
        .collect();
    let ty = |n: &str| types.iter().find(|(c, _)| c == n).unwrap().1.clone();
    assert_eq!(ty("c_smallint"), ColumnValueType::Int64);
    assert_eq!(ty("c_numeric"), ColumnValueType::Text);
    assert_eq!(ty("c_date"), ColumnValueType::Timestamp { with_tz: false });

    let value_err = |over: &[(&str, L)]| match read(over).unwrap_err() {
        DecodeError::Value { column, detail } => (column, detail),
        other => panic!("{other:?}"),
    };
    let (column, detail) = value_err(&[("c_bytea", L::String)]);
    assert_eq!(column, "c_bytea");
    assert_eq!(
        detail,
        "column_type_overrides string: a byte column has no text form"
    );
    for (c, l, t) in [
        ("c_text", L::Uuid, ColumnValueType::Text),
        ("c_bigint", L::Int32, ColumnValueType::Int64),
    ] {
        let (column, detail) = value_err(&[(c, l.clone())]);
        assert_eq!(column, c);
        assert_eq!(
            detail,
            format!(
                "column_type_overrides {l} doesn't fit values of {t:?}; use string, a compatible type or a lossless conversion"
            )
        );
    }
}

#[test]
fn an_upsert_row_rewritten_as_deleted_is_a_delete() {
    let value = |deleted: &str| {
        json!({
            "schema": {"type": "struct", "optional": false, "name": "t.Value", "fields": [
                {"type": "int64", "optional": false, "field": "id"},
                {"type": "string", "optional": true, "field": "v"},
                {"type": "string", "optional": true, "field": "__deleted"},
            ]},
            "payload": {"id": 1, "v": "a", "__deleted": deleted},
        })
    };
    for (deleted, op) in [("true", Op::Delete), ("false", Op::Update)] {
        let bytes = value(deleted).to_string().into_bytes();
        let m = json_message(None, Some(&bytes), &upsert_opts()).unwrap();
        let columns: Vec<_> = m
            .columns
            .clone()
            .unwrap()
            .iter()
            .map(|c| c.name.clone())
            .collect();
        assert_eq!(columns, ["id", "v"]);
        let (got, before, after) = change(&m);
        assert_eq!(got, op);
        let image = before.as_ref().or(after.as_ref()).unwrap();
        assert_eq!(image.columns().collect::<Vec<_>>(), ["id", "v"]);
        // A delete has its image before, an update after.
        assert_eq!(before.is_some(), op == Op::Delete);
    }
    let schema = json_schema(&value("true")["schema"]).unwrap();
    let names: Vec<_> = row_columns(&schema, &upsert_opts())
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(names, ["id", "v"]);
}

#[test]
fn a_debezium_value_that_isnt_a_change_event_is_refused() {
    let scalar = json!({"schema": {"type": "int64", "optional": false}, "payload": 1});
    let e = err(None, Some(scalar));
    assert!(
        matches!(&e, DecodeError::Malformed(t) if t.contains("isn't a change event")),
        "{e:?}"
    );
}

#[test]
fn a_scalar_key_schema_names_no_fields() {
    let key = json!({"schema": {"type": "int64", "optional": false}, "payload": 7});
    let value = upsert_row(&[(
        json!({"type": "int64", "optional": false, "field": "id"}),
        json!(7),
    )]);
    let m = json_message(
        Some(key.to_string().as_bytes()),
        Some(&value),
        &upsert_opts(),
    )
    .unwrap();
    assert_eq!(m.key, None);
}

/// An upsert topic's tombstone with a scalar key (`ExtractField$Key`) names no field: with
/// `scalar_key` (the table's one identifier column) it is a delete of that column, its value
/// read through the column's own type; without it, refused with what names the column.
#[test]
fn a_scalar_keyed_tombstone_is_a_delete_of_the_scalar_key_column() {
    let key = json!({"schema": {"type": "int32", "optional": false, "name": "io.debezium.time.Date"}, "payload": 19_000});
    let key = key.to_string();
    let m = json_message(
        Some(key.as_bytes()),
        None,
        &DecodeOptions {
            scalar_key: Some("day".into()),
            ..upsert_opts()
        },
    )
    .unwrap();
    assert_eq!(m.key, None);
    assert_eq!(m.columns, None);
    assert_eq!(
        m.body,
        Body::Change {
            op: Op::Delete,
            before: Some(Row(vec![("day".into(), ColumnValue::Date(19_000))])),
            after: None,
        }
    );
    match json_message(Some(key.as_bytes()), None, &upsert_opts()) {
        Err(DecodeError::Malformed(t)) => assert_eq!(
            t,
            "a tombstone whose key is a scalar, which names no column: tables.primary_key must \
             name its one column"
        ),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_missing_field_takes_its_default_else_its_nullness() {
    let schema = |fields: Value| json!({"type": "struct", "optional": false, "name": "t.Value", "fields": fields});
    let read = |fields: Value, payload: Value| {
        let v = json!({"schema": schema(fields), "payload": payload});
        json_message(None, Some(v.to_string().as_bytes()), &upsert_opts())
    };
    let id = json!({"type": "int64", "optional": false, "field": "id"});
    // A default stands in for the field.
    let m = read(
        json!([id, {"type": "int32", "optional": false, "default": 5, "field": "n"}]),
        json!({"id": 1}),
    )
    .unwrap();
    assert_eq!(after(&m).get("n"), Some(&ColumnValue::Int32(5)));
    // An optional field without one is null.
    let m = read(
        json!([id, {"type": "int32", "optional": true, "field": "n"}]),
        json!({"id": 1}),
    )
    .unwrap();
    assert_eq!(after(&m).get("n"), Some(&ColumnValue::Null));
    // A required one is an error.
    let e = read(
        json!([id, {"type": "int32", "optional": false, "field": "n"}]),
        json!({"id": 1}),
    )
    .unwrap_err();
    assert!(
        matches!(&e, DecodeError::Malformed(t) if t.contains("n: a required field is missing")),
        "{e:?}"
    );
}

#[test]
fn a_decimal_precision_of_zero_is_refused_and_arrays_of_bytes_have_no_text() {
    let value = |field: Value, payload: Value| upsert_row(&[(field, payload)]);
    let zero = value(
        json!({
            "type": "bytes", "optional": true, "field": "d",
            "name": "org.apache.kafka.connect.data.Decimal", "version": 1,
            "parameters": {"scale": "0", "connect.decimal.precision": "0"},
        }),
        json!("AQ=="),
    );
    for action in [NumericOverflow::String, NumericOverflow::Error] {
        let opts = DecodeOptions {
            numeric_overflow: action,
            ..upsert_opts()
        };
        let e = json_message(None, Some(&zero), &opts).unwrap_err();
        assert!(matches!(e, DecodeError::Malformed(_)), "{e:?}");
    }
    let bytes = value(
        json!({
            "type": "array", "optional": true, "field": "a",
            "items": {"type": "bytes", "optional": true},
        }),
        json!(["AQ=="]),
    );
    let opts = DecodeOptions {
        column_types: [("a".to_owned(), L::String)].into(),
        ..upsert_opts()
    };
    let e = json_message(None, Some(&bytes), &opts).unwrap_err();
    assert!(
        matches!(&e, DecodeError::Value { detail, .. } if detail.contains("a byte column has no text")),
        "{e:?}"
    );
}

#[test]
fn an_array_of_decimals_carries_the_columns_precision() {
    let value = upsert_row(&[(
        json!({
            "type": "array", "optional": true, "field": "a",
            "items": {
                "type": "bytes", "optional": true,
                "name": "org.apache.kafka.connect.data.Decimal", "version": 1,
                "parameters": {"scale": "2", "connect.decimal.precision": "10"},
            },
        }),
        json!(["AQ=="]),
    )]);
    let m = json_message(None, Some(&value), &upsert_opts()).unwrap();
    let want = ColumnValueType::Numeric {
        precision: 10,
        scale: 2,
    };
    assert_eq!(
        m.columns.clone().unwrap()[0].value_type,
        ColumnValueType::Array(Box::new(want.clone()))
    );
    assert!(matches!(
        after(&m).get("a"),
        Some(ColumnValue::Array { element_type, .. }) if *element_type == want
    ));
}

#[test]
fn a_float32_element_prints_its_own_digits() {
    let value = upsert_row(&[(
        json!({
            "type": "array", "optional": true, "field": "a",
            "items": {"type": "float", "optional": true},
        }),
        json!([1.1, 2.5, null]),
    )]);
    let opts = DecodeOptions {
        column_types: [("a".to_owned(), L::String)].into(),
        ..upsert_opts()
    };
    let m = json_message(None, Some(&value), &opts).unwrap();
    assert_eq!(
        after(&m).get("a"),
        Some(&ColumnValue::Text("[1.1,2.5,null]".into()))
    );
}

/// A set's `avro.jsonl` read through its `avro-schemas.json`.
fn read_avro(dir: &Path, opts: &DecodeOptions) -> Vec<ChangeMessage> {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as B64;
    let text = |f: &str| std::fs::read_to_string(dir.join(f)).unwrap();
    let schemas: Value = serde_json::from_str(&text("avro-schemas.json")).unwrap();
    let parse = |side: &str| {
        schemas[side]["schema"]
            .as_str()
            .map(|t| AvroSchema::parse(t).unwrap())
    };
    let (key, value) = (parse("key"), parse("value"));
    text("avro.jsonl")
        .lines()
        .map(|l| {
            let m: Value = serde_json::from_str(l).unwrap();
            let b = |v: &Value| v.as_str().map(|t| B64.decode(t).unwrap());
            let (k, v) = (b(&m["key"]), b(&m["value"]));
            avro_message(
                k.as_deref().map(|k| (key.as_ref().unwrap(), k)),
                v.as_deref().map(|v| (value.as_ref().unwrap(), v)),
                opts,
            )
            .unwrap_or_else(|e| panic!("{}: {e}: {l}", dir.display()))
        })
        .collect()
}

/// The two reads of one capture agree: columns (names, types, nullability), key, values and
/// whether there is a commit time.
fn same_messages(at: &str, json: &[ChangeMessage], avro: &[ChangeMessage]) {
    assert_eq!(json.len(), avro.len(), "{at}: the message count");
    assert!(!json.is_empty(), "{at}");
    for (i, (j, a)) in json.iter().zip(avro).enumerate() {
        let at = format!("{at} #{i}");
        assert_eq!(j.key, a.key, "{at}: the key");
        assert_eq!(j.columns, a.columns, "{at}: the columns");
        assert_eq!(
            j.commit_ts_micros.is_some(),
            a.commit_ts_micros.is_some(),
            "{at}: the commit time"
        );
        let (Body::Change { .. }, Body::Change { .. }) = (&j.body, &a.body) else {
            assert_eq!(j.body, a.body, "{at}");
            continue;
        };
        let ((jop, jb, ja), (aop, ab, aa)) = (change(j), change(a));
        assert_eq!(jop, aop, "{at}: the op");
        for (side, d) in [
            ("before", differences(jb, ab)),
            ("after", differences(ja, aa)),
        ] {
            assert!(d.is_empty(), "{at}: {side}: {d:?}");
        }
    }
}

#[test]
fn debezium_avro_reads_as_debezium_json() {
    let opts = DecodeOptions::default();
    for server in ["pg", "pg-keyed", "mysql"] {
        let dir = golden("debezium", server);
        same_messages(server, &read(&dir, &opts), &read_avro(&dir, &opts));
    }
}

#[test]
fn avro_upserts_read_back() {
    let opts = DecodeOptions {
        envelope: Envelope::Upsert,
        ..DecodeOptions::default()
    };
    for server in ["pg", "pg-keyed", "mysql"] {
        let dir = golden("debezium-unwrap", server);
        same_messages(server, &read(&dir, &opts), &read_avro(&dir, &opts));
    }
}

/// A set's `protobuf.jsonl` read through its `protobuf-schemas.json`, the texts as the registry
/// holds them.
fn read_protobuf(dir: &Path, opts: &DecodeOptions) -> Vec<ChangeMessage> {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as B64;
    let text = |f: &str| std::fs::read_to_string(dir.join(f)).unwrap();
    let schemas: Value = serde_json::from_str(&text("protobuf-schemas.json")).unwrap();
    let parse = |side: &str| {
        schemas[side]["schema"]
            .as_str()
            .map(|t| ProtobufSchema::parse(t, &[]).unwrap_or_else(|e| panic!("{e}: {t}")))
    };
    let (key, value) = (parse("key"), parse("value"));
    text("protobuf.jsonl")
        .lines()
        .map(|l| {
            let m: Value = serde_json::from_str(l).unwrap();
            let b = |v: &Value| v.as_str().map(|t| B64.decode(t).unwrap());
            let (k, v) = (b(&m["key"]), b(&m["value"]));
            protobuf_message(
                k.as_deref().map(|k| (key.as_ref().unwrap(), k)),
                v.as_deref().map(|v| (value.as_ref().unwrap(), v)),
                opts,
            )
            .unwrap_or_else(|e| panic!("{}: {e}: {l}", dir.display()))
        })
        .collect()
}

/// Our `debezium_protobuf` of K12's change log, read back with our own `.proto` texts.
fn protobuf_ours(server: &str) -> Vec<ChangeMessage> {
    let dir = golden("debezium-protobuf", server);
    let (log, src) = change_log(&dir);
    let source = DebeziumSource {
        connector: match src.connector.as_str() {
            "postgresql" => Connector::Postgresql,
            _ => Connector::Mysql,
        },
        name: src.name.clone(),
        version: "3.8.0.Final".into(),
        server_id: src.server_id,
        binlog_base: src.binlog_base.clone(),
        topics: None,
    };
    let texts = debezium_protobuf_schemas(&log, &source, false).unwrap();
    let key = texts
        .key
        .as_deref()
        .map(|t| ProtobufSchema::parse(t, &[]).unwrap());
    let value = ProtobufSchema::parse(&texts.value, &[]).unwrap();
    let options = DebeziumProtobuf {
        tombstones: true,
        now_micros: 0,
        key_schema_id: 7,
        value_schema_id: 8,
        table_in_key: false,
    };
    debezium_protobuf(&log, &source, &options)
        .unwrap()
        .into_iter()
        .map(|m| {
            protobuf_message(
                m.key.as_deref().map(|k| (key.as_ref().unwrap(), k)),
                m.value.as_deref().map(|v| (&value, v)),
                &DecodeOptions::default(),
            )
            .unwrap()
        })
        .collect()
}

/// The column `name` of the first message with columns.
fn column_of<'a>(messages: &'a [ChangeMessage], name: &str) -> &'a ColumnSchema {
    messages
        .iter()
        .find_map(|m| m.columns.as_ref())
        .and_then(|c| c.iter().find(|c| c.name == name))
        .unwrap_or_else(|| panic!("no column {name}"))
}

/// K12: Debezium's Protobuf messages and ours read back alike (the count, the ops, the keys, the
/// columns' names, the values but for the known divergences), and with what Protobuf loses
/// (D-M21c.11): the semantic names are gone, so a date is an `int32`, a timestamp an `int64`,
/// and a zoned timestamp, a UUID and JSON text. What `confluent.field_meta` keeps is kept:
/// `int16`, a decimal's precision and scale.
#[test]
fn debezium_protobuf_reads_back() {
    let opts = DecodeOptions::default();
    for server in ["pg", "pg-keyed", "mysql"] {
        let theirs = read_protobuf(&golden("debezium-protobuf", server), &opts);
        let ours = protobuf_ours(server);
        assert_eq!(theirs.len(), ours.len(), "{server}: the message count");
        assert!(!theirs.is_empty(), "{server}");
        for (i, (t, o)) in theirs.iter().zip(&ours).enumerate() {
            let at = format!("{server} #{i}");
            assert_eq!(t.key.as_deref(), Some(&["id".to_owned()][..]), "{at}");
            assert_eq!(t.key, o.key, "{at}: the key");
            assert_eq!(
                t.commit_ts_micros.is_some(),
                o.commit_ts_micros.is_some(),
                "{at}: the commit time"
            );
            let names = |m: &ChangeMessage| {
                m.columns
                    .as_ref()
                    .map(|c| c.iter().map(|c| c.name.clone()).collect::<Vec<_>>())
            };
            assert_eq!(names(t), names(o), "{at}: the columns");
            let (Body::Change { .. }, Body::Change { .. }) = (&t.body, &o.body) else {
                assert_eq!(t.body, o.body, "{at}");
                continue;
            };
            let ((top, tb, ta), (oop, ob, oa)) = (change(t), change(o));
            assert_eq!(top, oop, "{at}: the op");
            // The values agree but for the envelope's known divergences (D-M20b.3, K12).
            for (side, d) in [
                ("before", differences(tb, ob)),
                ("after", differences(ta, oa)),
            ] {
                for (column, theirs, ours) in d {
                    let json = |v: &ColumnValue| match v {
                        ColumnValue::Text(t) => serde_json::from_str::<Value>(t).ok(),
                        _ => None,
                    };
                    let known = match (server, side, column.as_str()) {
                        // `jsonb`'s text: Debezium's spacing, our compact JSON.
                        ("pg", _, "c_jsonb") | ("pg-keyed", _, "j") => {
                            json(&theirs).is_some() && json(&theirs) == json(&ours)
                        }
                        // proto3 has no null for Debezium's plain `int32 n`: absent reads as 0.
                        ("pg-keyed", "before", "n") => {
                            theirs == ColumnValue::Int32(0) && ours == ColumnValue::Null
                        }
                        // MySQL's BOOLEAN is a tinyint: 1 is true.
                        ("mysql", _, "c_bool") => matches!(
                            (&theirs, &ours),
                            (ColumnValue::Int16(i), ColumnValue::Bool(b)) if (*i != 0) == *b
                        ),
                        // `BIGINT UNSIGNED`: Debezium's bits, our `decimal(20,0)`.
                        ("mysql", _, "c_ubigint") => {
                            theirs == ColumnValue::Int64(-1)
                                && ours == ColumnValue::Numeric(Decimal::new(u64::MAX.into(), 0))
                        }
                        // A `SET`: Debezium's text, our list (an empty one where its is null).
                        ("mysql", _, "c_set") => match (&theirs, &ours) {
                            (ColumnValue::Text(t), ColumnValue::Array { values, .. }) => {
                                let ours: Vec<_> = values
                                    .iter()
                                    .map(|v| match v {
                                        ColumnValue::Text(s) => s.as_str(),
                                        _ => "",
                                    })
                                    .collect();
                                // An empty set is no members, not one empty one.
                                let theirs: Vec<&str> = match t.as_str() {
                                    "" => vec![],
                                    t => t.split(',').collect(),
                                };
                                ours == theirs
                            }
                            (ColumnValue::Null, ColumnValue::Array { values, .. }) => {
                                values.is_empty()
                            }
                            _ => false,
                        },
                        _ => false,
                    };
                    assert!(known, "{at}: {side} {column}: {theirs:?} vs {ours:?}");
                }
            }
        }
        let lost = |name: &str, t: ColumnValueType| {
            for (side, m) in [("theirs", &theirs), ("ours", &ours)] {
                assert_eq!(column_of(m, name).value_type, t, "{server} {side}: {name}");
            }
        };
        match server {
            "pg" => {
                lost("c_date", ColumnValueType::Int32);
                lost("c_timestamp", ColumnValueType::Int64);
                for c in ["c_timestamptz", "c_uuid", "c_jsonb"] {
                    lost(c, ColumnValueType::Text);
                }
                lost("c_smallint", ColumnValueType::Int16);
                assert_eq!(
                    column_of(&theirs, "c_numeric").value_type,
                    ColumnValueType::Numeric {
                        precision: 12,
                        scale: 3
                    }
                );
                assert!(!column_of(&theirs, "id").nullable);
                assert!(column_of(&theirs, "c_text").nullable);
            }
            "pg-keyed" => {
                // Debezium's `NOT NULL` `n` is a plain `int32`; ours is `optional` (K12).
                assert!(!column_of(&theirs, "n").nullable);
                assert!(column_of(&ours, "n").nullable);
            }
            _ => lost("c_tinyint", ColumnValueType::Int16),
        }
    }
}

/// K13's upsert topics in Protobuf: each message the JSON capture's, op for op and key for key.
#[test]
fn protobuf_upserts_read_back() {
    let opts = DecodeOptions {
        envelope: Envelope::Upsert,
        ..DecodeOptions::default()
    };
    for server in ["pg", "pg-keyed", "mysql"] {
        let dir = golden("debezium-unwrap", server);
        let (json, protobuf) = (read(&dir, &opts), read_protobuf(&dir, &opts));
        assert_eq!(json.len(), protobuf.len(), "{server}: the message count");
        let (mut rows, mut deletes) = (0, 0);
        for (i, (j, p)) in json.iter().zip(&protobuf).enumerate() {
            let at = format!("{server} #{i}");
            assert_eq!(p.key.as_deref(), Some(&["id".to_owned()][..]), "{at}");
            let ((jop, jb, ja), (op, before, after)) = (change(j), change(p));
            assert_eq!(op, jop, "{at}: the op");
            if op == Op::Delete {
                // A tombstone: the key's fields as the before-image, the JSON one's id.
                assert!(after.is_none());
                assert_eq!(differences(jb, before), vec![], "{at}");
                deletes += 1;
            } else {
                assert_eq!(op, Op::Update, "{at}");
                assert!(before.is_none());
                let names = |r: &Option<Row>| {
                    r.as_ref()
                        .unwrap()
                        .columns()
                        .map(str::to_owned)
                        .collect::<Vec<_>>()
                };
                assert_eq!(names(after), names(ja), "{at}");
                rows += 1;
            }
        }
        assert!(
            rows > 0 && deletes > 0,
            "{server}: {rows} rows, {deletes} deletes"
        );
    }
}

/// The registry's text of `ProtobufConverter`'s schemas names `confluent.field_meta` without
/// importing `confluent/meta.proto` (K12's capture): it compiles, and the params are read.
#[test]
fn a_field_meta_without_its_import_compiles() {
    let schemas: Value = serde_json::from_str(
        &std::fs::read_to_string(golden("debezium-protobuf", "pg").join("protobuf-schemas.json"))
            .unwrap(),
    )
    .unwrap();
    let text = schemas["value"]["schema"].as_str().unwrap();
    assert!(text.contains("confluent.field_meta") && !text.contains("confluent/meta.proto"));
    let s = ProtobufSchema::parse(text, &[]).unwrap();
    let columns = row_columns(&s.connect(0).unwrap(), &DecodeOptions::default()).unwrap();
    let c = |n: &str| columns.iter().find(|c| c.name == n).unwrap();
    assert_eq!(c("c_smallint").value_type, ColumnValueType::Int16);
    assert_eq!(
        c("c_numeric").value_type,
        ColumnValueType::Numeric {
            precision: 12,
            scale: 3
        }
    );
    assert!(s.connect(1).is_none());
}

/// M21d: a registry writer's messages read with the same options share their columns, one `Arc`
/// (the stream compares it by pointer first); other options get their own, and JSON's messages,
/// which carry their schemas, each their own.
#[test]
fn a_writer_s_messages_share_their_columns() {
    use std::sync::Arc;
    let dir = golden("debezium", "pg");
    let columns = |m: &ChangeMessage| Arc::clone(m.columns.as_ref().unwrap());
    let shared = |ms: &[ChangeMessage]| {
        let with: Vec<_> = ms
            .iter()
            .filter(|m| m.columns.is_some())
            .map(columns)
            .collect();
        assert!(with.len() > 1);
        with.windows(2).all(|w| Arc::ptr_eq(&w[0], &w[1]))
    };
    let opts = DecodeOptions::default();
    assert!(shared(&read_avro(&dir, &opts)));
    assert!(!shared(&read(&dir, &opts)));
    // One schema read twice with other options: two plans, each shared.
    let text = std::fs::read_to_string(dir.join("avro-schemas.json")).unwrap();
    let schemas: Value = serde_json::from_str(&text).unwrap();
    let value = AvroSchema::parse(schemas["value"]["schema"].as_str().unwrap()).unwrap();
    let first = avro_lines(&dir)[0].clone();
    let read_with =
        |opts: &DecodeOptions| columns(&avro_message(None, Some((&value, &first)), opts).unwrap());
    let other = DecodeOptions {
        column_types: [("id".to_owned(), "string".parse().unwrap())].into(),
        ..DecodeOptions::default()
    };
    let (a, b) = (read_with(&opts), read_with(&other));
    assert!(!Arc::ptr_eq(&a, &b));
    assert!(Arc::ptr_eq(&a, &read_with(&opts)));
    assert!(Arc::ptr_eq(&b, &read_with(&other)));
}

/// A set's `avro.jsonl` values, as bytes.
fn avro_lines(dir: &Path) -> Vec<Vec<u8>> {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as B64;
    std::fs::read_to_string(dir.join("avro.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|l| {
            let m: Value = serde_json::from_str(l).unwrap();
            m["value"].as_str().map(|t| B64.decode(t).unwrap())
        })
        .collect()
}
