//! The `debezium` envelope in JSON (DA-SINK-19, D-M20b.3–9): each event as Debezium 3.8 writes
//! it through Kafka Connect's `JsonConverter`. With `schemas`, the key and the value are each
//! `{"schema": …, "payload": …}`; without, the payload alone. Every object's keys are in
//! Debezium's order.

use std::io::Write;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_core::{TableChangeLog, TableChangeSet};

use crate::CodecError;
use crate::cell::Cell;
use crate::debezium::{
    ConnectSchema, DebeziumSource, Envelope, Event, KafkaMessage, Kind, Scalar, TABLE_KEY_FIELD,
    encode_times, envelope, push_event, twos_complement, uuid_text, zoned_text,
};
use crate::debezium_upsert::upserts;
use crate::json::{Obj, non_finite, string};

/// How [`debezium_json`] writes the messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DebeziumJson {
    /// Wrap the key and the value with their Connect schemas (`JsonConverter`'s
    /// `schemas.enable`).
    pub schemas: bool,
    /// A tombstone (the key, a null value) after each delete of a keyed table (D-M20b.7).
    pub tombstones: bool,
    /// The table's topic shares a topic with other tables': the key gets the field Debezium's
    /// topic router adds, [`TABLE_KEY_FIELD`], valued with the table's own topic
    /// ([`debezium_topic`](crate::debezium_topic)), so two tables' keys never collide (D-M20c.15).
    /// The schemas keep the table's names (`<topic>.Key`), unlike the router's.
    pub table_in_key: bool,
    /// The encode time, microseconds since the Unix epoch: the envelope's `ts_ms`, `ts_us` and
    /// `ts_ns` (D-M20b.8).
    pub now_micros: i64,
}

/// The log's events as Debezium's JSON messages, in source order: one per event, and a
/// tombstone after each delete when `opts.tombstones` (a keyless table's deletes have none: a
/// tombstone is a key's). An update that changes the key is a delete under the old key (and its
/// tombstone), then a create under the new, as Debezium writes it; Debezium's headers
/// (`__debezium.oldkey`, `newkey`, `context.*`) aren't written. A keyless table's messages and a
/// truncate's have no key.
pub fn debezium_json(
    log: &TableChangeLog,
    source: &DebeziumSource,
    opts: &DebeziumJson,
) -> Result<Vec<KafkaMessage>, CodecError> {
    let env = envelope(log, source)?;
    let key_schema = env.key_schema(opts.table_in_key)?.map(|s| schema_text(&s));
    let value_schema = schema_text(&env.value_schema()?);
    let table = opts.table_in_key.then_some(env.topic.as_str());
    let mut messages = Vec::with_capacity(env.events.len());
    for e in &env.events {
        let key = match (&e.key, &key_schema) {
            (Some(cells), Some(schema)) => Some(wrap(opts.schemas, schema, |out| {
                fields(out, &env.key_columns, cells, table)
            })?),
            _ => None,
        };
        let value = wrap(opts.schemas, &value_schema, |out| {
            payload(out, &env, e, opts.now_micros)
        })?;
        push_event(&mut messages, e.op, key, value, opts.tombstones);
    }
    Ok(messages)
}

/// How [`upsert_json`] writes an upsert topic's messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertJson {
    /// Wrap the key and the value with their Connect schemas (`JsonConverter`'s
    /// `schemas.enable`).
    pub schemas: bool,
    /// The table shares its topic: each key also carries [`TABLE_KEY_FIELD`], as in
    /// [`DebeziumJson`].
    pub table_in_key: bool,
}

/// A mirror's change set as an upsert topic's JSON messages (D-M20f.1, probe K13): each delete a
/// tombstone (the key, a null value), then each upsert the row alone, `<topic>.Value`, in
/// the set's columns. Debezium's own JSON delete through `ExtractNewRecordState` is the value's
/// schema with a null payload, which compaction keeps: ours is a tombstone, as Avro's and
/// Protobuf's are (`Type_Mapping.md` Hop 3c).
///
/// # Errors
/// The set has no key; a cell's errors otherwise.
pub fn upsert_json(
    cs: &TableChangeSet,
    source: &DebeziumSource,
    opts: &UpsertJson,
) -> Result<Vec<KafkaMessage>, CodecError> {
    let u = upserts(cs, source)?;
    // The schemas are built only when the messages carry them.
    let (key_schema, value_schema) = match opts.schemas {
        true => (
            schema_text(&u.key_schema(opts.table_in_key)?),
            schema_text(&u.value_schema()?),
        ),
        false => (String::new(), String::new()),
    };
    let shared = opts.table_in_key.then_some(u.topic.as_str());
    u.messages
        .iter()
        .map(|m| {
            let key = wrap(opts.schemas, &key_schema, |out| {
                fields(out, &u.key_columns, &m.key, shared)
            })?;
            let value = m
                .row
                .as_ref()
                .map(|row| {
                    wrap(opts.schemas, &value_schema, |out| {
                        fields(out, &u.value_columns, row, None)
                    })
                })
                .transpose()?;
            Ok(KafkaMessage {
                key: Some(key),
                value,
            })
        })
        .collect()
}

/// `body`, wrapped as `{"schema": schema, "payload": body}` when `schemas`.
fn wrap(
    schemas: bool,
    schema: &str,
    body: impl FnOnce(&mut Vec<u8>) -> Result<(), CodecError>,
) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::new();
    if schemas {
        out.extend_from_slice(b"{\"schema\":");
        out.extend_from_slice(schema.as_bytes());
        out.extend_from_slice(b",\"payload\":");
    }
    body(&mut out)?;
    if schemas {
        out.push(b'}');
    }
    Ok(out)
}

/// A Connect schema as `JsonConverter` writes it: `type`, `fields` or `items`, `optional`,
/// `name`, `version`, `parameters`, `default`; a struct's fields carry their `field` name last.
fn schema_text(schema: &ConnectSchema) -> String {
    let mut out = Vec::new();
    schema_json(&mut out, schema, None);
    String::from_utf8(out).expect("JSON is UTF-8")
}

fn schema_json(out: &mut Vec<u8>, s: &ConnectSchema, field: Option<&str>) {
    let mut o = Obj::new(out);
    string(o.key("type"), s.kind.type_name());
    match &s.kind {
        Kind::Struct(fields) => {
            let out = o.key("fields");
            out.push(b'[');
            for (i, (name, f)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                schema_json(out, f, Some(name));
            }
            out.push(b']');
        }
        Kind::Array(items) => schema_json(o.key("items"), items, None),
        _ => {}
    }
    o.key("optional")
        .extend_from_slice(if s.optional { b"true" } else { b"false" });
    if let Some(name) = &s.name {
        string(o.key("name"), name);
    }
    if let Some(version) = s.version {
        write!(o.key("version"), "{version}").expect("a Vec takes writes");
    }
    if !s.parameters.is_empty() {
        let mut p = Obj::new(o.key("parameters"));
        for (k, v) in &s.parameters {
            string(p.key(k), v);
        }
        p.end();
    }
    if let Some(default) = s.default {
        string(o.key("default"), default);
    }
    if let Some(field) = field {
        string(o.key("field"), field);
    }
    o.end();
}

/// The envelope: `before`, `after`, `source`, `transaction`, `op`, `ts_ms`, `ts_us`, `ts_ns`.
fn payload(
    out: &mut Vec<u8>,
    env: &Envelope<'_>,
    e: &Event<'_>,
    now_micros: i64,
) -> Result<(), CodecError> {
    let mut o = Obj::new(out);
    for (name, cells) in [("before", &e.before), ("after", &e.after)] {
        let out = o.key(name);
        match cells {
            Some(cells) => image(out, &env.value_columns, cells)?,
            None => out.extend_from_slice(b"null"),
        }
    }
    let mut s = Obj::new(o.key("source"));
    for (name, v) in env.source_values(&e.source) {
        let out = s.key(name);
        match v {
            Scalar::Null => out.extend_from_slice(b"null"),
            Scalar::Text(t) => string(out, &t),
            Scalar::Int(i) => write!(out, "{i}").expect("a Vec takes writes"),
        }
    }
    s.end();
    o.key("transaction").extend_from_slice(b"null");
    string(o.key("op"), e.op.code());
    for (name, ts) in encode_times(now_micros) {
        write!(o.key(name), "{ts}").expect("a Vec takes writes");
    }
    o.end();
    Ok(())
}

/// An image: the columns' values by name.
fn image(
    out: &mut Vec<u8>,
    columns: &[&arrow_schema::Field],
    cells: &[Cell<'_>],
) -> Result<(), CodecError> {
    fields(out, columns, cells, None)
}

/// The columns' values by name, then `table` as [`TABLE_KEY_FIELD`] when it's given (a shared
/// topic's key).
fn fields(
    out: &mut Vec<u8>,
    columns: &[&arrow_schema::Field],
    cells: &[Cell<'_>],
    table: Option<&str>,
) -> Result<(), CodecError> {
    if columns.len() != cells.len() {
        return Err(CodecError::Shape(format!(
            "an image of {} values for {} columns",
            cells.len(),
            columns.len()
        )));
    }
    let mut o = Obj::new(out);
    for (f, c) in columns.iter().zip(cells) {
        value(o.key(f.name()), c, f.name())?;
    }
    if let Some(table) = table {
        string(o.key(TABLE_KEY_FIELD), table);
    }
    o.end();
    Ok(())
}

/// A column's value in `JsonConverter`'s form of its Connect type (D-M20b.3): decimals as
/// base64 two's complement, bytes as base64, the micro time types and dates as numbers, a
/// zoned timestamp as ISO text, NaN and the infinities as strings.
fn value(out: &mut Vec<u8>, c: &Cell<'_>, column: &str) -> Result<(), CodecError> {
    let b64 = |out: &mut Vec<u8>, bytes: &[u8]| string(out, &B64.encode(bytes));
    match c {
        Cell::Null => out.extend_from_slice(b"null"),
        Cell::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Cell::Int(i) | Cell::Time(i) | Cell::TimestampNtz(i) => {
            write!(out, "{i}").expect("a Vec takes writes")
        }
        Cell::Date(d) => write!(out, "{d}").expect("a Vec takes writes"),
        Cell::UInt(u) => b64(out, &twos_complement(i128::from(*u))),
        Cell::Decimal { value, .. } => b64(out, &twos_complement(*value)),
        Cell::F32(f) if f.is_finite() => {
            serde_json::to_writer(&mut *out, f).expect("a finite float serializes")
        }
        Cell::F64(f) if f.is_finite() => {
            serde_json::to_writer(&mut *out, f).expect("a finite float serializes")
        }
        Cell::F32(f) => string(out, non_finite(f64::from(*f))),
        Cell::F64(f) => string(out, non_finite(*f)),
        // `io.debezium.data.Json` is the JSON's text.
        Cell::Text(s) | Cell::Json(s) => string(out, s),
        Cell::Bytes(b) => b64(out, b),
        Cell::Uuid(b) => string(out, &uuid_text(b)),
        Cell::TimestampTz(t) => string(out, &zoned_text(*t)),
        Cell::List(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                value(out, item, column)?;
            }
            out.push(b']');
        }
        Cell::Struct(_) => {
            return Err(CodecError::Value {
                column: column.to_string(),
                detail: "a struct value has no Debezium type".into(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, Op as O, PositionRange,
        Row, SnapshotStep, SourcePosition, SourceSeq, TableRef, TableSchema,
    };
    use std::sync::Arc;

    use data_avalanche_pipeline::{Lineage, TableLog};
    use serde_json::{Value, json};

    use super::*;
    use crate::Connector;

    const COMMIT_TS: i64 = 1_798_026_608_138_662;

    pub(crate) fn table(identifier: &[&str]) -> TableSchema {
        let id = ColumnSchema::new("id", V::Int32, "integer");
        let id = if identifier.is_empty() {
            id
        } else {
            id.not_null()
        };
        TableSchema::new(
            TableRef::new("public", "t"),
            vec![
                id,
                ColumnSchema::new("n", V::Int64, "bigint"),
                ColumnSchema::new("s", V::Text, "text"),
                ColumnSchema::new("b", V::Bytes, "bytea"),
            ],
            identifier.iter().map(|s| s.to_string()).collect(),
        )
        .unwrap()
    }

    fn row(id: i32, n: C, s: C, b: C) -> Row {
        Row(vec![
            ("id".into(), C::Int32(id)),
            ("n".into(), n),
            ("s".into(), s),
            ("b".into(), b),
        ])
    }

    pub(crate) fn full(id: i32) -> Row {
        row(id, C::Int64(7), C::Text("x".into()), C::Bytes(vec![1, 2]))
    }

    pub(crate) fn event(op: O, before: Option<Row>, after: Option<Row>) -> CdcEvent {
        CdcEvent {
            op,
            table: TableRef::new("public", "t"),
            before,
            after,
            source_pos: SourcePosition::Pg(Lsn(1000)),
            change_seq: SourceSeq::Pg(Lsn(90)),
            xid: 1,
            commit_ts_micros: COMMIT_TS,
        }
    }

    /// The log of `events` (and a truncate after them, with `truncate`), in one transaction.
    pub(crate) fn log(
        schema: TableSchema,
        events: Vec<CdcEvent>,
        truncate: bool,
    ) -> TableChangeLog {
        let truncate = truncate.then_some(SourceSeq::Pg(Lsn(95)));
        log_from("127.0.0.1/shop", schema, events, truncate)
    }

    /// [`log`] with `source_db` as its `_source_db`, and `truncate` its truncate's `_seq`.
    fn log_from(
        source_db: &str,
        schema: TableSchema,
        events: Vec<CdcEvent>,
        truncate: Option<SourceSeq>,
    ) -> TableChangeLog {
        let mut log = TableLog::new(schema);
        for e in &events {
            log.apply(e).unwrap();
        }
        if let Some(seq) = truncate {
            log.truncate(seq, COMMIT_TS);
        }
        let at = SourcePosition::Pg(Lsn(1000));
        log.commit_txn(&at, &SourcePosition::Pg(Lsn(1001)), true);
        let lineage = Lineage {
            source_db: source_db.into(),
            pipeline: "p1".into(),
        };
        let range = PositionRange {
            start: SourcePosition::Pg(Lsn(1)),
            end: SourcePosition::Pg(Lsn(2000)),
            last_change: SourcePosition::Pg(Lsn(1001)),
        };
        log.flush(&lineage, range, None)
    }

    pub(crate) fn pg() -> DebeziumSource {
        DebeziumSource {
            connector: Connector::Postgresql,
            name: "srv".into(),
            version: "3.8.0.Final".into(),
            server_id: None,
            binlog_base: None,
            topics: None,
        }
    }

    /// A Kafka source's (M21h): its topics `shop.{schema}.{table}`.
    pub(crate) fn kafka() -> DebeziumSource {
        DebeziumSource {
            connector: Connector::Kafka,
            version: "1.5.0".into(),
            topics: Some("shop.{schema}.{table}".into()),
            ..pg()
        }
    }

    /// The message at offset 41 of partition 2.
    const KAFKA_SEQ: SourceSeq = SourceSeq::Kafka {
        partition: 2,
        offset: 41,
    };

    /// One insert of `t` (id 1) read from [`KAFKA_SEQ`] of `shop.public.t`.
    pub(crate) fn kafka_log() -> TableChangeLog {
        kafka_log_from("127.0.0.1/shop")
    }

    /// [`kafka_log`] with `source_db` as its `_source_db`.
    fn kafka_log_from(source_db: &str) -> TableChangeLog {
        let mut e = event(O::Insert, None, Some(full(1)));
        e.change_seq = KAFKA_SEQ;
        log_from(source_db, table(&["id"]), vec![e], None)
    }

    /// A truncate of `t` read from [`KAFKA_SEQ`] of `shop.public.t`.
    pub(crate) fn kafka_truncate() -> TableChangeLog {
        log_from("127.0.0.1/shop", table(&["id"]), vec![], Some(KAFKA_SEQ))
    }

    /// A snapshot job's truncate of `t`, as the pipeline makes it: its `_seq` the last message
    /// committed for any table.
    pub(crate) fn kafka_job_truncate() -> TableChangeLog {
        TableChangeLog {
            snapshot: true,
            step: Some(SnapshotStep::Truncate { job: "j".into() }),
            ..kafka_truncate()
        }
    }

    fn opts(schemas: bool, tombstones: bool) -> DebeziumJson {
        DebeziumJson {
            schemas,
            tombstones,
            table_in_key: false,
            now_micros: 1_000_000_001,
        }
    }

    fn parse(bytes: &Option<Vec<u8>>) -> Option<Value> {
        bytes.as_ref().map(|b| serde_json::from_slice(b).unwrap())
    }

    /// The payloads of the messages' values (`None` for a tombstone).
    fn payloads(messages: &[KafkaMessage]) -> Vec<Option<Value>> {
        messages
            .iter()
            .map(|m| parse(&m.value).map(|v| v["payload"].clone()))
            .collect()
    }

    #[test]
    fn a_keyless_table_has_no_key() {
        let l = log(
            table(&[]),
            vec![
                event(O::Insert, None, Some(full(1))),
                event(O::Update, Some(full(1)), Some(full(2))),
                event(O::Delete, Some(full(2)), None),
            ],
            false,
        );
        let m = debezium_json(&l, &pg(), &opts(true, true)).unwrap();
        assert_eq!(m.len(), 3, "no tombstone without a key");
        assert!(m.iter().all(|m| m.key.is_none()), "{m:?}");
        assert!(m.iter().all(|m| m.value.is_some()));
        let ops: Vec<Value> = payloads(&m)
            .into_iter()
            .map(|p| p.unwrap()["op"].clone())
            .collect();
        assert_eq!(ops, [json!("c"), json!("u"), json!("d")]);
    }

    #[test]
    fn a_shared_topic_s_key_names_the_table_as_debezium_s_router_does() {
        let l = log(
            table(&["id"]),
            vec![
                event(O::Insert, None, Some(full(1))),
                event(O::Delete, Some(full(1)), None),
            ],
            true,
        );
        let mut o = opts(true, true);
        o.table_in_key = true;
        let m = debezium_json(&l, &pg(), &o).unwrap();
        assert_eq!(m.len(), 4, "a create, a delete, its tombstone, a truncate");
        let key = parse(&m[0].key).unwrap();
        assert_eq!(
            key["payload"],
            json!({"id": 1, "__dbz__physicalTableIdentifier": "srv.public.t"})
        );
        let fields = key["schema"]["fields"].as_array().unwrap();
        assert_eq!(
            fields.last().unwrap(),
            &json!({"type": "string", "optional": false, "field": "__dbz__physicalTableIdentifier"}),
            "the router's field: a required string, after the key's columns"
        );
        assert_eq!(
            key["schema"]["name"], "srv.public.t.Key",
            "the table's own name"
        );
        assert_eq!(m[2].key, m[1].key, "the tombstone has the same key");
        assert_eq!(m[2].value, None);
        assert_eq!(m[3].key, None, "a truncate has no key");
        let off = debezium_json(&l, &pg(), &opts(true, true)).unwrap();
        assert_eq!(parse(&off[0].key).unwrap()["payload"], json!({"id": 1}));
    }

    #[test]
    fn a_key_column_named_as_the_router_s_field_is_refused_in_a_shared_topic() {
        const ROUTER: &str = "__dbz__physicalTableIdentifier";
        let schema = TableSchema::new(
            TableRef::new("public", "t"),
            vec![ColumnSchema::new(ROUTER, V::Text, "text").not_null()],
            vec![ROUTER.to_string()],
        )
        .unwrap();
        let row = Row(vec![(ROUTER.into(), C::Text("a".into()))]);
        let l = log(schema, vec![event(O::Insert, None, Some(row))], false);
        let mut o = opts(true, true);
        o.table_in_key = true;
        let e = debezium_json(&l, &pg(), &o).unwrap_err().to_string();
        assert!(e.contains("__dbz__physicalTableIdentifier"), "{e}");
    }

    #[test]
    fn a_truncate_is_op_t() {
        let l = log(
            table(&["id"]),
            vec![event(O::Insert, None, Some(full(1)))],
            true,
        );
        let m = debezium_json(&l, &pg(), &opts(true, true)).unwrap();
        assert_eq!(m.len(), 2);
        assert!(m[0].key.is_some());
        assert_eq!(m[1].key, None, "a truncate has no key");
        let p = payloads(&m)[1].clone().unwrap();
        assert_eq!(p["op"], "t");
        assert_eq!(p["before"], Value::Null);
        assert_eq!(p["after"], Value::Null);
        assert_eq!(p["source"]["table"], "t");
        assert_eq!(p["source"]["snapshot"], "false");
    }

    #[test]
    fn a_snapshot_row_is_op_r_incremental() {
        let l = log(
            table(&["id"]),
            vec![
                event(O::Snapshot, None, Some(full(1))),
                event(O::Insert, None, Some(full(2))),
            ],
            false,
        );
        let m = debezium_json(&l, &pg(), &opts(true, true)).unwrap();
        let p = payloads(&m);
        let (r, c) = (p[0].clone().unwrap(), p[1].clone().unwrap());
        assert_eq!(r["op"], "r");
        assert_eq!(r["source"]["snapshot"], "incremental");
        assert_eq!(r["before"], Value::Null);
        assert_eq!(r["after"]["id"], 1);
        assert_eq!(c["op"], "c");
        assert_eq!(c["source"]["snapshot"], "false");
        assert_eq!(parse(&m[0].key).unwrap()["payload"], json!({"id": 1}));
    }

    #[test]
    fn schemas_off_writes_the_payload_alone() {
        let l = log(
            table(&["id"]),
            vec![event(O::Insert, None, Some(full(1)))],
            false,
        );
        let m = debezium_json(&l, &pg(), &opts(false, true)).unwrap();
        assert_eq!(parse(&m[0].key).unwrap(), json!({"id": 1}));
        let v = parse(&m[0].value).unwrap();
        let keys: Vec<&String> = v.as_object().unwrap().keys().collect();
        let mut expected = [
            "before",
            "after",
            "source",
            "transaction",
            "op",
            "ts_ms",
            "ts_us",
            "ts_ns",
        ];
        expected.sort_unstable();
        assert_eq!(keys, expected, "the envelope itself");
        assert_eq!(v["after"], json!({"id": 1, "n": 7, "s": "x", "b": "AQI="}));
        assert_eq!(
            (&v["ts_ms"], &v["ts_us"], &v["ts_ns"]),
            (
                &json!(1_000_000),
                &json!(1_000_000_001),
                &json!(1_000_000_001_000_i64)
            ),
            "the encode time"
        );
        assert_eq!(v["source"]["ts_us"], COMMIT_TS, "the commit time");
        assert_eq!(v["source"]["ts_ms"], COMMIT_TS / 1000);
        assert_eq!(v["source"]["lsn"], 90, "the change's LSN");
        assert_eq!(v["source"]["db"], "shop");
        assert_eq!(v["source"]["schema"], "public");
        // The order is Debezium's, in the bytes.
        let text = String::from_utf8(m[0].value.clone().unwrap()).unwrap();
        assert!(text.starts_with("{\"before\":null,\"after\":{"), "{text}");
        assert!(
            text.ends_with(
                ",\"transaction\":null,\"op\":\"c\",\"ts_ms\":1000000,\"ts_us\":1000000001,\
                 \"ts_ns\":1000000001000}"
            ),
            "{text}"
        );
    }

    #[test]
    fn tombstones_off_writes_none() {
        let events = || {
            vec![
                event(O::Insert, None, Some(full(1))),
                event(O::Delete, Some(full(1)), None),
            ]
        };
        let on = debezium_json(
            &log(table(&["id"]), events(), false),
            &pg(),
            &opts(true, true),
        );
        let on = on.unwrap();
        assert_eq!(on.len(), 3);
        assert_eq!(on[2].value, None, "a tombstone after the delete");
        assert_eq!(on[2].key, on[1].key, "with the delete's key");
        let off = debezium_json(
            &log(table(&["id"]), events(), false),
            &pg(),
            &opts(true, false),
        );
        let off = off.unwrap();
        assert_eq!(off.len(), 2);
        assert!(off.iter().all(|m| m.value.is_some()));
    }

    #[test]
    fn an_unchanged_column_is_the_placeholder() {
        let l = log(
            table(&["id"]),
            vec![event(
                O::Update,
                None,
                Some(row(1, C::Unchanged, C::Unchanged, C::Unchanged)),
            )],
            false,
        );
        let m = debezium_json(&l, &pg(), &opts(true, true)).unwrap();
        let after = payloads(&m)[0].clone().unwrap()["after"].clone();
        assert_eq!(after["s"], "__debezium_unavailable_value");
        assert_eq!(after["n"], Value::Null);
        assert_eq!(
            after["b"],
            B64.encode("__debezium_unavailable_value"),
            "a binary column gets the placeholder's bytes"
        );
    }

    /// A table with a `NOT NULL` non-key column and lists: `id`, `n int NOT NULL`, `ai int[]
    /// NOT NULL`, `at text[]`, `bi bigint[]`, `d date`, `j jsonb`.
    fn wide() -> TableSchema {
        let list = |e: V| V::Array(Box::new(e));
        TableSchema::new(
            TableRef::new("public", "t"),
            vec![
                ColumnSchema::new("id", V::Int32, "integer").not_null(),
                ColumnSchema::new("n", V::Int32, "integer").not_null(),
                ColumnSchema::new("ai", list(V::Int32), "integer[]").not_null(),
                ColumnSchema::new("at", list(V::Text), "text[]"),
                ColumnSchema::new("bi", list(V::Int64), "bigint[]"),
                ColumnSchema::new("d", V::Date, "date"),
                ColumnSchema::new("j", V::Json, "jsonb"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    fn wide_row(id: i32, rest: [C; 6]) -> Row {
        let names = ["n", "ai", "at", "bi", "d", "j"];
        let mut row = vec![("id".to_string(), C::Int32(id))];
        row.extend(names.iter().map(|n| n.to_string()).zip(rest));
        Row(row)
    }

    fn wide_full(id: i32) -> Row {
        let list = |element_type: V, values: Vec<C>| C::Array {
            element_type,
            values,
        };
        wide_row(
            id,
            [
                C::Int32(7),
                list(V::Int32, vec![C::Int32(1)]),
                list(V::Text, vec![C::Text("x".into())]),
                list(V::Int64, vec![C::Int64(2)]),
                C::Date(1),
                C::Json(json!({"k": 1})),
            ],
        )
    }

    fn key_only(id: i32) -> Row {
        Row(vec![("id".into(), C::Int32(id))])
    }

    /// The `before` image's field schemas of a message's value, by name.
    fn image_schema(value: &Value) -> Value {
        let fields = value["schema"]["fields"][0]["fields"].as_array().unwrap();
        fields
            .iter()
            .map(|f| (f["field"].as_str().unwrap().to_string(), f.clone()))
            .collect::<serde_json::Map<_, _>>()
            .into()
    }

    #[test]
    fn a_not_null_column_under_a_key_only_delete_is_optional_and_null() {
        let mut l = log(
            wide(),
            vec![
                event(O::Insert, None, Some(wide_full(1))),
                event(O::Delete, Some(key_only(1)), None),
            ],
            false,
        );
        // Even an upsert schema that keeps a non-key `NOT NULL` gives an optional field: a
        // key-only before-image holds a null there.
        let fields: Vec<_> = l
            .schema
            .fields()
            .iter()
            .map(|f| match f.name().as_str() {
                "n" => Arc::new(f.as_ref().clone().with_nullable(false)),
                _ => f.clone(),
            })
            .collect();
        l.schema = Arc::new(arrow_schema::Schema::new(fields));
        let m = debezium_json(&l, &pg(), &opts(true, false)).unwrap();
        let delete = parse(&m[1].value).unwrap();
        assert_eq!(delete["payload"]["op"], "d");
        assert_eq!(
            delete["payload"]["before"],
            json!({"id": 1, "n": null, "ai": null, "at": null, "bi": null, "d": null, "j": null})
        );
        let schema = image_schema(&delete);
        assert_eq!(schema["id"]["optional"], false, "the key is required");
        for c in ["n", "ai", "at", "bi", "d", "j"] {
            assert_eq!(schema[c]["optional"], true, "{c} is optional");
        }
    }

    #[test]
    fn an_unchanged_list_is_the_placeholder_as_debezium_writes_it() {
        let unchanged = || std::array::from_fn(|i| if i == 0 { C::Int32(8) } else { C::Unchanged });
        let l = log(
            wide(),
            vec![event(O::Update, None, Some(wide_row(1, unchanged())))],
            false,
        );
        let m = debezium_json(&l, &pg(), &opts(true, true)).unwrap();
        let after = payloads(&m)[0].clone().unwrap()["after"].clone();
        let bytes: Vec<Value> = UNAVAILABLE_BYTES.iter().map(|b| json!(b)).collect();
        assert_eq!(after["n"], 8);
        assert_eq!(
            after["ai"],
            Value::Array(bytes.clone()),
            "the bytes as numbers"
        );
        assert_eq!(after["bi"], Value::Array(bytes));
        assert_eq!(after["at"], json!(["__debezium_unavailable_value"]));
        assert_eq!(after["j"], "__debezium_unavailable_value");
        assert_eq!(after["d"], Value::Null, "no placeholder K7 measured");
    }

    /// A `uuid` or `bytea` array left out of an update, in the form Debezium writes: it was
    /// null, which a consumer reads as the value being gone.
    #[test]
    fn an_unchanged_uuid_bytea_or_date_array_is_the_placeholder() {
        let m = debezium_json(&unchanged_arrays(), &pg(), &opts(false, true)).unwrap();
        let after = &parse(&m[0].value).unwrap()["after"];
        assert_eq!(after["u"], json!(["b68a35a7-17ad-35b3-af2a-ae46edb4545a"]));
        assert_eq!(after["b"], json!([B64.encode(UNAVAILABLE_BYTES)]));
        assert_eq!(after["d"], json!(UNAVAILABLE_BYTES), "days, as for `int[]`");
        assert_eq!(after["f"], Value::Null, "as Debezium writes it");
    }

    /// The same three forms in Avro and in Protobuf, read back with our own decoder.
    #[test]
    fn an_unchanged_uuid_bytea_or_date_array_reads_back_from_avro_and_protobuf() {
        use crate::decode::{
            AvroSchema, Body, ChangeMessage, DecodeOptions, ProtobufSchema, avro_message,
            protobuf_message,
        };
        use crate::{DebeziumAvro, DebeziumProtobuf};
        let after = |m: ChangeMessage| match m.body {
            Body::Change {
                after: Some(row), ..
            } => row,
            other => panic!("{other:?}"),
        };
        let log = unchanged_arrays();
        let opts = DecodeOptions::default();

        let texts = crate::debezium_avro_schemas(&log, &pg(), false).unwrap();
        let value = AvroSchema::parse_with(&texts.value, &[]).unwrap();
        let avro = DebeziumAvro {
            tombstones: true,
            now_micros: 0,
            key_schema_id: 1,
            value_schema_id: 2,
            table_in_key: false,
        };
        let m = crate::debezium_avro(&log, &pg(), &avro).unwrap();
        let bytes = m[0].value.as_deref().unwrap();
        let read = after(avro_message(None, Some((&value, bytes)), &opts).unwrap());
        assert_eq!(read.get("u"), Some(&C::Unchanged), "Avro");
        assert_eq!(read.get("b"), Some(&C::Unchanged), "Avro");
        assert_eq!(read.get("d"), Some(&C::Unchanged), "Avro");
        assert_eq!(read.get("f"), Some(&C::Null), "Avro");

        let texts = crate::debezium_protobuf_schemas(&log, &pg(), false).unwrap();
        let value = ProtobufSchema::parse(&texts.value, &[]).unwrap();
        let protobuf = DebeziumProtobuf {
            tombstones: true,
            now_micros: 0,
            key_schema_id: 1,
            value_schema_id: 2,
            table_in_key: false,
        };
        let m = crate::debezium_protobuf(&log, &pg(), &protobuf).unwrap();
        let bytes = m[0].value.as_deref().unwrap();
        let read = after(protobuf_message(None, Some((&value, bytes)), &opts).unwrap());
        assert_eq!(read.get("u"), Some(&C::Unchanged), "Protobuf");
        assert_eq!(read.get("b"), Some(&C::Unchanged), "Protobuf");
        assert_eq!(read.get("d"), Some(&C::Unchanged), "Protobuf");
        // No presence for a repeated field: the null list reads as an empty one.
        assert!(
            matches!(read.get("f"), Some(C::Array { values, .. }) if values.is_empty()),
            "{read:?}"
        );
    }

    /// An update that left a `uuid[]`, a `bytea[]`, a `date[]` and a `double precision[]` out.
    fn unchanged_arrays() -> TableChangeLog {
        let list = |name: &str, t: V, ty: &str| ColumnSchema::new(name, V::Array(Box::new(t)), ty);
        let schema = TableSchema::new(
            TableRef::new("public", "t"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                list("u", V::Uuid, "uuid[]"),
                list("b", V::Bytes, "bytea[]"),
                list("f", V::Float64, "double precision[]"),
                list("d", V::Date, "date[]"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        let after = Row(vec![
            ("id".into(), C::Int64(1)),
            ("u".into(), C::Unchanged),
            ("b".into(), C::Unchanged),
            ("f".into(), C::Unchanged),
            ("d".into(), C::Unchanged),
        ]);
        log(schema, vec![event(O::Update, None, Some(after))], false)
    }

    const UNAVAILABLE_BYTES: &[u8] = b"__debezium_unavailable_value";

    #[test]
    fn a_key_change_is_a_delete_then_a_create() {
        let events = || {
            vec![event(
                O::Update,
                Some(key_only(1)),
                Some(wide_row(
                    2,
                    std::array::from_fn(|i| if i == 0 { C::Int32(7) } else { C::Unchanged }),
                )),
            )]
        };
        let l = log(wide(), events(), false);
        let on = debezium_json(&l, &pg(), &opts(false, true)).unwrap();
        assert_eq!(on.len(), 3, "a delete, its tombstone, a create");
        let keys: Vec<Option<Value>> = on.iter().map(|m| parse(&m.key)).collect();
        assert_eq!(
            keys,
            [
                Some(json!({"id": 1})),
                Some(json!({"id": 1})),
                Some(json!({"id": 2}))
            ]
        );
        let (d, c) = (parse(&on[0].value).unwrap(), parse(&on[2].value).unwrap());
        assert_eq!(on[1].value, None, "the old key's tombstone");
        assert_eq!(d["op"], "d");
        assert_eq!(d["before"]["id"], 1);
        assert_eq!(d["before"]["n"], Value::Null);
        assert_eq!(d["after"], Value::Null);
        assert_eq!(c["op"], "c");
        assert_eq!(c["before"], Value::Null);
        assert_eq!(c["after"]["id"], 2);
        assert_eq!(c["after"]["j"], "__debezium_unavailable_value");
        assert_eq!(d["source"], c["source"], "one change's source");
        let off = debezium_json(&l, &pg(), &opts(false, false)).unwrap();
        assert_eq!(off.len(), 2);
        assert_eq!(off[0], on[0]);
        assert_eq!(off[1], on[2]);
        // An update that keeps its key stays one `u`.
        let same = event(O::Update, Some(key_only(1)), Some(wide_full(1)));
        let m = debezium_json(&log(wide(), vec![same], false), &pg(), &opts(false, true));
        let m = m.unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(parse(&m[0].value).unwrap()["op"], "u");
    }

    /// `l` with its single batch's `k` masked unchanged (a TOASTed key the source didn't
    /// send) at every row: a log `TableLog` doesn't build (it halts on an unchanged key).
    fn key_masked(mut l: TableChangeLog) -> TableChangeLog {
        let b = &l.events[0];
        let mut fields = b.schema().fields().to_vec();
        fields.push(Arc::new(arrow_schema::Field::new(
            format!("{}k", data_avalanche_core::UNCHANGED_MASK_PREFIX),
            arrow_schema::DataType::Boolean,
            false,
        )));
        let mut columns = b.columns().to_vec();
        columns.push(Arc::new(arrow_array::BooleanArray::from(vec![
            true;
            b.num_rows()
        ])));
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        l.events = vec![arrow_array::RecordBatch::try_new(schema, columns).unwrap()];
        l
    }

    #[test]
    fn a_masked_key_isnt_a_key_change() {
        let text_key = || {
            TableSchema::new(
                TableRef::new("public", "t"),
                vec![
                    ColumnSchema::new("k", V::Text, "text").not_null(),
                    ColumnSchema::new("n", V::Int64, "bigint"),
                ],
                vec!["k".into()],
            )
            .unwrap()
        };
        let r = |n: i64| {
            Row(vec![
                ("k".into(), C::Text("a".into())),
                ("n".into(), C::Int64(n)),
            ])
        };
        // REPLICA IDENTITY FULL: the before-image has the key, so the message's key is its.
        let full = log(
            text_key(),
            vec![event(O::Update, Some(r(1)), Some(r(2)))],
            false,
        );
        let m = debezium_json(&key_masked(full), &pg(), &opts(false, true)).unwrap();
        assert_eq!(m.len(), 1, "no split: {m:?}");
        assert_eq!(parse(&m[0].key).unwrap(), json!({"k": "a"}));
        let v = parse(&m[0].value).unwrap();
        assert_eq!(v["op"], "u");
        assert_eq!(v["after"]["k"], "__debezium_unavailable_value");
        // No before-image: the key isn't known. A message keyed by the placeholder would be
        // another row's, so the log is refused.
        let none = log(text_key(), vec![event(O::Update, None, Some(r(2)))], false);
        let e = debezium_json(&key_masked(none), &pg(), &opts(false, true)).unwrap_err();
        assert!(
            matches!(&e, CodecError::Value { column, .. } if column == "k"),
            "{e}"
        );
    }

    #[test]
    fn a_keyless_update_is_never_split() {
        let l = log(
            table(&[]),
            vec![event(O::Update, Some(full(1)), Some(full(2)))],
            false,
        );
        let m = debezium_json(&l, &pg(), &opts(true, true)).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].key, None);
        let p = payloads(&m)[0].clone().unwrap();
        assert_eq!(p["op"], "u");
        assert_eq!(
            (&p["before"]["id"], &p["after"]["id"]),
            (&json!(1), &json!(2))
        );
    }

    #[test]
    fn a_mysql_source_needs_its_facts_and_a_binlog_log() {
        let mysql = DebeziumSource {
            connector: Connector::Mysql,
            server_id: Some(1),
            binlog_base: Some("mysql-bin".into()),
            ..pg()
        };
        let source_error = |l: &TableChangeLog, s: &DebeziumSource| {
            matches!(
                debezium_json(l, s, &opts(true, true)),
                Err(CodecError::Source(_))
            )
        };
        let pg_log = log(
            table(&["id"]),
            vec![event(O::Insert, None, Some(full(1)))],
            false,
        );
        assert!(source_error(&pg_log, &mysql), "a PostgreSQL log");
        let mut e = event(O::Insert, None, Some(full(1)));
        e.change_seq = SourceSeq::Binlog {
            file_index: 7,
            end_log_pos: 154,
            index: 2,
        };
        let binlog_log = log(table(&["id"]), vec![e], false);
        let no_id = DebeziumSource {
            server_id: None,
            ..mysql.clone()
        };
        assert!(source_error(&binlog_log, &no_id), "no server_id");
        assert!(
            source_error(&binlog_log, &pg()),
            "a binlog log, a PostgreSQL source"
        );
        let m = debezium_json(&binlog_log, &mysql, &opts(false, true)).unwrap();
        let source = parse(&m[0].value).unwrap()["source"].clone();
        assert_eq!(source["file"], "mysql-bin.000007");
        assert_eq!((&source["pos"], &source["row"]), (&json!(154), &json!(2)));
        assert_eq!(source["server_id"], 1);
        assert_eq!(source["db"], "public", "MySQL's db is the table's database");
        assert_eq!(source["gtid"], Value::Null, "a PostgreSQL txn isn't a GTID");
    }

    #[test]
    fn a_kafka_source_names_the_message_each_event_was_read_from() {
        let m = debezium_json(&kafka_log(), &kafka(), &opts(true, true)).unwrap();
        let value = parse(&m[0].value).unwrap();
        assert_eq!(
            value["payload"]["source"],
            json!({
                "version": "1.5.0", "connector": "kafka", "name": "srv",
                "ts_ms": COMMIT_TS.div_euclid(1000), "snapshot": "false", "db": "shop",
                "sequence": null, "ts_us": COMMIT_TS, "ts_ns": COMMIT_TS * 1000,
                "schema": "public", "table": "t", "topic": "shop.public.t",
                "partition": 2, "offset": 41
            })
        );
        // A source without a prefix: its `_source_db` is `broker/`.
        let m = debezium_json(&kafka_log_from("127.0.0.1/"), &kafka(), &opts(false, true)).unwrap();
        assert_eq!(parse(&m[0].value).unwrap()["source"]["db"], "");
        let source = value["schema"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["field"] == "source")
            .unwrap();
        assert_eq!(source["name"], "io.data_avalanche.connector.kafka.Source");
        let tail: Vec<(&str, &str, bool)> = source["fields"].as_array().unwrap()[9..]
            .iter()
            .map(|f| {
                (
                    f["field"].as_str().unwrap(),
                    f["type"].as_str().unwrap(),
                    f["optional"].as_bool().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            tail,
            [
                ("schema", "string", false),
                ("table", "string", false),
                ("topic", "string", false),
                ("partition", "int32", true),
                ("offset", "int64", true),
            ]
        );

        let source_error = |l: &TableChangeLog, s: &DebeziumSource| {
            matches!(
                debezium_json(l, s, &opts(true, true)),
                Err(CodecError::Source(_))
            )
        };
        let pg_log = log(
            table(&["id"]),
            vec![event(O::Insert, None, Some(full(1)))],
            false,
        );
        assert!(source_error(&pg_log, &kafka()), "a PostgreSQL log");
        assert!(
            source_error(&kafka_log(), &pg()),
            "a Kafka log, a PostgreSQL source"
        );
        let no_topics = DebeziumSource {
            topics: None,
            ..kafka()
        };
        assert!(source_error(&kafka_log(), &no_topics), "no topics");
    }

    #[test]
    fn a_job_s_truncate_names_no_message_and_a_read_one_its_own() {
        for (log, partition, offset) in [
            (kafka_job_truncate(), Value::Null, Value::Null),
            (kafka_truncate(), json!(2), json!(41)),
        ] {
            log.validate().unwrap();
            let m = debezium_json(&log, &kafka(), &opts(false, true)).unwrap();
            assert_eq!(m.len(), 1);
            let value = parse(&m[0].value).unwrap();
            assert_eq!(value["op"], "t");
            assert_eq!(
                value["source"],
                json!({
                    "version": "1.5.0", "connector": "kafka", "name": "srv",
                    "ts_ms": COMMIT_TS.div_euclid(1000), "snapshot": "false", "db": "shop",
                    "sequence": null, "ts_us": COMMIT_TS, "ts_ns": COMMIT_TS * 1000,
                    "schema": "public", "table": "t", "topic": "shop.public.t",
                    "partition": partition, "offset": offset
                })
            );
        }
        // A snapshot job's rows are the topic's messages, read again: each names its own.
        let chunk = TableChangeLog {
            snapshot: true,
            step: Some(SnapshotStep::Chunk {
                run: "r".into(),
                rows_before: 0,
                cursor: "{}".into(),
            }),
            ..kafka_log()
        };
        let m = debezium_json(&chunk, &kafka(), &opts(false, true)).unwrap();
        let source = &parse(&m[0].value).unwrap()["source"];
        assert_eq!(
            (&source["partition"], &source["offset"]),
            (&json!(2), &json!(41))
        );
    }
}
