//! The golden captures' change logs (probes K7 and K12): `log.arrow` and `log.json` of a capture
//! directory as the `TableChangeLog` our source recorded, and the `source` facts beside it.

use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_core::{
    BEFORE_IMAGE_COLUMN, LINEAGE_COLUMNS, LogTxn, PositionRange, SourcePosition, TableChangeLog,
    TableRef, log_schema,
};
use serde_json::Value;

/// A Kafka message's key and value as bytes; `None` is a null (a tombstone's value).
pub type RawMessage = (Option<Vec<u8>>, Option<Vec<u8>>);

/// Debezium's facts the log doesn't carry, as the capture recorded them (`log.json`'s `source`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoldenSource {
    pub connector: String,
    pub name: String,
    pub server_id: Option<u64>,
    pub binlog_base: Option<String>,
}

pub fn text(v: &Value) -> Option<String> {
    v.as_str().map(str::to_string)
}

/// A two's complement big-endian integer, base64 (Connect's `Decimal`, Debezium's
/// `VariableScaleDecimal` value).
pub fn unscaled(b64: &Value) -> i128 {
    let bytes = B64
        .decode(b64.as_str().expect("base64 text"))
        .expect("base64");
    assert!(!bytes.is_empty() && bytes.len() <= 16, "fits an i128");
    let fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0 };
    let mut be = [fill; 16];
    be[16 - bytes.len()..].copy_from_slice(&bytes);
    i128::from_be_bytes(be)
}

fn position(v: &Value) -> SourcePosition {
    SourcePosition::parse_tagged(v.as_str().expect("a tagged position")).expect("a position")
}

/// The upsert schema the log was built with, rebuilt from its events' schema: the source columns
/// (each nullable unless `required` names it) and the lineage columns.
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

/// The change log of capture directory `dir`, and its `source` facts.
pub fn change_log(dir: &Path) -> (TableChangeLog, GoldenSource) {
    let meta: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("log.json")).expect("log.json"))
            .expect("log.json");
    let file = std::fs::File::open(dir.join("log.arrow")).expect("log.arrow");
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
    (log, source)
}
