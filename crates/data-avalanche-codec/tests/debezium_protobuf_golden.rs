//! Probe K12's golden files (`tests/golden/debezium-protobuf/{pg,pg-keyed,mysql}`, captured by
//! `prototypes/stream-capability/tests/probe_k12.rs`): Debezium 3.8's messages through Confluent's
//! `ProtobufConverter` 8.4.1 (`optional.for.nullables=true`), and our own source's change log,
//! recorded on the same changes. The `debezium` envelope in Protobuf against them (M20e Task 2):
//! the `.proto` texts as the registry holds them, and each message decoded, field by field.

mod support;

use std::path::PathBuf;

use arrow_array::types::{Decimal128Type, DecimalType};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_codec::{
    Connector, DebeziumProtobuf, DebeziumSource, KafkaMessage, debezium_protobuf,
    debezium_protobuf_schemas,
};
use data_avalanche_core::TableChangeLog;
use prost_reflect::{DynamicMessage, MessageDescriptor, SerializeOptions};
use protox::file::{File, FileResolver};
use serde_json::Value;
use support::{RawMessage, change_log, text, unscaled};

const SERVERS: [&str; 3] = ["pg", "pg-keyed", "mysql"];

/// One table's capture.
struct Golden {
    log: TableChangeLog,
    source: DebeziumSource,
    /// The registry's key and value `.proto` texts (`None`: no key subject).
    schemas: (Option<String>, String),
    /// Debezium's messages, framed (`0x00`, the schema id, the message indexes, the message).
    messages: Vec<RawMessage>,
}

fn golden(server: &str) -> Golden {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden/debezium-protobuf")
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
        topics: None,
    };
    let schemas: Value = serde_json::from_str(&read("protobuf-schemas.json")).expect("JSON");
    let bytes = |v: &Value| text(v).map(|b| B64.decode(b).expect("base64"));
    let messages = read("protobuf.jsonl")
        .lines()
        .map(|l| {
            let m: Value = serde_json::from_str(l).expect("a line of JSON");
            (bytes(&m["key"]), bytes(&m["value"]))
        })
        .collect();
    Golden {
        log,
        source,
        schemas: (
            text(&schemas["key"]["schema"]),
            text(&schemas["value"]["schema"]).expect("a value schema"),
        ),
        messages,
    }
}

fn ours(g: &Golden) -> Vec<KafkaMessage> {
    let options = DebeziumProtobuf {
        tombstones: true,
        now_micros: 1_798_000_000_000_000,
        key_schema_id: 7,
        value_schema_id: 8,
        table_in_key: false,
    };
    debezium_protobuf(&g.log, &g.source, &options).expect("the Protobuf envelope")
}

/// A difference of D-M20b.3 (or K12) on one column: the `.proto` text of Debezium's field and of
/// ours (the same text where only the values differ), and how the two values carry one datum.
struct Divergence {
    field: &'static str,
    theirs: &'static str,
    ours: &'static str,
    same: fn(&Value, &Value) -> bool,
}

/// PostgreSQL: the unconstrained `numeric` (D-M20b.3 3) and `jsonb`'s text (4).
fn pg_divergences() -> Vec<Divergence> {
    vec![
        Divergence {
            field: "c_numeric_any",
            theirs: "    optional VariableScaleDecimal c_numeric_any = 5;\n",
            ours: "    optional string c_numeric_any = 5;\n",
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
        Divergence {
            field: "c_jsonb",
            theirs: "",
            ours: "",
            same: same_json,
        },
    ]
}

/// `k12_pg.keyed`: its `NOT NULL` `n` (ours optional, the log keeps `NOT NULL` only for the
/// identifier; in proto3 Debezium's fallback 0 and our null are both absent), and `jsonb`.
fn keyed_divergences() -> Vec<Divergence> {
    vec![
        Divergence {
            field: "n",
            theirs: "    int32 n = 4;\n",
            ours: "    optional int32 n = 4;\n",
            same: |theirs, ours| theirs == ours,
        },
        Divergence {
            field: "j",
            theirs: "",
            ours: "",
            same: |theirs, ours| theirs == ours || same_json(theirs, ours),
        },
    ]
}

/// MySQL (D-M20b.3 1 and 5, and the `set` our log doesn't mark).
fn mysql_divergences() -> Vec<Divergence> {
    vec![
        Divergence {
            field: "c_tinyint",
            // The anchor runs on into the next field: the meta block alone isn't unique.
            theirs: "          value: \"int8\"\n        }\n      ]\n    }];\n    optional int32 c_bool",
            ours: "          value: \"int16\"\n        }\n      ]\n    }];\n    optional int32 c_bool",
            same: |theirs, ours| theirs == ours && theirs.as_i64() == Some(-128),
        },
        Divergence {
            field: "c_bool",
            theirs: "    optional int32 c_bool = 3 [(confluent.field_meta) = {\n      params: [\n        \
                {\n          key: \"connect.type\",\n          value: \"int8\"\n        }\n      ]\n    }];\n",
            ours: "    optional bool c_bool = 3;\n",
            same: |theirs, ours| theirs.as_i64() == ours.as_bool().map(i64::from),
        },
        Divergence {
            field: "c_ubigint",
            theirs: "    optional int64 c_ubigint = 4;\n",
            ours: "    optional confluent.type.Decimal c_ubigint = 4 [(confluent.field_meta) = {\n      \
                params: [\n        {\n          value: \"20\",\n          key: \"precision\"\n        },\n        \
                {\n          value: \"0\",\n          key: \"scale\"\n        }\n      ]\n    }];\n",
            same: |theirs, ours| {
                let theirs = theirs.as_i64().expect("an int64") as u64;
                theirs == u64::MAX
                    && unscaled(&ours["value"]) == i128::from(theirs)
                    && ours["precision"] == 20
                    && ours.get("scale").is_none()
            },
        },
        Divergence {
            field: "c_set",
            theirs: "    optional string c_set = 16;\n",
            ours: "    repeated string c_set = 16;\n",
            same: |theirs, ours| {
                let ours: Vec<&str> = ours
                    .as_array()
                    .expect("a list")
                    .iter()
                    .map(|v| v.as_str().expect("text"))
                    .collect();
                theirs.as_str() == Some(ours.join(",").as_str())
            },
        },
    ]
}

/// Two JSON texts, PostgreSQL's spaced and our compact one, of the same document.
fn same_json(theirs: &Value, ours: &Value) -> bool {
    let parse = |v: &Value| -> Option<Value> { serde_json::from_str(v.as_str()?).ok() };
    theirs != ours && parse(theirs).is_some() && parse(theirs) == parse(ours)
}

/// The Value schema Debezium registered with each divergence's text swapped for ours.
fn theirs_as_ours(theirs: &str, divergences: &[Divergence], server: &str) -> String {
    let mut text = theirs.to_string();
    for d in divergences.iter().filter(|d| !d.theirs.is_empty()) {
        assert_eq!(text.matches(d.theirs).count(), 1, "{server}: {}", d.field);
        text = text.replace(d.theirs, d.ours);
    }
    // VariableScaleDecimal: Debezium's nested message, which our text doesn't declare.
    text.replace(
        "  \n    message VariableScaleDecimal {\n      int32 scale = 1;\n      bytes value = 2;\n    }\n",
        "",
    )
}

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

/// A `.proto` text as `m.proto`, with Confluent's `decimal.proto` beside it.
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

/// Message `name` (`Key` or `Envelope`) of `.proto` `text`, compiled.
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

/// A framed message (schema id `id`) decoded as JSON: field names as declared, 64-bit integers
/// as numbers, defaults absent.
fn decoded(framed: &[u8], id: Option<u32>, d: &MessageDescriptor) -> Value {
    assert_eq!(framed[0], 0, "the magic byte");
    if let Some(id) = id {
        assert_eq!(framed[1..5], id.to_be_bytes(), "the schema id");
    }
    assert_eq!(framed[5], 0, "the message indexes [0]");
    let m = DynamicMessage::decode(d.clone(), &framed[6..]).expect("a message");
    let options = SerializeOptions::new()
        .use_proto_field_name(true)
        .stringify_64_bit_integers(false);
    m.serialize_with_options(serde_json::value::Serializer, &options)
        .expect("JSON")
}

/// D-M20b.9's normalization: the fields that vary per run, or that the log can't reproduce,
/// removed from both sides.
fn normalize(v: &mut Value) {
    let envelope = v.as_object_mut().expect("an Envelope");
    for k in ["ts_ms", "ts_us", "ts_ns"] {
        envelope.remove(k);
    }
    if let Some(Value::Object(source)) = envelope.get_mut("source") {
        for k in [
            "version", "sequence", "txId", "xmin", "thread", "query", "pos",
        ] {
            source.remove(k);
        }
    }
}

#[test]
fn the_captures_are_whole() {
    for server in SERVERS {
        let g = golden(server);
        let ours = ours(&g);
        assert_eq!(ours.len(), g.messages.len(), "{server}: the message count");
        for (i, (o, (_, t))) in ours.iter().zip(&g.messages).enumerate() {
            assert_eq!(o.value.is_none(), t.is_none(), "{server} #{i}: a tombstone");
        }
    }
}

#[test]
fn the_key_schemas_are_debeziums() {
    for server in SERVERS {
        let g = golden(server);
        let ours = debezium_protobuf_schemas(&g.log, &g.source, false).expect("the schemas");
        assert_eq!(ours.key, g.schemas.0, "{server}: the Key text");
    }
}

#[test]
fn the_value_schemas_are_debeziums_but_for_the_divergences() {
    for (server, divergences) in [
        ("pg", pg_divergences()),
        ("pg-keyed", keyed_divergences()),
        ("mysql", mysql_divergences()),
    ] {
        let g = golden(server);
        let ours = debezium_protobuf_schemas(&g.log, &g.source, false).expect("the schemas");
        assert_eq!(
            ours.value,
            theirs_as_ours(&g.schemas.1, &divergences, server),
            "{server}: the Envelope text"
        );
    }
}

/// Each message decoded on both sides, the divergences asserted field by field, then the rest
/// equal: the before and after images, the source block, `op`, the keys.
fn messages_match(server: &str, divergences: &[Divergence]) {
    let g = golden(server);
    let schemas = debezium_protobuf_schemas(&g.log, &g.source, false).expect("the schemas");
    let theirs_value = descriptor(&g.schemas.1, "Envelope");
    let ours_value = descriptor(&schemas.value, "Envelope");
    let key = |text: &Option<String>| text.as_deref().map(|t| descriptor(t, "Key"));
    let (theirs_key, ours_key) = (key(&g.schemas.0), key(&schemas.key));
    let mut seen = std::collections::BTreeSet::new();
    for (i, (o, (tk, tv))) in ours(&g).iter().zip(&g.messages).enumerate() {
        match (&o.key, tk, &theirs_key, &ours_key) {
            (Some(ok), Some(tk), Some(td), Some(od)) => {
                assert_eq!(
                    decoded(ok, Some(7), od),
                    decoded(tk, None, td),
                    "{server} #{i}: the key"
                );
                // A key carries no per-run field: its bytes (field order, packing, skipped
                // defaults) are Debezium's own, past the 6 bytes of framing.
                assert_eq!(ok[6..], tk[6..], "{server} #{i}: the key's bytes");
            }
            (None, None, _, _) => {}
            other => panic!("{server} #{i}: keys {:?}", other.0.is_some()),
        }
        let (Some(ov), Some(tv)) = (&o.value, tv) else {
            continue;
        };
        let (mut ours, mut theirs) = (
            decoded(ov, Some(8), &ours_value),
            decoded(tv, None, &theirs_value),
        );
        normalize(&mut ours);
        normalize(&mut theirs);
        for image in ["before", "after"] {
            for d in divergences {
                let take = |v: &mut Value| {
                    v.get_mut(image)
                        .and_then(Value::as_object_mut)
                        .and_then(|m| m.remove(d.field))
                };
                match (take(&mut theirs), take(&mut ours)) {
                    (Some(t), Some(o)) => {
                        assert!(
                            (d.same)(&t, &o),
                            "{server} #{i} {image}.{}: {t} / {o}",
                            d.field
                        );
                        seen.insert(d.field);
                    }
                    (None, None) => {}
                    (t, o) => panic!("{server} #{i} {image}.{}: {t:?} / {o:?}", d.field),
                }
            }
        }
        assert_eq!(ours, theirs, "{server} #{i}: the Envelope");
    }
    let all: std::collections::BTreeSet<_> = divergences.iter().map(|d| d.field).collect();
    assert_eq!(seen, all, "{server}: every divergence met a value");
}

#[test]
fn postgresql_messages_are_debeziums_but_for_the_divergences() {
    messages_match("pg", &pg_divergences());
    messages_match("pg-keyed", &keyed_divergences());
}

#[test]
fn mysql_messages_are_debeziums_but_for_the_divergences() {
    messages_match("mysql", &mysql_divergences());
}
