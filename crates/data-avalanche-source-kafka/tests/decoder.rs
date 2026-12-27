//! Debezium's golden messages (probes K7 and K12) through `KafkaDecoder`, their schemas
//! registered in test-infra's registry (`DATA_AVALANCHE_IT`, 58081) under a run's own subjects,
//! and the messages re-framed with the ids the registry gave.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_codec::decode::DecodeOptions;
use data_avalanche_core::{HaltReason, Op, TableRef};
use data_avalanche_kafka::{RegistryConfig, RegistryError, SchemaRegistry, SchemaType};
use data_avalanche_source_kafka::{
    DecodeFailure, Decoded, Decoder, DecoderConfig, Encoding, KafkaDecoder, Newest, RawMessage,
};
use data_avalanche_testkit::require_it;
use serde_json::Value;

const REGISTRY: &str = "http://localhost:58081";

/// An id no registry of the tests holds (the registry's ids are positive `int32`s, given in
/// order).
const UNKNOWN_ID: u32 = 2_147_483_000;

fn golden(dir: &str, server: &str, file: &str) -> String {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../data-avalanche-codec/tests/golden")
        .join(dir)
        .join(server)
        .join(file);
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
}

/// `bytes` framed with schema id `id` in place of the golden file's.
fn reframe(bytes: &[u8], id: u32) -> Vec<u8> {
    let mut out = vec![0u8];
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(&bytes[5..]);
    out
}

type Line = (Option<Vec<u8>>, Option<Vec<u8>>);

fn raw<'a>(topic: &'a str, (k, v): &'a Line, offset: u64) -> RawMessage<'a> {
    RawMessage {
        topic,
        partition: 0,
        offset,
        timestamp_ms: Some(0),
        key: k.as_deref(),
        value: v.as_deref(),
    }
}

/// pg's schemas (`schemas` in `dir`: K7's or K12's) registered under a topic named by `kind` and
/// the time, its messages (`messages`) re-framed: the schema at start from the registry alone and
/// from a message, each message decoded, and an id the registry doesn't hold.
async fn through_the_registry(
    kind: SchemaType,
    encoding: fn(RegistryConfig) -> Encoding,
    dir: &str,
    schemas: &str,
    messages: &str,
) {
    let run = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let topic = format!("m21c{kind:?}{run}.pg").to_lowercase();
    let schemas: Value = serde_json::from_str(&golden(dir, "pg", schemas)).unwrap();
    let reg = SchemaRegistry::new(&RegistryConfig::new(REGISTRY)).unwrap();
    let mut ids = vec![];
    for side in ["key", "value"] {
        let text = schemas[side]["schema"].as_str().unwrap();
        ids.push(
            reg.register(&format!("{topic}-{side}"), kind, text)
                .await
                .unwrap(),
        );
    }
    let (kid, vid) = (ids[0], ids[1]);
    let decoder = KafkaDecoder::new(DecoderConfig {
        encoding: encoding(RegistryConfig::new(REGISTRY)),
        options: DecodeOptions::default(),
        primary_key: Default::default(),
        column_types: Default::default(),
        keyless: false,
    })
    .unwrap();
    let table = TableRef::new("k7_pg", "types");
    let lines: Vec<Line> = golden(dir, "pg", messages)
        .lines()
        .map(|l| {
            let m: Value = serde_json::from_str(l).unwrap();
            let b = |v: &Value, id| v.as_str().map(|t| reframe(&B64.decode(t).unwrap(), id));
            (b(&m["key"], kid), b(&m["value"], vid))
        })
        .collect();
    // The schema at start: from the registry alone, and from the newest message.
    let from_registry = decoder
        .schema(&table, &topic, Newest::default())
        .await
        .unwrap()
        .unwrap();
    let from_message = decoder
        .schema(
            &table,
            &topic,
            Newest {
                value: Some(raw(&topic, &lines[0], 0)),
                keyed: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(from_registry, from_message);
    assert_eq!(from_registry.columns().len(), 17);
    assert_eq!(from_registry.identifier(), ["id"]);
    let mut ops = vec![];
    for (i, l) in lines.iter().enumerate() {
        let r = decoder
            .decode(&from_registry, &raw(&topic, l, i as u64))
            .await
            .unwrap_or_else(|e| panic!("{i}: {e:?}"));
        ops.push(match &r.decoded {
            Decoded::Change { op, .. } => format!("{op:?}"),
            Decoded::Truncate { .. } => "Truncate".into(),
            Decoded::Skip => "Skip".into(),
        });
        if let Decoded::Change { op: Op::Insert, .. } = &r.decoded {
            assert_eq!(
                r.columns.as_deref(),
                Some(from_registry.columns()),
                "message {i}"
            );
        }
    }
    assert_eq!(ops, ["Insert", "Insert", "Update", "Delete", "Skip"]);
    // A schema id the registry doesn't hold halts the table.
    let bad = (
        None,
        Some(reframe(lines[0].1.as_ref().unwrap(), UNKNOWN_ID)),
    );
    let no_schema = RegistryError::NoSchema { id: UNKNOWN_ID }.to_string();
    match decoder.decode(&from_registry, &raw(&topic, &bad, 0)).await {
        Err(DecodeFailure::Halt(HaltReason::NotReplicable { reason })) => {
            assert!(reason.starts_with("the schema registry"), "{reason}");
            assert_eq!(reason, no_schema);
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn avro_through_the_registry() {
    require_it!();
    through_the_registry(
        SchemaType::Avro,
        Encoding::Avro,
        "debezium",
        "avro-schemas.json",
        "avro.jsonl",
    )
    .await;
}

/// K12 pg's Protobuf schemas and messages, as Avro's: the value schema names
/// `confluent.field_meta` without importing it, and imports Confluent's `decimal.proto`, which
/// the registry holds as a built-in.
#[tokio::test]
async fn protobuf_through_the_registry() {
    require_it!();
    through_the_registry(
        SchemaType::Protobuf,
        Encoding::Protobuf,
        "debezium-protobuf",
        "protobuf-schemas.json",
        "protobuf.jsonl",
    )
    .await;
}
