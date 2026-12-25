//! The Protobuf encoding against the test broker and test-infra's schema registry
//! (`DATA_AVALANCHE_IT`): the `.proto` files registered as `PROTOBUF` under each subject
//! strategy, the messages framed with their ids and the message index, an added column a new
//! version, and a table's encoding kept.

use prost_reflect::{DynamicMessage, MessageDescriptor};
use protox::file::{File, FileResolver};

use super::avro::{REGISTRY, Raw, get, id_of, raw};
use super::*;
use crate::{MessageEncoding, RegistryConfig, SubjectStrategy};

pub(super) fn protobuf_config(prefix: &str, registry: RegistryConfig) -> KafkaSinkConfig {
    let mut c = config(prefix);
    c.encoding = MessageEncoding::Protobuf(registry);
    c
}

/// A `.proto` text as `m.proto` (these tables need no import).
struct Text(String);

impl FileResolver for Text {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        match name {
            "m.proto" => File::from_source(name, &self.0),
            _ => Err(protox::Error::file_not_found(name)),
        }
    }
}

/// The id of `subject`'s latest version.
async fn latest(subject: &str) -> u32 {
    let v = get(&format!("/subjects/{subject}/versions/latest")).await;
    u32::try_from(v["id"].as_u64().unwrap_or_else(|| panic!("{subject}: {v}"))).unwrap()
}

/// The registry's schema `id`: its type, and its message `name` compiled.
async fn registered(id: u32, name: &str) -> MessageDescriptor {
    let s = get(&format!("/schemas/ids/{id}")).await;
    assert_eq!(s["schemaType"], "PROTOBUF", "{s}");
    let text = s["schema"].as_str().unwrap();
    let mut c = protox::Compiler::with_file_resolver(Text(text.into()));
    c.open_file("m.proto")
        .unwrap_or_else(|e| panic!("{e}: {text}"));
    let package = text
        .lines()
        .find_map(|l| l.strip_prefix("package "))
        .and_then(|p| p.strip_suffix(';'))
        .unwrap();
    c.descriptor_pool()
        .get_message_by_name(&format!("{package}.{name}"))
        .unwrap()
}

/// A framed message decoded with the registry's schema of its id.
pub(super) async fn decoded(framed: &[u8], name: &str) -> DynamicMessage {
    assert_eq!(framed[5], 0, "the message indexes [0]");
    let d = registered(id_of(framed), name).await;
    DynamicMessage::decode(d, &framed[6..]).unwrap()
}

async fn protobuf_ops(got: &[Raw]) -> Vec<String> {
    let mut ops = vec![];
    for v in got.iter().filter_map(|(_, v)| v.as_deref()) {
        let m = decoded(v, "Envelope").await;
        ops.push(
            m.get_field_by_name("op")
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    ops
}

#[tokio::test]
async fn a_protobuf_table_s_messages_carry_the_ids_of_its_registered_schemas() {
    require_it!();
    let prefix = unique("proto");
    let topic = format!("{prefix}.public.items");
    let s = bound(protobuf_config(&prefix, RegistryConfig::new(REGISTRY)));
    s.ensure_table(&spec(true)).await.unwrap();
    let l = log(&[(10, &[(INS, 1, "a"), (UPD, 1, "c")]), (20, &[(DEL, 1, "")])]);
    append(&s, l, 1).await.unwrap();
    let got = raw(&topic);
    assert_eq!(got.len(), 4, "c, u, d and the delete's tombstone");
    assert!(got[3].1.is_none(), "the tombstone");
    let key_id = latest(&format!("{topic}-key")).await;
    let value_id = latest(&format!("{topic}-value")).await;
    assert!(
        got.iter()
            .all(|(k, _)| id_of(k.as_deref().unwrap()) == key_id)
    );
    assert!(
        got[..3]
            .iter()
            .all(|(_, v)| id_of(v.as_deref().unwrap()) == value_id)
    );
    let key = decoded(got[0].0.as_deref().unwrap(), "Key").await;
    assert_eq!(key.get_field_by_name("id").unwrap().as_i64(), Some(1));
    let after = decoded(got[1].1.as_deref().unwrap(), "Envelope").await;
    let after = after.get_field_by_name("after").unwrap();
    let doc = after
        .as_message()
        .unwrap()
        .get_field_by_name("doc")
        .unwrap();
    assert_eq!(doc.as_str(), Some("c"));
    assert_eq!(protobuf_ops(&got).await, ["c", "u", "d"]);
    // A column added: a new optional field, a new version of the value's subject (BACKWARD
    // takes it); the key's stays.
    let add = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
            "note",
            V::Text,
            "text",
        ))],
    };
    assert_eq!(
        s.evolve(&items(), &add, 1).await.unwrap(),
        EvolveOutcome::Applied
    );
    let l = log_of(schema_with_note(), &[(30, &[(INS, 2, "b")])]);
    append(&s, l, 1).await.unwrap();
    let got = raw(&topic);
    let new_value_id = latest(&format!("{topic}-value")).await;
    assert_ne!(new_value_id, value_id);
    assert_eq!(id_of(got[4].0.as_deref().unwrap()), key_id);
    assert_eq!(id_of(got[4].1.as_deref().unwrap()), new_value_id);
    assert_eq!(protobuf_ops(&got).await, ["c", "u", "d", "c"]);
}

#[tokio::test]
async fn protobuf_tables_sharing_a_topic_register_under_their_messages_names() {
    require_it!();
    let prefix = unique("protoshared");
    let mut registry = RegistryConfig::new(REGISTRY);
    registry.subject_strategy = SubjectStrategy::Record;
    let mut c = protobuf_config(&prefix, registry);
    // The sink's own template (`{prefix}` is filled by the sink), not a `format!`.
    c.topic = "{prefix}.all".into();
    let s = bound(c);
    let other = TableRef::new("public", "other");
    s.ensure_table(&spec(true)).await.unwrap();
    s.ensure_table(&TableSpec::new(&schema_of(other.clone(), false, true), vec![]).unwrap())
        .await
        .unwrap();
    append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    let l = log_of(schema_of(other, false, true), &[(20, &[(INS, 1, "b")])]);
    append(&s, l, 1).await.unwrap();
    let got = raw(&format!("{prefix}.all"));
    assert_eq!(got.len(), 2);
    for (i, table) in ["items", "other"].into_iter().enumerate() {
        let record = format!("{prefix}.public.{table}");
        let key_id = latest(&format!("{record}.Key")).await;
        let value_id = latest(&format!("{record}.Envelope")).await;
        assert_eq!(id_of(got[i].0.as_deref().unwrap()), key_id, "{table}");
        assert_eq!(id_of(got[i].1.as_deref().unwrap()), value_id, "{table}");
        let key = decoded(got[i].0.as_deref().unwrap(), "Key").await;
        let named = key
            .get_field_by_name(data_avalanche_codec::TABLE_KEY_FIELD)
            .unwrap();
        assert_eq!(named.as_str(), Some(record.as_str()), "{table}");
    }
}

#[tokio::test]
async fn an_avro_table_doesn_t_turn_protobuf() {
    require_it!();
    let prefix = unique("protoswitch");
    bound(super::avro::avro_config(
        &prefix,
        RegistryConfig::new(REGISTRY),
    ))
    .ensure_table(&spec(true))
    .await
    .unwrap();
    let protobuf = bound(protobuf_config(&prefix, RegistryConfig::new(REGISTRY)));
    let e = protobuf.ensure_table(&spec(true)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("are avro") && reason.contains("encoding doesn't change")),
        "{e}"
    );
}

#[tokio::test]
async fn a_renumbered_field_of_another_type_halts_the_table_and_writes_nothing() {
    require_it!();
    let prefix = unique("protorefused");
    let topic = format!("{prefix}.public.items");
    // An earlier version whose field 2 is an int64, where ours is `doc`, a string: the shape a
    // dropped column leaves when the field after it has another type (fields are numbered by
    // position, as the converter numbers them).
    let earlier = format!(
        "syntax = \"proto3\";\npackage {topic};\n\nmessage Envelope {{\n  optional Value before = 1;\n  \
         optional Value after = 2;\n\n  message Value {{\n    int64 id = 1;\n    optional int64 n = 2;\n  }}\n}}\n"
    );
    let body = serde_json::json!({ "schemaType": "PROTOBUF", "schema": earlier });
    let r = reqwest::Client::new()
        .post(format!("{REGISTRY}/subjects/{topic}-value/versions"))
        .header("content-type", "application/vnd.schemaregistry.v1+json")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "{}", r.text().await.unwrap());
    let s = bound(protobuf_config(&prefix, RegistryConfig::new(REGISTRY)));
    s.ensure_table(&spec(true)).await.unwrap();
    let e = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("FIELD_SCALAR_KIND_CHANGED")
                && reason.contains("compatibility check")),
        "{e}"
    );
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    assert!(raw(&topic).is_empty(), "nothing written");
}

#[tokio::test]
async fn a_dropped_column_that_renumbers_a_field_halts_the_table_and_writes_nothing() {
    require_it!();
    let prefix = unique("protodrop");
    let topic = format!("{prefix}.public.items");
    let columns = |doc: bool| {
        let mut c = vec![ColumnSchema::new("id", V::Int64, "bigint").not_null()];
        if doc {
            c.push(ColumnSchema::new("doc", V::Text, "text"));
        }
        c.push(ColumnSchema::new("n", V::Int64, "bigint"));
        TableSchema::new(items(), c, vec!["id".into()]).unwrap()
    };
    let s = bound(protobuf_config(&prefix, RegistryConfig::new(REGISTRY)));
    s.ensure_table(&TableSpec::new(&columns(true), vec![]).unwrap())
        .await
        .unwrap();
    append(&s, log_of(columns(true), &[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap();
    assert_eq!(raw(&topic).len(), 1);
    // `doc` (field 2, a string) goes; `n` (field 3, an int64) becomes field 2.
    let drop = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::DropColumn("doc".into())],
    };
    assert!(matches!(
        s.evolve(&items(), &drop, 1).await.unwrap(),
        EvolveOutcome::Degraded { .. }
    ));
    let e = append(&s, log_of(columns(false), &[(20, &[(INS, 2, "")])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("FIELD_SCALAR_KIND_CHANGED")
                && reason.contains("compatibility check")),
        "{e}"
    );
    assert_eq!(raw(&topic).len(), 1, "nothing new written");
}
