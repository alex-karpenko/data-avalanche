//! The Avro encoding against the test broker and test-infra's schema registry
//! (`DATA_AVALANCHE_IT`, `schema-registry` on 58081): the schemas registered under each subject
//! strategy, the messages framed with their ids, a refusal halting the table, an outage retried,
//! and a table's encoding kept.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use data_avalanche_codec::TABLE_KEY_FIELD;

use super::*;
use crate::{MessageEncoding, RegistryConfig, SubjectStrategy};

pub(super) const REGISTRY: &str = "http://localhost:58081";

pub(super) fn avro_config(prefix: &str, registry: RegistryConfig) -> KafkaSinkConfig {
    let mut c = config(prefix);
    c.encoding = MessageEncoding::Avro(registry);
    c
}

/// A message's key and value, as bytes.
pub(super) type Raw = (Option<Vec<u8>>, Option<Vec<u8>>);

/// A topic's committed messages, partition 0, as bytes.
pub(super) fn raw(topic: &str) -> Vec<Raw> {
    let mut c = plain();
    c.set("group.id", "tests")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true");
    let consumer: BaseConsumer = c.create().unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&tpl).unwrap();
    let mut out = vec![];
    loop {
        match consumer.poll(Duration::from_secs(20)) {
            None => panic!("{topic}: no end in 20 s"),
            Some(Err(KafkaError::PartitionEOF(_))) => return out,
            Some(Err(e)) => panic!("{topic}: {e}"),
            Some(Ok(m)) => out.push((m.key().map(<[u8]>::to_vec), m.payload().map(<[u8]>::to_vec))),
        }
    }
}

/// The framed schema id of a key or a value.
pub(super) fn id_of(bytes: &[u8]) -> u32 {
    assert_eq!(bytes[0], 0, "the magic byte");
    u32::from_be_bytes(bytes[1..5].try_into().unwrap())
}

/// An Avro long: zigzag, then a base-128 varint.
fn zigzag_varint(n: i64) -> Vec<u8> {
    let mut z = u64::from_ne_bytes(((n << 1) ^ (n >> 63)).to_ne_bytes());
    let mut out = vec![];
    while z >= 0x80 {
        out.push(u8::try_from(z & 0x7f).unwrap() | 0x80);
        z >>= 7;
    }
    out.push(u8::try_from(z).unwrap());
    out
}

/// A registry GET's answer, as JSON.
pub(super) async fn get(path: &str) -> Value {
    let text = reqwest::get(format!("{REGISTRY}{path}"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}: {text}"))
}

/// The registry's latest version of `subject`: its id and its schema, as JSON.
pub(super) async fn latest(subject: &str) -> (u32, Value) {
    let v = get(&format!("/subjects/{subject}/versions/latest")).await;
    let id = u32::try_from(v["id"].as_u64().unwrap_or_else(|| panic!("{subject}: {v}"))).unwrap();
    (
        id,
        serde_json::from_str(v["schema"].as_str().unwrap()).unwrap(),
    )
}

/// The ops of Avro `values` (tombstones skipped), decoded with the registry's schema `id`.
async fn avro_ops(values: &[Option<Vec<u8>>]) -> Vec<String> {
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    for v in values.iter().flatten() {
        let id = id_of(v);
        let s = get(&format!("/schemas/ids/{id}")).await;
        store
            .set(
                Fingerprint::Id(id),
                AvroSchema::new(s["schema"].as_str().unwrap().into()),
            )
            .unwrap();
    }
    let mut d = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .build_decoder()
        .unwrap();
    let mut ops = vec![];
    for v in values.iter().flatten() {
        assert_eq!(d.decode(v).unwrap(), v.len(), "one datum per message");
        let b = d.flush().unwrap().unwrap();
        let op = b.column_by_name("op").unwrap().as_string::<i32>();
        ops.extend((0..op.len()).map(|i| op.value(i).to_owned()));
    }
    ops
}

#[tokio::test]
async fn an_avro_table_s_messages_carry_the_ids_of_its_registered_schemas() {
    require_it!();
    let prefix = unique("avro");
    let topic = format!("{prefix}.public.items");
    let s = bound(avro_config(&prefix, RegistryConfig::new(REGISTRY)));
    s.ensure_table(&spec(true)).await.unwrap();
    let l = log(&[(10, &[(INS, 1, "a"), (UPD, 1, "c")]), (20, &[(DEL, 1, "")])]);
    append(&s, l, 1).await.unwrap();
    let got = raw(&topic);
    assert_eq!(got.len(), 4, "c, u, d and the delete's tombstone");
    assert!(got[3].1.is_none(), "the tombstone");
    let (key_id, key_schema) = latest(&format!("{topic}-key")).await;
    let (value_id, value_schema) = latest(&format!("{topic}-value")).await;
    assert!(
        got.iter()
            .all(|(k, _)| id_of(k.as_deref().unwrap()) == key_id)
    );
    assert!(
        got[..3]
            .iter()
            .all(|(_, v)| id_of(v.as_deref().unwrap()) == value_id)
    );
    assert_eq!(key_schema["name"], "Key");
    assert_eq!(key_schema["namespace"], topic.as_str());
    assert_eq!(value_schema["name"], "Envelope");
    let values: Vec<Option<Vec<u8>>> = got.iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(avro_ops(&values).await, ["c", "u", "d"]);
    // A column added: the value's schema is registered again, a new version under a new id;
    // the key's stays.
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
    let (new_value_id, _) = latest(&format!("{topic}-value")).await;
    assert_ne!(
        new_value_id, value_id,
        "BACKWARD takes an added nullable column"
    );
    assert_eq!(id_of(got[4].0.as_deref().unwrap()), key_id);
    assert_eq!(id_of(got[4].1.as_deref().unwrap()), new_value_id);
    let values: Vec<Option<Vec<u8>>> = got.iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(avro_ops(&values).await, ["c", "u", "d", "c"]);
    // The table's page names the value's subject and its latest version; any node's reader
    // asks the registry too. The Sink panel: the registry answered.
    let r = KafkaSink::reader(avro_config(&prefix, RegistryConfig::new(REGISTRY)));
    let Some(TableSinkFacts::Kafka(f)) = r.facts(&items()).await.unwrap().unwrap().detail else {
        panic!("a Kafka table's facts")
    };
    assert_eq!(f.subject, Some(format!("{topic}-value")));
    assert_eq!(f.subject_version, Some(2));
    let Some(SinkDetail::Kafka(d)) = s.detail() else {
        panic!("the writer's detail")
    };
    let reached = d.registry.expect("the registry answered");
    assert_eq!(reached.error, None);
    // An append whose schemas' ids are kept asks the registry nothing: its last answer stays.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let l = log_of(schema_with_note(), &[(40, &[(INS, 3, "c")])]);
    append(&s, l, 1).await.unwrap();
    let Some(SinkDetail::Kafka(d)) = s.detail() else {
        panic!("the writer's detail")
    };
    assert_eq!(d.registry, Some(reached), "no request, no answer");
}

/// A registry that takes the connection and never answers: the table's page still has its
/// marker's facts and its offsets, within the facts' own deadline, and no subject's version.
#[tokio::test]
async fn a_registry_that_never_answers_leaves_the_table_s_facts_their_marker() {
    require_it!();
    let prefix = unique("avrohang");
    let topic = format!("{prefix}.public.items");
    let s = bound(avro_config(&prefix, RegistryConfig::new(REGISTRY)));
    s.ensure_table(&spec(true)).await.unwrap();
    append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let held: Vec<_> = listener.incoming().collect();
        drop(held);
    });
    let mut registry = RegistryConfig::new(&format!("http://127.0.0.1:{port}"));
    registry.subject_strategy = SubjectStrategy::TopicRecord;
    let r = KafkaSink::reader(avro_config(&prefix, registry));
    let started = std::time::Instant::now();
    let facts = r.facts(&items()).await.unwrap().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(facts.location.as_deref(), Some(topic.as_str()));
    assert_eq!(facts.version, 1);
    let Some(TableSinkFacts::Kafka(f)) = facts.detail else {
        panic!("the topic's offsets were read")
    };
    assert_eq!(f.partitions.len(), 1);
    assert_eq!(f.cleanup_policy.as_deref(), Some("delete"));
    assert_eq!((f.subject, f.subject_version), (None, None));
}

#[tokio::test]
async fn tables_sharing_a_topic_register_under_their_records_names() {
    require_it!();
    let prefix = unique("avroshared");
    let mut registry = RegistryConfig::new(REGISTRY);
    registry.subject_strategy = SubjectStrategy::Record;
    let mut c = avro_config(&prefix, registry);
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
        let (key_id, key_schema) = latest(&format!("{record}.Key")).await;
        let (value_id, _) = latest(&format!("{record}.Envelope")).await;
        assert_eq!(id_of(got[i].0.as_deref().unwrap()), key_id, "{table}");
        assert_eq!(id_of(got[i].1.as_deref().unwrap()), value_id, "{table}");
        assert_eq!(key_schema["fields"][1]["name"], TABLE_KEY_FIELD, "{table}");
        // The key's datum: `id` 1, then the table's own topic as an Avro string (its length).
        let key = got[i].0.as_deref().unwrap();
        let mut want = zigzag_varint(1);
        want.extend(zigzag_varint(i64::try_from(record.len()).unwrap()));
        want.extend(record.as_bytes());
        assert_eq!(&key[5..], want.as_slice());
    }
}

#[tokio::test]
async fn a_schema_the_registry_refuses_halts_the_table_and_writes_nothing() {
    require_it!();
    let prefix = unique("avrorefused");
    let topic = format!("{prefix}.public.items");
    // An earlier version our schema can't read under BACKWARD: its `op` (and the rest) has no
    // default, and the old one lacks it.
    let earlier = serde_json::json!({
        "schema": serde_json::json!({"type": "record", "name": "Envelope", "namespace": topic, "fields": []}).to_string()
    });
    let r = reqwest::Client::new()
        .post(format!("{REGISTRY}/subjects/{topic}-value/versions"))
        .header("content-type", "application/vnd.schemaregistry.v1+json")
        .body(earlier.to_string())
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "{}", r.text().await.unwrap());
    let s = bound(avro_config(&prefix, RegistryConfig::new(REGISTRY)));
    s.ensure_table(&spec(true)).await.unwrap();
    let e = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("READER_FIELD_MISSING_DEFAULT_VALUE")
                && reason.contains("compatibility check")),
        "{e}"
    );
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    assert!(raw(&topic).is_empty(), "nothing written");
}

#[tokio::test]
async fn a_registry_that_doesnt_answer_is_retried_and_nothing_is_written() {
    require_it!();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let prefix = unique("avrodown");
    let registry = RegistryConfig::new(&format!("http://127.0.0.1:{port}"));
    let s = bound(avro_config(&prefix, registry));
    s.ensure_table(&spec(true)).await.unwrap();
    let e = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Transient { reason } if reason.contains("doesn't answer")),
        "{e}"
    );
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    assert!(raw(&format!("{prefix}.public.items")).is_empty());
}

#[tokio::test]
async fn a_table_s_encoding_doesn_t_change() {
    require_it!();
    let prefix = unique("avroswitch");
    bound(config(&prefix))
        .ensure_table(&spec(true))
        .await
        .unwrap();
    let avro = bound(avro_config(&prefix, RegistryConfig::new(REGISTRY)));
    let e = avro.ensure_table(&spec(true)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("are json") && reason.contains("encoding doesn't change")
                && reason.contains("(and sink.kafka.markers_topic, if it is set)")),
        "{e}"
    );
    let e = append(&avro, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("encoding doesn't change")),
        "{e}"
    );
}

#[tokio::test]
async fn a_keyless_avro_table_registers_its_value_schema_alone() {
    require_it!();
    let prefix = unique("avrokeyless");
    let topic = format!("{prefix}.public.items");
    let s = bound(avro_config(&prefix, RegistryConfig::new(REGISTRY)));
    s.ensure_table(&spec(false)).await.unwrap();
    let l = log_of(
        schema(false, false),
        &[(10, &[(INS, 1, "a"), (TRUNC, 0, "")])],
    );
    append(&s, l, 1).await.unwrap();
    let got = raw(&topic);
    assert_eq!(got.len(), 2, "the create and the truncate");
    assert!(got.iter().all(|(k, _)| k.is_none()), "no key");
    let (value_id, _) = latest(&format!("{topic}-value")).await;
    assert!(
        got.iter()
            .all(|(_, v)| id_of(v.as_deref().unwrap()) == value_id)
    );
    let key = get(&format!("/subjects/{topic}-key/versions/latest")).await;
    assert_eq!(key["error_code"], 40401, "no key subject: {key}");
    let values: Vec<Option<Vec<u8>>> = got.iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(avro_ops(&values).await, ["c", "t"]);
}

#[tokio::test]
async fn a_registry_client_that_cant_be_built_halts_the_table() {
    require_it!();
    let prefix = unique("avrobadca");
    let mut registry = RegistryConfig::new("https://localhost:1");
    registry.tls.ca = Some("not a certificate".into());
    let s = bound(avro_config(&prefix, registry));
    s.ensure_table(&spec(true)).await.unwrap();
    let e = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("tls.ca")),
        "{e}"
    );
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    assert!(raw(&format!("{prefix}.public.items")).is_empty());
}

#[tokio::test]
async fn a_registry_s_server_error_is_retried() {
    require_it!();
    let (url, requests) = data_avalanche_testkit::fake_http(
        Box::new(|_| {
            (
                500,
                r#"{"error_code":50001,"message":"store unavailable"}"#.into(),
            )
        }),
        None,
    );
    let prefix = unique("avro500");
    let s = bound(avro_config(&prefix, RegistryConfig::new(&url)));
    s.ensure_table(&spec(true)).await.unwrap();
    let e = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Transient { reason } if reason.contains("store unavailable")),
        "{e}"
    );
    let request = requests.try_recv().expect("the registry got the POST");
    assert!(request.path.starts_with("/subjects/"), "{}", request.path);
    // The Sink panel: the registry's last answer is the failure, and no transaction began.
    let Some(SinkDetail::Kafka(d)) = s.detail() else {
        panic!("the writer's detail")
    };
    let failed = d.registry.expect("the registry's last answer");
    assert!(
        failed
            .error
            .as_deref()
            .is_some_and(|e| e.contains("store unavailable")),
        "{failed:?}"
    );
    assert_eq!((d.committed, d.aborted), (1, 0), "the table's creation");
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    assert!(raw(&format!("{prefix}.public.items")).is_empty());
}
