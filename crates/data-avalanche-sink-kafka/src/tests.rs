//! The sink's checks that need no broker, then the append protocol against the test broker
//! (`DATA_AVALANCHE_IT`, test-infra's `kafka`): one transaction per append, the guard, the
//! fence, a crash before the commit, a lost commit answer, compacted topics, tombstones, the
//! size limit, evolve, the reader, the four security protocols, and the ACLs the sink needs.

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use data_avalanche_core::position::{KafkaOffsets, Lsn, PartitionOffset};
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, CommitMarker, CommitOutcome,
    EvolveOutcome, Op, PositionRange, Row, SchemaChange, SchemaDelta, Sink, SinkDetail, SinkError,
    SourceEngine, SourceOrigin, SourcePosition, SourceSeq, TableChangeLog, TableChangeSet,
    TableRef, TableSchema, TableSinkFacts, TableSpec,
};
use data_avalanche_pipeline::{Lineage, TableLog};
use data_avalanche_testkit::require_it;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use serde_json::Value;

use crate::sink::{BeforeCommit, blocking};
use crate::{KafkaSink, KafkaSinkConfig, Sasl, SaslMechanism, Security};

mod acls;
mod avro;
mod mirror;
mod protobuf;

const BROKER: &str = "localhost:59092";

fn items() -> TableRef {
    TableRef::new("public", "items")
}

fn schema(note: bool, keyed: bool) -> TableSchema {
    schema_of(items(), note, keyed)
}

fn schema_of(table: TableRef, note: bool, keyed: bool) -> TableSchema {
    let mut columns = vec![
        ColumnSchema::new("id", V::Int64, "bigint").not_null(),
        ColumnSchema::new("doc", V::Text, "text"),
    ];
    if note {
        columns.push(ColumnSchema::new("note", V::Text, "text"));
    }
    let key = if keyed { vec!["id".into()] } else { vec![] };
    TableSchema::new(table, columns, key).unwrap()
}

fn spec(keyed: bool) -> TableSpec {
    TableSpec::new(&schema(false, keyed), vec![]).unwrap()
}

/// A panic on the blocking pool goes on as one: as an error it would pass for an outage, and be
/// retried for ever (DA-CLUS-18).
#[tokio::test]
async fn a_panic_in_a_blocking_call_goes_on() {
    let call = tokio::spawn(blocking(|| -> () { panic!("boom") }));
    let e = call.await.expect_err("not an outage");
    assert_eq!(e.into_panic().downcast_ref::<&str>(), Some(&"boom"));
}

/// A call the runtime's end cancelled is no panic.
#[test]
fn a_cancelled_blocking_call_is_transient() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let ended = rt.handle().clone();
    rt.shutdown_background();
    let e = ended.block_on(blocking(|| ())).unwrap_err();
    assert!(e.is_transient(), "{e}");
}

/// A run's own names: each test's topics and transactional id are its own.
fn unique(name: &str) -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("t{name}{n}")
}

/// A sink of pipeline `prefix` (each test its own transactional id: the tests run at once), on
/// the test broker's PLAINTEXT listener (the default is SASL over TLS).
fn config(prefix: &str) -> KafkaSinkConfig {
    let mut c = KafkaSinkConfig::new(prefix, prefix, vec![BROKER.into()]);
    c.client.security = Security::Plaintext;
    c
}

fn bound(config: KafkaSinkConfig) -> KafkaSink {
    let s = KafkaSink::new(config);
    s.bind_source(&SourceOrigin {
        engine: SourceEngine::Postgres,
        server_id: None,
        binlog_base: None,
        topics: None,
    });
    s
}

/// One change of `items`: `(op, id, doc)`; `None` is a truncate (its id and doc ignored).
type Change<'a> = (Option<Op>, i64, &'a str);

const INS: Option<Op> = Some(Op::Insert);
const UPD: Option<Op> = Some(Op::Update);
const DEL: Option<Op> = Some(Op::Delete);
const TRUNC: Option<Op> = None;

/// One transaction per `(commit, changes)`, its identity 5 below its commit.
fn log_of(schema: TableSchema, txns: &[(u64, &[Change<'_>])]) -> TableChangeLog {
    let keyed = !schema.identifier().is_empty();
    let note = schema.column("note").is_some();
    let (schema_has_doc, schema_has_n) =
        (schema.column("doc").is_some(), schema.column("n").is_some());
    let table = schema.table().clone();
    let mut tl = TableLog::new(schema);
    let mut seq = 0;
    for (commit, changes) in txns {
        let txn = SourcePosition::Pg(Lsn(commit - 5));
        for (op, id, doc) in *changes {
            seq += 1;
            let mut cells = vec![("id".into(), C::Int64(*id))];
            // Only the columns the schema has: a table with a `doc` dropped, or an `n` added.
            if schema_has_doc {
                cells.push(("doc".into(), C::Text((*doc).into())));
            }
            if schema_has_n {
                cells.push(("n".into(), C::Int64(*id)));
            }
            if note {
                cells.push(("note".into(), C::Text("n".into())));
            }
            let image = Row(cells);
            let Some(op) = *op else {
                tl.truncate(SourceSeq::Pg(Lsn(commit * 10 + seq)), 1_700_000_000_000_000);
                continue;
            };
            let (before, after) = match op {
                Op::Delete if keyed => (Some(Row(vec![("id".into(), C::Int64(*id))])), None),
                Op::Delete => (Some(image), None),
                _ => (None, Some(image)),
            };
            tl.apply(&CdcEvent {
                op,
                table: table.clone(),
                before,
                after,
                source_pos: txn.clone(),
                change_seq: SourceSeq::Pg(Lsn(commit * 10 + seq)),
                xid: *commit,
                commit_ts_micros: 1_700_000_000_000_000,
            })
            .unwrap();
        }
        tl.commit_txn(&txn, &SourcePosition::Pg(Lsn(*commit)), true);
    }
    let end = txns.last().map_or(1, |t| t.0);
    tl.flush(
        &Lineage {
            source_db: "db".into(),
            pipeline: "p".into(),
        },
        PositionRange {
            start: SourcePosition::Pg(Lsn(1)),
            end: SourcePosition::Pg(Lsn(end)),
            last_change: SourcePosition::Pg(Lsn(end)),
        },
        None,
    )
}

fn log(txns: &[(u64, &[Change<'_>])]) -> TableChangeLog {
    log_of(schema(false, true), txns)
}

fn marker(epoch: u64, log: &TableChangeLog) -> CommitMarker {
    marker_of("p", epoch, log)
}

fn marker_of(pipeline: &str, epoch: u64, log: &TableChangeLog) -> CommitMarker {
    CommitMarker {
        owner_epoch: epoch,
        committed_position: log.position.end.clone(),
        pipeline_id: pipeline.into(),
        pin: log.pin(),
        snapshot: log.step.clone(),
    }
}

async fn append(s: &KafkaSink, l: TableChangeLog, epoch: u64) -> Result<CommitOutcome, SinkError> {
    let m = marker_of(&s.config().pipeline_id, epoch, &l);
    s.append(l, m).await
}

/// A topic's committed messages, partition 0, from the start to the end.
fn messages(config: &ClientConfig, topic: &str) -> Vec<(Option<Value>, Option<Value>)> {
    let mut c = config.clone();
    c.set("group.id", "tests")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true");
    let consumer: BaseConsumer = c.create().unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&tpl).unwrap();
    let json = |b: Option<&[u8]>| b.map(|b| serde_json::from_slice::<Value>(b).unwrap());
    let mut out = vec![];
    loop {
        match consumer.poll(Duration::from_secs(20)) {
            None => panic!("{topic}: no end in 20 s"),
            Some(Err(KafkaError::PartitionEOF(_))) => return out,
            Some(Err(e)) => panic!("{topic}: {e}"),
            Some(Ok(m)) => out.push((json(m.key()), json(m.payload()))),
        }
    }
}

fn plain() -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", BROKER);
    c
}

/// Each message as `op id` (`-` for a tombstone, `t` for a truncate), in order.
fn ops(prefix: &str) -> Vec<String> {
    messages(&plain(), &format!("{prefix}.public.items"))
        .into_iter()
        .map(|(key, value)| match value {
            None => format!("- {}", key.unwrap()["payload"]["id"]),
            Some(v) => {
                let p = &v["payload"];
                let op = p["op"].as_str().unwrap().to_owned();
                let id = if op == "d" {
                    &p["before"]["id"]
                } else {
                    &p["after"]["id"]
                };
                format!("{op} {id}")
            }
        })
        .collect()
}

async fn create_topic(name: &str, config: &[(&str, &str)]) {
    let admin: AdminClient<DefaultClientContext> = plain().create().unwrap();
    let mut t = NewTopic::new(name, 1, TopicReplication::Fixed(1));
    for (k, v) in config {
        t = t.set(k, v);
    }
    let r = admin
        .create_topics(&[t], &AdminOptions::new())
        .await
        .unwrap();
    r[0].as_ref().unwrap();
}

// --- No broker ---

/// The topic-record strategy's value subject: the one `<topic>-<record>` that isn't the key's.
#[tokio::test]
async fn the_value_subject_is_the_topic_s_one_record_subject_not_its_key_s() {
    use data_avalanche_kafka::{RegistryConfig, SchemaRegistry, SubjectStrategy};
    let subject = async |status: u16, body: &str| {
        let body = body.to_owned();
        let (url, _) =
            data_avalanche_testkit::fake_http(Box::new(move |_| (status, body.clone())), None);
        let mut c = RegistryConfig::new(&url);
        c.subject_strategy = SubjectStrategy::TopicRecord;
        crate::sink::value_subject(&SchemaRegistry::new(&c).unwrap(), "t").await
    };
    assert_eq!(
        subject(200, r#"["t-t.Key", "t-t.Envelope", "u-u.Envelope"]"#).await,
        Some("t-t.Envelope".into()),
        "the key's is left out"
    );
    assert_eq!(
        subject(200, r#"["t-", "t-t.Key"]"#).await,
        None,
        "an empty record name isn't one"
    );
    assert_eq!(
        subject(200, r#"["t-t.Envelope", "t-archive-value"]"#).await,
        None,
        "topics t and t-archive: two candidates, neither guessed"
    );
    assert_eq!(
        subject(500, r#"{"message":"down"}"#).await,
        None,
        "the subjects unread"
    );
    let (url, _) = data_avalanche_testkit::fake_http(Box::new(|_| (500, String::new())), None);
    let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
    assert_eq!(
        crate::sink::value_subject(&r, "t").await,
        Some("t-value".into()),
        "the topic strategy asks nothing"
    );
}

#[test]
fn each_source_engine_binds_its_own_connector() {
    let s = KafkaSink::new(config("out"));
    let e = s.debezium_source(&items()).unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("bind_source")),
        "told nothing: {e}"
    );
    s.bind_source(&SourceOrigin {
        engine: SourceEngine::Kafka,
        server_id: None,
        binlog_base: None,
        topics: Some("shop.{schema}.{table}".into()),
    });
    assert_eq!(
        s.debezium_source(&items()).unwrap(),
        data_avalanche_codec::DebeziumSource {
            connector: data_avalanche_codec::Connector::Kafka,
            name: "out".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            server_id: None,
            binlog_base: None,
            topics: Some("shop.{schema}.{table}".into()),
        }
    );
    for (engine, connector, server_id, binlog_base) in [
        (
            SourceEngine::Postgres,
            data_avalanche_codec::Connector::Postgresql,
            None,
            None,
        ),
        (
            SourceEngine::Mysql,
            data_avalanche_codec::Connector::Mysql,
            Some(7),
            Some("mysql-bin"),
        ),
        (
            SourceEngine::Mariadb,
            data_avalanche_codec::Connector::Mariadb,
            Some(8),
            Some("mariadb-bin"),
        ),
    ] {
        let s = KafkaSink::new(config("out"));
        s.bind_source(&SourceOrigin {
            engine,
            server_id,
            binlog_base: binlog_base.map(str::to_owned),
            topics: None,
        });
        assert_eq!(
            s.debezium_source(&items()).unwrap(),
            data_avalanche_codec::DebeziumSource {
                connector,
                name: "out".into(),
                version: crate::DEBEZIUM_VERSION.into(),
                server_id,
                binlog_base: binlog_base.map(str::to_owned),
                topics: None,
            },
            "{engine:?}"
        );
    }
}

#[test]
fn a_topic_name_is_the_prefix_schema_and_table_when_kafka_allows_it() {
    let s = KafkaSink::new(config("shop"));
    assert_eq!(s.topic(&items()).unwrap(), "shop.public.items");
    let codec = data_avalanche_codec::debezium_topic(
        &items(),
        &data_avalanche_codec::DebeziumSource {
            connector: data_avalanche_codec::Connector::Postgresql,
            name: "shop".into(),
            version: crate::DEBEZIUM_VERSION.into(),
            server_id: None,
            binlog_base: None,
            topics: None,
        },
    );
    assert_eq!(s.topic(&items()).unwrap(), codec, "the codec's topic");
    let e = s.topic(&TableRef::new("public", "a b")).unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("' '")),
        "{e}"
    );
    let long = "x".repeat(240);
    let e = s.topic(&TableRef::new("public", &long)).unwrap_err();
    assert!(e.to_string().contains("249"), "{e}");
    let e = s
        .topic(&TableRef::new("public", "_data_avalanche_markers"))
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("only a markers topic")),
        "{e}"
    );
}

#[tokio::test]
async fn a_callers_bug_is_refused_before_any_connection() {
    // No broker answers here: each refusal comes first.
    let s = KafkaSink::new(KafkaSinkConfig::new("p", "x", vec!["localhost:1".into()]));
    let l = log(&[(10, &[(INS, 1, "a")])]);
    let mut m = marker(1, &l);
    m.committed_position = SourcePosition::Pg(Lsn(99));
    assert!(matches!(
        s.append(l.clone(), m).await,
        Err(SinkError::Permanent { .. })
    ));
    let mut m = marker(1, &l);
    m.pipeline_id = "other".into();
    assert!(matches!(
        s.append(l, m).await,
        Err(SinkError::Permanent { .. })
    ));
    let l = log(&[(10, &[(INS, 1, "a")])]);
    let cs = TableChangeSet {
        table: items(),
        schema: data_avalanche_core::upsert_schema(&schema(false, true)),
        identifier: vec!["id".into()],
        truncate: false,
        upserts: vec![],
        deletes: vec![],
        position: l.position.clone(),
        split: None,
        snapshot: false,
        reposition: false,
        moved_unchanged: 0,
        nulled_unchanged: 0,
    };
    let e = s.commit(cs, marker(1, &l)).await.unwrap_err();
    assert!(e.to_string().contains("needs write_mode mirror"), "{e}");
    let partitioned = TableSpec {
        partition_by: vec![data_avalanche_core::PartitionField {
            column: "id".into(),
            transform: data_avalanche_core::PartitionTransform::Identity,
        }],
        ..spec(true)
    };
    let e = s.ensure_table(&partitioned).await.unwrap_err();
    assert!(e.to_string().contains("by the key only"), "{e}");
}

// --- The test broker ---

#[tokio::test]
async fn an_append_is_its_events_and_its_marker_in_one_transaction() {
    require_it!();
    let prefix = unique("append");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    s.ensure_table(&spec(true)).await.unwrap();
    let state = s.table_state(&items()).await.unwrap();
    assert!(state.exists && state.marker.is_none());
    assert_eq!(state.identifier, vec!["id".to_owned()]);
    let l = log(&[
        (10, &[(INS, 1, "a"), (INS, 2, "b")]),
        (20, &[(UPD, 1, "c")]),
    ]);
    assert!(matches!(
        append(&s, l.clone(), 1).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(ops(&prefix), ["c 1", "c 2", "u 1"]);
    let (key, value) = &messages(&plain(), &format!("{prefix}.public.items"))[0];
    assert_eq!(
        key.as_ref().unwrap()["payload"],
        serde_json::json!({"id": 1})
    );
    let v = &value.as_ref().unwrap()["payload"];
    assert_eq!(v["source"]["connector"], "postgresql");
    assert_eq!(v["source"]["name"], prefix.as_str());
    assert_eq!(v["source"]["version"], "3.8.0.Final");
    // A replay is skipped; a restart reads the marker back.
    assert!(matches!(
        append(&s, l.clone(), 1).await.unwrap(),
        CommitOutcome::SkippedCovered
    ));
    let again = bound(config(&prefix));
    let m = again.table_state(&items()).await.unwrap().marker.unwrap();
    assert_eq!(m.committed_position, SourcePosition::Pg(Lsn(20)));
    assert_eq!(m.owner_epoch, 1);
    assert!(matches!(
        append(&again, l, 1).await.unwrap(),
        CommitOutcome::SkippedCovered
    ));
    let more = log(&[(30, &[(DEL, 2, "")])]);
    assert!(matches!(
        append(&again, more, 1).await.unwrap(),
        CommitOutcome::Committed { version: 2, .. }
    ));
    assert_eq!(
        ops(&prefix),
        ["c 1", "c 2", "u 1", "d 2", "- 2"],
        "the delete's tombstone"
    );
    assert_eq!(again.held_tables().await.unwrap(), vec![items()]);
    let facts = again.facts(&items()).await.unwrap().unwrap();
    assert_eq!(
        facts.location.as_deref(),
        Some(format!("{prefix}.public.items").as_str())
    );
    assert_eq!(facts.version, 2);
    // The table's page: the topic's offsets (its 5 messages and 2 transactions' markers) and
    // policy; JSON has no subject. The Sink panel: each writer's transactions.
    let Some(TableSinkFacts::Kafka(topic)) = facts.detail else {
        panic!("a Kafka table's facts")
    };
    assert_eq!(topic.topic, format!("{prefix}.public.items"));
    assert_eq!(topic.partitions.len(), 1);
    assert_eq!(topic.partitions[0].low, 0);
    assert_eq!(topic.offset_span, 7, "5 messages and 2 commit markers");
    assert_eq!(topic.cleanup_policy.as_deref(), Some("delete"));
    assert_eq!((topic.subject, topic.subject_version), (None, None));
    let Some(SinkDetail::Kafka(d)) = s.detail() else {
        panic!("the writer's detail")
    };
    assert_eq!(d.transactional_id, format!("data-avalanche-{prefix}"));
    assert_eq!(
        (d.committed, d.aborted, d.registry),
        (2, 0, None),
        "the creation, the append"
    );
    let Some(SinkDetail::Kafka(d)) = again.detail() else {
        panic!("the writer's detail")
    };
    assert_eq!(d.committed, 1, "the skipped replay commits nothing");
    assert_eq!(KafkaSink::reader(config(&prefix)).detail(), None);
}

/// A table whose topic was deleted: its page still has the marker's facts, and the topic has no
/// partitions and no `cleanup.policy`.
#[tokio::test]
async fn a_table_whose_topic_is_gone_has_no_partitions() {
    require_it!();
    let prefix = unique("gone");
    let topic = format!("{prefix}.public.items");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    let admin: AdminClient<DefaultClientContext> = plain().create().unwrap();
    let r = admin
        .delete_topics(&[&topic], &AdminOptions::new())
        .await
        .unwrap();
    r[0].as_ref().unwrap();
    // The deletion takes a moment to reach the metadata.
    let reader = KafkaSink::reader(config(&prefix));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let topic_facts = loop {
        let facts = reader.facts(&items()).await.unwrap().unwrap();
        assert_eq!(facts.location.as_deref(), Some(topic.as_str()));
        assert_eq!(facts.version, 1);
        if let Some(TableSinkFacts::Kafka(f)) = facts.detail
            && f.partitions.is_empty()
        {
            break f;
        }
        assert!(std::time::Instant::now() < deadline, "{topic} still listed");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(topic_facts.offset_span, 0);
    assert_eq!(topic_facts.cleanup_policy, None);
}

#[tokio::test]
async fn a_crash_before_the_commit_leaves_nothing_and_the_retry_writes_once() {
    require_it!();
    let prefix = unique("crash");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    let l = log(&[(10, &[(INS, 1, "a"), (INS, 2, "b")])]);
    *s.before_commit.lock().unwrap() = BeforeCommit::Crash;
    let e = append(&s, l.clone(), 1).await.unwrap_err();
    assert!(e.is_transient(), "{e}");
    *s.before_commit.lock().unwrap() = BeforeCommit::Continue;
    // The retry starts a new producer: its init ends the dead one's transaction.
    assert!(matches!(
        append(&s, l, 1).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(ops(&prefix), ["c 1", "c 2"]);
}

#[tokio::test]
async fn a_lost_commit_answer_is_found_in_the_markers() {
    require_it!();
    let prefix = unique("lost");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    let l = log(&[(10, &[(INS, 1, "a")])]);
    *s.before_commit.lock().unwrap() = BeforeCommit::LoseAnswer;
    assert!(append(&s, l.clone(), 1).await.unwrap_err().is_transient());
    *s.before_commit.lock().unwrap() = BeforeCommit::Continue;
    assert!(matches!(
        append(&s, l, 1).await.unwrap(),
        CommitOutcome::SkippedCovered
    ));
    assert_eq!(ops(&prefix), ["c 1"]);
}

/// A session aborts its writer on any error: the append's future is dropped wherever it is.
async fn cancelled(s: &KafkaSink, l: TableChangeLog) {
    let r = tokio::time::timeout(Duration::from_secs(5), append(s, l, 1)).await;
    assert!(r.is_err(), "the call should hang: {r:?}");
}

#[tokio::test]
async fn a_cancelled_append_whose_commit_landed_is_skipped_on_replay() {
    require_it!();
    let prefix = unique("cancelafter");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    let l = log(&[(10, &[(INS, 1, "a"), (INS, 2, "b")])]);
    *s.before_commit.lock().unwrap() = BeforeCommit::HangAfter;
    cancelled(&s, l.clone()).await;
    *s.before_commit.lock().unwrap() = BeforeCommit::Continue;
    assert!(matches!(
        append(&s, l, 1).await.unwrap(),
        CommitOutcome::SkippedCovered
    ));
    assert_eq!(ops(&prefix), ["c 1", "c 2"]);
}

#[tokio::test]
async fn a_cancelled_append_before_its_commit_writes_once_on_replay() {
    require_it!();
    let prefix = unique("cancelbefore");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    let l = log(&[(10, &[(INS, 1, "a"), (INS, 2, "b")])]);
    *s.before_commit.lock().unwrap() = BeforeCommit::HangBefore;
    cancelled(&s, l.clone()).await;
    *s.before_commit.lock().unwrap() = BeforeCommit::Continue;
    assert!(matches!(
        append(&s, l, 1).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(ops(&prefix), ["c 1", "c 2"]);
}

/// The position that has read partitions 0 and 1 of the topic up to these offsets.
fn offsets(zero: u64, one: u64) -> KafkaOffsets {
    let mut at = KafkaOffsets::new();
    for (partition, next) in [(0, zero), (1, one)] {
        let fingerprint = None;
        at.set(READ, partition, PartitionOffset { next, fingerprint });
    }
    at
}

/// The topic the Kafka source's events are read from.
const READ: &str = "shop.public.items";

/// A log from `start` of inserts read from Kafka, each `(partition, offset, id)` a message and,
/// as the Kafka source delivers it, a transaction whose identity is its partition's next offset.
fn kafka_log(start: KafkaOffsets, messages: &[(u32, u64, i64)]) -> TableChangeLog {
    let mut tl = TableLog::new(schema(false, true));
    let mut end = start.clone();
    for (partition, offset, id) in messages {
        let after = PartitionOffset::after(*offset, None);
        let mut txn = KafkaOffsets::new();
        txn.set(READ, *partition, after);
        let txn = SourcePosition::Kafka(txn);
        tl.apply(&CdcEvent {
            op: Op::Insert,
            table: items(),
            before: None,
            after: Some(Row(vec![
                ("id".into(), C::Int64(*id)),
                ("doc".into(), C::Text("a".into())),
            ])),
            source_pos: txn.clone(),
            change_seq: SourceSeq::Kafka {
                partition: *partition,
                offset: *offset,
            },
            xid: 0,
            commit_ts_micros: 1_700_000_000_000_000,
        })
        .unwrap();
        end.set(READ, *partition, after);
        tl.commit_txn(&txn, &SourcePosition::Kafka(end.clone()), true);
    }
    let lineage = Lineage {
        source_db: "broker/shop".into(),
        pipeline: "p".into(),
    };
    let range = PositionRange {
        start: SourcePosition::Kafka(start),
        end: SourcePosition::Kafka(end.clone()),
        last_change: SourcePosition::Kafka(end),
    };
    tl.flush(&lineage, range, None)
}

/// The guard over Kafka positions: offsets are ordered within a partition only. After a crash
/// between an append and its checkpoint, a message read again is dropped by its own partition's
/// offset, and one of the other partition past the marker is kept, its offset lower or not.
#[tokio::test]
async fn a_replay_from_kafka_positions_writes_each_message_once() {
    require_it!();
    let prefix = unique("kafkaguard");
    let sink = || {
        let s = KafkaSink::new(config(&prefix));
        s.bind_source(&SourceOrigin {
            engine: SourceEngine::Kafka,
            server_id: None,
            binlog_base: None,
            topics: Some("shop.{schema}.{table}".into()),
        });
        s
    };
    let first = sink();
    first.ensure_table(&spec(true)).await.unwrap();
    let l = kafka_log(offsets(9, 0), &[(0, 9, 1), (1, 0, 2)]);
    append(&first, l, 1).await.unwrap();
    // The restart, from the checkpoint before that append: both messages again, then the next of
    // each partition.
    let again = sink();
    let replay = || {
        let messages = [(1, 0, 2), (1, 1, 3), (0, 9, 1), (0, 10, 4)];
        kafka_log(offsets(9, 0), &messages)
    };
    append(&again, replay(), 2).await.unwrap();
    let written = || -> Vec<(i64, i64, i64)> {
        messages(&plain(), &format!("{prefix}.public.items"))
            .into_iter()
            .map(|(_, v)| {
                let p = &v.expect("no tombstone")["payload"];
                let n = |v: &Value| v.as_i64().expect("a number");
                let source = &p["source"];
                (
                    n(&source["partition"]),
                    n(&source["offset"]),
                    n(&p["after"]["id"]),
                )
            })
            .collect()
    };
    let once = [(0, 9, 1), (1, 0, 2), (1, 1, 3), (0, 10, 4)];
    assert_eq!(written(), once);
    // Read again whole, it is covered.
    assert_eq!(
        append(&again, replay(), 2).await.unwrap(),
        CommitOutcome::SkippedCovered
    );
    assert_eq!(written(), once);
}

#[tokio::test]
async fn a_brokers_size_refusal_halts_the_table_and_the_producer_goes_on() {
    require_it!();
    let prefix = unique("brokersize");
    // The topic's own limit is under the sink's: the broker answers MessageSizeTooLarge
    // mid-transaction, and the sink aborts.
    create_topic(
        &format!("{prefix}.public.items"),
        &[("max.message.bytes", "2048")],
    )
    .await;
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    // Text that doesn't compress: the broker's limit is on the compressed batch.
    let mut x = 0x2545_f491_4f6c_dd1d_u64;
    let big: String = (0..8192)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            char::from(b'a' + (x % 26) as u8)
        })
        .collect();
    let e = append(&s, log(&[(10, &[(INS, 1, &big)])]), 1)
        .await
        .unwrap_err();
    assert!(matches!(&e, SinkError::Permanent { .. }), "{e}");
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    assert_eq!(ops(&prefix), ["c 1"]);
}

#[tokio::test]
async fn a_newer_producer_fences_the_older_and_a_newer_marker_fences_a_restart() {
    require_it!();
    let prefix = unique("fence");
    let old = bound(config(&prefix));
    old.ensure_table(&spec(true)).await.unwrap();
    append(&old, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap();
    // The new owner starts: its init fences the old producer.
    let new = bound(config(&prefix));
    assert!(new.table_state(&items()).await.unwrap().exists);
    let late = append(&old, log(&[(20, &[(INS, 2, "b")])]), 1)
        .await
        .unwrap();
    assert_eq!(late, CommitOutcome::Fenced { current_epoch: 2 });
    let after = append(&old, log(&[(30, &[(INS, 3, "c")])]), 1)
        .await
        .unwrap();
    assert_eq!(
        after,
        CommitOutcome::Fenced { current_epoch: 2 },
        "it stays fenced"
    );
    let Some(SinkDetail::Kafka(d)) = old.detail() else {
        panic!("the writer's detail")
    };
    assert_eq!(
        (d.committed, d.aborted),
        (2, 1),
        "the table's creation, its append; the fenced one"
    );
    assert!(d.last_failure.as_ref().is_some_and(|f| f.fenced), "{d:?}");
    append(&new, log(&[(20, &[(INS, 2, "b")])]), 2)
        .await
        .unwrap();
    assert_eq!(
        ops(&prefix),
        ["c 1", "c 2"],
        "the zombie's message never shows"
    );
    // An old owner restarted (a new producer, its epoch 1): the marker's epoch 2 fences it.
    let restarted = bound(config(&prefix));
    let r = append(&restarted, log(&[(40, &[(INS, 4, "d")])]), 1)
        .await
        .unwrap();
    assert_eq!(r, CommitOutcome::Fenced { current_epoch: 2 });
    let delta = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
            "note",
            V::Text,
            "text",
        ))],
    };
    assert_eq!(
        restarted.evolve(&items(), &delta, 1).await.unwrap(),
        EvolveOutcome::Fenced { current_epoch: 2 }
    );
}

#[tokio::test]
async fn a_fence_first_seen_in_ensure_table_starts_the_writer_again() {
    require_it!();
    let prefix = unique("refence");
    let old = bound(config(&prefix));
    old.ensure_table(&spec(true)).await.unwrap();
    append(&old, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap();
    // A second sink of the pipeline starts (its init fences the first) and writes at epoch 2.
    let new = bound(config(&prefix));
    append(&new, log(&[(20, &[(INS, 2, "b")])]), 2)
        .await
        .unwrap();
    // The first sees the fence in an ensure_table: no epoch to report, so it is transient.
    let other = TableSpec::new(
        &schema_of(TableRef::new("public", "other"), false, true),
        vec![],
    )
    .unwrap();
    let e = old.ensure_table(&other).await.unwrap_err();
    assert!(e.is_transient(), "{e}");
    // Its retry starts the writer again: the call succeeds (the lease says who owns the pipeline).
    old.ensure_table(&other).await.unwrap();
    // The newer owner's marker still fences a write at the old epoch.
    assert_eq!(
        append(&old, log(&[(30, &[(INS, 3, "c")])]), 1)
            .await
            .unwrap(),
        CommitOutcome::Fenced { current_epoch: 2 }
    );
    assert_eq!(ops(&prefix), ["c 1", "c 2"]);
}

#[tokio::test]
async fn tables_in_one_topic_have_keys_that_name_them() {
    require_it!();
    let prefix = unique("shared");
    let mut c = config(&prefix);
    c.topic = "{prefix}.all".into();
    let s = bound(c);
    let other = TableRef::new("public", "other");
    s.ensure_table(&spec(true)).await.unwrap();
    s.ensure_table(&TableSpec::new(&schema_of(other.clone(), false, true), vec![]).unwrap())
        .await
        .unwrap();
    append(&s, log(&[(10, &[(INS, 1, "a"), (DEL, 1, "")])]), 1)
        .await
        .unwrap();
    let l = log_of(
        schema_of(other.clone(), false, true),
        &[(20, &[(INS, 1, "b")])],
    );
    append(&s, l, 1).await.unwrap();
    let got = messages(&plain(), &format!("{prefix}.all"));
    let keys: Vec<Value> = got
        .iter()
        .map(|(k, _)| k.as_ref().unwrap()["payload"].clone())
        .collect();
    let id = |table: &str| serde_json::json!({"id": 1, "__dbz__physicalTableIdentifier": format!("{prefix}.public.{table}")});
    assert_eq!(
        keys,
        [id("items"), id("items"), id("items"), id("other")],
        "a create, a delete, its tombstone; the other table's create"
    );
    assert!(got[2].1.is_none(), "the tombstone");
    let value = got[3].1.as_ref().unwrap();
    assert_eq!(value["payload"]["source"]["table"], "other");
    assert_eq!(
        value["schema"]["name"],
        format!("{prefix}.public.other.Envelope"),
        "each table's own schema names"
    );
    let markers = s.table_state(&other).await.unwrap().marker.unwrap();
    assert_eq!(markers.committed_position, SourcePosition::Pg(Lsn(20)));
    assert_eq!(
        s.facts(&other).await.unwrap().unwrap().location.as_deref(),
        Some(format!("{prefix}.all").as_str())
    );
}

#[tokio::test]
async fn a_named_markers_topic_keeps_each_pipeline_s_markers_apart() {
    require_it!();
    let markers = format!("{}._data_avalanche_markers", unique("named"));
    let (a, b) = (unique("a"), unique("b"));
    let sink = |pipeline: &str| {
        let mut c = config(pipeline);
        c.markers_topic = Some(markers.clone());
        bound(c)
    };
    let (sa, sb) = (sink(&a), sink(&b));
    sa.ensure_table(&spec(true)).await.unwrap();
    append(&sa, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap();
    assert_eq!(
        sb.held_tables().await.unwrap(),
        vec![],
        "a's markers aren't b's"
    );
    sb.ensure_table(&spec(true)).await.unwrap();
    assert!(sb.table_state(&items()).await.unwrap().marker.is_none());
    let keys: Vec<Value> = messages(&plain(), &markers)
        .into_iter()
        .map(|(k, _)| k.unwrap())
        .collect();
    assert_eq!(
        keys,
        [
            serde_json::json!([a, "public", "items"]),
            serde_json::json!([a, "public", "items"]),
            serde_json::json!([b, "public", "items"])
        ]
    );
    let admin: AdminClient<DefaultClientContext> = plain().create().unwrap();
    let default = format!("{a}._data_avalanche_markers");
    let metadata = admin
        .inner()
        .fetch_metadata(Some(&default), Duration::from_secs(10))
        .unwrap();
    assert!(
        metadata.topics().iter().all(|t| t.error().is_some()),
        "no default markers topic"
    );
    let restarted = sink(&a);
    let m = restarted
        .table_state(&items())
        .await
        .unwrap()
        .marker
        .unwrap();
    assert_eq!(m.committed_position, SourcePosition::Pg(Lsn(10)));
}

/// Another pipeline's transaction on the markers partition, left open: a record of pipeline
/// `owner`'s, sent and flushed, its commit not yet sent.
fn open_transaction(markers: &str, owner: &str) -> BaseProducer {
    let mut c = plain();
    c.set("transactional.id", unique("open"));
    let p: BaseProducer = c.create().unwrap();
    p.init_transactions(Duration::from_secs(20)).unwrap();
    p.begin_transaction().unwrap();
    let key = crate::marker_key(owner, &items());
    p.send(BaseRecord::to(markers).partition(0).key(&key).payload("{}"))
        .map_err(|(e, _)| e)
        .unwrap();
    p.flush(Duration::from_secs(20)).unwrap();
    p
}

#[tokio::test]
async fn another_pipeline_s_open_transaction_never_hides_a_newer_marker() {
    require_it!();
    let markers = format!("{}._data_avalanche_markers", unique("held"));
    let (a, b) = (unique("a"), unique("b"));
    let sink = |pipeline: &str| {
        let mut c = config(pipeline);
        c.markers_topic = Some(markers.clone());
        bound(c)
    };
    let sa = sink(&a);
    sa.ensure_table(&spec(true)).await.unwrap();
    append(&sa, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap();
    // Pipeline b's transaction opens on the markers partition; a commits after it.
    let open = open_transaction(&markers, &b);
    let later = log(&[(20, &[(INS, 2, "b")])]);
    append(&sa, later.clone(), 1).await.unwrap();
    // A fresh start of a can't read past b's open transaction: it waits, then says why.
    let fresh = sink(&a);
    *fresh.markers_timeout.lock().unwrap() = Duration::from_secs(3);
    match fresh.table_state(&items()).await {
        Err(SinkError::Transient { reason }) => {
            assert!(reason.contains("open transaction"), "{reason}");
        }
        other => panic!("a stale read: {other:?}"),
    }
    open.abort_transaction(Duration::from_secs(20)).unwrap();
    // Once it ends, a's latest marker is read, and the replay is skipped.
    let m = fresh.table_state(&items()).await.unwrap().marker.unwrap();
    assert_eq!(m.committed_position, SourcePosition::Pg(Lsn(20)));
    assert!(matches!(
        append(&fresh, later, 1).await.unwrap(),
        CommitOutcome::SkippedCovered
    ));
    assert_eq!(ops(&a), ["c 1", "c 2"]);
}

#[tokio::test]
async fn a_table_s_topic_doesn_t_move_when_the_template_changes() {
    require_it!();
    let prefix = unique("moved");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
    let mut c = config(&prefix);
    c.topic = "{prefix}.{table}".into();
    let moved = bound(c);
    let e = moved.ensure_table(&spec(true)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("doesn't change")),
        "{e}"
    );
    let e = append(&moved, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
}

#[tokio::test]
async fn a_compacted_topic_refuses_a_keyless_table_and_skips_a_truncate() {
    require_it!();
    let prefix = unique("compact");
    create_topic(
        &format!("{prefix}.public.items"),
        &[("cleanup.policy", "compact")],
    )
    .await;
    let s = bound(config(&prefix));
    let e = s.ensure_table(&spec(false)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("cleanup.policy")),
        "{e}"
    );
    s.ensure_table(&spec(true)).await.unwrap();
    let l = log(&[(10, &[(INS, 1, "a"), (TRUNC, 0, ""), (INS, 2, "b")])]);
    assert!(matches!(
        append(&s, l, 1).await.unwrap(),
        CommitOutcome::Committed { .. }
    ));
    assert_eq!(ops(&prefix), ["c 1", "c 2"], "no truncate");
    let m = s.table_state(&items()).await.unwrap().marker.unwrap();
    assert_eq!(m.committed_position, SourcePosition::Pg(Lsn(10)));
}

#[tokio::test]
async fn a_keyless_table_on_a_delete_topic_has_null_keys_and_a_truncate_message() {
    require_it!();
    let prefix = unique("keyless");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(false)).await.unwrap();
    let l = log_of(
        schema(false, false),
        &[(10, &[(INS, 1, "a"), (DEL, 1, "a"), (TRUNC, 0, "")])],
    );
    append(&s, l, 1).await.unwrap();
    let got = messages(&plain(), &format!("{prefix}.public.items"));
    let shape: Vec<(bool, String)> = got
        .iter()
        .map(|(k, v)| {
            (
                k.is_some(),
                v.as_ref().unwrap()["payload"]["op"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (false, "c".into()),
            (false, "d".into()),
            (false, "t".into())
        ],
        "no tombstone"
    );
}

#[tokio::test]
async fn tombstones_can_be_turned_off() {
    require_it!();
    let prefix = unique("notomb");
    let mut c = config(&prefix);
    c.tombstones = false;
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    append(&s, log(&[(10, &[(INS, 1, "a"), (DEL, 1, "")])]), 1)
        .await
        .unwrap();
    assert_eq!(ops(&prefix), ["c 1", "d 1"]);
}

#[tokio::test]
async fn an_oversized_message_halts_the_table_and_writes_nothing() {
    require_it!();
    let prefix = unique("size");
    let mut c = config(&prefix);
    c.max_message_bytes = 4096;
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    let big = "x".repeat(8192);
    let e = append(&s, log(&[(10, &[(INS, 1, &big)])]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("max_message_bytes")),
        "{e}"
    );
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    // The sink goes on: a small one commits.
    append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    assert_eq!(ops(&prefix), ["c 1"]);
}

#[tokio::test]
async fn a_marker_record_over_the_limit_halts_the_table_and_writes_nothing() {
    require_it!();
    let prefix = unique("widemarker");
    let mut c = config(&prefix);
    c.max_message_bytes = 4096;
    let markers_topic = c.markers_topic();
    // The table's topic exists, so its own limit isn't what refuses.
    create_topic(&format!("{prefix}.public.items"), &[]).await;
    let s = bound(c);
    let mut columns = vec![ColumnSchema::new("id", V::Int64, "bigint").not_null()];
    columns.extend((0..200).map(|i| {
        ColumnSchema::new(
            &format!("column_{i:03}_{}", "w".repeat(30)),
            V::Text,
            "text",
        )
    }));
    let wide = TableSchema::new(items(), columns, vec!["id".into()]).unwrap();
    let e = s
        .ensure_table(&TableSpec::new(&wide, vec![]).unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("marker record")
                && reason.contains("max_message_bytes")
                && reason.contains(&markers_topic)
                && reason.contains("a Kafka source with very many partitions")),
        "{e}"
    );
    assert!(!s.table_state(&items()).await.unwrap().exists, "no marker");
    assert!(
        messages(&plain(), &format!("{prefix}.public.items")).is_empty(),
        "nothing in the table's topic"
    );
    // The sink goes on: a narrow table commits.
    s.ensure_table(&spec(true)).await.unwrap();
    assert!(matches!(
        append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(ops(&prefix), ["c 1"]);
}

#[tokio::test]
async fn evolve_adds_a_column_and_a_drop_is_degraded() {
    require_it!();
    let prefix = unique("evolve");
    let s = bound(config(&prefix));
    s.ensure_table(&spec(true)).await.unwrap();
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
    let restarted = bound(config(&prefix));
    let schema = restarted
        .table_state(&items())
        .await
        .unwrap()
        .schema
        .unwrap();
    assert!(
        schema.field_with_name("note").is_ok(),
        "the marker keeps the added column"
    );
    let l = log_of(schema_with_note(), &[(10, &[(INS, 1, "a")])]);
    append(&restarted, l, 1).await.unwrap();
    let drop = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::DropColumn("note".into())],
    };
    assert!(matches!(
        restarted.evolve(&items(), &drop, 1).await.unwrap(),
        EvolveOutcome::Degraded { warning } if warning.contains("later messages")
    ));
}

fn schema_with_note() -> TableSchema {
    schema(true, true)
}

#[tokio::test]
async fn create_topics_off_refuses_a_missing_topic() {
    require_it!();
    let prefix = unique("nocreate");
    let mut c = config(&prefix);
    c.create_topics = false;
    let e = bound(c.clone())
        .ensure_table(&spec(true))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("markers topic"), "{e}");
    create_topic(&c.markers_topic(), &[("cleanup.policy", "compact")]).await;
    let e = bound(c.clone())
        .ensure_table(&spec(true))
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("create_topics is false")),
        "{e}"
    );
    create_topic(&format!("{prefix}.public.items"), &[]).await;
    bound(c).ensure_table(&spec(true)).await.unwrap();
}

#[tokio::test]
async fn a_markers_topic_that_isnt_compacted_is_refused() {
    require_it!();
    let prefix = unique("delmarkers");
    let c = config(&prefix);
    create_topic(&c.markers_topic(), &[("cleanup.policy", "delete")]).await;
    let e = bound(c).ensure_table(&spec(true)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("must be compact")),
        "{e}"
    );
}

#[tokio::test]
async fn a_markers_topic_that_also_deletes_is_refused() {
    require_it!();
    let prefix = unique("compactdelete");
    let c = config(&prefix);
    create_topic(&c.markers_topic(), &[("cleanup.policy", "compact,delete")]).await;
    let e = bound(c).ensure_table(&spec(true)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("cleanup.policy=compact,delete") && reason.contains("age out")),
        "{e}"
    );
}

#[tokio::test]
async fn two_tables_never_fill_the_template_to_one_topic() {
    require_it!();
    let prefix = unique("collide");
    let mut c = config(&prefix);
    c.topic = "{prefix}.{schema}_{table}".into();
    let s = bound(c);
    let first = TableRef::new("sales", "order_items");
    let second = TableRef::new("sales_order", "items");
    let spec_of =
        |t: &TableRef| TableSpec::new(&schema_of(t.clone(), false, true), vec![]).unwrap();
    s.ensure_table(&spec_of(&first)).await.unwrap();
    let topic = format!("{prefix}.sales_order_items");
    let e = s.ensure_table(&spec_of(&second)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("sales.order_items") && reason.contains(&topic)),
        "{e}"
    );
    assert!(!s.table_state(&second).await.unwrap().exists, "no marker");
    // The first table is untouched.
    s.ensure_table(&spec_of(&first)).await.unwrap();
    let l = log_of(
        schema_of(first.clone(), false, true),
        &[(10, &[(INS, 1, "a")])],
    );
    assert!(matches!(
        append(&s, l, 1).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(messages(&plain(), &topic).len(), 1);
}

/// The table page reads a table's facts and its columns at once, through one reader: one read
/// of the markers topic serves both. A later call reads it again.
#[tokio::test]
async fn a_reader_s_calls_made_at_once_share_one_markers_read() {
    require_it!();
    let prefix = unique("oneread");
    let w = bound(config(&prefix));
    w.ensure_table(&spec(true)).await.unwrap();
    append(&w, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    let r = KafkaSink::reader(config(&prefix));
    let reads = || r.markers_reads.load(std::sync::atomic::Ordering::Relaxed);
    let t = items();
    let (facts, state) = tokio::join!(r.facts(&t), r.table_state(&t));
    assert_eq!(facts.unwrap().unwrap().version, 1);
    assert!(state.unwrap().schema.is_some(), "the marker's columns");
    assert_eq!(reads(), 1, "one read for both");
    assert_eq!(r.facts(&items()).await.unwrap().unwrap().version, 1);
    assert_eq!(reads(), 2, "a later call reads again");
}

/// A read that failed (another pipeline's open transaction holds the markers topic) is not kept:
/// the next call reads again, and succeeds once the cause is gone.
#[tokio::test]
async fn a_reader_s_failed_markers_read_is_not_kept() {
    require_it!();
    let markers = format!("{}._data_avalanche_markers", unique("failed"));
    let (a, b) = (unique("a"), unique("b"));
    let with = |pipeline: &str| {
        let mut c = config(pipeline);
        c.markers_topic = Some(markers.clone());
        c
    };
    let w = bound(with(&a));
    w.ensure_table(&spec(true)).await.unwrap();
    append(&w, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    let open = open_transaction(&markers, &b);
    append(&w, log(&[(20, &[(INS, 2, "b")])]), 1).await.unwrap();
    let r = KafkaSink::reader(with(&a));
    *r.markers_timeout.lock().unwrap() = Duration::from_secs(3);
    let reads = || r.markers_reads.load(std::sync::atomic::Ordering::Relaxed);
    let e = r.facts(&items()).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Transient { reason } if reason.contains("open transaction")),
        "{e}"
    );
    assert_eq!(reads(), 1);
    open.abort_transaction(Duration::from_secs(20)).unwrap();
    assert_eq!(r.facts(&items()).await.unwrap().unwrap().version, 2);
    assert_eq!(
        reads(),
        2,
        "the failed read wasn't kept: the next call read again"
    );
}

#[tokio::test]
async fn the_reader_never_fences_the_writer() {
    require_it!();
    let prefix = unique("reader");
    let w = bound(config(&prefix));
    let r = KafkaSink::reader(config(&prefix));
    assert!(
        r.held_tables().await.unwrap().is_empty(),
        "no markers topic yet"
    );
    w.ensure_table(&spec(true)).await.unwrap();
    append(&w, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    assert_eq!(r.facts(&items()).await.unwrap().unwrap().version, 1);
    assert_eq!(r.held_tables().await.unwrap(), vec![items()]);
    assert!(matches!(
        append(&w, log(&[(20, &[(INS, 2, "b")])]), 1).await.unwrap(),
        CommitOutcome::Committed { version: 2, .. }
    ));
    // Read afresh: the transaction's markers land after the commit's answer, so the read is
    // asked again for a while.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let version = r.facts(&items()).await.unwrap().unwrap().version;
        if version == 2 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "still version {version} after 10 s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // It doesn't write either: a producer would fence the writer.
    let e = r.ensure_table(&spec(true)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("reader")),
        "{e}"
    );
    let e = append(&r, log(&[(30, &[(INS, 3, "c")])]), 1)
        .await
        .unwrap_err();
    assert!(matches!(&e, SinkError::Permanent { .. }), "{e}");
    assert!(matches!(
        append(&w, log(&[(30, &[(INS, 3, "c")])]), 1).await.unwrap(),
        CommitOutcome::Committed { version: 3, .. }
    ));
}

fn tls_file(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-infra/.tls/kafka")
        .join(name);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{name} from test-infra/.tls/kafka (is kafka up?): {e}"))
}

#[tokio::test]
async fn each_security_protocol_commits() {
    require_it!();
    let sasl = |mechanism| Sasl {
        mechanism,
        user: "avalanche".into(),
        password: "avalanche".into(),
    };
    let cases: [(&str, u16, Security, Option<Sasl>, bool); 4] = [
        (
            "saslplain",
            59093,
            Security::SaslPlaintext,
            Some(sasl(SaslMechanism::Plain)),
            false,
        ),
        (
            "scram",
            59093,
            Security::SaslPlaintext,
            Some(sasl(SaslMechanism::ScramSha512)),
            false,
        ),
        ("mtls", 59094, Security::Ssl, None, true),
        (
            "saslssl",
            59095,
            Security::SaslSsl,
            Some(sasl(SaslMechanism::ScramSha512)),
            false,
        ),
    ];
    for (name, port, security, sasl, client_cert) in cases {
        let prefix = unique(name);
        let mut c = KafkaSinkConfig::new(&prefix, &prefix, vec![format!("localhost:{port}")]);
        c.client.security = security;
        c.client.sasl = sasl;
        if matches!(security, Security::Ssl | Security::SaslSsl) {
            c.client.tls.ca = Some(tls_file("ca.crt"));
            if client_cert {
                c.client.tls.cert = Some(tls_file("client.crt"));
                c.client.tls.key = Some(tls_file("client.key"));
            }
        }
        let s = bound(c);
        s.ensure_table(&spec(true))
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}

#[tokio::test]
async fn a_wrong_password_is_named_in_the_reason() {
    require_it!();
    let prefix = unique("badpw");
    let mut c = KafkaSinkConfig::new(&prefix, &prefix, vec!["localhost:59093".into()]);
    c.client.security = Security::SaslPlaintext;
    c.client.sasl = Some(Sasl {
        mechanism: SaslMechanism::ScramSha512,
        user: "avalanche".into(),
        password: "wrong".into(),
    });
    let e = bound(c).ensure_table(&spec(true)).await.unwrap_err();
    assert!(e.is_transient(), "{e}");
    assert!(e.to_string().contains("uthentication"), "{e}");
    assert!(
        !e.to_string().contains("wrong"),
        "no password in the reason: {e}"
    );
}
