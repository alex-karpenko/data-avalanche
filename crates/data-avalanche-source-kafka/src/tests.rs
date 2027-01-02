//! The connector against the test broker (`DATA_AVALANCHE_IT`, test-infra's `kafka`, PLAINTEXT
//! on 59092), with a JSON test decoder standing in for M21c's: a message's value is
//! `{"op": "c"|"u"|"d", "id": n, "v": text}`, a tombstone a skip.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use data_avalanche_codec::decode::{DecodeOptions, Envelope};
use data_avalanche_config::{FingerprintKey, OffsetResetAction, Pipeline, SnapshotMode, load_str};
use data_avalanche_core::position::{KafkaOffsets, PartitionOffset};
use data_avalanche_core::{
    ChangeStream, Checkpoint, ColumnSchema, ColumnValue as C, ColumnValueType as V, HaltReason,
    HaltedTables, Op, Replay, ResolvedTables, Row, ServerIdentity, SnapshotReason, SourceConnector,
    SourceDetail, SourceEngine, SourceError, SourceOrigin, SourcePosition, SourceSeq, StartPlan,
    StreamItem, TableRef, TableSchema,
};
use data_avalanche_testkit::require_it;
use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use serde_json::{Value, json};

use crate::connector::Live;
use crate::{
    DecodeFailure, Decoded, Decoder, KafkaConnector, Newest, OFFSET_OUT_OF_RANGE, RawMessage,
    Reading, SOURCE_CHANGED,
};

const BROKER: &str = "localhost:59092";
const T: Duration = Duration::from_secs(30);

/// The test tables: `id` (the key) and `v`.
struct Json;

fn schema_of(table: &TableRef) -> TableSchema {
    TableSchema::new(
        table.clone(),
        vec![
            ColumnSchema::new("id", V::Int64, "bigint").not_null(),
            ColumnSchema::new("v", V::Text, "text"),
        ],
        vec!["id".into()],
    )
    .unwrap()
}

#[async_trait]
impl Decoder for Json {
    async fn schema(
        &self,
        table: &TableRef,
        _topic: &str,
        _newest: Newest<'_>,
    ) -> Result<Option<TableSchema>, SourceError> {
        if table.name.starts_with("unknown") {
            return Err(SourceError::TableHalt {
                table: table.clone(),
                reason: HaltReason::NotReplicable {
                    reason: "no schema".into(),
                },
            });
        }
        Ok(Some(schema_of(table)))
    }

    async fn decode(&self, _s: &TableSchema, m: &RawMessage<'_>) -> Result<Reading, DecodeFailure> {
        let Some(value) = m.value else {
            return Ok(Reading::of(Decoded::Skip));
        };
        let v: Value = serde_json::from_slice(value).map_err(|e| {
            DecodeFailure::Halt(HaltReason::NotReplicable {
                reason: format!("not JSON: {e}"),
            })
        })?;
        let row = |with_v: bool| {
            let mut r = vec![("id".to_owned(), C::Int64(v["id"].as_i64().unwrap_or(0)))];
            if with_v {
                r.push((
                    "v".to_owned(),
                    v["v"].as_str().map_or(C::Null, |s| C::Text(s.into())),
                ));
            }
            Row(r)
        };
        Ok(Reading::of(match v["op"].as_str() {
            Some("c") => Decoded::Change {
                op: Op::Insert,
                before: None,
                after: Some(row(true)),
                commit_ts_micros: None,
            },
            Some("u") => Decoded::Change {
                op: Op::Update,
                before: None,
                after: Some(row(true)),
                commit_ts_micros: None,
            },
            Some("d") => Decoded::Change {
                op: Op::Delete,
                before: Some(row(false)),
                after: None,
                commit_ts_micros: None,
            },
            Some("t") => Decoded::Truncate {
                commit_ts_micros: None,
            },
            _ => {
                return Err(DecodeFailure::Halt(HaltReason::NotReplicable {
                    reason: "no op".into(),
                }));
            }
        }))
    }
}

/// A run's own name.
fn unique(name: &str) -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}{n:x}")
}

/// The pipeline of topic prefix `prefix`; `extra` lines go into `source.kafka`.
fn pipeline(prefix: &str, include: &str, extra: &str) -> Pipeline {
    pipeline_at(&[BROKER], "10s", prefix, include, extra)
}

/// [`pipeline`] on `brokers`, its commands timed out after `command`.
fn pipeline_at(
    brokers: &[&str],
    command: &str,
    prefix: &str,
    include: &str,
    extra: &str,
) -> Pipeline {
    let sink = "sink: { type: delta, bucket: lake }";
    pipeline_into(brokers, command, prefix, include, extra, sink)
}

/// [`pipeline_at`] into another `sink`, its lines.
fn pipeline_into(
    brokers: &[&str],
    command: &str,
    prefix: &str,
    include: &str,
    extra: &str,
    sink: &str,
) -> Pipeline {
    let brokers = brokers
        .iter()
        .map(|b| format!("{b:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let yaml = format!(
        r#"
config_version: 1
globals:
  state: {{ bucket: state }}
pipelines:
  p:
    id: {prefix}
    source:
      type: kafka
      timeouts: {{ command: {command} }}
      kafka:
        brokers: [{brokers}]
        security_protocol: plaintext
        prefix: {prefix}
        heartbeat: 1s
{extra}
    tables: {{ include: ["{include}"] }}
    {sink}
"#
    );
    load_str(
        &yaml,
        &BTreeMap::new(),
        &FingerprintKey::from_bytes([1; 32]),
    )
    .unwrap_or_else(|r| panic!("test pipeline: {r:?}"))
    .config
    .pipelines
    .into_values()
    .next()
    .unwrap()
}

fn connector(p: &Pipeline) -> KafkaConnector {
    KafkaConnector::new(p, Arc::new(Json)).unwrap()
}

fn admin() -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", BROKER)
        .create()
        .unwrap()
}

async fn create(topic: &str, partitions: i32) {
    create_with(topic, partitions, &[]).await;
}

/// [`create`] with topic settings.
async fn create_with(topic: &str, partitions: i32, settings: &[(&str, &str)]) {
    let mut new = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    for (k, v) in settings {
        new = new.set(k, v);
    }
    let r = admin()
        .create_topics(&[new], &AdminOptions::new().request_timeout(Some(T)))
        .await
        .unwrap();
    for r in r {
        r.unwrap();
    }
}

async fn delete(topic: &str) {
    let _ = admin()
        .delete_topics(&[topic], &AdminOptions::new().request_timeout(Some(T)))
        .await;
}

fn producer() -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", BROKER)
        .set("enable.idempotence", "true")
        .create()
        .unwrap()
}

/// A transactional producer, its transactions initialized.
fn transactional_producer(prefix: &str) -> FutureProducer {
    let p: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", BROKER)
        .set("transactional.id", format!("{prefix}-tx"))
        .create()
        .unwrap();
    p.init_transactions(T).unwrap();
    p
}

/// Waits (30 s at most) until a `read_committed` read of partition 0 of `topic` sees `n`
/// messages: `commit_transaction` returns before the partition's commit marker lands, and until
/// it does the last stable offset is behind the messages.
async fn committed(topic: &str, n: usize) {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", BROKER)
        .set("group.id", format!("{topic}-committed"))
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&tpl).unwrap();
    let (mut seen, until) = (0, std::time::Instant::now() + Duration::from_secs(30));
    while seen < n {
        assert!(
            std::time::Instant::now() < until,
            "{topic}: {seen} of {n} committed"
        );
        if matches!(consumer.poll(Duration::from_millis(200)), Some(Ok(_))) {
            seen += 1;
        }
    }
}

async fn send(p: &FutureProducer, topic: &str, partition: i32, value: Value) {
    p.send(
        FutureRecord::to(topic)
            .partition(partition)
            .key(&value["id"].to_string())
            .payload(&value.to_string()),
        T,
    )
    .await
    .map_err(|(e, _)| e)
    .unwrap();
}

/// Items until `n` of them are changes or replay chunks, and through the `Commit` of the last
/// change's transaction; a 30 s deadline that passes first fails.
async fn take(s: &mut Box<dyn ChangeStream>, n: usize) -> Vec<StreamItem> {
    let mut out = Vec::new();
    let mut seen = 0;
    let mut open = false;
    let deadline = tokio::time::Instant::now() + T;
    while seen < n || open {
        let item = tokio::time::timeout_at(deadline, s.next())
            .await
            .unwrap_or_else(|_| panic!("timed out after {out:#?}"))
            .unwrap();
        match &item {
            StreamItem::Change(_) => seen += 1,
            StreamItem::Replay(_) => seen += 1,
            StreamItem::Begin { .. } => open = true,
            StreamItem::Commit(_) => open = false,
            _ => {}
        }
        out.push(item);
    }
    out
}

fn ids(items: &[StreamItem]) -> Vec<i64> {
    let id = |r: &Row| match r.get("id") {
        Some(C::Int64(i)) => *i,
        other => panic!("{other:?}"),
    };
    items
        .iter()
        .filter_map(|i| match i {
            StreamItem::Change(e) => Some(id(e.after.as_ref().or(e.before.as_ref()).unwrap())),
            _ => None,
        })
        .collect()
}

fn last_commit(items: &[StreamItem]) -> SourcePosition {
    items
        .iter()
        .rev()
        .find_map(|i| match i {
            StreamItem::Commit(c) => Some(c.commit_pos.clone()),
            _ => None,
        })
        .expect("a commit")
}

/// The next `n` items, whatever they are; a 30 s deadline that passes first fails.
async fn items(s: &mut Box<dyn ChangeStream>, n: usize) -> Vec<StreamItem> {
    let deadline = tokio::time::Instant::now() + T;
    let mut out = Vec::new();
    while out.len() < n {
        let item = tokio::time::timeout_at(deadline, s.next())
            .await
            .unwrap_or_else(|_| panic!("timed out after {out:#?}"))
            .unwrap();
        out.push(item);
    }
    out
}

fn kafka(p: &SourcePosition) -> &KafkaOffsets {
    match p {
        SourcePosition::Kafka(k) => k,
        other => panic!("{other:?}"),
    }
}

fn at(next: u64, fingerprint: Option<i64>) -> PartitionOffset {
    PartitionOffset { next, fingerprint }
}

/// A message without a value: a tombstone.
async fn send_tombstone(p: &FutureProducer, topic: &str, partition: i32) {
    p.send(
        FutureRecord::<str, str>::to(topic)
            .partition(partition)
            .key("1"),
        T,
    )
    .await
    .map_err(|(e, _)| e)
    .unwrap();
}

/// A message whose value isn't JSON: the test decoder halts its table.
async fn send_garbage(p: &FutureProducer, topic: &str, partition: i32) {
    p.send(
        FutureRecord::to(topic)
            .partition(partition)
            .key("1")
            .payload("not json"),
        T,
    )
    .await
    .map_err(|(e, _)| e)
    .unwrap();
}

/// The heartbeat's read (`retained`) asks the cluster: one that doesn't answer is a transient
/// failure, which the session's watchdog counts (hermetic: nothing listens on the port).
#[tokio::test]
async fn a_cluster_that_doesn_t_answer_fails_the_heartbeat_s_read() {
    let c = connector(&pipeline_at(
        &["127.0.0.1:1"],
        "2s",
        "kgone",
        "public.*",
        "",
    ));
    let e = c.retained().await.unwrap_err();
    assert!(e.is_transient(), "{e}");
}

/// A reload's heartbeat, commit_offsets, offset_reset_action and table patterns reach the
/// running connector; the topic template, restart-only, stays, and what isn't a pipeline is
/// ignored (hermetic: nothing connects).
#[test]
fn a_reload_reaches_the_reloadable_settings() {
    let p = pipeline("kreload", "public.*", "");
    let c = connector(&p);
    let mut next = p.clone();
    let k = next.source.kafka.as_mut().unwrap();
    k.heartbeat = Duration::from_secs(7);
    k.commit_offsets = false;
    k.offset_reset_action = OffsetResetAction::ReSnapshot;
    k.topic = "other.{schema}.{table}".into();
    next.tables.include = vec!["public.*".into(), "sales.*".into()];
    next.tables.exclude = vec!["public.tmp".into()];
    c.reconfigure(&next);
    let live = Live {
        heartbeat: Duration::from_secs(7),
        commit_offsets: false,
        offset_reset_action: OffsetResetAction::ReSnapshot,
        include: vec!["public.*".into(), "sales.*".into()],
        exclude: vec!["public.tmp".into()],
    };
    assert_eq!(c.live(), live);
    assert_eq!(
        c.topic(&TableRef::new("public", "orders")),
        "kreload.public.orders"
    );
    c.reconfigure(&next.source);
    assert_eq!(c.live(), live, "a source block isn't a pipeline");
}

/// DA-SRC-50: a table's own part of a position is its topic's partitions.
#[test]
fn a_table_s_own_part_is_its_topic_s() {
    let c = connector(&pipeline("kown", "public.*", ""));
    let mut whole = KafkaOffsets::new();
    whole.set("kown.public.orders", 0, at(3, Some(7)));
    whole.set("kown.public.orders", 1, at(4, None));
    let own = SourcePosition::Kafka(whole.clone());
    whole.set("kown.public.items", 0, at(9, None));
    let whole = SourcePosition::Kafka(whole);
    let part = |t: &str| c.own_part(&TableRef::new("public", t), &whole);
    assert_eq!(part("orders"), own);
    assert_eq!(part("none"), SourcePosition::Kafka(KafkaOffsets::new()));
}

#[tokio::test]
async fn the_preflight_names_the_cluster_and_resolve_finds_the_template_s_topics() {
    require_it!();
    let prefix = unique("kres");
    let (orders, items, other) = (
        format!("{prefix}.public.orders"),
        format!("{prefix}.sales.items"),
        format!("{prefix}.public.unknown_x"),
    );
    for t in [&orders, &items, &other] {
        create(t, 1).await;
    }
    create(&format!("{prefix}._data_avalanche_markers"), 1).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let pre = c.preflight().await.unwrap();
    assert!(
        matches!(&pre.server, Some(ServerIdentity::Kafka { cluster_id }) if !cluster_id.is_empty()),
        "{pre:?}"
    );
    // The Kafka sink's `source` block: the engine and the topics (M21h).
    assert_eq!(
        pre.origin,
        Some(SourceOrigin {
            engine: SourceEngine::Kafka,
            server_id: None,
            binlog_base: None,
            topics: Some(format!("{prefix}.{{schema}}.{{table}}")),
        }),
    );
    let r = c.resolve_tables().await.unwrap();
    let names: Vec<String> = r.tables.iter().map(|t| t.table().to_string()).collect();
    assert_eq!(names, ["public.orders"], "{r:?}");
    assert_eq!(r.halted.len(), 1, "unknown_x has no schema: {r:?}");
    assert_eq!(r.halted[0].0, TableRef::new("public", "unknown_x"));
    for t in [&orders, &items, &other] {
        delete(t).await;
    }
    delete(&format!("{prefix}._data_avalanche_markers")).await;
}

#[tokio::test]
async fn a_first_start_replays_the_topic_then_streams_it() {
    require_it!();
    let prefix = unique("kfirst");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 2).await;
    let p = producer();
    for i in 0..5 {
        send(&p, &topic, i % 2, json!({"op": "c", "id": i, "v": "a"})).await;
    }
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let prepared = c.prepare(None, std::slice::from_ref(&table)).await.unwrap();
    let StartPlan::Snapshot { from, reason } = prepared.plan else {
        panic!("{prepared:?}")
    };
    assert_eq!(reason, SnapshotReason::FirstStart);
    let SourcePosition::Kafka(ends) = &from else {
        panic!()
    };
    assert_eq!((ends.next(&topic, 0), ends.next(&topic, 1)), (3, 2));
    let replay = Replay {
        schema: schema_of(&table),
        after: None,
        then_stream: true,
        limit: 2,
    };
    // As the session calls it: a table streamed after its replay is in `tables` too.
    let mut s = c
        .open_replaying(
            &Checkpoint::from(from.clone()),
            &[schema_of(&table)],
            &[replay],
        )
        .await
        .unwrap();
    // 5 events in chunks of at most 2, then the empty last one.
    let mut got = Vec::new();
    loop {
        let item = take(&mut s, 1).await.pop().unwrap();
        let StreamItem::Replay(chunk) = item else {
            panic!("{item:?} before the last chunk")
        };
        assert!(chunk.events.len() <= 2);
        if chunk.next.is_none() {
            assert!(chunk.events.is_empty());
            break;
        }
        got.extend(chunk.events.iter().map(|e| e.after.clone().unwrap()));
    }
    assert_eq!(got.len(), 5);
    // Each partition's replay ended on its message before the position, whose timestamp the
    // position takes (R12).
    let [StreamItem::KeepAlive(fingerprinted)] = &items(&mut s, 1).await[..] else {
        panic!("no keep-alive after the replay")
    };
    for p in 0..2 {
        assert!(
            kafka(fingerprinted)
                .get(&topic, p)
                .unwrap()
                .fingerprint
                .is_some(),
            "{fingerprinted}"
        );
    }
    // Then the live changes, each one transaction, at the whole position.
    send(&p, &topic, 1, json!({"op": "u", "id": 1, "v": "b"})).await;
    let items = take(&mut s, 1).await;
    assert!(
        matches!(&items[..], [StreamItem::Begin { .. }, StreamItem::Change(e), StreamItem::Commit(_)] if e.op == Op::Update),
        "{items:#?}"
    );
    let SourcePosition::Kafka(at) = last_commit(&items) else {
        panic!()
    };
    assert_eq!((at.next(&topic, 0), at.next(&topic, 1)), (3, 3));
    assert!(at.get(&topic, 1).unwrap().fingerprint.is_some());
    s.close().await.unwrap();
    delete(&topic).await;
}

#[tokio::test]
async fn a_restart_resumes_after_its_checkpoint() {
    require_it!();
    let prefix = unique("kresume");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let pl = pipeline(&prefix, "public.*", "");
    let c = connector(&pl);
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let p = producer();
    for i in 0..3 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let items = take(&mut s, 3).await;
    assert_eq!(ids(&items), [0, 1, 2]);
    let at = last_commit(&items);
    s.close().await.unwrap();
    send(&p, &topic, 0, json!({"op": "c", "id": 3})).await;
    let cp = Checkpoint {
        position: at,
        server: c.preflight().await.unwrap().server,
    };
    let prepared = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.added.is_empty());
    let mut s = c.open_stream(&cp, &[schema_of(&table)]).await.unwrap();
    assert_eq!(ids(&take(&mut s, 1).await), [3]);
    s.close().await.unwrap();
    delete(&topic).await;
}

#[tokio::test]
async fn a_topic_created_again_is_another_source() {
    require_it!();
    let prefix = unique("kagain");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let table = TableRef::new("public", "orders");
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let p = producer();
    for i in 0..3 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let cp = Checkpoint {
        position: last_commit(&take(&mut s, 3).await),
        server: c.preflight().await.unwrap().server,
    };
    s.close().await.unwrap();
    delete(&topic).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    create(&topic, 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    for i in 10..20 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let e = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.starts_with(&format!("{SOURCE_CHANGED}: "))),
        "{e:?}"
    );
    let again = connector(&pipeline(
        &prefix,
        "public.*",
        "        offset_reset_action: re_snapshot",
    ));
    let prepared = again
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert!(
        matches!(
            &prepared.plan,
            StartPlan::Snapshot {
                reason: SnapshotReason::SourceChanged,
                ..
            }
        ),
        "{prepared:?}"
    );
    delete(&topic).await;
}

#[tokio::test]
async fn an_offset_retention_deleted_is_out_of_range() {
    require_it!();
    let prefix = unique("krange");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    for i in 0..6 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let mut stored = KafkaOffsets::new();
    stored.set(
        &topic,
        0,
        data_avalanche_core::position::PartitionOffset {
            next: 2,
            fingerprint: None,
        },
    );
    // A topic the config leaves out: a recovery keeps its offset (DA-SRC-51).
    let out = format!("{prefix}.public.out");
    stored.set(&out, 0, at(2, Some(7)));
    let mut del = TopicPartitionList::new();
    del.add_partition_offset(&topic, 0, Offset::Offset(4))
        .unwrap();
    admin()
        .delete_records(&del, &AdminOptions::new().request_timeout(Some(T)))
        .await
        .unwrap();
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: c.preflight().await.unwrap().server,
    };
    let table = TableRef::new("public", "orders");
    let e = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.starts_with(&format!("{OFFSET_OUT_OF_RANGE}: "))),
        "{e:?}"
    );
    // Under re_snapshot the start recovers: each partition from its end, the table replayed.
    let again = connector(&pipeline(
        &prefix,
        "public.*",
        "        offset_reset_action: re_snapshot",
    ));
    let prepared = again
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    let StartPlan::Snapshot {
        from: SourcePosition::Kafka(ends),
        reason: SnapshotReason::PositionLost,
    } = &prepared.plan
    else {
        panic!("{prepared:?}")
    };
    assert_eq!(ends.next(&topic, 0), 6);
    assert_eq!(ends.get(&out, 0), Some(&at(2, Some(7))));
    assert!(
        prepared
            .warnings
            .iter()
            .any(|w| w.ends_with("the topics are read again from their start")),
        "{prepared:?}"
    );
    // A stream opened there anyway loses its position, which the error names.
    let mut s = c.open_stream(&cp, &[schema_of(&table)]).await.unwrap();
    let e = tokio::time::timeout(T, s.next())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&e, SourceError::PositionUnreachable { position, .. } if *position == cp.position.to_string()),
        "{e:?}"
    );
    s.close().await.unwrap();
    // The position lost mid-stream: under error the reset halts, as the start does; under
    // re_snapshot the topic the stream read is at its end.
    let e = c.reset_position(&cp).await.unwrap_err();
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.starts_with(&format!("{OFFSET_OUT_OF_RANGE}: "))
            && m.contains(&format!("{topic}/0 at offset 2 is outside its log (4..6)"))
            && m.ends_with("set source.kafka.offset_reset_action: re_snapshot to read the topics again from their start")),
        "{e:?}"
    );
    let s = again.open_stream(&cp, &[schema_of(&table)]).await.unwrap();
    s.close().await.unwrap();
    let reset = again.reset_position(&cp).await.unwrap();
    let reset = kafka(&reset.position);
    assert_eq!(reset.next(&topic, 0), 6);
    assert_eq!(reset.get(&out, 0), Some(&at(2, Some(7))));
    delete(&topic).await;
}

/// A table streams while another replays: its change comes before the replay's last chunk. The
/// replayed table's own live change waits for that chunk, and comes once. Each replayed
/// partition ends with a committed transaction, so its replay ends only at the stream's position
/// tick (only the transaction's marker is left past its last message, K8a).
#[tokio::test]
async fn a_table_streams_while_another_replays_and_the_replayed_one_waits() {
    require_it!();
    let prefix = unique("kmix");
    let (live, replayed) = (
        format!("{prefix}.public.live"),
        format!("{prefix}.public.replayed"),
    );
    create(&live, 1).await;
    create(&replayed, 2).await;
    let p = producer();
    for i in 0..38 {
        send(&p, &replayed, i % 2, json!({"op": "c", "id": i})).await;
    }
    let tx = transactional_producer(&prefix);
    tx.begin_transaction().unwrap();
    for i in 38..40 {
        send(&tx, &replayed, i % 2, json!({"op": "c", "id": i})).await;
    }
    tx.commit_transaction(T).unwrap();
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let (lt, rt) = (
        TableRef::new("public", "live"),
        TableRef::new("public", "replayed"),
    );
    let prepared = c.prepare(None, &[lt.clone(), rt.clone()]).await.unwrap();
    let StartPlan::Snapshot { from, .. } = prepared.plan else {
        panic!()
    };
    // As the session calls it: the replayed table, streamed after, is in `tables` too.
    let mut s = c
        .open_replaying(
            &Checkpoint::from(from),
            &[schema_of(&lt), schema_of(&rt)],
            &[Replay {
                schema: schema_of(&rt),
                after: None,
                then_stream: true,
                limit: 4,
            }],
        )
        .await
        .unwrap();
    // While it replays: a live change of each table.
    send(&p, &live, 0, json!({"op": "c", "id": 100})).await;
    send(&p, &replayed, 0, json!({"op": "u", "id": 0, "v": "after"})).await;
    let mut saw_last = false;
    let mut replayed_events = 0;
    let mut live_before_last = Vec::new();
    let mut replayed_live = Vec::new();
    let deadline = tokio::time::Instant::now() + T;
    while !(saw_last && replayed_live.len() == 1 && live_before_last.len() == 1) {
        let item = tokio::time::timeout_at(deadline, s.next())
            .await
            .unwrap()
            .unwrap();
        match item {
            StreamItem::Replay(c) => {
                assert!(!saw_last, "a chunk after the last");
                assert!(c.events.len() <= 4, "{c:?}");
                replayed_events += c.events.len();
                saw_last = c.next.is_none();
            }
            StreamItem::Change(e) if e.table == lt => live_before_last.push(!saw_last),
            StreamItem::Change(e) => {
                assert!(
                    saw_last,
                    "a live change of the replaying table before its last chunk"
                );
                replayed_live.push(e.op);
            }
            _ => {}
        }
    }
    assert_eq!(replayed_events, 40, "every message replayed");
    assert_eq!(
        live_before_last,
        [true],
        "the streamed table's change came before the replay's last chunk"
    );
    assert_eq!(replayed_live, [Op::Update]);
    // Nothing more: the replayed table's update came once.
    let drain = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(item) = tokio::time::timeout_at(drain, s.next()).await {
        let item = item.unwrap();
        assert!(
            !matches!(item, StreamItem::Change(_) | StreamItem::Replay(_)),
            "{item:?} after the update"
        );
    }
    s.close().await.unwrap();
    delete(&live).await;
    delete(&replayed).await;
}

#[tokio::test]
async fn a_dump_replays_and_isn_t_streamed_after() {
    require_it!();
    let prefix = unique("kdump");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    for i in 0..3 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let prepared = c.prepare(None, std::slice::from_ref(&table)).await.unwrap();
    let StartPlan::Snapshot { from, .. } = prepared.plan else {
        panic!()
    };
    let mut s = c
        .open_replaying(
            &Checkpoint::from(from),
            &[],
            &[Replay {
                schema: schema_of(&table),
                after: None,
                then_stream: false,
                limit: 10,
            }],
        )
        .await
        .unwrap();
    let items = take(&mut s, 2).await;
    assert!(
        matches!(&items[..], [StreamItem::Replay(a), StreamItem::Replay(b)] if a.events.len() == 3 && b.next.is_none()),
        "{items:#?}"
    );
    send(&p, &topic, 0, json!({"op": "c", "id": 9})).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(3), s.next())
            .await
            .is_err(),
        "nothing after a dump's replay"
    );
    // The stream no longer reads the dumped topic: the source's current position leaves it out,
    // so a frontier that doesn't move on it still passes it (I1).
    let current = c.current_position().await.unwrap();
    assert!(kafka(&current).topic(&topic).is_none(), "{current}");
    s.close().await.unwrap();
    delete(&topic).await;
}

/// DA-SRC-49: a table that isn't streamed after its replay (a dump, a job's copy of one outside the
/// config) is copied to its topic's end each time, not to where its last copy ended, on every
/// partition; the position names the new ends once the copy ends.
#[tokio::test]
async fn a_second_dump_copies_what_came_since_the_first() {
    require_it!();
    let prefix = unique("kdump2");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 2).await;
    let p = producer();
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let mut from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    for (round, sent, ends) in [(1, [2, 1], [2, 1]), (2, [1, 1], [3, 2])] {
        for (partition, n) in (0..).zip(sent) {
            for i in 0..n {
                send(
                    &p,
                    &topic,
                    partition,
                    json!({"op": "c", "id": round * 10 + i}),
                )
                .await;
            }
        }
        let mut s = c
            .open_replaying(&from, &[], &[dump_of(&table, None, 10)])
            .await
            .unwrap();
        let out = items(&mut s, 3).await;
        let [
            StreamItem::Replay(rows),
            StreamItem::Replay(last),
            StreamItem::KeepAlive(position),
        ] = &out[..]
        else {
            panic!("round {round}: {out:#?}")
        };
        assert_eq!(kafka(position).next(&topic, 0), ends[0], "round {round}");
        assert_eq!(kafka(position).next(&topic, 1), ends[1], "round {round}");
        assert_eq!(
            rows.events.len() as u64,
            ends[0] + ends[1],
            "round {round}: every message"
        );
        assert!(last.next.is_none());
        s.close().await.unwrap();
        from = Checkpoint::from(position.clone());
    }
    delete(&topic).await;
}

/// A replay of a table that isn't streamed after it.
fn dump_of(table: &TableRef, after: Option<String>, limit: usize) -> Replay {
    Replay {
        schema: schema_of(table),
        after,
        then_stream: false,
        limit,
    }
}

/// The items through the last chunk of a replay.
async fn through_last(s: &mut Box<dyn ChangeStream>) -> Vec<StreamItem> {
    let mut out = Vec::new();
    loop {
        out.extend(items(s, 1).await);
        if matches!(out.last(), Some(StreamItem::Replay(c)) if c.next.is_none()) {
            return out;
        }
    }
}

/// The stream brings nothing more for a while.
async fn quiet(s: &mut Box<dyn ChangeStream>) {
    let next = tokio::time::timeout(Duration::from_secs(2), s.next()).await;
    assert!(next.is_err(), "{next:?}");
}

/// DA-SRC-49: a copy's topic moves in the position when the copy ends, not when it opens, so one
/// cut short leaves it where the last finished copy ended. Resumed after its cursor, it ends at
/// the log's end now. Streamed instead (the config takes the table), it goes on live from the
/// cursor, and the position takes the cursor at the open.
#[tokio::test]
async fn a_copy_moves_its_topic_s_offset_only_when_it_ends() {
    require_it!();
    let prefix = unique("kdumpcut");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let send_up_to = async |from: u64, to: u64| {
        for i in from..to {
            send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
        }
    };
    send_up_to(0, 3).await;
    let mut at = KafkaOffsets::new();
    at.set(
        &topic,
        0,
        PartitionOffset {
            next: 3,
            fingerprint: None,
        },
    );
    let from = Checkpoint::from(SourcePosition::Kafka(at));
    send_up_to(3, 5).await;

    let mut s = c
        .open_replaying(&from, &[], &[dump_of(&table, None, 2)])
        .await
        .unwrap();
    let out = items(&mut s, 1).await;
    let [StreamItem::Replay(first)] = &out[..] else {
        panic!("no position before the copy ends: {out:#?}")
    };
    let cursor = first.next.clone();
    assert_eq!(cursor.as_deref(), Some("0=2"));
    s.close().await.unwrap();

    send_up_to(5, 7).await;
    let mut s = c
        .open_replaying(&from, &[], &[dump_of(&table, cursor, 10)])
        .await
        .unwrap();
    let out = through_last(&mut s).await;
    let [StreamItem::Replay(rest), StreamItem::Replay(_)] = &out[..] else {
        panic!("{out:#?}")
    };
    assert_eq!(rest.events.len(), 5, "after the cursor, to the end now");
    let [StreamItem::KeepAlive(end)] = &items(&mut s, 1).await[..] else {
        panic!()
    };
    assert_eq!(kafka(end).next(&topic, 0), 7);
    s.close().await.unwrap();

    let streamed = Replay {
        then_stream: true,
        ..dump_of(&table, Some("0=5".into()), 10)
    };
    let mut s = c.open_replaying(&from, &[], &[streamed]).await.unwrap();
    let out = through_last(&mut s).await;
    let [StreamItem::KeepAlive(taken), StreamItem::Replay(_)] = &out[..] else {
        panic!("the cursor, and nothing left to replay: {out:#?}")
    };
    assert_eq!(kafka(taken).next(&topic, 0), 5, "the position takes it");
    let out = take(&mut s, 1).await;
    let change = out.iter().find_map(|i| match i {
        StreamItem::Change(e) => Some(e.change_seq),
        _ => None,
    });
    assert_eq!(
        change,
        Some(SourceSeq::Kafka {
            partition: 0,
            offset: 5
        }),
        "{out:#?}"
    );
    s.close().await.unwrap();
    delete(&topic).await;
}

/// The source's current position, which a rescan's halt waits for, leaves out a topic being
/// copied: the stream's position reaches its end only when the copy ends, and never if it halts.
#[tokio::test]
async fn the_current_position_leaves_out_a_topic_being_copied() {
    require_it!();
    let prefix = unique("kdumpnow");
    let topic = format!("{prefix}.public.orders");
    let live = format!("{prefix}.public.users");
    create(&topic, 1).await;
    create(&live, 1).await;
    let p = producer();
    send(&p, &topic, 0, json!({"op": "c", "id": 1})).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let s = c
        .open_replaying(
            &Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new())),
            &[schema_of(&TableRef::new("public", "users"))],
            &[dump_of(&table, None, 10)],
        )
        .await
        .unwrap();
    let current = c.current_position().await.unwrap();
    assert!(kafka(&current).topic(&topic).is_none(), "{current}");
    assert!(kafka(&current).topic(&live).is_some(), "{current}");
    s.close().await.unwrap();
    delete(&topic).await;
    delete(&live).await;
}

/// DA-SRC-49: the position never moves back. A topic outside the config made again shorter is
/// copied to its new end, and the checkpoint keeps the higher offset, which every later commit
/// carries.
#[tokio::test]
async fn a_copy_of_a_shorter_log_keeps_the_checkpoint_s_offset() {
    require_it!();
    let prefix = unique("kdumpshort");
    let topic = format!("{prefix}.public.orders");
    let live = format!("{prefix}.public.users");
    create(&topic, 1).await;
    create(&live, 1).await;
    let p = producer();
    for i in 0..5 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let mut at = KafkaOffsets::new();
    at.set(
        &topic,
        0,
        PartitionOffset {
            next: 100,
            fingerprint: None,
        },
    );
    let mut s = c
        .open_replaying(
            &Checkpoint::from(SourcePosition::Kafka(at)),
            &[schema_of(&TableRef::new("public", "users"))],
            &[dump_of(&table, None, 10)],
        )
        .await
        .unwrap();
    // The live topic is new: named at the open, with the copied one where it was.
    let [StreamItem::KeepAlive(opened)] = &items(&mut s, 1).await[..] else {
        panic!()
    };
    assert_eq!(kafka(opened).next(&topic, 0), 100);
    let out = through_last(&mut s).await;
    let [StreamItem::Replay(rows), StreamItem::Replay(_)] = &out[..] else {
        panic!("{out:#?}")
    };
    assert_eq!(rows.events.len(), 5);
    send(&p, &live, 0, json!({"op": "c", "id": 1})).await;
    let out = take(&mut s, 1).await;
    let Some(StreamItem::Commit(b)) = out.last() else {
        panic!("{out:#?}")
    };
    assert_eq!(kafka(&b.commit_pos).next(&topic, 0), 100, "{out:#?}");
    s.close().await.unwrap();
    delete(&topic).await;
    delete(&live).await;
}

/// DA-SRC-49: a copy whose table halts didn't finish: its topic stays out of the position.
#[tokio::test]
async fn a_copy_that_halts_leaves_the_position() {
    require_it!();
    let prefix = unique("kdumphalt");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    send(&p, &topic, 0, json!({"op": "c", "id": 1})).await;
    send_garbage(&p, &topic, 0).await;
    send(&p, &topic, 0, json!({"op": "c", "id": 2})).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let mut s = c
        .open_replaying(
            &Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new())),
            &[],
            &[dump_of(&table, None, 10)],
        )
        .await
        .unwrap();
    let out = through_last(&mut s).await;
    assert!(
        out.iter()
            .any(|i| matches!(i, StreamItem::TableHalt { .. })),
        "{out:#?}"
    );
    assert!(
        !out.iter().any(|i| matches!(i, StreamItem::KeepAlive(_))),
        "{out:#?}"
    );
    quiet(&mut s).await;
    s.close().await.unwrap();
    delete(&topic).await;
}

#[tokio::test]
async fn a_restarted_replay_resumes_after_its_cursor() {
    require_it!();
    let prefix = unique("kcursor");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    for i in 0..6 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let StartPlan::Snapshot { from, .. } = c
        .prepare(None, std::slice::from_ref(&table))
        .await
        .unwrap()
        .plan
    else {
        panic!()
    };
    let replay = |after: Option<String>| Replay {
        schema: schema_of(&table),
        after,
        then_stream: true,
        limit: 2,
    };
    let from = Checkpoint::from(from);
    let mut s = c.open_replaying(&from, &[], &[replay(None)]).await.unwrap();
    let StreamItem::Replay(first) = take(&mut s, 1).await.pop().unwrap() else {
        panic!()
    };
    s.close().await.unwrap();
    assert_eq!(first.next.as_deref(), Some("0=2"));
    let mut s = c
        .open_replaying(&from, &[], &[replay(first.next)])
        .await
        .unwrap();
    let mut rest = Vec::new();
    loop {
        let StreamItem::Replay(chunk) = take(&mut s, 1).await.pop().unwrap() else {
            panic!()
        };
        if chunk.next.is_none() {
            break;
        }
        rest.extend(chunk.events);
    }
    assert_eq!(rest.len(), 4, "after the cursor");
    s.close().await.unwrap();
    delete(&topic).await;
}

#[tokio::test]
async fn a_partition_added_is_streamed_from_its_start() {
    require_it!();
    let prefix = unique("kadd");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    admin()
        .create_partitions(
            &[NewPartitions::new(&topic, 2)],
            &AdminOptions::new().request_timeout(Some(T)),
        )
        .await
        .unwrap();
    // A producer made after the change sees the new partition.
    let p = producer();
    send(&p, &topic, 1, json!({"op": "c", "id": 7})).await;
    let items = take(&mut s, 1).await;
    assert_eq!(ids(&items), [7]);
    let SourcePosition::Kafka(at) = last_commit(&items) else {
        panic!()
    };
    assert_eq!(at.next(&topic, 1), 1);
    s.close().await.unwrap();
    delete(&topic).await;
}

#[tokio::test]
async fn the_detail_shows_each_partition_and_the_offsets_are_committed_for_lag_tools() {
    require_it!();
    let prefix = unique("kdetail");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let pl = pipeline(&prefix, "public.*", "");
    let c = connector(&pl);
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let p = producer();
    for i in 0..2 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let at = last_commit(&take(&mut s, 2).await);
    s.acknowledge(&at).await.unwrap();
    // The statistics come every second (the heartbeat); the detail reads the last, which may
    // predate the two messages.
    let deadline = tokio::time::Instant::now() + T;
    let d = loop {
        tokio::select! {
            _ = s.next() => {}
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }
        if let Some(SourceDetail::Kafka(d)) = c.detail().await.unwrap()
            && d.topics
                .first()
                .and_then(|t| t.partitions.first())
                .is_some_and(|p| p.high_watermark == Some(2))
        {
            break d;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no detail of both messages"
        );
    };
    let group = format!("data-avalanche.{prefix}");
    assert_eq!(d.group.as_deref(), Some(group.as_str()));
    let part = &d.topics[0].partitions[0];
    assert_eq!(
        (part.position, part.high_watermark, part.lag),
        (Some(2), Some(2), Some(0)),
        "{d:?}"
    );
    // The group holds the durable offset, though the stream never joined it.
    let committed = || {
        let g: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", BROKER)
            .set("group.id", &group)
            .create()
            .unwrap();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&topic, 0);
        g.committed_offsets(tpl, T).unwrap().elements()[0].offset()
    };
    assert_eq!(committed(), Offset::Offset(2));
    // commit_offsets turned off by a reload: the open stream's next acknowledge commits nothing
    // (R6), and the detail names no group.
    let mut off = pl.clone();
    off.source.kafka.as_mut().unwrap().commit_offsets = false;
    c.reconfigure(&off);
    send(&p, &topic, 0, json!({"op": "c", "id": 2})).await;
    let at = last_commit(&take(&mut s, 1).await);
    assert_eq!(kafka(&at).next(&topic, 0), 3);
    s.acknowledge(&at).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(committed(), Offset::Offset(2), "nothing committed");
    let Some(SourceDetail::Kafka(d)) = c.detail().await.unwrap() else {
        panic!()
    };
    assert_eq!(d.group, None);
    s.close().await.unwrap();
    delete(&topic).await;
}

/// A bootstrap broker that is down is librdkafka's to retry (its `_TRANSPORT` errors): the
/// stream, the preflight and a start's fingerprint read go on through the broker that answers.
#[tokio::test]
async fn a_broker_down_doesn_t_end_the_stream() {
    require_it!();
    let prefix = unique("kdown");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let pl = pipeline_at(&["127.0.0.1:1", BROKER], "10s", &prefix, "public.*", "");
    let c = connector(&pl);
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let p = producer();
    for i in 0..3 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let items = take(&mut s, 3).await;
    assert_eq!(ids(&items), [0, 1, 2]);
    s.close().await.unwrap();
    let cp = Checkpoint {
        position: last_commit(&items),
        server: c.preflight().await.unwrap().server,
    };
    assert!(cp.server.is_some());
    let prepared = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.warnings.is_empty(), "{prepared:?}");
    delete(&topic).await;
}

/// Dropping a consumer that has a group waits for librdkafka to close it (rdkafka polls in its
/// `Drop`, about 100 ms against a live broker). The source drops its consumers on the blocking
/// pool, so the runtime's thread goes on serving its other tasks meanwhile. A smoke test against
/// the real consumers, its bound loose: `consumer::tests` pins the drop without timing.
#[tokio::test]
async fn the_consumers_close_off_the_runtime() {
    require_it!();
    let prefix = unique("kclose");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let p = producer();
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let mut closed = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let mut dropped = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    send(&p, &topic, 0, json!({"op": "c", "id": 1})).await;
    take(&mut closed, 1).await;
    take(&mut dropped, 1).await;
    // A ticker on the (current-thread) runtime: the longest gap between its ticks.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ticker = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move {
            let mut every = tokio::time::interval(Duration::from_millis(5));
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut last = tokio::time::Instant::now();
            let mut gap = Duration::ZERO;
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                every.tick().await;
                let now = tokio::time::Instant::now();
                gap = gap.max(now - last);
                last = now;
            }
            gap
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    closed.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(dropped);
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(c);
    tokio::time::sleep(Duration::from_millis(30)).await;
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let gap = ticker.await.unwrap();
    assert!(
        gap < Duration::from_millis(250),
        "the runtime stalled {gap:?}"
    );
    delete(&topic).await;
}

/// A transactional producer's commit marker stands past the last message, where the stream's
/// position stops. At the next heartbeat the position moves past it (a `KeepAlive`), keeping the
/// last message's fingerprint: it then covers the source's current position, and the detail's
/// lag is 0 (R9).
#[tokio::test]
async fn the_stream_s_position_moves_past_a_commit_marker() {
    require_it!();
    let prefix = unique("kmarker");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let tx = transactional_producer(&prefix);
    tx.begin_transaction().unwrap();
    for i in 0..2 {
        send(&tx, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    tx.commit_transaction(T).unwrap();
    let items = take(&mut s, 2).await;
    let last = last_commit(&items);
    assert_eq!(kafka(&last).next(&topic, 0), 2);
    let fingerprint = kafka(&last).get(&topic, 0).unwrap().fingerprint;
    assert!(fingerprint.is_some());
    // The marker is at offset 2: the log ends at 3.
    let current = c.current_position().await.unwrap();
    assert_eq!(kafka(&current).next(&topic, 0), 3);
    let deadline = tokio::time::Instant::now() + T;
    let moved = loop {
        let item = tokio::time::timeout_at(deadline, s.next())
            .await
            .expect("no keep-alive past the marker")
            .unwrap();
        match item {
            StreamItem::KeepAlive(p) if kafka(&p).next(&topic, 0) == 3 => break p,
            StreamItem::KeepAlive(_) => {}
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(
        kafka(&moved).get(&topic, 0).unwrap().fingerprint,
        fingerprint
    );
    assert!(moved.covers(&current).unwrap(), "{moved} {current}");
    let d = loop {
        tokio::select! {
            _ = s.next() => {}
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }
        if let Some(SourceDetail::Kafka(d)) = c.detail().await.unwrap()
            && d.topics
                .first()
                .and_then(|t| t.partitions.first())
                .is_some_and(|p| p.last_stable == Some(3))
        {
            break d;
        }
        assert!(tokio::time::Instant::now() < deadline, "no detail");
    };
    let part = &d.topics[0].partitions[0];
    assert_eq!((part.position, part.lag), (Some(3), Some(0)), "{d:?}");
    s.close().await.unwrap();
    delete(&topic).await;
}

/// A stored offset past the log's end can't be retention's (it never shortens a log): the topic
/// was created again with fewer messages, another source (R10).
#[tokio::test]
async fn a_topic_created_again_shorter_is_another_source() {
    require_it!();
    let prefix = unique("kshort");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let table = TableRef::new("public", "orders");
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let p = producer();
    for i in 0..5 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let cp = Checkpoint {
        position: last_commit(&take(&mut s, 5).await),
        server: c.preflight().await.unwrap().server,
    };
    s.close().await.unwrap();
    delete(&topic).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    create(&topic, 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    for i in 10..12 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let e = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.starts_with(&format!("{SOURCE_CHANGED}: {topic}/0: no message at offset 4 (the log ends at 2): the topic was deleted and created again, or its log truncated"))),
        "{e:?}"
    );
    let again = connector(&pipeline(
        &prefix,
        "public.*",
        "        offset_reset_action: re_snapshot",
    ));
    let prepared = again
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert!(
        matches!(
            &prepared.plan,
            StartPlan::Snapshot {
                reason: SnapshotReason::SourceChanged,
                ..
            }
        ),
        "{prepared:?}"
    );
    delete(&topic).await;
}

/// A checkpoint read on another cluster: the start halts as another source (under re_snapshot
/// it recovers), and a position lost mid-stream isn't reset onto the other cluster's ends
/// (DA-SRC-20: under re_snapshot the start runs again). On the same cluster, a partition with
/// no fingerprint resumes with a warning (R12).
#[tokio::test]
async fn a_checkpoint_of_another_cluster_is_another_source() {
    require_it!();
    let prefix = unique("kcluster");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    for i in 0..2 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let table = TableRef::new("public", "orders");
    let mut stored = KafkaOffsets::new();
    stored.set(&topic, 0, at(1, None));
    let other = Checkpoint {
        position: SourcePosition::Kafka(stored.clone()),
        server: Some(ServerIdentity::Kafka {
            cluster_id: "another".into(),
        }),
    };
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let now = c.preflight().await.unwrap().server.unwrap();
    let what = format!("the checkpoint was read on Kafka cluster another, the brokers are {now}");
    let e = c
        .prepare(Some(&other), std::slice::from_ref(&table))
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SourceError::Permanent(m) if *m == format!("{SOURCE_CHANGED}: {what}; set source.kafka.offset_reset_action: re_snapshot to read the topics again from their start")),
        "{e:?}"
    );
    let again = connector(&pipeline(
        &prefix,
        "public.*",
        "        offset_reset_action: re_snapshot",
    ));
    let prepared = again
        .prepare(Some(&other), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert!(
        matches!(
            &prepared.plan,
            StartPlan::Snapshot {
                reason: SnapshotReason::SourceChanged,
                ..
            }
        ),
        "{prepared:?}"
    );
    let e = c.reset_position(&other).await.unwrap_err();
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.starts_with(&format!("{SOURCE_CHANGED}: {what}"))),
        "{e:?}"
    );
    let e = again.reset_position(&other).await.unwrap_err();
    assert!(
        matches!(&e, SourceError::SourceChanged(m) if m.contains(&what)),
        "{e:?}"
    );
    let same = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: Some(now),
    };
    let prepared = c
        .prepare(Some(&same), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert_eq!(
        prepared.warnings,
        [format!(
            "{topic}/0 has no fingerprint: the topic's identity isn't checked"
        )]
    );
    // A dump's topic stays in the position, and the stream never resumes it: no warning (R17).
    let mut dumped = pipeline(&prefix, "public.*", "");
    dumped
        .tables
        .snapshots
        .overrides
        .insert("public.orders".into(), SnapshotMode::DumpInitial);
    let prepared = connector(&dumped)
        .prepare(Some(&same), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.warnings.is_empty(), "{prepared:?}");
    delete(&topic).await;
}

/// A fingerprint whose offset holds a transaction's commit marker: the stream's position passed
/// the marker, so the message before it is the fingerprinted one, and the start reads that one
/// (R15). The same timestamp resumes; another is another source. Once a message follows the
/// marker, a wrong timestamp could be compaction's doing: the topic's `cleanup.policy` decides,
/// and this one deletes (R18).
#[tokio::test]
async fn a_fingerprint_behind_a_commit_marker_is_checked() {
    fingerprint_behind_a_marker("kfpmark", &[]).await;
}

/// [`a_fingerprint_behind_a_commit_marker_is_checked`] on a compacted topic: once a message
/// follows the marker, a wrong timestamp can't be told from compaction, a warning (R18).
#[tokio::test]
async fn a_compacted_topic_s_mismatch_behind_a_marker_only_warns() {
    fingerprint_behind_a_marker("kfpcompact", &[("cleanup.policy", "compact")]).await;
}

async fn fingerprint_behind_a_marker(name: &str, settings: &[(&str, &str)]) {
    require_it!();
    let compacted = !settings.is_empty();
    let prefix = unique(name);
    let topic = format!("{prefix}.public.orders");
    create_with(&topic, 1, settings).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let tx = transactional_producer(&prefix);
    tx.begin_transaction().unwrap();
    send(&tx, &topic, 0, json!({"op": "c", "id": 0})).await;
    tx.commit_transaction(T).unwrap();
    let ts = kafka(&last_commit(&take(&mut s, 1).await))
        .get(&topic, 0)
        .unwrap()
        .fingerprint
        .unwrap();
    s.close().await.unwrap();
    let server = c.preflight().await.unwrap().server;
    // Past the marker at offset 1, as the stream's position stands after it (R9).
    let cp = |fingerprint: i64| {
        let mut stored = KafkaOffsets::new();
        stored.set(&topic, 0, at(2, Some(fingerprint)));
        Checkpoint {
            position: SourcePosition::Kafka(stored),
            server: server.clone(),
        }
    };
    let prepare = |cp: Checkpoint| {
        let (c, table) = (&c, table.clone());
        async move { c.prepare(Some(&cp), &[table]).await }
    };
    let prepared = prepare(cp(ts)).await.unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.warnings.is_empty(), "{prepared:?}");
    let e = prepare(cp(ts + 1)).await.unwrap_err();
    assert!(
        matches!(&e, SourceError::Permanent(m) if m.starts_with(&format!(
            "{SOURCE_CHANGED}: {topic}/0: the message at offset 0 has timestamp {ts}, not {}",
            ts + 1
        ))),
        "{e:?}"
    );
    send(&producer(), &topic, 0, json!({"op": "c", "id": 1})).await;
    let prepared = prepare(cp(ts)).await.unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.warnings.is_empty(), "{prepared:?}");
    if compacted {
        let prepared = prepare(cp(ts + 1)).await.unwrap();
        assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
        assert_eq!(
            prepared.warnings,
            [format!(
                "{topic}/0: the message at offset 1 is gone (compacted?), the next is at 2: the topic's identity isn't checked"
            )]
        );
    } else {
        let e = prepare(cp(ts + 1)).await.unwrap_err();
        assert!(
            matches!(&e, SourceError::Permanent(m) if m.starts_with(&format!(
                "{SOURCE_CHANGED}: {topic}/0: the message at offset 0 has timestamp {ts}, not {}, and the topic isn't compacted (cleanup.policy delete)",
                ts + 1
            ))),
            "{e:?}"
        );
    }
    delete(&topic).await;
}

/// A first start's replay of a transactional topic ends at its position tick (only the commit
/// marker is left past the last message), and the position takes the last replayed message's
/// timestamp: the next start checks it (R15).
#[tokio::test]
async fn a_replay_of_a_transactional_topic_leaves_a_fingerprint() {
    require_it!();
    let prefix = unique("kreptx");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let tx = transactional_producer(&prefix);
    tx.begin_transaction().unwrap();
    for i in 0..3 {
        send(&tx, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    tx.commit_transaction(T).unwrap();
    committed(&topic, 3).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let StartPlan::Snapshot { from, .. } = c
        .prepare(None, std::slice::from_ref(&table))
        .await
        .unwrap()
        .plan
    else {
        panic!()
    };
    assert_eq!(kafka(&from).next(&topic, 0), 4);
    let mut s = c
        .open_replaying(
            &Checkpoint::from(from),
            &[schema_of(&table)],
            &[Replay {
                schema: schema_of(&table),
                after: None,
                then_stream: true,
                limit: 10,
            }],
        )
        .await
        .unwrap();
    let got = items(&mut s, 3).await;
    let [
        StreamItem::Replay(chunk),
        StreamItem::Replay(last),
        StreamItem::KeepAlive(fingerprinted),
    ] = &got[..]
    else {
        panic!("{got:#?}")
    };
    assert_eq!((chunk.events.len(), last.next.as_deref()), (3, None));
    let place = kafka(fingerprinted).get(&topic, 0).copied().unwrap();
    assert_eq!(place.next, 4);
    assert!(place.fingerprint.is_some(), "{fingerprinted}");
    let cp = Checkpoint {
        position: fingerprinted.clone(),
        server: c.preflight().await.unwrap().server,
    };
    let prepared = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.warnings.is_empty(), "{prepared:?}");
    s.close().await.unwrap();
    delete(&topic).await;
}

/// A tombstone moves the position (a `KeepAlive`); a message that doesn't decode is its own
/// transaction, the table's halt at the message's `_seq`.
#[tokio::test]
async fn a_tombstone_moves_the_position_and_a_message_that_doesn_t_decode_halts_its_table() {
    require_it!();
    let prefix = unique("kskip");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let p = producer();
    send_tombstone(&p, &topic, 0).await;
    send_garbage(&p, &topic, 0).await;
    let got = items(&mut s, 5).await;
    let [
        StreamItem::KeepAlive(opened),
        StreamItem::KeepAlive(skipped),
        StreamItem::Begin { xid, txn, .. },
        StreamItem::TableHalt {
            table: halted,
            seq,
            reason: HaltReason::NotReplicable { .. },
        },
        StreamItem::Commit(commit),
    ] = &got[..]
    else {
        panic!("{got:#?}")
    };
    // The checkpoint names no topic: the open's names it.
    assert_eq!(kafka(opened).get(&topic, 0), Some(&at(0, None)));
    assert_eq!(kafka(skipped).next(&topic, 0), 1);
    assert_eq!(kafka(txn).next(&topic, 0), 2);
    assert_eq!(*halted, table);
    assert_eq!(
        *seq,
        SourceSeq::Kafka {
            partition: 0,
            offset: 1
        }
    );
    assert_eq!(commit.xid, *xid);
    assert_eq!(kafka(&commit.commit_pos).next(&topic, 0), 2);
    assert_eq!(commit.commit_seq, Some(*seq));
    s.close().await.unwrap();
    delete(&topic).await;
}

/// A replayed table whose topic the checkpoint doesn't name replays to its last stable offset
/// when the stream opened, which enters the position at once (a `KeepAlive` at open); a message
/// sent after the open is live, after the replay's last chunk (D-M21b.12).
#[tokio::test]
async fn a_table_the_checkpoint_doesn_t_name_replays_to_its_end_at_open() {
    require_it!();
    let prefix = unique("knew");
    let (named, new) = (
        format!("{prefix}.public.named"),
        format!("{prefix}.public.new"),
    );
    create(&named, 1).await;
    create(&new, 1).await;
    let p = producer();
    send(&p, &named, 0, json!({"op": "c", "id": 0})).await;
    for i in 0..3 {
        send(&p, &new, 0, json!({"op": "c", "id": i})).await;
    }
    let (nt, wt) = (
        TableRef::new("public", "named"),
        TableRef::new("public", "new"),
    );
    let mut stored = KafkaOffsets::new();
    stored.set(&named, 0, at(1, None));
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let mut s = c
        .open_replaying(
            &Checkpoint::from(SourcePosition::Kafka(stored)),
            &[schema_of(&nt), schema_of(&wt)],
            &[Replay {
                schema: schema_of(&wt),
                after: None,
                then_stream: true,
                limit: 10,
            }],
        )
        .await
        .unwrap();
    let [StreamItem::KeepAlive(opened)] = &items(&mut s, 1).await[..] else {
        panic!("no keep-alive at open")
    };
    assert_eq!(
        (kafka(opened).next(&named, 0), kafka(opened).next(&new, 0)),
        (1, 3)
    );
    send(&p, &new, 0, json!({"op": "c", "id": 9})).await;
    let mut replayed = 0;
    let mut last = false;
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let item = tokio::time::timeout_at(deadline, s.next())
            .await
            .unwrap()
            .unwrap();
        match item {
            StreamItem::Replay(chunk) => {
                assert!(!last);
                replayed += chunk.events.len();
                last = chunk.next.is_none();
            }
            StreamItem::Change(e) => {
                assert!(last, "a live change before the replay's last chunk");
                assert_eq!(ids(&[StreamItem::Change(e)]), [9]);
                break;
            }
            _ => {}
        }
    }
    assert_eq!(replayed, 3);
    s.close().await.unwrap();
    delete(&named).await;
    delete(&new).await;
}

/// DA-SRC-45: what a heartbeat's look names: the selected topics the last start didn't have, one
/// that halts among them. Not one of another pattern, nor one without a message yet, which would
/// rerun the start at every heartbeat.
#[tokio::test]
async fn an_added_topic_is_named_once_it_gives_a_schema() {
    require_it!();
    let prefix = unique("kadded");
    let topics =
        ["public.old", "public.new", "public.bare", "sales.other"].map(|t| format!("{prefix}.{t}"));
    for t in &topics {
        create(t, 1).await;
    }
    let p = producer();
    let value = |topic: &str| dbz_value(topic, "c", &[("id", "int64")], json!({"id": 1}));
    for t in [&topics[0], &topics[3]] {
        send_dbz(&p, t, 0, Some(&dbz_key(t, 1)), &value(t)).await;
    }
    let c = KafkaConnector::new(&pipeline(&prefix, "public.*", ""), json_decoder()).unwrap();
    let known = BTreeSet::from([TableRef::new("public", "old")]);
    assert_eq!(c.added_tables(&known).await.unwrap(), [], "no message yet");
    send_dbz(
        &p,
        &topics[1],
        0,
        Some(&dbz_key(&topics[1], 1)),
        &value(&topics[1]),
    )
    .await;
    // Without its schemas: a table that halts.
    send(&p, &topics[2], 0, json!({"op": "c", "after": {"id": 1}})).await;
    let mut named = c.added_tables(&known).await.unwrap();
    named.sort();
    assert_eq!(
        named,
        [
            TableRef::new("public", "bare"),
            TableRef::new("public", "new")
        ]
    );
    for t in &topics {
        delete(t).await;
    }
}

/// D-M21j.5: a resumed stream reads a topic its checkpoint doesn't name from its oldest message,
/// though retention moved that past offset 0: nothing of it is missing, so `prepare` doesn't call
/// it added, and the pipeline's position isn't lost.
#[tokio::test]
async fn a_new_topic_whose_first_messages_expired_streams_from_its_oldest() {
    require_it!();
    let prefix = unique("kexpired");
    let (old, new) = (
        format!("{prefix}.public.old"),
        format!("{prefix}.public.new"),
    );
    create(&old, 1).await;
    create(&new, 2).await;
    let p = producer();
    send(&p, &old, 0, json!({"op": "c", "id": 0})).await;
    for i in 0..4 {
        send(&p, &new, 0, json!({"op": "c", "id": i})).await;
    }
    // Partition 1's messages have all expired: the stream reads none of them.
    for i in 10..12 {
        send(&p, &new, 1, json!({"op": "c", "id": i})).await;
    }
    let mut del = TopicPartitionList::new();
    for partition in [0, 1] {
        del.add_partition_offset(&new, partition, Offset::Offset(2))
            .unwrap();
    }
    admin()
        .delete_records(&del, &AdminOptions::new().request_timeout(Some(T)))
        .await
        .unwrap();
    let tables = [
        TableRef::new("public", "old"),
        TableRef::new("public", "new"),
    ];
    let mut stored = KafkaOffsets::new();
    stored.set(&old, 0, at(1, None));
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: c.preflight().await.unwrap().server,
    };
    let prepared = c.prepare(Some(&cp), &tables).await.unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume);
    assert_eq!(prepared.added, []);
    let mut s = c
        .open_stream(&cp, &tables.each_ref().map(schema_of))
        .await
        .unwrap();
    let read = take(&mut s, 2).await;
    assert_eq!(ids(&read), [2, 3]);
    s.close().await.unwrap();
    // A restart: partition 0's messages name the topic now, and partition 1's place in the
    // position is its log's start, not 0.
    let cp = Checkpoint {
        position: last_commit(&read),
        ..cp
    };
    assert_eq!(
        c.prepare(Some(&cp), &tables).await.unwrap().plan,
        StartPlan::Resume
    );
    delete(&old).await;
    delete(&new).await;
}

/// D-M21j.5: a new topic is in the position from the stream's open, though none of its partitions
/// has a message: what arrives and expires while the pipeline is down is then a loss, reported,
/// not a topic taken for new again.
#[tokio::test]
async fn a_new_topic_without_messages_is_in_the_position_from_the_open() {
    require_it!();
    let prefix = unique("kquiet");
    let (old, new) = (
        format!("{prefix}.public.old"),
        format!("{prefix}.public.new"),
    );
    create(&old, 1).await;
    create(&new, 2).await;
    let p = producer();
    send(&p, &old, 0, json!({"op": "c", "id": 0})).await;
    let tables = [
        TableRef::new("public", "old"),
        TableRef::new("public", "new"),
    ];
    let mut stored = KafkaOffsets::new();
    stored.set(&old, 0, at(1, None));
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: c.preflight().await.unwrap().server,
    };
    let mut s = c
        .open_stream(&cp, &tables.each_ref().map(schema_of))
        .await
        .unwrap();
    send(&p, &old, 0, json!({"op": "c", "id": 1})).await;
    let read = take(&mut s, 1).await;
    s.close().await.unwrap();
    for partition in 0..2 {
        send(&p, &new, partition, json!({"op": "c", "id": partition})).await;
    }
    let mut del = TopicPartitionList::new();
    del.add_partition_offset(&new, 0, Offset::Offset(1))
        .unwrap();
    admin()
        .delete_records(&del, &AdminOptions::new().request_timeout(Some(T)))
        .await
        .unwrap();
    let cp = Checkpoint {
        position: last_commit(&read),
        ..cp
    };
    let e = c.prepare(Some(&cp), &tables).await.unwrap_err();
    assert!(
        e.to_string().contains(OFFSET_OUT_OF_RANGE)
            && e.to_string().contains(&format!("{new}/0 at offset 0")),
        "{e}"
    );
    delete(&old).await;
    delete(&new).await;
}

/// Deletes `topic/partition`'s messages before `before`, as retention does.
async fn expire(topic: &str, partition: i32, before: i64) {
    let mut del = TopicPartitionList::new();
    del.add_partition_offset(topic, partition, Offset::Offset(before))
        .unwrap();
    admin()
        .delete_records(&del, &AdminOptions::new().request_timeout(Some(T)))
        .await
        .unwrap();
}

/// S-M21j.5: a halted table's offsets stand still, so retention passes them, or its topic is
/// created again: the start doesn't check them, and the other tables resume. A table that isn't
/// halted still stops the pipeline, and alone is named.
#[tokio::test]
async fn a_halted_table_s_topic_isn_t_checked() {
    require_it!();
    let prefix = unique("khalted");
    let tables = ["live", "expired", "again"].map(|t| TableRef::new("public", t));
    let [live, expired, again] = tables.each_ref().map(|t| format!("{prefix}.{t}"));
    let p = producer();
    for topic in [&live, &expired, &again] {
        create(topic, 1).await;
        for i in 0..3 {
            send(&p, topic, 0, json!({"op": "c", "id": i})).await;
        }
    }
    expire(&expired, 0, 2).await;
    let mut stored = KafkaOffsets::new();
    stored.set(&live, 0, at(0, None));
    stored.set(&expired, 0, at(1, None));
    // The message there has another timestamp: the topic was created again.
    stored.set(&again, 0, at(1, Some(5)));
    for action in ["error", "re_snapshot"] {
        let c = connector(&pipeline(
            &prefix,
            "public.*",
            &format!("        offset_reset_action: {action}"),
        ));
        let cp = Checkpoint {
            position: SourcePosition::Kafka(stored.clone()),
            server: c.preflight().await.unwrap().server,
        };
        let halted = HaltedTables {
            stay: tables[1..].iter().cloned().collect(),
            ..HaltedTables::default()
        };
        let prepared = c
            .prepare_marked(Some(&cp), &tables, None, &halted)
            .await
            .unwrap();
        assert_eq!(prepared.plan, StartPlan::Resume, "{action}: {prepared:?}");
        assert_eq!(prepared.resume_at, None, "{action}");
        assert!(prepared.warnings.is_empty(), "{action}: {prepared:?}");
        let halted = HaltedTables {
            stay: [tables[2].clone()].into(),
            ..HaltedTables::default()
        };
        let prepared = c.prepare_marked(Some(&cp), &tables, None, &halted).await;
        if action == "error" {
            let e = prepared.unwrap_err().to_string();
            assert!(
                e.starts_with(OFFSET_OUT_OF_RANGE) && e.contains(&expired) && !e.contains(&again),
                "{e}"
            );
        } else {
            assert!(
                matches!(
                    prepared.unwrap().plan,
                    StartPlan::Snapshot {
                        reason: SnapshotReason::PositionLost,
                        ..
                    }
                ),
                "it recovers"
            );
        }
    }
    for topic in [&live, &expired, &again] {
        delete(topic).await;
    }
}

/// S-M21j.5: a table a snapshot job brings back from a halt, its offset before its log's start:
/// the start resumes with that partition at its log's end, so the replay copies what it still
/// holds, once, and what comes after is live. A partition whose offset is in its log is replayed
/// up to it, as any. A second start with no new message resumes. The topic created again is still
/// another source.
#[tokio::test]
async fn a_table_brought_back_copies_what_its_topic_holds_and_streams_on() {
    require_it!();
    let prefix = unique("kback");
    let tables = ["live", "back"].map(|t| TableRef::new("public", t));
    let [live, back] = tables.each_ref().map(|t| format!("{prefix}.{t}"));
    create(&live, 1).await;
    create(&back, 2).await;
    let p = producer();
    send(&p, &live, 0, json!({"op": "c", "id": 0})).await;
    for i in 0..4 {
        send(&p, &back, 0, json!({"op": "c", "id": i})).await;
    }
    for i in 10..13 {
        send(&p, &back, 1, json!({"op": "c", "id": i})).await;
    }
    expire(&back, 0, 2).await;
    let mut stored = KafkaOffsets::new();
    stored.set(&live, 0, at(1, None));
    stored.set(&back, 0, at(1, None));
    // Partition 1's offset is still in its log.
    stored.set(&back, 1, at(1, None));
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored.clone()),
        server: c.preflight().await.unwrap().server,
    };
    let halted = HaltedTables {
        copied: [tables[1].clone()].into(),
        ..HaltedTables::default()
    };
    let prepared = c
        .prepare_marked(Some(&cp), &tables, None, &halted)
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    // `live`'s partition has no fingerprint, which is said too.
    let expired: Vec<_> = prepared
        .warnings
        .iter()
        .filter(|w| w.contains("expired"))
        .collect();
    assert_eq!(
        expired,
        [&format!(
            "{back}/0: the messages from offset 1 up to offset 2, where its log starts now, expired while its table was halted"
        )],
        "the raised partition alone"
    );
    let resumed = Checkpoint {
        position: prepared.resume_at.expect("past what expired"),
        ..cp.clone()
    };
    let place = kafka(&resumed.position);
    assert_eq!(place.get(&live, 0), Some(&at(1, None)), "as it was");
    assert_eq!(place.get(&back, 0), Some(&at(4, None)));
    assert_eq!(place.get(&back, 1), Some(&at(1, None)), "as it was");
    // The next start, the halt cleared: nothing came meanwhile.
    let next = c.prepare(Some(&resumed), &tables).await.unwrap();
    assert_eq!(next.plan, StartPlan::Resume);
    assert!(
        next.warnings.iter().all(|w| !w.contains("expired")),
        "said once: {next:?}"
    );
    let mut s = c
        .open_replaying(
            &resumed,
            &tables.each_ref().map(schema_of),
            &[Replay {
                schema: schema_of(&tables[1]),
                after: None,
                then_stream: true,
                limit: 100,
            }],
        )
        .await
        .unwrap();
    send(&p, &back, 0, json!({"op": "c", "id": 4})).await;
    send(&p, &back, 1, json!({"op": "c", "id": 13})).await;
    let mut copied = vec![];
    let mut streamed = vec![];
    let mut last = false;
    while streamed.len() < 4 {
        for item in items(&mut s, 1).await {
            match item {
                StreamItem::Replay(chunk) => {
                    last = chunk.next.is_none();
                    copied.extend(ids(&chunk
                        .events
                        .into_iter()
                        .map(StreamItem::Change)
                        .collect::<Vec<_>>()));
                }
                item @ StreamItem::Change(_) => {
                    assert!(last, "a live change before the replay's last chunk");
                    streamed.extend(ids(&[item]));
                }
                _ => {}
            }
        }
    }
    copied.sort_unstable();
    streamed.sort_unstable();
    assert_eq!(copied, [2, 3, 10]);
    assert_eq!(streamed, [4, 11, 12, 13], "each message once");
    s.close().await.unwrap();
    // Its topic created again: the markers name the old topic's offsets.
    stored.set(&back, 1, at(1, Some(5)));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        ..cp
    };
    let e = c
        .prepare_marked(Some(&cp), &tables, None, &halted)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.starts_with(SOURCE_CHANGED), "{e}");
    delete(&live).await;
    delete(&back).await;
}

/// S-M21j.5: a keyless table a job brings back isn't copied: it streams from the oldest message
/// its topic still holds, and a partition whose offset is in its log from there.
#[tokio::test]
async fn a_keyless_table_brought_back_streams_from_what_its_topic_holds() {
    require_it!();
    let prefix = unique("kkeyless");
    let table = TableRef::new("public", "back");
    let topic = format!("{prefix}.{table}");
    create(&topic, 2).await;
    let p = producer();
    for partition in 0..2 {
        for i in 0..4 {
            let id = i64::from(partition) * 10 + i;
            send(&p, &topic, partition, json!({"op": "c", "id": id})).await;
        }
    }
    expire(&topic, 0, 2).await;
    let mut stored = KafkaOffsets::new();
    stored.set(&topic, 0, at(1, None));
    stored.set(&topic, 1, at(3, None));
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: c.preflight().await.unwrap().server,
    };
    let halted = HaltedTables {
        streamed: [table.clone()].into(),
        ..HaltedTables::default()
    };
    let prepared = c
        .prepare_marked(Some(&cp), std::slice::from_ref(&table), None, &halted)
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert_eq!(
        prepared.warnings,
        [format!(
            "{topic}/0: the messages from offset 1 up to offset 2, where its log starts now, expired while its table was halted"
        )],
        "the raised partition alone"
    );
    let resumed = Checkpoint {
        position: prepared.resume_at.expect("past what expired"),
        ..cp
    };
    let place = kafka(&resumed.position);
    assert_eq!(place.get(&topic, 0), Some(&at(2, None)));
    assert_eq!(place.get(&topic, 1), Some(&at(3, None)));
    let mut s = c.open_stream(&resumed, &[schema_of(&table)]).await.unwrap();
    let mut got = ids(&take(&mut s, 3).await);
    got.sort_unstable();
    assert_eq!(got, [2, 3, 13]);
    s.close().await.unwrap();
    delete(&topic).await;
}

/// S-M21j.5: a position lost mid-stream is blamed on the topics the stream read, not on one it
/// didn't (a halted table's), though the checkpoint names both.
#[tokio::test]
async fn a_lost_position_names_no_topic_the_stream_didn_t_read() {
    require_it!();
    let prefix = unique("kblame");
    let tables = ["live", "halted"].map(|t| TableRef::new("public", t));
    let [live, halted] = tables.each_ref().map(|t| format!("{prefix}.{t}"));
    let p = producer();
    for topic in [&live, &halted] {
        create(topic, 1).await;
        for i in 0..3 {
            send(&p, topic, 0, json!({"op": "c", "id": i})).await;
        }
    }
    expire(&live, 0, 2).await;
    let mut stored = KafkaOffsets::new();
    stored.set(&live, 0, at(1, None));
    // Created again: `KAFKA_SOURCE_CHANGED` wins over the loss, if it is asked.
    stored.set(&halted, 0, at(1, Some(5)));
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: c.preflight().await.unwrap().server,
    };
    let mut s = c.open_stream(&cp, &[schema_of(&tables[0])]).await.unwrap();
    let e = tokio::time::timeout(T, s.next())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(e, SourceError::PositionUnreachable { .. }),
        "{e:?}"
    );
    s.close().await.unwrap();
    let e = c.reset_position(&cp).await.unwrap_err().to_string();
    assert!(
        e.starts_with(OFFSET_OUT_OF_RANGE) && e.contains(&live) && !e.contains(&halted),
        "{e}"
    );
    delete(&live).await;
    delete(&halted).await;
}

/// S-M21j.6: a topic the pipeline's own Kafka sink writes for one of its tables is no table: a
/// start leaves it out with a warning, a look doesn't name it, and a job's copy of it is refused.
/// Under a sink that shares no broker it is a table as any other.
#[tokio::test]
async fn a_topic_the_pipeline_s_own_sink_writes_is_no_table() {
    require_it!();
    let prefix = unique("kown");
    let tables =
        ["orders", "orders_v2", "orders_v2_v2", "items"].map(|t| TableRef::new("public", t));
    let topics = tables.each_ref().map(|t| format!("{prefix}.{t}"));
    let p = producer();
    for t in &topics {
        create(t, 1).await;
        send(&p, t, 0, json!({"op": "c", "id": 1})).await;
    }
    let into = |broker: &str, include: &str| {
        let sink = format!(
            "sink: {{ type: kafka, prefix: out, kafka: {{ brokers: [\"{broker}\"], security_protocol: plaintext, topic: \"{prefix}.{{schema}}.{{table}}_v2\" }} }}\n    state: {{ bucket: state }}"
        );
        connector(&pipeline_into(
            &[BROKER],
            "10s",
            &prefix,
            include,
            "",
            &sink,
        ))
    };
    let named = |r: &ResolvedTables| -> Vec<String> {
        r.tables.iter().map(|s| s.table().name.clone()).collect()
    };
    let same = into(BROKER, "public.*");
    let r = same.resolve_tables().await.unwrap();
    assert_eq!(named(&r), ["items", "orders"], "{r:?}");
    assert_eq!(r.warnings.len(), 2, "{r:?}");
    for (w, topic) in r.warnings.iter().zip(&topics[1..]) {
        assert!(w.contains(topic) && w.contains("own Kafka sink"), "{w}");
    }
    let known = BTreeSet::from([tables[0].clone()]);
    assert_eq!(same.added_tables(&known).await.unwrap(), tables[3..]);
    let d = same.describe_tables(&tables).await.unwrap();
    assert_eq!(named(&d), ["orders", "items"], "{d:?}");
    let skipped: Vec<_> = d.skipped.iter().map(|(t, _)| t.clone()).collect();
    assert_eq!(skipped, tables[1..3]);
    assert!(d.skipped[0].1.contains("own Kafka sink"), "{d:?}");
    // The patterns leave `orders` out, so the sink doesn't write `orders_v2`: another does.
    let r = into(BROKER, "public.*_v2").resolve_tables().await.unwrap();
    assert_eq!(named(&r), ["orders_v2"], "{r:?}");
    let other = into("localhost:1", "public.*");
    let r = other.resolve_tables().await.unwrap();
    assert_eq!(r.tables.len(), 4, "{r:?}");
    assert!(r.warnings.is_empty(), "{r:?}");
    for t in &topics {
        delete(t).await;
    }
}

/// A heartbeat's look fails while the broker can't describe a topic of the template, as a start
/// would: the tables stream on, rather than wait in a rerun of the start for that topic.
#[tokio::test]
async fn a_look_fails_while_a_topic_of_the_template_can_t_be_described() {
    use rdkafka::mocking::MockCluster;
    use rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE;

    let mock = MockCluster::new(1).unwrap();
    let brokers = mock.bootstrap_servers();
    let (new, bad) = ("kmock.public.new", "kmock.public.bad");
    for t in [new, bad] {
        mock.create_topic(t, 1, 1).unwrap();
    }
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    let value = dbz_value(new, "c", &[("id", "int64")], json!({"id": 1}));
    send_dbz(&producer, new, 0, Some(&dbz_key(new, 1)), &value).await;
    let c = KafkaConnector::new(
        &pipeline_at(&[&brokers], "10s", "kmock", "public.*", ""),
        json_decoder(),
    )
    .unwrap();
    let known = BTreeSet::new();
    assert_eq!(
        c.added_tables(&known).await.unwrap(),
        [TableRef::new("public", "new")]
    );
    mock.topic_error(bad, RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE)
        .unwrap();
    let e = c.added_tables(&known).await.unwrap_err();
    assert!(e.is_transient() && e.to_string().contains(bad), "{e}");
}

/// A mock cluster (no broker) whose topics `kmock.public.<table>` hold five messages each, and a
/// connector to it that recovers by itself.
async fn mocked(
    tables: &[&str],
) -> (
    rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
    KafkaConnector,
) {
    let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
    let brokers = mock.bootstrap_servers();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    for t in tables {
        let topic = format!("kmock.public.{t}");
        mock.create_topic(&topic, 1, 1).unwrap();
        for id in 0..5 {
            send(&producer, &topic, 0, json!({"op": "c", "id": id})).await;
        }
    }
    let action = "        offset_reset_action: re_snapshot";
    let p = pipeline_at(&[&brokers], "10s", "kmock", "public.*", action);
    (mock, connector(&p))
}

/// DA-SRC-51: a position lost mid-stream moves the topics the stream reads to their ends, and no
/// other: one the config leaves out goes on from its place when it is taken back, and one being
/// copied moves when its copy ends. A new one the checkpoint doesn't name yet stays new.
#[tokio::test]
async fn a_lost_position_moves_no_topic_the_stream_didn_t_read() {
    let (_mock, c) = mocked(&["kept", "out", "copied", "new"]).await;
    let mut stored = KafkaOffsets::new();
    stored.set("kmock.public.kept", 0, at(3, None));
    stored.set("kmock.public.out", 0, at(2, Some(7)));
    stored.set("kmock.public.copied", 0, at(1, None));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: c.preflight().await.unwrap().server,
    };
    let [kept, copied, new] = ["kept", "copied", "new"].map(|t| TableRef::new("public", t));
    let s = c
        .open_replaying(
            &cp,
            &[schema_of(&kept), schema_of(&new)],
            &[dump_of(&copied, None, 10)],
        )
        .await
        .unwrap();
    s.close().await.unwrap();
    let reset = c.reset_position(&cp).await.unwrap();
    let got = kafka(&reset.position);
    assert_eq!(got.get("kmock.public.kept", 0), Some(&at(5, None)));
    assert_eq!(got.get("kmock.public.out", 0), Some(&at(2, Some(7))));
    assert_eq!(got.get("kmock.public.copied", 0), Some(&at(1, None)));
    assert_eq!(got.topic("kmock.public.new"), None);
    assert_eq!(reset.server, cp.server);
}

/// DA-SRC-51: a start's recovery keeps the offsets of the topics it doesn't resolve, so a loss
/// there is still found when the table is back. On another cluster they mean nothing: they go.
#[tokio::test]
async fn a_start_s_recovery_keeps_the_offsets_of_the_topics_left_out() {
    let (_mock, c) = mocked(&["kept", "out"]).await;
    let mut stored = KafkaOffsets::new();
    // Past the log's end: the topic was created again.
    stored.set("kmock.public.kept", 0, at(9, None));
    stored.set("kmock.public.out", 0, at(2, Some(7)));
    let here = c.preflight().await.unwrap().server;
    let another = Some(ServerIdentity::Kafka {
        cluster_id: "another".into(),
    });
    for (server, out) in [(here, Some(at(2, Some(7)))), (another, None)] {
        let cp = Checkpoint {
            position: SourcePosition::Kafka(stored.clone()),
            server,
        };
        let kept = TableRef::new("public", "kept");
        let prepared = c.prepare(Some(&cp), &[kept]).await.unwrap();
        let StartPlan::Snapshot {
            from: SourcePosition::Kafka(from),
            reason: SnapshotReason::SourceChanged,
        } = &prepared.plan
        else {
            panic!("{prepared:?}")
        };
        assert_eq!(from.get("kmock.public.kept", 0), Some(&at(5, None)));
        assert_eq!(from.get("kmock.public.out", 0), out.as_ref(), "{cp:?}");
    }
}

/// A message that doesn't decode mid-replay halts the table in a transaction of its own, at the
/// message's timestamp; the replay goes on to its end, the table's later messages not decoded:
/// each carries the same halt.
#[tokio::test]
async fn a_message_that_doesn_t_decode_mid_replay_halts_the_table_and_the_replay_ends() {
    require_it!();
    let prefix = unique("kbadreplay");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    send(&p, &topic, 0, json!({"op": "c", "id": 0})).await;
    send_garbage(&p, &topic, 0).await;
    send(&p, &topic, 0, json!({"op": "c", "id": 2})).await;
    let c = connector(&pipeline(&prefix, "public.*", ""));
    let table = TableRef::new("public", "orders");
    let StartPlan::Snapshot { from, .. } = c
        .prepare(None, std::slice::from_ref(&table))
        .await
        .unwrap()
        .plan
    else {
        panic!()
    };
    let mut s = c
        .open_replaying(
            &Checkpoint::from(from),
            &[schema_of(&table)],
            &[Replay {
                schema: schema_of(&table),
                after: None,
                then_stream: true,
                limit: 10,
            }],
        )
        .await
        .unwrap();
    let mut got = Vec::new();
    loop {
        let item = items(&mut s, 1).await.pop().unwrap();
        let done = matches!(&item, StreamItem::Replay(c) if c.next.is_none());
        got.push(item);
        if done {
            break;
        }
    }
    let halt = got
        .iter()
        .position(|i| matches!(i, StreamItem::TableHalt { .. }))
        .unwrap_or_else(|| panic!("no halt: {got:#?}"));
    let (
        StreamItem::Begin {
            xid,
            commit_ts_micros,
            ..
        },
        StreamItem::TableHalt { seq, .. },
        StreamItem::Commit(commit),
    ) = (&got[halt - 1], &got[halt], &got[halt + 1])
    else {
        panic!("{got:#?}")
    };
    assert_eq!(
        *seq,
        SourceSeq::Kafka {
            partition: 0,
            offset: 1
        }
    );
    assert!(*commit_ts_micros > 0, "the message's timestamp");
    assert_eq!(
        (commit.xid, commit.commit_ts_micros),
        (*xid, *commit_ts_micros)
    );
    let replayed: usize = got
        .iter()
        .map(|i| match i {
            StreamItem::Replay(c) => c.events.len(),
            _ => 0,
        })
        .sum();
    assert_eq!(
        replayed, 1,
        "the row before the bad message alone: {got:#?}"
    );
    let halts = got
        .iter()
        .filter(|i| matches!(i, StreamItem::TableHalt { .. }))
        .count();
    assert_eq!(halts, 2, "the message after it too: {got:#?}");
    s.close().await.unwrap();
    delete(&topic).await;
}

/// [`Json`], telling when it refused a message.
struct Refusals(Arc<tokio::sync::Notify>);

#[async_trait]
impl Decoder for Refusals {
    async fn schema(
        &self,
        table: &TableRef,
        topic: &str,
        newest: Newest<'_>,
    ) -> Result<Option<TableSchema>, SourceError> {
        Json.schema(table, topic, newest).await
    }

    async fn decode(&self, s: &TableSchema, m: &RawMessage<'_>) -> Result<Reading, DecodeFailure> {
        let r = Json.decode(s, m).await;
        if r.is_err() {
            self.0.notify_one();
        }
        r
    }
}

/// A message past a replaying partition's end is the stream's, not the replay's: one that doesn't
/// decode halts the table once the replay is over, and the other partitions' rows are replayed.
#[tokio::test]
async fn a_bad_message_past_a_partition_s_end_leaves_the_replay_whole() {
    require_it!();
    let prefix = unique("kpastend");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 2).await;
    // A transaction's marker ends partition 0's replay, so the message after it is read before
    // the replay's tick pauses the partition.
    let txn = transactional_producer(&prefix);
    txn.begin_transaction().unwrap();
    send(&txn, &topic, 0, json!({"op": "c", "id": 0})).await;
    txn.commit_transaction(T).unwrap();
    // The marker lands after the commit returns: without the wait the message could come before it.
    committed(&topic, 1).await;
    let p = producer();
    send_garbage(&p, &topic, 0).await;
    let refused = Arc::new(tokio::sync::Notify::new());
    let mut c = KafkaConnector::new(
        &pipeline(&prefix, "public.*", ""),
        Arc::new(Refusals(Arc::clone(&refused))),
    )
    .unwrap();
    c.replay_poll = Duration::from_secs(10);
    let table = TableRef::new("public", "orders");
    // The checkpoint is past the marker, and past partition 1's rows, which arrive below.
    let mut from = KafkaOffsets::new();
    from.set(&topic, 0, at(2, None));
    from.set(&topic, 1, at(3, None));
    let mut s = c
        .open_replaying(
            &Checkpoint::from(SourcePosition::Kafka(from)),
            &[schema_of(&table)],
            &[Replay {
                schema: schema_of(&table),
                after: None,
                then_stream: true,
                limit: 1,
            }],
        )
        .await
        .unwrap();
    let mut got = items(&mut s, 1).await;
    // The bad message is read now: it is held, and gives nothing. The stream is polled first, so it
    // has done with the message when the refusal is seen.
    loop {
        tokio::select! {
            biased;
            item = s.next() => got.push(item.unwrap()),
            () = refused.notified() => break,
        }
    }
    for i in 1..=3 {
        send(&p, &topic, 1, json!({"op": "c", "id": i})).await;
    }
    while !got
        .iter()
        .any(|i| matches!(i, StreamItem::TableHalt { .. }))
    {
        got.extend(items(&mut s, 1).await);
    }
    let replayed: usize = got
        .iter()
        .map(|i| match i {
            StreamItem::Replay(c) => c.events.len(),
            _ => 0,
        })
        .sum();
    assert_eq!(replayed, 4, "every row of the replay: {got:#?}");
    assert!(
        got.iter()
            .any(|i| matches!(i, StreamItem::Replay(c) if c.next.is_none())),
        "the replay ended first: {got:#?}"
    );
    assert!(
        matches!(
            got.last(),
            Some(StreamItem::TableHalt {
                seq: SourceSeq::Kafka {
                    partition: 0,
                    offset: 2
                },
                ..
            })
        ),
        "the stream's message halts: {got:#?}"
    );
    s.close().await.unwrap();
    delete(&topic).await;
}

/// A replay ends on its last message, not only at its position tick: with the tick an hour
/// away, the last chunk still comes. That message is the one before the position, which takes
/// its timestamp as the partition's fingerprint, in a `KeepAlive` after the last chunk (R12).
#[tokio::test]
async fn a_replay_ends_on_its_last_message_and_keeps_its_fingerprint() {
    require_it!();
    let prefix = unique("klastmsg");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    for i in 0..3 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let mut c = connector(&pipeline(&prefix, "public.*", ""));
    c.replay_poll = Duration::from_secs(3600);
    let table = TableRef::new("public", "orders");
    let StartPlan::Snapshot { from, .. } = c
        .prepare(None, std::slice::from_ref(&table))
        .await
        .unwrap()
        .plan
    else {
        panic!()
    };
    assert_eq!(kafka(&from).get(&topic, 0), Some(&at(3, None)));
    let mut s = c
        .open_replaying(
            &Checkpoint::from(from),
            &[schema_of(&table)],
            &[Replay {
                schema: schema_of(&table),
                after: None,
                then_stream: true,
                limit: 10,
            }],
        )
        .await
        .unwrap();
    let got = items(&mut s, 3).await;
    let [
        StreamItem::Replay(chunk),
        StreamItem::Replay(last),
        StreamItem::KeepAlive(fingerprinted),
    ] = &got[..]
    else {
        panic!("{got:#?}")
    };
    assert_eq!((chunk.events.len(), last.next.as_deref()), (3, None));
    let place = kafka(fingerprinted).get(&topic, 0).copied().unwrap();
    assert_eq!(place.next, 3);
    assert!(place.fingerprint.is_some(), "{fingerprinted}");
    // The next start checks it: the same topic resumes without a warning.
    let cp = Checkpoint {
        position: fingerprinted.clone(),
        server: c.preflight().await.unwrap().server,
    };
    let prepared = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.warnings.is_empty(), "{prepared:?}");
    s.close().await.unwrap();
    delete(&topic).await;
}

/// A `dump_*` table's topic stays in the stored position, its offset moved only when a copy ends
/// (a finished dump is never read again; one restarted replays from the log's start at least):
/// retention passing it is no lost position (R19). The session gives `prepare` every resolved
/// table, a dump's too (`worker.rs`, `refs`).
#[tokio::test]
async fn a_dump_s_stale_offset_isn_t_out_of_range() {
    require_it!();
    let prefix = unique("kdumpstale");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    for i in 0..6 {
        send(&p, &topic, 0, json!({"op": "c", "id": i})).await;
    }
    let mut del = TopicPartitionList::new();
    del.add_partition_offset(&topic, 0, Offset::Offset(4))
        .unwrap();
    admin()
        .delete_records(&del, &AdminOptions::new().request_timeout(Some(T)))
        .await
        .unwrap();
    let mut dumped = pipeline(&prefix, "public.*", "");
    dumped
        .tables
        .snapshots
        .overrides
        .insert("public.orders".into(), SnapshotMode::DumpInitial);
    let c = connector(&dumped);
    let mut stored = KafkaOffsets::new();
    stored.set(&topic, 0, at(2, None));
    let cp = Checkpoint {
        position: SourcePosition::Kafka(stored),
        server: c.preflight().await.unwrap().server,
    };
    let table = TableRef::new("public", "orders");
    let prepared = c
        .prepare(Some(&cp), std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(prepared.plan, StartPlan::Resume, "{prepared:?}");
    assert!(prepared.warnings.is_empty(), "{prepared:?}");
    delete(&topic).await;
}

/// A decoder whose first `decode` can't reach its registry: a retry, then [`Json`]'s answers.
struct Flaky(std::sync::atomic::AtomicBool);

#[async_trait]
impl Decoder for Flaky {
    async fn schema(
        &self,
        table: &TableRef,
        topic: &str,
        newest: Newest<'_>,
    ) -> Result<Option<TableSchema>, SourceError> {
        Json.schema(table, topic, newest).await
    }

    async fn decode(&self, s: &TableSchema, m: &RawMessage<'_>) -> Result<Reading, DecodeFailure> {
        if !self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Err(DecodeFailure::Retry(SourceError::Transient(
                "the schema registry doesn't answer".into(),
            )));
        }
        Json.decode(s, m).await
    }
}

/// D-M21c.9: a retry ends the stream with its error, and the message isn't skipped: no
/// position before the error passes it, and the stream reopened at the last one delivers it.
#[tokio::test]
async fn a_retry_ends_the_stream_and_the_message_is_read_again() {
    require_it!();
    let prefix = unique("kretry");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let c = KafkaConnector::new(
        &pipeline(&prefix, "public.*", ""),
        Arc::new(Flaky(std::sync::atomic::AtomicBool::new(false))),
    )
    .unwrap();
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let value = json!({"op": "c", "id": 1}).to_string();
    let offset = producer()
        .send(
            FutureRecord::to(&topic)
                .partition(0)
                .key("1")
                .payload(&value),
            T,
        )
        .await
        .map_err(|(e, _)| e)
        .unwrap()
        .offset;
    let offset = u64::try_from(offset).unwrap();
    let deadline = tokio::time::Instant::now() + T;
    let mut durable = from.position.clone();
    let e = loop {
        match tokio::time::timeout_at(deadline, s.next())
            .await
            .expect("an answer")
        {
            Ok(StreamItem::KeepAlive(at)) => {
                let next = kafka(&at).get(&topic, 0).map_or(0, |o| o.next);
                assert!(
                    next <= offset,
                    "a keep-alive passed the undecoded message at {offset}: {at:?}"
                );
                durable = at;
            }
            Ok(other) => panic!("{other:?} before the retry"),
            Err(e) => break e,
        }
    };
    assert!(matches!(e, SourceError::Transient(_)), "{e:?}");
    s.close().await.unwrap();
    let mut s = c
        .open_stream(&Checkpoint::from(durable), &[schema_of(&table)])
        .await
        .unwrap();
    assert_eq!(ids(&take(&mut s, 1).await), [1]);
    s.close().await.unwrap();
    delete(&topic).await;
}

/// [`Json`]'s readings with the test tables' columns, and a skip (a tombstone) carrying other
/// columns: what a [`Decoder`] may give, though [`crate::KafkaDecoder`]'s tombstones have none.
struct SkipWithColumns;

#[async_trait]
impl Decoder for SkipWithColumns {
    async fn schema(
        &self,
        table: &TableRef,
        topic: &str,
        newest: Newest<'_>,
    ) -> Result<Option<TableSchema>, SourceError> {
        Json.schema(table, topic, newest).await
    }

    async fn decode(&self, s: &TableSchema, m: &RawMessage<'_>) -> Result<Reading, DecodeFailure> {
        let mut r = Json.decode(s, m).await?;
        let columns = schema_of(s.table()).columns().to_vec();
        r.columns = Some(if r.decoded == Decoded::Skip {
            Arc::from(&columns[..1])
        } else {
            Arc::from(columns)
        });
        Ok(r)
    }
}

/// A skip changes no schema: only a change's or a truncate's writer columns are compared, so the
/// next change of the table's columns carries no signal.
#[tokio::test]
async fn a_skip_moves_no_schema() {
    require_it!();
    let prefix = unique("kskipcols");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let c = KafkaConnector::new(
        &pipeline(&prefix, "public.*", ""),
        Arc::new(SkipWithColumns),
    )
    .unwrap();
    let table = TableRef::new("public", "orders");
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let mut s = c.open_stream(&from, &[schema_of(&table)]).await.unwrap();
    let p = producer();
    send_tombstone(&p, &topic, 0).await;
    send(&p, &topic, 0, json!({"op": "c", "id": 1, "v": "a"})).await;
    let got = take(&mut s, 1).await;
    assert!(
        !got.iter()
            .any(|i| matches!(i, StreamItem::SchemaSignal { .. })),
        "{got:#?}"
    );
    assert_eq!(ids(&got), [1]);
    s.close().await.unwrap();
    delete(&topic).await;
}

/// D-M21c.5: a topic with no message and no registry to ask gives no schema: its table is
/// skipped, the text saying why.
#[tokio::test]
async fn a_topic_without_messages_or_a_registry_is_skipped() {
    require_it!();
    let prefix = unique("kempty");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let c = KafkaConnector::new(&pipeline(&prefix, "public.*", ""), json_decoder()).unwrap();
    let resolved = c.resolve_tables().await.unwrap();
    assert!(
        resolved.tables.is_empty() && resolved.halted.is_empty(),
        "{resolved:?}"
    );
    assert_eq!(
        resolved.skipped,
        [(
            TableRef::new("public", "orders"),
            format!(
                "its topic {topic} gives no schema: no message with a value, and no registered one"
            ),
        )]
    );
    let described = c
        .describe_tables(&[TableRef::new("public", "orders")])
        .await
        .unwrap();
    assert_eq!(described.skipped, resolved.skipped);
    delete(&topic).await;
}

/// A table the registry refused stays refused for the stream's life: its later messages don't ask
/// again, and the other tables go on. A stream opened after the registry is repaired decodes it.
#[tokio::test]
async fn a_refused_table_asks_the_registry_once_a_stream() {
    require_it!();
    let prefix = unique("krefused");
    let refused = format!("{prefix}.public.orders");
    let other = format!("{prefix}.public.other");
    create(&refused, 1).await;
    create(&other, 1).await;
    let (repaired, asked) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let schema = json!({"type": "record", "name": "Value", "fields": [
        {"name": "id", "type": "long"}, {"name": "v", "type": "string"}]});
    let answer = json!({"schema": schema.to_string()}).to_string();
    let (url, _requests) = data_avalanche_testkit::fake_http(
        Box::new({
            let (repaired, asked) = (Arc::clone(&repaired), Arc::clone(&asked));
            move |r| {
                if r.path == "/schemas/ids/1" {
                    asked.fetch_add(1, Ordering::SeqCst);
                    if !repaired.load(Ordering::SeqCst) {
                        return (404, r#"{"message":"no"}"#.into());
                    }
                }
                (200, answer.clone())
            }
        }),
        None,
    );
    let decoder = crate::KafkaDecoder::new(crate::DecoderConfig {
        encoding: crate::Encoding::Avro(data_avalanche_kafka::RegistryConfig::new(&url)),
        options: DecodeOptions {
            envelope: Envelope::Upsert,
            ..DecodeOptions::default()
        },
        primary_key: BTreeMap::new(),
        column_types: BTreeMap::new(),
        keyless: false,
    })
    .unwrap();
    let c = KafkaConnector::new(&pipeline(&prefix, "public.*", ""), Arc::new(decoder)).unwrap();
    let p = producer();
    for (topic, schema_id, n) in [(&refused, 1, 3), (&other, 2, 1)] {
        for id in 1..=n {
            // The frame (magic 0, the schema's id), then `id` and `v: "a"` in Avro.
            let value = [0, 0, 0, 0, schema_id, 2 * id, 2, b'a'];
            p.send(
                FutureRecord::<str, [u8]>::to(topic)
                    .partition(0)
                    .payload(&value),
                T,
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();
        }
    }
    let tables = [
        schema_of(&TableRef::new("public", "orders")),
        schema_of(&TableRef::new("public", "other")),
    ];
    let from = Checkpoint::from(SourcePosition::Kafka(KafkaOffsets::new()));
    let halts = |got: &[StreamItem]| {
        got.iter()
            .filter(|i| matches!(i, StreamItem::TableHalt { .. }))
            .count()
    };

    let mut s = c.open_stream(&from, &tables).await.unwrap();
    let mut got = Vec::new();
    while halts(&got) < 3
        || ids(&got).is_empty()
        || !matches!(got.last(), Some(StreamItem::Commit(_)))
    {
        got.extend(items(&mut s, 1).await);
    }
    assert_eq!(ids(&got), [1], "the other table's");
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    s.close().await.unwrap();

    repaired.store(true, Ordering::SeqCst);
    let mut s = c.open_stream(&from, &tables).await.unwrap();
    let got = take(&mut s, 4).await;
    assert_eq!(halts(&got), 0, "{got:#?}");
    let mut read = ids(&got);
    read.sort_unstable();
    assert_eq!(read, [1, 1, 2, 3]);
    assert_eq!(asked.load(Ordering::SeqCst), 2, "asked again, then kept");
    s.close().await.unwrap();
    delete(&refused).await;
    delete(&other).await;
}

/// A [`crate::KafkaDecoder`] of JSON for a mirror pipeline, without `tables.primary_key`.
fn json_decoder() -> Arc<crate::KafkaDecoder> {
    Arc::new(
        crate::KafkaDecoder::new(crate::DecoderConfig {
            encoding: crate::Encoding::Json,
            options: DecodeOptions::default(),
            primary_key: BTreeMap::new(),
            column_types: BTreeMap::new(),
            keyless: false,
        })
        .unwrap(),
    )
}

/// A Debezium JSON change event's value on `topic`: its row `columns` (`(name, type)`, `id`
/// NOT NULL), `op` and `after`.
fn dbz_value(topic: &str, op: &str, columns: &[(&str, &str)], after: Value) -> String {
    let fields: Vec<Value> = columns
        .iter()
        .map(|(n, t)| json!({"type": t, "optional": *n != "id", "field": n}))
        .collect();
    let row = |field: &str| json!({"type": "struct", "optional": true, "name": format!("{topic}.Value"), "field": field, "fields": fields});
    json!({
        "schema": {"type": "struct", "optional": false, "name": format!("{topic}.Envelope"), "fields": [
            row("before"), row("after"), {"type": "string", "optional": false, "field": "op"},
        ]},
        "payload": {"before": null, "after": after, "op": op},
    })
    .to_string()
}

/// A Debezium JSON key on `topic`: `id int64`.
fn dbz_key(topic: &str, id: i64) -> String {
    json!({
        "schema": {"type": "struct", "optional": false, "name": format!("{topic}.Key"), "fields": [
            {"type": "int64", "optional": false, "field": "id"},
        ]},
        "payload": {"id": id},
    })
    .to_string()
}

/// Sends `value` to `topic`'s `partition`, with `key` or none.
async fn send_dbz(p: &FutureProducer, topic: &str, partition: i32, key: Option<&str>, value: &str) {
    let mut record = FutureRecord::<str, str>::to(topic)
        .partition(partition)
        .payload(value);
    if let Some(k) = key {
        record = record.key(k);
    }
    p.send(record, T).await.map_err(|(e, _)| e).unwrap();
}

/// The one table `resolve_tables` gives, nothing halted or skipped: its columns' names and its
/// identifier.
async fn resolved_one(c: &KafkaConnector) -> (Vec<String>, Vec<String>) {
    let resolved = c.resolve_tables().await.unwrap();
    assert!(
        resolved.halted.is_empty() && resolved.skipped.is_empty(),
        "{resolved:?}"
    );
    let [schema] = &resolved.tables[..] else {
        panic!("{resolved:?}")
    };
    (
        schema.columns().iter().map(|c| c.name.clone()).collect(),
        schema.identifier().to_vec(),
    )
}

/// D-M21c.5 (as executed): the columns are the newest message's, the Data-Flow spec's; a
/// Debezium truncate has no key, so the identifier is the key schema of the keyed message before
/// it.
#[tokio::test]
async fn a_truncate_last_in_its_topic_leaves_the_identifier_to_the_key_before_it() {
    require_it!();
    let prefix = unique("ktrunc");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    let insert = dbz_value(
        &topic,
        "c",
        &[("id", "int64"), ("v", "string")],
        json!({"id": 1, "v": "a"}),
    );
    send_dbz(&p, &topic, 0, Some(&dbz_key(&topic, 1)), &insert).await;
    // The truncate's writer has a column more: its columns, not the insert's, are the table's.
    let columns = [("id", "int64"), ("v", "string"), ("w", "int32")];
    let truncate = dbz_value(&topic, "t", &columns, Value::Null);
    send_dbz(&p, &topic, 0, None, &truncate).await;
    let c = KafkaConnector::new(&pipeline(&prefix, "public.*", ""), json_decoder()).unwrap();
    assert_eq!(
        resolved_one(&c).await,
        (vec!["id".into(), "v".into(), "w".into()], vec!["id".into()])
    );
    delete(&topic).await;
}

/// D-M21c.5 (as executed), across partitions: an older keyed message on one and a newer
/// unkeyed one on another give the newer one's columns and the older one's key.
#[tokio::test]
async fn the_columns_are_the_newest_message_s_and_the_key_the_newest_keyed_one_s() {
    require_it!();
    let prefix = unique("kmixed");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 2).await;
    let p = producer();
    let older = dbz_value(
        &topic,
        "c",
        &[("id", "int64"), ("v", "string")],
        json!({"id": 1, "v": "a"}),
    );
    send_dbz(&p, &topic, 0, Some(&dbz_key(&topic, 1)), &older).await;
    // A later timestamp than the first's.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let columns = [("id", "int64"), ("v", "string"), ("w", "int32")];
    let newer = dbz_value(&topic, "c", &columns, json!({"id": 2, "v": "b", "w": 7}));
    send_dbz(&p, &topic, 1, None, &newer).await;
    let c = KafkaConnector::new(&pipeline(&prefix, "public.*", ""), json_decoder()).unwrap();
    assert_eq!(
        resolved_one(&c).await,
        (vec!["id".into(), "v".into(), "w".into()], vec!["id".into()])
    );
    delete(&topic).await;
}

/// The start's newest messages read in batches (each its own wait) are the ones read at once:
/// across a topic's partitions, the newest with a value and the newest with a key.
#[tokio::test]
async fn the_newest_messages_read_in_batches_are_the_same() {
    require_it!();
    let topic = unique("knewestbatch");
    create(&topic, 3).await;
    let p = producer();
    // Partition 0: a keyed message; 1: a newer one without a key; 2: a tombstone, newest.
    send_dbz(&p, &topic, 0, Some("k0"), "v0").await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    send_dbz(&p, &topic, 1, None, "v1").await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    send_tombstone(&p, &topic, 2).await;
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", BROKER)
        .set("group.id", &topic)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "error")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "false");
    let reads: Vec<_> = (0..3).map(|p| (topic.clone(), p, 0, 1)).collect();
    let at = |n: &crate::consumer::TopicNewest| {
        use rdkafka::Message;
        let at = |m: &Option<Arc<rdkafka::message::OwnedMessage>>| {
            m.as_ref().map(|m| (m.partition(), m.offset()))
        };
        (at(&n.value), at(&n.keyed))
    };
    let mut got = vec![];
    for batch in [1, crate::consumer::NEWEST_BATCH] {
        let newest = crate::consumer::newest_messages_in(cfg.clone(), reads.clone(), T, batch)
            .await
            .unwrap();
        got.push(at(&newest[&topic]));
    }
    assert_eq!(got, [(Some((1, 0)), Some((2, 0))); 2]);
    delete(&topic).await;
}

/// A [`crate::KafkaDecoder`] of JSON upsert topics for a mirror pipeline, with `primary_key`.
fn json_upsert_decoder(primary_key: &[(&str, &[&str])]) -> Arc<crate::KafkaDecoder> {
    let options = data_avalanche_codec::decode::DecodeOptions {
        envelope: data_avalanche_codec::decode::Envelope::Upsert,
        ..Default::default()
    };
    Arc::new(
        crate::KafkaDecoder::new(crate::DecoderConfig {
            encoding: crate::Encoding::Json,
            options,
            primary_key: primary_key
                .iter()
                .map(|(t, k)| ((*t).to_owned(), k.iter().map(|c| (*c).to_owned()).collect()))
                .collect(),
            column_types: BTreeMap::new(),
            keyless: false,
        })
        .unwrap(),
    )
}

/// An upsert topic keyed by a scalar (`ExtractField$Key`), its newest keyed message a
/// tombstone: without `tables.primary_key` its table has no identifier (`NO_IDENTIFIER`); with
/// it, the table streams its rows as upserts and a tombstone as a delete of that column.
#[tokio::test]
async fn a_scalar_keyed_upsert_topic_streams_by_its_primary_key() {
    require_it!();
    let prefix = unique("kscalar");
    let topic = format!("{prefix}.public.orders");
    create(&topic, 1).await;
    let p = producer();
    let key = |id: i64| {
        json!({"schema": {"type": "int64", "optional": false}, "payload": id}).to_string()
    };
    let row = |id: i64, v: &str| {
        json!({
            "schema": {"type": "struct", "optional": false, "name": format!("{topic}.Value"), "fields": [
                {"type": "int64", "optional": false, "field": "id"},
                {"type": "string", "optional": true, "field": "v"},
            ]},
            "payload": {"id": id, "v": v},
        })
        .to_string()
    };
    let tombstone = |id: i64| {
        let k = key(id);
        let p = &p;
        let topic = &topic;
        async move {
            p.send(FutureRecord::<str, str>::to(topic).partition(0).key(&k), T)
                .await
                .map_err(|(e, _)| e)
                .unwrap();
        }
    };
    send_dbz(&p, &topic, 0, Some(&key(1)), &row(1, "a")).await;
    tombstone(1).await;
    let table = TableRef::new("public", "orders");
    let pipeline = pipeline(&prefix, "public.*", "");
    let unkeyed = KafkaConnector::new(&pipeline, json_upsert_decoder(&[])).unwrap();
    let resolved = unkeyed.resolve_tables().await.unwrap();
    assert_eq!(resolved.halted, [(table.clone(), HaltReason::NoIdentifier)]);
    let c = KafkaConnector::new(
        &pipeline,
        json_upsert_decoder(&[("public.orders", &["id"])]),
    )
    .unwrap();
    let resolved = c.resolve_tables().await.unwrap();
    let [schema] = &resolved.tables[..] else {
        panic!("{resolved:?}")
    };
    assert_eq!(schema.identifier(), ["id"]);
    let StartPlan::Snapshot { from, .. } = c
        .prepare(None, std::slice::from_ref(&table))
        .await
        .unwrap()
        .plan
    else {
        panic!("a first start snapshots")
    };
    let mut s = c
        .open_stream(&Checkpoint::from(from), std::slice::from_ref(schema))
        .await
        .unwrap();
    send_dbz(&p, &topic, 0, Some(&key(2)), &row(2, "b")).await;
    tombstone(2).await;
    let mut changes = vec![];
    while changes.len() < 2 {
        let item = tokio::time::timeout(T, s.next()).await.unwrap().unwrap();
        if let StreamItem::Change(e) = item {
            changes.push((e.op, e.before.clone(), e.after.clone()));
        }
    }
    let id = |i: i64| Some(Row(vec![("id".to_owned(), C::Int64(i))]));
    assert_eq!(changes[0].0, Op::Update);
    assert_eq!(
        changes[0].2.as_ref().unwrap().get("v"),
        Some(&C::Text("b".into()))
    );
    assert_eq!(changes[1], (Op::Delete, id(2), None));
    s.close().await.unwrap();
    delete(&topic).await;
}

/// Debezium JSON events through [`crate::KafkaDecoder`] (`Encoding::Json`): `id int64` the key,
/// `v string`, `w int32`, the source's commit time `source.ts_ms` 1_700_000_000_000.
mod debezium_json {
    use data_avalanche_core::{SchemaChange, SchemaHint};

    use super::*;

    const OLD: &[(&str, &str)] = &[("id", "int64"), ("v", "string")];
    const NEW: &[(&str, &str)] = &[("id", "int64"), ("v", "string"), ("w", "int32")];
    const TS_MS: i64 = 1_700_000_000_000;

    fn field(name: &str, t: &str, optional: bool) -> Value {
        json!({"type": t, "optional": optional, "field": name})
    }

    /// A Debezium JSON change event on `topic`, of row `columns` (`id` NOT NULL): its key (`None`
    /// for a truncate, as Debezium writes one) and its value.
    fn event(
        topic: &str,
        op: &str,
        columns: &[(&str, &str)],
        before: Value,
        after: Value,
    ) -> (Option<String>, String) {
        event_with(topic, op, columns, &["id"], before, after)
    }

    /// [`event`], the columns `required` NOT NULL (`"optional": false`), the others nullable.
    fn event_with(
        topic: &str,
        op: &str,
        columns: &[(&str, &str)],
        required: &[&str],
        before: Value,
        after: Value,
    ) -> (Option<String>, String) {
        let fields: Vec<Value> = columns
            .iter()
            .map(|(n, t)| field(n, t, !required.contains(n)))
            .collect();
        let row = |f: &str| json!({"type": "struct", "optional": true, "name": format!("{topic}.Value"), "field": f, "fields": fields});
        let value = json!({
            "schema": {"type": "struct", "optional": false, "name": format!("{topic}.Envelope"), "fields": [
                row("before"), row("after"),
                {"type": "struct", "optional": false, "field": "source", "fields": [field("ts_ms", "int64", false)]},
                field("op", "string", false),
            ]},
            "payload": {"before": before, "after": after, "source": {"ts_ms": TS_MS}, "op": op},
        });
        let key = after.get("id").or(before.get("id")).map(|id| {
            json!({
                "schema": {"type": "struct", "optional": false, "name": format!("{topic}.Key"), "fields": [field("id", "int64", false)]},
                "payload": {"id": id},
            })
            .to_string()
        });
        (key, value.to_string())
    }

    async fn send_event(p: &FutureProducer, topic: &str, (key, value): (Option<String>, String)) {
        send_dbz(p, topic, 0, key.as_deref(), &value).await;
    }

    async fn insert(p: &FutureProducer, topic: &str, columns: &[(&str, &str)], after: Value) {
        send_event(p, topic, event(topic, "c", columns, Value::Null, after)).await;
    }

    fn connector(p: &Pipeline) -> KafkaConnector {
        KafkaConnector::new(p, json_decoder()).unwrap()
    }

    /// The one table `resolve_tables` gives.
    async fn resolved(c: &KafkaConnector) -> TableSchema {
        let resolved = c.resolve_tables().await.unwrap();
        assert!(
            resolved.halted.is_empty() && resolved.skipped.is_empty(),
            "{resolved:?}"
        );
        let [schema] = &resolved.tables[..] else {
            panic!("{resolved:?}")
        };
        schema.clone()
    }

    /// `schema`'s table replayed from its topic's start, then streamed.
    async fn replaying(c: &KafkaConnector, schema: &TableSchema) -> Box<dyn ChangeStream> {
        let StartPlan::Snapshot { from, .. } = c
            .prepare(None, std::slice::from_ref(schema.table()))
            .await
            .unwrap()
            .plan
        else {
            panic!("a first start snapshots")
        };
        c.open_replaying(
            &Checkpoint::from(from),
            std::slice::from_ref(schema),
            &[Replay {
                schema: schema.clone(),
                after: None,
                then_stream: true,
                limit: 10,
            }],
        )
        .await
        .unwrap()
    }

    /// The replay's rows, through its last chunk.
    async fn replayed_rows(s: &mut Box<dyn ChangeStream>) -> Vec<Row> {
        let mut rows = vec![];
        loop {
            let item = take(s, 1).await.pop().unwrap();
            let StreamItem::Replay(chunk) = item else {
                panic!("{item:?} before the last chunk")
            };
            rows.extend(chunk.events.iter().map(|e| e.after.clone().unwrap()));
            if chunk.next.is_none() {
                return rows;
            }
        }
    }

    /// The next transaction's items, `Begin` through `Commit`, keep-alives left out.
    async fn transaction(s: &mut Box<dyn ChangeStream>) -> Vec<StreamItem> {
        let deadline = tokio::time::Instant::now() + T;
        let mut out = vec![];
        loop {
            let item = tokio::time::timeout_at(deadline, s.next())
                .await
                .unwrap_or_else(|_| panic!("timed out after {out:#?}"))
                .unwrap();
            match item {
                StreamItem::KeepAlive(_) if out.is_empty() => continue,
                StreamItem::Commit(_) => {
                    out.push(item);
                    return out;
                }
                item => out.push(item),
            }
        }
    }

    /// Two `(id, v)` messages and one `(id, v, w)`: the newest decides the table's schema.
    async fn three_messages(p: &FutureProducer, topic: &str) {
        insert(p, topic, OLD, json!({"id": 1, "v": "a"})).await;
        insert(p, topic, OLD, json!({"id": 2, "v": "b"})).await;
        insert(p, topic, NEW, json!({"id": 3, "v": "c", "w": 7})).await;
    }

    /// D-M21c.5 and D-M21c.7: the table's schema is the newest message's, and a replay reads the
    /// older messages into it, the column they lack null.
    #[tokio::test]
    async fn the_schema_at_start_is_the_newest_message_s_and_a_replay_reads_older_ones_into_it() {
        require_it!();
        let prefix = unique("kdbzstart");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        three_messages(&producer(), &topic).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let columns: Vec<_> = schema
            .columns()
            .iter()
            .map(|c| (c.name.as_str(), c.value_type.clone(), c.nullable))
            .collect();
        assert_eq!(
            columns,
            [
                ("id", V::Int64, false),
                ("v", V::Text, true),
                ("w", V::Int32, true)
            ]
        );
        assert_eq!(schema.identifier(), ["id"]);
        let mut s = replaying(&c, &schema).await;
        let w: Vec<_> = replayed_rows(&mut s)
            .await
            .iter()
            .map(|r| r.get("w").cloned())
            .collect();
        assert_eq!(w, [Some(C::Null), Some(C::Null), Some(C::Int32(7))]);
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// DA-SRC-44: a live message of a writer the table's schema holds (an older one's, without a
    /// column added since) is read into the schema, the column it lacks null, with no signal.
    #[tokio::test]
    async fn an_older_writer_is_read_into_the_table_s_schema_without_a_signal() {
        require_it!();
        let prefix = unique("kdbzolder");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        three_messages(&p, &topic).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let mut s = replaying(&c, &schema).await;
        assert_eq!(replayed_rows(&mut s).await.len(), 3);
        let update = event(&topic, "u", OLD, Value::Null, json!({"id": 3, "v": "d"}));
        send_event(&p, &topic, update).await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin { .. },
            StreamItem::Change(e),
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        let after: Vec<_> = e
            .after
            .as_ref()
            .unwrap()
            .0
            .iter()
            .map(|(n, v)| (n.as_str(), v.clone()))
            .collect();
        assert_eq!(
            after,
            [
                ("id", C::Int64(3)),
                ("v", C::Text("d".into())),
                ("w", C::Null)
            ]
        );
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// D-M21c.6: a live message whose writer's columns the table's schema can't hold (a column
    /// added) is preceded, in its transaction, by a schema signal of them, and the stream reads
    /// on with them; the signal's columns augment the table by name. An older writer's message
    /// after it is read into them (DA-SRC-44).
    #[tokio::test]
    async fn a_writer_the_table_can_t_hold_is_signalled_before_its_change() {
        require_it!();
        let prefix = unique("kdbzsignal");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        insert(&p, &topic, OLD, json!({"id": 1, "v": "a"})).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let mut s = replaying(&c, &schema).await;
        assert_eq!(replayed_rows(&mut s).await.len(), 1);
        insert(&p, &topic, NEW, json!({"id": 2, "v": "b", "w": 7})).await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin { .. },
            StreamItem::SchemaSignal { table, hint, .. },
            StreamItem::Change(e),
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        assert_eq!((table, e.op), (schema.table(), Op::Insert));
        insert(&p, &topic, OLD, json!({"id": 3, "v": "c"})).await;
        let got = transaction(&mut s).await;
        assert!(
            matches!(&got[..], [StreamItem::Begin { .. }, StreamItem::Change(e), StreamItem::Commit(_)]
                if e.after.as_ref().unwrap().get("w") == Some(&C::Null)),
            "{got:#?}"
        );
        let (delta, new) = c.augment(&schema, hint).await.unwrap();
        assert!(
            matches!(&delta.changes[..], [SchemaChange::AddColumn(c)] if c.name == "w"),
            "{delta:?}"
        );
        let SchemaHint::Columns(columns) = hint else {
            panic!("{hint:?}")
        };
        let new = new.unwrap();
        assert_eq!(
            (new.columns(), new.identifier()),
            (&columns[..], &["id".to_owned()][..])
        );
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// DA-SRC-44 (S-M21d.3): an older writer lacking a column the table has NOT NULL (Protobuf's
    /// defaults, or `ADD COLUMN … NOT NULL DEFAULT`) is held all the same: the column isn't an
    /// identifier one, so its rows take a null, with no signal.
    #[tokio::test]
    async fn an_older_writer_without_a_required_column_is_held() {
        require_it!();
        let prefix = unique("kdbzrequired");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        let newer = event_with(
            &topic,
            "c",
            NEW,
            &["id", "w"],
            Value::Null,
            json!({"id": 1, "v": "a", "w": 7}),
        );
        send_event(&p, &topic, newer).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        assert!(!schema.column("w").unwrap().nullable, "{schema:?}");
        let mut s = replaying(&c, &schema).await;
        assert_eq!(replayed_rows(&mut s).await.len(), 1);
        insert(&p, &topic, OLD, json!({"id": 2, "v": "b"})).await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin { .. },
            StreamItem::Change(e),
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        assert_eq!(e.after.as_ref().unwrap().get("w"), Some(&C::Null));
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// DA-SRC-44 (S-M21d.3): a column whose drop was held stays through the next schema signal:
    /// the signal carries the writer's columns and the table's it lacks, kept nullable, so the
    /// table's columns only grow, and the change after it is read into them.
    #[tokio::test]
    async fn a_held_drop_stays_through_the_next_change() {
        require_it!();
        const LATER: &[(&str, &str)] = &[("id", "int64"), ("v", "string"), ("x", "string")];
        let prefix = unique("kdbzkeep");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        insert(&p, &topic, NEW, json!({"id": 1, "v": "a", "w": 7})).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let mut s = replaying(&c, &schema).await;
        assert_eq!(replayed_rows(&mut s).await.len(), 1);
        // `w` dropped upstream: the table holds the writer, no signal.
        insert(&p, &topic, OLD, json!({"id": 2, "v": "b"})).await;
        let got = transaction(&mut s).await;
        assert!(
            matches!(&got[..], [StreamItem::Begin { .. }, StreamItem::Change(e), StreamItem::Commit(_)]
                if e.after.as_ref().unwrap().get("w") == Some(&C::Null)),
            "{got:#?}"
        );
        // Then `x` added: one signal, `w` kept.
        insert(&p, &topic, LATER, json!({"id": 3, "v": "c", "x": "y"})).await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin { .. },
            StreamItem::SchemaSignal { hint, .. },
            StreamItem::Change(e),
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        let SchemaHint::Columns(columns) = hint else {
            panic!("{hint:?}")
        };
        let columns: Vec<_> = columns
            .iter()
            .map(|c| (c.name.as_str(), c.value_type.clone(), c.nullable))
            .collect();
        assert_eq!(
            columns,
            [
                ("id", V::Int64, false),
                ("v", V::Text, true),
                ("w", V::Int32, true),
                ("x", V::Text, true),
            ]
        );
        let (delta, _) = c.augment(&schema, hint).await.unwrap();
        assert!(
            matches!(&delta.changes[..], [SchemaChange::AddColumn(c)] if c.name == "x"),
            "{delta:?}"
        );
        let after: Vec<_> = e
            .after
            .as_ref()
            .unwrap()
            .0
            .iter()
            .map(|(n, v)| (n.as_str(), v.clone()))
            .collect();
        assert_eq!(
            after,
            [
                ("id", C::Int64(3)),
                ("v", C::Text("c".into())),
                ("w", C::Null),
                ("x", C::Text("y".into())),
            ]
        );
        // The same writer again: no signal, read into the table's columns.
        insert(&p, &topic, LATER, json!({"id": 4, "v": "d", "x": "z"})).await;
        let got = transaction(&mut s).await;
        assert!(
            matches!(&got[..], [StreamItem::Begin { .. }, StreamItem::Change(e), StreamItem::Commit(_)]
                if e.after.as_ref().unwrap().get("w") == Some(&C::Null)
                    && e.after.as_ref().unwrap().0.len() == 4),
            "{got:#?}"
        );
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// DA-SRC-44: a topic of two partitions, read behind an upstream `ADD COLUMN` that its
    /// partitions passed at different offsets, interleaves the writers before and after it. The
    /// table's schema moves once, to the newer writer's, and the older writer's rows are read
    /// into it.
    #[tokio::test]
    async fn interleaved_writers_across_partitions_signal_once() {
        require_it!();
        let prefix = unique("kdbzinterleave");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 2).await;
        let p = producer();
        let on = |partition, columns, after| {
            let (key, value) = event(&topic, "c", columns, Value::Null, after);
            (partition, key, value)
        };
        for (partition, key, value) in [
            on(0, OLD, json!({"id": 1, "v": "a"})),
            on(1, OLD, json!({"id": 2, "v": "b"})),
        ] {
            send_dbz(&p, &topic, partition, key.as_deref(), &value).await;
        }
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let mut s = replaying(&c, &schema).await;
        assert_eq!(replayed_rows(&mut s).await.len(), 2);
        // Partition 0 passed the ALTER, partition 1 not yet: their messages alternate.
        for (partition, key, value) in [
            on(0, NEW, json!({"id": 3, "v": "c", "w": 3})),
            on(1, OLD, json!({"id": 4, "v": "d"})),
            on(0, NEW, json!({"id": 5, "v": "e", "w": 5})),
            on(1, OLD, json!({"id": 6, "v": "f"})),
            // An older writer on partition 0 after its newer ones (a partition's order is kept),
            // so whichever partition is read first, an older message follows a newer one.
            on(0, OLD, json!({"id": 7, "v": "g"})),
        ] {
            send_dbz(&p, &topic, partition, key.as_deref(), &value).await;
        }
        let mut signals = 0;
        let mut w = BTreeMap::new();
        for _ in 0..5 {
            for item in transaction(&mut s).await {
                match item {
                    StreamItem::SchemaSignal { .. } => signals += 1,
                    StreamItem::Change(e) => {
                        let after = e.after.unwrap();
                        let Some(C::Int64(id)) = after.get("id").cloned() else {
                            panic!("{after:?}")
                        };
                        // The partitions' order isn't fixed: a row read before the signal has no `w` (null).
                        w.insert(id, after.get("w").cloned().unwrap_or(C::Null));
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(signals, 1);
        assert_eq!(
            w,
            BTreeMap::from([
                (3, C::Int32(3)),
                (4, C::Null),
                (5, C::Int32(5)),
                (6, C::Null),
                (7, C::Null),
            ])
        );
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// DA-SRC-44 for a widening: once the table's column is the newer writer's `int64`, an older
    /// writer's `int32` value is widened into it, with no signal and no halt.
    #[tokio::test]
    async fn an_older_narrower_writer_is_widened_not_signalled() {
        require_it!();
        const WIDE: &[(&str, &str)] = &[("id", "int64"), ("v", "string"), ("w", "int64")];
        let prefix = unique("kdbzwiden");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        insert(&p, &topic, WIDE, json!({"id": 1, "v": "a", "w": 1})).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let mut s = replaying(&c, &schema).await;
        assert_eq!(replayed_rows(&mut s).await.len(), 1);
        insert(&p, &topic, NEW, json!({"id": 2, "v": "b", "w": 7})).await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin { .. },
            StreamItem::Change(e),
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        assert_eq!(e.after.as_ref().unwrap().get("w"), Some(&C::Int64(7)));
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// Debezium's op `t` streams as the table's truncate, at the source's commit time.
    #[tokio::test]
    async fn a_truncate_streams_with_its_source_time() {
        require_it!();
        let prefix = unique("kdbztrunc");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        insert(&p, &topic, OLD, json!({"id": 1, "v": "a"})).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let StartPlan::Snapshot { from, .. } = c
            .prepare(None, std::slice::from_ref(schema.table()))
            .await
            .unwrap()
            .plan
        else {
            panic!("a first start snapshots")
        };
        let mut s = c
            .open_stream(&Checkpoint::from(from), std::slice::from_ref(&schema))
            .await
            .unwrap();
        send_event(
            &p,
            &topic,
            event(&topic, "t", OLD, Value::Null, Value::Null),
        )
        .await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin {
                commit_ts_micros, ..
            },
            StreamItem::Truncate { tables, .. },
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        assert_eq!(*commit_ts_micros, 1_700_000_000_000_000);
        assert_eq!(tables, std::slice::from_ref(schema.table()));
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// D-M21c.6 for a truncate: one whose writer's columns differ from the table's is preceded,
    /// in its transaction, by a schema signal of them (the spec's "a message").
    #[tokio::test]
    async fn a_truncate_of_new_columns_is_signalled_before_it() {
        require_it!();
        let prefix = unique("kdbztruncnew");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        insert(&p, &topic, OLD, json!({"id": 1, "v": "a"})).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let StartPlan::Snapshot { from, .. } = c
            .prepare(None, std::slice::from_ref(schema.table()))
            .await
            .unwrap()
            .plan
        else {
            panic!("a first start snapshots")
        };
        let mut s = c
            .open_stream(&Checkpoint::from(from), std::slice::from_ref(&schema))
            .await
            .unwrap();
        send_event(
            &p,
            &topic,
            event(&topic, "t", NEW, Value::Null, Value::Null),
        )
        .await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin { .. },
            StreamItem::SchemaSignal {
                hint: SchemaHint::Columns(columns),
                ..
            },
            StreamItem::Truncate { tables, .. },
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        let names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "v", "w"]);
        assert_eq!(tables, std::slice::from_ref(schema.table()));
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// D-M21c.8: a replay can't apply a truncate: the table halts, the text saying where.
    #[tokio::test]
    async fn a_truncate_in_a_replay_halts_the_table() {
        require_it!();
        let prefix = unique("kdbzrtrunc");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        insert(&p, &topic, OLD, json!({"id": 1, "v": "a"})).await;
        send_event(
            &p,
            &topic,
            event(&topic, "t", OLD, Value::Null, Value::Null),
        )
        .await;
        insert(&p, &topic, OLD, json!({"id": 2, "v": "b"})).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        let mut s = replaying(&c, &schema).await;
        let got = transaction(&mut s).await;
        let [
            StreamItem::Begin { .. },
            StreamItem::TableHalt {
                table,
                seq,
                reason: HaltReason::NotReplicable { reason },
            },
            StreamItem::Commit(_),
        ] = &got[..]
        else {
            panic!("{got:#?}")
        };
        assert_eq!(table, schema.table());
        assert_eq!(
            *seq,
            SourceSeq::Kafka {
                partition: 0,
                offset: 1
            }
        );
        assert_eq!(
            reason,
            "its topic holds a truncate (partition 0, offset 1), which a replay can't apply; the \
             table can be replayed once the topic's retention has passed it"
        );
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// D-M21c.7: a column the replay's last message carries and the table's schema lacks was
    /// added after the table resolved: the table halts in place of the replay's last chunk.
    #[tokio::test]
    async fn a_column_added_while_the_table_replays_halts_it() {
        require_it!();
        let prefix = unique("kdbzadded");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        let p = producer();
        insert(&p, &topic, OLD, json!({"id": 1, "v": "a"})).await;
        insert(&p, &topic, OLD, json!({"id": 2, "v": "b"})).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let schema = resolved(&c).await;
        assert!(schema.column("w").is_none());
        // Written after the resolve, before the replay's end.
        insert(&p, &topic, NEW, json!({"id": 3, "v": "c", "w": 7})).await;
        let mut s = replaying(&c, &schema).await;
        let mut got = vec![];
        let deadline = tokio::time::Instant::now() + T;
        while !got
            .iter()
            .any(|i| matches!(i, StreamItem::TableHalt { .. }))
        {
            let item = tokio::time::timeout_at(deadline, s.next())
                .await
                .unwrap_or_else(|_| panic!("timed out after {got:#?}"))
                .unwrap();
            got.push(item);
        }
        // Whatever the stream had ready after the halt.
        while let Ok(item) = tokio::time::timeout(Duration::from_millis(500), s.next()).await {
            got.push(item.unwrap());
        }
        let halts: Vec<_> = got
            .iter()
            .filter_map(|i| match i {
                StreamItem::TableHalt { seq, reason, .. } => Some((seq, reason)),
                _ => None,
            })
            .collect();
        let [(seq, HaltReason::SchemaMismatch { column, detail })] = &halts[..] else {
            panic!("{got:#?}")
        };
        assert_eq!(
            **seq,
            SourceSeq::Kafka {
                partition: 0,
                offset: 2
            }
        );
        assert_eq!(column, "w");
        assert_eq!(
            detail,
            "the topic's newest messages carry it, and the table's schema resolved before them: \
             a re-snapshot resolves it again"
        );
        assert!(
            !got.iter()
                .any(|i| matches!(i, StreamItem::Replay(c) if c.next.is_none())),
            "no last chunk: {got:#?}"
        );
        s.close().await.unwrap();
        delete(&topic).await;
    }

    /// D-M21c.1 (KS-P3): a JSON topic written without schemas halts its table at start, the text
    /// naming `schemas.enable`; no columns are inferred.
    #[tokio::test]
    async fn a_schemaless_json_topic_halts_at_start() {
        require_it!();
        let prefix = unique("kdbzschemaless");
        let topic = format!("{prefix}.public.orders");
        create(&topic, 1).await;
        send_dbz(&producer(), &topic, 0, None, &json!({"id": 1}).to_string()).await;
        let c = connector(&pipeline(&prefix, "public.*", ""));
        let resolved = c.resolve_tables().await.unwrap();
        assert!(
            resolved.tables.is_empty() && resolved.skipped.is_empty(),
            "{resolved:?}"
        );
        let [(table, HaltReason::NotReplicable { reason })] = &resolved.halted[..] else {
            panic!("{resolved:?}")
        };
        assert_eq!(*table, TableRef::new("public", "orders"));
        assert_eq!(
            reason,
            "a message can't be read: the value has no schema: a JSON topic needs its messages' \
             schemas (JsonConverter's schemas.enable)"
        );
        delete(&topic).await;
    }
}
