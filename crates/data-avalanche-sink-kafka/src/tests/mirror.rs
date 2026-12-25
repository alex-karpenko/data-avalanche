//! Mirror upsert topics (`write_mode: mirror`, M20f) against the test broker and test-infra's
//! schema registry (`DATA_AVALANCHE_IT`): one transaction of a change set's tombstones and rows
//! and its marker record, the guard, the fence, a truncate's and an oversized row's halts, the
//! compacted topic, a table's write mode kept, a dropped column, and the rows in Avro and
//! Protobuf.

use data_avalanche_core::WriteMode;
use data_avalanche_pipeline::TableBuffer;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};

use super::avro::{REGISTRY, avro_config, get, id_of, latest, raw};
use super::protobuf::{decoded, protobuf_config};
use super::*;
use crate::{RegistryConfig, SubjectStrategy};

fn mirror_config(mut c: KafkaSinkConfig) -> KafkaSinkConfig {
    c.write_mode = WriteMode::Mirror;
    c
}

fn mirror(prefix: &str) -> KafkaSink {
    bound(mirror_config(config(prefix)))
}

/// One flush of `changes` (in one transaction committed at `commit`), as a mirror's buffer
/// collapses them: each key once, its last image (`note`, when the table has it, null).
fn set_of(schema: TableSchema, commit: u64, changes: &[Change<'_>]) -> TableChangeSet {
    let table = schema.table().clone();
    let note = schema.column("note").is_some();
    let mut b = TableBuffer::new(schema, &[]).unwrap();
    for (i, (op, id, doc)) in changes.iter().enumerate() {
        let Some(op) = *op else {
            b.truncate().unwrap();
            continue;
        };
        let mut image = Row(vec![
            ("id".into(), C::Int64(*id)),
            ("doc".into(), C::Text((*doc).into())),
        ]);
        if note {
            image.0.push(("note".into(), C::Null));
        }
        let (before, after) = match op {
            Op::Delete => (Some(Row(vec![("id".into(), C::Int64(*id))])), None),
            _ => (None, Some(image)),
        };
        b.apply(&CdcEvent {
            op,
            table: table.clone(),
            before,
            after,
            source_pos: SourcePosition::Pg(Lsn(commit - 5)),
            change_seq: SourceSeq::Pg(Lsn(commit * 10 + i as u64)),
            xid: commit,
            commit_ts_micros: 1_700_000_000_000_000,
        })
        .unwrap();
    }
    b.commit_txn();
    let lineage = Lineage {
        source_db: "127.0.0.1/shop".into(),
        pipeline: "p".into(),
    };
    b.flush(
        &lineage,
        PositionRange {
            start: SourcePosition::Pg(Lsn(1)),
            end: SourcePosition::Pg(Lsn(commit)),
            last_change: SourcePosition::Pg(Lsn(commit)),
        },
        None,
    )
}

fn set(commit: u64, changes: &[Change<'_>]) -> TableChangeSet {
    set_of(schema(false, true), commit, changes)
}

async fn commit(s: &KafkaSink, cs: TableChangeSet, epoch: u64) -> Result<CommitOutcome, SinkError> {
    let m = CommitMarker {
        owner_epoch: epoch,
        committed_position: cs.position.end.clone(),
        pipeline_id: s.config().pipeline_id.clone(),
        pin: None,
        snapshot: None,
    };
    s.commit(cs, m).await
}

/// The upsert topic's messages as `id doc`, a tombstone `- id`.
fn rows(prefix: &str) -> Vec<String> {
    messages(&plain(), &format!("{prefix}.public.items"))
        .into_iter()
        .map(|(key, value)| {
            let id = &key.unwrap()["payload"]["id"];
            match value {
                None => format!("- {id}"),
                Some(v) => format!("{id} {}", v["payload"]["doc"].as_str().unwrap()),
            }
        })
        .collect()
}

#[tokio::test]
async fn a_mirror_refuses_appends_and_keyless_tables_before_any_connection() {
    let mut c = KafkaSinkConfig::new("p", "x", vec!["localhost:1".into()]);
    c.write_mode = WriteMode::Mirror;
    let s = KafkaSink::new(c);
    let l = log(&[(10, &[(INS, 1, "a")])]);
    let e = s.append(l.clone(), marker(1, &l)).await.unwrap_err();
    assert!(e.to_string().contains("needs write_mode changelog"), "{e}");
    let e = s.ensure_table(&spec(false)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("has no key")),
        "{e}"
    );
    assert!(s.capabilities().write_modes.contains(&WriteMode::Mirror));
}

#[tokio::test]
async fn a_mirror_commit_is_its_tombstones_rows_and_marker_in_one_transaction() {
    require_it!();
    let prefix = unique("mirror");
    let s = mirror(&prefix);
    s.ensure_table(&spec(true)).await.unwrap();
    let first = set(10, &[(INS, 1, "a"), (INS, 2, "b"), (UPD, 1, "c")]);
    assert!(matches!(
        commit(&s, first.clone(), 1).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(
        rows(&prefix),
        ["2 b", "1 c"],
        "each key's last image once, in the order of their last changes"
    );
    let (_, value) = &messages(&plain(), &format!("{prefix}.public.items"))[1];
    let v = value.as_ref().unwrap();
    assert_eq!(
        v["payload"],
        serde_json::json!({"id": 1, "doc": "c"}),
        "the row alone"
    );
    assert_eq!(v["schema"]["name"], format!("{prefix}.public.items.Value"));
    assert_eq!(v["schema"]["optional"], false);
    // A replay is skipped, by this writer and by a restarted one.
    assert!(matches!(
        commit(&s, first.clone(), 1).await.unwrap(),
        CommitOutcome::SkippedCovered
    ));
    let again = mirror(&prefix);
    assert!(matches!(
        commit(&again, first, 1).await.unwrap(),
        CommitOutcome::SkippedCovered
    ));
    let second = set(20, &[(DEL, 2, ""), (UPD, 1, "d")]);
    assert!(matches!(
        commit(&again, second, 1).await.unwrap(),
        CommitOutcome::Committed { version: 2, .. }
    ));
    assert_eq!(
        rows(&prefix),
        ["2 b", "1 c", "- 2", "1 d"],
        "the delete first"
    );
    // A set without rows moves the marker alone.
    assert!(matches!(
        commit(&again, set(30, &[]), 1).await.unwrap(),
        CommitOutcome::Committed { version: 2, .. }
    ));
    assert_eq!(rows(&prefix).len(), 4);
    let m = mirror(&prefix)
        .table_state(&items())
        .await
        .unwrap()
        .marker
        .unwrap();
    assert_eq!(m.committed_position, SourcePosition::Pg(Lsn(30)));
    let facts = again.facts(&items()).await.unwrap().unwrap();
    assert_eq!(facts.version, 2);
}

/// A reposition (a source change, Data-Flow Phase 4 step 7) moves the marker onto the new
/// server's position, even a lower one: the marker is replaced, not joined. It writes no message
/// and keeps the version.
#[tokio::test]
async fn a_mirror_reposition_replaces_the_marker_and_writes_nothing() {
    require_it!();
    let prefix = unique("mrepos");
    let s = mirror(&prefix);
    s.ensure_table(&spec(true)).await.unwrap();
    commit(&s, set(10, &[(INS, 1, "a")]), 1).await.unwrap();
    commit(&s, set(30, &[]), 1).await.unwrap();
    let mut repos = set(5, &[]);
    let at = SourcePosition::Pg(Lsn(5));
    repos.position = PositionRange {
        start: at.clone(),
        end: at.clone(),
        last_change: at.clone(),
    };
    repos.reposition = true;
    assert!(matches!(
        commit(&s, repos, 1).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(rows(&prefix), ["1 a"], "no message");
    let m = mirror(&prefix)
        .table_state(&items())
        .await
        .unwrap()
        .marker
        .unwrap();
    assert_eq!(
        m.committed_position, at,
        "the reposition's own, not the union"
    );
    let facts = s.facts(&items()).await.unwrap().unwrap();
    assert_eq!(facts.version, 1);
}

#[tokio::test]
async fn a_newer_owner_fences_a_mirror_commit() {
    require_it!();
    let prefix = unique("mfence");
    let s = mirror(&prefix);
    s.ensure_table(&spec(true)).await.unwrap();
    commit(&s, set(10, &[(INS, 1, "a")]), 2).await.unwrap();
    assert_eq!(
        commit(&s, set(20, &[(INS, 2, "b")]), 1).await.unwrap(),
        CommitOutcome::Fenced { current_epoch: 2 }
    );
    assert_eq!(rows(&prefix), ["1 a"]);
}

/// D-M20f.5: a row's value has the set's own columns. After a drop the sink's table keeps the
/// column (its marker record's schema), but later rows lack it, as Debezium's after-image does.
#[tokio::test]
async fn a_dropped_column_leaves_the_later_rows() {
    require_it!();
    let prefix = unique("mdrop");
    let s = mirror(&prefix);
    s.ensure_table(&TableSpec::new(&schema(true, true), vec![]).unwrap())
        .await
        .unwrap();
    commit(&s, set_of(schema(true, true), 10, &[(INS, 1, "a")]), 1)
        .await
        .unwrap();
    let drop = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::DropColumn("note".into())],
    };
    assert!(matches!(
        s.evolve(&items(), &drop, 1).await.unwrap(),
        EvolveOutcome::Degraded { .. }
    ));
    commit(&s, set(20, &[(INS, 2, "b")]), 1).await.unwrap();
    let payloads: Vec<serde_json::Value> = messages(&plain(), &format!("{prefix}.public.items"))
        .into_iter()
        .map(|(_, v)| v.unwrap()["payload"].clone())
        .collect();
    assert_eq!(
        payloads,
        [
            serde_json::json!({"id": 1, "doc": "a", "note": null}),
            serde_json::json!({"id": 2, "doc": "b"}),
        ]
    );
}

#[tokio::test]
async fn an_oversized_row_halts_a_mirror_table_and_writes_nothing() {
    require_it!();
    let prefix = unique("msize");
    let mut c = mirror_config(config(&prefix));
    c.max_message_bytes = 4096;
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    let big = "x".repeat(8192);
    let e = commit(&s, set(10, &[(INS, 1, &big)]), 1).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("max_message_bytes")),
        "{e}"
    );
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    commit(&s, set(10, &[(INS, 1, "a")]), 1).await.unwrap();
    assert_eq!(rows(&prefix), ["1 a"]);
}

#[tokio::test]
async fn a_truncate_halts_a_mirror_table_and_writes_nothing() {
    require_it!();
    let prefix = unique("mtrunc");
    let s = mirror(&prefix);
    s.ensure_table(&spec(true)).await.unwrap();
    commit(&s, set(10, &[(INS, 1, "a")]), 1).await.unwrap();
    let e = commit(&s, set(20, &[(TRUNC, 0, ""), (INS, 2, "b")]), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("can't clear a topic")
            && reason.contains("create it again, compacted")),
        "{e}"
    );
    assert_eq!(rows(&prefix), ["1 a"]);
    let m = s.table_state(&items()).await.unwrap().marker.unwrap();
    assert_eq!(
        m.committed_position,
        SourcePosition::Pg(Lsn(10)),
        "the marker stays"
    );
}

#[tokio::test]
async fn an_upsert_topic_is_created_compacted_unless_topic_config_says_otherwise() {
    require_it!();
    let prefix = unique("mcompact");
    let s = mirror(&prefix);
    s.ensure_table(&spec(true)).await.unwrap();
    let topic = format!("{prefix}.public.items");
    assert_eq!(s.cleanup_policy(&topic).await.unwrap(), "compact");
    // A topic that deletes is the operator's choice: accepted, with a warning.
    let prefix = unique("mdelete");
    let mut c = mirror_config(config(&prefix));
    c.topic_config
        .insert("cleanup.policy".into(), "delete".into());
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    assert_eq!(
        s.cleanup_policy(&format!("{prefix}.public.items"))
            .await
            .unwrap(),
        "delete"
    );
    commit(&s, set(10, &[(INS, 1, "a")]), 1).await.unwrap();
    assert_eq!(rows(&prefix), ["1 a"]);
    // So is one that compacts and deletes (warned of: old rows age out).
    let prefix = unique("mcompactdelete");
    let mut c = mirror_config(config(&prefix));
    c.topic_config
        .insert("cleanup.policy".into(), "compact,delete".into());
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    assert_eq!(
        s.cleanup_policy(&format!("{prefix}.public.items"))
            .await
            .unwrap(),
        "compact,delete"
    );
    commit(&s, set(10, &[(INS, 1, "a")]), 1).await.unwrap();
    assert_eq!(rows(&prefix), ["1 a"]);
}

/// An upsert topic that isn't compacted, or also deletes, gets a warning: one that deletes drops
/// the rows unchanged for longer than its retention.
#[test]
fn an_upsert_topic_that_isnt_only_compacted_is_warned_of() {
    use crate::admin::upsert_topic_warning;
    assert_eq!(upsert_topic_warning("t", "compact"), None);
    assert_eq!(upsert_topic_warning("t", " compact "), None);
    let w = upsert_topic_warning("t", "delete").unwrap();
    assert!(w.contains("isn't compacted"), "{w}");
    for policy in ["compact,delete", "delete, compact"] {
        let w = upsert_topic_warning("t", policy).unwrap();
        assert!(
            w.contains("also deletes") && w.contains("retention.ms"),
            "{w}"
        );
    }
}

#[tokio::test]
async fn a_table_keeps_the_write_mode_it_was_created_with() {
    require_it!();
    let prefix = unique("mmode");
    bound(config(&prefix))
        .ensure_table(&spec(true))
        .await
        .unwrap();
    let e = mirror(&prefix).ensure_table(&spec(true)).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason }
            if reason.contains("write_mode changelog") && reason.contains("keeps the mode")
                && reason.contains("(and sink.kafka.markers_topic, if it is set)")),
        "{e}"
    );
}

#[tokio::test]
async fn an_avro_upsert_topic_registers_its_row_as_record_value() {
    require_it!();
    let prefix = unique("mavro");
    let topic = format!("{prefix}.public.items");
    let mut registry = RegistryConfig::new(REGISTRY);
    registry.subject_strategy = SubjectStrategy::Record;
    let s = bound(mirror_config(avro_config(&prefix, registry)));
    s.ensure_table(&spec(true)).await.unwrap();
    commit(&s, set(10, &[(INS, 1, "a"), (DEL, 2, "")]), 1)
        .await
        .unwrap();
    let got = raw(&topic);
    assert_eq!(got.len(), 2, "the delete's tombstone, then the row");
    assert!(got[0].1.is_none(), "the tombstone");
    let (key_id, _) = latest(&format!("{topic}.Key")).await;
    let (value_id, value_schema) = latest(&format!("{topic}.Value")).await;
    assert!(
        got.iter()
            .all(|(k, _)| id_of(k.as_deref().unwrap()) == key_id)
    );
    let row = got[1].1.as_deref().unwrap();
    assert_eq!(id_of(row), value_id);
    assert_eq!(value_schema["name"], "Value");
    assert_eq!(value_schema["namespace"], topic.as_str());
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    let text = get(&format!("/schemas/ids/{value_id}")).await;
    store
        .set(
            Fingerprint::Id(value_id),
            AvroSchema::new(text["schema"].as_str().unwrap().into()),
        )
        .unwrap();
    let mut d = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .build_decoder()
        .unwrap();
    assert_eq!(d.decode(row).unwrap(), row.len(), "one datum");
    let b = d.flush().unwrap().unwrap();
    assert_eq!(b.num_rows(), 1);
    let id = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
    let doc = b.column_by_name("doc").unwrap().as_string::<i32>();
    assert_eq!((id.value(0), doc.value(0)), (1, "a"));
}

#[tokio::test]
async fn a_protobuf_upsert_topic_s_rows_are_message_value() {
    require_it!();
    let prefix = unique("mproto");
    let topic = format!("{prefix}.public.items");
    let s = bound(mirror_config(protobuf_config(
        &prefix,
        RegistryConfig::new(REGISTRY),
    )));
    s.ensure_table(&spec(true)).await.unwrap();
    commit(&s, set(10, &[(INS, 1, "a"), (DEL, 2, "")]), 1)
        .await
        .unwrap();
    let got = raw(&topic);
    assert_eq!(got.len(), 2, "the delete's tombstone, then the row");
    assert!(got[0].1.is_none(), "the tombstone's value is null");
    let row = got[1].1.as_deref().unwrap();
    let registered = get(&format!("/schemas/ids/{}", id_of(row))).await;
    let text = registered["schema"].as_str().unwrap();
    assert!(
        text.lines().any(|l| l == format!("package {topic};")),
        "{text}"
    );
    assert!(text.contains("message Value {"), "{text}");
    let value = decoded(row, "Value").await;
    assert_eq!(value.get_field_by_name("id").unwrap().as_i64(), Some(1));
    assert_eq!(value.get_field_by_name("doc").unwrap().as_str(), Some("a"));
    let key = decoded(got[1].0.as_deref().unwrap(), "Key").await;
    assert_eq!(key.get_field_by_name("id").unwrap().as_i64(), Some(1));
}
