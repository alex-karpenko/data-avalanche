//! A changelog table's append (Data-Flow §Delta Lake realization, changelog mode; S-M19b.1): the
//! log's events in the table's physical types (Hop 3b), the before-image struct included and the
//! unchanged masks as one list of names, for a write that lands them with the marker.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema};
use data_avalanche_core::{BEFORE_IMAGE_COLUMN, SinkError, TableChangeLog, unchanged_names};
use deltalake::kernel::{DataType as DeltaType, StructType};

use crate::convert::to_delta;
use crate::error::permanent;
use crate::table::UNCHANGED_COLUMN;
use crate::types::{column_logical, logical_of, physical_type};

/// The before-image struct of a changelog table.
fn image_of(table: &StructType) -> Result<&StructType, SinkError> {
    match table.field(BEFORE_IMAGE_COLUMN).map(|f| f.data_type()) {
        Some(DeltaType::Struct(s)) => Ok(s),
        _ => Err(permanent(format!(
            "the changelog table has no {BEFORE_IMAGE_COLUMN:?} struct"
        ))),
    }
}

/// Checks the log against the table: each column of the log's schema is a column of the table
/// holding the same Hop 2 type, and each source column is in the before-image too (the log may
/// lack columns: soft-dropped, or added after it). Every table column a changelog writes is
/// nullable, so a lacking one is written NULL.
pub fn check_log_columns(log: &TableChangeLog, table: &StructType) -> Result<(), SinkError> {
    let image = image_of(table)?;
    for f in log.schema.fields() {
        let column = table.field(f.name()).ok_or_else(|| {
            permanent(format!(
                "column {:?} isn't in table {} (evolve first)",
                f.name(),
                log.table
            ))
        })?;
        let held = column_logical(column).map_err(permanent)?;
        if data_avalanche_core::arrow_type(&held) != *f.data_type() {
            let logical = logical_of(f).map_err(permanent)?;
            return Err(permanent(format!(
                "column {:?} of {} holds {held}, the log has {logical}",
                f.name(),
                log.table
            )));
        }
        if !data_avalanche_core::LINEAGE_COLUMNS.contains(&f.name().as_str())
            && image.field(f.name()).is_none()
        {
            return Err(permanent(format!(
                "column {:?} of {} isn't in its before-image (evolve first)",
                f.name(),
                log.table
            )));
        }
    }
    Ok(())
}

/// The Arrow field a Delta column is written as: [`physical_type`], and a struct's fields in turn.
fn physical_field(name: &str, delta: &DeltaType, nullable: bool) -> Result<Field, SinkError> {
    let data_type = match delta {
        DeltaType::Struct(s) => DataType::Struct(
            s.fields()
                .map(|c| physical_field(c.name(), c.data_type(), c.is_nullable()))
                .collect::<Result<Fields, _>>()?,
        ),
        other => physical_type(other).map_err(permanent)?,
    };
    Ok(Field::new(name, data_type, nullable))
}

/// The before-image: each table field of the struct from the log's, converted, else NULL.
fn before_image(batch: &RecordBatch, image: &StructType) -> Result<ArrayRef, SinkError> {
    let column = batch
        .column_by_name(BEFORE_IMAGE_COLUMN)
        .ok_or_else(|| permanent(format!("an event batch lacks {BEFORE_IMAGE_COLUMN:?}")))?;
    let log = column.as_struct();
    let DataType::Struct(log_fields) = column.data_type() else {
        return Err(permanent(format!("{BEFORE_IMAGE_COLUMN:?} isn't a struct")));
    };
    let mut fields = Vec::new();
    let mut children = Vec::new();
    for c in image.fields() {
        let field = physical_field(c.name(), c.data_type(), true)?;
        let child = match log_fields.find(c.name()) {
            Some((i, f)) => {
                let logical = logical_of(f).map_err(permanent)?;
                to_delta(log.column(i), &logical, c.data_type()).map_err(permanent)?
            }
            None => new_null_array(field.data_type(), batch.num_rows()),
        };
        fields.push(Field::new(c.name(), child.data_type().clone(), true));
        children.push(child);
    }
    Ok(Arc::new(StructArray::new(
        Fields::from(fields),
        children,
        log.nulls().cloned(),
    )))
}

/// The log's event batches in the table's physical types and column order, ready to write.
pub fn event_batches(
    log: &TableChangeLog,
    table: &StructType,
) -> Result<Vec<RecordBatch>, SinkError> {
    let image = image_of(table)?;
    let mut out = Vec::new();
    for batch in &log.events {
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for column in table.fields() {
            let array = if column.name() == BEFORE_IMAGE_COLUMN {
                before_image(batch, image)?
            } else if column.name() == UNCHANGED_COLUMN {
                unchanged_names(batch)
            } else {
                match batch.schema_ref().column_with_name(column.name()) {
                    Some((i, f)) => {
                        let logical = logical_of(f).map_err(permanent)?;
                        to_delta(batch.column(i), &logical, column.data_type())
                            .map_err(permanent)?
                    }
                    None => {
                        let f = physical_field(column.name(), column.data_type(), true)?;
                        new_null_array(f.data_type(), batch.num_rows())
                    }
                }
            };
            fields.push(Field::new(
                column.name(),
                array.data_type().clone(),
                column.is_nullable(),
            ));
            columns.push(array);
        }
        out.push(
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                .map_err(|e| permanent(e.to_string()))?,
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_cast::display::{ArrayFormatter, FormatOptions};
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        CommitOutcome, Sink, SourcePosition, TableChangeLog, TxnPin, WriteMode, upsert_schema,
    };

    use super::*;
    use crate::test_support::{
        Change, Changelog, change_set, keyless_orders, local, log_marker, marker, orders, spec,
        upserts,
    };
    use crate::{DeltaSink, DeltaSinkConfig};

    fn sink(dir: &tempfile::TempDir, write_mode: WriteMode) -> DeltaSink {
        DeltaSink::new(DeltaSinkConfig {
            pipeline_id: "p".into(),
            location: local(dir),
            table: Default::default(),
            merge_memory_limit: None,
            write_mode,
        })
    }

    async fn changelog(dir: &tempfile::TempDir) -> DeltaSink {
        let s = sink(dir, WriteMode::Changelog);
        s.ensure_table(&spec(&orders())).await.unwrap();
        s
    }

    async fn append(s: &DeltaSink, log: TableChangeLog, epoch: u64) -> CommitOutcome {
        let m = log_marker(epoch, &log);
        s.append(log, m).await.unwrap()
    }

    /// Each event as `_op|id|doc|before.doc|unchanged`, `-` for NULL, in `_seq` order.
    async fn events(s: &DeltaSink) -> Vec<String> {
        let b = s.events(orders().table()).await.unwrap().unwrap();
        let opts = FormatOptions::default().with_null("-");
        let before = b.column_by_name(BEFORE_IMAGE_COLUMN).unwrap().as_struct();
        let columns = [
            b.column_by_name("_op").unwrap(),
            b.column_by_name("id").unwrap(),
            b.column_by_name("doc").unwrap(),
            before.column_by_name("doc").unwrap(),
            b.column_by_name(UNCHANGED_COLUMN).unwrap(),
        ];
        let f: Vec<_> = columns
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
            .collect();
        (0..b.num_rows())
            .map(|r| {
                f.iter()
                    .map(|f| f.value(r).to_string())
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect()
    }

    fn commit_actions(dir: &tempfile::TempDir, version: u64) -> Vec<serde_json::Value> {
        let path = dir
            .path()
            .join(format!("public/orders/_delta_log/{version:020}.json"));
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn an_append_lands_its_events_and_its_marker_in_one_commit() {
        let dir = tempfile::tempdir().unwrap();
        let s = changelog(&dir).await;
        let mut cl = Changelog::new(None);
        cl.txn(
            1,
            20,
            &[Change::Insert(1, Some("a")), Change::Insert(2, None)],
        );
        cl.txn(
            2,
            30,
            &[
                Change::Update(1, "a", "b"),
                Change::Touch(2),
                Change::Delete(1),
                Change::Truncate,
            ],
        );
        let CommitOutcome::Committed { version, .. } = append(&s, cl.flush(), 1).await else {
            panic!("committed")
        };
        assert_eq!(version, 1);
        let actions = commit_actions(&dir, 1);
        let kinds: Vec<&str> = actions
            .iter()
            .map(|a| a.as_object().unwrap().keys().next().unwrap().as_str())
            .collect();
        assert!(kinds.contains(&"add") && kinds.contains(&"txn") && kinds.contains(&"commitInfo"));
        let info = actions.iter().find_map(|a| a.get("commitInfo")).unwrap();
        assert_eq!(info["data-avalanche.committed_position"], "pg:0/1E");
        assert!(info.get(crate::PIN_KEY).is_none(), "no slice, no pin");
        assert_eq!(
            events(&s).await,
            [
                "I|1|a|-|-",
                "I|2|-|-|-",
                "U|1|b|a|-",
                "U|2|-|-|[doc]",
                "D|1|-|-|-",
                "T|-|-|-|-",
            ]
        );
        let state = s.table_state(orders().table()).await.unwrap();
        assert_eq!(
            state.schema.unwrap(),
            upsert_schema_nullable(),
            "no before-image, no list"
        );
        let m = state.marker.unwrap();
        assert_eq!(
            (m.committed_position, m.pin),
            (SourcePosition::Pg(Lsn(30)), None)
        );
    }

    /// The changelog table's Hop 2 schema: `orders`' upsert schema, every source column nullable.
    fn upsert_schema_nullable() -> arrow_schema::SchemaRef {
        let s = upsert_schema(&orders());
        let fields: Vec<_> = s
            .fields()
            .iter()
            .map(|f| {
                let lineage = data_avalanche_core::LINEAGE_COLUMNS.contains(&f.name().as_str());
                f.as_ref()
                    .clone()
                    .with_nullable(!lineage || f.is_nullable())
            })
            .collect();
        Arc::new(Schema::new_with_metadata(fields, s.metadata().clone()))
    }

    #[tokio::test]
    async fn a_slice_is_pinned_and_a_replay_of_its_transaction_appends_each_event_once() {
        let dir = tempfile::tempdir().unwrap();
        let s = changelog(&dir).await;
        let ins = [
            Change::Insert(1, Some("a")),
            Change::Insert(2, Some("b")),
            Change::Insert(3, Some("c")),
        ];
        let mut cl = Changelog::new(Some(2));
        let slices = cl.open(1, 20, &ins);
        assert_eq!(slices.len(), 1);
        assert!(matches!(
            append(&s, slices[0].clone(), 1).await,
            CommitOutcome::Committed { .. }
        ));
        let pin = TxnPin {
            txn: SourcePosition::Pg(Lsn(15)),
            events: 2,
        };
        let m = s
            .table_state(orders().table())
            .await
            .unwrap()
            .marker
            .unwrap();
        assert_eq!(m.pin, Some(pin));
        // A crash before the commit: the replay reads the whole transaction again.
        let mut replay = Changelog::new(Some(2));
        let again = replay.open(1, 20, &ins);
        assert_eq!(
            append(&s, again[0].clone(), 2).await,
            CommitOutcome::SkippedCovered
        );
        replay.commit(1, 20);
        assert!(matches!(
            append(&s, replay.flush(), 2).await,
            CommitOutcome::Committed { .. }
        ));
        assert_eq!(events(&s).await, ["I|1|a|-|-", "I|2|b|-|-", "I|3|c|-|-"]);
        let m = s
            .table_state(orders().table())
            .await
            .unwrap()
            .marker
            .unwrap();
        assert_eq!(
            (m.committed_position, m.pin),
            (SourcePosition::Pg(Lsn(20)), None)
        );
        // The whole transaction once more: landed, so skipped.
        let mut third = Changelog::new(None);
        third.txn(1, 20, &ins);
        assert_eq!(
            append(&s, third.flush(), 2).await,
            CommitOutcome::SkippedCovered
        );
    }

    /// DA-SINK-24: a commit file the walk-back can't read for a moment is a storage error,
    /// retried, not a reason to halt the table.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_walk_back_that_cant_read_a_commit_file_is_transient() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let s = changelog(&dir).await;
        let mut cl = Changelog::new(None);
        cl.txn(1, 20, &[Change::Insert(1, Some("a"))]);
        append(&s, cl.flush(), 1).await;
        // Another pipeline's commit on top (version 2), then a checkpoint: a fresh open loads
        // from the checkpoint and the walk-back reads 2 (foreign), then 1 (own).
        let q = DeltaSink::new(DeltaSinkConfig {
            pipeline_id: "q".into(),
            location: local(&dir),
            table: Default::default(),
            merge_memory_limit: None,
            write_mode: WriteMode::Changelog,
        });
        let mut other = Changelog::new(None);
        other.txn(1, 25, &[Change::Insert(9, Some("z"))]);
        let log = other.flush();
        let mut m = log_marker(1, &log);
        m.pipeline_id = "q".into();
        q.append(log, m).await.unwrap();
        let url = local(&dir).table_url(orders().table()).unwrap();
        let t = deltalake::open_table(url).await.unwrap();
        assert_eq!(t.version(), Some(2));
        deltalake::checkpoints::create_checkpoint(&t, None)
            .await
            .unwrap();
        let commit = dir
            .path()
            .join("public/orders/_delta_log/00000000000000000001.json");
        let mode = |m| std::fs::set_permissions(&commit, std::fs::Permissions::from_mode(m));
        mode(0o000).unwrap();
        if std::fs::read(&commit).is_ok() {
            mode(0o644).unwrap();
            eprintln!("skipped: the file stays readable (running as root)");
            return;
        }
        let fresh = sink(&dir, WriteMode::Changelog);
        let err = fresh.table_state(orders().table()).await.unwrap_err();
        assert!(err.is_transient(), "table_state: {err:?}");
        let mut next = Changelog::new(None);
        next.txn(2, 30, &[Change::Insert(2, Some("b"))]);
        let log = next.flush();
        let m = log_marker(1, &log);
        let err = fresh.append(log.clone(), m.clone()).await.unwrap_err();
        assert!(err.is_transient(), "append: {err:?}");
        mode(0o644).unwrap();
        assert!(matches!(
            fresh.append(log, m).await.unwrap(),
            CommitOutcome::Committed { .. }
        ));
        // Each event once, whatever the file order within the table.
        let mut held = events(&fresh).await;
        held.sort();
        assert_eq!(held, ["I|1|a|-|-", "I|2|b|-|-", "I|9|z|-|-"]);
    }

    #[tokio::test]
    async fn a_zombie_s_append_is_fenced() {
        let dir = tempfile::tempdir().unwrap();
        let s = changelog(&dir).await;
        let mut cl = Changelog::new(None);
        cl.txn(1, 20, &[Change::Insert(1, Some("a"))]);
        assert!(matches!(
            append(&s, cl.flush(), 2).await,
            CommitOutcome::Committed { .. }
        ));
        cl.txn(2, 30, &[Change::Insert(2, Some("b"))]);
        assert_eq!(
            append(&s, cl.flush(), 1).await,
            CommitOutcome::Fenced { current_epoch: 2 }
        );
        assert_eq!(events(&s).await, ["I|1|a|-|-"]);
    }

    #[tokio::test]
    async fn a_table_keeps_the_write_mode_it_was_made_for() {
        let dir = tempfile::tempdir().unwrap();
        changelog(&dir).await;
        let mirror = sink(&dir, WriteMode::Mirror);
        let cs = change_set(
            10,
            vec![upserts(&upsert_schema(&orders()), &[(1, Some("a"))], None)],
            vec![],
        );
        let m = marker(1, &cs);
        let err = mirror.commit(cs, m).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("was created for write_mode Changelog"),
            "{err}"
        );

        let other = tempfile::tempdir().unwrap();
        let mirror = sink(&other, WriteMode::Mirror);
        mirror.ensure_table(&spec(&orders())).await.unwrap();
        let mut cl = Changelog::new(None);
        cl.txn(1, 20, &[Change::Insert(1, Some("a"))]);
        let log = cl.flush();
        let m = log_marker(1, &log);
        let err = sink(&other, WriteMode::Changelog)
            .append(log, m)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("was created for write_mode Mirror"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn an_append_is_refused_when_the_log_no_longer_says_what_the_table_holds() {
        let dir = tempfile::tempdir().unwrap();
        let s = changelog(&dir).await;
        let mut cl = Changelog::new(None);
        cl.txn(1, 20, &[Change::Insert(1, Some("a"))]);
        assert!(matches!(
            append(&s, cl.flush(), 1).await,
            CommitOutcome::Committed { .. }
        ));
        // A checkpoint at the table's version, then the own commit's file cleaned up: the log no
        // longer holds the own marker (the OPTIMIZE commits nothing on a one-file table).
        let url = local(&dir).table_url(orders().table()).unwrap();
        let mut t = deltalake::DeltaTableBuilder::from_url(url)
            .unwrap()
            .build()
            .unwrap();
        t.load().await.unwrap();
        let t = t.optimize().await.unwrap().0;
        deltalake::checkpoints::create_checkpoint(&t, None)
            .await
            .unwrap();
        std::fs::remove_file(
            dir.path()
                .join("public/orders/_delta_log/00000000000000000001.json"),
        )
        .unwrap();
        let fresh = sink(&dir, WriteMode::Changelog);
        cl.txn(2, 30, &[Change::Insert(2, Some("b"))]);
        let log = cl.flush();
        let m = log_marker(1, &log);
        let err = fresh.append(log, m).await.unwrap_err();
        assert!(
            matches!(err, SinkError::Permanent { .. })
                && err.to_string().contains("could repeat events"),
            "{err}"
        );
        // The sink that wrote the commit can't load past the missing file either: the failure
        // drops its handle, and the next try reads the log afresh and refuses too (D-M19b.4).
        cl.txn(3, 40, &[Change::Insert(3, Some("c"))]);
        let log = cl.flush();
        let m = log_marker(1, &log);
        let err = s.append(log.clone(), m.clone()).await.unwrap_err();
        assert!(matches!(err, SinkError::Transient { .. }), "{err}");
        let err = s.append(log, m).await.unwrap_err();
        assert!(err.to_string().contains("could repeat events"), "{err}");
    }

    #[tokio::test]
    async fn a_reposition_stores_its_own_position_and_no_event() {
        let dir = tempfile::tempdir().unwrap();
        let s = changelog(&dir).await;
        let mut cl = Changelog::new(None);
        cl.txn(1, 0x30, &[Change::Insert(1, Some("a"))]);
        assert!(matches!(
            append(&s, cl.flush(), 1).await,
            CommitOutcome::Committed { .. }
        ));
        let log = TableChangeLog::marker_only(
            orders().table().clone(),
            upsert_schema(&orders()),
            vec!["id".into()],
            SourcePosition::Pg(Lsn(4)),
            true,
        );
        assert!(matches!(
            append(&s, log, 1).await,
            CommitOutcome::Committed { .. }
        ));
        let m = s
            .table_state(orders().table())
            .await
            .unwrap()
            .marker
            .unwrap();
        assert_eq!(m.committed_position, SourcePosition::Pg(Lsn(4)));
        assert_eq!(m.pin, None, "a reposition carries no pin");
        assert_eq!(events(&s).await.len(), 1);
    }

    /// M20a (DA-SINK-15): a keyless table's log (an empty identifier) is repositioned onto
    /// another server's positions: the marker-only append under the empty identifier commits,
    /// stores the reposition's own position, and leaves the events as they were.
    #[tokio::test]
    async fn a_keyless_log_is_repositioned() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir, WriteMode::Changelog);
        s.ensure_table(&spec(&keyless_orders())).await.unwrap();
        let mut cl = Changelog::keyless();
        // A duplicate row, as a table with no key can hold.
        cl.txn(
            1,
            0x30,
            &[Change::Insert(1, Some("a")), Change::Insert(1, Some("a"))],
        );
        let log = cl.flush();
        assert!(log.identifier.is_empty());
        assert!(matches!(
            append(&s, log, 1).await,
            CommitOutcome::Committed { .. }
        ));
        let held = events(&s).await;
        assert_eq!(held, ["I|1|a|-|-", "I|1|a|-|-"]);
        // The new server's position sits below the old marker's.
        let log = TableChangeLog::marker_only(
            orders().table().clone(),
            upsert_schema(&keyless_orders()),
            vec![],
            SourcePosition::Pg(Lsn(4)),
            true,
        );
        assert!(matches!(
            append(&s, log, 1).await,
            CommitOutcome::Committed { .. }
        ));
        let state = s.table_state(orders().table()).await.unwrap();
        assert!(state.identifier.is_empty(), "{:?}", state.identifier);
        let m = state.marker.unwrap();
        assert_eq!(m.committed_position, SourcePosition::Pg(Lsn(4)));
        assert_eq!(m.pin, None, "a reposition carries no pin");
        assert_eq!(events(&s).await, held);
    }

    #[tokio::test]
    async fn an_added_column_reaches_the_before_image() {
        use data_avalanche_core::{ColumnSchema, ColumnValueType as V, SchemaChange, SchemaDelta};
        let dir = tempfile::tempdir().unwrap();
        let s = changelog(&dir).await;
        let mut before_note = Changelog::new(None);
        before_note.txn(
            1,
            20,
            &[Change::Insert(1, Some("a")), Change::Update(1, "a", "b")],
        );
        append(&s, before_note.flush(), 1).await;
        let delta = SchemaDelta {
            table: orders().table().clone(),
            changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
                "note",
                V::Text,
                "text",
            ))],
        };
        s.evolve(orders().table(), &delta, 1).await.unwrap();
        s.evolve(orders().table(), &delta, 1).await.unwrap();
        let b = s.events(orders().table()).await.unwrap().unwrap();
        let DataType::Struct(image) = b
            .schema()
            .field_with_name(BEFORE_IMAGE_COLUMN)
            .unwrap()
            .data_type()
            .clone()
        else {
            panic!("a struct")
        };
        assert!(image.find("note").is_some(), "{image:?}");
        assert!(b.schema().field_with_name("note").is_ok());
        let state = s
            .table_state(orders().table())
            .await
            .unwrap()
            .schema
            .unwrap();
        assert!(state.field_with_name("note").is_ok());
        assert!(state.field_with_name(BEFORE_IMAGE_COLUMN).is_err());

        // An update that carries `note`, then one from a log made without it (before the column).
        let mut with_note = Changelog::with_note().starting_at(10);
        with_note.txn(2, 40, &[Change::Noted(1, "x", "y")]);
        append(&s, with_note.flush(), 1).await;
        let mut without = Changelog::new(None).starting_at(20);
        without.txn(3, 60, &[Change::Update(1, "b", "c")]);
        append(&s, without.flush(), 1).await;

        let b = s.events(orders().table()).await.unwrap().unwrap();
        let opts = FormatOptions::default().with_null("-");
        let notes = |c: &dyn Array| {
            let f = ArrayFormatter::try_new(c, &opts).unwrap();
            (0..c.len())
                .map(|r| f.value(r).to_string())
                .collect::<Vec<_>>()
        };
        let before = b.column_by_name(BEFORE_IMAGE_COLUMN).unwrap().as_struct();
        assert_eq!(
            notes(before.column_by_name("note").unwrap()),
            ["-", "-", "x", "-"],
            "before.note: NULL before the column, the value after, NULL from an older log"
        );
        assert_eq!(
            notes(b.column_by_name("note").unwrap()),
            ["-", "-", "y", "-"]
        );
        assert_eq!(
            notes(b.column_by_name("_op").unwrap()),
            ["I", "U", "U", "U"]
        );
    }
}
