use std::collections::HashSet;

use arrow_array::{Array, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, SchemaRef};
use thiserror::Error;

use crate::{SourcePosition, TableRef, UNCHANGED_MASK_PREFIX};

/// The stream range a flush covers: changes after `start` (the previous checkpoint) up to and
/// including `end`. `end` is what the sink records as the table's `committed_position` (the flush
/// frontier, Data-Flow §Checkpoint rule); `last_change` is what the position guard compares
/// (Delivery §3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionRange {
    pub start: SourcePosition,
    pub end: SourcePosition,
    /// The commit position of the range's last transaction that wrote this table: at most `end`,
    /// which a keep-alive or another table's transaction moves past it. A replay of the same
    /// transactions has the same `last_change` whatever its frontier, so the guard skips it.
    pub last_change: SourcePosition,
}

/// Marks a slice of an oversized transaction flushed before the source commit (split commits,
/// Large_Transaction §1). A slice's range ends at `txn_start`: the table's marker stays pinned there
/// until the source commit, so a crash replays the whole transaction and the slices re-apply as
/// idempotent upserts. What the transaction writes after its last slice goes out with the next
/// ordinary flush, whose range ends at the commit. The sink's position guard treats slices specially
/// ([`crate::CommitMarker::covers`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitInfo {
    pub txn_start: SourcePosition,
    /// The transaction's identity, as [`crate::LogTxn::txn`] (Data-Flow, a transaction's
    /// identity): unlike `txn_start`, a frontier, no keep-alive moves it. The mirror's guard skips
    /// a slice only once the stored position has landed it (DA-SINK-20).
    pub txn: SourcePosition,
    /// 1 for the first slice of the transaction.
    pub slice: u32,
}

/// One table's collapsed changes for one flush: the sink-neutral boundary type (Data-Flow Phase 3,
/// Multi_Sink §6.2).
///
/// Invariants ([`TableChangeSet::validate`]):
/// - `identifier` names at least one column (a table without a key halts before it gets here,
///   Ghost_Row_Dedup §3);
/// - every upsert batch has `schema`'s fields, then zero or more unchanged-mask columns
///   ([`UNCHANGED_MASK_PREFIX`]), the same for every batch;
/// - every delete batch starts with the identifier columns;
/// - a key appears at most once across `upserts` and `deletes` (a PK-changing UPDATE is two keys);
/// - identifier values are never NULL;
/// - the range doesn't run backwards, `last_change` is inside it, and a slice's range ends at its
///   `txn_start`;
/// - a snapshot set is not a slice, and carries a truncate only without rows (a job's truncate,
///   DA-SNAP-15); a keyset chunk's only upserts, a replayed log's deletes too (D-M21a.2).
#[derive(Debug, Clone)]
pub struct TableChangeSet {
    pub table: TableRef,
    /// The canonical upsert schema ([`crate::upsert_schema`]).
    pub schema: SchemaRef,
    pub identifier: Vec<String>,
    /// Clear the table before applying `upserts` and `deletes` (TRUNCATE barrier).
    pub truncate: bool,
    pub upserts: Vec<RecordBatch>,
    pub deletes: Vec<RecordBatch>,
    pub position: PositionRange,
    pub split: Option<SplitInfo>,
    /// Snapshot chunk rows, read from the source now rather than replayed from the stream: the
    /// position guard never skips them ([`crate::CommitMarker::covers`]). A chunk is emitted at
    /// the stream's frontier, which the table's marker may already cover (Q-M6a-6).
    pub snapshot: bool,
    /// The table's marker is replaced by this set's position instead of joined with it: a
    /// source-change start (`SnapshotReason::SourceChanged`) moves every table onto the new
    /// server's positions, which may sit below the ones the lake has marked (DA-SRC-20), and a
    /// start moves it back to the checkpoint a log table's replay ends at, when a job emptied the
    /// table (DA-SRC-48) or, in mirror mode, when the marker is past it (DA-SRC-50). The guard
    /// never skips it; it carries no rows, no truncate and no split.
    pub reposition: bool,
    /// The upserts of a row whose key an UPDATE changed, with a value still masked: the target
    /// holds no row under the new key, so there is no value to keep. A key the same buffer
    /// deleted or moved away from isn't counted, since the target may hold it. The sink reports
    /// the rows it wrote so ([`crate::CommitCost::rows_missing`]).
    pub moved_unchanged: usize,
    /// The upserts written with NULL for an unchanged value because the row the target holds
    /// under their key isn't the one the value belongs to: the buffer deleted that key and moved
    /// another row onto it. Their masks are cleared. [`crate::CommitCost::rows_missing`] counts
    /// them too.
    pub nulled_unchanged: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid change set for {table}: {detail}")]
pub struct ChangeSetError {
    pub table: TableRef,
    pub detail: String,
}

impl TableChangeSet {
    pub fn upsert_rows(&self) -> usize {
        self.upserts.iter().map(RecordBatch::num_rows).sum()
    }

    pub fn delete_rows(&self) -> usize {
        self.deletes.iter().map(RecordBatch::num_rows).sum()
    }

    /// No rows and no truncate: committing it only moves the table's marker.
    pub fn is_empty(&self) -> bool {
        !self.truncate && self.upsert_rows() == 0 && self.delete_rows() == 0
    }

    /// Checks the invariants listed on the type.
    pub fn validate(&self) -> Result<(), ChangeSetError> {
        let err = |detail: String| ChangeSetError {
            table: self.table.clone(),
            detail,
        };
        if self.identifier.is_empty() {
            return Err(err("a change set with no identifier columns".into()));
        }
        if self.reposition && (!self.is_empty() || self.split.is_some()) {
            return Err(err(
                "a reposition carries no rows, no truncate and no split".into(),
            ));
        }
        let canonical = self.schema.fields();
        let mut upsert_extra: Option<Vec<String>> = None;
        for b in &self.upserts {
            let fields = b.schema().fields().clone();
            if fields.len() < canonical.len() || fields[..canonical.len()] != canonical[..] {
                return Err(err(
                    "an upsert batch doesn't start with the table's schema".into()
                ));
            }
            let extra: Vec<String> = fields[canonical.len()..]
                .iter()
                .map(|f| f.name().clone())
                .collect();
            for f in &fields[canonical.len()..] {
                let column = f.name().strip_prefix(UNCHANGED_MASK_PREFIX);
                let known = column.is_some_and(|c| {
                    canonical.iter().any(|k| k.name() == c)
                        && !self.identifier.iter().any(|i| i == c)
                });
                if !known || f.data_type() != &DataType::Boolean || f.is_nullable() {
                    return Err(err(format!(
                        "upsert batch column {:?} is neither in the schema nor an unchanged mask of a non-identifier column",
                        f.name()
                    )));
                }
            }
            match &upsert_extra {
                Some(prev) if prev != &extra => {
                    return Err(err("upsert batches carry different unchanged masks".into()));
                }
                _ => upsert_extra = Some(extra),
            }
        }
        for b in &self.deletes {
            let schema = b.schema();
            let names: Vec<&str> = schema
                .fields()
                .iter()
                .take(self.identifier.len())
                .map(|f| f.name().as_str())
                .collect();
            if names != self.identifier {
                return Err(err(
                    "a delete batch doesn't start with the identifier columns".into(),
                ));
            }
        }
        let (start, end) = (&self.position.start, &self.position.end);
        match end.covers(start) {
            Ok(true) => {}
            Ok(false) => {
                return Err(err(format!(
                    "position range ends at {end} before it starts at {start}"
                )));
            }
            Err(e) => {
                return Err(err(format!(
                    "position range from {start} to {end} doesn't compare: {e}"
                )));
            }
        }
        let last = &self.position.last_change;
        match (last.covers(start), end.covers(last)) {
            (Ok(true), Ok(true)) => {}
            (Err(e), _) | (_, Err(e)) => {
                return Err(err(format!(
                    "last change {last} doesn't compare with the range from {start} to {end}: {e}"
                )));
            }
            _ => {
                return Err(err(format!(
                    "last change {last} is outside the range from {start} to {end}"
                )));
            }
        }
        // A replayed log's set carries its deletes (D-M21a.2); a keyset chunk's, upserts only.
        if self.snapshot
            && (self.split.is_some()
                || (self.truncate && self.upsert_rows() + self.delete_rows() > 0))
        {
            return Err(err(
                "a snapshot set is no slice, and carries a truncate only without rows".into(),
            ));
        }
        if let Some(split) = &self.split
            && self.position.end != split.txn_start
        {
            return Err(err(format!(
                "a slice ends at {} instead of its transaction start {}",
                self.position.end, split.txn_start
            )));
        }
        if let Some(split) = &self.split
            && split.txn.dialect() != self.position.end.dialect()
        {
            return Err(err(format!(
                "a slice's transaction {} isn't in its range's dialect ({})",
                split.txn,
                self.position.end.dialect()
            )));
        }
        self.check_keys().map_err(err)
    }

    fn check_keys(&self) -> Result<(), String> {
        let key_types: Vec<SortField> = self
            .identifier
            .iter()
            .map(|name| {
                self.schema
                    .field_with_name(name)
                    .map(|f| SortField::new(f.data_type().clone()))
                    .map_err(|_| format!("identifier column {name:?} isn't in the schema"))
            })
            .collect::<Result<_, _>>()?;
        let converter = RowConverter::new(key_types).map_err(|e| e.to_string())?;
        let mut seen = HashSet::new();
        for (kind, batches) in [("upserts", &self.upserts), ("deletes", &self.deletes)] {
            for b in batches {
                let mut columns = Vec::with_capacity(self.identifier.len());
                for name in &self.identifier {
                    let c = b
                        .column_by_name(name)
                        .ok_or_else(|| format!("{kind} batch lacks identifier column {name:?}"))?;
                    if c.null_count() > 0 {
                        return Err(format!(
                            "{kind} batch has a NULL in identifier column {name:?}"
                        ));
                    }
                    columns.push(c.clone());
                }
                let rows = converter
                    .convert_columns(&columns)
                    .map_err(|e| e.to_string())?;
                for row in rows.iter() {
                    if !seen.insert(row.owned()) {
                        return Err(format!("a key appears more than once (in {kind})"));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};

    use super::*;
    use crate::position::Lsn;
    use crate::{SourcePosition, TableRef};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("doc", DataType::Utf8, true),
        ]))
    }

    fn upserts(ids: &[i64], mask: Option<&[bool]>) -> RecordBatch {
        let mut fields = schema().fields().to_vec();
        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec![Some("x"); ids.len()])),
        ];
        if let Some(m) = mask {
            fields.push(Arc::new(crate::unchanged_mask_field("doc")));
            cols.push(Arc::new(BooleanArray::from(m.to_vec())));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    fn deletes(ids: &[Option<i64>]) -> RecordBatch {
        let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        RecordBatch::try_new(s, vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
    }

    fn cs(up: Vec<RecordBatch>, del: Vec<RecordBatch>) -> TableChangeSet {
        TableChangeSet {
            table: TableRef::new("public", "t"),
            schema: schema(),
            identifier: vec!["id".into()],
            truncate: false,
            upserts: up,
            deletes: del,
            position: PositionRange {
                start: SourcePosition::Pg(Lsn(10)),
                end: SourcePosition::Pg(Lsn(20)),
                last_change: SourcePosition::Pg(Lsn(15)),
            },
            split: None,
            snapshot: false,
            reposition: false,
            moved_unchanged: 0,
            nulled_unchanged: 0,
        }
    }

    fn detail(c: TableChangeSet) -> String {
        c.validate().unwrap_err().detail
    }

    #[test]
    fn a_well_formed_set_validates() {
        let c = cs(
            vec![
                upserts(&[1, 2], Some(&[false, true])),
                upserts(&[3], Some(&[false])),
            ],
            vec![deletes(&[Some(4)])],
        );
        c.validate().unwrap();
        assert_eq!((c.upsert_rows(), c.delete_rows()), (3, 1));
        assert!(!c.is_empty());
        assert!(cs(vec![], vec![]).is_empty());
    }

    #[test]
    fn a_key_appears_at_most_once() {
        let d = detail(cs(vec![upserts(&[1], None)], vec![deletes(&[Some(1)])]));
        assert!(d.contains("more than once"), "{d}");
        let d = detail(cs(vec![upserts(&[1], None), upserts(&[1], None)], vec![]));
        assert!(d.contains("more than once"), "{d}");
    }

    #[test]
    fn identifier_values_are_never_null() {
        let d = detail(cs(vec![], vec![deletes(&[None])]));
        assert!(d.contains("NULL in identifier column \"id\""), "{d}");
    }

    #[test]
    fn a_change_set_has_an_identifier() {
        let mut c = cs(vec![upserts(&[1], None)], vec![]);
        c.identifier.clear();
        assert!(detail(c).contains("no identifier columns"));
    }

    #[test]
    fn batch_schemas_are_checked() {
        let other = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let wrong =
            RecordBatch::try_new(other.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        assert!(
            detail(cs(vec![wrong.clone()], vec![]))
                .contains("doesn't start with the table's schema")
        );
        assert!(detail(cs(vec![], vec![wrong])).contains("doesn't start with the identifier"));
        let mixed = cs(
            vec![upserts(&[1], Some(&[true])), upserts(&[2], None)],
            vec![],
        );
        assert!(detail(mixed).contains("different unchanged masks"));
    }

    #[test]
    fn a_slice_ends_at_its_transaction_start() {
        let mut c = cs(vec![upserts(&[1], None)], vec![]);
        c.split = Some(SplitInfo {
            txn_start: SourcePosition::Pg(Lsn(20)),
            txn: SourcePosition::Pg(Lsn(40)),
            slice: 1,
        });
        c.validate().unwrap();
        let mut other = c.clone();
        other.split.as_mut().unwrap().txn = "binlog:b.000001:4".parse().unwrap();
        assert!(detail(other).contains("isn't in its range's dialect"));
        c.position.end = SourcePosition::Pg(Lsn(30));
        assert!(detail(c).contains("instead of its transaction start"));
    }

    #[test]
    fn a_snapshot_set_is_no_slice_and_truncates_only_without_rows() {
        let mut c = cs(vec![upserts(&[1], None)], vec![]);
        c.snapshot = true;
        c.validate().unwrap();
        // A replayed log's set (D-M21a.2) carries its deletes.
        let mut c = cs(vec![upserts(&[1], None)], vec![deletes(&[Some(2)])]);
        c.snapshot = true;
        c.validate().unwrap();
        // A job's truncate (DA-SNAP-15): a snapshot set that empties the table, without rows.
        let mut c = cs(vec![], vec![]);
        c.snapshot = true;
        c.truncate = true;
        c.validate().unwrap();
        let refused = |f: fn(&mut TableChangeSet)| {
            let mut c = cs(vec![upserts(&[1], None)], vec![]);
            c.snapshot = true;
            f(&mut c);
            detail(c)
        };
        for d in [
            refused(|c| c.truncate = true),
            refused(|c| {
                c.split = Some(SplitInfo {
                    txn_start: SourcePosition::Pg(Lsn(20)),
                    txn: SourcePosition::Pg(Lsn(40)),
                    slice: 1,
                });
            }),
            {
                let mut c = cs(vec![], vec![deletes(&[Some(2)])]);
                c.snapshot = true;
                c.truncate = true;
                detail(c)
            },
        ] {
            assert!(d.contains("a snapshot set is no slice"), "{d}");
        }
    }

    #[test]
    fn a_reposition_carries_nothing() {
        let mut c = cs(vec![], vec![]);
        c.reposition = true;
        c.validate().unwrap();
        let refused = |f: fn(&mut TableChangeSet)| {
            let mut c = cs(vec![], vec![]);
            c.reposition = true;
            f(&mut c);
            detail(c)
        };
        for d in [
            refused(|c| c.upserts = vec![upserts(&[1], None)]),
            refused(|c| c.deletes = vec![deletes(&[Some(2)])]),
            refused(|c| c.truncate = true),
            refused(|c| {
                c.split = Some(SplitInfo {
                    txn_start: SourcePosition::Pg(Lsn(20)),
                    txn: SourcePosition::Pg(Lsn(40)),
                    slice: 1,
                });
            }),
        ] {
            assert!(d.contains("a reposition carries no rows"), "{d}");
        }
    }

    #[test]
    fn the_range_must_not_run_backwards() {
        let mut c = cs(vec![], vec![]);
        c.position.end = SourcePosition::Pg(Lsn(5));
        assert!(detail(c).contains("before it starts"));
    }

    #[test]
    fn the_last_change_is_inside_the_range() {
        for (lsn, ok) in [(10, true), (15, true), (20, true), (9, false), (21, false)] {
            let mut c = cs(vec![], vec![]);
            c.position.last_change = SourcePosition::Pg(Lsn(lsn));
            match c.validate() {
                Ok(()) => assert!(ok, "{lsn} accepted"),
                Err(e) => {
                    assert!(!ok, "{lsn}: {}", e.detail);
                    assert!(e.detail.contains("outside the range"), "{}", e.detail);
                }
            }
        }
    }

    #[test]
    fn a_range_across_dialects_names_both() {
        let mut c = cs(vec![], vec![]);
        c.position.end = SourcePosition::parse_tagged("binlog:mysql-bin.000001:4").unwrap();
        let d = detail(c);
        assert!(!d.contains("before it starts"), "{d}");
        assert!(
            d.contains("cannot combine a binlog position with a pg position"),
            "{d}"
        );
    }
}
