//! The changelog boundary (D-M19a.3–5): one table's events for one flush, in source order and with
//! their before-images, where [`TableChangeSet`] holds the collapsed end state. A changelog sink
//! appends them; the per-transaction guard ([`TableChangeLog::after`]) keeps a replay from
//! appending a transaction twice.

use std::sync::Arc;

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};

use crate::{
    ChangeSetError, CommitMarker, LINEAGE_COLUMNS, LIST_ELEMENT, PositionError, PositionRange,
    SnapshotStep, SourcePosition, SplitInfo, TableChangeSet, TableRef, TxnPin,
    UNCHANGED_MASK_PREFIX,
};

/// The nullable struct column of a log event holding the row's before-image.
pub const BEFORE_IMAGE_COLUMN: &str = "__data_avalanche_before";

/// The column a changelog event is written with that names its unchanged (TOAST) columns: a
/// list of their names, NULL when there is none. Built from the log's unchanged masks
/// ([`unchanged_names`]); a Delta changelog table and the codec's row envelope both carry it.
pub const UNCHANGED_COLUMN: &str = "__data_avalanche_unchanged";

/// The field of [`UNCHANGED_COLUMN`]: a nullable list of nullable strings.
pub fn unchanged_field() -> Field {
    Field::new(
        UNCHANGED_COLUMN,
        DataType::List(Arc::new(Field::new(LIST_ELEMENT, DataType::Utf8, true))),
        true,
    )
}

/// An event batch's unchanged masks as one list per event: the names of the masked columns, in
/// the batch's column order, NULL when none.
///
/// # Panics
///
/// Panics when a column named with `UNCHANGED_MASK_PREFIX` isn't Boolean. Pipelines build masks
/// with `unchanged_mask_field`, so this can't happen there.
pub fn unchanged_names(batch: &RecordBatch) -> ArrayRef {
    let masks: Vec<(&str, &BooleanArray)> = batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .filter_map(|(f, c)| {
            f.name()
                .strip_prefix(UNCHANGED_MASK_PREFIX)
                .map(|name| (name, c.as_boolean()))
        })
        .collect();
    let element = Arc::new(Field::new(LIST_ELEMENT, DataType::Utf8, true));
    let mut list = ListBuilder::new(StringBuilder::new()).with_field(element);
    for row in 0..batch.num_rows() {
        let names: Vec<&str> = masks
            .iter()
            .filter(|(_, m)| m.is_valid(row) && m.value(row))
            .map(|(n, _)| *n)
            .collect();
        if names.is_empty() {
            list.append_null();
        } else {
            for n in names {
                list.values().append_value(n);
            }
            list.append(true);
        }
    }
    Arc::new(list.finish())
}

/// The `_op` of a truncate event.
pub const TRUNCATE_OP: &str = "T";

/// The schema of a log's events: the fields of `upsert` in order, the source columns made nullable
/// (a delete event carries only its key), then [`BEFORE_IMAGE_COLUMN`], a nullable struct of the
/// source columns (each nullable). The unchanged masks come after, per log.
pub fn log_schema(upsert: &SchemaRef) -> SchemaRef {
    let is_lineage = |f: &Field| LINEAGE_COLUMNS.contains(&f.name().as_str());
    let mut fields: Vec<Field> = Vec::with_capacity(upsert.fields().len() + 1);
    let mut image: Vec<Field> = Vec::new();
    for f in upsert.fields() {
        if is_lineage(f) {
            fields.push(f.as_ref().clone());
        } else {
            fields.push(f.as_ref().clone().with_nullable(true));
            image.push(f.as_ref().clone().with_nullable(true));
        }
    }
    fields.push(Field::new(
        BEFORE_IMAGE_COLUMN,
        DataType::Struct(Fields::from(image)),
        true,
    ));
    Arc::new(Schema::new(fields))
}

/// One source transaction's share of a log, for the per-transaction guard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogTxn {
    /// The transaction's identity, known from its first message (S-M19a.3): its events'
    /// `source_pos` (PostgreSQL its commit LSN, MySQL and MariaDB its GTID, file/position mode
    /// its start). The guard decides from it whether the transaction has landed.
    pub txn: SourcePosition,
    /// `None` only for a slice's open transaction, always the log's last.
    pub commit: Option<SourcePosition>,
    /// The index, among the transaction's events of this table, of its first event here.
    pub first_event: u64,
    pub events: u64,
}

/// One table's change events for one flush (the changelog counterpart of [`TableChangeSet`]).
#[derive(Debug, Clone)]
pub struct TableChangeLog {
    pub table: TableRef,
    /// The upsert schema; the events are `log_schema(schema)` plus the unchanged masks.
    pub schema: SchemaRef,
    pub identifier: Vec<String>,
    /// In source order.
    pub events: Vec<RecordBatch>,
    /// In order; their events add up to the rows.
    pub txns: Vec<LogTxn>,
    pub position: PositionRange,
    pub split: Option<SplitInfo>,
    /// Not guarded by position: a snapshot log is guarded by its `step` instead.
    pub snapshot: bool,
    /// No events, no slice; the table's marker is replaced.
    pub reposition: bool,
    /// A snapshot log's step (DA-SINK-23), which the marker stores with its append: set exactly
    /// when `snapshot` is.
    pub step: Option<SnapshotStep>,
}

impl TableChangeLog {
    /// A log that carries no events: it only moves (or, as `reposition`, replaces) the marker.
    pub fn marker_only(
        table: TableRef,
        schema: SchemaRef,
        identifier: Vec<String>,
        at: SourcePosition,
        reposition: bool,
    ) -> Self {
        Self {
            table,
            schema,
            identifier,
            events: Vec::new(),
            txns: Vec::new(),
            position: PositionRange {
                start: at.clone(),
                end: at.clone(),
                last_change: at,
            },
            split: None,
            snapshot: false,
            reposition,
            step: None,
        }
    }

    pub fn rows(&self) -> usize {
        self.events.iter().map(RecordBatch::num_rows).sum()
    }

    /// The pin the marker stores with this log (S-M19a.3): when the log is a slice and its last
    /// transaction is still open, that transaction and its events up to the log's end, the
    /// earlier slices' included; `None` otherwise.
    pub fn pin(&self) -> Option<TxnPin> {
        match (&self.split, self.txns.last()) {
            (Some(_), Some(t)) if t.commit.is_none() => Some(TxnPin {
                txn: t.txn.clone(),
                events: t.first_event + t.events,
            }),
            _ => None,
        }
    }

    /// Checks the invariants, in this order (an empty identifier is a keyless table's, M20a):
    /// - a reposition carries no events and no split, and a snapshot log isn't a slice;
    /// - every event batch starts with [`log_schema`] of the upsert schema, then only unchanged
    ///   masks (non-nullable booleans), the same ones in every batch;
    /// - every transaction counts at least one event, and the counts add up to the rows;
    /// - only a slice's last transaction is open (no commit);
    /// - the positions compare in one dialect, and `start ≤ last_change ≤ end`;
    /// - no transaction commits past the end;
    /// - a slice ends at its transaction's start.
    pub fn validate(&self) -> Result<(), ChangeSetError> {
        let err = |detail: String| ChangeSetError {
            table: self.table.clone(),
            detail,
        };
        if self.reposition && (!self.events.is_empty() || self.split.is_some()) {
            return Err(err("a reposition carries no events and no split".into()));
        }
        if self.snapshot && self.split.is_some() {
            return Err(err("a snapshot log isn't a slice".into()));
        }
        if self.snapshot != self.step.is_some() {
            return Err(err(
                "a snapshot log carries its step, and only a snapshot log".into(),
            ));
        }
        let base = log_schema(&self.schema);
        let base = base.fields();
        let mut masks: Option<Vec<String>> = None;
        for b in &self.events {
            let fields = b.schema().fields().clone();
            if fields.len() < base.len() || fields[..base.len()] != base[..] {
                return Err(err(
                    "an event batch doesn't start with the table's log schema".into(),
                ));
            }
            let extra: Vec<String> = fields[base.len()..]
                .iter()
                .map(|f| f.name().clone())
                .collect();
            for f in &fields[base.len()..] {
                if !f.name().starts_with(UNCHANGED_MASK_PREFIX)
                    || f.data_type() != &DataType::Boolean
                    || f.is_nullable()
                {
                    return Err(err(format!(
                        "event batch column {:?} is neither in the log schema nor an unchanged mask",
                        f.name()
                    )));
                }
            }
            match &masks {
                Some(prev) if prev != &extra => {
                    return Err(err("event batches carry different unchanged masks".into()));
                }
                _ => masks = Some(extra),
            }
        }
        if self.txns.iter().any(|t| t.events == 0) {
            return Err(err("a transaction with no events".into()));
        }
        let counted: u64 = self.txns.iter().map(|t| t.events).sum();
        if counted != self.rows() as u64 {
            return Err(err(format!(
                "the transactions count {counted} events but the log holds {} rows",
                self.rows()
            )));
        }
        let last = self.txns.len().saturating_sub(1);
        for (i, t) in self.txns.iter().enumerate() {
            if t.commit.is_none() && (self.split.is_none() || i != last) {
                return Err(err(
                    "only a slice's last transaction can be open (no commit)".into(),
                ));
            }
        }
        let (start, end) = (&self.position.start, &self.position.end);
        let compare = |a: &SourcePosition, b: &SourcePosition| {
            a.covers(b).map_err(|e| {
                err(format!(
                    "position {a} doesn't compare with {b} in the range from {start} to {end}: {e}"
                ))
            })
        };
        if !compare(end, start)? {
            return Err(err(format!(
                "position range ends at {end} before it starts at {start}"
            )));
        }
        let change = &self.position.last_change;
        if !compare(change, start)? || !compare(end, change)? {
            return Err(err(format!(
                "last change {change} is outside the range from {start} to {end}"
            )));
        }
        for c in self.txns.iter().filter_map(|t| t.commit.as_ref()) {
            if !compare(end, c)? {
                return Err(err(format!(
                    "a transaction commits at {c}, past the end {end}"
                )));
            }
        }
        if let Some(split) = &self.split
            && end != &split.txn_start
        {
            return Err(err(format!(
                "a slice ends at {end} instead of its transaction start {}",
                split.txn_start
            )));
        }
        Ok(())
    }

    /// The per-transaction guard (D-M19a.3, S-M19a.3): the log without what the table's stored
    /// marker says it already holds, decided by each transaction's identity:
    /// - a transaction the stored position has landed ([`SourcePosition::landed`]) is dropped
    ///   whole, a slice's open transaction included;
    /// - the transaction the stored marker pins (the same `txn`) loses its first `pin.events`
    ///   events, counted from its first event: a replay reads them in the same order (probe K9);
    /// - no other transaction is trimmed, whatever the log's range.
    ///
    /// A reposition is never guarded. A snapshot log is guarded by its step (DA-SINK-23): it is
    /// dropped whole when the stored marker's step covers it ([`SnapshotStep::covers`]), else
    /// kept whole.
    pub fn after(mut self, stored: &CommitMarker) -> Result<Self, PositionError> {
        if self.reposition {
            return Ok(self);
        }
        if self.snapshot {
            if let (Some(held), Some(step)) = (&stored.snapshot, &self.step)
                && held.covers(step)
            {
                self.events.clear();
                self.txns.clear();
            }
            return Ok(self);
        }
        let m = &stored.committed_position;
        let mut keep: Vec<(LogTxn, u64, u64)> = Vec::new(); // (txn, skip, take) in event offsets
        let mut offset = 0u64;
        for t in std::mem::take(&mut self.txns) {
            let skip = if m.landed(&t.txn)? {
                t.events
            } else {
                match &stored.pin {
                    Some(pin) if pin.txn == t.txn => {
                        pin.events.saturating_sub(t.first_event).min(t.events)
                    }
                    _ => 0,
                }
            };
            if skip < t.events {
                let kept = LogTxn {
                    txn: t.txn.clone(),
                    first_event: t.first_event + skip,
                    events: t.events - skip,
                    commit: t.commit.clone(),
                };
                keep.push((kept, offset + skip, t.events - skip));
            }
            offset += t.events;
        }
        self.events = keep
            .iter()
            .flat_map(|(_, from, len)| rows_between(&self.events, *from, *len))
            .collect();
        self.txns = keep.into_iter().map(|(t, _, _)| t).collect();
        Ok(self)
    }
}

/// The rows `from..from + len` of `batches`, as slices of the batches they fall in.
fn rows_between(batches: &[RecordBatch], from: u64, len: u64) -> Vec<RecordBatch> {
    let (from, to) = (from as usize, (from + len) as usize);
    let mut out = Vec::new();
    let mut at = 0usize;
    for b in batches {
        let (lo, hi) = (at, at + b.num_rows());
        at = hi;
        let (a, z) = (from.max(lo), to.min(hi));
        if a < z {
            out.push(b.slice(a - lo, z - a));
        }
    }
    out
}

/// What one table's flush hands the sink: a mirror's collapsed set or a changelog's events.
#[derive(Debug, Clone)]
pub enum TableChanges {
    Set(TableChangeSet),
    Log(TableChangeLog),
}

impl TableChanges {
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Set(s) => &s.table,
            Self::Log(l) => &l.table,
        }
    }

    pub fn position(&self) -> &PositionRange {
        match self {
            Self::Set(s) => &s.position,
            Self::Log(l) => &l.position,
        }
    }

    /// A set's upserts and deletes; a log's events.
    pub fn rows(&self) -> u64 {
        match self {
            Self::Set(s) => (s.upsert_rows() + s.delete_rows()) as u64,
            Self::Log(l) => l.rows() as u64,
        }
    }

    pub fn snapshot(&self) -> bool {
        match self {
            Self::Set(s) => s.snapshot,
            Self::Log(l) => l.snapshot,
        }
    }

    /// Flags the changes a snapshot's; a log takes `step` (DA-SINK-23), a set has none.
    pub fn set_snapshot(&mut self, step: Option<SnapshotStep>) {
        match self {
            Self::Set(s) => s.snapshot = true,
            Self::Log(l) => {
                l.snapshot = true;
                l.step = step;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array, StringArray, StructArray};

    use super::*;
    use crate::position::Lsn;
    use crate::{
        ColumnSchema, ColumnValueType as V, TableSchema, is_reserved_column, upsert_schema,
    };

    fn lsn(n: u64) -> SourcePosition {
        SourcePosition::Pg(Lsn(n))
    }

    #[test]
    fn unchanged_names_list_each_events_masked_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            crate::unchanged_mask_field("a"),
            crate::unchanged_mask_field("b"),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(BooleanArray::from(vec![false, true, true])),
                Arc::new(BooleanArray::from(vec![false, false, true])),
            ],
        )
        .unwrap();
        let names = unchanged_names(&batch);
        let list = names.as_list::<i32>();
        assert!(list.is_null(0));
        let row = |i: usize| -> Vec<String> {
            let v = list.value(i);
            let s = v.as_string::<i32>();
            (0..s.len()).map(|j| s.value(j).to_string()).collect()
        };
        assert_eq!(row(1), ["a"]);
        assert_eq!(row(2), ["a", "b"]);
        assert_eq!(names.data_type(), unchanged_field().data_type());
    }

    fn table() -> TableSchema {
        TableSchema::new(
            TableRef::new("public", "docs"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    fn schema() -> SchemaRef {
        upsert_schema(&table())
    }

    /// A batch of `I` events, one per id, with a null before-image.
    fn events(ids: &[i64]) -> RecordBatch {
        let log = log_schema(&schema());
        let n = ids.len();
        let text = |s: &str| -> ArrayRef { Arc::new(StringArray::from(vec![s; n])) };
        let columns: Vec<ArrayRef> = log
            .fields()
            .iter()
            .map(|f| -> ArrayRef {
                match f.name().as_str() {
                    "id" => Arc::new(Int64Array::from(ids.to_vec())),
                    "_ts" => Arc::new(
                        arrow_array::TimestampMicrosecondArray::from(vec![0i64; n])
                            .with_timezone("UTC"),
                    ),
                    BEFORE_IMAGE_COLUMN => {
                        let DataType::Struct(children) = f.data_type() else {
                            unreachable!()
                        };
                        Arc::new(StructArray::new_null(children.clone(), n))
                    }
                    "_op" => text("I"),
                    _ => match f.data_type() {
                        DataType::Utf8 => text("x"),
                        other => panic!("unexpected {other}"),
                    },
                }
            })
            .collect();
        RecordBatch::try_new(log, columns).unwrap()
    }

    /// A committed transaction whose commit ends at `commit`. On PostgreSQL its identity is where
    /// its commit record starts, `commit - 5`: a commit position is always past its identity.
    fn txn(commit: u64, first_event: u64, events: u64) -> LogTxn {
        LogTxn {
            txn: lsn(commit - 5),
            commit: Some(lsn(commit)),
            first_event,
            events,
        }
    }

    /// A slice's open transaction `id` (its commit LSN, known from its Begin).
    fn open(id: u64, first_event: u64, events: u64) -> LogTxn {
        LogTxn {
            txn: lsn(id),
            commit: None,
            first_event,
            events,
        }
    }

    fn log(start: u64, end: u64, batches: Vec<RecordBatch>, txns: Vec<LogTxn>) -> TableChangeLog {
        TableChangeLog {
            table: table().table().clone(),
            schema: schema(),
            identifier: vec!["id".into()],
            events: batches,
            txns,
            position: PositionRange {
                start: lsn(start),
                end: lsn(end),
                last_change: lsn(end),
            },
            split: None,
            snapshot: false,
            reposition: false,
            step: None,
        }
    }

    /// A slice of the open transaction `t`, which starts at `txn_start`.
    fn slice(txn_start: u64, batches: Vec<RecordBatch>, t: LogTxn) -> TableChangeLog {
        let id = t.txn.clone();
        let mut l = log(txn_start, txn_start, batches, vec![t]);
        l.split = Some(SplitInfo {
            txn_start: lsn(txn_start),
            txn: id,
            slice: 1,
        });
        l
    }

    /// A stored marker at `at`, pinning `(txn, events)` if any.
    fn marker(at: u64, pin: Option<(u64, u64)>) -> CommitMarker {
        CommitMarker {
            owner_epoch: 1,
            committed_position: lsn(at),
            pipeline_id: "p".into(),
            pin: pin.map(|(txn, events)| TxnPin {
                txn: lsn(txn),
                events,
            }),
            snapshot: None,
        }
    }

    fn ids(l: &TableChangeLog) -> Vec<i64> {
        l.events
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn ok() -> TableChangeLog {
        log(10, 20, vec![events(&[1, 2])], vec![txn(20, 0, 2)])
    }

    #[test]
    fn the_guard_drops_the_transactions_the_marker_covers() {
        let l = log(
            10,
            40,
            vec![events(&[1, 2]), events(&[3])],
            vec![txn(20, 0, 1), txn(30, 0, 1), txn(40, 0, 1)],
        );
        let after = l.after(&marker(30, None)).unwrap();
        assert_eq!(ids(&after), [3]);
        assert_eq!(after.txns, [txn(40, 0, 1)]);
        after.validate().unwrap();
    }

    #[test]
    fn a_replay_skips_what_the_split_already_appended() {
        // The marker pinned transaction 40 (identity 35) with 2 of its events appended; the replay reads it
        // again from 10, and the transactions around it are untouched.
        let l = log(
            10,
            50,
            vec![events(&[1, 2, 3, 4, 5])],
            vec![txn(20, 0, 1), txn(40, 0, 3), txn(50, 0, 1)],
        );
        let after = l.after(&marker(20, Some((35, 2)))).unwrap();
        assert_eq!(ids(&after), [4, 5]);
        assert_eq!(after.txns, [txn(40, 2, 1), txn(50, 0, 1)]);
        after.validate().unwrap();
    }

    #[test]
    fn a_log_that_starts_past_the_pin_skips_nothing() {
        // The pinned transaction finished in earlier flushes; this log reads from after it.
        let l = log(40, 60, vec![events(&[7, 8])], vec![txn(60, 0, 2)]);
        assert_eq!(ids(&l.after(&marker(20, Some((40, 2)))).unwrap()), [7, 8]);
    }

    #[test]
    fn the_next_slice_continues_where_the_marker_stopped() {
        let mut l = slice(20, vec![events(&[3, 4])], open(30, 2, 2));
        l.split = Some(SplitInfo {
            txn_start: lsn(20),
            txn: lsn(30),
            slice: 2,
        });
        l.validate().unwrap();
        let pin = Some(TxnPin {
            txn: lsn(30),
            events: 4,
        });
        assert_eq!(l.pin(), pin);
        let after = l.after(&marker(20, Some((30, 2)))).unwrap();
        assert_eq!(ids(&after), [3, 4], "nothing of this slice was appended");
        assert_eq!(after.pin(), pin);
    }

    #[test]
    fn only_a_slice_ending_in_its_open_transaction_pins() {
        assert_eq!(ok().pin(), None);
        let mut committed = ok();
        committed.position.start = lsn(20);
        committed.split = Some(SplitInfo {
            txn_start: lsn(20),
            txn: lsn(50),
            slice: 1,
        });
        committed.validate().unwrap();
        assert_eq!(
            committed.pin(),
            None,
            "the slice's open transaction wrote nothing here"
        );
    }

    #[test]
    fn a_pin_trims_only_its_own_transaction() {
        // C1: the flush carrying the commit of the pinned transaction (30) still starts at its
        // start (20), but holds only transaction 40 for this table.
        let l = log(20, 40, vec![events(&[20, 21, 22])], vec![txn(40, 0, 3)]);
        let after = l.after(&marker(20, Some((30, 3)))).unwrap();
        assert_eq!(ids(&after), [20, 21, 22]);
        assert_eq!(after.txns, [txn(40, 0, 3)]);
    }

    #[test]
    fn a_slice_is_kept_until_its_transaction_lands() {
        // C2: a keep-alive moved the stored position (15) past the replayed slice's start (10);
        // transaction 30 never landed, so only the pinned events are skipped.
        let l = slice(10, vec![events(&[10, 11, 12, 13, 14])], open(30, 0, 5));
        let after = l.after(&marker(15, Some((30, 3)))).unwrap();
        assert_eq!(ids(&after), [13, 14]);
        assert_eq!(after.txns, [open(30, 3, 2)]);
        // With no pin, nothing of it is dropped.
        let l = slice(10, vec![events(&[10, 11])], open(30, 0, 2));
        assert_eq!(ids(&l.after(&marker(15, None)).unwrap()), [10, 11]);
    }

    #[test]
    fn an_earlier_slice_replayed_against_a_later_pin_is_dropped() {
        // The table holds 5 events of transaction 30; the replay's first slice holds 3.
        let l = slice(20, vec![events(&[1, 2, 3])], open(30, 0, 3));
        let after = l.after(&marker(20, Some((30, 5)))).unwrap();
        assert!(after.events.is_empty() && after.txns.is_empty());
        assert_eq!(after.pin(), None);
    }

    #[test]
    fn a_landed_transaction_is_dropped_whatever_the_pin() {
        let l = log(10, 30, vec![events(&[1, 2])], vec![txn(30, 0, 2)]);
        let after = l.after(&marker(30, Some((25, 1)))).unwrap();
        assert!(after.events.is_empty());
    }

    #[test]
    fn the_log_schema_nulls_the_source_columns_and_adds_the_before_image() {
        let s = log_schema(&schema());
        assert!(s.field_with_name("id").unwrap().is_nullable());
        assert!(!s.field_with_name("_op").unwrap().is_nullable());
        let DataType::Struct(children) =
            s.field_with_name(BEFORE_IMAGE_COLUMN).unwrap().data_type()
        else {
            panic!("the before-image is a struct")
        };
        let names: Vec<_> = children.iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["id", "doc"]);
        assert!(is_reserved_column(BEFORE_IMAGE_COLUMN));
    }

    #[test]
    fn a_log_is_validated() {
        ok().validate().unwrap();
        // A keyless table's log (M20a).
        let mut keyless = ok();
        keyless.identifier.clear();
        keyless.validate().unwrap();
        let detail = |l: TableChangeLog| l.validate().unwrap_err().detail;

        let mut miscount = ok();
        miscount.txns = vec![txn(20, 0, 1)];
        assert!(detail(miscount).contains("count 1 events"));

        let mut empty = ok();
        empty.txns = vec![txn(15, 0, 0), txn(20, 0, 2)];
        assert_eq!(detail(empty), "a transaction with no events");

        let mut unsplit = ok();
        unsplit.txns = vec![open(30, 0, 2)];
        assert!(detail(unsplit).contains("only a slice"));

        let mut past = ok();
        past.txns = vec![txn(30, 0, 2)];
        assert!(detail(past).contains("past the end"));

        let mut re = ok();
        re.reposition = true;
        assert!(detail(re).contains("reposition"));
    }

    #[test]
    fn a_slice_whose_transaction_landed_is_dropped() {
        let l = slice(20, vec![events(&[1, 2])], open(30, 0, 2));
        let after = l.after(&marker(40, None)).unwrap();
        assert!(after.events.is_empty());
        assert!(after.txns.is_empty());
    }

    fn chunk(run: &str, rows_before: u64) -> SnapshotStep {
        SnapshotStep::Chunk {
            run: run.into(),
            rows_before,
            cursor: format!("after {rows_before}"),
        }
    }

    fn snapshot_log(step: SnapshotStep) -> TableChangeLog {
        let mut l = log(10, 20, vec![events(&[1, 2])], vec![txn(20, 0, 2)]);
        l.snapshot = true;
        l.step = Some(step);
        l
    }

    /// DA-SINK-23: a snapshot log isn't guarded by position (the marker's 90 covers its range),
    /// but by its step: the stored step drops it when it covers it, and only then.
    #[test]
    fn a_snapshot_log_is_guarded_by_its_step() {
        let held = |step: Option<SnapshotStep>| CommitMarker {
            snapshot: step,
            ..marker(90, None)
        };
        let l = snapshot_log(chunk("r1", 3));
        assert_eq!(ids(&l.clone().after(&held(None)).unwrap()), [1, 2]);
        for (stored, kept) in [
            (chunk("r1", 3), false),
            (chunk("r1", 6), false),
            (chunk("r1", 0), true),
            (chunk("r2", 3), true),
            (SnapshotStep::Truncate { job: "r1".into() }, true),
        ] {
            let after = l.clone().after(&held(Some(stored.clone()))).unwrap();
            assert_eq!(!after.events.is_empty(), kept, "{stored:?}");
            assert_eq!(after.txns.is_empty(), !kept, "{stored:?}");
        }
        let t = snapshot_log(SnapshotStep::Truncate { job: "j".into() });
        let same = held(Some(SnapshotStep::Truncate { job: "j".into() }));
        assert!(t.clone().after(&same).unwrap().events.is_empty());
        let other = held(Some(SnapshotStep::Truncate { job: "k".into() }));
        assert_eq!(ids(&t.after(&other).unwrap()), [1, 2]);
    }

    #[test]
    fn a_snapshot_log_carries_its_step_and_only_it() {
        assert!(snapshot_log(chunk("r", 0)).validate().is_ok());
        let mut bare = snapshot_log(chunk("r", 0));
        bare.step = None;
        let mut stream = ok();
        stream.step = Some(chunk("r", 0));
        for l in [bare, stream] {
            let e = l.validate().unwrap_err();
            assert!(e.detail.contains("carries its step"), "{e}");
        }
    }

    #[test]
    fn the_changes_of_a_flush_answer_alike() {
        let set = TableChangeSet {
            table: table().table().clone(),
            schema: schema(),
            identifier: vec!["id".into()],
            truncate: false,
            upserts: vec![],
            deletes: vec![],
            position: PositionRange {
                start: lsn(10),
                end: lsn(20),
                last_change: lsn(20),
            },
            split: None,
            snapshot: false,
            reposition: false,
            moved_unchanged: 0,
            nulled_unchanged: 0,
        };
        let mut a = TableChanges::Set(set);
        let mut b = TableChanges::Log(ok());
        assert_eq!(a.table(), b.table());
        assert_eq!(a.position(), b.position());
        assert_eq!(a.rows(), 0);
        assert_eq!(b.rows(), 2);
        assert!(!a.snapshot() && !b.snapshot());
        a.set_snapshot(None);
        b.set_snapshot(None);
        assert!(a.snapshot() && b.snapshot());
    }

    #[test]
    fn rows_between_reads_across_batches() {
        let b = |v: &[i64]| {
            RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(v.to_vec())) as ArrayRef)])
                .unwrap()
        };
        let batches = [b(&[0, 1, 2]), b(&[3, 4])];
        let got = rows_between(&batches, 1, 3);
        assert_eq!(got.len(), 2);
        let vals: Vec<i64> = got
            .iter()
            .flat_map(|x| {
                x.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(vals, [1, 2, 3]);
    }
}
