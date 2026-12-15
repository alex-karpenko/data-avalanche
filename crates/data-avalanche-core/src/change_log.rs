//! The changelog boundary (D-M19a.3–5): one table's events for one flush, in source order and with
//! their before-images, where [`TableChangeSet`] holds the collapsed end state. A changelog sink
//! appends them; the per-transaction guard ([`TableChangeLog::after`]) keeps a replay from
//! appending a transaction twice.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};

use crate::{
    ChangeSetError, CommitMarker, LINEAGE_COLUMNS, PositionError, PositionRange, SourcePosition,
    SplitInfo, TableChangeSet, TableRef, UNCHANGED_MASK_PREFIX,
};

/// The nullable struct column of a log event holding the row's before-image.
pub const BEFORE_IMAGE_COLUMN: &str = "__data_avalanche_before";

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
    /// Never guarded.
    pub snapshot: bool,
    /// No events, no slice; the table's marker is replaced.
    pub reposition: bool,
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
        }
    }

    pub fn rows(&self) -> usize {
        self.events.iter().map(RecordBatch::num_rows).sum()
    }

    /// The events of the open transaction this slice has appended, this one included (what the
    /// marker stores as `txn_events`); 0 when the log's last transaction is committed.
    pub fn txn_events(&self) -> u64 {
        match self.txns.last() {
            Some(t) if t.commit.is_none() => t.first_event + t.events,
            _ => 0,
        }
    }

    /// Checks the invariants: see the body for the list, in order.
    pub fn validate(&self) -> Result<(), ChangeSetError> {
        let err = |detail: String| ChangeSetError {
            table: self.table.clone(),
            detail,
        };
        if self.identifier.is_empty() {
            return Err(err("a change log with no identifier columns".into()));
        }
        if self.reposition && (!self.events.is_empty() || self.split.is_some()) {
            return Err(err("a reposition carries no events and no split".into()));
        }
        if self.snapshot && self.split.is_some() {
            return Err(err("a snapshot log isn't a slice".into()));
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

    /// The per-transaction guard (D-M19a.3): the log without what the table's stored marker says
    /// it already holds. A transaction whose commit the marker covers is dropped whole; the
    /// transaction the marker is pinned in (`txn_events` of its events appended) loses those
    /// events; a slice of an open transaction is dropped when the marker is strictly past the
    /// transaction's start. A snapshot or a reposition is never guarded.
    pub fn after(mut self, stored: &CommitMarker) -> Result<Self, PositionError> {
        if self.snapshot || self.reposition {
            return Ok(self);
        }
        let m = &stored.committed_position;
        let mut pinned = stored.txn_events > 0 && m.covers(&self.position.start)?;
        let mut keep: Vec<(LogTxn, u64, u64)> = Vec::new(); // (txn, skip, take) in event offsets
        let mut offset = 0u64;
        for t in std::mem::take(&mut self.txns) {
            let done = match (&t.commit, &self.split) {
                (Some(c), _) => m.covers(c)?,
                (None, Some(s)) => m.covers(&s.txn_start)? && !s.txn_start.covers(m)?,
                (None, None) => false,
            };
            let skip = if done {
                t.events
            } else if std::mem::take(&mut pinned) {
                stored
                    .txn_events
                    .saturating_sub(t.first_event)
                    .min(t.events)
            } else {
                0
            };
            if skip < t.events {
                let kept = LogTxn {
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

    pub fn set_snapshot(&mut self) {
        match self {
            Self::Set(s) => s.snapshot = true,
            Self::Log(l) => l.snapshot = true,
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

    fn txn(commit: Option<u64>, first_event: u64, events: u64) -> LogTxn {
        LogTxn {
            commit: commit.map(lsn),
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
        }
    }

    fn marker(at: u64, txn_events: u64) -> CommitMarker {
        CommitMarker {
            owner_epoch: 1,
            committed_position: lsn(at),
            pipeline_id: "p".into(),
            txn_events,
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
        log(10, 20, vec![events(&[1, 2])], vec![txn(Some(20), 0, 2)])
    }

    #[test]
    fn the_guard_drops_the_transactions_the_marker_covers() {
        let l = log(
            10,
            40,
            vec![events(&[1, 2]), events(&[3])],
            vec![
                txn(Some(20), 0, 1),
                txn(Some(30), 0, 1),
                txn(Some(40), 0, 1),
            ],
        );
        let after = l.after(&marker(30, 0)).unwrap();
        assert_eq!(ids(&after), [3]);
        assert_eq!(after.txns, [txn(Some(40), 0, 1)]);
        after.validate().unwrap();
    }

    #[test]
    fn a_replay_skips_what_the_split_already_appended() {
        // The marker pinned the transaction after 20 with 2 of its events appended; the replay
        // reads from 10, so its first transaction past 20 is that one.
        let l = log(
            10,
            50,
            vec![events(&[1, 2, 3, 4, 5])],
            vec![
                txn(Some(20), 0, 1),
                txn(Some(40), 0, 3),
                txn(Some(50), 0, 1),
            ],
        );
        let after = l.after(&marker(20, 2)).unwrap();
        assert_eq!(ids(&after), [4, 5]);
        assert_eq!(after.txns, [txn(Some(40), 2, 1), txn(Some(50), 0, 1)]);
        after.validate().unwrap();
    }

    #[test]
    fn a_log_that_starts_past_the_pin_skips_nothing() {
        // The pinned transaction finished in earlier flushes; this log reads from after it.
        let l = log(40, 60, vec![events(&[7, 8])], vec![txn(Some(60), 0, 2)]);
        assert_eq!(ids(&l.after(&marker(20, 2)).unwrap()), [7, 8]);
    }

    #[test]
    fn the_next_slice_continues_where_the_marker_stopped() {
        let mut l = log(20, 20, vec![events(&[3, 4])], vec![txn(None, 2, 2)]);
        l.split = Some(SplitInfo {
            txn_start: lsn(20),
            slice: 2,
        });
        l.validate().unwrap();
        assert_eq!(l.txn_events(), 4);
        let after = l.after(&marker(20, 2)).unwrap();
        assert_eq!(ids(&after), [3, 4], "nothing of this slice was appended");
        assert_eq!(after.txn_events(), 4);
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
        let detail = |l: TableChangeLog| l.validate().unwrap_err().detail;

        let mut miscount = ok();
        miscount.txns = vec![txn(Some(20), 0, 1)];
        assert!(detail(miscount).contains("count 1 events"));

        let mut open = ok();
        open.txns = vec![txn(None, 0, 2)];
        assert!(detail(open).contains("only a slice"));

        let mut past = ok();
        past.txns = vec![txn(Some(30), 0, 2)];
        assert!(detail(past).contains("past the end"));

        let mut re = ok();
        re.reposition = true;
        assert!(detail(re).contains("reposition"));
    }

    #[test]
    fn a_slice_the_marker_is_past_is_dropped() {
        let mut l = log(20, 20, vec![events(&[1, 2])], vec![txn(None, 0, 2)]);
        l.split = Some(SplitInfo {
            txn_start: lsn(20),
            slice: 1,
        });
        let after = l.after(&marker(40, 0)).unwrap();
        assert!(after.events.is_empty());
        assert!(after.txns.is_empty());
    }

    #[test]
    fn a_snapshot_log_is_never_guarded() {
        let mut l = log(10, 20, vec![events(&[1, 2])], vec![txn(Some(20), 0, 2)]);
        l.snapshot = true;
        assert_eq!(ids(&l.after(&marker(90, 0)).unwrap()), [1, 2]);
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
        };
        let mut a = TableChanges::Set(set);
        let mut b = TableChanges::Log(ok());
        assert_eq!(a.table(), b.table());
        assert_eq!(a.position(), b.position());
        assert_eq!(a.rows(), 0);
        assert_eq!(b.rows(), 2);
        assert!(!a.snapshot() && !b.snapshot());
        a.set_snapshot();
        b.set_snapshot();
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
