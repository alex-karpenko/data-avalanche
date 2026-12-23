//! One table's changelog buffer (D-M19a.2): every event kept in source order with its
//! before-image, in two layers like the mirror's [`TableBuffer`](crate::TableBuffer) — the
//! transaction still open at the source, and the transactions already committed.

use data_avalanche_core::{
    CdcEvent, ColumnValue, HaltReason, LogTxn, Op, PositionRange, SourcePosition, SourceSeq,
    SplitInfo, TableChangeLog, TableSchema, row_bytes, upsert_schema,
};

use crate::AccumulatorError;
use crate::batch::{self, Lineage, MAX_BATCH_BYTES};
use crate::buffer::{Image, carry_value, conform_row, is_key_value};

/// What a logged event did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogOp {
    Row(Op),
    Truncate,
}

/// One event of the log.
#[derive(Debug, Clone, PartialEq)]
pub struct LoggedEvent {
    pub op: LogOp,
    /// One value per table column, in schema order: the after-image, or a delete's before-image,
    /// or NULLs for a truncate. May hold [`ColumnValue::Unchanged`].
    pub values: Vec<ColumnValue>,
    /// The before-image the source sent, conformed (a column it left out is NULL).
    pub before: Option<Vec<ColumnValue>>,
    pub commit_ts_micros: i64,
    /// `None` only for a truncate in the open layer, until the transaction leaves it.
    pub position: Option<SourcePosition>,
    pub seq: SourceSeq,
}

pub(crate) fn event_bytes(e: &LoggedEvent) -> usize {
    row_bytes(&e.values) + e.before.as_deref().map_or(0, row_bytes)
}

/// One table's changelog buffer: the open transaction's events and the committed ones.
#[derive(Debug)]
pub struct TableLog {
    schema: TableSchema,
    open: Vec<LoggedEvent>,
    committed: Vec<LoggedEvent>,
    open_bytes: usize,
    committed_bytes: usize,
    /// The committed layer's transactions, for the per-transaction guard.
    txns: Vec<LogTxn>,
    /// Events of the still-open transaction already flushed in earlier slices.
    sliced: u64,
}

impl TableLog {
    pub fn new(schema: TableSchema) -> Self {
        Self {
            schema,
            open: Vec::new(),
            committed: Vec::new(),
            open_bytes: 0,
            committed_bytes: 0,
            txns: Vec::new(),
            sliced: 0,
        }
    }

    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    pub fn open_events(&self) -> u64 {
        self.open.len() as u64
    }

    pub fn committed_events(&self) -> u64 {
        self.committed.len() as u64
    }

    pub fn open_bytes(&self) -> usize {
        self.open_bytes
    }

    pub fn committed_bytes(&self) -> usize {
        self.committed_bytes
    }

    fn halt(&self, reason: HaltReason) -> AccumulatorError {
        AccumulatorError::Halt {
            table: self.schema.table().clone(),
            reason,
        }
    }

    fn push_open(&mut self, e: LoggedEvent) {
        self.open_bytes += event_bytes(&e);
        self.open.push(e);
    }

    /// Applies one event to the open layer.
    pub fn apply(&mut self, event: &CdcEvent) -> Result<(), AccumulatorError> {
        event.validate()?;
        let before = event
            .before
            .as_ref()
            .map(|b| conform_row(&self.schema, b, Image::Before))
            .transpose()
            .map_err(|r| self.halt(r))?;
        let mut values = match (&event.after, &before) {
            (Some(after), _) => conform_row(&self.schema, after, Image::After),
            (None, Some(before)) => Ok(before.clone()),
            (None, None) => unreachable!("a validated event has an image"),
        }
        .map_err(|r| self.halt(r))?;
        // An unchanged value takes the before-image's where the source sent that column (REPLICA
        // IDENTITY FULL; a sent NULL is a value); otherwise it stays masked.
        if let (Some(raw), Some(before)) = (&event.before, &before) {
            for ((v, b), c) in values.iter_mut().zip(before).zip(self.schema.columns()) {
                let sent = raw
                    .get(&c.name)
                    .is_some_and(|r| !matches!(r, ColumnValue::Unchanged));
                if sent && matches!(v, ColumnValue::Unchanged) {
                    *v = b.clone();
                }
            }
        }
        for name in self.schema.identifier() {
            let i = self
                .schema
                .index_of(name)
                .expect("identifier columns exist");
            if !is_key_value(&values[i]) {
                return Err(self.halt(HaltReason::NullIdentifier {
                    column: name.clone(),
                }));
            }
        }
        self.push_open(LoggedEvent {
            op: LogOp::Row(event.op),
            values,
            before,
            commit_ts_micros: event.commit_ts_micros,
            position: Some(event.source_pos.clone()),
            seq: event.change_seq,
        });
        Ok(())
    }

    /// A TRUNCATE is an event like any other: no barrier, no flush.
    pub fn truncate(&mut self, seq: SourceSeq, commit_ts_micros: i64) {
        let values = vec![ColumnValue::Null; self.schema.columns().len()];
        self.push_open(LoggedEvent {
            op: LogOp::Truncate,
            values,
            before: None,
            commit_ts_micros,
            position: None,
            seq,
        });
    }

    /// A schema change (D-M19a.7). One log's batches share a schema, so a change that reshapes the
    /// columns needs the committed layer flushed first ([`AccumulatorError::FlushRequired`]); the
    /// open events are carried by column name: a new column is NULL, a dropped one goes, a widened
    /// one is widened. The identifier can't change.
    pub fn set_schema(&mut self, schema: TableSchema) -> Result<(), AccumulatorError> {
        let same_shape = schema.identifier() == self.schema.identifier()
            && schema.columns().len() == self.schema.columns().len()
            && schema
                .columns()
                .iter()
                .zip(self.schema.columns())
                .all(|(new, old)| new.name == old.name && new.logical == old.logical);
        if !same_shape && !self.committed.is_empty() {
            return Err(AccumulatorError::FlushRequired {
                table: self.schema.table().clone(),
            });
        }
        if schema.identifier() != self.schema.identifier() {
            return Err(self.halt(HaltReason::UnsafeDdl {
                detail: "the identifier changed".into(),
            }));
        }
        let carry = |values: &[ColumnValue]| -> Result<Vec<ColumnValue>, AccumulatorError> {
            schema
                .columns()
                .iter()
                .map(|c| {
                    let v = match self.schema.index_of(&c.name) {
                        Some(i) => values[i].clone(),
                        None => ColumnValue::Null,
                    };
                    carry_value(v, c).ok_or_else(|| {
                        self.halt(HaltReason::SchemaMismatch {
                            column: c.name.clone(),
                            detail: "a buffered value doesn't fit the new column type".into(),
                        })
                    })
                })
                .collect()
        };
        let open = self
            .open
            .iter()
            .map(|e| {
                Ok(LoggedEvent {
                    values: carry(&e.values)?,
                    before: e.before.as_deref().map(&carry).transpose()?,
                    ..e.clone()
                })
            })
            .collect::<Result<Vec<_>, AccumulatorError>>()?;
        self.open_bytes = open.iter().map(event_bytes).sum();
        self.open = open;
        self.schema = schema;
        Ok(())
    }

    /// Drops the open transaction's events (a halt of the table): the committed layer stays.
    pub fn discard_open(&mut self) {
        self.open.clear();
        self.open_bytes = 0;
        self.sliced = 0;
    }

    /// The open transaction `txn` (its identity, S-M19a.3) leaves the open layer: at its commit
    /// (`committed`, at `at`), or as a slice of a transaction still open at the source (`at` is
    /// its start). Its events are stamped with the position they carry (a truncate's: the
    /// commit's, or in a slice a sibling event's, else the start).
    pub fn commit_txn(&mut self, txn: &SourcePosition, at: &SourcePosition, committed: bool) {
        let events = self.open.len() as u64;
        let stamp = self
            .open
            .iter()
            .find_map(|e| e.position.clone())
            .filter(|_| !committed)
            .unwrap_or_else(|| at.clone());
        for e in &mut self.open {
            e.position.get_or_insert_with(|| stamp.clone());
        }
        if events > 0 {
            self.txns.push(LogTxn {
                txn: txn.clone(),
                commit: committed.then(|| at.clone()),
                first_event: self.sliced,
                events,
            });
        }
        self.sliced = if committed { 0 } else { self.sliced + events };
        self.committed.append(&mut self.open);
        self.committed_bytes += std::mem::take(&mut self.open_bytes);
    }

    /// Takes the committed layer as a change log for the sink.
    pub fn flush(
        &mut self,
        lineage: &Lineage,
        position: PositionRange,
        split: Option<SplitInfo>,
    ) -> TableChangeLog {
        let events = std::mem::take(&mut self.committed);
        self.committed_bytes = 0;
        TableChangeLog {
            table: self.schema.table().clone(),
            schema: upsert_schema(&self.schema),
            identifier: self.schema.identifier().to_vec(),
            events: batch::build_log(&self.schema, &events, lineage, MAX_BATCH_BYTES),
            txns: std::mem::take(&mut self.txns),
            position,
            split,
            snapshot: false,
            reposition: false,
            step: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::{Array, RecordBatch};
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        BEFORE_IMAGE_COLUMN, CdcEvent, ColumnSchema, ColumnValue, ColumnValueType as V, HaltReason,
        LogTxn, Op, PositionRange, Row, SourcePosition, SourceSeq, TRUNCATE_OP, TableRef,
        TableSchema, TxnPin, log_schema,
    };

    use super::*;
    use crate::{AccumulatorError, Lineage};

    fn at(n: u64) -> SourcePosition {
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

    fn lineage() -> Lineage {
        Lineage {
            source_db: "shop".into(),
            pipeline: "p1".into(),
        }
    }

    fn row(id: ColumnValue, doc: ColumnValue) -> Row {
        Row(vec![("id".into(), id), ("doc".into(), doc)])
    }

    fn text(s: &str) -> ColumnValue {
        ColumnValue::Text(s.into())
    }

    fn event(op: Op, before: Option<Row>, after: Option<Row>, n: u64) -> CdcEvent {
        CdcEvent {
            op,
            table: TableRef::new("public", "docs"),
            before,
            after,
            source_pos: at(1000),
            change_seq: SourceSeq::Pg(Lsn(n)),
            xid: 1,
            commit_ts_micros: 42,
        }
    }

    fn insert(id: i64, doc: &str, n: u64) -> CdcEvent {
        event(
            Op::Insert,
            None,
            Some(row(ColumnValue::Int64(id), text(doc))),
            n,
        )
    }

    /// The pin of transaction 1000 (the events' `source_pos`) with `events` appended.
    fn pin(events: u64) -> Option<TxnPin> {
        Some(TxnPin {
            txn: at(1000),
            events,
        })
    }

    fn range() -> PositionRange {
        PositionRange {
            start: at(1),
            end: at(2000),
            last_change: at(1500),
        }
    }

    fn flush(log: &mut TableLog) -> data_avalanche_core::TableChangeLog {
        log.flush(&lineage(), range(), None)
    }

    fn one(out: &data_avalanche_core::TableChangeLog) -> &RecordBatch {
        assert_eq!(out.events.len(), 1);
        &out.events[0]
    }

    fn ops(b: &RecordBatch) -> Vec<String> {
        let a = b.column_by_name("_op").unwrap().as_string::<i32>();
        (0..a.len()).map(|i| a.value(i).to_string()).collect()
    }

    fn ids(b: &RecordBatch) -> Vec<Option<i64>> {
        let a = b
            .column_by_name("id")
            .unwrap()
            .as_primitive::<arrow_array::types::Int64Type>();
        (0..a.len())
            .map(|i| (!a.is_null(i)).then(|| a.value(i)))
            .collect()
    }

    fn docs(a: &dyn Array) -> Vec<Option<String>> {
        let a = a.as_string::<i32>();
        (0..a.len())
            .map(|i| (!a.is_null(i)).then(|| a.value(i).to_string()))
            .collect()
    }

    #[test]
    fn every_event_is_kept_in_order_with_its_before_image() {
        let mut log = TableLog::new(table());
        log.apply(&insert(1, "a", 1)).unwrap();
        log.apply(&event(
            Op::Update,
            Some(row(ColumnValue::Int64(1), text("a"))),
            Some(row(ColumnValue::Int64(1), text("b"))),
            2,
        ))
        .unwrap();
        log.apply(&event(
            Op::Update,
            None,
            Some(row(ColumnValue::Int64(1), text("c"))),
            3,
        ))
        .unwrap();
        log.apply(&event(
            Op::Delete,
            Some(row(ColumnValue::Int64(1), text("c"))),
            None,
            4,
        ))
        .unwrap();
        assert_eq!(log.open_events(), 4);
        log.commit_txn(&at(1000), &at(1000), true);
        assert_eq!(log.committed_events(), 4);
        let out = flush(&mut log);
        out.validate().unwrap();
        assert_eq!(
            out.txns,
            [LogTxn {
                txn: at(1000),
                commit: Some(at(1000)),
                first_event: 0,
                events: 4
            }]
        );
        let b = one(&out);
        assert_eq!(b.schema().fields(), log_schema(&out.schema).fields());
        assert_eq!(ops(b), ["I", "U", "U", "D"]);
        assert_eq!(
            docs(b.column_by_name("doc").unwrap()),
            ["a", "b", "c", "c"].map(|s| Some(s.to_string()))
        );
        let before = b.column_by_name(BEFORE_IMAGE_COLUMN).unwrap().as_struct();
        let valid: Vec<bool> = (0..4).map(|i| before.is_valid(i)).collect();
        assert_eq!(valid, [false, true, false, true]);
        assert_eq!(
            docs(before.column_by_name("doc").unwrap())[1].as_deref(),
            Some("a")
        );
        assert_eq!(log.committed_events(), 0);
    }

    #[test]
    fn a_truncate_is_an_event_and_needs_no_flush() {
        let mut log = TableLog::new(table());
        log.apply(&insert(1, "a", 1)).unwrap();
        log.commit_txn(&at(1000), &at(1000), true);
        log.truncate(SourceSeq::Pg(Lsn(5)), 43);
        log.apply(&insert(2, "b", 6)).unwrap();
        log.commit_txn(&at(1100), &at(1100), true);
        let out = flush(&mut log);
        out.validate().unwrap();
        let b = one(&out);
        assert_eq!(ops(b), ["I", TRUNCATE_OP, "I"]);
        assert_eq!(ids(b), [Some(1), None, Some(2)]);
        assert_eq!(out.txns.len(), 2);
    }

    #[test]
    fn an_unchanged_value_takes_the_before_image_or_stays_masked() {
        let mut log = TableLog::new(table());
        log.apply(&event(
            Op::Update,
            Some(row(ColumnValue::Int64(1), text("big"))),
            Some(row(ColumnValue::Int64(1), ColumnValue::Unchanged)),
            1,
        ))
        .unwrap();
        log.apply(&event(
            Op::Update,
            None,
            Some(row(ColumnValue::Int64(2), ColumnValue::Unchanged)),
            2,
        ))
        .unwrap();
        log.commit_txn(&at(1000), &at(1000), true);
        let out = flush(&mut log);
        out.validate().unwrap();
        let b = one(&out);
        assert_eq!(
            docs(b.column_by_name("doc").unwrap()),
            [Some("big".to_string()), None]
        );
        let mask = b
            .column_by_name("__data_avalanche_unchanged:doc")
            .unwrap()
            .as_boolean();
        assert_eq!(
            (0..2)
                .map(|i| mask.is_valid(i).then(|| mask.value(i)))
                .collect::<Vec<_>>(),
            [Some(false), Some(true)]
        );
    }

    #[test]
    fn a_split_transaction_counts_its_events_across_slices() {
        let mut log = TableLog::new(table());
        for n in 1..=3 {
            log.apply(&insert(n, "a", n as u64)).unwrap();
        }
        log.commit_txn(&at(1000), &at(900), false);
        let mut slice = log.flush(&lineage(), range(), None);
        let id = slice.txns[0].txn.clone();
        slice.split = Some(data_avalanche_core::SplitInfo {
            txn_start: at(1),
            txn: id.clone(),
            slice: 1,
        });
        assert_eq!(slice.pin(), pin(3));
        for n in 4..=5 {
            log.apply(&insert(n, "a", n as u64)).unwrap();
        }
        log.commit_txn(&at(1000), &at(900), false);
        let slice = log.flush(&lineage(), range(), None);
        assert_eq!(slice.txns[0].first_event, 3);
        assert_eq!(slice.txns[0].commit, None);
        let mut slice = slice;
        slice.split = Some(data_avalanche_core::SplitInfo {
            txn_start: at(1),
            txn: id,
            slice: 2,
        });
        assert_eq!(slice.pin(), pin(5));
        log.apply(&insert(6, "a", 6)).unwrap();
        log.commit_txn(&at(1000), &at(1000), true);
        let last = flush(&mut log);
        assert_eq!(
            last.txns,
            [LogTxn {
                txn: at(1000),
                commit: Some(at(1000)),
                first_event: 5,
                events: 1
            }]
        );
        assert_eq!(last.pin(), None);
        log.apply(&insert(7, "a", 7)).unwrap();
        log.commit_txn(&at(1100), &at(1100), true);
        assert_eq!(flush(&mut log).txns[0].first_event, 0);
    }

    #[test]
    fn a_reshaping_schema_change_needs_a_flush_and_carries_the_open_events() {
        let mut log = TableLog::new(table());
        log.apply(&insert(1, "a", 1)).unwrap();
        log.commit_txn(&at(1000), &at(1000), true);
        let wider = TableSchema::new(
            TableRef::new("public", "docs"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("n", V::Int32, "int"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        assert!(matches!(
            log.set_schema(wider.clone()),
            Err(AccumulatorError::FlushRequired { .. })
        ));
        log.apply(&insert(2, "b", 2)).unwrap();
        let _ = flush(&mut log);
        log.set_schema(wider).unwrap();
        log.commit_txn(&at(1100), &at(1100), true);
        let out = flush(&mut log);
        out.validate().unwrap();
        let b = one(&out);
        assert_eq!(b.column_by_name("n").unwrap().null_count(), 1);
    }

    #[test]
    fn a_null_identifier_halts_the_table() {
        let mut log = TableLog::new(table());
        let e = event(Op::Insert, None, Some(row(ColumnValue::Null, text("a"))), 1);
        assert!(matches!(
            log.apply(&e),
            Err(AccumulatorError::Halt {
                reason: HaltReason::NullIdentifier { .. },
                ..
            })
        ));
    }

    /// A column of text values, row by row.
    fn texts(b: &RecordBatch, column: &str) -> Vec<Option<String>> {
        docs(b.column_by_name(column).unwrap())
    }

    /// A truncate's lineage (D-M19a.6): `_lsn` the commit's position, `_ts` the transaction's
    /// commit time, `_seq` its own sequence.
    #[test]
    fn a_truncates_lineage_is_its_commit_its_time_and_its_sequence() {
        let mut log = TableLog::new(table());
        log.truncate(SourceSeq::Pg(Lsn(5)), 43);
        log.commit_txn(&at(1100), &at(1100), true);
        let out = flush(&mut log);
        out.validate().unwrap();
        let b = one(&out);
        assert_eq!(ops(b), [TRUNCATE_OP]);
        assert_eq!(texts(b, "_lsn"), [Some(at(1100).untagged())]);
        assert_eq!(
            texts(b, "_seq"),
            [Some(SourceSeq::Pg(Lsn(5)).lineage_text())]
        );
        let ts = b
            .column_by_name("_ts")
            .unwrap()
            .as_primitive::<arrow_array::types::TimestampMicrosecondType>();
        assert_eq!(ts.value(0), 43);
    }

    /// In a slice, a truncate takes a sibling row event's position (the transaction's
    /// `source_pos`), else the slice's `txn_start`.
    #[test]
    fn a_truncate_in_a_slice_takes_a_siblings_position_else_the_start() {
        let mut log = TableLog::new(table());
        log.truncate(SourceSeq::Pg(Lsn(5)), 43);
        log.apply(&insert(1, "a", 6)).unwrap();
        log.commit_txn(&at(1000), &at(900), false);
        let with_sibling = flush(&mut log);
        assert_eq!(
            texts(one(&with_sibling), "_lsn"),
            [Some(at(1000).untagged()), Some(at(1000).untagged())]
        );
        log.truncate(SourceSeq::Pg(Lsn(7)), 43);
        log.commit_txn(&at(1000), &at(900), false);
        let alone = flush(&mut log);
        assert_eq!(texts(one(&alone), "_lsn"), [Some(at(900).untagged())]);
        assert_eq!(alone.txns[0].first_event, 2);
    }

    /// `docs` with `n int` after it.
    fn with_n(n: V) -> TableSchema {
        TableSchema::new(
            TableRef::new("public", "docs"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("n", n, "int"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    #[test]
    fn a_same_shape_schema_change_needs_no_flush() {
        let mut log = TableLog::new(table());
        log.apply(&insert(1, "a", 1)).unwrap();
        log.commit_txn(&at(1000), &at(1000), true);
        let renamed_type = TableSchema::new(
            TableRef::new("public", "docs"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "varchar(10)"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        log.set_schema(renamed_type.clone()).unwrap();
        assert_eq!(log.committed_events(), 1);
        assert_eq!(log.schema(), &renamed_type);
        flush(&mut log).validate().unwrap();
    }

    #[test]
    fn a_changed_identifier_halts_the_table() {
        let mut log = TableLog::new(table());
        log.apply(&insert(1, "a", 1)).unwrap();
        let rekeyed = TableSchema::new(
            TableRef::new("public", "docs"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text").not_null(),
            ],
            vec!["id".into(), "doc".into()],
        )
        .unwrap();
        assert!(matches!(
            log.set_schema(rekeyed),
            Err(AccumulatorError::Halt {
                reason: HaltReason::UnsafeDdl { detail },
                ..
            }) if detail == "the identifier changed"
        ));
    }

    /// M20a: a keyless table's log holds each event, a duplicate row's included; gaining a key
    /// is an identifier change, which halts it.
    #[test]
    fn a_keyless_log_keeps_duplicates_and_halts_when_the_table_gains_a_key() {
        let keyless = TableSchema::new(
            TableRef::new("public", "docs"),
            table().columns().to_vec(),
            vec![],
        )
        .unwrap();
        let mut log = TableLog::new(keyless);
        log.apply(&insert(1, "a", 1)).unwrap();
        log.apply(&insert(1, "a", 2)).unwrap();
        assert!(matches!(
            log.set_schema(table()),
            Err(AccumulatorError::Halt {
                reason: HaltReason::UnsafeDdl { detail },
                ..
            }) if detail == "the identifier changed"
        ));
    }

    #[test]
    fn a_buffered_value_that_doesnt_fit_the_new_type_halts_the_table() {
        let mut log = TableLog::new(table());
        log.apply(&insert(1, "a", 1)).unwrap();
        let retyped = TableSchema::new(
            TableRef::new("public", "docs"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Int64, "bigint"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        match log.set_schema(retyped) {
            Err(AccumulatorError::Halt {
                reason: HaltReason::SchemaMismatch { column, detail },
                ..
            }) => assert_eq!(
                (column.as_str(), detail.as_str()),
                ("doc", "a buffered value doesn't fit the new column type")
            ),
            other => panic!("{other:?}"),
        }
    }

    /// The open events, before-images included, are carried by column name: a reordered column
    /// moves, a new one is NULL, a widened one is widened.
    #[test]
    fn a_schema_change_carries_the_open_events_and_their_before_images_by_name() {
        let mut log = TableLog::new(with_n(V::Int32));
        let image = |doc: &str, n: i32| {
            Row(vec![
                ("id".into(), ColumnValue::Int64(1)),
                ("doc".into(), text(doc)),
                ("n".into(), ColumnValue::Int32(n)),
            ])
        };
        log.apply(&event(
            Op::Update,
            Some(image("a", 5)),
            Some(image("b", 7)),
            1,
        ))
        .unwrap();
        let reshaped = TableSchema::new(
            TableRef::new("public", "docs"),
            vec![
                ColumnSchema::new("n", V::Int64, "bigint"),
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("extra", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        log.set_schema(reshaped).unwrap();
        let e = &log.open[0];
        assert_eq!(
            e.values,
            [
                ColumnValue::Int64(7),
                ColumnValue::Int64(1),
                text("b"),
                ColumnValue::Null
            ]
        );
        assert_eq!(
            e.before.as_deref(),
            Some(
                &[
                    ColumnValue::Int64(5),
                    ColumnValue::Int64(1),
                    text("a"),
                    ColumnValue::Null
                ][..]
            )
        );
        log.commit_txn(&at(1000), &at(1000), true);
        flush(&mut log).validate().unwrap();
    }
}
