//! Fixtures for the crate's unit tests: a local table of a small schema.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{Field, Schema, SchemaRef};
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    ColumnSchema, ColumnValueType as V, CommitMarker, PositionRange, SourcePosition,
    TableChangeSet, TableRef, TableSchema, TableSpec, delete_schema, unchanged_mask_field,
    upsert_schema,
};

use crate::DeltaLocation;
use crate::table::TableHandle;

/// `public.orders (id bigint key, doc text, ref uuid, at timestamp)`.
pub(crate) fn orders() -> TableSchema {
    TableSchema::new(
        TableRef::new("public", "orders"),
        vec![
            ColumnSchema::new("id", V::Int64, "bigint").not_null(),
            ColumnSchema::new("doc", V::Text, "text"),
            ColumnSchema::new("ref", V::Uuid, "uuid"),
            ColumnSchema::new("at", V::Timestamp { with_tz: false }, "timestamp"),
        ],
        vec!["id".into()],
    )
    .unwrap()
}

/// `orders` without a key: a table with no primary key, as a changelog pipeline tracks it.
pub(crate) fn keyless_orders() -> TableSchema {
    TableSchema::new(
        orders().table().clone(),
        orders().columns().to_vec(),
        vec![],
    )
    .unwrap()
}

pub(crate) fn spec(schema: &TableSchema) -> TableSpec {
    TableSpec::new(schema, vec![]).unwrap()
}

pub(crate) fn local(dir: &tempfile::TempDir) -> DeltaLocation {
    DeltaLocation::Local {
        root: dir.path().to_path_buf(),
    }
}

pub(crate) async fn handle(dir: &tempfile::TempDir, table: &TableRef) -> TableHandle {
    TableHandle::open(
        table.clone(),
        local(dir).table_url(table).unwrap(),
        HashMap::new(),
    )
    .await
    .unwrap()
}

/// One `orders` row: `ref` is 16 bytes of `id`, `at` is `id` ms, `doc` as given.
pub(crate) type Row<'a> = (i64, Option<&'a str>);

/// Upsert rows of `schema` (a prefix of `orders`' upsert schema: all of it, or without `doc`),
/// with an unchanged mask on `doc` when `mask` is given.
pub(crate) fn upserts(schema: &SchemaRef, rows: &[Row], mask: Option<&[bool]>) -> RecordBatch {
    let n = rows.len();
    let mut fields: Vec<Arc<Field>> = schema.fields().to_vec();
    let mut columns: Vec<ArrayRef> = Vec::new();
    for f in schema.fields() {
        let s = |v: &str| Arc::new(StringArray::from(vec![v; n])) as ArrayRef;
        columns.push(match f.name().as_str() {
            "id" => Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            "doc" => Arc::new(StringArray::from_iter(rows.iter().map(|r| r.1))),
            "ref" => Arc::new(
                FixedSizeBinaryArray::try_from_iter(rows.iter().map(|r| [r.0 as u8; 16])).unwrap(),
            ),
            "at" => Arc::new(TimestampMicrosecondArray::from_iter_values(
                rows.iter().map(|r| r.0 * 1000),
            )),
            "_ts" => Arc::new(
                TimestampMicrosecondArray::from_iter_values(rows.iter().map(|_| 0))
                    .with_timezone("UTC"),
            ),
            "_op" => s("I"),
            "_lsn" => s("0/1"),
            "_seq" => s("00000000/00000001"),
            "_source_db" => s("h/db"),
            "_pipeline" => s("p"),
            other => panic!("no fixture for {other}"),
        });
    }
    if let Some(m) = mask {
        fields.push(Arc::new(unchanged_mask_field("doc")));
        columns.push(Arc::new(BooleanArray::from(m.to_vec())));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

pub(crate) fn deletes(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        delete_schema(&orders(), &[]).unwrap(),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )
    .unwrap()
}

/// A change set of `orders` ending at LSN `end`.
pub(crate) fn change_set(end: u64, up: Vec<RecordBatch>, del: Vec<RecordBatch>) -> TableChangeSet {
    TableChangeSet {
        table: orders().table().clone(),
        schema: upsert_schema(&orders()),
        identifier: vec!["id".into()],
        truncate: false,
        upserts: up,
        deletes: del,
        position: PositionRange {
            start: SourcePosition::Pg(Lsn(0)),
            end: SourcePosition::Pg(Lsn(end)),
            last_change: SourcePosition::Pg(Lsn(end)),
        },
        split: None,
        snapshot: false,
        reposition: false,
        moved_unchanged: 0,
        nulled_unchanged: 0,
    }
}

pub(crate) fn marker(epoch: u64, cs: &TableChangeSet) -> CommitMarker {
    CommitMarker {
        owner_epoch: epoch,
        committed_position: cs.position.end.clone(),
        pipeline_id: "p".into(),
        pin: None,
        snapshot: None,
    }
}

/// One change of `orders` for [`Changelog`]. A row's `ref` is `id` as a UUID's last byte and its
/// `at` is `id` ms; `doc` is NULL when `None`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Change {
    Insert(i64, Option<&'static str>),
    /// An UPDATE that sends the before-image (REPLICA IDENTITY FULL): `doc` was `before`.
    Update(i64, &'static str, &'static str),
    /// An UPDATE whose `doc` is unchanged TOAST and that sends no before-image.
    Touch(i64),
    /// A DELETE that sends the key only.
    Delete(i64),
    Truncate,
    /// An UPDATE of a table with a `note` column (see [`Changelog::with_note`]): `note` was
    /// `before` and is `after`; `doc` is `n` in both.
    Noted(i64, &'static str, &'static str),
}

fn order(id: i64, doc: data_avalanche_core::ColumnValue) -> data_avalanche_core::Row {
    use data_avalanche_core::ColumnValue as C;
    let mut uuid = [0u8; 16];
    uuid[15] = id as u8;
    data_avalanche_core::Row(vec![
        ("id".into(), C::Int64(id)),
        ("doc".into(), doc),
        ("ref".into(), C::Uuid(uuid::Uuid::from_bytes(uuid))),
        (
            "at".into(),
            C::Timestamp {
                micros: id * 1000,
                with_tz: false,
            },
        ),
    ])
}

/// Change logs of `orders` as the pipeline makes them: the accumulator in changelog mode. Each
/// transaction's identity is its commit LSN minus 5, as on a real server (probe K11).
pub(crate) struct Changelog {
    acc: data_avalanche_pipeline::Accumulator,
    seq: u64,
    noted: bool,
}

impl Changelog {
    /// `split` is `sink.max_transaction_batch_rows`.
    pub(crate) fn new(split: Option<u64>) -> Self {
        Self::build(split, orders(), false)
    }

    /// Logs of [`keyless_orders`]: an empty identifier.
    pub(crate) fn keyless() -> Self {
        Self::build(None, keyless_orders(), false)
    }

    /// `orders` with a `note` text column added, a log made after the column was.
    pub(crate) fn with_note() -> Self {
        let mut columns = orders().columns().to_vec();
        columns.push(ColumnSchema::new("note", V::Text, "text"));
        let schema =
            TableSchema::new(orders().table().clone(), columns, vec!["id".into()]).unwrap();
        Self::build(None, schema, true)
    }

    /// Numbers its changes from `seq` + 1, to follow another log's.
    pub(crate) fn starting_at(mut self, seq: u64) -> Self {
        self.seq = seq;
        self
    }

    fn build(split: Option<u64>, schema: TableSchema, noted: bool) -> Self {
        let mut acc = data_avalanche_pipeline::Accumulator::new(
            data_avalanche_pipeline::Lineage {
                source_db: "db".into(),
                pipeline: "p".into(),
            },
            data_avalanche_pipeline::FlushPolicy {
                seconds: None,
                rows: None,
                bytes: None,
            },
            SourcePosition::Pg(Lsn(0)),
            data_avalanche_core::WriteMode::Changelog,
        );
        acc.set_txn_limits(data_avalanche_pipeline::TxnLimits {
            batch_rows: split,
            buffer_bytes: 1 << 30,
        });
        acc.add_table(schema, &[]).unwrap();
        Self { acc, seq: 0, noted }
    }

    /// Begins transaction `xid`, which commits at `commit`, and applies `changes`. Each split
    /// the accumulator asks for is taken; its logs are returned.
    pub(crate) fn open(
        &mut self,
        xid: u64,
        commit: u64,
        changes: &[Change],
    ) -> Vec<data_avalanche_core::TableChangeLog> {
        use data_avalanche_core::{CdcEvent, ColumnValue as C, Op, SourceSeq};
        let now = std::time::Instant::now();
        let txn = SourcePosition::Pg(Lsn(commit - 5));
        self.acc.begin(xid, txn.clone()).unwrap();
        let mut slices = Vec::new();
        for c in changes {
            self.seq += 1;
            let (op, mut before, mut after) = match *c {
                Change::Insert(id, doc) => (
                    Op::Insert,
                    None,
                    Some(order(id, doc.map_or(C::Null, |d| C::Text(d.into())))),
                ),
                Change::Update(id, before, after) => (
                    Op::Update,
                    Some(order(id, C::Text(before.into()))),
                    Some(order(id, C::Text(after.into()))),
                ),
                Change::Touch(id) => (Op::Update, None, Some(order(id, C::Unchanged))),
                Change::Delete(id) => (
                    Op::Delete,
                    Some(data_avalanche_core::Row(vec![("id".into(), C::Int64(id))])),
                    None,
                ),
                Change::Noted(id, before, after) => {
                    let row = |note: &str| {
                        let mut r = order(id, C::Text("n".into()));
                        r.0.push(("note".into(), C::Text(note.into())));
                        r
                    };
                    (Op::Update, Some(row(before)), Some(row(after)))
                }
                Change::Truncate => {
                    self.acc
                        .truncate(
                            &[orders().table().clone()],
                            SourceSeq::Pg(Lsn(self.seq)),
                            0,
                            now,
                        )
                        .unwrap();
                    continue;
                }
            };
            if self.noted {
                for r in [&mut before, &mut after].into_iter().flatten() {
                    if r.0.len() > 1 && !r.0.iter().any(|(n, _)| n == "note") {
                        r.0.push(("note".into(), C::Null));
                    }
                }
            }
            let e = CdcEvent {
                op,
                table: orders().table().clone(),
                before,
                after,
                source_pos: txn.clone(),
                change_seq: SourceSeq::Pg(Lsn(self.seq)),
                xid,
                commit_ts_micros: 0,
            };
            loop {
                match self.acc.apply(&e, now) {
                    Ok(()) => break,
                    Err(data_avalanche_pipeline::AccumulatorError::SplitRequired) => {
                        slices.extend(self.acc.split().unwrap().logs);
                    }
                    Err(e) => panic!("{e}"),
                }
            }
            if self.acc.due(now) == Some(data_avalanche_pipeline::FlushReason::Split) {
                slices.extend(self.acc.split().unwrap().logs);
            }
        }
        slices
    }

    pub(crate) fn commit(&mut self, xid: u64, commit: u64) {
        self.acc
            .commit(
                &data_avalanche_core::TransactionBoundary {
                    xid,
                    commit_pos: SourcePosition::Pg(Lsn(commit)),
                    commit_ts_micros: 0,
                    commit_seq: None,
                },
                std::time::Instant::now(),
            )
            .unwrap();
    }

    /// One committed transaction: `open`, then `commit`.
    pub(crate) fn txn(&mut self, xid: u64, commit: u64, changes: &[Change]) {
        assert!(self.open(xid, commit, changes).is_empty(), "no split");
        self.commit(xid, commit);
    }

    /// The flush's log of `orders`.
    pub(crate) fn flush(&mut self) -> data_avalanche_core::TableChangeLog {
        let mut logs = self.acc.flush().logs;
        assert_eq!(logs.len(), 1, "one table");
        logs.remove(0)
    }
}

/// The marker an append of `log` stores, for pipeline `p` at `epoch`.
pub(crate) fn log_marker(epoch: u64, log: &data_avalanche_core::TableChangeLog) -> CommitMarker {
    CommitMarker {
        owner_epoch: epoch,
        committed_position: log.position.end.clone(),
        pipeline_id: "p".into(),
        pin: log.pin(),
        snapshot: log.step.clone(),
    }
}
