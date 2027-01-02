//! The sink contract (Multi_Sink §6.3–6.4, Data-Flow §Sink contract): the one trait every table
//! format implements, the capability vocabulary checked at pipeline start, and the fence and guard
//! rules every implementation applies the same way.

use std::collections::BTreeSet;
use std::fmt;
use std::time::Duration;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use serde::Serialize;
use thiserror::Error;

use crate::{
    ChangeSetError, HaltReason, LINEAGE_COLUMNS, PositionError, SchemaDelta, SourceOrigin,
    SourcePosition, TableChangeLog, TableChangeSet, TableRef, TableSchema, upsert_schema,
};

/// The table format a sink writes (`sink.type`). The text is what pipeline state records as
/// `sink_type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SinkKind {
    Delta,
    Iceberg,
    ObjectStore,
    Kafka,
}

impl SinkKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Delta => "delta",
            Self::Iceberg => "iceberg",
            Self::ObjectStore => "object_store",
            Self::Kafka => "kafka",
        }
    }
}

impl fmt::Display for SinkKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WriteMode {
    Mirror,
    Changelog,
}

impl WriteMode {
    /// `mirror` or `changelog`, as `sink.write_mode` names it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mirror => "mirror",
            Self::Changelog => "changelog",
        }
    }
}

impl fmt::Display for WriteMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Schema operations a sink can apply in place (`evolve` → `Applied`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SchemaOp {
    AddColumn,
    DropColumn,
    RenameColumn,
    WidenType,
    DropNotNull,
}

/// A partition transform (config `tables.partition_by`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PartitionTransform {
    Identity,
    Bucket { n: u32 },
    Truncate { width: u32 },
    Year,
    Month,
    Day,
    Hour,
}

/// A [`PartitionTransform`] without its parameter: what a sink declares it supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TransformKind {
    Identity,
    Bucket,
    Truncate,
    Year,
    Month,
    Day,
    Hour,
}

impl PartitionTransform {
    pub fn kind(self) -> TransformKind {
        match self {
            Self::Identity => TransformKind::Identity,
            Self::Bucket { .. } => TransformKind::Bucket,
            Self::Truncate { .. } => TransformKind::Truncate,
            Self::Year => TransformKind::Year,
            Self::Month => TransformKind::Month,
            Self::Day => TransformKind::Day,
            Self::Hour => TransformKind::Hour,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionField {
    pub column: String,
    pub transform: PartitionTransform,
}

/// What a sink supports, fixed per build and backend (Multi_Sink §6.4).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SinkCapabilities {
    pub write_modes: BTreeSet<WriteMode>,
    pub schema_ops: BTreeSet<SchemaOp>,
    pub partition_transforms: BTreeSet<TransformKind>,
}

impl SinkCapabilities {
    /// The pipeline-start assertion (Data-Flow Phase 0 step 4): `None` when the sink supports the
    /// write mode and every partition transform, else the first missing capability, named.
    pub fn refusal(&self, mode: WriteMode, partition_by: &[PartitionField]) -> Option<String> {
        if !self.write_modes.contains(&mode) {
            return Some(format!("write mode {mode:?} isn't supported by this sink"));
        }
        partition_by
            .iter()
            .find(|p| !self.partition_transforms.contains(&p.transform.kind()))
            .map(|p| {
                format!(
                    "partition transform {:?} (column {:?}) isn't supported by this sink",
                    p.transform, p.column
                )
            })
    }
}

/// What `ensure_table` creates when the table is absent. A partition column is a source column or
/// a lineage column (`_ts`, config §9.3).
#[derive(Debug, Clone, PartialEq)]
pub struct TableSpec {
    pub table: TableRef,
    /// [`upsert_schema`] of the source table.
    pub schema: SchemaRef,
    pub identifier: Vec<String>,
    pub partition_by: Vec<PartitionField>,
}

impl TableSpec {
    pub fn new(
        schema: &TableSchema,
        partition_by: Vec<PartitionField>,
    ) -> Result<Self, HaltReason> {
        if let Some(p) = partition_by.iter().find(|p| {
            schema.column(&p.column).is_none() && !LINEAGE_COLUMNS.contains(&p.column.as_str())
        }) {
            return Err(HaltReason::SchemaMismatch {
                column: p.column.clone(),
                detail: "a partition column that isn't in the table".into(),
            });
        }
        Ok(Self {
            table: schema.table().clone(),
            schema: upsert_schema(schema),
            identifier: schema.identifier().to_vec(),
            partition_by,
        })
    }
}

/// A changelog table's pin on a split transaction (Data-Flow, S-M19a.3): the transaction still
/// open at the source when its slice was appended, and how many of its row events (changes and
/// truncates) the table holds. A replay of that transaction, and of no other, skips them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnPin {
    /// The transaction's identity ([`LogTxn::txn`](crate::LogTxn::txn)).
    pub txn: SourcePosition,
    /// Its row events the table holds, counted from its first.
    pub events: u64,
}

/// What a changelog table's snapshot append records, so it lands once across a retry or a crash
/// (DA-SINK-23): the position guard doesn't decide a snapshot log, whose rows are read now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotStep {
    /// A truncating job's `T` event: the job's id.
    Truncate { job: String },
    /// A snapshot chunk: its run (one table's snapshot, from its first chunk to its last), the
    /// rows the run had read before the chunk, and the run's cursor after it as the pipeline's
    /// state writes it (opaque to the sink). A restart resumes the run from the cursor the table
    /// records instead of reading the chunk again.
    Chunk {
        run: String,
        rows_before: u64,
        cursor: String,
    },
}

impl SnapshotStep {
    /// The stored step (`self`) says the table holds `step`: the same job's `T`, or a chunk of
    /// the same run that doesn't start past the stored one's start.
    pub fn covers(&self, step: &SnapshotStep) -> bool {
        match (self, step) {
            (Self::Truncate { job: a }, Self::Truncate { job: b }) => a == b,
            (
                Self::Chunk {
                    run: a,
                    rows_before: m,
                    ..
                },
                Self::Chunk {
                    run: b,
                    rows_before: n,
                    ..
                },
            ) => a == b && m >= n,
            _ => false,
        }
    }
}

/// Written atomically with every commit, read back by `table_state` (Delivery §3, Clustering §19).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitMarker {
    pub owner_epoch: u64,
    pub committed_position: SourcePosition,
    pub pipeline_id: String,
    /// A changelog table's split transaction (S-M19a.3): set when the last append ended in a
    /// slice. `None` otherwise, and always for a mirror sink.
    pub pin: Option<TxnPin>,
    /// A changelog table's last snapshot step (DA-SINK-23): the step of the last snapshot log
    /// appended, which later appends carry on. `None` before any, and always for a mirror sink.
    pub snapshot: Option<SnapshotStep>,
}

impl CommitMarker {
    /// The fence: a commit carrying `ours` must be refused when the table's stored marker (`self`)
    /// was written by a newer owner.
    pub fn fences(&self, ours: &CommitMarker) -> bool {
        self.owner_epoch > ours.owner_epoch
    }

    /// The position guard: the stored marker (`self`) says the table already holds `cs`, so the
    /// commit is skipped (Delivery §3). Committing again would only repeat an idempotent write,
    /// except for replayed history, which the guard is what keeps out.
    ///
    /// The marker covers the set's `last_change`, not its `end`: the end is the flush's frontier,
    /// which a replay's flush may read past the marker (a keep-alive, another table's
    /// transaction) while carrying only the transactions the table already has.
    ///
    /// A split slice ends at its pinned `txn_start`, which the marker equals from the transaction's
    /// first slice on, so "covers the end" can't tell a slice still owed from one already applied.
    /// It is skipped only when the stored position has landed its transaction
    /// ([`SourcePosition::landed`] of `split.txn`): re-applying it then would roll its rows back to
    /// their state inside the transaction. `txn_start` and the stored position are frontiers a
    /// keep-alive may have moved, so they are never compared (DA-SINK-20).
    ///
    /// A snapshot set is never skipped: its rows are read now, not replayed history, and its range
    /// is the stream's frontier, which the marker may cover already. Nor is a reposition, whose
    /// point is to replace the marker.
    pub fn covers(&self, cs: &TableChangeSet) -> Result<bool, PositionError> {
        if cs.snapshot || cs.reposition {
            return Ok(false);
        }
        let stored = &self.committed_position;
        match &cs.split {
            Some(split) => stored.landed(&split.txn),
            None => stored.covers(&cs.position.last_change),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SinkTableState {
    /// The sink has the table (Delta: a `_delta_log`; Iceberg: a catalog entry).
    pub exists: bool,
    /// The table's columns in Hop 2 terms, as the reference sink reports them: the Arrow schema it
    /// was created with ([`upsert_schema`]: source columns tagged with their logical type, then the
    /// lineage columns), plus every column `evolve` added. Soft-dropped columns stay. Not the
    /// sink's physical (Hop 3) types.
    pub schema: Option<SchemaRef>,
    /// The marker of the latest positioned commit this pipeline made to the table. `None` says
    /// only that no such commit is found, not that the pipeline never wrote the table: a
    /// truncate's DELETE carries the fence but no position, so a crash before its MERGE leaves
    /// an own commit without one, and a walk-back stops at a cleaned-up log. Nothing decides
    /// "the pipeline never wrote here" from it.
    pub marker: Option<CommitMarker>,
    /// The key the table was created with (the sink records it); empty when it records none or
    /// the table is absent. A reposition commits under it: it carries no row, and the table's
    /// key may not be the one the source has now (DA-SRC-32).
    pub identifier: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvolveOutcome {
    Applied,
    /// Applied another way, with a visible cost (e.g. soft-drop: the column stays, written NULL).
    Degraded {
        warning: String,
    },
    /// The pipeline halts the table (`Schema_Change…` §7.1).
    Unsupported {
        reason: String,
    },
    /// A newer owner has written the table: nothing changed, and this worker must stop the
    /// pipeline, as after a fenced commit (Clustering §19).
    Fenced {
        current_epoch: u64,
    },
}

/// What one commit cost, for the table's figures on the pipeline's page and the MERGE cost
/// metrics (D-MS.15: a MERGE that rewrites most of the table's files is the cost driver). A sink
/// that doesn't measure it reports zeros.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitCost {
    /// Files the commit replaced or removed.
    pub files_rewritten: u64,
    /// Rows the commit rewrote unchanged because they share a file with a changed row.
    pub rows_copied: u64,
    /// The table's files after the commit; `None` when the sink doesn't count them.
    pub files: Option<u64>,
    /// How long the commit waited for the node's MERGE limit (config §6.9); zero when it didn't.
    pub waited: Duration,
    /// Rows written with NULL for a value the source left out of an update (unchanged TOAST), where
    /// the table had no value of that row's to keep. At least: a MERGE counts its inserts, not
    /// which rows they were, so an update of a row never copied is counted only past the rows that
    /// came whole.
    pub rows_missing: u64,
}

/// A table as the sink holds it now, read on request for the table's page. A figure the sink
/// can't give is `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableFacts {
    /// Where the table lives (Delta: its root URL); `None` when the sink has no such place.
    pub location: Option<String>,
    /// The table's latest version.
    pub version: u64,
    pub files: Option<u64>,
    /// The size of its data files.
    pub bytes: Option<u64>,
    /// Its rows, when every data file records its count.
    pub rows: Option<u64>,
    /// What only this sink says of the table; `None` for Delta, whose figures are the above.
    pub detail: Option<TableSinkFacts>,
}

/// A table's facts in its sink's own terms (the console's table page).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "sink", rename_all = "snake_case")]
pub enum TableSinkFacts {
    ObjectStore(ObjectTableFacts),
    Kafka(KafkaTableFacts),
}

/// An object-store table's files, by their names (`dt=<day>/part-<sequence>-e<epoch>.<ext>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ObjectTableFacts {
    /// The newest day's last file (by sequence), its path in the table's folder.
    pub last_file: Option<String>,
    /// Today's (UTC) folder, `dt=<YYYY-MM-DD>`, and its files and their bytes.
    pub today: String,
    pub today_files: u64,
    pub today_bytes: u64,
}

/// A Kafka table's topic, as the cluster and the registry hold it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KafkaTableFacts {
    pub topic: String,
    /// Each partition's offsets; empty when the cluster holds no such topic.
    pub partitions: Vec<KafkaOffsets>,
    /// The sum of each partition's `high - low`: an upper bound of its messages (compaction,
    /// retention and the transactions' markers take offsets that are no message).
    pub offset_span: u64,
    /// `cleanup.policy` (`delete`, `compact`, `compact,delete`); `None` when it can't be read.
    pub cleanup_policy: Option<String>,
    /// The value's subject and its latest version; `None` without a registry, or when the
    /// strategy names it by a record the reader doesn't know (`record`).
    pub subject: Option<String>,
    pub subject_version: Option<u32>,
}

/// One partition's oldest and next offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct KafkaOffsets {
    pub partition: u32,
    pub low: u64,
    pub high: u64,
}

/// What a sink knows of its own writing since the worker started, read every heartbeat for the
/// pipeline's page (the console's Sink panel): its memory, no I/O. Delta has none: its tables'
/// commits are the worker's figures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "sink", rename_all = "snake_case")]
pub enum SinkDetail {
    ObjectStore(ObjectSinkDetail),
    Kafka(KafkaSinkDetail),
}

/// The object store's last file written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct ObjectSinkDetail {
    /// Its URL: the sink's location and the file's key (`s3://lake/p/public/t/dt=…/part-….parquet`).
    pub last_file: Option<String>,
    pub last_file_at: Option<jiff::Timestamp>,
}

/// The markers topic's default name after the sink's prefix: `<prefix>._data_avalanche_markers`.
/// The sink's, the config's cross-rules and the console's.
pub const KAFKA_MARKERS_SUFFIX: &str = "_data_avalanche_markers";

/// A Kafka sink's producer `transactional.id`: one per pipeline, so that a new owner's
/// `init_transactions` fences the old one's producer (probe K2). The sink's and the console's.
#[must_use]
pub fn kafka_transactional_id(pipeline_id: &str) -> String {
    format!("data-avalanche-{pipeline_id}")
}

/// The Kafka producer's transactions, its last failure and the registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct KafkaSinkDetail {
    pub transactional_id: String,
    /// Transactions committed: each append's, and each of a marker alone (a table created, an
    /// evolve, a reposition).
    pub committed: u64,
    /// Transactions aborted or lost: a failure after `begin_transaction`, a fence included.
    pub aborted: u64,
    /// The last failure of a transaction, a failed `begin_transaction` included. `fenced` when a
    /// newer producer fenced this one; a transaction the broker aborted for its timeout isn't.
    pub last_failure: Option<SinkIncident>,
    /// The registry's last answer: the last request sent to it, answered or failed (an id the
    /// client kept sends none). `None` without a registry, or before the first request.
    pub registry: Option<SinkIncident>,
}

/// When something happened, and what: `error` is `None` for a call that succeeded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SinkIncident {
    pub at: jiff::Timestamp,
    pub error: Option<String>,
    /// A newer producer fenced this one.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub fenced: bool,
}

impl SinkIncident {
    #[must_use]
    pub fn now(error: Option<String>) -> Self {
        Self {
            at: jiff::Timestamp::now(),
            error,
            fenced: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed {
        version: u64,
        cost: CommitCost,
    },
    /// The guard found the range already committed; nothing was written.
    SkippedCovered,
    /// A newer owner has written the table; nothing was written and this worker must stop the
    /// pipeline (Clustering §19).
    Fenced {
        current_epoch: u64,
    },
}

#[derive(Debug, Error)]
pub enum SinkError {
    #[error(transparent)]
    InvalidChangeSet(#[from] ChangeSetError),
    #[error(transparent)]
    Position(#[from] PositionError),
    #[error("table {table} doesn't exist in the sink")]
    NoTable { table: TableRef },
    /// Worth retrying: the store or the catalog didn't answer, or a commit lost a race.
    #[error("transient sink failure: {reason}")]
    Transient { reason: String },
    #[error("sink failure: {reason}")]
    Permanent { reason: String },
}

impl SinkError {
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Transient { .. })
    }
}

/// One table format (Multi_Sink §6.3). Every method is per table; `commit` is atomic per table,
/// idempotent under replay, and applies the fence ([`CommitMarker::fences`]) before the guard
/// ([`CommitMarker::covers`]).
///
/// The reference sink (testkit `MemorySink`) implements this contract and a real sink must match
/// it (Data-Flow Phase 4):
/// - A change set's columns may be a subset of the table's: after a soft-drop, or on a replay from
///   before an ADD COLUMN. A table column missing from the set is written NULL.
/// - A masked cell (the set's unchanged mask is `true`) keeps the stored value. On a row the table
///   doesn't have, it takes the set's value, which is NULL.
#[async_trait]
pub trait Sink: Send + Sync {
    fn kind(&self) -> SinkKind;
    fn capabilities(&self) -> &SinkCapabilities;
    async fn table_state(&self, table: &TableRef) -> Result<SinkTableState, SinkError>;
    /// The table as the sink holds it now, for the table's page; `None` when the table is absent
    /// or the sink says nothing. Any node may ask: it reads the table, not the writer's memory.
    async fn facts(&self, table: &TableRef) -> Result<Option<TableFacts>, SinkError> {
        let _ = table;
        Ok(None)
    }
    /// What the sink knows of its own writing since it was built (the console's Sink panel):
    /// memory only, read every heartbeat; `None` when it keeps nothing (Delta).
    fn detail(&self) -> Option<SinkDetail> {
        None
    }
    /// The tables the sink holds at the pipeline's location (Delta: each `<schema>/<table>/`
    /// root with a `_delta_log` under the pipeline's `sink.prefix`), whether the pipeline
    /// resolves or caches them or not: a source change repositions every one (DA-SRC-32).
    async fn held_tables(&self) -> Result<Vec<TableRef>, SinkError>;
    /// Tells the sink about the server the pipeline's source reads (Data-Flow Phase 0): called at
    /// every start, after the preflight and before any table call that writes. A sink whose
    /// output names the source (the Kafka sink's Debezium `source` block) keeps it; the others
    /// ignore it.
    fn bind_source(&self, origin: &SourceOrigin) {
        let _ = origin;
    }
    /// Creates the table when it's absent; a present table is left as it is.
    async fn ensure_table(&self, spec: &TableSpec) -> Result<(), SinkError>;
    /// Applies a schema delta, idempotently. `owner_epoch` is the writer's lease epoch: a table a
    /// newer owner has written is [`EvolveOutcome::Fenced`] and changes nothing, so a zombie
    /// can't alter a table its successor writes (the fence of [`Sink::commit`]).
    async fn evolve(
        &self,
        table: &TableRef,
        delta: &SchemaDelta,
        owner_epoch: u64,
    ) -> Result<EvolveOutcome, SinkError>;
    /// Commits one change set, in this order:
    /// 1. [`TableChangeSet::validate`] ([`SinkError::InvalidChangeSet`]);
    /// 2. refuse a marker whose `committed_position` isn't `cs.position.end`;
    /// 3. [`SinkError::NoTable`] when the table is absent;
    /// 4. the fence, then the guard, against the stored marker: a [`CommitOutcome::Fenced`] or
    ///    [`CommitOutcome::SkippedCovered`] commit changes nothing;
    /// 5. the set's identifier must be the one the table was created with, and every column of
    ///    the set must be in the table with the same type;
    /// 6. apply, as one table version: the truncate clear, then the deletes, then the upserts;
    /// 7. store the marker with the **union** of the prior stored position and the new one; a
    ///    [`TableChangeSet::reposition`] stores its own position instead.
    async fn commit(
        &self,
        cs: TableChangeSet,
        marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError>;
    /// Appends one change log (Data-Flow, the changelog guard, S-M19a.3), in this order:
    /// 1. [`TableChangeLog::validate`] ([`SinkError::InvalidChangeSet`]);
    /// 2. refuse as [`SinkError::Permanent`] a marker whose `committed_position` isn't
    ///    `log.position.end` or whose `pin` isn't [`TableChangeLog::pin`]: a caller's bug;
    /// 3. [`SinkError::NoTable`] when the table is absent;
    /// 4. the fence, then [`TableChangeLog::after`] against the stored marker (a transaction the
    ///    stored position has landed is dropped; the stored pin trims only its own transaction);
    ///    a log with no events left that isn't a reposition is [`CommitOutcome::SkippedCovered`]
    ///    and changes nothing, the stored marker included;
    /// 5. the identifier and the source columns must match the table;
    /// 6. append the events left and store the marker as one atomic step:
    ///    - its `committed_position` is the union of the prior stored position and
    ///      `log.position.end`; a reposition stores its own position;
    ///    - its `pin` is the log's ([`TableChangeLog::pin`]) when the log ends in a slice, and
    ///      `None` otherwise (a reposition's is `None`), whatever the prior marker pinned.
    ///
    /// A sink that declares no `WriteMode::Changelog` keeps this default, which refuses.
    async fn append(
        &self,
        log: TableChangeLog,
        marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        let _ = marker;
        Err(SinkError::Permanent {
            reason: format!(
                "table {}: this sink doesn't append (write_mode changelog)",
                log.table
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::position::Lsn;
    use crate::{ColumnSchema, ColumnValueType as V, PositionRange, SplitInfo};

    fn table() -> TableSchema {
        TableSchema::new(
            TableRef::new("public", "orders"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("at", V::Timestamp { with_tz: true }, "timestamptz"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    fn marker(epoch: u64, lsn: u64) -> CommitMarker {
        CommitMarker {
            owner_epoch: epoch,
            committed_position: SourcePosition::Pg(Lsn(lsn)),
            pipeline_id: "p".into(),
            pin: None,
            snapshot: None,
        }
    }

    fn change_set(end: u64, split: Option<SplitInfo>) -> TableChangeSet {
        ranged(end, end, split)
    }

    fn ranged(last_change: u64, end: u64, split: Option<SplitInfo>) -> TableChangeSet {
        let t = table();
        TableChangeSet {
            table: t.table().clone(),
            schema: upsert_schema(&t),
            identifier: vec!["id".into()],
            truncate: false,
            upserts: vec![],
            deletes: vec![],
            position: PositionRange {
                start: SourcePosition::Pg(Lsn(1)),
                end: SourcePosition::Pg(Lsn(end)),
                last_change: SourcePosition::Pg(Lsn(last_change)),
            },
            split,
            snapshot: false,
            reposition: false,
            moved_unchanged: 0,
            nulled_unchanged: 0,
        }
    }

    #[test]
    fn write_mode_text_is_the_config_s() {
        assert_eq!(WriteMode::Mirror.to_string(), "mirror");
        assert_eq!(WriteMode::Changelog.as_str(), "changelog");
    }

    #[test]
    fn sink_kind_text_is_the_recorded_sink_type() {
        assert_eq!(SinkKind::Delta.to_string(), "delta");
        assert_eq!(SinkKind::Iceberg.as_str(), "iceberg");
        assert_eq!(SinkKind::ObjectStore.as_str(), "object_store");
        assert_eq!(SinkKind::Kafka.as_str(), "kafka");
    }

    #[test]
    fn capabilities_name_what_they_lack() {
        let caps = SinkCapabilities {
            write_modes: [WriteMode::Mirror].into(),
            partition_transforms: [TransformKind::Identity].into(),
            ..Default::default()
        };
        let day = PartitionField {
            column: "at".into(),
            transform: PartitionTransform::Day,
        };
        let id = PartitionField {
            column: "id".into(),
            transform: PartitionTransform::Identity,
        };
        assert_eq!(
            caps.refusal(WriteMode::Mirror, std::slice::from_ref(&id)),
            None
        );
        let r = caps.refusal(WriteMode::Changelog, &[]).unwrap();
        assert!(r.contains("Changelog"), "{r}");
        let r = caps.refusal(WriteMode::Mirror, &[id, day]).unwrap();
        assert!(r.contains("Day") && r.contains("\"at\""), "{r}");
    }

    #[test]
    fn table_spec_takes_the_upsert_schema_and_checks_partition_columns() {
        let spec = TableSpec::new(
            &table(),
            vec![PartitionField {
                column: "at".into(),
                transform: PartitionTransform::Month,
            }],
        )
        .unwrap();
        assert_eq!(spec.schema, upsert_schema(&table()));
        assert_eq!(spec.identifier, ["id"]);
        let err = TableSpec::new(
            &table(),
            vec![PartitionField {
                column: "nope".into(),
                transform: PartitionTransform::Identity,
            }],
        )
        .unwrap_err();
        assert_eq!(err.code(), "SCHEMA_MISMATCH");
        let by_commit_time = TableSpec::new(
            &table(),
            vec![PartitionField {
                column: "_ts".into(),
                transform: PartitionTransform::Day,
            }],
        );
        assert!(
            by_commit_time.is_ok(),
            "a lineage column is in the upsert schema (config §9.3: `day(_ts)`)"
        );
    }

    #[test]
    fn only_a_newer_owner_fences() {
        let stored = marker(5, 100);
        assert!(stored.fences(&marker(4, 200)));
        assert!(
            !stored.fences(&marker(5, 200)),
            "the same owner commits again"
        );
        assert!(
            !stored.fences(&marker(6, 50)),
            "a takeover commits over the old owner"
        );
    }

    #[test]
    fn the_guard_skips_covered_ranges() {
        let stored = marker(1, 100);
        assert!(stored.covers(&change_set(100, None)).unwrap());
        assert!(stored.covers(&change_set(60, None)).unwrap());
        assert!(!stored.covers(&change_set(101, None)).unwrap());
    }

    #[test]
    fn the_guard_compares_the_last_change_not_the_frontier() {
        let stored = marker(1, 100);
        assert!(
            stored.covers(&ranged(90, 120, None)).unwrap(),
            "a replay whose flush read past the marker carries only what the table has"
        );
        assert!(stored.covers(&ranged(100, 120, None)).unwrap());
        assert!(
            !stored.covers(&ranged(110, 120, None)).unwrap(),
            "a transaction past the marker is owed"
        );
    }

    #[test]
    fn the_guard_never_skips_a_snapshot_set() {
        let mut chunk = change_set(100, None);
        chunk.snapshot = true;
        assert!(
            !marker(1, 100).covers(&chunk).unwrap(),
            "chunk rows are read now, at a frontier the marker covers"
        );
        assert!(!marker(1, 500).covers(&chunk).unwrap());
    }

    /// A reposition replaces the marker: the marker never covers it, however far past it is.
    #[test]
    fn the_guard_never_skips_a_reposition() {
        let mut moved = change_set(20, None);
        moved.reposition = true;
        assert!(!marker(1, 500).covers(&moved).unwrap());
    }

    #[test]
    fn a_slice_is_skipped_only_once_its_transaction_has_landed() {
        // A slice of a transaction that started at 90; its commit record starts at 105.
        let skips = |stored: u64| {
            let split = SplitInfo {
                txn_start: SourcePosition::Pg(Lsn(90)),
                txn: SourcePosition::Pg(Lsn(105)),
                slice: 2,
            };
            marker(1, stored)
                .covers(&change_set(90, Some(split)))
                .unwrap()
        };
        assert!(!skips(90), "pinned at the start: the slice may be owed");
        assert!(!skips(80), "nothing of the transaction has landed");
        assert!(
            !skips(95),
            "a keep-alive past the start: the transaction hasn't landed (DA-SINK-20)"
        );
        assert!(
            !skips(105),
            "the previous commit ends where this one starts (probe K11)"
        );
        assert!(skips(106), "the transaction landed: replay would roll back");
        assert!(skips(200), "later commits landed: replay would roll back");
    }

    #[test]
    fn a_guard_across_dialects_is_an_error() {
        let mut stored = marker(1, 100);
        stored.committed_position =
            SourcePosition::parse_tagged("binlog:mysql-bin.000001:4").unwrap();
        assert!(stored.covers(&change_set(100, None)).is_err());
    }

    #[test]
    fn the_trait_is_object_safe() {
        fn _takes(_: &dyn Sink) {}
    }
}
