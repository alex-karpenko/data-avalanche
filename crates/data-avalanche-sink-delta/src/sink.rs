//! [`DeltaSink`]: the `Sink` contract (core `sink.rs`, Data-Flow Phase 4) on Delta tables.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use data_avalanche_core::{
    CommitCost, CommitMarker, CommitOutcome, EvolveOutcome, SchemaDelta, SchemaOp, Sink,
    SinkCapabilities, SinkError, SinkKind, SinkTableState, SnapshotStep, SourcePosition,
    TableChangeLog, TableChangeSet, TableFacts, TableRef, TableSpec, TransformKind, TxnPin,
    WriteMode,
};
use deltalake::DeltaTableError;
use deltalake::kernel::Transaction;
use deltalake::kernel::transaction::{CommitConflictError, CommitProperties, TransactionError};
use deltalake::operations::merge::MergeMetrics;
use deltalake::protocol::SaveMode;
use tokio::sync::OwnedMutexGuard;

use crate::DeltaSinkConfig;
use crate::append::{check_log_columns, event_batches};
use crate::config::utf8_vars;
use crate::error::{permanent, sink_error};
use crate::evolve::evolve;
use crate::gate::{MergeGate, MergeLimit};
use crate::marker::{Stored, app_id, commit_metadata};
use crate::table::{Lookup, TableHandle};
use crate::write::{check_columns, check_keys, marker_only, merge, rows_missing, truncate};

/// How many times one `commit` call re-reads the table and tries again after losing a race.
pub const COMMIT_ATTEMPTS: usize = 3;

/// What the sink has done since it was built (the merge metrics of Data-Flow §Delta Lake
/// realization, item 4), for its tests and the load bench. The node's metrics count each
/// commit's [`CommitCost`] instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeltaStats {
    pub commits: u64,
    pub skipped: u64,
    pub fenced: u64,
    /// Attempts repeated after a lost race.
    pub retries: u64,
    pub rows_inserted: u64,
    pub rows_updated: u64,
    pub rows_deleted: u64,
    /// Rows rewritten unchanged because they share a file with a changed row.
    pub rows_copied: u64,
    pub files_added: u64,
    /// Files a MERGE replaced or a truncate removed.
    pub files_removed: u64,
}

impl DeltaStats {
    fn add(&mut self, m: &MergeMetrics) {
        self.rows_inserted += m.num_target_rows_inserted as u64;
        self.rows_updated += m.num_target_rows_updated as u64;
        self.rows_deleted += m.num_target_rows_deleted as u64;
        self.rows_copied += m.num_target_rows_copied as u64;
        self.files_added += m.num_target_files_added as u64;
        self.files_removed += m.num_target_files_removed as u64;
    }
}

type Slot = Arc<tokio::sync::Mutex<Option<TableHandle>>>;

/// The Delta Lake sink. One per pipeline; calls on one table run one at a time.
#[derive(Debug)]
pub struct DeltaSink {
    config: DeltaSinkConfig,
    capabilities: SinkCapabilities,
    options: HashMap<String, String>,
    tables: Mutex<HashMap<TableRef, Slot>>,
    stats: Mutex<DeltaStats>,
    /// The node's MERGE gate, shared with the other pipelines' sinks; its own, unlimited, until
    /// [`Self::with_merge_gate`].
    gate: Arc<MergeGate>,
}

enum Step {
    Done(CommitOutcome),
    /// Lost a race with another commit: re-read the table and try again.
    Retry(String),
}

/// A lost race is retried; any other failure is the call's result. The races are the conflicts
/// another commit landing first causes (deltalake-core 1.0 `conflict_checker.rs`; a
/// `ProtocolChanged` re-reads, and an unsupported new protocol then fails as
/// `UnsupportedTableFeatures`) and a version taken first. A `Predicate` conflict or a corrupt
/// snapshot fails the same way again, so `sink_error` classes it.
fn race_or_fail(e: DeltaTableError) -> Result<Step, SinkError> {
    use CommitConflictError as C;
    use TransactionError as T;
    match &e {
        DeltaTableError::Transaction {
            source:
                T::CommitConflict(
                    C::ConcurrentAppend
                    | C::ConcurrentDeleteRead
                    | C::ConcurrentDeleteDelete
                    | C::MetadataChanged
                    | C::ConcurrentTransaction
                    | C::ProtocolChanged(_),
                )
                | T::MaxCommitAttempts(_)
                | T::VersionAlreadyExists(_),
        }
        | DeltaTableError::VersionAlreadyExists(_) => Ok(Step::Retry(e.to_string())),
        _ => Err(sink_error(e)),
    }
}

impl DeltaSink {
    pub fn new(config: DeltaSinkConfig) -> Self {
        static HANDLERS: Once = Once::new();
        HANDLERS.call_once(|| {
            deltalake::aws::register_handlers(None);
            deltalake::gcp::register_handlers(None);
            deltalake::azure::register_handlers(None);
        });
        let options = config
            .location
            .storage_options(utf8_vars(std::env::vars_os()));
        Self {
            capabilities: SinkCapabilities {
                write_modes: [WriteMode::Mirror, WriteMode::Changelog].into(),
                schema_ops: [SchemaOp::AddColumn].into(),
                partition_transforms: [TransformKind::Identity].into(),
            },
            options,
            config,
            tables: Mutex::default(),
            stats: Mutex::default(),
            gate: Arc::new(MergeGate::new(MergeLimit::Off, None)),
        }
    }

    /// MERGEs through the node's gate (config §6.9).
    pub fn with_merge_gate(mut self, gate: Arc<MergeGate>) -> Self {
        self.gate = gate;
        self
    }

    /// The gate the sink MERGEs through.
    pub fn merge_gate(&self) -> &Arc<MergeGate> {
        &self.gate
    }

    pub fn stats(&self) -> DeltaStats {
        *self.stats.lock().expect("no panic while holding the stats")
    }

    fn count(&self, f: impl FnOnce(&mut DeltaStats)) {
        f(&mut self.stats.lock().expect("no panic while holding the stats"));
    }

    /// The table's handle, opened on first use and held for the call.
    async fn lock(
        &self,
        table: &TableRef,
    ) -> Result<OwnedMutexGuard<Option<TableHandle>>, SinkError> {
        let slot = {
            let mut tables = self.tables.lock().expect("no panic while holding the map");
            Arc::clone(tables.entry(table.clone()).or_default())
        };
        let mut guard = slot.lock_owned().await;
        if guard.is_none() {
            let url = self.config.location.table_url(table)?;
            *guard = Some(TableHandle::open(table.clone(), url, self.options.clone()).await?);
        }
        Ok(guard)
    }

    /// Runs `f` on the table's handle. A `Transient` failure drops the handle, so the next call
    /// opens the table afresh: a handle delta-rs can't bring forward recovers without a restart.
    async fn with_table<T>(
        &self,
        table: &TableRef,
        f: impl AsyncFnOnce(&mut TableHandle) -> Result<T, SinkError>,
    ) -> Result<T, SinkError> {
        let mut guard = self.lock(table).await?;
        let out = f(guard.as_mut().expect("opened by lock")).await;
        if matches!(out, Err(SinkError::Transient { .. })) {
            *guard = None;
        }
        out
    }

    /// The table's rows in Hop 2 terms and identifier order (every column, lineage included);
    /// `None` when the table doesn't exist. The Delta counterpart of `MemorySink::content`.
    pub async fn content(&self, table: &TableRef) -> Result<Option<RecordBatch>, SinkError> {
        self.with_table(table, async |h| {
            if !h.refresh().await? {
                return Ok(None);
            }
            h.content().await.map(Some)
        })
        .await
    }

    /// A changelog table's events in `_seq` order, as Delta reads them (`TableHandle::events`);
    /// `None` when the table doesn't exist.
    pub async fn events(&self, table: &TableRef) -> Result<Option<RecordBatch>, SinkError> {
        self.with_table(table, async |h| {
            if !h.refresh().await? {
                return Ok(None);
            }
            h.events().await.map(Some)
        })
        .await
    }

    /// One write's commit properties: the fence's `txn` (the owner epoch as the `i64` version
    /// Delta stores, `txn_version`) and the `commitInfo`, with the pin of an append that ends in a
    /// slice.
    fn props(
        &self,
        owner_epoch: u64,
        txn_version: i64,
        position: Option<&SourcePosition>,
        pin: Option<&TxnPin>,
        snapshot: Option<&SnapshotStep>,
    ) -> CommitProperties {
        CommitProperties::default()
            .with_application_transaction(Transaction::new(
                app_id(&self.config.pipeline_id),
                txn_version,
            ))
            .with_metadata(commit_metadata(
                &self.config.pipeline_id,
                owner_epoch,
                position,
                pin,
                snapshot,
            ))
    }

    /// One try at a commit, from the fence to the marker. `refresh` re-reads the table first;
    /// only a test leaves it stale, to lose a race on purpose. `waited` adds up the call's waits
    /// for the node's MERGE gate, over its tries.
    async fn attempt(
        &self,
        h: &mut TableHandle,
        cs: &TableChangeSet,
        marker: &CommitMarker,
        refresh: bool,
        waited: &mut Duration,
    ) -> Result<Step, SinkError> {
        if refresh && !h.refresh().await? {
            return Err(SinkError::NoTable {
                table: cs.table.clone(),
            });
        }
        made_for(h, &cs.table, WriteMode::Mirror)?;
        let pipeline = &self.config.pipeline_id;
        let epoch = h.fence_epoch(pipeline).await?;
        if let Some(current) = epoch.filter(|e| *e > marker.owner_epoch) {
            return Ok(Step::Done(CommitOutcome::Fenced {
                current_epoch: current,
            }));
        }
        let stored = h.stored_position(pipeline).await?;
        if let Some(position) = &stored {
            let stored_marker = CommitMarker {
                owner_epoch: epoch.unwrap_or(marker.owner_epoch),
                committed_position: position.clone(),
                pipeline_id: pipeline.clone(),
                pin: None,
                snapshot: None,
            };
            if stored_marker.covers(cs)? {
                return Ok(Step::Done(CommitOutcome::SkippedCovered));
            }
        }
        let recorded = h.identifier()?;
        if !recorded.is_empty() && recorded != cs.identifier {
            return Err(permanent(format!(
                "the change set is keyed by {:?}, the table by {:?}",
                cs.identifier, recorded
            )));
        }
        let snapshot = h.table().snapshot().map_err(sink_error)?;
        let types = check_columns(cs, snapshot.schema().as_ref())?;
        // Before the truncate's DELETE: a key that halts the MERGE must not leave the table
        // cleared.
        check_keys(cs, &types)?;
        // The union of the stored position and this set's end, or a reposition's own (DA-SRC-20).
        let position = match &stored {
            Some(p) if !cs.reposition => p.union(&cs.position.end)?,
            _ => cs.position.end.clone(),
        };
        let txn_version = i64::try_from(marker.owner_epoch)
            .map_err(|_| permanent(format!("owner epoch {}", marker.owner_epoch)))?;
        let mut table = h.table().clone();
        let mut rewritten = 0;
        let mut copied = 0;
        let mut missing = 0;
        if cs.truncate {
            // The clear carries the fence but no position: a crash before the MERGE replays both.
            table = match truncate(
                table,
                self.props(marker.owner_epoch, txn_version, None, None, None),
            )
            .await
            {
                Ok((t, metrics)) => {
                    rewritten += metrics.num_removed_files as u64;
                    self.count(|s| {
                        s.files_removed += metrics.num_removed_files as u64;
                        s.rows_deleted += metrics.num_deleted_rows.unwrap_or(0) as u64;
                    });
                    t
                }
                Err(e) => return race_or_fail(e),
            };
            h.set_table(table.clone());
            // A commit delta-rs doesn't count as a conflict can outrun the DELETE. deltalake-core
            // 1.0 didn't count an OPTIMIZE as one: a DELETE without a predicate declared no read,
            // and the conflict checker skipped OPTIMIZE's `data_change=false` removes, so the
            // compacted file survived a DELETE of the files it replaced (probe P11a). 1.1 does
            // (`ConcurrentDeleteDelete`, mapped to a retry by `race_or_fail`); this check stays as a
            // backstop. The table isn't empty, so this lost the race: the retry re-reads the
            // table, re-runs the fence and the guard (the DELETE has no position, D-M4.8) and
            // truncates again.
            if table.snapshot().map_err(sink_error)?.log_data().num_files() > 0 {
                return Ok(Step::Retry(
                    "the truncate left files a commit delta-rs didn't count as a conflict \
                     wrote"
                        .into(),
                ));
            }
        }
        let before = table.version();
        if cs.upsert_rows() + cs.delete_rows() > 0 {
            let props = self.props(marker.owner_epoch, txn_version, Some(&position), None, None);
            let bytes = table
                .snapshot()
                .map_err(sink_error)?
                .log_data()
                .iter()
                .map(|f| u64::try_from(f.size()).unwrap_or(0))
                .sum();
            let permit = self.gate.admit(bytes).await;
            *waited += permit.waited();
            let merged = merge(table, cs, &types, props, self.config.merge_memory_limit).await;
            drop(permit);
            match merged {
                Ok((t, metrics)) => {
                    rewritten += metrics.num_target_files_removed as u64;
                    copied += metrics.num_target_rows_copied as u64;
                    missing = rows_missing(cs, metrics.num_target_rows_inserted as u64);
                    self.count(|s| s.add(&metrics));
                    table = t;
                }
                Err(e) => return race_or_fail(e),
            }
            h.set_table(table.clone());
        }
        let version = if table.version() != before {
            table.version().expect("a written table is loaded")
        } else {
            // Nothing changed a row: a marker-only commit still moves the position.
            let props = self.props(marker.owner_epoch, txn_version, Some(&position), None, None);
            match marker_only(&table, props, &app_id(pipeline), txn_version).await {
                Ok(v) => v,
                Err(e) => return race_or_fail(e),
            }
        };
        h.remember(
            version,
            Stored {
                position,
                pin: None,
                snapshot: None,
            },
        );
        let files = table
            .snapshot()
            .ok()
            .map(|s| s.log_data().num_files() as u64);
        Ok(Step::Done(CommitOutcome::Committed {
            version,
            cost: CommitCost {
                files_rewritten: rewritten,
                rows_copied: copied,
                files,
                waited: *waited,
                rows_missing: missing,
            },
        }))
    }
}

#[async_trait]
impl Sink for DeltaSink {
    fn kind(&self) -> SinkKind {
        SinkKind::Delta
    }

    fn capabilities(&self) -> &SinkCapabilities {
        &self.capabilities
    }

    async fn table_state(&self, table: &TableRef) -> Result<SinkTableState, SinkError> {
        self.with_table(table, async |h| {
            if !h.refresh().await? {
                if let Some(reason) = h.foreign_format().await? {
                    return Err(permanent(reason));
                }
                return Ok(SinkTableState {
                    exists: false,
                    schema: None,
                    marker: None,
                    identifier: vec![],
                });
            }
            let pipeline = &self.config.pipeline_id;
            let epoch = h.fence_epoch(pipeline).await?;
            let stored = match h.stored_marker(pipeline).await? {
                Lookup::Stored(s) => Some(s),
                Lookup::Never | Lookup::Unknown => None,
            };
            Ok(SinkTableState {
                exists: true,
                schema: Some(h.schema()?),
                identifier: h.identifier()?,
                marker: epoch.zip(stored).map(|(owner_epoch, s)| CommitMarker {
                    owner_epoch,
                    committed_position: s.position,
                    pipeline_id: pipeline.clone(),
                    pin: s.pin,
                    snapshot: s.snapshot,
                }),
            })
        })
        .await
    }

    /// The table's latest version, its files and their size, and its rows from the files'
    /// `numRecords` statistics (none when a file has none).
    async fn facts(&self, table: &TableRef) -> Result<Option<TableFacts>, SinkError> {
        self.with_table(table, async |h| {
            if !h.refresh().await? {
                return Ok(None);
            }
            let snapshot = h.table().snapshot().map_err(sink_error)?;
            let (mut files, mut bytes, mut rows) = (0, 0, Some(0));
            for file in snapshot.log_data().iter() {
                files += 1;
                bytes += u64::try_from(file.size()).unwrap_or(0);
                rows = rows.zip(file.num_records()).map(|(r, n)| r + n as u64);
            }
            Ok(Some(TableFacts {
                location: Some(self.config.location.table_url(table)?.to_string()),
                version: h.version(),
                files: Some(files),
                bytes: Some(bytes),
                rows,
                detail: None,
            }))
        })
        .await
    }

    /// Lists `<schema>/<table>/` under the sink root, two levels, and keeps each table root that
    /// holds a `_delta_log`. The co-located state directory isn't a schema; a segment the escape
    /// can't have made isn't a table of the pipeline's.
    async fn held_tables(&self) -> Result<Vec<TableRef>, SinkError> {
        use deltalake::logstore::object_store::path::Path;
        use futures_util::StreamExt;
        let root = self.config.location.root_url()?;
        if let Ok(dir) = root.to_file_path()
            && !dir.exists()
        {
            return Ok(vec![]);
        }
        let store = deltalake::DeltaTableBuilder::from_url(root)
            .and_then(|b| b.with_storage_options(self.options.clone()).build_storage())
            .map_err(sink_error)?
            .object_store(None);
        let list = async |prefix: Option<&Path>| {
            store
                .list_with_delimiter(prefix)
                .await
                .map_err(|e| sink_error(e.into()))
        };
        let mut out = vec![];
        for schema_dir in list(None).await?.common_prefixes {
            let Some(segment) = schema_dir.filename() else {
                continue;
            };
            if segment == data_avalanche_storage::COLOCATED_STATE_DIR {
                continue;
            }
            let Some(schema) = data_avalanche_storage::unescape_table_segment(segment) else {
                continue;
            };
            for table_dir in list(Some(&schema_dir)).await?.common_prefixes {
                let Some(name) = table_dir
                    .filename()
                    .and_then(data_avalanche_storage::unescape_table_segment)
                else {
                    continue;
                };
                // One entry is enough, and one page: a log keeps every commit of its retention.
                let log = table_dir.clone().join("_delta_log");
                if store
                    .list(Some(&log))
                    .next()
                    .await
                    .transpose()
                    .map_err(|e| sink_error(e.into()))?
                    .is_some()
                {
                    out.push(TableRef::new(schema.clone(), name));
                }
            }
        }
        Ok(out)
    }

    async fn ensure_table(&self, spec: &TableSpec) -> Result<(), SinkError> {
        self.with_table(&spec.table, async |h| {
            if h.refresh().await? {
                return Ok(());
            }
            if let Some(reason) = h.foreign_format().await? {
                return Err(permanent(reason));
            }
            h.create(spec, &self.config.table, self.config.write_mode)
                .await
        })
        .await
    }

    async fn evolve(
        &self,
        table: &TableRef,
        delta: &SchemaDelta,
        owner_epoch: u64,
    ) -> Result<EvolveOutcome, SinkError> {
        self.with_table(table, async |h| {
            if !h.refresh().await? {
                return Err(SinkError::NoTable {
                    table: table.clone(),
                });
            }
            made_for(h, table, self.config.write_mode)?;
            let pipeline = &self.config.pipeline_id;
            if let Some(current) = h.fence_epoch(pipeline).await?.filter(|e| *e > owner_epoch) {
                return Ok(EvolveOutcome::Fenced {
                    current_epoch: current,
                });
            }
            // The ADD COLUMN carries the fence's `txn` (no position): a commit of a newer owner
            // that lands after the check above conflicts with it (`ConcurrentTransaction`), and
            // the retry finds the newer epoch.
            let txn_version = i64::try_from(owner_epoch)
                .map_err(|_| permanent(format!("owner epoch {owner_epoch}")))?;
            let image = h.write_mode()? == WriteMode::Changelog;
            let (t, outcome) = evolve(
                h.table().clone(),
                delta,
                image,
                self.config.table.timestamp_ntz_as,
                self.props(owner_epoch, txn_version, None, None, None),
            )
            .await?;
            h.set_table(t);
            Ok(outcome)
        })
        .await
    }

    async fn commit(
        &self,
        cs: TableChangeSet,
        marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        cs.validate()?;
        if marker.committed_position != cs.position.end {
            return Err(permanent(format!(
                "the marker's position {} isn't the change set's end {}",
                marker.committed_position, cs.position.end
            )));
        }
        if marker.pipeline_id != self.config.pipeline_id {
            return Err(permanent(format!(
                "the marker is pipeline {:?}'s, this sink writes for {:?}",
                marker.pipeline_id, self.config.pipeline_id
            )));
        }
        self.attempts(&cs, &marker, true).await
    }

    async fn append(
        &self,
        log: TableChangeLog,
        marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        log.validate()?;
        if marker.committed_position != log.position.end {
            return Err(permanent(format!(
                "the marker's position {} isn't the log's end {}",
                marker.committed_position, log.position.end
            )));
        }
        if marker.snapshot != log.step {
            return Err(permanent(format!(
                "the marker's snapshot step {:?} isn't the log's {:?}",
                marker.snapshot, log.step
            )));
        }
        if marker.pin != log.pin() {
            return Err(permanent(format!(
                "the marker's pin {:?} isn't the log's {:?}",
                marker.pin,
                log.pin()
            )));
        }
        if marker.pipeline_id != self.config.pipeline_id {
            return Err(permanent(format!(
                "the marker is pipeline {:?}'s, this sink writes for {:?}",
                marker.pipeline_id, self.config.pipeline_id
            )));
        }
        self.append_attempts(&log, &marker, true).await
    }
}

/// Refuses a table made for the other write mode ([`crate::table::WRITE_MODE_KEY`]): its rows
/// mean something else, so neither path may write it.
fn made_for(h: &TableHandle, table: &TableRef, mode: WriteMode) -> Result<(), SinkError> {
    let held = h.write_mode()?;
    if held == mode {
        return Ok(());
    }
    Err(permanent(format!(
        "table {table} was created for write_mode {held:?}, and this pipeline writes {mode:?}: \
         a table keeps its write mode (use another sink.prefix, or drop the table)"
    )))
}

impl DeltaSink {
    /// Up to [`COMMIT_ATTEMPTS`] tries at a checked append, as [`Self::attempts`] for a commit.
    async fn append_attempts(
        &self,
        log: &TableChangeLog,
        marker: &CommitMarker,
        refresh: bool,
    ) -> Result<CommitOutcome, SinkError> {
        self.with_table(&log.table, async |h| {
            let mut lost = String::new();
            for attempt in 0..COMMIT_ATTEMPTS {
                if attempt > 0 {
                    self.count(|s| s.retries += 1);
                }
                match self.append_attempt(h, log, marker, refresh).await? {
                    Step::Done(outcome) => {
                        self.count(|s| match outcome {
                            CommitOutcome::Committed { .. } => s.commits += 1,
                            CommitOutcome::SkippedCovered => s.skipped += 1,
                            CommitOutcome::Fenced { .. } => s.fenced += 1,
                        });
                        return Ok(outcome);
                    }
                    Step::Retry(reason) => lost = reason,
                }
            }
            Err(SinkError::Transient {
                reason: format!("the append lost {COMMIT_ATTEMPTS} races in a row, last: {lost}"),
            })
        })
        .await
    }

    /// One try at an append, from the fence to the marker (Data-Flow, the changelog guard): the
    /// guard against the stored marker, then the events and the new marker in one commit. A log
    /// left empty that isn't a reposition is skipped; a reposition with no events left is a
    /// marker-only commit.
    async fn append_attempt(
        &self,
        h: &mut TableHandle,
        log: &TableChangeLog,
        marker: &CommitMarker,
        refresh: bool,
    ) -> Result<Step, SinkError> {
        if refresh && !h.refresh().await? {
            return Err(SinkError::NoTable {
                table: log.table.clone(),
            });
        }
        made_for(h, &log.table, WriteMode::Changelog)?;
        let pipeline = &self.config.pipeline_id;
        let epoch = h.fence_epoch(pipeline).await?;
        if let Some(current) = epoch.filter(|e| *e > marker.owner_epoch) {
            return Ok(Step::Done(CommitOutcome::Fenced {
                current_epoch: current,
            }));
        }
        let stored = match h.stored_marker(pipeline).await? {
            Lookup::Stored(s) => Some(s),
            Lookup::Never => None,
            // An append isn't idempotent: without the stored marker the guard can't tell what
            // the table already holds (D-M19b.4).
            Lookup::Unknown => {
                return Err(permanent(format!(
                    "table {}: no commit of pipeline {pipeline:?} that records its position is \
                     left in the table's log (cleaned up, or past {} commits), so an append \
                     could repeat events the table holds",
                    log.table,
                    crate::marker::MAX_WALK_BACK
                )));
            }
        };
        let log = match &stored {
            Some(s) => log.clone().after(&CommitMarker {
                owner_epoch: epoch.unwrap_or(marker.owner_epoch),
                committed_position: s.position.clone(),
                pipeline_id: pipeline.clone(),
                pin: s.pin.clone(),
                snapshot: s.snapshot.clone(),
            })?,
            None => log.clone(),
        };
        if log.events.is_empty() && !log.reposition {
            return Ok(Step::Done(CommitOutcome::SkippedCovered));
        }
        let recorded = h.identifier()?;
        if !recorded.is_empty() && recorded != log.identifier {
            return Err(permanent(format!(
                "the log is keyed by {:?}, the table by {:?}",
                log.identifier, recorded
            )));
        }
        let snapshot = h.table().snapshot().map_err(sink_error)?;
        let schema = snapshot.schema();
        check_log_columns(&log, schema.as_ref())?;
        let batches = event_batches(&log, schema.as_ref())?;
        // The union of the stored position and this log's end, or a reposition's own (DA-SRC-20).
        let position = match &stored {
            Some(s) if !log.reposition => s.position.union(&log.position.end)?,
            _ => log.position.end.clone(),
        };
        let pin = if log.reposition {
            None
        } else {
            marker.pin.clone()
        };
        // A snapshot log's own step, else the stored one carried on (DA-SINK-23): a commit
        // between a snapshot append and the save of its progress keeps the guard.
        let step = marker
            .snapshot
            .clone()
            .or_else(|| stored.as_ref().and_then(|s| s.snapshot.clone()));
        let txn_version = i64::try_from(marker.owner_epoch)
            .map_err(|_| permanent(format!("owner epoch {}", marker.owner_epoch)))?;
        let props = self.props(
            marker.owner_epoch,
            txn_version,
            Some(&position),
            pin.as_ref(),
            step.as_ref(),
        );
        let table = h.table().clone();
        let version = if batches.iter().any(|b| b.num_rows() > 0) {
            match table
                .write(batches)
                .with_save_mode(SaveMode::Append)
                .with_commit_properties(props)
                .await
            {
                Ok(t) => {
                    let v = t.version().expect("a written table is loaded");
                    h.set_table(t);
                    v
                }
                Err(e) => return race_or_fail(e),
            }
        } else {
            match marker_only(&table, props, &app_id(pipeline), txn_version).await {
                Ok(v) => v,
                Err(e) => return race_or_fail(e),
            }
        };
        h.remember(
            version,
            Stored {
                position,
                pin,
                snapshot: step,
            },
        );
        let files = h
            .table()
            .snapshot()
            .ok()
            .map(|s| s.log_data().num_files() as u64);
        Ok(Step::Done(CommitOutcome::Committed {
            version,
            cost: CommitCost {
                files_rewritten: 0,
                rows_copied: 0,
                files,
                waited: Duration::ZERO,
                rows_missing: 0,
            },
        }))
    }

    /// Up to [`COMMIT_ATTEMPTS`] tries at a checked commit. `refresh` as in [`Self::attempt`]:
    /// only a test leaves the table stale, to lose every race.
    async fn attempts(
        &self,
        cs: &TableChangeSet,
        marker: &CommitMarker,
        refresh: bool,
    ) -> Result<CommitOutcome, SinkError> {
        self.with_table(&cs.table, async |h| {
            let mut lost = String::new();
            let mut waited = Duration::ZERO;
            for attempt in 0..COMMIT_ATTEMPTS {
                if attempt > 0 {
                    self.count(|s| s.retries += 1);
                }
                match self.attempt(h, cs, marker, refresh, &mut waited).await? {
                    Step::Done(outcome) => {
                        self.count(|s| match outcome {
                            CommitOutcome::Committed { .. } => s.commits += 1,
                            CommitOutcome::SkippedCovered => s.skipped += 1,
                            CommitOutcome::Fenced { .. } => s.fenced += 1,
                        });
                        return Ok(outcome);
                    }
                    Step::Retry(reason) => lost = reason,
                }
            }
            Err(SinkError::Transient {
                reason: format!("the commit lost {COMMIT_ATTEMPTS} races in a row, last: {lost}"),
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use data_avalanche_core::position::Lsn;

    use super::*;
    use crate::test_support::{change_set, deletes, local, marker, orders, spec, upserts};
    use crate::{NtzAs, TableDefaults};
    use arrow_array::Array;
    use data_avalanche_core::{TableSchema, upsert_schema};

    fn sink(dir: &tempfile::TempDir) -> DeltaSink {
        DeltaSink::new(DeltaSinkConfig {
            pipeline_id: "p".into(),
            location: local(dir),
            table: TableDefaults::default(),
            merge_memory_limit: None,
            write_mode: WriteMode::Mirror,
        })
    }

    fn rows(end: u64, ids: &[i64]) -> TableChangeSet {
        let full = data_avalanche_core::upsert_schema(&orders());
        let rows: Vec<_> = ids.iter().map(|i| (*i, Some("x"))).collect();
        change_set(end, vec![upserts(&full, &rows, None)], vec![])
    }

    /// Commits through `attempt` on the sink's current handle without re-reading it first.
    async fn stale_attempt(s: &DeltaSink, cs: &TableChangeSet, epoch: u64) -> Step {
        let mut guard = s.lock(&cs.table).await.unwrap();
        let h = guard.as_mut().unwrap();
        s.attempt(h, cs, &marker(epoch, cs), false, &mut Duration::default())
            .await
            .unwrap()
    }

    /// DA-SRC-32: the sink lists every table under its root, escaped names too, and not the
    /// co-located state or a folder without a `_delta_log`; a table's state gives its key.
    #[tokio::test]
    async fn the_sink_lists_the_tables_it_holds() {
        use data_avalanche_core::{ColumnSchema, ColumnValueType as V, TableSchema};
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        assert!(s.held_tables().await.unwrap().is_empty(), "nothing yet");
        s.ensure_table(&spec(&orders())).await.unwrap();
        let odd = TableSchema::new(
            TableRef::new("a/b", "50%"),
            vec![ColumnSchema::new("k", V::Int64, "bigint").not_null()],
            vec!["k".into()],
        )
        .unwrap();
        s.ensure_table(&spec(&odd)).await.unwrap();
        std::fs::create_dir_all(dir.path().join(".pipeline-state/tables")).unwrap();
        std::fs::create_dir_all(dir.path().join("public/not_a_table")).unwrap();
        let mut held = s.held_tables().await.unwrap();
        held.sort();
        let mut want = vec![
            TableRef::new("public", "orders"),
            TableRef::new("a/b", "50%"),
        ];
        want.sort();
        assert_eq!(held, want);
        let state = s.table_state(&TableRef::new("a/b", "50%")).await.unwrap();
        assert_eq!(state.identifier, ["k"]);
    }

    #[tokio::test]
    async fn a_zombie_that_loses_the_race_is_fenced_on_the_retry() {
        let dir = tempfile::tempdir().unwrap();
        let (zombie, owner) = (sink(&dir), sink(&dir));
        zombie.ensure_table(&spec(&orders())).await.unwrap();
        let first = rows(10, &[1]);
        zombie
            .commit(first.clone(), marker(5, &first))
            .await
            .unwrap();
        // The zombie holds the table at epoch 5; the new owner commits at epoch 6.
        let theirs = rows(20, &[2]);
        owner
            .commit(theirs.clone(), marker(6, &theirs))
            .await
            .unwrap();
        // Without re-reading, the fence pre-check passes and delta-rs refuses the commit: the
        // same app id committed since the zombie's snapshot (probe P4, stale case).
        let late = rows(15, &[3]);
        match stale_attempt(&zombie, &late, 5).await {
            Step::Retry(reason) => assert!(reason.contains("Concurrent transaction"), "{reason}"),
            Step::Done(o) => panic!("{o:?}"),
        }
        // The retry re-reads the table and the pre-check fences it.
        let out = zombie.commit(late.clone(), marker(5, &late)).await.unwrap();
        assert_eq!(out, CommitOutcome::Fenced { current_epoch: 6 });
        assert_eq!(zombie.stats().fenced, 1);
    }

    fn add_note() -> SchemaDelta {
        SchemaDelta {
            table: orders().table().clone(),
            changes: vec![data_avalanche_core::SchemaChange::AddColumn(
                data_avalanche_core::ColumnSchema::new(
                    "note",
                    data_avalanche_core::ColumnValueType::Text,
                    "text",
                ),
            )],
        }
    }

    async fn columns(s: &DeltaSink) -> usize {
        let state = s.table_state(orders().table()).await.unwrap();
        state.schema.unwrap().fields().len()
    }

    #[tokio::test]
    async fn an_evolve_of_a_table_a_newer_owner_wrote_is_fenced() {
        let dir = tempfile::tempdir().unwrap();
        let (zombie, owner) = (sink(&dir), sink(&dir));
        zombie.ensure_table(&spec(&orders())).await.unwrap();
        let first = rows(10, &[1]);
        zombie
            .commit(first.clone(), marker(5, &first))
            .await
            .unwrap();
        let theirs = rows(20, &[2]);
        owner
            .commit(theirs.clone(), marker(6, &theirs))
            .await
            .unwrap();
        let before = columns(&zombie).await;
        let out = zombie.evolve(orders().table(), &add_note(), 5).await;
        assert_eq!(out.unwrap(), EvolveOutcome::Fenced { current_epoch: 6 });
        assert_eq!(columns(&zombie).await, before, "nothing added");
        // The ADD COLUMN carries the fence: a write of an older owner after it is fenced.
        let out = owner.evolve(orders().table(), &add_note(), 7).await;
        assert_eq!(out.unwrap(), EvolveOutcome::Applied);
        assert_eq!(columns(&owner).await, before + 1);
        let late = rows(30, &[3]);
        let out = owner.commit(late.clone(), marker(6, &late)).await;
        assert_eq!(out.unwrap(), CommitOutcome::Fenced { current_epoch: 7 });
    }

    #[tokio::test]
    async fn an_evolve_that_races_a_newer_owners_commit_fails_and_its_retry_is_fenced() {
        let dir = tempfile::tempdir().unwrap();
        let (zombie, owner) = (sink(&dir), sink(&dir));
        zombie.ensure_table(&spec(&orders())).await.unwrap();
        let first = rows(10, &[1]);
        zombie
            .commit(first.clone(), marker(5, &first))
            .await
            .unwrap();
        // The zombie read the table (and passed the fence) before the new owner's commit.
        let stale = {
            let mut guard = zombie.lock(orders().table()).await.unwrap();
            guard.as_mut().unwrap().table().clone()
        };
        let theirs = rows(20, &[2]);
        owner
            .commit(theirs.clone(), marker(6, &theirs))
            .await
            .unwrap();
        let props = zombie.props(5, 5, None, None, None);
        let err = evolve(stale, &add_note(), false, NtzAs::default(), props)
            .await
            .map(|(_, o)| o)
            .unwrap_err();
        assert!(err.is_transient(), "{err}");
        assert!(err.to_string().contains("Concurrent transaction"), "{err}");
        let out = zombie.evolve(orders().table(), &add_note(), 5).await;
        assert_eq!(out.unwrap(), EvolveOutcome::Fenced { current_epoch: 6 });
    }

    fn changelog_sink(dir: &tempfile::TempDir) -> DeltaSink {
        DeltaSink::new(DeltaSinkConfig {
            write_mode: WriteMode::Changelog,
            ..sink(dir).config
        })
    }

    /// An append of one insert of `id`, as the pipeline builds it, numbered from `seq` + 1.
    fn one_event(xid: u64, commit: u64, seq: u64, id: i64) -> data_avalanche_core::TableChangeLog {
        use crate::test_support::{Change, Changelog};
        let mut cl = Changelog::new(None).starting_at(seq);
        cl.txn(xid, commit, &[Change::Insert(id, Some("x"))]);
        cl.flush()
    }

    async fn event_ids(s: &DeltaSink) -> Vec<i64> {
        use arrow_array::cast::AsArray;
        let c = s.events(orders().table()).await.unwrap().unwrap();
        let mut ids = c
            .column_by_name("id")
            .unwrap()
            .as_primitive::<arrow_array::types::Int64Type>()
            .values()
            .to_vec();
        ids.sort();
        ids
    }

    /// DA-SINK-23: a snapshot log's append records its step. Its retry (an append that landed but
    /// whose reply was lost) is skipped as covered, a later stream append carries the step on, and
    /// the next chunk of the run lands.
    #[tokio::test]
    async fn a_snapshot_append_lands_once_and_its_step_is_carried_on() {
        use crate::test_support::log_marker;
        let dir = tempfile::tempdir().unwrap();
        let s = changelog_sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let step = |rows_before| SnapshotStep::Chunk {
            run: "r1".into(),
            rows_before,
            cursor: format!("{{\"after\":{rows_before}}}"),
        };
        let chunk = |id: i64, rows_before| {
            let mut l = one_event(1, 20, id as u64, id);
            l.snapshot = true;
            l.step = Some(step(rows_before));
            l
        };
        let first = chunk(1, 0);
        let m = log_marker(1, &first);
        let landed = s.append(first.clone(), m.clone()).await.unwrap();
        assert!(
            matches!(landed, CommitOutcome::Committed { .. }),
            "{landed:?}"
        );
        assert_eq!(
            s.append(first, m).await.unwrap(),
            CommitOutcome::SkippedCovered
        );
        let stream = one_event(2, 30, 10, 7);
        let m = log_marker(1, &stream);
        s.append(stream, m).await.unwrap();
        let held = s
            .table_state(orders().table())
            .await
            .unwrap()
            .marker
            .unwrap();
        assert_eq!(held.snapshot, Some(step(0)), "carried on");
        let next = chunk(2, 1);
        let m = log_marker(1, &next);
        s.append(next, m).await.unwrap();
        assert_eq!(event_ids(&s).await, [1, 2, 7]);
        let held = sink(&dir).table_state(orders().table()).await.unwrap();
        assert_eq!(held.marker.unwrap().snapshot, Some(step(1)), "read back");
    }

    /// A zombie append whose handle read the fence before the new owner's append: without a
    /// re-read the fence check passes, and delta-rs refuses the commit (the same app id
    /// committed since its snapshot). The retry sees the newer epoch; the events don't change.
    #[tokio::test]
    async fn a_zombie_append_that_loses_the_race_is_fenced() {
        use crate::test_support::log_marker;
        let dir = tempfile::tempdir().unwrap();
        let (zombie, owner) = (changelog_sink(&dir), changelog_sink(&dir));
        zombie.ensure_table(&spec(&orders())).await.unwrap();
        let first = one_event(1, 20, 0, 1);
        let m = log_marker(5, &first);
        zombie.append(first, m).await.unwrap();
        let theirs = one_event(2, 30, 1, 2);
        let m = log_marker(6, &theirs);
        owner.append(theirs, m).await.unwrap();
        let late = one_event(3, 40, 2, 3);
        let m = log_marker(5, &late);
        // Each stale try loses to the conflict check; none lands.
        let err = zombie.append_attempts(&late, &m, false).await.unwrap_err();
        assert!(err.is_transient(), "{err}");
        assert_eq!(
            event_ids(&zombie).await,
            [1, 2],
            "the zombie's event didn't land"
        );
        let out = zombie.append(late.clone(), m).await.unwrap();
        assert_eq!(out, CommitOutcome::Fenced { current_epoch: 6 });
        assert_eq!(event_ids(&zombie).await, [1, 2]);
    }

    /// An append whose handle is stale on every try (another writer of the pipeline committed
    /// first) loses every race: `Transient` after `COMMIT_ATTEMPTS`, none of its events written.
    #[tokio::test]
    async fn an_append_that_loses_every_race_is_transient() {
        use crate::test_support::log_marker;
        let dir = tempfile::tempdir().unwrap();
        let (s, other) = (changelog_sink(&dir), changelog_sink(&dir));
        s.ensure_table(&spec(&orders())).await.unwrap();
        let first = one_event(1, 20, 0, 1);
        let m = log_marker(1, &first);
        s.append(first, m).await.unwrap();
        let theirs = one_event(2, 30, 1, 2);
        let m = log_marker(1, &theirs);
        other.append(theirs, m).await.unwrap();
        let late = one_event(3, 40, 2, 3);
        let m = log_marker(1, &late);
        let err = s.append_attempts(&late, &m, false).await.unwrap_err();
        assert!(err.is_transient(), "{err}");
        assert!(err.to_string().contains("lost 3 races"), "{err}");
        assert_eq!(s.stats().retries, 2, "two retries after the first try");
        assert_eq!(event_ids(&s).await, [1, 2], "nothing landed");
    }

    /// A table keeps the write mode it was made for, an ADD COLUMN included: the refusal is
    /// `Permanent` and the table's schema is unchanged.
    #[tokio::test]
    async fn an_evolve_of_a_table_made_for_the_other_write_mode_is_refused() {
        for (made, evolving) in [
            (WriteMode::Mirror, WriteMode::Changelog),
            (WriteMode::Changelog, WriteMode::Mirror),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let with = |mode| {
                DeltaSink::new(DeltaSinkConfig {
                    write_mode: mode,
                    ..sink(&dir).config
                })
            };
            with(made).ensure_table(&spec(&orders())).await.unwrap();
            let s = with(evolving);
            let before = columns(&s).await;
            let err = s
                .evolve(orders().table(), &add_note(), 1)
                .await
                .unwrap_err();
            assert!(matches!(err, SinkError::Permanent { .. }), "{err}");
            assert!(
                err.to_string()
                    .contains(&format!("was created for write_mode {made:?}")),
                "{err}"
            );
            assert_eq!(columns(&s).await, before, "the schema is unchanged");
        }
    }

    /// A call that fails `Transient` drops the table's handle; the next call opens the table
    /// afresh and lands.
    #[tokio::test]
    async fn a_transient_failure_drops_the_handle() {
        let dir = tempfile::tempdir().unwrap();
        let (s, other) = (sink(&dir), sink(&dir));
        s.ensure_table(&spec(&orders())).await.unwrap();
        let first = rows(10, &[1]);
        s.commit(first.clone(), marker(1, &first)).await.unwrap();
        let theirs = rows(20, &[2]);
        other
            .commit(theirs.clone(), marker(1, &theirs))
            .await
            .unwrap();
        // Without re-reading, every attempt loses its race: `Transient`.
        let late = rows(30, &[3]);
        let err = s
            .attempts(&late, &marker(1, &late), false)
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err}");
        let slot = s.tables.lock().unwrap().get(&late.table).cloned().unwrap();
        assert!(slot.lock().await.is_none(), "the handle is dropped");
        let out = s.commit(late.clone(), marker(1, &late)).await.unwrap();
        assert!(matches!(out, CommitOutcome::Committed { .. }), "{out:?}");
    }

    /// A table created under another key refuses a set (the source's key, or its override,
    /// changed since): merging on the set's key would duplicate rows. Nothing is written.
    #[tokio::test]
    async fn a_set_keyed_otherwise_than_the_table_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let mut cs = rows(10, &[1]);
        cs.identifier = vec!["id".into(), "doc".into()];
        let err = s.commit(cs.clone(), marker(1, &cs)).await.unwrap_err();
        assert!(matches!(err, SinkError::Permanent { .. }), "{err}");
        assert!(err.to_string().contains("keyed by"), "{err}");
        let state = s.table_state(&cs.table).await.unwrap();
        assert_eq!(state.marker, None, "nothing committed");
    }

    /// A MERGE over `merge_memory_limit` is refused `Permanent`, naming the key: retrying the same
    /// set would fail the same way forever. Nothing is written.
    #[tokio::test]
    async fn a_merge_over_the_memory_limit_is_permanent() {
        let dir = tempfile::tempdir().unwrap();
        let s = DeltaSink::new(DeltaSinkConfig {
            merge_memory_limit: Some(64 << 10),
            write_mode: WriteMode::Mirror,
            ..sink(&dir).config
        });
        s.ensure_table(&spec(&orders())).await.unwrap();
        let seed = rows(10, &(0..20_000).collect::<Vec<_>>());
        let ok = sink(&dir);
        ok.commit(seed.clone(), marker(1, &seed)).await.unwrap();
        let again = rows(20, &(0..20_000).collect::<Vec<_>>());
        let err = s
            .commit(again.clone(), marker(1, &again))
            .await
            .unwrap_err();
        assert!(matches!(err, SinkError::Permanent { .. }), "{err}");
        assert!(err.to_string().contains("merge_memory_limit"), "{err}");
        let state = s.table_state(&again.table).await.unwrap();
        assert_eq!(
            state.marker.unwrap().committed_position,
            SourcePosition::Pg(Lsn(10))
        );
    }

    #[tokio::test]
    async fn a_race_with_a_foreign_optimize_is_retried_and_lands() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        for (end, id) in [(10, 1), (20, 2)] {
            let cs = rows(end, &[id]);
            s.commit(cs.clone(), marker(1, &cs)).await.unwrap();
        }
        // Someone compacts the table behind the sink's back.
        let url = local(&dir).table_url(orders().table()).unwrap();
        let t = deltalake::open_table(url).await.unwrap();
        t.optimize().await.unwrap();
        let update = rows(30, &[1]);
        match stale_attempt(&s, &update, 1).await {
            Step::Retry(reason) => assert!(reason.contains("commit"), "{reason}"),
            Step::Done(o) => panic!("{o:?}"),
        }
        let out = s.commit(update.clone(), marker(1, &update)).await.unwrap();
        assert!(matches!(out, CommitOutcome::Committed { .. }), "{out:?}");
        let state = s.table_state(&update.table).await.unwrap();
        assert_eq!(
            state.marker.unwrap().committed_position,
            SourcePosition::Pg(Lsn(30))
        );
    }

    #[test]
    fn only_lost_races_are_retried() {
        use CommitConflictError as C;
        let conflict = |c| DeltaTableError::Transaction {
            source: TransactionError::CommitConflict(c),
        };
        assert!(matches!(
            race_or_fail(conflict(C::ConcurrentTransaction)),
            Ok(Step::Retry(_))
        ));
        assert!(matches!(
            race_or_fail(DeltaTableError::VersionAlreadyExists(3)),
            Ok(Step::Retry(_))
        ));
        let predicate = conflict(C::Predicate {
            source: "a bad predicate".into(),
        });
        assert!(matches!(
            race_or_fail(predicate),
            Err(SinkError::Permanent { .. })
        ));
    }

    /// A set without the lineage columns fails the same way on every replay: `Permanent`, and no
    /// version is written.
    #[tokio::test]
    async fn a_set_without_the_lineage_columns_is_permanent() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let fields: Vec<_> = data_avalanche_core::upsert_schema(&orders())
            .fields()
            .iter()
            .filter(|f| !f.name().starts_with('_'))
            .cloned()
            .collect();
        let narrow = Arc::new(arrow_schema::Schema::new(fields));
        let mut cs = change_set(10, vec![upserts(&narrow, &[(1, Some("a"))], None)], vec![]);
        cs.schema = narrow;
        let err = s.commit(cs.clone(), marker(1, &cs)).await.unwrap_err();
        assert!(matches!(err, SinkError::Permanent { .. }), "{err}");
        let state = s.table_state(&cs.table).await.unwrap();
        assert_eq!(state.marker, None, "nothing committed");
    }

    /// Seeds rows 1 and 2, then compacts the table behind the sink's back: a commit on the sink's
    /// stale handle loses the race.
    async fn seeded_then_optimized(dir: &tempfile::TempDir) -> DeltaSink {
        let s = sink(dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        for (end, id) in [(10, 1), (20, 2)] {
            let cs = rows(end, &[id]);
            s.commit(cs.clone(), marker(1, &cs)).await.unwrap();
        }
        let url = local(dir).table_url(orders().table()).unwrap();
        let t = deltalake::open_table(url).await.unwrap();
        t.optimize().await.unwrap();
        s
    }

    async fn ids(s: &DeltaSink) -> Vec<i64> {
        use arrow_array::cast::AsArray;
        let c = s.content(orders().table()).await.unwrap().unwrap();
        c.column(0)
            .as_primitive::<arrow_array::types::Int64Type>()
            .values()
            .to_vec()
    }

    /// DA-SINK-24: a commit file the walk-back can't read for a moment (a network blip, a 503) is
    /// a storage error, retried, not a reason to halt the table.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_walk_back_that_cant_read_a_commit_file_is_transient() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        // The own commits at versions 1 and 2, a foreign OPTIMIZE at 3, a checkpoint at 3: a
        // fresh open loads from the checkpoint, and the walk-back reads 3 (foreign), then 2.
        seeded_then_optimized(&dir).await;
        let url = local(&dir).table_url(orders().table()).unwrap();
        let t = deltalake::open_table(url).await.unwrap();
        assert_eq!(t.version(), Some(3));
        deltalake::checkpoints::create_checkpoint(&t, None)
            .await
            .unwrap();
        let commit = dir
            .path()
            .join("public/orders/_delta_log/00000000000000000002.json");
        let mode = |m| std::fs::set_permissions(&commit, std::fs::Permissions::from_mode(m));
        mode(0o000).unwrap();
        if std::fs::read(&commit).is_ok() {
            mode(0o644).unwrap();
            eprintln!("skipped: the file stays readable (running as root)");
            return;
        }
        let fresh = sink(&dir);
        let err = fresh.table_state(orders().table()).await.unwrap_err();
        assert!(err.is_transient(), "table_state: {err:?}");
        let cs = rows(30, &[3]);
        let err = fresh.commit(cs.clone(), marker(1, &cs)).await.unwrap_err();
        assert!(err.is_transient(), "commit: {err:?}");
        mode(0o644).unwrap();
        fresh.commit(cs.clone(), marker(1, &cs)).await.unwrap();
        let mut held = ids(&fresh).await;
        held.sort();
        assert_eq!(held, [1, 2, 3]);
        // Versions 1-2 own, 3 the OPTIMIZE, 4 the retried commit: the failed attempts wrote nothing.
        let url = local(&dir).table_url(orders().table()).unwrap();
        let t = deltalake::open_table(url).await.unwrap();
        assert_eq!(t.version(), Some(4));
    }

    /// DA-SINK-24's other half: an own commit whose position doesn't parse is the table's fault,
    /// not the storage's: the walk-back refuses it for good.
    #[tokio::test]
    async fn a_walk_back_over_a_corrupt_marker_is_permanent() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let cs = rows(10, &[1]);
        s.commit(cs.clone(), marker(1, &cs)).await.unwrap();
        let commit = dir
            .path()
            .join("public/orders/_delta_log/00000000000000000001.json");
        let text = std::fs::read_to_string(&commit).unwrap();
        assert!(text.contains(r#""data-avalanche.committed_position":"pg:0/A""#));
        std::fs::write(&commit, text.replace(r#""pg:0/A""#, r#""pg:nonsense""#)).unwrap();
        let err = sink(&dir).table_state(orders().table()).await.unwrap_err();
        assert!(
            matches!(&err, SinkError::Permanent { reason } if reason.contains("the committed position")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn three_lost_races_in_a_row_are_transient() {
        let dir = tempfile::tempdir().unwrap();
        let s = seeded_then_optimized(&dir).await;
        let update = rows(30, &[1, 3]);
        let err = s
            .attempts(&update, &marker(1, &update), false)
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err}");
        assert!(err.to_string().contains("lost 3 races"), "{err}");
        assert_eq!(s.stats().retries, 2, "two retries after the first try");
        assert_eq!(ids(&s).await, [1, 2], "nothing landed");
    }

    /// A truncate set loses a race to another writer of the pipeline (same epoch: its `txn`
    /// conflicts with the DELETE), retries on the re-read table and ends with only its rows.
    #[tokio::test]
    async fn a_truncate_that_loses_a_race_is_retried_and_lands() {
        let dir = tempfile::tempdir().unwrap();
        let (s, other) = (sink(&dir), sink(&dir));
        s.ensure_table(&spec(&orders())).await.unwrap();
        let seed = rows(10, &[1, 2]);
        s.commit(seed.clone(), marker(1, &seed)).await.unwrap();
        let theirs = rows(20, &[5]);
        other
            .commit(theirs.clone(), marker(1, &theirs))
            .await
            .unwrap();
        let mut t = rows(30, &[3]);
        t.truncate = true;
        match stale_attempt(&s, &t, 1).await {
            Step::Retry(reason) => assert!(reason.contains("Concurrent transaction"), "{reason}"),
            Step::Done(o) => panic!("{o:?}"),
        }
        assert_eq!(ids(&s).await, [1, 2, 5], "the lost DELETE didn't land");
        let out = s.commit(t.clone(), marker(1, &t)).await.unwrap();
        assert!(matches!(out, CommitOutcome::Committed { .. }), "{out:?}");
        assert_eq!(ids(&s).await, [3]);
        let state = s.table_state(&t.table).await.unwrap();
        assert_eq!(
            state.marker.unwrap().committed_position,
            SourcePosition::Pg(Lsn(30))
        );
        assert_eq!(
            s.commit(t.clone(), marker(1, &t)).await.unwrap(),
            CommitOutcome::SkippedCovered
        );
    }

    /// A foreign OPTIMIZE lands between the read and the truncate's DELETE. deltalake-core 1.0
    /// saw no conflict (a predicate-less DELETE declared no read, and the compaction's removes are
    /// `data_change=false`), so our own check caught it; 1.1 raises `ConcurrentDeleteDelete`. Either
    /// way the stale attempt must retry, not land a table that still holds rows.
    #[tokio::test]
    async fn a_truncate_that_a_foreign_optimize_outran_is_retried() {
        let dir = tempfile::tempdir().unwrap();
        let s = seeded_then_optimized(&dir).await;
        let mut t = rows(30, &[3]);
        t.truncate = true;
        match stale_attempt(&s, &t, 1).await {
            Step::Retry(reason) => assert!(
                reason.contains("didn't count as a conflict")
                    || reason.contains("concurrent transaction deleted"),
                "{reason}"
            ),
            Step::Done(o) => panic!("{o:?}, rows {:?}", ids(&s).await),
        }
        let out = s.commit(t.clone(), marker(1, &t)).await.unwrap();
        assert!(matches!(out, CommitOutcome::Committed { .. }), "{out:?}");
        assert_eq!(ids(&s).await, [3]);
        let state = s.table_state(&t.table).await.unwrap();
        assert_eq!(
            state.marker.unwrap().committed_position,
            SourcePosition::Pg(Lsn(30))
        );
        assert_eq!(
            s.commit(t.clone(), marker(1, &t)).await.unwrap(),
            CommitOutcome::SkippedCovered
        );
    }

    /// A truncate of an empty table writes no DELETE, and no retry: the MERGE is the one commit.
    #[tokio::test]
    async fn a_truncate_of_an_empty_table_costs_no_extra_commit() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let mut t = rows(10, &[1]);
        t.truncate = true;
        assert_eq!(
            s.commit(t.clone(), marker(1, &t)).await.unwrap(),
            CommitOutcome::Committed {
                version: 1,
                cost: CommitCost {
                    files_rewritten: 0,
                    rows_copied: 0,
                    files: Some(1),
                    waited: Duration::ZERO,
                    rows_missing: 0,
                }
            }
        );
        assert_eq!(s.stats().retries, 0);
        assert_eq!(ids(&s).await, [1]);
    }

    /// The table's page: a MERGE that rewrites a file says so, and the table's facts follow its
    /// commits; an absent table has none.
    #[tokio::test]
    async fn a_commit_reports_its_cost_and_the_facts_follow() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        assert_eq!(s.facts(orders().table()).await.unwrap(), None);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let empty = s.facts(orders().table()).await.unwrap().expect("a table");
        assert_eq!(
            (empty.files, empty.bytes, empty.rows),
            (Some(0), Some(0), Some(0))
        );
        let seed = rows(10, &[1, 2]);
        let CommitOutcome::Committed { cost, .. } =
            s.commit(seed.clone(), marker(1, &seed)).await.unwrap()
        else {
            panic!("committed")
        };
        assert_eq!(
            cost,
            CommitCost {
                files_rewritten: 0,
                rows_copied: 0,
                files: Some(1),
                waited: Duration::ZERO,
                rows_missing: 0,
            }
        );
        let update = rows(20, &[1]);
        let CommitOutcome::Committed { version, cost } =
            s.commit(update.clone(), marker(1, &update)).await.unwrap()
        else {
            panic!("committed")
        };
        assert_eq!(
            (cost.files_rewritten, cost.rows_copied),
            (1, 1),
            "the MERGE rewrote the seed's file, row 2 copied unchanged"
        );
        let facts = s.facts(orders().table()).await.unwrap().expect("a table");
        let url = local(&dir).table_url(orders().table()).unwrap();
        assert_eq!(facts.location, Some(url.to_string()));
        assert_eq!(facts.version, version);
        assert_eq!(facts.files, cost.files);
        assert_eq!(facts.rows, Some(2));
        assert!(facts.bytes.is_some_and(|b| b > 0), "{facts:?}");
    }

    /// DA-SNAP-15: a job's truncate, a snapshot set with no rows, empties the table with its
    /// DELETE alone, fenced, and isn't skipped though the marker covers its position; the marker
    /// stays.
    #[tokio::test]
    async fn a_job_s_truncate_empties_the_table_and_keeps_the_marker() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let seed = rows(20, &[1, 2]);
        s.commit(seed.clone(), marker(1, &seed)).await.unwrap();
        let mut t = change_set(10, vec![], vec![]);
        t.truncate = true;
        t.snapshot = true;
        t.validate().unwrap();
        assert!(matches!(
            s.commit(t.clone(), marker(1, &t)).await.unwrap(),
            CommitOutcome::Committed { .. }
        ));
        assert!(ids(&s).await.is_empty());
        let state = s.table_state(orders().table()).await.unwrap();
        assert_eq!(
            state.marker.map(|m| m.committed_position),
            Some(seed.position.end.clone())
        );
    }

    /// Q-M5-19: a key outside the Delta range halts the set before its truncate's DELETE, so the
    /// table isn't left cleared.
    #[tokio::test]
    async fn a_truncate_set_with_a_key_outside_the_delta_range_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        // A table keyed by `at`, which is `id` milliseconds.
        let mut keyed = spec(&orders());
        keyed.identifier = vec!["at".into()];
        s.ensure_table(&keyed).await.unwrap();
        let mut seed = rows(10, &[1]);
        seed.identifier = vec!["at".into()];
        let CommitOutcome::Committed { version, .. } =
            s.commit(seed.clone(), marker(1, &seed)).await.unwrap()
        else {
            panic!("committed")
        };
        // Past 9999-12-31, and the set's key.
        let mut t = rows(20, &[300_000_000_000_000]);
        t.truncate = true;
        t.identifier = vec!["at".into()];
        let err = s.commit(t.clone(), marker(1, &t)).await.unwrap_err();
        assert!(matches!(err, SinkError::Permanent { .. }), "{err}");
        assert!(
            err.to_string().contains("identifier column \"at\""),
            "{err}"
        );
        let url = local(&dir).table_url(orders().table()).unwrap();
        let table = deltalake::open_table(url).await.unwrap();
        assert_eq!(table.version(), Some(version), "no commit");
        assert_eq!(ids(&s).await, [1]);
    }

    /// D-M4.8: the truncate's DELETE carries the fence but no position, so a crash before its
    /// MERGE replays both (the scenario `a_crash_after_the_truncate_delete_replays_both`).
    #[tokio::test]
    async fn the_truncate_delete_is_fenced_but_not_positioned() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let seed = rows(10, &[1]);
        s.commit(seed.clone(), marker(1, &seed)).await.unwrap();
        let mut t = rows(20, &[2]);
        t.truncate = true;
        let CommitOutcome::Committed { version, .. } =
            s.commit(t.clone(), marker(1, &t)).await.unwrap()
        else {
            panic!("committed")
        };
        let url = local(&dir).table_url(orders().table()).unwrap();
        let table = deltalake::open_table(url).await.unwrap();
        let delete = table
            .log_store()
            .read_commit_entry(version - 1)
            .await
            .unwrap()
            .unwrap();
        let text = String::from_utf8(delete.to_vec()).unwrap();
        assert!(text.contains(r#""operation":"DELETE""#), "{text}");
        assert!(text.contains(&app_id("p")), "fenced: {text}");
        assert_eq!(crate::marker::own_marker(&delete, "p").unwrap(), None);
    }

    #[tokio::test]
    async fn a_marker_of_another_pipeline_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let cs = rows(10, &[1]);
        let mut m = marker(1, &cs);
        m.pipeline_id = "other".into();
        let err = s.commit(cs, m).await.unwrap_err();
        assert!(err.to_string().contains("\"other\""), "{err}");
    }

    /// A commit reports the rows it inserted without a value the source left out: a moved
    /// row, and a masked update of a row the table doesn't hold. A masked update of a row it holds
    /// isn't one, nor is a whole row's insert.
    #[tokio::test]
    async fn a_commit_counts_the_rows_it_left_without_a_value() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        s.ensure_table(&spec(&orders())).await.unwrap();
        let full = upsert_schema(&orders());
        let commit =
            async |end: u64, rows: &[crate::test_support::Row], mask: &[bool], moved: usize| {
                let mut cs = change_set(end, vec![upserts(&full, rows, Some(mask))], vec![]);
                cs.moved_unchanged = moved;
                match s.commit(cs.clone(), marker(1, &cs)).await.unwrap() {
                    CommitOutcome::Committed { cost, .. } => cost.rows_missing,
                    other => panic!("{other:?}"),
                }
            };
        assert_eq!(
            commit(10, &[(1, Some("a")), (2, Some("b"))], &[false, false], 0).await,
            0
        );
        assert_eq!(
            commit(20, &[(1, None), (3, Some("c"))], &[true, false], 0).await,
            0
        );
        assert_eq!(
            commit(30, &[(4, None), (5, None)], &[true, true], 0).await,
            2
        );
        // A moved row beside a whole update of a stored one: the MERGE's one insert is its.
        assert_eq!(
            commit(40, &[(6, None), (1, Some("d"))], &[true, false], 1).await,
            1
        );
        // Replayed, the moved row is there.
        assert_eq!(
            commit(50, &[(6, None), (1, Some("d"))], &[true, false], 1).await,
            0
        );
    }

    /// DA-FLOW-12: a row moved onto a key the same change set's buffer deleted arrives with
    /// NULL, unmasked: the table holds NULL, not the deleted row's value, and the commit counts
    /// it. The column is NOT NULL at the source and nullable in the table, as every column
    /// outside the identifier is.
    #[tokio::test]
    async fn a_row_moved_onto_a_deleted_key_is_null_and_counted() {
        let dir = tempfile::tempdir().unwrap();
        let s = sink(&dir);
        let mut columns = orders().columns().to_vec();
        columns[1] = columns[1].clone().not_null();
        let schema =
            TableSchema::new(orders().table().clone(), columns, vec!["id".into()]).unwrap();
        s.ensure_table(&spec(&schema)).await.unwrap();
        let full = upsert_schema(&schema);
        let first = change_set(
            10,
            vec![upserts(
                &full,
                &[(1, Some("a")), (2, Some("b"))],
                Some(&[false, false]),
            )],
            vec![],
        );
        s.commit(first.clone(), marker(1, &first)).await.unwrap();
        let mut moved = change_set(
            20,
            vec![upserts(&full, &[(1, None)], Some(&[false]))],
            vec![deletes(&[2])],
        );
        moved.nulled_unchanged = 1;
        match s.commit(moved.clone(), marker(1, &moved)).await.unwrap() {
            CommitOutcome::Committed { cost, .. } => assert_eq!(cost.rows_missing, 1),
            other => panic!("{other:?}"),
        }
        let content = s.content(orders().table()).await.unwrap().unwrap();
        assert_eq!(content.num_rows(), 1);
        assert!(
            content.column_by_name("doc").unwrap().is_null(0),
            "{content:?}"
        );
    }
}
