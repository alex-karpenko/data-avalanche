//! The pipeline worker (Data-Flow Phases 0–5): Phase 0 once, then stream sessions until a drain,
//! a finished dump or an error. Between sessions it decides what a source failure means: a
//! transient one reopens the stream after a backoff, a busy slot's stale reader is ended and the
//! slot retried for a bounded time, and a lost position is replaced and every table snapshotted
//! again.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use data_avalanche_config::{Pipeline, SnapshotMode};
use data_avalanche_core::{
    ChangeSetError, Checkpoint, ColumnSchema, CommitMarker, CommitOutcome, HaltReason,
    HaltedTables, LogTxn, PositionRange, SchemaHint, Sink, SinkError, SinkKind, SnapshotRead,
    SnapshotReason, SnapshotStep, SourceConnector, SourceError, SourcePosition, SourceSeq,
    StartPlan, TableChangeLog, TableChangeSet, TableChanges, TableRef, TableSchema, TableSpec,
    WriteMode,
};
use data_avalanche_state::{
    IfCancelled, PipelineDocs, SnapshotStatus, StateError, TableHalt, TableSnapshotDoc,
};
use data_avalanche_storage::StoreError;
use jiff::Timestamp;
use tokio::sync::watch;

use crate::batch;
use crate::decide::{
    Decision, Facts, KEYLESS_HALT_CLEARED, KEYLESS_NOT_COPIED, Plan, decide, is_gap,
};
use crate::jobs::{Jobs, Taken};
use crate::schema_change::{Planned, missing_columns, soft_dropped};
use crate::session::{Core, End, Session};
use crate::settings::Settings;
use crate::status::{Retries, Retrying, Streak};
use crate::{
    Command, CommitGuard, Control, Exit, HookAction, HookPoint, Hooks, NoHooks, NoObserver,
    NoTimeline, Observer, Phase, RowsRead, Timeline, Tuning, Unguarded, WorkerError, WorkerStatus,
};

/// What a worker runs against.
#[derive(Clone)]
pub struct WorkerDeps {
    pub source: Arc<dyn SourceConnector>,
    pub sink: Arc<dyn Sink>,
    /// The pipeline's state documents.
    pub docs: PipelineDocs,
    /// The lease epoch every commit carries (Clustering §19).
    pub owner_epoch: u64,
    pub guard: Arc<dyn CommitGuard>,
    pub hooks: Arc<dyn Hooks>,
    /// Hears the flushes, the commits and the chunk reads (the owner's metrics).
    pub observer: Arc<dyn Observer>,
    /// Whether this lease term already ended the stream position's other reader (DA-SRC-28):
    /// every worker run of the term shares it.
    pub reader_ended: Arc<AtomicBool>,
    /// Where a start records the gaps it warns of (`table.gap`, Data-Flow Phase 0 step 2 §).
    pub timeline: Arc<dyn Timeline>,
}

impl std::fmt::Debug for WorkerDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerDeps")
            .field("owner_epoch", &self.owner_epoch)
            .finish_non_exhaustive()
    }
}

impl WorkerDeps {
    /// A worker no lease guards, with no test hooks.
    pub fn new(source: Arc<dyn SourceConnector>, sink: Arc<dyn Sink>, docs: PipelineDocs) -> Self {
        Self {
            source,
            sink,
            docs,
            owner_epoch: 1,
            guard: Arc::new(Unguarded),
            hooks: Arc::new(NoHooks),
            observer: Arc::new(NoObserver),
            reader_ended: Arc::new(AtomicBool::new(false)),
            timeline: Arc::new(NoTimeline),
        }
    }
}

/// The owner's side of a running worker.
#[derive(Debug, Clone)]
pub struct WorkerHandle {
    pub control: Control,
    pub status: watch::Receiver<WorkerStatus>,
}

/// One pipeline's worker.
pub struct PipelineWorker {
    core: Core,
    /// [`WorkerDeps::reader_ended`].
    reader_ended: Arc<AtomicBool>,
}

impl std::fmt::Debug for PipelineWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineWorker")
            .field("pipeline", &self.core.settings.pipeline_id)
            .finish_non_exhaustive()
    }
}

impl PipelineWorker {
    pub fn new(pipeline: &Pipeline, deps: WorkerDeps, tuning: Tuning) -> (Self, WorkerHandle) {
        let (control, commands) = crate::control::control();
        let (status_tx, status) = watch::channel(WorkerStatus::default());
        // Every state write of this run ends with the lease, as its commits do (DA-CLUS-16).
        let guard = Arc::clone(&deps.guard);
        let docs = deps.docs.fenced(move || guard.may_commit());
        let core = Core {
            settings: Settings::new(pipeline),
            source: deps.source,
            sink: deps.sink,
            docs,
            owner_epoch: deps.owner_epoch,
            guard: deps.guard,
            hooks: deps.hooks,
            observer: deps.observer,
            timeline: deps.timeline,
            tuning,
            control: commands,
            status: status_tx,
            tracked: BTreeSet::new(),
            known: BTreeSet::new(),
            copies: BTreeMap::new(),
            dump_only: false,
            snapshot_started: BTreeMap::new(),
            drifted: BTreeSet::new(),
            rescan_failing: Streak::default(),
            held_failing: Streak::default(),
            requery_failing: BTreeMap::new(),
            gone_failing: Streak::default(),
            wal_lag_failing: Streak::default(),
            writers_waited: BTreeSet::new(),
            read_failing: BTreeMap::new(),
            server: None,
            pause: false,
            rows_read: RowsRead::default(),
        };
        let reader_ended = deps.reader_ended;
        (
            Self { core, reader_ended },
            WorkerHandle { control, status },
        )
    }

    /// Runs the pipeline until a [`Command::Drain`] (or the handle drops), until every `dump_*`
    /// table is done, or until an error stops it.
    ///
    /// # Errors
    /// [`WorkerError`]: the pipeline is refused, a permanent source or sink failure, a newer owner,
    /// a lost lease.
    pub async fn run(self) -> Result<Exit, WorkerError> {
        match self.stream().await {
            // Asked to drain while a call was being retried: nothing of it is in the state.
            Err(WorkerError::Stopped) => Ok(Exit::Drained),
            r => r,
        }
    }

    async fn stream(mut self) -> Result<Exit, WorkerError> {
        let core = &mut self.core;
        start(core, None).await?;
        let mut attempt = 0;
        let mut contended_since: Option<Instant> = None;
        loop {
            // A drain an earlier session read still stands: a new one would never hear it.
            if core.control.draining() {
                return Ok(Exit::Drained);
            }
            let opened = Instant::now();
            let failed = match Session::open(core).await {
                Ok(Ok(session)) => match session.run().await {
                    Ok(End::Exit(exit)) => return Ok(exit),
                    Ok(End::Source(e)) => e,
                    Ok(End::Added(tables)) => {
                        let names: Vec<String> = tables.iter().map(ToString::to_string).collect();
                        tracing::info!(pipeline = %core.settings.pipeline_id, "the source has new tables ({}): the start runs again to take them", names.join(", "));
                        contended_since = None;
                        attempt = 0;
                        if take_added_retried(core).await? {
                            return Ok(Exit::Drained);
                        }
                        // Named, but not resolved: it went away, or a reload excluded it. If the
                        // next heartbeat's look names it still, the start runs again.
                        for table in tables.iter().filter(|t| !core.known.contains(t)) {
                            tracing::warn!(pipeline = %core.settings.pipeline_id, "the source named {table} as new, but the start doesn't resolve it (gone since, or no longer selected): the next heartbeat's look decides again");
                        }
                        continue;
                    }
                    Err(e) if transient_state(&e) => SourceError::Transient(e.to_string()),
                    Err(e) => return Err(e),
                },
                Ok(Err(e)) => e,
                Err(e) if transient_state(&e) => SourceError::Transient(e.to_string()),
                Err(e) => return Err(e),
            };
            if opened.elapsed() >= core.tuning.source_backoff.max {
                attempt = 0;
            }
            // A reconnect is counted once it is decided, in one update with its reason: an
            // observer that sees the count sees why. The new session has read nothing and holds
            // nothing pending: the frontier and the pending start are cleared in that update, so
            // the owner never reads the old session's frontier under the new count (DA-OBS-8).
            match failed {
                SourceError::Transient(error) => {
                    contended_since = None;
                    core.update(|st| {
                        st.reconnect();
                        st.phase = Phase::Reconnecting { error };
                    });
                }
                SourceError::Contended(detail) => {
                    let first = contended_since.is_none();
                    let since = *contended_since.get_or_insert_with(Instant::now);
                    let waited = since.elapsed();
                    if waited >= core.tuning.contended_window {
                        return Err(WorkerError::Contended { waited, detail });
                    }
                    // DA-SRC-28: under the lease, the other reader is a stale session. It is
                    // ended on the first busy attempt of a spell, and the stream retried from the
                    // first backoff step. At most once a lease term: two holders that each
                    // believe they hold the lease can't keep ending each other's stream; a later
                    // spell, in this run or a rerun under the same lease, waits and gives up with
                    // `Contended` after the window.
                    let ended = &self.reader_ended;
                    if first && !ended.load(Ordering::SeqCst) && core.may_write().is_ok() {
                        let warning = match core.source.end_other_reader().await {
                            Ok(true) => {
                                ended.store(true, Ordering::SeqCst);
                                attempt = 0;
                                Some(format!(
                                    "ended the stream position's other reader, a session the lease outlived ({detail})"
                                ))
                            }
                            Ok(false) => None,
                            Err(e) => Some(format!(
                                "couldn't end the stream position's other reader ({e}): retrying until it lets go"
                            )),
                        };
                        if let Some(warning) = warning {
                            core.update(|st| st.warn(warning));
                        }
                    }
                    let error = SourceError::Contended(detail).to_string();
                    core.update(|st| {
                        st.reconnect();
                        st.phase = Phase::Reconnecting { error };
                    });
                }
                SourceError::PositionUnreachable { position, detail } => {
                    contended_since = None;
                    let warning = format!(
                        "the source lost the stream position {position} ({detail}): the stream restarts at a new position and the tables are snapshotted again"
                    );
                    core.update(WorkerStatus::reconnect);
                    // The checkpoint whose position was lost, with the server the session read:
                    // on another server the source refuses to replace it (DA-SRC-20), and the
                    // halt or the rerun of Phase 0 its refusal asks ends the worker below.
                    let Some(stored) = core.settings.checkpoint.load(&core.docs).await? else {
                        return Err(crate::AccumulatorError::Protocol {
                            detail: "the stream lost a position the pipeline has no checkpoint for"
                                .into(),
                        }
                        .into());
                    };
                    let lost = Checkpoint {
                        server: core.server.clone().or(stored.checkpoint.server),
                        ..stored.checkpoint
                    };
                    let from = write_retry(
                        &core.retries(),
                        || core.may_write(),
                        || core.source.reset_position(&lost),
                    )
                    .await?;
                    // Warned only once the reset holds: a refusal on another server halts or
                    // reruns Phase 0 instead, and says so itself.
                    core.update(|st| st.warn(warning));
                    start(core, Some(from)).await?;
                    attempt = 0;
                    continue;
                }
                e => return Err(WorkerError::Source(e)),
            }
            let delay = core.tuning.source_backoff.delay(attempt);
            attempt = attempt.saturating_add(1);
            if drained_while(core, delay).await {
                return Ok(Exit::Drained);
            }
        }
    }
}

/// A storage failure worth another session: the write or read may succeed next time.
fn transient_state(e: &WorkerError) -> bool {
    matches!(
        e,
        WorkerError::State(StateError::Store(
            StoreError::Transient { .. } | StoreError::Contention { .. }
        ))
    )
}

/// Waits `delay` between sessions; true when a drain arrives or stands meanwhile (nothing is
/// buffered). The session that ended may have read the drain, which `recv` gives only once.
async fn drained_while(core: &mut Core, delay: std::time::Duration) -> bool {
    let sleep = tokio::time::sleep(delay);
    let stop = core.control.stopping().asked();
    tokio::pin!(sleep, stop);
    loop {
        tokio::select! {
            () = &mut stop => return true,
            () = &mut sleep => return false,
            cmd = core.control.recv() => match cmd {
                Some(Command::Flush) => {}
                // The next session parks (or reads) as it opens, with the reload's settings.
                Some(Command::Pause) => core.pause = true,
                Some(Command::Resume) => core.pause = false,
                Some(Command::Reconfigure(p)) => core.reconfigure(&p),
                Some(Command::Drain) | None => return true,
            },
        }
    }
}

/// A source call, retried while it fails transiently, until a drain is asked
/// ([`WorkerError::Stopped`]).
async fn retry<T, F, Fut>(tries: &Retries, call: F) -> Result<T, WorkerError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, SourceError>>,
{
    write_retry(tries, || Ok(()), call).await
}

/// A source write, retried while it fails transiently: `may_write` (`Core::may_write`) is asked
/// before every try, as the writer asks before each commit, so a lease that lapses during the
/// retries stops the write.
async fn write_retry<T, G, F, Fut>(
    tries: &Retries,
    may_write: G,
    mut call: F,
) -> Result<T, WorkerError>
where
    G: Fn() -> Result<(), WorkerError>,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, SourceError>>,
{
    let mut shown = Retrying::new(&tries.status);
    let mut attempt = 0;
    loop {
        may_write()?;
        match call().await {
            Ok(v) => return Ok(v),
            Err(e) if e.is_transient() => {
                shown.failed(&e);
                tries
                    .wait(tries.tuning.source_backoff.delay(attempt))
                    .await?;
                attempt += 1;
            }
            Err(e) => return Err(WorkerError::Source(e)),
        }
    }
}

/// A sink call, retried while it fails transiently. A write passes `Core::may_write` as
/// `may_write`, asked before every try (as in [`write_retry`]); a read passes `|| Ok(())`.
pub(crate) async fn sink_retry<T, G, F, Fut>(
    tries: &Retries,
    may_write: G,
    mut call: F,
) -> Result<T, WorkerError>
where
    G: Fn() -> Result<(), WorkerError>,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, SinkError>>,
{
    let mut shown = Retrying::new(&tries.status);
    let mut attempt = 0;
    loop {
        may_write()?;
        match call().await {
            Err(e) if e.is_transient() => {
                shown.failed(&e);
                tries.wait(tries.tuning.sink_backoff.delay(attempt)).await?;
                attempt += 1;
            }
            r => return r.map_err(WorkerError::Sink),
        }
    }
}

/// A new snapshot run's id (DA-SINK-23), for a changelog pipeline only: a 1.2 node refuses the
/// field. Ids grow with time (UUID v7).
pub(crate) fn new_run(mode: WriteMode) -> Option<String> {
    (mode == WriteMode::Changelog).then(|| uuid::Uuid::now_v7().simple().to_string())
}

/// A change set that carries no rows, committed at Phase 0.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Empty {
    /// Moves the table's marker onto `at`: the new server's position (DA-SRC-20), or the
    /// checkpoint under a log table a job just emptied (DA-SRC-48) or a mirror one the start
    /// replays (DA-SRC-50). The marker is replaced instead of joined. A table the lake holds no
    /// marker for has nothing to move.
    Reposition,
    /// Empties the sink table before a job's copy (DA-SNAP-15): a metadata-only delete, fenced,
    /// the marker joined with `at` as any commit's. A changelog appends a `T` event whose step is
    /// `job` (DA-SINK-23).
    Truncate { job: String },
}

/// How the halt of a table whose reposition the sink refused begins (DA-SRC-32): the start
/// that clears the halts of tables nobody tracks keeps it while the lake holds the table
/// (DA-SRC-37). The text is persisted state: recorded halts begin with it, and a start tells
/// them by it (D-M12c.4), so changing it would clear halts recorded before the change.
const REPOSITION_REFUSED: &str = "the source changed, and its reposition fails";

fn refused_reposition(reason: &HaltReason) -> bool {
    matches!(reason, HaltReason::SinkRejected { detail } if detail.starts_with(REPOSITION_REFUSED))
}

/// Whether a cached schema's columns are the catalog's now: the same, in order, with the names
/// compared without case when the source compares them so (`fold`, MySQL): a change of case alone
/// is the same column, cached under its first spelling (DA-SRC-25).
fn same_columns(cached: &TableSchema, now: &TableSchema, fold: bool) -> bool {
    let (a, b) = (cached.columns(), now.columns());
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| match fold && x.name != y.name {
                true => {
                    x.name.to_lowercase() == y.name.to_lowercase()
                        && ColumnSchema {
                            name: y.name.clone(),
                            ..x.clone()
                        } == *y
                }
                false => x == y,
            })
}

/// Whether a cached schema's identifier is the catalog's now, its names compared as
/// [`same_columns`] compares them.
fn same_key(cached: &TableSchema, now: &TableSchema, fold: bool) -> bool {
    let (a, b) = (cached.identifier(), now.identifier());
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| match fold {
            true => x.to_lowercase() == y.to_lowercase(),
            false => x == y,
        })
}

/// The detail of the halt of a table whose key changed: the key `now`, the one its rows are
/// `cached` under, and the ways out. A Kafka topic whose writers use different key schemas needs the
/// second: a fresh table would halt again at the other writer's message.
fn key_changed(cached: &[String], now: &[String]) -> String {
    let now = match now {
        [] => "it has no identifier now".to_owned(),
        k => format!("its identifier is ({}) now", k.join(", ")),
    };
    match cached {
        [] => format!("{now}, and the sink's rows have no key: start the table afresh"),
        k => format!(
            "{now}, and the sink's rows are keyed by ({}): start the table afresh, or, if the old \
             key's columns still identify each row, name them in tables.primary_key and copy the \
             table again",
            k.join(", ")
        ),
    }
}

/// DA-SRC-33: the highest position the lake's markers name, at least `checkpoint`: every table
/// the sink holds, `tracked` too (a reposition's set), for the source to decide whether its
/// stream continues on another server. A marker another source kind wrote doesn't compare and
/// is left out. A sink read that fails transiently is retried in place; one that fails for good
/// ends the start with that sink error, as the start's other reads of the same tables would:
/// declining the continuation instead would turn a sink fault into a re-snapshot or a
/// `WAL_SOURCE_CHANGED` halt.
async fn highest_marker<'a>(
    sink: &dyn Sink,
    tries: &Retries,
    tracked: impl Iterator<Item = &'a TableRef>,
    checkpoint: &SourcePosition,
) -> Result<SourcePosition, WorkerError> {
    let held = sink_retry(tries, || Ok(()), || sink.held_tables()).await?;
    let tables: BTreeSet<TableRef> = tracked.cloned().chain(held).collect();
    let mut highest = checkpoint.clone();
    for table in tables {
        let state = sink_retry(tries, || Ok(()), || sink.table_state(&table)).await?;
        if let Some(m) = state.marker
            && !highest.covers(&m.committed_position).unwrap_or(true)
        {
            highest = m.committed_position;
        }
    }
    Ok(highest)
}

/// Commits a change set or log with no row to `table`: a truncate or a reposition, under the key
/// the sink table records, else `identifier`. Neither carries a row, so the key only has to pass
/// the sink's check that it is the table's own, which a key spelled or chosen otherwise than the
/// sink table's would fail for good: a wiped state's (DA-SRC-32), or one whose case alone changed
/// where names fold (DA-SRC-25). A truncate reaches here only when the sink table records the
/// session's key or none (the truncate loop halts any other), so for a truncate the recorded key
/// is defence in depth. A table the lake doesn't hold, or a reposition of one without a marker,
/// has nothing to commit. A changelog's log needs no key: a keyless table's (or one whose sink
/// table records none and the pipeline doesn't know) is committed under an empty identifier.
/// `Ok(false)` when a mirror's change set had no key to commit under: a reposition of a table that
/// records none, which the pipeline neither resolves nor caches.
async fn commit_empty(
    core: &Core,
    table: &TableRef,
    identifier: &[String],
    at: &SourcePosition,
    at_seq: Option<SourceSeq>,
    kind: Empty,
) -> Result<bool, WorkerError> {
    let state = sink_retry(
        &core.retries(),
        || core.may_write(),
        || core.sink.table_state(table),
    )
    .await?;
    let (true, Some(columns)) = (state.exists, state.schema) else {
        return Ok(true);
    };
    if kind == Empty::Reposition && state.marker.is_none() {
        return Ok(true);
    }
    let identifier = match state.identifier.is_empty() {
        false => state.identifier,
        true => identifier.to_vec(),
    };
    if identifier.is_empty() && core.settings.write_mode == WriteMode::Mirror {
        return Ok(false);
    }
    let changes = match core.settings.write_mode {
        WriteMode::Mirror => TableChanges::Set(TableChangeSet {
            table: table.clone(),
            schema: columns,
            identifier,
            truncate: matches!(kind, Empty::Truncate { .. }),
            upserts: vec![],
            deletes: vec![],
            position: PositionRange {
                start: at.clone(),
                end: at.clone(),
                last_change: at.clone(),
            },
            split: None,
            // A truncate is never skipped as covered: the job asked for it now.
            snapshot: matches!(kind, Empty::Truncate { .. }),
            reposition: kind == Empty::Reposition,
            moved_unchanged: 0,
            nulled_unchanged: 0,
        }),
        // A changelog records a truncate as one event (D-M19a.6), a reposition as a bare marker.
        // The log's upsert schema is the sink table's without the before-image and the masks,
        // which the log's own schema adds again.
        WriteMode::Changelog => {
            let mut log = TableChangeLog::marker_only(
                table.clone(),
                batch::log_upsert_schema(&columns),
                identifier,
                at.clone(),
                kind == Empty::Reposition,
            );
            if let Empty::Truncate { job } = &kind {
                let event = batch::truncate_event(
                    &log.schema,
                    &core.settings.lineage,
                    at,
                    at_seq,
                    Timestamp::now().as_microsecond(),
                )
                .map_err(|e| {
                    WorkerError::Sink(SinkError::InvalidChangeSet(ChangeSetError {
                        table: table.clone(),
                        detail: format!("the truncate event doesn't fit the sink table: {e}"),
                    }))
                })?;
                log.events = vec![event];
                log.txns = vec![LogTxn {
                    txn: at.clone(),
                    commit: Some(at.clone()),
                    first_event: 0,
                    events: 1,
                }];
                log.snapshot = true;
                log.step = Some(SnapshotStep::Truncate { job: job.clone() });
            }
            TableChanges::Log(log)
        }
    };
    let marker = CommitMarker {
        owner_epoch: core.owner_epoch,
        committed_position: at.clone(),
        pipeline_id: core.settings.pipeline_id.clone(),
        pin: None,
        snapshot: match &changes {
            TableChanges::Log(l) => l.step.clone(),
            TableChanges::Set(_) => None,
        },
    };
    let committed = sink_retry(
        &core.retries(),
        || core.may_write(),
        || async {
            match changes.clone() {
                TableChanges::Set(cs) => core.sink.commit(cs, marker.clone()).await,
                TableChanges::Log(log) => core.sink.append(log, marker.clone()).await,
            }
        },
    )
    .await?;
    match committed {
        CommitOutcome::Fenced { current_epoch } => Err(WorkerError::Fenced {
            table: table.clone(),
            current_epoch,
        }),
        // Neither is ever skipped as covered (`covers` skips neither a reposition nor a
        // snapshot's set): the arm is unreachable, and harmless.
        CommitOutcome::Committed { .. } | CommitOutcome::SkippedCovered => Ok(true),
    }
}

/// Records the halt of a table whose empty commit a start's sink refused, and shows it, unless it
/// is a copy's: that fails its job table only, and isn't the pipeline's. The job's error for it.
async fn halt_now(
    core: &Core,
    table: &TableRef,
    reason: HaltReason,
    at: &SourcePosition,
    copy: bool,
) -> Result<String, WorkerError> {
    core.docs
        .record_halt(&TableHalt {
            table: table.clone(),
            reason: reason.clone(),
            at: at.clone(),
            copy,
        })
        .await?;
    let error = format!("{}: {reason}", reason.code());
    if !copy {
        core.update(|st| {
            st.halted.insert(table.clone(), reason);
        });
    }
    Ok(error)
}

/// Data-Flow Phase 0, or its rerun after the stream position was lost mid-run (`lost` holds the
/// new checkpoint `reset_position` returned). Leaves the core as [`phase_0`] does.
pub(crate) async fn start(core: &mut Core, lost: Option<Checkpoint>) -> Result<(), WorkerError> {
    phase_0(core, lost, false).await
}

/// Phase 0 again, mid-run, for tables the last start didn't resolve (DA-SRC-45): they are taken
/// as any start takes a new table, and the others go on from the checkpoint. `always` and
/// `dump_always` copy at the pipeline's start, which this isn't: the tables the last start had
/// aren't copied again (D-M21j.4).
async fn take_added(core: &mut Core) -> Result<(), WorkerError> {
    phase_0(core, None, true).await
}

/// [`take_added`], tried again in place while the state store fails transiently, `degraded`
/// showing why. A worker ended by it would be followed by one whose first start copies every
/// table under `always`; a session opened after half a start would miss what a job was to be told.
/// `core.known` changes only once a try succeeds, so each try is a rerun. True when a drain
/// arrives meanwhile.
async fn take_added_retried(core: &mut Core) -> Result<bool, WorkerError> {
    let status = core.status.clone();
    let mut shown = Retrying::new(&status);
    let mut attempt = 0;
    loop {
        match take_added(core).await {
            Ok(()) => return Ok(false),
            Err(e) if transient_state(&e) => shown.failed(&e),
            Err(e) => return Err(e),
        }
        let delay = core.tuning.source_backoff.delay(attempt);
        attempt = attempt.saturating_add(1);
        if drained_while(core, delay).await {
            return Ok(true);
        }
    }
}

/// Phase 0 itself (`rerun`: [`take_added`]'s). Leaves the core tracking the tables to stream,
/// with every decision persisted: halts and snapshot requests first, then the cached schemas,
/// then a fresh start's checkpoint, recorded with the server the start read.
async fn phase_0(
    core: &mut Core,
    lost: Option<Checkpoint>,
    rerun: bool,
) -> Result<(), WorkerError> {
    core.update(|st| st.phase = Phase::Starting);
    let s = &core.settings;
    if s.sink_kind == SinkKind::Iceberg {
        return Err(WorkerError::Refused(
            "the Iceberg sink ships in v2 (D-V1.4); other pipelines run".into(),
        ));
    }
    if core.sink.kind() != s.sink_kind {
        return Err(WorkerError::Refused(format!(
            "the sink given is {:?}, the config says {:?}",
            core.sink.kind(),
            s.sink_kind
        )));
    }
    // The source's capability assertion (Phase 0 step 4), before anything is written.
    if let Some(why) = core.source.capabilities().refusal(s.re_query) {
        return Err(WorkerError::Refused(why));
    }
    let sink_type = s.sink_kind.as_str();
    match core.docs.open(&s.pipeline_id, sink_type).await {
        Ok(_) => {}
        Err(e @ (StateError::SinkTypeMismatch { .. } | StateError::PipelineIdMismatch { .. })) => {
            return Err(WorkerError::Refused(e.to_string()));
        }
        Err(e) => return Err(e.into()),
    }
    let source = Arc::clone(&core.source);
    let sink = Arc::clone(&core.sink);
    let tries = core.retries();
    let preflight = retry(&tries, || source.preflight()).await?;
    // Before any write: a sink whose output names the source (Kafka's Debezium envelope).
    if let Some(origin) = &preflight.origin {
        sink.bind_source(origin);
    }
    let resolved = retry(&tries, || source.resolve_tables()).await?;
    let mut warnings = preflight.warnings;
    warnings.extend(resolved.warnings);
    warnings.extend(
        resolved
            .skipped
            .iter()
            .map(|(t, why)| format!("table {t} isn't replicated: {why}")),
    );
    for table in &resolved.tables {
        let partition_by = core.settings.partition_by(table.table());
        if let Some(why) = sink
            .capabilities()
            .refusal(core.settings.write_mode, &partition_by)
        {
            return Err(WorkerError::Refused(format!(
                "table {}: {why}",
                table.table()
            )));
        }
    }

    // The state as of the checkpoint.
    let cached: BTreeMap<TableRef, TableSchema> = core
        .docs
        .table_schemas()
        .await?
        .into_iter()
        .map(|t| (t.table().clone(), t))
        .collect();
    let recorded_halts: BTreeMap<TableRef, HaltReason> = core
        .docs
        .halts()
        .await?
        .tables
        .into_iter()
        .map(|h| (h.table, h.reason))
        .collect();
    let recorded: BTreeSet<TableRef> = recorded_halts.keys().cloned().collect();
    // The tables a dump mode dumped or stopped, or a start left out, and no start has streamed
    // since (S-M20a.6, DA-SRC-47).
    let dumps: BTreeSet<TableRef> = core.docs.dumps().await?.tables.into_iter().collect();
    let stored = core.settings.checkpoint.load(&core.docs).await?;
    let jobs = Jobs::load(&core.docs).await?;
    let asked = jobs.asked();
    let running = jobs.running();
    // A cancelled job's running copies stop here (D-M13c.2); one that completed before this
    // start took the cancel ends completed.
    let mut taken = Taken::default();
    let mut cancelling = BTreeMap::new();
    for (table, c) in jobs.cancelling() {
        match core.docs.table_snapshot(&table).await?.map(|v| v.doc) {
            Some(d) if d.status == SnapshotStatus::InProgress => {
                let rows = d.cursor.as_ref().map_or(0, |cur| cur.rows_done);
                taken.cancelled_rows.insert(table.clone(), rows);
                cancelling.insert(table, c);
            }
            Some(d) if d.status == SnapshotStatus::Completed => {
                taken.completed.insert(table, d.row_count.unwrap_or(0));
            }
            _ => {}
        }
    }

    // New halts, recorded before the checkpoint below.
    let mut halts: Vec<(TableRef, HaltReason)> = resolved.halted.clone();
    let resolved_tables: BTreeMap<TableRef, TableSchema> = resolved
        .tables
        .into_iter()
        .map(|t| (t.table().clone(), t))
        .collect();
    // A job asks for a halted table: its halt is cleared once its schema is baselined. A keyless
    // one's too, though the job doesn't copy it: it streams from this start, and the job fails
    // it (S-M20a.5).
    let cleared: BTreeSet<TableRef> = recorded
        .iter()
        .filter(|t| asked.contains(*t) && resolved_tables.contains_key(*t))
        .cloned()
        .collect();
    let recorded: BTreeSet<TableRef> = recorded.difference(&cleared).cloned().collect();
    // One position stands for every table; a log source keeps each table's own place.
    let one_position = source.capabilities().snapshot == SnapshotRead::Keyset;
    // A copy that replays a log writes a row's past versions over the newer one a mirror holds.
    let rewinds = !one_position && core.settings.write_mode == WriteMode::Mirror;
    // A job an older release began doesn't say so.
    for c in cancelling.values_mut().filter(|_| rewinds) {
        c.then = c.then.or(Some(IfCancelled::Halts));
    }
    // A cancel that can't put a table back halts it: its job had brought it back from a halt, or
    // emptied it, or its copy rewound it (D-M13c.2, S-M13c.2, S-M21m.1).
    for (table, c) in &cancelling {
        if c.then == Some(IfCancelled::Halts)
            && resolved_tables.contains_key(table)
            && !recorded.contains(table)
            && !halts.iter().any(|(t, _)| t == table)
        {
            let reason = HaltReason::CopyCancelled { job: c.job.clone() };
            halts.push((table.clone(), reason));
        }
    }
    let gone: Vec<TableSchema> = cached
        .values()
        .filter(|c| !resolved_tables.contains_key(c.table()) && !recorded.contains(c.table()))
        .cloned()
        .collect();
    // A failed rescan halts nothing: the next start checks the tables again. The first failure of
    // a streak warns; a rescan that succeeds, or nothing gone to check, ends the streak.
    if gone.is_empty() {
        core.gone_failing.succeeded();
    } else {
        match source.rescan(&gone).await {
            Ok(report) => {
                core.gone_failing.succeeded();
                warnings.extend(report.warnings);
                halts.extend(
                    report
                        .dropped
                        .into_iter()
                        .map(|t| (t, HaltReason::TableDropped)),
                );
            }
            Err(e) => core.gone_failing.failed(&core.status, || {
                let tables: Vec<String> = gone.iter().map(|g| g.table().to_string()).collect();
                format!(
                    "the source no longer lists {}, and the rescan that checks whether they were dropped failed ({e}): none is halted; the next start checks again",
                    tables.join(", ")
                )
            }),
        }
    }
    for (table, now) in &resolved_tables {
        // A cleared table is baselined to the catalog's, a new source id included. One asked for
        // but not halted yet halts here: the stream's position may predate the drop.
        if !cleared.contains(table)
            && let Some(c) = cached.get(table)
            && c.source_id().is_some()
            && c.source_id() != now.source_id()
        {
            halts.push((table.clone(), HaltReason::TableDropped));
        }
    }

    // The stream position: prepare, or the one a mid-run recovery got.
    let intent = stored.as_ref().is_some_and(|s| s.intent);
    let stored_seq = stored.as_ref().and_then(|s| s.seq);
    let checkpoint = stored.map(|s| s.checkpoint);
    // A resume from a position of the source's own, past what a brought-back table's log lost.
    let mut raised = false;
    let (plan, at, added, server) = match lost {
        Some(from) => (
            Plan::Fresh(SnapshotReason::PositionLost),
            from.position,
            vec![],
            from.server,
        ),
        None => {
            if checkpoint.is_none()
                && let Some(doc) = core.settings.checkpoint.intent()
            {
                core.docs.save_slot(&doc).await?;
            }
            let refs: Vec<TableRef> = resolved_tables.keys().cloned().collect();
            // Another server than the checkpoint's: the source may continue its stream there
            // only past every marker the lake holds (DA-SRC-33).
            let marked = match (&checkpoint, &preflight.server) {
                (Some(c), Some(now)) if c.server.as_ref().is_some_and(|was| was != now) => Some(
                    highest_marker(
                        sink.as_ref(),
                        &tries,
                        resolved_tables.keys().chain(cached.keys()),
                        &c.position,
                    )
                    .await?,
                ),
                _ => None,
            };
            // Each table's halt as this start finds it: a source with a position per table finds a
            // halted one's where the halt left it (Data-Flow Phase 2c). A keyless table a job
            // brings back isn't copied, so it streams from what its log still holds.
            let halted_tables = {
                let stay: BTreeSet<TableRef> = recorded
                    .iter()
                    .chain(halts.iter().map(|(t, _)| t))
                    .filter(|t| resolved_tables.contains_key(*t))
                    .cloned()
                    .collect();
                let (streamed, copied) = cleared
                    .difference(&stay)
                    .cloned()
                    .partition(|t| resolved_tables[t].is_keyless());
                HaltedTables {
                    stay,
                    copied,
                    streamed,
                }
            };
            // `prepare` may create, recreate or advance the slot.
            let prepared = write_retry(
                &tries,
                || core.may_write(),
                || {
                    source.prepare_marked(
                        checkpoint.as_ref(),
                        &refs,
                        marked.as_ref(),
                        &halted_tables,
                    )
                },
            )
            .await?;
            warnings.extend(prepared.warnings);
            match prepared.plan {
                StartPlan::Resume => {
                    let Some(at) = checkpoint.as_ref().map(|c| c.position.clone()) else {
                        return Err(WorkerError::Refused(
                            "the source resumes a stream the pipeline has no checkpoint for".into(),
                        ));
                    };
                    raised = prepared.resume_at.is_some();
                    let at = prepared.resume_at.unwrap_or(at);
                    (Plan::Resume, at, prepared.added, prepared.server)
                }
                StartPlan::Snapshot { from, reason } => {
                    // A start cut short after the slot was made starts over as a first start.
                    let reason = if intent {
                        SnapshotReason::FirstStart
                    } else {
                        reason
                    };
                    (Plan::Fresh(reason), from, vec![], prepared.server)
                }
            }
        }
    };
    // The checkpoint document now: written at a fresh start, and a check at a resume that the
    // source gave what the store records (a MySQL source names the server).
    // A fresh or moved start's document records no `_seq`: none is known at a new position, and
    // another server's offsets aren't this one's.
    let doc = core.settings.checkpoint.doc(
        &Checkpoint {
            position: at.clone(),
            server: server.clone(),
        },
        None,
    )?;
    let gap = matches!(
        plan,
        Plan::Fresh(
            SnapshotReason::PositionLost
                | SnapshotReason::AdoptedOrphan
                | SnapshotReason::SourceChanged
        )
    );

    // Each table: what this start does with it.
    let halted: BTreeSet<TableRef> = recorded
        .iter()
        .cloned()
        .chain(halts.iter().map(|(t, _)| t.clone()))
        .collect();
    let mut tracked = BTreeSet::new();
    let mut copied = BTreeSet::new();
    let mut drifted = BTreeSet::new();
    let mut requests = vec![];
    let mut abandoned = vec![];
    let mut schemas = vec![];
    // The warnings that a table's changes before now are missing: each recorded in the
    // timeline before the start persists what it decided (Data-Flow Phase 0 step 2 §).
    let mut gaps: Vec<(TableRef, String)> = vec![];
    // What this start does to `dumps.json`: a table a dump mode dumps or stops, or one left out
    // (`left_out`, below), goes in; one that streams from here goes out. A halted table, and one
    // not resolved now, keeps its entry.
    let mut dumped_now = BTreeSet::new();
    let mut streamed_now = BTreeSet::new();
    let mut dump_only = !resolved_tables.is_empty();
    // The tables this start copies and streams.
    let mut copied_live = vec![];
    // What a cancel would do to each table a job copies from here, noted on the job below.
    let job_copies = jobs.copies(rewinds);
    let truncating = jobs.truncating();
    let noted_from_halt = jobs.noted_from_halt();
    let mut if_cancelled: BTreeMap<TableRef, IfCancelled> = BTreeMap::new();
    let fold = source.column_names_fold();
    for (table, now) in &resolved_tables {
        // At a rerun, a table the last start had isn't at its pipeline's start (D-M21j.4). One
        // that recovers copies as any recovery does: a copy that was running starts over.
        let goes_on = rerun && plan == Plan::Resume && core.known.contains(table);
        let mode = match core.settings.mode(table) {
            SnapshotMode::Always if goes_on => SnapshotMode::Initial,
            SnapshotMode::DumpAlways if goes_on => SnapshotMode::DumpInitial,
            mode => mode,
        };
        dump_only &= core.settings.is_dump(table);
        if halted.contains(table) {
            tracked.insert(table.clone());
            continue;
        }
        let state = sink_retry(&tries, || Ok(()), || sink.table_state(table)).await?;
        let doc = core.docs.table_snapshot(table).await?.map(|v| v.doc);
        let in_progress = doc
            .as_ref()
            .is_some_and(|d| d.status == SnapshotStatus::InProgress);
        let tracked_before = cached.contains_key(table);
        let first_taken = !tracked_before && plan == Plan::Resume;
        // A log source's table taken for the first time, with a copy of it that didn't finish.
        let copy_left = first_taken
            && !one_position
            && doc.as_ref().is_some_and(|d| {
                matches!(
                    d.status,
                    SnapshotStatus::InProgress | SnapshotStatus::Broken
                )
            });
        let facts = Facts {
            tracked_before,
            // After a gap `decide` starts it over: rows before its cursor may have changed. A
            // stopped copy goes on only as the pipeline's own; else its document is abandoned.
            in_progress: in_progress
                && cancelling
                    .get(table)
                    .is_none_or(|c| c.then == Some(IfCancelled::OwnCopy)),
            sink_has_table: state.exists,
            added: added.contains(table),
            first_read: first_taken && one_position,
            // A job's running copy goes on from its cursor.
            copy_left: copy_left && !running.contains(table),
            keyless: now.is_keyless(),
            dumped: dumps.contains(table),
        };
        let dump = core.settings.is_dump(table);
        // A running copy that is done, its job not ended yet, counts too: a copy this start
        // begins of the table is the pipeline's, and the job's cancel must leave it.
        if !now.is_keyless() && (asked.contains(table) || running.contains(table)) {
            let from_halt = cleared.contains(table) || noted_from_halt.contains(table);
            let copy = job_copies.of(table, in_progress);
            let own = decide(
                mode,
                plan,
                Facts {
                    in_progress: copy.own_unfinished,
                    copy_left,
                    ..facts
                },
            );
            let then = crate::decide::if_cancelled(copy.before, from_halt, &own, copy.harms);
            if_cancelled.extend(then.map(|then| (table.clone(), then)));
        }
        // A job's copy of a table outside the config isn't streamed, and this start is the first
        // to stream it: the rows before its cursor may have changed.
        let unread = facts.first_read || (facts.dumped && !dump);
        // A job's keyless table isn't copied: the job fails it (below), and one whose halt it
        // clears streams from here, baselined below.
        let (decision, warning) = if now.is_keyless() {
            decide(mode, plan, facts)
        } else if asked.contains(table) {
            (
                Decision::Snapshot {
                    resume: false,
                    dump,
                },
                None,
            )
        } else if running.contains(table) && in_progress {
            // `decide` isn't asked, and its rule holds here too.
            let resume = !gap && !unread;
            (Decision::Snapshot { resume, dump }, None)
        } else {
            let mut decided = decide(mode, plan, facts);
            // A copy of a cancelled job's table is the pipeline's from here, whatever brought it
            // about: until the job ends, below, a restart finds that on the job. One that goes on
            // starts over as above, and under a dump mode too: `dumps.json` doesn't say whether the
            // job copied the table outside the config.
            if let (Decision::Snapshot { resume, .. }, _) = &mut decided
                && job_copies.began(table)
            {
                *resume &= !(facts.first_read || facts.dumped);
                if_cancelled.insert(table.clone(), IfCancelled::OwnCopy);
            }
            decided
        };
        if let Some(w) = warning {
            warnings.push(format!("table {table}: {w}"));
            if is_gap(&w) {
                gaps.push((table.clone(), w));
            }
        }
        // A request is pushed once the table passed the checks below that can halt it: a table
        // halted in this pass gets no `in_progress` document (final review M5).
        let request = matches!(decision, Decision::Snapshot { resume: false, .. });
        // A dump mode's copy, a job's included, or its stop: the table isn't streamed after it.
        let dumped = matches!(
            decision,
            Decision::Stop | Decision::Snapshot { dump: true, .. }
        );
        if dumped {
            dumped_now.insert(table.clone());
        }
        match decision {
            // A keyless dump copied nothing: the pipeline's page doesn't list it `copied`.
            Decision::Stop => {
                if !now.is_keyless() {
                    copied.insert(table.clone());
                }
                continue;
            }
            Decision::Stream if in_progress => abandoned.push(table.clone()),
            _ => {}
        }
        // The sink table: created when absent, baselined to the schema now after a gap in the
        // stream (`Schema_Change…` §8.2), else the cached schema stays until the stream replays.
        let partition_by = core.settings.partition_by(table);
        if let Err(reason) = TableSpec::new(now, partition_by.clone()) {
            halts.push((table.clone(), reason));
            tracked.insert(table.clone());
            continue;
        }
        let mut schema = now.clone();
        let mut evolved = false;
        let baseline = matches!(plan, Plan::Fresh(_)) || cleared.contains(table);
        // A cleared table's change is planned under its source id now: one created again is
        // the table the catalog has.
        let rebased = cached.get(table).map(|c| match now.source_id() {
            Some(id) if cleared.contains(table) => c.clone().with_source_id(id),
            _ => c.clone(),
        });
        match rebased.as_ref() {
            Some(c) if state.exists && baseline && !same_columns(c, now, fold) => {
                let evolver = core.evolver();
                let hint = SchemaHint::Columns(now.columns().to_vec());
                match retry(&tries, || evolver.plan(c, &hint)).await? {
                    Err(reason) => {
                        halts.push((table.clone(), reason));
                        tracked.insert(table.clone());
                        continue;
                    }
                    Ok(Planned { now, safe }) => {
                        if !safe.is_empty() {
                            match evolver.evolve(table, safe).await? {
                                Ok(None) => {}
                                Ok(Some(w)) => warnings.push(w),
                                Err(reason) => {
                                    halts.push((table.clone(), reason));
                                    tracked.insert(table.clone());
                                    continue;
                                }
                            }
                            evolved = true;
                        }
                        schema = now;
                    }
                }
            }
            // No schema cached for a table the sink holds: a wiped state, or a table first
            // tracked at a resume whose sink table a job's copy made. Baselined against the
            // sink table's columns (DA-SNAP-13, DA-SNAP-22).
            None if state.exists => {
                let adds = match state
                    .schema
                    .as_deref()
                    .map(|s| missing_columns(s, now, fold))
                {
                    Some(Ok(base)) => {
                        schema = base.schema;
                        base.adds
                    }
                    Some(Err(reason)) => {
                        halts.push((table.clone(), reason));
                        tracked.insert(table.clone());
                        continue;
                    }
                    None => vec![],
                };
                if !adds.is_empty() {
                    let evolver = core.evolver();
                    let applied = match evolver.evolution {
                        true => evolver.evolve(table, adds).await?,
                        false => Err(HaltReason::EvolutionDisabled),
                    };
                    match applied {
                        Ok(None) => {}
                        Ok(Some(w)) => warnings.push(w),
                        Err(reason) => {
                            halts.push((table.clone(), reason));
                            tracked.insert(table.clone());
                            continue;
                        }
                    }
                    evolved = true;
                }
            }
            // Only the case of a name differs (where names fold): the sink's column has the
            // cached spelling, which stays (DA-SRC-25).
            Some(c) if state.exists && baseline && c.columns() != now.columns() => {
                schema = match now.source_id() {
                    Some(id) => c.clone().with_source_id(id),
                    None => c.clone(),
                };
            }
            Some(_) if cleared.contains(table) => {}
            // The same columns under another key: the sink's rows are keyed by the cached
            // one, and a changed key halts wherever it is found (`Schema_Change…` §7.1). Found
            // here, it halts before another row is written under the wrong key.
            Some(c)
                if matches!(plan, Plan::Resume)
                    && same_columns(c, now, fold)
                    && !same_key(c, now, fold) =>
            {
                halts.push((
                    table.clone(),
                    HaltReason::UnsafeDdl {
                        detail: key_changed(c.identifier(), now.identifier()),
                    },
                ));
                tracked.insert(table.clone());
                continue;
            }
            Some(c) if matches!(plan, Plan::Resume) && !same_columns(c, now, fold) => {
                drifted.insert(table.clone());
                let idle = match core.settings.rescan_interval {
                    Some(every) => format!(
                        "or, for an idle table, the next periodic rescan does (within {}s)",
                        every.as_secs()
                    ),
                    None => "and with periodic rescans off (rescan_interval 0) an idle table keeps its cached schema until a change of it streams".to_owned(),
                };
                warnings.push(format!(
                    "table {table}: its schema changed since the checkpoint; the stream applies the change in order {idle}; if it is being snapshotted, it is held and rescanned before the snapshot reads it"
                ));
                schema = c.clone();
            }
            Some(c) if matches!(plan, Plan::Resume) => schema = c.clone(),
            _ => {}
        }
        if !state.exists {
            // Made under the schema the session writes the table with (D-M12d.3): at a resume,
            // the cached one, which the catalog's may differ from by the case of a name alone
            // where names fold (DA-SRC-25), or by a change the stream still holds; else the
            // schema now. Made under the catalog's, the table would refuse the session's first
            // commit and halt.
            let spec = match TableSpec::new(&schema, partition_by) {
                Ok(spec) => spec,
                Err(reason) => {
                    halts.push((table.clone(), reason));
                    tracked.insert(table.clone());
                    continue;
                }
            };
            match sink_retry(&tries, || core.may_write(), || sink.ensure_table(&spec)).await {
                Ok(()) => {}
                Err(WorkerError::Sink(SinkError::Permanent { reason })) => {
                    halts.push((table.clone(), HaltReason::SinkRejected { detail: reason }));
                    tracked.insert(table.clone());
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        // The sink's soft-dropped columns: the table as read, or as the baseline's evolve left it.
        match (&state.schema, evolved) {
            (_, true) => core.count_soft_dropped(&schema).await,
            (Some(sink_schema), false) => {
                let n = soft_dropped(sink_schema, &schema);
                core.update(|st| {
                    st.soft_dropped.insert(table.clone(), n);
                });
            }
            (None, false) => {}
        }
        if !tracked_before || baseline {
            schemas.push(schema);
        }
        if request {
            requests.push(table.clone());
        }
        // It streams from here (`Stream`, or a snapshot that streams on), unless halted above.
        if !dumped {
            streamed_now.insert(table.clone());
        }
        if matches!(decision, Decision::Snapshot { dump: false, .. }) {
            copied_live.push(now);
        }
        tracked.insert(table.clone());
    }

    // A job's tables outside the config: copies, described by name, read without the stream
    // (Q-M9b-3). One running is described again at every start: its schema is cached nowhere.
    let configured: BTreeSet<&TableRef> = resolved_tables
        .keys()
        .chain(resolved.halted.iter().map(|(t, _)| t))
        .collect();
    let known: BTreeSet<TableRef> = configured.iter().copied().cloned().collect();
    let mut failed: BTreeMap<TableRef, String> = BTreeMap::new();
    // A job's keyless table fails, its halt cleared if it had one (a halt at this start fails it
    // with the halt's reason instead, below). One whose halt a start noted on the job and cleared
    // before a crash has none now, but the note keeps the text (D-M13c.2).
    for (table, now) in &resolved_tables {
        if now.is_keyless() && (asked.contains(table) || running.contains(table)) {
            let why = match cleared.contains(table) || noted_from_halt.contains(table) {
                true => KEYLESS_HALT_CLEARED,
                false => KEYLESS_NOT_COPIED,
            };
            failed.insert(table.clone(), why.to_owned());
        }
    }
    let mut outside = BTreeSet::new();
    for table in asked
        .iter()
        .chain(&running)
        .filter(|t| !configured.contains(t))
    {
        match recorded_halts.get(table) {
            // A running copy that halted in an earlier run isn't read again: its job fails it,
            // with the halt.
            Some(reason) if !asked.contains(table) => {
                failed.insert(table.clone(), format!("{}: {reason}", reason.code()));
            }
            _ => {
                outside.insert(table.clone());
            }
        }
    }
    let outside: Vec<TableRef> = outside.into_iter().collect();
    let mut copies = BTreeMap::new();
    let mut cleared = cleared;
    if !outside.is_empty() {
        let described = retry(&tries, || source.describe_tables(&outside)).await?;
        warnings.extend(described.warnings);
        for (table, reason) in described.halted {
            failed.insert(table, format!("{}: {reason}", reason.code()));
        }
        failed.extend(described.skipped);
        for schema in described.tables {
            let table = schema.table().clone();
            if schema.is_keyless() {
                failed.insert(table, KEYLESS_NOT_COPIED.to_owned());
                continue;
            }
            let is_asked = asked.contains(&table);
            let doc = core.docs.table_snapshot(&table).await?.map(|v| v.doc);
            let status = doc.map(|d| d.status);
            let in_progress = status == Some(SnapshotStatus::InProgress);
            if !is_asked && !in_progress {
                continue;
            }
            // Nothing halts outside the config. The start that takes the table back owes it a copy
            // when its own was cut short as the config left it out, or when the job's harms it.
            let from_halt = recorded.contains(&table) || noted_from_halt.contains(&table);
            // A copy that timed out is unfinished too, and its halt went with its job. Inside the
            // config that halt stays until a job clears it, so there it is `from_halt`'s.
            let unfinished = in_progress || status == Some(SnapshotStatus::Broken);
            let copy = job_copies.of(&table, unfinished);
            let own = match copy.own_unfinished || copy.harms {
                true => Decision::Snapshot {
                    resume: false,
                    dump: false,
                },
                false => Decision::Stream,
            };
            let own = (own, None);
            let then = crate::decide::if_cancelled(copy.before, from_halt, &own, copy.harms);
            if_cancelled.extend(then.map(|then| (table.clone(), then)));
            let spec = match TableSpec::new(&schema, core.settings.partition_by(&table)) {
                Ok(spec) => spec,
                Err(reason) => {
                    failed.insert(table, format!("{}: {reason}", reason.code()));
                    continue;
                }
            };
            let state = sink_retry(&tries, || Ok(()), || sink.table_state(&table)).await?;
            if !state.exists {
                match sink_retry(&tries, || core.may_write(), || sink.ensure_table(&spec)).await {
                    Ok(()) => {}
                    Err(WorkerError::Sink(SinkError::Permanent { reason })) => {
                        let reason = HaltReason::SinkRejected { detail: reason };
                        failed.insert(table, format!("{}: {reason}", reason.code()));
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            // A copy halted in an earlier run: the job's start clears it.
            if is_asked && recorded.contains(&table) {
                cleared.insert(table.clone());
            }
            // One running starts over after a gap: rows before its cursor may have changed, and
            // another server's log isn't the one a replay's cursor counts in (DA-SNAP-27).
            if is_asked || gap {
                requests.push(table.clone());
            }
            copies.insert(table, schema);
        }
    }
    // The other stopped copies' documents go too: a halted table's, and a copy's outside the
    // config. But a copy that goes on as the pipeline's keeps its own; and a table outside the
    // config that isn't whole without its copy keeps one with no cursor, so that the start that
    // takes it copies it, or tells its gap: one left out, or a log source's topic, never in the
    // config too. An earlier job's whole copy moved the topic's position to its end; and a copy
    // that halted may have moved it there past messages that reached no sink, whatever the cancel
    // does. A database's table never tracked needs none: it is first read once taken.
    let mut unfinished: Vec<&TableRef> = vec![];
    for (table, c) in &cancelling {
        if requests.contains(table) || abandoned.contains(table) {
            continue;
        }
        let owed = match c.then {
            Some(_) => cached.contains_key(table) || !one_position,
            None => !one_position && recorded_halts.contains_key(table),
        };
        match c.then {
            Some(IfCancelled::OwnCopy) if configured.contains(table) => {}
            _ if !configured.contains(table) && owed => unfinished.push(table),
            _ => abandoned.push(table.clone()),
        }
    }

    // Where one position stands for every table, a table this start leaves out goes unread from
    // here: a later start that streams it again must know (DA-SRC-47). A halted one doesn't
    // stream again by itself, unless a job clears its halt at this start: from here only the
    // job's copy reads it.
    let left_out: Vec<&TableRef> = cached
        .keys()
        .filter(|t| one_position && !resolved_tables.contains_key(*t))
        .filter(|t| !halted.contains(*t) || cleared.contains(*t))
        .collect();

    // Persist, in this order: a restart in between redoes what follows. The gaps first: once
    // `dumps.json` drops a table or the checkpoint moves, no later start warns of its gap again,
    // so a crash after their write records them again, and one before it loses none.
    for (table, warning) in &gaps {
        core.may_write()?;
        core.timeline.gap(table, warning).await?;
    }
    for (table, reason) in &halts {
        core.docs
            .record_halt(&TableHalt {
                table: table.clone(),
                reason: reason.clone(),
                at: at.clone(),
                copy: false,
            })
            .await?;
    }
    // The unfinished copy of a table left out loses its cursor (`decide` says why here). A job's
    // running copy goes on outside the config, unless this start fails it (DA-SNAP-27); one a job
    // starts now is written without a cursor as it is; a cancelled one is abandoned below. A
    // table never tracked needs no reset: it is first read when the config takes it.
    let mut restarted = vec![];
    for &table in left_out.iter().filter(|&&t| {
        (!running.contains(t) || failed.contains_key(t))
            && !requests.contains(t)
            && !cancelling.contains_key(t)
    }) {
        let doc = core.docs.table_snapshot(table).await?.map(|v| v.doc);
        if doc.is_some_and(|d| d.status == SnapshotStatus::InProgress && d.cursor.is_some()) {
            restarted.push(table);
        }
    }
    // Before the copies' documents: a restart in between finds what each copy took the place of.
    if !if_cancelled.is_empty() {
        jobs.note_if_cancelled(&core.docs, &if_cancelled).await?;
    }
    for table in requests.iter().chain(restarted).chain(unfinished) {
        core.docs
            .save_table_snapshot(&TableSnapshotDoc {
                table: table.clone(),
                status: SnapshotStatus::InProgress,
                start_position: Some(at.clone()),
                cursor: None,
                row_count: None,
                completed_at: None,
                run: new_run(core.settings.write_mode),
            })
            .await?;
        // A snapshot requested from scratch starts its `timeouts.snapshot` clock again at the
        // next session's open: a re-snapshot after a lost position isn't timed from the run's
        // first snapshot of the table (final review C1).
        core.snapshot_started.remove(table);
    }
    for table in &abandoned {
        core.docs
            .save_table_snapshot(&TableSnapshotDoc {
                table: table.clone(),
                status: SnapshotStatus::None,
                start_position: None,
                cursor: None,
                row_count: None,
                completed_at: None,
                run: None,
            })
            .await?;
    }
    // The tables not streamed, before the checkpoint (Data-Flow Phase 0 step 2 ‡), after the
    // snapshot requests: a restart in between finds a table this start snapshots in progress, and
    // one it dumps, stops or leaves out recorded. Written only when the set changed.
    let mut next = dumps.clone();
    next.extend(dumped_now);
    next.extend(left_out.into_iter().cloned());
    next.retain(|t| !streamed_now.contains(t));
    if next != dumps {
        core.docs.save_dumps(&next).await?;
    }
    // A resume on another server than the checkpoint's: the source continued its stream there
    // (PostgreSQL: a promotion its slot followed, DA-SRC-33; MySQL in GTID mode: a GTID set
    // means the same on any server of the topology). The checkpoint records the new server, which
    // the stream's open and a later start check, as a fresh start's does (D-M12d.11); MySQL's
    // writer would record it at the first flush anyway, so there it is only an earlier write.
    let moved = matches!(plan, Plan::Resume)
        && server.is_some()
        && checkpoint
            .as_ref()
            .is_some_and(|c| c.server.is_some() && c.server != server);
    let fresh = (matches!(plan, Plan::Fresh(_)) || moved).then(|| doc.clone());
    // The `_seq` a job's `T` stands at (DA-FLOW-10): the checkpoint's, on a resume from it.
    let at_seq = (matches!(plan, Plan::Resume) && !moved)
        .then_some(stored_seq)
        .flatten();
    // The schemas before a fresh start's checkpoint: a restart in between still finds the
    // checkpoint before it and starts fresh again. The other way round, it would resume from the
    // new checkpoint under the cache of before the baseline, as if the stream still held the
    // change.
    for schema in &schemas {
        core.docs.save_table_schema(schema).await?;
    }
    // The cleared halts are noted on their jobs before the clear (D-M13c.2): a restart after a
    // crash in between still knows the copy came back from a halt.
    let noted: BTreeMap<TableRef, String> = cleared
        .iter()
        .filter(|t| !halts.iter().any(|(h, _)| h == *t))
        .filter_map(|t| Some((t.clone(), recorded_halts.get(t)?.code().to_owned())))
        .collect();
    jobs.note_cleared(&core.docs, &noted).await?;
    // The resume's own position before the halts are cleared: a table halted no more is checked at
    // its checkpoint, where its log has lost messages, and would stop the pipeline.
    if raised {
        doc.save(&core.docs).await?;
    }
    // The cleared halts after the baselined schemas: a restart in between finds the table halted
    // and asked for still, and baselines it again.
    for table in &cleared {
        if !halts.iter().any(|(t, _)| t == table) {
            core.docs.clear_halt(table).await?;
        }
    }
    let mut started: BTreeSet<TableRef> = requests
        .iter()
        .filter(|t| asked.contains(*t))
        .cloned()
        .collect();
    failed.extend(
        halts
            .iter()
            .filter(|(t, _)| asked.contains(t))
            .map(|(t, reason)| (t.clone(), format!("{}: {reason}", reason.code()))),
    );
    // A truncating job empties each table it starts before the table's first chunk. Repeated
    // only while the job still has the table queued, before any chunk is read: once recorded
    // running below, a later start resumes the copy instead (DA-SNAP-15).
    let truncated: Vec<TableRef> = started
        .iter()
        .filter(|t| truncating.contains_key(*t))
        .cloned()
        .collect();
    // Each table's key check comes first: a table that fails it isn't emptied, so its copy never
    // began. The tables that pass are noted on their jobs (F14) before any is emptied, as the
    // halt a start clears is noted before the clear: a crash after a truncate, before the job
    // records the table running, leaves the table queued but noted, and a cancel then halts it.
    let mut to_empty: Vec<&TableSchema> = Vec::new();
    for table in &truncated {
        // The key the session copies the table with: the schema this start caches, else a
        // copy's, else the one cached before (a key whose case alone changed keeps the cached
        // spelling where names fold, DA-SRC-25), else the catalog's (`resolved_tables`, never
        // reached for a table this start tracks or copies). A copy's comes before the cached
        // one: a table taken out of the config keeps its cached schema and can be a job's copy
        // too, and the session reads it as a copy.
        let schema = schemas
            .iter()
            .find(|s| s.table() == table)
            .or_else(|| copies.get(table))
            .or_else(|| cached.get(table))
            .or_else(|| resolved_tables.get(table));
        if let Some(schema) = schema {
            // A sink table keyed otherwise than the session's (other columns, or the same
            // spelled otherwise, by case alone included) would refuse every chunk of the copy
            // for good: a sink compares keys byte for byte, and the session never takes the
            // sink's spelling. The table halts now, its rows kept, rather than emptied and then
            // halted at its first chunk (final review M-A, m-1). A sink table that records no
            // key is checked at the commit.
            let state = sink_retry(&tries, || Ok(()), || sink.table_state(table)).await?;
            if state.exists
                && !state.identifier.is_empty()
                && state.identifier.as_slice() != schema.identifier()
            {
                let reason = HaltReason::SinkRejected {
                    detail: format!(
                        "a truncating job asked to copy it again, but the pipeline keys it by \
                         {:?} and its sink table by {:?}: it isn't emptied; drop or move the \
                         sink table, then ask the job again",
                        schema.identifier(),
                        state.identifier
                    ),
                };
                let copy = copies.contains_key(table);
                started.remove(table);
                failed.insert(
                    table.clone(),
                    halt_now(core, table, reason, &at, copy).await?,
                );
                continue;
            }
            to_empty.push(schema);
        }
    }
    let noting: BTreeSet<TableRef> = to_empty.iter().map(|s| s.table().clone()).collect();
    jobs.note_truncating(&core.docs, &noting, Timestamp::now())
        .await?;
    for schema in to_empty {
        // Under the key the sink table records (`commit_empty`), which is the session's here; for
        // a sink table that records none, under the session's. The result is `true`: a keyless
        // table is never emptied (its job fails it, above), so every schema here has a key
        // (`Ok(false)` is a reposition's of a table without one).
        // The job's id is the `T`'s step: a restart that repeats the truncate finds the table
        // holds it already (DA-SINK-23).
        // Every table to empty was picked by `truncating.contains_key`.
        let job = truncating[schema.table()].clone();
        let table = schema.table();
        let key = schema.identifier();
        let truncate = Empty::Truncate { job };
        let mut emptied = commit_empty(core, table, key, &at, at_seq, truncate).await;
        let mut refused = "the truncate";
        // The emptied table holds nothing its marker names. A replay ends at the checkpoint, and
        // the changes from there to the marker come live: the marker goes back, or the guard
        // would skip them (DA-SRC-48). Rows read by keyset are the source's now: they need none.
        if emptied.is_ok() && !one_position {
            refused = "the reposition after the truncate";
            emptied = commit_empty(core, table, key, &at, None, Empty::Reposition).await;
        }
        match emptied {
            Ok(_) => {}
            // A sink that refuses either commit for good halts the table, and its job table fails;
            // the other tables go on. A refused truncate (a Kafka mirror refuses every one)
            // keeps the table's rows; after a refused reposition it is empty.
            Err(WorkerError::Sink(SinkError::Permanent { reason })) => {
                let reason = HaltReason::SinkRejected {
                    detail: format!(
                        "a truncating job asked to copy it again, and the sink refuses \
                         {refused}: {reason}"
                    ),
                };
                let copy = copies.contains_key(table);
                started.remove(table);
                failed.insert(
                    table.clone(),
                    halt_now(core, table, reason, &at, copy).await?,
                );
            }
            Err(e) => return Err(e),
        }
    }
    // A mirror table whose log is replayed and that isn't emptied: the replay writes the row
    // versions up to `at` over the newer ones a marker past it covers, so the marker goes back
    // there and the changes in between come live again (DA-SRC-50). The marker's own part alone
    // is compared: it names the whole stream's position. A changelog holds those changes already.
    // After a source change every table is repositioned below. Before the jobs are recorded, so a
    // refusal fails the job's table; a restart in between finds the copy requested, or in
    // progress, and the marker still past `at`, or there already.
    let replayed: &[&TableSchema] = match core.settings.write_mode {
        WriteMode::Mirror if !one_position => &copied_live,
        _ => &[],
    };
    for schema in replayed {
        let table = schema.table();
        if truncated.contains(table) || plan == Plan::Fresh(SnapshotReason::SourceChanged) {
            continue;
        }
        let state = sink_retry(&tries, || Ok(()), || sink.table_state(table)).await?;
        // A marker of another kind of source is the sink's to refuse, at the first commit.
        let covered = state.marker.is_none_or(|m| {
            let own = source.own_part(table, &m.committed_position);
            at.covers(&own).unwrap_or(true)
        });
        if covered {
            continue;
        }
        let key = schema.identifier();
        match commit_empty(core, table, key, &at, None, Empty::Reposition).await {
            Ok(_) => {}
            Err(WorkerError::Sink(SinkError::Permanent { reason })) => {
                let reason = HaltReason::SinkRejected {
                    detail: format!(
                        "its log is replayed from before its marker, and the sink refuses the \
                         reposition before the replay: {reason}"
                    ),
                };
                started.remove(table);
                failed.insert(
                    table.clone(),
                    halt_now(core, table, reason, &at, false).await?,
                );
            }
            Err(e) => return Err(e),
        }
    }
    // The started tables' row estimates, for a progress and an ETA: a source that can't give
    // them doesn't fail the start.
    if !started.is_empty() {
        let tables: Vec<TableRef> = started.iter().cloned().collect();
        match source.row_estimates(&tables).await {
            Ok(estimates) => taken.estimates = estimates,
            Err(e) => {
                let names: Vec<String> = tables.iter().map(ToString::to_string).collect();
                tracing::warn!(pipeline = %core.settings.pipeline_id, "the row estimates of the tables jobs start ({}) are unread: {e}", names.join(", "));
            }
        }
    }
    taken.from_halt = started
        .iter()
        .filter(|t| cleared.contains(*t))
        .filter_map(|t| Some((t.clone(), recorded_halts.get(t)?.code().to_owned())))
        .collect();
    taken.started = started;
    taken.failed = failed;
    jobs.record(&core.docs, &taken, Timestamp::now()).await?;
    // A copy's halt goes once its job carries it: the pipeline doesn't replicate the table, and
    // no job can clear the halt of a table gone. It is the halt of a table neither configured
    // nor cached (a table taken out of the config keeps its schema) nor read now.
    //
    // A refused reposition's halt stays while the lake holds the table (DA-SRC-37): the
    // checkpoint names the new server, so no later start from the same server repositions it (a
    // later source change does, and the halt stays all the same), and tracked later the table
    // would skip the new server's changes up to its old marker. A job's copy of it, or the table
    // gone from the lake, ends it.
    for (table, reason) in &recorded_halts {
        if !configured.contains(table)
            && !cached.contains_key(table)
            && !requests.contains(table)
            && !copies.contains_key(table)
            && !cleared.contains(table)
        {
            if refused_reposition(reason)
                && sink_retry(&tries, || Ok(()), || sink.table_state(table))
                    .await?
                    .exists
            {
                core.update(|st| {
                    st.halted.insert(table.clone(), reason.clone());
                });
                continue;
            }
            core.docs.clear_halt(table).await?;
        }
    }
    // A source change moves every table the lake holds onto the new server's positions before
    // the checkpoint that names the server: a restart in between still finds the old one
    // recorded, and repositions them again (DA-SRC-20). Every table the sink holds, not only
    // those resolved or cached now: a job's copy, a table outside the config, would keep the old
    // server's marker and skip the new one's changes when tracked later (DA-SRC-32). A table the
    // sink refuses the reposition of halts (`SINK_REJECTED`) instead of ending every start.
    if matches!(plan, Plan::Fresh(SnapshotReason::SourceChanged)) {
        let in_lake = sink_retry(&tries, || Ok(()), || sink.held_tables()).await?;
        let tables: BTreeSet<&TableRef> = resolved_tables
            .keys()
            .chain(cached.keys())
            .chain(&in_lake)
            .collect();
        for table in tables {
            let identifier = cached
                .get(table)
                .or_else(|| resolved_tables.get(table))
                .map_or(&[][..], |s| s.identifier());
            match commit_empty(core, table, identifier, &at, None, Empty::Reposition).await {
                Ok(true) => {}
                Ok(false) => warnings.push(format!(
                    "table {table}: the lake holds it, but its mirror table records no key and \
                     the pipeline doesn't track it, so its marker stays on the old server; track \
                     it and re-snapshot it before its changes stream"
                )),
                Err(WorkerError::Sink(SinkError::Permanent { reason })) => {
                    let reason = HaltReason::SinkRejected {
                        detail: format!("{REPOSITION_REFUSED}: {reason}"),
                    };
                    core.docs
                        .record_halt(&TableHalt {
                            table: table.clone(),
                            reason: reason.clone(),
                            at: at.clone(),
                            copy: false,
                        })
                        .await?;
                    core.update(|st| {
                        st.halted.insert(table.clone(), reason);
                    });
                }
                Err(e) => return Err(e),
            }
        }
    }
    if let Some(doc) = fresh {
        if core.hooks.at(&HookPoint::SchemasCached) == HookAction::Crash {
            return Err(WorkerError::Crashed(HookPoint::SchemasCached));
        }
        doc.save(&core.docs).await?;
    }
    core.server = server;
    core.update(|st| {
        st.tracked.clone_from(&tracked);
        st.copied = copied;
        warnings.into_iter().for_each(|w| st.warn(w));
    });
    core.tracked = tracked;
    core.known = known;
    core.copies = copies;
    core.drifted = drifted;
    core.dump_only = dump_only;
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_schema::{DataType, Schema};
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        BEFORE_IMAGE_COLUMN, ColumnSchema, ColumnValue, ColumnValueType as V, Row, SchemaChange,
        SchemaDelta, ServerIdentity, SourcePosition, TRUNCATE_OP, log_schema, unchanged_mask_field,
        upsert_schema,
    };
    use data_avalanche_state::{JobCancel, JobTableStatus, PositionDoc, SlotDoc, SnapshotJobDoc};
    use data_avalanche_testkit::{FakeTxn, Method, SinkOp};

    use super::*;
    use crate::decide::KEYLESS_GAP;
    use crate::test_support::{
        Countdown, CrashAt, World, Yaml, accumulator, docs, fast, row, schema, t, txn, wait_until,
    };
    use crate::{Backoff, HookPoint};
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    fn rows(ids: std::ops::RangeInclusive<i64>) -> Vec<Row> {
        ids.map(|id| row(id, "x")).collect()
    }

    fn mode(tables: &str) -> Pipeline {
        let tables = format!("\n      snapshots: {{ {tables} }}");
        Yaml {
            tables: &tables,
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build()
    }

    /// Runs a worker over `w` until `drive` returns, then drains it.
    async fn run<F: Future<Output = ()>>(
        w: &World,
        p: &Pipeline,
        drive: impl FnOnce(watch::Receiver<WorkerStatus>) -> F,
    ) -> (Result<Exit, WorkerError>, WorkerStatus) {
        let (worker, handle) = PipelineWorker::new(p, deps(w), fast());
        let status = handle.status.clone();
        let driver = async move {
            drive(handle.status.clone()).await;
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        let last = status.borrow().clone();
        (end, last)
    }

    async fn streamed(status: &watch::Receiver<WorkerStatus>, w: &World) {
        let end = w.source.wal_end();
        wait_until("the log's end is durable", || {
            let st = status.borrow();
            st.checkpoint.as_ref() == Some(&end) && st.snapshots.is_empty()
        })
        .await;
    }

    async fn slot_lsn(w: &World) -> Lsn {
        w.docs
            .slot()
            .await
            .unwrap()
            .unwrap()
            .doc
            .confirmed_flush_lsn
    }

    #[tokio::test]
    async fn a_first_start_snapshots_and_streams() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=3));
        let (end, st) = run(&w, &mode("mode: initial"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(9, "s")));
            streamed(&status, &w).await;
        })
        .await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert_eq!(w.ids("a"), [1, 2, 3, 9]);
        assert_eq!(w.source.prepares(), [None]);
        let SourcePosition::Pg(end) = w.source.wal_end() else {
            unreachable!()
        };
        assert_eq!(slot_lsn(&w).await, end);
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached, w.source.schema(&t("a")));
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::Completed);
        assert!(st.warnings.is_empty(), "{:?}", st.warnings);
    }

    /// The start counts the sink's columns the source table doesn't have: soft-dropped, kept and
    /// written NULL.
    #[tokio::test]
    async fn the_start_counts_the_sink_columns_the_source_lacks() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let gone = SchemaDelta {
            table: t("a"),
            changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
                "gone",
                V::Text,
                "text",
            ))],
        };
        w.sink.evolve(&t("a"), &gone, 1).await.unwrap();
        let (end, st) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(st.soft_dropped, BTreeMap::from([(t("a"), 1)]));
        assert_eq!(st.tracked, BTreeSet::from([t("a")]), "Phase 0's tables");
    }

    #[tokio::test]
    async fn a_restart_resumes_from_its_checkpoint() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=2));
        let p = mode("mode: initial");
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        let reads = w.source.reads(&t("a"));
        let checkpoint = w.source.wal_end();
        w.source
            .commit(FakeTxn::new().insert(&t("a"), row(5, "while down")));
        let (end, _) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert_eq!(w.source.prepares().last(), Some(&Some(checkpoint)));
        assert_eq!(w.source.reads(&t("a")), reads, "no second snapshot");
        assert_eq!(w.ids("a"), [1, 2, 5]);
    }

    #[tokio::test]
    async fn a_first_start_cut_short_after_the_slot_was_made_starts_over() {
        let w = World::new(&["a"]);
        w.docs.save_slot(&SlotDoc::intent("p_slot")).await.unwrap();
        w.source.prepare(None, &[]).await.unwrap();
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(
            w.source.prepares().last(),
            Some(&Some(SourcePosition::Pg(Lsn(0)))),
            "the intent asks for a new slot"
        );
        assert!(
            st.warnings.is_empty(),
            "a first start, not a gap: {:?}",
            st.warnings
        );
        assert!(!w.docs.slot().await.unwrap().unwrap().doc.is_intent());
    }

    #[tokio::test]
    async fn a_lost_slot_snapshots_again_and_never_warns() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.source.load(&t("b"), rows(1..=2));
        w.source.lose_slot();
        let p = mode("mode: initial, overrides: { public.b: never }");
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2]);
        assert_eq!(w.source.reads(&t("b")), 0);
        assert_eq!(st.warnings.len(), 1, "{:?}", st.warnings);
        assert!(st.warnings[0].contains("public.b") && st.warnings[0].contains("lost"));
        // Data-Flow Phase 0 step 2 §: the gap is in the timeline too, `a`'s snapshot isn't.
        let gaps = w.gaps.recorded();
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert_eq!(gaps[0].0, "public.b");
        assert_eq!(format!("table public.b: {}", gaps[0].1), st.warnings[0]);
    }

    /// The sink learns the source's origin from the preflight before it creates a table (the
    /// Kafka sink's Debezium `source` block needs it at its first append).
    #[tokio::test]
    async fn the_sink_is_told_the_sources_origin_before_it_writes() {
        let w = World::new(&["a"]);
        let origin = data_avalanche_core::SourceOrigin {
            engine: data_avalanche_core::SourceEngine::Mysql,
            server_id: Some(7),
            binlog_base: Some("mysql-bin".into()),
            topics: None,
        };
        w.source.set_origin(Some(origin.clone()));
        w.source.load(&t("a"), rows(1..=2));
        run(&w, &mode("mode: initial"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(9, "s")));
            streamed(&status, &w).await;
        })
        .await
        .0
        .unwrap();
        assert_eq!(w.sink.bound(), Some((origin, 0)), "bound before any table");
        assert_eq!(w.ids("a"), [1, 2, 9]);
    }

    /// A failover to a replica behind the lake (DA-SRC-20): the new server's LSNs sit below the
    /// table's marker, and the guard would skip its changes. The source-change start repositions
    /// the table first, so a change on the new server lands even under `never` (nothing copied).
    #[tokio::test]
    async fn a_source_change_repositions_every_table_before_streaming() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.load(&t("a"), rows(1..=2));
        run(&w, &mode("mode: initial"), async |status| {
            for id in 3..=6 {
                w.source
                    .commit(FakeTxn::new().insert(&t("a"), row(id, "before")));
            }
            streamed(&status, &w).await;
        })
        .await
        .0
        .unwrap();
        let marked = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert!(
            marked
                .committed_position
                .covers(&SourcePosition::Pg(Lsn(0x110)))
                .unwrap(),
            "{marked:?}"
        );
        w.source.fail_over(pg(2), Lsn(0x100));
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(9, "on the new server")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3, 4, 5, 6, 9]);
        let moved = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert!(
            !moved
                .committed_position
                .covers(&marked.committed_position)
                .unwrap(),
            "{moved:?}"
        );
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(2))
        );
        assert!(
            st.warnings
                .iter()
                .any(|w| w.contains("source server changed")),
            "{:?}",
            st.warnings
        );
    }

    /// A failover mid-run whose new server can't serve the slot's position (I-1): the stream ends
    /// with `PositionUnreachable` on another timeline. The reset refuses to make the slot there;
    /// the worker ends with `SourceChanged`, and the rerun (the controller's `Retry`) repositions
    /// every table, so a change on the new server below the old marker lands.
    #[tokio::test]
    async fn a_failover_mid_run_reruns_phase_0_instead_of_resetting_the_slot() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run(&w, &mode("mode: initial"), async |status| {
            for id in 3..=6 {
                w.source
                    .commit(FakeTxn::new().insert(&t("a"), row(id, "before")));
            }
            streamed(&status, &w).await;
            w.source.fail_over(pg(2), Lsn(0x100));
            w.source.lose_slot();
            // Ends when the worker does, or once a reset position would be durable.
            let mut st = status.clone();
            let _ = st
                .wait_for(|s| {
                    s.reconnects >= 1
                        && s.snapshots.is_empty()
                        && s.checkpoint == Some(SourcePosition::Pg(Lsn(0x100)))
                })
                .await;
        })
        .await;
        let end = end.expect_err("the worker ends for a rerun");
        assert!(
            matches!(end, WorkerError::Source(SourceError::SourceChanged(_))),
            "{end:?}"
        );
        assert_eq!(end.recovery(), crate::Recovery::Retry);
        let marked = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(1)),
            "the checkpoint still names the old server"
        );
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(9, "on the new server")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3, 4, 5, 6, 9], "no change skipped");
        let moved = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert!(
            !moved
                .committed_position
                .covers(&marked.committed_position)
                .unwrap(),
            "{moved:?}"
        );
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(2))
        );
        assert!(
            st.warnings
                .iter()
                .any(|w| w.contains("source server changed")),
            "{:?}",
            st.warnings
        );
    }

    /// DA-SRC-33: a start that reaches another server than the checkpoint's tells the source the
    /// lake's highest marker, for it to decide whether its stream continues there; a start on
    /// the checkpoint's server reads no marker for it.
    #[tokio::test]
    async fn a_start_on_another_server_tells_the_source_the_highest_marker() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run(&w, &mode("mode: initial"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(3, "x")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.source.marks(), [None, None], "no server change");
        let checkpoint = w
            .docs
            .slot()
            .await
            .unwrap()
            .unwrap()
            .doc
            .confirmed_flush_lsn;
        let past = SourcePosition::Pg(Lsn(checkpoint.0 + 0x40));
        w.sink.mark_at(&t("a"), past.clone());
        w.source.fail_over(pg(2), Lsn(0x100));
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.source.marks()[2], Some(past));
    }

    /// DA-SRC-33: a promotion the slot followed. The source continues its stream on the new
    /// server: the start resumes, records the new server with the checkpoint (which the stream's
    /// open checks), and streams on; nothing is re-snapshotted.
    #[tokio::test]
    async fn a_promotion_the_slot_followed_resumes_on_the_new_server() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run(&w, &mode("mode: initial"), async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(3, "before")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let read = w.source.reads(&t("a"));
        w.source.promote_following(pg(2));
        let (end, st) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(4, "after")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3, 4]);
        assert_eq!(w.source.reads(&t("a")), read, "nothing re-snapshotted");
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(2))
        );
        assert!(
            !st.warnings
                .iter()
                .any(|w| w.contains("source server changed")),
            "{:?}",
            st.warnings
        );
    }

    /// The same failover under `source_change_action: error`: the reset, on a promoted server of
    /// the same system, replaces nothing and asks a rerun of the start (`SourceChanged`, which
    /// decides whether the stream continues, DA-SRC-33); the checkpoint still names the old
    /// server, and the rerun, whose slot didn't follow, halts with `WAL_SOURCE_CHANGED`.
    #[tokio::test]
    async fn a_failover_mid_run_halts_under_error() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.halt_on_source_change();
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
            w.source.fail_over(pg(2), Lsn(0x100));
            w.source.lose_slot();
            // Until the worker ends (its status closes).
            let mut st = status.clone();
            let _ = tokio::time::timeout(Duration::from_secs(10), st.wait_for(|_| false)).await;
        })
        .await;
        let end = end.expect_err("the worker ends");
        assert!(
            matches!(end, WorkerError::Source(SourceError::SourceChanged(_))),
            "{end:?}"
        );
        assert_eq!(end.recovery(), crate::Recovery::Retry);
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(1))
        );
        let (end, _) = run(&w, &mode("mode: never"), async |_| {}).await;
        let end = end.expect_err("the rerun halts");
        assert_eq!(end.code(), Some("WAL_SOURCE_CHANGED"), "{end:?}");
        assert_eq!(end.recovery(), crate::Recovery::Error);
    }

    /// DA-SRC-33: a reconnect that reaches a promoted server the slot followed, under
    /// `source_change_action: error`: the worker ends with `SourceChanged` instead of halting,
    /// and the rerun's start continues the stream there, nothing re-snapshotted.
    #[tokio::test]
    async fn a_reconnect_to_the_promoted_server_reruns_the_start_which_continues() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.halt_on_source_change();
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run(&w, &mode("mode: initial"), async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(3, "before")));
            streamed(&status, &w).await;
            w.source.promote_following(pg(2));
            w.source.fail(
                Method::Next,
                SourceError::Transient("connection reset".into()),
            );
            // Until the worker ends (its status closes).
            let mut st = status.clone();
            let _ = tokio::time::timeout(Duration::from_secs(10), st.wait_for(|_| false)).await;
        })
        .await;
        let end = end.expect_err("the worker ends");
        assert!(
            matches!(end, WorkerError::Source(SourceError::SourceChanged(_))),
            "{end:?}"
        );
        assert_eq!(end.recovery(), crate::Recovery::Retry);
        let read = w.source.reads(&t("a"));
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(4, "after")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3, 4]);
        assert_eq!(w.source.reads(&t("a")), read, "nothing re-snapshotted");
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(2))
        );
        assert!(st.halted.is_empty(), "{:?}", st.halted);
    }

    /// DA-SRC-33: the highest marker counts the tables the lake holds outside the config too,
    /// and leaves out a marker that doesn't compare (another source kind's).
    #[tokio::test]
    async fn the_highest_marker_counts_held_tables_and_skips_other_dialects() {
        let w = World::new(&["a", "x"]);
        let marked = lake_with_an_untracked_table(&w).await;
        let SourcePosition::Pg(Lsn(at)) = marked.committed_position else {
            unreachable!()
        };
        let past = SourcePosition::Pg(Lsn(at + 0x40));
        w.sink.mark_at(&t("x"), past.clone());
        w.source.fail_over(
            ServerIdentity::Postgres {
                system_identifier: 7,
                timeline: 2,
            },
            Lsn(0x100),
        );
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.source.marks().last(), Some(&Some(past)), "x's marker");

        let w = World::new(&["a", "x"]);
        lake_with_an_untracked_table(&w).await;
        let checkpoint = w
            .docs
            .slot()
            .await
            .unwrap()
            .unwrap()
            .doc
            .confirmed_flush_lsn;
        w.sink
            .mark_at(&t("x"), "binlog:b.000001:4".parse().unwrap());
        w.source.fail_over(
            ServerIdentity::Postgres {
                system_identifier: 7,
                timeline: 2,
            },
            Lsn(0x100),
        );
        let _ = run(&w, &mode("mode: never"), async |_| {}).await;
        assert_eq!(
            w.source.marks().last(),
            Some(&Some(SourcePosition::Pg(checkpoint))),
            "the binlog marker is left out"
        );
    }

    /// A reconnect that reaches another server, with no position lost on the way (the stream's
    /// open reads the server): the worker ends with `SourceChanged`, and the rerun repositions.
    #[tokio::test]
    async fn a_reconnect_to_another_server_reruns_phase_0() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run(&w, &mode("mode: initial"), async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(3, "before")));
            streamed(&status, &w).await;
            w.source.fail_over(pg(2), Lsn(0x100));
            w.source.fail(
                Method::Next,
                SourceError::Transient("connection reset".into()),
            );
            // Until the worker ends (its status closes).
            let mut st = status.clone();
            let _ = tokio::time::timeout(Duration::from_secs(10), st.wait_for(|_| false)).await;
        })
        .await;
        assert!(
            matches!(end, Err(WorkerError::Source(SourceError::SourceChanged(_)))),
            "{end:?}"
        );
        let opened = w.source.opened_at();
        assert!(
            opened.iter().all(|c| c.server == Some(pg(1))),
            "no stream opened on the new server: {opened:?}"
        );
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(9, "on the new server")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3, 9]);
    }

    /// D-M12a.2's crash-repeat (M-10): a crash after the source-change start's resets and before
    /// its checkpoint is saved leaves the old server's checkpoint, so the rerun is a source change
    /// again and repositions every table once more, and the new server's changes land.
    #[tokio::test]
    async fn a_crash_between_the_resets_and_the_checkpoint_repositions_again() {
        let w = World::new(&["a"]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        w.source.load(&t("a"), rows(1..=2));
        run(&w, &mode("mode: initial"), async |status| {
            for id in 3..=6 {
                w.source
                    .commit(FakeTxn::new().insert(&t("a"), row(id, "before")));
            }
            streamed(&status, &w).await;
        })
        .await
        .0
        .unwrap();
        let recorded = w.docs.slot().await.unwrap().unwrap().doc;
        w.source.fail_over(pg(2), Lsn(0x100));
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SchemasCached)));
        let end = run_with(&mode("mode: never"), crashing, async |_| {}).await;
        assert!(
            matches!(end, Err(WorkerError::Crashed(HookPoint::SchemasCached))),
            "{end:?}"
        );
        let first = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert_eq!(
            first.committed_position,
            SourcePosition::Pg(Lsn(0x100)),
            "reset before the crash"
        );
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc,
            recorded,
            "the checkpoint naming the old server is kept"
        );
        // The new server writes on while the pipeline is down: the rerun starts past the first reset.
        w.source
            .commit(FakeTxn::new().insert(&t("a"), row(8, "while down")));
        let again = w.source.wal_end();
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
            let marker = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
            assert_eq!(marker.committed_position, again, "repositioned again");
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(9, "on the new server")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(
            w.source
                .prepared_at()
                .last()
                .and_then(|c| c.clone()?.server),
            Some(pg(1)),
            "the rerun's prepare got the old server's checkpoint"
        );
        // Row 8 came before the rerun's position: under `never` nothing is copied.
        assert_eq!(w.ids("a"), [1, 2, 3, 4, 5, 6, 9]);
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(2))
        );
        assert!(
            st.warnings
                .iter()
                .any(|w| w.contains("source server changed")),
            "{:?}",
            st.warnings
        );
    }

    #[tokio::test]
    async fn a_dump_initial_table_the_sink_has_stops_at_once() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        let deps = WorkerDeps::new(
            Arc::new(w.source.clone()),
            Arc::new(w.sink.clone()),
            w.docs.clone(),
        );
        let (worker, _handle) = PipelineWorker::new(&mode("mode: dump_initial"), deps, fast());
        assert_eq!(worker.run().await.unwrap(), Exit::Dumped);
        assert_eq!(w.source.reads(&t("a")), 0);
        assert!(w.source.opened().len() <= 1);
    }

    /// A `dump_*` table beside streaming ones shows `copied` once it isn't streamed: the
    /// `dump_initial` table the sink has at the start, the `dump_always` one once its snapshot is
    /// durable (D-M13d.5).
    #[tokio::test]
    async fn a_dump_beside_streaming_tables_shows_copied() {
        let w = World::new(&["a", "b", "c"]);
        w.started(&["a", "b", "c"]).await;
        w.source.load(&t("b"), rows(1..=2));
        let p = mode("mode: never, overrides: { public.a: dump_initial, public.b: dump_always }");
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert_eq!(w.ids("b"), [1, 2]);
        assert_eq!(st.copied, BTreeSet::from([t("a"), t("b")]));
        assert_eq!(
            st.tracked,
            BTreeSet::from([t("b"), t("c")]),
            "a never streams"
        );
    }

    #[tokio::test]
    async fn a_dump_always_table_dumps_and_ends() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=3));
        let deps = WorkerDeps::new(
            Arc::new(w.source.clone()),
            Arc::new(w.sink.clone()),
            w.docs.clone(),
        );
        let (worker, _handle) = PipelineWorker::new(&mode("mode: dump_always"), deps, fast());
        assert_eq!(worker.run().await.unwrap(), Exit::Dumped);
        assert_eq!(w.ids("a"), [1, 2, 3]);
    }

    #[tokio::test]
    async fn a_state_of_another_sink_type_is_refused() {
        let w = World::new(&["a"]);
        w.docs.open("p", "iceberg").await.unwrap();
        let (end, _) = run(&w, &mode("mode: never"), async |_| {}).await;
        match end {
            Err(WorkerError::Refused(why)) => assert!(why.contains("sink type"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    /// Phase 0 step 4 (D-M21a.1): `toast_strategy: re_query` on a source that can send an
    /// unchanged value but can't read a row back by key is refused before anything is written.
    #[tokio::test]
    async fn re_query_on_a_source_that_can_t_read_rows_back_is_refused() {
        let w = World::new(&["a"]);
        w.source.replaying();
        let p = Yaml {
            source: "\n      toast_strategy: re_query",
            ..Yaml::default()
        }
        .build();
        let (mut core, _control, _status) = w.core(&p, &[]);
        match start(&mut core, None).await {
            Err(WorkerError::Refused(why)) => assert_eq!(
                why,
                "toast_strategy re_query isn't supported by this source: it can't read rows back by key"
            ),
            other => panic!("{other:?}"),
        }
        assert!(w.docs.slot().await.unwrap().is_none(), "nothing written");
    }

    /// D-M21a.2: a log source's first start replays each table's log up to the position it
    /// starts streaming from, and then streams it; no keyset chunk is read.
    #[tokio::test]
    async fn a_log_source_s_first_start_replays_the_log_then_streams() {
        let w = World::new(&["a"]);
        w.source.replaying();
        w.source.commit(
            FakeTxn::new()
                .insert(&t("a"), row(1, "x"))
                .insert(&t("a"), row(2, "x")),
        );
        w.source.commit(FakeTxn::new().update(&t("a"), row(1, "y")));
        let (end, st) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(9, "s")));
            streamed(&status, &w).await;
        })
        .await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert_eq!(w.ids("a"), [1, 2, 9]);
        assert_eq!(w.text("a", "doc")[0].as_deref(), Some("y"));
        assert_eq!(w.source.reads(&t("a")), 0);
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(
            (doc.status, doc.row_count),
            (SnapshotStatus::Completed, Some(3))
        );
        assert!(st.warnings.is_empty(), "{:?}", st.warnings);
    }

    #[tokio::test]
    async fn an_iceberg_pipeline_is_refused_in_v1() {
        let w = World::new(&["a"]);
        let (mut core, _control, _status) = w.core(&mode("mode: never"), &[]);
        core.settings.sink_kind = SinkKind::Iceberg;
        match start(&mut core, None).await {
            Err(WorkerError::Refused(why)) => assert!(why.contains("v2"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    /// A changelog's job truncate (`commit_empty`) appends one `T` event under the sink table's
    /// upsert columns, also when the table holds the before-image and a mask (whole-branch
    /// review I2): neither is nested in the event's before-image. It is a snapshot log, never
    /// skipped as covered, and stores `(at, no pin)`. A reposition appends nothing and replaces
    /// the marker.
    #[tokio::test]
    async fn a_changelog_truncate_appends_one_event_and_a_reposition_only_the_marker() {
        let w = World::new(&["a"]);
        let (mut core, _control, _status) = w.core(&mode("mode: never"), &["a"]);
        core.settings.write_mode = WriteMode::Changelog;
        let upsert = upsert_schema(&schema("a"));
        let mut held = log_schema(&upsert).fields().to_vec();
        held.push(Arc::new(unchanged_mask_field("doc")));
        let spec = TableSpec {
            table: t("a"),
            schema: Arc::new(Schema::new(held)),
            identifier: vec!["id".into()],
            partition_by: vec![],
        };
        w.sink.ensure_table(&spec).await.unwrap();
        let at = SourcePosition::Pg(Lsn(0x500));
        let (a, key) = (t("a"), ["id".to_owned()]);
        for job in ["j1", "j1", "j2"] {
            let empty = commit_empty(
                &core,
                &a,
                &key,
                &at,
                None,
                Empty::Truncate { job: job.into() },
            );
            assert!(empty.await.unwrap());
        }
        let log = w.sink.log(&t("a"));
        assert_eq!(log.len(), 2, "j1's truncate lands once, j2's after it");
        let names =
            |s: &Schema| -> Vec<String> { s.fields().iter().map(|f| f.name().clone()).collect() };
        for b in &log {
            assert_eq!(b.num_rows(), 1);
            assert_eq!(
                names(&b.schema()),
                [
                    "id",
                    "doc",
                    "_op",
                    "_ts",
                    "_lsn",
                    "_seq",
                    "_source_db",
                    "_pipeline",
                    BEFORE_IMAGE_COLUMN
                ]
            );
            let DataType::Struct(image) = b
                .schema()
                .field_with_name(BEFORE_IMAGE_COLUMN)
                .unwrap()
                .data_type()
                .clone()
            else {
                panic!("the before-image is a struct")
            };
            assert_eq!(names(&Schema::new(image)), ["id", "doc"]);
            let text = |c: &str| {
                b.column_by_name(c)
                    .unwrap()
                    .as_string::<i32>()
                    .value(0)
                    .to_owned()
            };
            assert_eq!(
                (text("_op"), text("_lsn"), text("_seq")),
                (
                    TRUNCATE_OP.to_owned(),
                    "0/4FF".to_owned(),
                    "00000000/000004FF".to_owned()
                )
            );
            assert!(b.column_by_name("id").unwrap().is_null(0));
        }
        let m = w.sink.marker(&t("a")).unwrap();
        let j2 = Some(SnapshotStep::Truncate { job: "j2".into() });
        assert_eq!((m.committed_position, m.pin, m.snapshot), (at, None, j2));

        let back = SourcePosition::Pg(Lsn(0x100));
        let empty = commit_empty(&core, &a, &key, &back, None, Empty::Reposition);
        assert!(empty.await.unwrap());
        assert_eq!(
            w.sink.log(&t("a")).len(),
            2,
            "a reposition appends no event"
        );
        let m = w.sink.marker(&t("a")).unwrap();
        let j2 = Some(SnapshotStep::Truncate { job: "j2".into() });
        assert_eq!((m.committed_position, m.pin, m.snapshot), (back, None, j2));
    }

    /// A changelog pipeline's mode, with `snapshots: { tables }`.
    fn changelog(tables: &str) -> Pipeline {
        let tables = format!("\n      snapshots: {{ {tables} }}");
        Yaml {
            tables: &tables,
            sink: "flush: { seconds: 0 }, write_mode: changelog",
            ..Yaml::default()
        }
        .build()
    }

    /// A changelog table's events as `(_op, id)`, in append order.
    fn events(w: &World, table: &str) -> Vec<(String, i64)> {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        w.sink
            .log(&t(table))
            .iter()
            .flat_map(|b| {
                let ops = b.column_by_name("_op").unwrap().as_string::<i32>();
                let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
                (0..b.num_rows())
                    .map(|i| (ops.value(i).to_owned(), ids.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// DA-SINK-23: a crash after a changelog chunk's append, before its progress is saved. The
    /// restart resumes after the chunk the table holds: each row lands once as `r`. Reading the
    /// chunk again would land it twice, and skipping a re-read chunk would lose row 4, which a
    /// re-read after row 2's delete takes in.
    #[tokio::test]
    async fn a_chunk_appended_before_a_crash_lands_once() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=6));
        let p = changelog("mode: initial, chunk_size: 3");
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SinkCommitted { .. })));
        let end = run_with(&p, crashing, async |_| {
            wait_until("a chunk is appended", || !w.sink.log(&t("a")).is_empty()).await;
        })
        .await;
        assert!(
            matches!(
                end,
                Err(WorkerError::Crashed(HookPoint::SinkCommitted { .. }))
            ),
            "{end:?}"
        );
        let r = |ids: &[i64]| ids.iter().map(|i| ("r".to_owned(), *i)).collect::<Vec<_>>();
        assert_eq!(events(&w, "a"), r(&[1, 2, 3]), "the first chunk landed");
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.cursor, None, "its progress didn't");
        w.source.commit(FakeTxn::new().delete(&t("a"), row(2, "x")));
        let (end, _) = run(&w, &p, async |status| {
            wait_until("the snapshot is done", || {
                let st = status.borrow();
                st.snapshots.is_empty() && st.checkpoint.is_some()
            })
            .await;
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let mut want = r(&[1, 2, 3]);
        want.push(("D".to_owned(), 2));
        want.extend(r(&[4, 5, 6]));
        assert_eq!(events(&w, "a"), want);
    }

    /// DA-SINK-23 for a replay (D-M21a.2): a crash after a replayed chunk's append, before its
    /// progress is saved. The restart resumes the replay after the chunk the table holds: each
    /// event lands once, with its op.
    #[tokio::test]
    async fn a_replay_chunk_appended_before_a_crash_lands_once() {
        let w = World::new(&["a"]);
        w.source.replaying();
        w.source.commit(
            FakeTxn::new()
                .insert(&t("a"), row(1, "x"))
                .insert(&t("a"), row(2, "x"))
                .insert(&t("a"), row(3, "x")),
        );
        w.source.commit(FakeTxn::new().update(&t("a"), row(2, "y")));
        let p = changelog("mode: initial, chunk_size: 2");
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SinkCommitted { .. })));
        let end = run_with(&p, crashing, async |_| {
            wait_until("a chunk is appended", || !w.sink.log(&t("a")).is_empty()).await;
        })
        .await;
        assert!(
            matches!(
                end,
                Err(WorkerError::Crashed(HookPoint::SinkCommitted { .. }))
            ),
            "{end:?}"
        );
        let ev = |e: &[(&str, i64)]| {
            e.iter()
                .map(|(op, id)| ((*op).to_owned(), *id))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            events(&w, "a"),
            ev(&[("I", 1), ("I", 2)]),
            "the first chunk landed"
        );
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.cursor, None, "its progress didn't");
        let (end, _) = run(&w, &p, async |status| {
            wait_until("the snapshot is done", || {
                let st = status.borrow();
                st.snapshots.is_empty() && st.checkpoint.is_some()
            })
            .await;
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(
            events(&w, "a"),
            ev(&[("I", 1), ("I", 2), ("I", 3), ("U", 2)])
        );
    }

    /// A MySQL (GTID) changelog or mirror pipeline `p` over the fake's `public.*`.
    fn mysql_gtid(mode: &str, write_mode: &str) -> Pipeline {
        let tables = format!("\n      snapshots: {{ {mode} }}");
        let sink = format!("flush: {{ seconds: 0 }}{write_mode}");
        Yaml {
            mysql: Some(""),
            tables: &tables,
            sink: &sink,
            ..Yaml::default()
        }
        .build()
    }

    /// A GTID world: the source speaks GTID positions, on a MySQL server, with `a` holding rows
    /// 1 to 6.
    fn gtid_world() -> World {
        let w = World::new(&["a"]);
        w.source.gtid_dialect();
        w.source.set_server(Some(ServerIdentity::Mysql {
            server_uuid: "00000000-0000-0000-0000-000000000001".into(),
        }));
        w.source.load(&t("a"), rows(1..=2));
        w
    }

    /// A table `b` of six rows appears in the source: the next start snapshots it.
    fn add_b(w: &World) {
        w.source.create_table(schema("b"));
        w.source.load(&t("b"), rows(1..=6));
        w.source.report_added(&[t("b")]);
    }

    /// The commit's place the GTID tests report, and its `_seq` text.
    const PLACE: SourceSeq = SourceSeq::Binlog {
        file_index: 3,
        end_log_pos: 880,
        index: 0,
    };
    const PLACE_TEXT: &str = "0000000003:00000000000000000880:0000000000";

    /// A changelog table's events as `(_op, id, _lsn, _seq)`, in append order.
    fn placed(w: &World, table: &str) -> Vec<(String, Option<i64>, String, String)> {
        use arrow_array::types::Int64Type;
        w.sink
            .log(&t(table))
            .iter()
            .flat_map(|b| {
                let text = |c: &str| b.column_by_name(c).unwrap().as_string::<i32>().clone();
                let (ops, lsns, seqs) = (text("_op"), text("_lsn"), text("_seq"));
                let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
                (0..b.num_rows())
                    .map(|i| {
                        (
                            ops.value(i).to_owned(),
                            ids.is_valid(i).then(|| ids.value(i)),
                            lsns.value(i).to_owned(),
                            seqs.value(i).to_owned(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// DA-FLOW-10 on MySQL/MariaDB in GTID mode: the place a stream commit reports travels with the
    /// checkpoint (the position document's `seq`) into a later run, which gives its snapshot rows
    /// (`r`) and a job's `T` that place as `_seq`, and the checkpoint as `_lsn`: after every change
    /// applied up to it, before every later one. Every wire of the chain is pinned by this test:
    /// the commit's `_seq` to the position document (`Job::seq`), the document to the next run
    /// (`resume_seq`) and to a job's start (`at_seq`), and from there to the rows the snapshot
    /// emits (`made_order`).
    #[tokio::test]
    async fn a_gtid_snapshots_rows_and_a_jobs_truncate_stand_at_the_reported_commit() {
        let w = gtid_world();
        let p = mysql_gtid("mode: never, chunk_size: 3", ", write_mode: changelog");
        // A stream commit reports its place.
        let (end, _) = run(&w, &p, async |status| {
            w.source.commit(
                FakeTxn::new()
                    .insert(&t("a"), row(9, "s"))
                    .commit_seq(PLACE),
            );
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let doc = position(&w).await.unwrap();
        assert_eq!(
            doc.seq.as_deref(),
            Some(PLACE_TEXT),
            "the checkpoint's place"
        );
        let at = doc.position.untagged();
        // A later run snapshots the table (chunks of three rows).
        add_b(&w);
        let p = mysql_gtid("mode: initial, chunk_size: 3", ", write_mode: changelog");
        let (end, _) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        let snapshot: Vec<_> = placed(&w, "b")
            .into_iter()
            .filter(|(op, ..)| op == "r")
            .collect();
        assert_eq!(snapshot.len(), 6, "{snapshot:?}");
        for (_, id, lsn, seq) in &snapshot {
            assert_eq!(
                (lsn.as_str(), seq.as_str()),
                (at.as_str(), PLACE_TEXT),
                "row {id:?} stands at the checkpoint"
            );
        }
        assert_eq!(
            position(&w).await.unwrap().seq.as_deref(),
            Some(PLACE_TEXT),
            "a later run's checkpoint keeps the place"
        );
        // A job's truncate on a resume from that checkpoint takes the same place.
        let job = SnapshotJobDoc::new(
            "p~job1".into(),
            vec![t("b")],
            "ops".into(),
            Timestamp::now(),
        )
        .truncating();
        w.docs.create_snapshot_job(&job).await.unwrap();
        let (mut core, _control, _status) = w.core(&p, &["a", "b"]);
        start(&mut core, None).await.unwrap();
        let truncates: Vec<_> = placed(&w, "b")
            .into_iter()
            .filter(|(op, ..)| op == TRUNCATE_OP)
            .collect();
        assert_eq!(
            truncates,
            [(
                TRUNCATE_OP.to_owned(),
                None,
                at.clone(),
                PLACE_TEXT.to_owned()
            )]
        );
    }

    /// The mirror twin of the test above: a mirror pipeline records no `_seq` in its position
    /// document and no run in its snapshot documents, so a 1.2 node reads its state (the rolling
    /// upgrade's gate).
    #[tokio::test]
    async fn a_gtid_mirror_pipeline_records_no_seq_and_no_run() {
        let w = gtid_world();
        let p = mysql_gtid("mode: never, chunk_size: 3", "");
        let (end, _) = run(&w, &p, async |status| {
            w.source.commit(
                FakeTxn::new()
                    .insert(&t("a"), row(9, "s"))
                    .commit_seq(PLACE),
            );
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(position(&w).await.unwrap().seq, None);
        add_b(&w);
        let p = mysql_gtid("mode: initial, chunk_size: 3", "");
        let (end, _) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert_eq!(w.ids("b"), [1, 2, 3, 4, 5, 6]);
        let snap = w.docs.table_snapshot(&t("b")).await.unwrap().unwrap().doc;
        assert_eq!(snap.status, SnapshotStatus::Completed);
        assert_eq!(snap.run, None);
        assert_eq!(position(&w).await.unwrap().seq, None);
    }

    /// DA-SINK-23, a job's `T`: a restart that repeats the job's truncate (it crashed before the
    /// job recorded the table running) finds the table holds it, and appends it once.
    #[tokio::test]
    async fn a_jobs_truncate_repeated_by_a_restart_lands_once() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        let p = changelog("mode: never");
        let (mut core, _control, _status) = w.core(&p, &["a"]);
        start(&mut core, None).await.unwrap();
        let job = SnapshotJobDoc::new(
            "p~job1".into(),
            vec![t("a")],
            "ops".into(),
            Timestamp::now(),
        )
        .truncating();
        w.docs.create_snapshot_job(&job).await.unwrap();
        for _ in 0..2 {
            // The job's start; the second repeats it, as after a crash before the record.
            let (mut core, _control, _status) = w.core(&p, &["a"]);
            start(&mut core, None).await.unwrap();
            w.docs
                .update_snapshot_job("p~job1", |j| {
                    for t in &mut j.tables {
                        t.status = JobTableStatus::Queued;
                    }
                })
                .await
                .unwrap();
        }
        let truncates = events(&w, "a").iter().filter(|(op, _)| op == "T").count();
        assert_eq!(truncates, 1);
        assert_eq!(
            w.sink.skipped_appends(&t("a")),
            1,
            "the second start tried the truncate and the table skipped it as covered"
        );
    }

    /// The fake's table `name`, without its key.
    fn keyless(name: &str) -> TableSchema {
        TableSchema::new(t(name), schema(name).columns().to_vec(), vec![]).unwrap()
    }

    /// M20a: a keyless table in a changelog pipeline is never snapshotted, whatever its mode says:
    /// the rows it held before aren't copied, each change the stream brings is logged, a
    /// duplicate row's included, and the start warns once.
    #[tokio::test]
    async fn a_keyless_table_streams_without_a_snapshot() {
        let w = World::with(vec![keyless("a")]);
        w.source.load(&t("a"), rows(1..=3));
        let p = changelog("mode: initial, chunk_size: 2");
        let (end, st) = run(&w, &p, async |status| {
            w.source.commit(
                FakeTxn::new()
                    .insert(&t("a"), row(4, "x"))
                    .insert(&t("a"), row(4, "x"))
                    .delete(&t("a"), row(4, "x")),
            );
            streamed(&status, &w).await;
        })
        .await;
        assert_eq!(end.unwrap(), Exit::Drained);
        let ev = |op: &str| (op.to_owned(), 4);
        assert_eq!(events(&w, "a"), [ev("I"), ev("I"), ev("D")]);
        assert!(w.docs.table_snapshot(&t("a")).await.unwrap().is_none());
        let warned: Vec<&String> = st
            .warnings
            .iter()
            .filter(|w| w.contains(KEYLESS_NOT_COPIED))
            .collect();
        assert_eq!(warned.len(), 1, "{:?}", st.warnings);
        assert!(warned[0].starts_with("table public.a: "), "{}", warned[0]);
    }

    /// M20a: a truncating job that asks for a keyless table fails it, and neither empties nor
    /// copies it, in the config or outside it; the job's keyed table is copied.
    #[tokio::test]
    async fn a_job_fails_a_keyless_table_without_emptying_it() {
        let w = World::with(vec![keyless("a"), schema("b"), keyless("c")]);
        w.started(&["a", "b"]).await;
        w.source.load(&t("b"), rows(1..=2));
        // `c` is outside the config: a job's copy, described by name.
        w.source.outside_config(&t("c"));
        let p = changelog("mode: never");
        let job = SnapshotJobDoc::new(
            "p~job1".into(),
            vec![t("a"), t("b"), t("c")],
            "ops".into(),
            Timestamp::now(),
        )
        .truncating();
        w.docs.create_snapshot_job(&job).await.unwrap();
        let (end, _) = run(&w, &p, async |status| {
            wait_until("b is copied", || events(&w, "b").len() == 3).await;
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(events(&w, "a").is_empty(), "no T and no r");
        let j = w.docs.snapshot_job("p~job1").await.unwrap().unwrap().doc;
        let a = j.tables.iter().find(|x| x.table == t("a")).unwrap();
        assert_eq!(a.status, JobTableStatus::Failed);
        assert_eq!(a.error.as_deref(), Some(KEYLESS_NOT_COPIED));
        let c = j.tables.iter().find(|x| x.table == t("c")).unwrap();
        assert_eq!(c.status, JobTableStatus::Failed);
        assert_eq!(c.error.as_deref(), Some(KEYLESS_NOT_COPIED));
        assert!(w.sink.log(&t("c")).is_empty(), "no sink table written");
        // The keyed table's copy ran; the owner's controller sees its job table to its end.
        let b = j.tables.iter().find(|x| x.table == t("b")).unwrap();
        assert_eq!(b.status, JobTableStatus::Running);
        let b_ops: Vec<String> = events(&w, "b").into_iter().map(|(op, _)| op).collect();
        assert_eq!(b_ops, ["T", "r", "r"]);
    }

    /// M20a (S-M20a.5): a truncating job that asks for a halted keyless table which resolves now
    /// clears its halt: the table is baselined to the catalog's (a new source id included) and
    /// streams from this start, but is neither copied nor emptied, and the job fails it.
    #[tokio::test]
    async fn a_job_clears_a_keyless_tables_halt_and_streams_it_without_a_copy() {
        let w = World::with(vec![keyless("a")]);
        w.started(&["a"]).await;
        let old = w.source.schema(&t("a"));
        w.docs
            .record_halt(&TableHalt {
                table: t("a"),
                reason: HaltReason::NotReplicable {
                    reason: "no usable identity".into(),
                },
                at: w.source.wal_end(),
                copy: false,
            })
            .await
            .unwrap();
        // Created again while it was halted: a new source id, and rows a copy would read.
        w.source.drop_table(&t("a"));
        w.source.create_table(keyless("a"));
        w.source.load(&t("a"), rows(1..=2));
        let job = SnapshotJobDoc::new(
            "p~job1".into(),
            vec![t("a")],
            "ops".into(),
            Timestamp::now(),
        )
        .truncating();
        w.docs.create_snapshot_job(&job).await.unwrap();
        let (end, st) = run(&w, &changelog("mode: initial"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(3, "x")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        assert!(w.docs.halts().await.unwrap().tables.is_empty());
        assert_eq!(events(&w, "a"), [("I".to_owned(), 3)], "no T and no r");
        assert!(w.docs.table_snapshot(&t("a")).await.unwrap().is_none());
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached, w.source.schema(&t("a")));
        assert_ne!(cached.source_id(), old.source_id());
        let j = w.docs.snapshot_job("p~job1").await.unwrap().unwrap().doc;
        let a = &j.tables[0];
        assert_eq!(a.status, JobTableStatus::Failed);
        assert_eq!(a.error.as_deref(), Some(KEYLESS_HALT_CLEARED));
        assert_eq!(a.from_halt.as_deref(), Some("TABLE_NOT_REPLICABLE"));
    }

    /// M20a (D-M13c.2's crash window): a start noted the keyless table's halt on its job and
    /// cleared it, then crashed before recording the job. The restart no longer sees the halt,
    /// but the job's note keeps the halt's text: the table fails with `KEYLESS_HALT_CLEARED`.
    #[tokio::test]
    async fn a_restart_after_a_keyless_halt_is_cleared_keeps_the_halt_text() {
        let w = World::with(vec![keyless("a")]);
        w.started(&["a"]).await;
        let job = SnapshotJobDoc::new(
            "p~job1".into(),
            vec![t("a")],
            "ops".into(),
            Timestamp::now(),
        );
        w.docs.create_snapshot_job(&job).await.unwrap();
        // The crashed start: the halt noted on the job, then cleared; the job not recorded.
        w.docs
            .update_snapshot_job("p~job1", |j| {
                j.tables[0].from_halt = Some("TABLE_NOT_REPLICABLE".into());
            })
            .await
            .unwrap();
        assert!(w.docs.halts().await.unwrap().tables.is_empty());
        let (end, _) = run(&w, &changelog("mode: initial"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let j = w.docs.snapshot_job("p~job1").await.unwrap().unwrap().doc;
        let a = &j.tables[0];
        assert_eq!(a.status, JobTableStatus::Failed);
        assert_eq!(a.error.as_deref(), Some(KEYLESS_HALT_CLEARED));
        assert_eq!(a.from_halt.as_deref(), Some("TABLE_NOT_REPLICABLE"));
    }

    /// M20a: a source change repositions a keyless changelog table too (DA-SRC-20): its sink table
    /// records no key, but its marker moves to the new server's position, so a change there below
    /// the old marker lands after the old events, and the start doesn't call it untracked.
    #[tokio::test]
    async fn a_source_change_repositions_a_keyless_log() {
        let w = World::with(vec![keyless("a")]);
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.set_server(Some(pg(1)));
        run(&w, &changelog("mode: initial"), async |status| {
            for id in 3..=6 {
                w.source
                    .commit(FakeTxn::new().insert(&t("a"), row(id, "before")));
            }
            streamed(&status, &w).await;
        })
        .await
        .0
        .unwrap();
        let marked = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        w.source.fail_over(pg(2), Lsn(0x100));
        let (end, st) = run(&w, &changelog("mode: never"), async |status| {
            streamed(&status, &w).await;
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(9, "on the new server")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let ev = |id| ("I".to_owned(), id);
        assert_eq!(events(&w, "a"), [ev(3), ev(4), ev(5), ev(6), ev(9)]);
        let moved = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert!(
            !moved
                .committed_position
                .covers(&marked.committed_position)
                .unwrap(),
            "{moved:?}"
        );
        assert_eq!(
            w.docs.slot().await.unwrap().unwrap().doc.server,
            Some(pg(2))
        );
        assert!(
            !st.warnings.iter().any(|w| w.contains("re-snapshot it")),
            "{:?}",
            st.warnings
        );
    }

    /// M20a: a keyless `dump_*` table copies nothing, so it isn't listed `copied`; a keyed dump
    /// beside it is.
    #[tokio::test]
    async fn a_keyless_dump_isnt_listed_copied() {
        let w = World::with(vec![keyless("a"), schema("b"), schema("c")]);
        w.source.load(&t("a"), rows(1..=2));
        w.source.load(&t("b"), rows(1..=2));
        let p =
            changelog("mode: never, overrides: { public.a: dump_always, public.b: dump_always }");
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert!(events(&w, "a").is_empty());
        assert_eq!(st.copied, BTreeSet::from([t("b")]));
        assert_eq!(
            st.tracked,
            BTreeSet::from([t("b"), t("c")]),
            "a never streams"
        );
    }

    /// S-M20a.6, the run that dumps `a` while `b` streams: `a` is dumped from rows 1-2, then a
    /// change of `a` streams past it, stopped, and a change of `b` lands. Returns the first run's
    /// reads of `a`.
    async fn dump_a_beside_b(w: &World, p: &Pipeline) -> usize {
        w.source.load(&t("a"), rows(1..=2));
        let (end, st) = run(w, p, async |status| {
            wait_until("a is dumped", || status.borrow().copied.contains(&t("a"))).await;
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(7, "while stopped")));
            w.source.commit(FakeTxn::new().insert(&t("b"), row(1, "b")));
            streamed(&status, w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(st.copied, BTreeSet::from([t("a")]));
        assert_eq!(w.ids("a"), [1, 2], "row 7 passed while a was stopped");
        assert_eq!(
            w.docs.dumps().await.unwrap().tables,
            [t("a")],
            "the dump is recorded"
        );
        w.source.reads(&t("a"))
    }

    const DUMPED_A: &str = "mode: never, overrides: { public.a: dump_initial }";

    /// S-M20a.6 (Data-Flow Phase 0 step 2 ‡): a table a dump mode copied, switched to `initial`,
    /// has no confirmed offset: it is snapshotted again, and the sink holds every source row,
    /// the change the stream passed while it was stopped included.
    #[tokio::test]
    async fn a_dumped_table_switched_to_initial_is_snapshotted() {
        let w = World::new(&["a", "b"]);
        let reads = dump_a_beside_b(&w, &mode(DUMPED_A)).await;
        w.source
            .commit(FakeTxn::new().insert(&t("a"), row(8, "while down")));
        let (end, st) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(w.source.reads(&t("a")) > reads, "snapshotted again");
        assert_eq!(w.ids("a"), [1, 2, 7, 8]);
        assert!(st.warnings.is_empty(), "{:?}", st.warnings);
        assert!(w.gaps.recorded().is_empty(), "copied again: no gap");
    }

    /// S-M20a.6: switched to `never`, the dumped table streams, and the start warns that its
    /// changes before now are missing.
    #[tokio::test]
    async fn a_dumped_table_switched_to_never_is_warned() {
        let w = World::new(&["a", "b"]);
        let reads = dump_a_beside_b(&w, &mode(DUMPED_A)).await;
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(9, "streamed")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.source.reads(&t("a")), reads, "no snapshot");
        assert_eq!(w.ids("a"), [1, 2, 9]);
        assert_eq!(
            st.warnings,
            [
                "table public.a: the table wasn't streamed since an earlier start (a dump mode \
              copied it, or the config left it out), and snapshot mode never takes no snapshot: \
              changes before now are missing; snapshot the table on demand"
            ]
        );
        assert!(w.docs.dumps().await.unwrap().tables.is_empty());
        assert_eq!(
            w.gaps.recorded(),
            [("public.a".to_owned(), NEVER_DUMPED_A.to_owned())],
            "the gap is in the timeline"
        );
    }

    /// `a`'s gap under `never` after [`dump_a_beside_b`], as the timeline records it.
    const NEVER_DUMPED_A: &str = "the table wasn't streamed since an earlier start (a dump mode \
              copied it, or the config left it out), and snapshot mode never takes no snapshot: \
              changes before now are missing; snapshot the table on demand";

    /// DA-SNAP-26 (Data-Flow Phase 0 step 2 §): a start that records `a`'s gap and dies at its
    /// `dumps.json` write leaves `a` in the file, so the next start warns and records it again:
    /// the warning repeats, and isn't lost.
    #[tokio::test]
    async fn a_crash_after_the_gap_is_recorded_records_it_again() {
        let w = World::new(&["a", "b"]);
        dump_a_beside_b(&w, &mode(DUMPED_A)).await;
        w.store.fail_writes(data_avalanche_state::DUMPS_KEY, 1);
        let (end, _) = run(&w, &mode("mode: never"), async |_| {}).await;
        assert!(end.is_err(), "the start fails at the dumps write");
        assert_eq!(w.gaps.recorded().len(), 1, "recorded before the write");
        assert_eq!(w.docs.dumps().await.unwrap().tables, [t("a")]);
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(st.warnings, [format!("table public.a: {NEVER_DUMPED_A}")]);
        let a = ("public.a".to_owned(), NEVER_DUMPED_A.to_owned());
        assert_eq!(w.gaps.recorded(), [a.clone(), a], "recorded again");
        assert!(w.docs.dumps().await.unwrap().tables.is_empty());
    }

    /// DA-SNAP-26: a gap the timeline can't record fails the start before it persists anything
    /// it decided: `a` stays in `dumps.json`, and the start after it records the gap.
    #[tokio::test]
    async fn a_gap_the_timeline_refuses_fails_the_start_before_its_writes() {
        let w = World::new(&["a", "b"]);
        dump_a_beside_b(&w, &mode(DUMPED_A)).await;
        w.gaps.fail(1);
        let (end, _) = run(&w, &mode("mode: never"), async |_| {}).await;
        assert!(
            matches!(end, Err(WorkerError::State(_))),
            "a state error, retried: {end:?}"
        );
        assert!(w.gaps.recorded().is_empty());
        assert_eq!(w.docs.dumps().await.unwrap().tables, [t("a")], "kept");
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(
            w.gaps.recorded(),
            [("public.a".to_owned(), NEVER_DUMPED_A.to_owned())]
        );
        assert!(w.docs.dumps().await.unwrap().tables.is_empty());
    }

    /// S-M20a.6: a keyless table a dump mode stopped, streamed under another mode, isn't copied
    /// and is warned of its gap.
    #[tokio::test]
    async fn a_keyless_dump_switched_to_streaming_is_warned_of_the_gap() {
        let w = World::with(vec![keyless("a"), schema("b")]);
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run(&w, &changelog(DUMPED_A), async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(7, "while stopped")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(events(&w, "a").is_empty());
        assert_eq!(w.docs.dumps().await.unwrap().tables, [t("a")]);
        for snapshots in ["mode: initial", "mode: never"] {
            let (end, st) = run(&w, &changelog(snapshots), async |status| {
                streamed(&status, &w).await;
            })
            .await;
            end.unwrap();
            if snapshots == "mode: initial" {
                assert_eq!(
                    st.warnings,
                    [format!("table public.a: {KEYLESS_GAP}")],
                    "{snapshots}"
                );
                assert_eq!(
                    w.gaps.recorded(),
                    [("public.a".to_owned(), KEYLESS_GAP.to_owned())],
                    "the gap is in the timeline"
                );
                assert!(w.docs.dumps().await.unwrap().tables.is_empty());
            } else {
                assert!(st.warnings.is_empty(), "{snapshots}: {:?}", st.warnings);
            }
        }
        assert_eq!(w.source.reads(&t("a")), 0, "never copied");
    }

    /// S-M20a.6: a start switching a dumped table to `initial` that dies at its `dumps.json`
    /// write has written the table's `in_progress` snapshot document before, so the next start
    /// snapshots it. The write moved above the requests would lose the table silently.
    #[tokio::test]
    async fn a_crash_after_dumps_is_written_still_snapshots_the_switched_table() {
        let w = World::new(&["a", "b"]);
        dump_a_beside_b(&w, &mode(DUMPED_A)).await;
        let reads = w.source.reads(&t("a"));
        w.store.fail_writes(data_avalanche_state::DUMPS_KEY, 1);
        let (end, _) = run(&w, &mode("mode: initial"), async |_| {}).await;
        assert!(end.is_err(), "the start fails at the dumps write");
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::InProgress, "requested first");
        let (end, st) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(w.source.reads(&t("a")) > reads, "snapshotted");
        assert_eq!(w.ids("a"), [1, 2, 7]);
        assert!(st.warnings.is_empty(), "{:?}", st.warnings);
    }

    /// S-M20a.6: the first start that streams a dumped table drops it from `dumps.json`, so a
    /// later start under `initial` doesn't snapshot it again.
    #[tokio::test]
    async fn a_dumped_table_leaves_dumps_once_streamed() {
        let w = World::new(&["a", "b"]);
        dump_a_beside_b(&w, &mode(DUMPED_A)).await;
        let p = mode("mode: initial");
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        assert!(w.docs.dumps().await.unwrap().tables.is_empty());
        let reads = w.source.reads(&t("a"));
        let (end, st) = run(&w, &p, async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(9, "streamed")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.source.reads(&t("a")), reads, "not snapshotted again");
        assert_eq!(w.ids("a"), [1, 2, 7, 9]);
        assert!(st.warnings.is_empty(), "{:?}", st.warnings);
    }

    /// M20a: a job table already running for a table that is keyless now fails at the next
    /// start, its copy not resumed, and the table streams on.
    #[tokio::test]
    async fn a_running_job_table_that_is_keyless_fails_without_a_copy() {
        let w = World::with(vec![keyless("a")]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        let mut job = SnapshotJobDoc::new(
            "p~job1".into(),
            vec![t("a")],
            "ops".into(),
            Timestamp::now(),
        );
        job.tables[0].status = JobTableStatus::Running;
        job.settle(Timestamp::now());
        w.docs.create_snapshot_job(&job).await.unwrap();
        let (end, _) = run(&w, &changelog("mode: never"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(3, "x")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(events(&w, "a"), [("I".to_owned(), 3)], "no r");
        let j = w.docs.snapshot_job("p~job1").await.unwrap().unwrap().doc;
        assert_eq!(j.tables[0].status, JobTableStatus::Failed);
        assert_eq!(j.tables[0].error.as_deref(), Some(KEYLESS_NOT_COPIED));
    }

    #[tokio::test]
    async fn a_changelog_pipeline_is_refused_by_a_sink_that_doesnt_append() {
        let w = World::new(&["a"]);
        let (mut core, _control, _status) = w.core(&mode("mode: never"), &[]);
        core.settings.write_mode = WriteMode::Changelog;
        core.sink = Arc::new(w.sink.clone().mirror_only());
        match start(&mut core, None).await {
            Err(WorkerError::Refused(why)) => {
                assert!(why.contains("write mode Changelog"), "{why}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn a_table_dropped_while_down_halts() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        w.source.drop_table(&t("b"));
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(st.halted.get(&t("b")), Some(&HaltReason::TableDropped));
        assert_eq!(w.docs.halts().await.unwrap().tables[0].table, t("b"));
    }

    /// A rescan's warnings reach the status from Phase 0's rescan of the tables gone from the
    /// source's list (DA-SRC-36).
    #[tokio::test]
    async fn a_gone_tables_rescan_warnings_reach_the_status() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        w.source.drop_table(&t("b"));
        w.source
            .set_rescan_warnings(vec!["table public.b: maybe hidden".into()]);
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(st.halted.get(&t("b")), Some(&HaltReason::TableDropped));
        assert!(
            st.warnings
                .iter()
                .any(|m| m == "table public.b: maybe hidden"),
            "{:?}",
            st.warnings
        );
    }

    #[tokio::test]
    async fn a_table_created_again_while_down_halts() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.drop_table(&t("a"));
        w.source.create_table(crate::test_support::schema("a"));
        let (end, st) = run(&w, &mode("mode: never"), async |_| {}).await;
        end.unwrap();
        assert_eq!(st.halted.get(&t("a")), Some(&HaltReason::TableDropped));
    }

    #[tokio::test]
    async fn a_transient_failure_reopens_the_stream() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&status, &w).await;
            w.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
            w.source.commit(FakeTxn::new().insert(&t("a"), row(2, "x")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2]);
        assert_eq!(w.source.opened().len(), 2);
        assert_eq!(st.reconnects, 1);
    }

    /// A pause that arrives between sessions (the reconnect's backoff) holds the next session as
    /// it opens; a resume reads again.
    #[tokio::test]
    async fn a_pause_during_a_reconnect_parks_the_next_session() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let tuning = Tuning {
            source_backoff: Backoff {
                first: Duration::from_millis(300),
                max: Duration::from_millis(300),
            },
            ..fast()
        };
        let (worker, handle) = PipelineWorker::new(&mode("mode: never"), deps(&w), tuning);
        let driver = async {
            w.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
            wait_until("reconnecting", || {
                matches!(handle.status.borrow().phase, Phase::Reconnecting { .. })
            })
            .await;
            handle.control.send(Command::Pause);
            wait_until("the next session parks", || {
                handle.status.borrow().phase == Phase::Paused
            })
            .await;
            assert_eq!(w.source.opened().len(), 2, "a new session, parked");
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(w.ids("a").is_empty(), "nothing is read while paused");
            handle.control.send(Command::Resume);
            wait_until("the row lands", || w.ids("a") == [1]).await;
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
    }

    /// A busy slot whose other reader can't be ended (the end itself fails, here "permission
    /// denied") is retried for a while, then the worker gives up.
    #[tokio::test]
    async fn a_busy_slot_is_retried_for_a_while() {
        let denied = || SourceError::Permanent("permission denied to terminate process".into());
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.fail(Method::EndOtherReader, denied());
        for _ in 0..3 {
            w.source
                .fail(Method::OpenStream, SourceError::Contended("active".into()));
        }
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1]);

        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.fail(Method::EndOtherReader, denied());
        for _ in 0..10_000 {
            w.source
                .fail(Method::OpenStream, SourceError::Contended("active".into()));
        }
        let (end, st) = run(&w, &mode("mode: never"), async |_| {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::Contended { .. })), "{end:?}");
        assert!(
            st.warnings.iter().any(|m| m.contains("couldn't end")
                && m.contains("permission denied to terminate process")),
            "{:?}",
            st.warnings
        );
        assert_eq!(w.source.readers_ended(), 0);
    }

    /// DA-SRC-28: under the lease, the slot's other reader is stale (a holder that stopped
    /// without closing its connection, or this node's own dropped session). The worker ends it
    /// instead of waiting out `wal_sender_timeout`, and warns.
    #[tokio::test]
    async fn a_busy_slot_s_stale_reader_is_ended() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        for _ in 0..10_000 {
            w.source.fail(
                Method::OpenStream,
                SourceError::Contended("replication slot \"s\" is active for PID 7".into()),
            );
        }
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1]);
        assert_eq!(w.source.readers_ended(), 1);
        assert!(
            st.warnings
                .iter()
                .any(|m| m.contains("ended the stream position's other reader")
                    && m.contains("active for PID 7")),
            "{:?}",
            st.warnings
        );
    }

    /// The stale reader is ended at most once a term: an ended reader that comes back (a second
    /// holder that believes it holds the lease) is waited out, not ended again.
    #[tokio::test]
    async fn an_ended_reader_that_comes_back_is_not_ended_again() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        for _ in 0..10_000 {
            w.source
                .fail(Method::OpenStream, SourceError::Contended("active".into()));
        }
        let end = run_with(&mode("mode: never"), deps(&w), async |h| {
            streamed(&h.status, &w).await;
            assert_eq!(w.source.readers_ended(), 1);
            for _ in 0..10_000 {
                w.source
                    .fail(Method::OpenStream, SourceError::Contended("active".into()));
            }
            w.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
            let mut st = h.status.clone();
            let _ = tokio::time::timeout(Duration::from_secs(5), st.wait_for(|_| false)).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::Contended { .. })), "{end:?}");
        assert_eq!(w.source.readers_ended(), 1);
    }

    /// A worker whose lease lapsed ends no reader: the other reader may be the new holder's.
    #[tokio::test]
    async fn a_worker_without_its_lease_ends_no_reader() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let guard = Arc::new(crate::test_support::Switch::default());
        let mut d = deps(&w);
        d.guard = guard.clone();
        let end = run_with(&mode("mode: never"), d, async |h| {
            streamed(&h.status, &w).await;
            guard.0.store(true, std::sync::atomic::Ordering::SeqCst);
            for _ in 0..10_000 {
                w.source
                    .fail(Method::OpenStream, SourceError::Contended("active".into()));
            }
            w.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
            let mut st = h.status.clone();
            let _ = tokio::time::timeout(Duration::from_secs(5), st.wait_for(|_| false)).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::Contended { .. })), "{end:?}");
        assert_eq!(w.source.readers_ended(), 0);
    }

    /// A source error that ends the worker is no reconnect: neither a permanent one nor a busy
    /// slot past its window counts toward `reconnects`.
    #[tokio::test]
    async fn a_fatal_source_error_counts_no_reconnect() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.fail(
            Method::OpenStream,
            SourceError::Permanent("permission denied".into()),
        );
        let (end, st) = run(&w, &mode("mode: never"), async |_| {}).await;
        assert!(
            matches!(end, Err(WorkerError::Source(SourceError::Permanent(_)))),
            "{end:?}"
        );
        assert_eq!(st.reconnects, 0);

        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source
            .fail(Method::OpenStream, SourceError::Contended("active".into()));
        let tuning = Tuning {
            contended_window: Duration::ZERO,
            ..fast()
        };
        let (worker, handle) = PipelineWorker::new(&mode("mode: never"), deps(&w), tuning);
        let end = worker.run().await;
        assert!(matches!(end, Err(WorkerError::Contended { .. })), "{end:?}");
        assert_eq!(handle.status.borrow().reconnects, 0);
    }

    /// DA-OBS-8: a reconnect starts a session that has read nothing and holds nothing pending.
    /// The count comes with a cleared frontier and pending start, so the owner's lag never takes
    /// the old session's frontier as the new one's.
    #[tokio::test]
    async fn a_reconnect_clears_the_frontier_and_the_pending_start() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let p = Yaml {
            sink: "flush: { seconds: 3600 }",
            ..Yaml::default()
        }
        .build();
        let end = run_with(&p, deps(&w), async |h| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            wait_until("a change read and pending", || {
                let st = h.status.borrow();
                st.read.is_some() && st.unsynced_since_micros.is_some()
            })
            .await;
            for _ in 0..10_000 {
                w.source
                    .fail(Method::OpenStream, SourceError::Transient("refused".into()));
            }
            w.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
            wait_until("a reconnect", || h.status.borrow().reconnects >= 1).await;
            let st = h.status.borrow().clone();
            assert_eq!(st.read, None, "the new session has read nothing");
            assert_eq!(st.unsynced_since_micros, None, "nor holds anything pending");
            // What lake readers lack stays known: the old session's pending change.
            assert!(st.pending_since_micros().is_some(), "{st:?}");
        })
        .await;
        assert!(end.is_ok(), "{end:?}");
    }

    /// S-M13d.3: a stream with nothing pending says when it last was. A reconnect keeps that
    /// time: through the outage lake readers see the lake as of then.
    #[tokio::test]
    async fn a_caught_up_stream_says_when_and_a_reconnect_keeps_it() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let p = Yaml {
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build();
        let end = run_with(&p, deps(&w), async |h| {
            let before = Timestamp::now();
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            wait_until("the change durable, nothing pending", || {
                let st = h.status.borrow();
                st.rows_read.insert == 1
                    && st.unsynced_since_micros.is_none()
                    && st.caught_up_at.is_some_and(|at| at >= before)
            })
            .await;
            for _ in 0..10_000 {
                w.source
                    .fail(Method::OpenStream, SourceError::Transient("refused".into()));
            }
            w.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
            wait_until("a reconnect", || h.status.borrow().reconnects >= 1).await;
            let kept = h.status.borrow().caught_up_at;
            assert!(kept.is_some_and(|at| at >= before), "{kept:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
            let st = h.status.borrow().clone();
            assert!(
                matches!(st.phase, Phase::Reconnecting { .. }),
                "{:?}",
                st.phase
            );
            assert_eq!(
                st.caught_up_at, kept,
                "kept through the outage, and not moved"
            );
        })
        .await;
        assert!(end.is_ok(), "{end:?}");
    }

    /// A busy slot's reconnect is counted with its reason, as a transient failure's is: the
    /// owner logs a reconnect by the `Reconnecting` phase beside the count.
    #[tokio::test(start_paused = true)]
    async fn a_busy_slot_reconnect_reports_its_reason() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.fail(
            Method::OpenStream,
            SourceError::Contended("replication slot \"s\" is active for PID 7".into()),
        );
        let tuning = Tuning {
            source_backoff: Backoff {
                first: Duration::from_secs(10),
                max: Duration::from_secs(10),
            },
            ..fast()
        };
        let (worker, handle) = PipelineWorker::new(&mode("mode: never"), deps(&w), tuning);
        let driver = async {
            wait_until("one reconnect", || handle.status.borrow().reconnects == 1).await;
            match &handle.status.borrow().phase {
                Phase::Reconnecting { error } => {
                    assert!(error.contains("held by another reader"), "{error}");
                    assert!(error.contains("active for PID 7"), "{error}");
                }
                other => panic!("{other:?}"),
            }
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
    }

    #[tokio::test]
    async fn a_position_lost_while_running_is_replaced_and_snapshotted() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=2));
        let (end, st) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
            let reads = w.source.reads(&t("a"));
            w.source.lose_slot();
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(7, "lost")));
            wait_until("the table is snapshotted again", || {
                w.source.reads(&t("a")) > reads
            })
            .await;
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(
            w.ids("a"),
            [1, 2, 7],
            "the snapshot brings back what the stream lost"
        );
        assert!(
            st.warnings
                .iter()
                .any(|w| w.contains("lost the stream position"))
        );
    }

    /// [`run`] with a heartbeat of 5 ms, over a source that looks for added tables.
    async fn run_looking<F: Future<Output = ()>>(
        w: &World,
        p: &Pipeline,
        drive: impl FnOnce(WorkerHandle) -> F,
    ) -> (Result<Exit, WorkerError>, WorkerStatus) {
        w.source.look_for_tables();
        let (mut worker, handle) = PipelineWorker::new(p, deps(w), fast());
        worker.core.settings.heartbeat = Duration::from_millis(5);
        let status = handle.status.clone();
        let driver = async move {
            drive(handle.clone()).await;
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        let last = status.borrow().clone();
        (end, last)
    }

    /// DA-SRC-45: a table the source gained while streaming is taken by a rerun of the start: it
    /// is copied and streamed, the table before it isn't copied again, no reconnect is counted,
    /// and once taken it reruns nothing more.
    #[tokio::test]
    async fn a_table_added_while_streaming_is_taken_without_a_restart() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=2));
        let (end, st) = run_looking(&w, &mode("mode: initial"), async |h| {
            streamed(&h.status, &w).await;
            let reads = w.source.reads(&t("a"));
            w.source.create_table(schema("b"));
            w.source.load(&t("b"), rows(1..=3));
            w.source.commit(FakeTxn::new().insert(&t("a"), row(3, "s")));
            wait_until("b is tracked", || {
                h.status.borrow().tracked.contains(&t("b"))
            })
            .await;
            w.source.commit(FakeTxn::new().insert(&t("b"), row(9, "s")));
            streamed(&h.status, &w).await;
            assert_eq!(w.source.reads(&t("a")), reads, "a isn't copied again");
            let starts = w.source.prepares().len();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(w.source.prepares().len(), starts, "nothing more to take");
            assert_eq!(starts, 2, "the first start and the rerun");
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3]);
        assert_eq!(w.ids("b"), [1, 2, 3, 9]);
        assert_eq!(st.reconnects, 0);
    }

    /// D-M21j.4: `always` copies at the pipeline's start, not at a rerun for an added table: the
    /// table before it isn't copied again, and the added one is copied.
    #[tokio::test]
    async fn always_copies_only_the_added_table_at_a_rerun() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=2));
        let (end, _) = run_looking(&w, &mode("mode: always"), async |h| {
            streamed(&h.status, &w).await;
            let reads = w.source.reads(&t("a"));
            w.source.create_table(schema("b"));
            w.source.load(&t("b"), rows(1..=3));
            wait_until("b is copied", || w.ids("b") == [1, 2, 3]).await;
            streamed(&h.status, &w).await;
            assert_eq!(w.source.reads(&t("a")), reads, "a isn't copied again");
        })
        .await;
        end.unwrap();
    }

    /// A paused pipeline takes no table; resumed, it does. A look that fails is tried again at
    /// the next heartbeat, the stream going on.
    #[tokio::test]
    async fn an_added_table_waits_for_a_resume_and_outlives_a_failed_look() {
        let w = World::new(&["a"]);
        let (end, st) = run_looking(&w, &mode("mode: initial"), async |h| {
            streamed(&h.status, &w).await;
            h.control.send(Command::Pause);
            wait_until("paused", || h.status.borrow().phase == Phase::Paused).await;
            w.source.create_table(schema("b"));
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(w.source.prepares().len(), 1, "paused: no rerun");
            w.source.fail(
                Method::AddedTables,
                SourceError::Transient("no answer".into()),
            );
            h.control.send(Command::Resume);
            wait_until("b is tracked", || {
                h.status.borrow().tracked.contains(&t("b"))
            })
            .await;
            streamed(&h.status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(st.reconnects, 0);
    }

    /// D-M21j.4: `dump_always` dumps at the pipeline's start, not at a rerun for an added table.
    #[tokio::test]
    async fn dump_always_doesn_t_dump_again_at_a_rerun() {
        let w = World::new(&["a", "c"]);
        w.source.load(&t("a"), rows(1..=2));
        let p = mode("mode: initial, overrides: { public.a: dump_always }");
        let (end, _) = run_looking(&w, &p, async |h| {
            wait_until("a is dumped", || w.ids("a") == [1, 2]).await;
            streamed(&h.status, &w).await;
            let reads = w.source.reads(&t("a"));
            w.source.create_table(schema("b"));
            w.source.load(&t("b"), rows(1..=3));
            wait_until("b is copied", || w.ids("b") == [1, 2, 3]).await;
            streamed(&h.status, &w).await;
            assert_eq!(w.source.reads(&t("a")), reads, "a isn't dumped again");
        })
        .await;
        end.unwrap();
    }

    /// A state store that fails transiently during the rerun is tried again in place: the worker
    /// goes on, the rerun still a rerun (`always` copies `a` no second time), and no reconnect
    /// is counted.
    #[tokio::test]
    async fn a_storage_error_during_the_rerun_is_retried() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=2));
        let (end, st) = run_looking(&w, &mode("mode: always"), async |h| {
            streamed(&h.status, &w).await;
            let reads = w.source.reads(&t("a"));
            w.store
                .fail_writes(&data_avalanche_state::table_schema_key(&t("b")), 1);
            w.source.create_table(schema("b"));
            w.source.load(&t("b"), rows(1..=3));
            wait_until("b is copied", || w.ids("b") == [1, 2, 3]).await;
            streamed(&h.status, &w).await;
            assert_eq!(w.source.reads(&t("a")), reads, "a isn't copied again");
        })
        .await;
        end.unwrap();
        assert_eq!(st.reconnects, 0);
        assert_eq!(st.degraded, None);
    }

    /// While the store goes on failing, the rerun shows the error, and a drain ends the worker.
    #[tokio::test]
    async fn a_drain_ends_a_rerun_the_store_keeps_failing() {
        let w = World::new(&["a"]);
        let (end, st) = run_looking(&w, &mode("mode: initial"), async |h| {
            streamed(&h.status, &w).await;
            w.store
                .fail_writes(&data_avalanche_state::table_schema_key(&t("b")), usize::MAX);
            w.source.create_table(schema("b"));
            wait_until("the error shows", || h.status.borrow().degraded.is_some()).await;
        })
        .await;
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
        assert_eq!(st.reconnects, 0);
    }

    /// A halt recorded for `table` before the start, at the log's end.
    async fn halted_before(w: &World, table: &str) {
        w.docs
            .record_halt(&TableHalt {
                table: t(table),
                reason: HaltReason::NotReplicable {
                    reason: "no usable identity".into(),
                },
                at: w.source.wal_end(),
                copy: false,
            })
            .await
            .unwrap();
    }

    /// A first run of `p`: the slot, the sink tables, the schemas and the checkpoint.
    async fn run_before(w: &World, p: &Pipeline) {
        let (end, _) = run(w, p, async |status| streamed(&status, w).await).await;
        end.unwrap();
    }

    /// A snapshot job `p~job1` of `tables`, queued before the start.
    async fn asked_before(w: &World, tables: &[&str]) {
        let tables = tables.iter().map(|name| t(name)).collect();
        let job = SnapshotJobDoc::new("p~job1".into(), tables, "ops".into(), Timestamp::now());
        w.docs.create_snapshot_job(&job).await.unwrap();
    }

    /// S-M21j.5: `prepare` is told the halted tables, and which of them a job brings back at this
    /// start: copied again, or (a keyless one) streamed on. At a rerun the table still halted is
    /// told so again, and its recorded halt stays as it was.
    #[tokio::test]
    async fn prepare_is_told_the_halted_tables_and_those_a_job_brings_back() {
        let w = World::with(vec![schema("a"), schema("b"), keyless("c"), schema("d")]);
        let p = changelog("mode: never");
        run_before(&w, &p).await;
        for table in ["a", "b", "c"] {
            halted_before(&w, table).await;
        }
        // `d` isn't halted: the job copies it, and brings nothing back.
        asked_before(&w, &["b", "c", "d"]).await;
        let (end, st) = run_looking(&w, &p, async |h| {
            streamed(&h.status, &w).await;
            let before = w.docs.halts().await.unwrap().tables;
            assert_eq!(before.len(), 1, "{before:?}");
            assert_eq!(before[0].table, t("a"));
            w.source.create_table(schema("e"));
            wait_until("e is tracked", || {
                h.status.borrow().tracked.contains(&t("e"))
            })
            .await;
            w.source.commit(
                FakeTxn::new()
                    .insert(&t("a"), row(1, "s"))
                    .insert(&t("e"), row(1, "s")),
            );
            streamed(&h.status, &w).await;
            assert_eq!(
                w.docs.halts().await.unwrap().tables,
                before,
                "the halt's reason, position and time are the first's"
            );
        })
        .await;
        end.unwrap();
        assert_eq!(
            w.source.halted_told(),
            [
                HaltedTables::default(),
                HaltedTables {
                    stay: [t("a")].into(),
                    copied: [t("b")].into(),
                    streamed: [t("c")].into(),
                },
                HaltedTables {
                    stay: [t("a")].into(),
                    ..HaltedTables::default()
                },
            ]
        );
        assert_eq!(st.halted.keys().collect::<Vec<_>>(), [&t("a")]);
        assert!(events(&w, "a").is_empty(), "halted: nothing of it lands");
        assert_eq!(events(&w, "e"), [("I".to_owned(), 1)]);
    }

    /// S-M21j.5: the position `prepare` gives a resume, past what a brought-back table's log
    /// lost, is the checkpoint before the table's halt is cleared: a start cut short at the clear
    /// leaves the table halted, and the next one resumes from there.
    #[tokio::test]
    async fn a_resume_s_own_position_is_saved_before_the_halt_is_cleared() {
        let w = World::new(&["a"]);
        let p = mode("mode: never");
        run_before(&w, &p).await;
        halted_before(&w, "a").await;
        let stood = w.source.wal_end();
        w.source.keepalive();
        let past = w.source.wal_end();
        assert_ne!(past, stood);
        w.source.resume_at(past.clone());
        asked_before(&w, &["a"]).await;
        w.store.fail_writes(data_avalanche_state::HALTS_KEY, 1);
        let (end, _) = run(&w, &p, async |_| {}).await;
        assert!(end.as_ref().is_err_and(transient_state), "{end:?}");
        assert_eq!(w.docs.halts().await.unwrap().tables.len(), 1);
        assert_eq!(SourcePosition::Pg(slot_lsn(&w).await), past);
        let (end, st) = run(&w, &p, async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        assert_eq!(w.source.prepares()[1..], [Some(stood), Some(past.clone())]);
        assert_eq!(w.source.opened()[1..], [past]);
    }

    /// S-M21j.5: a truncating job of a halted log table, the sink's marker past the checkpoint (a
    /// crash between a commit and its checkpoint): resumed from the log's end, the replay copies
    /// every change, those the marker covers too, and the next one is live. Nothing is lost or
    /// lands twice, in a mirror and in a changelog.
    #[tokio::test]
    async fn a_truncating_copy_of_a_halted_log_table_passes_the_marker() {
        let sink = "flush: { seconds: 0 }";
        for changelog in [false, true] {
            let sink = match changelog {
                true => format!("{sink}, write_mode: changelog"),
                false => sink.to_owned(),
            };
            let p = Yaml {
                tables: "\n      snapshots: { mode: never }",
                sink: &sink,
                ..Yaml::default()
            }
            .build();
            let w = World::new(&["a"]);
            w.source.replaying();
            run_before(&w, &p).await;
            let checkpoint = slot_lsn(&w).await;
            for id in 1..=2 {
                w.source
                    .commit(FakeTxn::new().insert(&t("a"), row(id, "x")));
            }
            let mut crashing = deps(&w);
            crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SinkCommitted { .. })));
            let end = run_with(&p, crashing, async |_| {}).await;
            assert!(matches!(end, Err(WorkerError::Crashed(_))), "{end:?}");
            assert_eq!(slot_lsn(&w).await, checkpoint, "behind the marker");
            assert!(w.sink.marker(&t("a")).is_some());
            halted_before(&w, "a").await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(3, "x")));
            w.source.resume_at(w.source.wal_end());
            let job = SnapshotJobDoc::new(
                "p~job1".into(),
                vec![t("a")],
                "ops".into(),
                Timestamp::now(),
            )
            .truncating();
            w.docs.create_snapshot_job(&job).await.unwrap();
            let landed = events_or_ids(&w, changelog).len();
            let (end, st) = run(&w, &p, async |status| {
                streamed(&status, &w).await;
                w.source.commit(FakeTxn::new().insert(&t("a"), row(4, "x")));
                streamed(&status, &w).await;
            })
            .await;
            end.unwrap();
            assert!(st.halted.is_empty(), "{:?}", st.halted);
            let got = events_or_ids(&w, changelog);
            match changelog {
                true => assert_eq!(got[landed..], [0, 1, 2, 3, 4], "0: the truncate"),
                false => assert_eq!(got, [1, 2, 3, 4]),
            }
        }
    }

    /// A log table `a` whose marker a crash left past the checkpoint, rows 1 and 2 committed,
    /// and a truncating job of it queued.
    async fn past_the_marker(changelog: bool) -> (World, Pipeline) {
        let sink = match changelog {
            true => "flush: { seconds: 0 }, write_mode: changelog",
            false => "flush: { seconds: 0 }",
        };
        let p = Yaml {
            tables: "\n      snapshots: { mode: never }",
            sink,
            ..Yaml::default()
        }
        .build();
        let w = World::new(&["a"]);
        w.source.replaying();
        run_before(&w, &p).await;
        let checkpoint = slot_lsn(&w).await;
        for id in 1..=2 {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(id, "x")));
        }
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SinkCommitted { .. })));
        let end = run_with(&p, crashing, async |_| {}).await;
        assert!(matches!(end, Err(WorkerError::Crashed(_))), "{end:?}");
        assert_eq!(slot_lsn(&w).await, checkpoint, "behind the marker");
        let job = SnapshotJobDoc::new(
            "p~job1".into(),
            vec![t("a")],
            "ops".into(),
            Timestamp::now(),
        )
        .truncating();
        w.docs.create_snapshot_job(&job).await.unwrap();
        (w, p)
    }

    /// Runs the job [`past_the_marker`] queued, with row 4 committed after the start: every row
    /// lands, a changelog's after one `T`, `landed` being its events before the job.
    async fn copied_past_the_marker(w: &World, p: &Pipeline, changelog: bool, landed: usize) {
        let (end, st) = run(w, p, async |status| {
            streamed(&status, w).await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(4, "x")));
            streamed(&status, w).await;
        })
        .await;
        end.unwrap();
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        let got = events_or_ids(w, changelog);
        match changelog {
            true => assert_eq!(got[landed..], [0, 1, 2, 4], "0: the truncate"),
            false => assert_eq!(got, [1, 2, 4]),
        }
    }

    /// DA-SRC-48: a marker a crash left past the checkpoint goes back to it when a truncating job
    /// empties a log table, so the replay and the live changes after it bring every row, a
    /// changelog's after one `T`.
    #[tokio::test]
    async fn a_truncating_copy_of_a_log_table_passes_the_marker() {
        for changelog in [false, true] {
            let (w, p) = past_the_marker(changelog).await;
            let landed = events_or_ids(&w, changelog).len();
            copied_past_the_marker(&w, &p, changelog, landed).await;
        }
    }

    /// A start that fails between the truncate and the reposition leaves the job's table queued:
    /// the next one does both again, and a changelog holds one `T`.
    #[tokio::test]
    async fn a_start_that_fails_before_the_reposition_empties_again() {
        for changelog in [false, true] {
            let (w, p) = past_the_marker(changelog).await;
            let landed = events_or_ids(&w, changelog).len();
            w.sink
                .fail_after(SinkOp::Commit, Some(&t("a")), 1, 1, || SinkError::NoTable {
                    table: t("a"),
                });
            let end = run_with(&p, deps(&w), async |h| {
                let _ = tokio::time::timeout(Duration::from_secs(1), h.control.closed()).await;
            })
            .await;
            assert!(matches!(end, Err(WorkerError::Sink(_))), "{end:?}");
            copied_past_the_marker(&w, &p, changelog, landed).await;
        }
    }

    /// A sink that takes the truncate and refuses the reposition halts the table, emptied: the
    /// halt names the commit refused.
    #[tokio::test]
    async fn a_reposition_refused_after_a_truncate_is_named() {
        let (w, p) = past_the_marker(false).await;
        w.sink.fail_after(SinkOp::Commit, Some(&t("a")), 1, 1, || {
            SinkError::Permanent {
                reason: "no".into(),
            }
        });
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        let halt = st.halted.get(&t("a")).map(ToString::to_string);
        assert!(
            halt.as_ref()
                .is_some_and(|h| h.contains("refuses the reposition after the truncate")),
            "{halt:?}"
        );
        assert!(w.ids("a").is_empty(), "emptied");
    }

    /// A pipeline with the snapshot mode `m`, one event a chunk, into a changelog or a mirror.
    fn log_pipeline(m: &str, appends: bool) -> Pipeline {
        let m = format!("mode: {m}, chunk_size: 1");
        match appends {
            true => changelog(&m),
            false => mode(&m),
        }
    }

    /// A log table `a` whose row 1 went through "older" and "old" up to the checkpoint, and is
    /// "new" past it: in the lake, but a crash (when `crash`) came before the checkpoint.
    async fn updated_past_the_checkpoint(appends: bool, crash: bool) -> World {
        let p = log_pipeline("never", appends);
        let w = World::new(&["a"]);
        w.source.replaying();
        run_before(&w, &p).await;
        for (op, v) in [(true, "older"), (false, "old")] {
            w.source.commit(match op {
                true => FakeTxn::new().insert(&t("a"), row(1, v)),
                false => FakeTxn::new().update(&t("a"), row(1, v)),
            });
        }
        run_before(&w, &p).await;
        let checkpoint = slot_lsn(&w).await;
        w.source
            .commit(FakeTxn::new().update(&t("a"), row(1, "new")));
        if !crash {
            run_before(&w, &p).await;
            return w;
        }
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SinkCommitted { .. })));
        let end = run_with(&p, crashing, async |_| {}).await;
        assert!(matches!(end, Err(WorkerError::Crashed(_))), "{end:?}");
        assert_eq!(slot_lsn(&w).await, checkpoint, "behind the marker");
        w
    }

    fn value(w: &World) -> Vec<Option<String>> {
        w.text("a", "doc")
    }

    /// `a`'s document as a start cut after its replay's first event left it.
    async fn cut_after_one_event(w: &World) {
        w.docs
            .save_table_snapshot(&TableSnapshotDoc {
                table: t("a"),
                status: SnapshotStatus::InProgress,
                start_position: Some(w.source.wal_end()),
                cursor: Some(data_avalanche_state::SnapshotCursor {
                    key: vec![],
                    chunk_size: 1,
                    rows_done: 1,
                    collation: None,
                    replay: Some("1".into()),
                }),
                row_count: None,
                completed_at: None,
                run: None,
            })
            .await
            .unwrap();
    }

    /// DA-SRC-50: a crash left a mirror table's marker past the checkpoint. A start that replays
    /// the table without emptying it writes "old" over "new"; the marker goes back to the
    /// checkpoint, so "new" comes live again and lands: for a job, `always`, a resumed copy, and
    /// a dump table switched to `initial`.
    #[tokio::test]
    async fn a_replay_over_a_marker_past_the_checkpoint_keeps_the_newest_row() {
        let mut got = vec![];
        for case in ["job", "always", "resumed", "dumped"] {
            let w = updated_past_the_checkpoint(false, true).await;
            assert_eq!(value(&w), [Some("new".into())]);
            let m = match case {
                "job" => {
                    asked_before(&w, &["a"]).await;
                    "never"
                }
                "always" => "always",
                "resumed" => {
                    cut_after_one_event(&w).await;
                    "initial"
                }
                _ => {
                    let dump = log_pipeline("dump_initial", false);
                    let end = run_with(&dump, deps(&w), async |h| {
                        let _ =
                            tokio::time::timeout(Duration::from_secs(1), h.control.closed()).await;
                    })
                    .await;
                    end.unwrap();
                    assert!(w.docs.dumps().await.unwrap().tables.contains(&t("a")));
                    "initial"
                }
            };
            let replays = w.source.replays().len();
            run_before(&w, &log_pipeline(m, false)).await;
            assert_eq!(w.source.replays().len(), replays + 1, "{case}: replayed");
            got.push((case, value(&w).remove(0).unwrap()));
        }
        let new = |case| (case, "new".to_owned());
        assert_eq!(got, ["job", "always", "resumed", "dumped"].map(new));
    }

    /// DA-SRC-50: a changelog keeps its marker: it holds the change past the checkpoint, so the
    /// job adds its copy's events alone.
    #[tokio::test]
    async fn a_changelog_replayed_past_the_checkpoint_keeps_its_marker() {
        let w = updated_past_the_checkpoint(true, true).await;
        let held = events(&w, "a").len();
        assert_eq!(held, 3);
        let marker = w.sink.marker(&t("a")).unwrap().committed_position;
        asked_before(&w, &["a"]).await;
        run_before(&w, &log_pipeline("never", true)).await;
        let got: Vec<String> = w
            .sink
            .log(&t("a"))
            .iter()
            .flat_map(|b| {
                let v = b.column_by_name("doc").unwrap().as_string::<i32>();
                (0..b.num_rows())
                    .map(|i| v.value(i).to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(got, ["older", "old", "new", "older", "old"]);
        let now = w.sink.marker(&t("a")).unwrap().committed_position;
        assert!(now.covers(&marker).unwrap(), "{now} {marker}");
    }

    /// DA-SRC-50: the marker moves only when it is past the checkpoint: a replay's commits are its
    /// chunks, one per event, and with the marker past it the reposition and the change that comes
    /// again too.
    #[tokio::test]
    async fn a_covered_marker_isn_t_put_back() {
        for (crash, commits) in [(false, 3), (true, 4)] {
            let w = updated_past_the_checkpoint(false, crash).await;
            asked_before(&w, &["a"]).await;
            let before = w.sink.version(&t("a")).unwrap();
            run_before(&w, &log_pipeline("never", false)).await;
            let made = w.sink.version(&t("a")).unwrap() - before;
            assert_eq!(made, commits, "crash: {crash}");
            assert_eq!(value(&w), [Some("new".into())], "crash: {crash}");
        }
    }

    /// DA-SRC-50: a start that fails right after the reposition is safe to repeat: the next one
    /// finds the marker at the checkpoint and replays the table.
    #[tokio::test]
    async fn a_start_that_fails_after_the_reposition_replays_again() {
        let w = updated_past_the_checkpoint(false, true).await;
        asked_before(&w, &["a"]).await;
        let p = log_pipeline("never", false);
        w.store
            .fail_writes(&data_avalanche_state::job_key("p~job1"), 1);
        let end = run_with(&p, deps(&w), async |h| {
            let _ = tokio::time::timeout(Duration::from_secs(1), h.control.closed()).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::State(_))), "{end:?}");
        run_before(&w, &p).await;
        assert_eq!(value(&w), [Some("new".into())]);
    }

    /// DA-SRC-50: a sink that refuses the reposition halts the table, which isn't replayed: its
    /// rows stay, its job's table fails, and the halt names the commit refused.
    #[tokio::test]
    async fn a_refused_reposition_before_a_replay_halts_the_table() {
        let w = updated_past_the_checkpoint(false, true).await;
        asked_before(&w, &["a"]).await;
        w.sink
            .fail(SinkOp::Commit, Some(&t("a")), 1, || SinkError::Permanent {
                reason: "no".into(),
            });
        let replays = w.source.replays().len();
        let p = log_pipeline("never", false);
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        let halt = st.halted.get(&t("a")).map(ToString::to_string);
        assert!(
            halt.as_ref()
                .is_some_and(|h| h.contains("refuses the reposition before the replay")),
            "{halt:?}"
        );
        assert_eq!(w.source.replays().len(), replays, "not replayed");
        assert_eq!(value(&w), [Some("new".into())]);
        let job = w.docs.snapshot_job("p~job1").await.unwrap().unwrap().doc;
        assert_eq!(job.tables[0].status, JobTableStatus::Failed, "{job:?}");
    }

    /// `a`'s ids: a changelog's events in order, a `T` as 0, or a mirror's rows.
    fn events_or_ids(w: &World, changelog: bool) -> Vec<i64> {
        match changelog {
            true => events(w, "a").into_iter().map(|(_, id)| id).collect(),
            false => w.ids("a"),
        }
    }

    /// D-M21j.4's limit: a rerun that recovers (`offset_reset_action: re_snapshot`) starts every
    /// copy over, so a `dump_always` copy that was running is dumped whole, not left partial and
    /// shown `copied`.
    #[tokio::test]
    async fn a_rerun_that_recovers_dumps_a_running_dump_always_again() {
        let w = World::new(&["a", "c"]);
        w.source.load(&t("a"), rows(1..=4));
        w.source.hold_reads();
        let p = mode("mode: initial, chunk_size: 2, overrides: { public.a: dump_always }");
        let (end, st) = run_looking(&w, &p, async |h| {
            wait_until("a's first chunk is read", || w.source.reads(&t("a")) == 1).await;
            w.source.lose_at_prepare();
            w.source.create_table(schema("b"));
            wait_until("the rerun", || w.source.prepares().len() == 2).await;
            w.source.release_reads();
            wait_until("a is copied", || h.status.borrow().copied.contains(&t("a"))).await;
            streamed(&h.status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3, 4]);
        assert_eq!(st.reconnects, 0);
    }

    /// Holds the source's streams once the first chunk is emitted, until the test releases them.
    #[derive(Debug)]
    struct HoldAfterChunk(data_avalanche_testkit::FakeSource, AtomicBool);

    impl Hooks for HoldAfterChunk {
        fn at(&self, point: &HookPoint) -> HookAction {
            if matches!(point, HookPoint::ChunkEmitted { .. })
                && !self.1.swap(true, Ordering::SeqCst)
            {
                self.0.hold_stream();
            }
            HookAction::Continue
        }
    }

    /// A rerun while a log source's replay is under way: the copy resumes after its last durable
    /// chunk, each event landing once, in order, beside the added table.
    #[tokio::test]
    async fn a_replay_under_way_resumes_from_its_cursor_at_a_rerun() {
        let w = World::new(&["a"]);
        w.source.replaying();
        w.source.commit(
            FakeTxn::new()
                .insert(&t("a"), row(1, "x"))
                .insert(&t("a"), row(2, "x"))
                .insert(&t("a"), row(3, "x")),
        );
        w.source.commit(
            FakeTxn::new()
                .update(&t("a"), row(2, "y"))
                .insert(&t("a"), row(4, "x")),
        );
        w.source.look_for_tables();
        let p = changelog("mode: initial, chunk_size: 2");
        let mut held = deps(&w);
        held.hooks = Arc::new(HoldAfterChunk(w.source.clone(), AtomicBool::new(false)));
        let (mut worker, handle) = PipelineWorker::new(&p, held, fast());
        worker.core.settings.heartbeat = Duration::from_millis(5);
        let driver = async {
            wait_until("the first chunk", || !w.sink.log(&t("a")).is_empty()).await;
            w.source.create_table(schema("b"));
            w.source.commit(FakeTxn::new().insert(&t("b"), row(7, "x")));
            wait_until("the rerun", || w.source.replays().len() == 2).await;
            w.source.release_stream();
            streamed(&handle.status, &w).await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(9, "s")));
            streamed(&handle.status, &w).await;
            let reconnects = handle.status.borrow().reconnects;
            handle.control.send(Command::Drain);
            reconnects
        };
        let (end, reconnects) = tokio::join!(worker.run(), driver);
        end.unwrap();
        assert_eq!(reconnects, 0);
        let replays = w.source.replays();
        let after = |n: usize, table: &str| {
            replays[n]
                .iter()
                .find(|r| *r.schema.table() == t(table))
                .map(|r| r.after.clone())
        };
        assert_eq!(after(0, "a"), Some(None));
        assert_eq!(after(1, "a"), Some(Some("2".into())), "its cursor");
        assert_eq!(after(1, "b"), Some(None));
        let ev = |e: &[(&str, i64)]| {
            e.iter()
                .map(|(op, id)| ((*op).to_owned(), *id))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            events(&w, "a"),
            ev(&[("I", 1), ("I", 2), ("I", 3), ("U", 2), ("I", 4), ("I", 9)])
        );
        assert_eq!(events(&w, "b"), ev(&[("I", 7)]));
    }

    /// A MySQL pipeline over `a` and `b` with the snapshot mode `m`, after three starts: `a`
    /// streams row 1, is outside the config while row 2 is written, and is inside again when row 3
    /// is. Returns the last start's status.
    async fn excluded_then_included(m: &str) -> (World, WorkerStatus) {
        let w = World::new(&["a", "b"]);
        w.source.set_server(Some(server(1)));
        let p = mysql(m);
        let (end, _) = run(&w, &p, async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "s")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        w.source.outside_config(&t("a"));
        let (end, _) = run(&w, &p, async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(2, "while excluded")));
            w.source.commit(FakeTxn::new().insert(&t("b"), row(1, "b")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        w.source.inside_config(&t("a"));
        let (end, st) = run(&w, &p, async |status| {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(3, "again")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        (w, st)
    }

    /// DA-SRC-47: under `initial` a table included again is copied, so the row written while it
    /// was out is there.
    #[tokio::test]
    async fn a_table_included_again_is_copied_under_initial() {
        let (w, st) = excluded_then_included("mode: initial").await;
        assert_eq!(w.ids("a"), [1, 2, 3], "{:?}", st.warnings);
    }

    /// DA-SRC-47: under `never` the start that includes it again records the gap, once.
    #[tokio::test]
    async fn a_table_included_again_is_a_gap_under_never() {
        let (w, st) = excluded_then_included("mode: never").await;
        assert_eq!(
            w.gaps.recorded().len(),
            1,
            "{:?} {:?}",
            w.ids("a"),
            st.warnings
        );
        run_before(&w, &mysql("mode: never")).await;
        assert_eq!(w.gaps.recorded().len(), 1, "once");
    }

    /// DA-SRC-47: under `never` a table a resume reads for the first time is a gap; the first
    /// start's tables, and the ones it goes on streaming, aren't.
    #[tokio::test]
    async fn a_table_first_read_at_a_resume_is_a_gap_under_never() {
        let w = World::new(&["b"]);
        w.source.set_server(Some(server(1)));
        let p = mysql("mode: never");
        for id in 1..=2 {
            let (end, _) = run(&w, &p, async |status| {
                w.source
                    .commit(FakeTxn::new().insert(&t("b"), row(id, "s")));
                streamed(&status, &w).await;
            })
            .await;
            end.unwrap();
            assert!(w.gaps.recorded().is_empty());
        }
        w.source.create_table(schema("a"));
        w.source.load(&t("a"), rows(1..=1));
        let (end, st) = run(&w, &p, async |status| {
            w.source.commit(FakeTxn::new().insert(&t("b"), row(3, "s")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(
            w.gaps.recorded().len(),
            1,
            "{:?} {:?}",
            w.ids("a"),
            st.warnings
        );
        run_before(&w, &p).await;
        assert_eq!(w.gaps.recorded().len(), 1, "once");
    }

    /// A log source keeps each table's own place, so one left out for a while isn't copied again,
    /// nor a gap.
    #[tokio::test]
    async fn a_log_table_included_again_goes_on_from_its_place() {
        let w = World::new(&["a", "b"]);
        w.source.replaying();
        let p = mode("mode: initial");
        run_before(&w, &p).await;
        w.source.outside_config(&t("a"));
        run_before(&w, &p).await;
        assert!(w.docs.dumps().await.unwrap().tables.is_empty());
        w.source.inside_config(&t("a"));
        run_before(&w, &p).await;
        assert_eq!(w.source.replays().len(), 1, "the first start's alone");
        assert!(w.gaps.recorded().is_empty());
    }

    /// Row 1 of `a` is committed once the first chunk is read; the crash comes with the third,
    /// when the second one's cursor, and a position past row 1, are saved.
    #[derive(Debug)]
    struct Halfway(data_avalanche_testkit::FakeSource, AtomicUsize);

    impl Hooks for Halfway {
        fn at(&self, point: &HookPoint) -> HookAction {
            let HookPoint::ChunkEmitted { .. } = point else {
                return HookAction::Continue;
            };
            match self.1.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    self.0.commit(FakeTxn::new().insert(&t("a"), row(1, "s")));
                }
                2 => return HookAction::Crash,
                _ => {}
            }
            HookAction::Continue
        }
    }

    /// `a` and `b`, `a` with the rows 2, 4, … 12, on a MySQL server when `on_mysql`, else
    /// PostgreSQL.
    fn even_rows(on_mysql: bool) -> World {
        let w = World::new(&["a", "b"]);
        w.source.set_server(on_mysql.then(|| server(1)));
        let rows = (1..=6).map(|n| row(2 * n, "s")).collect();
        w.source.load(&t("a"), rows);
        w
    }

    /// A start of `p` that ends with `a` copied halfway, its cursor saved.
    async fn cut_halfway(w: &World, p: &Pipeline) {
        let mut crashing = deps(w);
        crashing.hooks = Arc::new(Halfway(w.source.clone(), AtomicUsize::new(0)));
        let end = run_with(p, crashing, async |h| {
            let _ = tokio::time::timeout(Duration::from_secs(1), h.control.closed()).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::Crashed(_))), "{end:?}");
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::InProgress);
        assert!(doc.cursor.is_some(), "{doc:?}");
    }

    /// Runs `p` until `a`'s last row is in the lake, and returns `a`'s ids.
    async fn copied(w: &World, p: &Pipeline) -> Vec<i64> {
        let (end, _) = run(w, p, async |_| {
            wait_until("a's last row", || w.ids("a").last() == Some(&12)).await;
        })
        .await;
        end.unwrap();
        w.ids("a")
    }

    /// DA-SNAP-27: a copy the config leaves out halfway starts over when the table is back, so a
    /// row written before its cursor meanwhile is copied.
    #[tokio::test]
    async fn a_copy_left_out_halfway_starts_over() {
        let w = even_rows(true);
        let p = mysql("mode: initial, chunk_size: 2");
        cut_halfway(&w, &p).await;
        w.source.outside_config(&t("a"));
        w.source.commit(FakeTxn::new().insert(&t("a"), row(3, "s")));
        w.source.commit(FakeTxn::new().insert(&t("b"), row(1, "b")));
        run_before(&w, &p).await;
        w.source.inside_config(&t("a"));
        assert_eq!(copied(&w, &p).await, [1, 2, 3, 4, 6, 8, 10, 12]);
    }

    /// D-M21l.6: a dump switched to a streaming mode halfway resumes, and nothing is missing: its
    /// live changes were applied while it copied.
    #[tokio::test]
    async fn a_dump_cut_halfway_lacks_nothing_when_streamed() {
        let w = even_rows(false);
        let dump = "mode: initial, chunk_size: 2, overrides: { public.a: dump_initial }";
        cut_halfway(&w, &mode(dump)).await;
        let now = mode("mode: initial, chunk_size: 2");
        assert_eq!(copied(&w, &now).await, [1, 2, 4, 6, 8, 10, 12]);
    }

    /// `a`, which the config leaves out (after a start that had it, when `tracked`), copied
    /// halfway by a job.
    async fn job_cut_halfway(tracked: bool) -> (World, Pipeline) {
        let w = even_rows(true);
        let p = mysql("mode: never, chunk_size: 2");
        cut_job_halfway(&w, &p, tracked).await;
        (w, p)
    }

    /// [`job_cut_halfway`] in the world `w`.
    async fn cut_job_halfway(w: &World, p: &Pipeline, tracked: bool) {
        if tracked {
            run_before(w, p).await;
        }
        w.source.outside_config(&t("a"));
        run_before(w, p).await;
        asked_before(w, &["a"]).await;
        cut_halfway(w, p).await;
    }

    /// DA-SNAP-27: a job's copy of a table outside the config starts over when the config takes
    /// the table: nothing streamed the rows before its cursor.
    #[tokio::test]
    async fn a_job_s_copy_halfway_starts_over_when_the_config_takes_the_table() {
        for tracked in [false, true] {
            let (w, p) = job_cut_halfway(tracked).await;
            w.source.inside_config(&t("a"));
            assert_eq!(copied(&w, &p).await, [1, 2, 4, 6, 8, 10, 12], "{tracked}");
        }
    }

    /// Still outside the config, the job's copy goes on from its cursor: row 1 isn't read.
    #[tokio::test]
    async fn a_job_s_copy_of_a_table_left_out_goes_on() {
        for tracked in [false, true] {
            let (w, p) = job_cut_halfway(tracked).await;
            assert_eq!(copied(&w, &p).await, [2, 4, 6, 8, 10, 12], "{tracked}");
        }
    }

    /// DA-SNAP-27: a copy a job runs of a table outside the config starts over too when the start
    /// follows a gap (another server, a lost position): row 1, written behind its cursor, is
    /// copied. The job goes on.
    #[tokio::test]
    async fn a_job_s_copy_of_a_table_left_out_starts_over_after_a_gap() {
        let system = |system_identifier| ServerIdentity::Postgres {
            system_identifier,
            timeline: 1,
        };
        for (tracked, lost) in [(false, false), (true, false), (false, true), (true, true)] {
            let w = even_rows(false);
            w.source.set_server(Some(system(1)));
            let p = mode("mode: never, chunk_size: 2");
            cut_job_halfway(&w, &p, tracked).await;
            match lost {
                true => w.source.lose_at_prepare(),
                false => w.source.set_server(Some(system(2))),
            }
            let got = copied(&w, &p).await;
            let case = format!("tracked: {tracked}, lost: {lost}");
            assert_eq!(got, [1, 2, 4, 6, 8, 10, 12], "{case}");
            let job = w.docs.snapshot_job("p~job1").await.unwrap().unwrap().doc;
            assert_eq!(job.tables[0].status, JobTableStatus::Running, "{case}");
        }
    }

    /// The same on a log source: the replay starts at the log's first event.
    #[tokio::test]
    async fn a_job_s_copy_of_a_log_starts_over_after_a_gap() {
        let (w, p) = log_job_cut_halfway("mode: never, chunk_size: 2").await;
        let replays = w.source.replays().len();
        w.source.lose_at_prepare();
        run_before(&w, &p).await;
        let replay = &w.source.replays()[replays][0];
        assert_eq!((&replay.after, replay.then_stream), (&None, false));
        assert_eq!(w.ids("a"), [2, 4, 6, 8, 10, 12]);
    }

    /// DA-SNAP-30: a table switched to `never` with its copy unfinished is a gap, told once.
    #[tokio::test]
    async fn an_unfinished_copy_dropped_by_never_is_a_gap() {
        for on_mysql in [false, true] {
            let build = |m: &str| match on_mysql {
                true => mysql(m),
                false => mode(m),
            };
            let w = even_rows(on_mysql);
            cut_halfway(&w, &build("mode: initial, chunk_size: 2")).await;
            let p = build("mode: never");
            let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
            end.unwrap();
            assert!(!w.ids("a").contains(&12), "{:?}", w.ids("a"));
            // `b`'s copy, of no row, was cut too: its own gap.
            let gaps = || {
                let mut all = w.gaps.recorded();
                all.retain(|(table, _)| table == "public.a");
                all
            };
            assert_eq!(gaps().len(), 1, "{:?}", st.warnings);
            assert!(
                gaps()[0].1.contains("last copy didn't finish"),
                "{:?}",
                gaps()
            );
            run_before(&w, &p).await;
            assert_eq!(gaps().len(), 1, "once");
        }
    }

    /// A job's own running copy under `never` goes on: no gap.
    #[tokio::test]
    async fn a_job_s_unfinished_copy_under_never_is_no_gap() {
        let w = even_rows(true);
        let p = mysql("mode: never, chunk_size: 2");
        run_before(&w, &p).await;
        asked_before(&w, &["a"]).await;
        cut_halfway(&w, &p).await;
        assert_eq!(copied(&w, &p).await, [1, 2, 4, 6, 8, 10, 12]);
        assert!(w.gaps.recorded().is_empty());
    }

    /// The job cancelled: the start that ends its copy abandons the document, in one write.
    #[tokio::test]
    async fn a_cancelled_copy_of_a_table_left_out_is_abandoned_once() {
        let (w, p) = job_cut_halfway(true).await;
        w.docs
            .update_snapshot_job("p~job1", |j| {
                j.cancel = Some(JobCancel {
                    by: "ops".into(),
                    role: "operator".into(),
                    at: Timestamp::now(),
                    note: None,
                });
            })
            .await
            .unwrap();
        let key = data_avalanche_state::table_snapshot_key(&t("a"));
        let before = w.store.writes(&key);
        run_before(&w, &p).await;
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::None);
        assert_eq!(w.store.writes(&key) - before, 1);
    }

    /// Crashes at the second commit to a table: its first chunk's cursor is saved by then.
    #[derive(Debug, Default)]
    struct SecondCommit(AtomicUsize);

    impl Hooks for SecondCommit {
        fn at(&self, point: &HookPoint) -> HookAction {
            match point {
                HookPoint::SinkCommitted { .. } if self.0.fetch_add(1, Ordering::SeqCst) == 1 => {
                    HookAction::Crash
                }
                _ => HookAction::Continue,
            }
        }
    }

    /// [`log_copy_cut_halfway`] into a mirror, under the snapshot settings `m`.
    async fn log_job_cut_halfway(m: &str) -> (World, Pipeline) {
        let p = mode(m);
        (log_copy_cut_halfway(&p).await, p)
    }

    /// A log source's `a`, which the config leaves out, its copy by a job cut halfway.
    async fn log_copy_cut_halfway(p: &Pipeline) -> World {
        let w = World::new(&["a", "b"]);
        w.source.replaying();
        for n in 1..=6 {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(2 * n, "s")));
        }
        w.source.outside_config(&t("a"));
        run_before(&w, p).await;
        asked_before(&w, &["a"]).await;
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(SecondCommit::default());
        let end = run_with(p, crashing, async |h| {
            let _ = tokio::time::timeout(Duration::from_secs(1), h.control.closed()).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::Crashed(_))), "{end:?}");
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::InProgress);
        assert!(doc.cursor.is_some(), "{doc:?}");
        w
    }

    /// A log source's copy the pipeline ended may have moved its topic's position, so the config
    /// taking the table later never resumes it: it is copied whole under `initial`, and a gap, told
    /// once with its own reason, under `never`. The copy's document is left `in_progress` by a
    /// halt, and `broken` by `timeouts.snapshot`.
    #[tokio::test]
    async fn a_log_table_whose_copy_failed_is_read_for_the_first_time() {
        for (initial, broken) in [(false, false), (false, true), (true, false), (true, true)] {
            let m = match initial {
                true => "mode: initial, chunk_size: 2",
                false => "mode: never, chunk_size: 2",
            };
            let (w, p) = log_job_cut_halfway(m).await;
            let mut reason = HaltReason::NotReplicable {
                reason: "no usable identity".into(),
            };
            if broken {
                reason = HaltReason::SnapshotTimeout { limit_secs: 1 };
                let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
                w.docs
                    .save_table_snapshot(&TableSnapshotDoc {
                        status: SnapshotStatus::Broken,
                        ..doc
                    })
                    .await
                    .unwrap();
            }
            w.docs
                .record_halt(&TableHalt {
                    table: t("a"),
                    reason,
                    at: w.source.wal_end(),
                    copy: true,
                })
                .await
                .unwrap();
            run_before(&w, &p).await;
            assert!(w.docs.halts().await.unwrap().tables.is_empty());
            let replays = w.source.replays().len();
            w.source.inside_config(&t("a"));
            let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
            end.unwrap();
            run_before(&w, &p).await;
            let gaps = w.gaps.recorded().len();
            match initial {
                true => {
                    let replay = &w.source.replays()[replays][0];
                    assert_eq!(replay.after, None, "from the log's start; broken: {broken}");
                    assert_eq!(w.ids("a"), [2, 4, 6, 8, 10, 12], "broken: {broken}");
                    assert_eq!(gaps, 0, "broken: {broken}");
                }
                false => {
                    assert_eq!(w.source.replays().len(), replays, "no copy");
                    assert_eq!(gaps, 1, "broken: {broken}");
                    assert!(
                        st.warnings
                            .iter()
                            .any(|w| w.contains("the table's last copy didn't finish")),
                        "{:?}",
                        st.warnings
                    );
                }
            }
        }
    }

    /// M21j: a log source's table new at a resume, never copied, is read from its log's start, so
    /// under `never` it is no gap and nothing is warned of.
    #[tokio::test]
    async fn a_log_table_new_at_a_resume_is_no_gap_under_never() {
        let w = World::new(&["b"]);
        w.source.replaying();
        let p = mode("mode: never");
        run_before(&w, &p).await;
        w.source.create_table(schema("a"));
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert!(st.tracked.contains(&t("a")), "{:?}", st.tracked);
        assert!(st.warnings.is_empty(), "{:?}", st.warnings);
        assert!(w.gaps.recorded().is_empty());
    }

    /// The config taking a table whose job's copy still runs resumes it, with no gap.
    #[tokio::test]
    async fn a_log_table_taken_while_its_copy_runs_resumes() {
        for m in ["mode: initial, chunk_size: 2", "mode: never, chunk_size: 2"] {
            let (w, p) = log_job_cut_halfway(m).await;
            let replays = w.source.replays().len();
            w.source.inside_config(&t("a"));
            run_before(&w, &p).await;
            let replay = &w.source.replays()[replays][0];
            assert!(replay.after.is_some() && replay.then_stream, "{m}");
            assert!(w.gaps.recorded().is_empty(), "{m}");
            assert_eq!(w.ids("a"), [2, 4, 6, 8, 10, 12], "{m}");
        }
    }

    /// Left out under an older node, which recorded nothing, and still left out at the upgrade:
    /// that start records it, and it is copied when the config takes it back.
    #[tokio::test]
    async fn a_table_an_older_node_left_out_is_copied_too() {
        let w = World::new(&["a", "b"]);
        w.source.set_server(Some(server(1)));
        let p = mysql("mode: initial");
        run_before(&w, &p).await;
        w.source.outside_config(&t("a"));
        w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "s")));
        w.source.commit(FakeTxn::new().insert(&t("b"), row(1, "b")));
        run_before(&w, &p).await;
        w.docs.save_dumps(&BTreeSet::new()).await.unwrap();
        run_before(&w, &p).await;
        w.source.inside_config(&t("a"));
        run_before(&w, &p).await;
        assert_eq!(w.ids("a"), [1]);
        assert!(w.docs.dumps().await.unwrap().tables.is_empty(), "streamed");
    }

    /// A halted table left out keeps its halt, and is not copied when it is back.
    #[tokio::test]
    async fn a_halted_table_left_out_stays_halted() {
        let w = World::new(&["a", "b"]);
        w.source.set_server(Some(server(1)));
        let p = mysql("mode: initial");
        run_before(&w, &p).await;
        halted_before(&w, "a").await;
        w.source.outside_config(&t("a"));
        run_before(&w, &p).await;
        w.source.inside_config(&t("a"));
        let reads = w.source.reads(&t("a"));
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert!(st.halted.contains_key(&t("a")), "{:?}", st.halted);
        assert_eq!(w.source.reads(&t("a")), reads, "not copied");
    }

    /// A MySQL pipeline with the snapshot mode `m`: `a`, halted and then left out, is copied by a
    /// job, which clears its halt; row 1 is written once the copy is done, still outside the
    /// config, and the last start includes `a` again.
    async fn halted_left_out_then_copied(m: &str) -> (World, Pipeline) {
        let w = World::new(&["a", "b"]);
        w.source.set_server(Some(server(1)));
        let p = mysql(m);
        run_before(&w, &p).await;
        halted_before(&w, "a").await;
        w.source.outside_config(&t("a"));
        run_before(&w, &p).await;
        w.source.load(&t("a"), rows(5..=5));
        asked_before(&w, &["a"]).await;
        let (end, _) = run(&w, &p, async |status| {
            wait_until("the job's copy", || {
                w.ids("a") == [5] && status.borrow().snapshots.is_empty()
            })
            .await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "s")));
            w.source.commit(FakeTxn::new().insert(&t("b"), row(1, "b")));
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(w.docs.halts().await.unwrap().tables.is_empty(), "cleared");
        w.source.inside_config(&t("a"));
        run_before(&w, &p).await;
        (w, p)
    }

    /// DA-SRC-47: the start that clears the halt of a table left out records the table, so under
    /// `initial` it is copied when the config takes it back.
    #[tokio::test]
    async fn a_halt_a_job_clears_on_a_table_left_out_is_copied_under_initial() {
        let (w, _) = halted_left_out_then_copied("mode: initial").await;
        assert_eq!(w.ids("a"), [1, 5]);
    }

    /// DA-SRC-47: the same under `never`: the gap is recorded, once.
    #[tokio::test]
    async fn a_halt_a_job_clears_on_a_table_left_out_is_a_gap_under_never() {
        let (w, p) = halted_left_out_then_copied("mode: never").await;
        assert_eq!(w.gaps.recorded().len(), 1, "{:?}", w.ids("a"));
        run_before(&w, &p).await;
        assert_eq!(w.gaps.recorded().len(), 1, "once");
    }

    /// DA-SNAP-27: a job's copy of a table outside the config that halts fails its job, ended by
    /// the cluster's follower while the worker runs, or else by the next start. Either way the
    /// config taking the table copies it from the first row.
    #[tokio::test]
    async fn a_failed_job_s_copy_starts_over_when_the_config_takes_the_table() {
        for followed in [true, false] {
            let (w, p) = job_cut_halfway(false).await;
            w.docs
                .record_halt(&TableHalt {
                    table: t("a"),
                    reason: HaltReason::NotReplicable {
                        reason: "no usable identity".into(),
                    },
                    at: w.source.wal_end(),
                    copy: true,
                })
                .await
                .unwrap();
            if followed {
                w.docs
                    .update_snapshot_job("p~job1", |j| {
                        let why = Some("TABLE_NOT_REPLICABLE".into());
                        j.tables[0].end(JobTableStatus::Failed, why, Timestamp::now());
                        j.settle(Timestamp::now());
                    })
                    .await
                    .unwrap();
            }
            run_before(&w, &p).await;
            assert!(w.docs.halts().await.unwrap().tables.is_empty());
            w.source.inside_config(&t("a"));
            let p = mysql("mode: initial, chunk_size: 2");
            let got = copied(&w, &p).await;
            assert_eq!(got, [1, 2, 4, 6, 8, 10, 12], "followed: {followed}");
        }
    }

    /// DA-SNAP-27: the same for a tracked table left out, whose job fails without a halt (here
    /// the table is described without a key).
    #[tokio::test]
    async fn a_failed_job_s_copy_of_a_tracked_table_left_out_starts_over() {
        let (w, p) = job_cut_halfway(true).await;
        w.source.alter(&t("a"), keyless("a"));
        run_before(&w, &p).await;
        assert!(w.docs.halts().await.unwrap().tables.is_empty());
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::InProgress);
        assert!(doc.cursor.is_none(), "{doc:?}");
        w.source.alter(&t("a"), schema("a"));
        w.source.inside_config(&t("a"));
        let p = mysql("mode: initial, chunk_size: 2");
        assert_eq!(copied(&w, &p).await, [1, 2, 4, 6, 8, 10, 12]);
    }

    /// DA-SNAP-27: a lost position starts a `dump_initial` copy over, though the sink has the
    /// table: it isn't stopped with a part of its rows.
    #[tokio::test]
    async fn a_dump_initial_cut_by_a_lost_position_starts_over() {
        let w = World::new(&["a", "b"]);
        w.source.load(&t("a"), rows(1..=6));
        let p = mode("mode: initial, chunk_size: 2, overrides: { public.a: dump_initial }");
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(CrashAt(|p| {
            matches!(p, HookPoint::CheckpointPersisted { .. })
        }));
        let end = run_with(&p, crashing, async |h| {
            let _ = tokio::time::timeout(Duration::from_secs(1), h.control.closed()).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::Crashed(_))), "{end:?}");
        assert_eq!(w.ids("a"), [1, 2], "a part of it");
        w.source.lose_slot();
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 3, 4, 5, 6], "copied {:?}", st.copied);
    }

    /// A MySQL → Delta pipeline `p` over the fake's `public.*`, its `snapshots` set to `tables`.
    fn mysql(tables: &str) -> Pipeline {
        let tables = format!("\n      snapshots: {{ {tables} }}");
        Yaml {
            mysql: Some(""),
            tables: &tables,
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build()
    }

    fn server(id: u32) -> ServerIdentity {
        ServerIdentity::Mariadb { server_id: id }
    }

    async fn position(w: &World) -> Option<PositionDoc> {
        w.docs.position().await.unwrap().map(|v| v.doc)
    }

    /// A MySQL pipeline's first start records its position in the position document, with the
    /// server `prepare` named, and every stream opens from it.
    #[tokio::test]
    async fn a_mysql_first_start_records_the_server_with_the_position() {
        let w = World::new(&["a"]);
        w.source.set_server(Some(server(1)));
        w.source.load(&t("a"), rows(1..=2));
        let (end, st) = run(&w, &mysql("mode: initial"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(9, "s")));
            streamed(&status, &w).await;
        })
        .await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert_eq!(w.ids("a"), [1, 2, 9]);
        assert_eq!(
            position(&w).await,
            Some(PositionDoc {
                position: w.source.wal_end(),
                server: server(1),
                seq: None,
            })
        );
        assert!(w.docs.slot().await.unwrap().is_none(), "no slot document");
        let opened = w.source.opened_at();
        assert!(
            !opened.is_empty() && opened.iter().all(|c| c.server == Some(server(1))),
            "{opened:?}"
        );
        assert!(st.warnings.is_empty(), "{:?}", st.warnings);
    }

    /// A restart hands `prepare` the recorded server; the checkpoints after it record the server
    /// the start reads now (a GTID failover between two runs).
    #[tokio::test]
    async fn a_mysql_restart_hands_prepare_the_recorded_server() {
        let w = World::new(&["a"]);
        w.source.set_server(Some(server(1)));
        let p = mysql("mode: initial");
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        let recorded = position(&w).await.unwrap();
        w.source.set_server(Some(server(2)));
        w.source
            .commit(FakeTxn::new().insert(&t("a"), row(5, "while down")));
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        assert_eq!(
            w.source.prepared_at().last(),
            Some(&Some(Checkpoint {
                position: recorded.position,
                server: Some(server(1))
            }))
        );
        assert_eq!(w.ids("a"), [5]);
        assert_eq!(position(&w).await.unwrap().server, server(2));
    }

    /// A position lost mid-run restarts at the reset position, recorded with the server the reset
    /// read, and the stream reopens from it.
    #[tokio::test]
    async fn a_lost_mysql_position_records_the_resets_server() {
        let w = World::new(&["a"]);
        w.source.set_server(Some(server(1)));
        w.source.load(&t("a"), rows(1..=2));
        let (end, st) = run(&w, &mysql("mode: initial"), async |status| {
            streamed(&status, &w).await;
            let reads = w.source.reads(&t("a"));
            w.source.set_server(Some(server(2)));
            w.source.lose_slot();
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(7, "lost")));
            wait_until("the table is snapshotted again", || {
                w.source.reads(&t("a")) > reads
            })
            .await;
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert_eq!(w.ids("a"), [1, 2, 7]);
        assert_eq!(position(&w).await.unwrap().server, server(2));
        assert_eq!(
            w.source.opened_at().last().and_then(|c| c.server.clone()),
            Some(server(2))
        );
        assert!(
            st.warnings
                .iter()
                .any(|w| w.contains("lost the stream position"))
        );
    }

    /// The pipeline's state is gone, and the sink still holds its table: the start adds the
    /// columns the source gained, before the copy writes them (DA-SNAP-13).
    #[tokio::test]
    async fn a_wiped_state_baselines_against_the_sink_table() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let noted = TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("note", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        w.source.alter(&t("a"), noted);
        let (fresh_docs, store) = docs();
        let wiped = World {
            source: w.source.clone(),
            sink: w.sink.clone(),
            docs: fresh_docs,
            store,
            ears: Arc::default(),
            gaps: Arc::default(),
        };
        let (end, st) = run(&wiped, &mode("mode: initial"), async |status| {
            streamed(&status, &wiped).await;
        })
        .await;
        end.unwrap();
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        let state = w.sink.table_state(&t("a")).await.unwrap();
        assert!(state.schema.unwrap().field_with_name("note").is_ok());
    }

    /// DA-SNAP-22: a table first tracked at a resume (here, one created since the last start)
    /// whose sink table exists already, as a job's copy leaves it, is baselined to the source's
    /// columns before its copy, like a wiped state's.
    #[tokio::test]
    async fn a_table_first_tracked_at_a_resume_is_baselined_against_its_sink_table() {
        let w = World::new(&["a"]);
        let p = mode("mode: initial");
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        w.sink
            .ensure_table(&TableSpec::new(&schema("b"), vec![]).unwrap())
            .await
            .unwrap();
        let noted = TableSchema::new(
            t("b"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("note", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        w.source.create_table(noted);
        let mut r = row(1, "x");
        r.0.push(("note".into(), ColumnValue::Text("n".into())));
        w.source.load(&t("b"), vec![r]);
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert_eq!(w.source.prepares().len(), 2, "a resume");
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        assert_eq!(w.text("b", "note"), [Some("n".to_owned())]);
    }

    /// DA-SNAP-23: where the source compares names without case (MySQL), a sink column that
    /// differs from the source's by case alone is that column: no add, no halt, and the session
    /// writes it under the sink's spelling, in the key too, as the cached path does (DA-SRC-25).
    #[test]
    fn where_names_fold_a_sink_column_matching_by_case_alone_is_the_column() {
        let sink = upsert_schema(&schema("a"));
        let cased = TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("ID", V::Int64, "bigint").not_null(),
                ColumnSchema::new("DOC", V::Text, "text"),
                ColumnSchema::new("note", V::Text, "text"),
            ],
            vec!["ID".into()],
        )
        .unwrap();
        let base = missing_columns(&sink, &cased, true).unwrap();
        let names: Vec<_> = base
            .schema
            .columns()
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["id", "doc", "note"], "the sink's spelling");
        assert_eq!(base.schema.identifier(), ["id"]);
        assert!(
            matches!(&base.adds[..], [SchemaChange::AddColumn(c)] if c.name == "note"),
            "{:?}",
            base.adds
        );
        assert!(
            missing_columns(&sink, &cased, false).is_err(),
            "PostgreSQL's names are case-sensitive: the pair halts"
        );
    }

    /// DA-SNAP-23: a table first tracked at a resume whose MySQL columns changed case alone since
    /// a job's copy made its sink table is baselined, not halted, and its rows land.
    #[tokio::test]
    async fn a_first_met_table_whose_names_changed_case_alone_is_baselined_where_names_fold() {
        let w = World::new(&["a"]);
        w.source.fold_column_names();
        let p = mode("mode: initial");
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        w.sink
            .ensure_table(&TableSpec::new(&schema("b"), vec![]).unwrap())
            .await
            .unwrap();
        let cased = TableSchema::new(
            t("b"),
            vec![
                ColumnSchema::new("ID", V::Int64, "bigint").not_null(),
                ColumnSchema::new("Doc", V::Text, "text"),
            ],
            vec!["ID".into()],
        )
        .unwrap();
        w.source.create_table(cased);
        w.source.load(
            &t("b"),
            vec![Row(vec![
                ("ID".into(), ColumnValue::Int64(1)),
                ("Doc".into(), ColumnValue::Text("x".into())),
            ])],
        );
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        assert_eq!(w.ids("b"), [1]);
        let cached = w.docs.table_schema(&t("b")).await.unwrap().unwrap().doc;
        let names: Vec<_> = cached.columns().iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "doc"], "the sink's spelling");
    }

    /// DA-SNAP-22: a sink table holding a non-null column the source no longer has (a key it
    /// was made with) can't take the source's rows: it halts at the baseline, naming the column,
    /// rather than at the first MERGE.
    #[test]
    fn a_sink_table_with_a_non_null_column_the_source_lacks_halts() {
        let keyed = TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("region", V::Text, "text").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
            ],
            vec!["id".into(), "region".into()],
        )
        .unwrap();
        let sink = upsert_schema(&keyed);
        let Err(HaltReason::SchemaMismatch { column, detail }) =
            missing_columns(&sink, &schema("a"), false)
        else {
            panic!("a non-null column the source lacks halts");
        };
        assert_eq!(column, "region");
        assert!(detail.contains("non-null"), "{detail}");
        // A nullable one is soft-dropped: kept, written NULL.
        let sink = upsert_schema(
            &TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("doc", V::Text, "text"),
                    ColumnSchema::new("old", V::Text, "text"),
                ],
                vec!["id".into()],
            )
            .unwrap(),
        );
        assert!(
            missing_columns(&sink, &schema("a"), false)
                .unwrap()
                .adds
                .is_empty()
        );
    }

    /// A sink table without the source's key column is keyed otherwise: it halts.
    #[test]
    fn a_sink_table_without_the_key_column_halts() {
        let sink = upsert_schema(&schema("a"));
        let rekeyed = TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("uid", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
            ],
            vec!["uid".into()],
        )
        .unwrap();
        assert!(matches!(
            missing_columns(&sink, &rekeyed, false),
            Err(HaltReason::SchemaMismatch { column, .. }) if column == "uid"
        ));
        assert!(
            missing_columns(&sink, &schema("a"), false)
                .unwrap()
                .adds
                .is_empty()
        );
    }

    /// Delta's names are case-insensitive: a sink column that matches by case alone halts, on a
    /// key or not, naming both spellings.
    #[test]
    fn a_sink_column_matching_by_case_alone_halts() {
        let sink = upsert_schema(&schema("a"));
        let cased = |id: &str, doc: &str| {
            TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new(id, V::Int64, "bigint").not_null(),
                    ColumnSchema::new(doc, V::Text, "text"),
                ],
                vec![id.into()],
            )
            .unwrap()
        };
        let Err(HaltReason::SchemaMismatch { column, detail }) =
            missing_columns(&sink, &cased("id", "DOC"), false)
        else {
            panic!("a case-only match halts");
        };
        assert_eq!(column, "DOC");
        assert!(detail.contains("doc") && detail.contains("DOC"), "{detail}");
        assert!(matches!(
            missing_columns(&sink, &cased("ID", "doc"), false),
            Err(HaltReason::SchemaMismatch { column, .. }) if column == "ID"
        ));
        assert!(
            missing_columns(&sink, &cased("id", "doc"), false)
                .unwrap()
                .adds
                .is_empty()
        );
        // Unicode case too, as delta-rs folds it (DA-SINK-12).
        let sink = upsert_schema(&cased("id", "ärger"));
        assert!(matches!(
            missing_columns(&sink, &cased("id", "ÄRGER"), false),
            Err(HaltReason::SchemaMismatch { column, .. }) if column == "ÄRGER"
        ));
    }

    /// The cached key isn't the catalog's, the columns alike (DA-SRC-52: 1.5.2 took a primary key's
    /// `INCLUDE` columns for key columns): the table halts at the start, before a row is written
    /// under the wrong key, and the other table streams on.
    #[tokio::test]
    async fn a_changed_identifier_halts_at_the_start() {
        let w = World::new(&["a", "b"]);
        let keyed = |by: &[&str]| {
            TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("doc", V::Text, "text").not_null(),
                ],
                by.iter().map(ToString::to_string).collect(),
            )
            .unwrap()
        };
        w.source.alter(&t("a"), keyed(&["id", "doc"]));
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        w.source.alter(&t("a"), keyed(&["id"]));
        w.source.commit(
            FakeTxn::new()
                .insert(&t("a"), row(7, "halted"))
                .insert(&t("b"), row(8, "streamed")),
        );
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(!w.ids("a").contains(&7), "nothing more under the old key");
        assert!(w.ids("b").contains(&8));
        let halts = w.docs.halts().await.unwrap();
        let halt = halts.tables.iter().find(|h| h.table == t("a")).unwrap();
        assert!(
            matches!(&halt.reason, HaltReason::UnsafeDdl { detail }
                if detail.contains("(id) now") && detail.contains("(id, doc)")),
            "{:?}",
            halt.reason
        );
    }

    /// A Kafka topic whose writers use different key schemas: a start finds the other writer's key
    /// and halts the table. The way out moves nothing aside: with the key its rows are written
    /// under named in `tables.primary_key`, the catalog has that key again, a job copies the table,
    /// with the change made while it was halted, and the starts after it halt nothing.
    #[tokio::test]
    async fn a_halted_key_named_in_the_config_is_copied_again() {
        let w = World::new(&["a"]);
        let keyed = |by: &[&str]| {
            TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("doc", V::Text, "text").not_null(),
                ],
                by.iter().map(ToString::to_string).collect(),
            )
            .unwrap()
        };
        let p = mode("mode: never");
        let halted = async || {
            let halts = w.docs.halts().await.unwrap();
            halts.tables.iter().any(|h| h.table == t("a"))
        };
        let start = async || {
            let (end, _) = run(&w, &p, async |status| streamed(&status, &w).await).await;
            end.unwrap();
        };
        w.source.alter(&t("a"), keyed(&["id", "doc"]));
        w.source
            .commit(FakeTxn::new().insert(&t("a"), row(1, "before")));
        start().await;
        w.source.alter(&t("a"), keyed(&["id"]));
        w.source
            .commit(FakeTxn::new().insert(&t("a"), row(7, "while halted")));
        start().await;
        assert!(halted().await);
        // The config names the recorded key.
        w.source.alter(&t("a"), keyed(&["id", "doc"]));
        asked_of_a(&w, "p~1", false).await;
        start().await;
        assert!(!halted().await, "the job cleared the halt");
        assert_eq!(w.ids("a"), [1, 7]);
        w.source
            .commit(FakeTxn::new().insert(&t("a"), row(8, "after")));
        start().await;
        assert!(!halted().await);
        assert_eq!(w.ids("a"), [1, 7, 8]);
    }

    /// What the halt says of the two keys, and of a table without one.
    #[test]
    fn a_changed_key_s_halt_names_both_keys_and_the_ways_out() {
        let key = |by: &[&str]| by.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(
            key_changed(&key(&["id", "name"]), &key(&["id"])),
            "its identifier is (id) now, and the sink's rows are keyed by (id, name): start the \
             table afresh, or, if the old key's columns still identify each row, name them in \
             tables.primary_key and copy the table again"
        );
        assert_eq!(
            key_changed(&[], &key(&["id"])),
            "its identifier is (id) now, and the sink's rows have no key: start the table afresh"
        );
        assert_eq!(
            key_changed(&key(&["id"]), &[]),
            "it has no identifier now, and the sink's rows are keyed by (id): start the table \
             afresh, or, if the old key's columns still identify each row, name them in \
             tables.primary_key and copy the table again"
        );
    }

    #[tokio::test]
    async fn a_lost_position_baselines_a_drifted_table() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let noted = TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("note", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        w.source.alter(&t("a"), noted);
        w.source.lose_slot();
        let (end, _) = run(&w, &mode("mode: initial"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let state = w.sink.table_state(&t("a")).await.unwrap();
        assert!(state.schema.unwrap().field_with_name("note").is_ok());
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert!(cached.column("note").is_some());
    }

    /// DA-SRC-25: a baseline (a lost position) of a table whose catalog spelling changed case
    /// alone, where names fold, caches the sink's spelling, not the catalog's.
    #[tokio::test]
    async fn a_baseline_of_a_case_only_change_caches_the_sink_spelling() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.fold_column_names();
        w.source.alter(
            &t("a"),
            TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("DOC", V::Text, "text"),
                ],
                vec!["id".into()],
            )
            .unwrap(),
        );
        w.source.lose_slot();
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached.columns()[1].name, "doc", "the sink's spelling");
    }

    /// Runs a worker with `deps` until `drive` returns, then drains it.
    async fn run_with<F: Future<Output = ()>>(
        p: &Pipeline,
        deps: WorkerDeps,
        drive: impl FnOnce(WorkerHandle) -> F,
    ) -> Result<Exit, WorkerError> {
        let (worker, handle) = PipelineWorker::new(p, deps, fast());
        let control = handle.control.clone();
        let driver = async move {
            drive(handle).await;
            control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        end
    }

    fn deps(w: &World) -> WorkerDeps {
        WorkerDeps {
            timeline: w.gaps.clone(),
            ..WorkerDeps::new(
                Arc::new(w.source.clone()),
                Arc::new(w.sink.clone()),
                w.docs.clone(),
            )
        }
    }

    /// The source's rows of `table`, as the sink's `id`s and `doc`s.
    fn source_rows(w: &World, table: &str) -> (Vec<i64>, Vec<Option<String>>) {
        let rows = w.source.rows(&t(table));
        let ids = rows
            .iter()
            .map(|r| match r.get("id") {
                Some(ColumnValue::Int64(i)) => *i,
                other => panic!("{other:?}"),
            })
            .collect();
        let docs = rows
            .iter()
            .map(|r| match r.get("doc") {
                Some(ColumnValue::Text(d)) => Some(d.clone()),
                _ => None,
            })
            .collect();
        (ids, docs)
    }

    /// A crash at each point leaves state a restart finishes from: the sink ends equal to the
    /// source.
    #[tokio::test]
    async fn a_restart_after_a_crash_at_any_point_converges() {
        type At = fn(&HookPoint) -> bool;
        let points: [(&str, At, usize); 4] = [
            (
                "after a commit",
                |p| matches!(p, HookPoint::SinkCommitted { .. }),
                2,
            ),
            (
                "after a checkpoint",
                |p| matches!(p, HookPoint::CheckpointPersisted { .. }),
                2,
            ),
            (
                "after a chunk",
                |p| matches!(p, HookPoint::ChunkEmitted { .. }),
                2,
            ),
            (
                "after the last chunk",
                |p| matches!(p, HookPoint::ChunkEmitted { .. }),
                4,
            ),
        ];
        for (name, when, n) in points {
            let w = World::new(&["a"]);
            w.source.load(&t("a"), rows(1..=6));
            let p = mode("mode: initial, chunk_size: 2");
            let mut crashing = deps(&w);
            crashing.hooks = Arc::new(crate::test_support::CrashAfter::new(when, n));
            let end = run_with(&p, crashing, async |h| {
                w.source.commit(
                    FakeTxn::new()
                        .update(&t("a"), row(2, "streamed"))
                        .insert(&t("a"), row(8, "streamed")),
                );
                let _ = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                    let mut st = h.status.clone();
                    let _ = st.wait_for(|_| false).await;
                })
                .await;
            })
            .await;
            assert!(
                matches!(end, Err(WorkerError::Crashed(_))),
                "{name}: {end:?}"
            );
            w.source.commit(
                FakeTxn::new().delete(&t("a"), Row(vec![("id".into(), ColumnValue::Int64(1))])),
            );
            let end = run_with(&p, deps(&w), async |h| streamed(&h.status, &w).await).await;
            assert_eq!(end.unwrap(), Exit::Drained, "{name}");
            let (ids, docs) = source_rows(&w, "a");
            assert_eq!(w.ids("a"), ids, "{name}");
            assert_eq!(w.text("a", "doc"), docs, "{name}");
        }
    }

    #[tokio::test]
    async fn a_newer_owner_stops_the_worker() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let end = run_with(&mode("mode: never"), deps(&w), async |h| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&h.status, &w).await;
            w.sink.take_over(&t("a"), 9);
            w.source.commit(FakeTxn::new().insert(&t("a"), row(2, "x")));
            let mut st = h.status.clone();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), st.wait_for(|_| false))
                .await;
        })
        .await;
        assert!(
            matches!(
                end,
                Err(WorkerError::Fenced {
                    current_epoch: 9,
                    ..
                })
            ),
            "{end:?}"
        );
        assert_eq!(w.ids("a"), [1]);
    }

    /// A newer owner wrote the table: the evolve of a column the stream added is fenced, the
    /// worker stops, and nothing of the transaction lands.
    #[tokio::test]
    async fn a_newer_owner_stops_the_worker_at_an_evolve() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let end = run_with(&mode("mode: never"), deps(&w), async |h| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&h.status, &w).await;
            w.sink.take_over(&t("a"), 9);
            w.source.alter(&t("a"), noted());
            let mut r = row(2, "x");
            r.0.push(("note".into(), ColumnValue::Text("n".into())));
            w.source.commit(FakeTxn::new().insert(&t("a"), r));
            // The status channel closes when the worker ends.
            let mut st = h.status.clone();
            let _ =
                tokio::time::timeout(std::time::Duration::from_secs(10), st.wait_for(|_| false))
                    .await;
        })
        .await;
        assert!(
            matches!(
                end,
                Err(WorkerError::Fenced {
                    current_epoch: 9,
                    ..
                })
            ),
            "{end:?}"
        );
        assert_eq!(w.ids("a"), [1]);
        let content = w.sink.content(&t("a")).unwrap();
        assert!(content.column_by_name("note").is_none(), "nothing evolved");
    }

    /// A lake that holds `x`, a table the config doesn't name and the cache doesn't know (a job's
    /// copy, a table taken out of the config), with a marker on the first server, beside the
    /// streamed `a`.
    async fn lake_with_an_untracked_table(w: &World) -> CommitMarker {
        let pg = |timeline| ServerIdentity::Postgres {
            system_identifier: 7,
            timeline,
        };
        w.source.outside_config(&t("x"));
        w.source.set_server(Some(pg(1)));
        let (end, _) = run(w, &mode("mode: never"), async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&status, w).await;
        })
        .await;
        end.unwrap();
        let spec = TableSpec::new(&w.source.schema(&t("x")), vec![]).unwrap();
        w.sink.ensure_table(&spec).await.unwrap();
        let columns = w.sink.table_state(&t("x")).await.unwrap().schema.unwrap();
        let marked = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        let at = marked.committed_position.clone();
        let cs = TableChangeSet {
            table: t("x"),
            schema: columns,
            identifier: vec!["id".into()],
            truncate: false,
            upserts: vec![],
            deletes: vec![],
            position: PositionRange {
                start: at.clone(),
                end: at.clone(),
                last_change: at,
            },
            split: None,
            snapshot: false,
            reposition: true,
            moved_unchanged: 0,
            nulled_unchanged: 0,
        };
        w.sink.commit(cs, marked.clone()).await.unwrap();
        marked
    }

    /// DA-SRC-32: a held table the sink refuses the reposition of halts `SINK_REJECTED` (it shows
    /// in the status, and the halt registry records it), the start goes on, and the other tables
    /// are repositioned.
    #[tokio::test]
    async fn a_refused_reposition_halts_that_table_and_the_start_goes_on() {
        let w = World::new(&["a", "x"]);
        let old = lake_with_an_untracked_table(&w).await;
        w.sink
            .fail(SinkOp::Commit, Some(&t("x")), 1, || SinkError::Permanent {
                reason: "refused".into(),
            });
        w.source.fail_over(
            ServerIdentity::Postgres {
                system_identifier: 7,
                timeline: 2,
            },
            Lsn(0x100),
        );
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        match st.halted.get(&t("x")) {
            Some(HaltReason::SinkRejected { detail }) => {
                assert!(detail.contains("reposition fails"), "{detail}");
                assert!(detail.contains("refused"), "{detail}");
            }
            other => panic!("{other:?}"),
        }
        let halts = w.docs.halts().await.unwrap().tables;
        assert!(
            halts
                .iter()
                .any(|h| h.table == t("x") && matches!(h.reason, HaltReason::SinkRejected { .. })),
            "{halts:?}"
        );
        let moved = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert_eq!(moved.committed_position, SourcePosition::Pg(Lsn(0x100)));
        let x = w.sink.table_state(&t("x")).await.unwrap().marker.unwrap();
        assert_eq!(x, old, "x's marker stays: its reposition was refused");
    }

    /// The prefix a refused reposition's halt is recorded with is persisted (D-M12c.4): halts
    /// that earlier versions recorded must still be told apart from other sink rejections.
    #[test]
    fn a_recorded_refused_repositions_halt_is_told_by_its_persisted_prefix() {
        let halt = |detail: &str| HaltReason::SinkRejected {
            detail: detail.into(),
        };
        assert!(refused_reposition(&halt(
            "the source changed, and its reposition fails: a key outside the range"
        )));
        assert!(!refused_reposition(&halt("a key outside the range")));
        assert!(!refused_reposition(&HaltReason::UnsafeDdl {
            detail: "the source changed, and its reposition fails: x".into(),
        }));
    }

    /// DA-SRC-37: the halt of a refused reposition outlives the next start while the lake holds
    /// the table, though the pipeline tracks it neither then nor before: the checkpoint names the
    /// new server, so no start repositions the table again, and tracked later it would skip the
    /// new server's changes up to its old marker. Once the table leaves the lake, the halt goes.
    #[tokio::test]
    async fn a_refused_repositions_halt_stays_while_the_lake_holds_the_table() {
        let w = World::new(&["a", "x"]);
        lake_with_an_untracked_table(&w).await;
        w.sink
            .fail(SinkOp::Commit, Some(&t("x")), 1, || SinkError::Permanent {
                reason: "refused".into(),
            });
        w.source.fail_over(
            ServerIdentity::Postgres {
                system_identifier: 7,
                timeline: 2,
            },
            Lsn(0x100),
        );
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(
            matches!(
                st.halted.get(&t("x")),
                Some(HaltReason::SinkRejected { .. })
            ),
            "{:?}",
            st.halted
        );
        assert!(
            w.docs
                .halts()
                .await
                .unwrap()
                .tables
                .iter()
                .any(|h| h.table == t("x")),
            "the halt stays recorded"
        );
        w.sink.drop_table(&t("x"));
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(!st.halted.contains_key(&t("x")), "{:?}", st.halted);
        assert!(
            !w.docs
                .halts()
                .await
                .unwrap()
                .tables
                .iter()
                .any(|h| h.table == t("x")),
            "the halt of a table the lake no longer holds goes"
        );
    }

    /// DA-SRC-32: a held table that records no key, and that the pipeline doesn't track either,
    /// has no key to reposition under: its marker stays, and the status says so.
    #[tokio::test]
    async fn a_held_table_with_no_key_is_warned_about() {
        let w = World::new(&["a", "x"]);
        let old = lake_with_an_untracked_table(&w).await;
        w.sink.forget_key(&t("x"));
        w.source.fail_over(
            ServerIdentity::Postgres {
                system_identifier: 7,
                timeline: 2,
            },
            Lsn(0x100),
        );
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        assert!(
            st.warnings
                .iter()
                .any(|m| m.contains("public.x") && m.contains("records no key")),
            "{:?}",
            st.warnings
        );
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        let x = w.sink.table_state(&t("x")).await.unwrap().marker.unwrap();
        assert_eq!(x, old);
        let moved = w.sink.table_state(&t("a")).await.unwrap().marker.unwrap();
        assert_eq!(moved.committed_position, SourcePosition::Pg(Lsn(0x100)));
    }

    /// The sink holds the table under another key (the source's key, or its override, changed
    /// since the table was created): its first commit is refused, the table halts
    /// `SINK_REJECTED` naming both keys, and the other tables go on.
    #[tokio::test]
    async fn a_sink_table_keyed_otherwise_halts_the_table() {
        let w = World::new(&["a", "b"]);
        let mut spec = TableSpec::new(&w.source.schema(&t("a")), vec![]).unwrap();
        spec.identifier = vec!["id".into(), "doc".into()];
        w.sink.ensure_table(&spec).await.unwrap();
        let (end, st) = run(&w, &mode("mode: never"), async |status| {
            w.source.commit(
                FakeTxn::new()
                    .insert(&t("a"), row(1, "x"))
                    .insert(&t("b"), row(1, "x")),
            );
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        match st.halted.get(&t("a")) {
            Some(HaltReason::SinkRejected { detail }) => {
                assert!(detail.contains("keyed by"), "{detail}");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(w.ids("b"), [1]);
    }

    #[tokio::test]
    async fn a_lost_lease_stops_the_worker_before_its_next_commit() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let guard = Arc::new(crate::test_support::Switch::default());
        let mut d = deps(&w);
        d.guard = guard.clone();
        let end = run_with(&mode("mode: never"), d, async |h| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&h.status, &w).await;
            guard.0.store(true, std::sync::atomic::Ordering::SeqCst);
            w.source.commit(FakeTxn::new().insert(&t("a"), row(2, "x")));
            let mut st = h.status.clone();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), st.wait_for(|_| false))
                .await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::LeaseLost)), "{end:?}");
        assert_eq!(w.ids("a"), [1]);
    }

    /// Phase 0's writes so far on a first start of table `a`, in their order.
    async fn phase_0_writes(w: &World) -> usize {
        let slot = w.docs.slot().await.unwrap().map(|v| v.doc);
        [
            w.docs.state().await.unwrap().is_some(),
            slot.is_some(),
            !w.source.prepares().is_empty(),
            w.sink.table_state(&t("a")).await.unwrap().exists,
            w.docs.table_snapshot(&t("a")).await.unwrap().is_some(),
            w.docs.table_schema(&t("a")).await.unwrap().is_some(),
            slot.is_some_and(|d| !d.is_intent()),
        ]
        .into_iter()
        .filter(|&written| written)
        .count()
    }

    /// A first start writes the pipeline document, the slot intent, the slot (`prepare`), the
    /// sink table, the snapshot request, the schema and the checkpoint: seven writes, each asked
    /// of the guard. The lease lapsing before write `n + 1` leaves exactly `n`, and the next start
    /// completes the pipeline.
    #[tokio::test]
    async fn a_lease_lost_before_any_phase_0_write_stops_it_there() {
        for n in 0..7 {
            let w = World::new(&["a"]);
            w.source.load(&t("a"), rows(1..=3));
            let p = mode("mode: initial");
            let mut d = deps(&w);
            d.guard = Arc::new(Countdown(AtomicUsize::new(n)));
            let (worker, _handle) = PipelineWorker::new(&p, d, fast());
            let end = tokio::time::timeout(Duration::from_secs(5), worker.run())
                .await
                .expect("the lease lapses within Phase 0");
            assert!(matches!(end, Err(WorkerError::LeaseLost)), "{n}: {end:?}");
            assert_eq!(phase_0_writes(&w).await, n);
            let (end, _) = run(&w, &p, async |status| streamed(&status, &w).await).await;
            assert_eq!(end.unwrap(), Exit::Drained, "{n}");
            assert_eq!(w.ids("a"), [1, 2, 3], "{n}");
        }
    }

    /// A write retried while it fails transiently asks the guard before every try, as the writer
    /// does: the lease lapsing between two tries of `prepare` (the third write) or `ensure_table`
    /// (the fourth) stops it there, and the write never lands.
    #[tokio::test]
    async fn a_lease_lost_while_a_write_is_retried_stops_the_retry() {
        for n in [3, 4] {
            let w = World::new(&["a"]);
            w.source.load(&t("a"), rows(1..=3));
            if n == 3 {
                for _ in 0..3 {
                    w.source
                        .fail(Method::Prepare, SourceError::Transient("down".into()));
                }
            } else {
                w.sink
                    .fail(SinkOp::EnsureTable, None, 3, || SinkError::Transient {
                        reason: "down".into(),
                    });
            }
            let mut d = deps(&w);
            d.guard = Arc::new(Countdown(AtomicUsize::new(n)));
            let (worker, _handle) = PipelineWorker::new(&mode("mode: initial"), d, fast());
            let end = tokio::time::timeout(Duration::from_secs(5), worker.run())
                .await
                .expect("the lease lapses within Phase 0");
            assert!(matches!(end, Err(WorkerError::LeaseLost)), "{n}: {end:?}");
            assert_eq!(
                phase_0_writes(&w).await,
                n - 1,
                "{n}: the retried write never landed"
            );
        }
    }

    /// A lost stream position is replaced only under the lease: `reset_position` recreates the
    /// slot, a write like Phase 0's.
    #[tokio::test]
    async fn a_lost_position_is_not_replaced_once_the_lease_lapsed() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let guard = Arc::new(crate::test_support::Switch::default());
        let mut d = deps(&w);
        d.guard = guard.clone();
        let end = run_with(&mode("mode: never"), d, async |h| {
            streamed(&h.status, &w).await;
            guard.0.store(true, std::sync::atomic::Ordering::SeqCst);
            w.source.fail(
                Method::ResetPosition,
                SourceError::Permanent("reset_position was called".into()),
            );
            w.source.lose_slot();
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            let mut st = h.status.clone();
            let _ = tokio::time::timeout(Duration::from_secs(5), st.wait_for(|_| false)).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::LeaseLost)), "{end:?}");
    }

    #[tokio::test]
    async fn a_flush_command_flushes_now() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let p = Yaml {
            sink: "flush: { seconds: 3600 }",
            ..Yaml::default()
        }
        .build();
        let end = run_with(&p, deps(&w), async |h| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            let end = w.source.wal_end();
            wait_until("it is read", || {
                h.status.borrow().read.as_ref() == Some(&end)
            })
            .await;
            assert!(w.ids("a").is_empty());
            h.control.send(Command::Flush);
            streamed(&h.status, &w).await;
            assert_eq!(w.ids("a"), [1], "flushed before the drain");
        })
        .await;
        end.unwrap();
    }

    #[tokio::test]
    async fn a_failing_sink_shows_degraded_until_it_recovers() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.sink
            .fail(data_avalanche_testkit::SinkOp::Commit, None, 3, || {
                SinkError::Transient {
                    reason: "throttled".into(),
                }
            });
        let seen = std::sync::Mutex::new(false);
        let end = run_with(&mode("mode: never"), deps(&w), async |h| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            let mut st = h.status.clone();
            let _ = st.wait_for(|s| s.degraded.is_some()).await;
            *seen.lock().unwrap() = true;
            streamed(&h.status, &w).await;
            assert_eq!(h.status.borrow().degraded, None);
        })
        .await;
        end.unwrap();
        assert!(*seen.lock().unwrap());
        assert_eq!(w.ids("a"), [1]);
    }

    /// A start whose sink call fails transiently is `starting`, and says why: the worker's
    /// `degraded` holds the error from its first failure until the call goes through
    /// (DA-OPS-17).
    #[tokio::test]
    async fn a_start_retrying_the_sink_shows_why_until_it_goes_on() {
        let w = World::new(&["a"]);
        w.sink
            .fail(data_avalanche_testkit::SinkOp::EnsureTable, None, 5, || {
                SinkError::Transient {
                    reason: "Topic authorization failed (test)".into(),
                }
            });
        let end = run_with(&mode("mode: never"), deps(&w), async |h| {
            let mut st = h.status.clone();
            let shown = tokio::time::timeout(
                Duration::from_secs(5),
                st.wait_for(|s| s.degraded.is_some()),
            )
            .await
            .expect("the start shows why it retries")
            .unwrap()
            .clone();
            assert_eq!(shown.phase, Phase::Starting);
            assert_eq!(
                shown.degraded.as_deref(),
                Some("transient sink failure: Topic authorization failed (test)")
            );
            streamed(&h.status, &w).await;
            assert_eq!(h.status.borrow().degraded, None);
        })
        .await;
        end.unwrap();
    }

    /// The same for a source call of the start: its transient error is shown, then cleared.
    #[tokio::test]
    async fn a_start_retrying_the_source_shows_why_until_it_goes_on() {
        let w = World::new(&["a"]);
        for _ in 0..5 {
            w.source.fail(
                Method::Preflight,
                SourceError::Transient("connection refused (test)".into()),
            );
        }
        let end = run_with(&mode("mode: never"), deps(&w), async |h| {
            let mut st = h.status.clone();
            let shown = tokio::time::timeout(
                Duration::from_secs(5),
                st.wait_for(|s| s.degraded.is_some()),
            )
            .await
            .expect("the start shows why it retries")
            .unwrap()
            .clone();
            assert_eq!(shown.phase, Phase::Starting);
            assert_eq!(
                shown.degraded.as_deref(),
                Some("transient source error: connection refused (test)")
            );
            streamed(&h.status, &w).await;
            assert_eq!(h.status.borrow().degraded, None);
        })
        .await;
        end.unwrap();
    }

    /// A retry that ends clears only its own text: another failure shown since (the writer's)
    /// stays.
    #[test]
    fn a_retry_clears_only_its_own_degraded() {
        let (status, rx) = watch::channel(WorkerStatus::default());
        {
            let mut shown = Retrying::new(&status);
            shown.failed(&"transient sink failure: a");
            assert_eq!(
                rx.borrow().degraded.as_deref(),
                Some("transient sink failure: a")
            );
        }
        assert_eq!(rx.borrow().degraded, None);
        {
            let mut shown = Retrying::new(&status);
            shown.failed(&"transient sink failure: a");
            status.send_modify(|st| st.degraded = Some("table b: the writer's".into()));
        }
        assert_eq!(
            rx.borrow().degraded.as_deref(),
            Some("table b: the writer's")
        );
    }

    /// DA-OPS-17: the writer's failing commit is `degraded`; a session that ends while it is
    /// (the lease lapses mid-retry, the writer is cut off) takes the text with it, so the
    /// worker's last status doesn't show it beside its end.
    #[tokio::test]
    async fn a_writers_degraded_ends_with_its_session() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.sink
            .fail(SinkOp::Commit, None, usize::MAX, || SinkError::Transient {
                reason: "throttled".into(),
            });
        let guard = Arc::new(crate::test_support::Switch::default());
        let mut d = deps(&w);
        d.guard = guard.clone();
        let end = run_with(&mode("mode: never"), d, async |h| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            let mut st = h.status.clone();
            let shown = tokio::time::timeout(
                Duration::from_secs(5),
                st.wait_for(|s| s.degraded.is_some()),
            )
            .await
            .expect("the writer shows its failing commit")
            .unwrap()
            .degraded
            .clone();
            assert_eq!(shown.as_deref(), Some("table public.a: throttled"));
            guard.0.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = tokio::time::timeout(Duration::from_secs(5), st.wait_for(|_| false)).await;
            assert_eq!(h.status.borrow().degraded, None, "the session took it");
        })
        .await;
        assert!(matches!(end, Err(WorkerError::LeaseLost)), "{end:?}");
    }

    /// Review Focus 2: a retry loop that ends without success (a permanent error, a lapsed
    /// lease, its future dropped) leaves nothing degraded, having shown its error meanwhile.
    #[tokio::test]
    async fn a_retry_that_ends_without_success_leaves_nothing_degraded() {
        let (status, rx) = watch::channel(WorkerStatus::default());
        let (_control, commands) = crate::control::control();
        let tries = Retries {
            tuning: fast(),
            status,
            stop: commands.stopping(),
        };
        let throttled = || SinkError::Transient {
            reason: "throttled".into(),
        };
        let shown = || rx.borrow().degraded.clone();

        // Transient, then permanent.
        let calls = AtomicUsize::new(0);
        let seen = std::sync::Mutex::new(None);
        let r: Result<(), _> = sink_retry(
            &tries,
            || Ok(()),
            || {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n > 0 {
                    *seen.lock().unwrap() = shown();
                }
                async move {
                    Err(match n {
                        0 => throttled(),
                        _ => SinkError::Permanent {
                            reason: "refused".into(),
                        },
                    })
                }
            },
        )
        .await;
        assert!(
            matches!(r, Err(WorkerError::Sink(SinkError::Permanent { .. }))),
            "{r:?}"
        );
        assert_eq!(
            seen.lock().unwrap().as_deref(),
            Some("transient sink failure: throttled")
        );
        assert_eq!(shown(), None, "a permanent error clears it");

        // Transient, then the lease lapses: `may_write` refuses the next try.
        let lapsed = AtomicBool::new(false);
        let r: Result<(), _> = sink_retry(
            &tries,
            || {
                if lapsed.load(std::sync::atomic::Ordering::SeqCst) {
                    *seen.lock().unwrap() = shown();
                    Err(WorkerError::LeaseLost)
                } else {
                    Ok(())
                }
            },
            || {
                lapsed.store(true, std::sync::atomic::Ordering::SeqCst);
                async { Err(throttled()) }
            },
        )
        .await;
        assert!(matches!(r, Err(WorkerError::LeaseLost)), "{r:?}");
        assert_eq!(
            seen.lock().unwrap().as_deref(),
            Some("transient sink failure: throttled")
        );
        assert_eq!(shown(), None, "a lapsed lease clears it");

        // Transient for ever, the retry cut off: its future is dropped.
        *seen.lock().unwrap() = None;
        let r = tokio::time::timeout(
            Duration::from_millis(50),
            write_retry(
                &tries,
                || Ok(()),
                || {
                    if let Some(text) = shown() {
                        *seen.lock().unwrap() = Some(text);
                    }
                    async { Err::<(), _>(SourceError::Transient("connection refused".into())) }
                },
            ),
        )
        .await;
        assert!(r.is_err(), "still retrying when cut off");
        assert_eq!(
            seen.lock().unwrap().as_deref(),
            Some("transient source error: connection refused")
        );
        assert_eq!(shown(), None, "a dropped retry clears it");
    }

    /// A world whose pipeline ran once, its slot and checkpoint at the log's end.
    async fn streaming() -> World {
        let w = World::new(&["a"]);
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await;
        })
        .await;
        assert_eq!(end.unwrap(), Exit::Drained);
        w
    }

    /// Runs a worker whose calls fail from the start, asks it to drain once it shows why, and
    /// returns how it ended, within a second.
    async fn drained_in_an_outage(w: &World, p: &Pipeline) -> Result<Exit, WorkerError> {
        let (worker, handle) = PipelineWorker::new(p, deps(w), slow());
        let mut st = handle.status.clone();
        let driver = async {
            st.wait_for(|s| s.degraded.is_some()).await.unwrap();
            handle.control.send(Command::Drain);
        };
        let run = async { tokio::join!(worker.run(), driver).0 };
        tokio::time::timeout(Duration::from_secs(1), run)
            .await
            .expect("the drain ends the retries")
    }

    /// Retries far longer apart than a test waits.
    fn slow() -> Tuning {
        let hour = Backoff {
            first: Duration::from_secs(3600),
            max: Duration::from_secs(3600),
        };
        Tuning {
            source_backoff: hour,
            sink_backoff: hour,
            ..fast()
        }
    }

    /// A worker whose start waits for the source or the sink to answer ends at once when it is
    /// asked to, as drained (DA-CLUS-17): a stop, a hand-off or a shutdown doesn't wait
    /// `drain_timeout` for an outage.
    #[tokio::test]
    async fn a_drain_ends_a_start_that_retries() {
        let p = mode("mode: initial");
        for method in [Method::Preflight, Method::ResolveTables, Method::Prepare] {
            let w = World::new(&["a"]);
            w.source
                .fail(method, SourceError::Transient("connection refused".into()));
            let end = drained_in_an_outage(&w, &p).await;
            assert!(matches!(end, Ok(Exit::Drained)), "{method:?}: {end:?}");
        }
        for op in [SinkOp::TableState, SinkOp::EnsureTable] {
            let w = World::new(&["a"]);
            w.sink.fail(op, None, 1, || SinkError::Transient {
                reason: "503".into(),
            });
            let end = drained_in_an_outage(&w, &p).await;
            assert!(matches!(end, Ok(Exit::Drained)), "{op:?}: {end:?}");
        }
    }

    /// The same for a schema change the sink can't take for now: the session's evolve is retried
    /// outside the event loop, which alone reads the commands.
    #[tokio::test]
    async fn a_drain_ends_an_evolve_that_retries() {
        let w = streaming().await;
        w.sink
            .fail(SinkOp::Evolve, None, 1, || SinkError::Transient {
                reason: "503".into(),
            });
        w.source.alter(&t("a"), noted());
        w.source
            .commit(FakeTxn::new().insert(&t("a"), noted_row(1)));
        let end = drained_in_an_outage(&w, &mode("mode: never")).await;
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
        let (end, _) = run(&w, &mode("mode: never"), async |status| {
            streamed(&status, &w).await
        })
        .await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert_eq!(w.ids("a"), [1], "read again from the checkpoint");
    }

    /// A drain the session read with a transaction open outlives it: the stream then fails, and
    /// the run ends as drained, with no wait for the backoff and no next session, whether the
    /// source stays away, is back at once, or lost the position (DA-CLUS-17).
    #[tokio::test(start_paused = true)]
    async fn a_drain_outlives_the_session_that_read_it() {
        let transient = || SourceError::Transient("connection reset".into());
        let lost = SourceError::PositionUnreachable {
            position: "0/100".into(),
            detail: "removed".into(),
        };
        for (case, error, away, tuning) in [
            ("away", transient(), true, slow()),
            ("back at once", transient(), false, fast()),
            ("position lost", lost, false, fast()),
        ] {
            let w = streaming().await;
            // Every stream starts a transaction that never commits.
            w.source.inject_item(
                usize::MAX,
                data_avalanche_core::StreamItem::Begin {
                    xid: 900,
                    commit_ts_micros: 1,
                    txn: w.source.wal_end(),
                },
            );
            let (worker, handle) = PipelineWorker::new(&mode("mode: never"), deps(&w), tuning);
            let mut st = handle.status.clone();
            let driver = async {
                st.wait_for(|s| s.phase == Phase::Streaming).await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
                handle.control.send(Command::Drain);
                st.wait_for(|s| s.phase == Phase::Draining).await.unwrap();
                if away {
                    w.source.fail(Method::OpenStream, transient());
                }
                w.source.fail(Method::Next, error);
            };
            let run = async { tokio::join!(worker.run(), driver).0 };
            let end = tokio::time::timeout(Duration::from_secs(1), run)
                .await
                .unwrap_or_else(|_| panic!("{case}: the drain was lost"));
            assert!(matches!(end, Ok(Exit::Drained)), "{case}: {end:?}");
        }
    }

    /// A panic in the writer, while the stream runs or after the drain's last flush, and one in a
    /// chunk read, ends the worker with its message: it isn't a drain that lost a flush
    /// (DA-CLUS-18), nor a protocol error, and the worker may run again.
    #[tokio::test]
    async fn a_panicked_task_ends_the_worker_as_a_panic() {
        let panicked = |end: Result<Exit, WorkerError>, task: &str, message: &str| match end {
            Err(e @ WorkerError::Panicked { .. }) => {
                assert_eq!(e.recovery(), crate::Recovery::Retry);
                assert_eq!(e.to_string(), format!("{task} panicked: {message}"));
            }
            other => panic!("{other:?}"),
        };
        for flush in ["flush: { seconds: 0 }", "flush: { seconds: 3600 }"] {
            let w = streaming().await;
            w.sink.fail(SinkOp::Commit, None, 1, || panic!("boom"));
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            let end = run_with(
                &crate::test_support::pipeline("", flush, ""),
                deps(&w),
                async |h| {
                    let mut st = h.status.clone();
                    let read = Some(w.source.wal_end());
                    let _ = st.wait_for(|s| s.read == read).await;
                },
            )
            .await;
            panicked(end, "the sink writer", "boom");
            assert_eq!(w.ids("a"), Vec::<i64>::new());
            let (end, _) = run(&w, &mode("mode: never"), async |status| {
                streamed(&status, &w).await
            })
            .await;
            assert_eq!(end.unwrap(), Exit::Drained);
            assert_eq!(w.ids("a"), [1], "the next run reads it again");
        }
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=3));
        w.source.panic_in(Method::ReadChunk);
        let end = run_with(&mode("mode: initial"), deps(&w), async |h| {
            h.control.closed().await;
        })
        .await;
        panicked(end, "a chunk read", "ReadChunk panicked");
    }

    /// The catalog down for longer than `augment_attempts` as a schema change arrives halts
    /// nothing (DA-SCHEMA-11): the stream is read again from the checkpoint until the catalog
    /// answers, and the change is applied then. The same at a fresh start's baseline.
    #[tokio::test(start_paused = true)]
    async fn a_catalog_outage_at_a_schema_change_halts_nothing() {
        let down = |w: &World| {
            for _ in 0..8 {
                w.source.fail(
                    Method::Augment,
                    SourceError::Transient("starting up".into()),
                );
            }
        };
        let evolved = |w: &World, st: &WorkerStatus| {
            assert!(st.halted.is_empty(), "{:?}", st.halted);
            assert_eq!(w.ids("a"), [1, 2]);
            let content = w.sink.content(&t("a")).unwrap();
            assert!(content.column_by_name("note").is_some());
        };
        let w = streaming().await;
        let p = mode("mode: never");
        let running = run(&w, &p, async |status| {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            streamed(&status, &w).await;
            down(&w);
            w.source.alter(&t("a"), noted());
            w.source
                .commit(FakeTxn::new().insert(&t("a"), noted_row(2)));
            streamed(&status, &w).await;
        });
        let (end, st) = tokio::time::timeout(Duration::from_secs(60), running)
            .await
            .expect("the change is applied once the catalog answers");
        assert_eq!(end.unwrap(), Exit::Drained);
        evolved(&w, &st);
        assert!(st.reconnects >= 2, "{}", st.reconnects);

        // The slot lost and the table altered meanwhile: the start baselines the sink's table.
        w.source.lose_slot();
        w.source.alter(&t("a"), schema("a"));
        down(&w);
        let running = run(&w, &p, async |status| streamed(&status, &w).await);
        let (end, st) = tokio::time::timeout(Duration::from_secs(60), running)
            .await
            .expect("the start goes on once the catalog answers");
        assert_eq!(end.unwrap(), Exit::Drained);
        evolved(&w, &st);
    }

    /// A drain while the catalog of a schema change is retried ends the run as drained, at once,
    /// with no halt, and the flush the writer has in hand is made durable (DA-CLUS-17).
    #[tokio::test(start_paused = true)]
    async fn a_drain_ends_a_catalog_retry_with_the_flush_durable() {
        let w = streaming().await;
        let (worker, handle) = PipelineWorker::new(&mode("mode: never"), deps(&w), slow());
        let status = handle.status.clone();
        w.sink.hold_commits();
        w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
        let driver = async {
            wait_until("the insert waits in the sink", || {
                w.sink.waiting_commits() == 1
            })
            .await;
            for _ in 0..8 {
                w.source.fail(
                    Method::Augment,
                    SourceError::Transient("starting up".into()),
                );
            }
            w.source.alter(&t("a"), noted());
            w.source
                .commit(FakeTxn::new().insert(&t("a"), noted_row(2)));
            tokio::time::sleep(Duration::from_millis(50)).await;
            handle.control.send(Command::Drain);
            tokio::time::sleep(Duration::from_millis(50)).await;
            w.sink.release_commits();
        };
        let running = async { tokio::join!(worker.run(), driver).0 };
        let end = tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .expect("the drain ends the wait");
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
        assert_eq!(w.ids("a"), [1], "the flush in hand is durable");
        let st = status.borrow();
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        assert!(w.docs.halts().await.unwrap().tables.is_empty());
    }

    fn noted_row(id: i64) -> Row {
        let mut r = row(id, "x");
        r.0.push(("note".into(), ColumnValue::Text("n".into())));
        r
    }

    fn noted() -> TableSchema {
        TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("note", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    /// A fresh start caches the baselined schemas before it persists its new checkpoint: a crash
    /// in between leaves the checkpoint before it, so the next start is fresh again rather than a
    /// resume under a stale cache, and the sink converges.
    #[tokio::test]
    async fn a_crash_between_a_fresh_starts_schemas_and_checkpoint_starts_fresh_again() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=2));
        let p = mode("mode: initial");
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        let before = w.source.wal_end();
        w.source.alter(&t("a"), noted());
        let mut r = row(3, "x");
        r.0.push(("note".into(), ColumnValue::Text("n".into())));
        w.source.commit(FakeTxn::new().insert(&t("a"), r));
        w.source.lose_slot();
        let mut crashing = deps(&w);
        crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SchemasCached)));
        let end = run_with(&p, crashing, async |_| {}).await;
        assert!(
            matches!(end, Err(WorkerError::Crashed(HookPoint::SchemasCached))),
            "{end:?}"
        );
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached, w.source.schema(&t("a")), "cached before the crash");
        assert_eq!(
            SourcePosition::Pg(slot_lsn(&w).await),
            before,
            "not yet the checkpoint"
        );
        let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert_eq!(
            w.source.prepares().last(),
            Some(&Some(before)),
            "the checkpoint before the crash: the start is fresh again"
        );
        assert!(
            !st.warnings
                .iter()
                .any(|m| m.contains("changed since the checkpoint")),
            "{:?}",
            st.warnings
        );
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached, w.source.schema(&t("a")));
        assert_eq!(w.ids("a"), [1, 2, 3]);
        assert_eq!(w.text("a", "note"), [None, None, Some("n".to_owned())]);
    }

    /// DA-SRC-25: on a source that compares column names without case (MySQL), a column whose
    /// catalog spelling changed case alone while the pipeline was down is the same column: no
    /// drift, and the cache keeps the sink's spelling. On PostgreSQL it is a change.
    #[tokio::test]
    async fn a_change_of_case_alone_is_no_drift_where_names_fold() {
        let recased = || {
            TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("DOC", V::Text, "text"),
                ],
                vec!["id".into()],
            )
            .unwrap()
        };
        let drift = |st: &WorkerStatus| {
            st.warnings
                .iter()
                .any(|m| m.contains("changed since the checkpoint"))
        };
        for fold in [true, false] {
            let w = World::new(&["a"]);
            w.source.load(&t("a"), rows(1..=2));
            let p = mode("mode: initial");
            run(&w, &p, async |status| streamed(&status, &w).await)
                .await
                .0
                .unwrap();
            if fold {
                w.source.fold_column_names();
            }
            w.source.alter(&t("a"), recased());
            let (end, st) = run(&w, &p, async |status| streamed(&status, &w).await).await;
            assert_eq!(end.unwrap(), Exit::Drained);
            assert_eq!(drift(&st), !fold, "fold {fold}: {:?}", st.warnings);
            if fold {
                let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
                assert_eq!(cached.columns()[1].name, "doc", "the sink's spelling");
            }
        }
    }

    /// DA-SRC-25, D-M12d.3: where names fold, a sink table the operator dropped is made again at
    /// a resume under the spelling the session writes it with, the cached one, not the catalog's,
    /// whose key changed case alone: the session's first commit lands instead of halting the
    /// table (final review O-1). The commit is the session's, made here by hand: the fake stream
    /// names a change's columns as PostgreSQL does, where MySQL's rows decode by position under
    /// the cached schema.
    #[tokio::test]
    async fn a_dropped_sink_table_is_made_again_under_the_cached_spelling() {
        let w = World::new(&["a"]);
        let p = mode("mode: never");
        run(&w, &p, async |status| streamed(&status, &w).await)
            .await
            .0
            .unwrap();
        w.source.fold_column_names();
        w.source.alter(
            &t("a"),
            TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new("ID", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("doc", V::Text, "text"),
                ],
                vec!["ID".into()],
            )
            .unwrap(),
        );
        w.sink.drop_table(&t("a"));
        let (mut core, _control, status) = w.core(&p, &[]);
        start(&mut core, None).await.unwrap();
        assert!(status.borrow().halted.is_empty());
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached.identifier(), ["id"]);
        assert_eq!(
            cached,
            schema("a").with_source_id(cached.source_id().unwrap())
        );
        let mut acc = accumulator(&["a"], 0x10_000);
        txn(&mut acc, 1, 0x10_100, &[("a", 1, "x")]);
        for cs in acc.flush().change_sets {
            let marker = CommitMarker {
                owner_epoch: core.owner_epoch,
                committed_position: cs.position.end.clone(),
                pipeline_id: core.settings.pipeline_id.clone(),
                pin: None,
                snapshot: None,
            };
            w.sink.commit(cs, marker).await.unwrap();
        }
        assert_eq!(w.ids("a"), [1]);
        let made = w.sink.table_state(&t("a")).await.unwrap();
        assert_eq!(made.identifier, ["id"], "the cached spelling");
    }

    /// Phase 0's rescan of the tables gone from the source's list warns once per failure streak:
    /// two failing starts warn once and halt nothing; a start whose rescan succeeds halts the
    /// dropped table and ends the streak, so the next failure warns again. A start with nothing
    /// gone ends the streak too.
    #[tokio::test]
    async fn a_failing_rescan_of_gone_tables_warns_once_per_streak() {
        let w = World::new(&["a", "b", "c", "d"]);
        w.started(&["a", "b", "c", "d"]).await;
        w.source.drop_table(&t("b"));
        let (mut core, _control, status) = w.core(&mode("mode: never"), &[]);
        let gone = || -> Vec<String> {
            status
                .borrow()
                .warnings
                .iter()
                .filter(|m| m.contains("the source no longer lists"))
                .cloned()
                .collect()
        };
        for _ in 0..2 {
            w.source.fail(
                Method::Rescan,
                SourceError::Transient("catalog busy".into()),
            );
            start(&mut core, None).await.unwrap();
        }
        let first = gone();
        assert_eq!(first.len(), 1, "{first:?}");
        assert!(
            first[0].contains("public.b") && first[0].contains("catalog busy"),
            "{first:?}"
        );
        assert!(w.docs.halts().await.unwrap().tables.is_empty());
        start(&mut core, None).await.unwrap();
        assert_eq!(gone(), first, "a rescan that succeeds warns nothing");
        let halts = w.docs.halts().await.unwrap().tables;
        assert!(
            matches!(&halts[..], [h] if h.table == t("b") && h.reason == HaltReason::TableDropped),
            "{halts:?}"
        );
        w.source.drop_table(&t("c"));
        w.source.fail(
            Method::Rescan,
            SourceError::Transient("catalog busy again".into()),
        );
        start(&mut core, None).await.unwrap();
        let second = gone();
        assert_eq!(second.len(), 2, "a new streak: {second:?}");
        assert!(
            second[1].contains("public.c") && second[1].contains("catalog busy again"),
            "{second:?}"
        );
        w.source.create_table(crate::test_support::schema("c"));
        start(&mut core, None).await.unwrap();
        assert_eq!(gone(), second, "nothing gone: no rescan, no warning");
        w.source.drop_table(&t("d"));
        w.source.fail(
            Method::Rescan,
            SourceError::Transient("catalog busy once more".into()),
        );
        start(&mut core, None).await.unwrap();
        let third = gone();
        assert_eq!(third.len(), 3, "nothing gone ended the streak: {third:?}");
        assert!(
            third[2].contains("public.d") && third[2].contains("catalog busy once more"),
            "{third:?}"
        );
    }

    /// A table that gained a column while the worker was down, snapshotted again under
    /// `always`: its reads wait for a rescan to bring the schema up to date, so the snapshot
    /// reads the new column (D-M6a.11), and no read happens under the old schema.
    #[tokio::test]
    async fn a_table_changed_while_down_is_rescanned_before_its_snapshot() {
        let w = World::new(&["a"]);
        w.source.load(&t("a"), rows(1..=1));
        let p = mode("mode: always");
        let (end, _) = run(&w, &p, async |status| streamed(&status, &w).await).await;
        assert_eq!(end.unwrap(), Exit::Drained);
        let noted = TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
                ColumnSchema::new("note", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        w.source.alter(&t("a"), noted);
        let mut r = row(1, "x");
        r.0.push(("note".into(), ColumnValue::Text("n".into())));
        w.source.load(&t("a"), vec![r]);
        let before = w.source.reads(&t("a"));
        let (end, st) = run(&w, &p, async |status| {
            wait_until("the snapshot is durable", || {
                let st = status.borrow();
                st.phase == Phase::Streaming
                    && st.snapshots.is_empty()
                    && w.text("a", "note") == [Some("n".to_owned())]
            })
            .await;
        })
        .await;
        assert_eq!(end.unwrap(), Exit::Drained);
        assert!(
            st.warnings
                .iter()
                .any(|m| m.contains("changed since the checkpoint")),
            "{:?}",
            st.warnings
        );
        assert_eq!(
            w.source.reads(&t("a")) - before,
            2,
            "the chunk, then the empty one: none under the old schema"
        );
    }

    /// A re-snapshot after a lost position is timed from its own start, not from the run's first
    /// snapshot of the table (final review C1). The run's first snapshot of `a` began longer ago
    /// than `timeouts.snapshot`; Phase 0 reruns after a lost position, and the snapshot it
    /// requests runs without a `SNAPSHOT_TIMEOUT` halt. The old start is set directly, so only
    /// the re-snapshot runs under the limit, with seconds to spare, and `a`'s read is held until
    /// a tick has checked the limit: `b`, which an open writer blocks, is rechecked at the tick,
    /// after the limit check (re-review N4).
    #[tokio::test]
    async fn a_snapshot_after_a_lost_position_is_timed_from_its_own_start() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.source.load(&t("b"), rows(1..=2));
        let (mut core, control, status) = w.core(&mode("mode: initial"), &[]);
        let limit = std::time::Duration::from_secs(5);
        core.settings.snapshot_timeout = limit;
        // `a` reads while `b` waits for its writer.
        core.settings.parallelism = 2;
        let long_ago = Instant::now()
            .checked_sub(limit * 2)
            .expect("the clock is past ten seconds");
        core.snapshot_started.insert(t("a"), long_ago);
        w.source.lose_slot();
        let lost = core.settings.checkpoint.load(&core.docs).await.unwrap();
        let from = core
            .source
            .reset_position(&lost.unwrap().checkpoint)
            .await
            .unwrap();
        start(&mut core, Some(from)).await.unwrap();
        let xid = w.source.open_writer(&[t("b")]);
        w.source.hold_reads();
        let before = w.source.in_flights();
        let session = Session::open(&mut core).await.unwrap().unwrap();
        let driver = async {
            wait_until("a tick has rechecked `b`'s writer", || {
                w.source.in_flights() >= before + 2
            })
            .await;
            w.source.release_reads();
            w.source.abort_writer(xid);
            streamed(&status, &w).await;
            control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(session.run(), driver);
        assert!(matches!(end.unwrap(), End::Exit(Exit::Drained)));
        let st = status.borrow().clone();
        assert!(st.halted.is_empty(), "halted: {:?}", st.halted);
        assert_eq!((w.ids("a"), w.ids("b")), (vec![1, 2], vec![1, 2]));
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::Completed);
    }

    /// A table Phase 0 halts after deciding to snapshot it gets no `in_progress` document (final
    /// review M5): the sink refuses to create it.
    #[tokio::test]
    async fn a_table_halted_in_phase_0_gets_no_snapshot_request() {
        let w = World::new(&["a", "b"]);
        w.sink.fail(
            data_avalanche_testkit::SinkOp::EnsureTable,
            Some(&t("a")),
            1,
            || SinkError::Permanent {
                reason: "refused".into(),
            },
        );
        let (mut core, _control, _status) = w.core(&mode("mode: initial"), &[]);
        start(&mut core, None).await.unwrap();
        let halts = w.docs.halts().await.unwrap().tables;
        assert!(
            matches!(&halts[..], [h] if h.table == t("a")
                && matches!(h.reason, HaltReason::SinkRejected { .. })),
            "{halts:?}"
        );
        assert_eq!(w.docs.table_snapshot(&t("a")).await.unwrap(), None);
        let b = w.docs.table_snapshot(&t("b")).await.unwrap().unwrap().doc;
        assert_eq!(b.status, SnapshotStatus::InProgress);
    }

    /// A pipeline with `sink` entries and pipeline-level `top` YAML (a line of its own).
    fn reloadable(sink: &str, top: &str) -> Pipeline {
        Yaml {
            tables: "\n      snapshots: { mode: never }",
            sink,
            pipeline: top,
            ..Yaml::default()
        }
        .build()
    }

    /// A reload reaches the running worker (config §1.2, class R): the new flush policy flushes
    /// the row the old one held, the rows carry the new name, and the source takes its settings,
    /// all in the same session.
    #[tokio::test]
    async fn a_reload_reaches_the_running_worker() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let held = reloadable("flush: { seconds: 3600, rows: 1000 }", "");
        let (worker, handle) = PipelineWorker::new(&held, deps(&w), fast());
        let driver = async {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(w.ids("a").is_empty(), "held by the flush policy");
            let mut next = reloadable("flush: { seconds: 0 }", "");
            next.name = "renamed".into();
            handle.control.send(Command::Reconfigure(Box::new(next)));
            wait_until("the held row lands", || w.ids("a") == [1]).await;
            assert_eq!(w.text("a", "_pipeline"), [Some("renamed".to_owned())]);
            assert_eq!(w.source.reconfigures(), 1);
            assert_eq!(w.source.opened().len(), 1, "the same session");
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
    }

    /// A reload re-arms the session's timers: periodic rescans, off when the session opened, run
    /// at the new interval.
    #[tokio::test]
    async fn a_reload_rearms_the_rescans() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let off = "\n    schema_evolution: { rescan_interval: 0s }";
        let p = reloadable("flush: { seconds: 0 }", off);
        let (worker, handle) = PipelineWorker::new(&p, deps(&w), fast());
        let driver = async {
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            wait_until("streaming", || w.ids("a") == [1]).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(w.source.rescans(), 0, "rescans are off");
            let every = "\n    schema_evolution: { rescan_interval: 1s }";
            let next = reloadable("flush: { seconds: 0 }", every);
            handle.control.send(Command::Reconfigure(Box::new(next)));
            wait_until("a rescan runs", || w.source.rescans() > 0).await;
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
    }

    /// A buffer made smaller than a flush that waits for room lets it through once there is room
    /// under the new size: the wait is capped at the new size, so it can't wait for ever.
    #[tokio::test]
    async fn a_smaller_buffer_lets_a_waiting_flush_through() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let p = reloadable("flush: { seconds: 0 }, buffer_capacity_rows: 4", "");
        let (worker, handle) = PipelineWorker::new(&p, deps(&w), fast());
        let driver = async {
            w.sink.hold_commits();
            let mut four = FakeTxn::new();
            for id in 1..=4 {
                four = four.insert(&t("a"), row(id, "x"));
            }
            w.source.commit(four);
            wait_until("the first flush waits", || w.sink.waiting_commits() == 1).await;
            let mut three = FakeTxn::new();
            for id in 5..=7 {
                three = three.insert(&t("a"), row(id, "x"));
            }
            w.source.commit(three);
            tokio::time::sleep(Duration::from_millis(100)).await;
            let next = reloadable("flush: { seconds: 0 }, buffer_capacity_rows: 2", "");
            handle.control.send(Command::Reconfigure(Box::new(next)));
            w.sink.release_commits();
            wait_until("every row lands", || w.ids("a") == [1, 2, 3, 4, 5, 6, 7]).await;
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
    }

    /// A reload that arrives between sessions (the reconnect's backoff) is the next session's.
    #[tokio::test]
    async fn a_reload_during_a_reconnect_reaches_the_next_session() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        let tuning = Tuning {
            source_backoff: Backoff {
                first: Duration::from_millis(300),
                max: Duration::from_millis(300),
            },
            ..fast()
        };
        let p = reloadable("flush: { seconds: 0 }", "");
        let (worker, handle) = PipelineWorker::new(&p, deps(&w), tuning);
        let driver = async {
            w.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
            wait_until("reconnecting", || {
                matches!(handle.status.borrow().phase, Phase::Reconnecting { .. })
            })
            .await;
            let mut next = reloadable("flush: { seconds: 0 }", "");
            next.name = "renamed".into();
            handle.control.send(Command::Reconfigure(Box::new(next)));
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            wait_until("the row lands", || w.ids("a") == [1]).await;
            assert_eq!(w.text("a", "_pipeline"), [Some("renamed".to_owned())]);
            assert_eq!(w.source.reconfigures(), 1);
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        assert!(matches!(end, Ok(Exit::Drained)), "{end:?}");
    }

    async fn cancelled_before(w: &World, id: &str) {
        w.docs
            .update_snapshot_job(id, |j| {
                j.cancel = Some(JobCancel {
                    by: "ops".into(),
                    role: "operator".into(),
                    at: Timestamp::now(),
                    note: None,
                });
            })
            .await
            .unwrap();
    }

    /// A job `id` of `a`, queued before the start.
    async fn asked_of_a(w: &World, id: &str, truncate: bool) {
        let job = SnapshotJobDoc::new(id.into(), vec![t("a")], "ops".into(), Timestamp::now());
        let job = if truncate { job.truncating() } else { job };
        w.docs.create_snapshot_job(&job).await.unwrap();
    }

    /// Runs `p` until it settles: a dump-only pipeline ends by itself, another is drained.
    async fn settled(w: &World, p: &Pipeline) -> WorkerStatus {
        let (worker, handle) = PipelineWorker::new(p, deps(w), fast());
        let status = handle.status.clone();
        let driver = async move {
            let _ = tokio::time::timeout(Duration::from_millis(700), handle.control.closed()).await;
            handle.control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(worker.run(), driver);
        end.unwrap();
        status.borrow().clone()
    }

    /// The gaps told of `a`.
    fn gaps_of_a(w: &World) -> usize {
        let told = w.gaps.recorded();
        told.iter().filter(|(x, _)| x == "public.a").count()
    }

    fn a_mode(m: &str) -> String {
        format!("mode: initial, chunk_size: 2, overrides: {{ a: {m} }}")
    }

    /// Every pair of two choices.
    const PAIRS: [(bool, bool); 4] = [(false, false), (false, true), (true, false), (true, true)];

    fn cancelled_copy(job: &str) -> HaltReason {
        HaltReason::CopyCancelled { job: job.into() }
    }

    /// DA-SNAP-28: a job takes over the unfinished copy the table's mode asked for, and is
    /// cancelled. The copy goes on as the table's own, also when the job had emptied the table.
    #[tokio::test]
    async fn a_cancelled_job_gives_the_table_s_own_copy_back() {
        for m in ["initial", "always", "dump_initial", "dump_always"] {
            for truncate in [false, true] {
                let w = even_rows(true);
                let p = mysql(&a_mode(m));
                cut_halfway(&w, &p).await;
                asked_of_a(&w, "p~1", truncate).await;
                cut_halfway(&w, &p).await;
                cancelled_before(&w, "p~1").await;
                let st = settled(&w, &p).await;
                let case = format!("{m}, truncate {truncate}");
                assert_eq!(w.ids("a"), [1, 2, 4, 6, 8, 10, 12], "{case}");
                assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                let job = w.docs.snapshot_job("p~1").await.unwrap().unwrap().doc;
                assert_eq!(
                    job.status,
                    data_avalanche_state::JobStatus::Cancelled,
                    "{case}"
                );
            }
        }
    }

    /// Under `never` a lost position is a gap, told unless a job copies the table. That job
    /// cancelled, it is told then.
    #[tokio::test]
    async fn a_gap_a_cancelled_job_was_covering_is_told() {
        let w = even_rows(false);
        let p = mode("mode: never, chunk_size: 2");
        run_before(&w, &p).await;
        w.source.lose_slot();
        asked_of_a(&w, "p~1", false).await;
        cut_halfway(&w, &p).await;
        assert_eq!(gaps_of_a(&w), 0, "the job copies the table");
        cancelled_before(&w, "p~1").await;
        let st = settled(&w, &p).await;
        assert_eq!(gaps_of_a(&w), 1, "{:?}", st.warnings);
        assert!(st.halted.is_empty(), "{:?}", st.halted);
    }

    /// Two jobs of one whole table: the first emptied it, the second copies it on without
    /// truncating. Both cancelled, in either order, the table halts.
    #[tokio::test]
    async fn a_table_a_job_emptied_halts_when_the_job_after_it_is_cancelled() {
        for at_once in [false, true] {
            let w = even_rows(true);
            let p = mysql("mode: initial, chunk_size: 2");
            copied(&w, &p).await;
            settled(&w, &p).await;
            asked_of_a(&w, "p~1", true).await;
            cut_halfway(&w, &p).await;
            asked_of_a(&w, "p~2", false).await;
            if !at_once {
                cancelled_before(&w, "p~1").await;
            }
            cut_halfway(&w, &p).await;
            if at_once {
                cancelled_before(&w, "p~1").await;
            }
            cancelled_before(&w, "p~2").await;
            let st = settled(&w, &p).await;
            let job = if at_once { "p~1" } else { "p~2" };
            assert_eq!(
                st.halted.get(&t("a")),
                Some(&cancelled_copy(job)),
                "{at_once}"
            );
        }
    }

    /// The config takes a table a job is copying, and the job is cancelled: at a later start, or
    /// before the start that takes the table. The table's mode decides, as for a table added:
    /// copied from its first row, or, under `never`, a gap. Also when the job had emptied it.
    #[tokio::test]
    async fn a_table_taken_from_a_cancelled_job_is_copied_or_its_gap_told() {
        for m in ["initial", "never", "dump_initial"] {
            for (at_once, truncate) in PAIRS {
                let w = even_rows(true);
                let p = mysql(&a_mode(m));
                w.source.outside_config(&t("a"));
                run_before(&w, &p).await;
                asked_of_a(&w, "p~1", truncate).await;
                cut_halfway(&w, &p).await;
                w.source.inside_config(&t("a"));
                if !at_once {
                    cut_halfway(&w, &p).await;
                }
                cancelled_before(&w, "p~1").await;
                let st = settled(&w, &p).await;
                let case = format!("{m}, at once {at_once}, truncate {truncate}");
                assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                if m == "never" {
                    assert_eq!(gaps_of_a(&w), 1, "{case}: {:?}", st.warnings);
                } else {
                    assert_eq!(w.ids("a"), [1, 2, 4, 6, 8, 10, 12], "{case}");
                    assert_eq!(gaps_of_a(&w), 0, "{case}");
                }
            }
        }
    }

    /// The same of a table the config had before: left out, emptied by a job, and taken back, by a
    /// `dump_*` mode too.
    #[tokio::test]
    async fn a_table_taken_back_from_a_cancelled_truncating_job_is_copied_or_its_gap_told() {
        for m in ["initial", "never", "dump_initial"] {
            for at_once in [false, true] {
                let w = even_rows(true);
                // Enough rows for a copy cut twice.
                w.source
                    .load(&t("a"), (7..=20).map(|n| row(2 * n, "s")).collect());
                let p = mysql(&a_mode(m));
                settled(&w, &p).await;
                w.source.outside_config(&t("a"));
                settled(&w, &p).await;
                asked_of_a(&w, "p~1", true).await;
                cut_halfway(&w, &p).await;
                w.source.inside_config(&t("a"));
                if !at_once {
                    cut_halfway(&w, &p).await;
                }
                cancelled_before(&w, "p~1").await;
                let st = settled(&w, &p).await;
                let case = format!("{m}, at once {at_once}");
                assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                assert_eq!(gaps_of_a(&w), usize::from(m == "never"), "{case}");
                if m != "never" {
                    let whole: Vec<i64> = [1].into_iter().chain((1..=20).map(|n| 2 * n)).collect();
                    assert_eq!(w.ids("a"), whole, "{case}");
                }
            }
        }
    }

    /// A start of `p` that a failed write ends.
    async fn failing_start(w: &World, p: &Pipeline) {
        let (worker, _handle) = PipelineWorker::new(p, deps(w), fast());
        let end = tokio::time::timeout(Duration::from_secs(5), worker.run()).await;
        end.expect("a write that fails").unwrap_err();
    }

    /// The start that takes the table and the cancel dies as it writes that the job ended, with
    /// its other decisions written. The next start knows neither that the table was taken nor that
    /// it was left out: the job says that the copy is the pipeline's.
    #[tokio::test]
    async fn a_table_taken_from_a_cancelled_job_is_copied_after_a_crash() {
        for m in ["initial", "never", "dump_initial"] {
            for (tracked, truncate) in PAIRS {
                // A whole dump that a job only wrote over is owed nothing.
                if m == "dump_initial" && tracked && !truncate {
                    continue;
                }
                let case = format!("{m}, tracked {tracked}, truncate {truncate}");
                let w = even_rows(true);
                let p = mysql(&a_mode(m));
                if tracked {
                    settled(&w, &p).await;
                }
                w.source.outside_config(&t("a"));
                run_before(&w, &p).await;
                asked_of_a(&w, "p~1", truncate).await;
                cut_halfway(&w, &p).await;
                w.source.inside_config(&t("a"));
                cancelled_before(&w, "p~1").await;
                // A plain job's first write is the note.
                let noted = usize::from(!truncate && m != "never");
                w.store
                    .fail_write(&data_avalanche_state::job_key("p~1"), noted);
                failing_start(&w, &p).await;
                assert!(w.docs.dumps().await.unwrap().tables.is_empty() || m == "dump_initial");
                let job = w.docs.snapshot_job("p~1").await.unwrap().unwrap().doc;
                assert_eq!(job.tables[0].status, JobTableStatus::Running, "{case}");
                let st = settled(&w, &p).await;
                assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                if m == "never" {
                    assert!(gaps_of_a(&w) > 0, "{case}");
                } else {
                    assert_eq!(w.ids("a"), [1, 2, 4, 6, 8, 10, 12], "{case}");
                }
            }
        }
    }

    /// The same of a copy that a lost position brings at the start that takes the cancel, once
    /// the job's own was cut, or done and followed by a job that asks for the table.
    #[tokio::test]
    async fn a_copy_after_a_gap_outlives_a_crash_and_the_cancelled_jobs() {
        for second in [false, true] {
            let w = even_rows(false);
            let p = mode("mode: initial, chunk_size: 2");
            settled(&w, &p).await;
            asked_of_a(&w, "p~1", second).await;
            if second {
                settled(&w, &p).await;
                asked_of_a(&w, "p~2", false).await;
            } else {
                cut_halfway(&w, &p).await;
            }
            // Only a copy brings it.
            w.source.load(&t("a"), vec![row(3, "s")]);
            w.source.lose_slot();
            cancelled_before(&w, "p~1").await;
            w.store.fail_write(&data_avalanche_state::job_key("p~1"), 1);
            failing_start(&w, &p).await;
            if second {
                cut_halfway(&w, &p).await;
                cancelled_before(&w, "p~2").await;
            }
            let st = settled(&w, &p).await;
            assert!(st.halted.is_empty(), "{second}: {:?}", st.halted);
            let ids = w.ids("a");
            assert!(ids.contains(&3) && ids.contains(&12), "{second}: {ids:?}");
        }
    }

    /// A halt a job had cleared comes back when the job after it is cancelled, in the config or
    /// taken back into it.
    #[tokio::test]
    async fn a_halt_a_job_cleared_comes_back_with_the_job_after_it() {
        for left_out in [false, true] {
            let w = even_rows(true);
            let p = mysql("mode: initial, chunk_size: 2");
            settled(&w, &p).await;
            halted_before(&w, "a").await;
            asked_of_a(&w, "p~1", false).await;
            if left_out {
                w.source.outside_config(&t("a"));
            }
            cut_halfway(&w, &p).await;
            cancelled_before(&w, "p~1").await;
            asked_of_a(&w, "p~2", false).await;
            cut_halfway(&w, &p).await;
            w.source.inside_config(&t("a"));
            cancelled_before(&w, "p~2").await;
            let st = settled(&w, &p).await;
            let halt = cancelled_copy("p~2");
            assert_eq!(st.halted.get(&t("a")), Some(&halt), "left out {left_out}");
        }
    }

    /// The job had brought the table back from a halt: its cancel halts it again, also when the
    /// config takes the table back from the job.
    #[tokio::test]
    async fn a_table_taken_from_a_cancelled_job_that_cleared_its_halt_halts() {
        for m in ["initial", "never"] {
            for at_once in [false, true] {
                let w = even_rows(true);
                let p = mysql(&a_mode(m));
                settled(&w, &p).await;
                halted_before(&w, "a").await;
                w.source.outside_config(&t("a"));
                asked_of_a(&w, "p~1", false).await;
                cut_halfway(&w, &p).await;
                assert!(w.docs.halts().await.unwrap().tables.is_empty(), "cleared");
                w.source.inside_config(&t("a"));
                if !at_once {
                    cut_halfway(&w, &p).await;
                }
                cancelled_before(&w, "p~1").await;
                let st = settled(&w, &p).await;
                let case = format!("{m}, at once {at_once}");
                let halt = cancelled_copy("p~1");
                assert_eq!(st.halted.get(&t("a")), Some(&halt), "{case}");
            }
        }
    }

    /// A job's copy of a whole table is done, and the job not ended yet, when the position is
    /// lost. The copy that follows is the pipeline's: the job's cancel leaves it.
    #[tokio::test]
    async fn a_copy_after_a_gap_is_the_pipeline_s_once_the_job_s_is_done() {
        for truncate in [false, true] {
            let w = even_rows(false);
            let p = mode("mode: initial, chunk_size: 2");
            settled(&w, &p).await;
            asked_of_a(&w, "p~1", truncate).await;
            settled(&w, &p).await;
            let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
            assert_eq!(doc.status, SnapshotStatus::Completed);
            w.source.lose_slot();
            cut_halfway(&w, &p).await;
            let job = w.docs.snapshot_job("p~1").await.unwrap().unwrap().doc;
            assert_eq!(job.tables[0].status, JobTableStatus::Running);
            assert_eq!(job.tables[0].if_cancelled, Some(IfCancelled::OwnCopy));
            cancelled_before(&w, "p~1").await;
            let st = settled(&w, &p).await;
            assert!(st.halted.is_empty(), "{truncate}: {:?}", st.halted);
            assert_eq!(w.ids("a"), [1, 2, 4, 6, 8, 10, 12], "{truncate}");
        }
    }

    /// The pipeline's own copy was cut, a job took it over, and the config left the table out
    /// while its rows changed. Taken back at the start that takes the cancel, the copy starts over:
    /// going on from the cursor would keep row 2 as it was.
    #[tokio::test]
    async fn an_own_copy_given_back_after_unread_changes_starts_over() {
        let w = World::new(&["a", "b"]);
        w.source.set_server(Some(server(1)));
        let rows = (1..=20).map(|n| row(2 * n, "s")).collect();
        w.source.load(&t("a"), rows);
        let p = mysql("mode: initial, chunk_size: 2");
        cut_halfway(&w, &p).await;
        asked_of_a(&w, "p~1", false).await;
        w.source.outside_config(&t("a"));
        cut_halfway(&w, &p).await;
        w.source
            .commit(FakeTxn::new().update(&t("a"), row(2, "changed")));
        // The job's copy goes on past the change, which nothing streams.
        cut_halfway(&w, &p).await;
        w.source.inside_config(&t("a"));
        cancelled_before(&w, "p~1").await;
        settled(&w, &p).await;
        assert_eq!(w.ids("a").last(), Some(&40), "copied to its end");
        let at = w.ids("a").iter().position(|id| *id == 2).expect("row 2");
        assert_eq!(w.text("a", "doc")[at].as_deref(), Some("changed"));
    }

    /// A table the config left out, emptied and part-copied by a job that is cancelled: nothing
    /// halts, and taken back it is copied, or its gap told, under a `dump_*` mode too.
    #[tokio::test]
    async fn a_table_left_out_that_a_cancelled_job_emptied_is_copied_once_taken_back() {
        for m in ["initial", "never", "dump_initial"] {
            let w = even_rows(true);
            let p = mysql(&a_mode(m));
            settled(&w, &p).await;
            w.source.outside_config(&t("a"));
            settled(&w, &p).await;
            asked_of_a(&w, "p~1", true).await;
            cut_halfway(&w, &p).await;
            cancelled_before(&w, "p~1").await;
            settled(&w, &p).await;
            assert!(w.docs.halts().await.unwrap().tables.is_empty(), "{m}");
            w.source.inside_config(&t("a"));
            settled(&w, &p).await;
            match m {
                "never" => assert_eq!(gaps_of_a(&w), 1),
                _ => assert_eq!(w.ids("a"), [1, 2, 4, 6, 8, 10, 12], "{m}"),
            }
        }
    }

    /// A log source's `a`, whole (three rows, each updated from `old` to `new`), that a job
    /// replayed as far as its first commit: a mirror holds `old` rows again.
    async fn half_replayed(first: &Pipeline, p: &Pipeline, outside: bool) -> World {
        let w = World::new(&["a", "b"]);
        w.source.replaying();
        run_before(&w, first).await;
        let (end, _) = run(&w, first, async |status| {
            old_then_new(&w);
            streamed(&status, &w).await;
        })
        .await;
        end.unwrap();
        if outside {
            w.source.outside_config(&t("a"));
            run_before(&w, p).await;
        }
        asked_of_a(&w, "p~1", false).await;
        cut_at_first_commit(&w, p).await;
        w
    }

    /// Three rows of `a`, inserted `old` and updated to `new`.
    fn old_then_new(w: &World) {
        for n in 1..=3 {
            w.source
                .commit(FakeTxn::new().insert(&t("a"), row(n, "old")));
        }
        for n in 1..=3 {
            w.source
                .commit(FakeTxn::new().update(&t("a"), row(n, "new")));
        }
    }

    /// A start of `p` that ends at its first commit to a table.
    async fn cut_at_first_commit(w: &World, p: &Pipeline) {
        let mut crashing = deps(w);
        crashing.hooks = Arc::new(FirstCommit);
        let end = run_with(p, crashing, async |h| {
            let _ = tokio::time::timeout(Duration::from_secs(1), h.control.closed()).await;
        })
        .await;
        assert!(matches!(end, Err(WorkerError::Crashed(_))), "{end:?}");
    }

    /// Crashes at the first commit to a table.
    #[derive(Debug)]
    struct FirstCommit;

    impl Hooks for FirstCommit {
        fn at(&self, point: &HookPoint) -> HookAction {
            match point {
                HookPoint::SinkCommitted { .. } => HookAction::Crash,
                _ => HookAction::Continue,
            }
        }
    }

    /// DA-SNAP-29: a replay writes a row's past versions over the newer one a mirror holds, so
    /// its job's cancel halts the table, whatever its mode. A new job then copies it whole.
    #[tokio::test]
    async fn a_cancelled_replay_halts_its_mirror_table_and_a_new_job_copies_it() {
        for m in ["initial", "never", "dump_initial"] {
            let first = mode("mode: initial, chunk_size: 2");
            let p = mode(&format!(
                "mode: initial, chunk_size: 2, overrides: {{ public.a: {m} }}"
            ));
            let w = half_replayed(&first, &p, false).await;
            assert!(w.text("a", "doc").contains(&Some("old".into())), "{m}");
            cancelled_before(&w, "p~1").await;
            let st = settled(&w, &p).await;
            assert_eq!(st.halted.get(&t("a")), Some(&cancelled_copy("p~1")), "{m}");
            asked_of_a(&w, "p~2", false).await;
            let st = settled(&w, &p).await;
            assert!(st.halted.is_empty(), "{m}: {:?}", st.halted);
            assert_eq!(w.text("a", "doc"), vec![Some("new".to_owned()); 3], "{m}");
        }
    }

    /// A job begun on 1.5.1 has no note: its replay over a mirror halts the table all the same.
    #[tokio::test]
    async fn a_replay_an_older_release_began_halts_its_mirror_table() {
        let p = mode("mode: initial, chunk_size: 2");
        let w = half_replayed(&p, &p, false).await;
        w.docs
            .update_snapshot_job("p~1", |j| j.tables[0].if_cancelled = None)
            .await
            .unwrap();
        cancelled_before(&w, "p~1").await;
        let st = settled(&w, &p).await;
        assert_eq!(st.halted.get(&t("a")), Some(&cancelled_copy("p~1")));
    }

    /// The same table left out of the config halts nothing, and is put right, or its gap told,
    /// once it is taken back.
    #[tokio::test]
    async fn a_cancelled_replay_of_a_table_left_out_is_put_right_once_taken_back() {
        for m in ["initial", "never", "dump_initial"] {
            let first = mode("mode: initial, chunk_size: 2");
            let p = mode(&format!(
                "mode: initial, chunk_size: 2, overrides: {{ public.a: {m} }}"
            ));
            let w = half_replayed(&first, &p, true).await;
            cancelled_before(&w, "p~1").await;
            settled(&w, &p).await;
            assert!(w.docs.halts().await.unwrap().tables.is_empty(), "{m}");
            w.source.inside_config(&t("a"));
            settled(&w, &p).await;
            match m {
                "never" => assert_eq!(gaps_of_a(&w), 1),
                _ => assert_eq!(w.text("a", "doc"), vec![Some("new".to_owned()); 3], "{m}"),
            }
        }
    }

    /// The config takes a topic it never had from a job that replayed part of it, and the job is
    /// cancelled then or later: the table was never whole, so its mode decides, as on a database.
    #[tokio::test]
    async fn a_table_taken_from_a_cancelled_replay_is_copied_or_its_gap_told() {
        for m in ["initial", "never", "dump_initial"] {
            for (at_once, truncate) in PAIRS {
                let w = World::new(&["a", "b"]);
                w.source.replaying();
                let p = mode(&format!(
                    "mode: initial, chunk_size: 2, overrides: {{ public.a: {m} }}"
                ));
                w.source.outside_config(&t("a"));
                old_then_new(&w);
                run_before(&w, &p).await;
                asked_of_a(&w, "p~1", truncate).await;
                cut_at_first_commit(&w, &p).await;
                w.source.inside_config(&t("a"));
                if !at_once {
                    cut_at_first_commit(&w, &p).await;
                }
                cancelled_before(&w, "p~1").await;
                let st = settled(&w, &p).await;
                let case = format!("{m}, at once {at_once}, truncate {truncate}");
                assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                if m == "never" {
                    assert_eq!(gaps_of_a(&w), 1, "{case}: {:?}", st.warnings);
                } else {
                    let new = vec![Some("new".to_owned()); 3];
                    assert_eq!(w.text("a", "doc"), new, "{case}");
                    assert_eq!(gaps_of_a(&w), 0, "{case}");
                }
            }
        }
    }

    /// A log source's `a`, never in the config: three rows, each updated from `old` to `new`, that
    /// `p~1` copied whole, and `p~2` again as far as its first commit. The first copy moved the
    /// topic's position to its end, so no stream reads those messages again.
    async fn copied_twice(p: &Pipeline, truncate: bool) -> World {
        let w = World::new(&["a", "b"]);
        w.source.replaying();
        w.source.outside_config(&t("a"));
        old_then_new(&w);
        run_before(&w, p).await;
        asked_of_a(&w, "p~1", false).await;
        settled(&w, p).await;
        ended_whole(&w, "p~1").await;
        assert_eq!(w.text("a", "doc"), vec![Some("new".to_owned()); 3]);
        asked_of_a(&w, "p~2", truncate).await;
        cut_at_first_commit(&w, p).await;
        w
    }

    /// Job `id`, whose copy of `a` is done, ended as the owner's poll ends it.
    async fn ended_whole(w: &World, id: &str) {
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::Completed, "{id}");
        w.docs
            .update_snapshot_job(id, |j| {
                j.tables[0].end(JobTableStatus::Completed, None, Timestamp::now());
                j.settle(Timestamp::now());
            })
            .await
            .unwrap();
    }

    /// The config takes a topic it never had, which one job copied whole and a second, cancelled,
    /// copied in part: the topic goes on from where the first copy ended, so what the second wrote
    /// over, or emptied, comes back only with a copy. The cancel is taken then, or before.
    #[tokio::test]
    async fn a_topic_a_cancelled_job_copied_again_is_copied_or_its_gap_told_once_taken() {
        for m in ["initial", "never", "dump_initial"] {
            for (at_once, truncate) in PAIRS {
                let case = format!("{m}, at once {at_once}, truncate {truncate}");
                let p = mode(&format!(
                    "mode: initial, chunk_size: 2, overrides: {{ public.a: {m} }}"
                ));
                let w = copied_twice(&p, truncate).await;
                cancelled_before(&w, "p~2").await;
                if !at_once {
                    settled(&w, &p).await;
                }
                w.source.inside_config(&t("a"));
                let st = settled(&w, &p).await;
                assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                let rows = w.text("a", "doc");
                if m == "never" {
                    assert_eq!(gaps_of_a(&w), 1, "{case}: {rows:?}");
                    settled(&w, &p).await;
                    assert_eq!(gaps_of_a(&w), 1, "{case}: told once");
                } else {
                    assert_eq!(rows, vec![Some("new".to_owned()); 3], "{case}");
                    assert_eq!(gaps_of_a(&w), 0, "{case}");
                }
            }
        }
    }

    /// The document kept for a topic the config never takes changes nothing at later starts, and a
    /// new job copies the topic whole and ends the document.
    #[tokio::test]
    async fn an_unfinished_copy_kept_for_a_topic_does_nothing_until_a_job_or_the_config_takes_it() {
        let p = mode("mode: never, chunk_size: 2");
        let w = copied_twice(&p, false).await;
        cancelled_before(&w, "p~2").await;
        settled(&w, &p).await;
        let kept = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(kept.status, SnapshotStatus::InProgress);
        assert_eq!(kept.cursor, None);
        let job = w.docs.snapshot_job("p~2").await.unwrap().unwrap().doc;
        assert_eq!(job.status, data_avalanche_state::JobStatus::Cancelled);

        let key = data_avalanche_state::table_snapshot_key(&t("a"));
        let (writes, replays, rows) =
            (w.store.writes(&key), w.source.replays(), w.text("a", "doc"));
        for _ in 0..2 {
            let st = settled(&w, &p).await;
            assert!(!st.tracked.contains(&t("a")) && !st.copied.contains(&t("a")));
            assert!(st.halted.is_empty() && st.warnings.is_empty(), "{st:?}");
        }
        assert_eq!(
            w.store.writes(&key),
            writes,
            "the document is left as it is"
        );
        assert_eq!(w.source.replays().len(), replays.len(), "no copy");
        assert_eq!(w.text("a", "doc"), rows);
        assert_eq!(gaps_of_a(&w), 0);

        // A job cut and cancelled in its turn leaves the document too.
        asked_of_a(&w, "p~3", false).await;
        cut_at_first_commit(&w, &p).await;
        cancelled_before(&w, "p~3").await;
        settled(&w, &p).await;
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::InProgress);

        asked_of_a(&w, "p~4", false).await;
        settled(&w, &p).await;
        ended_whole(&w, "p~4").await;
        assert_eq!(w.text("a", "doc"), vec![Some("new".to_owned()); 3]);
        w.source.inside_config(&t("a"));
        settled(&w, &p).await;
        assert_eq!(gaps_of_a(&w), 0, "whole since `p~4`");
    }

    /// A job's copy of a topic outside the config halted mid-run, and the cancel came before the
    /// owner's poll failed the job: the source may have read the topic to its end meanwhile, so the
    /// config taking it later copies it, or tells its gap, as without the cancel.
    #[tokio::test]
    async fn a_halted_copy_of_a_topic_is_kept_when_its_job_is_cancelled() {
        for appends in [false, true] {
            for m in ["initial", "never"] {
                let case = format!("{m}, a changelog {appends}");
                let settings = format!("mode: {m}, chunk_size: 2");
                let p = match appends {
                    true => changelog(&settings),
                    false => mode(&settings),
                };
                let w = log_copy_cut_halfway(&p).await;
                w.docs
                    .record_halt(&TableHalt {
                        table: t("a"),
                        reason: HaltReason::NotReplicable {
                            reason: "no usable identity".into(),
                        },
                        at: w.source.wal_end(),
                        copy: true,
                    })
                    .await
                    .unwrap();
                cancelled_before(&w, "p~job1").await;
                settled(&w, &p).await;
                assert!(w.docs.halts().await.unwrap().tables.is_empty(), "{case}");
                let replays = w.source.replays().len();
                w.source.inside_config(&t("a"));
                settled(&w, &p).await;
                match m {
                    "never" => assert_eq!(gaps_of_a(&w), 1, "{case}"),
                    _ => {
                        let replay = &w.source.replays()[replays][0];
                        assert_eq!(replay.after, None, "{case}: from the log's start");
                        assert_eq!(gaps_of_a(&w), 0, "{case}");
                    }
                }
            }
        }
    }

    /// `a`'s copy ran past `timeouts.snapshot`: its document is `broken`, and the table halted, by a
    /// job's copy outside the config (`copy`) or the table's own.
    async fn timed_out(w: &World, copy: bool) {
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        w.docs
            .save_table_snapshot(&TableSnapshotDoc {
                status: SnapshotStatus::Broken,
                ..doc
            })
            .await
            .unwrap();
        w.docs
            .record_halt(&TableHalt {
                table: t("a"),
                reason: HaltReason::SnapshotTimeout { limit_secs: 1 },
                at: w.source.wal_end(),
                copy,
            })
            .await
            .unwrap();
    }

    /// A job's copy of a topic outside the config timed out, and the source may have read the topic
    /// to its end meanwhile. A second job takes that copy's place and is cancelled: the config
    /// taking the topic copies it, or tells its gap, as without the second job.
    #[tokio::test]
    async fn a_timed_out_copy_of_a_topic_is_owed_after_the_next_job_is_cancelled() {
        for appends in [false, true] {
            for m in ["never", "initial"] {
                for at_once in [false, true] {
                    let case = format!("{m}, a changelog {appends}, at once {at_once}");
                    let settings = format!("mode: {m}, chunk_size: 2");
                    let p = match appends {
                        true => changelog(&settings),
                        false => mode(&settings),
                    };
                    let w = log_copy_cut_halfway(&p).await;
                    timed_out(&w, true).await;
                    settled(&w, &p).await;
                    let job = w.docs.snapshot_job("p~job1").await.unwrap().unwrap().doc;
                    assert_eq!(job.tables[0].status, JobTableStatus::Failed, "{case}");
                    assert!(w.docs.halts().await.unwrap().tables.is_empty(), "{case}");
                    asked_of_a(&w, "p~2", false).await;
                    cut_at_first_commit(&w, &p).await;
                    let job = w.docs.snapshot_job("p~2").await.unwrap().unwrap().doc;
                    let noted = job.tables[0].if_cancelled;
                    cancelled_before(&w, "p~2").await;
                    if !at_once {
                        settled(&w, &p).await;
                    }
                    let replays = w.source.replays().len();
                    w.source.inside_config(&t("a"));
                    let st = settled(&w, &p).await;
                    assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                    match m {
                        "never" => assert_eq!(gaps_of_a(&w), 1, "{case}, noted {noted:?}"),
                        _ => {
                            let replay = &w.source.replays()[replays][0];
                            assert_eq!(replay.after, None, "{case}: from the log's start");
                            assert_eq!(gaps_of_a(&w), 0, "{case}");
                        }
                    }
                    assert_eq!(noted, Some(IfCancelled::OwnCopy), "{case}");
                }
            }
        }
    }

    /// Inside the config a copy that timed out halted its table, and only a job clears that halt:
    /// the job's cancel brings a halt back, on every source and in both write modes.
    #[tokio::test]
    async fn a_timed_out_table_halts_again_when_its_job_is_cancelled() {
        for log in [false, true] {
            for appends in [false, true] {
                let case = format!("a log {log}, a changelog {appends}");
                let settings = "mode: initial, chunk_size: 2";
                let p = match appends {
                    true => changelog(settings),
                    false => mode(settings),
                };
                let w = match log {
                    true => {
                        let w = World::new(&["a", "b"]);
                        w.source.replaying();
                        old_then_new(&w);
                        w
                    }
                    false => even_rows(false),
                };
                cut_at_first_commit(&w, &p).await;
                timed_out(&w, false).await;
                asked_of_a(&w, "p~1", false).await;
                cut_at_first_commit(&w, &p).await;
                assert!(w.docs.halts().await.unwrap().tables.is_empty(), "{case}");
                cancelled_before(&w, "p~1").await;
                let st = settled(&w, &p).await;
                assert_eq!(
                    st.halted.get(&t("a")),
                    Some(&cancelled_copy("p~1")),
                    "{case}"
                );
            }
        }
    }

    /// A changelog's table under `never`, taken from a job whose replay of it was cut: its log
    /// lacks what the job didn't append, and that is told.
    #[tokio::test]
    async fn a_changelog_table_taken_from_a_cancelled_replay_has_its_gap_told() {
        for at_once in [false, true] {
            let w = World::new(&["a", "b"]);
            w.source.replaying();
            let p = changelog("mode: never, chunk_size: 2");
            w.source.outside_config(&t("a"));
            old_then_new(&w);
            run_before(&w, &p).await;
            asked_of_a(&w, "p~1", false).await;
            cut_at_first_commit(&w, &p).await;
            w.source.inside_config(&t("a"));
            if !at_once {
                cut_at_first_commit(&w, &p).await;
            }
            cancelled_before(&w, "p~1").await;
            let st = settled(&w, &p).await;
            assert!(st.halted.is_empty(), "{at_once}: {:?}", st.halted);
            assert_eq!(gaps_of_a(&w), 1, "at once {at_once}");
        }
    }

    /// The same of a topic the config had before, and left out: it keeps its own offsets, which
    /// are past what the replay wrote over.
    #[tokio::test]
    async fn a_table_taken_back_from_a_cancelled_replay_is_copied_or_its_gap_told() {
        for m in ["initial", "never", "dump_initial"] {
            for at_once in [false, true] {
                let first = mode("mode: initial, chunk_size: 2");
                let p = mode(&format!(
                    "mode: initial, chunk_size: 2, overrides: {{ public.a: {m} }}"
                ));
                let w = half_replayed(&first, &p, true).await;
                w.source.inside_config(&t("a"));
                if !at_once {
                    cut_at_first_commit(&w, &p).await;
                }
                cancelled_before(&w, "p~1").await;
                let st = settled(&w, &p).await;
                let case = format!("{m}, at once {at_once}");
                assert!(st.halted.is_empty(), "{case}: {:?}", st.halted);
                if m == "never" {
                    assert!(gaps_of_a(&w) > 0, "{case}");
                } else {
                    let new = vec![Some("new".to_owned()); 3];
                    assert_eq!(w.text("a", "doc"), new, "{case}");
                }
            }
        }
    }

    /// A changelog's replay appends: no row is taken back, so the table streams on.
    #[tokio::test]
    async fn a_cancelled_replay_of_a_changelog_table_streams_on() {
        let p = changelog("mode: initial, chunk_size: 2");
        let w = half_replayed(&p, &p, false).await;
        cancelled_before(&w, "p~1").await;
        let st = settled(&w, &p).await;
        assert!(st.halted.is_empty(), "{:?}", st.halted);
        let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(doc.status, SnapshotStatus::None);
    }

    /// The note is on the job before the copy's document says a job's copy runs: a crash
    /// between the two loses neither the pipeline's own copy nor the job.
    #[tokio::test]
    async fn a_start_notes_what_a_cancel_does_before_it_begins_the_copy() {
        let w = even_rows(true);
        let p = mysql("mode: initial, chunk_size: 2");
        cut_halfway(&w, &p).await;
        asked_of_a(&w, "p~1", false).await;
        let key = data_avalanche_state::table_snapshot_key(&t("a"));
        w.store.fail_writes(&key, usize::MAX);
        let (worker, _handle) = PipelineWorker::new(&p, deps(&w), fast());
        worker.run().await.unwrap_err();
        let job = w.docs.snapshot_job("p~1").await.unwrap().unwrap().doc;
        assert_eq!(job.tables[0].status, JobTableStatus::Queued);
        assert_eq!(job.tables[0].if_cancelled, Some(IfCancelled::OwnCopy));
    }
}
