//! The snapshot runner inside a stream session (Data-Flow Phase 1). Snapshots run while the
//! stream is read: the tables whose snapshot document says `in_progress` are read chunk by chunk
//! in key order, up to `parallelism` tables at a time.
//!
//! A chunk is emitted between two stream transactions, as a transaction of its own at the
//! frontier: its rows are `Op::Snapshot` events placed after every change applied so far and
//! before every later one (`batch::made_order`, DA-FLOW-10). Before that, the reconciler drops
//! the rows the stream holds newer changes for (DA-SNAP-9), or completes those changes from them
//! (DA-SNAP-34). The cursor is persisted once the flush that carries the chunk is durable. A
//! table's completion is persisted the same way, and only then does a `dump_*` table stop
//! streaming.
//!
//! A transaction that was in flight when the session started may have committed before its
//! checkpoint and be in the sink already, while a chunk can't see it yet. A table's chunks wait
//! until no such transaction writes the table (Q-M6a-2).
//!
//! A source whose snapshot replays its log ([`SnapshotRead::Replay`], D-M21a.2) reads no chunk:
//! the session opens its stream with the tables to replay, and the stream brings each table's
//! log as [`ReplayChunk`]s, which are emitted the same way, their events keeping their ops. The
//! replay's cursor is the source's; its last chunk, empty, completes the snapshot.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use data_avalanche_core::{
    CdcEvent, Chunk, HaltReason, KeysetCursor, Op, Replay, ReplayChunk, Row, SnapshotRead,
    SnapshotStep, SourceConnector, SourceError, SourceSeq, TableRef, TableSchema,
    TransactionBoundary, WriteMode,
};
use data_avalanche_state::{SnapshotCursor, SnapshotStatus, TableSnapshotDoc};
use jiff::Timestamp;
use tokio::task::JoinSet;
use tracing::Instrument;
use tracing::field::Empty;

use super::{End, Session, protocol};
use crate::buffer::identity;
use crate::cursor;
use crate::reconcile::{Reconciler, Ticket, Touched};
use crate::{HookAction, HookPoint, ReconcileLog, SnapshotProgress, TxnLimits, WorkerError};

/// One table's snapshot in this session.
#[derive(Debug)]
struct Snap {
    dump: bool,
    doc: TableSnapshotDoc,
    /// Where the next chunk starts; `None` at the table's start.
    cursor: Option<KeysetCursor>,
    reading: bool,
    /// The last chunk has been emitted.
    done: bool,
    /// After a failed read: not before this, and how many failed in a row.
    retry: Option<(Instant, u32)>,
    /// How many reads in a row the reconciler sent back to be read again: a read that fails, or
    /// whose chunk is dropped, ends the count as a good one does.
    sent_back: u32,
}

/// A finished chunk read.
pub(super) struct Read {
    table: TableRef,
    ticket: Ticket,
    /// The schema the chunk was read under.
    schema: TableSchema,
    result: Result<Chunk, SourceError>,
    read_at_micros: i64,
}

/// One row a snapshot chunk emits: a keyset chunk's read row, or a replayed event.
struct Image {
    op: Op,
    before: Option<Row>,
    after: Option<Row>,
    commit_ts_micros: i64,
    /// A replayed event's own `_seq` (DA-SRC-43); a keyset row takes the chunk's.
    seq: Option<SourceSeq>,
}

#[derive(Default)]
pub(super) struct Snapshots {
    tables: BTreeMap<TableRef, Snap>,
    /// The chunk reads, each a task of its own: a read shares the source's connection with the
    /// calls the session awaits inline (a PostgreSQL catalog client answers one response at a
    /// time), so it must be polled whatever the session awaits (Task 13 review I3). Dropped with
    /// the session, they are aborted.
    pub(super) reads: JoinSet<Read>,
    ready: VecDeque<Read>,
    reconciler: Reconciler,
    /// What the open stream transaction wrote in the tables being snapshotted.
    touched: Touched,
    /// Transactions in flight when the session started: xid → the source ids of their tables.
    in_flight: BTreeMap<u64, BTreeSet<u64>>,
    /// When to read the in-flight transactions again, and how many reads found some.
    recheck: Option<(Instant, u32)>,
    /// Snapshot documents for the next flush, the latest per table.
    docs: BTreeMap<TableRef, TableSnapshotDoc>,
    /// Completions handed to the writer, with the number of the job that carries them.
    completing: Vec<(u64, TableRef)>,
    /// A read failed transiently: the table may have changed under the snapshot with nothing in
    /// the stream to say so (an idle table), so the session rescans (M5 Task 10 review).
    rescan: bool,
    /// Tables whose schema drifted while the pipeline was down: not read until a rescan has
    /// brought their schema up to date (D-M6a.11).
    held: BTreeSet<TableRef>,
    /// After a failed rescan round while tables are held: the next round not before this.
    pub(super) held_retry: Option<Instant>,
    /// The rounds each held table has waited through so far (I3's warning).
    held_rounds: BTreeMap<TableRef, u32>,
    /// The source's snapshot replays its log: no chunk is read, the stream brings the tables'
    /// replays (D-M21a.2).
    pub(super) replay: bool,
    /// The tables this session's stream was opened to replay, each with whether its last chunk
    /// came ([`Self::opened`]).
    opened: BTreeMap<TableRef, bool>,
}

impl std::fmt::Debug for Snapshots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshots")
            .field("tables", &self.tables)
            .field("reads", &self.reads.len())
            .field("ready", &self.ready.len())
            .finish_non_exhaustive()
    }
}

impl Snapshots {
    /// The snapshot state of the streamed tables and the copies. Returns it with the `dump_*`
    /// tables whose snapshot is done (they aren't streamed) and warnings.
    pub(super) async fn load(
        core: &super::Core,
        schemas: &BTreeMap<TableRef, TableSchema>,
    ) -> Result<(Self, BTreeSet<TableRef>, Vec<String>), WorkerError> {
        let mut snaps = Self {
            replay: core.source.capabilities().snapshot == SnapshotRead::Replay,
            ..Self::default()
        };
        let mut retired = BTreeSet::new();
        let mut warnings = vec![];
        for (table, schema) in schemas {
            let Some(v) = core.docs.table_snapshot(table).await? else {
                continue;
            };
            let dump = core.settings.is_dump(table) || core.copies.contains_key(table);
            match v.doc.status {
                SnapshotStatus::Completed if dump => {
                    retired.insert(table.clone());
                }
                SnapshotStatus::InProgress => {
                    let mut doc = v.doc;
                    let loaded = doc.clone();
                    if core.settings.write_mode == WriteMode::Changelog
                        && roll_forward(core, &mut doc).await?
                    {
                        tracing::info!(pipeline = %core.settings.pipeline_id, "table {table}: the snapshot resumes after the chunk the sink table holds, which its progress didn't record yet");
                    }
                    let cursor = match &doc.cursor {
                        None => None,
                        // A replay's cursor is the source's: the stream resumes from it.
                        Some(c) if snaps.replay && c.replay.is_some() => None,
                        Some(_) if snaps.replay => {
                            warnings.push(format!(
                                "table {table}: the snapshot starts over, its cursor doesn't fit: it isn't a replay's"
                            ));
                            doc.cursor = None;
                            doc.run = None;
                            None
                        }
                        Some(c) => match cursor::from_doc(schema, c) {
                            Ok(c) => Some(c),
                            Err(why) => {
                                warnings.push(format!(
                                    "table {table}: the snapshot starts over, its cursor doesn't fit: {why}"
                                ));
                                // Its rows done go with it: the count starts over too, and a
                                // changelog's run: its chunks start again (DA-SINK-23).
                                doc.cursor = None;
                                doc.run = None;
                                None
                            }
                        },
                    };
                    // A changelog's run, kept before any chunk of it is read: a chunk appended
                    // under a run the state doesn't hold yet would be read again under another.
                    if core.settings.write_mode == WriteMode::Changelog && doc.run.is_none() {
                        doc.run = crate::worker::new_run(WriteMode::Changelog);
                    }
                    if doc != loaded {
                        core.docs.save_table_snapshot(&doc).await?;
                    }
                    snaps.tables.insert(
                        table.clone(),
                        Snap {
                            dump,
                            doc,
                            cursor,
                            reading: false,
                            done: false,
                            retry: None,
                            sent_back: 0,
                        },
                    );
                }
                _ => {}
            }
        }
        Ok((snaps, retired, warnings))
    }

    /// The replays the stream opens with, one per running snapshot, each with its cursor:
    /// none unless the source replays its log. `read` holds the tables' schemas.
    pub(super) fn replays(
        &self,
        read: &BTreeMap<TableRef, TableSchema>,
        limit: usize,
    ) -> Vec<Replay> {
        if !self.replay {
            return vec![];
        }
        self.tables
            .iter()
            .filter_map(|(table, snap)| {
                Some(Replay {
                    schema: read.get(table)?.clone(),
                    after: snap.doc.cursor.as_ref().and_then(|c| c.replay.clone()),
                    then_stream: !snap.dump,
                    limit,
                })
            })
            .collect()
    }

    /// Records the replays the stream was opened with: its chunks come for these tables only.
    pub(super) fn opened(&mut self, replays: &[Replay]) {
        self.opened = replays
            .iter()
            .map(|r| (r.schema.table().clone(), false))
            .collect();
    }

    /// The table's replay is running: its snapshot is, and its last chunk hasn't come. Its live
    /// changes must wait for that chunk.
    pub(super) fn replaying(&self, table: &TableRef) -> bool {
        self.replay && self.tables.get(table).is_some_and(|s| !s.done)
    }

    /// Reads the transactions in flight now (session start); a replay has none to wait for.
    pub(super) async fn read_in_flight(
        &mut self,
        source: &dyn SourceConnector,
    ) -> Result<(), SourceError> {
        if self.tables.is_empty() || self.replay {
            return Ok(());
        }
        if let Some(txns) = source.in_flight().await? {
            self.in_flight = txns
                .into_iter()
                .map(|t| (t.xid, t.tables.into_iter().collect()))
                .collect();
        }
        Ok(())
    }

    pub(super) fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.tables.keys()
    }

    /// The tables whose copy in chunks still has chunks to come: a later one fills a row
    /// inserted without a value meanwhile. A replay reads its log in order and fills nothing.
    pub(super) fn copying(&self) -> BTreeSet<TableRef> {
        self.tables
            .iter()
            .filter(|(_, s)| !self.replay && !s.done)
            .map(|(t, _)| t.clone())
            .collect()
    }

    /// Each running snapshot's progress so far.
    pub(super) fn progress(&self) -> impl Iterator<Item = (TableRef, SnapshotProgress)> + '_ {
        self.tables.iter().map(|(t, s)| {
            let rows_done = s.doc.cursor.as_ref().map_or(0, |c| c.rows_done);
            (
                t.clone(),
                SnapshotProgress {
                    rows_done,
                    waiting: false,
                },
            )
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// A stream transaction begins.
    pub(super) fn begin(&mut self) {
        self.touched = Touched::default();
    }

    /// A stream change of the open transaction.
    pub(super) fn touch(&mut self, schema: &TableSchema, e: &CdcEvent) {
        if !self.tables.get(&e.table).is_some_and(|s| !s.done) {
            return;
        }
        self.touched.change(schema, e);
    }

    /// The stream brought `table` other columns, in the open transaction or after the last.
    pub(super) fn columns_changed(&mut self, table: &TableRef) {
        self.touched.columns_changed(table);
        self.reconciler.columns_changed(table);
    }

    pub(super) fn truncated(&mut self, tables: &[TableRef]) {
        for t in tables {
            if self.tables.contains_key(t) {
                self.touched.truncated.insert(t.clone());
            }
        }
    }

    /// The stream transaction `xid` was applied.
    pub(super) fn applied(&mut self, xid: u64) {
        self.in_flight.remove(&xid);
        if !self.tables.is_empty() {
            self.reconciler
                .applied(xid, std::mem::take(&mut self.touched));
        }
    }

    /// Holds the reads of those of `tables` being snapshotted.
    pub(super) fn hold(&mut self, tables: &BTreeSet<TableRef>) {
        self.held = tables
            .iter()
            .filter(|t| self.tables.contains_key(*t))
            .cloned()
            .collect();
    }

    /// The tables held for a rescan.
    pub(super) fn held(&self) -> &BTreeSet<TableRef> {
        &self.held
    }

    /// Releases every held table not in `keep`; returns them.
    pub(super) fn release_unless(&mut self, keep: &BTreeSet<&TableRef>) -> Vec<TableRef> {
        let (kept, released): (BTreeSet<TableRef>, BTreeSet<TableRef>) =
            std::mem::take(&mut self.held)
                .into_iter()
                .partition(|t| keep.contains(t));
        self.held = kept;
        for t in &released {
            self.held_rounds.remove(t);
        }
        released.into_iter().collect()
    }

    /// A rescan round ended without a failure: each held table waited through one more. Returns
    /// the tables that reach their second round now, with the count.
    pub(super) fn held_round(&mut self) -> Vec<(TableRef, u32)> {
        let mut second = vec![];
        for t in &self.held {
            let rounds = self.held_rounds.entry(t.clone()).or_default();
            *rounds += 1;
            if *rounds == 2 {
                second.push((t.clone(), *rounds));
            }
        }
        second
    }

    /// The reconciler log's size.
    pub(super) fn log_size(&self) -> ReconcileLog {
        self.reconciler.size()
    }

    /// The table halted: its snapshot stops.
    pub(super) fn stop(&mut self, table: &TableRef) {
        self.held_rounds.remove(table);
        self.held.remove(table);
        self.tables.remove(table);
        self.docs.remove(table);
        if self.tables.is_empty() {
            self.reconciler.clear();
        }
    }

    /// The documents for the next flush, carried by job `job`.
    pub(super) fn take_docs(&mut self, job: u64) -> Vec<TableSnapshotDoc> {
        let docs: Vec<TableSnapshotDoc> = std::mem::take(&mut self.docs).into_values().collect();
        for d in &docs {
            if d.status == SnapshotStatus::Completed {
                self.completing.push((job, d.table.clone()));
            }
        }
        docs
    }

    pub(super) fn has_docs(&self) -> bool {
        !self.docs.is_empty()
    }

    /// The tables whose completion is durable once jobs up to `job` are, each with whether it is
    /// a dump.
    pub(super) fn durable(&mut self, job: u64) -> Vec<(TableRef, bool)> {
        let mut done = vec![];
        self.completing.retain(|(n, table)| {
            if *n <= job {
                done.push(table.clone());
                false
            } else {
                true
            }
        });
        let out = done
            .into_iter()
            .filter_map(|t| self.tables.remove(&t).map(|s| (t, s.dump)))
            .collect();
        if self.tables.is_empty() {
            self.reconciler.clear();
        }
        out
    }
}

/// A changelog chunk the sink table holds and `doc` doesn't record yet: a crash between its append
/// and the save of its progress (DA-SINK-23). The table's marker carries the chunk's step: the
/// same run, starting where `doc` stands. `doc` takes the cursor after it, so the chunk isn't read
/// and appended again. `true` when it moved.
async fn roll_forward(core: &super::Core, doc: &mut TableSnapshotDoc) -> Result<bool, WorkerError> {
    let Some(run) = doc.run.clone() else {
        return Ok(false);
    };
    let state = crate::worker::sink_retry(
        &core.retries(),
        || Ok(()),
        || core.sink.table_state(&doc.table),
    )
    .await?;
    let Some(SnapshotStep::Chunk {
        run: held,
        rows_before,
        cursor,
    }) = state.marker.and_then(|m| m.snapshot)
    else {
        return Ok(false);
    };
    let done = doc.cursor.as_ref().map_or(0, |c| c.rows_done);
    if held != run || rows_before != done {
        return Ok(false);
    }
    let next: SnapshotCursor = serde_json::from_str(&cursor).map_err(|e| {
        protocol(format!(
            "table {}: the cursor the sink table holds for its snapshot doesn't parse: {e}",
            doc.table
        ))
    })?;
    doc.cursor = Some(next);
    Ok(true)
}

fn micros_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

impl Session<'_> {
    /// Starts the chunk reads that may start: one per table, `parallelism` at a time, none while
    /// the buffer is full, none for a table an in-flight transaction writes. A table's wait for
    /// such writers warns once, naming them (final review I3); it ends once the table may be read.
    pub(super) fn issue_reads(&mut self) {
        if !self.queued.is_empty() || self.core.pause || self.snaps.replay {
            return;
        }
        let now = Instant::now();
        // Each table's writers in flight at the session's start, by xid.
        let writers: BTreeMap<TableRef, Vec<String>> = self
            .snaps
            .tables
            .keys()
            .filter_map(|table| {
                let id = self.read_schema(table)?.source_id()?;
                let xids: Vec<String> = self
                    .snaps
                    .in_flight
                    .iter()
                    .filter(|(_, tables)| tables.contains(&id))
                    .map(|(xid, _)| xid.to_string())
                    .collect();
                (!xids.is_empty()).then(|| (table.clone(), xids))
            })
            .collect();
        self.report_waiting(&writers);
        let mut reading = self.snaps.tables.values().filter(|s| s.reading).count();
        let mut wait_for_writers = false;
        for (table, snap) in &mut self.snaps.tables {
            if reading >= self.core.settings.parallelism {
                break;
            }
            if snap.reading
                || snap.done
                || snap.retry.is_some_and(|(at, _)| at > now)
                || self.snaps.held.contains(table)
            {
                continue;
            }
            // The fields, not `read_schema`: the loop holds `snaps` mutably.
            let Some(schema) = self
                .schemas
                .get(table)
                .or_else(|| self.copies.get(table))
                .cloned()
            else {
                continue;
            };
            if let Some(writers) = writers.get(table) {
                wait_for_writers = true;
                if self.core.writers_waited.insert(table.clone()) {
                    let warning = format!(
                        "table {table}: its snapshot waits for transactions that were in flight when the stream session started and write it (xids {}): it reads nothing until they end; a long-running or idle-in-transaction session holds one (pg_stat_activity, backend_xid), or a prepared transaction (pg_prepared_xacts)",
                        writers.join(", ")
                    );
                    self.core.update(|st| st.warn(warning));
                }
                continue;
            }
            self.core.writers_waited.remove(table);
            let ticket = self.snaps.reconciler.issue();
            let source = Arc::clone(&self.core.source);
            let observer = Arc::clone(&self.core.observer);
            let hooks = Arc::clone(&self.core.hooks);
            let after = snap.cursor.clone();
            let limit = self.core.settings.chunk_size;
            let table = table.clone();
            // A trace per chunk read.
            let span = tracing::info_span!(
                parent: None,
                "snapshot.chunk",
                pipeline = %self.core.settings.lineage.pipeline,
                table = %table,
                rows = Empty,
            );
            let read = async move {
                let read_at_micros = micros_now();
                let started = Instant::now();
                let result = source.read_chunk(&schema, after.as_ref(), limit).await;
                if let Ok(chunk) = &result {
                    observer.chunk_read(started.elapsed());
                    tracing::Span::current().record("rows", chunk.rows.len());
                    hooks.at(&HookPoint::ChunkRead {
                        table: table.clone(),
                    });
                }
                Read {
                    table,
                    ticket,
                    schema,
                    result,
                    read_at_micros,
                }
            };
            self.snaps.reads.spawn(read.instrument(span));
            snap.reading = true;
            reading += 1;
        }
        if wait_for_writers && self.snaps.recheck.is_none() {
            let delay = self.core.tuning.in_flight_backoff.delay(0);
            self.snaps.recheck = Some((now + delay, 1));
        }
    }

    /// Marks the running snapshots that wait in the status: a held table, and one with `writers`
    /// in flight. Changes the status only when a mark changes.
    fn report_waiting(&self, writers: &BTreeMap<TableRef, Vec<String>>) {
        let held = &self.snaps.held;
        self.core.status.send_if_modified(|st| {
            let mut changed = false;
            for (table, p) in &mut st.snapshots {
                let waiting = held.contains(table) || writers.contains_key(table);
                changed |= p.waiting != waiting;
                p.waiting = waiting;
            }
            changed
        });
    }

    /// A chunk read finished: it is emitted at the next boundary.
    pub(super) async fn chunk_read(&mut self, read: Read) -> Result<Option<End>, WorkerError> {
        self.snaps.ready.push_back(read);
        if self.acc.in_transaction() {
            return Ok(None);
        }
        self.emit_ready().await
    }

    /// Emits the chunks read so far, then runs the rescan a failed read asked for; called between
    /// transactions. While a rescan's findings are pending, the request waits for them to apply.
    pub(super) async fn emit_ready(&mut self) -> Result<Option<End>, WorkerError> {
        while let Some(read) = self.snaps.ready.pop_front() {
            if let Some(end) = self.emit(read)? {
                return Ok(Some(end));
            }
        }
        if self.rescan.is_none()
            && std::mem::take(&mut self.snaps.rescan)
            && let Some(end) = self.rescan().await?
        {
            return Ok(Some(end));
        }
        self.issue_reads();
        Ok(None)
    }

    fn emit(&mut self, read: Read) -> Result<Option<End>, WorkerError> {
        let Read {
            table,
            ticket,
            schema,
            result,
            read_at_micros,
        } = read;
        let current = self.read_schema(&table).cloned();
        let Some(snap) = self.snaps.tables.get_mut(&table) else {
            self.snaps.reconciler.cancel(ticket);
            return Ok(None);
        };
        snap.reading = false;
        let chunk = match result {
            Ok(chunk) if current.as_ref() == Some(&schema) => chunk,
            Ok(_) => {
                // The table's schema changed while the chunk was read: read it again.
                self.snaps.reconciler.cancel(ticket);
                snap.sent_back = 0;
                return Ok(None);
            }
            Err(SourceError::TableHalt { reason, .. }) => {
                self.snaps.reconciler.cancel(ticket);
                self.halt(table, reason)?;
                return Ok(None);
            }
            Err(e) if e.is_transient() => {
                self.snaps.reconciler.cancel(ticket);
                let failed = snap.retry.map_or(0, |(_, n)| n);
                let delay = self.core.tuning.source_backoff.delay(failed);
                snap.retry = Some((Instant::now() + delay, failed + 1));
                snap.sent_back = 0;
                self.snaps.rescan = true;
                // The first failure of the table's streak warns; a read that succeeds ends it.
                let streak = self.core.read_failing.entry(table.clone()).or_default();
                streak.failed(&self.core.status, || {
                    format!(
                        "table {table}: a snapshot chunk read failed ({e}): it is tried again with backoff, and the snapshot reads nothing more until a read succeeds"
                    )
                });
                return Ok(None);
            }
            // A copy's read that fails for good (a table outside the config the role can't
            // read) is the copy's alone: it halts, and its job fails it.
            Err(e) if self.copies.contains_key(&table) => {
                self.snaps.reconciler.cancel(ticket);
                self.halt(
                    table,
                    HaltReason::NotReplicable {
                        reason: e.to_string(),
                    },
                )?;
                return Ok(None);
            }
            Err(e) => {
                self.snaps.reconciler.cancel(ticket);
                return Ok(Some(End::Source(e)));
            }
        };
        snap.retry = None;
        self.core.read_failing.remove(&table);
        let mut keyed = Vec::with_capacity(chunk.rows.len());
        for row in chunk.rows.iter().cloned() {
            let Some(key) = identity(&schema, &row) else {
                return Err(protocol(format!("a snapshot row of {table} has no key")));
            };
            keyed.push((key, row));
        }
        let Some(kept) =
            self.snaps
                .reconciler
                .reconcile(ticket, &table, chunk.visibility.as_ref(), keyed)
        else {
            // The read missed a change the stream brought before the table's columns changed. That
            // is rare: a source that locks the table before the read's snapshot waits for an
            // `ALTER TABLE`, which waited for the change. The next read sees the change when this
            // chunk was on its way while the columns changed and changed back, or when it was read
            // without that lock (the role has grants on the columns alone) and waited, its snapshot
            // taken, for a transaction that changed a row and dropped a column. Reads go on missing
            // it only while its commit waits for a standby and the columns' change locked no table
            // (a type was renamed).
            snap.retry = Some((Instant::now() + self.core.tuning.source_backoff.delay(0), 0));
            snap.sent_back = snap.sent_back.saturating_add(1);
            if snap.sent_back == 2 {
                self.core.update(|st| {
                    st.warn(format!(
                        "table {table}: two snapshot chunk reads in a row missed a change made before the table's columns changed: the chunk is read again until a read sees that change, and the snapshot goes no further until then; a commit that waits for a synchronous standby can hold it up"
                    ));
                });
            }
            return Ok(None);
        };
        snap.sent_back = 0;
        let read = chunk.rows.len() as u64;
        self.core.rows_read.count(Op::Snapshot, read);
        let rows_done = snap.doc.cursor.as_ref().map_or(0, |c| c.rows_done) + read;
        snap.cursor = chunk.next.clone();
        let next = match &chunk.next {
            Some(next) => {
                let size = self.core.settings.chunk_size as u64;
                Some(
                    cursor::to_doc(&schema, next, size, rows_done)
                        .map_err(|why| protocol(format!("table {table}: {why}")))?,
                )
            }
            None => None,
        };
        let images = kept
            .into_iter()
            .map(|row| Image {
                op: Op::Snapshot,
                before: None,
                after: Some(row),
                commit_ts_micros: read_at_micros,
                seq: None,
            })
            .collect();
        self.emit_snapshot(&table, read, next, images, read_at_micros)?;
        if self.core.hooks.at(&HookPoint::ChunkEmitted {
            table: table.clone(),
        }) == HookAction::Crash
        {
            return Err(WorkerError::Crashed(HookPoint::ChunkEmitted { table }));
        }
        Ok(None)
    }

    /// A replayed chunk of a table's log, between transactions (D-M21a.2): emitted as a keyset
    /// chunk is, its events keeping their ops, images and times. A chunk of a table whose
    /// snapshot isn't running (halted, or a copy that failed) is dropped.
    pub(super) fn replay_chunk(&mut self, chunk: ReplayChunk) -> Result<Option<End>, WorkerError> {
        let ReplayChunk {
            table,
            events,
            next,
        } = chunk;
        if !self.snaps.replay {
            return Err(protocol(format!(
                "a replay chunk of {table} from a source whose snapshot reads keyset chunks"
            )));
        }
        if self.acc.in_transaction() {
            return Err(protocol(format!(
                "a replay chunk of {table} inside a transaction"
            )));
        }
        if let Some(e) = events.iter().find(|e| e.table != table) {
            return Err(protocol(format!(
                "a replay chunk of {table} carries a change of {}",
                e.table
            )));
        }
        if next.is_none() && !events.is_empty() {
            return Err(protocol(format!(
                "the last replay chunk of {table} isn't empty"
            )));
        }
        match self.snaps.opened.get_mut(&table) {
            None => {
                return Err(protocol(format!(
                    "a replay chunk of {table} the stream wasn't opened to replay"
                )));
            }
            Some(true) => {
                return Err(protocol(format!(
                    "a replay chunk of {table} after its last"
                )));
            }
            Some(last) => *last = next.is_none(),
        }
        // A table halted meanwhile: its snapshot stopped, and its chunks are dropped.
        let Some(snap) = self.snaps.tables.get(&table) else {
            return Ok(None);
        };
        let read = events.len() as u64;
        self.core.rows_read.count(Op::Snapshot, read);
        let rows_done = snap.doc.cursor.as_ref().map_or(0, |c| c.rows_done) + read;
        let next = next.map(|replay| SnapshotCursor {
            key: vec![],
            chunk_size: self.core.settings.chunk_size as u64,
            rows_done,
            collation: None,
            replay: Some(replay),
        });
        let images = events
            .into_iter()
            .map(|e| Image {
                op: e.op,
                before: e.before,
                after: e.after,
                commit_ts_micros: e.commit_ts_micros,
                seq: Some(e.change_seq),
            })
            .collect();
        self.emit_snapshot(&table, read, next, images, micros_now())?;
        if self.core.hooks.at(&HookPoint::ChunkEmitted {
            table: table.clone(),
        }) == HookAction::Crash
        {
            return Err(WorkerError::Crashed(HookPoint::ChunkEmitted { table }));
        }
        Ok(None)
    }

    /// A snapshot chunk's progress, then its rows: the cursor after it (`next`), or with `None`
    /// the completion, rides the flush that carries them. `read` counts what the chunk read;
    /// `images` are what it keeps, emitted after every change applied up to the frontier and
    /// before every later one (DA-FLOW-10), as a set of their own that the position guard
    /// doesn't skip (Q-M6a-6). `at_micros` is the chunk's commit time.
    fn emit_snapshot(
        &mut self,
        table: &TableRef,
        read: u64,
        next: Option<SnapshotCursor>,
        images: Vec<Image>,
        at_micros: i64,
    ) -> Result<(), WorkerError> {
        if !images.is_empty() {
            // The stream's changes go first.
            self.flush()?;
        }
        let Some(snap) = self.snaps.tables.get_mut(table) else {
            return Ok(());
        };
        let rows_before = snap.doc.cursor.as_ref().map_or(0, |c| c.rows_done);
        let rows_done = rows_before + read;
        match next {
            Some(doc) => snap.doc.cursor = Some(doc),
            None => {
                snap.done = true;
                snap.doc.status = SnapshotStatus::Completed;
                snap.doc.cursor = None;
                snap.doc.row_count = Some(rows_done);
                snap.doc.completed_at = Some(Timestamp::now());
            }
        }
        // A changelog chunk's step: its run, where it starts, and the cursor after it, which a
        // restart resumes from when the append lands and the progress doesn't (DA-SINK-23).
        let step = match (&snap.doc.run, &snap.doc.cursor) {
            (Some(run), Some(after)) if !images.is_empty() => Some(SnapshotStep::Chunk {
                run: run.clone(),
                rows_before,
                cursor: serde_json::to_string(after)
                    .map_err(|e| protocol(format!("table {table}: its cursor: {e}")))?,
            }),
            (Some(_), None) if !images.is_empty() => {
                return Err(protocol(format!(
                    "table {table}: a snapshot chunk with rows has no cursor after it"
                )));
            }
            // Every in-progress changelog snapshot takes a run at its load: a chunk with none is
            // a protocol error, not a stepless append the sink refuses (mirror mode has no run).
            (None, _)
                if !images.is_empty() && self.core.settings.write_mode == WriteMode::Changelog =>
            {
                return Err(protocol(format!(
                    "table {table}: a changelog snapshot chunk with rows has no run"
                )));
            }
            _ => None,
        };
        self.snaps.docs.insert(table.clone(), snap.doc.clone());
        self.core.update(|st| {
            st.snapshots.entry(table.clone()).or_default().rows_done = rows_done;
        });
        if images.is_empty() {
            self.flush()?;
        } else {
            let at = self.acc.frontier().clone();
            // After every change applied up to the frontier, before every later one
            // (DA-FLOW-10).
            let (made_at, made_seq) = self.acc.made_order();
            // Chunk rows are bounded by `chunk_size`, not by the transaction limits: a slice
            // would be guarded, and the limit isn't meant for them.
            self.acc.set_txn_limits(TxnLimits {
                batch_rows: None,
                buffer_bytes: u64::MAX,
            });
            self.acc.begin(0, at.clone())?;
            let mut applied = Ok(());
            for image in images {
                let e = CdcEvent {
                    op: image.op,
                    table: table.clone(),
                    before: image.before,
                    after: image.after,
                    source_pos: made_at.clone(),
                    change_seq: image.seq.unwrap_or(made_seq),
                    xid: 0,
                    commit_ts_micros: image.commit_ts_micros,
                };
                applied = self.apply(&e, Instant::now());
                if applied.is_err() {
                    break;
                }
            }
            self.acc.set_txn_limits(self.core.settings.limits);
            applied?;
            let b = TransactionBoundary {
                xid: 0,
                commit_pos: at,
                commit_ts_micros: at_micros,
                commit_seq: None,
            };
            self.acc.commit(&b, Instant::now())?;
            let f = self.acc.flush();
            let (mut changes, checkpoint) = f.into_changes();
            for c in &mut changes {
                c.set_snapshot(step.clone());
            }
            self.submit(changes, checkpoint)?;
        }
        Ok(())
    }

    /// On the tick: the snapshot timeout, and the in-flight transactions read again when due.
    pub(super) async fn snapshot_tick(&mut self) -> Result<Option<End>, WorkerError> {
        // A held table waits for a rescan; a failed round is tried again after a backoff.
        if !self.snaps.held.is_empty()
            && self.rescan.is_none()
            && self.snaps.held_retry.is_none_or(|at| at <= Instant::now())
            && let Some(end) = self.rescan().await?
        {
            return Ok(Some(end));
        }
        let now = Instant::now();
        let limit = self.core.settings.snapshot_timeout;
        // A halted table's snapshot stopped with the halt, and the halt's reason stays.
        let late: Vec<TableRef> = self
            .snaps
            .tables
            .iter()
            .filter(|(t, s)| {
                !s.done
                    && self.read_schema(t).is_some()
                    && self
                        .core
                        .snapshot_started
                        .get(*t)
                        .is_some_and(|at| now.duration_since(*at) >= limit)
            })
            .map(|(t, _)| t.clone())
            .collect();
        for table in late {
            let mut doc = self.snaps.tables[&table].doc.clone();
            doc.status = SnapshotStatus::Broken;
            self.halt(
                table.clone(),
                HaltReason::SnapshotTimeout {
                    limit_secs: limit.as_secs(),
                },
            )?;
            self.snaps.docs.insert(table, doc);
        }
        self.report_log();
        if let Some((at, n)) = self.snaps.recheck
            && at <= now
        {
            match self.core.source.in_flight().await {
                Ok(Some(txns)) => {
                    let listed: BTreeSet<u64> = txns.iter().map(|t| t.xid).collect();
                    self.snaps.in_flight.retain(|xid, _| listed.contains(xid));
                }
                Ok(None) => self.snaps.in_flight.clear(),
                Err(e) if e.is_transient() => {}
                Err(e) => return Ok(Some(End::Source(e))),
            }
            self.snaps.recheck = None;
            self.issue_reads();
            if self.snaps.recheck.is_some() {
                let delay = self.core.tuning.in_flight_backoff.delay(n);
                self.snaps.recheck = Some((now + delay, n + 1));
            }
        }
        if !self.acc.in_transaction() {
            return self.emit_ready().await;
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use data_avalanche_config::Pipeline;
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        ColumnSchema, ColumnValue, ColumnValueType as V, Row, SchemaHint, SinkError, SourceSeq,
        StreamItem,
    };
    use data_avalanche_state::{CursorKey, SnapshotCursor};
    use data_avalanche_testkit::{FakeSource, FakeTxn, MemorySink, Method, SinkOp};
    use tokio::sync::watch;

    use super::*;
    use crate::session::Core;
    use crate::test_support::{Ears, Heard, Spans, World, Yaml, row, t, wait_until};
    use crate::{Backoff, Command, Exit, Hooks, Phase, ReconcileLog, WorkerStatus};

    fn chunks_of(n: u64) -> Pipeline {
        let tables = format!("\n      snapshots: {{ chunk_size: {n} }}");
        Yaml {
            tables: &tables,
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build()
    }

    fn rows(ids: std::ops::RangeInclusive<i64>) -> Vec<Row> {
        ids.map(|id| row(id, "x")).collect()
    }

    /// Runs a session over `core` until `drive` returns, then drains it.
    async fn run<F: Future<Output = ()>>(
        mut core: Core,
        control: crate::Control,
        status: watch::Receiver<WorkerStatus>,
        drive: impl FnOnce(watch::Receiver<WorkerStatus>) -> F,
    ) -> (End, WorkerStatus) {
        let s = Session::open(&mut core).await.unwrap().unwrap();
        let watching = status.clone();
        let driver = async move {
            drive(watching).await;
            control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(s.run(), driver);
        let last = status.borrow().clone();
        (end.unwrap(), last)
    }

    /// A pause holds a running snapshot: no chunk is read, and its time doesn't count against
    /// `timeouts.snapshot` (the clock moves on by the time spent paused).
    #[tokio::test]
    async fn a_pause_stops_the_snapshot_and_its_clock() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=5));
        w.request(&["a"]).await;
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        control.send(Command::Pause);
        assert_eq!(core.control.recv().await, Some(Command::Pause));
        core.pause = true;
        let opened = Instant::now();
        let s = Session::open(&mut core).await.unwrap().unwrap();
        let driver = async {
            wait_until("parked", || status.borrow().phase == Phase::Paused).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(w.source.reads(&t("a")), 0, "no chunk is read while paused");
            control.send(Command::Resume);
            snapshot_done(&w, &status, "a").await;
            control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(s.run(), driver);
        assert!(matches!(end.unwrap(), End::Exit(Exit::Drained)));
        assert_eq!(w.ids("a"), [1, 2, 3, 4, 5]);
        let started = core.snapshot_started[&t("a")];
        assert!(
            started.duration_since(opened) >= Duration::from_millis(200),
            "the pause is added back: {:?}",
            started.duration_since(opened)
        );
    }

    async fn snapshot_done(w: &World, status: &watch::Receiver<WorkerStatus>, table: &str) {
        let _ = w;
        wait_until("the snapshot's completion is durable", || {
            let st = status.borrow();
            !st.snapshots.contains_key(&t(table)) && st.checkpoint.is_some()
        })
        .await;
    }

    /// The status warnings that a table's snapshot waits for in-flight writers.
    fn writer_waits(st: &WorkerStatus) -> Vec<String> {
        st.warnings
            .iter()
            .filter(|m| m.contains("in flight when the stream session started"))
            .cloned()
            .collect()
    }

    /// Waits until the session has read the in-flight writers again twice since `before` calls
    /// (its open's read included): at least one recheck has found the writer still in flight,
    /// and the reads it allowed have run (re-review N2).
    async fn rechecked(w: &World, before: usize) {
        wait_until("two rechecks of the writers", || {
            w.source.in_flights() >= before + 3
        })
        .await;
    }

    async fn doc(w: &World, table: &str) -> TableSnapshotDoc {
        w.docs.table_snapshot(&t(table)).await.unwrap().unwrap().doc
    }

    /// The stream inserts a key below the first chunk while it is being read: no chunk reads it.
    #[tokio::test]
    async fn a_snapshot_reads_the_table_in_chunks_while_streaming() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=5));
        w.request(&["a"]).await;
        w.source.hold_reads();
        let (core, control, status) = w.core(&chunks_of(2), &["a"]);
        let (end, _) = run(core, control, status, async |status| {
            wait_until("the first chunk is being read", || {
                w.source.reads(&t("a")) == 1
            })
            .await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(0, "s")));
            w.source.release_reads();
            wait_until("every row is in", || w.ids("a") == [0, 1, 2, 3, 4, 5]).await;
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert!(matches!(end, End::Exit(Exit::Drained)));
        let d = doc(&w, "a").await;
        assert_eq!(
            (d.status, d.row_count, d.cursor),
            (SnapshotStatus::Completed, Some(5), None)
        );
        assert!(d.completed_at.is_some());
        assert_eq!(
            w.source.reads(&t("a")),
            4,
            "two, two, one, then the empty chunk"
        );
    }

    /// Each chunk read is reported, the last, empty one included, and is a trace of its own.
    #[tokio::test]
    async fn each_chunk_read_is_reported() {
        let spans = Spans::default();
        let _subscriber = spans.install();
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=5));
        w.request(&["a"]).await;
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        let ears = Arc::new(Ears::default());
        core.observer = ears.clone();
        let (_, st) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        let chunks = ears
            .heard()
            .into_iter()
            .filter(|h| *h == Heard::ChunkRead)
            .count();
        assert_eq!(chunks, 4, "two, two, one, then the empty chunk");
        assert_eq!(st.rows_read.snapshot, 5);
        let chunk_spans = spans.named("snapshot.chunk");
        let reads: Vec<_> = chunk_spans
            .iter()
            .map(|s| (s.parent, s.field("table"), s.field("rows")))
            .collect();
        let read = |rows| (None, Some("public.a"), Some(rows));
        assert_eq!(reads, [read("2"), read("2"), read("1"), read("0")]);
    }

    #[tokio::test]
    async fn a_stream_change_the_chunk_didnt_see_wins() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.request(&["a"]).await;
        w.source.hold_reads();
        let (core, control, status) = w.core(&chunks_of(10), &["a"]);
        run(core, control, status, async |status| {
            wait_until("the chunk is being read", || w.source.reads(&t("a")) == 1).await;
            w.source
                .commit(FakeTxn::new().update(&t("a"), row(2, "new")));
            let end = w.source.wal_end();
            wait_until("the update is read", || {
                status.borrow().read.as_ref() == Some(&end)
            })
            .await;
            w.source.release_reads();
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        let docs = w.text("a", "doc");
        assert_eq!(
            docs,
            [Some("x"), Some("new"), Some("x")].map(|d| d.map(String::from))
        );
    }

    /// `public.a`: `id`, `doc`, a large value, and `v`, a small one.
    fn docs_and_v() -> World {
        let mut columns = crate::test_support::schema("a").columns().to_vec();
        columns.push(ColumnSchema::new("v", V::Text, "text"));
        World::with(vec![
            TableSchema::new(t("a"), columns, vec!["id".into()]).unwrap(),
        ])
    }

    fn with_v(id: i64, doc: ColumnValue, v: &str) -> Row {
        Row(vec![
            ("id".into(), ColumnValue::Int64(id)),
            ("doc".into(), doc),
            ("v".into(), ColumnValue::Text(v.into())),
        ])
    }

    /// Rows `ids` with a document each, `v` "0".
    fn documents(ids: std::ops::RangeInclusive<i64>) -> Vec<Row> {
        ids.map(|id| with_v(id, ColumnValue::Text(format!("doc {id}")), "0"))
            .collect()
    }

    /// An update of `v` that leaves the document out, as PostgreSQL sends an unchanged TOAST value.
    fn sets_v(id: i64, v: &str) -> Row {
        with_v(id, ColumnValue::Unchanged, v)
    }

    /// The mirror's rows: id, document, `v`.
    fn mirrored(w: &World) -> Vec<(i64, Option<String>, Option<String>)> {
        let (docs, vs) = (w.text("a", "doc"), w.text("a", "v"));
        w.ids("a")
            .into_iter()
            .zip(docs)
            .zip(vs)
            .map(|((id, doc), v)| (id, doc, v))
            .collect()
    }

    fn mirror(rows: &[(i64, Option<&str>, &str)]) -> Vec<(i64, Option<String>, Option<String>)> {
        rows.iter()
            .map(|(id, doc, v)| (*id, doc.map(String::from), Some((*v).to_owned())))
            .collect()
    }

    /// Runs the snapshot of `a` with pipeline `p`, and `during` while its first chunk is out: the
    /// stream has read what it commits before the chunk is emitted.
    async fn during_the_read(w: &World, p: &Pipeline, during: impl FnOnce(&FakeSource)) {
        w.source.hold_reads();
        let (core, control, status) = w.core(p, &["a"]);
        let (_, st) = run(core, control, status, async |status| {
            wait_until("the chunk is being read", || w.source.reads(&t("a")) == 1).await;
            during(&w.source);
            let end = w.source.wal_end();
            wait_until("the changes are read", || {
                status.borrow().read.as_ref() == Some(&end)
            })
            .await;
            w.source.release_reads();
            snapshot_done(w, &status, "a").await;
        })
        .await;
        assert!(st.halted.is_empty(), "{:?}", st.halted);
    }

    /// DA-SNAP-34: the update the read missed doesn't carry the document, so the chunk's row is
    /// the only one that does.
    #[tokio::test]
    async fn a_masked_update_the_chunk_didnt_see_takes_its_value_from_the_chunk() {
        let w = docs_and_v();
        w.started(&["a"]).await;
        w.source.load(&t("a"), documents(1..=3));
        w.request(&["a"]).await;
        during_the_read(&w, &chunks_of(10), |source| {
            source.commit(FakeTxn::new().update(&t("a"), sets_v(2, "1")));
        })
        .await;
        assert_eq!(
            mirrored(&w),
            mirror(&[
                (1, Some("doc 1"), "0"),
                (2, Some("doc 2"), "1"),
                (3, Some("doc 3"), "0"),
            ])
        );
    }

    /// The same for a snapshot an earlier session left at key 2.
    #[tokio::test]
    async fn a_resumed_snapshot_s_chunk_fills_a_masked_update_too() {
        let w = docs_and_v();
        w.started(&["a"]).await;
        w.source.load(&t("a"), documents(1..=4));
        w.docs
            .save_table_snapshot(&snapshot_doc(None, 2))
            .await
            .unwrap();
        during_the_read(&w, &chunks_of(10), |source| {
            source.commit(FakeTxn::new().update(&t("a"), sets_v(4, "1")));
            source.commit(FakeTxn::new().update(&t("a"), sets_v(4, "2")));
        })
        .await;
        assert_eq!(
            mirrored(&w),
            mirror(&[(3, Some("doc 3"), "0"), (4, Some("doc 4"), "2")])
        );
    }

    /// In a changelog the chunk's row comes after the update, whole: the latest event of the key
    /// is the row as it stands.
    #[tokio::test]
    async fn a_changelog_chunk_appends_the_filled_row_after_the_masked_update() {
        use arrow_array::Array;
        use arrow_array::cast::AsArray;
        let w = docs_and_v();
        w.started(&["a"]).await;
        w.source.load(&t("a"), documents(1..=3));
        w.request(&["a"]).await;
        let p = Yaml {
            tables: "\n      snapshots: { chunk_size: 10 }",
            sink: "write_mode: changelog, flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build();
        during_the_read(&w, &p, |source| {
            source.commit(FakeTxn::new().update(&t("a"), sets_v(2, "1")));
        })
        .await;
        let mut two = vec![];
        for b in w.sink.log(&t("a")) {
            let ids = b.column_by_name("id").unwrap();
            let ids = ids.as_primitive::<arrow_array::types::Int64Type>();
            let text = |name: &str, i: usize| {
                let c = b.column_by_name(name).unwrap().as_string::<i32>();
                c.is_valid(i).then(|| c.value(i).to_owned())
            };
            for i in (0..b.num_rows()).filter(|i| ids.value(*i) == 2) {
                two.push([
                    text("_seq", i),
                    text("_op", i),
                    text("doc", i),
                    text("v", i),
                ]);
            }
        }
        two.sort();
        let rows: Vec<Vec<Option<&str>>> = two
            .iter()
            .map(|r| r[1..].iter().map(|v| v.as_deref()).collect())
            .collect();
        assert_eq!(
            rows,
            [
                [Some("U"), None, Some("1")],
                [Some("r"), Some("doc 2"), Some("1")]
            ]
        );
    }

    /// The chunk's row under key 1 is the deleted row: its document must not land in the row
    /// that took the key.
    #[tokio::test]
    async fn a_row_moved_onto_a_key_doesnt_take_the_old_rows_value_from_the_chunk() {
        let w = docs_and_v();
        w.started(&["a"]).await;
        w.source.load(&t("a"), documents(1..=3));
        w.request(&["a"]).await;
        during_the_read(&w, &chunks_of(10), |source| {
            let key = |id| Row(vec![("id".into(), ColumnValue::Int64(id))]);
            source.commit(FakeTxn::new().delete(&t("a"), key(1)).update_key(
                &t("a"),
                key(2),
                sets_v(1, "1"),
            ));
            source.commit(FakeTxn::new().update(&t("a"), sets_v(1, "2")));
        })
        .await;
        assert_eq!(
            mirrored(&w),
            mirror(&[(1, None, "2"), (3, Some("doc 3"), "0")])
        );
    }

    /// Makes the source's stalled transaction visible once `reads` chunks were read.
    #[derive(Debug)]
    struct ReleaseAfter {
        source: FakeSource,
        xid: AtomicU64,
        reads: AtomicUsize,
    }

    impl Hooks for ReleaseAfter {
        fn at(&self, point: &HookPoint) -> HookAction {
            if matches!(point, HookPoint::ChunkRead { .. })
                && self.reads.fetch_sub(1, Ordering::SeqCst) == 1
            {
                self.source.release(self.xid.load(Ordering::SeqCst));
            }
            HookAction::Continue
        }
    }

    /// A masked update no read sees yet, then a column added: the chunk read under the new schema
    /// can't be completed from an image of the old one, so it is read again until it sees the
    /// update. One such read is ordinary; from the second in a row the status says so, once.
    #[tokio::test]
    async fn a_chunk_that_misses_a_masked_update_before_a_schema_change_is_read_again() {
        for (misses, warned) in [(1, 0), (2, 1), (4, 1)] {
            let w = docs_and_v();
            w.started(&["a"]).await;
            w.source.load(&t("a"), documents(1..=3));
            w.request(&["a"]).await;
            w.source.hold_reads();
            let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
            // The read under the old schema comes first.
            let release = Arc::new(ReleaseAfter {
                source: w.source.clone(),
                xid: AtomicU64::new(0),
                reads: AtomicUsize::new(1 + misses),
            });
            core.hooks = release.clone();
            let (_, st) = run(core, control, status, async |status| {
                wait_until("the chunk is being read", || w.source.reads(&t("a")) == 1).await;
                let xid = w
                    .source
                    .commit_stalled(FakeTxn::new().update(&t("a"), sets_v(2, "1")));
                release.xid.store(xid, Ordering::SeqCst);
                let mut columns = w.source.schema(&t("a")).columns().to_vec();
                columns.push(ColumnSchema::new("note", V::Text, "text"));
                w.source.alter(
                    &t("a"),
                    TableSchema::new(t("a"), columns, vec!["id".into()]).unwrap(),
                );
                let mut r = with_v(3, ColumnValue::Unchanged, "1");
                r.0.push(("note".into(), ColumnValue::Text("n".into())));
                w.source.commit(FakeTxn::new().update(&t("a"), r));
                let end = w.source.wal_end();
                wait_until("the change is read", || {
                    status.borrow().read.as_ref() == Some(&end)
                })
                .await;
                w.source.release_reads();
                snapshot_done(&w, &status, "a").await;
            })
            .await;
            assert_eq!(
                w.source.reads(&t("a")),
                1 + misses + 2,
                "{misses} misses: then the read that sees it, and the empty one"
            );
            assert_eq!(
                mirrored(&w),
                mirror(&[
                    (1, Some("doc 1"), "0"),
                    (2, Some("doc 2"), "1"),
                    (3, Some("doc 3"), "1"),
                ]),
                "{misses} misses"
            );
            assert_eq!(w.text("a", "note"), [None, None, Some("n".to_owned())]);
            let said = st
                .warnings
                .iter()
                .filter(|m| m.contains("public.a") && m.contains("is read again"))
                .count();
            assert_eq!(said, warned, "{misses} misses: {:?}", st.warnings);
        }
    }

    /// What a test does as a chunk read ends, by the read's number (from 1).
    struct OnRead {
        reads: AtomicUsize,
        act: Box<dyn Fn(usize) + Send + Sync>,
    }

    impl std::fmt::Debug for OnRead {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("OnRead").finish_non_exhaustive()
        }
    }

    impl Hooks for OnRead {
        fn at(&self, point: &HookPoint) -> HookAction {
            if matches!(point, HookPoint::ChunkRead { .. }) {
                (self.act)(self.reads.fetch_add(1, Ordering::SeqCst) + 1);
            }
            HookAction::Continue
        }
    }

    /// Two reads that miss a change, but not in a row: a good chunk comes between them, or a read
    /// that fails. Nothing is said.
    #[tokio::test]
    async fn misses_with_another_read_between_them_arent_in_a_row() {
        for fails_between in [false, true] {
            let w = docs_and_v();
            w.started(&["a"]).await;
            w.source.load(&t("a"), documents(1..=4));
            w.request(&["a"]).await;
            w.source.hold_reads();
            let chunk = if fails_between { 10 } else { 2 };
            let (mut core, control, status) = w.core(&chunks_of(chunk), &["a"]);
            let stalled: Arc<std::sync::Mutex<Vec<u64>>> = Arc::default();
            // Read 1 is under the old schema, and 2 misses the first change.
            let act: Box<dyn Fn(usize) + Send + Sync> = {
                let (source, stalled) = (w.source.clone(), Arc::clone(&stalled));
                Box::new(move |read| {
                    let release = |i: usize| source.release(stalled.lock().unwrap()[i]);
                    match (fails_between, read) {
                        // Read 3 is good, and 4 misses the second change, in the second chunk.
                        (false, 2) => release(0),
                        (false, 4) => release(1),
                        // The read after 2 fails, and the next one misses the change again.
                        (true, 2) => source.fail(
                            Method::ReadChunk,
                            SourceError::Transient("the connection is gone".into()),
                        ),
                        (true, 3) => {
                            release(0);
                            release(1);
                        }
                        _ => {}
                    }
                })
            };
            core.hooks = Arc::new(OnRead {
                reads: AtomicUsize::new(0),
                act,
            });
            let (_, st) = run(core, control, status, async |status| {
                wait_until("the chunk is being read", || w.source.reads(&t("a")) == 1).await;
                for id in [2, 4] {
                    let xid = w
                        .source
                        .commit_stalled(FakeTxn::new().update(&t("a"), sets_v(id, "1")));
                    stalled.lock().unwrap().push(xid);
                }
                let mut columns = w.source.schema(&t("a")).columns().to_vec();
                columns.push(ColumnSchema::new("note", V::Text, "text"));
                w.source.alter(
                    &t("a"),
                    TableSchema::new(t("a"), columns, vec!["id".into()]).unwrap(),
                );
                let mut r = with_v(3, ColumnValue::Unchanged, "1");
                r.0.push(("note".into(), ColumnValue::Text("n".into())));
                w.source.commit(FakeTxn::new().update(&t("a"), r));
                let end = w.source.wal_end();
                wait_until("the change is read", || {
                    status.borrow().read.as_ref() == Some(&end)
                })
                .await;
                w.source.release_reads();
                snapshot_done(&w, &status, "a").await;
            })
            .await;
            let reads = if fails_between { 5 } else { 6 };
            assert_eq!(
                w.source.reads(&t("a")),
                reads,
                "fails between: {fails_between}"
            );
            assert_eq!(
                mirrored(&w),
                mirror(&[
                    (1, Some("doc 1"), "0"),
                    (2, Some("doc 2"), "1"),
                    (3, Some("doc 3"), "1"),
                    (4, Some("doc 4"), "1"),
                ]),
            );
            assert!(
                !st.warnings.iter().any(|m| m.contains("is read again")),
                "fails between: {fails_between}: {:?}",
                st.warnings
            );
        }
    }

    /// `re_query` fetched the document after the chunk was read: the chunk's older one doesn't
    /// replace it.
    #[tokio::test]
    async fn a_value_re_query_fetched_stays_over_the_chunk_s() {
        let w = docs_and_v();
        w.started(&["a"]).await;
        w.source.load(&t("a"), documents(1..=3));
        w.request(&["a"]).await;
        let p = Yaml {
            source: "\n      toast_strategy: re_query",
            tables: "\n      snapshots: { chunk_size: 10 }",
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build();
        during_the_read(&w, &p, |source| {
            let newer = ColumnValue::Text("newer".into());
            source.load(&t("a"), vec![with_v(2, newer, "0")]);
            source.commit(FakeTxn::new().update(&t("a"), sets_v(2, "1")));
        })
        .await;
        assert_eq!(
            mirrored(&w),
            mirror(&[
                (1, Some("doc 1"), "0"),
                (2, Some("newer"), "1"),
                (3, Some("doc 3"), "0"),
            ])
        );
    }

    /// A masked update of a row not copied yet is inserted with NULL, and a later chunk fills
    /// it: while a table is being copied nothing is counted or warned of. After the copy the same
    /// update is.
    #[tokio::test]
    async fn a_table_being_copied_neither_counts_nor_warns() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.hold_reads();
        let (core, control, status) = w.core(&chunks_of(1), &["a"]);
        let masked = |id| {
            FakeTxn::new().update(
                &t("a"),
                Row(vec![
                    ("id".into(), ColumnValue::Int64(id)),
                    ("doc".into(), ColumnValue::Unchanged),
                ]),
            )
        };
        let warned = |st: &WorkerStatus| st.warnings.iter().any(|w| w.contains("rows hold NULL"));
        let (_, st) = run(core, control, status, async |status| {
            wait_until("the first chunk is being read", || {
                w.source.reads(&t("a")) == 1
            })
            .await;
            w.source.commit(masked(2));
            wait_until("the update is in before its row's chunk", || {
                w.text("a", "doc") == [None]
            })
            .await;
            w.source.release_reads();
            snapshot_done(&w, &status, "a").await;
            let x = || Some("x".to_owned());
            assert_eq!(w.text("a", "doc"), [x(), x()]);
            assert_eq!(w.ears.rows_missing(), 0);
            assert!(!warned(&status.borrow()), "{:?}", status.borrow().warnings);
            // A row the copy never saw: the lake holds nothing to keep.
            w.source.load(&t("a"), rows(5..=5));
            w.source.commit(masked(5));
            wait_until("the row is in", || w.ids("a") == [1, 2, 5]).await;
        })
        .await;
        assert_eq!(w.ears.rows_missing(), 1);
        assert!(warned(&st), "{:?}", st.warnings);
    }

    /// DA-SNAP-9: a synchronous commit is streamed, and applied, before a chunk read issued after
    /// it can see it.
    #[tokio::test]
    async fn a_stalled_commit_applied_before_the_read_keeps_its_change() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.request(&["a"]).await;
        w.source.hold_reads();
        let (core, control, status) = w.core(&chunks_of(1), &["a"]);
        run(core, control, status, async |status| {
            wait_until("the first chunk is being read", || {
                w.source.reads(&t("a")) == 1
            })
            .await;
            let xid = w
                .source
                .commit_stalled(FakeTxn::new().update(&t("a"), row(2, "new")));
            let end = w.source.wal_end();
            wait_until("the update is read", || {
                status.borrow().read.as_ref() == Some(&end)
            })
            .await;
            w.source.release_reads();
            wait_until("the snapshot passed key 2", || w.source.reads(&t("a")) >= 3).await;
            w.source.release(xid);
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        let docs = w.text("a", "doc");
        assert_eq!(
            docs,
            [Some("x"), Some("new"), Some("x")].map(|d| d.map(String::from))
        );
    }

    /// Q-M6a-2: a commit the last session applied, still invisible when this one starts.
    #[tokio::test]
    async fn a_table_waits_for_the_writers_in_flight_at_the_start() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        let xid = w
            .source
            .commit_stalled(FakeTxn::new().update(&t("a"), row(1, "new")));
        let (core, control, status) = w.core(&chunks_of(10), &["a"]);
        run(core, control, status, async |status| {
            let end = w.source.wal_end();
            wait_until("the stalled commit is durable", || {
                status.borrow().checkpoint.as_ref() == Some(&end)
            })
            .await;
        })
        .await;
        assert_eq!(w.text("a", "doc"), [Some("new".to_owned())]);
        w.request(&["a"]).await;
        let (core, control, status) = w.core(&chunks_of(10), &["a"]);
        let before = w.source.in_flights();
        run(core, control, status, async |status| {
            wait_until("the table waits for the writer", || {
                !writer_waits(&status.borrow()).is_empty()
            })
            .await;
            rechecked(&w, before).await;
            assert_eq!(w.source.reads(&t("a")), 0, "the writer is still in flight");
            assert!(status.borrow().snapshots[&t("a")].waiting, "it waits");
            w.source.release(xid);
            wait_until("it reads", || {
                status
                    .borrow()
                    .snapshots
                    .get(&t("a"))
                    .is_none_or(|p| !p.waiting)
            })
            .await;
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(
            w.text("a", "doc"),
            [Some("new"), Some("x")].map(|d| d.map(String::from))
        );
    }

    #[tokio::test]
    async fn a_writer_the_session_applies_frees_the_table() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        let xid = w.source.open_writer(&[t("a")]);
        let (core, control, status) = w.core(&chunks_of(10), &["a"]);
        let before = w.source.in_flights();
        run(core, control, status, async |status| {
            wait_until("the table waits for the writer", || {
                !writer_waits(&status.borrow()).is_empty()
            })
            .await;
            rechecked(&w, before).await;
            assert_eq!(w.source.reads(&t("a")), 0, "the writer is still in flight");
            w.source
                .commit_writer(xid, FakeTxn::new().update(&t("a"), row(2, "new")));
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(
            w.text("a", "doc"),
            [Some("x"), Some("new")].map(|d| d.map(String::from))
        );
    }

    #[tokio::test]
    async fn a_dump_ends_the_worker_once_its_snapshot_is_durable() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.request(&["a"]).await;
        let p = Yaml {
            tables: "\n      snapshots: { mode: dump_always, chunk_size: 2 }",
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build();
        let (mut core, _control, _status) = w.core(&p, &["a"]);
        core.dump_only = true;
        let s = Session::open(&mut core).await.unwrap().unwrap();
        let end = s.run().await.unwrap();
        assert!(matches!(end, End::Exit(Exit::Dumped)));
        assert_eq!(w.ids("a"), [1, 2, 3]);
        assert_eq!(doc(&w, "a").await.status, SnapshotStatus::Completed);
    }

    #[tokio::test]
    async fn a_snapshot_resumes_after_its_cursor() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=6));
        let mut d = TableSnapshotDoc {
            table: t("a"),
            status: SnapshotStatus::InProgress,
            start_position: None,
            cursor: Some(SnapshotCursor {
                key: vec![CursorKey {
                    col: "id".into(),
                    val: 2.into(),
                    ty: "bigint".into(),
                }],
                chunk_size: 2,
                rows_done: 2,
                collation: None,
                replay: None,
            }),
            row_count: None,
            completed_at: None,
            run: None,
        };
        w.docs.save_table_snapshot(&d).await.unwrap();
        let (core, control, status) = w.core(&chunks_of(2), &["a"]);
        run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(
            w.ids("a"),
            [3, 4, 5, 6],
            "rows 1 and 2 were read by an earlier run"
        );
        assert_eq!(w.source.reads(&t("a")), 3);
        d = doc(&w, "a").await;
        assert_eq!(d.row_count, Some(6));
    }

    #[tokio::test]
    async fn a_snapshot_past_its_timeout_halts_the_table() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.hold_reads();
        let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
        core.settings.snapshot_timeout = Duration::from_millis(20);
        let (_, st) = run(core, control, status, async |status| {
            wait_until("the table halts", || !status.borrow().halted.is_empty()).await;
        })
        .await;
        w.source.release_reads();
        assert_eq!(
            st.halted.get(&t("a")),
            Some(&HaltReason::SnapshotTimeout { limit_secs: 0 })
        );
        assert!(st.snapshots.is_empty(), "{st:?}");
        assert_eq!(doc(&w, "a").await.status, SnapshotStatus::Broken);
        assert_eq!(w.docs.halts().await.unwrap().tables[0].table, t("a"));
        assert!(w.ids("a").is_empty());
    }

    #[tokio::test]
    async fn a_chunk_read_under_the_old_schema_is_read_again() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.hold_reads();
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
        let reads = AtomicUsize::new(0);
        let (core, control, status) = w.core(&chunks_of(10), &["a"]);
        run(core, control, status, async |status| {
            wait_until("the chunk is being read", || w.source.reads(&t("a")) == 1).await;
            w.source.alter(&t("a"), noted);
            let mut r = row(9, "s");
            r.0.push(("note".into(), ColumnValue::Text("n".into())));
            w.source.commit(FakeTxn::new().insert(&t("a"), r));
            let end = w.source.wal_end();
            wait_until("the change is read", || {
                status.borrow().read.as_ref() == Some(&end)
            })
            .await;
            w.source.release_reads();
            snapshot_done(&w, &status, "a").await;
            reads.store(w.source.reads(&t("a")), Ordering::SeqCst);
        })
        .await;
        assert_eq!(w.ids("a"), [1, 2, 9]);
        assert_eq!(
            w.text("a", "note"),
            [None, None, Some("n".to_owned())],
            "the rows read again under the new schema"
        );
        assert!(
            reads.load(Ordering::SeqCst) >= 3,
            "the stale chunk, again, then the empty one"
        );
    }

    /// The table changed before its snapshot read it, and no change of it comes through the
    /// stream: the failed read rescans, and the snapshot goes on under the new schema.
    #[tokio::test]
    async fn a_chunk_read_that_meets_a_changed_idle_table_rescans_it() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.alter(
            &t("a"),
            TableSchema::new(
                t("a"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("doc", V::Text, "text"),
                    ColumnSchema::new("note", V::Text, "text"),
                ],
                vec!["id".into()],
            )
            .unwrap(),
        );
        let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
        core.settings.rescan_interval = None;
        run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(w.ids("a"), [1, 2]);
        assert_eq!(
            w.text("a", "note"),
            [None, None],
            "read under the new schema"
        );
    }

    /// Chunk reads share the source's connection with the heartbeat's `retained`: a read hands
    /// back its rows only while that call waits, so the reads must be polled while the call is
    /// out (Task 13 review I3).
    #[tokio::test]
    async fn a_chunk_read_goes_on_while_the_session_awaits_the_source() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=5));
        w.request(&["a"]).await;
        w.source.share_connection();
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        core.settings.heartbeat = Duration::from_millis(10);
        let (end, _) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert!(matches!(end, End::Exit(Exit::Drained)));
        assert_eq!(w.ids("a"), [1, 2, 3, 4, 5]);
        assert_eq!(w.source.reads(&t("a")), 4);
    }

    /// Holds the sink's commits again once one change set is committed.
    #[derive(Debug)]
    struct HoldAgain {
        sink: MemorySink,
        armed: AtomicBool,
    }

    impl Hooks for HoldAgain {
        fn at(&self, point: &HookPoint) -> HookAction {
            if matches!(point, HookPoint::SinkCommitted { .. })
                && self.armed.swap(false, Ordering::SeqCst)
            {
                self.sink.hold_commits();
            }
            HookAction::Continue
        }
    }

    /// Every chunk is emitted at one frontier while the sink holds the commits, so every job has
    /// the same checkpoint. Once the first is durable, the others still wait in the writer: the
    /// snapshot isn't done until the last one, which carries the completion, is durable.
    #[tokio::test]
    async fn a_snapshot_is_done_only_once_its_last_job_is_durable() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=6));
        w.request(&["a"]).await;
        w.sink.hold_commits();
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        core.hooks = Arc::new(HoldAgain {
            sink: w.sink.clone(),
            armed: true.into(),
        });
        run(core, control, status, async |status| {
            wait_until("every chunk is emitted", || w.source.reads(&t("a")) == 4).await;
            w.sink.release_commits();
            wait_until("the first job is durable", || {
                !w.source.acknowledged().is_empty()
            })
            .await;
            assert_eq!(w.ids("a"), [1, 2], "the next jobs wait in the writer");
            assert!(
                status.borrow().snapshots.contains_key(&t("a")),
                "the completion isn't durable: {:?}",
                status.borrow()
            );
            w.sink.release_commits();
            snapshot_done(&w, &status, "a").await;
            assert_eq!(w.ids("a"), [1, 2, 3, 4, 5, 6]);
        })
        .await;
        assert_eq!(doc(&w, "a").await.status, SnapshotStatus::Completed);
    }

    /// A Safe change arrives while chunk jobs wait in the writer, at the checkpoint the session
    /// started from: the sink evolves only once they are durable.
    #[tokio::test]
    async fn a_safe_change_evolves_only_once_the_chunk_jobs_are_durable() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=4));
        w.request(&["a"]).await;
        w.sink.hold_commits();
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
        let evolved = || {
            w.sink
                .content(&t("a"))
                .is_some_and(|c| c.column_by_name("note").is_some())
        };
        let (core, control, status) = w.core(&chunks_of(2), &["a"]);
        run(core, control, status, async |status| {
            wait_until("every chunk is emitted", || w.source.reads(&t("a")) == 3).await;
            w.source.alter(&t("a"), noted);
            let mut r = row(9, "s");
            r.0.push(("note".into(), ColumnValue::Text("n".into())));
            w.source.commit(FakeTxn::new().insert(&t("a"), r));
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!evolved(), "the chunk jobs aren't durable");
            w.sink.release_commits();
            wait_until("every row is in", || w.ids("a") == [1, 2, 3, 4, 9]).await;
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert!(evolved());
        assert_eq!(
            w.text("a", "note"),
            [None, None, None, None, Some("n".to_owned())]
        );
    }

    /// `public.a` with `note text`.
    fn with_note() -> TableSchema {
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

    /// [`with_note`] and `extra text`.
    fn with_extra() -> TableSchema {
        let mut columns = with_note().columns().to_vec();
        columns.push(ColumnSchema::new("extra", V::Text, "text"));
        TableSchema::new(t("a"), columns, vec!["id".into()]).unwrap()
    }

    fn noted(id: i64) -> Row {
        let mut r = row(id, "s");
        r.0.push(("note".into(), ColumnValue::Text("n".into())));
        r
    }

    /// D-M6a.11, the unnamed release: `a` drifted, but its cache is the catalog's, so the rescan
    /// names nothing. The first round fails and is tried again; the second releases `a` at the
    /// rescan, and the snapshot reads it as it would any table.
    #[tokio::test]
    async fn a_held_table_the_rescan_doesnt_name_is_released_at_the_rescan() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.fail(
            Method::Rescan,
            SourceError::Transient("catalog busy".into()),
        );
        let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
        core.drifted.insert(t("a"));
        run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(
            w.source.rescans(),
            2,
            "the failed round, then the one that released `a`"
        );
        assert_eq!(w.source.reads(&t("a")), 2, "the chunk, then the empty one");
        assert_eq!(w.ids("a"), [1, 2]);
    }

    /// D-M6a.11, the named release: `a` gained `note` while the pipeline was down. The source's
    /// position is ahead of the stream, so the rescan's finding waits for it, and `a` isn't read
    /// meanwhile: its cache still lacks `note`. Once the stream catches up the finding applies,
    /// and only then is `a` released.
    #[tokio::test]
    async fn a_held_table_is_released_only_once_its_finding_applied() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.alter(&t("a"), with_note());
        w.source.hold_stream();
        w.source.keepalive();
        let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
        core.drifted.insert(t("a"));
        run(core, control, status, async |status| {
            wait_until("the rescan found the change", || w.source.rescans() == 1).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(
                w.source.reads(&t("a")),
                0,
                "the finding waits for the stream"
            );
            w.source.release_stream();
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(
            w.source.reads(&t("a")),
            2,
            "under the new schema: the chunk, then the empty one"
        );
        assert_eq!(w.text("a", "note"), [None, None]);
    }

    /// Task 14's rescan waits for a pending finding (Task 14 review M1): `b`'s read fails while
    /// `a`'s finding waits for the stream. The rescan the failure asks for runs right after the
    /// finding applies, not after `b`'s next read fails (its backoff outlasts the test).
    #[tokio::test]
    async fn a_failed_read_while_a_finding_waits_rescans_once_it_applied() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.source.load(&t("b"), rows(1..=2));
        w.request(&["a", "b"]).await;
        w.source.alter(&t("a"), with_note());
        w.source.hold_stream();
        w.source.keepalive();
        w.source.hold_reads();
        let (mut core, control, status) = w.core(&chunks_of(10), &["a", "b"]);
        core.drifted.insert(t("a"));
        core.tuning.source_backoff = Backoff {
            first: Duration::from_secs(20),
            max: Duration::from_secs(20),
        };
        run(core, control, status, async |status| {
            wait_until("`b`'s first chunk is being read", || {
                w.source.reads(&t("b")) == 1
            })
            .await;
            wait_until("the rescan found `a`'s change", || w.source.rescans() == 1).await;
            w.source.fail(
                Method::ReadChunk,
                SourceError::Transient("connection reset".into()),
            );
            w.source.release_reads();
            wait_until("`b`'s first chunk is emitted", || {
                status
                    .borrow()
                    .snapshots
                    .get(&t("b"))
                    .is_some_and(|p| p.rows_done == 2)
            })
            .await;
            // `b`'s next read fails at once (a failed read isn't counted).
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(w.source.rescans(), 1, "the finding is pending");
            w.source.release_stream();
            // The round, the catch-up's re-read of `a`, then the rescan `b`'s failure asked for.
            wait_until("the failed read's rescan ran", || w.source.rescans() == 3).await;
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(w.source.reads(&t("b")), 1, "`b`'s retry is still to come");
    }

    /// A held table the catch-up skips because the stream moved its cache since the rescan stays
    /// held. While the pipeline was down, `a` gained `note`, a row was written with it, and `a`
    /// gained `extra`. The rescan finds `extra` and `note` against the old cache; the stream then
    /// applies `note` alone. The finding is older than the cache, and the cache is still behind
    /// the catalog: read now, the snapshot would miss `extra` (PostgreSQL's read checks only the
    /// cached columns). The next round applies `extra` before the snapshot reads.
    #[tokio::test]
    async fn a_held_table_whose_cache_moved_since_the_rescan_stays_held() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.alter(&t("a"), with_note());
        w.source.commit(FakeTxn::new().insert(&t("a"), noted(9)));
        w.source.alter(&t("a"), with_extra());
        w.source.hold_stream();
        let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
        core.drifted.insert(t("a"));
        run(core, control, status, async |status| {
            wait_until("the rescan found the change", || w.source.rescans() == 1).await;
            w.source.release_stream();
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(
            w.source.reads(&t("a")),
            2,
            "read under the catalog's schema only: the chunk, then the empty one"
        );
        assert_eq!(w.ids("a"), [1, 2, 9]);
        assert_eq!(w.text("a", "extra"), [None, None, None]);
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached, w.source.schema(&t("a")));
    }

    /// A held table the rescan doesn't name because the stream already brought its cache up to
    /// date: the rescan hands that cache to the writer before it releases the table, whatever the
    /// flush policy (M-2). A session that ends right after, before any other flush, leaves the
    /// new schema cached, so the next session needn't hold the table.
    #[tokio::test]
    async fn a_held_tables_new_cache_is_handed_on_at_its_release() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.alter(&t("a"), with_note());
        w.source.commit(FakeTxn::new().insert(&t("a"), noted(9)));
        w.source.hold_reads();
        let p = Yaml {
            tables: "\n      snapshots: { chunk_size: 10 }",
            sink: "flush: { seconds: 3600 }",
            ..Yaml::default()
        }
        .build();
        let (mut core, _control, _status) = w.core(&p, &["a"]);
        core.drifted.insert(t("a"));
        let s = Session::open(&mut core).await.unwrap().unwrap();
        let driver = async {
            wait_until("`a` is released and read", || w.source.reads(&t("a")) == 1).await;
            w.source.fail(
                Method::Next,
                SourceError::Transient("connection reset".into()),
            );
        };
        let (end, ()) = tokio::join!(s.run(), driver);
        w.source.release_reads();
        assert!(matches!(end.unwrap(), End::Source(_)));
        assert_eq!(w.source.rescans(), 1, "the first round released `a`");
        assert!(core.drifted.is_empty());
        let cached = w.docs.table_schema(&t("a")).await.unwrap().unwrap().doc;
        assert_eq!(cached, w.source.schema(&t("a")), "the new schema is cached");
        assert_eq!(
            w.ids("a"),
            [9],
            "the stream's row, flushed with it; no chunk"
        );
    }

    /// The same with `flush.seconds: null` and a quiet table: no flush policy hands the stream's
    /// change on, and the table is still released at the first round and snapshotted.
    #[tokio::test]
    async fn a_quiet_held_table_is_snapshotted_with_no_flush_interval() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        w.source.alter(&t("a"), with_note());
        w.source.commit(FakeTxn::new().insert(&t("a"), noted(9)));
        let p = Yaml {
            tables: "\n      snapshots: { chunk_size: 10 }",
            sink: "flush: { seconds: null, rows: 100000 }",
            ..Yaml::default()
        }
        .build();
        let (mut core, control, status) = w.core(&p, &["a"]);
        core.drifted.insert(t("a"));
        core.settings.snapshot_timeout = Duration::from_secs(3);
        let (_, st) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert!(st.halted.is_empty(), "{st:?}");
        assert_eq!(w.source.rescans(), 1, "the first round released `a`");
        assert_eq!(w.source.reads(&t("a")), 2);
        assert_eq!(w.ids("a"), [1, 2, 9]);
    }

    /// A held table's rescan keeps failing: a failed round is tried again after a backoff, not at
    /// every tick, and the streak warns once that the table's snapshot waits. The round that
    /// succeeds releases it. The session's ticks are driven by hand, and the backoff is checked
    /// at its instant, not by sleeping through part of it (final review M11).
    #[tokio::test]
    async fn a_held_tables_failing_rescan_backs_off_and_warns_once() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        for _ in 0..2 {
            w.source.fail(
                Method::Rescan,
                SourceError::Transient("catalog busy".into()),
            );
        }
        let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
        core.drifted.insert(t("a"));
        core.tuning.source_backoff = Backoff {
            first: Duration::from_millis(400),
            max: Duration::from_millis(400),
        };
        let waits = |st: &WorkerStatus| -> Vec<String> {
            st.warnings
                .iter()
                .filter(|m| m.contains("wait for a catalog rescan"))
                .cloned()
                .collect()
        };
        let mut s = Session::open(&mut core).await.unwrap().unwrap();
        let failed = Instant::now();
        assert!(s.snapshot_tick().await.unwrap().is_none());
        assert_eq!(w.source.rescans(), 1, "the first round fails");
        let retry = s.snaps.held_retry.expect("the next round backs off");
        assert!(
            retry >= failed + Duration::from_millis(200),
            "the backoff's floor is 200 ms: {:?}",
            retry.duration_since(failed)
        );
        assert!(s.snapshot_tick().await.unwrap().is_none());
        assert_eq!(
            w.source.rescans(),
            1,
            "a tick before the backoff's instant doesn't rescan"
        );
        for rounds in [2, 3] {
            // The backoff's instant has come.
            s.snaps.held_retry = Some(Instant::now());
            assert!(s.snapshot_tick().await.unwrap().is_none());
            assert_eq!(w.source.rescans(), rounds);
        }
        assert!(s.snaps.held().is_empty(), "the third round released `a`");
        let driver = async {
            snapshot_done(&w, &status, "a").await;
            control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(s.run(), driver);
        assert!(matches!(end.unwrap(), End::Exit(Exit::Drained)));
        assert_eq!(w.source.rescans(), 3, "nothing held, no round");
        let st = status.borrow().clone();
        let warned = waits(&st);
        assert!(
            matches!(&warned[..], [m] if m.contains("public.a") && m.contains("catalog busy")),
            "one warning for the streak: {:?}",
            st.warnings
        );
        assert_eq!(w.source.reads(&t("a")), 2);
    }

    /// A hold that ends with its rounds still failing ends their streak (Task 16 F review M-2):
    /// the held table halts on its snapshot timeout, and a later hold would start a streak of
    /// its own, with its own warning and backoff.
    #[tokio::test]
    async fn a_hold_that_ends_ends_its_failure_streak() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.request(&["a"]).await;
        for _ in 0..200 {
            w.source.fail(
                Method::Rescan,
                SourceError::Transient("catalog busy".into()),
            );
        }
        let (mut core, control, status) = w.core(&chunks_of(10), &["a"]);
        core.drifted.insert(t("a"));
        core.settings.snapshot_timeout = Duration::from_millis(100);
        let s = Session::open(&mut core).await.unwrap().unwrap();
        let driver = async {
            wait_until("the held table halts", || {
                !status.borrow().halted.is_empty()
            })
            .await;
            control.send(Command::Drain);
        };
        let (end, ()) = tokio::join!(s.run(), driver);
        assert!(matches!(end.unwrap(), End::Exit(Exit::Drained)));
        assert_eq!(
            status.borrow().halted.get(&t("a")),
            Some(&HaltReason::SnapshotTimeout { limit_secs: 0 })
        );
        assert!(w.source.rescans() > 1, "the rounds failed");
        assert_eq!(
            core.held_failing.failures(),
            0,
            "the streak ended with the hold"
        );
    }

    /// Holds the source's chunk reads once a chunk is emitted.
    #[derive(Debug)]
    struct HoldReads(FakeSource);

    impl Hooks for HoldReads {
        fn at(&self, point: &HookPoint) -> HookAction {
            if matches!(point, HookPoint::ChunkEmitted { .. }) {
                self.0.hold_reads();
            }
            HookAction::Continue
        }
    }

    /// The sink refuses a dump table's first chunk while the next is being read: the writer halts
    /// the table, its snapshot stops, and the worker ends `Dumped` with the halt's reason kept.
    #[tokio::test]
    async fn a_writer_halt_stops_the_tables_snapshot() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.request(&["a"]).await;
        w.sink
            .fail(SinkOp::Commit, Some(&t("a")), 1, || SinkError::Permanent {
                reason: "refused".into(),
            });
        let p = Yaml {
            tables: "\n      snapshots: { mode: dump_always, chunk_size: 2 }",
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build();
        let (mut core, _control, status) = w.core(&p, &["a"]);
        core.dump_only = true;
        core.hooks = Arc::new(HoldReads(w.source.clone()));
        core.settings.snapshot_timeout = Duration::from_millis(200);
        let s = Session::open(&mut core).await.unwrap().unwrap();
        let end = tokio::time::timeout(Duration::from_secs(5), s.run())
            .await
            .expect("the dump ends")
            .unwrap();
        w.source.release_reads();
        assert!(matches!(end, End::Exit(Exit::Dumped)), "{end:?}");
        assert_eq!(
            w.source.reads(&t("a")),
            2,
            "the second chunk was being read"
        );
        let rejected = |r: &HaltReason| matches!(r, HaltReason::SinkRejected { .. });
        let st = status.borrow().clone();
        assert!(st.halted.get(&t("a")).is_some_and(rejected), "{st:?}");
        assert!(st.snapshots.is_empty(), "{st:?}");
        let halts = w.docs.halts().await.unwrap().tables;
        assert!(
            matches!(&halts[..], [h] if rejected(&h.reason)),
            "{halts:?}"
        );
        assert_eq!(doc(&w, "a").await.status, SnapshotStatus::InProgress);
        assert!(w.ids("a").is_empty());
    }

    /// A stream with a backlog is ready whenever the session polls it (final review I1): a chunk
    /// read that has finished is emitted all the same, and the tick runs: it reads the in-flight
    /// writers again, and `b`, freed by a rollback the stream never carries, is read.
    #[tokio::test]
    async fn a_stream_with_a_backlog_starves_neither_the_reads_nor_the_tick() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        w.source.load(&t("a"), rows(1..=2));
        w.source.load(&t("b"), rows(1..=2));
        w.request(&["a", "b"]).await;
        let xid = w.source.open_writer(&[t("b")]);
        w.source.flood_stream();
        let (core, control, status) = w.core(&chunks_of(10), &["a", "b"]);
        let (end, _) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
            w.source.abort_writer(xid);
            snapshot_done(&w, &status, "b").await;
        })
        .await;
        assert!(matches!(end, End::Exit(Exit::Drained)));
        assert_eq!((w.ids("a"), w.ids("b")), (vec![1, 2], vec![1, 2]));
    }

    /// Arms a transient failure of the stream's next item when the `n`th chunk is emitted.
    #[derive(Debug)]
    struct EndStreamAt {
        source: FakeSource,
        n: usize,
        seen: AtomicUsize,
    }

    impl Hooks for EndStreamAt {
        fn at(&self, point: &HookPoint) -> HookAction {
            if matches!(point, HookPoint::ChunkEmitted { .. })
                && self.seen.fetch_add(1, Ordering::SeqCst) + 1 == self.n
            {
                self.source
                    .fail(Method::Next, SourceError::Transient("reset".into()));
            }
            HookAction::Continue
        }
    }

    /// The stream fails right after the completion is handed to the writer, so the completion is
    /// durable only while the session ends: `finish()` ends the snapshot in the status, as the
    /// loop does (final review I2). And a session's status shows only its own snapshots, whatever
    /// an earlier session left there.
    #[tokio::test]
    async fn a_completion_durable_as_the_session_ends_leaves_the_status() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.request(&["a"]).await;
        let (mut core, _control, status) = w.core(&chunks_of(10), &["a"]);
        core.hooks = Arc::new(EndStreamAt {
            source: w.source.clone(),
            n: 2,
            seen: AtomicUsize::new(0),
        });
        let s = Session::open(&mut core).await.unwrap().unwrap();
        let end = tokio::time::timeout(Duration::from_secs(5), s.run())
            .await
            .expect("the stream fails")
            .unwrap();
        assert!(
            matches!(end, End::Source(SourceError::Transient(_))),
            "{end:?}"
        );
        assert_eq!(doc(&w, "a").await.status, SnapshotStatus::Completed);
        assert!(
            status.borrow().snapshots.is_empty(),
            "{:?}",
            status.borrow().snapshots
        );
        core.update(|st| {
            st.snapshots.insert(
                t("gone"),
                SnapshotProgress {
                    rows_done: 7,
                    ..SnapshotProgress::default()
                },
            );
        });
        let _next = Session::open(&mut core).await.unwrap().unwrap();
        assert!(
            status.borrow().snapshots.is_empty(),
            "{:?}",
            status.borrow().snapshots
        );
    }

    /// A table's wait for the writers in flight at the session start warns once, naming them and
    /// where to look (final review I3), however often its reads are checked meanwhile. The
    /// warning ends with the wait: a later wait warns again.
    #[tokio::test]
    async fn a_wait_for_in_flight_writers_warns_once_per_wait() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        w.source.load(&t("a"), rows(1..=2));
        let (mut core, _, status) = w.core(&chunks_of(10), &["a", "b"]);
        for wait in 1..=2 {
            let (control, commands) = crate::control::control();
            core.control = commands;
            w.request(&["a"]).await;
            let xid = w.source.open_writer(&[t("a")]);
            let reads = w.source.reads(&t("a"));
            let s = Session::open(&mut core).await.unwrap().unwrap();
            let driver = async {
                wait_until("the table waits", || {
                    writer_waits(&status.borrow()).len() == wait
                })
                .await;
                // Each boundary checks the reads again.
                for id in 1..=3 {
                    w.source
                        .commit(FakeTxn::new().insert(&t("b"), row(id, "b")));
                }
                let end = w.source.wal_end();
                wait_until("the commits are durable", || {
                    status.borrow().checkpoint.as_ref() == Some(&end)
                })
                .await;
                let waits = writer_waits(&status.borrow());
                assert_eq!(waits.len(), wait, "wait {wait}: {waits:?}");
                let m = &waits[wait - 1];
                assert!(
                    m.contains("public.a")
                        && m.contains(&format!("xids {xid})"))
                        && m.contains("pg_stat_activity")
                        && m.contains("pg_prepared_xacts"),
                    "{m}"
                );
                assert_eq!(w.source.reads(&t("a")), reads, "wait {wait}: not read");
                w.source.abort_writer(xid);
                snapshot_done(&w, &status, "a").await;
                control.send(Command::Drain);
            };
            let (end, ()) = tokio::join!(s.run(), driver);
            assert!(matches!(end.unwrap(), End::Exit(Exit::Drained)));
        }
        assert_eq!(w.ids("a"), [1, 2]);
    }

    /// The reconciler's log size is reported (final review I3): it grows with the stream's
    /// changes of a table whose chunk is out, and empties once no snapshot runs.
    #[tokio::test]
    async fn the_reconciler_logs_size_is_reported() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.request(&["a"]).await;
        w.source.hold_reads();
        let (core, control, status) = w.core(&chunks_of(10), &["a"]);
        run(core, control, status, async |status| {
            wait_until("the chunk is being read", || w.source.reads(&t("a")) == 1).await;
            w.source.commit(
                FakeTxn::new()
                    .update(&t("a"), row(1, "s"))
                    .update(&t("a"), row(2, "s")),
            );
            w.source.commit(FakeTxn::new().update(&t("a"), row(2, "t")));
            // Key 2 is logged under its latest writer only (DA-SNAP-11).
            let logged = ReconcileLog {
                entries: 2,
                keys: 2,
            };
            wait_until("the log is reported", || {
                status.borrow().reconcile_log == logged
            })
            .await;
            w.source.release_reads();
            snapshot_done(&w, &status, "a").await;
            wait_until("the empty log is reported", || {
                status.borrow().reconcile_log == ReconcileLog::default()
            })
            .await;
        })
        .await;
        assert_eq!(
            w.text("a", "doc"),
            [Some("s"), Some("t"), Some("x")].map(|d| d.map(String::from))
        );
    }

    /// Hands the next chunk read a failure once a chunk is emitted.
    #[derive(Debug)]
    struct FailNextRead(FakeSource, AtomicBool);

    impl Hooks for FailNextRead {
        fn at(&self, point: &HookPoint) -> HookAction {
            if matches!(point, HookPoint::ChunkEmitted { .. })
                && self.1.swap(false, Ordering::SeqCst)
            {
                self.0.fail(
                    Method::ReadChunk,
                    SourceError::Transient("reset again".into()),
                );
            }
            HookAction::Continue
        }
    }

    /// Failing chunk reads warn once per streak, with the error (final review M2): two failures
    /// in a row warn once; a read that succeeds ends the streak, so the next failure warns again.
    #[tokio::test]
    async fn a_failing_chunk_read_warns_once_per_streak() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=4));
        w.request(&["a"]).await;
        for _ in 0..2 {
            w.source.fail(
                Method::ReadChunk,
                SourceError::Transient("connection reset".into()),
            );
        }
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        core.hooks = Arc::new(FailNextRead(w.source.clone(), AtomicBool::new(true)));
        let (_, st) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        let failed: Vec<&String> = st
            .warnings
            .iter()
            .filter(|m| m.contains("a snapshot chunk read failed"))
            .collect();
        assert!(
            matches!(&failed[..], [one, two] if one.contains("public.a")
                && one.contains("connection reset") && two.contains("reset again")),
            "{:?}",
            st.warnings
        );
        assert_eq!(w.ids("a"), [1, 2, 3, 4]);
        assert!(st.halted.is_empty(), "{st:?}");
    }

    /// DA-SINK-23: a changelog snapshot that starts over (its cursor no longer fits) takes a new run,
    /// and one whose document has none gets one; both are saved before any chunk is read, so a
    /// chunk appended under the run is never read again under another.
    #[tokio::test]
    async fn a_restarted_snapshot_takes_a_new_run() {
        let w = World::new(&["a", "b"]);
        w.started(&["a", "b"]).await;
        let misfit = SnapshotCursor {
            key: vec![CursorKey {
                col: "old_id".into(),
                val: 2.into(),
                ty: "bigint".into(),
            }],
            chunk_size: 2,
            rows_done: 2,
            collation: None,
            replay: None,
        };
        for (table, cursor, run) in [("a", Some(misfit), Some("old")), ("b", None, None)] {
            w.source.load(&t(table), rows(1..=3));
            w.docs
                .save_table_snapshot(&TableSnapshotDoc {
                    table: t(table),
                    status: SnapshotStatus::InProgress,
                    start_position: None,
                    cursor,
                    row_count: None,
                    completed_at: None,
                    run: run.map(str::to_owned),
                })
                .await
                .unwrap();
        }
        let (mut core, _control, _status) = w.core(&chunks_of(2), &["a", "b"]);
        core.settings.write_mode = WriteMode::Changelog;
        let session = Session::open(&mut core).await.unwrap().unwrap();
        drop(session);
        assert!(w.sink.log(&t("a")).is_empty(), "nothing is appended yet");
        let a = doc(&w, "a").await;
        assert_eq!(a.cursor, None);
        let saved = a.run.clone().expect("a run");
        assert_ne!(saved, "old", "{a:?}");
        assert!(doc(&w, "b").await.run.is_some());
        // The run that was saved is the one the chunks carry: the table's marker names it.
        let (mut core, control, status) = w.core(&chunks_of(2), &["a", "b"]);
        core.settings.write_mode = WriteMode::Changelog;
        run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
            snapshot_done(&w, &status, "b").await;
        })
        .await;
        let marker = w.sink.marker(&t("a")).unwrap();
        assert!(
            matches!(&marker.snapshot, Some(SnapshotStep::Chunk { run: held, .. }) if *held == saved),
            "{marker:?}"
        );
        assert_eq!(
            doc(&w, "a").await.run,
            Some(saved),
            "kept through the snapshot"
        );
    }

    /// DA-SINK-23: a changelog snapshot whose saved cursor fits keeps its run across a load, and
    /// the load saves nothing: a run regenerated at every load would disarm the roll-forward and
    /// the guard.
    #[tokio::test]
    async fn a_fitting_snapshot_keeps_its_run_across_a_load() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=4));
        let fitting = TableSnapshotDoc {
            table: t("a"),
            status: SnapshotStatus::InProgress,
            start_position: None,
            cursor: Some(SnapshotCursor {
                key: vec![CursorKey {
                    col: "id".into(),
                    val: 2.into(),
                    ty: "bigint".into(),
                }],
                chunk_size: 2,
                rows_done: 2,
                collation: None,
                replay: None,
            }),
            row_count: None,
            completed_at: None,
            run: Some("kept".into()),
        };
        w.docs.save_table_snapshot(&fitting).await.unwrap();
        for _ in 0..2 {
            let (mut core, _control, _status) = w.core(&chunks_of(2), &["a"]);
            core.settings.write_mode = WriteMode::Changelog;
            let session = Session::open(&mut core).await.unwrap().unwrap();
            drop(session);
            assert_eq!(doc(&w, "a").await, fitting);
        }
    }

    /// A step held by the table `a`'s marker, as an append of `step` leaves it.
    async fn hold(w: &World, core: &Core, step: Option<SnapshotStep>) {
        use data_avalanche_core::position::Lsn;
        use data_avalanche_core::{
            CommitMarker, Sink, SourcePosition, TableChangeLog, TableSpec, log_schema,
            upsert_schema,
        };
        let upsert = upsert_schema(&crate::test_support::schema("a"));
        let spec = TableSpec {
            table: t("a"),
            schema: log_schema(&upsert),
            identifier: vec!["id".into()],
            partition_by: vec![],
        };
        w.sink.ensure_table(&spec).await.unwrap();
        let Some(step) = step else { return };
        let at = SourcePosition::Pg(Lsn(0x200));
        let mut log =
            TableChangeLog::marker_only(t("a"), upsert, vec!["id".into()], at.clone(), false);
        log.snapshot = true;
        log.step = Some(step.clone());
        let marker = CommitMarker {
            owner_epoch: core.owner_epoch,
            committed_position: at,
            pipeline_id: core.settings.pipeline_id.clone(),
            pin: None,
            snapshot: Some(step),
        };
        w.sink.append(log, marker).await.unwrap();
    }

    fn snapshot_doc(run: Option<&str>, rows_done: u64) -> TableSnapshotDoc {
        TableSnapshotDoc {
            table: t("a"),
            status: SnapshotStatus::InProgress,
            start_position: None,
            cursor: (rows_done > 0).then(|| SnapshotCursor {
                key: vec![CursorKey {
                    col: "id".into(),
                    val: 2.into(),
                    ty: "bigint".into(),
                }],
                chunk_size: 2,
                rows_done,
                collation: None,
                replay: None,
            }),
            row_count: None,
            completed_at: None,
            run: run.map(str::to_owned),
        }
    }

    /// DA-SINK-23: the roll-forward moves a snapshot past the chunk the table holds and its
    /// progress doesn't, only for the same run starting where the document stands. Every other
    /// case leaves the document alone: reading on from a chunk the table doesn't hold loses
    /// nothing, moving past one it doesn't have loses rows.
    #[tokio::test]
    async fn the_roll_forward_moves_only_past_the_chunk_of_its_run_and_place() {
        let after = SnapshotCursor {
            key: vec![CursorKey {
                col: "id".into(),
                val: 4.into(),
                ty: "bigint".into(),
            }],
            chunk_size: 2,
            rows_done: 4,
            collation: None,
            replay: None,
        };
        let chunk = |run: &str, rows_before: u64, cursor: String| SnapshotStep::Chunk {
            run: run.into(),
            rows_before,
            cursor,
        };
        let cursor = serde_json::to_string(&after).unwrap();
        let w = World::new(&["a"]);
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        // No marker at all, no step, a job's `T`: nothing to roll past.
        hold(&w, &core, None).await;
        let mut doc = snapshot_doc(Some("r"), 2);
        assert!(!roll_forward(&core, &mut doc).await.unwrap());
        assert_eq!(doc, snapshot_doc(Some("r"), 2), "no stored step");
        // A document without a run has nothing to match.
        let w2 = World::new(&["a"]);
        let (core2, _control, _status) = w2.core(&chunks_of(2), &["a"]);
        hold(&w2, &core2, Some(chunk("r", 2, cursor.clone()))).await;
        let mut doc = snapshot_doc(None, 2);
        assert!(!roll_forward(&core2, &mut doc).await.unwrap());
        assert_eq!(doc, snapshot_doc(None, 2), "no run");
        // Another run's chunk, a chunk not starting at the document's rows, the same run's.
        for (held, stands, moves) in [
            (chunk("other", 2, cursor.clone()), 2, false),
            (chunk("r", 2, cursor.clone()), 0, false),
            (chunk("r", 2, cursor.clone()), 4, false),
            (chunk("r", 2, cursor.clone()), 2, true),
        ] {
            let w = World::new(&["a"]);
            let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
            hold(&w, &core, Some(held.clone())).await;
            let mut doc = snapshot_doc(Some("r"), stands);
            let before = doc.clone();
            assert_eq!(
                roll_forward(&core, &mut doc).await.unwrap(),
                moves,
                "{held:?}"
            );
            if moves {
                assert_eq!(doc.cursor, Some(after.clone()));
                assert_eq!(doc.run, before.run);
            } else {
                assert_eq!(doc, before, "{held:?}");
            }
        }
        // A job's `T` holds no chunk.
        let w = World::new(&["a"]);
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        hold(&w, &core, Some(SnapshotStep::Truncate { job: "j".into() })).await;
        let mut doc = snapshot_doc(Some("r"), 2);
        assert!(!roll_forward(&core, &mut doc).await.unwrap());
        assert_eq!(doc, snapshot_doc(Some("r"), 2), "a truncate step");
    }

    /// A cursor the table holds that doesn't parse is a protocol error, not a silent skip: it
    /// halts the start rather than reading on from the wrong place.
    #[tokio::test]
    async fn a_roll_forward_cursor_that_doesnt_parse_is_a_protocol_error() {
        let w = World::new(&["a"]);
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        let step = SnapshotStep::Chunk {
            run: "r".into(),
            rows_before: 2,
            cursor: "not json".into(),
        };
        hold(&w, &core, Some(step)).await;
        let mut doc = snapshot_doc(Some("r"), 2);
        let e = roll_forward(&core, &mut doc).await.unwrap_err();
        assert!(e.to_string().contains("doesn't parse"), "{e}");
    }

    /// A saved cursor that no longer fits the table's identifier: the snapshot starts over, and
    /// so does its row count (final review M4).
    #[tokio::test]
    async fn a_cursor_that_no_longer_fits_starts_the_count_over() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.docs
            .save_table_snapshot(&TableSnapshotDoc {
                table: t("a"),
                status: SnapshotStatus::InProgress,
                start_position: None,
                cursor: Some(SnapshotCursor {
                    key: vec![CursorKey {
                        col: "old_id".into(),
                        val: 2.into(),
                        ty: "bigint".into(),
                    }],
                    chunk_size: 2,
                    rows_done: 2,
                    collation: None,
                    replay: None,
                }),
                row_count: None,
                completed_at: None,
                run: None,
            })
            .await
            .unwrap();
        let (core, control, status) = w.core(&chunks_of(2), &["a"]);
        let (_, st) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert!(
            st.warnings
                .iter()
                .any(|m| m.contains("its cursor doesn't fit")),
            "{:?}",
            st.warnings
        );
        let d = doc(&w, "a").await;
        assert_eq!(
            (d.status, d.row_count),
            (SnapshotStatus::Completed, Some(3))
        );
        assert_eq!(w.ids("a"), [1, 2, 3]);
    }

    /// The ops a changelog table's log holds, in order.
    fn logged_ops(w: &World, table: &str) -> Vec<String> {
        logged(w, table, "_op")
    }

    /// One text column of a changelog table's log, in order.
    fn logged(w: &World, table: &str, column: &str) -> Vec<String> {
        use arrow_array::cast::AsArray;
        w.sink
            .log(&t(table))
            .iter()
            .flat_map(|b| {
                let values = b.column_by_name(column).unwrap().as_string::<i32>();
                (0..b.num_rows())
                    .map(|i| values.value(i).to_owned())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// `a`'s history in a log source: 1, 2 and 3 inserted, 2 updated, 3 deleted (5 events).
    fn replay_world() -> World {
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
                .delete(&t("a"), row(3, "x")),
        );
        w
    }

    /// A replay reads its log in order and no chunk fills a row later: one it leaves without a
    /// value (its earlier message gone from the log) is counted and warned of. A healthy replay
    /// counts nothing: a whole message then a masked one, in one flush or two, and a masked one
    /// held until the replay's end.
    #[tokio::test]
    async fn a_replay_counts_only_the_rows_it_leaves_without_a_value() {
        let unchanged = |id| {
            Row(vec![
                ("id".into(), ColumnValue::Int64(id)),
                ("doc".into(), ColumnValue::Unchanged),
            ])
        };
        for (chunk_size, lost) in [(1, false), (10, false), (1, true), (10, true)] {
            let case = format!("chunk {chunk_size}, lost {lost}");
            let w = World::new(&["a"]);
            w.source.replaying();
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            w.source
                .commit(FakeTxn::new().update(&t("a"), unchanged(1)));
            if lost {
                w.source
                    .commit(FakeTxn::new().update(&t("a"), unchanged(2)));
            }
            w.started(&["a"]).await;
            w.request(&["a"]).await;
            let (core, control, status) = w.core(&chunks_of(chunk_size), &["a"]);
            let (_, st) = run(core, control, status, async |status| {
                // Past the replay's end: held, and delivered after its last chunk.
                w.source
                    .commit(FakeTxn::new().update(&t("a"), unchanged(1)));
                let end = w.source.wal_end();
                snapshot_done(&w, &status, "a").await;
                wait_until("the held update is durable", || {
                    status.borrow().checkpoint.as_ref() == Some(&end)
                })
                .await;
            })
            .await;
            assert_eq!(w.text("a", "doc")[0].as_deref(), Some("x"), "{case}");
            assert_eq!(w.ears.rows_missing(), u64::from(lost), "{case}");
            let warned = st.warnings.iter().any(|w| w.contains("rows hold NULL"));
            assert_eq!(warned, lost, "{case}: {:?}", st.warnings);
        }
    }

    /// D-M21c.14: an unchanged value in a replayed update keeps the replay's earlier image's
    /// value, in one chunk and across chunks; a key whose first replayed image is unchanged gets
    /// null, as the live stream's carry-forward gives it.
    #[tokio::test]
    async fn an_unchanged_value_in_a_replay_keeps_the_earlier_one() {
        for chunk_size in [1, 10] {
            let w = World::new(&["a"]);
            w.source.replaying();
            let unchanged = |id| {
                Row(vec![
                    ("id".into(), ColumnValue::Int64(id)),
                    ("doc".into(), ColumnValue::Unchanged),
                ])
            };
            w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
            w.source
                .commit(FakeTxn::new().update(&t("a"), unchanged(1)));
            w.source
                .commit(FakeTxn::new().update(&t("a"), unchanged(2)));
            w.started(&["a"]).await;
            w.request(&["a"]).await;
            let (core, control, status) = w.core(&chunks_of(chunk_size), &["a"]);
            let (end, _) = run(core, control, status, async |status| {
                snapshot_done(&w, &status, "a").await;
            })
            .await;
            assert!(
                matches!(end, End::Exit(Exit::Drained)),
                "chunk {chunk_size}: {end:?}"
            );
            assert_eq!(w.ids("a"), [1, 2], "chunk {chunk_size}");
            assert_eq!(
                w.text("a", "doc"),
                [Some("x".into()), None],
                "chunk {chunk_size}"
            );
        }
    }

    /// D-M21a.2: a log source's snapshot reads no chunk. The stream replays the table's log up
    /// to where it opened, in chunks of `chunk_size` events, as snapshot output the guard keeps
    /// (the table's marker covers them); then the table streams.
    #[tokio::test]
    async fn a_replay_source_replays_the_table_s_log_then_streams_it() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        let (core, control, status) = w.core(&chunks_of(2), &["a"]);
        let (end, _) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(4, "x")));
            wait_until("the live change", || w.ids("a") == [1, 2, 4]).await;
        })
        .await;
        assert!(matches!(end, End::Exit(Exit::Drained)));
        assert_eq!(
            w.text("a", "doc"),
            [Some("x".into()), Some("y".into()), Some("x".into())]
        );
        assert_eq!(w.source.reads(&t("a")), 0, "no keyset chunk is read");
        let replays = w.source.replays();
        assert_eq!(replays.len(), 1, "{replays:?}");
        let r = &replays[0][0];
        assert_eq!(
            (r.after.as_deref(), r.then_stream, r.limit),
            (None, true, 2)
        );
        let doc = doc(&w, "a").await;
        assert_eq!(doc.status, SnapshotStatus::Completed);
        assert_eq!(doc.row_count, Some(5), "every replayed event counts");
    }

    /// A replay resumes after the cursor its last durable chunk left.
    #[tokio::test]
    async fn a_replay_resumes_after_its_cursor() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.docs
            .save_table_snapshot(&TableSnapshotDoc {
                table: t("a"),
                status: SnapshotStatus::InProgress,
                start_position: None,
                cursor: Some(SnapshotCursor {
                    key: vec![],
                    chunk_size: 2,
                    rows_done: 4,
                    collation: None,
                    replay: Some("4".into()),
                }),
                row_count: None,
                completed_at: None,
                run: None,
            })
            .await
            .unwrap();
        let (core, control, status) = w.core(&chunks_of(2), &["a"]);
        run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(w.source.replays()[0][0].after.as_deref(), Some("4"));
        assert_eq!(w.ids("a"), Vec::<i64>::new(), "only 3's delete is replayed");
        assert_eq!(doc(&w, "a").await.row_count, Some(5));
    }

    /// In changelog mode the replayed events keep their ops, in log order, once.
    #[tokio::test]
    async fn a_changelog_replay_appends_the_log_s_events_with_their_ops() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        core.settings.write_mode = WriteMode::Changelog;
        run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert_eq!(logged_ops(&w, "a"), ["I", "I", "I", "U", "D"]);
        // Each replayed event keeps its own `_seq`, so a reader's keep-last orders a key's events
        // inside a chunk too (DA-SRC-43; D-M21a.5's limit).
        let seqs = logged(&w, "a", "_seq");
        assert!(seqs.windows(2).all(|p| p[0] < p[1]), "{seqs:?}");
        assert!(
            matches!(
                w.sink.marker(&t("a")).unwrap().snapshot,
                Some(SnapshotStep::Chunk { rows_before: 4, .. })
            ),
            "the last chunk's step"
        );
    }

    /// A `dump_*` table replays, then isn't streamed: the session ends dumped.
    #[tokio::test]
    async fn a_dump_replays_then_stops() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        let dump = Yaml {
            tables: "\n      snapshots: { mode: dump_always, chunk_size: 2 }",
            sink: "flush: { seconds: 0 }",
            ..Yaml::default()
        }
        .build();
        let (mut core, _control, _status) = w.core(&dump, &["a"]);
        core.dump_only = true;
        let end = Session::open(&mut core).await.unwrap().unwrap().run().await;
        assert!(matches!(end.unwrap(), End::Exit(Exit::Dumped)));
        assert_eq!(w.ids("a"), [1, 2]);
        assert!(!w.source.replays()[0][0].then_stream);
        let opened = w.source.opened_tables();
        assert!(
            opened.iter().all(|o| !o.contains(&t("a"))),
            "a dump isn't opened for its live changes: {opened:?}"
        );
    }

    /// Runs a session over `core` to its end, which is a failure.
    async fn fails(mut core: Core) -> String {
        let session = Session::open(&mut core).await.unwrap().unwrap();
        match tokio::time::timeout(Duration::from_secs(10), session.run()).await {
            Ok(Err(e)) => e.to_string(),
            Ok(Ok(end)) => panic!("the session should fail: {end:?}"),
            Err(_) => panic!("the session ran on instead of failing"),
        }
    }

    fn chunk(table: &str, next: Option<&str>) -> StreamItem {
        StreamItem::Replay(ReplayChunk {
            table: t(table),
            events: vec![],
            next: next.map(str::to_owned),
        })
    }

    /// A log source that delivers a live change of a replaying table before its last chunk is
    /// broken: applying it would put it before the replayed events of older keys (I1).
    #[tokio::test]
    async fn a_live_change_before_the_replay_s_last_chunk_is_a_protocol_error() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        w.source.interleave_live_first();
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        let why = fails(core).await;
        assert!(
            why.contains("a live change of public.a before its replay's last chunk"),
            "{why}"
        );
    }

    #[tokio::test]
    async fn a_live_truncate_before_the_replay_s_last_chunk_is_a_protocol_error() {
        let w = World::new(&["a"]);
        w.source.replaying();
        w.source.commit(FakeTxn::new().truncate(&[t("a")]));
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        w.source.interleave_live_first();
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        let why = fails(core).await;
        assert!(
            why.contains("a live truncate of public.a before its replay's last chunk"),
            "{why}"
        );
    }

    /// A schema signal of a replaying table before its last chunk: the replay reads its rows into
    /// the table's schema as it resolved, so the signal is refused (D-M21c.7).
    #[tokio::test]
    async fn a_schema_signal_before_the_replay_s_last_chunk_is_a_protocol_error() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        w.source.inject_item(
            0,
            StreamItem::SchemaSignal {
                table: t("a"),
                seq: SourceSeq::Pg(Lsn(1)),
                hint: SchemaHint::Columns(vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ]),
            },
        );
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        let why = fails(core).await;
        assert!(
            why.contains("a schema signal of public.a before its replay's last chunk"),
            "{why}"
        );
    }

    /// A chunk of a table the stream wasn't opened to replay (M4).
    #[tokio::test]
    async fn a_chunk_of_a_table_not_opened_to_replay_is_a_protocol_error() {
        let w = World::new(&["a", "b"]);
        w.source.replaying();
        w.started(&["a", "b"]).await;
        w.request(&["a"]).await;
        w.source.inject_item(0, chunk("b", Some("1")));
        let (core, _control, _status) = w.core(&chunks_of(2), &["a", "b"]);
        let why = fails(core).await;
        assert!(
            why.contains("a replay chunk of public.b the stream wasn't opened to replay"),
            "{why}"
        );
    }

    /// A chunk after the table's last, even once its completion is durable (M4).
    #[tokio::test]
    async fn a_chunk_after_the_last_is_a_protocol_error() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        w.source.inject_item(usize::MAX, chunk("a", Some("9")));
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        let why = fails(core).await;
        assert!(
            why.contains("a replay chunk of public.a after its last"),
            "{why}"
        );
    }

    /// A keyset source's stream never carries a replay chunk (M2).
    #[tokio::test]
    async fn a_replay_chunk_from_a_keyset_source_is_a_protocol_error() {
        let w = World::new(&["a"]);
        w.started(&["a"]).await;
        w.source.load(&t("a"), rows(1..=3));
        w.request(&["a"]).await;
        w.source.inject_item(0, chunk("a", Some("1")));
        let (core, _control, _status) = w.core(&chunks_of(2), &["a"]);
        let why = fails(core).await;
        assert!(
            why.contains("from a source whose snapshot reads keyset chunks"),
            "{why}"
        );
    }

    /// A table halted mid-replay: its later chunks are dropped and its live changes ignored.
    #[tokio::test]
    async fn a_table_halted_mid_replay_drops_its_later_chunks() {
        let w = replay_world();
        w.started(&["a"]).await;
        w.request(&["a"]).await;
        // After the first chunk (inserts 1 and 2).
        w.source.inject_item(
            1,
            StreamItem::TableHalt {
                table: t("a"),
                seq: SourceSeq::Pg(Lsn(1)),
                reason: HaltReason::TableDropped,
            },
        );
        let (core, control, status) = w.core(&chunks_of(2), &["a"]);
        let (_, st) = run(core, control, status, async |status| {
            wait_until("the table is halted", || {
                status.borrow().halted.contains_key(&t("a"))
            })
            .await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(9, "x")));
            let end = w.source.wal_end();
            wait_until("the stream passes the live change", || {
                status.borrow().checkpoint.as_ref() == Some(&end)
            })
            .await;
        })
        .await;
        assert!(st.halted.contains_key(&t("a")));
        assert!(!st.snapshots.contains_key(&t("a")));
        let ids = w.ids("a");
        assert!(
            ids.iter().all(|id| *id <= 2),
            "no row from after the halt: {ids:?}"
        );
    }

    /// A job's copy of a table outside the config, halted mid-replay: the halt is recorded as a
    /// copy's, and the copy isn't complete, though its replay's last chunk still comes.
    #[tokio::test]
    async fn a_copy_halted_mid_replay_isn_t_complete() {
        let w = World::new(&["a", "x"]);
        w.source.replaying();
        w.source.outside_config(&t("x"));
        w.source.commit(
            FakeTxn::new()
                .insert(&t("x"), row(1, "x"))
                .insert(&t("x"), row(2, "x"))
                .insert(&t("x"), row(3, "x")),
        );
        w.started(&["a", "x"]).await;
        w.request(&["x"]).await;
        // After the first chunk (inserts 1 and 2).
        w.source.inject_item(
            1,
            StreamItem::TableHalt {
                table: t("x"),
                seq: SourceSeq::Pg(Lsn(1)),
                reason: HaltReason::TableDropped,
            },
        );
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        core.copies.insert(t("x"), w.source.schema(&t("x")));
        let (_, st) = run(core, control, status, async |status| {
            wait_until("the copy is over", || {
                !status.borrow().snapshots.contains_key(&t("x"))
            })
            .await;
            w.source.commit(FakeTxn::new().insert(&t("a"), row(9, "x")));
            let end = w.source.wal_end();
            wait_until("the stream goes on", || {
                status.borrow().checkpoint.as_ref() == Some(&end)
            })
            .await;
        })
        .await;
        let halts = w.docs.halts().await.unwrap().tables;
        assert!(
            matches!(&halts[..], [h] if h.table == t("x") && h.copy),
            "a copy's halt: {halts:?}"
        );
        assert!(st.halted.is_empty(), "a copy's halt isn't shown: {st:?}");
        assert_eq!(doc(&w, "x").await.status, SnapshotStatus::InProgress);
        let ids = w.ids("x");
        assert!(
            ids.iter().all(|id| *id <= 2),
            "no row from after the halt: {ids:?}"
        );
        assert_eq!(w.ids("a"), [9]);
    }

    /// A keyset cursor under a replay source starts the snapshot over, with a warning, a new
    /// run in changelog mode, and a replay from the log's start.
    #[tokio::test]
    async fn a_keyset_cursor_under_a_replay_source_starts_over() {
        let w = replay_world();
        w.started(&["a"]).await;
        let keyset = TableSnapshotDoc {
            table: t("a"),
            status: SnapshotStatus::InProgress,
            start_position: None,
            cursor: Some(SnapshotCursor {
                key: vec![CursorKey {
                    col: "id".into(),
                    val: 2.into(),
                    ty: "bigint".into(),
                }],
                chunk_size: 2,
                rows_done: 2,
                collation: None,
                replay: None,
            }),
            row_count: Some(2),
            completed_at: None,
            run: Some("old-run".into()),
        };
        w.docs.save_table_snapshot(&keyset).await.unwrap();
        let (mut core, control, status) = w.core(&chunks_of(2), &["a"]);
        core.settings.write_mode = WriteMode::Changelog;
        let (_, st) = run(core, control, status, async |status| {
            snapshot_done(&w, &status, "a").await;
        })
        .await;
        assert!(
            st.warnings.iter().any(|m| m.contains(
                "table public.a: the snapshot starts over, its cursor doesn't fit: it isn't a replay's"
            )),
            "{:?}",
            st.warnings
        );
        assert_eq!(w.source.replays()[0][0].after, None);
        let d = doc(&w, "a").await;
        assert_eq!(d.status, SnapshotStatus::Completed);
        assert_eq!(d.row_count, Some(5), "the count starts over");
        assert!(
            d.run.as_deref().is_some_and(|r| r != "old-run"),
            "a new run: {:?}",
            d.run
        );
        assert_eq!(logged_ops(&w, "a"), ["I", "I", "I", "U", "D"]);
    }
}
