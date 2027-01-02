//! One pipeline's controller (Clustering §20, Pipeline_Lifecycle §5): the only writer of the
//! pipeline's lease. While its target is "own" it claims the lease, then runs the pipeline's
//! worker under it and reconciles the worker toward the persisted desired state, polled every
//! `lease_renewal_interval` (Q-M6b-2). A worker that ends with an error is rerun, stopped for the
//! lease, or left in `ERROR` (Q-M6b-3). At the same poll the owner writes the pipeline's status,
//! `status.json`, when it changed, takes the restart and the flush the management API asked for
//! in `requests.json` (D-M9a.2), and follows the on-demand snapshot jobs to their end.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use data_avalanche_config::{Attention, Pipeline, SinkType};
use data_avalanche_core::{
    CommitCost, SchemaChange, Sink, SourceConnector, SourceDetail, SourceError, SourcePosition,
    TableRef,
};
use data_avalanche_pipeline::{
    Backoff, Command, CommitGuard, Exit, Hooks, Observer, Phase, PipelineWorker, Recovery, Tuning,
    WorkerDeps, WorkerError, WorkerHandle, WorkerStatus,
};
use data_avalanche_state::{
    ActualState, DesiredState, EventSeverity, Holder, JobStatus, JobTableStatus, Leases,
    PipelineDocs, RemovalDoc, Removals, RequestsDoc, SnapshotJobDoc, StatusDoc,
};
use data_avalanche_telemetry::{
    JobOutcome, LeaseState, Metrics, PipelineLabels, PipelineMetrics, PipelineStatus, RenewFailure,
    RowsRead, SnapshotState, Totals, Written,
};
use jiff::Timestamp;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};

use crate::events::{Found, HaltWatch, PipelineTimeline, Recorder, StateWatch};
use crate::jobs::Jobs;
use crate::reconciler::{same_slot, shares};
use crate::{Claim, Claimed, LeaseRun, LeaseTiming, RenewEnd, RenewState, release};

/// A worker's source and sink, built afresh for every run.
#[derive(Clone)]
pub struct Parts {
    pub source: Arc<dyn SourceConnector>,
    pub sink: Arc<dyn Sink>,
    pub hooks: Arc<dyn Hooks>,
}

impl Debug for Parts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parts").finish_non_exhaustive()
    }
}

/// Builds a pipeline's [`Parts`]: the binary links the real source and sink.
pub trait WorkerFactory: Send + Sync + Debug {
    /// # Errors
    /// The parts can't be built from the config: the pipeline goes to `ERROR`.
    fn build(&self, pipeline: &Pipeline) -> Result<Parts, String>;

    /// The pipeline's sink alone, for a read that isn't a worker's: the admin API's table page
    /// (D-M13d.7). The binary's reader is the sink alone, built on the read timeouts, so a hung
    /// store ends the read soon after the page stops waiting (DA-API-22). The default is the
    /// worker's sink (`build`'s), source and all.
    ///
    /// # Errors
    /// The sink can't be built from the config.
    fn reader(&self, pipeline: &Pipeline) -> Result<Arc<dyn Sink>, String> {
        self.build(pipeline).map(|p| p.sink)
    }
}

/// A reload's change to one pipeline (config §12.3), for its controller.
#[derive(Debug, Clone)]
pub enum Update {
    /// Only reloadable fields changed (class R): the running worker takes them in place, and
    /// every later run starts with them.
    Reconfigure(Box<Pipeline>),
    /// A restart-only field changed (class PR, §12.4): the running worker is discarded, and the
    /// next one replays from the checkpoint with the new pipeline and its state documents, under
    /// the same lease. A pipeline in `ERROR` runs again, the new config may be the fix; the
    /// desired state stands, so a paused or stopped pipeline stays so.
    Restart(Box<Pipeline>, PipelineDocs),
    /// Gone from the config: the worker drains, what the source created for the pipeline goes
    /// (`auto_cleanup`), the lease is released, and the controller ends.
    Remove,
    /// `globals.cluster.drain_timeout`, reloaded.
    DrainTimeout(Duration),
    /// `globals.console.attention`, reloaded: the WAL threshold the pipeline exports.
    Attention(Attention),
}

/// What the reconciler wants of a controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Own,
    DontOwn,
}

/// The pipeline's actual state, as this node sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Actual {
    /// Not owned here: `holder` has the lease, or the target is "don't own".
    Standby {
        holder: Option<String>,
    },
    /// The worker runs Phase 0.
    Starting,
    Running,
    Paused,
    Stopped,
    /// Every table is a `dump_*` table whose snapshot is done: the worker ended.
    Dumped,
    /// The worker ended with an error worth another run; it reruns after a backoff.
    Retrying {
        error: String,
    },
    /// The worker ended with an error an operator must act on (Q-M6b-3): no rerun until the
    /// process restarts, or a stop then a resume. `code` names a pipeline-scope halt
    /// (`BINLOG_PAYLOAD_INVALID`, `BINLOG_SOURCE_CHANGED`; Q-M7b-4).
    Error {
        error: String,
        code: Option<String>,
    },
}

/// Why the pipeline is in `ERROR`: the error, and the halt's code when it names one.
#[derive(Debug, Clone)]
struct Failure {
    error: String,
    code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ControllerStatus {
    pub actual: Option<Actual>,
    pub owner_epoch: Option<u64>,
    pub lease: Option<RenewState>,
    pub worker: Option<WorkerStatus>,
    /// The source commit time, in microseconds since the Unix epoch, of the oldest change this
    /// lease term's workers read and the sink doesn't hold yet: the running worker's, or one an
    /// earlier worker of the term left until the next reads as far (the lag's start,
    /// DA-OBS-8). Kept while no worker runs; `None` when nothing is known to wait.
    pub pending_since_micros: Option<i64>,
    /// The last time, in this lease term, lake readers had every change its workers read: the
    /// latest `caught_up_at` a worker reported while nothing of the term was pending. Kept while
    /// no worker runs and across the term's workers; a new term (a failover, or this node's
    /// restart) starts without one (S-M13d.3).
    pub caught_up_at: Option<Timestamp>,
}

impl ControllerStatus {
    /// What lake readers see of the pipeline's tables as of `now`, over the lease term (its
    /// workers' freshness carried across their runs): every change read before the oldest one
    /// not yet durable (`replication_lag_seconds`, System-Overview); while the worker streams,
    /// all of them when none waits. Otherwise (a source outage, a retry, an error, a pause, a
    /// stop) as of when the term was last caught up; `None` when that isn't known either, or no
    /// worker runs. The pipeline's live figures and its history's `lag_seconds` read it.
    pub fn fresh_as_of(&self, now: Timestamp) -> Option<Timestamp> {
        let w = self.worker.as_ref()?;
        let pending = self
            .pending_since_micros
            .and_then(|us| Timestamp::from_microsecond(us).ok())
            .map(|at| at.min(now));
        let streams = matches!(self.actual, Some(Actual::Running)) && w.phase == Phase::Streaming;
        if streams {
            Some(pending.unwrap_or(now))
        } else {
            pending.or_else(|| self.caught_up_at.map(|at| at.min(now)))
        }
    }
}

/// A controller's timings.
#[derive(Debug, Clone)]
pub struct ControllerSettings {
    pub timing: LeaseTiming,
    /// How long a stop or a hand-off waits for the worker to drain before it is cut off.
    pub drain_timeout: Duration,
    /// Between reruns of a worker that ended with a transient error.
    pub restart: Backoff,
    /// Each Phase 0 starts after a random wait below this, so starts that the cap lets through
    /// together don't reconnect together (Clustering §20.2).
    pub start_jitter: Duration,
    pub tuning: Tuning,
    /// `globals.console.attention`: the WAL threshold each pipeline exports (DA-OPS-15).
    pub attention: Attention,
}

/// The runs in a row that may find another server than the one before without a durable
/// checkpoint in between, before the pipeline halts: a host that alternates between servers
/// (DA-SRC-34) resets every table's marker at each run and streams nothing.
pub const SOURCE_CHANGES_IN_A_ROW: u32 = 3;

/// The panics in a row, none of the runs with a durable checkpoint past the one it started from,
/// that put the pipeline in `ERROR`.
const PANICS_IN_A_ROW: u32 = 3;

/// How long after the server change counted before another one still counts toward
/// [`SOURCE_CHANGES_IN_A_ROW`]. An alternation reruns within the restart backoff (a minute at
/// most); genuine failovers come further apart and start the count again (DA-SRC-38). The
/// interval runs from the end of the counted run to the end of this one, so it includes this
/// run's whole duration: an alternation whose runs each last over this long isn't counted.
pub const SOURCE_CHANGE_WINDOW: Duration = Duration::from_secs(600);

/// The halt of a pipeline whose runs keep finding another server: the code of the last change
/// (`WAL_SOURCE_CHANGED`, `BINLOG_SOURCE_CHANGED`), and the alternation named.
fn alternating(why: &str, runs: u32) -> Failure {
    let code = SourceError::Permanent(why.to_owned())
        .halt_code()
        .map(str::to_owned);
    let last = match &code {
        Some(c) => why
            .strip_prefix(c.as_str())
            .and_then(|r| r.strip_prefix(": ")),
        None => None,
    }
    .unwrap_or(why);
    let error = format!(
        "{}{runs} runs in a row found another source server than the run before, and none made a checkpoint durable: the source's address reaches more than one server (a load balancer, or a DNS name over several). Point the pipeline at one server, then stop and resume it. The last: {last}",
        code.as_ref().map_or_else(String::new, |c| format!("{c}: "))
    );
    Failure { error, code }
}

/// What every controller of a node shares.
#[derive(Debug, Clone)]
pub struct ControllerDeps {
    /// The leases in `globals.state`.
    pub leases: Leases,
    /// This node as a lease holder.
    pub holder: Holder,
    pub factory: Arc<dyn WorkerFactory>,
    /// The node's registry.
    pub metrics: Metrics,
    pub settings: ControllerSettings,
    /// Caps the workers in Phase 0 at once (`max_concurrent_takeovers`).
    pub starts: Arc<Semaphore>,
    /// Caps the workers handed off at once (`max_concurrent_handoffs`, Clustering §8.5).
    pub handoffs: Arc<Semaphore>,
    /// The removal tombstones in `globals.state` (DA-OPS-9).
    pub removals: Removals,
    /// A removed pipeline, from the generation its tombstone names, as this node resolves it.
    pub removed: RemovedPipelines,
    /// Where the owner's events go (Admin_Console §6).
    pub recorder: Recorder,
}

/// Why a removal tombstone's pipeline didn't resolve ([`RemovedPipelines::resolve`]).
#[derive(Debug, Clone, thiserror::Error)]
pub enum ResolveError {
    /// Its generation's text couldn't be read: a storage failure, tried again later.
    #[error("its generation is unread: {0}")]
    Unread(String),
    /// The generation doesn't give the pipeline here: it doesn't load in this node's
    /// environment, has no such pipeline, or its state location doesn't build.
    #[error("{0}")]
    Invalid(String),
}

/// [`RemovedPipelines`]' answer: the pipeline and its state documents.
pub type Resolved = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(Pipeline, PipelineDocs), ResolveError>> + Send>,
>;

/// The config generation `globals.state` names now, as this node loads it, and one id's
/// pipeline in it ([`RemovedPipelines::current`]).
#[derive(Debug, Clone)]
pub struct CurrentPipeline {
    pub generation: u64,
    /// The generation's text's hash.
    pub hash: String,
    /// `None` when the generation has no pipeline of the id.
    pub pipeline: Option<Pipeline>,
}

/// [`RemovedPipelines::current`]'s answer.
pub type Configured = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<CurrentPipeline, ResolveError>> + Send>,
>;

/// Resolves a removal tombstone's pipeline, with its state documents, from the generation that
/// last had it, and an id's pipeline in the current generation, in this node's environment (the
/// coordinator builds it; `coordinator.rs` `removed_pipelines`).
#[derive(Clone)]
pub struct RemovedPipelines {
    /// A tombstone's pipeline ([`Self::resolve`]).
    pub removed: Arc<dyn Fn(RemovalDoc) -> Resolved + Send + Sync>,
    /// An id's pipeline in the current generation ([`Self::current`]).
    pub configured: Arc<dyn Fn(String) -> Configured + Send + Sync>,
}

impl Debug for RemovedPipelines {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemovedPipelines").finish_non_exhaustive()
    }
}

impl RemovedPipelines {
    /// # Errors
    /// [`ResolveError::Unread`] when the generation's text can't be read (tried again later);
    /// [`ResolveError::Invalid`] when it doesn't resolve here, or doesn't have the pipeline.
    pub async fn resolve(&self, doc: RemovalDoc) -> Result<(Pipeline, PipelineDocs), ResolveError> {
        (self.removed)(doc).await
    }

    /// The generation the cluster published last, and its pipeline of `id`, if any.
    ///
    /// # Errors
    /// [`ResolveError::Unread`] when the generation can't be read; [`ResolveError::Invalid`]
    /// when it doesn't load in this node's environment.
    pub async fn current(&self, id: &str) -> Result<CurrentPipeline, ResolveError> {
        (self.configured)(id.to_owned()).await
    }
}

/// One pipeline's controller.
#[derive(Debug)]
pub struct PipelineController {
    pipeline: Pipeline,
    docs: PipelineDocs,
    leases: Leases,
    holder: Holder,
    factory: Arc<dyn WorkerFactory>,
    node: Metrics,
    metrics: Arc<PipelineMetrics>,
    settings: ControllerSettings,
    starts: Arc<Semaphore>,
    handoffs: Arc<Semaphore>,
    status: watch::Sender<ControllerStatus>,
    /// A reload's updates, and the sender [`Self::updater`] hands out: it is kept here, so the
    /// channel never closes.
    updates: mpsc::UnboundedReceiver<Update>,
    updater: mpsc::UnboundedSender<Update>,
    removals: Removals,
    removed: RemovedPipelines,
    recorder: Recorder,
    /// This term's halted tables, against which a worker's are compared.
    halts: std::sync::Mutex<HaltWatch>,
}

/// Why the owned phase ended.
enum Left {
    /// The lease is gone: claim it again.
    Lost,
    /// A table was written at `current_epoch`, past this lease's epoch: claim again, and take
    /// this process's own lease over above it (DA-CLUS-14).
    Fenced { current_epoch: u64 },
    /// The target became "don't own": the lease is released.
    Released,
    /// The target channel closed: the process is shutting down.
    Shutdown,
    /// A reload removed the pipeline: it is let go of for good.
    Removed,
}

/// How a [`PipelineController::follow`] ended.
enum Followed {
    /// Every followed lease is let go of: the lease is claimed.
    LetGo,
    /// The target became "don't own".
    DontOwn,
    /// The target closed, or a reload removed the pipeline.
    End,
}

/// A random wait in `[0, max)`.
fn jitter(max: Duration) -> Duration {
    let nanos = u64::try_from(max.as_nanos()).unwrap_or(u64::MAX);
    match nanos {
        0 => Duration::ZERO,
        n => Duration::from_nanos(
            getrandom::u64().expect("the OS random number generator is unavailable") % n,
        ),
    }
}

/// What woke the owned loop.
enum Event {
    Lost,
    Target { closed: bool },
    Ended(Result<Result<Exit, WorkerError>, tokio::task::JoinError>),
    Status { open: bool },
    Start(OwnedSemaphorePermit),
    HandOff(OwnedSemaphorePermit),
    Due,
    Poll,
    Update(Update),
}

/// What [`PipelineController::asked`] found.
#[derive(Debug, Default)]
struct Asked {
    restart: bool,
    flush: bool,
}

/// The status this owner last wrote.
#[derive(Debug, Default)]
struct Reported {
    last: Option<StatusDoc>,
    /// The last write failed: the next failure isn't warned of again.
    failing: bool,
    /// The state the writes showed, for the events.
    state: StateWatch,
}

/// `status.json` for an owned pipeline's status; `None` before the first publish.
fn status_doc(node_id: &str, s: &ControllerStatus) -> Option<StatusDoc> {
    let (actual, error, code) = match s.actual.clone()? {
        Actual::Standby { .. } => return None,
        Actual::Starting => (ActualState::Starting, None, None),
        Actual::Running => (ActualState::Running, None, None),
        Actual::Paused => (ActualState::Paused, None, None),
        Actual::Stopped => (ActualState::Stopped, None, None),
        Actual::Dumped => (ActualState::Dumped, None, None),
        Actual::Retrying { error } => (ActualState::Retrying, Some(error), None),
        Actual::Error { error, code } => (ActualState::Error, Some(error), code),
    };
    Some(StatusDoc {
        holder_node_id: node_id.to_owned(),
        owner_epoch: s.owner_epoch?,
        actual,
        error,
        code,
        degraded: s.worker.as_ref().and_then(|w| w.degraded.clone()),
        written_at: jiff::Timestamp::now(),
    })
}

/// The same status, whenever it was written.
fn same(a: &StatusDoc, b: &StatusDoc) -> bool {
    StatusDoc {
        written_at: b.written_at,
        ..a.clone()
    } == *b
}

/// True when `current`, the current generation's pipeline of `removed`'s id, undoes the removal
/// (config §12.3): it is configured again on the same server's slot or publication, which a
/// teardown would take from it. A source that creates nothing for a pipeline (not PostgreSQL)
/// has nothing to tear down: the id configured again undoes it. Another id on the old slot is
/// another pipeline, and doesn't (it follows the removal, D-M12b.5).
fn undoes(removed: &Pipeline, current: &Pipeline) -> bool {
    removed.id == current.id && (removed.source.postgres.is_none() || same_slot(removed, current))
}

/// A pipeline's series labels.
pub(crate) fn labels(p: &Pipeline) -> PipelineLabels {
    // A Kafka source's first broker and its topic prefix, as its `_source_db` names them.
    let (source_host, source_db) = p.source.location_parts();
    PipelineLabels {
        pipeline: p.name.clone(),
        source_host,
        source_db,
        sink_type: p.sink.kind.as_str().to_owned(),
    }
}

/// The worker's flushes, commits and chunk reads, into the pipeline's series; its schema
/// changes, into the events.
#[derive(Debug)]
struct Observed {
    metrics: Arc<PipelineMetrics>,
    recorder: Recorder,
    /// The pipeline's id and name.
    pipeline: (String, String),
}

impl Observer for Observed {
    fn flushed(&self, rows: u64, took: Duration) {
        self.metrics.flushed(rows, took);
    }

    fn committed(&self, table: &TableRef, rows: u64, cost: CommitCost, took: Duration) {
        let written = Written {
            rows,
            files_rewritten: cost.files_rewritten,
            rows_copied: cost.rows_copied,
            merge_wait: cost.waited,
            rows_missing: cost.rows_missing,
        };
        self.metrics.committed(&table.to_string(), written, took);
    }

    fn commit_failed(&self) {
        self.metrics.commit_failed();
    }

    fn chunk_read(&self, took: Duration) {
        self.metrics.chunk_read(took);
    }

    fn schema_evolved(&self, table: &TableRef, changes: &[SchemaChange], warning: Option<&str>) {
        let (id, name) = &self.pipeline;
        let what = changes
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let (kind, severity, text) = match warning {
            None => (
                "schema.applied",
                EventSeverity::Info,
                format!("{name}: {table} evolved: {what}"),
            ),
            Some(w) => (
                "schema.degraded",
                EventSeverity::Warning,
                format!("{name}: {table} evolved in part: {what}; {w}"),
            ),
        };
        let mut e = self.recorder.of_pipeline(id, kind, severity, text);
        e.object = Some(table.to_string());
        self.recorder.record(e);
    }
}

/// `data_avalanche_replication_lag_seconds` at `now_micros`: the age of the oldest change the
/// worker read and the sink doesn't hold yet, zero when none waits (or the clock is behind the
/// source's).
fn lag(unsynced_since_micros: Option<i64>, now_micros: i64) -> Duration {
    let age = unsynced_since_micros.map_or(0, |since| now_micros.saturating_sub(since));
    Duration::from_micros(u64::try_from(age).unwrap_or(0))
}

/// The lag's start kept across the worker runs of one lease term (I2): the source commit time of
/// the oldest change a worker read and the sink doesn't hold, and how far that worker's stream
/// had read then (its frontier; its checkpoint before it read a transaction).
#[derive(Debug, Clone, PartialEq)]
struct Pending {
    since: i64,
    read: Option<SourcePosition>,
}

/// The lag's start over one lease term (DA-OBS-8): the oldest change still pending, of the
/// session running now (`own`) and of the sessions before it (`kept`: earlier workers', and this
/// worker's before a source reconnect). A session re-reads from the checkpoint, so what an
/// earlier one left counts until this one's stream has read as far again (its frontier at or
/// past the kept one), even when it makes its own first changes durable before that.
#[derive(Debug, Clone, Default, PartialEq)]
struct Lag {
    kept: Option<Pending>,
    own: Option<Pending>,
    /// The term's last caught-up time ([`ControllerStatus::caught_up_at`]).
    caught_up_at: Option<Timestamp>,
}

impl Lag {
    /// The oldest pending change's commit time.
    fn since(&self) -> Option<i64> {
        [&self.kept, &self.own]
            .into_iter()
            .flatten()
            .map(|p| p.since)
            .min()
    }

    /// A session ended (its worker, or its stream at a reconnect): what it had pending is kept,
    /// with the older start and the further frontier of the two.
    fn roll(&mut self) {
        self.kept = match (self.kept.take(), self.own.take()) {
            (Some(k), Some(o)) => {
                let read = match (&o.read, &k.read) {
                    (Some(or), Some(kr)) if or.covers(kr).unwrap_or(false) => o.read.clone(),
                    (Some(_), None) => o.read.clone(),
                    _ => k.read.clone(),
                };
                Some(Pending {
                    since: k.since.min(o.since),
                    read,
                })
            }
            (k, o) => k.or(o),
        };
    }

    /// Takes a worker's status `st`; `session` is the reconnect count of the session this
    /// worker's lag last saw, `None` before its first status.
    fn carry(&mut self, session: &mut Option<u64>, st: &WorkerStatus) {
        if session.is_none_or(|n| st.reconnects > n) {
            self.roll();
        }
        *session = Some(st.reconnects);
        self.own = st.unsynced_since_micros.map(|since| Pending {
            since,
            read: st.read.clone().or_else(|| st.checkpoint.clone()),
        });
        let caught_up = self
            .kept
            .as_ref()
            .is_some_and(|p| match (&st.read, &p.read) {
                // Positions that don't compare (another source kind) say the kept changes are gone.
                (Some(read), Some(kept)) => read.covers(kept).unwrap_or(true),
                (Some(_), None) => true,
                (None, _) => false,
            });
        if caught_up {
            self.kept = None;
        }
        // A worker that hasn't read an earlier one's pending change again is caught up by its
        // own count only: the term isn't.
        if self.since().is_none() && st.caught_up_at.is_some() {
            self.caught_up_at = self.caught_up_at.max(st.caught_up_at);
        }
    }
}

fn now_micros() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
}

/// Whether each worker of a lease term needs an epoch of its own (DA-SINK-28). A change file's
/// name holds the append's sequence and the epoch, and a worker that was cut off may still have
/// an upload in flight: under the same epoch the next one's file, a longer log for the same
/// sequence, and the late one would have one name. Delta's transactions and Kafka's producer
/// fence an earlier worker themselves.
fn epoch_per_worker(sink: SinkType) -> bool {
    sink == SinkType::ObjectStore
}

/// A running worker.
struct Running {
    handle: WorkerHandle,
    task: JoinHandle<Result<Exit, WorkerError>>,
    /// Held while the worker is in Phase 0.
    permit: Option<OwnedSemaphorePermit>,
    /// A pause was sent and not yet undone.
    paused: bool,
    /// The warnings already logged.
    logged: HashSet<String>,
    /// The worker's reconnects already logged.
    reconnects: u64,
    /// The reconnect count of the session the lag last saw ([`Lag::carry`]); `None` before
    /// this worker's first status.
    lag_session: Option<u64>,
}

/// A worker never outlives its controller: a controller that panics drops its `Running`, and
/// the worker task goes with it before the next controller claims the lease (DA-OPS-7).
impl Drop for Running {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The owned-pipelines gauge for as long as it lives: a panic or an abort decrements it too.
struct Owned(Metrics);

impl Owned {
    fn new(node: &Metrics) -> Self {
        node.owned_by(1);
        Self(node.clone())
    }
}

impl Drop for Owned {
    fn drop(&mut self) {
        self.0.owned_by(-1);
    }
}

impl PipelineController {
    /// `docs` are the pipeline's state documents.
    pub fn new(
        pipeline: Pipeline,
        docs: PipelineDocs,
        deps: &ControllerDeps,
    ) -> (Self, watch::Receiver<ControllerStatus>) {
        let (status, rx) = watch::channel(ControllerStatus::default());
        (Self::reporting(pipeline, docs, deps, status), rx)
    }

    /// A controller that publishes its status into `status`: a controller started again after
    /// its task ended keeps its predecessor's channel.
    pub fn reporting(
        pipeline: Pipeline,
        docs: PipelineDocs,
        deps: &ControllerDeps,
        status: watch::Sender<ControllerStatus>,
    ) -> Self {
        let metrics = Arc::new(
            deps.metrics
                .pipeline(labels(&pipeline), pipeline.sink.metrics.per_table),
        );
        let (updater, updates) = mpsc::unbounded_channel();
        Self {
            pipeline,
            docs,
            leases: deps.leases.clone(),
            holder: deps.holder.clone(),
            factory: Arc::clone(&deps.factory),
            node: deps.metrics.clone(),
            metrics,
            settings: deps.settings.clone(),
            starts: Arc::clone(&deps.starts),
            handoffs: Arc::clone(&deps.handoffs),
            status,
            updates,
            updater,
            removals: deps.removals.clone(),
            removed: deps.removed.clone(),
            recorder: deps.recorder.clone(),
            halts: std::sync::Mutex::default(),
        }
    }

    /// This controller's series, for its reconciler to drop should it end on its own.
    pub(crate) fn metrics(&self) -> Arc<PipelineMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Where a reload's updates for this controller go.
    pub fn updater(&self) -> mpsc::UnboundedSender<Update> {
        self.updater.clone()
    }

    /// Runs until the target channel closes, or until a reload removes the pipeline; the lease
    /// is released on the way out.
    pub async fn run(mut self, mut target: watch::Receiver<Target>) {
        let mut claim = Claim::new(
            self.leases.clone(),
            &self.pipeline.id,
            self.holder.clone(),
            self.settings.timing,
        );
        let mut followed = false;
        loop {
            if *target.borrow_and_update() == Target::DontOwn {
                self.standby(None);
                tokio::select! {
                    r = target.changed() => if r.is_err() { return },
                    Some(u) = self.updates.recv() => if self.take(u) { return },
                }
                continue;
            }
            if !followed {
                match self.follow(&mut target).await {
                    Followed::LetGo => followed = true,
                    Followed::DontOwn => continue,
                    Followed::End => return,
                }
            }
            let wait = match claim.step().await {
                Ok(Claimed::Mine {
                    lease,
                    written,
                    jumped,
                    taken_from,
                }) => {
                    tracing::info!(
                        pipeline = %self.pipeline.name,
                        owner_epoch = lease.doc.owner_epoch,
                        "lease acquired"
                    );
                    self.leased(lease.doc.owner_epoch, taken_from.as_deref());
                    let run = LeaseRun::start(
                        self.leases.clone(),
                        lease,
                        self.holder.clone(),
                        self.settings.timing,
                        written,
                        Arc::clone(&self.metrics),
                    );
                    match self.owned(run, jumped, &mut target).await {
                        Left::Shutdown | Left::Removed => return,
                        Left::Fenced { current_epoch } => {
                            claim.at_least(current_epoch.saturating_add(1));
                            self.standby(None);
                            continue;
                        }
                        // Not this node's until a step says otherwise, though claiming fails.
                        Left::Lost => {
                            self.standby(None);
                            continue;
                        }
                        Left::Released => continue,
                    }
                }
                Ok(Claimed::HeldBy {
                    node_id,
                    takeover_at,
                }) => {
                    self.standby(Some(node_id));
                    takeover_at.min(Instant::now() + self.settings.timing.renewal_interval)
                }
                Err(e) => {
                    tracing::warn!(pipeline = %self.pipeline.name, "lease claim failed: {e}");
                    Instant::now() + self.settings.timing.renewal_interval
                }
            };
            tokio::select! {
                () = tokio::time::sleep_until(wait) => {}
                r = target.changed() => if r.is_err() { return },
                Some(u) = self.updates.recv() => if self.take(u) { return },
            }
        }
    }

    /// Before its first claim, waits while a removal it follows is under way (config §12.3,
    /// DA-OPS-10): the removal of its own id, or of a pipeline it takes the place of ([`shares`]:
    /// an `id` changed, delete then recreate, keeping the slot, the publication, the sink or the
    /// state). The removal's tombstone says when it is done, whichever node does it, and whether
    /// the removal came in this generation, an earlier one, or before this node started. The
    /// tombstones are read every `renewal_interval`; meanwhile the controller is on standby, and
    /// takes its target and its updates. Past three lease durations the wait is logged as a
    /// warning, once a lease duration.
    async fn follow(&mut self, target: &mut watch::Receiver<Target>) -> Followed {
        let timing = self.settings.timing;
        let started = Instant::now();
        let mut warned: Option<Instant> = None;
        let mut first = true;
        loop {
            let held = self.followed().await;
            if held.is_empty() {
                if !first {
                    tracing::info!(
                        pipeline = %self.pipeline.name,
                        "the removals this pipeline follows are done: it claims its lease"
                    );
                }
                return Followed::LetGo;
            }
            if first {
                first = false;
                tracing::info!(
                    pipeline = %self.pipeline.name,
                    follows = ?held,
                    "pipeline waits for the removals it follows"
                );
                self.standby(None);
            }
            let now = Instant::now();
            if now >= started + timing.duration * 3
                && warned.is_none_or(|at| now >= at + timing.duration)
            {
                warned = Some(now);
                tracing::warn!(
                    pipeline = %self.pipeline.name,
                    waiting_for = ?held,
                    "pipeline still waits for the removals it follows"
                );
            }
            tokio::select! {
                () = tokio::time::sleep(timing.renewal_interval) => {}
                r = target.changed() => {
                    if r.is_err() {
                        return Followed::End;
                    }
                    if *target.borrow() == Target::DontOwn {
                        return Followed::DontOwn;
                    }
                }
                Some(u) = self.updates.recv() => if self.take(u) { return Followed::End },
            }
        }
    }

    /// The removals under way this pipeline follows, by id, each with why. A tombstone whose
    /// generation is unread (a storage failure) is followed too, as "unread", and tried again at
    /// the next read. A tombstone that doesn't resolve here (`Invalid`) can't be compared, and
    /// isn't followed (logged).
    async fn followed(&self) -> BTreeMap<String, String> {
        let pending = match self.removals.all_pending().await {
            Ok(pending) => pending,
            Err(e) => {
                tracing::warn!(pipeline = %self.pipeline.name, "the removal tombstones unread: {e}");
                return BTreeMap::from([("*".to_owned(), "unread".to_owned())]);
            }
        };
        let mut held = BTreeMap::new();
        for doc in pending {
            let id = doc.pipeline_id.clone();
            if id == self.pipeline.id {
                held.insert(id, "its own id".to_owned());
                continue;
            }
            match self.removed.resolve(doc).await {
                Ok((removed, _)) if shares(&removed, &self.pipeline) => {
                    held.insert(id, "takes its place".to_owned());
                }
                Ok(_) => {}
                Err(ResolveError::Unread(e)) => {
                    held.insert(id, format!("unread: {e}"));
                }
                Err(ResolveError::Invalid(e)) => tracing::warn!(
                    pipeline = %self.pipeline.name,
                    removed = %id,
                    "a removal under way isn't compared with this pipeline: it doesn't resolve here: {e}"
                ),
            }
        }
        held
    }

    /// A reload's update while this node holds no lease for the pipeline: true when it removed
    /// the pipeline.
    fn take(&mut self, update: Update) -> bool {
        match update {
            Update::Reconfigure(p) => self.reconfigure(*p),
            Update::Restart(p, docs) => {
                self.reconfigure(*p);
                self.docs = docs;
            }
            Update::Remove => {
                self.metrics.forget();
                tracing::info!(pipeline = %self.pipeline.name, "pipeline removed");
                return true;
            }
            Update::DrainTimeout(d) => self.settings.drain_timeout = d,
            Update::Attention(a) => self.settings.attention = a,
        }
        false
    }

    /// The reloaded pipeline, for every later run; its series take a new name, or a new
    /// `per_table`.
    fn reconfigure(&mut self, p: Pipeline) {
        self.metrics.relabel(labels(&p), p.sink.metrics.per_table);
        self.pipeline = p;
    }

    /// Holds the lease and reconciles the worker until the lease is lost or let go.
    /// `jumped`: the term's epoch was raised past the lease's to clear a table's (DA-CLUS-14).
    async fn owned(
        &mut self,
        run: LeaseRun,
        jumped: bool,
        target: &mut watch::Receiver<Target>,
    ) -> Left {
        let _owned = Owned::new(&self.node);
        self.reconcile(run, jumped, target).await
    }

    async fn reconcile(
        &mut self,
        mut run: LeaseRun,
        jumped: bool,
        target: &mut watch::Receiver<Target>,
    ) -> Left {
        let mut jumped = jumped;
        let mut worker: Option<Running> = None;
        // A worker has run in this term.
        let mut ran = false;
        let mut error: Option<Failure> = None;
        let mut dumped = false;
        let mut retry: Option<(Instant, String)> = None;
        let mut failures: u32 = 0;
        // The runs in a row that ended finding another server, none with a durable checkpoint
        // past the one it started from (DA-SRC-34), each within SOURCE_CHANGE_WINDOW of the one
        // before (DA-SRC-38), and when the last ended.
        let mut changed: u32 = 0;
        let mut changed_at: Option<Instant> = None;
        // The runs in a row that ended in a panic, none with such a checkpoint either, and the
        // desired state they are counted under.
        let mut panicked: u32 = 0;
        let mut counted_under: Option<DesiredState> = None;
        // The lag's start across this term's workers: what one read and didn't make durable still
        // counts while none runs and while the next one reads it again (I2).
        let mut pending = Lag::default();
        self.term(&pending);
        // One lease term: a stale reader is ended at most once in it, by whichever of its
        // workers meets it first, a stop and a resume included (DA-SRC-28).
        let reader_ended = Arc::new(AtomicBool::new(false));
        // Unknown until a read succeeds: nothing starts on a guess (a stopped or paused pipeline
        // must not run because its state document was unreadable once).
        let mut desired = self.desired().await;
        // What is asked already belongs to an earlier term: only later requests are taken. Read
        // now, not at the first poll a renewal interval away, which would take a request made
        // meanwhile as seen. A failed read leaves the first poll's read to take note.
        let mut seen = self.docs.requests().await.ok();
        // The jobs an earlier term left: this term's first worker takes their queued tables.
        let mut jobs = Jobs::default();
        jobs.list(&self.docs, &self.pipeline.name).await;
        let mut reported = Reported::default();
        // The halts recorded as the term starts: a worker's later ones are news. Unread, the
        // first streaming worker's are taken as them.
        *self
            .halts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = match self.docs.halts().await {
            Ok(h) => HaltWatch::recorded(&h),
            Err(e) => {
                tracing::warn!(pipeline = %self.pipeline.name, "the halts unread at the term's start: {e}");
                HaltWatch::default()
            }
        };
        let mut poll = tokio::time::interval(self.settings.timing.renewal_interval);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        poll.tick().await;
        loop {
            // The operator has acted since: the panics before don't count against what follows.
            if desired != counted_under {
                counted_under = desired;
                panicked = 0;
            }
            if desired == Some(DesiredState::Stopped) {
                if let Some(w) = worker.take() {
                    // Cut off or not, the worker and its writer are gone: the lease stays held.
                    self.drain(w, &mut pending).await;
                }
                // A stop clears an error: the resume after it runs the pipeline again. It also
                // spends the jump: the next fence climbs once more, as the ERROR's remedy says.
                error = None;
                jumped = false;
                dumped = false;
                retry = None;
                failures = 0;
                changed = 0;
            }
            if let Some(w) = worker.as_mut() {
                match desired {
                    Some(DesiredState::Paused) if !w.paused => {
                        w.handle.control.send(Command::Pause);
                        w.paused = true;
                    }
                    Some(DesiredState::Running) if w.paused => {
                        w.handle.control.send(Command::Resume);
                        w.paused = false;
                    }
                    _ => {}
                }
            }
            // "Don't own": with nothing to drain the lease goes back now; a worker is handed off
            // once a hand-off permit is free, unless the target turns back to "own" first.
            let hand_off = *target.borrow() == Target::DontOwn;
            if hand_off && worker.is_none() {
                self.give_back(run).await;
                self.standby(None);
                return Left::Released;
            }
            let due = retry.as_ref().map(|(at, _)| *at);
            // A worker may run: no error, not dumped, and a desired state read that isn't
            // "stopped". Only then does a retry's time matter (else its arm would be ready at
            // every turn).
            let may_run = worker.is_none()
                && !hand_off
                && error.is_none()
                && !dumped
                && desired.is_some_and(|d| d != DesiredState::Stopped);
            let want_start = may_run && due.is_none_or(|at| Instant::now() >= at);
            self.publish(
                &run,
                worker.as_ref(),
                desired,
                error.as_ref(),
                dumped,
                retry.as_ref().map(|(_, e)| e.as_str()),
            );
            let starts = Arc::clone(&self.starts);
            let handoffs = Arc::clone(&self.handoffs);
            let event = {
                let (task, status) = match worker.as_mut() {
                    Some(Running { task, handle, .. }) => (Some(task), Some(&mut handle.status)),
                    None => (None, None),
                };
                tokio::select! {
                    biased;
                    () = run.guard.lost() => Event::Lost,
                    r = target.changed() => Event::Target { closed: r.is_err() },
                    ended = async {
                        match task {
                            Some(task) => task.await,
                            None => std::future::pending().await,
                        }
                    } => Event::Ended(ended),
                    changed = async {
                        match status {
                            Some(status) => status.changed().await.is_ok(),
                            None => std::future::pending().await,
                        }
                    } => Event::Status { open: changed },
                    permit = starts.acquire_owned(), if want_start => {
                        Event::Start(permit.expect("the start semaphore isn't closed"))
                    }
                    permit = handoffs.acquire_owned(), if hand_off => {
                        Event::HandOff(permit.expect("the hand-off semaphore isn't closed"))
                    }
                    () = async {
                        match due {
                            Some(at) => tokio::time::sleep_until(at).await,
                            None => std::future::pending().await,
                        }
                    }, if may_run && !want_start => Event::Due,
                    _ = poll.tick() => Event::Poll,
                    Some(u) = self.updates.recv() => Event::Update(u),
                }
            };
            match event {
                Event::Lost => {
                    if let Some(mut w) = worker.take() {
                        w.task.abort();
                        // Ended (dropped) before the next term starts: its writer goes with it.
                        let _ = (&mut w.task).await;
                        self.metrics.worker_ended();
                    }
                    let reason = match run.stop().await {
                        RenewEnd::Lost { reason } => reason,
                        RenewEnd::Stopped(_) => "the lease's deadline passed".into(),
                    };
                    tracing::error!(pipeline = %self.pipeline.name, "lease lost: {reason}");
                    self.lost(&reason);
                    return Left::Lost;
                }
                // A shutdown drains at once; "don't own" waits for its hand-off permit.
                Event::Target { closed: true } => {
                    self.let_go(run, worker.take()).await;
                    return Left::Shutdown;
                }
                Event::Target { closed: false } => {}
                Event::HandOff(_permit) => {
                    self.let_go(run, worker.take()).await;
                    return Left::Released;
                }
                Event::Ended(ended) => {
                    let mut w = worker.take().expect("a worker ended");
                    self.observe(&mut w, &mut pending);
                    self.metrics.worker_ended();
                    let progressed = {
                        let st = w.handle.status.borrow();
                        st.checkpoint.is_some() && st.checkpoint != st.started_from
                    };
                    let ended =
                        ended.unwrap_or_else(|e| Err(WorkerError::panicked("the worker", e)));
                    panicked = match &ended {
                        Err(WorkerError::Panicked { .. }) if progressed => 0,
                        Err(WorkerError::Panicked { .. }) => panicked + 1,
                        _ => 0,
                    };
                    let now = Instant::now();
                    let apart =
                        changed_at.is_some_and(|at| now.duration_since(at) > SOURCE_CHANGE_WINDOW);
                    changed = match &ended {
                        Err(WorkerError::Source(SourceError::SourceChanged(_)))
                            if progressed || apart =>
                        {
                            1
                        }
                        Err(WorkerError::Source(SourceError::SourceChanged(_))) => changed + 1,
                        _ => 0,
                    };
                    changed_at = (changed > 0).then_some(now);
                    match ended {
                        Err(WorkerError::Source(SourceError::SourceChanged(why)))
                            if changed >= SOURCE_CHANGES_IN_A_ROW =>
                        {
                            let failure = alternating(&why, changed);
                            tracing::error!(
                                pipeline = %self.pipeline.name,
                                code = failure.code.as_deref(),
                                "pipeline in ERROR: {}",
                                failure.error
                            );
                            error = Some(failure);
                        }
                        // A panic may be a passing one (a race, a dependency's): the worker runs
                        // again from the checkpoint. One that meets every run is a bug the
                        // operator has to hear of.
                        Err(e @ WorkerError::Panicked { .. }) if panicked >= PANICS_IN_A_ROW => {
                            let why = format!("{e}, {panicked} runs in a row");
                            tracing::error!(pipeline = %self.pipeline.name, "pipeline in ERROR: {why}");
                            error = Some(Failure {
                                error: why,
                                code: None,
                            });
                        }
                        Ok(Exit::Dumped) => dumped = true,
                        Ok(Exit::Drained) => {
                            retry = Some((Instant::now(), "the worker drained unasked".into()));
                        }
                        Err(e) => match e.recovery() {
                            Recovery::Retry => {
                                let at = Instant::now() + self.settings.restart.delay(failures);
                                failures = failures.saturating_add(1);
                                tracing::warn!(
                                    pipeline = %self.pipeline.name,
                                    "worker ended, rerun after a backoff: {e}"
                                );
                                retry = Some((at, e.to_string()));
                            }
                            Recovery::Lease => match e {
                                // DA-CLUS-14: the term already jumped past the table's epoch,
                                // and the table moved past it again. Another lease store
                                // writes to this lake; climbing on would defeat the fence.
                                WorkerError::Fenced {
                                    table,
                                    current_epoch,
                                } if jumped => {
                                    let why = format!(
                                        "{table} was written at owner epoch {current_epoch}, past this lease's {}, which had already been raised past the table's: another lease store (another globals.state) writes to this lake. Let one cluster write it, then stop and resume the pipeline",
                                        run.owner_epoch
                                    );
                                    tracing::error!(pipeline = %self.pipeline.name, "pipeline in ERROR: {why}");
                                    error = Some(Failure {
                                        error: why,
                                        code: None,
                                    });
                                }
                                WorkerError::Fenced { current_epoch, .. } => {
                                    tracing::error!(
                                        pipeline = %self.pipeline.name,
                                        "worker stopped for the lease: {e}"
                                    );
                                    let _ = run.stop().await;
                                    return Left::Fenced { current_epoch };
                                }
                                e => {
                                    tracing::error!(
                                        pipeline = %self.pipeline.name,
                                        "worker stopped for the lease: {e}"
                                    );
                                    let _ = run.stop().await;
                                    return Left::Lost;
                                }
                            },
                            Recovery::Error => {
                                let code = e.code().map(str::to_owned);
                                tracing::error!(
                                    pipeline = %self.pipeline.name,
                                    code = code.as_deref(),
                                    "pipeline in ERROR: {e}"
                                );
                                error = Some(Failure {
                                    error: e.to_string(),
                                    code,
                                });
                            }
                        },
                    }
                }
                Event::Status { open } => {
                    if open && let Some(w) = worker.as_mut() {
                        if w.handle.status.borrow().phase != Phase::Starting {
                            // Phase 0 is over: another worker may start, and the run counts
                            // as a success.
                            w.permit = None;
                            failures = 0;
                            retry = None;
                        }
                        self.observe(w, &mut pending);
                    }
                }
                Event::Start(permit) => {
                    if ran && epoch_per_worker(self.pipeline.sink.kind) {
                        run = match self.raise(run).await {
                            Ok(run) => run,
                            // Whose lease it is now is unknown: the next claim finds out.
                            Err(why) => {
                                tracing::warn!(pipeline = %self.pipeline.name, "no new epoch for the next worker: {why}");
                                return Left::Lost;
                            }
                        };
                    }
                    match self.start(&run, &reader_ended, permit) {
                        Ok(w) => {
                            ran = true;
                            worker = Some(w);
                        }
                        Err(e) => {
                            tracing::error!(pipeline = %self.pipeline.name, "pipeline in ERROR: {e}");
                            error = Some(Failure {
                                error: e,
                                code: None,
                            });
                        }
                    }
                }
                Event::Due => {}
                Event::Poll => {
                    desired = self.desired().await.or(desired);
                    match worker.as_mut() {
                        Some(w) => self.observe(w, &mut pending),
                        // No worker runs (a restart's backoff, ERROR): the lag grows on, and the
                        // term's freshness stands.
                        None => {
                            self.metrics
                                .replication_lag(lag(pending.since(), now_micros()));
                            self.term(&pending);
                        }
                    }
                    self.report(&mut reported).await;
                    let asked = self.asked(&mut seen).await;
                    // As a reload's restart: a pipeline in ERROR runs again (Pipeline_Lifecycle
                    // §3), and a paused or stopped one stays so (the API refuses those).
                    if asked.restart {
                        // A snapshot job asks for its restart: the new worker takes its tables.
                        jobs.list(&self.docs, &self.pipeline.name).await;
                        if self.discard(&mut worker, &mut pending).await {
                            tracing::info!(pipeline = %self.pipeline.name, "restarted on request");
                        } else {
                            tracing::info!(pipeline = %self.pipeline.name, "a restart was asked, but no worker runs: the next one starts afresh");
                        }
                        error = None;
                        dumped = false;
                        retry = None;
                        failures = 0;
                        panicked = 0;
                    }
                    if asked.flush {
                        match worker.as_ref() {
                            Some(w) => {
                                w.handle.control.send(Command::Flush);
                                tracing::info!(pipeline = %self.pipeline.name, "flushed on request");
                            }
                            None => {
                                tracing::info!(pipeline = %self.pipeline.name, "a flush was asked, but no worker runs");
                            }
                        }
                    }
                    let guard = Arc::clone(&run.guard);
                    let docs = self.docs.clone().fenced(move || guard.may_commit());
                    for job in jobs.poll(&docs, &self.pipeline.name).await {
                        self.job_ended(&job);
                    }
                }
                Event::Update(Update::Reconfigure(p)) => {
                    self.reconfigure(*p);
                    if let Some(w) = worker.as_ref() {
                        let p = Box::new(self.pipeline.clone());
                        w.handle.control.send(Command::Reconfigure(p));
                    }
                }
                Event::Update(Update::Restart(p, docs)) => {
                    self.reconfigure(*p);
                    self.docs = docs;
                    // The baselines belong to the state location: a reload may move it.
                    reported = Reported::default();
                    seen = self.docs.requests().await.ok();
                    jobs.list(&self.docs, &self.pipeline.name).await;
                    self.discard(&mut worker, &mut pending).await;
                    tracing::info!(pipeline = %self.pipeline.name, "restarted for a reload");
                    error = None;
                    dumped = false;
                    retry = None;
                    failures = 0;
                    panicked = 0;
                    desired = self.desired().await;
                }
                Event::Update(Update::Remove) => {
                    self.remove(run, worker.take()).await;
                    return Left::Removed;
                }
                Event::Update(Update::DrainTimeout(d)) => self.settings.drain_timeout = d,
                Event::Update(Update::Attention(a)) => self.settings.attention = a,
            }
        }
    }

    /// Discard and replay (config §12.4): what the worker read past the durable checkpoint is
    /// read again by the next one. False when no worker runs.
    async fn discard(&self, worker: &mut Option<Running>, pending: &mut Lag) -> bool {
        let Some(mut w) = worker.take() else {
            return false;
        };
        w.task.abort();
        // Ended (dropped) before the next worker starts: its writer goes with it.
        let _ = (&mut w.task).await;
        self.observe(&mut w, pending);
        self.metrics.worker_ended();
        true
    }

    /// Writes `status.json` when what this owner reports changed since its last write. A failed
    /// write is warned of once, and tried again at the next poll.
    async fn report(&self, reported: &mut Reported) {
        let status = self.status.borrow().clone();
        let Some(doc) = status_doc(&self.holder.node_id, &status) else {
            return;
        };
        if reported.last.as_ref().is_some_and(|last| same(last, &doc)) {
            return;
        }
        match self.docs.save_status(&doc).await {
            Ok(_) => {
                for f in reported.state.changes(&self.pipeline.name, &doc) {
                    self.found(f);
                }
                reported.last = Some(doc);
                reported.failing = false;
            }
            Err(e) => {
                if !reported.failing {
                    tracing::warn!(pipeline = %self.pipeline.name, "status unwritten, written at the next poll: {e}");
                }
                reported.failing = true;
            }
        }
    }

    /// The restart and the flush asked since the last read. The first read of a term only takes
    /// note of what is there.
    async fn asked(&self, seen: &mut Option<RequestsDoc>) -> Asked {
        let now = match self.docs.requests().await {
            Ok(now) => now,
            Err(e) => {
                tracing::warn!(pipeline = %self.pipeline.name, "requests unread: {e}");
                return Asked::default();
            }
        };
        let Some(before) = seen.replace(now.clone()) else {
            return Asked::default();
        };
        Asked {
            restart: now.restart.is_some() && now.restart != before.restart,
            flush: now.flush.is_some() && now.flush != before.flush,
        }
    }

    /// The persisted desired state, `None` on a failed read. A pipeline never started has none
    /// yet: it runs.
    async fn desired(&self) -> Option<DesiredState> {
        match self.docs.state().await {
            Ok(Some(v)) => Some(v.doc.desired_state),
            Ok(None) => Some(DesiredState::Running),
            Err(e) => {
                tracing::warn!(pipeline = %self.pipeline.name, "desired state unread: {e}");
                None
            }
        }
    }

    /// The same lease under the next epoch, for the next worker ([`epoch_per_worker`]). Not a
    /// new term: no lease event. On a failure the renewer is stopped and the lease is left to be
    /// claimed again, by this node or another; one found lost is recorded as a renewal records
    /// it. The write is bounded: while it hangs, the controller hears no update, hand-off or
    /// shutdown, and holds a start permit.
    async fn raise(&self, run: LeaseRun) -> Result<LeaseRun, String> {
        let held = match run.stop().await {
            RenewEnd::Stopped(held) => held,
            RenewEnd::Lost { reason } => {
                self.lost(&reason);
                return Err(reason);
            }
        };
        // Counted from before the write is sent, as a claim's.
        let sent = Instant::now();
        let timing = self.settings.timing;
        // A write unanswered at the deadline it would give proves no lease.
        let deadline = timing.deadline(sent);
        let written = tokio::time::timeout_at(
            deadline,
            self.leases
                .take_over(&held, &self.holder, timing.duration, Timestamp::now()),
        )
        .await
        .map_err(|_| "the lease's write got no answer".to_owned())?;
        let lease = match written {
            Ok(lease) => lease,
            Err(e) => {
                if e.is_conflict() {
                    self.lost_to_another(&held.doc.pipeline_id, deadline).await;
                }
                return Err(e.to_string());
            }
        };
        tracing::info!(
            pipeline = %self.pipeline.name,
            owner_epoch = lease.doc.owner_epoch,
            "a new epoch for the next worker"
        );
        Ok(LeaseRun::start(
            self.leases.clone(),
            lease,
            self.holder.clone(),
            timing,
            sent,
            Arc::clone(&self.metrics),
        ))
    }

    /// After a lease write that conflicted: records the loss, as the renewer does, when the
    /// lease names another holder or is gone. It still names this one when what moved it was
    /// this node's own renewal, landed behind a lost answer; unread, nothing is known.
    async fn lost_to_another(&self, pipeline_id: &str, deadline: Instant) {
        let reason = match tokio::time::timeout_at(deadline, self.leases.observe(pipeline_id)).await
        {
            Ok(Ok(Some(seen))) if !seen.doc.is_held_by(&self.holder) => {
                "the lease was taken by another holder"
            }
            Ok(Ok(None)) => "the lease was deleted",
            _ => return,
        };
        self.metrics.renew_failed(RenewFailure::Lost);
        self.metrics.lease(LeaseState::Lost);
        tracing::error!(pipeline = %self.pipeline.name, "lease lost: {reason}");
        self.lost(reason);
    }

    /// `reader_ended`: the term's [`WorkerDeps::reader_ended`].
    fn start(
        &self,
        run: &LeaseRun,
        reader_ended: &Arc<AtomicBool>,
        permit: OwnedSemaphorePermit,
    ) -> Result<Running, String> {
        let parts = self.factory.build(&self.pipeline)?;
        let deps = WorkerDeps {
            source: parts.source,
            sink: parts.sink,
            docs: self.docs.clone(),
            owner_epoch: run.owner_epoch,
            guard: run.guard.clone(),
            hooks: parts.hooks,
            observer: Arc::new(Observed {
                metrics: Arc::clone(&self.metrics),
                recorder: self.recorder.clone(),
                pipeline: (self.pipeline.id.clone(), self.pipeline.name.clone()),
            }),
            reader_ended: Arc::clone(reader_ended),
            timeline: Arc::new(PipelineTimeline {
                recorder: self.recorder.clone(),
                pipeline: self.pipeline.id.clone(),
            }),
        };
        let (worker, handle) =
            PipelineWorker::new(&self.pipeline, deps, self.settings.tuning.clone());
        let jitter = jitter(self.settings.start_jitter);
        tracing::info!(pipeline = %self.pipeline.name, "worker started");
        Ok(Running {
            handle,
            task: tokio::spawn(async move {
                tokio::time::sleep(jitter).await;
                worker.run().await
            }),
            permit: Some(permit),
            paused: false,
            logged: HashSet::new(),
            reconnects: 0,
            lag_session: None,
        })
    }

    /// A stop or a hand-off: the worker flushes and ends within `drain_timeout`, else it is cut
    /// off (what it read past the durable checkpoint is read again by the next run). True when
    /// it ended on its own; either way the worker has ended when this returns. A cut-off
    /// worker's writer is aborted with it, not waited for.
    async fn drain(&self, mut w: Running, pending: &mut Lag) -> bool {
        let ended = tokio::time::timeout(self.settings.drain_timeout, async {
            w.handle.control.send(Command::Drain);
            (&mut w.task).await
        })
        .await;
        let drained = match ended {
            Ok(Ok(Ok(_))) => {
                tracing::info!(pipeline = %self.pipeline.name, "worker drained");
                true
            }
            Ok(Ok(Err(e))) => {
                tracing::warn!(pipeline = %self.pipeline.name, "worker ended draining: {e}");
                true
            }
            Ok(Err(e)) => {
                tracing::error!(pipeline = %self.pipeline.name, "worker task: {e}");
                true
            }
            Err(_) => {
                tracing::warn!(
                    pipeline = %self.pipeline.name,
                    "worker didn't drain within {:?}; cut off",
                    self.settings.drain_timeout
                );
                w.task.abort();
                let _ = (&mut w.task).await;
                false
            }
        };
        self.observe(&mut w, pending);
        self.metrics.worker_ended();
        drained
    }

    /// Drains the worker and releases the lease; a worker cut off leaves it to expire.
    async fn let_go(&self, run: LeaseRun, worker: Option<Running>) {
        let drained = match worker {
            Some(w) => self.drain(w, &mut Lag::default()).await,
            None => true,
        };
        if drained {
            self.give_back(run).await;
        } else {
            // Clustering §8.3: a worker cut off may have left a write in flight; the lease
            // expires instead of being handed over now.
            let _ = run.stop().await;
            tracing::warn!(
                pipeline = %self.pipeline.name,
                "lease left to expire after the drain was cut off"
            );
        }
        self.standby(None);
    }

    /// A pipeline gone from the config (§12.3): the worker drains, what the source created for
    /// the pipeline goes, the removal's tombstone is marked done, and the lease is released, in
    /// that order: whoever claims the lease next (an orphan of the id on this node included)
    /// finds the removal done. A drain cut off, or a lease lost meanwhile, leaves the source as
    /// it is: a cut-off worker may still hold it, a lost lease's holder runs it. Its tombstone
    /// stays, and the node the ring places the id on tears it down once the lease is let go of
    /// ([`Self::remove_orphan`]).
    async fn remove(&self, run: LeaseRun, worker: Option<Running>) {
        let drained = match worker {
            Some(w) => self.drain(w, &mut Lag::default()).await,
            None => true,
        };
        let name = &self.pipeline.name;
        let (severity, text) = if !drained {
            let _ = run.stop().await;
            tracing::warn!(
                pipeline = %name,
                "removed with its drain cut off: the lease expires, then what the source created for the pipeline is torn down"
            );
            (
                EventSeverity::Warning,
                format!(
                    "{name} removed with its drain cut off: what its source holds for it is torn down once its lease expires"
                ),
            )
        } else if self.teardown(&*run.guard).await {
            self.removal_done().await;
            self.give_back(run).await;
            (
                EventSeverity::Info,
                format!("{name} removed: drained, and what its source held for it torn down"),
            )
        } else {
            let _ = run.stop().await;
            tracing::warn!(
                pipeline = %name,
                "removed after its lease was lost: what the source created for the pipeline stays to its holder"
            );
            (
                EventSeverity::Warning,
                format!(
                    "{name} removed after its lease was lost: what its source holds for it is torn down by the next holder"
                ),
            )
        };
        self.metrics.forget();
        tracing::info!(pipeline = %name, "pipeline removed");
        self.record("pipeline.removed", severity, text);
    }

    /// Marks the removal's tombstone done: what follows the pipeline may start. Not written, the
    /// tombstone stays, and the next sweep removes the pipeline again (nothing left to tear down).
    async fn removal_done(&self) {
        if let Err(e) = self
            .removals
            .done(&self.pipeline.id, jiff::Timestamp::now())
            .await
        {
            tracing::warn!(
                pipeline = %self.pipeline.name,
                "the removal's tombstone isn't marked done ({e}): a later sweep does it"
            );
        }
    }

    /// A removed pipeline that no node removed (DA-OPS-9): no node held its lease at the
    /// removal, or its owner's drain was cut off. Its lease is claimed (taken over once it
    /// expires), then, holding it, [`Self::orphaned`] decides. Ends early when the tombstone is
    /// done meanwhile: its holder removed it.
    pub(crate) async fn remove_orphan(self) {
        let mut claim = Claim::new(
            self.leases.clone(),
            &self.pipeline.id,
            self.holder.clone(),
            self.settings.timing,
        )
        .patient();
        loop {
            match self.removals.pending(&self.pipeline.id).await {
                Ok(Some(_)) => {}
                Ok(None) => return,
                Err(e) => {
                    tracing::warn!(pipeline = %self.pipeline.name, "the removal's tombstone unread: {e}")
                }
            }
            let wait = match claim.step().await {
                Ok(Claimed::Mine { lease, written, .. }) => {
                    let run = LeaseRun::start(
                        self.leases.clone(),
                        lease,
                        self.holder.clone(),
                        self.settings.timing,
                        written,
                        Arc::clone(&self.metrics),
                    );
                    self.orphaned(run).await;
                    return;
                }
                Ok(Claimed::HeldBy { takeover_at, .. }) => {
                    takeover_at.min(Instant::now() + self.settings.timing.renewal_interval)
                }
                Err(e) => {
                    tracing::warn!(pipeline = %self.pipeline.name, "lease claim failed: {e}");
                    Instant::now() + self.settings.timing.renewal_interval
                }
            };
            tokio::time::sleep_until(wait).await;
        }
    }

    /// An orphan's removal, holding the lease (config §12.3). The tombstone is read again, with
    /// its version: done meanwhile (its holder removed the pipeline before it let the lease go),
    /// nothing is left to do. Then the current generation decides: one that undoes the removal
    /// ([`undoes`]: the same id configured again on the same slot or publication) has the
    /// tombstone marked done, nothing torn down, for its resources are the running pipeline's.
    /// That write is conditional on the version read: a node that recorded the removal since (a
    /// newer generation removed the id again) wins, and the tombstone stays for the next sweep,
    /// which decides anew. A generation that can't be read, or doesn't load here, tears nothing
    /// down: the tombstone stays for the next sweep. Else (the id is gone, or configured on
    /// another slot and publication) the pipeline is torn down. Every way out lets the lease go.
    async fn orphaned(&self, run: LeaseRun) {
        let read = match self.removals.pending_versioned(&self.pipeline.id).await {
            Ok(Some(read)) => read,
            Ok(None) => {
                tracing::info!(
                    pipeline = %self.pipeline.name,
                    "the removal was done meanwhile: nothing torn down"
                );
                return self.give_back(run).await;
            }
            Err(e) => {
                tracing::warn!(
                    pipeline = %self.pipeline.name,
                    "the removal's tombstone unread ({e}): nothing torn down, the next sweep tries again"
                );
                return self.give_back(run).await;
            }
        };
        let current = match self.removed.current(&self.pipeline.id).await {
            Ok(current) => current,
            Err(e) => {
                tracing::warn!(
                    pipeline = %self.pipeline.name,
                    "the current config generation can't be compared with the removal ({e}): nothing torn down, the next sweep tries again"
                );
                return self.give_back(run).await;
            }
        };
        if current
            .pipeline
            .as_ref()
            .is_some_and(|p| undoes(&self.pipeline, p))
        {
            match self.removals.done_if(&read, jiff::Timestamp::now()).await {
                Ok(true) => tracing::info!(
                    pipeline = %self.pipeline.name,
                    generation = current.generation,
                    "a removal the current generation undoes: marked done, nothing torn down"
                ),
                Ok(false) => tracing::info!(
                    pipeline = %self.pipeline.name,
                    "the removal was recorded again since it was read: nothing torn down, the next sweep decides"
                ),
                Err(e) => tracing::warn!(
                    pipeline = %self.pipeline.name,
                    "a removal the current generation undoes isn't marked done ({e}): nothing torn down, the next sweep tries again"
                ),
            }
            return self.give_back(run).await;
        }
        tracing::info!(
            pipeline = %self.pipeline.name,
            "a removed pipeline no node removed: its lease is taken, to tear it down"
        );
        self.remove(run, None).await;
    }

    /// The source's `teardown` (PostgreSQL's `auto_cleanup`: the slot and the publication),
    /// tried again while the source is busy or doesn't answer, within the contended window: the
    /// stream a drain closed may hold the slot a moment longer. The lease is checked before every
    /// attempt: false when it was lost, the source then left as it is (its new holder runs it).
    async fn teardown(&self, guard: &impl CommitGuard) -> bool {
        let source = match self.factory.build(&self.pipeline) {
            Ok(parts) => parts.source,
            Err(e) => {
                tracing::warn!(pipeline = %self.pipeline.name, "no source to clean up: {e}");
                return true;
            }
        };
        let since = Instant::now();
        let mut attempt = 0;
        loop {
            if !guard.may_commit() {
                return false;
            }
            match source.teardown().await {
                Ok(()) => return true,
                Err(SourceError::Transient(_) | SourceError::Contended(_))
                    if since.elapsed() < self.settings.tuning.contended_window =>
                {
                    tokio::time::sleep(self.settings.restart.delay(attempt)).await;
                    attempt = attempt.saturating_add(1);
                }
                Err(e) => {
                    tracing::warn!(
                        pipeline = %self.pipeline.name,
                        "what the source created for the pipeline stays ({e}): remove it by hand"
                    );
                    return true;
                }
            }
        }
    }

    async fn give_back(&self, run: LeaseRun) {
        match run.stop().await {
            RenewEnd::Stopped(lease) => match release(&self.leases, &lease).await {
                Ok(()) => {
                    tracing::info!(pipeline = %self.pipeline.name, "lease released");
                    self.record(
                        "lease.released",
                        EventSeverity::Info,
                        format!("{} let go by {}", self.pipeline.name, self.holder.node_id),
                    );
                }
                Err(e) => tracing::warn!(
                    pipeline = %self.pipeline.name,
                    "lease not released ({e}); it expires instead"
                ),
            },
            RenewEnd::Lost { reason } => {
                tracing::warn!(pipeline = %self.pipeline.name, "lease lost: {reason}");
                self.lost(&reason);
            }
        }
    }

    /// Records one of the pipeline's events.
    fn record(&self, kind: &str, severity: EventSeverity, text: String) {
        self.recorder.record(
            self.recorder
                .of_pipeline(&self.pipeline.id, kind, severity, text),
        );
    }

    /// Records what a watcher found.
    fn found(&self, f: Found) {
        let mut e = self
            .recorder
            .of_pipeline(&self.pipeline.id, f.kind, f.severity, f.text);
        e.object = f.object;
        self.recorder.record(e);
    }

    /// The lease is this node's at `epoch`: acquired, or taken over from `from` (a failover).
    fn leased(&self, epoch: u64, from: Option<&str>) {
        let (name, node) = (&self.pipeline.name, &self.holder.node_id);
        match from {
            Some(from) => self.record(
                "lease.takeover",
                EventSeverity::Warning,
                format!("{name} taken over by {node} from {from}, whose lease went unrenewed (owner epoch {epoch})"),
            ),
            None => self.record(
                "lease.acquired",
                EventSeverity::Info,
                format!("{name} runs on {node} (owner epoch {epoch})"),
            ),
        }
    }

    fn lost(&self, reason: &str) {
        self.record(
            "lease.lost",
            EventSeverity::Error,
            format!(
                "{} lost its lease on {}: {reason}",
                self.pipeline.name, self.holder.node_id
            ),
        );
    }

    /// A snapshot job that ended, completed or failed: counted, and recorded.
    fn job_ended(&self, job: &SnapshotJobDoc) {
        let outcome = match job.status {
            JobStatus::Queued | JobStatus::Running => None,
            JobStatus::Completed => Some(JobOutcome::Completed),
            JobStatus::Failed => Some(JobOutcome::Failed),
            JobStatus::Cancelled => Some(JobOutcome::Cancelled),
        };
        if let Some(outcome) = outcome {
            self.metrics.snapshot_job_ended(outcome);
        }
        let Some((kind, severity, text)) = job_event(&self.pipeline.name, job) else {
            return;
        };
        let mut e = self
            .recorder
            .of_pipeline(&self.pipeline.id, kind, severity, text);
        e.object = Some(job.job_id.clone());
        self.recorder.record(e);
    }

    /// The worker's status into the metrics, and its new warnings and reconnects into the log.
    fn observe(&self, w: &mut Running, pending: &mut Lag) {
        let st = w.handle.status.borrow().clone();
        let halts = self
            .halts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .changes(&st.phase, &st.halted);
        for f in halts {
            self.found(f);
        }
        for warning in &st.warnings {
            if w.logged.insert(warning.clone()) {
                tracing::warn!(pipeline = %self.pipeline.name, "{warning}");
            }
        }
        if st.reconnects > w.reconnects {
            w.reconnects = st.reconnects;
            if let Phase::Reconnecting { error } = &st.phase {
                tracing::warn!(pipeline = %self.pipeline.name, "reconnecting to the source: {error}");
            }
        }
        let m = &self.metrics;
        m.wal_lag_bytes(st.retained_bytes);
        m.lag_target(self.pipeline.lag_target);
        m.wal_lag_threshold_bytes(match &st.source {
            // Absent until the slot is first read: no slot, nothing for the threshold to bound.
            Some(SourceDetail::Postgres(pg)) if pg.slot.is_some() => Some(
                self.settings
                    .attention
                    .wal_threshold(pg.max_slot_wal_keep_size),
            ),
            _ => None,
        });
        m.binlog_lag(st.source_behind);
        m.binlog_expire_seconds(match &st.source {
            Some(SourceDetail::Mysql(my)) => my.binlog_expire_seconds,
            _ => None,
        });
        pending.carry(&mut w.lag_session, &st);
        m.replication_lag(lag(pending.since(), now_micros()));
        m.transaction_buffer_bytes(st.buffer_bytes);
        m.soft_dropped_columns(st.soft_dropped.values().sum());
        m.halted_tables(st.halted.len());
        m.reconcile_log(st.reconcile_log.entries, st.reconcile_log.keys);
        let rows: Vec<(String, u64)> = st
            .snapshots
            .iter()
            .map(|(t, p)| (t.to_string(), p.rows_done))
            .collect();
        m.snapshot_rows_done(&rows);
        let states: Vec<(String, SnapshotState)> = st
            .snapshots
            .iter()
            .map(|(t, p)| {
                let state = if p.waiting {
                    SnapshotState::Waiting
                } else {
                    SnapshotState::Running
                };
                (t.to_string(), state)
            })
            .collect();
        m.snapshot_state(&states);
        let read = st.rows_read;
        m.totals(Totals {
            source_reconnects: st.reconnects,
            rows_read: RowsRead {
                insert: read.insert,
                update: read.update,
                delete: read.delete,
                snapshot: read.snapshot,
            },
        });
        self.status.send_modify(|s| {
            s.worker = Some(st);
            s.pending_since_micros = pending.since();
            s.caught_up_at = pending.caught_up_at;
        });
    }

    /// The term's freshness into the status, as of `pending`: while no worker runs, and as a term
    /// starts.
    fn term(&self, pending: &Lag) {
        self.status.send_if_modified(|s| {
            let term = (pending.since(), pending.caught_up_at);
            let changed = (s.pending_since_micros, s.caught_up_at) != term;
            (s.pending_since_micros, s.caught_up_at) = term;
            changed
        });
    }

    fn standby(&self, holder: Option<String>) {
        self.metrics.remove();
        self.status.send_replace(ControllerStatus {
            actual: Some(Actual::Standby { holder }),
            ..ControllerStatus::default()
        });
    }

    fn publish(
        &self,
        run: &LeaseRun,
        worker: Option<&Running>,
        desired: Option<DesiredState>,
        error: Option<&Failure>,
        dumped: bool,
        retrying: Option<&str>,
    ) {
        let phase = worker.map(|w| w.handle.status.borrow().phase.clone());
        let actual = if let Some(f) = error {
            Actual::Error {
                error: f.error.clone(),
                code: f.code.clone(),
            }
        } else if dumped {
            Actual::Dumped
        } else {
            match (desired, phase) {
                (Some(DesiredState::Stopped), _) => Actual::Stopped,
                (_, Some(Phase::Paused)) => Actual::Paused,
                (_, Some(Phase::Starting)) => Actual::Starting,
                (_, Some(_)) => Actual::Running,
                (_, None) => match retrying {
                    Some(e) => Actual::Retrying {
                        error: e.to_owned(),
                    },
                    None => Actual::Starting,
                },
            }
        };
        self.metrics.status(match &actual {
            Actual::Paused => PipelineStatus::Paused,
            Actual::Stopped | Actual::Dumped => PipelineStatus::Stopped,
            Actual::Error { .. } => PipelineStatus::Error,
            _ => PipelineStatus::Running,
        });
        self.status.send_modify(|s| {
            s.actual = Some(actual);
            s.owner_epoch = Some(run.owner_epoch);
            s.lease = Some(run.guard.state());
        });
    }
}

/// The event of a snapshot job of pipeline `name` by its status: its kind, severity and text once
/// it ended; nothing while it is queued or running. Every status is named, so a new one is
/// decided here, not taken for an ending. The job is named as the console shows it: the last 8
/// characters of its id's suffix (the uuid after `<pipeline>~`). The uuid is a v7, whose first
/// characters are the time of asking, alike for every job asked within ~65 s; its last are random.
fn job_event(name: &str, job: &SnapshotJobDoc) -> Option<(&'static str, EventSeverity, String)> {
    let suffix = job
        .job_id
        .split_once('~')
        .map_or(job.job_id.as_str(), |(_, s)| s);
    let chars: Vec<char> = suffix.chars().collect();
    let short: String = chars[chars.len().saturating_sub(8)..].iter().collect();
    match job.status {
        JobStatus::Queued | JobStatus::Running => None,
        JobStatus::Completed => Some((
            "job.completed",
            EventSeverity::Info,
            format!(
                "snapshot job {short} of {name} completed: {} tables copied",
                job.tables.len()
            ),
        )),
        JobStatus::Failed => Some((
            "job.failed",
            EventSeverity::Error,
            format!(
                "snapshot job {short} of {name} failed: {}",
                job.error.as_deref().unwrap_or("a table failed")
            ),
        )),
        JobStatus::Cancelled => {
            let copied = job
                .tables
                .iter()
                .filter(|t| t.status == JobTableStatus::Completed)
                .count();
            let by = job
                .cancel
                .as_ref()
                .map_or(String::new(), |c| format!(" by {} ({})", c.by, c.role));
            Some((
                "job.cancelled",
                EventSeverity::Warning,
                format!(
                    "snapshot job {short} of {name} cancelled{by}: {copied} of {} tables copied",
                    job.tables.len()
                ),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use data_avalanche_config::SinkType;
    use data_avalanche_core::{SinkError, SinkKind, SourceError, TableRef};
    use data_avalanche_pipeline::{HookAction, HookPoint};
    use data_avalanche_state::Action;
    use data_avalanche_testkit::{FakeTxn, Method, SinkOp};

    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use data_avalanche_state::{
        DocStore, JobCancel, JobStatus, JobTableStatus, SnapshotJobDoc, SnapshotStatus,
        TableSnapshotDoc, job_key,
    };
    use data_avalanche_storage::{ObjectVersion, StoreError, VersionedStore};

    use super::*;
    use crate::test_support::{
        Fault, Kind, ScriptedStore, TestFactory, acquired, config_text, deps, events_until,
        eventually, holder, leases, metrics, node, pipeline, pipeline_docs, pipeline_docs_on,
        recorded_node, recorded_node_of, removals, row, timing, tombstone, until,
    };

    /// A real two-second watchdog over `wait` on the paused clock: a controller that spins keeps
    /// the paused clock still, and the test fails instead of hanging.
    async fn idles_through(wait: Duration) {
        let (spun, spinning) = tokio::sync::oneshot::channel::<()>();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(2));
            let _ = spun.send(());
        });
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            _ = spinning => panic!("the controller spins: the paused clock stood still"),
        }
    }

    fn t(name: &str) -> TableRef {
        TableRef::new("public", name)
    }

    fn is(actual: Actual) -> impl Fn(&ControllerStatus) -> bool {
        move |s| s.actual.as_ref() == Some(&actual)
    }

    fn line(text: &str, metric: &str) -> bool {
        text.lines().any(|l| l == metric)
    }

    const P: &str = r#"pipeline="p",source_host="127.0.0.1",source_db="avalanche""#;

    #[test]
    fn the_lag_is_the_oldest_unsynced_change_s_age() {
        assert_eq!(lag(None, 5_000_000), Duration::ZERO);
        assert_eq!(lag(Some(2_000_000), 5_000_000), Duration::from_secs(3));
        assert_eq!(
            lag(Some(6_000_000), 5_000_000),
            Duration::ZERO,
            "a clock behind the source's"
        );
    }

    /// The worker's reads, flushes, commits and lag reach the pipeline's series.
    #[tokio::test(start_paused = true)]
    async fn the_worker_s_reads_flushes_and_lag_reach_the_metrics() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.load(&t("a"), vec![row(1)]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(2)));
        eventually("rows land", || f.ids("a") == [1, 2]).await;
        let rows = format!("data_avalanche_rows_written_total{{{P}}} 2");
        eventually("the commits are counted", || {
            line(&n.metrics.encode(), &rows)
        })
        .await;
        let text = n.metrics.encode();
        let sink = r#"sink_type="delta""#;
        for metric in [
            format!(r#"data_avalanche_rows_read_total{{{P},op="insert"}} 1"#),
            format!(r#"data_avalanche_rows_read_total{{{P},op="snapshot"}} 1"#),
            format!("data_avalanche_replication_lag_seconds{{{P}}} 0.0"),
            format!("data_avalanche_transaction_buffer_bytes{{{P}}} 0"),
            format!("data_avalanche_sink_soft_dropped_columns{{{P}}} 0"),
            format!(r#"data_avalanche_snapshot_state{{{P},state="running"}} 0"#),
            // The reference sink measures no cost: the commits count none.
            format!("data_avalanche_sink_merge_files_rewritten_total{{{P}}} 0"),
            format!("data_avalanche_sink_merge_rows_copied_total{{{P}}} 0"),
            format!(r#"data_avalanche_snapshot_jobs_total{{{P},outcome="failed"}} 0"#),
        ] {
            assert!(line(&text, &metric), "{metric}\n{text}");
        }
        for family in [
            format!("data_avalanche_flush_rows_count{{{P}}} "),
            format!("data_avalanche_flush_duration_seconds_count{{{P}}} "),
            format!("data_avalanche_sink_commit_duration_seconds_count{{{P},{sink}}} "),
            format!("data_avalanche_snapshot_chunk_duration_seconds_count{{{P}}} "),
        ] {
            assert!(
                text.lines().any(|l| l.starts_with(&family)),
                "{family}\n{text}"
            );
        }
        for binlog in [
            "data_avalanche_binlog_lag_seconds{",
            "data_avalanche_binlog_expire_seconds{",
        ] {
            assert!(
                !text.contains(binlog),
                "a PostgreSQL source has no binlog: {text}"
            );
        }
    }

    /// With `per_table`, a reload away, each table's writes are counted under its name.
    #[tokio::test(start_paused = true)]
    async fn per_table_counts_each_table_s_writes() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a", "b"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        // Renamed as well: the new name says the reload was taken.
        let mut per_table = pipeline();
        per_table.name = "q".into();
        per_table.sink.metrics.per_table = true;
        n.updates
            .send(Update::Reconfigure(Box::new(per_table)))
            .unwrap();
        eventually("the reload is taken", || {
            n.metrics.encode().contains(r#"pipeline="q""#)
        })
        .await;
        f.source.commit(
            FakeTxn::new()
                .insert(&t("a"), row(1))
                .insert(&t("a"), row(2))
                .insert(&t("b"), row(1)),
        );
        let q = P.replace(r#"pipeline="p""#, r#"pipeline="q""#);
        let written = |table: &str, n: u64| {
            format!(r#"data_avalanche_rows_written_total{{{q},table="public.{table}"}} {n}"#)
        };

        eventually("each table's rows", || {
            let text = n.metrics.encode();
            line(&text, &written("a", 2)) && line(&text, &written("b", 1))
        })
        .await;
    }

    /// A MySQL or MariaDB source's binlog expiry is exported beside its lag; a server that never
    /// expires its binlogs, or one not read yet, has none.
    #[tokio::test(start_paused = true)]
    async fn the_binlog_s_expiry_is_exported_beside_its_lag() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let detail = |expire: Option<u64>| {
            SourceDetail::Mysql(data_avalanche_core::MySqlDetail {
                head: f.source.wal_end(),
                binlog_expire_seconds: expire,
                server: "mysql".into(),
                gtid_mode: None,
                binlog_row_image: None,
                server_id: None,
            })
        };
        f.source.set_detail(Some(detail(Some(604_800))));
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        let expire = format!("data_avalanche_binlog_expire_seconds{{{P}}} 604800");
        eventually("the server's expiry", || line(&n.metrics.encode(), &expire)).await;
        let gone = || {
            !n.metrics
                .encode()
                .contains("data_avalanche_binlog_expire_seconds{")
        };
        f.source.set_detail(Some(detail(None)));
        eventually("never expired, no series", gone).await;
        f.source.set_detail(None);
        eventually("unread, no series", gone).await;
    }

    /// A session that follows one which left a change pending keeps that start until its stream
    /// has read as far, even once its own first re-read change is durable (DA-OBS-8); a source
    /// reconnect starts a new session as a new worker does.
    #[test]
    fn the_kept_lag_start_waits_for_the_next_session_to_read_as_far() {
        let at = |lsn| Some(SourcePosition::Pg(data_avalanche_core::position::Lsn(lsn)));
        let status = |read, unsynced, reconnects| WorkerStatus {
            read,
            checkpoint: at(40),
            unsynced_since_micros: unsynced,
            reconnects,
            ..WorkerStatus::default()
        };
        // The first worker reads to 100 with a change of time 1 pending, then ends.
        let mut lag = Lag::default();
        let mut session = None;
        lag.carry(&mut session, &status(at(100), Some(1), 0));
        assert_eq!(lag.since(), Some(1));

        // The next worker: nothing read yet, then short of 100: the kept start holds.
        let mut session = None;
        for (read, what) in [(None, "nothing read yet"), (at(60), "short of it")] {
            lag.carry(&mut session, &status(read, None, 0));
            assert_eq!(lag.since(), Some(1), "{what}");
        }
        // It re-reads the change, makes it durable before reading on: still pending at 100.
        lag.carry(&mut session, &status(at(60), Some(1), 0));
        lag.carry(&mut session, &status(at(60), None, 0));
        assert_eq!(
            lag.since(),
            Some(1),
            "its first change durable, not yet at 100"
        );
        lag.carry(&mut session, &status(at(100), None, 0));
        assert_eq!(lag.since(), None, "read as far, nothing pending");

        // A reconnect inside one worker: the new session starts with nothing pending.
        lag.carry(&mut session, &status(at(150), Some(5), 0));
        lag.carry(&mut session, &status(at(120), None, 1));
        assert_eq!(
            lag.since(),
            Some(5),
            "the reconnected session hasn't read to 150"
        );
        lag.carry(&mut session, &status(at(140), Some(6), 1));
        assert_eq!(lag.since(), Some(5), "the older of the two");
        lag.carry(&mut session, &status(at(160), None, 1));
        assert_eq!(lag.since(), None);

        // A second reconnect, as the worker reports it: the count comes with no frontier and
        // nothing pending (the old session's 200 isn't the new one's). The kept start holds
        // until the new session reads as far, its first change durable before then included.
        lag.carry(&mut session, &status(at(200), Some(7), 1));
        lag.carry(&mut session, &status(None, None, 2));
        assert_eq!(lag.since(), Some(7), "the reconnect's own status");
        lag.carry(&mut session, &status(None, None, 2));
        assert_eq!(lag.since(), Some(7), "the same status, polled again");
        lag.carry(&mut session, &status(at(180), None, 2));
        assert_eq!(lag.since(), Some(7), "re-read short of 200");
        lag.carry(&mut session, &status(at(200), None, 2));
        assert_eq!(lag.since(), None);

        let mut lag = Lag::default();
        lag.carry(&mut None, &status(None, Some(9), 0));
        assert_eq!(
            lag.own.unwrap().read,
            at(40),
            "before a frontier, the checkpoint"
        );
    }

    /// S-M13d.3: the term's caught-up time is the latest a worker reported while nothing of the
    /// term was pending. A worker that follows one which left a change pending doesn't move it
    /// until its stream has read as far.
    #[test]
    fn the_term_s_caught_up_time_waits_for_the_next_worker_to_read_as_far() {
        let at = |lsn| Some(SourcePosition::Pg(data_avalanche_core::position::Lsn(lsn)));
        let time = |secs| Timestamp::from_second(secs).ok();
        let status = |read, unsynced, caught_up_at| WorkerStatus {
            read,
            checkpoint: at(40),
            unsynced_since_micros: unsynced,
            caught_up_at,
            ..WorkerStatus::default()
        };
        // The first worker is caught up at 10, then reads to 100 with a change pending, and ends.
        let mut lag = Lag::default();
        let mut session = None;
        lag.carry(&mut session, &status(at(50), None, time(10)));
        assert_eq!((lag.since(), lag.caught_up_at), (None, time(10)));
        lag.carry(&mut session, &status(at(100), Some(11_000_000), time(10)));
        assert_eq!(
            (lag.since(), lag.caught_up_at),
            (Some(11_000_000), time(10))
        );
        // The next worker: nothing yet, then caught up by its own count short of 100.
        let mut session = None;
        lag.carry(&mut session, &status(None, None, None));
        assert_eq!(
            (lag.since(), lag.caught_up_at),
            (Some(11_000_000), time(10)),
            "a new worker knows nothing"
        );
        lag.carry(&mut session, &status(at(60), None, time(30)));
        assert_eq!(
            (lag.since(), lag.caught_up_at),
            (Some(11_000_000), time(10)),
            "short of the first worker's change"
        );
        lag.carry(&mut session, &status(at(100), None, time(40)));
        assert_eq!((lag.since(), lag.caught_up_at), (None, time(40)));
        lag.carry(&mut session, &status(at(110), None, time(35)));
        assert_eq!(lag.caught_up_at, time(40), "never moves back");
    }

    /// S-M13d.3: freshness carries across the term's workers. A worker that caught up, a failing
    /// run (`Retrying`), then a worker that hasn't caught up: the status keeps the first's time.
    #[tokio::test(start_paused = true)]
    async fn the_term_s_caught_up_time_outlives_its_worker() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut d = deps("n1", &store, &f);
        d.settings.restart = Backoff {
            first: Duration::from_secs(20),
            max: Duration::from_secs(20),
        };
        let (c, mut status) = PipelineController::new(pipeline(), docs.clone(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        until(&mut status, "caught up", |s| s.caught_up_at.is_some()).await;

        // The stream fails, and its position stays busy past the contended window, for this
        // worker and the next: each ends with `Contended` (Recovery::Retry) and never streams.
        for _ in 0..10_000 {
            f.source.fail(
                Method::EndOtherReader,
                SourceError::Permanent("permission denied".into()),
            );
            f.source
                .fail(Method::OpenStream, SourceError::Contended("active".into()));
        }
        f.source
            .fail(Method::Next, SourceError::Transient("reset".into()));
        let retrying = |s: &ControllerStatus| matches!(s.actual, Some(Actual::Retrying { .. }));
        until(&mut status, "the first worker ended", retrying).await;
        let first = status.borrow().worker.as_ref().unwrap().caught_up_at;
        assert!(first.is_some());
        assert_eq!(status.borrow().caught_up_at, first, "while no worker runs");

        let second = |s: &ControllerStatus| {
            f.builds() == 2 && s.worker.as_ref().is_some_and(|w| w.caught_up_at.is_none())
        };
        until(&mut status, "the second worker's first statuses", second).await;
        assert_eq!(
            status.borrow().caught_up_at,
            first,
            "the term's, not the worker's"
        );
        assert_eq!(status.borrow().pending_since_micros, None);
    }

    /// `data_avalanche_replication_lag_seconds`'s value now.
    fn lag_of(metrics: &Metrics) -> f64 {
        let name = format!("data_avalanche_replication_lag_seconds{{{P}}} ");
        let text = metrics.encode();
        let value = text
            .lines()
            .find_map(|l| l.strip_prefix(&name))
            .unwrap_or_else(|| panic!("no lag series: {text}"));
        value.parse().expect("a number")
    }

    /// I2 (System-Overview §Observability: the oldest change read and not yet durable): a
    /// worker that ends on a transient error with a change read and not durable leaves the lag
    /// to grow while no worker runs, and the next worker's early statuses, which show nothing
    /// pending yet, don't zero it. A worker that reads the change again is the lag from then on.
    #[tokio::test(start_paused = true)]
    async fn the_lag_grows_through_a_restart_s_backoff_and_holds_through_the_next_start() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut p = pipeline();
        p.sink.flush.seconds = Some(3_600);
        let mut d = deps("n1", &store, &f);
        d.settings.restart = Backoff {
            first: Duration::from_secs(20),
            max: Duration::from_secs(20),
        };
        let metrics = d.metrics.clone();
        let (c, mut status) = PipelineController::new(p, docs.clone(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        let pending = |s: &ControllerStatus| {
            s.worker
                .as_ref()
                .is_some_and(|w| w.unsynced_since_micros.is_some())
        };
        until(&mut status, "a change read and pending", pending).await;
        assert!(lag_of(&metrics) > 0.0);

        // The stream fails, and its position stays busy past the contended window: the worker
        // ends with `Contended` (Recovery::Retry) before the change is durable, and so does the
        // next one. The third ends the other reader and streams.
        let denied = || SourceError::Permanent("permission denied".into());
        f.source.fail(Method::EndOtherReader, denied());
        f.source.fail(Method::EndOtherReader, denied());
        for _ in 0..10_000 {
            f.source
                .fail(Method::OpenStream, SourceError::Contended("active".into()));
        }
        f.source
            .fail(Method::Next, SourceError::Transient("reset".into()));
        let retrying = |s: &ControllerStatus| matches!(s.actual, Some(Actual::Retrying { .. }));
        until(&mut status, "the first worker ended", retrying).await;
        let ended = lag_of(&metrics);
        assert!(ended > 0.0);
        // A poll in the backoff, with no worker running.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(retrying(&status.borrow()), "{:?}", status.borrow().actual);
        let backoff = lag_of(&metrics);
        assert!(backoff > ended, "the lag grows while no worker runs");

        let second = |s: &ControllerStatus| {
            f.builds() == 2
                && s.worker
                    .as_ref()
                    .is_some_and(|w| w.unsynced_since_micros.is_none())
        };
        until(&mut status, "the second worker's first statuses", second).await;
        let starting = lag_of(&metrics);
        assert!(starting >= backoff, "held: {starting} after {backoff}");

        let third = |s: &ControllerStatus| f.builds() == 3 && pending(s);
        until(&mut status, "the third worker read the change again", third).await;
        let again = lag_of(&metrics);
        assert!(
            again >= starting,
            "the worker's own: {again} after {starting}"
        );

        docs.request(Action::Flush, asked("f1")).await.unwrap();
        eventually("the change lands", || f.ids("a") == [1]).await;
        eventually("the lag clears", || lag_of(&metrics) == 0.0).await;
    }

    /// I2 (d): a worker that ended with a change shown pending which was durable after all. The
    /// next worker finds nothing to read again; once its stream has read as far, the lag clears.
    #[tokio::test(start_paused = true)]
    async fn a_restarted_worker_that_finds_nothing_pending_clears_the_kept_lag() {
        /// Crashes once, at the first checkpoint persisted after it is armed: the change is
        /// durable, the worker never hears of it.
        #[derive(Debug, Default)]
        struct CrashOnce(AtomicBool);
        impl Hooks for CrashOnce {
            fn at(&self, point: &HookPoint) -> HookAction {
                if matches!(point, HookPoint::CheckpointPersisted { .. })
                    && self.0.swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    return HookAction::Crash;
                }
                HookAction::Continue
            }
        }
        #[derive(Debug)]
        struct Crashing(TestFactory, Arc<CrashOnce>);
        impl WorkerFactory for Crashing {
            fn build(&self, p: &Pipeline) -> Result<Parts, String> {
                let parts = self.0.build(p)?;
                Ok(Parts {
                    hooks: Arc::clone(&self.1) as Arc<dyn Hooks>,
                    ..parts
                })
            }
        }
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let crash = Arc::new(CrashOnce::default());
        let mut d = deps("n1", &store, &f);
        d.factory = Arc::new(Crashing(f.clone(), Arc::clone(&crash)));
        let metrics = d.metrics.clone();
        let (c, mut status) = PipelineController::new(pipeline(), docs.clone(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        crash.0.store(true, std::sync::atomic::Ordering::SeqCst);
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        until(&mut status, "the worker crashed", |s| {
            matches!(&s.actual, Some(Actual::Error { .. }))
        })
        .await;
        assert_eq!(f.ids("a"), [1], "durable");
        let ended = lag_of(&metrics);
        assert!(ended > 0.0, "the worker showed the change pending");
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(
            lag_of(&metrics) > ended,
            "the lag grows while no worker runs"
        );

        docs.request(Action::Restart, asked("r1")).await.unwrap();
        let streaming = |s: &ControllerStatus| {
            f.builds() == 2
                && s.worker
                    .as_ref()
                    .is_some_and(|w| w.phase == Phase::Streaming && w.read.is_none())
        };
        until(&mut status, "the second worker streams", streaming).await;
        assert!(lag_of(&metrics) > ended, "no evidence yet: the lag holds");

        f.source.keepalive();
        eventually("the lag clears", || lag_of(&metrics) == 0.0).await;
        assert_eq!(status.borrow().actual, Some(Actual::Running));
    }

    #[test]
    fn a_start_jitter_stays_below_its_bound() {
        assert_eq!(jitter(Duration::ZERO), Duration::ZERO);
        let max = Duration::from_millis(500);
        assert!((0..200).all(|_| jitter(max) < max));
    }

    #[tokio::test(start_paused = true)]
    async fn an_owned_pipeline_runs_under_its_lease() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.load(&t("a"), vec![row(1)]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(2)));
        eventually("rows land", || f.ids("a") == [1, 2]).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(1));
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(lease.doc.is_held_by(&holder("n1")));
        let text = n.metrics.encode();
        assert!(
            line(
                &text,
                &format!(r#"data_avalanche_pipeline_status{{{P},status="running"}} 1"#)
            ),
            "{text}"
        );
        assert!(line(
            &text,
            &format!(r#"data_avalanche_lease_state{{{P},state="held"}} 1"#)
        ));
        assert!(line(&text, "data_avalanche_owned_pipelines 1"), "{text}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_pause_parks_the_worker_and_a_resume_reads_on() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        docs.set_desired_state(DesiredState::Paused).await.unwrap();
        until(&mut n.status, "paused", is(Actual::Paused)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(f.ids("a").is_empty(), "nothing is read while paused");
        assert!(line(
            &n.metrics.encode(),
            &format!(r#"data_avalanche_pipeline_status{{{P},status="paused"}} 1"#)
        ));
        docs.set_desired_state(DesiredState::Running).await.unwrap();
        until(&mut n.status, "running", is(Actual::Running)).await;
        eventually("the row lands", || f.ids("a") == [1]).await;
        assert_eq!(f.builds(), 1, "the same worker: the source stayed warm");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_drains_the_worker_and_a_resume_runs_a_new_one() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        until(&mut n.status, "stopped", is(Actual::Stopped)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(f.ids("a").is_empty());
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(
            lease.doc.is_held_by(&holder("n1")),
            "a stopped pipeline keeps its lease"
        );
        docs.set_desired_state(DesiredState::Running).await.unwrap();
        eventually("the row lands", || f.ids("a") == [1]).await;
        assert_eq!(f.builds(), 2);
    }

    /// Waits (on the test clock) until `status.json` satisfies `cond`.
    async fn status_doc_until(
        docs: &PipelineDocs,
        what: &str,
        cond: impl Fn(&StatusDoc) -> bool,
    ) -> data_avalanche_state::Versioned<StatusDoc> {
        for _ in 0..1_200 {
            if let Some(v) = docs.status().await.unwrap()
                && cond(&v.doc)
            {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("timed out waiting until {what}: {:?}", docs.status().await);
    }

    fn asked(id: &str) -> data_avalanche_state::Request {
        data_avalanche_state::Request {
            id: id.into(),
            at: jiff::Timestamp::now(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_owner_writes_its_status_when_it_changes() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        let running =
            status_doc_until(&docs, "running", |d| d.actual == ActualState::Running).await;
        assert_eq!(running.doc.holder_node_id, "n1");
        assert_eq!(running.doc.owner_epoch, 1);
        assert_eq!((running.doc.error, running.doc.code), (None, None));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(
            docs.status().await.unwrap().unwrap().version,
            running.version,
            "an unchanged status isn't written again"
        );
        docs.set_desired_state(DesiredState::Paused).await.unwrap();
        status_doc_until(&docs, "paused", |d| d.actual == ActualState::Paused).await;
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        status_doc_until(&docs, "stopped", |d| d.actual == ActualState::Stopped).await;
    }

    /// DA-OPS-17: a start that retries a sink call is `starting` in `status.json`, its
    /// `degraded` the call's last error, which every node's API answers; once the call goes
    /// through, `running` with nothing degraded.
    #[tokio::test(start_paused = true)]
    async fn a_start_that_retries_writes_why_into_its_status() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.sink
            .fail(SinkOp::EnsureTable, None, 3_000, || SinkError::Transient {
                reason: "Topic authorization failed (test)".into(),
            });
        let mut n = node("n1", &store, &docs, &f);
        let starting = status_doc_until(&docs, "starting, degraded", |d| {
            d.actual == ActualState::Starting && d.degraded.is_some()
        })
        .await;
        assert_eq!(
            starting.doc.degraded.as_deref(),
            Some("transient sink failure: Topic authorization failed (test)")
        );
        until(&mut n.status, "running", is(Actual::Running)).await;
        let running =
            status_doc_until(&docs, "running", |d| d.actual == ActualState::Running).await;
        assert_eq!(running.doc.degraded, None);
    }

    fn changed() -> SourceError {
        SourceError::SourceChanged(
            "BINLOG_SOURCE_CHANGED: binlog position f:4 was recorded on server 1, and the stream reaches server 2; binlog_purge_action is re_snapshot, so the pipeline starts again to recover from this server's position".into(),
        )
    }

    /// DA-SRC-34: a host that alternates between servers finds another one at every run, and
    /// each run resets every table's marker while nothing streams. The third run in a row
    /// without a durable checkpoint halts with the change's code, naming the alternation.
    #[tokio::test(start_paused = true)]
    async fn runs_that_keep_finding_another_server_halt() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        for _ in 0..SOURCE_CHANGES_IN_A_ROW {
            f.source.fail(Method::OpenStream, changed());
        }
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "error", |s| {
            matches!(&s.actual, Some(Actual::Error { .. }))
        })
        .await;
        let Some(Actual::Error { error, code }) = n.status.borrow().actual.clone() else {
            unreachable!()
        };
        assert_eq!(code.as_deref(), Some("BINLOG_SOURCE_CHANGED"));
        assert!(
            error.starts_with("BINLOG_SOURCE_CHANGED: 3 runs in a row found another source server")
                && error.contains("Point the pipeline at one server")
                && error.contains("The last: binlog position f:4 was recorded on server 1"),
            "{error}"
        );
        assert_eq!(f.builds(), 3);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(f.builds(), 3, "no rerun in ERROR");
    }

    /// A run that makes a checkpoint durable starts the count again: a failover now and then
    /// isn't an alternation.
    #[tokio::test(start_paused = true)]
    async fn a_durable_checkpoint_starts_the_count_of_server_changes_again() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.fail(Method::OpenStream, changed());
        f.source.fail(Method::OpenStream, changed());
        let mut n = node("n1", &store, &docs, &f);
        eventually("a third worker", || f.builds() == 3).await;
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the row lands", || f.ids("a") == [1]).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        f.source.fail(Method::Next, changed());
        f.source.fail(Method::OpenStream, changed());
        eventually("a fifth worker", || f.builds() == 5).await;
        until(&mut n.status, "running again", is(Actual::Running)).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(n.status.borrow().actual, Some(Actual::Running));
        assert_eq!(f.builds(), 5);
    }

    /// DA-SRC-38: server changes far apart are failovers, not an alternation. A change more than
    /// `SOURCE_CHANGE_WINDOW` after the one counted before starts the count again, though no run
    /// in between made a checkpoint durable (an idle source).
    #[tokio::test(start_paused = true)]
    async fn server_changes_far_apart_dont_halt() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.fail(Method::OpenStream, changed());
        f.source.fail(Method::OpenStream, changed());
        let mut n = node("n1", &store, &docs, &f);
        eventually("a third worker", || f.builds() == 3).await;
        until(&mut n.status, "running", is(Actual::Running)).await;
        tokio::time::sleep(SOURCE_CHANGE_WINDOW + Duration::from_secs(60)).await;
        f.source.fail(Method::Next, changed());
        eventually("a fourth worker", || f.builds() == 4).await;
        until(&mut n.status, "running again", is(Actual::Running)).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(n.status.borrow().actual, Some(Actual::Running));
        assert_eq!(f.builds(), 4);
    }

    /// DA-SRC-38: an alternation whose changes name no code (a message without one) halts with
    /// none, and says so; the PostgreSQL source prefixes every change it reports, a promoted
    /// server's reconnect included (`reconnect_check`), so its alternation halts with the code.
    #[test]
    fn an_alternation_halts_with_the_code_its_change_names() {
        let f = alternating(
            "WAL_SOURCE_CHANGED: the checkpoint 0/20 was read on PostgreSQL system 7 on timeline 1",
            3,
        );
        assert_eq!(f.code.as_deref(), Some("WAL_SOURCE_CHANGED"));
        assert!(
            f.error.starts_with("WAL_SOURCE_CHANGED: 3 runs in a row")
                && f.error.ends_with(
                    "The last: the checkpoint 0/20 was read on PostgreSQL system 7 on timeline 1"
                ),
            "{}",
            f.error
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_restart_asked_runs_a_new_worker_under_the_same_lease() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        docs.request(Action::Restart, asked("r1")).await.unwrap();
        eventually("a second worker", || f.builds() == 2).await;
        until(&mut n.status, "running again", is(Actual::Running)).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(1));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(f.builds(), 2, "one request, one restart");
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the row lands", || f.ids("a") == [1]).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_restart_asked_runs_a_pipeline_in_error_again() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.fail(
            Method::Preflight,
            SourceError::Permanent("no privilege".into()),
        );
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "error", |s| {
            matches!(&s.actual, Some(Actual::Error { .. }))
        })
        .await;
        let error = status_doc_until(&docs, "error", |d| d.actual == ActualState::Error).await;
        assert!(
            error.doc.error.as_deref().unwrap().contains("no privilege"),
            "{:?}",
            error.doc
        );
        docs.request(Action::Restart, asked("r1")).await.unwrap();
        until(&mut n.status, "running", is(Actual::Running)).await;
        assert_eq!(f.builds(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_asked_flushes_at_once() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut p = pipeline();
        p.sink.flush.seconds = Some(3_600);
        let deps = deps("n1", &store, &f);
        let (controller, mut status) = PipelineController::new(p, docs.clone(), &deps);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(controller.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(f.ids("a").is_empty(), "not flushed before the hour");
        docs.request(Action::Flush, asked("f1")).await.unwrap();
        eventually("the row lands", || f.ids("a") == [1]).await;
        assert_eq!(f.builds(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn requests_from_before_the_term_are_not_taken() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        docs.request(Action::Restart, asked("r1")).await.unwrap();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(f.builds(), 1);
    }

    /// Waits (on the test clock) until job `id` satisfies `cond`.
    async fn job_until(
        docs: &PipelineDocs,
        id: &str,
        what: &str,
        cond: impl Fn(&SnapshotJobDoc) -> bool,
    ) -> SnapshotJobDoc {
        for _ in 0..1_200 {
            if let Some(v) = docs.snapshot_job(id).await.unwrap()
                && cond(&v.doc)
            {
                return v.doc;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "timed out waiting until {what}: {:?}",
            docs.snapshot_job(id).await
        );
    }

    /// The pipeline's documents; the second read of the job, the first poll's (the term's
    /// listing reads it first), ends the lease before it answers: renewals fail from then on,
    /// and the read lasts past the safety deadline.
    #[derive(Debug)]
    struct LapsingAtJob {
        inner: Arc<ScriptedStore>,
        leases: Arc<ScriptedStore>,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl VersionedStore for LapsingAtJob {
        async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
            let read = self.inner.get(key).await;
            if key == job_key("j1") && self.reads.fetch_add(1, Ordering::SeqCst) == 1 {
                self.leases.fail_always(Some(Fault {
                    kind: Kind::Transient,
                    lands: false,
                }));
                tokio::time::sleep(timing().duration).await;
            }
            read
        }
        async fn create(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
            self.inner.create(key, body).await
        }
        async fn update(
            &self,
            key: &str,
            expected: &ObjectVersion,
            body: Bytes,
        ) -> Result<ObjectVersion, StoreError> {
            self.inner.update(key, expected, body).await
        }
        async fn put(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
            self.inner.put(key, body).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }
    }

    /// DA-CLUS-16: the poll of a node whose lease lapses between its read of a job and its write
    /// leaves the job as it was.
    #[tokio::test(start_paused = true)]
    async fn a_job_poll_writes_nothing_once_the_lease_lapsed() {
        let store = ScriptedStore::new();
        let state = ScriptedStore::new();
        let plain = pipeline_docs_on(&state);
        // Stopped: no worker runs, so only the controller reads the job.
        plain.open("p", "delta").await.unwrap();
        plain
            .set_desired_state(DesiredState::Stopped)
            .await
            .unwrap();
        // A job the poll would end: its table is copied.
        let mut job = SnapshotJobDoc::new(
            "j1".into(),
            vec![t("a")],
            "ops".into(),
            jiff::Timestamp::now(),
        );
        job.status = JobStatus::Running;
        job.tables[0].status = JobTableStatus::Running;
        plain.create_snapshot_job(&job).await.unwrap();
        plain
            .save_table_snapshot(&TableSnapshotDoc {
                table: t("a"),
                status: SnapshotStatus::Completed,
                start_position: None,
                cursor: None,
                row_count: Some(3),
                completed_at: None,
                run: None,
            })
            .await
            .unwrap();
        let lapsing = Arc::new(LapsingAtJob {
            inner: Arc::clone(&state),
            leases: Arc::clone(&store),
            reads: AtomicUsize::new(0),
        });
        let docs = PipelineDocs::new(DocStore::new(
            Arc::clone(&lapsing) as Arc<dyn VersionedStore>
        ));
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "the lease lost", |s| {
            matches!(&s.actual, Some(Actual::Standby { .. }))
        })
        .await;
        assert!(lapsing.reads.load(Ordering::SeqCst) > 1, "the poll read it");
        assert_eq!(f.builds(), 0);
        let now = plain.snapshot_job("j1").await.unwrap().unwrap().doc;
        assert_eq!(now, job);
    }

    #[test]
    fn a_job_is_recorded_only_once_it_ended() {
        let mut job = SnapshotJobDoc::new(
            "orders~0192f0c47d5e7d5e8f0a1b2c3d4e5f60".into(),
            vec![t("a"), t("b")],
            "ops".into(),
            jiff::Timestamp::now(),
        );
        for status in [JobStatus::Queued, JobStatus::Running] {
            job.status = status;
            assert_eq!(job_event("orders", &job), None, "{status:?}");
        }
        job.status = JobStatus::Completed;
        assert_eq!(
            job_event("orders", &job),
            Some((
                "job.completed",
                EventSeverity::Info,
                "snapshot job 3d4e5f60 of orders completed: 2 tables copied".into()
            ))
        );
        job.status = JobStatus::Failed;
        job.error = Some("public.b failed".into());
        assert_eq!(
            job_event("orders", &job),
            Some((
                "job.failed",
                EventSeverity::Error,
                "snapshot job 3d4e5f60 of orders failed: public.b failed".into()
            ))
        );
        job.status = JobStatus::Cancelled;
        job.tables[0].status = JobTableStatus::Completed;
        job.tables[1].status = JobTableStatus::Cancelled;
        job.cancel = Some(JobCancel {
            by: "Oleksii".into(),
            role: "operator".into(),
            at: jiff::Timestamp::now(),
            note: None,
        });
        assert_eq!(
            job_event("orders", &job),
            Some((
                "job.cancelled",
                EventSeverity::Warning,
                "snapshot job 3d4e5f60 of orders cancelled by Oleksii (operator): 1 of 2 tables copied"
                    .into()
            ))
        );
    }

    async fn ask_job(docs: &PipelineDocs, id: &str, tables: &[&str]) {
        let doc = SnapshotJobDoc::new(
            id.into(),
            tables.iter().map(|n| t(n)).collect(),
            "ops".into(),
            jiff::Timestamp::now(),
        );
        docs.create_snapshot_job(&doc).await.unwrap();
    }

    /// A job asked through the API: its document, then a restart under the job's id. The owner
    /// restarts the worker, whose start takes the job's tables, and follows each to its end:
    /// the job completes with the rows each table read.
    #[tokio::test(start_paused = true)]
    async fn a_job_asked_runs_to_its_end() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a", "b"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.load(&t("a"), (1..=3).map(row).collect());
        ask_job(&docs, "p~1", &["a"]).await;
        docs.request(Action::Restart, asked("p~1")).await.unwrap();
        let done = job_until(&docs, "p~1", "the job ends", SnapshotJobDoc::is_finished).await;
        assert_eq!(done.status, JobStatus::Completed);
        assert_eq!(done.tables[0].status, JobTableStatus::Completed);
        assert_eq!(done.tables[0].rows_done, 3);
        assert!(done.finished_at.is_some());
        assert_eq!(f.ids("a"), [1, 2, 3]);
        assert_eq!(f.builds(), 2, "the job's restart");
        let completed =
            format!(r#"data_avalanche_snapshot_jobs_total{{{P},outcome="completed"}} 1"#);
        eventually("the job counted", || line(&n.metrics.encode(), &completed)).await;
    }

    /// The owner records its lease, its tables' halts and its jobs' ends, each about its object
    /// (Admin_Console §6); then its error and its recovery.
    #[tokio::test(start_paused = true)]
    async fn the_owner_records_its_lease_halts_jobs_and_errors() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a", "b"]);
        let (mut n, events) = recorded_node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.fail(
            Method::ReadChunk,
            SourceError::TableHalt {
                table: t("a"),
                reason: data_avalanche_core::HaltReason::TableDropped,
            },
        );
        ask_job(&docs, "p~1", &["a"]).await;
        docs.request(Action::Restart, asked("p~1")).await.unwrap();
        let has =
            |seen: &[(String, Option<String>)], kind: &str| seen.iter().any(|(k, _)| k == kind);
        events_until(&events, "the halt", |s| has(s, "table.halted")).await;
        // The halt is recorded with the next flush: the job then fails.
        f.source.commit(FakeTxn::new().insert(&t("b"), row(1)));
        let seen = events_until(&events, "the job's end", |s| has(s, "job.failed")).await;
        assert_eq!(seen[0], ("lease.acquired".to_owned(), None));
        assert!(
            seen.contains(&("table.halted".to_owned(), Some("public.a".to_owned()))),
            "{seen:?}"
        );
        assert!(
            seen.contains(&("job.failed".to_owned(), Some("p~1".to_owned()))),
            "{seen:?}"
        );

        f.source.fail(
            Method::Preflight,
            SourceError::Permanent("no privilege".into()),
        );
        docs.request(Action::Restart, asked("r2")).await.unwrap();
        events_until(&events, "the error", |s| has(s, "pipeline.error")).await;
        docs.request(Action::Restart, asked("r3")).await.unwrap();
        let seen = events_until(&events, "the recovery", |s| has(s, "pipeline.running")).await;
        let halted = seen.iter().filter(|(k, _)| k == "table.halted").count();
        assert_eq!(
            halted, 1,
            "a halt carried into the next worker isn't news: {seen:?}"
        );
    }

    /// Data-Flow Phase 0 step 2 §: the gap a start warns of (`never` after a lost position) is
    /// in the timeline, about its table.
    #[tokio::test(start_paused = true)]
    async fn the_owner_records_a_starts_gap() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let never = data_avalanche_config::load_str(
            &config_text(&["p"]).replace("mode: initial", "mode: never"),
            &std::collections::BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .expect("the config")
        .config
        .pipelines
        .remove("p")
        .expect("pipeline p");
        let (mut n, events) = recorded_node_of("n1", &store, &docs, &f, never);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.lose_slot();
        let has =
            |seen: &[(String, Option<String>)], kind: &str| seen.iter().any(|(k, _)| k == kind);
        let seen = events_until(&events, "the gap", |s| has(s, "table.gap")).await;
        assert!(
            seen.contains(&("table.gap".to_owned(), Some("public.a".to_owned()))),
            "{seen:?}"
        );
    }

    /// A job's table that halts while its snapshot runs fails, with the halt's code, once the
    /// halt is recorded (with the next flush, here a change of another table's), and the job
    /// ends failed.
    #[tokio::test(start_paused = true)]
    async fn a_job_table_that_halts_fails_the_job() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a", "b"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.fail(
            Method::ReadChunk,
            SourceError::TableHalt {
                table: t("a"),
                reason: data_avalanche_core::HaltReason::TableDropped,
            },
        );
        ask_job(&docs, "p~1", &["a"]).await;
        docs.request(Action::Restart, asked("p~1")).await.unwrap();
        eventually("a second worker", || f.builds() == 2).await;
        until(&mut n.status, "a halted", |s| {
            s.worker
                .as_ref()
                .is_some_and(|w| w.halted.contains_key(&t("a")))
        })
        .await;
        f.source.commit(FakeTxn::new().insert(&t("b"), row(1)));
        let done = job_until(&docs, "p~1", "the job ends", SnapshotJobDoc::is_finished).await;
        assert_eq!(done.status, JobStatus::Failed);
        let error = done.tables[0].error.clone().unwrap();
        assert!(error.starts_with("TABLE_DROPPED: "), "{error}");
        assert_eq!(
            done.error.as_deref(),
            Some(format!("1 of 1 tables failed: public.a ({error})").as_str())
        );
        let failed = format!(r#"data_avalanche_snapshot_jobs_total{{{P},outcome="failed"}} 1"#);
        eventually("the job counted", || line(&n.metrics.encode(), &failed)).await;
    }

    /// A job left by an earlier owner is followed by the next: its term's first worker takes
    /// the queued tables, and the owner sees them to their end without a request.
    #[tokio::test(start_paused = true)]
    async fn a_new_owner_follows_the_jobs_it_finds() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.load(&t("a"), (1..=2).map(row).collect());
        ask_job(&docs, "p~1", &["a"]).await;
        let _n = node("n1", &store, &docs, &f);
        let done = job_until(&docs, "p~1", "the job ends", SnapshotJobDoc::is_finished).await;
        assert_eq!(done.status, JobStatus::Completed);
        assert_eq!(f.ids("a"), [1, 2]);
        assert_eq!(f.builds(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_paused_pipeline_starts_paused_after_a_restart() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        docs.set_desired_state(DesiredState::Paused).await.unwrap();
        until(&mut n.status, "paused", is(Actual::Paused)).await;
        drop(n.target);
        n.task.await.unwrap();
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(lease.doc.released, "a shutdown releases the lease");

        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "paused", is(Actual::Paused)).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(2));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(f.ids("a").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_node_waits_then_takes_over_when_the_first_dies() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut a = node("n1", &store, &docs, &f);
        until(&mut a.status, "running", is(Actual::Running)).await;
        let mut b = node("n2", &store, &docs, &f);
        until(
            &mut b.status,
            "standby",
            is(Actual::Standby {
                holder: Some("n1".into()),
            }),
        )
        .await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(f.builds(), 1, "a live holder keeps it");
        a.task.abort();
        until(&mut b.status, "running on n2", is(Actual::Running)).await;
        assert_eq!(b.status.borrow().owner_epoch, Some(2));
        f.source.commit(FakeTxn::new().insert(&t("a"), row(7)));
        eventually("the row lands", || f.ids("a") == [7]).await;
    }

    /// A pipeline-scope halt's code rides the `ERROR` state (Q-M7b-4).
    #[tokio::test(start_paused = true)]
    async fn a_pipeline_halt_publishes_its_code() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.fail(
            Method::Prepare,
            SourceError::Permanent(
                "BINLOG_SOURCE_CHANGED: binlog position f:4 was recorded on another server".into(),
            ),
        );
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "error", |s| {
            matches!(
                &s.actual,
                Some(Actual::Error { code: Some(c), .. }) if c == "BINLOG_SOURCE_CHANGED"
            )
        })
        .await;
        assert!(line(
            &n.metrics.encode(),
            &format!(r#"data_avalanche_pipeline_status{{{P},status="error"}} 1"#)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanent_worker_error_holds_until_a_stop_and_a_resume() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.fail(
            Method::Preflight,
            SourceError::Permanent("no privilege".into()),
        );
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "error", |s| {
            matches!(&s.actual, Some(Actual::Error { error, .. }) if error.contains("no privilege"))
        })
        .await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(f.builds(), 1, "not rerun");
        assert!(line(
            &n.metrics.encode(),
            &format!(r#"data_avalanche_pipeline_status{{{P},status="error"}} 1"#)
        ));
        docs.open("p", "delta").await.unwrap();
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        until(&mut n.status, "stopped", is(Actual::Stopped)).await;
        docs.set_desired_state(DesiredState::Running).await.unwrap();
        until(&mut n.status, "running", is(Actual::Running)).await;
        assert_eq!(f.builds(), 2);
    }

    /// The stale reader is ended at most once a lease term (DA-SRC-28): a worker that gave up on
    /// a busy slot is rerun under the same lease, and the rerun waits the slot out too, though
    /// it is a new worker.
    #[tokio::test(start_paused = true)]
    async fn a_stale_reader_is_ended_once_a_lease_term() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let busy = |f: &TestFactory| {
            for _ in 0..10_000 {
                f.source
                    .fail(Method::OpenStream, SourceError::Contended("active".into()));
            }
            f.source
                .fail(Method::Next, SourceError::Transient("reset".into()));
        };
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        // A reconnect meets the busy slot: its reader is ended, and the worker streams on.
        busy(&f);
        eventually("the reader is ended", || f.source.readers_ended() == 1).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the row lands", || f.ids("a") == [1]).await;
        assert_eq!(f.builds(), 1);
        // The slot is busy again: the worker gives up after `contended_window` (200 ms), and is
        // rerun after the restart backoff (100 ms first); the rerun meets the busy slot.
        busy(&f);
        until(
            &mut n.status,
            "retrying",
            |s| matches!(&s.actual, Some(Actual::Retrying { error }) if error.contains("active")),
        )
        .await;
        eventually("the rerun meets the busy slot and gives up", || {
            f.source.readers_ended() > 1 || f.builds() >= 3
        })
        .await;
        assert_eq!(f.source.readers_ended(), 1, "not ended again in the term");
        assert_eq!(n.status.borrow().owner_epoch, Some(1), "the same term");
    }

    /// The state store fails Phase 0's first write: the worker ends, and runs again.
    #[tokio::test(start_paused = true)]
    async fn a_transient_worker_error_reruns_it_after_a_backoff() {
        let store = ScriptedStore::new();
        let state = ScriptedStore::new();
        let docs = pipeline_docs_on(&state);
        state.fail_next(Fault {
            kind: Kind::Transient,
            lands: false,
        });
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(
            &mut n.status,
            "retrying",
            |s| matches!(&s.actual, Some(Actual::Retrying { error }) if error.contains("injected")),
        )
        .await;
        until(&mut n.status, "running", is(Actual::Running)).await;
        assert_eq!(f.builds(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_lease_stops_the_worker_and_the_lease_is_claimed_again() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        store.fail_always(Some(Fault {
            kind: Kind::Transient,
            lands: false,
        }));
        until(&mut n.status, "standby", |s| {
            matches!(s.actual, Some(Actual::Standby { .. }))
        })
        .await;
        let lost = format!(r#"data_avalanche_lease_renew_failures_total{{{P},class="lost"}} 1"#);
        let text = n.metrics.encode();
        assert!(line(&text, &lost), "the loss outlives the standby\n{text}");
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            f.ids("a").is_empty(),
            "nothing is committed without the lease"
        );
        store.fail_always(None);
        until(&mut n.status, "running again", is(Actual::Running)).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(2));
        eventually("the row lands", || f.ids("a") == [1]).await;
        let text = n.metrics.encode();
        assert!(line(&text, &lost), "the next term counts on\n{text}");
    }

    /// A stop drains: what the worker read is committed before it ends, though the commit
    /// waits a while.
    #[tokio::test(start_paused = true)]
    async fn a_stop_drains_what_the_worker_read() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut d = deps("n1", &store, &f);
        d.settings.drain_timeout = Duration::from_secs(60);
        let (c, mut status) = PipelineController::new(pipeline(), docs.clone(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        f.sink.hold_commits();
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the commit waits", || f.sink.waiting_commits() == 1).await;
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        // Past the next poll: the drain has begun, and waits for the commit.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(f.ids("a").is_empty());
        f.sink.release_commits();
        until(&mut status, "stopped", is(Actual::Stopped)).await;
        assert_eq!(f.ids("a"), [1], "drained before it stopped");
    }

    /// A drain cut off at `drain_timeout` ends the worker and its writer, and leaves the lease to
    /// expire (Clustering §8.3): nothing the worker read lands afterwards, and nobody can take
    /// the lease before its holder's deadline.
    #[tokio::test(start_paused = true)]
    async fn a_cut_off_drain_ends_the_writer_and_leaves_the_lease_to_expire() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.sink
            .fail(SinkOp::Commit, None, 1500, || SinkError::Transient {
                reason: "down".into(),
            });
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        tokio::time::sleep(Duration::from_millis(500)).await;
        n.target.send_replace(Target::DontOwn);
        until(
            &mut n.status,
            "standby",
            is(Actual::Standby { holder: None }),
        )
        .await;
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(lease.doc.is_held_by(&holder("n1")), "not released");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(
            f.ids("a").is_empty(),
            "the cut-off writer committed nothing"
        );
    }

    /// A worker that ends for the lease (a newer epoch wrote a table) goes back to claiming. The
    /// lease still names this node, at epoch 1, while the table was written at 5 (a moved or
    /// restored `globals.state`, DA-CLUS-14): the next term jumps to 6 at once, not one epoch
    /// per worker run.
    #[tokio::test(start_paused = true)]
    async fn a_worker_fenced_goes_back_to_the_lease_above_the_tables_epoch() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the first row lands", || f.ids("a") == [1]).await;
        f.sink.take_over(&t("a"), 5);
        f.source.commit(FakeTxn::new().insert(&t("a"), row(2)));
        until(&mut n.status, "running under epoch 6", |s| {
            s.actual == Some(Actual::Running) && s.owner_epoch == Some(6)
        })
        .await;
        eventually("the second row lands", || f.ids("a") == [1, 2]).await;
        assert_eq!(f.builds(), 2, "one worker run per fence");
    }

    /// The table moves past the jumped epoch again: another lease store writes to the lake.
    /// The pipeline goes to `ERROR` and keeps its lease, rather than climbing.
    #[tokio::test(start_paused = true)]
    async fn a_second_fence_past_a_jumped_epoch_is_an_error() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the first row lands", || f.ids("a") == [1]).await;
        f.sink.take_over(&t("a"), 5);
        f.source.commit(FakeTxn::new().insert(&t("a"), row(2)));
        until(&mut n.status, "running under epoch 6", |s| {
            s.owner_epoch == Some(6)
        })
        .await;
        eventually("the second row lands", || f.ids("a") == [1, 2]).await;
        f.sink.take_over(&t("a"), 9);
        f.source.commit(FakeTxn::new().insert(&t("a"), row(3)));
        until(&mut n.status, "ERROR", |s| {
            matches!(s.actual, Some(Actual::Error { .. }))
        })
        .await;
        let Some(Actual::Error { error, code }) = n.status.borrow().actual.clone() else {
            unreachable!()
        };
        assert!(error.contains("another lease store"), "{error}");
        assert_eq!(code, None);
        assert_eq!(n.status.borrow().owner_epoch, Some(6), "the lease is kept");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(f.builds(), 2, "no climb");
        assert_eq!(f.ids("a"), [1, 2]);
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert_eq!((lease.doc.owner_epoch, lease.doc.released), (6, false));
    }

    /// The ERROR's remedy: a stop and a resume. The stop spends the jump, so the resume's fence
    /// (the table at 9, the lease at 6) climbs once more, to 10.
    #[tokio::test(start_paused = true)]
    async fn a_stop_and_resume_after_the_error_jumps_once_more() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the first row lands", || f.ids("a") == [1]).await;
        f.sink.take_over(&t("a"), 5);
        f.source.commit(FakeTxn::new().insert(&t("a"), row(2)));
        until(&mut n.status, "running under epoch 6", |s| {
            s.owner_epoch == Some(6)
        })
        .await;
        eventually("the second row lands", || f.ids("a") == [1, 2]).await;
        f.sink.take_over(&t("a"), 9);
        f.source.commit(FakeTxn::new().insert(&t("a"), row(3)));
        until(&mut n.status, "ERROR", |s| {
            matches!(s.actual, Some(Actual::Error { .. }))
        })
        .await;
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        until(&mut n.status, "stopped", is(Actual::Stopped)).await;
        docs.set_desired_state(DesiredState::Running).await.unwrap();
        until(&mut n.status, "running under epoch 10", |s| {
            s.actual == Some(Actual::Running) && s.owner_epoch == Some(10)
        })
        .await;
        eventually("the third row lands", || f.ids("a") == [1, 2, 3]).await;
        assert_eq!(
            f.builds(),
            4,
            "one run per epoch, and the resume's fenced one"
        );
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert_eq!((lease.doc.owner_epoch, lease.doc.released), (10, false));
    }

    /// A worker that failed transiently, then a start that fails for good: `ERROR` holds, and
    /// the controller waits idle (its retry's time is past, but nothing may start).
    #[tokio::test(start_paused = true)]
    async fn an_error_after_a_retry_idles() {
        #[derive(Debug)]
        struct SecondFails(TestFactory);
        impl WorkerFactory for SecondFails {
            fn build(&self, p: &Pipeline) -> Result<Parts, String> {
                let parts = self.0.build(p)?;
                if self.0.builds() >= 2 {
                    return Err("boom".into());
                }
                Ok(parts)
            }
        }
        let store = ScriptedStore::new();
        let state = ScriptedStore::new();
        let docs = pipeline_docs_on(&state);
        state.fail_next(Fault {
            kind: Kind::Transient,
            lands: false,
        });
        let f = TestFactory::new(&["a"]);
        let mut d = deps("n1", &store, &f);
        d.factory = Arc::new(SecondFails(f.clone()));
        let (c, mut status) = PipelineController::new(pipeline(), docs, &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(
            &mut status,
            "error",
            |s| matches!(&s.actual, Some(Actual::Error { error, .. }) if error.contains("boom")),
        )
        .await;
        idles_through(Duration::from_secs(10)).await;
        assert_eq!(f.builds(), 2);
    }

    /// The desired state couldn't be read when the lease was taken: nothing starts until a read
    /// says what to run (here, nothing: the pipeline is stopped).
    #[tokio::test(start_paused = true)]
    async fn an_unread_desired_state_starts_nothing() {
        let store = ScriptedStore::new();
        let state = ScriptedStore::new();
        let docs = pipeline_docs_on(&state);
        docs.open("p", "delta").await.unwrap();
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        state.fail_reads(1);
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "stopped", is(Actual::Stopped)).await;
        assert_eq!(f.builds(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dont_own_target_drains_releases_and_drops_the_series() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        n.target.send_replace(Target::DontOwn);
        until(
            &mut n.status,
            "standby",
            is(Actual::Standby { holder: None }),
        )
        .await;
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(lease.doc.released);
        let text = n.metrics.encode();
        // The renew failures stay (counters of the node's whole run, from zero since the first
        // status); every other series of the pipeline goes.
        assert!(
            !text
                .lines()
                .any(|l| l.contains(P)
                    && !l.starts_with("data_avalanche_lease_renew_failures_total")),
            "{text}"
        );
        assert!(line(&text, "data_avalanche_owned_pipelines 0"), "{text}");
        n.target.send_replace(Target::Own);
        until(&mut n.status, "running", is(Actual::Running)).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(2));
    }

    /// A reload's reloadable change reaches the running worker in place (config §1.2): the same
    /// worker, the source told, and the series under the new name only.
    #[tokio::test(start_paused = true)]
    async fn a_reconfigure_reaches_the_running_worker() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        let mut renamed = pipeline();
        renamed.name = "renamed".into();
        n.updates
            .send(Update::Reconfigure(Box::new(renamed)))
            .unwrap();
        eventually("the source takes it", || f.source.reconfigures() == 1).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the row lands", || f.ids("a") == [1]).await;
        assert_eq!(f.builds(), 1, "the same worker");
        let text = n.metrics.encode();
        assert!(!text.contains(r#"pipeline="p""#), "{text}");
        assert!(
            text.contains(r#"data_avalanche_pipeline_status{pipeline="renamed","#),
            "{text}"
        );
    }

    /// DA-OPS-15: the node that runs a pipeline exports its lag target and, for a PostgreSQL slot,
    /// the WAL it may hold (`wal_share` of the server's `max_slot_wal_keep_size`), beside the lag
    /// and the WAL they bound; a reloaded threshold or target is the next one exported.
    #[tokio::test(start_paused = true)]
    async fn the_thresholds_are_exported_and_follow_a_reload() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let detail = |slot: bool| {
            SourceDetail::Postgres(data_avalanche_core::PgDetail {
                head: f.source.wal_end(),
                slot: slot.then(|| data_avalanche_core::SlotDetail {
                    name: "slot".into(),
                    active: true,
                    confirmed_flush: None,
                    restart_lsn: None,
                    wal_held_bytes: None,
                    wal_status: None,
                }),
                max_slot_wal_keep_size: Some(10 << 30),
                publication: None,
            })
        };
        f.source.set_detail(Some(detail(true)));
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        let target = |s: &str| format!("data_avalanche_lag_target_seconds{{{P}}} {s}");
        let wal = |b: u64| format!("data_avalanche_wal_lag_threshold_bytes{{{P}}} {b}");
        eventually("the defaults: 60 s, half of 10 GiB", || {
            let text = n.metrics.encode();
            line(&text, &target("60.0")) && line(&text, &wal(5 << 30))
        })
        .await;
        let attention = crate::test_support::config(&["p"])
            .globals
            .console
            .attention;
        n.updates
            .send(Update::Attention(Attention {
                wal_share: 0.8,
                ..attention
            }))
            .unwrap();
        let mut slower = pipeline();
        slower.lag_target = Duration::from_secs(90);
        n.updates
            .send(Update::Reconfigure(Box::new(slower)))
            .unwrap();
        eventually("the reloaded share and target", || {
            let text = n.metrics.encode();
            line(&text, &target("90.0")) && line(&text, &wal(8 << 30))
        })
        .await;
        let gone = || {
            !n.metrics
                .encode()
                .contains("data_avalanche_wal_lag_threshold_bytes{")
        };
        // The server has no slot by its name: nothing to bound, so no threshold.
        f.source.set_detail(Some(detail(false)));
        eventually("no slot, no threshold", gone).await;
        f.source.set_detail(Some(detail(true)));
        eventually("the slot is back", || !gone()).await;
        f.source.set_detail(None);
        eventually("no slot read, no threshold", gone).await;
    }

    /// A restart-only change discards the worker and runs a new one from the checkpoint, under
    /// the same lease.
    #[tokio::test(start_paused = true)]
    async fn a_restart_reruns_the_worker_under_the_same_lease() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        n.updates
            .send(Update::Restart(Box::new(pipeline()), docs.clone()))
            .unwrap();
        eventually("a new worker", || f.builds() == 2).await;
        until(&mut n.status, "running again", is(Actual::Running)).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(1), "the same lease");
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the row lands", || f.ids("a") == [1]).await;
    }

    /// A worker that retries through an outage reads no command: the controller sends its
    /// reloads and its stop all the same, and the worker stops at once (DA-CLUS-17).
    #[tokio::test(start_paused = true)]
    async fn a_worker_in_an_outage_holds_up_neither_reloads_nor_a_stop() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source
            .fail(Method::Preflight, SourceError::Transient("down".into()));
        let mut d = deps("n1", &store, &f);
        d.settings.tuning.source_backoff = Backoff {
            first: Duration::from_secs(36_000),
            max: Duration::from_secs(36_000),
        };
        let (c, mut status) = PipelineController::new(pipeline(), docs.clone(), &d);
        let updates = c.updater();
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "degraded", |s| {
            s.worker.as_ref().is_some_and(|w| w.degraded.is_some())
        })
        .await;
        for _ in 0..40 {
            updates
                .send(Update::Reconfigure(Box::new(pipeline())))
                .unwrap();
        }
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        let asked = Instant::now();
        until(&mut status, "stopped", is(Actual::Stopped)).await;
        let took = asked.elapsed();
        assert!(
            took <= timing().renewal_interval + Duration::from_secs(1),
            "{took:?}: a poll, not the drain timeout"
        );
    }

    /// A panic reruns the worker; the third in a row without a durable checkpoint puts the
    /// pipeline in `ERROR`, with the panic's message (DA-CLUS-18). One that streamed on doesn't
    /// count, and a reload's restart starts the count again.
    #[tokio::test(start_paused = true)]
    async fn panics_in_a_row_end_in_an_error() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        for id in 1..=4 {
            f.sink.fail(SinkOp::Commit, None, 1, || panic!("boom"));
            f.source.commit(FakeTxn::new().insert(&t("a"), row(id)));
            eventually("the row lands after a rerun", || f.ids("a").contains(&id)).await;
            until(&mut n.status, "running", is(Actual::Running)).await;
        }
        assert_eq!(f.builds(), 5);
        // The first of these follows a run that streamed on, so it doesn't count: the third
        // worker after it ends the pipeline.
        f.sink.fail(SinkOp::Commit, None, 4, || panic!("boom"));
        f.source.commit(FakeTxn::new().insert(&t("a"), row(5)));
        until(&mut n.status, "error", |s| {
            matches!(&s.actual, Some(Actual::Error { .. }))
        })
        .await;
        let Some(Actual::Error { error, code }) = n.status.borrow().actual.clone() else {
            unreachable!()
        };
        assert_eq!(
            (error.as_str(), code),
            ("the sink writer panicked: boom, 3 runs in a row", None)
        );
        assert_eq!(f.builds(), 8, "three runs after the one that streamed on");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(f.builds(), 8, "no rerun in ERROR");
        f.sink.fail(SinkOp::Commit, None, 2, || panic!("boom"));
        n.updates
            .send(Update::Restart(Box::new(pipeline()), docs.clone()))
            .unwrap();
        eventually("the row lands after the restart", || {
            f.ids("a").contains(&5)
        })
        .await;
    }

    /// A panic of the worker's own task counts like one of the writer's. A requested restart, and
    /// a pause and resume, start the count again.
    #[tokio::test(start_paused = true)]
    async fn a_panicked_worker_task_counts_until_the_desired_state_changes() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.sink.fail(SinkOp::TableState, None, 3, || panic!("boom"));
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "error", |s| {
            matches!(&s.actual, Some(Actual::Error { .. }))
        })
        .await;
        let Some(Actual::Error { error, .. }) = n.status.borrow().actual.clone() else {
            unreachable!()
        };
        assert_eq!(error, "the worker panicked: boom, 3 runs in a row");
        assert_eq!(f.builds(), 3);

        f.sink.fail(SinkOp::TableState, None, 2, || panic!("boom"));
        docs.request(Action::Restart, asked("r1")).await.unwrap();
        eventually("two panics, then a third worker", || f.builds() == 6).await;
        until(&mut n.status, "running", is(Actual::Running)).await;
        docs.set_desired_state(DesiredState::Paused).await.unwrap();
        until(&mut n.status, "paused", is(Actual::Paused)).await;
        docs.set_desired_state(DesiredState::Running).await.unwrap();
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.sink.fail(SinkOp::Commit, None, 1, || panic!("boom"));
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the row lands after a rerun", || f.ids("a") == [1]).await;
    }

    /// An `object_store` pipeline `p` over `f`'s sink, and `f` answering for one.
    fn change_files() -> (TestFactory, Pipeline) {
        let mut f = TestFactory::new(&["a"]);
        f.sink = f.sink.of_kind(SinkKind::ObjectStore);
        let mut p = pipeline();
        p.sink.kind = SinkType::ObjectStore;
        (f, p)
    }

    /// A worker of a change-file sink never shares its epoch with one that ran before it
    /// (DA-SINK-28): each restart raises the lease's, which goes on being renewed, and no lease
    /// event says the pipeline changed hands.
    #[tokio::test(start_paused = true)]
    async fn each_worker_of_a_change_file_sink_has_its_own_epoch() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let (f, p) = change_files();
        let (mut n, events) = recorded_node_of("n1", &store, &docs, &f, p.clone());
        until(&mut n.status, "running", is(Actual::Running)).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(1));
        for epoch in [2_u32, 3] {
            n.updates
                .send(Update::Restart(Box::new(p.clone()), docs.clone()))
                .unwrap();
            until(&mut n.status, "running under the next epoch", |s| {
                s.owner_epoch == Some(epoch.into()) && s.actual == Some(Actual::Running)
            })
            .await;
            let id = i64::from(epoch);
            f.source.commit(FakeTxn::new().insert(&t("a"), row(id)));
            eventually("the row lands", || f.ids("a").contains(&id)).await;
            assert_eq!(
                f.sink.marker(&t("a")).unwrap().owner_epoch,
                u64::from(epoch)
            );
        }
        tokio::time::sleep(timing().duration * 2).await;
        assert_eq!(n.status.borrow().owner_epoch, Some(3), "renewed on");
        assert_eq!(n.status.borrow().lease, Some(RenewState::Held));
        assert_eq!(f.builds(), 3);
        let seen = events_until(&events, "the lease acquired", |e| {
            e.iter().any(|(kind, _)| kind == "lease.acquired")
        })
        .await;
        let lease: Vec<&str> = seen
            .iter()
            .filter_map(|(kind, _)| kind.starts_with("lease.").then_some(kind.as_str()))
            .collect();
        assert_eq!(lease, ["lease.acquired"]);
    }

    /// The lease taken by another node while a restart raises its epoch: this node lets go, and
    /// no second worker runs.
    #[tokio::test(start_paused = true)]
    async fn a_restart_that_can_t_raise_the_epoch_gives_the_lease_up() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let (f, p) = change_files();
        let (mut n, events) = recorded_node_of("n1", &store, &docs, &f, p.clone());
        until(&mut n.status, "running", is(Actual::Running)).await;
        let ls = leases(&store);
        let seen = ls.observe("p").await.unwrap().unwrap();
        ls.take_over(
            &seen,
            &holder("n2"),
            timing().duration,
            jiff::Timestamp::now(),
        )
        .await
        .unwrap();
        n.updates
            .send(Update::Restart(Box::new(p), docs.clone()))
            .unwrap();
        until(&mut n.status, "standby", |s| {
            matches!(&s.actual, Some(Actual::Standby { .. }))
        })
        .await;
        assert_eq!(f.builds(), 1);
        // Told as a renewal that finds the same tells it: an alert watches the count.
        events_until(&events, "the lease lost", |e| {
            e.iter().any(|(kind, _)| kind == "lease.lost")
        })
        .await;
        let lost = format!(r#"data_avalanche_lease_renew_failures_total{{{P},class="lost"}} 1"#);
        let text = n.metrics.encode();
        assert!(line(&text, &lost), "{text}");
    }

    /// A raise that conflicts with this node's own renewal, one that landed and lost its answer:
    /// nothing was lost. The lease is claimed again and one worker runs.
    #[tokio::test(start_paused = true)]
    async fn a_raise_behind_its_own_landed_renewal_records_no_loss() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let (f, p) = change_files();
        let (mut n, events) = recorded_node_of("n1", &store, &docs, &f, p.clone());
        until(&mut n.status, "running", is(Actual::Running)).await;
        store.fail_next(Fault {
            kind: Kind::Transient,
            lands: true,
        });
        let transient =
            format!(r#"data_avalanche_lease_renew_failures_total{{{P},class="transient"}} 1"#);
        eventually("the renewal loses its answer", || {
            line(&n.metrics.encode(), &transient)
        })
        .await;
        n.updates
            .send(Update::Restart(Box::new(p), docs.clone()))
            .unwrap();
        until(&mut n.status, "running under the next epoch", |s| {
            s.owner_epoch == Some(2) && s.actual == Some(Actual::Running)
        })
        .await;
        assert_eq!(f.builds(), 2);
        // Claimed again, not raised: the conflict happened.
        let seen = events_until(&events, "the lease claimed again", |e| {
            e.iter()
                .filter(|(kind, _)| kind == "lease.acquired")
                .count()
                == 2
        })
        .await;
        assert!(
            seen.iter().all(|(kind, _)| kind != "lease.lost"),
            "{seen:?}"
        );
        let none = format!(r#"data_avalanche_lease_renew_failures_total{{{P},class="lost"}} 0"#);
        let text = n.metrics.encode();
        assert!(line(&text, &none), "{text}");
    }

    /// A raise whose write lands and loses its answer, or never answers: the lease is claimed
    /// again, and the one next worker runs under a later epoch still.
    #[tokio::test(start_paused = true)]
    async fn a_raise_with_no_answer_claims_the_lease_again() {
        for (fault, epoch) in [
            (
                Fault {
                    kind: Kind::Transient,
                    lands: true,
                },
                3,
            ),
            (
                Fault {
                    kind: Kind::Hang,
                    lands: false,
                },
                2,
            ),
        ] {
            let store = ScriptedStore::new();
            let docs = pipeline_docs();
            let (f, p) = change_files();
            let (mut n, _events) = recorded_node_of("n1", &store, &docs, &f, p.clone());
            until(&mut n.status, "running", is(Actual::Running)).await;
            store.fail_next(fault);
            n.updates
                .send(Update::Restart(Box::new(p), docs.clone()))
                .unwrap();
            until(&mut n.status, "running under a later epoch", |s| {
                s.owner_epoch == Some(epoch) && s.actual == Some(Actual::Running)
            })
            .await;
            assert_eq!(f.builds(), 2, "{fault:?}");
        }
    }

    /// A reload that moves the state documents: the restart writes its status at the new
    /// location even when it equals the last one written, and a request waiting there is not
    /// taken as new.
    #[tokio::test(start_paused = true)]
    async fn a_reload_restart_at_new_state_writes_its_status_there() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        // Faults for the first run and the reload's run, both failing the same way.
        for _ in 0..3 {
            f.source.fail(
                Method::Preflight,
                SourceError::Permanent("no privilege".into()),
            );
        }
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "error", |s| {
            matches!(&s.actual, Some(Actual::Error { .. }))
        })
        .await;
        status_doc_until(&docs, "error", |d| d.actual == ActualState::Error).await;
        let moved = pipeline_docs();
        moved.open("p", "delta").await.unwrap();
        moved.request(Action::Restart, asked("r9")).await.unwrap();
        n.updates
            .send(Update::Restart(Box::new(pipeline()), moved.clone()))
            .unwrap();
        eventually("a second worker", || f.builds() == 2).await;
        let there = status_doc_until(&moved, "error at the new location", |d| {
            d.actual == ActualState::Error
        })
        .await;
        assert_eq!(there.doc.owner_epoch, 1, "the same lease");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(
            f.builds(),
            2,
            "only the reload's restart; the waiting request is not taken"
        );
    }

    /// A restart runs a pipeline in `ERROR` again: the reloaded config may be the fix.
    #[tokio::test(start_paused = true)]
    async fn a_restart_runs_a_pipeline_in_error_again() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        f.source.fail(
            Method::Preflight,
            SourceError::Permanent("no privilege".into()),
        );
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "error", |s| {
            matches!(&s.actual, Some(Actual::Error { .. }))
        })
        .await;
        n.updates
            .send(Update::Restart(Box::new(pipeline()), docs.clone()))
            .unwrap();
        until(&mut n.status, "running", is(Actual::Running)).await;
        assert_eq!(f.builds(), 2);
    }

    /// A restart doesn't resume a paused pipeline: the new worker parks.
    #[tokio::test(start_paused = true)]
    async fn a_restart_keeps_a_paused_pipeline_paused() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        docs.set_desired_state(DesiredState::Paused).await.unwrap();
        until(&mut n.status, "paused", is(Actual::Paused)).await;
        n.updates
            .send(Update::Restart(Box::new(pipeline()), docs.clone()))
            .unwrap();
        eventually("a new worker", || f.builds() == 2).await;
        until(&mut n.status, "paused again", is(Actual::Paused)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(f.ids("a").is_empty(), "nothing is read while paused");
    }

    /// A removed pipeline's worker drains, its source cleans up, its lease is released and its
    /// series go; the controller ends.
    #[tokio::test(start_paused = true)]
    async fn a_removed_pipeline_drains_cleans_up_and_releases() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        removals(&store).record(&tombstone("p")).await.unwrap();
        n.updates.send(Update::Remove).unwrap();
        tokio::time::timeout(Duration::from_secs(60), &mut n.task)
            .await
            .expect("the controller ends")
            .unwrap();
        assert_eq!(f.ids("a"), [1], "drained");
        assert_eq!(f.source.teardowns(), 1);
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(lease.doc.released);
        assert_eq!(
            removals(&store).pending("p").await.unwrap(),
            None,
            "the removal is done (DA-OPS-9)"
        );
        let text = n.metrics.encode();
        assert!(!text.contains(P), "{text}");
        assert!(line(&text, "data_avalanche_owned_pipelines 0"), "{text}");
    }

    /// A pipeline removed where it is on standby ends there: the holder cleans up, not this
    /// node.
    #[tokio::test(start_paused = true)]
    async fn a_pipeline_removed_on_standby_just_ends() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut a = node("n1", &store, &docs, &f);
        until(&mut a.status, "running", is(Actual::Running)).await;
        let mut b = node("n2", &store, &docs, &f);
        until(&mut b.status, "standby", |s| {
            matches!(s.actual, Some(Actual::Standby { .. }))
        })
        .await;
        b.updates.send(Update::Remove).unwrap();
        tokio::time::timeout(Duration::from_secs(60), &mut b.task)
            .await
            .expect("the standby controller ends")
            .unwrap();
        assert_eq!(f.source.teardowns(), 0);
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(lease.doc.is_held_by(&holder("n1")), "n1 still holds it");
    }

    /// DA-OPS-10: a pipeline whose own id's removal is under way (removed, then added again)
    /// waits on standby, its lease unclaimed, until the removal is done, then claims within a
    /// renewal interval.
    #[tokio::test(start_paused = true)]
    async fn a_pipeline_waits_until_its_own_id_s_removal_is_done() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        removals(&store).record(&tombstone("p")).await.unwrap();
        let d = deps("n1", &store, &f);
        let (c, mut status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "standby", is(Actual::Standby { holder: None })).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(leases(&store).observe("p").await.unwrap().is_none());
        assert_eq!(f.builds(), 0);
        removals(&store)
            .done("p", jiff::Timestamp::now())
            .await
            .unwrap();
        let start = Instant::now();
        until(&mut status, "running", is(Actual::Running)).await;
        assert!(
            start.elapsed() <= Duration::from_secs(6),
            "{:?}",
            start.elapsed()
        );
    }

    /// A removal under way that doesn't resolve here can't be compared with the pipeline: it
    /// isn't waited for. Nor is one that shares nothing with it.
    #[tokio::test(start_paused = true)]
    async fn a_removal_that_doesnt_resolve_or_share_isnt_waited_for() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        removals(&store)
            .record(&tombstone("unresolvable"))
            .await
            .unwrap();
        removals(&store).record(&tombstone("x")).await.unwrap();
        let d = deps("n1", &store, &f);
        let (c, mut status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let start = Instant::now();
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
    }

    /// A tombstone whose generation is unread (a storage failure) is waited for, not taken as
    /// one that doesn't resolve: the first read fails, and the removal is still waited for at
    /// the next read, until it is done.
    #[tokio::test(start_paused = true)]
    async fn a_removal_whose_generation_is_unread_is_waited_for() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        removals(&store).record(&tombstone("old")).await.unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let mut d = deps("n1", &store, &f);
        d.removed.removed = Arc::new(move |_doc: data_avalanche_state::RemovalDoc| {
            let first = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            Box::pin(async move {
                if first {
                    return Err(ResolveError::Unread("injected".into()));
                }
                // The removed pipeline shares this one's slot: it is waited for.
                Ok((pipeline(), pipeline_docs()))
            })
        });
        let (c, mut status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "standby", is(Actual::Standby { holder: None })).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(
            calls.load(std::sync::atomic::Ordering::SeqCst) >= 2,
            "the tombstone is read again after the failed read"
        );
        assert!(leases(&store).observe("p").await.unwrap().is_none());
        assert_eq!(f.builds(), 0);
        removals(&store)
            .done("old", jiff::Timestamp::now())
            .await
            .unwrap();
        let start = Instant::now();
        until(&mut status, "running", is(Actual::Running)).await;
        assert!(
            start.elapsed() <= Duration::from_secs(6),
            "{:?}",
            start.elapsed()
        );
    }

    /// A tombstone list that fails is waited for too: the controller doesn't claim while it
    /// fails, and claims once it reads again.
    #[tokio::test(start_paused = true)]
    async fn an_unread_tombstone_list_is_waited_for() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        store.fail_lists(usize::MAX);
        let d = deps("n1", &store, &f);
        let (c, mut status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let _task = tokio::spawn(c.run(rx));
        until(&mut status, "standby", is(Actual::Standby { holder: None })).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(leases(&store).observe("p").await.unwrap().is_none());
        assert_eq!(f.builds(), 0);
        store.fail_lists(0);
        until(&mut status, "running", is(Actual::Running)).await;
    }

    /// A pipeline removed while it waits for a removal ends there, its lease never claimed.
    #[tokio::test(start_paused = true)]
    async fn a_follower_removed_while_it_waits_ends() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        removals(&store).record(&tombstone("p")).await.unwrap();
        let d = deps("n1", &store, &f);
        let (c, mut status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let updates = c.updater();
        let (_target, rx) = watch::channel(Target::Own);
        let mut task = tokio::spawn(c.run(rx));
        until(&mut status, "standby", is(Actual::Standby { holder: None })).await;
        updates.send(Update::Remove).unwrap();
        tokio::time::timeout(Duration::from_secs(1), &mut task)
            .await
            .expect("the controller ends")
            .unwrap();
        assert!(leases(&store).observe("p").await.unwrap().is_none());
        assert_eq!(f.builds(), 0);
    }

    /// A reloaded `drain_timeout` is the next drain's: a stop waits for the commit past the
    /// timeout the controller started with.
    #[tokio::test(start_paused = true)]
    async fn a_reloaded_drain_timeout_is_the_next_drains() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut n = node("n1", &store, &docs, &f);
        until(&mut n.status, "running", is(Actual::Running)).await;
        n.updates
            .send(Update::DrainTimeout(Duration::from_secs(60)))
            .unwrap();
        f.sink.hold_commits();
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the commit waits", || f.sink.waiting_commits() == 1).await;
        docs.set_desired_state(DesiredState::Stopped).await.unwrap();
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_ne!(
            n.status.borrow().actual,
            Some(Actual::Stopped),
            "past the 5 s it started with, the drain still waits"
        );
        f.sink.release_commits();
        until(&mut n.status, "stopped", is(Actual::Stopped)).await;
        assert_eq!(f.ids("a"), [1], "drained before it stopped");
    }

    /// DA-OPS-9: an orphan claims patiently, so it never takes a pipeline from this node's own
    /// live controller: the lease its holder keeps renewing is left alone, and the orphan ends
    /// once the tombstone is done (by that holder), without tearing anything down.
    #[tokio::test(start_paused = true)]
    async fn an_orphan_waits_for_this_nodes_own_live_holder() {
        let store = ScriptedStore::new();
        removals(&store).record(&tombstone("p")).await.unwrap();
        let f = TestFactory::new(&["a"]);
        let d = deps("n1", &store, &f);
        let lease = acquired(&leases(&store), "n1").await;
        let (_m, p) = metrics();
        let run = LeaseRun::start(
            leases(&store),
            lease,
            holder("n1"),
            timing(),
            Instant::now(),
            p,
        );
        let (c, _status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let orphan = tokio::spawn(c.remove_orphan());
        tokio::time::sleep(timing().duration * 3).await;
        let live = leases(&store).observe("p").await.unwrap().unwrap();
        assert_eq!(live.doc.owner_epoch, 1, "the live lease is not taken over");
        assert!(live.doc.is_held_by(&holder("n1")));
        assert!(!live.doc.released);
        assert_eq!(f.source.teardowns(), 0, "nothing is torn down under it");
        removals(&store)
            .done("p", jiff::Timestamp::now())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(60), orphan)
            .await
            .expect("the orphan ends once the removal is done")
            .unwrap();
        assert_eq!(f.source.teardowns(), 0, "the removal was its holder's");
        let _ = run.stop().await;
    }

    /// A removal whose drain is cut off leaves the source and the lease as they are: the cut-off
    /// worker may still hold the slot, and the lease expires instead of being released.
    #[tokio::test(start_paused = true)]
    async fn a_removal_with_its_drain_cut_off_leaves_the_source() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        let mut d = deps("n1", &store, &f);
        d.settings.drain_timeout = Duration::from_secs(1);
        let (c, mut status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let updates = c.updater();
        let (_target, rx) = watch::channel(Target::Own);
        let mut task = tokio::spawn(c.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        f.sink.hold_commits();
        f.source.commit(FakeTxn::new().insert(&t("a"), row(1)));
        eventually("the commit waits", || f.sink.waiting_commits() == 1).await;
        removals(&store).record(&tombstone("p")).await.unwrap();
        updates.send(Update::Remove).unwrap();
        tokio::time::timeout(Duration::from_secs(60), &mut task)
            .await
            .expect("the controller ends")
            .unwrap();
        assert_eq!(f.source.teardowns(), 0, "the source is left as it is");
        assert!(
            removals(&store).pending("p").await.unwrap().is_some(),
            "the tombstone stays, for the sweep once the lease expires"
        );
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(!lease.doc.released, "the lease expires, not released");
        assert!(lease.doc.is_held_by(&holder("n1")));
        f.sink.release_commits();
    }

    /// A removal's teardown checks the lease before every attempt: once it is lost the source is
    /// left as it is (its new holder runs it), and the lease isn't released by this node.
    #[tokio::test(start_paused = true)]
    async fn a_teardown_stops_once_the_lease_is_lost() {
        let store = ScriptedStore::new();
        let docs = pipeline_docs();
        let f = TestFactory::new(&["a"]);
        let mut d = deps("n1", &store, &f);
        d.settings.tuning.contended_window = Duration::from_secs(3_600);
        let (c, status) = PipelineController::new(pipeline(), docs.clone(), &d);
        let (_target, rx) = watch::channel(Target::Own);
        let updates = c.updater();
        let mut task = tokio::spawn(c.run(rx));
        let mut n = status;
        until(&mut n, "running", is(Actual::Running)).await;
        for _ in 0..1000 {
            f.source
                .fail(Method::Teardown, SourceError::Contended("slot busy".into()));
        }
        store.fail_always(Some(Fault {
            kind: Kind::Transient,
            lands: false,
        }));
        let start = Instant::now();
        updates.send(Update::Remove).unwrap();
        tokio::time::timeout(Duration::from_secs(3_000), &mut task)
            .await
            .expect("the controller ends")
            .unwrap();
        let tried = f.source.teardowns();
        assert!(tried >= 1, "it tried while the lease held");
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "it stopped with the lease, not with the contended window: {:?}",
            start.elapsed()
        );
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(f.source.teardowns(), tried, "no attempt after the loss");
        store.fail_always(None);
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(!lease.doc.released, "this node didn't release it");
    }

    /// An orphan of `p` on `store`, its current generation answering `current`, run to its end
    /// (no live holder: it claims at once).
    async fn orphan_with(
        store: &Arc<ScriptedStore>,
        f: &TestFactory,
        current: impl Fn(&str) -> Result<CurrentPipeline, ResolveError> + Send + Sync + 'static,
    ) {
        let mut d = deps("n1", store, f);
        d.removed = crate::test_support::removed_with(current);
        let (c, _status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        tokio::time::timeout(Duration::from_secs(120), c.remove_orphan())
            .await
            .expect("the orphan ends");
    }

    /// The current generation, 2, with `p` as `edit` leaves it.
    fn current_p(edit: impl Fn(&mut Pipeline)) -> CurrentPipeline {
        let mut p = pipeline();
        edit(&mut p);
        CurrentPipeline {
            generation: 2,
            hash: "blake3:02".into(),
            pipeline: Some(p),
        }
    }

    /// Config §12.3: a removal the current generation undoes (the id configured again on the
    /// same slot or publication) is marked done holding the lease, nothing torn down, and the
    /// lease is released.
    #[tokio::test(start_paused = true)]
    async fn an_orphan_marks_a_removal_the_current_generation_undoes_done_without_a_teardown() {
        for (what, edit) in [
            (
                "the same pipeline",
                (|_: &mut Pipeline| {}) as fn(&mut Pipeline),
            ),
            ("another slot, the same publication", |p| {
                p.source.postgres.as_mut().unwrap().slot = "other_slot".into();
            }),
            ("the same slot, another publication", |p| {
                p.source.postgres.as_mut().unwrap().publication = "other_pub".into();
            }),
        ] {
            let store = ScriptedStore::new();
            let f = TestFactory::new(&["a"]);
            removals(&store).record(&tombstone("p")).await.unwrap();
            orphan_with(&store, &f, move |_| Ok(current_p(edit))).await;
            assert_eq!(f.source.teardowns(), 0, "{what}: nothing torn down");
            assert_eq!(
                removals(&store).pending("p").await.unwrap(),
                None,
                "{what}: marked done"
            );
            let lease = leases(&store).observe("p").await.unwrap().unwrap();
            assert!(lease.doc.released, "{what}: {lease:?}");
        }
    }

    /// (c) A removal the current generation doesn't undo is torn down once, as ever: the id is
    /// gone, or configured on another slot and another publication, or on another server.
    #[tokio::test(start_paused = true)]
    async fn an_orphan_tears_down_a_removal_the_current_generation_doesnt_undo() {
        type Case = (&'static str, fn() -> CurrentPipeline);
        let cases: [Case; 3] = [
            ("the id is gone", crate::test_support::gone),
            ("another slot and publication", || {
                current_p(|p| {
                    let pg = p.source.postgres.as_mut().unwrap();
                    pg.slot = "other_slot".into();
                    pg.publication = "other_pub".into();
                })
            }),
            ("another server", || {
                current_p(|p| p.source.host = Some("10.0.0.9".into()))
            }),
        ];
        for (what, current) in cases {
            let store = ScriptedStore::new();
            let f = TestFactory::new(&["a"]);
            removals(&store).record(&tombstone("p")).await.unwrap();
            orphan_with(&store, &f, move |_| Ok(current())).await;
            assert_eq!(f.source.teardowns(), 1, "{what}: torn down once");
            assert_eq!(
                removals(&store).pending("p").await.unwrap(),
                None,
                "{what}: marked done"
            );
            let lease = leases(&store).observe("p").await.unwrap().unwrap();
            assert!(lease.doc.released, "{what}: {lease:?}");
        }
    }

    /// (d) A current generation that can't be read, or doesn't load here, tears nothing down:
    /// the lease is released and the tombstone stays for the next sweep.
    #[tokio::test(start_paused = true)]
    async fn an_orphan_tears_nothing_down_when_the_current_generation_is_unread_or_invalid() {
        for e in [
            ResolveError::Unread("injected".into()),
            ResolveError::Invalid("no such variable".into()),
        ] {
            let store = ScriptedStore::new();
            let f = TestFactory::new(&["a"]);
            removals(&store).record(&tombstone("p")).await.unwrap();
            orphan_with(&store, &f, move |_| Err(e.clone())).await;
            assert_eq!(f.source.teardowns(), 0, "nothing torn down");
            assert!(
                removals(&store).pending("p").await.unwrap().is_some(),
                "the tombstone stays"
            );
            let lease = leases(&store).observe("p").await.unwrap().unwrap();
            assert!(lease.doc.released, "{lease:?}");
        }
    }

    /// An undone removal recorded again between the orphan's read of the tombstone and its done
    /// (a newer generation removed the id again, and its adopter kept the tombstone under way):
    /// the conditional done loses, the tombstone stays for the next sweep, nothing is torn down,
    /// and the lease is released.
    #[tokio::test(start_paused = true)]
    async fn an_undone_removal_recorded_again_meanwhile_stays_pending() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        removals(&store).record(&tombstone("p")).await.unwrap();
        let mut d = deps("n1", &store, &f);
        let again = Arc::clone(&store);
        // The current generation is read between the tombstone's read and the done: a record
        // lands while it is.
        d.removed.configured = Arc::new(move |_id: String| {
            let r = removals(&again);
            Box::pin(async move {
                r.record(&tombstone("p")).await.unwrap();
                Ok(current_p(|_| {}))
            })
        });
        let (c, _status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        tokio::time::timeout(Duration::from_secs(120), c.remove_orphan())
            .await
            .expect("the orphan ends");
        assert_eq!(f.source.teardowns(), 0, "nothing torn down");
        assert!(
            removals(&store).pending("p").await.unwrap().is_some(),
            "the removal recorded again stays under way"
        );
        let lease = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(lease.doc.released, "{lease:?}");
    }

    /// [`undoes`]: the same id on the same server, sharing the slot or the publication; any id
    /// of a source that creates nothing for a pipeline.
    #[test]
    fn a_removal_is_undone_by_the_same_id_on_the_same_slot_or_publication() {
        let removed = pipeline();
        let with = |edit: &dyn Fn(&mut Pipeline)| {
            let mut p = pipeline();
            edit(&mut p);
            p
        };
        assert!(undoes(&removed, &removed));
        assert!(undoes(
            &removed,
            &with(&|p| p.source.postgres.as_mut().unwrap().slot = "s2".into())
        ));
        assert!(!undoes(
            &removed,
            &with(&|p| {
                let pg = p.source.postgres.as_mut().unwrap();
                pg.slot = "s2".into();
                pg.publication = "p2".into();
            })
        ));
        assert!(!undoes(
            &removed,
            &with(&|p| p.source.db = Some("other".into()))
        ));
        assert!(!undoes(&removed, &with(&|p| p.id = "q".into())));
        let mut nothing = pipeline();
        nothing.source.postgres = None;
        assert!(undoes(&nothing, &with(&|p| p.source.postgres = None)));
    }

    /// The owner marks its removal done before it lets the lease go: an orphan of the id on the
    /// same node, waiting for that lease, finds the removal done and tears nothing down again,
    /// though the tombstone's write is slow.
    #[tokio::test(start_paused = true)]
    async fn an_owners_removal_and_an_orphan_of_it_on_one_node_tear_down_once() {
        let store = ScriptedStore::new();
        let f = TestFactory::new(&["a"]);
        let d = deps("n1", &store, &f);
        let (c, mut status) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let updates = c.updater();
        let (_target, rx) = watch::channel(Target::Own);
        let mut task = tokio::spawn(c.run(rx));
        until(&mut status, "running", is(Actual::Running)).await;
        removals(&store).record(&tombstone("p")).await.unwrap();
        let (o, _) = PipelineController::new(pipeline(), pipeline_docs(), &d);
        let orphan = tokio::spawn(o.remove_orphan());
        tokio::time::sleep(Duration::from_secs(1)).await;
        // Longer than the orphan's wait between two claims.
        store.slow_writes("removals/", timing().renewal_interval * 4);
        updates.send(Update::Remove).unwrap();
        tokio::time::timeout(Duration::from_secs(120), &mut task)
            .await
            .expect("the controller ends")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(120), orphan)
            .await
            .expect("the orphan ends")
            .unwrap();
        assert_eq!(f.source.teardowns(), 1, "the owner's alone");
        assert_eq!(removals(&store).pending("p").await.unwrap(), None);
    }
}
