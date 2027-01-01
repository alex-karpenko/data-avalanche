//! Fixtures for the crate's unit tests.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, StringArray};
use async_trait::async_trait;
use bytes::Bytes;
use data_avalanche_config::{FingerprintKey, Pipeline, load_str};
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue, ColumnValueType as V, CommitCost, Op, Row, SchemaChange,
    Sink, SourcePosition, SourceSeq, TableRef, TableSchema, TableSpec, TransactionBoundary,
    WriteMode,
};
use data_avalanche_state::{
    DocStore, PipelineDocs, SlotDoc, SnapshotStatus, StateError, TableSnapshotDoc,
};
use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
use data_avalanche_testkit::{FakeSource, MemorySink};
use object_store::memory::InMemory;
use tokio::sync::{mpsc, watch};

use crate::session::Core;
use crate::settings::Settings;
use crate::status::Streak;
use crate::{
    Accumulator, Backoff, Command, CommitGuard, FlushPolicy, HookAction, HookPoint, Hooks, Lineage,
    NoHooks, Observer, RowsRead, Timeline, Tuning, Unguarded, WorkerStatus,
};

/// A span a test saw: its name, its parent's, and its fields as last recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SeenSpan {
    pub name: &'static str,
    pub parent: Option<&'static str>,
    pub fields: BTreeMap<String, String>,
}

impl SeenSpan {
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

/// The spans a test's thread made while [`Spans::install`]'s guard lived, in order.
#[derive(Debug, Clone, Default)]
pub(crate) struct Spans(Arc<Mutex<Vec<(tracing::span::Id, SeenSpan)>>>);

thread_local! {
    /// The [`Spans`] this thread's spans go to, while a test records them.
    static RECORDING: std::cell::RefCell<Option<Spans>> = const { std::cell::RefCell::new(None) };
}

/// [`Spans::install`]'s guard: once it drops, the thread's spans go nowhere.
pub(crate) struct Recording;

impl Drop for Recording {
    fn drop(&mut self) {
        RECORDING.with(|r| r.borrow_mut().take());
    }
}

impl Spans {
    /// Records this thread's spans until the guard drops, through the process's subscriber: one
    /// [`Recorder`] for the test binary, installed at the first call. A subscriber of the test's
    /// own would race tracing's callsite cache, which is the process's: a span first met on
    /// another test's thread, with no subscriber, can be cached as wanted by nobody, and is then
    /// never seen (one run in two of the crate's tests, measured).
    pub fn install(&self) -> Recording {
        static GLOBAL: std::sync::Once = std::sync::Once::new();
        GLOBAL.call_once(|| {
            use tracing_subscriber::layer::SubscriberExt;
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Recorder))
                .expect("the crate's tests install no other global subscriber");
        });
        RECORDING.with(|r| *r.borrow_mut() = Some(self.clone()));
        Recording
    }

    pub fn named(&self, name: &str) -> Vec<SeenSpan> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| s.name == name)
            .map(|(_, s)| s.clone())
            .collect()
    }
}

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl tracing::field::Visit for Fields<'_> {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

/// The test binary's layer: each span goes to its thread's [`Spans`], if a test records them.
struct Recorder;

impl<S> tracing_subscriber::Layer<S> for Recorder
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let parent = ctx.span(id).and_then(|s| s.parent()).map(|p| p.name());
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        let seen = SeenSpan {
            name: attrs.metadata().name(),
            parent,
            fields,
        };
        RECORDING.with(|r| {
            if let Some(spans) = &*r.borrow() {
                spans.0.lock().unwrap().push((id.clone(), seen));
            }
        });
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        RECORDING.with(|r| {
            let Some(spans) = &*r.borrow() else {
                return;
            };
            let mut spans = spans.0.lock().unwrap();
            if let Some((_, s)) = spans.iter_mut().rev().find(|(i, _)| i == id) {
                values.record(&mut Fields(&mut s.fields));
            }
        });
    }
}

/// What an [`Ears`] observer heard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Heard {
    Flushed { rows: u64 },
    Committed { table: String, rows: u64 },
    CommitFailed,
    ChunkRead,
}

/// An evolve heard: the table, its changes in words, and a degraded one's warning.
pub(crate) type Evolved = (String, Vec<String>, Option<String>);

/// An observer that keeps what it hears, in order.
#[derive(Debug, Default)]
pub(crate) struct Ears(
    Mutex<Vec<Heard>>,
    Mutex<Vec<Duration>>,
    Mutex<Vec<Evolved>>,
    Mutex<u64>,
);

impl Ears {
    /// Each evolve heard.
    pub fn evolved(&self) -> Vec<Evolved> {
        self.2.lock().unwrap().clone()
    }

    pub fn heard(&self) -> Vec<Heard> {
        self.0.lock().unwrap().clone()
    }

    /// The rows every `committed` reported as left without a value.
    pub fn rows_missing(&self) -> u64 {
        *self.3.lock().unwrap()
    }

    /// The time each `committed` reported, in order.
    pub fn commit_times(&self) -> Vec<Duration> {
        self.1.lock().unwrap().clone()
    }
}

impl Observer for Ears {
    fn flushed(&self, rows: u64, _: Duration) {
        self.0.lock().unwrap().push(Heard::Flushed { rows });
    }

    fn committed(&self, table: &TableRef, rows: u64, cost: CommitCost, took: Duration) {
        *self.3.lock().unwrap() += cost.rows_missing;
        self.1.lock().unwrap().push(took);
        self.0.lock().unwrap().push(Heard::Committed {
            table: table.to_string(),
            rows,
        });
    }

    fn commit_failed(&self) {
        self.0.lock().unwrap().push(Heard::CommitFailed);
    }

    fn chunk_read(&self, _: Duration) {
        self.0.lock().unwrap().push(Heard::ChunkRead);
    }

    fn schema_evolved(&self, table: &TableRef, changes: &[SchemaChange], warning: Option<&str>) {
        self.2.lock().unwrap().push((
            table.to_string(),
            changes.iter().map(ToString::to_string).collect(),
            warning.map(str::to_owned),
        ));
    }
}

/// A PostgreSQL → Delta pipeline `p` reading `public.*`, with more `tables` keys (YAML lines
/// indented six spaces), more `sink` and `postgres` keys (YAML flow entries).
pub(crate) fn pipeline(tables: &str, sink: &str, postgres: &str) -> Pipeline {
    Yaml {
        tables,
        sink,
        postgres,
        ..Yaml::default()
    }
    .build()
}

/// The test pipeline's extra YAML. `pipeline`, `source` and `tables` are lines (each starting
/// with a newline, indented four, six and six spaces); `sink`, `postgres` and `mysql` are flow
/// entries. With `mysql` set the source is MySQL (`db: public`, so its tables are the fake's
/// `public.*`), and `postgres` is ignored.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Yaml<'a> {
    pub pipeline: &'a str,
    pub source: &'a str,
    pub postgres: &'a str,
    pub mysql: Option<&'a str>,
    pub tables: &'a str,
    pub sink: &'a str,
}

impl Yaml<'_> {
    pub fn build(self) -> Pipeline {
        let sep = |s: &str| {
            if s.is_empty() {
                String::new()
            } else {
                format!(", {s}")
            }
        };
        let (db, origin, include) = match self.mysql {
            None => (
                "avalanche",
                format!(
                    "ssl_mode: disable\n      postgres: {{ publication: p_pub, slot: p_slot{} }}",
                    sep(self.postgres)
                ),
                "public.*",
            ),
            Some(mysql) => (
                "public",
                format!(
                    "type: mysql\n      mysql: {{ replication_type: gtid{} }}",
                    sep(mysql)
                ),
                "'*'",
            ),
        };
        let yaml = format!(
            r#"
config_version: 1
globals:
  state: {{ bucket: app-state }}
pipelines:
  p:
    id: p
    source:
      host: 127.0.0.1
      port: 55419
      db: {db}
      user: avalanche
      password: avalanche
      {origin}{source}
    tables:
      include: [{include}]{tables}
    sink: {{ type: delta, bucket: lake, delta: {{}}{sink} }}{top}
"#,
            source = self.source,
            tables = self.tables,
            sink = sep(self.sink),
            top = self.pipeline,
        );
        load_str(
            &yaml,
            &BTreeMap::new(),
            &FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("test pipeline: {r:?}"))
        .config
        .pipelines
        .into_values()
        .next()
        .expect("one pipeline")
    }
}

/// `public.<name>`: `id bigint` (the key) and `doc text`.
pub(crate) fn schema(name: &str) -> TableSchema {
    TableSchema::new(
        TableRef::new("public", name),
        vec![
            ColumnSchema::new("id", V::Int64, "bigint").not_null(),
            ColumnSchema::new("doc", V::Text, "text"),
        ],
        vec!["id".into()],
    )
    .expect("a valid schema")
}

pub(crate) fn lsn(n: u64) -> SourcePosition {
    SourcePosition::Pg(Lsn(n))
}

pub(crate) fn row(id: i64, doc: &str) -> Row {
    Row(vec![
        ("id".into(), ColumnValue::Int64(id)),
        ("doc".into(), ColumnValue::Text(doc.into())),
    ])
}

/// An accumulator over `public.<names>` resuming at `from`, flushing at every boundary.
pub(crate) fn accumulator(names: &[&str], from: u64) -> Accumulator {
    accumulator_in(WriteMode::Mirror, names, from)
}

/// The same in `write_mode: changelog`.
pub(crate) fn log_accumulator(names: &[&str], from: u64) -> Accumulator {
    accumulator_in(WriteMode::Changelog, names, from)
}

fn accumulator_in(mode: WriteMode, names: &[&str], from: u64) -> Accumulator {
    let lineage = Lineage {
        source_db: "db".into(),
        pipeline: "p".into(),
    };
    let policy = FlushPolicy {
        seconds: Some(0),
        rows: None,
        bytes: None,
    };
    let mut a = Accumulator::new(lineage, policy, lsn(from), mode);
    for n in names {
        a.add_table(schema(n), &[]).expect("a new table");
    }
    a
}

/// One committed transaction of inserts, each `(table, id, doc)`, at `pos`.
pub(crate) fn txn(a: &mut Accumulator, xid: u64, pos: u64, rows: &[(&str, i64, &str)]) {
    let now = Instant::now();
    // The identity (where the commit record starts) is below the commit position, as on a real
    // server: a marker at the commit lands the transaction.
    a.begin(xid, lsn(pos - 5)).expect("no open transaction");
    for (i, (t, id, doc)) in rows.iter().enumerate() {
        let e = CdcEvent {
            op: Op::Insert,
            table: TableRef::new("public", *t),
            before: None,
            after: Some(row(*id, doc)),
            source_pos: lsn(pos - 5),
            change_seq: SourceSeq::Pg(Lsn(pos - 10 + i as u64)),
            xid,
            commit_ts_micros: 1,
        };
        a.apply(&e, now).expect("a valid event");
    }
    let b = TransactionBoundary {
        xid,
        commit_pos: lsn(pos),
        commit_ts_micros: 1,
        commit_seq: None,
    };
    a.commit(&b, now).expect("the open transaction");
}

/// Pipeline documents over an in-memory store, and the store for faults.
pub(crate) fn docs() -> (PipelineDocs, Arc<FlakyStore>) {
    let inner = ObjectStoreVersioned::new(Arc::new(InMemory::new()), "state/p").expect("a root");
    let store = Arc::new(FlakyStore {
        inner,
        failing: Mutex::new(vec![]),
        written: Mutex::new(vec![]),
    });
    (PipelineDocs::new(DocStore::new(store.clone())), store)
}

/// A store whose next writes to a key fail as `Transient`, before they change anything.
#[derive(Debug)]
pub(crate) struct FlakyStore {
    inner: ObjectStoreVersioned,
    /// A key, how many of its writes pass first, and how many then fail.
    failing: Mutex<Vec<(String, usize, usize)>>,
    /// Each write's key, the failed ones' too, in order.
    written: Mutex<Vec<String>>,
}

impl FlakyStore {
    pub(crate) fn fail_writes(&self, key: &str, times: usize) {
        self.failing
            .lock()
            .expect("no test panics while holding the lock")
            .push((key.to_owned(), 0, times));
    }

    /// One write to `key` fails, once `passing` writes to it have passed.
    pub(crate) fn fail_write(&self, key: &str, passing: usize) {
        self.failing
            .lock()
            .expect("no test panics while holding the lock")
            .push((key.to_owned(), passing, 1));
    }

    /// How many writes `key` has had.
    pub(crate) fn writes(&self, key: &str) -> usize {
        let written = self
            .written
            .lock()
            .expect("no test panics while holding the lock");
        written.iter().filter(|k| *k == key).count()
    }

    fn fault(&self, key: &str) -> Result<(), StoreError> {
        self.written
            .lock()
            .expect("no test panics while holding the lock")
            .push(key.to_owned());
        let mut failing = self
            .failing
            .lock()
            .expect("no test panics while holding the lock");
        match failing.iter_mut().find(|(k, _, n)| k == key && *n > 0) {
            Some((_, passing, _)) if *passing > 0 => {
                *passing -= 1;
                Ok(())
            }
            Some((_, _, n)) => {
                *n -= 1;
                Err(StoreError::Transient {
                    key: key.to_owned(),
                    reason: "injected".into(),
                })
            }
            None => Ok(()),
        }
    }
}

#[async_trait]
impl VersionedStore for FlakyStore {
    async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
        self.inner.get(key).await
    }

    async fn create(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
        self.fault(key)?;
        self.inner.create(key, body).await
    }

    async fn update(
        &self,
        key: &str,
        expected: &ObjectVersion,
        body: Bytes,
    ) -> Result<ObjectVersion, StoreError> {
        self.fault(key)?;
        self.inner.update(key, expected, body).await
    }

    async fn put(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
        self.fault(key)?;
        self.inner.put(key, body).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
}

/// Crashes at the `n`th hook point `when` matches (1 = the first).
#[derive(Debug)]
pub(crate) struct CrashAfter {
    pub when: fn(&HookPoint) -> bool,
    pub n: usize,
    pub seen: AtomicUsize,
}

impl CrashAfter {
    pub fn new(when: fn(&HookPoint) -> bool, n: usize) -> Self {
        Self {
            when,
            n,
            seen: AtomicUsize::new(0),
        }
    }
}

impl Hooks for CrashAfter {
    fn at(&self, point: &HookPoint) -> HookAction {
        if (self.when)(point) && self.seen.fetch_add(1, Ordering::SeqCst) + 1 == self.n {
            HookAction::Crash
        } else {
            HookAction::Continue
        }
    }
}

/// Crashes at the first hook point `when` matches.
#[derive(Debug)]
pub(crate) struct CrashAt(pub fn(&HookPoint) -> bool);

impl Hooks for CrashAt {
    fn at(&self, point: &HookPoint) -> HookAction {
        if (self.0)(point) {
            HookAction::Crash
        } else {
            HookAction::Continue
        }
    }
}

/// A commit guard the test turns off.
#[derive(Debug, Default)]
pub(crate) struct Switch(pub AtomicBool);

impl CommitGuard for Switch {
    fn may_commit(&self) -> bool {
        !self.0.load(Ordering::SeqCst)
    }
}

/// A commit guard that answers yes `n` times, then no: the lease lapses at the `n + 1`th write.
#[derive(Debug)]
pub(crate) struct Countdown(pub AtomicUsize);

impl CommitGuard for Countdown {
    fn may_commit(&self) -> bool {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
    }
}

/// Fast retries and ticks for tests.
pub(crate) fn fast() -> Tuning {
    let ms = |first, max| Backoff {
        first: Duration::from_millis(first),
        max: Duration::from_millis(max),
    };
    Tuning {
        source_backoff: ms(1, 4),
        sink_backoff: ms(1, 4),
        in_flight_backoff: ms(1, 4),
        contended_window: Duration::from_millis(200),
        tick: Duration::from_millis(5),
        augment_attempts: 3,
    }
}

/// Polls `cond` until it holds; panics after five seconds.
pub(crate) async fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// A timeline that keeps the gaps recorded, in order (the table, the warning), and fails its next
/// `failing` writes.
#[derive(Debug, Default)]
pub(crate) struct Gaps {
    recorded: Mutex<Vec<(String, String)>>,
    failing: AtomicUsize,
}

impl Gaps {
    pub fn recorded(&self) -> Vec<(String, String)> {
        self.recorded.lock().unwrap().clone()
    }

    /// The next `times` writes fail.
    pub fn fail(&self, times: usize) {
        self.failing.store(times, Ordering::SeqCst);
    }
}

#[async_trait]
impl Timeline for Gaps {
    async fn gap(&self, table: &TableRef, warning: &str) -> Result<(), StateError> {
        let failing = self
            .failing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if failing.is_ok() {
            return Err(StateError::Store(StoreError::Transient {
                key: "events".into(),
                reason: "injected".into(),
            }));
        }
        self.recorded
            .lock()
            .unwrap()
            .push((table.to_string(), warning.to_owned()));
        Ok(())
    }
}

/// A source, a sink and the pipeline's state documents.
#[derive(Debug, Clone)]
pub(crate) struct World {
    pub source: FakeSource,
    pub sink: MemorySink,
    pub docs: PipelineDocs,
    /// The documents' store, for faults.
    pub store: Arc<FlakyStore>,
    /// The observer of every core [`Self::core`] makes.
    pub ears: Arc<Ears>,
    /// The timeline of every core [`Self::core`] makes, and of the worker tests' runs.
    pub gaps: Arc<Gaps>,
}

impl World {
    /// A source holding `tables` (each [`schema`]).
    pub fn new(tables: &[&str]) -> Self {
        Self::with(tables.iter().map(|t| schema(t)).collect())
    }

    pub fn with(tables: Vec<TableSchema>) -> Self {
        let (docs, store) = docs();
        Self {
            source: FakeSource::new(tables),
            sink: MemorySink::new(),
            docs,
            store,
            ears: Arc::default(),
            gaps: Arc::default(),
        }
    }

    /// What Phase 0 leaves for a stream session over `tables`: the sink tables, the cached
    /// schemas and the checkpoint at the log's end.
    pub async fn started(&self, tables: &[&str]) {
        for t in tables {
            let s = self.source.schema(&TableRef::new("public", *t));
            self.sink
                .ensure_table(&TableSpec::new(&s, vec![]).expect("a spec"))
                .await
                .expect("a table");
            self.docs.save_table_schema(&s).await.expect("cached");
        }
        let SourcePosition::Pg(end) = self.source.wal_end() else {
            unreachable!("the fake speaks PostgreSQL")
        };
        self.docs
            .save_slot(&SlotDoc {
                slot_name: "p_slot".into(),
                confirmed_flush_lsn: end,
                server: None,
            })
            .await
            .expect("the checkpoint");
    }

    /// Requests a snapshot of `tables`, as Phase 0 does: `in_progress` with no cursor.
    pub async fn request(&self, tables: &[&str]) {
        for t in tables {
            self.docs
                .save_table_snapshot(&TableSnapshotDoc {
                    table: TableRef::new("public", *t),
                    status: SnapshotStatus::InProgress,
                    start_position: Some(self.source.wal_end()),
                    cursor: None,
                    row_count: None,
                    completed_at: None,
                    run: None,
                })
                .await
                .expect("requested");
        }
    }

    /// A worker core over `tables` with `p`'s settings.
    pub fn core(
        &self,
        p: &Pipeline,
        tables: &[&str],
    ) -> (Core, mpsc::Sender<Command>, watch::Receiver<WorkerStatus>) {
        let (control, control_rx) = mpsc::channel(8);
        let (status, status_rx) = watch::channel(WorkerStatus::default());
        let core = Core {
            settings: Settings::new(p),
            source: Arc::new(self.source.clone()),
            sink: Arc::new(self.sink.clone()),
            docs: self.docs.clone(),
            owner_epoch: 1,
            guard: Arc::new(Unguarded),
            hooks: Arc::new(NoHooks),
            observer: self.ears.clone(),
            timeline: self.gaps.clone(),
            tuning: fast(),
            control: control_rx,
            status,
            tracked: tables.iter().map(|t| TableRef::new("public", *t)).collect(),
            known: tables.iter().map(|t| TableRef::new("public", *t)).collect(),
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
        (core, control, status_rx)
    }

    /// The table's text `column` in the sink, in key order.
    pub fn text(&self, table: &str, column: &str) -> Vec<Option<String>> {
        let Some(b) = self.sink.content(&TableRef::new("public", table)) else {
            return vec![];
        };
        let values = b
            .column_by_name(column)
            .expect("the column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("a text column");
        (0..values.len())
            .map(|i| values.is_valid(i).then(|| values.value(i).to_owned()))
            .collect()
    }

    /// The table's `id` values in the sink, in key order.
    pub fn ids(&self, table: &str) -> Vec<i64> {
        let Some(b) = self.sink.content(&TableRef::new("public", table)) else {
            return vec![];
        };
        let ids = b
            .column_by_name("id")
            .expect("an id column")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("bigint ids");
        ids.values().to_vec()
    }
}

pub(crate) fn t(name: &str) -> TableRef {
    TableRef::new("public", name)
}
