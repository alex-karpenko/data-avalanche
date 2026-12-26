//! A store whose writes fail on cue, the lease fixtures the tests share, and an in-memory
//! network for the gossip.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use data_avalanche_state::{Acquired, DocStore, Holder, LeaseDoc, Leases, Removals, Versioned};
use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
use data_avalanche_telemetry::{Metrics, PipelineLabels, PipelineMetrics};
use jiff::Timestamp;
use object_store::memory::InMemory;

use crate::LeaseTiming;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Transient,
    Contention,
    Permanent,
    /// The write never answers.
    Hang,
    /// The write lands after this long, and answers.
    Slow(Duration),
}

/// A failed write. `lands`: the write goes through, then the error comes back (an unknown
/// outcome, as S3 409 or a timeout after the PUT).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Fault {
    pub kind: Kind,
    pub lands: bool,
}

impl Fault {
    fn error(self, key: &str) -> StoreError {
        let key = key.to_owned();
        match self.kind {
            Kind::Transient => StoreError::Transient {
                key,
                reason: "injected".into(),
            },
            Kind::Contention => StoreError::Contention { key },
            Kind::Permanent | Kind::Hang | Kind::Slow(_) => StoreError::Permanent {
                key,
                reason: "injected".into(),
            },
        }
    }
}

#[derive(Debug, Default)]
struct Script {
    /// The next writes' faults, in order.
    next: VecDeque<Fault>,
    /// Every write fails so, once `next` is empty.
    always: Option<Fault>,
    /// How long every read takes.
    read_delay: Duration,
    /// The next reads that fail transiently.
    failed_reads: usize,
    /// The next listings that fail transiently.
    failed_lists: usize,
    /// Every write of a key under this prefix lands after this long.
    slow_writes: Option<(String, Duration)>,
}

/// An in-memory store whose writes (`create`, `update`, `put`) fail as scripted.
#[derive(Debug)]
pub(crate) struct ScriptedStore {
    inner: ObjectStoreVersioned,
    script: Mutex<Script>,
}

impl ScriptedStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectStoreVersioned::new(Arc::new(InMemory::new()), "globals")
                .expect("a valid root"),
            script: Mutex::new(Script::default()),
        })
    }

    pub fn fail_next(&self, fault: Fault) {
        self.lock().next.push_back(fault);
    }

    pub fn fail_always(&self, fault: Option<Fault>) {
        self.lock().always = fault;
    }

    /// Every read from now on answers after `delay`.
    pub fn slow_reads(&self, delay: Duration) {
        self.lock().read_delay = delay;
    }

    /// The next `n` reads fail transiently.
    pub fn fail_reads(&self, n: usize) {
        self.lock().failed_reads = n;
    }

    /// The next `n` listings fail transiently.
    pub fn fail_lists(&self, n: usize) {
        self.lock().failed_lists = n;
    }

    /// Every write of a key under `prefix` from now on lands after `delay`, and answers then.
    pub fn slow_writes(&self, prefix: &str, delay: Duration) {
        self.lock().slow_writes = Some((prefix.to_owned(), delay));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Script> {
        self.script
            .lock()
            .expect("no test panics while holding the lock")
    }

    fn fault(&self) -> Option<Fault> {
        let mut s = self.lock();
        s.next.pop_front().or(s.always)
    }

    async fn write<F>(&self, key: &str, write: F) -> Result<ObjectVersion, StoreError>
    where
        F: Future<Output = Result<ObjectVersion, StoreError>>,
    {
        let slow = self
            .lock()
            .slow_writes
            .as_ref()
            .and_then(|(prefix, delay)| key.starts_with(prefix.as_str()).then_some(*delay));
        if let Some(delay) = slow {
            tokio::time::sleep(delay).await;
        }
        match self.fault() {
            None => write.await,
            Some(Fault {
                kind: Kind::Hang, ..
            }) => std::future::pending().await,
            Some(Fault {
                kind: Kind::Slow(after),
                ..
            }) => {
                tokio::time::sleep(after).await;
                write.await
            }
            Some(f) if f.lands => {
                write.await?;
                Err(f.error(key))
            }
            Some(f) => Err(f.error(key)),
        }
    }
}

#[async_trait]
impl VersionedStore for ScriptedStore {
    async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
        let (delay, fail) = {
            let mut s = self.lock();
            let fail = s.failed_reads > 0;
            s.failed_reads = s.failed_reads.saturating_sub(1);
            (s.read_delay, fail)
        };
        tokio::time::sleep(delay).await;
        if fail {
            return Err(StoreError::Transient {
                key: key.to_owned(),
                reason: "injected".into(),
            });
        }
        self.inner.get(key).await
    }

    async fn create(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
        self.write(key, self.inner.create(key, body)).await
    }

    async fn update(
        &self,
        key: &str,
        expected: &ObjectVersion,
        body: Bytes,
    ) -> Result<ObjectVersion, StoreError> {
        self.write(key, self.inner.update(key, expected, body))
            .await
    }

    async fn put(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
        self.write(key, self.inner.put(key, body)).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let fail = {
            let mut s = self.lock();
            let fail = s.failed_lists > 0;
            s.failed_lists = s.failed_lists.saturating_sub(1);
            fail
        };
        if fail {
            return Err(StoreError::Transient {
                key: prefix.to_owned(),
                reason: "injected".into(),
            });
        }
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
}

/// Balanced defaults (§18): 15 s, renewed every 5 s, deadline at 12.75 s.
pub(crate) fn timing() -> LeaseTiming {
    LeaseTiming {
        duration: Duration::from_secs(15),
        renewal_interval: Duration::from_secs(5),
        safety_margin: 0.15,
    }
}

pub(crate) fn holder(node: &str) -> Holder {
    Holder {
        node_id: node.to_owned(),
        incarnation: 1,
    }
}

pub(crate) fn leases(store: &Arc<ScriptedStore>) -> Leases {
    Leases::new(DocStore::new(Arc::clone(store) as Arc<dyn VersionedStore>))
}

pub(crate) fn removals(store: &Arc<ScriptedStore>) -> Removals {
    Removals::new(DocStore::new(Arc::clone(store) as Arc<dyn VersionedStore>))
}

/// A removal of `id` under way, from generation 1.
pub(crate) fn tombstone(id: &str) -> data_avalanche_state::RemovalDoc {
    data_avalanche_state::RemovalDoc {
        pipeline_id: id.into(),
        generation: 1,
        hash: "blake3:00".into(),
        removed_at: Timestamp::now(),
        done_at: None,
        records: 0,
    }
}

/// Resolves a tombstone's pipeline as [`config`] of its id has it, with fresh documents; the
/// id `unresolvable` doesn't resolve. The current generation, 2, has no pipeline: every
/// removal stands.
pub(crate) fn removed() -> crate::RemovedPipelines {
    removed_with(|_| Ok(gone()))
}

/// The current generation, 2, without the pipeline.
pub(crate) fn gone() -> crate::CurrentPipeline {
    crate::CurrentPipeline {
        generation: 2,
        hash: "blake3:02".into(),
        pipeline: None,
    }
}

/// [`removed`] with the current generation `current` answers.
pub(crate) fn removed_with(
    current: impl Fn(&str) -> Result<crate::CurrentPipeline, crate::ResolveError>
    + Send
    + Sync
    + 'static,
) -> crate::RemovedPipelines {
    let current = Arc::new(current);
    crate::RemovedPipelines {
        removed: Arc::new(|doc: data_avalanche_state::RemovalDoc| {
            Box::pin(async move {
                if doc.pipeline_id == "unresolvable" {
                    return Err(crate::ResolveError::Invalid("no such variable".to_owned()));
                }
                let p = config(&[&doc.pipeline_id])
                    .pipelines
                    .remove(&doc.pipeline_id)
                    .unwrap();
                Ok((p, pipeline_docs()))
            })
        }),
        configured: Arc::new(move |id: String| {
            let answer = current(&id);
            Box::pin(async move { answer })
        }),
    }
}

pub(crate) async fn acquired(leases: &Leases, node: &str) -> Versioned<LeaseDoc> {
    match leases
        .acquire("p", &holder(node), timing().duration, Timestamp::now())
        .await
        .expect("acquired")
    {
        Acquired::Mine(lease) => lease,
        Acquired::HeldBy(other) => panic!("held by {other:?}"),
    }
}

pub(crate) fn metrics() -> (Metrics, Arc<PipelineMetrics>) {
    let m = Metrics::new();
    let p = m.pipeline(
        PipelineLabels {
            pipeline: "p".into(),
            source_host: "h".into(),
            source_db: "d".into(),
            sink_type: "delta".into(),
        },
        false,
    );
    (m, Arc::new(p))
}

/// A config with one pipeline per id, each over `public.*` of a fake PostgreSQL source (slot
/// `<id>_slot`), flushing at every boundary.
pub(crate) fn config(ids: &[&str]) -> data_avalanche_config::ResolvedConfig {
    data_avalanche_config::load_str(
        &config_text(ids),
        &std::collections::BTreeMap::new(),
        &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
    )
    .unwrap_or_else(|r| panic!("test config: {r:?}"))
    .config
}

/// [`config`]'s text.
pub(crate) fn config_text(ids: &[&str]) -> String {
    let mut yaml = String::from(
        "config_version: 1\nglobals:\n  state: { bucket: app-state }\n  cluster: { memberlist: { node_name: n1 } }\npipelines:\n",
    );
    for id in ids {
        yaml.push_str(&format!(
            r#"  {id}:
    id: {id}
    source:
      host: 127.0.0.1
      port: 55419
      db: avalanche
      user: avalanche
      password: avalanche
      ssl_mode: disable
      postgres: {{ publication: {id}_pub, slot: {id}_slot }}
    tables:
      include: [public.*]
      snapshots: {{ mode: initial }}
    sink: {{ type: delta, bucket: lake, prefix: {id}, delta: {{}}, flush: {{ seconds: 0 }} }}
"#
        ));
    }
    yaml
}

/// The test pipeline `p`.
pub(crate) fn pipeline() -> data_avalanche_config::Pipeline {
    config(&["p"]).pipelines.remove("p").expect("pipeline p")
}

/// `public.<name>`: `id bigint` (the key) and `doc text`.
pub(crate) fn schema(name: &str) -> data_avalanche_core::TableSchema {
    use data_avalanche_core::{ColumnSchema, ColumnValueType as V, TableRef, TableSchema};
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

pub(crate) fn row(id: i64) -> data_avalanche_core::Row {
    use data_avalanche_core::{ColumnValue, Row};
    Row(vec![
        ("id".into(), ColumnValue::Int64(id)),
        ("doc".into(), ColumnValue::Text("x".into())),
    ])
}

/// Builds parts over one fake source and one sink, and counts its builds.
#[derive(Debug, Clone)]
pub(crate) struct TestFactory {
    pub source: data_avalanche_testkit::FakeSource,
    pub sink: data_avalanche_testkit::MemorySink,
    pub builds: Arc<std::sync::atomic::AtomicUsize>,
}

impl TestFactory {
    pub fn new(tables: &[&str]) -> Self {
        Self {
            source: data_avalanche_testkit::FakeSource::new(
                tables.iter().map(|t| schema(t)).collect(),
            ),
            sink: data_avalanche_testkit::MemorySink::new(),
            builds: Arc::default(),
        }
    }

    pub fn builds(&self) -> usize {
        self.builds.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The sink's `id`s of `public.<table>`, in key order.
    pub fn ids(&self, table: &str) -> Vec<i64> {
        use arrow_array::{Array, Int64Array};
        let Some(b) = self
            .sink
            .content(&data_avalanche_core::TableRef::new("public", table))
        else {
            return vec![];
        };
        let ids = b
            .column_by_name("id")
            .expect("an id column")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("bigint ids");
        assert_eq!(ids.null_count(), 0);
        ids.values().to_vec()
    }
}

impl crate::WorkerFactory for TestFactory {
    fn build(&self, _: &data_avalanche_config::Pipeline) -> Result<crate::Parts, String> {
        self.builds
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(crate::Parts {
            source: Arc::new(self.source.clone()),
            sink: Arc::new(self.sink.clone()),
            hooks: Arc::new(data_avalanche_pipeline::NoHooks),
        })
    }
}

/// Fast worker retries; the lease keeps its Balanced timings (the tests run on paused time).
pub(crate) fn settings() -> crate::ControllerSettings {
    use data_avalanche_pipeline::{Backoff, Tuning};
    let ms = |first, max| Backoff {
        first: Duration::from_millis(first),
        max: Duration::from_millis(max),
    };
    crate::ControllerSettings {
        timing: timing(),
        drain_timeout: Duration::from_secs(5),
        restart: ms(100, 1_000),
        start_jitter: Duration::from_millis(500),
        tuning: Tuning {
            source_backoff: ms(1, 5),
            sink_backoff: ms(1, 5),
            in_flight_backoff: ms(1, 5),
            contended_window: Duration::from_millis(200),
            tick: Duration::from_millis(10),
            augment_attempts: 3,
        },
        attention: config(&["p"]).globals.console.attention,
    }
}

/// The pipeline's state documents, in memory.
pub(crate) fn pipeline_docs() -> data_avalanche_state::PipelineDocs {
    let store = ObjectStoreVersioned::new(Arc::new(InMemory::new()), "state/p").expect("a root");
    data_avalanche_state::PipelineDocs::new(DocStore::new(Arc::new(store)))
}

/// The pipeline's state documents on `store`, whose writes fail on cue.
pub(crate) fn pipeline_docs_on(store: &Arc<ScriptedStore>) -> data_avalanche_state::PipelineDocs {
    data_avalanche_state::PipelineDocs::new(DocStore::new(
        Arc::clone(store) as Arc<dyn VersionedStore>
    ))
}

/// A controller running as `node`, its target "own".
#[derive(Debug)]
pub(crate) struct Node {
    pub status: tokio::sync::watch::Receiver<crate::ControllerStatus>,
    pub target: tokio::sync::watch::Sender<crate::Target>,
    pub task: tokio::task::JoinHandle<()>,
    pub metrics: Metrics,
    pub updates: tokio::sync::mpsc::UnboundedSender<crate::Update>,
}

pub(crate) fn deps(
    name: &str,
    store: &Arc<ScriptedStore>,
    factory: &TestFactory,
) -> crate::ControllerDeps {
    crate::ControllerDeps {
        leases: leases(store),
        holder: holder(name),
        factory: Arc::new(factory.clone()),
        metrics: Metrics::new(),
        settings: settings(),
        starts: Arc::new(tokio::sync::Semaphore::new(1)),
        handoffs: Arc::new(tokio::sync::Semaphore::new(2)),
        removals: removals(store),
        removed: removed(),
        recorder: crate::Recorder::off(name),
    }
}

pub(crate) fn node(
    name: &str,
    store: &Arc<ScriptedStore>,
    docs: &data_avalanche_state::PipelineDocs,
    factory: &TestFactory,
) -> Node {
    node_of(deps(name, store, factory), docs)
}

/// [`node`], its events recorded to a timeline of their own (not on `store`, whose faults the
/// tests count).
pub(crate) fn recorded_node(
    name: &str,
    store: &Arc<ScriptedStore>,
    docs: &data_avalanche_state::PipelineDocs,
    factory: &TestFactory,
) -> (Node, Arc<data_avalanche_state::Events>) {
    recorded_node_of(name, store, docs, factory, pipeline())
}

/// [`recorded_node`], running pipeline `p`.
pub(crate) fn recorded_node_of(
    name: &str,
    store: &Arc<ScriptedStore>,
    docs: &data_avalanche_state::PipelineDocs,
    factory: &TestFactory,
    p: data_avalanche_config::Pipeline,
) -> (Node, Arc<data_avalanche_state::Events>) {
    let events = Arc::new(data_avalanche_state::Events::new(DocStore::new(Arc::new(
        ObjectStoreVersioned::new(Arc::new(InMemory::new()), "state").unwrap(),
    ))));
    let mut deps = deps(name, store, factory);
    deps.recorder = crate::Recorder::start(
        Arc::clone(&events),
        name,
        Metrics::new(),
        &crate::Feed::new(),
    )
    .0;
    (node_running(p, deps, docs), events)
}

/// The kinds and objects recorded so far, oldest first, once `cond` holds of them (on the test
/// clock).
pub(crate) async fn events_until(
    events: &data_avalanche_state::Events,
    what: &str,
    cond: impl Fn(&[(String, Option<String>)]) -> bool,
) -> Vec<(String, Option<String>)> {
    let mut last = Vec::new();
    for _ in 0..1200 {
        let page = events
            .list(&data_avalanche_state::EventQuery {
                limit: 1000,
                ..Default::default()
            })
            .await
            .unwrap();
        let mut seen: Vec<_> = page
            .events
            .into_iter()
            .map(|(_, e)| (e.kind, e.object))
            .collect();
        seen.reverse();
        if cond(&seen) {
            return seen;
        }
        last = seen;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no {what} recorded: {last:?}");
}

fn node_of(deps: crate::ControllerDeps, docs: &data_avalanche_state::PipelineDocs) -> Node {
    node_running(pipeline(), deps, docs)
}

fn node_running(
    p: data_avalanche_config::Pipeline,
    deps: crate::ControllerDeps,
    docs: &data_avalanche_state::PipelineDocs,
) -> Node {
    let (controller, status) = crate::PipelineController::new(p, docs.clone(), &deps);
    let (target, rx) = tokio::sync::watch::channel(crate::Target::Own);
    Node {
        status,
        target,
        updates: controller.updater(),
        task: tokio::spawn(controller.run(rx)),
        metrics: deps.metrics,
    }
}

/// Waits (on the test clock) until the controller's status satisfies `cond`.
pub(crate) async fn until(
    status: &mut tokio::sync::watch::Receiver<crate::ControllerStatus>,
    what: &str,
    cond: impl Fn(&crate::ControllerStatus) -> bool,
) {
    let waited = tokio::time::timeout(Duration::from_secs(120), status.wait_for(|s| cond(s)))
        .await
        .map(|r| r.map(|_| ()));
    match waited {
        Ok(Ok(())) => {}
        Ok(Err(_)) => panic!("the controller ended before {what}"),
        Err(_) => panic!("timed out waiting until {what}: {:?}", *status.borrow()),
    }
}

/// Waits (on the test clock) until `cond` holds, checking every 10 ms.
pub(crate) async fn eventually(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..12_000 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

/// An in-memory network for the gossip: an inbox per address, and blocked (from, to) pairs.
#[derive(Debug, Default)]
pub(crate) struct Hub {
    inboxes: Mutex<std::collections::HashMap<SocketAddr, tokio::sync::mpsc::Sender<Bytes>>>,
    blocked: Mutex<std::collections::HashSet<(SocketAddr, SocketAddr)>>,
}

/// A node's connection to the hub.
#[derive(Debug)]
pub(crate) struct Port {
    hub: Arc<Hub>,
    addr: SocketAddr,
}

impl Hub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Plugs `addr` in: what it sends goes through the returned port, what it receives to the
    /// returned inbox.
    pub fn port(self: &Arc<Self>, addr: SocketAddr) -> (Port, tokio::sync::mpsc::Receiver<Bytes>) {
        let (tx, rx) = tokio::sync::mpsc::channel(crate::wire::INBOX);
        self.inboxes.lock().unwrap().insert(addr, tx);
        let port = Port {
            hub: Arc::clone(self),
            addr,
        };
        (port, rx)
    }

    /// Drops all traffic between `a` and `b`, both ways.
    pub fn cut(&self, a: &[SocketAddr], b: &[SocketAddr]) {
        let mut blocked = self.blocked.lock().unwrap();
        for x in a {
            for y in b {
                blocked.insert((*x, *y));
                blocked.insert((*y, *x));
            }
        }
    }

    pub fn heal(&self) {
        self.blocked.lock().unwrap().clear();
    }
}

impl crate::Wire for Port {
    fn send(&self, to: SocketAddr, packet: Bytes) {
        if self.hub.blocked.lock().unwrap().contains(&(self.addr, to)) {
            return;
        }
        if let Some(tx) = self.hub.inboxes.lock().unwrap().get(&to) {
            let _ = tx.try_send(packet);
        }
    }
}

/// `10.0.0.<n>:7946`, a node's address on the hub.
pub(crate) fn at(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, n], 7946))
}

/// `me`'s view of the members: each `(name, phase, suspect)`, the n-th at `at(n)`.
pub(crate) fn members(me: &str, nodes: &[(&str, crate::Phase, bool)]) -> crate::Members {
    let nodes = nodes
        .iter()
        .zip(1..)
        .map(|((name, phase, suspect), n)| {
            let member = crate::Member {
                addr: at(n),
                incarnation: 1,
                meta: crate::NodeMeta {
                    phase: *phase,
                    config_generation: 1,
                    build: "1.0.0".into(),
                    api_url: String::new(),
                    file_hash: String::new(),
                },
                suspect: *suspect,
            };
            ((*name).to_owned(), member)
        })
        .collect();
    crate::Members {
        me: me.into(),
        nodes,
    }
}

/// `me` alone, active.
pub(crate) fn alone(me: &str) -> crate::Members {
    members(me, &[(me, crate::Phase::Active, false)])
}

mod hub_tests {
    use super::*;
    use crate::Wire;

    #[tokio::test]
    async fn the_hub_delivers_until_cut_and_after_a_heal() {
        let hub = Hub::new();
        let (a, _a_in) = hub.port(at(1));
        let (_b, mut b_in) = hub.port(at(2));
        a.send(at(2), Bytes::from_static(b"1"));
        assert_eq!(b_in.recv().await.as_deref(), Some(&b"1"[..]));
        hub.cut(&[at(1)], &[at(2)]);
        a.send(at(2), Bytes::from_static(b"2"));
        assert!(b_in.try_recv().is_err(), "a cut drops the packet");
        hub.heal();
        a.send(at(2), Bytes::from_static(b"3"));
        assert_eq!(b_in.recv().await.as_deref(), Some(&b"3"[..]));
        a.send(at(9), Bytes::from_static(b"4"));
    }
}

/// The gossip's timers in the tests: config §6.5.1's defaults, a 5 s push/pull.
pub(crate) fn gossip_settings() -> crate::GossipSettings {
    crate::GossipSettings {
        probe_interval: Duration::from_secs(1),
        probe_timeout: Duration::from_millis(500),
        gossip_interval: Duration::from_millis(200),
        gossip_nodes: 3,
        push_pull_interval: Duration::from_secs(5),
        retransmit_factor: 4,
    }
}

/// One [`TestFactory`] per pipeline id. The nodes of a [`TestCluster`] share it: a pipeline's
/// source and sink are the same whichever node runs it, as a database and a lake are.
#[derive(Debug, Clone)]
pub(crate) struct ByPipeline(pub std::collections::BTreeMap<String, TestFactory>);

impl crate::WorkerFactory for ByPipeline {
    fn build(&self, p: &data_avalanche_config::Pipeline) -> Result<crate::Parts, String> {
        self.0[&p.id].build(p)
    }
}

/// `rebalance_stabilization` in the cluster tests.
pub(crate) const STABLE: Duration = Duration::from_secs(15);

/// A leave's bound that no test's hand-offs reach.
pub(crate) const LEAVE_WITHIN: Duration = Duration::from_secs(3600);

/// In-process nodes: their gossip on one hub, their leases in one store, their config
/// generations in another, their pipelines' sources, sinks and state documents shared.
#[derive(Debug)]
pub(crate) struct TestCluster {
    pub hub: Arc<Hub>,
    pub store: Arc<ScriptedStore>,
    pub factories: ByPipeline,
    pub generations: data_avalanche_state::ConfigGenerations,
    /// The pipelines of the first generation.
    ids: Vec<String>,
    docs: std::collections::BTreeMap<String, data_avalanche_state::PipelineDocs>,
    registry: Registry,
    violation: Arc<Mutex<Option<String>>>,
    checker: tokio::task::JoinHandle<()>,
}

/// Each node a [`TestCluster`] started, by name: its controllers' statuses as reloads change
/// them.
type Registry = Arc<Mutex<Vec<(String, Statuses)>>>;

type Statuses = tokio::sync::watch::Receiver<
    std::collections::BTreeMap<String, tokio::sync::watch::Receiver<crate::ControllerStatus>>,
>;

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.checker.abort();
    }
}

/// One node of a [`TestCluster`]. Dropped, it is a crash.
#[derive(Debug)]
pub(crate) struct TestNode {
    pub name: String,
    pub gossip: crate::Gossip,
    pub reconciler: crate::ClusterReconciler,
    pub coordinator: crate::ConfigCoordinator,
    pub addr: SocketAddr,
    /// The node's hand-off permits (`max_concurrent_handoffs`): a test that holds them all
    /// keeps every hand-off from starting.
    pub handoffs: Arc<tokio::sync::Semaphore>,
}

/// Every 10 ms of the test clock, the pipelines running on two or more nodes of `registry`:
/// the first such sighting goes to `violation`. A status whose controller is gone (a crashed
/// or left node) counts as not running.
async fn check_once_running(registry: Registry, violation: Arc<Mutex<Option<String>>>) {
    use crate::Actual;
    let t = tokio::time::Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let mut by: std::collections::BTreeMap<String, Vec<String>> = Default::default();
        for (node, statuses) in registry.lock().unwrap().iter() {
            for (id, rx) in statuses.borrow().iter() {
                let alive = rx.has_changed().is_ok();
                if alive && matches!(rx.borrow().actual, Some(Actual::Starting | Actual::Running)) {
                    by.entry(id.clone()).or_default().push(node.clone());
                }
            }
        }
        let mut seen = violation.lock().unwrap();
        if seen.is_none()
            && let Some((id, nodes)) = by.iter().find(|(_, nodes)| nodes.len() > 1)
        {
            *seen = Some(format!(
                "{id} ran on {nodes:?} at once, at {:?} of the test clock",
                t.elapsed()
            ));
        }
    }
}

impl TestCluster {
    /// Also starts the checker, which samples the whole test, every 10 ms of the test clock,
    /// that no pipeline is starting or running on two nodes (D-M8a.21's invariant, beyond
    /// `settles`); [`Self::assert_ran_once`] reports it. Runs inside a tokio test.
    pub fn new(ids: &[&str]) -> Self {
        Self::with_spares(ids, &[])
    }

    /// [`Self::new`] with sources, sinks and state documents for `spares` too, pipelines a
    /// later generation adds.
    pub fn with_spares(ids: &[&str], spares: &[&str]) -> Self {
        let registry: Registry = Default::default();
        let violation: Arc<Mutex<Option<String>>> = Default::default();
        let checker = tokio::spawn(check_once_running(registry.clone(), violation.clone()));
        Self {
            registry,
            violation,
            checker,
            hub: Hub::new(),
            store: ScriptedStore::new(),
            factories: ByPipeline(
                ids.iter()
                    .chain(spares)
                    .map(|id| ((*id).to_owned(), TestFactory::new(&["a"])))
                    .collect(),
            ),
            generations: data_avalanche_state::ConfigGenerations::new(DocStore::new(Arc::new(
                ObjectStoreVersioned::new(Arc::new(InMemory::new()), "globals").expect("a root"),
            ))),
            ids: ids.iter().map(|id| (*id).to_owned()).collect(),
            docs: ids
                .iter()
                .chain(spares)
                .map(|id| ((*id).to_owned(), pipeline_docs()))
                .collect(),
        }
    }

    /// Starts `name` at `at(n)` as its `incarnation`, as the binary does: the config generation
    /// adopted (the first bootstrapped), its gossip joining, announced to `seed`, then
    /// [`crate::join`], then its reconciler and its config coordinator.
    pub async fn start(
        &self,
        name: &str,
        n: u8,
        incarnation: u64,
        seed: Option<SocketAddr>,
    ) -> TestNode {
        let ids: Vec<&str> = self.ids.iter().map(String::as_str).collect();
        let (first, _) = self
            .generations
            .bootstrap_or_adopt(&config_text(&ids), name, Timestamp::now())
            .await
            .expect("a config generation");
        let key = data_avalanche_config::FingerprintKey::from_bytes([1; 32]);
        let env = std::collections::BTreeMap::<String, String>::new();
        let config = data_avalanche_config::load_str(&first.text, &env, &key)
            .unwrap_or_else(|r| panic!("generation: {r:?}"))
            .config;
        let (port, inbox) = self.hub.port(at(n));
        let me = crate::NodeIdentity {
            node_id: name.to_owned(),
            incarnation,
            rev: 0,
            addr: at(n),
            meta: crate::NodeMeta {
                phase: crate::Phase::Joining,
                config_generation: first.pointer.doc.generation,
                build: "1.0.0".into(),
                api_url: String::new(),
                file_hash: String::new(),
            },
        };
        let gossip = crate::Gossip::start(
            me,
            crate::GossipKey::derive(&[7; 32]),
            gossip_settings(),
            Arc::new(port),
            inbox,
        );
        if let Some(seed) = seed {
            gossip.announce(vec![seed]);
        }
        crate::join(&gossip, seed.is_some()).await;
        let mut deps = deps(
            name,
            &self.store,
            self.factories.0.values().next().expect("a pipeline"),
        );
        deps.holder.incarnation = incarnation;
        deps.factory = Arc::new(self.factories.clone());
        deps.starts = Arc::new(tokio::sync::Semaphore::new(4));
        let docs = self.docs.clone();
        let docs_fn: Arc<crate::DocsFn> =
            Arc::new(move |p| docs.get(&p.id).cloned().ok_or_else(|| p.id.clone()));
        // As the binary resolves them: from the generations in `globals.state`.
        deps.removed = crate::removed_pipelines(
            self.generations.clone(),
            Arc::new(env.clone()),
            key,
            Arc::clone(&docs_fn),
        );
        let pipelines = config
            .pipelines
            .values()
            .map(|p| (p.clone(), self.docs[&p.id].clone()))
            .collect();
        let settings = crate::ReconcilerSettings {
            tokens: 128,
            stabilization: STABLE,
            resync: timing().renewal_interval,
        };
        let reconciler =
            crate::ClusterReconciler::start(pipelines, &deps, gossip.members(), settings);
        self.registry
            .lock()
            .unwrap()
            .push((name.to_owned(), reconciler.watch_statuses()));
        let coordinator = crate::ConfigCoordinator::start(
            config,
            first.pointer,
            crate::CoordinatorDeps {
                generations: self.generations.clone(),
                removals: deps.removals.clone(),
                env: Arc::new(env),
                key,
                node_id: name.to_owned(),
                docs: docs_fn,
                factory: Arc::new(self.factories.clone()),
                reloader: reconciler.reloader(),
                advertiser: gossip.advertiser(),
                metrics: deps.metrics.clone(),
                globals: Arc::new(|_| {}),
                recorder: crate::Recorder::off(name),
            },
            gossip.members(),
            timing().renewal_interval,
        );
        TestNode {
            name: name.to_owned(),
            gossip,
            reconciler,
            coordinator,
            addr: at(n),
            handoffs: deps.handoffs,
        }
    }

    /// Panics with the first double run the checker saw, if any.
    pub fn assert_ran_once(&self) {
        if let Some(v) = self.violation.lock().unwrap().as_ref() {
            panic!("{v}");
        }
    }

    /// Commits a transaction inserting `id` into every pipeline's `public.a`.
    pub fn insert(&self, id: i64) {
        for f in self.factories.0.values() {
            f.source.commit(
                data_avalanche_testkit::FakeTxn::new()
                    .insert(&data_avalanche_core::TableRef::new("public", "a"), row(id)),
            );
        }
    }

    /// True when every pipeline's sink holds exactly `ids`.
    pub fn landed(&self, ids: &[i64]) -> bool {
        self.factories.0.values().all(|f| f.ids("a") == ids)
    }
}

/// The nodes each pipeline's worker runs on (starting or running), by pipeline id.
pub(crate) fn runners(nodes: &[&TestNode]) -> std::collections::BTreeMap<String, Vec<String>> {
    use crate::Actual;
    let mut by: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for n in nodes {
        for (id, s) in n.reconciler.statuses() {
            let runs = matches!(s.borrow().actual, Some(Actual::Starting | Actual::Running));
            let names = by.entry(id).or_default();
            if runs {
                names.push(n.name.clone());
            }
        }
    }
    by
}

/// Waits (on the test clock) until every pipeline runs on one of `nodes` as `placed` says,
/// checking at every step that no pipeline runs on two nodes.
pub(crate) async fn settles(what: &str, nodes: &[&TestNode], placed: impl Fn(&str) -> String) {
    for _ in 0..12_000 {
        let now = runners(nodes);
        for (id, on) in &now {
            assert!(
                on.len() <= 1,
                "{id} runs on {on:?} while waiting until {what}"
            );
        }
        if now
            .iter()
            .all(|(id, on)| on.len() == 1 && on[0] == placed(id))
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}: {:?}", runners(nodes));
}
