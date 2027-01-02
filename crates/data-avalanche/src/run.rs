//! `data-avalanche run`.

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use data_avalanche_api::{
    Api, App, Auth, Control, Node, Peers, RateLimit, ServeError, Stop, bind, publish, router,
};
use data_avalanche_cluster::{
    ClusterReconciler, ConfigCoordinator, ControllerDeps, ControllerSettings, CoordinatorDeps,
    DocsFn, Feed, Gossip, GossipKey, GossipSettings, LeaseTiming, NodeIdentity, NodeMeta, Phase,
    ReconcilerSettings, Recorder, Sampler, Seeds, Udp, advertise, api_url, discover, expire_events,
    expire_history, file_hash, interfaces, join as join_gossip, leave, node_identity,
    record_members, removed_pipelines, sample_history, watch_file,
};
use data_avalanche_config::{
    Diagnostic, FingerprintKey, ProcessEnv, Report, ResolvedConfig, Severity, load_str,
};
use data_avalanche_pipeline::{Backoff, Tuning};
use data_avalanche_state::{Charts, ConfigGenerations, Events, Leases, Removals};
use data_avalanche_telemetry::{Metrics, ProcessFigures, sample_process};
use thiserror::Error;
use tokio::sync::{Semaphore, oneshot, watch};

use crate::startup::{Buckets, join};
use crate::{Factory, RunArgs, logging};

/// Why the process can't start, or stops on its own.
#[derive(Debug, Error)]
pub enum Fatal {
    /// The config, or the command line, is refused: exit 2.
    #[error("{0}")]
    Config(String),
    /// Storage, the anchor or the generation couldn't be reached or read: exit 1.
    #[error("{0}")]
    Startup(String),
    /// A task the node can't do without ended on its own, a bug: exit 1, for the supervisor to
    /// start the process again.
    #[error("{0} ended on its own: the process stops, to be started again")]
    Ended(&'static str),
}

impl Fatal {
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Config(_) => 2,
            Self::Startup(_) | Self::Ended(_) => 1,
        }
    }
}

/// One diagnostic as a line: `error V-nnn at <path> (line:col): <message>`.
pub(crate) fn line(d: &Diagnostic) -> String {
    let severity = match d.severity {
        Severity::Error => "error",
        Severity::Warning => "warning",
    };
    let at = match (&d.path, &d.loc) {
        (p, Some(loc)) if !p.is_empty() => format!(" at {p} ({loc})"),
        (p, None) if !p.is_empty() => format!(" at {p}"),
        (_, Some(loc)) => format!(" ({loc})"),
        _ => String::new(),
    };
    format!("{severity} {}{at}: {}", d.rule, d.message)
}

/// A config report, a line per diagnostic.
pub(crate) fn render(report: &Report) -> String {
    report.iter().map(line).collect::<Vec<_>>().join("\n")
}

/// The controllers' timings from `globals.cluster`.
pub(crate) fn settings(config: &ResolvedConfig) -> ControllerSettings {
    let c = &config.globals.cluster;
    ControllerSettings {
        timing: LeaseTiming::new(c),
        drain_timeout: c.drain_timeout,
        restart: Backoff::default(),
        start_jitter: Duration::from_millis(500),
        tuning: Tuning::default(),
        attention: config.globals.console.attention,
    }
}

/// How long a leave waits for its hand-offs: `drain_timeout` for each round of
/// `max_concurrent_handoffs` pipelines, and two `lease_renewal_interval`s over, which cover one
/// resync for a controller started again and the release's or the claim's I/O.
pub(crate) fn leave_within(config: &ResolvedConfig) -> Duration {
    let c = &config.globals.cluster;
    let pipelines = u32::try_from(config.pipelines.len()).unwrap_or(u32::MAX);
    let rounds = pipelines.div_ceil(c.max_concurrent_handoffs.max(1));
    c.drain_timeout.saturating_mul(rounds) + 2 * c.lease_renewal_interval
}

/// Where this node's API is, as the others reach it (D-M13b.2), and the client it asks theirs
/// with (D-M13b.4): both from its file's `globals.api`, which its listener binds, never the
/// generation's. `address`, `advertise_url` and `tls` are per node (config §6.5.1): a generation
/// published from another node's file names that node's.
///
/// # Errors
/// [`Fatal::Config`]: the file's API certificate can't be a peer's trust.
pub(crate) fn own_api(
    file: &ResolvedConfig,
    node_id: &str,
    gossip: IpAddr,
) -> Result<(String, Peers), Fatal> {
    let api = &file.globals.api;
    let peers = Peers::new(node_id, api.tls.as_ref()).map_err(|e| Fatal::Config(e.to_string()))?;
    Ok((api_url(api, gossip), peers))
}

/// How long a clean stop waits for the events still queued to be written (a crash loses them).
pub(crate) const EVENTS_FLUSH: Duration = Duration::from_secs(5);

/// How long a clean stop waits for the chart history still held to be written (a crash loses up
/// to a minute of it).
const HISTORY_FLUSH: Duration = Duration::from_secs(5);

/// Runs every pipeline until SIGTERM, SIGINT or a shutdown through the API. A leave through the
/// API leaves the cluster first and keeps the process up (D-M9a.8).
///
/// # Errors
/// [`Fatal`]: the config is refused, `globals.state` can't be joined, or a task the node can't do
/// without ended on its own ([`Fatal::Ended`], after the hand-off).
pub async fn run(args: RunArgs) -> Result<(), Fatal> {
    let started = SystemTime::now();
    let text = std::fs::read_to_string(&args.config).map_err(|e| {
        Fatal::Config(format!(
            "cannot read config file {}: {e}",
            args.config.display()
        ))
    })?;
    // 1. A first load with a throwaway key: only globals.state and the cluster settings matter.
    let first = load_str(&text, &ProcessEnv, &FingerprintKey::random())
        .map_err(|r| Fatal::Config(render(&r)))?;
    let holder = node_identity(&first.config.globals.cluster, started)
        .map_err(|e| Fatal::Config(e.to_string()))?;
    let logger = Arc::new(
        logging::init(&first.config.globals.log, &holder.node_id, &args).map_err(Fatal::Config)?,
    );
    for w in &first.warnings {
        tracing::warn!("config: {}", line(w));
    }
    // The listener answers from here: live at once, ready once every controller runs.
    let metrics = Metrics::new();
    // The process's memory and CPU every 15 s, for /metrics and the node's page (D-M13b.7).
    let (sampled, process) = watch::channel(ProcessFigures::default());
    let _sampler = tokio::spawn(sample_process(metrics.clone(), sampled));
    let ready = Arc::new(AtomicBool::new(false));
    let node = Arc::new(OnceLock::new());
    let api = &first.config.globals.api;
    let auth = Arc::new(Auth::new(api, &first.config.globals.console));
    let bound = bind(&api.address, api.tls.as_ref())
        .await
        .map_err(|e| match e {
            ServeError::Tls(_) => Fatal::Config(e.to_string()),
            ServeError::Bind { .. } => Fatal::Startup(e.to_string()),
        })?;
    let (stop_http, http_stopped) = oneshot::channel::<()>();
    let mut server = tokio::spawn(bound.serve(
        router(Api {
            metrics: metrics.clone(),
            ready: Arc::clone(&ready),
            node: Arc::clone(&node),
            auth: Arc::clone(&auth),
            app: App::built(),
        }),
        async {
            let _ = http_stopped.await;
        },
    ));
    let buckets = Arc::new(Buckets::new(&first.config.globals));
    let joined = join(&buckets, &holder.node_id, &text, &first.config).await?;
    let config = joined.config;
    logger.apply(&config.globals.log);
    logger.trace(&config.globals.tracing);
    auth.set(&config.globals.api, &config.globals.console);
    tracing::info!(
        node = %holder.node_id,
        incarnation = holder.incarnation,
        pipelines = config.pipelines.len(),
        "joined the cluster"
    );

    // The cluster's events (Admin_Console §6): recorded from here, expired on every node.
    let events = Arc::new(Events::new(joined.globals.clone()));
    // The node's live messages (M13f): what its open streams send.
    let feed = Feed::new();
    let (recorder, _writer) =
        Recorder::start(Arc::clone(&events), &holder.node_id, metrics.clone(), &feed);
    let (retention, kept) = watch::channel(config.globals.console.events.retention);
    let _expiry = tokio::spawn(expire_events(Arc::clone(&events), kept));
    // The chart history (Admin_Console §7): sampled once the controllers run, expired on every
    // node.
    let charts = Arc::new(Charts::new(joined.globals.clone()));
    let (history_retention, history_kept) =
        watch::channel(config.globals.console.history.retention);
    let _history_expiry = tokio::spawn(expire_history(Arc::clone(&charts), history_kept));
    let c = &config.globals.cluster;
    let docs = Arc::clone(&buckets);
    let docs: Arc<DocsFn> = Arc::new(move |p| docs.pipeline_docs(p).map_err(|e| e.to_string()));
    let fingerprints = FingerprintKey::from_bytes(joined.fingerprint_key);
    let factory = Arc::new(Factory::new(&config.globals).map_err(Fatal::Config)?);
    let deps = ControllerDeps {
        leases: Leases::new(joined.globals.clone()),
        removals: Removals::new(joined.globals.clone()),
        removed: removed_pipelines(
            ConfigGenerations::new(joined.globals.clone()),
            Arc::new(ProcessEnv),
            fingerprints,
            Arc::clone(&docs),
        ),
        holder,
        factory: Arc::clone(&factory) as _,
        metrics: metrics.clone(),
        settings: settings(&config),
        recorder: recorder.clone(),
        starts: Arc::new(Semaphore::new(
            usize::try_from(c.max_concurrent_takeovers).unwrap_or(usize::MAX),
        )),
        handoffs: Arc::new(Semaphore::new(
            usize::try_from(c.max_concurrent_handoffs).unwrap_or(usize::MAX),
        )),
    };
    let mut pipelines = Vec::new();
    for p in config.pipelines.values() {
        pipelines.push((p.clone(), buckets.pipeline_docs(p)?));
    }
    // The gossip (Clustering §2–§3): joining until a peer answers, then active.
    let m = &c.memberlist;
    let bind: Vec<SocketAddr> = m
        .bind_addr
        .iter()
        .map(|ip| SocketAddr::new(*ip, m.bind_port))
        .collect();
    let (udp, inbox) = Udp::bind(&bind)
        .await
        .map_err(|e| Fatal::Startup(e.to_string()))?;
    let addr = advertise(m, &interfaces())
        .await
        .map_err(|e| Fatal::Config(e.to_string()))?;
    let mut own = udp.local_addrs();
    own.push(addr);
    let (advertised, peers) = own_api(&first.config, &deps.holder.node_id, addr.ip())?;
    let me = NodeIdentity {
        node_id: deps.holder.node_id.clone(),
        incarnation: deps.holder.incarnation,
        rev: 0,
        addr,
        meta: NodeMeta {
            phase: Phase::Joining,
            config_generation: joined.generation.doc.generation,
            build: env!("CARGO_PKG_VERSION").to_owned(),
            api_url: advertised,
            file_hash: file_hash(&fingerprints, &text),
        },
    };
    let key = GossipKey::derive(&joined.fingerprint_key);
    let gossip = Gossip::start(me, key, GossipSettings::new(m), Arc::new(udp), inbox);
    tracing::info!(%addr, bound = ?bind, "gossip started");
    gossip.report_to(metrics.clone());
    // The file's hash, keyed, gossiped again when the file changes under the node (D-M13b.3).
    let _file = tokio::spawn(watch_file(
        args.config.clone(),
        fingerprints,
        file_hash(&fingerprints, &text),
        gossip.advertiser(),
    ));
    // Joins, suspicions and departures, each recorded by one node (Admin_Console §6).
    let _membership = tokio::spawn(record_members(recorder.clone(), gossip.members()));
    let seeds = Seeds::new(c);
    let seeded = !seeds.is_empty();
    let discovery = discover(seeds, own, gossip.announcer(), gossip.members());
    join_gossip(&gossip, seeded).await;
    let reconciler = ClusterReconciler::start(
        pipelines,
        &deps,
        gossip.members(),
        ReconcilerSettings::new(c),
    );
    let (stop_history, history_stop) = oneshot::channel();
    let history = tokio::spawn(sample_history(
        Sampler::new(
            Arc::clone(&charts),
            &deps.holder.node_id,
            deps.holder.incarnation,
        ),
        reconciler.watch_statuses(),
        process.clone(),
        metrics.clone(),
        feed.clone(),
        history_stop,
    ));
    // Each newer config generation, this node's reloads included (Clustering §9).
    let (log, reloaded_auth) = (Arc::clone(&logger), Arc::clone(&auth));
    let coordinator = Arc::new(ConfigCoordinator::start(
        config.clone(),
        joined.generation,
        CoordinatorDeps {
            generations: ConfigGenerations::new(joined.globals.clone()),
            removals: deps.removals.clone(),
            env: Arc::new(ProcessEnv),
            key: fingerprints,
            node_id: deps.holder.node_id.clone(),
            docs: Arc::clone(&docs),
            factory: Arc::clone(&deps.factory),
            reloader: reconciler.reloader(),
            advertiser: gossip.advertiser(),
            metrics: metrics.clone(),
            globals: Arc::new(move |g| {
                log.apply(&g.log);
                log.trace(&g.tracing);
                reloaded_auth.set(&g.api, &g.console);
                factory.reload(g);
                retention.send_replace(g.console.events.retention);
                history_retention.send_replace(g.console.history.retention);
            }),
            recorder: recorder.clone(),
        },
        gossip.members(),
        c.lease_renewal_interval,
    ));
    let (control, asked) = Control::new();
    let _ = node.set(Node {
        coordinator: Arc::clone(&coordinator),
        members: gossip.members(),
        file: args.config.clone(),
        docs,
        leases: deps.leases.clone(),
        removals: deps.removals.clone(),
        control,
        validates: Arc::new(RateLimit::validate()),
        recorder: recorder.clone(),
        denials: Arc::new(RateLimit::denials()),
        events: Arc::clone(&events),
        // Another node's detail and actions, asked with the caller's own credentials (D-M13b.4).
        peers,
        process,
        gossip: gossip.figures(),
        ended_jobs: Arc::default(),
        // The pipelines this node runs: their live figures are answered here (Admin_Console §4).
        statuses: reconciler.watch_statuses(),
        // A table's Delta facts, read by any node on request.
        factory: Arc::clone(&deps.factory),
        lake: Arc::default(),
        charts,
        prometheus: Arc::default(),
        feed: feed.clone(),
    });
    // What the node sends its live streams of its own accord: its pipelines' states and figures.
    let publisher = node.get().cloned().map(|n| tokio::spawn(publish(n)));
    ready.store(true, Ordering::SeqCst);
    // What the node can't do without. One of these gone, the process would look alive and run
    // nothing, or run its pipelines blind: it stops instead (DA-OPS-20).
    let mut vital = first_ended(gossip.ended(), reconciler.ended(), coordinator.ended());
    let mut cluster = Some((gossip, reconciler, discovery));
    let mut stops = Stops::new(Box::pin(shutdown_signal()), asked);
    #[cfg(feature = "e2e-hooks")]
    let _ending = crate::crash::end_on_cue(server.abort_handle());
    let mut ended = None;
    let mut served = false;
    loop {
        let stop = tokio::select! {
            biased;
            stop = stops.next() => stop,
            what = &mut vital => {
                ended = Some(what);
                Stop::Shutdown
            }
            served_to = &mut server => {
                served = true;
                match served_to {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::error!("the API server: {e}"),
                    Err(e) => tracing::error!("the API server's task: {e}"),
                }
                ended = Some("the API server");
                Stop::Shutdown
            }
        };
        if let Some(what) = ended {
            tracing::error!("{}", Fatal::Ended(what));
        }
        if stop == Stop::Run {
            continue;
        }
        if let Some((gossip, reconciler, discovery)) = cluster.take() {
            tracing::info!(
                "leaving the cluster: handing off every pipeline and releasing its lease"
            );
            ready.store(false, Ordering::SeqCst);
            vital = Box::pin(std::future::pending());
            discovery.abort();
            // No generation is adopted during the leave; it hands off what the last one
            // configures.
            coordinator.stop().await;
            let config = coordinator.config().await;
            leave(gossip, reconciler, leave_within(&config)).await;
        }
        if stop == Stop::Shutdown {
            break;
        }
        tracing::info!("left the cluster; the process stays up until it is stopped");
    }
    tracing::info!("shutting down");
    if let Some(p) = publisher {
        p.abort();
    }
    // An open stream would hold the server's stop, which waits for the open requests.
    feed.close();
    let _ = stop_http.send(());
    if !served {
        let _ = server.await;
    }
    // The leave's last events (each lease released) are still queued, and the history's last
    // samples held (each pipeline's chunk ended by the handoff): both written, within a bound.
    let _ = stop_history.send(());
    let (events, history) = tokio::join!(
        recorder.flush(EVENTS_FLUSH),
        tokio::time::timeout(HISTORY_FLUSH, history)
    );
    if !events {
        tracing::warn!(
            "the events still queued weren't written within {EVENTS_FLUSH:?}: the timeline misses them"
        );
    }
    if history.is_err() {
        tracing::warn!(
            "the chart history held wasn't written within {HISTORY_FLUSH:?}: the charts miss it"
        );
    }
    tracing::info!("stopped");
    logger.finish().await;
    match ended {
        Some(what) => Err(Fatal::Ended(what)),
        None => Ok(()),
    }
}

/// The first of the node's cluster tasks to end, by name.
fn first_ended(
    gossip: impl Future<Output = ()> + Send + 'static,
    reconciler: impl Future<Output = ()> + Send + 'static,
    coordinator: impl Future<Output = ()> + Send + 'static,
) -> Pin<Box<dyn Future<Output = &'static str> + Send>> {
    Box::pin(async {
        tokio::select! {
            () = gossip => "the gossip",
            () = reconciler => "the cluster reconciler",
            () = coordinator => "the config watch",
        }
    })
}

/// What stops the process: a signal, or what the API asked. The signal future is built once and
/// kept across the loop's passes, so its listeners live through a leave.
struct Stops {
    signal: Pin<Box<dyn Future<Output = ()> + Send>>,
    asked: watch::Receiver<Stop>,
}

impl Stops {
    fn new(signal: Pin<Box<dyn Future<Output = ()> + Send>>, asked: watch::Receiver<Stop>) -> Self {
        Self { signal, asked }
    }

    async fn next(&mut self) -> Stop {
        // Biased: the signal is polled first, so its listeners are registered by the first call.
        tokio::select! {
            biased;
            () = self.signal.as_mut() => Stop::Shutdown,
            changed = self.asked.changed() => match changed {
                Ok(()) => *self.asked.borrow_and_update(),
                Err(_) => Stop::Shutdown,
            },
        }
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(e) => {
                tracing::warn!("SIGTERM can't be watched ({e}); only SIGINT stops the process");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// A signal that arrives while a leave runs (nothing polls the stops) still stops the process.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_signal_during_a_leave_still_stops_the_process() {
        let (control, asked) = Control::new();
        let mut stops = Stops::new(Box::pin(shutdown_signal()), asked);
        assert!(control.ask(Stop::Leave));
        assert_eq!(stops.next().await, Stop::Leave);
        let status = std::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        // The runtime's driver delivers the signal while nothing listens for it, as during a real leave.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), stops.next()).await,
            Ok(Stop::Shutdown)
        );
    }

    pub(crate) const CONFIG: &str = r#"
config_version: 1
globals:
  cloud: aws
  state: { bucket: app-state, prefix: cluster-a }
  cluster: { lease_duration: 30s, lease_renewal_interval: 10s, drain_timeout: 45s, max_concurrent_takeovers: 2 }
pipelines:
  orders:
    id: orders
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: pw
      postgres: { publication: orders_pub, slot: orders_slot }
    tables:
      include: [public.orders]
    sink:
      type: delta
      bucket: lake
      prefix: shop
      delta: { checkpoint_interval: 20, timestamp_ntz_as: string, merge_memory_limit: 64MiB }
"#;

    pub(crate) fn config() -> ResolvedConfig {
        load_str(
            CONFIG,
            &BTreeMap::new(),
            &FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{}", render(&r)))
        .config
    }

    /// The API a node gossips is its file's, which its listener binds: a generation published
    /// from another node's file names that node's address (config §6.5.1).
    #[test]
    fn the_api_a_node_gossips_is_its_file_s() {
        let gossip: IpAddr = "10.0.0.2".parse().unwrap();
        let mut file = config();
        file.globals.api.address = "0.0.0.0:8081".parse().unwrap();
        let (url, _) = own_api(&file, "node-b", gossip).unwrap();
        assert_eq!(url, "http://10.0.0.2:8081");
        file.globals.api.advertise_url = Some("https://node-b.cdc.ns.svc:8443".into());
        let (url, _) = own_api(&file, "node-b", gossip).unwrap();
        assert_eq!(url, "https://node-b.cdc.ns.svc:8443");
    }

    #[test]
    fn a_report_prints_a_line_per_diagnostic() {
        let r = load_str(
            "config_version: 1\nglobals: { state: { bucket: s } }\npipelines: {}\nbogus: 1\n",
            &BTreeMap::new(),
            &FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_err();
        let text = render(&r);
        assert!(text.starts_with("error "), "{text}");
        assert!(text.contains("bogus"), "{text}");
    }

    #[test]
    fn a_leave_waits_a_drain_timeout_a_hand_off_round_and_two_renewals() {
        let mut c = config();
        // One pipeline, two hand-offs at a time: one round of 45 s, and 2 × 10 s.
        assert_eq!(leave_within(&c), Duration::from_secs(65));
        let orders = c.pipelines["orders"].clone();
        for id in ["a", "b", "c", "d", "e"] {
            c.pipelines.insert(id.into(), orders.clone());
        }
        // Six pipelines, two at a time: three rounds; four at a time: two.
        assert_eq!(leave_within(&c), Duration::from_secs(3 * 45 + 20));
        c.globals.cluster.max_concurrent_handoffs = 4;
        assert_eq!(leave_within(&c), Duration::from_secs(2 * 45 + 20));
    }

    #[test]
    fn the_controllers_take_the_cluster_timings() {
        let s = settings(&config());
        assert_eq!(s.timing.duration, Duration::from_secs(30));
        assert_eq!(s.timing.renewal_interval, Duration::from_secs(10));
        assert_eq!(s.drain_timeout, Duration::from_secs(45));
    }
}
