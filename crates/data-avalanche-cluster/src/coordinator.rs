//! The config coordinator (Clustering §9): the config generation this node runs. It adopts each
//! newer generation published to `globals.state`, which a member's gossiped generation announces
//! or its poll finds, and a reload publishes the node's file as the next generation. Each node
//! resolves a generation's text in its own environment and applies the difference to its own
//! controllers (config §12); nothing is proxied.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use data_avalanche_config::{
    ConfigDiff, Env, FingerprintKey, Fingerprints, Globals, MaskError, Mutability, Pipeline,
    PipelineChange, Report, ResolvedConfig, WrittenDiff, diff, diff_with, diff_written,
    load_posted_str, load_str, mask_secrets, text_fingerprint,
};
use data_avalanche_core::TableRef;
use data_avalanche_state::{
    Actor, ConfigGeneration, ConfigGenerations, EventSeverity, GENERATION_KEY, GenerationDoc,
    GenerationRecord, PipelineDocs, RemovalDoc, Removals, StateError, Versioned, config_hash,
};
use data_avalanche_telemetry::Metrics;
use jiff::Timestamp;
use thiserror::Error;
use tokio::sync::{Mutex, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;

use crate::{
    Advertiser, Configured, CurrentPipeline, Members, PipelineReload, Recorder, Reload, Reloader,
    RemovedPipelines, ResolveError, Resolved, WorkerFactory,
};

/// A reload re-reads the generation and tries again this many times when another node publishes
/// first.
pub const PUBLISH_ATTEMPTS: u32 = 5;

/// A pipeline's state documents, at its state location (config §10).
pub type DocsFn = dyn Fn(&Pipeline) -> Result<PipelineDocs, String> + Send + Sync;

/// What the coordinator works with.
#[derive(Clone)]
pub struct CoordinatorDeps {
    pub generations: ConfigGenerations,
    /// The removal tombstones: a generation that removes a pipeline records one first
    /// (DA-OPS-9).
    pub removals: Removals,
    /// This node's environment: each generation's text is resolved in it.
    pub env: Arc<dyn Env + Send + Sync>,
    /// The anchor's: the running config was loaded with it, and both sides of a diff must be.
    pub key: FingerprintKey,
    /// The node that publishes (`written_by`).
    pub node_id: String,
    pub docs: Arc<DocsFn>,
    /// Builds a pipeline's source for the table-set check (config §1.2).
    pub factory: Arc<dyn WorkerFactory>,
    pub reloader: Reloader,
    pub advertiser: Advertiser,
    pub metrics: Metrics,
    /// What a generation's globals change outside the cluster: the binary's log filter and the
    /// API's auth.
    pub globals: Arc<dyn Fn(&Globals) + Send + Sync>,
    /// Where a publish, and a generation this node can't apply, are recorded (Admin_Console §6).
    pub recorder: Recorder,
}

impl Debug for CoordinatorDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoordinatorDeps")
            .field("node_id", &self.node_id)
            .finish_non_exhaustive()
    }
}

/// Who asked for a reload, and why: the published generation's record keeps them
/// (Admin_Console §4 Config). Both are none for a reload nobody asked for through the API.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Attribution {
    pub by: Option<Actor>,
    pub note: Option<String>,
}

/// Whether a reload may publish a change to a field only a process restart applies (config
/// §1.2, V-061; DA-OPS-12).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartFields {
    /// Refused, naming the field.
    Refuse,
    /// Published: every node applies the generation's other changes at once, and the field at
    /// its next start, when it adopts the generation (`POST /v1/config/reload?restart=accept`).
    Accept,
}

/// A reload's outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reloaded {
    /// The generation the cluster runs now.
    pub generation: u64,
    /// False when the file's text is that generation's already: nothing was published.
    pub published: bool,
    /// The fields this node applies at its next start ([`ConfigCoordinator::restart_pending`]).
    pub restart_pending: Vec<String>,
}

/// What a reload would do here ([`ConfigCoordinator::check`]).
#[derive(Debug, Clone)]
pub struct Checked {
    /// The generation the changes are against: the one this node runs.
    pub generation: u64,
    /// The text's warnings.
    pub warnings: Report,
    pub changes: ConfigDiff,
}

/// Why a reload published nothing.
#[derive(Debug, Error)]
pub enum ReloadError {
    /// The file doesn't load.
    #[error("the config is invalid")]
    Invalid(Report),
    /// A field only a process restart applies changed (V-061, config §1.2).
    #[error("the config changes a field only a process restart applies")]
    Rejected(Report),
    /// A generation was published since the check the reload named (`against`).
    #[error("generation {generation} was published since the check")]
    Moved {
        /// The generation the cluster runs.
        generation: u64,
    },
    /// Other nodes published first, every time.
    #[error("other nodes published {PUBLISH_ATTEMPTS} times while this reload tried")]
    Contended,
    /// `globals.state` couldn't be read or written.
    #[error("the config generation: {0}")]
    State(#[from] StateError),
    /// The node is shutting down.
    #[error("the node is shutting down")]
    Stopped,
}

/// The generation this node runs.
struct Running {
    /// The config the process started with: its restart-only fields are the ones in force.
    started: ResolvedConfig,
    config: ResolvedConfig,
    generation: Versioned<GenerationDoc>,
    /// A newer generation this node couldn't apply: logged once, tried again at each poll.
    failed: Option<u64>,
    /// [`ConfigCoordinator::stop`] ran: nothing is adopted or published any more.
    stopped: bool,
}

struct Inner {
    deps: CoordinatorDeps,
    /// One adoption or reload at a time.
    running: Mutex<Running>,
    applied: watch::Sender<u64>,
    /// Each generation's text fingerprint ([`ConfigCoordinator::generation_fingerprint`]), by its
    /// text's plain hash: a snapshot never changes, so each is read once.
    fingerprints: StdMutex<BTreeMap<String, String>>,
    /// Each generation's masked text ([`ConfigCoordinator::mask_generation`]), by its text's
    /// plain hash, at most [`MASKED_KEPT`].
    masked: StdMutex<BTreeMap<String, Result<String, MaskError>>>,
}

/// How many generations' masked texts the coordinator keeps.
pub const MASKED_KEPT: usize = 64;

/// The node's config generation at run time. Dropped, it stops watching.
#[derive(Debug)]
pub struct ConfigCoordinator {
    inner: Arc<Inner>,
    stop: watch::Sender<bool>,
    task: StdMutex<Option<JoinHandle<()>>>,
    /// Its sender goes with the task.
    watching: watch::Receiver<()>,
}

impl Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("applied", &*self.applied.borrow())
            .finish_non_exhaustive()
    }
}

impl Drop for ConfigCoordinator {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().unwrap_or_else(PoisonError::into_inner) {
            task.abort();
        }
    }
}

impl ConfigCoordinator {
    /// Runs `config`, `generation`'s text as loaded with the anchor's key, and watches for newer
    /// generations: every `poll`, and whenever a member gossips one newer than this node's.
    pub fn start(
        config: ResolvedConfig,
        generation: Versioned<GenerationDoc>,
        deps: CoordinatorDeps,
        members: watch::Receiver<Members>,
        poll: Duration,
    ) -> Self {
        let n = generation.doc.generation;
        deps.metrics.set_config_generation(n);
        let inner = Arc::new(Inner {
            deps,
            running: Mutex::new(Running {
                started: config.clone(),
                config,
                generation,
                failed: None,
                stopped: false,
            }),
            applied: watch::channel(n).0,
            fingerprints: StdMutex::default(),
            masked: StdMutex::default(),
        });
        let (stop, stopped) = watch::channel(false);
        let (alive, watching) = watch::channel(());
        let watch = watch_generations(Arc::clone(&inner), members, poll, stopped);
        let task = tokio::spawn(async move {
            let _alive = alive;
            watch.await;
        });
        Self {
            inner,
            stop,
            task: StdMutex::new(Some(task)),
            watching,
        }
    }

    /// Ends once the watch for newer generations has ended, on its own or through a stop: the
    /// node would run its config for ever.
    pub fn ended(&self) -> impl Future<Output = ()> + Send + 'static {
        crate::closed(self.watching.clone())
    }

    /// The generation this node runs.
    pub fn applied(&self) -> u64 {
        *self.inner.applied.borrow()
    }

    /// The generation this node runs: its number, its text's hash, who wrote it and when.
    pub async fn generation(&self) -> GenerationDoc {
        self.inner.running.lock().await.generation.doc.clone()
    }

    /// The cluster's config generations in `globals.state`: their records and texts.
    pub fn generations(&self) -> &ConfigGenerations {
        &self.inner.deps.generations
    }

    /// `text`, a generation's, with its secrets masked under the cluster's fingerprint key and
    /// its comments shown empty ([`mask_secrets`]).
    ///
    /// # Errors
    /// [`MaskError`]: the text isn't shown.
    pub fn mask(&self, text: &str) -> Result<String, MaskError> {
        mask_secrets(text, &self.inner.deps.key)
    }

    /// [`Self::mask`] of a generation's `text`, whose plain hash is `hash`: made on a blocking
    /// thread (a long text takes a while to tell its comments from its content), then kept, as a
    /// snapshot never changes.
    ///
    /// # Errors
    /// [`MaskError`]: the text isn't shown.
    pub async fn mask_generation(&self, hash: &str, text: String) -> Result<String, MaskError> {
        let kept = self
            .inner
            .masked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(hash)
            .cloned();
        if let Some(masked) = kept {
            return masked;
        }
        let key = self.inner.deps.key;
        let masked = match tokio::task::spawn_blocking(move || mask_secrets(&text, &key)).await {
            Ok(m) => m,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => return Err(MaskError::Interrupted),
        };
        let mut all = self
            .inner
            .masked
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if all.len() >= MASKED_KEPT {
            all.pop_first();
        }
        all.insert(hash.to_owned(), masked.clone());
        masked
    }

    /// What differs between two generations' texts as written, secrets masked under the
    /// cluster's fingerprint key ([`diff_written`]).
    ///
    /// # Errors
    /// [`MaskError::Parse`]: a text isn't a config.
    pub fn diff_written(&self, from: &str, to: &str) -> Result<WrittenDiff, MaskError> {
        diff_written(from, to, &self.inner.deps.key)
    }

    /// `text`'s fingerprint under the cluster's key ([`text_fingerprint`], `blake3:<64 hex>`):
    /// what the API shows of a config text in place of its plain hash, which a viewer could check
    /// a guessed secret of a masked text against (Admin_Console §4 Config).
    pub fn fingerprint(&self, text: &str) -> String {
        text_fingerprint(&self.inner.deps.key, text)
    }

    /// [`Self::fingerprint`] of generation `generation`'s text, whose plain hash is `hash`: read
    /// from its snapshot the first time, then kept.
    ///
    /// # Errors
    /// The snapshot can't be read, or doesn't match `hash`.
    pub async fn generation_fingerprint(
        &self,
        generation: u64,
        hash: &str,
    ) -> Result<String, StateError> {
        let kept = |f: &StdMutex<BTreeMap<String, String>>| {
            f.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(hash)
                .cloned()
        };
        if let Some(fp) = kept(&self.inner.fingerprints) {
            return Ok(fp);
        }
        let text = self.inner.deps.generations.text(generation, hash).await?;
        let fp = self.fingerprint(&text);
        self.inner
            .fingerprints
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(hash.to_owned(), fp.clone());
        Ok(fp)
    }

    /// The config this node runs: its generation's text as resolved here.
    pub async fn config(&self) -> ResolvedConfig {
        self.inner.running.lock().await.config.clone()
    }

    /// The generation `globals.state` names now, `None` before the first bootstrap.
    ///
    /// # Errors
    /// The pointer or its snapshot can't be read.
    pub async fn latest(&self) -> Result<Option<u64>, StateError> {
        Ok(self
            .inner
            .deps
            .generations
            .current()
            .await?
            .map(|g| g.pointer.doc.generation))
    }

    /// A reload (Clustering §9.2, config §12.1): `text`, the node's file read again, is checked
    /// against the generation the cluster runs (adopted first when newer), published as the
    /// next one, and applied here; the others adopt it from `globals.state`. The text of the
    /// generation itself is published again when what it resolves to here changed (a `${VAR}`,
    /// a credentials file): every node resolves it anew.
    ///
    /// A change to a field only a process restart applies is refused unless `restart` is
    /// [`RestartFields::Accept`] (DA-OPS-12).
    ///
    /// # Errors
    /// [`ReloadError`]: nothing was published.
    pub async fn reload(
        &self,
        text: &str,
        restart: RestartFields,
    ) -> Result<Reloaded, ReloadError> {
        self.reload_as(text, restart, Attribution::default(), None)
            .await
    }

    /// [`Self::reload`], the generation it publishes recorded as `asked`'s: who and why, with
    /// what it changed (`config/history/<generation>.json`). The record is written after the
    /// pointer; a failure to write it is logged, and the generation stands.
    ///
    /// With `against`, the generation a check was against (D-M16d.11), the reload publishes
    /// only when the cluster still runs it: a newer generation, adopted first, refuses it with
    /// [`ReloadError::Moved`]. The publish is conditional, so a generation another node
    /// publishes in the last moment sends the loop round again, and the loop refuses.
    ///
    /// # Errors
    /// As [`Self::reload`], and [`ReloadError::Moved`].
    pub async fn reload_as(
        &self,
        text: &str,
        restart: RestartFields,
        asked: Attribution,
        against: Option<u64>,
    ) -> Result<Reloaded, ReloadError> {
        let d = &self.inner.deps;
        let mut running = self.inner.running.lock().await;
        if running.stopped {
            return Err(ReloadError::Stopped);
        }
        let new = load_str(text, &*d.env, &d.key)
            .map_err(ReloadError::Invalid)?
            .config;
        for _ in 0..PUBLISH_ATTEMPTS {
            let current = d
                .generations
                .current()
                .await?
                .ok_or_else(|| StateError::Corrupt {
                    key: GENERATION_KEY.to_owned(),
                    kind: "config generation",
                    reason: "missing, though this node started from one".to_owned(),
                })?;
            let n = current.pointer.doc.generation;
            if n > running.generation.doc.generation {
                self.inner.adopt(&mut running, current.clone()).await;
            }
            if let Some(against) = against
                && n != against
            {
                return Err(ReloadError::Moved { generation: n });
            }
            let changes = diff(&running.config, &new, &|_, _| None);
            if changes.is_rejected()
                && (restart == RestartFields::Refuse || !changes.fixed().is_empty())
            {
                return Err(ReloadError::Rejected(changes.report));
            }
            if config_hash(text) == current.pointer.doc.hash && changes.is_empty() {
                return Ok(Reloaded {
                    generation: n,
                    published: false,
                    restart_pending: running.restart_pending(),
                });
            }
            match d
                .generations
                .publish(&current.pointer, text, &d.node_id, Timestamp::now())
                .await
            {
                Ok(published) => {
                    let generation = published.pointer.doc.generation;
                    tracing::info!(generation, "published config generation {generation}");
                    let record = GenerationRecord {
                        generation,
                        hash: published.pointer.doc.hash.clone(),
                        node: d.node_id.clone(),
                        at: published.pointer.doc.written_at,
                        by: asked.by.clone(),
                        note: asked.note.clone(),
                        summary: Some(summary(&changes)),
                    };
                    if let Err(e) = d.generations.record(&record).await {
                        tracing::warn!(generation, "config generation {generation}'s record: {e}");
                    }
                    let who = asked.by.as_ref().map_or_else(
                        || d.node_id.clone(),
                        |a| format!("{} on {}", a.name, d.node_id),
                    );
                    let mut e = d.recorder.event(
                        "config.published",
                        EventSeverity::Info,
                        format!(
                            "config generation {generation} published by {who}: {}",
                            summary(&changes)
                        ),
                    );
                    e.object = Some(generation.to_string());
                    e.actor = asked.by;
                    d.recorder.record(e);
                    self.inner.adopt(&mut running, published).await;
                    return Ok(Reloaded {
                        generation,
                        published: true,
                        restart_pending: running.restart_pending(),
                    });
                }
                // Another node published first, or the outcome is unknown: read again.
                Err(e) if e.is_race() => {}
                Err(e) => return Err(e.into()),
            }
        }
        Err(ReloadError::Contended)
    }

    /// What a reload of `text` would change on this node, nothing published (`POST
    /// /v1/config/validate`): the text loaded in this node's environment and diffed against
    /// the generation this node runs, which may lag the cluster's ([`Checked::generation`]
    /// says which it was). A table-pattern change counts as a restart here; the reload's
    /// adoption asks the source whether the table set changed (config §1.2). An adoption or a
    /// reload isn't held up by it: the running config is copied, and the lock let go.
    /// A secret or a file that differs only by its value counts as a change. This is for the
    /// node's own file; a text a caller supplies goes through [`Self::check_posted`], the only
    /// path that ignores fingerprints.
    ///
    /// # Errors
    /// `Invalid`, `Rejected` or `Stopped`, as a reload's.
    pub async fn check(&self, text: &str) -> Result<Checked, ReloadError> {
        self.check_with(text, Fingerprints::Compared, false).await
    }

    /// [`Self::check`] for a text a caller supplies (`POST /v1/config/validate` with a body):
    /// secrets are not compared with the running ones, so that the check doesn't tell whether a
    /// guess is the running secret, and a pipeline's `id` is taken as written
    /// ([`load_posted_str`]), so that a `${VAR}` in it can't read this node's environment
    /// through the answer, which names a pipeline by its id.
    ///
    /// # Errors
    /// `Invalid`, `Rejected` or `Stopped`, as a reload's.
    pub async fn check_posted(&self, text: &str) -> Result<Checked, ReloadError> {
        self.check_with(text, Fingerprints::Ignored, true).await
    }

    async fn check_with(
        &self,
        text: &str,
        fingerprints: Fingerprints,
        posted: bool,
    ) -> Result<Checked, ReloadError> {
        let d = &self.inner.deps;
        let (config, generation) = {
            let running = self.inner.running.lock().await;
            if running.stopped {
                return Err(ReloadError::Stopped);
            }
            (running.config.clone(), running.generation.doc.generation)
        };
        let loaded = if posted {
            load_posted_str(text, &*d.env, &d.key)
        } else {
            load_str(text, &*d.env, &d.key)
        }
        .map_err(ReloadError::Invalid)?;
        let changes = diff_with(&config, &loaded.config, &|_, _| None, fingerprints);
        if changes.is_rejected() {
            return Err(ReloadError::Rejected(changes.report));
        }
        let mut warnings = Report::default();
        for w in loaded.warnings {
            warnings.push(w);
        }
        Ok(Checked {
            generation,
            warnings,
            changes,
        })
    }

    /// The restart-only fields the generation this node runs changed since the process started
    /// (DA-OPS-12): a published `?restart=accept` reload, or a per-node `${VAR}`. They take
    /// effect when the node starts again.
    pub async fn restart_pending(&self) -> Vec<String> {
        self.inner.running.lock().await.restart_pending()
    }

    /// Stops watching, after the adoption or reload under way: none follows, and a reload is
    /// [`ReloadError::Stopped`].
    pub async fn stop(&self) {
        self.inner.running.lock().await.stopped = true;
        self.stop.send_replace(true);
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

impl Running {
    fn restart_pending(&self) -> Vec<String> {
        diff(&self.started, &self.config, &|_, _| None)
            .globals
            .into_iter()
            .filter(|f| f.class == Mutability::Proc)
            .map(|f| f.path)
            .collect()
    }
}

impl Inner {
    /// Applies generation `g` (config §12): a generation that doesn't load here isn't, and this
    /// node runs on what it runs. A change to a restart-only field is the next start's
    /// (DA-OPS-12): the rest applies now, and the node says what waits for its restart.
    async fn adopt(&self, running: &mut Running, g: ConfigGeneration) {
        let d = &self.deps;
        let n = g.pointer.doc.generation;
        let refused = |running: &mut Running, why: String| {
            if running.failed != Some(n) {
                tracing::error!(
                    generation = n,
                    "config generation {n} can't be applied on this node, which runs {}: {why}",
                    running.generation.doc.generation
                );
                let mut e = d.recorder.event(
                    "config.refused",
                    EventSeverity::Error,
                    format!(
                        "{} can't apply config generation {n}, and runs {}: {why}",
                        d.node_id, running.generation.doc.generation
                    ),
                );
                e.object = Some(n.to_string());
                d.recorder.record(e);
            }
            running.failed = Some(n);
        };
        let new = match load_str(&g.text, &*d.env, &d.key) {
            Ok(loaded) => loaded.config,
            Err(report) => return refused(running, lines(&report)),
        };
        let sets = table_sets(&d.factory, &running.config, &new).await;
        let changes = diff(&running.config, &new, &|_, p| {
            sets.get(&p.id).copied().flatten()
        });
        // A field no restart changes in a running cluster (where its state lives, the anchor's
        // values) is never adopted: a reload refuses to publish one, so it came from elsewhere.
        let fixed = changes.fixed();
        if !fixed.is_empty() {
            return refused(
                running,
                format!(
                    "it changes {}, which no restart changes in a running cluster",
                    fixed.join(", ")
                ),
            );
        }
        let pipelines = match self.pipelines(&new, &changes) {
            Ok(pipelines) => pipelines,
            Err(why) => return refused(running, why),
        };
        // The removals' tombstones go first: a removal is torn down by whichever node can, and
        // what takes a removed pipeline's place waits for it, even if this node stops now.
        for change in &pipelines {
            if let PipelineReload::Remove(id) = change {
                let tombstone = RemovalDoc {
                    pipeline_id: id.clone(),
                    generation: running.generation.doc.generation,
                    hash: running.generation.doc.hash.clone(),
                    removed_at: Timestamp::now(),
                    done_at: None,
                    records: 0,
                };
                if let Err(e) = d.removals.record(&tombstone).await {
                    return refused(running, format!("the removal of {id} isn't recorded: {e}"));
                }
            }
        }
        d.reloader.apply(Reload {
            pipelines,
            cluster: new.globals.cluster.clone(),
            attention: new.globals.console.attention,
        });
        (d.globals)(&new.globals);
        d.advertiser.set_config_generation(n);
        d.metrics.set_config_generation(n);
        tracing::info!(
            generation = n,
            "applied config generation {n}: {}",
            summary(&changes)
        );
        running.config = new;
        running.generation = g.pointer;
        running.failed = None;
        let pending = running.restart_pending();
        if changes.is_rejected() && !pending.is_empty() {
            tracing::warn!(
                generation = n,
                "config generation {n} changes fields this node applies at its next start: {}",
                pending.join(", ")
            );
        }
        self.applied.send_replace(n);
    }

    /// The reconciler's share of a diff: each pipeline added (with its state documents),
    /// removed, changed in place, or restarted (with its documents, which may have moved).
    fn pipelines(
        &self,
        new: &ResolvedConfig,
        changes: &ConfigDiff,
    ) -> Result<Vec<PipelineReload>, String> {
        let by_id = |id: &str| {
            new.pipelines
                .values()
                .find(|p| p.id == id)
                .cloned()
                .ok_or_else(|| format!("pipeline id {id} isn't in the generation"))
        };
        let docs = |p: &Pipeline| (self.deps.docs)(p);
        changes
            .pipelines
            .iter()
            .map(|change| {
                Ok(match change {
                    PipelineChange::Added { id, .. } => {
                        let p = by_id(id)?;
                        let d = docs(&p)?;
                        PipelineReload::Add(p, d)
                    }
                    PipelineChange::Removed { id, .. } => PipelineReload::Remove(id.clone()),
                    PipelineChange::Modified {
                        id, restart: true, ..
                    } => {
                        let p = by_id(id)?;
                        let d = docs(&p)?;
                        PipelineReload::Restart(p, d)
                    }
                    PipelineChange::Modified { id, .. } => PipelineReload::Reconfigure(by_id(id)?),
                })
            })
            .collect()
    }
}

/// A removal tombstone's pipeline, from the text of the generation it names, loaded in `env`
/// with the anchor's `key`, and its state documents (`docs`); and an id's pipeline in the
/// generation `globals.state` names now, loaded the same way.
pub fn removed_pipelines(
    generations: ConfigGenerations,
    env: Arc<dyn Env + Send + Sync>,
    key: FingerprintKey,
    docs: Arc<DocsFn>,
) -> RemovedPipelines {
    let configured = {
        let (generations, env) = (generations.clone(), Arc::clone(&env));
        Arc::new(move |id: String| {
            let (generations, env) = (generations.clone(), Arc::clone(&env));
            Box::pin(async move {
                let g = generations
                    .current()
                    .await
                    .map_err(|e| ResolveError::Unread(e.to_string()))?
                    .ok_or_else(|| {
                        ResolveError::Unread("no config generation is published".to_owned())
                    })?;
                let config = load_str(&g.text, &*env, &key)
                    .map_err(|report| ResolveError::Invalid(lines(&report)))?
                    .config;
                Ok(CurrentPipeline {
                    generation: g.pointer.doc.generation,
                    hash: g.pointer.doc.hash,
                    pipeline: config.pipelines.into_values().find(|p| p.id == id),
                })
            }) as Configured
        })
    };
    let removed = Arc::new(move |doc: RemovalDoc| {
        let (generations, env, docs) = (generations.clone(), Arc::clone(&env), Arc::clone(&docs));
        Box::pin(async move {
            let text = generations
                .text(doc.generation, &doc.hash)
                .await
                .map_err(|e| ResolveError::Unread(e.to_string()))?;
            let config = load_str(&text, &*env, &key)
                .map_err(|report| ResolveError::Invalid(lines(&report)))?
                .config;
            let pipeline = config
                .pipelines
                .into_values()
                .find(|p| p.id == doc.pipeline_id)
                .ok_or_else(|| {
                    ResolveError::Invalid(format!(
                        "generation {} has no pipeline {}",
                        doc.generation, doc.pipeline_id
                    ))
                })?;
            let d = docs(&pipeline).map_err(ResolveError::Invalid)?;
            Ok((pipeline, d))
        }) as Resolved
    });
    RemovedPipelines {
        removed,
        configured,
    }
}

/// A report's errors, a line each, for the log.
fn lines(report: &Report) -> String {
    report
        .errors
        .iter()
        .map(|d| format!("{} at {}: {}", d.rule, d.path, d.message))
        .collect::<Vec<_>>()
        .join("; ")
}

/// What a generation changed, in a few words.
fn summary(changes: &ConfigDiff) -> String {
    let mut added = 0;
    let mut removed = 0;
    let mut changed = 0;
    let mut restarted = 0;
    for c in &changes.pipelines {
        match c {
            PipelineChange::Added { .. } => added += 1,
            PipelineChange::Removed { .. } => removed += 1,
            PipelineChange::Modified { restart, .. } => {
                changed += 1;
                restarted += usize::from(*restart);
            }
        }
    }
    format!(
        "{added} pipelines added, {removed} removed, {changed} changed ({restarted} restarted), {} global fields",
        changes.globals.len()
    )
}

/// For each pipeline whose `tables.include` or `tables.exclude` changed: whether its resolved
/// table set changed, as its source answers now (config §1.2). `None` when either side can't be
/// resolved: a restart, which is always safe.
async fn table_sets(
    factory: &Arc<dyn WorkerFactory>,
    old: &ResolvedConfig,
    new: &ResolvedConfig,
) -> BTreeMap<String, Option<bool>> {
    let mut out = BTreeMap::new();
    for p in new.pipelines.values() {
        let Some(o) = old.pipelines.values().find(|o| o.id == p.id) else {
            continue;
        };
        if o.tables.include == p.tables.include && o.tables.exclude == p.tables.exclude {
            continue;
        }
        let changed = match (resolved(factory, o).await, resolved(factory, p).await) {
            (Some(before), Some(after)) => Some(before != after),
            _ => None,
        };
        out.insert(p.id.clone(), changed);
    }
    out
}

/// [`source_tables`] in a task of its own: this runs in the config watch, and a panic in the
/// source's code there would stop the node (DA-OPS-20). Dropped, it ends the task.
async fn resolved(factory: &Arc<dyn WorkerFactory>, p: &Pipeline) -> Option<BTreeSet<TableRef>> {
    let mut task = JoinSet::new();
    task.spawn(source_tables(Arc::clone(factory), p.clone()));
    match task.join_next().await? {
        Ok(tables) => tables,
        Err(e) => {
            tracing::error!(
                pipeline = %p.name,
                "resolving the pipeline's tables ended abnormally, so the pipeline restarts: {e}"
            );
            None
        }
    }
}

/// The tables `p` names, as its source resolves them now: replicated or halted.
async fn source_tables(factory: Arc<dyn WorkerFactory>, p: Pipeline) -> Option<BTreeSet<TableRef>> {
    let source = factory.build(&p).ok()?.source;
    let t = source.resolve_tables().await.ok()?;
    Some(
        t.tables
            .iter()
            .map(|s| s.table().clone())
            .chain(t.halted.iter().map(|(table, _)| table.clone()))
            .collect(),
    )
}

/// Adopts each newer generation: at every `poll`, and when a member gossips one newer than this
/// node's.
async fn watch_generations(
    inner: Arc<Inner>,
    mut members: watch::Receiver<Members>,
    poll: Duration,
    mut stop: watch::Receiver<bool>,
) {
    let mut tick = tokio::time::interval(poll);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tick.tick().await;
    let mut gossiping = true;
    let mut unread = false;
    loop {
        tokio::select! {
            _ = stop.wait_for(|s| *s) => return,
            _ = tick.tick() => {}
            changed = members.changed(), if gossiping => {
                if changed.is_err() {
                    gossiping = false;
                    continue;
                }
                if members.borrow_and_update().newest_generation() <= *inner.applied.borrow() {
                    continue;
                }
            }
        }
        match inner.deps.generations.current().await {
            Ok(Some(g)) => {
                unread = false;
                let mut running = inner.running.lock().await;
                if !running.stopped && g.pointer.doc.generation > running.generation.doc.generation
                {
                    inner.adopt(&mut running, g).await;
                }
            }
            Ok(None) => unread = false,
            Err(e) => {
                if !unread {
                    tracing::warn!("the config generation can't be read: {e}; read again later");
                }
                unread = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use bytes::Bytes;
    use data_avalanche_config::LogFilter;
    use data_avalanche_state::DocStore;
    use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
    use object_store::memory::InMemory;
    use tokio::sync::mpsc;

    use super::*;
    use crate::test_support::{
        Hub, at, config_text, eventually, gossip_settings, members, pipeline_docs, schema,
    };
    use crate::{Gossip, GossipKey, NodeIdentity, NodeMeta, Parts, Phase};

    /// Each build's source holds the tables its `tables.include` names: `public.*` is `a` and
    /// `b`, `public.<t>` is `t`. One that names `boom` panics as it resolves them. Its builds are
    /// counted.
    #[derive(Debug, Default)]
    struct ByInclude(std::sync::atomic::AtomicUsize);

    impl WorkerFactory for ByInclude {
        fn build(&self, p: &Pipeline) -> Result<Parts, String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let names: Vec<String> = p
                .tables
                .include
                .iter()
                .flat_map(|i| match i.strip_prefix("public.") {
                    Some("*") => vec!["a".to_owned(), "b".to_owned()],
                    Some(t) => vec![t.to_owned()],
                    None => vec![],
                })
                .collect();
            let source =
                data_avalanche_testkit::FakeSource::new(names.iter().map(|t| schema(t)).collect());
            if names.iter().any(|t| t == "boom") {
                source.panic_in(data_avalanche_testkit::Method::ResolveTables);
            }
            Ok(Parts {
                source: Arc::new(source),
                sink: Arc::new(data_avalanche_testkit::MemorySink::new()),
                hooks: Arc::new(data_avalanche_pipeline::NoHooks),
            })
        }
    }

    /// An environment a test changes.
    #[derive(Debug, Default)]
    struct Vars(StdMutex<BTreeMap<String, String>>);

    impl Env for Vars {
        fn var(&self, name: &str) -> Option<String> {
            self.0.lock().unwrap().get(name).cloned()
        }
    }

    impl Vars {
        fn set(&self, name: &str, value: &str) {
            self.0.lock().unwrap().insert(name.into(), value.into());
        }
    }

    /// `globals.state` where another node publishes `next` just before this node's next pointer
    /// update, once armed: that update loses the race.
    #[derive(Debug)]
    struct Racing {
        inner: Arc<dyn VersionedStore>,
        next: StdMutex<Option<String>>,
    }

    impl Racing {
        fn new() -> Arc<Self> {
            let store = ObjectStoreVersioned::new(Arc::new(InMemory::new()), "globals").unwrap();
            Arc::new(Self {
                inner: Arc::new(store),
                next: StdMutex::new(None),
            })
        }

        fn arm(&self, text: &str) {
            *self.next.lock().unwrap() = Some(text.to_owned());
        }
    }

    #[async_trait]
    impl VersionedStore for Racing {
        async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
            self.inner.get(key).await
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
            let next = if key == GENERATION_KEY {
                self.next.lock().unwrap().take()
            } else {
                None
            };
            if let Some(text) = next {
                let other = ConfigGenerations::new(DocStore::new(Arc::clone(&self.inner)));
                let current = other.current().await.unwrap().unwrap();
                other
                    .publish(&current.pointer, &text, "n2", Timestamp::now())
                    .await
                    .unwrap();
            }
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

    /// A lone node `n1` running generation 1 of its text: its reloads go to `reloads`, its
    /// generation to its own gossip, its globals to `globals`; `members` stands in for the
    /// gossip's view, so a test can make a member gossip a generation.
    struct Lone {
        generations: ConfigGenerations,
        removals: Removals,
        vars: Arc<Vars>,
        coordinator: ConfigCoordinator,
        reloads: mpsc::UnboundedReceiver<Reload>,
        gossip: Gossip,
        metrics: Metrics,
        members: watch::Sender<Members>,
        globals: Arc<StdMutex<Vec<Globals>>>,
        /// The timeline, in a store of its own.
        events: Arc<data_avalanche_state::Events>,
    }

    const POLL: Duration = Duration::from_secs(2);

    impl Lone {
        /// The events' kinds and objects once `n` are written (on the test clock).
        async fn recorded(&self, n: usize) -> Vec<(String, Option<String>, String)> {
            for _ in 0..100 {
                let page = self
                    .events
                    .list(&data_avalanche_state::EventQuery {
                        limit: 1000,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                if page.events.len() >= n {
                    return page
                        .events
                        .into_iter()
                        .rev()
                        .map(|(_, e)| (e.kind, e.object, e.text))
                        .collect();
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("fewer than {n} events");
        }
    }

    /// [`start`] on `config_text(ids)`, an empty environment and `globals.state` in memory.
    async fn lone(ids: &[&str]) -> Lone {
        start(&config_text(ids), Vars::default(), Racing::new()).await
    }

    async fn start(text: &str, vars: Vars, store: Arc<dyn VersionedStore>) -> Lone {
        let generations = ConfigGenerations::new(DocStore::new(Arc::clone(&store)));
        let removals = Removals::new(DocStore::new(store));
        let (first, created) = generations
            .bootstrap_or_adopt(text, "n1", Timestamp::now())
            .await
            .unwrap();
        assert!(created);
        let key = FingerprintKey::from_bytes([1; 32]);
        let vars = Arc::new(vars);
        let config = load_str(text, &*vars, &key).unwrap().config;
        let hub = Hub::new();
        let (port, inbox) = hub.port(at(1));
        let me = NodeIdentity {
            node_id: "n1".into(),
            incarnation: 1,
            rev: 0,
            addr: at(1),
            meta: NodeMeta {
                phase: Phase::Active,
                config_generation: 1,
                build: "1.0.0".into(),
                api_url: String::new(),
                file_hash: String::new(),
            },
        };
        let gossip = Gossip::start(
            me,
            GossipKey::derive(&[7; 32]),
            gossip_settings(),
            Arc::new(port),
            inbox,
        );
        let (reloader, reloads) = mpsc::unbounded_channel();
        let metrics = Metrics::new();
        let globals = Arc::new(StdMutex::new(Vec::new()));
        let seen = Arc::clone(&globals);
        let events = Arc::new(data_avalanche_state::Events::new(
            data_avalanche_state::DocStore::new(Arc::new(
                data_avalanche_storage::ObjectStoreVersioned::new(
                    Arc::new(object_store::memory::InMemory::new()),
                    "state",
                )
                .unwrap(),
            )),
        ));
        let deps = CoordinatorDeps {
            generations: generations.clone(),
            removals: removals.clone(),
            env: Arc::clone(&vars) as Arc<dyn Env + Send + Sync>,
            key,
            node_id: "n1".into(),
            docs: Arc::new(|_| Ok(pipeline_docs())),
            factory: Arc::new(ByInclude::default()),
            reloader: Reloader(reloader),
            advertiser: gossip.advertiser(),
            metrics: metrics.clone(),
            globals: Arc::new(move |g| seen.lock().unwrap().push(g.clone())),
            recorder: Recorder::start(
                Arc::clone(&events),
                "n1",
                Metrics::new(),
                &crate::Feed::new(),
            )
            .0,
        };
        let (members_tx, members_rx) =
            watch::channel(members("n1", &[("n1", Phase::Active, false)]));
        let coordinator = ConfigCoordinator::start(config, first.pointer, deps, members_rx, POLL);
        Lone {
            generations,
            removals,
            vars,
            coordinator,
            reloads,
            gossip,
            metrics,
            members: members_tx,
            globals,
            events,
        }
    }

    impl Lone {
        /// Another node publishes `text` on top of the generation `globals.state` names.
        async fn publish_elsewhere(&self, text: &str) -> u64 {
            let current = self.generations.current().await.unwrap().unwrap();
            self.generations
                .publish(&current.pointer, text, "n2", Timestamp::now())
                .await
                .unwrap()
                .pointer
                .doc
                .generation
        }

        /// The next reload the reconciler got.
        async fn reload(&mut self) -> Reload {
            tokio::time::timeout(Duration::from_secs(60), self.reloads.recv())
                .await
                .expect("a reload")
                .expect("the coordinator runs")
        }

        /// The generation the node gossips.
        fn gossiped(&self) -> u64 {
            self.gossip.members().borrow().nodes["n1"]
                .meta
                .config_generation
        }
    }

    fn kinds(r: &Reload) -> Vec<String> {
        r.pipelines
            .iter()
            .map(|p| match p {
                PipelineReload::Add(p, _) => format!("add {}", p.id),
                PipelineReload::Remove(id) => format!("remove {id}"),
                PipelineReload::Reconfigure(p) => format!("reconfigure {}", p.id),
                PipelineReload::Restart(p, _) => format!("restart {}", p.id),
            })
            .collect()
    }

    /// A generation's masked text is made once, off the async workers, and kept by its text's
    /// hash: the second ask of it is the first's answer.
    #[tokio::test]
    async fn a_generation_s_masked_text_is_made_once() {
        let n = lone(&["p"]).await;
        let one = "config_version: 1\npipelines:\n  p:\n    source: { password: first }\n";
        let two = one.replace("first", "second");
        let first = n
            .coordinator
            .mask_generation("blake3:aa", one.to_owned())
            .await
            .unwrap();
        assert!(!first.contains("first"), "{first}");
        assert_eq!(
            n.coordinator
                .mask_generation("blake3:aa", two.clone())
                .await,
            Ok(first.clone()),
            "kept"
        );
        assert_ne!(
            n.coordinator.mask_generation("blake3:bb", two).await,
            Ok(first)
        );
    }

    /// What the API shows of a generation's text is its fingerprint under the cluster's key,
    /// never its plain hash (Admin_Console §4 Config): read once from its snapshot, then kept.
    #[tokio::test(start_paused = true)]
    async fn a_generation_s_fingerprint_is_keyed() {
        let n = lone(&["p"]).await;
        let text = config_text(&["p"]);
        let g = n.coordinator.generation().await;
        let want =
            data_avalanche_config::text_fingerprint(&FingerprintKey::from_bytes([1; 32]), &text);
        assert_eq!(n.coordinator.fingerprint(&text), want);
        assert_eq!(
            n.coordinator
                .generation_fingerprint(1, &g.hash)
                .await
                .unwrap(),
            want
        );
        assert_ne!(want, g.hash, "not the plain hash");
        assert!(
            n.coordinator
                .generation_fingerprint(1, &config_hash("another text"))
                .await
                .is_err(),
            "a hash no snapshot of it has"
        );
    }

    /// A generation another node published is adopted at the next poll: its pipelines' changes
    /// go to the reconciler, the node gossips and shows the new generation.
    #[tokio::test(start_paused = true)]
    async fn a_generation_published_elsewhere_is_adopted_at_the_next_poll() {
        let mut n = lone(&["p", "q"]).await;
        let text = config_text(&["p", "r"]).replace(
            "prefix: p, delta: {}, flush: { seconds: 0 }",
            "prefix: p, delta: {}, flush: { seconds: 0, rows: 5 }",
        );
        assert_eq!(n.publish_elsewhere(&text).await, 2);
        let r = n.reload().await;
        let mut got = kinds(&r);
        got.sort();
        assert_eq!(got, ["add r", "reconfigure p", "remove q"]);
        assert_eq!(n.coordinator.applied(), 2);
        eventually("n1 gossips 2", || n.gossiped() == 2).await;
        assert!(
            n.metrics
                .encode()
                .lines()
                .any(|l| l == "data_avalanche_config_generation 2")
        );
    }

    /// A watch for generations that ended says so (DA-OPS-20).
    #[tokio::test(start_paused = true)]
    async fn a_config_watch_that_ended_says_so() {
        let n = lone(&["p"]).await;
        let ended = n.coordinator.ended();
        tokio::pin!(ended);
        let waited = tokio::time::timeout(Duration::from_secs(60), &mut ended).await;
        assert!(waited.is_err(), "it runs");
        n.coordinator
            .task
            .lock()
            .unwrap()
            .as_ref()
            .expect("the watch")
            .abort();
        tokio::time::timeout(Duration::from_secs(1), ended)
            .await
            .expect("it ended");
    }

    /// DA-OPS-9: a generation that removes a pipeline records its tombstone before the
    /// reconciler hears of it, naming the generation that last had it; that generation's text
    /// resolves it here.
    #[tokio::test(start_paused = true)]
    async fn a_removal_is_recorded_with_the_generation_that_last_had_it() {
        let mut n = lone(&["p", "q"]).await;
        let first = n.generations.current().await.unwrap().unwrap().pointer;
        assert_eq!(n.publish_elsewhere(&config_text(&["p"])).await, 2);
        let r = n.reload().await;
        assert_eq!(kinds(&r), ["remove q"]);
        let t = n.removals.pending("q").await.unwrap().expect("recorded");
        assert_eq!((t.generation, &t.hash), (1, &first.doc.hash));
        assert_eq!(n.removals.pending("p").await.unwrap(), None);
        let removed = removed_pipelines(
            n.generations.clone(),
            Arc::clone(&n.vars) as Arc<dyn Env + Send + Sync>,
            FingerprintKey::from_bytes([1; 32]),
            Arc::new(|_| Ok(pipeline_docs())),
        );
        let (q, _) = removed.resolve(t.clone()).await.unwrap();
        assert_eq!(q.id, "q");
        let wrong = RemovalDoc {
            pipeline_id: "nope".into(),
            ..t
        };
        let e = removed.resolve(wrong).await.unwrap_err();
        let ResolveError::Invalid(e) = e else {
            panic!("a generation without the pipeline is invalid, not unread: {e:?}");
        };
        assert!(e.contains("has no pipeline nope"), "{e}");
    }

    /// An id's pipeline in the generation `globals.state` names now, as this node loads it:
    /// configured, gone, or a generation that doesn't load here.
    #[tokio::test(start_paused = true)]
    async fn the_current_generation_resolves_an_id_here() {
        let n = lone(&["p", "q"]).await;
        let removed = removed_pipelines(
            n.generations.clone(),
            Arc::clone(&n.vars) as Arc<dyn Env + Send + Sync>,
            FingerprintKey::from_bytes([1; 32]),
            Arc::new(|_| Ok(pipeline_docs())),
        );
        let first = n.generations.current().await.unwrap().unwrap().pointer;
        let c = removed.current("q").await.unwrap();
        assert_eq!((c.generation, &c.hash), (1, &first.doc.hash));
        assert_eq!(c.pipeline.expect("q is configured").id, "q");
        assert_eq!(n.publish_elsewhere(&config_text(&["p"])).await, 2);
        let c = removed.current("q").await.unwrap();
        assert_eq!(c.generation, 2);
        assert!(c.pipeline.is_none(), "q is gone");
        let unset = config_text(&["p"]).replace("host: 127.0.0.1", "host: ${P_HOST}");
        assert_eq!(n.publish_elsewhere(&unset).await, 3);
        let e = removed.current("p").await.unwrap_err();
        assert!(matches!(e, ResolveError::Invalid(_)), "{e:?}");
    }

    /// A generation that changes a field no restart changes in a running cluster (here, where
    /// its state lives) is refused: nothing applied, the node keeps its config, and tries again
    /// at the next poll.
    #[tokio::test(start_paused = true)]
    async fn a_generation_that_moves_the_state_is_refused() {
        let mut n = lone(&["p"]).await;
        let before = n.coordinator.config().await;
        let moved = config_text(&["p", "q"]).replace(
            "state: { bucket: app-state }",
            "state: { bucket: elsewhere }",
        );
        assert_eq!(n.publish_elsewhere(&moved).await, 2);
        tokio::time::sleep(POLL * 3).await;
        assert_eq!(n.coordinator.applied(), 1);
        assert!(n.reloads.try_recv().is_err(), "nothing applied");
        assert_eq!(n.coordinator.inner.running.lock().await.failed, Some(2));
        assert_eq!(n.coordinator.config().await, before);
        assert!(n.coordinator.restart_pending().await.is_empty());
    }

    /// A member that gossips a newer generation brings it in at once, not at the next poll.
    #[tokio::test(start_paused = true)]
    async fn a_gossiped_generation_is_adopted_without_waiting_for_the_poll() {
        let mut n = lone(&["p"]).await;
        // Just after a poll: the next one is almost two seconds away.
        tokio::time::sleep(POLL + Duration::from_millis(10)).await;
        n.publish_elsewhere(&config_text(&["p", "q"])).await;
        let mut view = members(
            "n1",
            &[("n1", Phase::Active, false), ("n2", Phase::Active, false)],
        );
        view.nodes.get_mut("n2").unwrap().meta.config_generation = 2;
        let t = tokio::time::Instant::now();
        n.members.send_replace(view);
        let r = n.reload().await;
        assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
        assert_eq!(kinds(&r), ["add q"]);
    }

    /// A check says what a reload would change, and publishes nothing.
    #[tokio::test(start_paused = true)]
    async fn a_check_says_what_a_reload_would_change_and_publishes_nothing() {
        let n = lone(&["p"]).await;
        let checked = n
            .coordinator
            .check(&config_text(&["p", "q"]))
            .await
            .unwrap();
        assert_eq!(checked.generation, 1);
        assert!(checked.warnings.is_ok());
        assert!(
            matches!(&checked.changes.pipelines[..], [PipelineChange::Added { id, .. }] if id == "q"),
            "{:?}",
            checked.changes
        );
        let same = n.coordinator.check(&config_text(&["p"])).await.unwrap();
        assert!(same.changes.is_empty());
        // A text a caller supplies: whether its secret is the running one isn't told.
        let guess = config_text(&["p"]).replace("password: avalanche", "password: a-guess");
        assert!(
            n.coordinator
                .check_posted(&guess)
                .await
                .unwrap()
                .changes
                .is_empty()
        );
        assert!(
            !n.coordinator
                .check(&guess)
                .await
                .unwrap()
                .changes
                .is_empty()
        );
        let restart_only = config_text(&["p"]).replace(
            "  state: { bucket: app-state }\n",
            "  state: { bucket: app-state }\n  api: { address: 0.0.0.0:9090 }\n",
        );
        match n.coordinator.check(&restart_only).await {
            Err(ReloadError::Rejected(r)) => assert!(r.has("V-061"), "{r:?}"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            n.coordinator.check("pipelines: [").await,
            Err(ReloadError::Invalid(_))
        ));
        let pointer = n.generations.current().await.unwrap().unwrap().pointer;
        assert_eq!(pointer.doc.generation, 1, "nothing published");
        n.coordinator.stop().await;
        assert!(matches!(
            n.coordinator.check(&config_text(&["p"])).await,
            Err(ReloadError::Stopped)
        ));
    }

    /// A reload publishes the file as the next generation and applies it here: the globals
    /// hook sees it, the reconciler gets the changes.
    #[tokio::test(start_paused = true)]
    async fn a_reload_publishes_and_applies_the_next_generation() {
        let mut n = lone(&["p"]).await;
        let text = config_text(&["p"]).replace(
            "  state: { bucket: app-state }\n",
            "  state: { bucket: app-state }\n  log: { level: debug }\n",
        );
        let out = n
            .coordinator
            .reload(&text, RestartFields::Refuse)
            .await
            .unwrap();
        assert_eq!(
            out,
            Reloaded {
                generation: 2,
                published: true,
                restart_pending: vec![],
            }
        );
        let pointer = n.generations.current().await.unwrap().unwrap().pointer;
        assert_eq!(
            (pointer.doc.generation, pointer.doc.written_by.as_str()),
            (2, "n1")
        );
        let r = n.reload().await;
        assert!(r.pipelines.is_empty(), "{:?}", kinds(&r));
        assert_eq!(
            n.globals
                .lock()
                .unwrap()
                .last()
                .map(|g| g.log.level.clone()),
            Some(LogFilter("debug".into()))
        );
        assert_eq!(n.coordinator.applied(), 2);
        let [(kind, object, text)] = &n.recorded(1).await[..] else {
            panic!("one event")
        };
        assert_eq!(
            (kind.as_str(), object.as_deref()),
            ("config.published", Some("2"))
        );
        assert!(
            text.starts_with("config generation 2 published by n1: "),
            "{text}"
        );
    }

    /// The published generation's record names who asked and why, and what it changed.
    #[tokio::test(start_paused = true)]
    async fn a_reload_records_who_published_the_generation_and_why() {
        let n = lone(&["p"]).await;
        let asked = Attribution {
            by: Some(Actor {
                name: "oleksii".into(),
                role: "operator".into(),
            }),
            note: Some("a second pipeline".into()),
        };
        n.coordinator
            .reload_as(
                &config_text(&["p", "q"]),
                RestartFields::Refuse,
                asked.clone(),
                None,
            )
            .await
            .unwrap();
        let listed = n.generations.history(None, 10).await.unwrap();
        let record = listed[0].record.clone().expect("generation 2's record");
        assert_eq!(
            (
                record.generation,
                record.node.as_str(),
                record.by,
                record.note
            ),
            (2, "n1", asked.by, asked.note)
        );
        assert_eq!(
            record.summary.as_deref(),
            Some("1 pipelines added, 0 removed, 0 changed (0 restarted), 0 global fields")
        );
        let [(_, _, text)] = &n.recorded(1).await[..] else {
            panic!("one event")
        };
        assert!(
            text.starts_with("config generation 2 published by oleksii on n1: "),
            "{text}"
        );
    }

    /// D-M16d.11: a reload against a generation the cluster has left publishes nothing, and
    /// adopts the newer one; against the one it runs, it publishes.
    #[tokio::test(start_paused = true)]
    async fn a_reload_against_an_older_generation_publishes_nothing() {
        let n = lone(&["p"]).await;
        assert_eq!(n.publish_elsewhere(&config_text(&["p", "q"])).await, 2);
        let text = config_text(&["p", "r"]);
        assert!(matches!(
            n.coordinator
                .reload_as(
                    &text,
                    RestartFields::Refuse,
                    Attribution::default(),
                    Some(1)
                )
                .await,
            Err(ReloadError::Moved { generation: 2 })
        ));
        assert_eq!(n.coordinator.latest().await.unwrap(), Some(2));
        assert_eq!(n.coordinator.applied(), 2);
        let out = n
            .coordinator
            .reload_as(
                &text,
                RestartFields::Refuse,
                Attribution::default(),
                Some(2),
            )
            .await
            .unwrap();
        assert_eq!((out.generation, out.published), (3, true));
    }

    /// The file as the cluster runs it already: nothing is published.
    #[tokio::test(start_paused = true)]
    async fn an_unchanged_file_publishes_nothing() {
        let n = lone(&["p"]).await;
        let out = n
            .coordinator
            .reload(&config_text(&["p"]), RestartFields::Refuse)
            .await
            .unwrap();
        assert_eq!(
            out,
            Reloaded {
                generation: 1,
                published: false,
                restart_pending: vec![],
            }
        );
        let current = n.generations.current().await.unwrap().unwrap();
        assert_eq!(current.pointer.doc.generation, 1);
    }

    /// A restart-only change (V-061) and a file that doesn't load are refused; nothing is
    /// published.
    #[tokio::test(start_paused = true)]
    async fn a_refused_reload_publishes_nothing() {
        let n = lone(&["p"]).await;
        let tokens = config_text(&["p"]).replace(
            "cluster: { memberlist: { node_name: n1 } }",
            "cluster: { tokens: 64, memberlist: { node_name: n1 } }",
        );
        match n.coordinator.reload(&tokens, RestartFields::Refuse).await {
            Err(ReloadError::Rejected(report)) => {
                assert!(
                    report
                        .errors
                        .iter()
                        .any(|d| d.rule == "V-061" && d.path == "globals.cluster.tokens"),
                    "{report:?}"
                );
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            n.coordinator
                .reload("pipelines: [", RestartFields::Refuse)
                .await,
            Err(ReloadError::Invalid(_))
        ));
        let current = n.generations.current().await.unwrap().unwrap();
        assert_eq!(current.pointer.doc.generation, 1);
    }

    /// DA-OPS-12: a restart-only field is published when the reload accepts it. Every node
    /// adopts the generation and keeps the field pending until its next start; a node started on
    /// the generation has nothing pending. A field the cluster keeps for good (the anchor's
    /// `tokens`) is refused all the same.
    #[tokio::test(start_paused = true)]
    async fn a_restart_field_is_published_when_accepted_and_pending_until_the_next_start() {
        let mut n = lone(&["p"]).await;
        let renew = config_text(&["p"]).replace(
            "cluster: { memberlist: { node_name: n1 } }",
            "cluster: { lease_renewal_interval: 4s, memberlist: { node_name: n1 } }",
        );
        assert!(matches!(
            n.coordinator.reload(&renew, RestartFields::Refuse).await,
            Err(ReloadError::Rejected(_))
        ));
        let out = n
            .coordinator
            .reload(&renew, RestartFields::Accept)
            .await
            .unwrap();
        assert_eq!(
            out,
            Reloaded {
                generation: 2,
                published: true,
                restart_pending: vec!["globals.cluster.lease_renewal_interval".into()],
            }
        );
        assert!(n.reload().await.pipelines.is_empty());
        assert_eq!(n.coordinator.applied(), 2);
        assert_eq!(
            n.coordinator.restart_pending().await,
            ["globals.cluster.lease_renewal_interval"]
        );
        let tokens = renew.replace("cluster: {", "cluster: { tokens: 64,");
        assert!(matches!(
            n.coordinator.reload(&tokens, RestartFields::Accept).await,
            Err(ReloadError::Rejected(_))
        ));
        let started = start(&renew, Vars::default(), Racing::new()).await;
        assert!(started.coordinator.restart_pending().await.is_empty());
    }

    /// A generation published elsewhere that changes a restart-only field is adopted: its other
    /// changes apply, the field waits for the next start.
    #[tokio::test(start_paused = true)]
    async fn a_generation_with_a_restart_field_is_adopted_with_it_pending() {
        let mut n = lone(&["p"]).await;
        let text = config_text(&["p", "q"]).replace(
            "cluster: { memberlist: { node_name: n1 } }",
            "cluster: { lease_renewal_interval: 4s, memberlist: { node_name: n1 } }",
        );
        assert_eq!(n.publish_elsewhere(&text).await, 2);
        assert_eq!(kinds(&n.reload().await), ["add q"]);
        assert_eq!(n.coordinator.applied(), 2);
        assert_eq!(
            n.coordinator.restart_pending().await,
            ["globals.cluster.lease_renewal_interval"]
        );
    }

    /// A reload while another node's newer generation isn't adopted yet: it is adopted first,
    /// the file is checked against it, and published on top.
    #[tokio::test(start_paused = true)]
    async fn a_reload_publishes_on_top_of_a_newer_generation() {
        let mut n = lone(&["p"]).await;
        n.publish_elsewhere(&config_text(&["p", "q"])).await;
        let out = n
            .coordinator
            .reload(&config_text(&["p", "q", "r"]), RestartFields::Refuse)
            .await
            .unwrap();
        assert_eq!(out.generation, 3);
        assert_eq!(kinds(&n.reload().await), ["add q"]);
        assert_eq!(kinds(&n.reload().await), ["add r"]);
        assert_eq!(n.coordinator.applied(), 3);
    }

    /// A generation this node can't resolve (a `${VAR}` its environment lacks) isn't applied:
    /// it runs on its own until a generation it can apply.
    #[tokio::test(start_paused = true)]
    async fn a_generation_that_doesnt_load_here_waits_for_the_next() {
        let mut n = lone(&["p"]).await;
        let unset = config_text(&["p", "q"]).replace(
            "  q:\n    id: q\n    source:\n      host: 127.0.0.1",
            "  q:\n    id: q\n    source:\n      host: ${Q_HOST}",
        );
        assert_eq!(n.publish_elsewhere(&unset).await, 2);
        tokio::time::sleep(POLL * 3).await;
        assert_eq!(n.coordinator.applied(), 1);
        let refused = n.recorded(1).await;
        assert_eq!(refused.len(), 1, "once, though polled again: {refused:?}");
        assert_eq!(
            (refused[0].0.as_str(), refused[0].1.as_deref()),
            ("config.refused", Some("2"))
        );
        assert!(
            refused[0]
                .2
                .starts_with("n1 can't apply config generation 2, and runs 1: "),
            "{}",
            refused[0].2
        );
        assert!(n.reloads.try_recv().is_err(), "nothing applied");
        assert_eq!(n.gossiped(), 1);
        assert_eq!(n.publish_elsewhere(&config_text(&["p", "q"])).await, 3);
        assert_eq!(kinds(&n.reload().await), ["add q"]);
        assert_eq!(n.coordinator.applied(), 3);
    }

    /// `tables.include` changed (config §1.2): in place when the source resolves the same
    /// tables, a restart when it resolves others.
    #[tokio::test(start_paused = true)]
    async fn a_tables_change_restarts_only_when_the_set_changes() {
        let mut n = lone(&["p"]).await;
        let same = config_text(&["p"]).replace("[public.*]", "[public.a, public.b]");
        n.coordinator
            .reload(&same, RestartFields::Refuse)
            .await
            .unwrap();
        assert_eq!(kinds(&n.reload().await), ["reconfigure p"]);
        let fewer = config_text(&["p"]).replace("[public.*]", "[public.a]");
        n.coordinator
            .reload(&fewer, RestartFields::Refuse)
            .await
            .unwrap();
        assert_eq!(kinds(&n.reload().await), ["restart p"]);
    }

    /// A source that panics as it resolves its tables restarts its pipeline, and leaves the
    /// config watch running: the next generation is adopted (DA-OPS-20).
    #[tokio::test(start_paused = true)]
    async fn a_panic_in_the_source_leaves_the_config_watch_running() {
        let mut n = lone(&["p"]).await;
        let ended = n.coordinator.ended();
        let boom = config_text(&["p"]).replace("[public.*]", "[public.boom]");
        n.publish_elsewhere(&boom).await;
        assert_eq!(kinds(&n.reload().await), ["restart p"]);
        n.publish_elsewhere(&config_text(&["p", "q"])).await;
        let mut got = kinds(&n.reload().await);
        got.sort();
        assert_eq!(got, ["add q", "restart p"]);
        let waited = tokio::time::timeout(Duration::from_secs(60), ended).await;
        assert!(waited.is_err(), "the watch runs");
    }

    /// Once stopped, for the leave: no generation is adopted, a reload is refused.
    #[tokio::test(start_paused = true)]
    async fn a_stopped_coordinator_adopts_and_publishes_nothing() {
        let mut n = lone(&["p"]).await;
        n.coordinator.stop().await;
        n.publish_elsewhere(&config_text(&["p", "q"])).await;
        tokio::time::sleep(POLL * 3).await;
        assert_eq!(n.coordinator.applied(), 1);
        assert!(n.reloads.try_recv().is_err(), "nothing applied");
        for text in [config_text(&["p", "r"]), "pipelines: [".to_owned()] {
            assert!(matches!(
                n.coordinator.reload(&text, RestartFields::Refuse).await,
                Err(ReloadError::Stopped)
            ));
        }
        assert_eq!(n.coordinator.config().await.pipelines.len(), 1);
    }

    /// Two reloads at once on two nodes: this one's pointer update loses the race, so it reads
    /// the winner's generation, adopts it, checks the file against it and publishes on top.
    #[tokio::test(start_paused = true)]
    async fn a_reload_that_loses_the_race_publishes_on_top_of_the_winner() {
        let racing = Racing::new();
        let mut n = start(
            &config_text(&["p"]),
            Vars::default(),
            Arc::clone(&racing) as Arc<dyn VersionedStore>,
        )
        .await;
        racing.arm(&config_text(&["p", "q"]));
        let out = n
            .coordinator
            .reload(&config_text(&["p", "q", "r"]), RestartFields::Refuse)
            .await
            .unwrap();
        assert_eq!(
            out,
            Reloaded {
                generation: 3,
                published: true,
                restart_pending: vec![],
            }
        );
        assert_eq!(kinds(&n.reload().await), ["add q"]);
        assert_eq!(kinds(&n.reload().await), ["add r"]);
        let pointer = n.generations.current().await.unwrap().unwrap().pointer;
        assert_eq!(
            (pointer.doc.generation, pointer.doc.written_by.as_str()),
            (3, "n1")
        );
    }

    /// The generation's own text, read again after what it resolves to changed here (config
    /// §12.1: a `${VAR}`, a credentials file): published again, so every node resolves it anew.
    #[tokio::test(start_paused = true)]
    async fn the_same_text_is_published_again_when_what_it_resolves_to_changed() {
        let text = config_text(&["p"]).replace("password: avalanche", "password: ${P_PASSWORD}");
        let vars = Vars::default();
        vars.set("P_PASSWORD", "one");
        let mut n = start(&text, vars, Racing::new()).await;
        assert_eq!(
            n.coordinator
                .reload(&text, RestartFields::Refuse)
                .await
                .unwrap(),
            Reloaded {
                generation: 1,
                published: false,
                restart_pending: vec![],
            }
        );
        n.vars.set("P_PASSWORD", "two");
        assert_eq!(
            n.coordinator
                .reload(&text, RestartFields::Refuse)
                .await
                .unwrap(),
            Reloaded {
                generation: 2,
                published: true,
                restart_pending: vec![],
            }
        );
        assert_eq!(kinds(&n.reload().await), ["restart p"]);
    }
}
