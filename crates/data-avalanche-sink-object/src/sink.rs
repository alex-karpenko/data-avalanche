//! The `Sink` realization (D-M19e.3). An append, after the fence and the changelog guard:
//! 1. records its files in the marker (`pending`, a compare-and-swap);
//! 2. writes them, one per UTC day of its events' commit time;
//! 3. commits: a compare-and-swap of the marker with the new position and no `pending`.
//!
//! The next append deletes a `pending` it finds: a crashed or fenced attempt's files, which no
//! committed marker counts. It claims the marker first (a compare-and-swap of its epoch and a
//! raised claim count; a reposition raises it too), so the attempt's commit, if still in flight,
//! can't land on the deleted files (S-M19e.6, S-M19e.7). A file's name carries the append's
//! sequence and the writer's epoch, so a zombie's late write never replaces a committed file
//! (probe O1).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use data_avalanche_codec::encode_days;
use data_avalanche_core::{
    CommitCost, CommitMarker, CommitOutcome, EvolveOutcome, ObjectSinkDetail, ObjectTableFacts,
    SchemaDelta, SchemaOp, Sink, SinkCapabilities, SinkDetail, SinkError, SinkKind, SinkTableState,
    TableChangeLog, TableChangeSet, TableFacts, TableRef, TableSinkFacts, TableSpec, WriteMode,
    appended_schema, check_log_columns,
};
use data_avalanche_storage::{
    COLOCATED_STATE_DIR, ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore,
    is_permanent_error, join, unescape_table_segment,
};
use futures_util::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use crate::ObjectSinkConfig;
use crate::layout::{data_key, marker_key, table_dir};
use crate::marker::{MarkerDoc, Pending};

/// How many times an append retries a lost compare-and-swap before it reports `Transient`.
pub const APPEND_ATTEMPTS: usize = 5;

/// A file above this size is written as a multipart upload, in parts of this size.
const MULTIPART_BYTES: usize = 16 * 1024 * 1024;

/// How many markers `held_tables` reads at once.
const MARKER_READS: usize = 16;

/// How long a table's facts may list its files beyond its marker.
const FACTS_TIMEOUT: Duration = Duration::from_secs(5);

/// The append sequence of a data file's name (`part-<sequence>-e<epoch>.<ext>`); `None` for a
/// name the sink doesn't write.
fn sequence_of(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("part-")?.split_once('-')?.0;
    (digits.len() == 20).then(|| digits.parse().ok()).flatten()
}

/// A day's files (sorted by name) as a reader keeps them: of the files that share a sequence,
/// only the highest epoch's (a stale node's late write at a committed sequence is no file of the
/// log).
fn one_per_sequence(files: Vec<(String, u64)>) -> Vec<(String, u64)> {
    let epoch_of = |name: &str| {
        name.split_once("-e")
            .and_then(|(_, rest)| rest.split('.').next())
            .and_then(|e| e.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let mut kept: Vec<(String, u64)> = Vec::with_capacity(files.len());
    for file in files {
        match kept.last_mut() {
            Some(last) if sequence_of(&last.0) == sequence_of(&file.0) => {
                if epoch_of(&file.0) > epoch_of(&last.0) {
                    *last = file;
                }
            }
            _ => kept.push(file),
        }
    }
    kept
}

fn permanent(reason: impl Into<String>) -> SinkError {
    SinkError::Permanent {
        reason: reason.into(),
    }
}

fn store_error(e: StoreError) -> SinkError {
    match e {
        StoreError::Permanent { .. } => permanent(e.to_string()),
        e => SinkError::Transient {
            reason: e.to_string(),
        },
    }
}

/// The pipeline's tables under `sink.prefix` in one store.
#[derive(Debug)]
pub struct ObjectSink {
    config: ObjectSinkConfig,
    store: Arc<dyn ObjectStore>,
    docs: ObjectStoreVersioned,
    capabilities: SinkCapabilities,
    /// The last data file written: the console's Sink panel ([`Sink::detail`]).
    last_file: std::sync::Mutex<ObjectSinkDetail>,
    /// Tests: what happens just before an append's commit compare-and-swap (after its files,
    /// when it has any).
    #[cfg(test)]
    pub(crate) after_files: std::sync::Mutex<AfterFiles>,
    /// Tests: the commit an `AfterFiles::Hold` held back.
    #[cfg(test)]
    pub(crate) held: std::sync::Mutex<Option<HeldCommit>>,
    /// Tests: a held commit that lands late, in the next append, just after it deleted the
    /// pending files; whether it landed goes to `late_landed`.
    #[cfg(test)]
    pub(crate) late: std::sync::Mutex<Option<HeldCommit>>,
    #[cfg(test)]
    pub(crate) late_landed: std::sync::Mutex<Option<bool>>,
}

/// Tests: just before an append's commit compare-and-swap, the append crashes, or a newer owner
/// (`Steal(epoch)`) writes the marker.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AfterFiles {
    Continue,
    Crash,
    Steal(u64),
    /// Our own commit lands, then a newer owner's intent (the same sequence, epoch 2) replaces
    /// it: the commit compare-and-swap then loses with a document that counts our files.
    Overtaken,
    /// The commit is sent but its answer never comes: the append reports `Transient`, and the
    /// compare-and-swap is kept in `held`, to land later (`late`).
    Hold,
}

/// Tests: an append's commit compare-and-swap, not yet landed.
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct HeldCommit {
    table: TableRef,
    done: MarkerDoc,
    version: ObjectVersion,
    keys: Vec<String>,
    sequence: u64,
}

/// What a compare-and-swap of the marker found.
enum Swap {
    Done(ObjectVersion),
    /// Another write came first: read the marker again.
    Lost,
}

impl ObjectSink {
    /// # Errors
    /// `Permanent` when the prefix isn't a valid key prefix.
    pub fn new(store: Arc<dyn ObjectStore>, config: ObjectSinkConfig) -> Result<Self, SinkError> {
        let docs = ObjectStoreVersioned::new(Arc::clone(&store), &config.prefix)
            .map_err(|e| permanent(e.to_string()))?;
        Ok(Self {
            config,
            store,
            docs,
            capabilities: SinkCapabilities {
                write_modes: [WriteMode::Changelog].into(),
                schema_ops: [SchemaOp::AddColumn].into(),
                partition_transforms: BTreeSet::new(),
            },
            last_file: std::sync::Mutex::default(),
            #[cfg(test)]
            after_files: std::sync::Mutex::new(AfterFiles::Continue),
            #[cfg(test)]
            held: std::sync::Mutex::new(None),
            #[cfg(test)]
            late: std::sync::Mutex::new(None),
            #[cfg(test)]
            late_landed: std::sync::Mutex::new(None),
        })
    }

    pub fn config(&self) -> &ObjectSinkConfig {
        &self.config
    }

    /// The bytes of a stored file (`key` relative to `sink.prefix`), for tests and tools.
    ///
    /// # Errors
    /// `Permanent` when reading again won't help: the file isn't there, the key is invalid, or
    /// the store refuses the read (a permission); `Transient` when the store failed otherwise.
    pub async fn read(&self, key: &str) -> Result<Bytes, SinkError> {
        let path = Path::parse(join(&[&self.config.prefix, key]))
            .map_err(|e| permanent(format!("invalid key {key}: {e}")))?;
        let failed = |e: object_store::Error| match e {
            e if is_permanent_error(&e) => permanent(format!("reading {key}: {e}")),
            e => SinkError::Transient {
                reason: format!("reading {key}: {e}"),
            },
        };
        self.store
            .get(&path)
            .await
            .map_err(failed)?
            .bytes()
            .await
            .map_err(failed)
    }

    /// The table's marker document and its version; `None` when the table is absent.
    ///
    /// # Errors
    /// The store failed, or the document is corrupt (`Permanent`).
    pub async fn marker_doc(
        &self,
        table: &TableRef,
    ) -> Result<Option<(MarkerDoc, ObjectVersion)>, SinkError> {
        let Some((bytes, version)) = self
            .docs
            .get(&marker_key(table))
            .await
            .map_err(store_error)?
        else {
            return Ok(None);
        };
        let doc = MarkerDoc::parse(&bytes).map_err(|e| permanent(format!("table {table}: {e}")))?;
        Ok(Some((doc, version)))
    }

    /// The keys of the table's data files, in name order (each day's files by sequence).
    ///
    /// # Errors
    /// The store failed.
    pub async fn files(&self, table: &TableRef) -> Result<Vec<String>, SinkError> {
        let dir = table_dir(table);
        let marker_dir = format!("{dir}/{}/", crate::MARKER_DIR);
        Ok(self
            .docs
            .list(&dir)
            .await
            .map_err(store_error)?
            .into_iter()
            .filter(|k| !k.starts_with(&marker_dir))
            .collect())
    }

    async fn swap(
        &self,
        table: &TableRef,
        doc: &MarkerDoc,
        expected: &ObjectVersion,
    ) -> Result<Swap, SinkError> {
        match self
            .docs
            .update(&marker_key(table), expected, doc.to_bytes())
            .await
        {
            Ok(v) => Ok(Swap::Done(v)),
            Err(StoreError::Conflict { .. } | StoreError::Contention { .. }) => Ok(Swap::Lost),
            Err(e) => Err(store_error(e)),
        }
    }

    /// A compare-and-swap whose answer may have been lost: a `Lost` whose re-read finds `doc`
    /// stored (an earlier try landed, its answer didn't) counts as done.
    async fn swap_or_landed(
        &self,
        table: &TableRef,
        doc: &MarkerDoc,
        expected: &ObjectVersion,
    ) -> Result<bool, SinkError> {
        match self.swap(table, doc, expected).await? {
            Swap::Done(_) => Ok(true),
            Swap::Lost => Ok(self
                .marker_doc(table)
                .await?
                .is_some_and(|(stored, _)| stored == *doc)),
        }
    }

    /// Writes a data file, whole or as a multipart upload. A store error that retrying won't fix
    /// (a permission, an invalid path) is `Permanent`, so the table halts; others are `Transient`.
    pub(crate) async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), SinkError> {
        let path = Path::parse(join(&[&self.config.prefix, key]))
            .map_err(|e| permanent(format!("invalid key {key}: {e}")))?;
        let failed = |e: object_store::Error| match e {
            e if is_permanent_error(&e) => permanent(format!("writing {key}: {e}")),
            e => SinkError::Transient {
                reason: format!("writing {key}: {e}"),
            },
        };
        let bytes = Bytes::from(bytes);
        if bytes.len() <= MULTIPART_BYTES {
            self.store
                .put(&path, PutPayload::from(bytes))
                .await
                .map_err(failed)?;
        } else {
            let mut upload = self.store.put_multipart(&path).await.map_err(failed)?;
            let written = async {
                // Each part a slice of the one buffer, not a copy.
                for at in (0..bytes.len()).step_by(MULTIPART_BYTES) {
                    let part = bytes.slice(at..bytes.len().min(at + MULTIPART_BYTES));
                    upload.put_part(PutPayload::from(part)).await?;
                }
                upload.complete().await.map(|_| ())
            }
            .await;
            if let Err(e) = written {
                // Don't leave the parts behind; the failure is the one to report.
                let _ = upload.abort().await;
                return Err(failed(e));
            }
        }
        *self.last_file.lock().expect("not poisoned") = ObjectSinkDetail {
            last_file: Some(format!("{}{key}", self.config.location)),
            last_file_at: Some(jiff::Timestamp::now()),
        };
        Ok(())
    }

    /// The table's committed files: those of an append up to `committed` (the marker's
    /// sequence: what a reader keeps; a crashed or fenced attempt's file above it isn't one).
    /// Its newest day's last (by sequence), and today's (UTC) count and bytes. Two listings: the
    /// table's `dt=` folders, then the newest day's files (and today's, when a later day is the
    /// newest). A file of an older day written later (its events' day) isn't the newest: the
    /// Sink panel's last file is.
    async fn files_of(
        &self,
        table: &TableRef,
        committed: u64,
    ) -> Result<ObjectTableFacts, SinkError> {
        let dir = table_dir(table);
        let listed = |e: object_store::Error| SinkError::Transient {
            reason: format!("listing {dir}: {e}"),
        };
        let root = Path::parse(join(&[&self.config.prefix, &dir]))
            .map_err(|e| permanent(format!("invalid folder {dir}: {e}")))?;
        let days: Vec<String> = self
            .store
            .list_with_delimiter(Some(&root))
            .await
            .map_err(listed)?
            .common_prefixes
            .iter()
            .filter_map(|p| {
                p.filename()
                    .filter(|f| f.starts_with("dt="))
                    .map(str::to_owned)
            })
            .collect();
        let today = format!("dt={}", jiff::Timestamp::now().strftime("%Y-%m-%d"));
        let files_in = |day: String| {
            let folder = root.clone().join(day.as_str());
            async move {
                let mut files: Vec<(String, u64)> = self
                    .store
                    .list(Some(&folder))
                    .try_filter_map(|m| async move {
                        let name = m.location.filename().unwrap_or_default();
                        Ok(sequence_of(name)
                            .is_some_and(|n| n <= committed)
                            .then(|| (name.to_owned(), m.size)))
                    })
                    .try_collect()
                    .await?;
                files.sort();
                Ok::<_, object_store::Error>((day, one_per_sequence(files)))
            }
        };
        let newest = days.iter().max().cloned();
        let mut last_file = None;
        let (mut today_files, mut today_bytes) = (0, 0);
        let mut count = |files: &[(String, u64)]| {
            today_files = files.len() as u64;
            today_bytes = files.iter().map(|(_, b)| b).sum();
        };
        if let Some(day) = newest {
            let (day, files) = files_in(day).await.map_err(listed)?;
            last_file = files.last().map(|(f, _)| format!("{day}/{f}"));
            if day == today {
                count(&files);
            } else if days.contains(&today) {
                // A day after today's (events of a clock ahead): today's folder is listed too.
                count(&files_in(today.clone()).await.map_err(listed)?.1);
            }
        }
        Ok(ObjectTableFacts {
            last_file,
            today,
            today_files,
            today_bytes,
        })
    }

    /// The log's files, named for append `sequence` by `epoch`: one per UTC day of its events.
    fn encode(
        &self,
        log: &TableChangeLog,
        sequence: u64,
        epoch: u64,
    ) -> Result<Vec<(String, Vec<u8>)>, SinkError> {
        let c = self.config.compression;
        encode_days(log, self.config.encoding)
            .map_err(|e| permanent(format!("table {}: {e}", log.table)))?
            .into_iter()
            .map(|(day, bytes)| {
                let key = data_key(&log.table, day, sequence, epoch, self.config.encoding, c);
                let bytes = c
                    .apply(bytes)
                    .map_err(|e| permanent(format!("compressing {key}: {e}")))?;
                Ok((key, bytes))
            })
            .collect()
    }

    /// Another pipeline's marker is refused: two pipelines never write one table (D-M19e.2).
    fn check_pipeline(&self, table: &TableRef, doc: &MarkerDoc) -> Result<(), SinkError> {
        if doc.pipeline != self.config.pipeline_id {
            return Err(permanent(format!(
                "table {table}: the marker is pipeline {:?}'s, this sink writes for {:?}",
                doc.pipeline, self.config.pipeline_id
            )));
        }
        Ok(())
    }

    /// One try of [`Sink::append`] against the marker as read now; `None` when a
    /// compare-and-swap lost and the caller should read again.
    async fn append_attempt(
        &self,
        log: &TableChangeLog,
        marker: &CommitMarker,
    ) -> Result<Option<CommitOutcome>, SinkError> {
        let table = &log.table;
        let Some((doc, version)) = self.marker_doc(table).await? else {
            return Err(SinkError::NoTable {
                table: table.clone(),
            });
        };
        self.check_pipeline(table, &doc)?;
        if doc.owner_epoch > marker.owner_epoch {
            return Ok(Some(CommitOutcome::Fenced {
                current_epoch: doc.owner_epoch,
            }));
        }
        // A crashed or fenced attempt's files: no committed marker counts them yet. Its commit
        // compare-and-swap may still be in flight (an older owner's, or our own answered
        // `Transient`), so first claim the marker: a write of our epoch and a raised claim count,
        // the pending kept (a crash after the claim still leaves it to clean). The claim count
        // changes the document's bytes even when the epoch is ours, so the version changes on
        // every store (S3's is the content's hash): a late commit against the intent's version
        // loses, and then the files can go (S-M19e.6, S-M19e.7). Every later write is built from
        // the claim, so it carries the count.
        let (doc, version) = match &doc.pending {
            Some(p) => {
                let claim = MarkerDoc {
                    owner_epoch: marker.owner_epoch,
                    claims: doc.claims + 1,
                    ..doc.clone()
                };
                let version = match self.swap(table, &claim, &version).await? {
                    Swap::Done(v) => v,
                    Swap::Lost => return Ok(None),
                };
                self.docs.delete_many(&p.files).await.map_err(store_error)?;
                #[cfg(test)]
                self.land_late().await?;
                (claim, version)
            }
            None => (doc, version),
        };
        let stored = doc.marker().map_err(permanent)?;
        let log = match &stored {
            Some(s) => log.clone().after(s)?,
            None => log.clone(),
        };
        if log.events.is_empty() && !log.reposition {
            if doc.pending.is_some() {
                let clean = MarkerDoc {
                    pending: None,
                    ..doc.clone()
                };
                if !self.swap_or_landed(table, &clean, &version).await? {
                    return Ok(None);
                }
            }
            return Ok(Some(CommitOutcome::SkippedCovered));
        }
        check_columns(&doc, &log)?;
        let next = doc.sequence + 1;
        let files = self.encode(&log, next, marker.owner_epoch)?;
        // Only an append with files takes a sequence: a reposition's would leave a late zombie
        // file the only one of a sequence the marker counts. A reposition raises the claim count
        // instead, so a position that returns to an earlier one is still new bytes: on S3 a
        // version is the content's hash, and a late commit against the earlier bytes must lose
        // (S-M19e.8).
        let (sequence, claims) = if files.is_empty() {
            (doc.sequence, doc.claims + 1)
        } else {
            (next, doc.claims)
        };
        let mut version = version;
        if !files.is_empty() {
            let intent = MarkerDoc {
                owner_epoch: marker.owner_epoch,
                pending: Some(Pending {
                    epoch: marker.owner_epoch,
                    sequence: next,
                    files: files.iter().map(|(k, _)| k.clone()).collect(),
                }),
                ..doc.clone()
            };
            version = match self.swap(table, &intent, &version).await? {
                Swap::Done(v) => v,
                Swap::Lost => return Ok(None),
            };
            for (key, bytes) in files.iter().cloned() {
                self.put(&key, bytes).await?;
            }
        }
        // The stored position is the union of the prior one and the log's end, or a
        // reposition's own; the pin is the log's (none for a reposition); the snapshot step is
        // the log's, else the stored one carried on (DA-SINK-23).
        let committed_position = match &stored {
            Some(s) if !log.reposition => s.committed_position.union(&marker.committed_position)?,
            _ => marker.committed_position.clone(),
        };
        let mut done = MarkerDoc {
            sequence,
            claims,
            pending: None,
            ..doc.clone()
        };
        done.set_marker(&CommitMarker {
            owner_epoch: marker.owner_epoch,
            committed_position,
            pipeline_id: marker.pipeline_id.clone(),
            pin: if log.reposition {
                None
            } else {
                marker.pin.clone()
            },
            snapshot: marker
                .snapshot
                .clone()
                .or_else(|| stored.and_then(|s| s.snapshot)),
        });
        #[cfg(test)]
        let hook = *self.after_files.lock().unwrap();
        #[cfg(test)]
        {
            match hook {
                AfterFiles::Continue | AfterFiles::Hold => {}
                AfterFiles::Crash => {
                    return Err(SinkError::Transient {
                        reason: "crashed after the files (test)".into(),
                    });
                }
                AfterFiles::Steal(epoch) => {
                    let stolen = MarkerDoc {
                        owner_epoch: epoch,
                        pending: None,
                        ..doc.clone()
                    };
                    self.docs
                        .put(&marker_key(table), stolen.to_bytes())
                        .await
                        .map_err(store_error)?;
                }
                AfterFiles::Overtaken => {
                    let Swap::Done(v) = self.swap(table, &done, &version).await? else {
                        return Err(permanent("the test's commit lost"));
                    };
                    let newer = MarkerDoc {
                        owner_epoch: 2,
                        pending: Some(Pending {
                            epoch: 2,
                            sequence: done.sequence + 1,
                            files: vec!["public/items/dt=2023-12-08/other".into()],
                        }),
                        ..done.clone()
                    };
                    self.docs
                        .update(&marker_key(table), &v, newer.to_bytes())
                        .await
                        .map_err(store_error)?;
                }
            }
        }
        let keys: Vec<String> = files.into_iter().map(|(k, _)| k).collect();
        #[cfg(test)]
        if hook == AfterFiles::Hold {
            *self.held.lock().unwrap() = Some(HeldCommit {
                table: table.clone(),
                done,
                version,
                keys,
                sequence,
            });
            return Err(SinkError::Transient {
                reason: "the commit's answer was lost (test)".into(),
            });
        }
        self.commit_files(table, &done, &version, keys, sequence)
            .await
    }

    /// The commit compare-and-swap of an append (`done`, against the intent's `version`) whose
    /// files `keys` are written; `None` when it lost and the caller should read again.
    async fn commit_files(
        &self,
        table: &TableRef,
        done: &MarkerDoc,
        version: &ObjectVersion,
        keys: Vec<String>,
        sequence: u64,
    ) -> Result<Option<CommitOutcome>, SinkError> {
        let landed = match self.swap(table, done, version).await? {
            Swap::Done(_) => true,
            Swap::Lost => match self.marker_doc(table).await? {
                Some((stored, _)) if stored == *done => true,
                // A compare-and-swap's answer may be lost with the write done: a stored
                // sequence at ours or above may count our files already, so keep them and read
                // again (the guard then skips, or a newer owner fences). The sequence only
                // grows, so a lower one proves our commit didn't land.
                Some((stored, _)) if !keys.is_empty() && stored.sequence >= sequence => {
                    return Ok(None);
                }
                _ => false,
            },
        };
        if landed {
            return Ok(Some(CommitOutcome::Committed {
                version: sequence,
                cost: CommitCost::default(),
            }));
        }
        // Lost the commit: another writer has the marker. Our files are counted by no marker;
        // delete them, and let the next read decide (a newer owner fences us).
        self.docs.delete_many(&keys).await.map_err(store_error)?;
        Ok(None)
    }

    /// Tests: the held commit lands now (`None` when it lost), if one is set.
    #[cfg(test)]
    pub(crate) async fn land_held(&self) -> Result<Option<bool>, SinkError> {
        let held = self.held.lock().unwrap().take();
        match held {
            Some(c) => Ok(Some(
                self.commit_files(&c.table, &c.done, &c.version, c.keys, c.sequence)
                    .await?
                    .is_some(),
            )),
            None => Ok(None),
        }
    }

    /// Tests: a held commit lands now, if one is set.
    #[cfg(test)]
    async fn land_late(&self) -> Result<(), SinkError> {
        let late = self.late.lock().unwrap().take();
        if let Some(c) = late {
            let landed = self
                .commit_files(&c.table, &c.done, &c.version, c.keys, c.sequence)
                .await?
                .is_some();
            *self.late_landed.lock().unwrap() = Some(landed);
        }
        Ok(())
    }
}

/// The log's key and columns against the table's (as the reference sink checks).
fn check_columns(doc: &MarkerDoc, log: &TableChangeLog) -> Result<(), SinkError> {
    let schema = doc.table_schema().map_err(permanent)?;
    check_log_columns(&doc.identifier, &schema, log)
}

#[async_trait]
impl Sink for ObjectSink {
    fn kind(&self) -> SinkKind {
        SinkKind::ObjectStore
    }

    fn capabilities(&self) -> &SinkCapabilities {
        &self.capabilities
    }

    async fn table_state(&self, table: &TableRef) -> Result<SinkTableState, SinkError> {
        Ok(match self.marker_doc(table).await? {
            None => SinkTableState {
                exists: false,
                schema: None,
                marker: None,
                identifier: vec![],
            },
            Some((doc, _)) => SinkTableState {
                exists: true,
                schema: Some(doc.table_schema().map_err(permanent)?),
                marker: if doc.pipeline == self.config.pipeline_id {
                    doc.marker().map_err(permanent)?
                } else {
                    None
                },
                identifier: doc.identifier.clone(),
            },
        })
    }

    async fn facts(&self, table: &TableRef) -> Result<Option<TableFacts>, SinkError> {
        let Some((doc, _)) = self.marker_doc(table).await? else {
            return Ok(None);
        };
        // The files are best-effort, within their own deadline: the marker's facts say where
        // the table is and its sequence whatever the listing does.
        let detail = match tokio::time::timeout(FACTS_TIMEOUT, self.files_of(table, doc.sequence))
            .await
        {
            Ok(Ok(files)) => Some(TableSinkFacts::ObjectStore(files)),
            Ok(Err(e)) => {
                tracing::warn!(%table, "a table's facts leave its files out: {e}");
                None
            }
            Err(_) => {
                tracing::warn!(%table, "a table's facts leave its files out: no listing in {FACTS_TIMEOUT:?}");
                None
            }
        };
        Ok(Some(TableFacts {
            location: Some(format!("{}{}/", self.config.location, table_dir(table))),
            version: doc.sequence,
            files: None,
            bytes: None,
            rows: None,
            detail,
        }))
    }

    fn detail(&self) -> Option<SinkDetail> {
        Some(SinkDetail::ObjectStore(
            self.last_file.lock().expect("not poisoned").clone(),
        ))
    }

    async fn held_tables(&self) -> Result<Vec<TableRef>, SinkError> {
        let mut candidates = Vec::new();
        for segment in self.docs.folders("").await.map_err(store_error)? {
            if segment == COLOCATED_STATE_DIR {
                continue;
            }
            let Some(schema) = unescape_table_segment(&segment) else {
                continue;
            };
            for name in self.docs.folders(&segment).await.map_err(store_error)? {
                if let Some(name) = unescape_table_segment(&name) {
                    candidates.push(TableRef::new(&schema, &name));
                }
            }
        }
        // One marker read per table, up to MARKER_READS at once.
        let mut out: Vec<TableRef> = stream::iter(candidates)
            .map(|table| async move {
                let found = self.docs.get(&marker_key(&table)).await;
                found.map(|doc| doc.map(|_| table)).map_err(store_error)
            })
            .buffer_unordered(MARKER_READS)
            .try_filter_map(|held| async move { Ok(held) })
            .try_collect()
            .await?;
        out.sort_by_key(ToString::to_string);
        Ok(out)
    }

    async fn ensure_table(&self, spec: &TableSpec) -> Result<(), SinkError> {
        if !spec.partition_by.is_empty() {
            return Err(permanent(format!(
                "table {}: the object-store sink partitions by the commit day only",
                spec.table
            )));
        }
        if self.marker_doc(&spec.table).await?.is_some() {
            return Ok(());
        }
        let doc = MarkerDoc::new(&self.config.pipeline_id, &spec.schema, &spec.identifier)
            .map_err(permanent)?;
        match self
            .docs
            .create(&marker_key(&spec.table), doc.to_bytes())
            .await
        {
            Ok(_) | Err(StoreError::Conflict { .. }) => Ok(()),
            Err(e) => Err(store_error(e)),
        }
    }

    async fn evolve(
        &self,
        table: &TableRef,
        delta: &SchemaDelta,
        owner_epoch: u64,
    ) -> Result<EvolveOutcome, SinkError> {
        for _ in 0..APPEND_ATTEMPTS {
            let Some((doc, version)) = self.marker_doc(table).await? else {
                return Err(SinkError::NoTable {
                    table: table.clone(),
                });
            };
            self.check_pipeline(table, &doc)?;
            if doc.owner_epoch > owner_epoch {
                return Ok(EvolveOutcome::Fenced {
                    current_epoch: doc.owner_epoch,
                });
            }
            let schema = doc.table_schema().map_err(permanent)?;
            let (schema, warnings) = match appended_schema(&schema, delta, "files", "object-store")
            {
                Ok(r) => r,
                Err(refusal) => return Ok(refusal),
            };
            let outcome = if warnings.is_empty() {
                EvolveOutcome::Applied
            } else {
                EvolveOutcome::Degraded {
                    warning: warnings.join("; "),
                }
            };
            let Some(schema) = schema else {
                return Ok(outcome);
            };
            let mut next = MarkerDoc {
                owner_epoch,
                ..doc.clone()
            };
            next.set_schema(&schema).map_err(permanent)?;
            if self.swap_or_landed(table, &next, &version).await? {
                return Ok(outcome);
            }
        }
        Err(SinkError::Transient {
            reason: format!("table {table}: the marker changed under {APPEND_ATTEMPTS} evolves"),
        })
    }

    async fn commit(
        &self,
        cs: TableChangeSet,
        _marker: CommitMarker,
    ) -> Result<CommitOutcome, SinkError> {
        Err(permanent(format!(
            "table {}: the object-store sink appends only (write_mode changelog)",
            cs.table
        )))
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
        for _ in 0..APPEND_ATTEMPTS {
            if let Some(outcome) = self.append_attempt(&log, &marker).await? {
                return Ok(outcome);
            }
        }
        Err(SinkError::Transient {
            reason: format!(
                "table {}: the marker changed under {APPEND_ATTEMPTS} appends",
                log.table
            ),
        })
    }
}
