//! The owner's side of the on-demand snapshot jobs (Data-Flow §On-Demand Snapshot). The
//! worker's start takes a job's queued tables (`data-avalanche-pipeline`); a job asked through
//! the API comes with a restart under its id, which runs that start. The owner follows each
//! running table to its end, at its poll, from the table's snapshot document and the halts.

use std::collections::{BTreeMap, BTreeSet};

use data_avalanche_core::TableRef;
use data_avalanche_state::{
    HaltsDoc, JobTableStatus, KEPT_ENDED_JOBS, PipelineDocs, SnapshotJobDoc, SnapshotStatus,
    StateError, TableSnapshotDoc, Versioned,
};
use jiff::Timestamp;

/// What a running job table's documents say of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Progress {
    Running { rows_done: u64 },
    Completed { rows: u64 },
    Failed(String),
}

/// A halt of the table fails it, with the halt's code; else its snapshot document says.
pub(crate) fn progress(
    table: &TableRef,
    halts: &HaltsDoc,
    doc: Option<&TableSnapshotDoc>,
) -> Progress {
    if let Some(h) = halts.tables.iter().find(|h| &h.table == table) {
        return Progress::Failed(format!("{}: {}", h.reason.code(), h.reason));
    }
    match doc {
        Some(d) if d.status == SnapshotStatus::InProgress => Progress::Running {
            rows_done: d.cursor.as_ref().map_or(0, |c| c.rows_done),
        },
        Some(d) if d.status == SnapshotStatus::Completed => Progress::Completed {
            rows: d.row_count.unwrap_or(0),
        },
        _ => Progress::Failed("its snapshot stopped before it completed".into()),
    }
}

fn apply(job: &mut SnapshotJobDoc, seen: &BTreeMap<TableRef, Progress>, now: Timestamp) {
    // A cancelled job's copies stop at the next start, which ends them: an abandoned document
    // or a `COPY_CANCELLED` halt is then the cancel's, not a failure (D-M13c.2).
    let cancelled = job.cancel.is_some();
    for t in &mut job.tables {
        if t.status != JobTableStatus::Running {
            continue;
        }
        match seen.get(&t.table) {
            Some(Progress::Running { rows_done }) => t.rows_done = *rows_done,
            Some(Progress::Completed { rows }) => {
                t.rows_done = *rows;
                t.end(JobTableStatus::Completed, None, now);
            }
            Some(Progress::Failed(why)) if !cancelled => {
                t.end(JobTableStatus::Failed, Some(why.clone()), now);
            }
            Some(Progress::Failed(_)) | None => {}
        }
    }
}

/// The unfinished jobs this owner follows; none until a listing succeeds.
#[derive(Debug, Default)]
pub(crate) struct Jobs {
    ids: BTreeSet<String>,
    /// A listing succeeded since the last that failed.
    listed: bool,
}

impl Jobs {
    /// Lists the unfinished jobs: when the term starts, and after a restart taken (a job's
    /// restart). The jobs followed already stay: one a start ended since is reported at the
    /// next poll. A failed listing is tried again at the next poll.
    pub async fn list(&mut self, docs: &PipelineDocs, pipeline: &str) {
        match docs.unfinished_snapshot_jobs().await {
            Ok(jobs) => {
                self.ids.extend(jobs.into_iter().map(|j| j.job_id));
                self.listed = true;
            }
            Err(e) => {
                tracing::warn!(
                    pipeline,
                    "snapshot jobs unlisted, listed at the next poll: {e}"
                );
                self.listed = false;
            }
        }
    }

    /// One poll: each job's running tables, from their documents, into the job; a job that
    /// ended, or is gone, is followed no more. The jobs that ended at this poll.
    pub async fn poll(&mut self, docs: &PipelineDocs, pipeline: &str) -> Vec<SnapshotJobDoc> {
        let mut done = Vec::new();
        if !self.listed {
            self.list(docs, pipeline).await;
        }
        let ids = &mut self.ids;
        if ids.is_empty() {
            return done;
        }
        // The jobs before the halts: the worker's start clears a table's halt, then records it
        // running, so a table read running here had its halt cleared before the halts are read.
        let mut jobs = vec![];
        let mut ended = vec![];
        for id in ids.iter() {
            match docs.snapshot_job(id).await {
                Ok(Some(v)) => jobs.push(v),
                Ok(None) => {
                    tracing::info!(pipeline, job = %id, "snapshot job gone");
                    ended.push(id.clone());
                }
                Err(e) => {
                    tracing::warn!(pipeline, job = %id, "snapshot job unfollowed this poll: {e}");
                }
            }
        }
        for id in ended.drain(..) {
            ids.remove(&id);
        }
        if jobs.is_empty() {
            return done;
        }
        let halts = match docs.halts().await {
            Ok(h) => h,
            Err(e) => {
                tracing::warn!(
                    pipeline,
                    "halts unread, snapshot jobs followed at the next poll: {e}"
                );
                return done;
            }
        };
        for v in jobs {
            let id = v.doc.job_id.clone();
            match follow(docs, v, &halts).await {
                Ok(Some(job)) => {
                    tracing::info!(pipeline, job = %id, status = ?job.status, "snapshot job ended");
                    ended.push(id);
                    done.push(job);
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(pipeline, job = %id, "snapshot job unfollowed this poll: {e}");
                }
            }
        }
        if ended.is_empty() {
            return done;
        }
        for id in ended {
            ids.remove(&id);
        }
        match docs.prune_snapshot_jobs(KEPT_ENDED_JOBS).await {
            Ok(0) => {}
            Ok(n) => tracing::info!(pipeline, deleted = n, "ended snapshot jobs pruned"),
            Err(e) => tracing::warn!(pipeline, "ended snapshot jobs unpruned: {e}"),
        }
        done
    }
}

/// Brings job `v`, as just read, up to date; `Some` once it has ended.
async fn follow(
    docs: &PipelineDocs,
    v: Versioned<SnapshotJobDoc>,
    halts: &HaltsDoc,
) -> Result<Option<SnapshotJobDoc>, StateError> {
    if v.doc.is_finished() {
        return Ok(Some(v.doc));
    }
    let mut seen = BTreeMap::new();
    for t in v
        .doc
        .tables
        .iter()
        .filter(|t| t.status == JobTableStatus::Running)
    {
        let doc = docs.table_snapshot(&t.table).await?.map(|v| v.doc);
        seen.insert(t.table.clone(), progress(&t.table, halts, doc.as_ref()));
    }
    let now = Timestamp::now();
    let mut next = v.doc.clone();
    apply(&mut next, &seen, now);
    next.settle(now);
    if next == v.doc {
        return Ok(None);
    }
    let job = docs
        .update_snapshot_job(&v.doc.job_id, |j| {
            apply(j, &seen, now);
            j.settle(now);
        })
        .await?;
    Ok(job.filter(SnapshotJobDoc::is_finished))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bytes::Bytes;
    use data_avalanche_core::HaltReason;
    use data_avalanche_state::{
        DocStore, HALTS_KEY, JobCancel, JobStatus, SnapshotCursor, TableHalt,
    };
    use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
    use object_store::memory::InMemory;

    use jiff::SignedDuration;

    use super::*;

    /// A store that, once armed, does the worker's start right after its next `halts.json`
    /// read: it clears the table's halt, then records the table running.
    #[derive(Debug)]
    struct Starting {
        inner: Arc<dyn VersionedStore>,
        armed: Mutex<Option<(String, TableRef)>>,
    }

    #[async_trait]
    impl VersionedStore for Starting {
        async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
            let read = self.inner.get(key).await;
            let armed = if key == HALTS_KEY {
                self.armed.lock().unwrap().take()
            } else {
                None
            };
            if let Some((job, table)) = armed {
                let worker = PipelineDocs::new(DocStore::new(Arc::clone(&self.inner)));
                worker.clear_halt(&table).await.unwrap();
                worker
                    .update_snapshot_job(&job, |j| {
                        for t in &mut j.tables {
                            t.status = JobTableStatus::Running;
                        }
                        j.settle(Timestamp::now());
                    })
                    .await
                    .unwrap();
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

    fn starting() -> (Arc<Starting>, PipelineDocs) {
        let inner: Arc<dyn VersionedStore> =
            Arc::new(ObjectStoreVersioned::new(Arc::new(InMemory::new()), "p").unwrap());
        let store = Arc::new(Starting {
            inner,
            armed: Mutex::new(None),
        });
        let docs = PipelineDocs::new(DocStore::new(Arc::clone(&store) as Arc<dyn VersionedStore>));
        (store, docs)
    }

    #[tokio::test]
    async fn a_halt_the_job_s_start_cleared_doesn_t_fail_the_job() {
        let (store, docs) = starting();
        let a = TableRef::new("public", "a");
        docs.record_halt(&TableHalt {
            table: a.clone(),
            reason: HaltReason::TableDropped,
            at: "pg:0/10".parse().unwrap(),
            copy: false,
        })
        .await
        .unwrap();
        let mut running = doc(SnapshotStatus::InProgress);
        running.start_position = Some("pg:0/20".parse().unwrap());
        docs.save_table_snapshot(&running).await.unwrap();
        let job = SnapshotJobDoc::new("j1".into(), vec![a.clone()], "api".into(), Timestamp::now());
        docs.create_snapshot_job(&job).await.unwrap();
        let mut jobs = Jobs::default();
        jobs.list(&docs, "p").await;

        // The worker's start clears the halt, then records the table running, while the poll
        // reads.
        *store.armed.lock().unwrap() = Some(("j1".into(), a.clone()));
        jobs.poll(&docs, "p").await;
        jobs.poll(&docs, "p").await;

        let job = docs.snapshot_job("j1").await.unwrap().unwrap().doc;
        assert_eq!(job.status, JobStatus::Running, "{job:?}");
        assert_eq!(job.tables[0].status, JobTableStatus::Running, "{job:?}");
        assert_eq!(job.tables[0].error, None);
        assert!(docs.halts().await.unwrap().tables.is_empty());
    }

    #[tokio::test]
    async fn a_job_that_is_gone_is_followed_no_more() {
        let (_, docs) = starting();
        let mut jobs = Jobs {
            ids: BTreeSet::from(["gone".to_owned()]),
            listed: true,
        };
        jobs.poll(&docs, "p").await;
        assert!(jobs.ids.is_empty());
    }

    fn running_job(id: &str) -> SnapshotJobDoc {
        let mut job = SnapshotJobDoc::new(
            id.into(),
            vec![TableRef::new("public", "a")],
            "api".into(),
            Timestamp::now(),
        );
        job.status = JobStatus::Running;
        job.tables[0].status = JobTableStatus::Running;
        job
    }

    /// A table that ends records when; the job's end is the poll's.
    #[tokio::test]
    async fn a_table_that_ends_records_when() {
        let (_, docs) = starting();
        docs.create_snapshot_job(&running_job("j1")).await.unwrap();
        let mut done = doc(SnapshotStatus::Completed);
        done.row_count = Some(3);
        docs.save_table_snapshot(&done).await.unwrap();
        let before = Timestamp::now();
        let mut jobs = Jobs::default();
        jobs.list(&docs, "p").await;
        let ended = jobs.poll(&docs, "p").await;
        assert_eq!(ended.len(), 1);
        let t = &ended[0].tables[0];
        assert_eq!(t.status, JobTableStatus::Completed);
        assert_eq!(t.rows_done, 3);
        assert!(t.ended_at.is_some_and(|at| at >= before), "{t:?}");
        assert_eq!(t.ended_at, ended[0].finished_at);
    }

    /// D-M13c.2: a cancelled job's copy whose document the start abandoned, or whose table it
    /// halted `COPY_CANCELLED`, isn't failed: the start ends it cancelled, and the poll after
    /// reports the job so.
    #[tokio::test]
    async fn a_cancelled_job_s_stopped_copy_isn_t_failed() {
        let (_, docs) = starting();
        let a = TableRef::new("public", "a");
        let mut job = running_job("j1");
        job.cancel = Some(JobCancel {
            by: "ops".into(),
            role: "operator".into(),
            at: Timestamp::now(),
            note: None,
        });
        docs.create_snapshot_job(&job).await.unwrap();
        docs.save_table_snapshot(&doc(SnapshotStatus::None))
            .await
            .unwrap();
        docs.record_halt(&TableHalt {
            table: a.clone(),
            reason: HaltReason::CopyCancelled { job: "j1".into() },
            at: "pg:0/10".parse().unwrap(),
            copy: false,
        })
        .await
        .unwrap();
        let mut jobs = Jobs::default();
        jobs.list(&docs, "p").await;
        assert!(jobs.poll(&docs, "p").await.is_empty());
        let j = docs.snapshot_job("j1").await.unwrap().unwrap().doc;
        assert_eq!(j.tables[0].status, JobTableStatus::Running, "{j:?}");
        // The start ends it.
        docs.update_snapshot_job("j1", |j| {
            j.tables[0].end(JobTableStatus::Cancelled, None, Timestamp::now());
            j.settle(Timestamp::now());
        })
        .await
        .unwrap();
        let ended = jobs.poll(&docs, "p").await;
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].status, JobStatus::Cancelled);
    }

    /// A job a start ended between two listings (a cancel's restart, then another job's) is
    /// still reported: a listing adds to the jobs followed.
    #[tokio::test]
    async fn a_job_a_start_ended_between_listings_is_reported() {
        let (_, docs) = starting();
        docs.create_snapshot_job(&running_job("j1")).await.unwrap();
        let mut jobs = Jobs::default();
        jobs.list(&docs, "p").await;
        docs.update_snapshot_job("j1", |j| {
            j.tables[0].end(JobTableStatus::Cancelled, None, Timestamp::now());
            j.settle(Timestamp::now());
        })
        .await
        .unwrap();
        jobs.list(&docs, "p").await;
        let ended = jobs.poll(&docs, "p").await;
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert_eq!(ended[0].job_id, "j1");
        assert!(jobs.ids.is_empty());
    }

    /// A job that ends at a poll deletes the ended jobs past the newest [`KEPT_ENDED_JOBS`]
    /// (DA-SNAP-16).
    #[tokio::test]
    async fn a_job_that_ends_prunes_the_oldest_ended_jobs() {
        let (_, docs) = starting();
        let a = TableRef::new("public", "a");
        let t0 = Timestamp::now() - SignedDuration::from_hours(24);
        for i in 0..KEPT_ENDED_JOBS {
            let mut old =
                SnapshotJobDoc::new(format!("old-{i:03}"), vec![a.clone()], "api".into(), t0);
            old.status = JobStatus::Completed;
            old.finished_at = Some(t0 + SignedDuration::from_secs(i as i64));
            docs.create_snapshot_job(&old).await.unwrap();
        }
        let mut job =
            SnapshotJobDoc::new("j1".into(), vec![a.clone()], "api".into(), Timestamp::now());
        job.status = JobStatus::Running;
        job.tables[0].status = JobTableStatus::Running;
        docs.create_snapshot_job(&job).await.unwrap();
        let mut done = doc(SnapshotStatus::Completed);
        done.row_count = Some(3);
        docs.save_table_snapshot(&done).await.unwrap();
        let mut jobs = Jobs::default();
        jobs.list(&docs, "p").await;
        jobs.poll(&docs, "p").await;

        let ids: Vec<String> = docs
            .snapshot_jobs()
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.doc.job_id)
            .collect();
        assert_eq!(ids.len(), KEPT_ENDED_JOBS);
        assert!(
            !ids.contains(&"old-000".to_owned()),
            "the oldest ended job goes"
        );
        assert!(ids.contains(&"j1".to_owned()) && ids.contains(&"old-001".to_owned()));
    }

    fn doc(status: SnapshotStatus) -> TableSnapshotDoc {
        TableSnapshotDoc {
            table: TableRef::new("public", "a"),
            status,
            start_position: None,
            cursor: None,
            row_count: None,
            completed_at: None,
            run: None,
        }
    }

    #[test]
    fn a_running_table_s_progress_is_its_documents() {
        let a = TableRef::new("public", "a");
        let none = HaltsDoc::default();
        let mut running = doc(SnapshotStatus::InProgress);
        assert_eq!(
            progress(&a, &none, Some(&running)),
            Progress::Running { rows_done: 0 }
        );
        running.cursor = Some(SnapshotCursor {
            key: vec![],
            chunk_size: 10,
            rows_done: 20,
            collation: None,
            replay: None,
        });
        assert_eq!(
            progress(&a, &none, Some(&running)),
            Progress::Running { rows_done: 20 }
        );
        let mut done = doc(SnapshotStatus::Completed);
        done.row_count = Some(25);
        assert_eq!(
            progress(&a, &none, Some(&done)),
            Progress::Completed { rows: 25 }
        );
        for stopped in [Some(doc(SnapshotStatus::None)), None] {
            assert_eq!(
                progress(&a, &none, stopped.as_ref()),
                Progress::Failed("its snapshot stopped before it completed".into())
            );
        }
        let halted = HaltsDoc {
            tables: vec![TableHalt {
                table: a.clone(),
                reason: HaltReason::SnapshotTimeout { limit_secs: 60 },
                at: "pg:0/10".parse().unwrap(),
                copy: false,
            }],
            since: vec![],
        };
        let Progress::Failed(why) = progress(&a, &halted, Some(&running)) else {
            panic!("a halt fails the table")
        };
        assert!(why.starts_with("SNAPSHOT_TIMEOUT: "), "{why}");
    }
}
