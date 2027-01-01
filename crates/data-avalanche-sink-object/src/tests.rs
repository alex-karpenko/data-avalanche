//! The sink against an in-memory store: the append protocol, the guard, the fence, the crash
//! cleanup, evolve and the table listing. The late-commit cases also run on a store with S3's
//! versions (an ETag that is the content's hash).

use std::fmt;
use std::hash::{DefaultHasher, Hasher};
use std::io::Read;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;

use data_avalanche_codec::Encoding;
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, CommitMarker, CommitOutcome,
    EvolveOutcome, ObjectSinkDetail, Op, PositionRange, Row, SchemaChange, SchemaDelta, Sink,
    SinkDetail, SinkError, SourcePosition, SourceSeq, TableChangeLog, TableChangeSet, TableRef,
    TableSchema, TableSinkFacts, TableSpec,
};
use data_avalanche_pipeline::{Lineage, TableLog};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UpdateVersion,
};

use crate::sink::AfterFiles;
use crate::{Compression, ObjectSink, ObjectSinkConfig};

const DAY: i64 = 19_699; // 2023-12-08

fn items() -> TableRef {
    TableRef::new("public", "items")
}

fn schema(note: bool) -> TableSchema {
    let mut columns = vec![
        ColumnSchema::new("id", V::Int64, "bigint").not_null(),
        ColumnSchema::new("doc", V::Text, "text"),
    ];
    if note {
        columns.push(ColumnSchema::new("note", V::Text, "text"));
    }
    TableSchema::new(items(), columns, vec!["id".into()]).unwrap()
}

fn sink_of(store: &Arc<dyn ObjectStore>, pipeline: &str, compression: Compression) -> ObjectSink {
    ObjectSink::new(
        Arc::clone(store),
        ObjectSinkConfig {
            pipeline_id: pipeline.into(),
            prefix: "lake/p".into(),
            encoding: Encoding::Jsonl,
            compression,
            location: "memory:///lake/p/".into(),
        },
    )
    .unwrap()
}

async fn created(store: &Arc<dyn ObjectStore>) -> ObjectSink {
    let s = sink_of(store, "p", Compression::None);
    s.ensure_table(&TableSpec::new(&schema(false), vec![]).unwrap())
        .await
        .unwrap();
    s
}

fn memory() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

fn s3_like() -> Arc<dyn ObjectStore> {
    Arc::new(ContentTagged::default())
}

/// An in-memory store with S3's versions: an object's ETag is a hash of its content (S3's is the
/// MD5), so a rewrite of the same bytes keeps it, and a stale `PutMode::Update` against it still
/// succeeds. (`InMemory` advances its ETag on every write.)
#[derive(Debug, Default)]
struct ContentTagged {
    inner: InMemory,
}

impl fmt::Display for ContentTagged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ContentTagged")
    }
}

fn content_tag(bytes: &[u8]) -> String {
    let mut h = DefaultHasher::new();
    h.write(bytes);
    format!("{:016x}", h.finish())
}

impl ContentTagged {
    /// The object's content tag and the inner store's version of it.
    async fn current(
        &self,
        location: &Path,
    ) -> object_store::Result<Option<(String, UpdateVersion)>> {
        match self.inner.get(location).await {
            Ok(r) => {
                let inner = UpdateVersion {
                    e_tag: r.meta.e_tag.clone(),
                    version: r.meta.version.clone(),
                };
                Ok(Some((content_tag(&r.bytes().await?), inner)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

#[async_trait]
impl ObjectStore for ContentTagged {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let tag = content_tag(&Bytes::from(payload.clone()));
        let mode = match opts.mode {
            // The content tag is compared; the inner store's own version makes the check and the
            // write one compare-and-swap.
            PutMode::Update(expected) => match self.current(location).await? {
                Some((now, inner)) if Some(&now) == expected.e_tag.as_ref() => {
                    PutMode::Update(inner)
                }
                _ => {
                    return Err(object_store::Error::Precondition {
                        path: location.to_string(),
                        source: "the ETag doesn't match".into(),
                    });
                }
            },
            mode => mode,
        };
        let opts = PutOptions { mode, ..opts };
        let mut r = self.inner.put_opts(location, payload, opts).await?;
        r.e_tag = Some(tag);
        r.version = None;
        Ok(r)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let mut r = self.inner.get_opts(location, options).await?;
        // The tests' reads and writes are sequential: the tag read here is the content's.
        if let Some((tag, _)) = self.current(location).await? {
            r.meta.e_tag = Some(tag);
            r.meta.version = None;
        }
        Ok(r)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn the_s3_like_store_keeps_a_version_across_a_same_bytes_rewrite() {
    let store = s3_like();
    let at = Path::from("k");
    let v1 = store
        .put(&at, Bytes::from_static(b"a").into())
        .await
        .unwrap();
    let up = |v: &PutResult| PutOptions {
        mode: PutMode::Update(UpdateVersion {
            e_tag: v.e_tag.clone(),
            version: None,
        }),
        ..Default::default()
    };
    let v2 = store
        .put_opts(&at, Bytes::from_static(b"a").into(), up(&v1))
        .await
        .unwrap();
    assert_eq!(v1.e_tag, v2.e_tag, "the same bytes, the same version");
    store
        .put_opts(&at, Bytes::from_static(b"b").into(), up(&v1))
        .await
        .expect("a stale update against the same bytes lands");
    let e = store
        .put_opts(&at, Bytes::from_static(b"c").into(), up(&v1))
        .await
        .unwrap_err();
    assert!(matches!(e, object_store::Error::Precondition { .. }), "{e}");
}

/// A transaction: its commit LSN, its inserts (`id`, `doc`), and its commit hour after `DAY`.
type Txn<'a> = (u64, &'a [(i64, &'a str)], i64);

/// One committed transaction per `(commit, rows)`, each row an insert of `(id, doc)` committed at
/// `DAY` plus `hour` hours; the transaction's identity is its commit − 5.
fn log(txns: &[Txn<'_>], note: bool) -> TableChangeLog {
    log_of(schema(note), txns)
}

/// `items` without a key: a table with no primary key, as a changelog pipeline tracks it.
fn keyless() -> TableSchema {
    TableSchema::new(items(), schema(false).columns().to_vec(), vec![]).unwrap()
}

/// [`log`] of `schema` (`items`, with a `note` column or not, keyed or not).
fn log_of(schema: TableSchema, txns: &[Txn<'_>]) -> TableChangeLog {
    let note = schema.columns().iter().any(|c| c.name == "note");
    let mut tl = TableLog::new(schema);
    let mut seq = 0;
    for (commit, rows, hour) in txns {
        let txn = SourcePosition::Pg(Lsn(commit - 5));
        for (id, doc) in *rows {
            seq += 1;
            let mut values = vec![
                ("id".into(), C::Int64(*id)),
                ("doc".into(), C::Text((*doc).into())),
            ];
            if note {
                values.push(("note".into(), C::Text("n".into())));
            }
            tl.apply(&CdcEvent {
                op: Op::Insert,
                table: items(),
                before: None,
                after: Some(Row(values)),
                source_pos: txn.clone(),
                change_seq: SourceSeq::Pg(Lsn(commit * 10 + seq)),
                xid: *commit,
                commit_ts_micros: DAY * 86_400_000_000 + hour * 3_600_000_000,
            })
            .unwrap();
        }
        tl.commit_txn(&txn, &SourcePosition::Pg(Lsn(*commit)), true);
    }
    let end = txns.last().map_or(1, |t| t.0);
    tl.flush(
        &Lineage {
            source_db: "db".into(),
            pipeline: "p".into(),
        },
        PositionRange {
            start: SourcePosition::Pg(Lsn(1)),
            end: SourcePosition::Pg(Lsn(end)),
            last_change: SourcePosition::Pg(Lsn(end)),
        },
        None,
    )
}

fn marker(epoch: u64, log: &TableChangeLog) -> CommitMarker {
    CommitMarker {
        owner_epoch: epoch,
        committed_position: log.position.end.clone(),
        pipeline_id: "p".into(),
        pin: log.pin(),
        snapshot: log.step.clone(),
    }
}

async fn append(s: &ObjectSink, l: TableChangeLog, epoch: u64) -> CommitOutcome {
    let m = marker(epoch, &l);
    s.append(l, m).await.unwrap()
}

/// Every event's `id`, file by file in name order, each file's lines in order.
async fn ids(s: &ObjectSink) -> Vec<i64> {
    let mut out = vec![];
    for key in s.files(&items()).await.unwrap() {
        let mut text = String::new();
        let bytes = s.read(&key).await.unwrap();
        if key.ends_with(".gz") {
            flate2::read::GzDecoder::new(&bytes[..])
                .read_to_string(&mut text)
                .unwrap();
        } else if key.ends_with(".zst") {
            zstd::stream::read::Decoder::new(&bytes[..])
                .unwrap()
                .read_to_string(&mut text)
                .unwrap();
        } else {
            text = String::from_utf8(bytes.to_vec()).unwrap();
        }
        for line in text.lines() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            out.push(v["id"].as_i64().unwrap());
        }
    }
    out
}

#[tokio::test]
async fn an_append_writes_a_file_per_day_and_commits_the_marker() {
    let store = memory();
    let s = created(&store).await;
    let l = log(
        &[(100, &[(1, "a")], 1), (200, &[(2, "b"), (3, "c")], 25)],
        false,
    );
    assert!(matches!(
        append(&s, l, 1).await,
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(
        s.files(&items()).await.unwrap(),
        [
            "public/items/dt=2023-12-08/part-00000000000000000001-e0000000001.jsonl",
            "public/items/dt=2023-12-09/part-00000000000000000001-e0000000001.jsonl",
        ]
    );
    assert_eq!(ids(&s).await, [1, 2, 3]);
    let state = s.table_state(&items()).await.unwrap();
    assert!(state.exists);
    assert_eq!(state.identifier, ["id"]);
    assert_eq!(
        state.marker.unwrap().committed_position,
        SourcePosition::Pg(Lsn(200))
    );
    let (doc, _) = s.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!((doc.sequence, doc.pending), (1, None));
    let facts = s.facts(&items()).await.unwrap().unwrap();
    assert_eq!(
        facts.location.as_deref(),
        Some("memory:///lake/p/public/items/")
    );
    assert_eq!(facts.version, 1);
}

/// The table's page: its newest day's last file, and today's files (none here: the events are
/// of 2023). The Sink panel: the last file written, in the bucket's terms.
#[tokio::test]
async fn a_table_s_facts_name_its_newest_file_and_the_sink_its_last() {
    let store = memory();
    let s = created(&store).await;
    assert_eq!(
        s.detail(),
        Some(SinkDetail::ObjectStore(ObjectSinkDetail::default()))
    );
    let l = log(
        &[(100, &[(1, "a")], 1), (200, &[(2, "b"), (3, "c")], 25)],
        false,
    );
    append(&s, l, 1).await;
    append(&s, log(&[(300, &[(4, "d")], 1)], false), 1).await;
    let Some(TableSinkFacts::ObjectStore(files)) = s.facts(&items()).await.unwrap().unwrap().detail
    else {
        panic!("an object store table's facts")
    };
    assert_eq!(
        files.last_file.as_deref(),
        Some("dt=2023-12-09/part-00000000000000000001-e0000000001.jsonl"),
        "the newest day's last file, not the last written (an older day's)"
    );
    assert_eq!(
        files.today,
        format!("dt={}", jiff::Timestamp::now().strftime("%Y-%m-%d"))
    );
    assert_eq!((files.today_files, files.today_bytes), (0, 0));
    let Some(SinkDetail::ObjectStore(d)) = s.detail() else {
        panic!("the object store's detail")
    };
    assert_eq!(
        d.last_file.as_deref(),
        Some(
            "memory:///lake/p/public/items/dt=2023-12-08/part-00000000000000000002-e0000000001.jsonl"
        )
    );
    assert!(d.last_file_at.is_some());
    // An event of today's (UTC) day: its file is the newest, and today's folder counts it.
    let hour = (jiff::Timestamp::now().as_second() / 86_400 - DAY) * 24;
    append(&s, log(&[(400, &[(5, "e")], hour)], false), 1).await;
    let Some(TableSinkFacts::ObjectStore(files)) = s.facts(&items()).await.unwrap().unwrap().detail
    else {
        panic!("an object store table's facts")
    };
    assert_eq!(
        files.last_file,
        Some(format!(
            "{}/part-00000000000000000003-e0000000001.jsonl",
            files.today
        ))
    );
    assert_eq!(files.today_files, 1);
    assert!(files.today_bytes > 0);
}

/// A file no committed marker counts (an older epoch's attempt at the next sequence, which the
/// next append deletes) isn't the newest file, nor one of today's: a reader doesn't keep it.
#[tokio::test]
async fn a_table_s_facts_count_only_the_files_the_marker_counts() {
    let store = memory();
    let s = created(&store).await;
    let hour = (jiff::Timestamp::now().as_second() / 86_400 - DAY) * 24;
    append(&s, log(&[(100, &[(1, "a")], hour)], false), 2).await;
    let Some(TableSinkFacts::ObjectStore(files)) = s.facts(&items()).await.unwrap().unwrap().detail
    else {
        panic!("an object store table's facts")
    };
    let committed = files.last_file.clone().expect("the append's file");
    assert!(
        committed.ends_with("part-00000000000000000001-e0000000002.jsonl"),
        "{committed}"
    );
    let (today_files, today_bytes) = (files.today_files, files.today_bytes);
    for stray in ["part-00000000000000000002-e0000000001.jsonl", "notes.txt"] {
        let key = format!("lake/p/public/items/{}/{stray}", files.today);
        store
            .put(&Path::from(key.as_str()), PutPayload::from(vec![b'x'; 64]))
            .await
            .unwrap();
    }
    let facts = s.facts(&items()).await.unwrap().unwrap();
    assert_eq!(facts.version, 1);
    let Some(TableSinkFacts::ObjectStore(files)) = facts.detail else {
        panic!("an object store table's facts")
    };
    assert_eq!(files.last_file, Some(committed));
    assert_eq!(
        (files.today_files, files.today_bytes),
        (today_files, today_bytes)
    );
}

/// Of the files that share a sequence only the highest epoch's count (a stale node's late
/// write at a committed sequence is no file of the log): one file, and that epoch's bytes.
#[tokio::test]
async fn a_table_s_facts_count_the_highest_epoch_of_a_sequence() {
    let store = memory();
    let s = created(&store).await;
    let hour = (jiff::Timestamp::now().as_second() / 86_400 - DAY) * 24;
    append(&s, log(&[(100, &[(1, "a")], hour)], false), 2).await;
    let Some(TableSinkFacts::ObjectStore(files)) = s.facts(&items()).await.unwrap().unwrap().detail
    else {
        panic!("an object store table's facts")
    };
    let (today_files, today_bytes) = (files.today_files, files.today_bytes);
    assert_eq!(today_files, 1);
    let put = |name: &'static str, size: usize| {
        let key = format!("lake/p/public/items/{}/{name}", files.today);
        let store = store.clone();
        async move {
            store
                .put(
                    &Path::from(key.as_str()),
                    PutPayload::from(vec![b'x'; size]),
                )
                .await
                .unwrap();
        }
    };
    let count = || async {
        let Some(TableSinkFacts::ObjectStore(f)) = s.facts(&items()).await.unwrap().unwrap().detail
        else {
            panic!("an object store table's facts")
        };
        (f.today_files, f.today_bytes, f.last_file)
    };
    // A late write of an older epoch at the committed sequence: not counted.
    put("part-00000000000000000001-e0000000001.jsonl", 64).await;
    let (n, bytes, last) = count().await;
    assert_eq!((n, bytes), (today_files, today_bytes));
    assert!(last.unwrap().ends_with("-e0000000002.jsonl"));
    // A higher epoch's file at that sequence replaces it: one file, its bytes.
    put("part-00000000000000000001-e0000000003.jsonl", 77).await;
    let (n, bytes, last) = count().await;
    assert_eq!((n, bytes), (1, 77));
    assert!(last.unwrap().ends_with("-e0000000003.jsonl"));
}

#[tokio::test]
async fn a_replayed_log_is_skipped_and_a_longer_one_appends_the_rest() {
    let store = memory();
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    let again = log(&[(100, &[(1, "a")], 1)], false);
    assert_eq!(append(&s, again, 1).await, CommitOutcome::SkippedCovered);
    let longer = log(&[(100, &[(1, "a")], 1), (200, &[(2, "b")], 1)], false);
    append(&s, longer, 1).await;
    assert_eq!(ids(&s).await, [1, 2], "each event once");
}

#[tokio::test]
async fn a_crash_after_the_files_is_cleaned_up_by_the_next_append() {
    let store = memory();
    let s = created(&store).await;
    *s.after_files.lock().unwrap() = AfterFiles::Crash;
    let l = log(&[(100, &[(1, "a")], 1)], false);
    let m = marker(1, &l);
    assert!(s.append(l, m).await.unwrap_err().is_transient());
    let (doc, _) = s.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!(doc.position, None, "nothing committed");
    assert_eq!(doc.pending.as_ref().unwrap().files.len(), 1);
    assert_eq!(ids(&s).await, [1], "the crashed attempt's file is listed");
    // The restart (a new owner) replays the transaction, and one more.
    let restarted = sink_of(&store, "p", Compression::None);
    let l = log(&[(100, &[(1, "a")], 1), (200, &[(2, "b")], 1)], false);
    append(&restarted, l, 2).await;
    assert_eq!(
        restarted.files(&items()).await.unwrap(),
        ["public/items/dt=2023-12-08/part-00000000000000000001-e0000000002.jsonl"]
    );
    assert_eq!(ids(&restarted).await, [1, 2]);
}

#[tokio::test]
async fn a_zombie_is_fenced_and_its_files_never_replace_the_owners() {
    let store = memory();
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    // Epoch 1 stalls after its files (a zombie); epoch 2 takes over and commits.
    *s.after_files.lock().unwrap() = AfterFiles::Crash;
    let zombie = log(&[(200, &[(2, "zombie")], 1)], false);
    let m = marker(1, &zombie);
    assert!(s.append(zombie.clone(), m.clone()).await.is_err());
    let owner = sink_of(&store, "p", Compression::None);
    let l = log(&[(200, &[(2, "b")], 1), (300, &[(3, "c")], 1)], false);
    append(&owner, l, 2).await;
    // The zombie wakes: fenced, whatever it retries.
    *s.after_files.lock().unwrap() = AfterFiles::Continue;
    assert_eq!(
        s.append(zombie, m).await.unwrap(),
        CommitOutcome::Fenced { current_epoch: 2 }
    );
    let delta = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
            "x",
            V::Text,
            "text",
        ))],
    };
    assert_eq!(
        s.evolve(&items(), &delta, 1).await.unwrap(),
        EvolveOutcome::Fenced { current_epoch: 2 }
    );
    assert_eq!(
        ids(&owner).await,
        [1, 2, 3],
        "the zombie's file was deleted"
    );
}

/// The rule the docs give a reader that lists the files: the committed ones are those whose
/// sequence is at most the marker's, and of the files that share a sequence, the highest epoch's.
/// A fenced node whose file lands after the new owner deleted its pending ones leaves an orphan of
/// the same sequence and a lower epoch.
#[tokio::test]
async fn a_late_zombie_file_loses_to_the_owners_by_its_epoch() {
    let store = memory();
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    *s.after_files.lock().unwrap() = AfterFiles::Crash;
    let zombie = log(&[(200, &[(2, "zombie")], 1)], false);
    assert!(s.append(zombie.clone(), marker(1, &zombie)).await.is_err());
    let late = s.files(&items()).await.unwrap().pop().unwrap();
    assert!(
        late.ends_with("part-00000000000000000002-e0000000001.jsonl"),
        "{late}"
    );
    let bytes = s.read(&late).await.unwrap();
    let owner = sink_of(&store, "p", Compression::None);
    append(
        &owner,
        log(&[(200, &[(2, "b")], 1), (300, &[(3, "c")], 1)], false),
        2,
    )
    .await;
    // The zombie's PUT lands now, after the owner deleted it.
    store
        .put(&format!("lake/p/{late}").as_str().into(), bytes.into())
        .await
        .unwrap();
    assert_eq!(ids(&owner).await, [1, 2, 2, 3], "a lister sees the orphan");
    let (doc, _) = owner.marker_doc(&items()).await.unwrap().unwrap();
    let name = |k: &str| {
        let f = k.rsplit('/').next().unwrap();
        let seq: u64 = f[5..25].parse().unwrap();
        let epoch: u64 = f[27..37].parse().unwrap();
        (seq, epoch)
    };
    let files = owner.files(&items()).await.unwrap();
    let committed: Vec<&String> = files
        .iter()
        .filter(|k| {
            let (seq, epoch) = name(k);
            seq <= doc.sequence && files.iter().all(|o| name(o).0 != seq || name(o).1 <= epoch)
        })
        .collect();
    assert_eq!(committed.len(), 2);
    assert!(
        committed
            .iter()
            .all(|k| !k.ends_with("-e0000000001.jsonl") || name(k).0 == 1)
    );
    assert!(!committed.contains(&&late));
}

#[tokio::test]
async fn a_lost_commit_deletes_its_own_files() {
    let store = memory();
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    // A newer owner writes the marker between this append's files and its commit.
    *s.after_files.lock().unwrap() = AfterFiles::Steal(2);
    let l = log(&[(200, &[(2, "b")], 1)], false);
    assert_eq!(
        append(&s, l, 1).await,
        CommitOutcome::Fenced { current_epoch: 2 }
    );
    assert_eq!(ids(&s).await, [1], "the lost append's file is gone");
}

#[tokio::test]
async fn a_lost_commit_that_landed_keeps_its_files() {
    let store = memory();
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    // Our commit lands, its answer is lost, and a newer owner's intent follows before the
    // re-read: the stored document differs from ours but already counts our files.
    *s.after_files.lock().unwrap() = AfterFiles::Overtaken;
    let l = log(&[(200, &[(2, "b")], 1)], false);
    assert_eq!(
        append(&s, l, 1).await,
        CommitOutcome::Fenced { current_epoch: 2 }
    );
    assert_eq!(ids(&s).await, [1, 2], "the committed file stays");
}

/// An older owner's commit compare-and-swap lands late, after the new owner read the marker and
/// deleted the pending files (S-M19e.6). The new owner claims the marker before it deletes, so the
/// late commit loses: it can never count deleted files.
#[tokio::test]
async fn a_late_commit_of_an_older_owner_loses_to_the_claim() {
    late_commit_of_an_older_owner(memory()).await;
}

#[tokio::test]
async fn a_late_commit_of_an_older_owner_loses_to_the_claim_on_s3() {
    late_commit_of_an_older_owner(s3_like()).await;
}

async fn late_commit_of_an_older_owner(store: Arc<dyn ObjectStore>) {
    let old = created(&store).await;
    append(&old, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    // Epoch 1 writes its intent and its file, and sends its commit: the answer never comes.
    *old.after_files.lock().unwrap() = AfterFiles::Hold;
    let l = log(&[(200, &[(2, "b")], 1)], false);
    let m = marker(1, &l);
    assert!(old.append(l, m).await.is_err());
    // Epoch 2 takes over; epoch 1's commit lands just after epoch 2 deleted the pending file.
    let owner = sink_of(&store, "p", Compression::None);
    *owner.late.lock().unwrap() = old.held.lock().unwrap().take();
    let l = log(&[(200, &[(2, "b")], 1), (300, &[(3, "c")], 1)], false);
    let outcome = append(&owner, l, 2).await;
    assert_eq!(ids(&owner).await, [1, 2, 3], "each event once");
    assert_eq!(
        *owner.late_landed.lock().unwrap(),
        Some(false),
        "the older owner's commit lost"
    );
    assert!(
        matches!(outcome, CommitOutcome::Committed { version: 2, .. }),
        "{outcome:?}"
    );
    assert_eq!(
        owner.files(&items()).await.unwrap(),
        [
            "public/items/dt=2023-12-08/part-00000000000000000001-e0000000001.jsonl",
            "public/items/dt=2023-12-08/part-00000000000000000002-e0000000002.jsonl",
        ]
    );
    let (doc, _) = owner.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!(
        (doc.owner_epoch, doc.claims, doc.sequence, doc.pending),
        (2, 1, 2, None)
    );
}

/// The same with one epoch: our own earlier commit, answered `Transient`, lands late in the
/// writer's retry of the same log. On S3 too, where a version is the content's hash: the claim
/// raises the claim count, so its bytes, and the version, change.
#[tokio::test]
async fn a_late_commit_of_our_own_loses_to_the_claim() {
    late_commit_of_our_own(memory()).await;
}

#[tokio::test]
async fn a_late_commit_of_our_own_loses_to_the_claim_on_s3() {
    late_commit_of_our_own(s3_like()).await;
}

async fn late_commit_of_our_own(store: Arc<dyn ObjectStore>) {
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    *s.after_files.lock().unwrap() = AfterFiles::Hold;
    let l = log(&[(200, &[(2, "b")], 1)], false);
    let m = marker(1, &l);
    assert!(s.append(l.clone(), m.clone()).await.is_err());
    *s.after_files.lock().unwrap() = AfterFiles::Continue;
    let held = s.held.lock().unwrap().take();
    *s.late.lock().unwrap() = held;
    let outcome = s.append(l, m).await.unwrap();
    assert_eq!(ids(&s).await, [1, 2], "each event once");
    assert_eq!(
        *s.late_landed.lock().unwrap(),
        Some(false),
        "the earlier commit lost"
    );
    assert!(
        matches!(outcome, CommitOutcome::Committed { version: 2, .. }),
        "{outcome:?}"
    );
    let (doc, _) = s.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!(
        (doc.claims, doc.sequence, doc.pending),
        (1, 2, None),
        "the claim raised the count; the commit carried it"
    );
}

#[tokio::test]
async fn a_same_epoch_retry_after_a_crash_rewrites_its_own_file() {
    let store = memory();
    let s = created(&store).await;
    *s.after_files.lock().unwrap() = AfterFiles::Crash;
    let l = log(&[(100, &[(1, "a")], 1)], false);
    let m = marker(1, &l);
    assert!(s.append(l.clone(), m.clone()).await.is_err());
    *s.after_files.lock().unwrap() = AfterFiles::Continue;
    assert!(matches!(
        s.append(l, m).await.unwrap(),
        CommitOutcome::Committed { version: 1, .. }
    ));
    assert_eq!(s.files(&items()).await.unwrap().len(), 1);
    assert_eq!(ids(&s).await, [1], "each id once");
}

#[tokio::test]
async fn a_table_of_another_pipeline_is_refused() {
    let store = memory();
    created(&store).await;
    let other = sink_of(&store, "q", Compression::None);
    let l = log(&[(100, &[(1, "a")], 1)], false);
    let m = CommitMarker {
        pipeline_id: "q".into(),
        ..marker(1, &l)
    };
    let e = other.append(l, m).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason.contains("the marker is pipeline \"p\"'s, this sink writes for \"q\"")),
        "{e}"
    );
    let (doc, _) = other.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!(
        (doc.sequence, doc.position, doc.pending),
        (0, None, None),
        "the pipeline p's document is unchanged"
    );
}

#[tokio::test]
async fn evolve_refuses_a_table_of_another_pipeline() {
    let store = memory();
    created(&store).await;
    let key = "lake/p/public/items/_data_avalanche/marker".into();
    let before = store.get(&key).await.unwrap().bytes().await.unwrap();
    let other = sink_of(&store, "q", Compression::None);
    let delta = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
            "note",
            V::Text,
            "text",
        ))],
    };
    let e = other.evolve(&items(), &delta, 1).await.unwrap_err();
    assert!(
        matches!(&e, SinkError::Permanent { reason } if reason == "table public.items: the marker is pipeline \"p\"'s, this sink writes for \"q\""),
        "{e}"
    );
    let after = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(before, after, "the pipeline p's marker is unchanged");
}

#[tokio::test]
async fn an_added_column_is_recorded_and_a_later_file_carries_it() {
    let store = memory();
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    // The log of a table with `note` is refused before `evolve`.
    let with_note = log(&[(200, &[(2, "b")], 1)], true);
    let m = marker(1, &with_note);
    let e = s.append(with_note.clone(), m.clone()).await.unwrap_err();
    assert!(
        e.to_string().contains("isn't in the table (evolve first)"),
        "{e}"
    );
    let delta = SchemaDelta {
        table: items(),
        changes: vec![
            SchemaChange::AddColumn(ColumnSchema::new("note", V::Text, "text")),
            SchemaChange::DropColumn("doc".into()),
        ],
    };
    assert_eq!(
        s.evolve(&items(), &delta, 1).await.unwrap(),
        EvolveOutcome::Degraded {
            warning: r#"column "doc" dropped: later files don't carry it, earlier ones keep it"#
                .into()
        }
    );
    let state = s.table_state(&items()).await.unwrap();
    assert!(state.schema.unwrap().field_with_name("note").is_ok());
    assert!(matches!(
        s.append(with_note, m).await.unwrap(),
        CommitOutcome::Committed { version: 2, .. }
    ));
    let files = s.files(&items()).await.unwrap();
    assert_eq!(files.len(), 2);
    let first = String::from_utf8(s.read(&files[0]).await.unwrap().to_vec()).unwrap();
    let later = String::from_utf8(s.read(&files[1]).await.unwrap().to_vec()).unwrap();
    assert!(!first.contains("\"note\""), "{first}");
    assert!(later.contains("\"note\""), "{later}");
    let rename = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::RenameColumn {
            from: "note".into(),
            to: "memo".into(),
            proven: true,
        }],
    };
    assert_eq!(
        s.evolve(&items(), &rename, 1).await.unwrap(),
        EvolveOutcome::Degraded {
            warning:
                r#"column "note" renamed to "memo": later files carry "memo", earlier ones "note""#
                    .into()
        }
    );
    let schema = s.table_state(&items()).await.unwrap().schema.unwrap();
    let (note, memo) = (
        schema.field_with_name("note").unwrap(),
        schema.field_with_name("memo").unwrap(),
    );
    assert!(memo.is_nullable());
    assert_eq!(memo.metadata(), note.metadata());
    assert_eq!(memo.data_type(), note.data_type());
    let changed = SchemaDelta {
        table: items(),
        changes: vec![SchemaChange::AddColumn(ColumnSchema::new(
            "note",
            V::Int64,
            "bigint",
        ))],
    };
    assert!(matches!(
        s.evolve(&items(), &changed, 1).await.unwrap(),
        EvolveOutcome::Unsupported { .. }
    ));
}

#[tokio::test]
async fn a_reposition_stores_its_own_position_and_writes_no_file() {
    let store = memory();
    let s = created(&store).await;
    append(&s, log(&[(100, &[(1, "a")], 1)], false), 1).await;
    let l = log(&[], false);
    let r = TableChangeLog::marker_only(
        items(),
        l.schema.clone(),
        l.identifier.clone(),
        SourcePosition::Pg(Lsn(5)),
        true,
    );
    // A reposition takes no sequence: it writes no file a reader could count.
    assert!(matches!(
        append(&s, r, 1).await,
        CommitOutcome::Committed { version: 1, .. }
    ));
    let (doc, _) = s.marker_doc(&items()).await.unwrap().unwrap();
    assert_eq!(doc.sequence, 1);
    let state = s.table_state(&items()).await.unwrap();
    let marker = state.marker.unwrap();
    assert_eq!(marker.committed_position, SourcePosition::Pg(Lsn(5)));
    assert_eq!(marker.pin, None);
    assert_eq!(s.files(&items()).await.unwrap().len(), 1);
}

/// M20a (DA-SINK-15): a keyless table's log (an empty identifier) is repositioned onto another
/// server's positions: the marker-only append under the empty identifier commits, stores the
/// reposition's own position, and leaves the events as they were.
#[tokio::test]
async fn a_keyless_log_is_repositioned() {
    let store = memory();
    let s = sink_of(&store, "p", Compression::None);
    s.ensure_table(&TableSpec::new(&keyless(), vec![]).unwrap())
        .await
        .unwrap();
    // A duplicate row, as a table with no key can hold.
    let l = log_of(keyless(), &[(100, &[(1, "a"), (1, "a")], 1)]);
    assert!(l.identifier.is_empty());
    let (schema, identifier) = (l.schema.clone(), l.identifier.clone());
    assert!(matches!(
        append(&s, l, 1).await,
        CommitOutcome::Committed { .. }
    ));
    assert_eq!(ids(&s).await, [1, 1]);
    // The new server's position sits below the old marker's.
    let r = TableChangeLog::marker_only(
        items(),
        schema,
        identifier,
        SourcePosition::Pg(Lsn(5)),
        true,
    );
    assert!(matches!(
        append(&s, r, 1).await,
        CommitOutcome::Committed { .. }
    ));
    let state = s.table_state(&items()).await.unwrap();
    assert!(state.identifier.is_empty(), "{:?}", state.identifier);
    let marker = state.marker.unwrap();
    assert_eq!(marker.committed_position, SourcePosition::Pg(Lsn(5)));
    assert_eq!(marker.pin, None);
    assert_eq!(ids(&s).await, [1, 1], "the events as they were");
    assert_eq!(s.files(&items()).await.unwrap().len(), 1);
}

/// A reposition raises the claim count too (S-M19e.8): within one epoch A(p1) -> R(p2) -> R2(p1)
/// must not rewrite A's bytes, or on S3 (a version is the content's hash) a reposition's commit
/// answered `Transient` and still in flight would land on A's version and move the position back.
#[tokio::test]
async fn a_stale_reposition_loses_after_the_position_returns_on_s3() {
    let store = s3_like();
    let s = created(&store).await;
    let a = log(&[(100, &[(1, "a")], 1)], false);
    let p1 = a.position.end.clone();
    append(&s, a, 1).await;
    let l = log(&[], false);
    let reposition = |to: SourcePosition| {
        TableChangeLog::marker_only(items(), l.schema.clone(), l.identifier.clone(), to, true)
    };
    // R(p2): its commit's answer is lost; it is still in flight.
    *s.after_files.lock().unwrap() = AfterFiles::Hold;
    let r = reposition(SourcePosition::Pg(Lsn(5)));
    let m = marker(1, &r);
    assert!(s.append(r.clone(), m.clone()).await.is_err());
    *s.after_files.lock().unwrap() = AfterFiles::Continue;
    // The retry lands, then a reposition back to p1.
    s.append(r, m).await.unwrap();
    let back = reposition(p1.clone());
    let m = marker(1, &back);
    s.append(back, m).await.unwrap();
    // The in-flight commit now lands against the version A left.
    let landed = s.land_held().await.unwrap();
    assert_eq!(landed, Some(false), "the stale reposition lost");
    let marker = s.table_state(&items()).await.unwrap().marker.unwrap();
    assert_eq!(marker.committed_position, p1);
}

#[tokio::test]
async fn held_tables_are_the_ones_with_a_marker() {
    let store = memory();
    let s = created(&store).await;
    let odd = TableRef::new("a/b", "c");
    let spec = TableSpec::new(
        &TableSchema::new(
            odd.clone(),
            vec![ColumnSchema::new("id", V::Int64, "bigint").not_null()],
            vec!["id".into()],
        )
        .unwrap(),
        vec![],
    )
    .unwrap();
    s.ensure_table(&spec).await.unwrap();
    // State co-located under the prefix, and a directory without a marker, are not tables.
    let put = |k: &str| {
        let store = Arc::clone(&store);
        let k = k.to_owned();
        async move {
            store
                .put(&k.as_str().into(), bytes::Bytes::from_static(b"x").into())
                .await
                .unwrap();
        }
    };
    put("lake/p/.pipeline-state/pipeline-state.json").await;
    put("lake/p/public/stray/dt=2023-12-08/x.jsonl").await;
    let mut held = s.held_tables().await.unwrap();
    held.sort_by_key(ToString::to_string);
    assert_eq!(held, [odd, items()]);
    assert!(
        !s.table_state(&TableRef::new("public", "stray"))
            .await
            .unwrap()
            .exists
    );
}

#[tokio::test]
async fn reading_a_missing_file_is_permanent() {
    let store = memory();
    let s = created(&store).await;
    let e = s
        .read("public/items/dt=2023-12-08/missing")
        .await
        .unwrap_err();
    assert!(matches!(&e, SinkError::Permanent { .. }), "{e}");
}

/// A store that refuses every request: a permission the node lacks.
#[derive(Debug)]
struct Denied;

impl fmt::Display for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Denied")
    }
}

fn denied(at: &Path) -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: at.to_string(),
        source: "access denied (test)".into(),
    }
}

#[async_trait]
impl ObjectStore for Denied {
    async fn put_opts(
        &self,
        location: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(denied(location))
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(denied(location))
    }

    async fn get_opts(&self, location: &Path, _: GetOptions) -> object_store::Result<GetResult> {
        Err(denied(location))
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations.map(|p| p.and_then(|p| Err(denied(&p)))).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let e = denied(&prefix.cloned().unwrap_or_default());
        futures_util::stream::once(async move { Err(e) }).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        Err(denied(&prefix.cloned().unwrap_or_default()))
    }

    async fn copy_opts(&self, from: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(denied(from))
    }
}

#[tokio::test]
async fn reading_a_denied_file_is_permanent() {
    let store: Arc<dyn ObjectStore> = Arc::new(Denied);
    let s = sink_of(&store, "p", Compression::None);
    let e = s
        .read("public/items/dt=2023-12-08/denied")
        .await
        .unwrap_err();
    assert!(matches!(&e, SinkError::Permanent { .. }), "{e}");
    assert!(e.to_string().contains("access denied"), "{e}");
}

#[tokio::test]
async fn writing_a_denied_file_is_permanent() {
    let store: Arc<dyn ObjectStore> = Arc::new(Denied);
    let s = sink_of(&store, "p", Compression::None);
    // A whole PUT, and one past the multipart threshold (16 MiB).
    for len in [10, 16 * 1024 * 1024 + 1] {
        let e = s
            .put("public/items/dt=2023-12-08/denied", vec![b'x'; len])
            .await
            .unwrap_err();
        assert!(
            matches!(&e, SinkError::Permanent { .. }),
            "{len} bytes: {e}"
        );
        assert!(e.to_string().contains("access denied"), "{e}");
    }
}

#[tokio::test]
async fn a_compressed_file_carries_its_suffix() {
    let store = memory();
    let s = sink_of(&store, "p", Compression::Gzip);
    s.ensure_table(&TableSpec::new(&schema(false), vec![]).unwrap())
        .await
        .unwrap();
    append(&s, log(&[(100, &[(1, "a"), (2, "b")], 1)], false), 1).await;
    let files = s.files(&items()).await.unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].ends_with(".jsonl.gz"), "{files:?}");
    assert_eq!(ids(&s).await, [1, 2]);
    let store = memory();
    let z = sink_of(&store, "p", Compression::Zstd);
    z.ensure_table(&TableSpec::new(&schema(false), vec![]).unwrap())
        .await
        .unwrap();
    append(&z, log(&[(100, &[(1, "a"), (2, "b")], 1)], false), 1).await;
    let files = z.files(&items()).await.unwrap();
    assert!(files[0].ends_with(".jsonl.zst"), "{files:?}");
    assert_eq!(ids(&z).await, [1, 2]);
}

#[tokio::test]
async fn a_mirror_commit_is_refused() {
    let store = memory();
    let s = created(&store).await;
    assert!(
        s.capabilities()
            .refusal(data_avalanche_core::WriteMode::Mirror, &[])
            .is_some()
    );
    let partitioned = TableSpec::new(
        &schema(false),
        vec![data_avalanche_core::PartitionField {
            column: "id".into(),
            transform: data_avalanche_core::PartitionTransform::Identity,
        }],
    )
    .unwrap();
    let e = s.ensure_table(&partitioned).await.unwrap_err();
    assert_eq!(
        e.to_string(),
        SinkError::Permanent {
            reason: "table public.items: the object-store sink partitions by the commit day only"
                .into()
        }
        .to_string()
    );
    let l = log(&[(100, &[(1, "a")], 1)], false);
    let cs = TableChangeSet {
        table: items(),
        schema: data_avalanche_core::upsert_schema(&schema(false)),
        identifier: vec!["id".into()],
        truncate: false,
        upserts: vec![],
        deletes: vec![],
        position: l.position.clone(),
        split: None,
        snapshot: false,
        reposition: false,
        moved_unchanged: 0,
        nulled_unchanged: 0,
    };
    let e = s.commit(cs, marker(1, &l)).await.unwrap_err();
    assert_eq!(
        e.to_string(),
        SinkError::Permanent {
            reason: "table public.items: the object-store sink appends only (write_mode changelog)"
                .into()
        }
        .to_string()
    );
}
