//! O1 (`doc/research/Sources_and_Sinks_Expansion.md` §6, §11): what the object-store sink's
//! commit protocol rests on, measured on `object_store` 0.14 against test-infra's RustFS (S3) and
//! Azurite (Azure Blob), and real GCS when asked (`O1_GCS=1` and `DATA_AVALANCHE_GCS_BUCKET`):
//!
//! 1. an overwrite of one name is atomic for readers (whole old or whole new, never torn), for a
//!    single PUT and for a multipart upload;
//! 2. a create-only PUT is refused once the object exists, and of N racing creates one wins;
//! 3. a marker update with a stale version is refused, and of N racing updates one wins;
//! 4. the protocol itself (a data file, then the marker CAS): a crash before the CAS and a replay
//!    land one file; a zombie that PUTs after the new owner committed loses data when files are
//!    named by their first transaction alone, and doesn't when the owner epoch is in the name;
//! 5. a listing sees every write, overwrite and delete at once.
//!
//! Each test writes under its own `probes/o1/<run>/` prefix and deletes it at the end.
#![cfg(feature = "o1")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::path::Path;
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion, WriteMultipart,
};

const BUCKET: &str = "data-avalanche-test";
const MIB: usize = 1024 * 1024;

/// The backends: test-infra's two emulators (fixed endpoints and test keys from
/// `test-infra/compose.yaml`), and GCS when its bucket is named in the environment.
fn backends() -> Vec<(&'static str, Arc<dyn ObjectStore>)> {
    let rustfs = AmazonS3Builder::new()
        .with_endpoint("http://127.0.0.1:59000")
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_bucket_name(BUCKET)
        .with_access_key_id("avalanche")
        .with_secret_access_key("avalanche-secret")
        .build()
        .unwrap();
    let azurite = MicrosoftAzureBuilder::new()
        .with_use_emulator(true)
        .with_container_name(BUCKET)
        .build()
        .unwrap();
    let mut out: Vec<(&'static str, Arc<dyn ObjectStore>)> =
        vec![("RustFS", Arc::new(rustfs)), ("Azurite", Arc::new(azurite))];
    // Real GCS only on request (`O1_GCS=1`), not whenever the workspace's GCS gate is set.
    let gcs_asked = std::env::var("O1_GCS").is_ok_and(|v| v == "1");
    if let Some(bucket) = std::env::var("DATA_AVALANCHE_GCS_BUCKET")
        .ok()
        .filter(|b| gcs_asked && !b.is_empty())
    {
        let gcs = GoogleCloudStorageBuilder::from_env()
            .with_bucket_name(bucket)
            .build()
            .unwrap();
        out.push(("GCS", Arc::new(gcs)));
    }
    out
}

fn run_prefix(test: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("probes/o1/{nanos}/{test}")
}

async fn clean(store: &dyn ObjectStore, prefix: &str) {
    let metas: Vec<_> = store
        .list(Some(&Path::from(prefix)))
        .try_collect()
        .await
        .unwrap();
    for m in metas {
        store.delete(&m.location).await.unwrap();
    }
}

fn kind(e: &object_store::Error) -> &'static str {
    use object_store::Error as E;
    match e {
        E::AlreadyExists { .. } => "AlreadyExists",
        E::Precondition { .. } => "Precondition",
        E::NotFound { .. } => "NotFound",
        E::NotImplemented { .. } => "NotImplemented",
        E::NotSupported { .. } => "NotSupported",
        _ => "other",
    }
}

fn tally(results: &[Result<(), &'static str>]) -> BTreeMap<&'static str, usize> {
    let mut t = BTreeMap::new();
    for r in results {
        *t.entry(r.err().unwrap_or("ok")).or_insert(0) += 1;
    }
    t
}

async fn put_mode(
    store: &dyn ObjectStore,
    path: &Path,
    body: Bytes,
    mode: PutMode,
) -> object_store::Result<object_store::PutResult> {
    store
        .put_opts(path, PutPayload::from(body), PutOptions::from(mode))
        .await
}

// ---------------------------------------------------------------------------------------------
// 1. Overwrites are atomic for readers.

/// The bodies the writer alternates between: one byte value each, and its length. A read is whole
/// when every byte equals its first and the length is that byte's.
const BODIES: [(u8, usize, bool); 3] = [
    (b'a', 8 * MIB, false),
    (b'b', 3 * MIB, false),
    (b'c', 12 * MIB, true),
];

async fn write_body(
    store: &dyn ObjectStore,
    path: &Path,
    (byte, len, multipart): (u8, usize, bool),
) {
    let body = vec![byte; len];
    if multipart {
        let upload = store.put_multipart(path).await.unwrap();
        let mut w = WriteMultipart::new_with_chunk_size(upload, 5 * MIB);
        w.write(&body);
        w.finish().await.unwrap();
    } else {
        store.put(path, PutPayload::from(body)).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn o1_an_overwrite_is_never_torn() {
    for (name, store) in backends() {
        let prefix = run_prefix("overwrite");
        let path = Path::from(format!("{prefix}/data.bin"));
        write_body(store.as_ref(), &path, BODIES[0]).await;

        let done = Arc::new(AtomicBool::new(false));
        let (reads, torn, errors) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let seen = Arc::new(std::sync::Mutex::new(BTreeMap::<u8, usize>::new()));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let (store, path, done) = (store.clone(), path.clone(), done.clone());
            let (reads, torn, errors, seen) =
                (reads.clone(), torn.clone(), errors.clone(), seen.clone());
            readers.push(tokio::spawn(async move {
                while !done.load(Ordering::Relaxed) {
                    let body = match store.get(&path).await {
                        Ok(r) => r.bytes().await,
                        Err(e) => Err(e),
                    };
                    let body = match body {
                        Ok(b) => b,
                        Err(e) => {
                            eprintln!("    read error: {e}");
                            errors.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                    };
                    reads.fetch_add(1, Ordering::Relaxed);
                    let first = body[0];
                    let expected = BODIES.iter().find(|b| b.0 == first).map(|b| b.1);
                    let whole = expected == Some(body.len()) && body.iter().all(|&b| b == first);
                    if whole {
                        *seen.lock().unwrap().entry(first).or_insert(0) += 1;
                    } else {
                        torn.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
        let started = Instant::now();
        let overwrites = 24;
        for i in 0..overwrites {
            write_body(store.as_ref(), &path, BODIES[(i + 1) % 3]).await;
        }
        done.store(true, Ordering::Relaxed);
        for r in readers {
            r.await.unwrap();
        }
        let seen = seen.lock().unwrap().clone();
        println!(
            "O1.1 {name}: {overwrites} overwrites (8 MiB / 3 MiB PUT, 12 MiB multipart) in {:?}; \
             {} whole reads {:?}, {} torn, {} read errors",
            started.elapsed(),
            reads.load(Ordering::Relaxed),
            seen.iter()
                .map(|(b, n)| format!("{}={n}", *b as char))
                .collect::<Vec<_>>(),
            torn.load(Ordering::Relaxed),
            errors.load(Ordering::Relaxed),
        );
        assert_eq!(torn.load(Ordering::Relaxed), 0, "{name}: a torn read");
        assert!(seen.len() >= 2, "{name}: readers saw only one version");
        clean(store.as_ref(), &prefix).await;
    }
}

// ---------------------------------------------------------------------------------------------
// 2. Create-only PUTs.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o1_a_create_only_put_is_refused_when_the_object_exists() {
    for (name, store) in backends() {
        let prefix = run_prefix("create");
        let path = Path::from(format!("{prefix}/marker.json"));
        put_mode(
            store.as_ref(),
            &path,
            Bytes::from_static(b"1"),
            PutMode::Create,
        )
        .await
        .unwrap();
        let again = put_mode(
            store.as_ref(),
            &path,
            Bytes::from_static(b"2"),
            PutMode::Create,
        )
        .await;
        let body = store.get(&path).await.unwrap().bytes().await.unwrap();

        let race = Path::from(format!("{prefix}/race.json"));
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let (store, race) = (store.clone(), race.clone());
                tokio::spawn(async move {
                    put_mode(
                        store.as_ref(),
                        &race,
                        Bytes::from(format!("{i}")),
                        PutMode::Create,
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| kind(&e))
                })
            })
            .collect();
        let mut results = Vec::new();
        for t in tasks {
            results.push(t.await.unwrap());
        }
        let t = tally(&results);
        println!(
            "O1.2 {name}: second create → {:?}, body kept {:?}; 8 racing creates → {t:?}",
            again.as_ref().map(|_| ()).map_err(kind),
            std::str::from_utf8(&body).unwrap(),
        );
        assert_eq!(
            again.as_ref().map(|_| ()).map_err(kind),
            Err("AlreadyExists")
        );
        assert_eq!(&body[..], b"1");
        assert_eq!(t.get("ok"), Some(&1), "{name}: one create wins");
        clean(store.as_ref(), &prefix).await;
    }
}

// ---------------------------------------------------------------------------------------------
// 3. The marker CAS.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o1_a_stale_marker_update_is_refused() {
    for (name, store) in backends() {
        let prefix = run_prefix("cas");
        let path = Path::from(format!("{prefix}/marker.json"));
        let v1 = put_mode(
            store.as_ref(),
            &path,
            Bytes::from_static(b"v1"),
            PutMode::Create,
        )
        .await
        .unwrap();
        let v1 = UpdateVersion::from(v1);
        let v2 = put_mode(
            store.as_ref(),
            &path,
            Bytes::from_static(b"v2"),
            PutMode::Update(v1.clone()),
        )
        .await
        .unwrap();
        let stale = put_mode(
            store.as_ref(),
            &path,
            Bytes::from_static(b"zombie"),
            PutMode::Update(v1.clone()),
        )
        .await;
        let gone = Path::from(format!("{prefix}/absent.json"));
        let absent = put_mode(
            store.as_ref(),
            &gone,
            Bytes::from_static(b"x"),
            PutMode::Update(v1),
        )
        .await;

        let v2 = UpdateVersion::from(v2);
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let (store, path, v2) = (store.clone(), path.clone(), v2.clone());
                tokio::spawn(async move {
                    put_mode(
                        store.as_ref(),
                        &path,
                        Bytes::from(format!("racer {i}")),
                        PutMode::Update(v2),
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| kind(&e))
                })
            })
            .collect();
        let mut results = Vec::new();
        for t in tasks {
            results.push(t.await.unwrap());
        }
        let t = tally(&results);
        let body = store.get(&path).await.unwrap().bytes().await.unwrap();
        println!(
            "O1.3 {name}: e_tag {:?}, version {:?}; stale update → {:?}; update of an absent \
             object → {:?}; 8 racing updates → {t:?}, body {:?}",
            v2.e_tag,
            v2.version,
            stale.as_ref().map(|_| ()).map_err(kind),
            absent.as_ref().map(|_| ()).map_err(kind),
            std::str::from_utf8(&body).unwrap(),
        );
        assert_eq!(
            stale.as_ref().map(|_| ()).map_err(kind),
            Err("Precondition")
        );
        assert!(
            absent.is_err(),
            "{name}: an update of an absent object succeeded"
        );
        assert_eq!(t.get("ok"), Some(&1), "{name}: one update wins");
        assert!(body.starts_with(b"racer "));
        clean(store.as_ref(), &prefix).await;
    }
}

// ---------------------------------------------------------------------------------------------
// 4. The protocol: a data file named by the first transaction after the marker, then the
//    marker's CAS. Transactions are numbers; a file holds one line per transaction.

/// The marker document: the last transaction committed and the owner epoch that committed it.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Marker {
    through: u64,
    epoch: u64,
}

impl Marker {
    fn text(self) -> Bytes {
        Bytes::from(format!("{} {}", self.through, self.epoch))
    }
    fn parse(b: &[u8]) -> Self {
        let s = std::str::from_utf8(b).unwrap();
        let (t, e) = s.split_once(' ').unwrap();
        Marker {
            through: t.parse().unwrap(),
            epoch: e.parse().unwrap(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Naming {
    /// `t<first>.log`
    FirstTxn,
    /// `t<first>-e<epoch>.log`
    FirstTxnAndEpoch,
}

struct Table {
    store: Arc<dyn ObjectStore>,
    data: String,
    marker: Path,
    naming: Naming,
}

/// One writer's view: its owner epoch and what it read from the marker.
struct Attempt {
    epoch: u64,
    read: Option<(Marker, UpdateVersion)>,
}

impl Table {
    async fn read_marker(&self) -> Option<(Marker, UpdateVersion)> {
        match self.store.get(&self.marker).await {
            Ok(r) => {
                let meta = r.meta.clone();
                let body = r.bytes().await.unwrap();
                Some((
                    Marker::parse(&body),
                    UpdateVersion {
                        e_tag: meta.e_tag,
                        version: meta.version,
                    },
                ))
            }
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => panic!("{e}"),
        }
    }

    async fn begin(&self, epoch: u64) -> Attempt {
        Attempt {
            epoch,
            read: self.read_marker().await,
        }
    }

    fn file(&self, first: u64, epoch: u64) -> Path {
        match self.naming {
            Naming::FirstTxn => Path::from(format!("{}/t{first:06}.log", self.data)),
            Naming::FirstTxnAndEpoch => {
                Path::from(format!("{}/t{first:06}-e{epoch:03}.log", self.data))
            }
        }
    }

    /// The data PUT of an attempt that delivers transactions `first..=last`, where `first` is the
    /// one after the marker the attempt read.
    async fn put_data(&self, a: &Attempt, last: u64) -> Path {
        let first = a.read.as_ref().map_or(1, |(m, _)| m.through + 1);
        let body: String = (first..=last).map(|t| format!("t{t}\n")).collect();
        let path = self.file(first, a.epoch);
        self.store.put(&path, PutPayload::from(body)).await.unwrap();
        path
    }

    /// The commit point: the marker's CAS against the version the attempt read.
    async fn cas(&self, a: &Attempt, last: u64) -> Result<(), &'static str> {
        let m = Marker {
            through: last,
            epoch: a.epoch,
        };
        let mode = match &a.read {
            None => PutMode::Create,
            Some((_, v)) => PutMode::Update(v.clone()),
        };
        put_mode(self.store.as_ref(), &self.marker, m.text(), mode)
            .await
            .map(|_| ())
            .map_err(|e| kind(&e))
    }

    /// After a committed CAS, under epoch naming: delete the other epochs' files that start at
    /// the same transaction (a crashed attempt's, or a zombie's that landed first).
    async fn sweep(&self, kept: &Path) -> usize {
        let stem = kept
            .filename()
            .unwrap()
            .split_once("-e")
            .unwrap()
            .0
            .to_owned();
        let mut swept = 0;
        for m in self.files().await {
            let f = m.filename().unwrap();
            if m != *kept && f.starts_with(&format!("{stem}-e")) {
                self.store.delete(&m).await.unwrap();
                swept += 1;
            }
        }
        swept
    }

    async fn files(&self) -> Vec<Path> {
        let mut v: Vec<Path> = self
            .store
            .list(Some(&Path::from(self.data.as_str())))
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .unwrap();
        v.sort();
        v
    }

    /// Every transaction line in every listed file, in name order, and what the marker says.
    async fn readers_view(&self) -> (Vec<u64>, Option<Marker>) {
        let mut out = Vec::new();
        for f in self.files().await {
            let body = self.store.get(&f).await.unwrap().bytes().await.unwrap();
            for line in std::str::from_utf8(&body).unwrap().lines() {
                out.push(line[1..].parse().unwrap());
            }
        }
        (out, self.read_marker().await.map(|(m, _)| m))
    }
}

fn table(store: &Arc<dyn ObjectStore>, prefix: &str, naming: Naming) -> Table {
    Table {
        store: store.clone(),
        data: format!("{prefix}/app/orders/dt=2026-12-18"),
        marker: Path::from(format!("{prefix}/_state/orders.marker")),
        naming,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o1_a_crash_before_the_cas_and_a_replay_land_one_file() {
    for (name, store) in backends() {
        for naming in [Naming::FirstTxn, Naming::FirstTxnAndEpoch] {
            for replay_last in [3, 5] {
                let prefix = run_prefix("crash");
                let t = table(&store, &prefix, naming);
                // Epoch 1 delivers t1..t3 and crashes after its data PUT, before the CAS.
                let crashed = t.begin(1).await;
                t.put_data(&crashed, 3).await;
                // Epoch 2 replays from the marker (none yet): the same first transaction.
                let replay = t.begin(2).await;
                let file = t.put_data(&replay, replay_last).await;
                t.cas(&replay, replay_last).await.unwrap();
                let swept = match naming {
                    Naming::FirstTxn => 0,
                    Naming::FirstTxnAndEpoch => t.sweep(&file).await,
                };
                // The next flush: t(last+1)..t8.
                let next = t.begin(2).await;
                t.put_data(&next, 8).await;
                t.cas(&next, 8).await.unwrap();
                let (lines, marker) = t.readers_view().await;
                println!(
                    "O1.4 {name} {naming:?}, replay through t{replay_last}: swept {swept}, \
                     {} files, transactions {lines:?}, marker {marker:?}",
                    t.files().await.len()
                );
                assert_eq!(lines, (1..=8).collect::<Vec<_>>(), "{name} {naming:?}");
                assert_eq!(
                    marker,
                    Some(Marker {
                        through: 8,
                        epoch: 2
                    })
                );
                clean(store.as_ref(), &prefix).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o1_a_zombie_put_after_the_new_owner_committed() {
    for (name, store) in backends() {
        let mut outcome = BTreeMap::new();
        for naming in [Naming::FirstTxn, Naming::FirstTxnAndEpoch] {
            let prefix = run_prefix("zombie");
            let t = table(&store, &prefix, naming);
            // Epoch 1 commits t1..t2, then reads the marker for its next flush and stalls
            // (a GC pause, a slow network) holding t3..t4.
            let a = t.begin(1).await;
            t.put_data(&a, 2).await;
            t.cas(&a, 2).await.unwrap();
            let zombie = t.begin(1).await;
            // Epoch 2 takes the lease over, reads the same marker and commits t3..t6.
            let owner = t.begin(2).await;
            let owner_file = t.put_data(&owner, 6).await;
            t.cas(&owner, 6).await.unwrap();
            let swept = match naming {
                Naming::FirstTxn => 0,
                Naming::FirstTxnAndEpoch => t.sweep(&owner_file).await,
            };
            // The zombie wakes: its data PUT lands, its CAS (against the version it read) loses.
            let zombie_file = t.put_data(&zombie, 4).await;
            let cas = t.cas(&zombie, 4).await;
            let (after_zombie, _) = t.readers_view().await;
            // A zombie that sees its CAS lose deletes its own file (under epoch naming that file
            // is the zombie's alone; under first-transaction naming it is the owner's).
            if naming == Naming::FirstTxnAndEpoch {
                store.delete(&zombie_file).await.unwrap();
            }
            let (lines, marker) = t.readers_view().await;
            let lost: Vec<u64> = (1..=6).filter(|x| !lines.contains(x)).collect();
            println!(
                "O1.4z {name} {naming:?}: owner swept {swept}; zombie CAS → {cas:?}; readers see \
                 {after_zombie:?} after the zombie's PUT, {lines:?} after its cleanup; marker \
                 {marker:?}; lost {lost:?}"
            );
            assert_eq!(
                cas,
                Err("Precondition"),
                "{name}: the zombie's CAS must lose"
            );
            assert_eq!(
                marker,
                Some(Marker {
                    through: 6,
                    epoch: 2
                })
            );
            outcome.insert(format!("{naming:?}"), lost);
            clean(store.as_ref(), &prefix).await;
        }
        // First-transaction naming: the zombie's PUT replaced the owner's committed file, so
        // t5 and t6 are gone though the marker says they landed. Epoch naming loses nothing.
        assert_eq!(outcome["FirstTxn"], vec![5, 6], "{name}");
        assert!(outcome["FirstTxnAndEpoch"].is_empty(), "{name}");
    }
}

// ---------------------------------------------------------------------------------------------
// 5. List-after-write.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o1_a_listing_sees_every_write_at_once() {
    for (name, store) in backends() {
        let prefix = run_prefix("list");
        let dir = Path::from(format!("{prefix}/dt=2026-12-18"));
        let rounds = 100;
        let (mut missed_put, mut stale_size, mut missed_delete) = (0, 0, 0);
        let started = Instant::now();
        for i in 0..rounds {
            let path = Path::from(format!("{prefix}/dt=2026-12-18/f{i:04}.log"));
            store
                .put(&path, PutPayload::from(vec![1u8; 10]))
                .await
                .unwrap();
            let listed: Vec<_> = store.list(Some(&dir)).try_collect().await.unwrap();
            match listed.iter().find(|m| m.location == path) {
                None => missed_put += 1,
                Some(m) if m.size != 10 => stale_size += 1,
                Some(_) => {}
            }
            store
                .put(&path, PutPayload::from(vec![2u8; 25]))
                .await
                .unwrap();
            let listed: Vec<_> = store.list(Some(&dir)).try_collect().await.unwrap();
            if listed.iter().find(|m| m.location == path).map(|m| m.size) != Some(25) {
                stale_size += 1;
            }
            if i % 2 == 1 {
                store.delete(&path).await.unwrap();
                let listed: Vec<_> = store.list(Some(&dir)).try_collect().await.unwrap();
                if listed.iter().any(|m| m.location == path) {
                    missed_delete += 1;
                }
            }
        }
        let left: Vec<_> = store.list(Some(&dir)).try_collect().await.unwrap();
        println!(
            "O1.5 {name}: {rounds} rounds in {:?}: missed puts {missed_put}, stale sizes \
             {stale_size}, missed deletes {missed_delete}; {} objects left (expected {})",
            started.elapsed(),
            left.len(),
            rounds / 2
        );
        assert_eq!((missed_put, stale_size, missed_delete), (0, 0, 0), "{name}");
        assert_eq!(left.len(), rounds / 2);
        clean(store.as_ref(), &prefix).await;
    }
}
