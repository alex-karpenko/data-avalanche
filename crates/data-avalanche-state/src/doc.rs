//! JSON documents with a schema `version`, read and written with compare-and-swap.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use data_avalanche_storage::{ObjectVersion, StoreError, VersionedStore};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// A state document type. Stored as pretty JSON with a top-level `"version"` (the schema version)
/// beside the type's own fields; a document with another `version` is refused, never guessed at.
pub trait Document: Serialize + DeserializeOwned + Send + Sync {
    /// Names the document in errors (`"lease"`, `"pipeline state"`).
    const KIND: &'static str;
    const SCHEMA_VERSION: u64;
}

/// A document and the object version it was read or written at.
#[derive(Debug, Clone, PartialEq)]
pub struct Versioned<T> {
    pub doc: T,
    pub version: ObjectVersion,
}

#[derive(Debug, thiserror::Error)]
pub enum StateError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("{key}: not a valid {kind} document: {reason}")]
    Corrupt {
        key: String,
        kind: &'static str,
        reason: String,
    },
    #[error(
        "{key}: {kind} document has schema version {found}; this build reads version {supported} (written by another data-avalanche release?)"
    )]
    UnsupportedVersion {
        key: String,
        kind: &'static str,
        found: u64,
        supported: u64,
    },
    #[error(
        "pipeline state records sink type {recorded} but the config says {configured}; positions and markers are sink-specific, so a sink type change needs a new state location (re-seed)"
    )]
    SinkTypeMismatch {
        recorded: String,
        configured: String,
    },
    #[error(
        "the state location belongs to pipeline {recorded:?}, not {configured:?}; two pipelines must not share a state location"
    )]
    PipelineIdMismatch {
        recorded: String,
        configured: String,
    },
    /// This store's holder may write no more ([`DocStore::fenced`]): nothing was written.
    #[error("{key}: not written: the lease is no longer held")]
    Fenced { key: String },
}

impl StateError {
    /// True when a conditional write lost (`Conflict`) or its outcome is unknown (`Contention`):
    /// read again and decide.
    pub fn is_race(&self) -> bool {
        matches!(
            self,
            Self::Store(StoreError::Conflict { .. } | StoreError::Contention { .. })
        )
    }

    /// True when a conditional write definitely lost (`Conflict`), as opposed to an unknown
    /// outcome (`Contention`).
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Store(StoreError::Conflict { .. }))
    }
}

#[derive(Serialize)]
struct Envelope<'a, T> {
    version: u64,
    #[serde(flatten)]
    doc: &'a T,
}

pub(crate) fn encode<T: Document>(doc: &T) -> Bytes {
    let body = Envelope {
        version: T::SCHEMA_VERSION,
        doc,
    };
    Bytes::from(serde_json::to_vec_pretty(&body).expect("state documents serialize to JSON"))
}

pub(crate) fn decode<T: Document>(key: &str, body: &[u8]) -> Result<T, StateError> {
    let corrupt = |reason: String| StateError::Corrupt {
        key: key.to_owned(),
        kind: T::KIND,
        reason,
    };
    let mut value: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| corrupt(e.to_string()))?;
    let map = value
        .as_object_mut()
        .ok_or_else(|| corrupt("not a JSON object".into()))?;
    let found = match map.remove("version") {
        Some(v) if v.is_u64() => v.as_u64().unwrap_or_default(),
        Some(_) => return Err(corrupt("\"version\" is not a non-negative integer".into())),
        None => return Err(corrupt("no \"version\" field".into())),
    };
    if found != T::SCHEMA_VERSION {
        return Err(StateError::UnsupportedVersion {
            key: key.to_owned(),
            kind: T::KIND,
            found,
            supported: T::SCHEMA_VERSION,
        });
    }
    serde_json::from_value(value).map_err(|e| corrupt(e.to_string()))
}

/// Whether the holder of a [`DocStore`] may still write.
#[derive(Clone)]
struct Fence(Arc<dyn Fn() -> bool + Send + Sync>);

impl std::fmt::Debug for Fence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Fence")
    }
}

/// Typed documents over a [`VersionedStore`].
#[derive(Debug, Clone)]
pub struct DocStore {
    store: Arc<dyn VersionedStore>,
    fence: Option<Fence>,
}

/// How many times [`DocStore::modify`] re-reads after losing a race before it gives up.
pub const MODIFY_ATTEMPTS: usize = 16;

/// The wait after a lost race: random, below a bound that doubles from the first to the last of
/// these. Google Cloud Storage takes about one write a second to one object, so writers that
/// compete for a document without a pause spend their attempts on refusals.
const RACE_WAIT: (Duration, Duration) = (Duration::from_millis(50), Duration::from_secs(1));

pub(crate) fn race_wait(attempt: usize) -> Duration {
    let (first, last) = RACE_WAIT;
    let doublings = u32::try_from(attempt.saturating_sub(1)).unwrap_or(u32::MAX);
    let bound = first
        .saturating_mul(2u32.saturating_pow(doublings))
        .min(last);
    let nanos = u64::try_from(bound.as_nanos()).unwrap_or(u64::MAX).max(1);
    Duration::from_nanos(
        getrandom::u64().expect("the OS random number generator is unavailable") % nanos,
    )
}

/// How many times a plain create (anchor, lease acquire, config generation bootstrap or
/// snapshot, pipeline open) retries after losing a race before it gives up: small, because a
/// lost create race resolves on the next read rather than needing many attempts.
pub(crate) const CREATE_ATTEMPTS: u32 = 3;

impl DocStore {
    pub fn new(store: Arc<dyn VersionedStore>) -> Self {
        Self { store, fence: None }
    }

    /// The same documents for a holder that may lose the right to write them: `may_write` is
    /// asked right before every write, so after the read it rests on. [`Self::modify`] reads
    /// again after a lost race, and a former owner's retry would otherwise replace its
    /// successor's document (DA-CLUS-16). A refused write is [`StateError::Fenced`].
    pub fn fenced(mut self, may_write: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.fence = Some(Fence(Arc::new(may_write)));
        self
    }

    fn may_write(&self, key: &str) -> Result<(), StateError> {
        match &self.fence {
            Some(Fence(may)) if !may() => Err(StateError::Fenced {
                key: key.to_owned(),
            }),
            _ => Ok(()),
        }
    }

    /// Bypasses the `Document` envelope and the fence — for raw objects such as config snapshots
    /// and listings only.
    pub fn store(&self) -> &Arc<dyn VersionedStore> {
        &self.store
    }

    /// # Errors
    /// A storage failure, or a body that isn't a valid document of this type and version.
    pub async fn load<T: Document>(&self, key: &str) -> Result<Option<Versioned<T>>, StateError> {
        match self.store.get(key).await? {
            None => Ok(None),
            Some((body, version)) => Ok(Some(Versioned {
                doc: decode(key, &body)?,
                version,
            })),
        }
    }

    /// Writes `doc` only if nothing exists at `key`.
    ///
    /// # Errors
    /// `Store(Conflict)` when the key exists (on S3, rarely, also when a concurrent write or
    /// delete raced this one).
    pub async fn create<T: Document>(
        &self,
        key: &str,
        doc: &T,
    ) -> Result<ObjectVersion, StateError> {
        self.may_write(key)?;
        Ok(self.store.create(key, encode(doc)).await?)
    }

    /// Writes `doc` at `key` unconditionally: for a document only one writer ever writes (a
    /// chart history chunk, its own term's or process's).
    pub async fn put<T: Document>(&self, key: &str, doc: &T) -> Result<ObjectVersion, StateError> {
        self.may_write(key)?;
        Ok(self.store.put(key, encode(doc)).await?)
    }

    /// Writes `doc` only if the object is still at `expected`.
    ///
    /// # Errors
    /// `Store(Conflict)` when it moved or is gone; `Store(Contention)` when the outcome is unknown.
    pub async fn update<T: Document>(
        &self,
        key: &str,
        expected: &ObjectVersion,
        doc: &T,
    ) -> Result<ObjectVersion, StateError> {
        self.may_write(key)?;
        Ok(self.store.update(key, expected, encode(doc)).await?)
    }

    /// Read-modify-write: `f` gets the current document (`None` if absent) and returns the one to
    /// write, which is created or CAS-updated. On a lost race it waits a little, reads again and
    /// calls `f` again, up to [`MODIFY_ATTEMPTS`] times. After `Contention` the earlier write may have landed, so
    /// `f` must compute the target state from what it reads (set, don't increment blindly).
    ///
    /// # Errors
    /// An error from `f` (nothing is written), a storage or decode failure, or the last race error
    /// once the attempts run out.
    pub async fn modify<T, F>(&self, key: &str, mut f: F) -> Result<Versioned<T>, StateError>
    where
        T: Document,
        F: FnMut(Option<T>) -> Result<T, StateError> + Send,
    {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let current = self.load::<T>(key).await?;
            let (doc, written) = match current {
                None => {
                    let doc = f(None)?;
                    let r = self.create(key, &doc).await;
                    (doc, r)
                }
                Some(Versioned { doc, version }) => {
                    let doc = f(Some(doc))?;
                    let r = self.update(key, &version, &doc).await;
                    (doc, r)
                }
            };
            match written {
                Ok(version) => return Ok(Versioned { doc, version }),
                Err(e) if e.is_race() && attempt < MODIFY_ATTEMPTS => {
                    tokio::time::sleep(race_wait(attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_avalanche_storage::ObjectStoreVersioned;
    use object_store::memory::InMemory;
    use serde::Deserialize;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Counter {
        name: String,
        n: u64,
    }

    impl Document for Counter {
        const KIND: &'static str = "counter";
        const SCHEMA_VERSION: u64 = 3;
    }

    fn docs() -> DocStore {
        let store = ObjectStoreVersioned::new(Arc::new(InMemory::new()), "state").unwrap();
        DocStore::new(Arc::new(store))
    }

    fn counter(n: u64) -> Counter {
        Counter {
            name: "c".into(),
            n,
        }
    }

    #[test]
    fn encodes_version_first_as_pretty_json() {
        let body = encode(&counter(1));
        assert_eq!(
            std::str::from_utf8(&body).unwrap(),
            "{\n  \"version\": 3,\n  \"name\": \"c\",\n  \"n\": 1\n}"
        );
        assert_eq!(decode::<Counter>("k", &body).unwrap(), counter(1));
    }

    #[test]
    fn refuses_other_schema_versions() {
        for (body, found) in [
            (r#"{"version":4,"name":"c","n":1}"#, 4),
            (r#"{"version":2,"name":"c","n":1}"#, 2),
        ] {
            let e = decode::<Counter>("k.json", body.as_bytes()).unwrap_err();
            assert!(
                matches!(e, StateError::UnsupportedVersion { found: f, supported: 3, .. } if f == found),
                "{e:?}"
            );
        }
        let e = decode::<Counter>("k.json", br#"{"version":4,"name":"c","n":1}"#).unwrap_err();
        assert_eq!(
            e.to_string(),
            "k.json: counter document has schema version 4; this build reads version 3 (written by another data-avalanche release?)"
        );
    }

    #[test]
    fn refuses_corrupt_documents() {
        let cases = [
            (&b"{not json"[..], "key must be a string"),
            (b"[1,2]", "not a JSON object"),
            (br#"{"name":"c","n":1}"#, "no \"version\" field"),
            (
                br#"{"version":"3","name":"c","n":1}"#,
                "\"version\" is not a non-negative integer",
            ),
            (
                br#"{"version":-3,"name":"c","n":1}"#,
                "\"version\" is not a non-negative integer",
            ),
            (br#"{"version":3,"name":"c"}"#, "missing field `n`"),
            (
                br#"{"version":3,"name":"c","n":1,"extra":true}"#,
                "unknown field `extra`",
            ),
            (b"", "EOF while parsing"),
        ];
        for (body, want) in cases {
            let e = decode::<Counter>("k.json", body).unwrap_err();
            match &e {
                StateError::Corrupt {
                    key,
                    kind: "counter",
                    reason,
                } if key == "k.json" => {
                    assert!(reason.contains(want), "{reason:?} should contain {want:?}")
                }
                other => panic!("{:?}: {other:?}", String::from_utf8_lossy(body)),
            }
        }
    }

    #[tokio::test]
    async fn load_create_update_round_trip() {
        let d = docs();
        assert!(d.load::<Counter>("c.json").await.unwrap().is_none());
        let v1 = d.create("c.json", &counter(1)).await.unwrap();
        let got = d.load::<Counter>("c.json").await.unwrap().unwrap();
        assert_eq!(
            got,
            Versioned {
                doc: counter(1),
                version: v1.clone()
            }
        );
        let e = d.create("c.json", &counter(9)).await.unwrap_err();
        assert!(e.is_race(), "{e:?}");
        let v2 = d.update("c.json", &v1, &counter(2)).await.unwrap();
        let e = d.update("c.json", &v1, &counter(9)).await.unwrap_err();
        assert!(e.is_race(), "{e:?}");
        assert_eq!(
            d.load::<Counter>("c.json").await.unwrap().unwrap(),
            Versioned {
                doc: counter(2),
                version: v2
            }
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_creates_have_one_winner() {
        let d = docs();
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let d = d.clone();
                tokio::spawn(async move { d.create("c.json", &counter(i)).await })
            })
            .collect();
        let mut wins = 0;
        for t in tasks {
            match t.await.unwrap() {
                Ok(_) => wins += 1,
                Err(e) => assert!(e.is_race(), "{e:?}"),
            }
        }
        assert_eq!(wins, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_modifies_all_apply() {
        let d = docs();
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let d = d.clone();
                tokio::spawn(async move {
                    d.modify("c.json", |cur: Option<Counter>| {
                        Ok(counter(cur.map_or(0, |c| c.n) + 1))
                    })
                    .await
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap().unwrap();
        }
        assert_eq!(
            d.load::<Counter>("c.json").await.unwrap().unwrap().doc,
            counter(8)
        );
    }

    /// Every conditional write loses, as `error` says.
    #[derive(Debug)]
    struct Losing {
        error: fn(String) -> StoreError,
        writes: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl VersionedStore for Losing {
        async fn get(&self, _: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
            Ok(None)
        }
        async fn create(&self, key: &str, _: Bytes) -> Result<ObjectVersion, StoreError> {
            self.writes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err((self.error)(key.to_owned()))
        }
        async fn update(
            &self,
            _: &str,
            _: &ObjectVersion,
            _: Bytes,
        ) -> Result<ObjectVersion, StoreError> {
            unreachable!("nothing is stored")
        }
        async fn put(&self, _: &str, _: Bytes) -> Result<ObjectVersion, StoreError> {
            unreachable!("modify never puts")
        }
        async fn list(&self, _: &str) -> Result<Vec<String>, StoreError> {
            unreachable!("modify never lists")
        }
        async fn delete(&self, _: &str) -> Result<(), StoreError> {
            unreachable!("modify never deletes")
        }
    }

    /// A lost race is tried again [`MODIFY_ATTEMPTS`] times in all, each after a wait below its
    /// bound; any other failure isn't.
    #[tokio::test(start_paused = true)]
    async fn modify_waits_between_lost_races_and_gives_up() {
        type Loss = fn(String) -> StoreError;
        let cases: [(Loss, usize); 3] = [
            (|key| StoreError::Conflict { key }, MODIFY_ATTEMPTS),
            (|key| StoreError::Contention { key }, MODIFY_ATTEMPTS),
            (
                |key| StoreError::Transient {
                    key,
                    reason: "503".into(),
                },
                1,
            ),
        ];
        for (error, attempts) in cases {
            let store = Arc::new(Losing {
                error,
                writes: std::sync::atomic::AtomicUsize::new(0),
            });
            let started = tokio::time::Instant::now();
            DocStore::new(store.clone())
                .modify("c.json", |_: Option<Counter>| Ok(counter(1)))
                .await
                .unwrap_err();
            assert_eq!(
                store.writes.load(std::sync::atomic::Ordering::SeqCst),
                attempts
            );
            // 15 waits; all of them under a millisecond has no real chance.
            assert_eq!(
                started.elapsed() > Duration::from_millis(1),
                attempts > 1,
                "{:?}",
                started.elapsed()
            );
        }
        for (attempt, bound) in [(1, 50), (2, 100), (5, 800), (6, 1000), (usize::MAX, 1000)] {
            for _ in 0..50 {
                assert!(race_wait(attempt) < Duration::from_millis(bound));
            }
        }
    }

    #[tokio::test]
    async fn modify_writes_nothing_when_f_fails() {
        let d = docs();
        d.create("c.json", &counter(1)).await.unwrap();
        let e = d
            .modify("c.json", |_: Option<Counter>| {
                Err(StateError::Corrupt {
                    key: "c.json".into(),
                    kind: "counter",
                    reason: "refused".into(),
                })
            })
            .await
            .unwrap_err();
        assert!(e.to_string().contains("refused"));
        assert_eq!(
            d.load::<Counter>("c.json").await.unwrap().unwrap().doc,
            counter(1)
        );
    }

    #[tokio::test]
    async fn a_corrupt_stored_document_is_an_error_not_absent() {
        let d = docs();
        d.store()
            .put("c.json", Bytes::from_static(b"{}"))
            .await
            .unwrap();
        let e = d.load::<Counter>("c.json").await.unwrap_err();
        assert!(matches!(e, StateError::Corrupt { .. }), "{e:?}");
        let e = d
            .modify("c.json", |_: Option<Counter>| Ok(counter(1)))
            .await
            .unwrap_err();
        assert!(
            matches!(e, StateError::Corrupt { .. }),
            "modify must not overwrite a corrupt document: {e:?}"
        );
    }
}
