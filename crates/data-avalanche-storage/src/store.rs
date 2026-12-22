//! Compare-and-swap object access: [`VersionedStore`] and its `object_store` implementation.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::TryStreamExt;
use object_store::path::Path;
use object_store::{
    GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    PutResult, UpdateVersion,
};

/// The version token of a stored object: whatever the backend compares on a conditional update.
/// S3 and Azure compare the ETag, GCS the generation (`version`). Opaque to callers; only ever
/// passed back to [`VersionedStore::update`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectVersion {
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

impl From<PutResult> for ObjectVersion {
    fn from(r: PutResult) -> Self {
        Self {
            e_tag: r.e_tag,
            version: r.version,
        }
    }
}

impl From<&ObjectMeta> for ObjectVersion {
    fn from(m: &ObjectMeta) -> Self {
        Self {
            e_tag: m.e_tag.clone(),
            version: m.version.clone(),
        }
    }
}

impl From<&ObjectVersion> for UpdateVersion {
    fn from(v: &ObjectVersion) -> Self {
        Self {
            e_tag: v.e_tag.clone(),
            version: v.version.clone(),
        }
    }
}

/// Why a storage operation failed. The split follows the lease renewer's taxonomy (Clustering
/// §19.2): `Conflict` and `Contention` are answers from the store, `Transient` may succeed on
/// retry, `Permanent` won't.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// A conditional write lost: `create` found the object present, or `update` found it changed
    /// or gone.
    #[error("conflict at {key}: the object exists or changed since it was read")]
    Conflict { key: String },
    /// Concurrent conditional writes on one object (S3 409 `ConditionalRequestConflict`, after
    /// `object_store`'s own retries). The outcome is unknown: read the object again.
    #[error("contention at {key}: concurrent conditional writes; read it again")]
    Contention { key: String },
    /// A network, timeout or server failure.
    #[error("transient storage failure at {key}: {reason}")]
    Transient { key: String, reason: String },
    /// Access denied, bad credentials, an unsupported operation or an invalid key.
    #[error("storage failure at {key}: {reason}")]
    Permanent { key: String, reason: String },
}

/// Conditional object access under one root. Keys are `/`-separated and relative to the root;
/// each key is stored exactly as given (no escaping), so a key must have no empty segment, no `.`
/// or `..` segment and no control character.
#[async_trait]
pub trait VersionedStore: Send + Sync + std::fmt::Debug {
    /// The object's body and version, or `None` when it doesn't exist.
    async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError>;
    /// Writes only if no object exists at `key`; otherwise `Conflict`.
    async fn create(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError>;
    /// Writes only if the object still has version `expected`; otherwise `Conflict` (also when it
    /// no longer exists).
    async fn update(
        &self,
        key: &str,
        expected: &ObjectVersion,
        body: Bytes,
    ) -> Result<ObjectVersion, StoreError>;
    /// Writes unconditionally.
    async fn put(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError>;
    /// Every key under `prefix/`, sorted (`a/b` lists `a/b/c`, not `a/bc`); `""` lists the whole
    /// root.
    async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreError>;
    /// The next segment of every key under `prefix/`, once each and sorted: `events` lists
    /// `events/2026-11-14/x.json` as `2026-11-14`. One listing of the folders, not of every key,
    /// where the store can (the default lists every key).
    async fn folders(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let under = if prefix.is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        };
        let mut out: Vec<String> = self
            .list(prefix)
            .await?
            .iter()
            .filter_map(|k| k.strip_prefix(&under))
            .filter_map(|rest| rest.split_once('/').map(|(folder, _)| folder.to_owned()))
            .collect();
        out.dedup();
        Ok(out)
    }
    /// Deletes unconditionally; an absent object is no error. For documents no one updates any
    /// more (an ended snapshot job, DA-SNAP-16): never a lease or a pointer (deleting a lease
    /// restarts its epoch).
    async fn delete(&self, key: &str) -> Result<(), StoreError>;
    /// Deletes every key of `keys` as [`Self::delete`] does: in batches where the store can (S3
    /// deletes a thousand a request), else one at a time (the default). The first failure ends
    /// it; any of the keys may be gone, those after the failing one too where batches run
    /// concurrently.
    async fn delete_many(&self, keys: &[String]) -> Result<(), StoreError> {
        for key in keys {
            self.delete(key).await?;
        }
        Ok(())
    }
}

/// [`VersionedStore`] over an `object_store` bucket, rooted at a key prefix (`""` = bucket root).
#[derive(Debug, Clone)]
pub struct ObjectStoreVersioned {
    store: Arc<dyn ObjectStore>,
    root: Path,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Get,
    Create,
    Update,
    Put,
    List,
    Delete,
}

impl ObjectStoreVersioned {
    /// # Errors
    /// `Permanent` when `root` is not a valid key.
    pub fn new(store: Arc<dyn ObjectStore>, root: &str) -> Result<Self, StoreError> {
        let root = if root.is_empty() {
            Path::default()
        } else {
            parse_key(root)?
        };
        Ok(Self { store, root })
    }

    fn path(&self, key: &str) -> Result<Path, StoreError> {
        let key = parse_key(key)?;
        Ok(self.root.parts().chain(key.parts()).collect())
    }

    fn relative(&self, location: &Path) -> String {
        let n = self.root.parts().count();
        location
            .parts()
            .skip(n)
            .map(|p| p.as_ref().to_owned())
            .collect::<Vec<_>>()
            .join("/")
    }

    async fn write(
        &self,
        op: Op,
        key: &str,
        body: Bytes,
        mode: PutMode,
    ) -> Result<ObjectVersion, StoreError> {
        let path = self.path(key)?;
        let opts = PutOptions {
            mode,
            ..Default::default()
        };
        self.store
            .put_opts(&path, PutPayload::from_bytes(body), opts)
            .await
            .map(ObjectVersion::from)
            .map_err(|e| map_error(op, key, e))
    }
}

fn parse_key(key: &str) -> Result<Path, StoreError> {
    let invalid = |reason: String| StoreError::Permanent {
        key: key.to_owned(),
        reason,
    };
    if key.is_empty() || key.starts_with('/') || key.ends_with('/') {
        return Err(invalid(
            "invalid key: empty, or a leading or trailing '/'".into(),
        ));
    }
    Path::parse(key).map_err(|e| invalid(format!("invalid key: {e}")))
}

/// Whether retrying won't fix `e`: a permission, an authentication, an operation the store
/// doesn't support, an invalid path, a missing object, or a conditional read's `NotModified`.
/// Everything else is a conflict (a failed precondition, an existing object) or may succeed on
/// retry (a network failure, a server error).
pub fn is_permanent_error(e: &object_store::Error) -> bool {
    use object_store::Error as E;
    matches!(
        e,
        E::PermissionDenied { .. }
            | E::Unauthenticated { .. }
            | E::NotSupported { .. }
            | E::NotImplemented { .. }
            | E::InvalidPath { .. }
            | E::NotFound { .. }
            | E::NotModified { .. }
    )
}

fn map_error(op: Op, key: &str, e: object_store::Error) -> StoreError {
    use object_store::Error as E;
    let key = key.to_owned();
    match e {
        E::AlreadyExists { .. } if op == Op::Create => StoreError::Conflict { key },
        E::AlreadyExists { .. } => StoreError::Contention { key },
        E::Precondition { .. } => StoreError::Conflict { key },
        E::NotFound { .. } if op == Op::Update => StoreError::Conflict { key },
        e if is_permanent_error(&e) => StoreError::Permanent {
            key,
            reason: e.to_string(),
        },
        e => StoreError::Transient {
            key,
            reason: e.to_string(),
        },
    }
}

#[async_trait]
impl VersionedStore for ObjectStoreVersioned {
    async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
        let path = self.path(key)?;
        let result = match self.store.get_opts(&path, GetOptions::default()).await {
            Ok(r) => r,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(map_error(Op::Get, key, e)),
        };
        let version = ObjectVersion::from(&result.meta);
        let body = result
            .bytes()
            .await
            .map_err(|e| map_error(Op::Get, key, e))?;
        Ok(Some((body, version)))
    }

    async fn create(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
        self.write(Op::Create, key, body, PutMode::Create).await
    }

    async fn update(
        &self,
        key: &str,
        expected: &ObjectVersion,
        body: Bytes,
    ) -> Result<ObjectVersion, StoreError> {
        self.write(Op::Update, key, body, PutMode::Update(expected.into()))
            .await
    }

    async fn put(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
        self.write(Op::Put, key, body, PutMode::Overwrite).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let path = if prefix.is_empty() {
            self.root.clone()
        } else {
            self.path(prefix)?
        };
        let metas: Vec<ObjectMeta> = self
            .store
            .list(Some(&path))
            .try_collect()
            .await
            .map_err(|e| map_error(Op::List, prefix, e))?;
        let mut keys: Vec<String> = metas.iter().map(|m| self.relative(&m.location)).collect();
        keys.sort();
        Ok(keys)
    }

    async fn folders(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let path = if prefix.is_empty() {
            self.root.clone()
        } else {
            self.path(prefix)?
        };
        let listed = self
            .store
            .list_with_delimiter(Some(&path))
            .await
            .map_err(|e| map_error(Op::List, prefix, e))?;
        let mut out: Vec<String> = listed
            .common_prefixes
            .iter()
            .filter_map(|p| p.filename().map(str::to_owned))
            .collect();
        out.sort();
        Ok(out)
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        let path = self.path(key)?;
        match self.store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(map_error(Op::Delete, key, e)),
        }
    }

    async fn delete_many(&self, keys: &[String]) -> Result<(), StoreError> {
        use futures_util::StreamExt;
        let paths: Vec<object_store::Result<Path>> = keys
            .iter()
            .map(|k| self.path(k))
            .collect::<Result<Vec<Path>, StoreError>>()?
            .into_iter()
            .map(Ok)
            .collect();
        let mut deleted = self
            .store
            .delete_stream(futures_util::stream::iter(paths).boxed());
        while let Some(r) = deleted.next().await {
            match r {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => {
                    let at = format!("{} keys from {}", keys.len(), keys[0]);
                    return Err(map_error(Op::Delete, &at, e));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn store(root: &str) -> ObjectStoreVersioned {
        ObjectStoreVersioned::new(Arc::new(InMemory::new()), root).unwrap()
    }

    fn b(s: &'static str) -> Bytes {
        Bytes::from_static(s.as_bytes())
    }

    #[test]
    fn a_permission_is_permanent_a_server_error_not() {
        let denied = object_store::Error::PermissionDenied {
            path: "k".into(),
            source: "denied".into(),
        };
        let server = object_store::Error::Generic {
            store: "s",
            source: "503".into(),
        };
        assert!(is_permanent_error(&denied));
        assert!(!is_permanent_error(&server));
    }

    #[tokio::test]
    async fn create_then_get_returns_body_and_version() {
        let s = store("root");
        let v = s.create("a/doc.json", b("one")).await.unwrap();
        let (body, got) = s.get("a/doc.json").await.unwrap().unwrap();
        assert_eq!(body, b("one"));
        assert_eq!(got, v);
        assert!(s.get("a/missing.json").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn create_on_existing_key_conflicts() {
        let s = store("root");
        s.create("k", b("one")).await.unwrap();
        let e = s.create("k", b("two")).await.unwrap_err();
        assert!(
            matches!(&e, StoreError::Conflict { key } if key == "k"),
            "{e:?}"
        );
        assert_eq!(s.get("k").await.unwrap().unwrap().0, b("one"));
    }

    #[tokio::test]
    async fn update_is_compare_and_swap() {
        let s = store("");
        let v1 = s.create("k", b("one")).await.unwrap();
        let v2 = s.update("k", &v1, b("two")).await.unwrap();
        assert_ne!(v1, v2, "an update must advance the version");
        let stale = s.update("k", &v1, b("three")).await.unwrap_err();
        assert!(matches!(stale, StoreError::Conflict { .. }), "{stale:?}");
        assert_eq!(s.get("k").await.unwrap().unwrap(), (b("two"), v2));
    }

    #[tokio::test]
    async fn update_of_a_missing_object_conflicts() {
        let s = store("root");
        let v = s.create("k", b("one")).await.unwrap();
        let e = s.update("other", &v, b("two")).await.unwrap_err();
        assert!(matches!(e, StoreError::Conflict { .. }), "{e:?}");
        assert!(s.get("other").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn delete_removes_and_a_missing_object_is_no_error() {
        let s = store("root");
        s.put("k", b("one")).await.unwrap();
        s.delete("k").await.unwrap();
        assert!(s.get("k").await.unwrap().is_none());
        s.delete("k").await.unwrap();
    }

    #[tokio::test]
    async fn put_overwrites_unconditionally() {
        let s = store("root");
        s.put("k", b("one")).await.unwrap();
        let v = s.put("k", b("two")).await.unwrap();
        assert_eq!(s.get("k").await.unwrap().unwrap(), (b("two"), v));
    }

    #[tokio::test]
    async fn list_returns_sorted_keys_under_whole_segment_prefix() {
        let s = store("root/sub");
        for k in [
            "snap/b.json",
            "snap/a.json",
            "snap/jobs/j1.json",
            "snapx/c.json",
            "other.json",
        ] {
            s.put(k, b("x")).await.unwrap();
        }
        assert_eq!(
            s.list("snap").await.unwrap(),
            vec!["snap/a.json", "snap/b.json", "snap/jobs/j1.json"]
        );
        assert!(s.list("none").await.unwrap().is_empty());
    }

    /// A store that lists through [`VersionedStore::folders`]' default, over `list`.
    #[derive(Debug)]
    struct ListOnly(ObjectStoreVersioned);

    #[async_trait]
    impl VersionedStore for ListOnly {
        async fn get(&self, key: &str) -> Result<Option<(Bytes, ObjectVersion)>, StoreError> {
            self.0.get(key).await
        }
        async fn create(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
            self.0.create(key, body).await
        }
        async fn update(
            &self,
            key: &str,
            expected: &ObjectVersion,
            body: Bytes,
        ) -> Result<ObjectVersion, StoreError> {
            self.0.update(key, expected, body).await
        }
        async fn put(&self, key: &str, body: Bytes) -> Result<ObjectVersion, StoreError> {
            self.0.put(key, body).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
            self.0.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.0.delete(key).await
        }
    }

    #[tokio::test]
    async fn folders_lists_each_next_segment_once() {
        let s = store("root");
        for k in [
            "events/2026-11-14/b.json",
            "events/2026-11-13/a.json",
            "events/2026-11-14/a.json",
            "events/loose.json",
            "eventsx/2026-01-01/c.json",
        ] {
            s.put(k, b("x")).await.unwrap();
        }
        let want = vec!["2026-11-13", "2026-11-14"];
        assert_eq!(
            s.folders("events").await.unwrap(),
            want,
            "object_store's listing"
        );
        assert_eq!(
            ListOnly(s.clone()).folders("events").await.unwrap(),
            want,
            "the trait's default, over list"
        );
        assert!(s.folders("none").await.unwrap().is_empty());
    }

    /// The keys go, each once, in batches; a key already gone is no error; another root's
    /// keys stay. The trait's default deletes them too.
    #[tokio::test]
    async fn delete_many_deletes_every_key() {
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjectStoreVersioned::new(mem.clone(), "a").unwrap();
        let other = ObjectStoreVersioned::new(mem, "b").unwrap();
        let keys: Vec<String> = (0..2500).map(|i| format!("events/d/{i:04}.json")).collect();
        for k in keys.iter().take(3) {
            s.put(k, b("x")).await.unwrap();
            other.put(k, b("x")).await.unwrap();
        }
        s.delete_many(&keys).await.unwrap();
        assert!(s.list("").await.unwrap().is_empty());
        assert_eq!(
            other.list("").await.unwrap().len(),
            3,
            "another root's stay"
        );
        other.delete_many(&[]).await.unwrap();
        ListOnly(other.clone())
            .delete_many(&keys[..2])
            .await
            .unwrap();
        assert_eq!(other.list("").await.unwrap(), ["events/d/0002.json"]);
        let e = s.delete_many(&["a//b".to_owned()]).await.unwrap_err();
        assert!(matches!(e, StoreError::Permanent { .. }), "{e:?}");
    }

    #[tokio::test]
    async fn roots_are_isolated() {
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = ObjectStoreVersioned::new(mem.clone(), "pipelines/a").unwrap();
        let b2 = ObjectStoreVersioned::new(mem.clone(), "pipelines/ab").unwrap();
        let root = ObjectStoreVersioned::new(mem, "").unwrap();
        a.create("state.json", b("a")).await.unwrap();
        b2.create("state.json", b("b")).await.unwrap();
        assert_eq!(a.get("state.json").await.unwrap().unwrap().0, b("a"));
        assert_eq!(a.list("").await.unwrap(), vec!["state.json"]);
        assert_eq!(
            root.list("pipelines").await.unwrap(),
            vec!["pipelines/a/state.json", "pipelines/ab/state.json"]
        );
    }

    #[tokio::test]
    async fn keys_are_stored_verbatim() {
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjectStoreVersioned::new(mem.clone(), ".pipeline-state").unwrap();
        let key = "snapshots/sales.Заказы-2026 #1.json";
        s.create(key, b("x")).await.unwrap();
        let names: Vec<String> = mem
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(names, vec![format!(".pipeline-state/{key}")]);
        assert_eq!(s.list("snapshots").await.unwrap(), vec![key]);
    }

    #[tokio::test]
    async fn invalid_keys_are_permanent_errors() {
        let s = store("root");
        for key in ["", "/a", "a/", "a//b", "a/../b", "./a", "a/\u{7}"] {
            let e = s.get(key).await.unwrap_err();
            assert!(
                matches!(&e, StoreError::Permanent { reason, .. } if reason.starts_with("invalid key")),
                "{key:?}: {e:?}"
            );
        }
        assert!(ObjectStoreVersioned::new(Arc::new(InMemory::new()), "a//b").is_err());
    }

    #[test]
    fn error_mapping() {
        use object_store::Error as E;
        let src = || -> Box<dyn std::error::Error + Send + Sync> { "boom".into() };
        let p = || "p".to_owned();
        let cases: Vec<(Op, E, &str)> = vec![
            (
                Op::Create,
                E::AlreadyExists {
                    path: p(),
                    source: src(),
                },
                "Conflict",
            ),
            (
                Op::Update,
                E::AlreadyExists {
                    path: p(),
                    source: src(),
                },
                "Contention",
            ),
            (
                Op::Put,
                E::AlreadyExists {
                    path: p(),
                    source: src(),
                },
                "Contention",
            ),
            (
                Op::Update,
                E::Precondition {
                    path: p(),
                    source: src(),
                },
                "Conflict",
            ),
            (
                Op::Update,
                E::NotFound {
                    path: p(),
                    source: src(),
                },
                "Conflict",
            ),
            (
                Op::List,
                E::NotFound {
                    path: p(),
                    source: src(),
                },
                "Permanent",
            ),
            (
                Op::Get,
                E::PermissionDenied {
                    path: p(),
                    source: src(),
                },
                "Permanent",
            ),
            (
                Op::Get,
                E::Unauthenticated {
                    path: p(),
                    source: src(),
                },
                "Permanent",
            ),
            (
                Op::Create,
                E::NotImplemented {
                    operation: "x".into(),
                    implementer: "y".into(),
                },
                "Permanent",
            ),
            (Op::Put, E::NotSupported { source: src() }, "Permanent"),
            (
                Op::Get,
                E::Generic {
                    store: "S3",
                    source: src(),
                },
                "Transient",
            ),
        ];
        for (op, e, want) in cases {
            let what = format!("{op:?} {e}");
            let got = match map_error(op, "k", e) {
                StoreError::Conflict { .. } => "Conflict",
                StoreError::Contention { .. } => "Contention",
                StoreError::Transient { .. } => "Transient",
                StoreError::Permanent { .. } => "Permanent",
            };
            assert_eq!(got, want, "{what}");
        }
    }
}
