//! A store that delegates to another and fails chosen operations: a marker's commit (a
//! conditional PUT of the marker with no `pending`), or every part of a multipart upload. It
//! counts multipart uploads and their aborts. It can also hold a commit back, answered with an
//! error, and send it late: just after the next delete.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::stream::{self, BoxStream};
use futures_util::{FutureExt, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    UploadPart,
};

#[derive(Debug)]
pub struct Faulty {
    inner: Arc<dyn ObjectStore>,
    /// How many of the next marker commits fail, unwritten, with a non-precondition error.
    pub fail_commits: AtomicUsize,
    /// Every part of a multipart upload fails.
    pub fail_parts: AtomicBool,
    /// Multipart uploads started.
    pub multipart: AtomicUsize,
    /// Multipart uploads aborted.
    pub aborted: Arc<AtomicUsize>,
    /// How many of the next marker commits are held back: answered with an error, unwritten,
    /// and sent just after the next delete (a commit whose answer was lost, landing late).
    pub hold_commits: AtomicUsize,
    held: Mutex<Option<(Path, PutPayload, PutOptions)>>,
    /// Whether the held commit landed when it was sent; `None` before.
    pub late_landed: Arc<Mutex<Option<bool>>>,
}

impl Faulty {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            fail_commits: AtomicUsize::new(0),
            fail_parts: AtomicBool::new(false),
            multipart: AtomicUsize::new(0),
            aborted: Arc::new(AtomicUsize::new(0)),
            hold_commits: AtomicUsize::new(0),
            held: Mutex::new(None),
            late_landed: Arc::new(Mutex::new(None)),
        }
    }
}

impl fmt::Display for Faulty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Faulty({})", self.inner)
    }
}

fn failure(what: &str) -> Error {
    Error::Generic {
        store: "faulty",
        source: format!("{what} failed (test)").into(),
    }
}

/// A marker document's update that clears `pending`: an append's commit (or its cleanup).
fn is_commit(location: &Path, payload: &PutPayload, opts: &PutOptions) -> bool {
    if !matches!(opts.mode, PutMode::Update(_)) || !location.as_ref().ends_with("/marker") {
        return false;
    }
    let bytes: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
    serde_json::from_slice::<serde_json::Value>(&bytes).is_ok_and(|v| v["pending"].is_null())
}

#[async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let take = |n: &AtomicUsize| {
            n.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        };
        if is_commit(location, &payload, &opts) {
            if take(&self.fail_commits) {
                return Err(failure("the marker's commit"));
            }
            if take(&self.hold_commits) {
                *self.held.lock().unwrap() = Some((location.clone(), payload, opts));
                return Err(failure("the marker's commit's answer"));
            }
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.multipart.fetch_add(1, Ordering::SeqCst);
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(Upload {
            inner,
            fail: self.fail_parts.load(Ordering::SeqCst),
            aborted: Arc::clone(&self.aborted),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let deleted = self.inner.delete_stream(locations);
        let Some((location, payload, opts)) = self.held.lock().unwrap().take() else {
            return deleted;
        };
        // The deletes first, then the held commit.
        let inner = Arc::clone(&self.inner);
        let landed = Arc::clone(&self.late_landed);
        async move {
            let results: Vec<_> = deleted.collect().await;
            let sent = inner.put_opts(&location, payload, opts).await;
            *landed.lock().unwrap() = Some(sent.is_ok());
            stream::iter(results)
        }
        .into_stream()
        .flatten()
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    fail: bool,
    aborted: Arc<AtomicUsize>,
}

#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if self.fail {
            return Box::pin(async { Err(failure("a part")) });
        }
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.inner.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.aborted.fetch_add(1, Ordering::SeqCst);
        self.inner.abort().await
    }
}
