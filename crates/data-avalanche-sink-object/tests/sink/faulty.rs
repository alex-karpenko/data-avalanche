//! A store that delegates to another and fails chosen operations: a marker's commit (a
//! conditional PUT of the marker with no `pending`), or every part of a multipart upload. It
//! counts multipart uploads and their aborts.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use futures_util::stream::BoxStream;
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
}

impl Faulty {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            fail_commits: AtomicUsize::new(0),
            fail_parts: AtomicBool::new(false),
            multipart: AtomicUsize::new(0),
            aborted: Arc::new(AtomicUsize::new(0)),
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
        if is_commit(location, &payload, &opts)
            && self
                .fail_commits
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(failure("the marker's commit"));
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
        self.inner.delete_stream(locations)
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
