use super::*;

/// The paginated store serves operator cell walks, never blob listings,
/// so the listing tests stub it out.
#[cfg(test)]
#[derive(Debug)]
struct TestUnpaginated;

#[cfg(test)]
#[async_trait::async_trait]
impl PaginatedListStore for TestUnpaginated {
    async fn list_paginated(
        &self,
        _prefix: Option<&str>,
        _options: PaginatedListOptions,
    ) -> object_store::Result<object_store::list::PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "a listing test serves no paginated listing".into(),
        })
    }
}

/// An in-memory test store whose CAS tokens are content hashes, like S3
/// ETags: rewriting byte-identical bytes keeps the same token, so a writer
/// that must invalidate a baseline has to change the bytes (for example with
/// a unique pointer revision). It translates those tokens to the version
/// tokens InMemory enforces internally.
#[cfg(test)]
#[derive(Debug)]
struct ContentEtagStore {
    inner: object_store::memory::InMemory,
}

#[cfg(test)]
fn content_etag(bytes: &Bytes) -> String {
    use sha2::Digest as _;
    format!("content-{:x}", sha2::Sha256::digest(bytes))
}

#[cfg(test)]
impl ContentEtagStore {
    fn new() -> Self {
        Self {
            inner: object_store::memory::InMemory::new(),
        }
    }
}

#[cfg(test)]
impl std::fmt::Display for ContentEtagStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("content-etag-store")
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl ObjectStore for ContentEtagStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let bytes: Bytes = payload.clone().into();
        let token = content_etag(&bytes);
        match opts.mode {
            PutMode::Create | PutMode::Overwrite => {
                self.inner.put_opts(location, payload, opts).await?;
                Ok(object_store::PutResult {
                    e_tag: Some(token),
                    version: None,
                })
            }
            PutMode::Update(update) => {
                let current = self.inner.get(location).await?.bytes().await?;
                let current_token = content_etag(&current);
                let expected = update.e_tag.or(update.version);
                if expected.as_deref() != Some(current_token.as_str()) {
                    return Err(Error::Precondition {
                        path: location.to_string(),
                        source: "content etag mismatch".into(),
                    });
                }
                let meta = self.inner.head(location).await?;
                let inner_update = UpdateVersion {
                    e_tag: meta.e_tag,
                    version: None,
                };
                self.inner
                    .put_opts(
                        location,
                        payload,
                        PutOptions {
                            mode: PutMode::Update(inner_update),
                            ..opts
                        },
                    )
                    .await?;
                Ok(object_store::PutResult {
                    e_tag: Some(token),
                    version: None,
                })
            }
        }
    }

    async fn put_multipart(
        &self,
        location: &Path,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart(location).await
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
        _options: GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let result = self.inner.get(location).await?;
        let meta = result.meta.clone();
        let bytes = result.bytes().await?;
        let len = bytes.len() as u64;
        let token = content_etag(&bytes);
        let payload = object_store::GetResultPayload::Stream(Box::pin(futures_util::stream::once(
            async move { Ok(bytes) },
        )));
        Ok(object_store::GetResult {
            payload,
            meta: ObjectMeta {
                location: meta.location,
                last_modified: meta.last_modified,
                size: meta.size,
                e_tag: Some(token),
                version: None,
            },
            range: 0..len,
            attributes: Attributes::default(),
        })
    }

    async fn head(&self, location: &Path) -> object_store::Result<ObjectMeta> {
        let meta = self.inner.head(location).await?;
        let bytes = self.inner.get(location).await?.bytes().await?;
        Ok(ObjectMeta {
            location: meta.location,
            last_modified: meta.last_modified,
            size: meta.size,
            e_tag: Some(content_etag(&bytes)),
            version: None,
        })
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[cfg(test)]
impl Bucket {
    /// An in-memory bucket whose CAS tokens are content hashes like S3 ETags.
    pub(crate) fn for_test_content_etags() -> Self {
        let store = Arc::new(ContentEtagStore::new());
        Self {
            store: store.clone(),
            paginated: Arc::new(TestUnpaginated),
            cas_store: store,
            backend: StorageBackend::S3,
            name: "content-etag-test".to_string(),
            prefix: String::new(),
            read_deploy: None,
        }
    }

    /// An in-memory bucket for listing tests. `r2_store` shares it, so the
    /// binding path and the operator path test against one store shape.
    pub(crate) fn for_test() -> Self {
        let store = Arc::new(object_store::memory::InMemory::new());
        Self {
            store: store.clone(),
            paginated: Arc::new(TestUnpaginated),
            cas_store: store,
            backend: StorageBackend::S3,
            name: "list-test".to_string(),
            prefix: String::new(),
            read_deploy: None,
        }
    }

    /// An in-memory bucket over an injected store, so GC-quiet tests can
    /// count listings through a wrapper. `TestUnpaginated` serves the
    /// paginated side, which the bundle paths never touch.
    pub(crate) fn with_store_for_test(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store: store.clone(),
            paginated: Arc::new(TestUnpaginated),
            cas_store: store,
            backend: StorageBackend::S3,
            name: "gc-test".to_string(),
            prefix: String::new(),
            read_deploy: None,
        }
    }
}

#[cfg(test)]
mod multipart_upload_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A store whose single PUTs fail past a byte cap, the way the fleet
    /// client's single-try timeout fails a slow GB tar: a large upload must
    /// ride multipart parts instead, each far under that cap. Multipart
    /// sessions delegate to an in-memory store, so the bytes still round-trip.
    #[derive(Debug)]
    struct CappedSinglePut {
        inner: object_store::memory::InMemory,
        cap: usize,
        single_puts: AtomicUsize,
        part_sessions: AtomicUsize,
    }

    impl std::fmt::Display for CappedSinglePut {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "CappedSinglePut")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CappedSinglePut {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.single_puts.fetch_add(1, Ordering::SeqCst);
            if payload.content_length() > self.cap {
                return Err(Error::Generic {
                    store: "CappedSinglePut",
                    source: "single PUT over the fleet try timeout".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.part_sessions.fetch_add(1, Ordering::SeqCst);
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn head(&self, location: &Path) -> object_store::Result<ObjectMeta> {
            self.inner.head(location).await
        }

        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// Two full parts and one byte: the single PUT this body used to ride
    /// fails under the cap, while the multipart upload reassembles it.
    #[tokio::test]
    async fn large_upload_rides_multipart_parts() {
        let store = Arc::new(CappedSinglePut {
            inner: object_store::memory::InMemory::new(),
            cap: 64 * 1024,
            single_puts: AtomicUsize::new(0),
            part_sessions: AtomicUsize::new(0),
        });
        let bucket = Bucket::with_store_for_test(store.clone());
        let body: Vec<u8> = (0..2 * MULTIPART_PART_BYTES + 1)
            .map(|index| (index % 251) as u8)
            .collect();
        bucket
            .put("deploy/images/big.tar", body.clone())
            .await
            .expect_err("a single PUT past the try cap must fail");
        bucket
            .put_multipart_bytes("deploy/images/big.tar", &body)
            .await
            .expect("the multipart upload reassembles the body");
        let (got, _) = bucket
            .get("deploy/images/big.tar")
            .await
            .expect("read the uploaded body")
            .expect("the upload left an object");
        assert_eq!(got.as_ref(), body.as_slice());
        assert_eq!(
            store.part_sessions.load(Ordering::SeqCst),
            1,
            "the body uploads in one multipart session"
        );
    }

    #[tokio::test]
    async fn empty_upload_stays_a_single_put() {
        let bucket = Bucket::for_test();
        bucket
            .put_multipart_bytes("deploy/images/empty.tar", &[])
            .await
            .expect("an empty body still uploads");
        let (got, _) = bucket
            .get("deploy/images/empty.tar")
            .await
            .expect("read the uploaded body")
            .expect("the upload left an object");
        assert!(got.is_empty());
    }

    /// A store whose multipart sessions fail `complete`, the way a
    /// rejected completion leaves parts behind when nobody aborts. The
    /// wrapper counts aborts so the test can prove the session was
    /// cleaned up.
    #[derive(Debug)]
    struct FailComplete {
        inner: object_store::memory::InMemory,
        aborts: Arc<AtomicUsize>,
    }

    impl std::fmt::Display for FailComplete {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "FailComplete")
        }
    }

    /// The failing session: parts ride the inner store, `complete`
    /// always fails, and `abort` counts itself before delegating.
    #[derive(Debug)]
    struct FailCompleteUpload {
        inner: Box<dyn MultipartUpload>,
        aborts: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl MultipartUpload for FailCompleteUpload {
        fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            Err(Error::Generic {
                store: "FailComplete",
                source: "complete fails".into(),
            })
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.aborts.fetch_add(1, Ordering::SeqCst);
            self.inner.abort().await
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailComplete {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(FailCompleteUpload {
                inner,
                aborts: self.aborts.clone(),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn head(&self, location: &Path) -> object_store::Result<ObjectMeta> {
            self.inner.head(location).await
        }

        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// A failed `complete` aborts the session instead of leaking its
    /// parts: the error names the completion, and the wrapper saw the
    /// abort.
    #[tokio::test]
    async fn failed_complete_aborts_the_session() {
        let aborts = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(FailComplete {
            inner: object_store::memory::InMemory::new(),
            aborts: aborts.clone(),
        });
        let bucket = Bucket::with_store_for_test(store);
        let body = vec![0u8; MULTIPART_PART_BYTES + 1];
        let error = bucket
            .put_multipart_bytes("deploy/images/aborted.tar", &body)
            .await
            .expect_err("a failing complete must surface, not succeed");
        assert!(
            format!("{error:?}").contains("complete multipart upload"),
            "the error must name the completion: {error:?}"
        );
        assert_eq!(
            aborts.load(Ordering::SeqCst),
            1,
            "a failed complete must abort the session"
        );
    }
}

#[cfg(test)]
mod r2_list_tests {
    use super::*;

    async fn put(bucket: &Bucket, key: &str) {
        bucket
            .put_blob(
                key,
                b"body".to_vec().into(),
                &BlobAttributes::default(),
                &BlobConditions::default(),
            )
            .await
            .expect("put the test object")
            .expect("an unconditional write applies");
    }

    /// `startAfter` names a decoded R2 key: `a~` sorts after `aa` in UTF-8
    /// bytes, so it must be listed. The encoded form `a%7E` sorts before
    /// `aa`, and comparing against it skips the key.
    #[tokio::test]
    async fn start_after_compares_decoded_keys() {
        let bucket = Bucket::for_test();
        put(&bucket, "r2/b/aa").await;
        put(&bucket, "r2/b/a~").await;
        let page = bucket
            .list_page("r2/b/", Some(ListAfter::StartAfter("r2/b/aa")), 10, None)
            .await
            .expect("list the page");
        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|entry| entry.key.as_str())
            .collect();
        assert_eq!(keys, ["r2/b/a~"]);
    }

    /// A delimiter rolls the keys below it into prefixes and lists what
    /// stays above it. The limit counts both, as R2 counts them.
    #[tokio::test]
    async fn delimiter_groups_keys_into_prefixes() {
        let bucket = Bucket::for_test();
        for key in ["r2/b/a/1", "r2/b/a/2", "r2/b/top.txt"] {
            put(&bucket, key).await;
        }
        let page = bucket
            .list_page("r2/b/", None, 10, Some("/"))
            .await
            .expect("list the page");
        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|entry| entry.key.as_str())
            .collect();
        assert_eq!(keys, ["r2/b/top.txt"]);
        assert_eq!(page.prefixes, ["r2/b/a/"]);
        assert!(!page.truncated);
    }

    /// Keys the store percent-encodes come back decoded: empty segments,
    /// escapables, and non-ASCII bytes all round-trip.
    #[tokio::test]
    async fn encoded_keys_list_decoded() {
        let bucket = Bucket::for_test();
        let keys = [
            "r2/b/a//b",
            "r2/b/photos/",
            "r2/b/accent-é",
            "r2/b/pic name+café (1).png",
            "r2/b/q?mark",
            "r2/b/sp ace.txt",
        ];
        for key in keys {
            put(&bucket, key).await;
        }
        let page = bucket
            .list_page("r2/b/", None, 100, None)
            .await
            .expect("list the page");
        let mut listed: Vec<&str> = page
            .objects
            .iter()
            .map(|entry| entry.key.as_str())
            .collect();
        listed.sort_unstable();
        let mut expected = keys.to_vec();
        expected.sort_unstable();
        assert_eq!(listed, expected);
    }

    /// A cursor walks every page of a delimiter listing: each object is
    /// listed exactly once, and each folder is reported.
    #[tokio::test]
    async fn cursor_pages_across_a_delimiter() {
        let bucket = Bucket::for_test();
        for key in ["r2/b/a/1", "r2/b/a/2", "r2/b/c/1", "r2/b/top.txt"] {
            put(&bucket, key).await;
        }
        let mut objects = Vec::new();
        let mut prefixes = Vec::new();
        let mut after = None;
        loop {
            let page = bucket
                .list_page(
                    "r2/b/",
                    after.as_deref().map(ListAfter::Cursor),
                    2,
                    Some("/"),
                )
                .await
                .expect("list the page");
            objects.extend(page.objects.iter().map(|entry| entry.key.clone()));
            prefixes.extend(page.prefixes.iter().cloned());
            if !page.truncated {
                break;
            }
            after = page.cursor.clone();
            assert!(after.is_some(), "a truncated page names its cursor");
        }
        objects.sort_unstable();
        assert_eq!(objects, ["r2/b/top.txt"]);
        prefixes.sort_unstable();
        prefixes.dedup();
        assert_eq!(prefixes, ["r2/b/a/", "r2/b/c/"]);
    }

    /// Rows mirror the page in walk order: each object once, each prefix
    /// once at its first key. A prefix row carries the last key that
    /// rolled into it — the offset a reader resumes after the row with —
    /// and a reported prefix is fully consumed in its page, so it never
    /// answers twice.
    #[tokio::test]
    async fn entries_mirror_the_page_in_walk_order() {
        let bucket = Bucket::for_test();
        for key in ["r2/b/a/1", "r2/b/a/2", "r2/b/c/1", "r2/b/top.txt"] {
            put(&bucket, key).await;
        }
        let page = bucket
            .list_page("r2/b/", None, 10, Some("/"))
            .await
            .expect("list the page");
        assert_eq!(page.entries.len(), page.objects.len() + page.prefixes.len());
        let mut objects = Vec::new();
        let mut prefixes = Vec::new();
        let mut cursors = Vec::new();
        for row in &page.entries {
            match row {
                BlobRow::Object { entry, cursor } => {
                    objects.push(entry.key.as_str());
                    assert_eq!(cursor, &entry.key);
                }
                BlobRow::Prefix(prefix) => {
                    prefixes.push(prefix.prefix.as_str());
                    cursors.push(prefix.cursor.as_str());
                }
            }
        }
        assert_eq!(objects, ["r2/b/top.txt"]);
        assert_eq!(prefixes, ["r2/b/a/", "r2/b/c/"]);
        assert_eq!(cursors, ["r2/b/a/2", "r2/b/c/1"]);
        // The rows interleave in walk order: the folders at their first
        // keys, the object where the walk reached it.
        let order: Vec<&str> = page
            .entries
            .iter()
            .map(|row| match row {
                BlobRow::Object { entry, .. } => entry.key.as_str(),
                BlobRow::Prefix(prefix) => prefix.prefix.as_str(),
            })
            .collect();
        assert_eq!(order, ["r2/b/a/", "r2/b/c/", "r2/b/top.txt"]);

        // A truncated page ends mid-walk with its rows' cursors exact: the
        // next page continues past the last consumed key, and the reported
        // folder is complete, so it does not answer again.
        let page = bucket
            .list_page("r2/b/", None, 1, Some("/"))
            .await
            .expect("list the page");
        assert!(page.truncated);
        let [BlobRow::Prefix(prefix)] = page.entries.as_slice() else {
            panic!("one entry answers: {:?}", page.entries);
        };
        assert_eq!(prefix.prefix, "r2/b/a/");
        assert_eq!(prefix.cursor, "r2/b/a/2");
        let page = bucket
            .list_page(
                "r2/b/",
                page.cursor.as_deref().map(ListAfter::Cursor),
                10,
                Some("/"),
            )
            .await
            .expect("list the next page");
        assert!(!page.truncated);
        assert_eq!(page.prefixes, ["r2/b/c/"]);
    }

    /// A bounded cursor resumes past its offset and still filters past
    /// its bound: keys the first page filtered out stay out. The bare
    /// offset re-admits them, which is the case for carrying the bound.
    #[tokio::test]
    async fn bounded_cursor_keeps_its_filter() {
        let bucket = Bucket::for_test();
        put(&bucket, "r2/b/aa").await;
        put(&bucket, "r2/b/a~").await;
        put(&bucket, "r2/b/m").await;
        // The walk opens with `a~` (encoded first), past the `aa` bound.
        let page = bucket
            .list_page("r2/b/", Some(ListAfter::StartAfter("r2/b/aa")), 1, None)
            .await
            .expect("list the page");
        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|entry| entry.key.as_str())
            .collect();
        assert_eq!(keys, ["r2/b/a~"]);
        assert!(page.truncated);
        let cursor = page
            .cursor
            .clone()
            .expect("a truncated page names its cursor");
        assert_eq!(cursor, "r2/b/a~");
        // The bounded continuation filters past the seed: only `m`.
        let page = bucket
            .list_page(
                "r2/b/",
                Some(ListAfter::BoundedCursor {
                    cursor: &cursor,
                    bound: "r2/b/aa",
                }),
                10,
                None,
            )
            .await
            .expect("list the next page");
        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|entry| entry.key.as_str())
            .collect();
        assert_eq!(keys, ["r2/b/m"]);
        // The bare offset re-admits `aa`: without the bound, the second
        // page answers a key the first page's filter excluded.
        let page = bucket
            .list_page("r2/b/", Some(ListAfter::Cursor(&cursor)), 10, None)
            .await
            .expect("list the next page");
        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|entry| entry.key.as_str())
            .collect();
        assert_eq!(keys, ["r2/b/aa", "r2/b/m"]);
    }
}

/// With `CELLO_DEPLOY_AWS_*` set, the deployment artifacts (`deploy/`,
/// `deploy-blobs/`) are served by a second client holding that credential.
/// Two independent stores stand in for two credentials: a deployment
/// object must land only in the deployment store, an ordinary object only
/// in the primary one, and no key may be visible to the other side.
#[cfg(test)]
mod deploy_credential_routing_tests {
    use super::*;

    async fn put(bucket: &Bucket, key: &str) {
        bucket
            .put(key, b"body".to_vec())
            .await
            .expect("the test object is written");
    }

    async fn present(store: &Arc<dyn ObjectStore>, key: &str) -> bool {
        store.head(&Path::from(key)).await.is_ok()
    }

    #[tokio::test]
    async fn deployment_objects_use_the_deploy_client_only() {
        let primary = Bucket::for_test();
        let deploy = Bucket::for_test();
        let primary_store = primary.store.clone();
        let deploy_store = deploy.store.clone();
        let bucket = primary.with_read_deploy(deploy);

        for key in ["deploy/current.json", "deploy-blobs/assets/sha256/ab/abcd"] {
            put(&bucket, key).await;
            assert!(
                present(&deploy_store, key).await,
                "{key} must reach the deploy client"
            );
            assert!(
                !present(&primary_store, key).await,
                "{key} must not reach the publishing client"
            );
            let (body, _) = bucket
                .get(key)
                .await
                .expect("read applies")
                .expect("present");
            assert_eq!(&body[..], b"body");
        }

        put(&bucket, "cells/c/own.json").await;
        assert!(present(&primary_store, "cells/c/own.json").await);
        assert!(
            !present(&deploy_store, "cells/c/own.json").await,
            "ordinary state must not reach the deployment client"
        );
    }

    #[test]
    fn only_the_serving_constructor_attaches_the_deploy_client() {
        // A spec both clients accept; building an S3 client reaches no
        // network until a request does.
        let endpoint = Some("http://127.0.0.1:9");
        let publishing = Bucket::open("s3://fleet", endpoint, "us-east-1", None, None)
            .expect("the publishing client opens");
        assert!(
            publishing.deploy_read().is_none(),
            "`cello deploy`, `activate`, and `discard` open the publishing client only"
        );
        let serving = publishing
            .with_deploy_read_credentials(
                endpoint,
                "us-east-1",
                None,
                Some(("deploy-key".into(), "deploy-secret".into(), None)),
            )
            .expect("the serving split applies");
        let deploy = serving
            .deploy_read()
            .expect("the serving constructor attaches the deployment client");
        assert_eq!(deploy.name, "fleet");
        assert_eq!(deploy.prefix, "");
        assert_eq!(deploy.backend, StorageBackend::S3);
    }

    #[tokio::test]
    async fn blob_ops_route_by_key_class() {
        let primary = Bucket::for_test();
        let deploy = Bucket::for_test();
        let primary_store = primary.store.clone();
        let deploy_store = deploy.store.clone();
        let bucket = primary.with_read_deploy(deploy);
        let conditions = BlobConditions::default();

        // Put, head, get, list, multipart, and batched delete are keyed
        // operations too: a deployment key reaches only the deployment
        // client.
        bucket
            .put_blob(
                "deploy/bundle.wasm",
                b"wasm".to_vec().into(),
                &BlobAttributes::default(),
                &conditions,
            )
            .await
            .expect("the blob write applies")
            .expect("an unconditional write applies");
        assert!(present(&deploy_store, "deploy/bundle.wasm").await);
        assert!(!present(&primary_store, "deploy/bundle.wasm").await);
        let meta = bucket
            .head_blob("deploy/bundle.wasm")
            .await
            .expect("head applies")
            .expect("the blob is present");
        assert_eq!(meta.size, 4);
        assert!(matches!(
            bucket
                .get_blob("deploy/bundle.wasm", BlobRange::Whole, &conditions)
                .await
                .expect("get applies"),
            BlobRead::Hit(_)
        ));
        let page = bucket
            .list_page("deploy/", None, 10, None)
            .await
            .expect("list the deployment directory");
        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|entry| entry.key.as_str())
            .collect();
        assert_eq!(keys, ["deploy/bundle.wasm"]);

        // An R2 key is ordinary state: the multipart upload and its
        // completion land in the publishing client.
        let mut upload = bucket
            .begin_multipart("r2/b/big", &BlobAttributes::default())
            .await
            .expect("open the multipart upload");
        upload
            .put_part(b"part".to_vec().into())
            .await
            .expect("write the part");
        upload.complete().await.expect("complete the upload");
        assert!(present(&primary_store, "r2/b/big").await);
        assert!(!present(&deploy_store, "r2/b/big").await);

        // A batch split across classes deletes each key through its client.
        let gone = bucket
            .delete_many(&[
                "deploy/bundle.wasm".to_string(),
                "r2/b/big".to_string(),
                "cells/c/absent.json".to_string(),
            ])
            .await;
        let mut gone = gone;
        gone.sort();
        assert_eq!(
            gone,
            ["cells/c/absent.json", "deploy/bundle.wasm", "r2/b/big"]
        );
        assert!(!present(&deploy_store, "deploy/bundle.wasm").await);
        assert!(!present(&primary_store, "r2/b/big").await);
        assert_eq!(
            bucket.delete_blobs(&["r2/b/gone".to_string()]).await,
            1,
            "an absent blob key counts as gone"
        );
        assert!(!present(&deploy_store, "r2/b/gone").await);
    }

    #[tokio::test]
    async fn listing_routes_by_prefix() {
        let primary = Bucket::for_test();
        let deploy = Bucket::for_test();
        let deploy_store = deploy.store.clone();
        let bucket = primary.with_read_deploy(deploy);
        put(&bucket, "deploy/current.json").await;
        put(&bucket, "wake/format.json").await;

        let listed: Vec<String> = bucket
            .list("deploy")
            .await
            .expect("list the deployment prefix")
            .into_iter()
            .map(|meta| meta.location.to_string())
            .collect();
        assert_eq!(listed, ["deploy/current.json"]);
        assert!(!present(&deploy_store, "wake/format.json").await);
    }
}

#[cfg(test)]
pub(crate) mod cas_conflict_tests {
    use super::*;
    use object_store::memory::InMemory;

    /// The OVH answer for a same-key race: 409 carrying `OperationAborted`,
    /// surfaced by `object_store` as `AlreadyExists` (denoland/celld#283).
    /// Upstream sharpens the report to unconditional races: even two plain
    /// PUTs to one key abort on OVH GRA.
    pub(crate) fn operation_aborted(path: &Path) -> Error {
        Error::AlreadyExists {
            path: path.to_string(),
            source: "Server returned non-2xx status code: 409 Conflict: \
                 <Error><Code>OperationAborted</Code>\
                 <Message>A conflicting conditional operation is currently in \
                 progress against this resource. Please try again.</Message></Error>"
                .to_string()
                .into(),
        }
    }

    #[test]
    fn operation_aborted_is_not_a_lost_race() {
        let conflict = operation_aborted(&Path::from("probe/key"));
        assert!(
            is_transient_write_conflict(&conflict),
            "a per-key-lock abort must read as transient, not as a loss"
        );
        assert!(
            !is_clean_cas_rejection(&conflict),
            "treating the abort as a lost race corrupts wake maintenance"
        );
        // A genuine create conflict still reads as a clean lost race: only
        // the OperationAborted code takes the retry path.
        let lost = Error::AlreadyExists {
            path: "probe/key".to_string(),
            source: "the key already exists".to_string().into(),
        };
        assert!(!is_transient_write_conflict(&lost));
        assert!(is_clean_cas_rejection(&lost));
        // The `Display` text interpolates the object path, so the match must
        // read the service code from `source`: a key that merely contains
        // `OperationAborted` is still a clean lost race, never a retry.
        let lookalike = Error::AlreadyExists {
            path: "OperationAborted".to_string(),
            source: "the key already exists".to_string().into(),
        };
        assert!(
            !is_transient_write_conflict(&lookalike),
            "the object path must not read as a service error code"
        );
        assert!(is_clean_cas_rejection(&lookalike));
        let precondition = Error::Precondition {
            path: "probe/key".to_string(),
            source: "precondition failed".to_string().into(),
        };
        assert!(!is_transient_write_conflict(&precondition));
        assert!(is_clean_cas_rejection(&precondition));
    }

    /// A store that aborts the first `conflicts` PUTs of the selected mode
    /// the way OVH does, then behaves like memory. Everything else
    /// delegates, so the test exercises the caller's retry rather than the
    /// wrapper. Unconditional mode covers plain `put` (wake publish); the
    /// default covers `put_cas`.
    #[derive(Debug)]
    pub(crate) struct FlakyConflictStore {
        inner: InMemory,
        conflicts: std::sync::Mutex<u32>,
        pub(crate) attempts: std::sync::atomic::AtomicU32,
        unconditional: bool,
    }

    impl std::fmt::Display for FlakyConflictStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("flaky-conflict-store")
        }
    }

    impl FlakyConflictStore {
        pub(crate) fn new(conflicts: u32) -> Self {
            Self {
                inner: InMemory::new(),
                conflicts: std::sync::Mutex::new(conflicts),
                attempts: std::sync::atomic::AtomicU32::new(0),
                unconditional: false,
            }
        }

        pub(crate) fn new_unconditional(conflicts: u32) -> Self {
            Self {
                unconditional: true,
                ..Self::new(conflicts)
            }
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FlakyConflictStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            use std::sync::atomic::Ordering;
            self.attempts.fetch_add(1, Ordering::SeqCst);
            let overwrite = matches!(opts.mode, PutMode::Overwrite);
            // Default mode aborts conditional PUTs; unconditional mode aborts
            // plain PUTs the way OVH answers a same-key unconditional race.
            if overwrite == self.unconditional {
                let mut conflicts = self.conflicts.lock().expect("conflict lock");
                if *conflicts > 0 {
                    *conflicts -= 1;
                    return Err(operation_aborted(location));
                }
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart(
            &self,
            location: &Path,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart(location).await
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
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn head(&self, location: &Path) -> object_store::Result<ObjectMeta> {
            self.inner.head(location).await
        }

        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// Transient per-key conflicts retry inside `put_cas` and the write
    /// lands; a genuine conflict still answers `Ok(None)` without retrying.
    #[test]
    fn put_cas_retries_transient_conflicts_only() {
        use std::sync::atomic::Ordering;
        let runtime = crate::asyncrt::shared_test_runtime();

        let store = Arc::new(FlakyConflictStore::new(2));
        let bucket = Bucket::with_store_for_test(store.clone());
        let token = runtime
            .block_on(bucket.put_cas("wake/entry/1", b"body".to_vec(), None))
            .expect("transient conflicts must retry to success");
        assert!(token.is_some(), "the retried conditional create must apply");
        assert_eq!(
            store.attempts.load(Ordering::SeqCst),
            3,
            "two aborts plus the applying write"
        );

        let store = Arc::new(FlakyConflictStore::new(u32::MAX));
        let bucket = Bucket::with_store_for_test(store.clone());
        let outcome = runtime.block_on(bucket.put_cas("wake/entry/2", b"body".to_vec(), None));
        assert!(
            outcome.is_err(),
            "an endlessly contended key must fail ambiguous for the caller \
             to reconcile, never report a loss that never happened"
        );

        // A genuine create conflict is not transient: no retry, clean loss.
        let bucket = Bucket::with_store_for_test(Arc::new(InMemory::new()));
        runtime
            .block_on(bucket.put_cas("wake/entry/3", b"first".to_vec(), None))
            .expect("first create applies")
            .expect("first create holds a token");
        let loss = runtime
            .block_on(bucket.put_cas("wake/entry/3", b"second".to_vec(), None))
            .expect("a genuine conflict must not error");
        assert_eq!(loss, None, "the second create loses cleanly");
        // A key that merely contains the service code is still a clean lost
        // race: the retry classifier reads `source`, never the path, so no
        // retry budget is spent and no ambiguous error escapes.
        runtime
            .block_on(bucket.put_cas("OperationAborted", b"first".to_vec(), None))
            .expect("first create applies")
            .expect("first create holds a token");
        let loss = runtime
            .block_on(bucket.put_cas("OperationAborted", b"second".to_vec(), None))
            .expect("a path lookalike must not error");
        assert_eq!(loss, None, "the lookalike key loses cleanly");
    }

    /// A store that fails every unconditional PUT with a non-transient
    /// error, so the test proves `put` does not spend retries on failures
    /// the classifier does not recognize.
    #[derive(Debug)]
    struct FailingPutStore {
        inner: InMemory,
        attempts: std::sync::atomic::AtomicU32,
    }

    impl std::fmt::Display for FailingPutStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("failing-put-store")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailingPutStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            use std::sync::atomic::Ordering;
            self.attempts.fetch_add(1, Ordering::SeqCst);
            if matches!(opts.mode, PutMode::Overwrite) {
                return Err(Error::PermissionDenied {
                    path: location.to_string(),
                    source: "forbidden".to_string().into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart(
            &self,
            location: &Path,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart(location).await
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
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn head(&self, location: &Path) -> object_store::Result<ObjectMeta> {
            self.inner.head(location).await
        }

        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// Transient same-key conflicts retry inside plain `put` — the path
    /// `WakeFlusher::publish` takes — and the write lands; a non-retryable
    /// failure still fails at once without spending retries
    /// (denoland/celld#283, unconditional-PUT sharpening).
    #[test]
    fn put_retries_transient_conflicts_only() {
        use std::sync::atomic::Ordering;
        let runtime = crate::asyncrt::shared_test_runtime();

        let store = Arc::new(FlakyConflictStore::new_unconditional(2));
        let bucket = Bucket::with_store_for_test(store.clone());
        runtime
            .block_on(bucket.put("wake/entry/1", b"body".to_vec()))
            .expect("transient conflicts must retry to success");
        assert_eq!(
            store.attempts.load(Ordering::SeqCst),
            3,
            "two aborts plus the applying write"
        );
        let entry = runtime
            .block_on(bucket.get("wake/entry/1"))
            .expect("readback succeeds")
            .expect("the retried write landed");
        assert_eq!(
            entry.0.as_ref(),
            b"body".as_slice(),
            "the entry carries the published bytes"
        );

        let store = Arc::new(FlakyConflictStore::new_unconditional(u32::MAX));
        let bucket = Bucket::with_store_for_test(store.clone());
        assert!(
            runtime
                .block_on(bucket.put("wake/entry/2", b"body".to_vec()))
                .is_err(),
            "an endlessly contended key must fail for the caller to retry, \
             never wedge it past the bounded budget"
        );
        assert_eq!(
            store.attempts.load(Ordering::SeqCst),
            1 + PUT_CONFLICT_RETRIES,
            "the first try plus the bounded retry budget, then stop"
        );

        // A genuine failure is not transient: no retry, immediate error.
        let store = Arc::new(FailingPutStore {
            inner: InMemory::new(),
            attempts: std::sync::atomic::AtomicU32::new(0),
        });
        let bucket = Bucket::with_store_for_test(store.clone());
        assert!(
            runtime
                .block_on(bucket.put("wake/entry/3", b"body".to_vec()))
                .is_err(),
            "a non-retryable failure must still fail"
        );
        assert_eq!(
            store.attempts.load(Ordering::SeqCst),
            1,
            "no retry budget is spent on a genuine failure"
        );
    }
}

#[cfg(test)]
mod range_error_tests {
    use super::*;

    /// The development store's marker is recognised through the read
    /// path's context, whatever the context text says.
    #[test]
    fn the_development_store_marker_survives_context() {
        let error = anyhow!(Error::Generic {
            store: "dev",
            source: Box::new(RangeNotSatisfiable),
        })
        .context("read dev:///state/objects.sqlite3/r2/bucket/key");
        assert!(is_range_not_satisfiable(&error));
    }

    /// A key or request id that merely contains "416" must not turn a miss
    /// into a range answer: only the innermost cause is examined.
    #[test]
    fn a_key_that_contains_416_does_not_fabricate_the_answer() {
        let error = anyhow!(Error::NotFound {
            path: "r2/bucket/range/416/key".to_string(),
            source: Box::new(std::io::Error::other("not found")),
        })
        .context("read s3://fleet/r2/bucket/range/416/key");
        assert!(!is_range_not_satisfiable(&error));
    }

    /// A real backend's 416 arrives in its innermost cause, where the
    /// reason phrase is spelled out.
    #[test]
    fn a_backend_416_is_read_from_the_innermost_cause() {
        let error = anyhow!(Error::Generic {
            store: "S3",
            source: Box::new(std::io::Error::other(
                "Server returned non-2xx status code: 416 Range Not Satisfiable: \
                 The requested range is not satisfiable",
            )),
        })
        .context("read s3://fleet/r2/bucket/key");
        assert!(is_range_not_satisfiable(&error));
    }
}

#[cfg(test)]
mod default_content_type_tests {
    use super::*;

    fn test_bucket() -> Bucket {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        Bucket::with_store_for_test(store)
    }

    async fn stored_content_type(bucket: &Bucket, key: &str) -> Option<String> {
        let resp = bucket
            .store
            .get(&Path::from(key))
            .await
            .expect("object exists");
        resp.attributes
            .get(&Attribute::ContentType)
            .map(|v| v.as_ref().to_string())
    }

    #[test]
    fn writes_set_explicit_content_type_for_binary_and_json_keys() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let bucket = test_bucket();

            bucket
                .put("cells/c1/ltx/00000001.ltx", b"ltx-bytes".to_vec())
                .await
                .unwrap();
            assert_eq!(
                stored_content_type(&bucket, "cells/c1/ltx/00000001.ltx")
                    .await
                    .as_deref(),
                Some("application/octet-stream")
            );

            bucket
                .put("cells/c1/meta.json", br#"{"ok":true}"#.to_vec())
                .await
                .unwrap();
            assert_eq!(
                stored_content_type(&bucket, "cells/c1/meta.json")
                    .await
                    .as_deref(),
                Some("application/json")
            );

            bucket
                .put_with_meta(
                    "cells/c1/ltx/00000002.ltx",
                    b"ltx-meta".to_vec(),
                    &[("litestream-timestamp", "1700000000")],
                )
                .await
                .unwrap();
            assert_eq!(
                stored_content_type(&bucket, "cells/c1/ltx/00000002.ltx")
                    .await
                    .as_deref(),
                Some("application/octet-stream")
            );

            bucket
                .put_multipart_bytes("deploy/images/app.tar", b"tar-bytes")
                .await
                .unwrap();
            assert_eq!(
                stored_content_type(&bucket, "deploy/images/app.tar")
                    .await
                    .as_deref(),
                Some("application/octet-stream")
            );

            let cas = bucket
                .put_cas(
                    "cells/c1/own.json",
                    br#"{"node":"n1","epoch":1}"#.to_vec(),
                    None,
                )
                .await
                .unwrap();
            assert!(cas.is_some());
            assert_eq!(
                stored_content_type(&bucket, "cells/c1/own.json")
                    .await
                    .as_deref(),
                Some("application/json")
            );
        });
    }
}
