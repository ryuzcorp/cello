use super::*;

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // Test tempdirs live outside the injected filesystem.
mod evict_trim_tests {
    use super::*;
    use cello_ltx::object_store::memory::InMemory;
    use cello_ltx::object_store::path::Path as ObjPath;
    // `futures::stream::BoxStream`, spelled out: the cello crate carries
    // futures-util only, and this names the same object type.
    type ListStream = std::pin::Pin<
        Box<dyn futures_util::Stream<Item = StoreResult<ObjectMeta>> + Send + 'static>,
    >;
    use cello_ltx::object_store::CopyOptions;
    use cello_ltx::object_store::GetOptions;
    use cello_ltx::object_store::GetResult;
    use cello_ltx::object_store::ListResult;
    use cello_ltx::object_store::MultipartUpload;
    use cello_ltx::object_store::ObjectMeta;
    use cello_ltx::object_store::PutMultipartOptions;
    use cello_ltx::object_store::PutOptions;
    use cello_ltx::object_store::PutPayload;
    use cello_ltx::object_store::PutResult;
    use cello_ltx::object_store::Result as StoreResult;
    use futures_util::StreamExt as _;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;

    /// An in-memory store that counts PUTs, LISTs, HEADs, and DELETEs under
    /// one per-cell prefix, and can fail PUTs and DELETEs on demand, so the
    /// tests below can assert the eviction trim's effect and its best-effort
    /// failure mode, the guard's HEAD-before-LIST discipline, and the
    /// eviction barrier's refusal when no artifact can land. Every other
    /// operation delegates to the inner store untouched.
    #[derive(Debug)]
    struct CountingStore {
        inner: InMemory,
        prefix: String,
        puts: AtomicUsize,
        lists: AtomicUsize,
        heads: AtomicUsize,
        deletes: Arc<AtomicUsize>,
        fail_puts: AtomicBool,
        fail_deletes: Arc<AtomicBool>,
        /// Counted deletes at or past this total fail. `u64::MAX` (the
        /// default) fails nothing; `set_fail_after(n)` lets the next `n`
        /// succeed.
        fail_after: Arc<AtomicU64>,
        /// While set, deletes under the prefix park until `release_deletes`.
        hold_deletes: Arc<AtomicBool>,
        deletes_released: Arc<Notify>,
        /// While set, GETs under the prefix park until `release_gets`, so a
        /// restore can be held mid-flight.
        hold_gets: AtomicBool,
        gets_entered: Notify,
        gets_released: Notify,
        /// How many GETs are parked on the hold right now. Persistent so a
        /// waiter that starts after a parked GET's `gets_entered`
        /// notification still observes it.
        gets_parked: AtomicUsize,
        /// One-shot signal fired after a GET parks and notifies
        /// `gets_entered`, so a test can order work strictly after the
        /// notification.
        get_parked_signal: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    }

    impl CountingStore {
        fn new(prefix: &str) -> Self {
            Self {
                inner: InMemory::new(),
                prefix: prefix.to_string(),
                puts: AtomicUsize::new(0),
                lists: AtomicUsize::new(0),
                heads: AtomicUsize::new(0),
                deletes: Arc::new(AtomicUsize::new(0)),
                fail_puts: AtomicBool::new(false),
                fail_deletes: Arc::new(AtomicBool::new(false)),
                fail_after: Arc::new(AtomicU64::new(u64::MAX)),
                hold_deletes: Arc::new(AtomicBool::new(false)),
                deletes_released: Arc::new(Notify::new()),
                hold_gets: AtomicBool::new(false),
                gets_entered: Notify::new(),
                gets_released: Notify::new(),
                gets_parked: AtomicUsize::new(0),
                get_parked_signal: Mutex::new(None),
            }
        }

        fn counts(&self) -> (usize, usize) {
            (
                self.puts.load(Ordering::SeqCst),
                self.lists.load(Ordering::SeqCst),
            )
        }

        fn heads(&self) -> usize {
            self.heads.load(Ordering::SeqCst)
        }

        fn deletes(&self) -> usize {
            self.deletes.load(Ordering::SeqCst)
        }

        fn set_fail_puts(&self, fail: bool) {
            self.fail_puts.store(fail, Ordering::SeqCst);
        }

        fn set_fail_deletes(&self, fail: bool) {
            self.fail_deletes.store(fail, Ordering::SeqCst);
        }

        fn set_fail_after(&self, count: u64) {
            let done = self.deletes.load(Ordering::SeqCst) as u64;
            self.fail_after.store(done + count, Ordering::SeqCst);
        }

        fn hold_deletes(&self) {
            self.hold_deletes.store(true, Ordering::SeqCst);
        }

        fn release_deletes(&self) {
            self.hold_deletes.store(false, Ordering::SeqCst);
            self.deletes_released.notify_waiters();
        }

        fn hold_gets(&self) {
            self.hold_gets.store(true, Ordering::SeqCst);
        }

        /// Resolves once a GET parks on the hold and fires its notification.
        fn watch_get_parked(&self) -> tokio::sync::oneshot::Receiver<()> {
            let (signal, parked) = tokio::sync::oneshot::channel();
            *self.get_parked_signal.lock().unwrap() = Some(signal);
            parked
        }

        /// Resolves once a GET is parked on the hold, whether it parked
        /// before this call or after it. The persistent count covers a GET
        /// that parked and notified before a `Notified` was created; a
        /// fresh notification covers one that parks after the count check.
        async fn wait_get_entered(&self) {
            loop {
                let entered = self.gets_entered.notified();
                if self.gets_parked.load(Ordering::SeqCst) > 0 {
                    return;
                }
                entered.await;
            }
        }

        fn release_gets(&self) {
            self.hold_gets.store(false, Ordering::SeqCst);
            self.gets_released.notify_waiters();
        }

        fn under(&self, location: &ObjPath) -> bool {
            location.as_ref().starts_with(self.prefix.as_str())
        }
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore({})", self.prefix)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> StoreResult<PutResult> {
            if self.under(location) {
                self.puts.fetch_add(1, Ordering::SeqCst);
                if self.fail_puts.load(Ordering::SeqCst) {
                    return Err(cello_ltx::object_store::Error::Generic {
                        store: "CountingStore",
                        source: "injected put failure".into(),
                    });
                }
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: PutMultipartOptions,
        ) -> StoreResult<Box<dyn MultipartUpload>> {
            if self.under(location) {
                self.puts.fetch_add(1, Ordering::SeqCst);
                if self.fail_puts.load(Ordering::SeqCst) {
                    return Err(cello_ltx::object_store::Error::Generic {
                        store: "CountingStore",
                        source: "injected put failure".into(),
                    });
                }
            }
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> StoreResult<GetResult> {
            if self.under(location) {
                if options.head {
                    self.heads.fetch_add(1, Ordering::SeqCst);
                }
                loop {
                    let released = self.gets_released.notified();
                    if !self.hold_gets.load(Ordering::SeqCst) {
                        break;
                    }
                    self.gets_parked.fetch_add(1, Ordering::SeqCst);
                    self.gets_entered.notify_waiters();
                    if let Some(signal) = self.get_parked_signal.lock().unwrap().take() {
                        let _ = signal.send(());
                    }
                    released.await;
                    self.gets_parked.fetch_sub(1, Ordering::SeqCst);
                }
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, StoreResult<ObjPath>>,
        ) -> futures_util::stream::BoxStream<'static, StoreResult<ObjPath>> {
            let inner = self.inner.clone();
            let prefix = self.prefix.clone();
            let fail_deletes = self.fail_deletes.clone();
            let fail_after = self.fail_after.clone();
            let hold_deletes = self.hold_deletes.clone();
            let deletes_released = self.deletes_released.clone();
            let deletes = self.deletes.clone();
            locations
                .then(move |location| {
                    let inner = inner.clone();
                    let prefix = prefix.clone();
                    let fail_deletes = fail_deletes.clone();
                    let fail_after = fail_after.clone();
                    let hold_deletes = hold_deletes.clone();
                    let deletes_released = deletes_released.clone();
                    let deletes = deletes.clone();
                    async move {
                        let location = location?;
                        if fail_deletes.load(Ordering::SeqCst) {
                            return Err(cello_ltx::object_store::Error::Generic {
                                store: "CountingStore",
                                source: "injected delete failure".into(),
                            });
                        }
                        if location.as_ref().starts_with(prefix.as_str()) {
                            loop {
                                let released = deletes_released.notified();
                                if !hold_deletes.load(Ordering::SeqCst) {
                                    break;
                                }
                                released.await;
                            }
                            let call = deletes.fetch_add(1, Ordering::SeqCst);
                            if (call as u64) >= fail_after.load(Ordering::SeqCst) {
                                return Err(cello_ltx::object_store::Error::Generic {
                                    store: "CountingStore",
                                    source: "injected delete failure".into(),
                                });
                            }
                        }
                        inner.delete(&location).await?;
                        Ok(location)
                    }
                })
                .boxed()
        }

        fn list(&self, prefix: Option<&ObjPath>) -> ListStream {
            if prefix.is_some_and(|p| p.as_ref().starts_with(self.prefix.as_str())) {
                self.lists.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> StoreResult<ListResult> {
            if prefix.is_some_and(|p| p.as_ref().starts_with(self.prefix.as_str())) {
                self.lists.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: CopyOptions,
        ) -> StoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn test_watch() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    fn db_path(watch: &Path, cell: &str, epoch: u64) -> PathBuf {
        watch
            .join(cell)
            .join("ltx")
            .join(format!("e{epoch}"))
            .join("db.sqlite")
    }

    /// Commit one row through a second connection, the way the isolate's
    /// own connection writes beside the replicator's. The writer holds no
    /// open transaction past the call, so the managed capture never blocks.
    fn sql_write(db: &Path) {
        let connection = rusqlite::Connection::open(db).unwrap();
        connection.busy_timeout(Duration::from_secs(5)).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS t(x TEXT); INSERT INTO t(x) VALUES('hello');",
            )
            .unwrap();
    }

    fn row_count(db: &Path) -> i64 {
        let connection = rusqlite::Connection::open(db).unwrap();
        connection
            .query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0))
            .unwrap()
    }

    /// A durable `sync_wait` returns only after its upload's PUT was issued,
    /// so the count is already settled here.
    fn assert_puts(store: &CountingStore, want: usize) {
        assert_eq!(store.counts().0, want, "the write's L0 upload");
    }

    async fn shutdown(repl: LtxRepl) {
        let owner = repl.take_task_owner();
        drop(repl);
        owner.join().await;
    }

    /// One write, then eviction once the time-based checkpoint is due: the
    /// handoff capture skips that checkpoint, so its sealing write commits
    /// no txid for an L0 PUT of its own, and both visibility LISTs go
    /// because this residency's own PUTs prove the prefix. The eviction
    /// costs exactly the snapshot PUT and still restores.
    #[test]
    fn evict_after_write_costs_one_snapshot_put() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            sql_write(&db_path(&watch, "c", 1));
            // Land the write's L0 first, so the handoff capture below has
            // nothing of the application's left to upload.
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            assert_puts(&store, 1);
            // Make the time-based checkpoint due, as it is for a cell that idles
            // past the 60 s interval before its eviction: the write above left
            // `synced_since_checkpoint` set.
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                let mut replica = handle.replica.lock().unwrap();
                replica
                    .as_mut()
                    .unwrap()
                    .db_mut()
                    .unwrap()
                    .checkpoint_interval = Duration::from_nanos(1);
            }
            // 0078: pad the journal past HANDOFF_CHAIN_MAX_OBJECTS so this
            // fresh chain keeps its snapshot; the padded keys name txids past
            // it, so the trim filter drops them and the assertions below are
            // unchanged.
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                for _ in 0..cello_logic::handoff::HANDOFF_CHAIN_MAX_OBJECTS {
                    note_epoch_upload(&handle, 0, 2, 2);
                }
            }
            let (puts_before, lists_before) = store.counts();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            let (puts, lists) = store.counts();
            assert_eq!(
                (puts - puts_before, lists - lists_before),
                (1, 0),
                "eviction must cost exactly the snapshot PUT"
            );
            // The trimmed eviction still restores: the next epoch reads the row back.
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 2,
                fresh: false,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// A failed snapshot keeps the L0 fallback, but the fallback proves the
    /// epoch through the journaled L0 with one HEAD instead of a visibility
    /// LIST: the sync upload journaled the exact key the guard probes.
    #[test]
    fn evict_snapshot_fallback_proves_through_the_journal() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            assert_puts(&store, 1);
            repl.set_handoff_snapshot_budget_for_world(1);
            let (puts_before, lists_before) = store.counts();
            let heads_before = store.heads();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
            let (puts, lists) = store.counts();
            assert_eq!(
                puts - puts_before,
                0,
                "no snapshot PUT on the fallback path"
            );
            assert_eq!(
                lists - lists_before,
                0,
                "the journaled fallback proves the epoch without a LIST"
            );
            assert_eq!(
                store.heads() - heads_before,
                1,
                "the fallback HEADs the journaled L0 key once"
            );
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 2,
                fresh: false,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// The handoff gate proves a journaled epoch with one HEAD and no LIST.
    /// The sync upload journaled its key, and the test clears the
    /// self-uploaded mark to reach the guard the way a residency the fast
    /// path cannot skip does (recovered tails, compaction output): without
    /// the journaled probe this gate costs a LIST.
    #[test]
    fn handoff_gate_proves_journaled_epoch_with_one_head() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let handle = repl
                .cells
                .lock()
                .unwrap()
                .get(&("c".to_string(), 1))
                .cloned()
                .unwrap();
            assert_eq!(
                handle.epoch_uploads.lock().unwrap().len(),
                1,
                "the sync upload journaled its key"
            );
            handle.uploaded_epoch_objects.store(false, Ordering::SeqCst);
            let (_, lists_before) = store.counts();
            let heads_before = store.heads();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let (_, lists) = store.counts();
            assert_eq!(
                lists - lists_before,
                0,
                "a journaled guard proves the epoch without a LIST"
            );
            assert_eq!(
                store.heads() - heads_before,
                1,
                "a journaled guard HEADs the newest journaled key once"
            );
            shutdown(repl).await;
        });
    }

    /// Without a journal the guard keeps the LIST: `epoch_replicated` on a
    /// write-free residency lists once and answers false, then answers true
    /// with one HEAD and no further LIST once the first upload journals a key.
    #[test]
    fn epoch_replicated_lists_only_without_a_journal() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            let (_, lists_before) = store.counts();
            assert!(
                !repl.epoch_replicated("c", 1).await,
                "an empty prefix is not replicated"
            );
            let (_, lists) = store.counts();
            assert_eq!(
                lists - lists_before,
                1,
                "an upload-free residency keeps the LIST"
            );
            assert_eq!(store.heads(), 0, "no journal means no HEAD");
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let (_, lists_before) = store.counts();
            let heads_before = store.heads();
            assert!(
                repl.epoch_replicated("c", 1).await,
                "the journaled upload is replicated"
            );
            let (_, lists) = store.counts();
            assert_eq!(
                lists - lists_before,
                0,
                "a journaled residency skips the LIST"
            );
            assert_eq!(
                store.heads() - heads_before,
                1,
                "a journaled residency HEADs the journaled key once"
            );
            shutdown(repl).await;
        });
    }

    /// A journaled key the bucket lost falls back to the LIST, and the gate
    /// still refuses on an empty prefix: the test deletes the journaled L0
    /// through the trim's own single-key path, so the HEAD misses, the LIST
    /// finds nothing, and the gate fails closed.
    #[test]
    fn handoff_gate_falls_back_to_list_on_journal_miss_and_refuses() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let handle = repl
                .cells
                .lock()
                .unwrap()
                .get(&("c".to_string(), 1))
                .cloned()
                .unwrap();
            let (level, min_txid, max_txid) = handle
                .epoch_uploads
                .lock()
                .unwrap()
                .last()
                .copied()
                .expect("the sync upload journaled its key");
            let gone = cello_ltx::FileInfo {
                level,
                min_txid: TXID(min_txid),
                max_txid: TXID(max_txid),
                ..Default::default()
            };
            assert_eq!(
                repl.client_for("c", 1).delete_ltx_keys(&[gone], 1).await,
                0,
                "the trim's single-key path deletes the journaled L0"
            );
            handle.uploaded_epoch_objects.store(false, Ordering::SeqCst);
            let (_, lists_before) = store.counts();
            let heads_before = store.heads();
            assert!(
                repl.handoff_gate("c", 1, true).await.is_err(),
                "a missed HEAD with an empty prefix refuses the eviction"
            );
            let (_, lists) = store.counts();
            assert_eq!(
                lists - lists_before,
                1,
                "a missed HEAD falls back to the LIST"
            );
            assert_eq!(
                store.heads() - heads_before,
                1,
                "the guard HEADs the journaled key before the LIST"
            );
            shutdown(repl).await;
        });
    }

    /// The probe, the uploader, and the trim share one key constructor: the
    /// journaled L0 the sync wrote probes true, and after the snapshot's
    /// trim it probes false while the snapshot itself probes true.
    #[test]
    fn journal_probe_round_trips_uploader_and_trim_keys() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let handle = repl
                .cells
                .lock()
                .unwrap()
                .get(&("c".to_string(), 1))
                .cloned()
                .unwrap();
            let (level, min_txid, max_txid) = handle
                .epoch_uploads
                .lock()
                .unwrap()
                .last()
                .copied()
                .expect("the sync upload journaled its key");
            let client = repl.client_for("c", 1);
            assert!(
                client
                    .ltx_file_exists(level, TXID(min_txid), TXID(max_txid))
                    .await
                    .unwrap(),
                "the probe names the key the uploader wrote"
            );
            // 0078: pad the journal past HANDOFF_CHAIN_MAX_OBJECTS so this
            // fresh chain keeps its snapshot; the padded keys name txids past
            // it, so the trim filter drops them and the assertions below are
            // unchanged. After the probe above, so `.last()` still names the
            // real upload.
            for _ in 0..cello_logic::handoff::HANDOFF_CHAIN_MAX_OBJECTS {
                note_epoch_upload(&handle, 0, 2, 2);
            }
            repl.handoff_gate("c", 1, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 1, false, None).await.unwrap(),
                EvictionRestoreArtifact::Snapshot
            );
            trim_idle(&repl).await;
            assert!(
                !client
                    .ltx_file_exists(level, TXID(min_txid), TXID(max_txid))
                    .await
                    .unwrap(),
                "the trim deletes the key the probe named"
            );
            let snapshots = ltx_level_files(&repl, "c", 1, 9).await;
            assert_eq!(snapshots.len(), 1, "the handoff snapshot remains");
            assert!(
                client
                    .ltx_file_exists(
                        snapshots[0].level,
                        snapshots[0].min_txid,
                        snapshots[0].max_txid
                    )
                    .await
                    .unwrap(),
                "the probe names the snapshot key too"
            );
            shutdown(repl).await;
        });
    }

    /// A bundle-only epoch evicts through one snapshot PUT with no LIST: the
    /// rows were acked by bundle proofs, so no per-cell objects exist for the
    /// revocable gate to find — and the gate must not demand them. The staged
    /// credit mirrors `bundle_loop` after a credited `put_bundle` (durable
    /// and tickets advance, per-cell coverage stays zero). Fail-before:
    /// without the `has_bundle_only_rows` skip the gate LISTs and refuses
    /// with "no replica objects".
    #[test]
    fn bundle_only_eviction_costs_one_snapshot_put_no_list() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                handle.durable_txid.store(1, Ordering::SeqCst);
                handle.synced_seq.store(1, Ordering::SeqCst);
            }
            let (puts_before, lists_before) = store.counts();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let (puts_gated, lists_gated) = store.counts();
            assert_eq!(
                (puts_gated - puts_before, lists_gated - lists_before),
                (0, 0),
                "the revocable gate proves a bundled cell with no LIST"
            );
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            let (puts, lists) = store.counts();
            assert_eq!(
                (puts - puts_before, lists - lists_before),
                (1, 0),
                "eviction must cost exactly the snapshot PUT"
            );
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 2,
                fresh: false,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// A bundle-only eviction whose snapshot PUT cannot land refuses instead
    /// of giving up the last copy: with every PUT failing the L0 fallback
    /// cannot materialize its chain either, so the barrier fails closed at
    /// the final durability pass. Fail-before: without the
    /// `has_bundle_only_rows` skip the gate refuses first with "no replica
    /// objects" instead of this barrier error.
    #[test]
    fn bundle_only_eviction_refuses_when_no_artifact_lands() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                handle.durable_txid.store(1, Ordering::SeqCst);
                handle.synced_seq.store(1, Ordering::SeqCst);
            }
            store.set_fail_puts(true);
            repl.handoff_gate("c", 1, true).await.unwrap();
            let error = repl
                .evict("c", 1, false, None)
                .await
                .expect_err("no snapshot and no L0 chain must refuse");
            assert!(
                error.to_string().contains("final durability failed"),
                "the evict-time barrier fails closed, not the gate: {error:#}"
            );
            shutdown(repl).await;
        });
    }

    /// A bundled cell the snapshot budget cannot carry still drains per-cell
    /// through the L0 fallback, which proves its upload with the journaled-key
    /// HEAD (`0061`; LIST only without a journal). Pins the
    /// fallback for bundle-credited rows: the snapshot is the cheap path,
    /// not the only one. Fail-before: without the `has_bundle_only_rows`
    /// skip the gate refuses before the fallback runs.
    #[test]
    fn bundle_only_eviction_falls_back_to_l0_chain() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                handle.durable_txid.store(1, Ordering::SeqCst);
                handle.synced_seq.store(1, Ordering::SeqCst);
            }
            repl.set_handoff_snapshot_budget_for_world(1);
            let (puts_before, lists_before) = store.counts();
            let heads_before = store.heads();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
            let (puts, lists) = store.counts();
            assert!(
                puts - puts_before > 0,
                "the L0 fallback drains the rows per-cell"
            );
            // `0061`: the fallback drain journaled its upload, so the barrier
            // proves visibility with one HEAD on that key instead of a LIST.
            assert_eq!(
                (lists - lists_before, store.heads() - heads_before),
                (0, 1),
                "the L0 fallback proves its upload with one HEAD and no LIST"
            );
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 2,
                fresh: false,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// A snapshot that stops short of a credited row is not authoritative: a
    /// row credited past the image routes through the L0 fallback and its
    /// visibility guard instead of releasing the snapshot. Fail-before: without the
    /// post-publish re-check the eviction certifies the stale snapshot.
    #[test]
    fn bundle_only_eviction_refuses_a_stale_snapshot() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                // A credit that landed past the image the handoff will
                // capture: the local database holds txid 1, the ack covers
                // through 5.
                handle.durable_txid.store(5, Ordering::SeqCst);
                handle.synced_seq.store(1, Ordering::SeqCst);
            }
            let (puts_before, lists_before) = store.counts();
            let heads_before = store.heads();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(
                artifact,
                EvictionRestoreArtifact::L0Chain,
                "a stale snapshot must not be the handoff artifact"
            );
            let (puts, lists) = store.counts();
            assert_eq!(
                (lists - lists_before, store.heads() - heads_before),
                (0, 1),
                "the L0 fallback proves its upload with one HEAD and no LIST"
            );
            assert!(
                puts - puts_before > 1,
                "the snapshot PUT plus the L0 fallback drain both land"
            );
            shutdown(repl).await;
        });
    }

    /// A mixed history evicts through one snapshot: row 1 is per-cell-covered
    /// (compaction-style credit, no residency upload flag) and row 2 is
    /// bundle-credited only, and the image from the complete local database
    /// covers both — so the guard needs no LIST and the next epoch restores
    /// every row. Fail-before: without the bundle-only skip the gate refuses,
    /// because this residency never PUT a per-cell object for either row.
    #[test]
    fn bundle_mixed_history_evicts_through_one_snapshot() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            {
                let sync_position = || {
                    let handle = repl
                        .cells
                        .lock()
                        .unwrap()
                        .get(&("c".to_string(), 1))
                        .cloned()
                        .unwrap();
                    let mut replica = handle.replica.lock().unwrap();
                    let db = managed_db_mut(&mut replica).expect("managed db");
                    db.sync().expect("sync advances the position");
                };
                // One sync per write: each capture mints its own txid, so the
                // history below is txid 1 (per-cell-covered) then txid 2
                // (bundle-credited), with nothing uploaded by this residency.
                sql_write(&db_path(&watch, "c", 1));
                sync_position();
                sql_write(&db_path(&watch, "c", 1));
                sync_position();
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                // Row 1 covered the way a compaction L1 covers rows: watermark
                // without a residency upload. Row 2 is bundle-credited only.
                credit_percell_upload(&handle, 1);
                handle.durable_txid.store(2, Ordering::SeqCst);
                handle.synced_seq.store(3, Ordering::SeqCst);
            }

            let (puts_before, lists_before) = store.counts();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let (puts_gated, lists_gated) = store.counts();
            assert_eq!(
                (puts_gated - puts_before, lists_gated - lists_before),
                (0, 0),
                "a mixed history proves through the coming snapshot, with no LIST"
            );
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            let (puts, lists) = store.counts();
            assert_eq!(
                (puts - puts_before, lists - lists_before),
                (1, 0),
                "eviction must cost exactly the snapshot PUT"
            );
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 2,
                fresh: false,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 2);
            shutdown(repl).await;
        });
    }

    async fn ltx_level_files(
        repl: &LtxRepl,
        cell: &str,
        epoch: u64,
        level: i32,
    ) -> Vec<cello_ltx::FileInfo> {
        repl.client_for(cell, epoch)
            .ltx_files(level, TXID(0))
            .await
            .unwrap()
    }

    async fn activate_epoch(repl: &LtxRepl, cell: &str, epoch: u64, fresh: bool) {
        repl.activate(ActivationOptions {
            cell,
            epoch,
            fresh,
            took_over: false,
            resume_local: false,
            prior: None,
        })
        .await
        .unwrap();
    }

    /// Await every background trim handed off so far. The spawn increments
    /// the counter before `evict` returns, and each task decrements it when
    /// done and wakes waiters only on the last one, so this is
    /// deterministic: no sleep, no polling loop.
    async fn trim_idle(repl: &LtxRepl) {
        loop {
            let notified = repl.trim_changed.notified();
            if repl.trim_inflight.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// A GET that parks and fires its notification before `wait_get_entered`
    /// is called must still satisfy it. Regression: `wait_get_entered` checked
    /// only the hold flag, so a GET that parked before the wait created its
    /// `Notified` left the waiter asleep forever (the CI amd64 hang).
    #[test]
    fn wait_get_entered_sees_a_get_parked_before_the_wait() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            store.hold_gets();
            let parked = store.watch_get_parked();
            let getting = {
                let store = store.clone();
                tokio::spawn(async move {
                    store
                        .get_opts(
                            &ObjPath::from("cells/c/ltx/e2/db.sqlite"),
                            GetOptions::default(),
                        )
                        .await
                })
            };
            parked.await.expect("the GET parks on the hold");
            tokio::time::timeout(Duration::from_secs(2), store.wait_get_entered())
                .await
                .expect("wait_get_entered must see a GET parked before it waited");
            store.release_gets();
            let _ = getting.await.expect("the GET completes");
        });
    }

    /// A clean reload's prune keeps only the core's resident cells and
    /// deletes every other live database. A restore the core retired when
    /// the preserve began still runs in the shell, and one that wrote its
    /// database after the prune listed the directories left a live file
    /// behind the clean-reload marker: the replacement then resumed that
    /// epoch as its exact base, a sparse one if the restore was paged
    /// (meln1k/cellDST 1bdbe50). The reload's prune now closes its
    /// activation gate first, so every restore in flight has finished and
    /// its file is deleted, and an activation that starts later is refused.
    #[test]
    fn a_clean_reload_prune_waits_out_the_restores_in_flight() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = Arc::new(LtxRepl::start_with_store_for_test(&watch, store.clone()));
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let keep = std::collections::BTreeSet::from([("c".to_string(), 1)]);

            // The retired restore hangs on its first GET, as one does on a
            // slow bucket, while the preserve that retired it runs the prune.
            store.hold_gets();
            let restoring = {
                let repl = repl.clone();
                tokio::spawn(async move {
                    repl.activate(ActivationOptions {
                        cell: "c",
                        epoch: 2,
                        fresh: false,
                        took_over: false,
                        resume_local: false,
                        prior: None,
                    })
                    .await
                })
            };
            store.wait_get_entered().await;
            let pruning = {
                let repl = repl.clone();
                let keep = keep.clone();
                tokio::spawn(async move { repl.prune_for_reload(&keep).await })
            };
            store.release_gets();
            pruning.await.unwrap().unwrap();
            restoring
                .await
                .unwrap()
                .expect("the restore in flight completes");

            let live: std::collections::BTreeSet<_> = repl
                .local_cells()
                .into_iter()
                .filter(|cell| cell.live)
                .map(|cell| (cell.id, cell.epoch))
                .collect();
            assert_eq!(
                live, keep,
                "a live database outside the resident set outlives the prune"
            );
            // A restore that starts after the prune is refused, so no later
            // write can recreate a file the prune already passed.
            assert!(
                repl.activate(ActivationOptions {
                    cell: "c",
                    epoch: 3,
                    fresh: false,
                    took_over: false,
                    resume_local: false,
                    prior: None,
                })
                .await
                .is_err(),
                "the closed gate refuses an activation"
            );
            shutdown(Arc::into_inner(repl).unwrap()).await;
        });
    }

    /// Three write+sync rounds, then eviction: the trim deletes exactly the
    /// three covered L0 objects from the journal alone (no LIST), keeps the
    /// snapshot, and the next epoch restores every row from the snapshot.
    #[test]
    fn evict_trims_covered_l0_and_restores() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..3 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            assert_puts(&store, 3);
            // 0078: pad the journal past HANDOFF_CHAIN_MAX_OBJECTS so this
            // fresh chain keeps its snapshot; the padded keys name txids past
            // it, so the trim filter drops them and the assertions below are
            // unchanged.
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                for _ in 0..14 {
                    note_epoch_upload(&handle, 0, 9, 9);
                }
            }
            let deletes_before = store.deletes();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            assert_eq!(
                store.deletes() - deletes_before,
                3,
                "the trim deletes exactly the three journaled L0 objects"
            );
            assert!(
                ltx_level_files(&repl, "c", 1, 0).await.is_empty(),
                "the covered L0 objects are gone"
            );
            let snapshots = ltx_level_files(&repl, "c", 1, 9).await;
            assert_eq!(snapshots.len(), 1, "the handoff snapshot remains");
            assert_eq!(
                (snapshots[0].min_txid, snapshots[0].max_txid),
                (TXID(1), TXID(3)),
                "the snapshot covers the whole closed database"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 3);
            shutdown(repl).await;
        });
    }

    /// The trim runs after the eviction returns: with every DELETE parked,
    /// `evict` still returns its snapshot artifact, the next epoch restores
    /// from the snapshot while the superseded L0 objects still exist, and
    /// the deletes land once released.
    #[test]
    fn evict_returns_before_the_trim_deletes_land() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..3 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            // 0078: pad the journal past HANDOFF_CHAIN_MAX_OBJECTS so this
            // fresh chain keeps its snapshot; the padded keys name txids past
            // it, so the trim filter drops them and the assertions below are
            // unchanged.
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                for _ in 0..14 {
                    note_epoch_upload(&handle, 0, 9, 9);
                }
            }
            store.hold_deletes();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 0).await.len(),
                3,
                "the parked deletes have not landed when evict returns"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 3);
            store.release_deletes();
            trim_idle(&repl).await;
            assert!(
                ltx_level_files(&repl, "c", 1, 0).await.is_empty(),
                "the deletes land after release"
            );
            shutdown(repl).await;
        });
    }

    /// The L0-chain fallback deletes nothing: without a snapshot no object
    /// is provably superseded, so the L0 objects stay for the restore.
    #[test]
    fn evict_l0_fallback_deletes_nothing() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            repl.set_handoff_snapshot_budget_for_world(1);
            let deletes_before = store.deletes();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
            assert_eq!(
                store.deletes() - deletes_before,
                0,
                "the fallback path deletes nothing"
            );
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 0).await.len(),
                1,
                "the fallback restore keeps its L0 chain"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// 0078: a fresh cell with a short journaled chain skips the handoff
    /// snapshot by policy (no budget forcing): the eviction PUTs no L9,
    /// returns the L0-chain artifact, deletes nothing, and the next epoch
    /// restores the rows. Fail-before: forcing the old behaviour (always
    /// snapshot) publishes one snapshot PUT and returns `Snapshot`.
    #[test]
    fn lazy_handoff_skips_snapshot_for_fresh_short_chain() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..2 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            assert_puts(&store, 2);
            let (puts_before, lists_before) = store.counts();
            let heads_before = store.heads();
            let deletes_before = store.deletes();
            repl.handoff_gate("c", 1, true).await.unwrap();
            // Mirror a production-old cell: make the time-based checkpoint due,
            // as it is for a cell that lives past the 60 s interval before its
            // eviction. Without the pos-check below, the fallback's ordinary
            // sync would fire that checkpoint and commit a content-free sealing
            // txid, uploading it as its own L0 (fail-before: forcing the sync
            // path adds one PUT here). The gate's capture is exempt and the
            // earlier syncs ran at the default interval, so only the fallback
            // can mint it.
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                let mut replica = handle.replica.lock().unwrap();
                replica
                    .as_mut()
                    .unwrap()
                    .db_mut()
                    .unwrap()
                    .checkpoint_interval = Duration::from_nanos(1);
            }
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
            let (puts, lists) = store.counts();
            assert_eq!(puts - puts_before, 0, "the policy skip PUTs no L9 snapshot");
            assert_eq!(
                (lists - lists_before, store.heads() - heads_before),
                (0, 1),
                "the journaled fallback proves the epoch with one HEAD and no LIST"
            );
            assert_eq!(
                store.deletes() - deletes_before,
                0,
                "no snapshot means no trim"
            );
            assert!(
                ltx_level_files(&repl, "c", 1, 9).await.is_empty(),
                "no snapshot object is published"
            );
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 0).await.len(),
                2,
                "the L0 chain stays for the restore"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 2);
            shutdown(repl).await;
        });
    }

    /// 0078: a WAL-only tail — a write after the last sync, with no waiter,
    /// as background or waitUntil work after the handoff gate lands — is
    /// invisible to `Db::pos` but not to the handoff. The skip path must sync
    /// it before handing off, or the successor restores without the row.
    /// Fail-before: with the blind pos-check the eviction skips the sync and
    /// the next epoch is missing the row.
    #[test]
    fn lazy_handoff_syncs_wal_only_tail_before_handoff() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            assert_puts(&store, 1);
            repl.handoff_gate("c", 1, true).await.unwrap();
            // A write with no waiter after the gate: nothing re-syncs it
            // before the eviction, so it sits in the WAL past the capture.
            sql_write(&db_path(&watch, "c", 1));
            let (puts_before, lists_before) = store.counts();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
            let (puts, lists) = store.counts();
            assert_eq!(
                (puts - puts_before, lists - lists_before),
                (1, 0),
                "the skip path uploads the WAL-only tail as one L0"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(
                row_count(&db_path(&watch, "c", 2)),
                2,
                "the successor restores the WAL-only row"
            );
            shutdown(repl).await;
        });
    }

    /// 0078: a `.evicted` reuse starts a new writer generation at TXID 1
    /// whose first L0 carries the full image, so the chain is still born in
    /// this epoch and journaled here: the second eviction skips the snapshot
    /// too, and the third epoch restores every row. Fail-before for the
    /// steering question: treating reuse as older history would publish a
    /// snapshot at the second eviction.
    #[test]
    fn lazy_handoff_evict_reuse_keeps_short_chain() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            repl.handoff_gate("c", 1, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 1, true, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain,
                "the fresh first epoch skips by policy"
            );
            trim_idle(&repl).await;
            assert!(
                repl.ltx_host
                    .metadata(&db_path(&watch, "c", 1).with_extension("evicted"))
                    .is_ok_and(|metadata| metadata.is_file),
                "the preserved image is the next epoch's reuse base"
            );
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 2,
                fresh: false,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            assert_eq!(
                row_count(&db_path(&watch, "c", 2)),
                1,
                "the reused image carries the first epoch's row"
            );
            sql_write(&db_path(&watch, "c", 2));
            assert!(matches!(
                repl.sync_wait("c", 2, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let (puts_before, _) = store.counts();
            repl.handoff_gate("c", 2, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 2, false, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain,
                "the reused epoch's chain is still born here"
            );
            trim_idle(&repl).await;
            assert_eq!(
                store.counts().0 - puts_before,
                0,
                "the reuse skip PUTs no L9 snapshot either"
            );
            activate_epoch(&repl, "c", 3, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 3)), 2);
            shutdown(repl).await;
        });
    }

    /// 0078: a cell activated by restoring from an earlier epoch carries
    /// older history, so its eviction still publishes the snapshot: exactly
    /// one PUT past the gate, the `Snapshot` artifact, and the next epoch
    /// restores every row.
    #[test]
    fn lazy_handoff_restored_cell_still_snapshots() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            repl.handoff_gate("c", 1, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 1, false, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain,
                "the fresh first epoch skips by policy"
            );
            trim_idle(&repl).await;
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(
                row_count(&db_path(&watch, "c", 2)),
                1,
                "the second epoch clones the first epoch's L0 chain"
            );
            sql_write(&db_path(&watch, "c", 2));
            assert!(matches!(
                repl.sync_wait("c", 2, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let (puts_before, lists_before) = store.counts();
            repl.handoff_gate("c", 2, true).await.unwrap();
            let artifact = repl.evict("c", 2, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            let (puts, lists) = store.counts();
            assert_eq!(
                (puts - puts_before, lists - lists_before),
                (1, 0),
                "the restored epoch still costs exactly the snapshot PUT"
            );
            assert_eq!(
                ltx_level_files(&repl, "c", 2, 9).await.len(),
                1,
                "the handoff snapshot remains"
            );
            activate_epoch(&repl, "c", 3, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 3)), 2);
            shutdown(repl).await;
        });
    }

    /// 0078: a journal over 16 entries keeps the snapshot even for a chain
    /// born in this epoch with full per-cell coverage.
    #[test]
    fn lazy_handoff_long_journal_still_snapshots() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let handle = repl
                .cells
                .lock()
                .unwrap()
                .get(&("c".to_string(), 1))
                .cloned()
                .unwrap();
            for _ in 0..cello_logic::handoff::HANDOFF_CHAIN_MAX_OBJECTS {
                note_epoch_upload(&handle, 0, 1, 1);
            }
            assert_eq!(
                handle.epoch_uploads.lock().unwrap().len(),
                cello_logic::handoff::HANDOFF_CHAIN_MAX_OBJECTS + 1,
                "one real upload plus sixteen padded entries"
            );
            let (puts_before, lists_before) = store.counts();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            let (puts, lists) = store.counts();
            assert_eq!(
                (puts - puts_before, lists - lists_before),
                (1, 0),
                "the long journal still costs exactly the snapshot PUT"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// 0078: a cell whose durable watermark runs ahead of its per-cell
    /// coverage (bundle-credited rows) still attempts the snapshot: the L9
    /// object lands even though the stale-image guard then falls back to the
    /// L0 chain, which proves the epoch. Fail-before for the coverage
    /// condition: a covered cell would PUT nothing.
    #[test]
    fn lazy_handoff_bundle_gap_still_snapshots() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            repl.stage_bundle_credit_for_test("c", 1, 2);
            let (puts_before, lists_before) = store.counts();
            let heads_before = store.heads();
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(
                artifact,
                EvictionRestoreArtifact::L0Chain,
                "the snapshot cannot cover the credited row, so the fallback proves the epoch"
            );
            let (puts, lists) = store.counts();
            assert_eq!(
                (puts - puts_before, lists - lists_before),
                (1, 0),
                "the gap still attempts the snapshot PUT"
            );
            assert_eq!(
                store.heads() - heads_before,
                1,
                "the fallback proves the epoch with one HEAD"
            );
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 9).await.len(),
                1,
                "the attempted snapshot object remains"
            );
            // The staged credit is synthetic: no bundle segments exist to fold,
            // so drop the tail the eviction retained for them. A production
            // bundle credit always names real segments the next activation
            // folds through its sink.
            repl.dirty_tails.lock().unwrap().remove("c");
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// A failed DELETE leaves garbage but never fails the eviction: the
    /// snapshot already proved durability, and the next epoch restores.
    #[test]
    fn evict_trim_failure_keeps_eviction() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            // 0078: pad the journal past HANDOFF_CHAIN_MAX_OBJECTS so this
            // fresh chain keeps its snapshot; the padded keys name txids past
            // it, so the trim filter drops them and the assertions below are
            // unchanged.
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                for _ in 0..cello_logic::handoff::HANDOFF_CHAIN_MAX_OBJECTS {
                    note_epoch_upload(&handle, 0, 2, 2);
                }
            }
            store.set_fail_deletes(true);
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 0).await.len(),
                1,
                "a failed DELETE leaves the L0 object as garbage"
            );
            store.set_fail_deletes(false);
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// The journal is bounded: overfilling it keeps the first 8192 entries,
    /// and the eviction still trims what was journaled.
    #[test]
    fn epoch_upload_journal_is_bounded() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let handle = repl
                .cells
                .lock()
                .unwrap()
                .get(&("c".to_string(), 1))
                .cloned()
                .unwrap();
            for _ in 0..EPOCH_UPLOAD_JOURNAL_MAX + 100 {
                note_epoch_upload(&handle, 0, 1, 1);
            }
            assert_eq!(
                handle.epoch_uploads.lock().unwrap().len(),
                EPOCH_UPLOAD_JOURNAL_MAX,
                "the journal stops growing at the cap"
            );
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            assert!(
                ltx_level_files(&repl, "c", 1, 0).await.is_empty(),
                "the trim still deletes what was journaled"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// Partial failure: the first delete succeeds, the rest fail, and the
    /// epoch still restores fully; the leftovers stay as garbage.
    #[test]
    fn evict_trim_partial_failure_still_restores() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..3 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            // 0078: pad the journal past HANDOFF_CHAIN_MAX_OBJECTS so this
            // fresh chain keeps its snapshot; the padded keys name txids past
            // it, so the trim filter drops them and the assertions below are
            // unchanged.
            {
                let handle = repl
                    .cells
                    .lock()
                    .unwrap()
                    .get(&("c".to_string(), 1))
                    .cloned()
                    .unwrap();
                for _ in 0..14 {
                    note_epoch_upload(&handle, 0, 9, 9);
                }
            }
            store.set_fail_after(1);
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 0).await.len(),
                2,
                "two failed deletes stay as garbage"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 3);
            shutdown(repl).await;
        });
    }

    /// An L1-shaped journal entry flows through the filter and the worker
    /// like an L0 one. True compaction output cannot be forced
    /// deterministically in CI (`start_with_compaction_for_test` is
    /// `cello_internal_tests`-gated, and threshold timing is not
    /// deterministic), so the test journals one L1 key directly; its
    /// delete is attempted and its absence ignored.
    #[test]
    fn evict_trims_journaled_l1_keys() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let handle = repl
                .cells
                .lock()
                .unwrap()
                .get(&("c".to_string(), 1))
                .cloned()
                .unwrap();
            note_epoch_upload(&handle, 1, 1, 1);
            // 0078: pad the journal past HANDOFF_CHAIN_MAX_OBJECTS so this
            // fresh chain keeps its snapshot; the padded keys name txids past
            // it, so the trim filter drops them and the assertions below are
            // unchanged.
            for _ in 0..15 {
                note_epoch_upload(&handle, 0, 2, 2);
            }
            repl.handoff_gate("c", 1, true).await.unwrap();
            let artifact = repl.evict("c", 1, false, None).await.unwrap();
            trim_idle(&repl).await;
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            assert_eq!(
                store.deletes(),
                2,
                "both the L0 and the L1 journal keys are deleted"
            );
            assert!(
                ltx_level_files(&repl, "c", 1, 0).await.is_empty(),
                "the covered L0 object is gone"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 1);
            shutdown(repl).await;
        });
    }

    /// A stale live-named dir planted by hand: the retaining dir and the
    /// database file that make `local_cells` report it live.
    fn plant_live_epoch(watch: &Path, cell: &str, epoch: u64) {
        let db = db_path(watch, cell, epoch);
        std::fs::create_dir_all(db.parent().unwrap()).unwrap();
        std::fs::write(&db, b"stale").unwrap();
    }

    /// Upstream #311: live-named epoch dirs a newer local epoch supersedes
    /// are removed by the startup sweep and by each activation; resident
    /// epochs are never touched.
    #[test]
    fn superseded_live_epochs_pruned_at_startup_and_activation() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(InMemory::new());
            let repl = LtxRepl::start_with_store_for_test(&watch, store);
            // Two live dirs for c (e2 supersedes e1), one for d.
            plant_live_epoch(&watch, "c", 1);
            plant_live_epoch(&watch, "c", 2);
            plant_live_epoch(&watch, "d", 1);
            assert_eq!(repl.prune_superseded_epochs_all(), 1);
            assert!(
                !db_path(&watch, "c", 1).exists(),
                "the superseded e1 dir is gone"
            );
            assert!(db_path(&watch, "c", 2).exists(), "the newest e2 stays");
            assert!(db_path(&watch, "d", 1).exists(), "a sole epoch stays");
            assert_eq!(
                repl.prune_superseded_epochs_all(),
                0,
                "the second sweep is a no-op"
            );
            // Activation prunes: a fresh e3 supersedes the planted e2 stub.
            activate_epoch(&repl, "c", 3, true).await;
            assert!(
                !db_path(&watch, "c", 2).exists(),
                "activation prunes the older live dir"
            );
            // Resident epochs are never touched: f/1 stays active while a
            // prune for the newer f/2 names it.
            activate_epoch(&repl, "f", 1, true).await;
            activate_epoch(&repl, "f", 2, true).await;
            assert_eq!(repl.prune_superseded_epochs("f", 2), 0);
            assert!(
                db_path(&watch, "f", 1).exists(),
                "the resident older epoch stays"
            );
            shutdown(repl).await;
        });
    }

    /// Upstream #290: an unclean restart deletes every live-named epoch its
    /// predecessor left — no activation reopens them — while preserved
    /// snapshots stay cached. The deleted cells still read back once, so
    /// the ownership confirmation after the first node lease finds the
    /// cells that were resident when the predecessor died.
    #[test]
    fn unclean_restart_prunes_live_keeps_snapshots() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(InMemory::new());
            let repl = LtxRepl::start_with_store_for_test(&watch, store);
            // Two live epochs of a plus a preserved snapshot of b.
            plant_live_epoch(&watch, "a", 1);
            plant_live_epoch(&watch, "a", 2);
            let snapshot = watch.join("b").join("ltx").join("e5");
            std::fs::create_dir_all(&snapshot).unwrap();
            std::fs::write(snapshot.join("db.evicted"), b"stale").unwrap();
            assert_eq!(repl.prune_unclean_restart().unwrap(), 2);
            assert!(!db_path(&watch, "a", 1).exists(), "the dead e1 dir is gone");
            assert!(!db_path(&watch, "a", 2).exists(), "the dead e2 dir is gone");
            assert!(
                snapshot.join("db.evicted").exists(),
                "the preserved snapshot stays"
            );
            assert_eq!(
                repl.local_cells(),
                vec![cello_logic::LocalCell {
                    id: "b".to_string(),
                    epoch: 5,
                    live: false,
                }],
                "the inventory lists only the snapshot"
            );
            let mut listed = repl.take_pruned_at_boot();
            listed.sort();
            assert_eq!(
                listed,
                vec![
                    cello_logic::LocalCell {
                        id: "a".to_string(),
                        epoch: 1,
                        live: true,
                    },
                    cello_logic::LocalCell {
                        id: "a".to_string(),
                        epoch: 2,
                        live: true,
                    },
                ],
                "confirmation still finds the resident-at-death cells"
            );
            assert!(
                repl.take_pruned_at_boot().is_empty(),
                "the boot list reads back at most once"
            );
            shutdown(repl).await;
        });
    }

    /// P1: an idle eviction keeps `db.evicted` beside its LTX metadata and
    /// in-memory `DormantMeta`. Reopening the same epoch with `resume_local`
    /// costs zero bucket requests, writes advance monotonically past the
    /// closed TXID, the second eviction skips the snapshot via the carried
    /// upload journal with 1 HEAD and 0 LISTs, and a fresh node restoring into
    /// epoch 2 observes every row committed before and after resume.
    #[test]
    fn same_epoch_dormant_resume_writes_evicts_and_restores_all_rows() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let artifact1 = repl.evict("c", 1, true, None).await.unwrap();
            assert_eq!(artifact1, EvictionRestoreArtifact::L0Chain);
            assert!(db_path(&watch, "c", 1).with_extension("evicted").exists());
            assert!(Db::meta_path_for_path(db_path(&watch, "c", 1)).is_dir());

            // Same-epoch dormant resume costs zero bucket calls.
            let before_resume = (store.counts(), store.heads(), store.deletes());
            let resumed = repl
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 1,
                    fresh: false,
                    took_over: false,
                    resume_local: true,
                    prior: None,
                })
                .await
                .unwrap();
            assert_eq!(
                (store.counts(), store.heads(), store.deletes()),
                before_resume,
                "dormant resume touches no bucket"
            );
            assert_eq!(row_count(&resumed.path), 1);

            // Second residency writes a new row and evicts cleanly without a
            // snapshot PUT or LIST.
            let puts_before_write = store.counts().0;
            sql_write(&resumed.path);
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            assert_eq!(
                store.counts().0,
                puts_before_write + 1,
                "incremental write uploads one L0"
            );

            let (puts_before, lists_before) = store.counts();
            let heads_before = store.heads();
            let artifact2 = repl.evict("c", 1, true, None).await.unwrap();
            assert_eq!(artifact2, EvictionRestoreArtifact::L0Chain);
            assert_eq!(
                (
                    store.counts().0 - puts_before,
                    store.counts().1 - lists_before,
                    store.heads() - heads_before,
                ),
                (0, 0, 1),
                "second idle eviction proves the new TXID with one HEAD and zero PUT/LIST"
            );

            // A brand-new node restoring epoch 2 from the bucket sees both rows.
            let _peer_temp = test_watch();
            let peer = LtxRepl::start_with_store_for_test(_peer_temp.path(), store.clone());
            let peer_act = peer
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 2,
                    fresh: false,
                    took_over: true,
                    resume_local: false,
                    prior: None,
                })
                .await
                .unwrap();
            assert_eq!(
                row_count(&peer_act.path),
                2,
                "remote restore after same-epoch resume must preserve every row"
            );
            shutdown(peer).await;
            shutdown(repl).await;
        });
    }

    /// P1: after an eviction that published a handoff snapshot and trimmed old
    /// L0s, a same-epoch dormant resume anchors its carried journal on the
    /// snapshot so the next write + eviction stays on the lazy L0-chain path
    /// and a peer restore observes every row.
    #[test]
    fn same_epoch_dormant_resume_after_snapshot_eviction_preserves_chain() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            // Exceed the lazy-handoff 16-object cap so eviction #1 publishes an
            // authoritative L9 snapshot and trims the 17 L0s.
            for _ in 0..17 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            let artifact1 = repl.evict("c", 1, true, None).await.unwrap();
            assert_eq!(artifact1, EvictionRestoreArtifact::Snapshot);
            trim_idle(&repl).await;

            let before_resume = (store.counts(), store.heads(), store.deletes());
            let resumed = repl
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 1,
                    fresh: false,
                    took_over: false,
                    resume_local: true,
                    prior: None,
                })
                .await
                .unwrap();
            assert_eq!(
                (store.counts(), store.heads(), store.deletes()),
                before_resume
            );
            assert_eq!(row_count(&resumed.path), 17);

            sql_write(&resumed.path);
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let (puts_before, lists_before) = store.counts();
            let heads_before = store.heads();
            let artifact2 = repl.evict("c", 1, true, None).await.unwrap();
            assert_eq!(
                artifact2,
                EvictionRestoreArtifact::L0Chain,
                "snapshot-anchored journal stays short and skips a second snapshot"
            );
            assert_eq!(
                (
                    store.counts().0 - puts_before,
                    store.counts().1 - lists_before,
                    store.heads() - heads_before,
                ),
                (0, 0, 1)
            );

            let _peer_temp = test_watch();
            let peer = LtxRepl::start_with_store_for_test(_peer_temp.path(), store.clone());
            let peer_act = peer
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 2,
                    fresh: false,
                    took_over: true,
                    resume_local: false,
                    prior: None,
                })
                .await
                .unwrap();
            assert_eq!(row_count(&peer_act.path), 18);
            shutdown(peer).await;
            shutdown(repl).await;
        });
    }

    /// P1: once `forget_dormant_resume` or preserved-cache pruning removes the
    /// certificate/image, a same-epoch `resume_local` activation fails closed
    /// so the core falls back to `ReadOwner` and restores cleanly at epoch+1.
    #[test]
    fn same_epoch_dormant_resume_fails_closed_when_forgotten_or_pruned() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            sql_write(&db_path(&watch, "c", 1));
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            repl.evict("c", 1, true, None).await.unwrap();

            // Simulate facet-root invalidation (or cache eviction).
            repl.forget_dormant_resume("c", 1);
            assert!(!Db::meta_path_for_path(db_path(&watch, "c", 1)).exists());
            let err = repl
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 1,
                    fresh: false,
                    took_over: false,
                    resume_local: true,
                    prior: None,
                })
                .await;
            assert!(
                err.is_err(),
                "missing certificate must refuse same-epoch resume"
            );

            // Core fallback claims epoch 2 and recovers the row cleanly.
            let recovered = repl
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 2,
                    fresh: false,
                    took_over: false,
                    resume_local: false,
                    prior: None,
                })
                .await
                .unwrap();
            assert_eq!(row_count(&recovered.path), 1);
            shutdown(repl).await;
        });
    }

    /// H1 + M4 regression: after a snapshot eviction trims L0s `1..=17`, a
    /// same-epoch dormant resume advances `compaction_base_txid` to `18` so
    /// L0->L1 compaction continues cleanly on subsequent writes, and
    /// `prune_local_cache(0)` removes the in-memory dormant certificate.
    #[test]
    fn snapshot_anchored_dormant_resume_continues_compaction_and_prunes_meta() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(CountingStore::new("cells/c/ltx/"));
            let repl = LtxRepl::start_with_store(
                &watch,
                store.clone(),
                Some(CompactionConfig {
                    min_txids: u64::MAX,
                    min_bytes: u64::MAX,
                    concurrency: 1,
                }),
                10,
            );
            repl.activate(ActivationOptions {
                cell: "c",
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            })
            .await
            .unwrap();
            for _ in 0..17 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            let artifact = repl.evict("c", 1, true, None).await.unwrap();
            assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
            trim_idle(&repl).await;

            // Resume same epoch, write 2 more rows, and compact L0 -> L1.
            let resumed = repl
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 1,
                    fresh: false,
                    took_over: false,
                    resume_local: true,
                    prior: None,
                })
                .await
                .unwrap();
            for _ in 0..2 {
                sql_write(&resumed.path);
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            let handle = repl
                .cells
                .lock()
                .unwrap()
                .get(&("c".to_string(), 1))
                .cloned()
                .unwrap();
            compact_cell(handle.clone(), 0, "test", false, None).await;
            let compacted = handle
                .compaction
                .as_ref()
                .unwrap()
                .compacted_txid
                .load(Ordering::SeqCst);
            assert!(
                compacted >= 19,
                "compaction after snapshot-anchored resume must fold past snapshot_max: got {compacted}"
            );

            // Evict again, then verify `prune_local_cache(0)` drops the
            // dormant_resume entry so memory stays bounded (M4).
            repl.evict("c", 1, true, None).await.unwrap();
            assert!(!repl.dormant_resume.lock().unwrap().is_empty());
            repl.prune_local_cache(0).unwrap();
            assert!(
                repl.dormant_resume.lock().unwrap().is_empty(),
                "pruning db.evicted must drop its dormant_resume entry"
            );

            // Peer restore observes all 19 rows from L9 + L1.
            let _peer_temp = test_watch();
            let peer = LtxRepl::start_with_store_for_test(_peer_temp.path(), store.clone());
            let peer_act = peer
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 2,
                    fresh: false,
                    took_over: true,
                    resume_local: false,
                    prior: None,
                })
                .await
                .unwrap();
            assert_eq!(row_count(&peer_act.path), 19);
            shutdown(peer).await;
            shutdown(repl).await;
        });
    }
}

/// Live-epoch L0 retention for the dev store (#301). Plain `#[cfg(test)]`:
/// deterministic, no sleeps or polling — folds run by direct `compact_cell`
/// calls, and the replicator is built with unreachable compaction thresholds
/// so no background fold can interleave. Each behaviour has a fail-before
/// shown by reverting the `compact_cell` hook.
#[cfg(test)]
#[allow(clippy::disallowed_methods)] // Test tempdirs live outside the injected filesystem.
mod live_l0_trim_tests {
    use super::*;
    use cello_ltx::object_store::path::Path as ObjPath;
    use cello_ltx::object_store::CopyOptions;
    use cello_ltx::object_store::GetOptions;
    use cello_ltx::object_store::GetResult;
    use cello_ltx::object_store::ListResult;
    use cello_ltx::object_store::MultipartUpload;
    use cello_ltx::object_store::ObjectMeta;
    use cello_ltx::object_store::PutMultipartOptions;
    use cello_ltx::object_store::PutOptions;
    use cello_ltx::object_store::PutPayload;
    use cello_ltx::object_store::PutResult;
    use cello_ltx::object_store::Result as StoreResult;
    use futures_util::StreamExt as _;
    type ListStream = std::pin::Pin<
        Box<dyn futures_util::Stream<Item = StoreResult<ObjectMeta>> + Send + 'static>,
    >;

    fn test_watch() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    fn db_path(watch: &Path, cell: &str, epoch: u64) -> PathBuf {
        watch
            .join(cell)
            .join("ltx")
            .join(format!("e{epoch}"))
            .join("db.sqlite")
    }

    /// Commit one row through a second connection, the way the isolate's own
    /// connection writes beside the replicator's. The writer holds no open
    /// transaction past the call, so the managed capture never blocks.
    fn sql_write(db: &Path) {
        let connection = rusqlite::Connection::open(db).unwrap();
        connection.busy_timeout(Duration::from_secs(5)).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS t(x TEXT); INSERT INTO t(x) VALUES('hello');",
            )
            .unwrap();
    }

    fn row_count(db: &Path) -> i64 {
        let connection = rusqlite::Connection::open(db).unwrap();
        connection
            .query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0))
            .unwrap()
    }

    async fn shutdown(repl: LtxRepl) {
        let owner = repl.take_task_owner();
        drop(repl);
        owner.join().await;
    }

    async fn activate_epoch(repl: &LtxRepl, cell: &str, epoch: u64, fresh: bool) {
        repl.activate(ActivationOptions {
            cell,
            epoch,
            fresh,
            took_over: false,
            resume_local: false,
            prior: None,
        })
        .await
        .unwrap();
    }

    async fn ltx_level_files(
        repl: &LtxRepl,
        cell: &str,
        epoch: u64,
        level: i32,
    ) -> Vec<cello_ltx::FileInfo> {
        repl.client_for(cell, epoch)
            .ltx_files(level, TXID(0))
            .await
            .unwrap()
    }

    fn cell_handle(repl: &LtxRepl, cell: &str, epoch: u64) -> CellHandle {
        repl.cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
            .unwrap()
    }

    /// Run folds until one reports no work. Each fold strictly advances the
    /// destination past the previous max, so the loop ends once the tail is
    /// covered; a failed fold also ends it, loudly, at the assertions below.
    async fn fold_idle(repl: &LtxRepl, cell: &str, epoch: u64) {
        loop {
            let handle = cell_handle(repl, cell, epoch);
            if compact_cell(handle, asyncrt::mono_ms(), "live_l0_trim_test", false, None).await
                != CompactionOutcome::Advanced
            {
                return;
            }
        }
    }

    /// A dev `LocalStore` that fails DELETEs on demand, so the trim tests can
    /// prove a failed trim never fails the fold and leaves its leftovers
    /// journaled for retry. Every other operation delegates untouched.
    #[derive(Debug)]
    struct FailDeletesStore {
        inner: crate::local_store::LocalStore,
        fail_deletes: AtomicBool,
    }

    impl std::fmt::Display for FailDeletesStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailDeletesStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailDeletesStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> StoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: PutMultipartOptions,
        ) -> StoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> StoreResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, StoreResult<ObjPath>>,
        ) -> futures_util::stream::BoxStream<'static, StoreResult<ObjPath>> {
            if self.fail_deletes.load(Ordering::SeqCst) {
                locations
                    .map(|location| {
                        let _ = location?;
                        Err(cello_ltx::object_store::Error::Generic {
                            store: "FailDeletesStore",
                            source: "injected delete failure".into(),
                        })
                    })
                    .boxed()
            } else {
                self.inner.delete_stream(locations)
            }
        }

        fn list(&self, prefix: Option<&ObjPath>) -> ListStream {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> StoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: CopyOptions,
        ) -> StoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A replicator over a real dev store with folds driven by the test and
    /// unreachable background thresholds, so only `fold_idle` folds.
    fn dev_repl(watch: &Path, store: Arc<dyn ObjectStore>) -> LtxRepl {
        let mut repl = LtxRepl::start_with_store(
            watch,
            store,
            Some(CompactionConfig {
                min_txids: u64::MAX,
                min_bytes: u64::MAX,
                concurrency: 1,
            }),
            0,
        );
        repl.set_live_l0_trim_for_test(true);
        repl
    }

    /// #301: folds delete the live epoch's compacted L0 objects from the dev
    /// store, so per-write object growth stops after compaction. 600 writes
    /// fold into three L1s with no live L0s left; the journal then holds
    /// exactly the three L1 entries, the eviction skips its snapshot on that
    /// short chain, and the next epoch restores every row from the trimmed
    /// chain and keeps accepting writes past it. Fail-before: without the
    /// `compact_cell` hook the checkpoints find 200/400/600 L0s, the journal
    /// holds 603 entries, and the eviction publishes a snapshot instead.
    #[test]
    fn live_l0_trim_bounds_dev_store_growth_and_restores() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let repl = dev_repl(
                &watch,
                Arc::new(crate::local_store::LocalStore::open(watch.join("fleet.sqlite")).unwrap()),
            );
            activate_epoch(&repl, "c", 1, true).await;
            const WRITES: i64 = 600;
            const FOLD_EVERY: i64 = 200;
            for i in 1..=WRITES {
                sql_write(&db_path(&watch, "c", 1));
                assert!(
                    matches!(
                        repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                        SyncWait::Durable
                    ),
                    "write {i} of {WRITES} lands durably"
                );
                if i % FOLD_EVERY == 0 {
                    fold_idle(&repl, "c", 1).await;
                    let folds = i / FOLD_EVERY;
                    let l0 = ltx_level_files(&repl, "c", 1, 0).await.len();
                    assert!(l0 <= 1, "fold {folds} leaves no live L0s, found {l0}");
                    assert_eq!(
                        ltx_level_files(&repl, "c", 1, 1).await.len(),
                        folds as usize,
                        "one L1 per fold"
                    );
                }
            }
            // Exactly the three L1 entries: every covered L0 drained from the
            // journal as its DELETE landed.
            assert_eq!(
                cell_handle(&repl, "c", 1)
                    .epoch_uploads
                    .lock()
                    .unwrap()
                    .len(),
                3,
                "covered L0s drain from the journal as they are deleted"
            );
            repl.handoff_gate("c", 1, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 1, false, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain,
                "the short journaled L1 chain skips the snapshot"
            );
            assert!(
                ltx_level_files(&repl, "c", 1, 9).await.is_empty(),
                "no snapshot is published"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), WRITES);
            // The trimmed chain keeps accepting writes past the folds.
            for _ in 0..3 {
                sql_write(&db_path(&watch, "c", 2));
                assert!(matches!(
                    repl.sync_wait("c", 2, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            assert_eq!(row_count(&db_path(&watch, "c", 2)), WRITES + 3);
            shutdown(repl).await;
        });
    }

    /// #301 crash order: a trim whose DELETEs all fail still reports the fold
    /// Advanced — the L1 is durable — and leaves every L0 journaled. New
    /// writes and one more fold then delete the leftovers with the new tail,
    /// so a crash between the fold commit and its trim recovers by retry;
    /// the epoch still hands off through its L0 chain with every row intact.
    /// Fail-before: draining despite failed DELETEs would leave the retry fold
    /// with nothing journaled and all 12 L0s stay; removing the hook fails the
    /// retry the same way.
    #[test]
    fn live_l0_trim_failure_stays_journaled_for_retry() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(FailDeletesStore {
                inner: crate::local_store::LocalStore::open(watch.join("fleet.sqlite")).unwrap(),
                fail_deletes: AtomicBool::new(false),
            });
            let repl = dev_repl(&watch, store.clone());
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..10 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            store.fail_deletes.store(true, Ordering::SeqCst);
            fold_idle(&repl, "c", 1).await;
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 1).await.len(),
                1,
                "the fold still lands its L1"
            );
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 0).await.len(),
                10,
                "failed DELETEs leave the L0s"
            );
            assert_eq!(
                cell_handle(&repl, "c", 1)
                    .epoch_uploads
                    .lock()
                    .unwrap()
                    .len(),
                11,
                "a failed trim drains nothing"
            );
            // New writes past the failed trim: the next fold deletes the old
            // leftovers with the new tail.
            store.fail_deletes.store(false, Ordering::SeqCst);
            for _ in 0..2 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            fold_idle(&repl, "c", 1).await;
            assert!(
                ltx_level_files(&repl, "c", 1, 0).await.is_empty(),
                "the retry deletes every covered L0"
            );
            assert_eq!(
                ltx_level_files(&repl, "c", 1, 1).await.len(),
                2,
                "one L1 per fold"
            );
            repl.handoff_gate("c", 1, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 1, false, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain,
                "the retried chain still skips the snapshot"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 12);
            shutdown(repl).await;
        });
    }

    /// The candidate filter keeps only level-0 uploads the fold covers,
    /// deduplicated: L1s, newer L0s, and unrelated ranges never trim.
    #[test]
    fn live_l0_trim_candidates_cover_only_superseded_l0() {
        let journal = vec![(0, 1, 1), (1, 1, 5), (0, 2, 5), (0, 6, 9), (0, 2, 5)];
        assert_eq!(
            LtxRepl::live_l0_trim_candidates(&journal, 5),
            vec![(1, 1), (2, 5)],
        );
        assert!(
            LtxRepl::live_l0_trim_candidates(&journal, 0).is_empty(),
            "nothing is covered before the first fold"
        );
    }

    /// The drain drops exactly the deleted keys: newer L0s and the covering
    /// L1 stay journaled, and an empty delete drains nothing.
    #[test]
    fn live_l0_trim_drain_keeps_undeleted_entries() {
        let mut journal = vec![(0, 1, 1), (1, 1, 5), (0, 2, 5), (0, 6, 9)];
        LtxRepl::live_l0_trim_drain(&mut journal, &[(1, 1), (2, 5)]);
        assert_eq!(journal, vec![(1, 1, 5), (0, 6, 9)]);
        LtxRepl::live_l0_trim_drain(&mut journal, &[]);
        assert_eq!(
            journal,
            vec![(1, 1, 5), (0, 6, 9)],
            "an empty delete drains nothing"
        );
    }

    /// Production enables the trim only for the dev backend; every other
    /// backend keeps its compacted L0s until the handoff snapshot supersedes
    /// them, and a new backend takes the closed default.
    #[test]
    fn live_l0_trim_only_on_the_dev_backend() {
        assert!(live_l0_trim_for_backend(
            &crate::bucket::StorageBackend::Local
        ));
        assert!(!live_l0_trim_for_backend(
            &crate::bucket::StorageBackend::S3
        ));
        assert!(!live_l0_trim_for_backend(
            &crate::bucket::StorageBackend::Gcs
        ));
        assert!(!live_l0_trim_for_backend(
            &crate::bucket::StorageBackend::Azure
        ));
    }

    /// #337: after a compaction fold deletes covered local L0 files, a
    /// `sync_cell` whose `replica.pos()` stayed at the activation seed (as in
    /// fleet and bundle modes) must start above `percell_coverage` instead of
    /// failing on the deleted L0s. The eviction's L0-chain fallback uploads
    /// only the uncovered tail, and epoch 2 restores every row with zero loss.
    #[test]
    fn sync_cell_after_compaction_retention_hands_off_uncovered_tail() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let repl = dev_repl(
                &watch,
                Arc::new(crate::local_store::LocalStore::open(watch.join("fleet.sqlite")).unwrap()),
            );
            activate_epoch(&repl, "c", 1, true).await;
            for i in 1..=10 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(
                    matches!(
                        repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                        SyncWait::Durable
                    ),
                    "write {i} lands durably"
                );
            }
            fold_idle(&repl, "c", 1).await;
            // Verify local L0 retention actually deleted the covered local
            // files below the newest TXID, so the test proves the real path.
            let local_l0_dir = cello_ltx::ltx_level_dir(
                &Db::meta_path_for_path(db_path(&watch, "c", 1)).to_string_lossy(),
                0,
            );
            let remaining_locals: Vec<_> = std::fs::read_dir(&local_l0_dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            assert_eq!(
                remaining_locals.len(),
                1,
                "retention must leave only the newest local L0, found {remaining_locals:?}"
            );

            // Simulate fleet/bundle mode where replica.pos() stayed at its
            // activation seed while folds advanced `compacted_txid`.
            {
                let handle = cell_handle(&repl, "c", 1);
                let mut guard = handle.replica.lock().unwrap();
                guard.as_mut().unwrap().seed_pos(Pos::new(TXID(0), 0));
                handle.percell_txid.store(0, Ordering::SeqCst);
            }

            // Write one uncovered tail row and force the L0-chain fallback by
            // lowering the handoff snapshot budget to 1 byte.
            sql_write(&db_path(&watch, "c", 1));
            repl.set_handoff_snapshot_budget_for_world(1);
            repl.handoff_gate("c", 1, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 1, false, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain,
                "over-budget eviction falls back to L0Chain"
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(
                row_count(&db_path(&watch, "c", 2)),
                11,
                "epoch 2 restores all 10 folded rows plus the 11th tail row"
            );
            shutdown(repl).await;
        });
    }

    /// #337 (empty tail): when every row was already folded into L1 and
    /// retention deleted the local L0s, a forced L0-chain handoff with no new
    /// writes still succeeds and epoch 2 restores every folded row.
    #[test]
    fn sync_cell_after_compaction_retention_hands_off_with_empty_tail() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let repl = dev_repl(
                &watch,
                Arc::new(crate::local_store::LocalStore::open(watch.join("fleet.sqlite")).unwrap()),
            );
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..10 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            fold_idle(&repl, "c", 1).await;
            {
                let handle = cell_handle(&repl, "c", 1);
                let mut guard = handle.replica.lock().unwrap();
                guard.as_mut().unwrap().seed_pos(Pos::new(TXID(0), 0));
                handle.percell_txid.store(0, Ordering::SeqCst);
            }
            repl.set_handoff_snapshot_budget_for_world(1);
            repl.handoff_gate("c", 1, true).await.unwrap();
            assert_eq!(
                repl.evict("c", 1, false, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain
            );
            activate_epoch(&repl, "c", 2, false).await;
            assert_eq!(row_count(&db_path(&watch, "c", 2)), 10);
            shutdown(repl).await;
        });
    }

    /// #337 fail-closed guard: skipping retention-deleted files must NEVER
    /// skip a missing local L0 file above `percell_coverage`. If an uncovered
    /// local L0 is missing, `sync_wait` fails and `evict` refuses to hand off
    /// so no acknowledged data can ever be silently dropped.
    #[test]
    fn sync_cell_fails_closed_when_uncovered_l0_is_missing() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let repl = dev_repl(
                &watch,
                Arc::new(crate::local_store::LocalStore::open(watch.join("fleet.sqlite")).unwrap()),
            );
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..5 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            fold_idle(&repl, "c", 1).await;
            // Capture two uncovered writes locally without uploading them to
            // the bucket, then remove the older uncovered local L0 (txid 6)
            // while keeping the newest (txid 7) so `db.pos()` stays at 7.
            let uncovered_txid = {
                let handle = cell_handle(&repl, "c", 1);
                sql_write(&db_path(&watch, "c", 1));
                let first_uncovered = {
                    let mut guard = handle.replica.lock().unwrap();
                    let db = guard.as_mut().unwrap().db_mut().unwrap();
                    db.sync().unwrap();
                    db.pos().unwrap().txid
                };
                sql_write(&db_path(&watch, "c", 1));
                {
                    let mut guard = handle.replica.lock().unwrap();
                    let db = guard.as_mut().unwrap().db_mut().unwrap();
                    db.sync().unwrap();
                }
                first_uncovered
            };
            let missing_path = cello_ltx::ltx_file_path(
                &Db::meta_path_for_path(db_path(&watch, "c", 1)).to_string_lossy(),
                0,
                uncovered_txid,
                uncovered_txid,
            );
            std::fs::remove_file(&missing_path).unwrap();

            assert!(
                matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(5)).await,
                    SyncWait::Failed
                ),
                "missing local L0 above percell_coverage must fail closed"
            );
            repl.set_handoff_snapshot_budget_for_world(1);
            assert!(
                repl.evict("c", 1, false, None).await.is_err(),
                "eviction must refuse when an uncovered local L0 is missing"
            );
            shutdown(repl).await;
        });
    }

    /// #337 (paged cell drain): a paged activation starts at a non-zero
    /// continuation marker (`pos = cut + 1`) and always hands off through the
    /// L0-chain fallback (`paged_vfs.is_some()` skips the snapshot). After a
    /// fold covers rows above the continuation marker and local L0 retention
    /// deletes them, a fleet-mode drain with `replica.pos()` still at the
    /// activation marker must upload only the uncovered tail above
    /// `percell_coverage` and restore every row cleanly in the next epoch.
    #[test]
    fn paged_cell_after_compaction_retention_hands_off_uncovered_tail() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store: Arc<dyn ObjectStore> =
                Arc::new(crate::local_store::LocalStore::open(watch.join("fleet.sqlite")).unwrap());
            let mut config = LtxConfig::from_env();
            config.paged_restore = true;
            config.paged_min_bytes = 1;
            let mut repl = LtxRepl::start_with_store_and_optional_vfs(
                &watch,
                store,
                Some(CompactionConfig {
                    min_txids: u64::MAX,
                    min_bytes: u64::MAX,
                    concurrency: 1,
                }),
                0,
                None,
                config,
            );
            repl.set_live_l0_trim_for_test(true);
            repl.paged_fleet.store(true, Ordering::Relaxed);
            activate_epoch(&repl, "c", 1, true).await;
            for _ in 0..5 {
                sql_write(&db_path(&watch, "c", 1));
                assert!(matches!(
                    repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            repl.handoff_gate("c", 1, true).await.unwrap();
            repl.evict("c", 1, false, None).await.unwrap();

            // Epoch 2: activate paged (continues at non-zero marker TXID).
            let activated = repl
                .activate(ActivationOptions {
                    cell: "c",
                    epoch: 2,
                    fresh: false,
                    took_over: true,
                    resume_local: false,
                    prior: None,
                })
                .await
                .unwrap();
            let vfs_name = activated
                .vfs
                .expect("epoch 2 must activate through the paged VFS");
            let activation_marker = {
                let handle = cell_handle(&repl, "c", 2);
                let guard = handle.replica.lock().unwrap();
                guard.as_ref().unwrap().pos().txid
            };
            assert!(
                activation_marker.0 > 1,
                "paged continuation must start past epoch 1's cut, got {}",
                activation_marker.0
            );

            // Write 5 more rows through the paged VFS and fold them into L1.
            let write_paged = |db: &Path, vfs: &str| {
                let conn = rusqlite::Connection::open_with_flags_and_vfs(
                    db,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                        | rusqlite::OpenFlags::SQLITE_OPEN_CREATE,
                    vfs,
                )
                .unwrap();
                conn.busy_timeout(Duration::from_secs(5)).unwrap();
                conn.execute_batch("INSERT INTO t(x) VALUES('paged');")
                    .unwrap();
            };
            for _ in 0..5 {
                write_paged(&db_path(&watch, "c", 2), &vfs_name);
                assert!(matches!(
                    repl.sync_wait("c", 2, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
            }
            fold_idle(&repl, "c", 2).await;

            // Simulate fleet mode: replica.pos() stayed at the activation
            // continuation marker while compaction folded past it and deleted
            // the covered local L0s.
            {
                let handle = cell_handle(&repl, "c", 2);
                let mut guard = handle.replica.lock().unwrap();
                guard
                    .as_mut()
                    .unwrap()
                    .seed_pos(Pos::new(activation_marker, 0));
                handle
                    .percell_txid
                    .store(activation_marker.0, Ordering::SeqCst);
            }

            // Write one uncovered tail row and drain/evict (paged cells always
            // prove durability via L0Chain).
            write_paged(&db_path(&watch, "c", 2), &vfs_name);
            repl.handoff_gate("c", 2, false).await.unwrap();
            assert_eq!(
                repl.evict("c", 2, false, None).await.unwrap(),
                EvictionRestoreArtifact::L0Chain
            );

            // Epoch 3: restore non-paged and verify all 11 rows survived.
            repl.activate_with(
                ActivationOptions {
                    cell: "c",
                    epoch: 3,
                    fresh: false,
                    took_over: true,
                    resume_local: false,
                    prior: None,
                },
                false,
            )
            .await
            .unwrap();
            assert_eq!(
                row_count(&db_path(&watch, "c", 3)),
                11,
                "epoch 3 must restore all 5 epoch-1 rows + 5 folded rows + 1 tail row"
            );
            shutdown(repl).await;
        });
    }
}

/// Single-node write fan-out repro (issue #298, upstream denoland/celld#286).
///
/// On a lone node the bucket path proves each cell's writes with that cell's
/// own capture+upload rounds (`sync_cell` behind one `syncing` flag per
/// cell): coalescing never crosses cells, and every round pays a full
/// capture plus one PUT per cell. Spreading a fixed load over more cells
/// therefore shrinks each cell's batch toward one write per round while the
/// total round count grows, so PUTs per write climb toward one and every
/// write's ack latency floors at one full round.
///
/// What this module pins, deterministically and in seconds:
/// - `quiesced_cells_cost_one_put_each`: N quiesced cells cost exactly N
///   PUTs for N writes — the direct per-cell path (`sync_wait` drives each
///   cell's own round, bypassing the background scan's bundle gate).
/// - `fanout_shape_puts_per_write_grows_with_cells`: the scaled-down load
///   shape — same total writes over 1 vs 8 cells with a programmed 5 ms
///   PUT latency (the repro report's p50), with a lower bound of one PUT
///   per cell — the tripwire a future cross-cell coordinator would break.
///   It asserts only
///   timing-independent bounds (every write acked on the bucket proof,
///   PUTs within [cells, writes]) and REPORTS wall time, PUTs/write, mean
///   ack latency, and max concurrent PUTs via `eprintln` for the handoff.
///   No wall-clock ordering is asserted: absolute times belong to the
///   machine, not the test.
/// - `failed_upload_credits_nothing_and_resolves_nothing`,
///   `failed_round_retries_to_one_credit`, `cancelled_waiter_disturbs_nothing`:
///   the partial-failure and cancellation contracts of the same path — a
///   refused PUT wakes waiters but credits no ticket and resolves nobody,
///   the retry uploads again for exactly one credit, and dropping a waiter
///   disturbs neither its round's peer nor later writes.
#[cfg(test)]
#[allow(clippy::disallowed_methods)] // Test tempdirs/SQLite files live outside the injected filesystem, as in evict_trim_tests.
mod fanout_repro_tests {
    use super::*;
    use cello_ltx::object_store::memory::InMemory;
    use cello_ltx::object_store::path::Path as ObjPath;
    use cello_ltx::object_store::CopyOptions;
    use cello_ltx::object_store::GetOptions;
    use cello_ltx::object_store::GetResult;
    use cello_ltx::object_store::ListResult;
    use cello_ltx::object_store::MultipartUpload;
    use cello_ltx::object_store::ObjectMeta;
    use cello_ltx::object_store::PutMultipartOptions;
    use cello_ltx::object_store::PutOptions;
    use cello_ltx::object_store::PutPayload;
    use cello_ltx::object_store::PutResult;
    use cello_ltx::object_store::Result as StoreResult;
    use futures_util::FutureExt as _;
    use std::sync::atomic::AtomicUsize;
    // `futures::stream::BoxStream`, spelled out as in evict_trim_tests: the
    // cello crate carries futures-util only, and this names the same object
    // type.
    type ListStream = std::pin::Pin<
        Box<dyn futures_util::Stream<Item = StoreResult<ObjectMeta>> + Send + 'static>,
    >;

    /// In-memory store with programmed PUT latency, PUT outcome counters,
    /// an injected PUT failure switch, and per-PUT spans, so the fan-out
    /// bench can separate "more rounds" (PUTs/write vs cell count) from
    /// "slower rounds" (ack latency, PUT overlap) with no production
    /// instrumentation on the hot path.
    #[derive(Debug)]
    struct ProbeStore {
        inner: InMemory,
        put_latency: Duration,
        puts: AtomicUsize,
        puts_ok: AtomicUsize,
        puts_err: AtomicUsize,
        fail_puts: AtomicBool,
        spans_us: Mutex<Vec<(u64, u64)>>,
        /// While set, PUTs park before uploading until `release_puts`.
        hold_puts: AtomicBool,
        puts_parked: AtomicUsize,
        put_gate: Notify,
        puts_released: Notify,
    }

    impl ProbeStore {
        fn new(put_latency: Duration) -> Self {
            Self {
                inner: InMemory::new(),
                put_latency,
                puts: AtomicUsize::new(0),
                puts_ok: AtomicUsize::new(0),
                puts_err: AtomicUsize::new(0),
                fail_puts: AtomicBool::new(false),
                spans_us: Mutex::new(Vec::new()),
                hold_puts: AtomicBool::new(false),
                puts_parked: AtomicUsize::new(0),
                put_gate: Notify::new(),
                puts_released: Notify::new(),
            }
        }

        fn puts(&self) -> usize {
            self.puts.load(Ordering::SeqCst)
        }

        fn puts_ok(&self) -> usize {
            self.puts_ok.load(Ordering::SeqCst)
        }

        fn puts_err(&self) -> usize {
            self.puts_err.load(Ordering::SeqCst)
        }

        /// Forget recorded PUT spans (not the counters): activation uploads
        /// precede the measured phase, and only the phase's overlap is asserted.
        fn clear_spans(&self) {
            self.spans_us.lock().unwrap().clear();
        }

        fn set_fail_puts(&self, fail: bool) {
            self.fail_puts.store(fail, Ordering::SeqCst);
        }

        /// Park every later PUT inside the store until `release_puts`.
        fn hold_puts(&self) {
            self.hold_puts.store(true, Ordering::SeqCst);
        }

        fn release_puts(&self) {
            self.hold_puts.store(false, Ordering::SeqCst);
            self.puts_released.notify_waiters();
        }

        /// Resolves once `count` PUTs are parked on the hold together.
        async fn wait_puts_parked(&self, count: usize) {
            loop {
                let changed = self.put_gate.notified();
                if self.puts_parked.load(Ordering::SeqCst) >= count {
                    return;
                }
                changed.await;
            }
        }

        async fn note_put(
            &self,
            started_us: u64,
            outcome: StoreResult<PutResult>,
        ) -> StoreResult<PutResult> {
            self.spans_us
                .lock()
                .unwrap()
                .push((started_us, asyncrt::mono_us()));
            self.puts.fetch_add(1, Ordering::SeqCst);
            if outcome.is_ok() {
                self.puts_ok.fetch_add(1, Ordering::SeqCst);
            } else {
                self.puts_err.fetch_add(1, Ordering::SeqCst);
            }
            outcome
        }

        /// The deepest PUT overlap observed: 1 means every round's upload
        /// ran alone, higher means rounds overlapped in flight.
        fn max_concurrent_puts(&self) -> usize {
            let spans = self.spans_us.lock().unwrap();
            let mut events: Vec<(u64, i32)> = Vec::with_capacity(spans.len() * 2);
            for (start, end) in spans.iter() {
                events.push((*start, 1));
                events.push((*end, -1));
            }
            events.sort_unstable();
            let (mut depth, mut max) = (0i32, 0i32);
            for (_, delta) in events {
                depth += delta;
                max = max.max(depth);
            }
            max.max(0) as usize
        }
    }

    impl std::fmt::Display for ProbeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ProbeStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ProbeStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> StoreResult<PutResult> {
            let started_us = asyncrt::mono_us();
            if self.hold_puts.load(Ordering::SeqCst) {
                loop {
                    let released = self.puts_released.notified();
                    if !self.hold_puts.load(Ordering::SeqCst) {
                        break;
                    }
                    self.puts_parked.fetch_add(1, Ordering::SeqCst);
                    self.put_gate.notify_waiters();
                    released.await;
                    self.puts_parked.fetch_sub(1, Ordering::SeqCst);
                }
            }
            if !self.put_latency.is_zero() {
                asyncrt::sleep(self.put_latency).await;
            }
            let outcome = if self.fail_puts.load(Ordering::SeqCst) {
                Err(cello_ltx::object_store::Error::Generic {
                    store: "ProbeStore",
                    source: "injected put failure".into(),
                })
            } else {
                self.inner.put_opts(location, payload, opts).await
            };
            self.note_put(started_us, outcome).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: PutMultipartOptions,
        ) -> StoreResult<Box<dyn MultipartUpload>> {
            if !self.put_latency.is_zero() {
                asyncrt::sleep(self.put_latency).await;
            }
            if self.fail_puts.load(Ordering::SeqCst) {
                return Err(cello_ltx::object_store::Error::Generic {
                    store: "ProbeStore",
                    source: "injected put failure".into(),
                });
            }
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> StoreResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, StoreResult<ObjPath>>,
        ) -> futures_util::stream::BoxStream<'static, StoreResult<ObjPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&ObjPath>) -> ListStream {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> StoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: CopyOptions,
        ) -> StoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn test_watch() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    fn db_path(watch: &Path, cell: &str, epoch: u64) -> PathBuf {
        watch
            .join(cell)
            .join("ltx")
            .join(format!("e{epoch}"))
            .join("db.sqlite")
    }

    fn sql_write(db: &Path) {
        let connection = rusqlite::Connection::open(db).unwrap();
        connection.busy_timeout(Duration::from_secs(5)).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS t(x TEXT); INSERT INTO t(x) VALUES('hello');",
            )
            .unwrap();
    }

    async fn shutdown(repl: LtxRepl) {
        let owner = repl.take_task_owner();
        drop(repl);
        owner.join().await;
    }

    async fn activate_epoch(repl: &LtxRepl, cell: &str, epoch: u64) {
        repl.activate(ActivationOptions {
            cell,
            epoch,
            fresh: true,
            took_over: false,
            resume_local: false,
            prior: None,
        })
        .await
        .unwrap();
    }

    fn synced_seq(repl: &LtxRepl, cell: &str, epoch: u64) -> u64 {
        repl.cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
            .expect("cell resident")
            .synced_seq
            .load(Ordering::SeqCst)
    }

    /// The structural fact behind the fan-out shape: one quiesced write per
    /// cell costs exactly one PUT per cell. No round ever covers two cells,
    /// so spreading N writes over N cells needs N PUTs where one cell
    /// would need one. Deterministic: a bare write takes no durability
    /// ticket before `sync_wait`, so the background loop's filter never
    /// sees it and the direct sync credits it alone — the total cannot
    /// drift no matter how the tick lands.
    #[test]
    fn quiesced_cells_cost_one_put_each() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(ProbeStore::new(Duration::ZERO));
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            const CELLS: usize = 4;
            for i in 0..CELLS {
                let cell = format!("c{i}");
                activate_epoch(&repl, &cell, 1).await;
                // Activation's own uploads (marker, seed) fall outside
                // this window: only the write's round may PUT from here.
                let before = store.puts();
                let db = db_path(&watch, &cell, 1);
                asyncrt::blocking(move || sql_write(&db)).await.unwrap();
                assert!(matches!(
                    repl.sync_wait(&cell, 1, Duration::from_secs(10)).await,
                    SyncWait::Durable
                ));
                assert_eq!(
                    store.puts() - before,
                    1,
                    "one quiesced write costs one L0 PUT: coalescing never crosses cells"
                );
            }
            assert_eq!(store.puts_err(), 0, "no failure injected");
            for i in 0..CELLS {
                let cell = format!("c{i}");
                let (_, source) = repl.await_durable(&cell, 1, 0).await.unwrap();
                assert_eq!(
                    source,
                    cello_logic::ProofSource::Bucket,
                    "the lone-node ack rides the per-cell bucket upload"
                );
            }
            shutdown(repl).await;
        });
    }

    /// Scaled-down fan-out shape: the same total writes over 1 vs 8 cells,
    /// with 5 ms of programmed PUT latency (the repro report's Seaweed
    /// p50) standing in for the bucket round trip. Only
    /// timing-independent bounds are asserted — every write lands its
    /// bucket proof, and PUTs stay within [cells, writes] because every
    /// PUT covers a new txid and retries happen only on failure. The
    /// shape itself (PUTs/write climbing toward one as cells grow, ack
    /// latency flooring at one full round) is REPORTED for the handoff,
    /// not asserted: absolute times belong to the machine.
    #[test]
    fn fanout_shape_puts_per_write_grows_with_cells() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            for (cells, writers, writes_each) in
                [(1usize, 8usize, 8usize), (8usize, 8usize, 8usize)]
            {
                let _temp = test_watch();
                let watch = _temp.path().to_path_buf();
                let store = Arc::new(ProbeStore::new(Duration::from_millis(5)));
                let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
                for i in 0..cells {
                    activate_epoch(&repl, &format!("c{i}"), 1).await;
                }
                // Baseline past activation: its uploads (marker, seed) are
                // not the writes' rounds.
                let puts_at_start = store.puts();
                let latencies: Mutex<Vec<u64>> = Mutex::new(Vec::new());
                let phase = async {
                    let (repl, watch, latencies) = (&repl, &watch, &latencies);
                    let mut writer_futs = Vec::new();
                    for w in 0..writers {
                        let cell = format!("c{}", w % cells);
                        writer_futs.push(async move {
                            for _ in 0..writes_each {
                                let db = db_path(watch, &cell, 1);
                                asyncrt::blocking(move || sql_write(&db)).await.unwrap();
                                let begin_us = asyncrt::mono_us();
                                let (_, source) = repl
                                    .await_durable(&cell, 1, 0)
                                    .await
                                    .expect("the background loop proves every ticket");
                                assert_eq!(source, cello_logic::ProofSource::Bucket);
                                latencies
                                    .lock()
                                    .unwrap()
                                    .push(asyncrt::mono_us().saturating_sub(begin_us));
                            }
                        });
                    }
                    futures_util::future::join_all(writer_futs).await;
                };
                let begin_us = asyncrt::mono_us();
                if asyncrt::timeout(Duration::from_secs(30), phase)
                    .await
                    .is_err()
                {
                    panic!("fan-out phase with {cells} cells stalled past 30 s");
                }
                let wall_us = asyncrt::mono_us().saturating_sub(begin_us);
                // Every `await_durable` returned, so the background loop
                // already credited every ticket; no further quiesce can move
                // the counters.
                let total = writers * writes_each;
                let puts = store.puts() - puts_at_start;

                let mean_lat_us = {
                    let lat = latencies.lock().unwrap();
                    assert_eq!(lat.len(), total, "every write recorded its ack latency");
                    lat.iter().sum::<u64>() / lat.len() as u64
                };
                crate::diagnostic!(
                    "fanout cells={cells} writers={writers} writes={total} puts={puts} \
                     puts_per_write={:.2} wall_ms={} mean_ack_ms={:.1} max_concurrent_puts={}",
                    puts as f64 / total as f64,
                    wall_us / 1_000,
                    mean_lat_us as f64 / 1_000.0,
                    store.max_concurrent_puts(),
                );
                assert_eq!(store.puts_err(), 0, "no failure injected");
                assert!(
                    puts >= cells,
                    "every dirty cell uploads at least once, but never for another cell"
                );
                assert!(
                    puts <= total,
                    "every PUT covers a new txid; only a failed PUT re-uploads"
                );
                shutdown(repl).await;
            }
        });
    }

    /// A refused PUT wakes its waiters but credits no ticket and resolves
    /// nobody: the failure owns nothing, so the write stays provable by
    /// the next round. Deterministic: while the switch refuses, no success
    /// path exists, so "still pending" cannot flake.
    #[test]
    fn failed_upload_credits_nothing_and_resolves_nothing() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(ProbeStore::new(Duration::ZERO));
            store.set_fail_puts(true);
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1).await;
            let db = db_path(&watch, "c", 1);
            asyncrt::blocking(move || sql_write(&db)).await.unwrap();
            let mut waiter = Box::pin(repl.await_durable("c", 1, 0));
            // The ticket is taken on first poll; the background loop's
            // attempt fails against the injected refusal.
            assert!(
                waiter.as_mut().now_or_never().is_none(),
                "the waiter parks on its ticket"
            );
            let attempted = async {
                while store.puts_err() == 0 {
                    asyncrt::sleep(Duration::from_millis(5)).await;
                }
            };
            if asyncrt::timeout(Duration::from_secs(10), attempted)
                .await
                .is_err()
            {
                panic!("the background sync never attempted the upload");
            }
            assert!(
                waiter.as_mut().now_or_never().is_none(),
                "a failed upload resolves no waiter"
            );
            assert_eq!(
                synced_seq(&repl, "c", 1),
                0,
                "a failed round credits no ticket"
            );
            assert_eq!(store.puts_ok(), 0, "nothing succeeded while refused");
            drop(waiter);
            shutdown(repl).await;
        });
    }

    /// The round after the refusal lifts proves the same ticket with
    /// exactly one credit: the failed round staged nothing durable (the
    /// replica watermark advances only after a PUT ack), so the retry
    /// re-uploads the same txids without double-counting. The direct
    /// `sync_wait` below and the background worker may race — both upload
    /// the same idempotent bytes and both credit the same ticket — so the
    /// test asserts only race-independent facts.
    #[test]
    fn failed_round_retries_to_one_credit() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(ProbeStore::new(Duration::ZERO));
            store.set_fail_puts(true);
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1).await;
            let db = db_path(&watch, "c", 1);
            asyncrt::blocking(move || sql_write(&db)).await.unwrap();
            let mut waiter = Box::pin(repl.await_durable("c", 1, 0));
            assert!(waiter.as_mut().now_or_never().is_none());
            let attempted = async {
                while store.puts_err() == 0 {
                    asyncrt::sleep(Duration::from_millis(5)).await;
                }
            };
            if asyncrt::timeout(Duration::from_secs(10), attempted)
                .await
                .is_err()
            {
                panic!("the background sync never attempted the upload");
            }
            store.set_fail_puts(false);
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let (_, source) = waiter.await.unwrap();
            assert_eq!(source, cello_logic::ProofSource::Bucket);
            assert!(store.puts_ok() >= 1, "the retry uploads the same txids");
            assert_eq!(
                synced_seq(&repl, "c", 1),
                1,
                "one ticket takes exactly one credit, however many PUTs it needed"
            );
            shutdown(repl).await;
        });
    }

    /// Dropping a durability waiter disturbs neither its round's peer nor
    /// later writes: the waiter holds no lock and no ticket lease, so
    /// cancellation is a local decision. Fully synchronous — no timing.
    #[test]
    fn cancelled_waiter_disturbs_nothing() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let _temp = test_watch();
            let watch = _temp.path().to_path_buf();
            let store = Arc::new(ProbeStore::new(Duration::ZERO));
            // Refuse uploads while the waiters park: with zero-latency
            // success a background worker could credit the ticket before the
            // first poll, so "still pending" would depend on scheduling.
            // Under refusal no success path exists, so it cannot flake.
            store.set_fail_puts(true);
            let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
            activate_epoch(&repl, "c", 1).await;
            for _ in 0..2 {
                let db = db_path(&watch, "c", 1);
                asyncrt::blocking(move || sql_write(&db)).await.unwrap();
            }
            let mut waiter_a = Box::pin(repl.await_durable("c", 1, 0));
            assert!(waiter_a.as_mut().now_or_never().is_none());
            let mut waiter_b = Box::pin(repl.await_durable("c", 1, 0));
            assert!(waiter_b.as_mut().now_or_never().is_none());
            drop(waiter_a);
            store.set_fail_puts(false);
            assert!(matches!(
                repl.sync_wait("c", 1, Duration::from_secs(10)).await,
                SyncWait::Durable
            ));
            let (_, source) = waiter_b.await.unwrap();
            assert_eq!(source, cello_logic::ProofSource::Bucket);
            // The cell keeps proving later writes after a peer's
            // cancellation.
            let db = db_path(&watch, "c", 1);
            asyncrt::blocking(move || sql_write(&db)).await.unwrap();
            let (_, source) = repl.await_durable("c", 1, 0).await.unwrap();
            assert_eq!(source, cello_logic::ProofSource::Bucket);
            assert_eq!(synced_seq(&repl, "c", 1), 3, "every ticket credited once");
            shutdown(repl).await;
        });
    }

    /// Pins the #298 non-collapse: spreading writes over more cells must
    /// not serialize their durability rounds. Eight cells with one pending
    /// write each must park all eight PUTs concurrently on a store gate (a
    /// serialized loop can park only one and trips the bounded wait), and
    /// the same 64 writes finish no slower spread over 8 cells than on one.
    /// A loop that ran one cell's round at a time would show overlap 1 and
    /// a C=8 wall ~8x the C=1 wall (one programmed PUT per round per cell);
    /// the 3x bound leaves a wide margin the other way, and each leg runs
    /// twice with the faster rep kept so a one-sided stall cannot flake it.
    /// Regression test for ryuzcorp/cello#298 (upstream
    /// denoland/celld#286): the end-to-end bench (K=32 writers against one
    /// node, DELAY_MS 10 and 100) shows req/s flat-to-rising from C=1 to
    /// C=32, so this pins the structure, not one machine's numbers.
    #[test]
    fn fanout_cell_spread_does_not_serialize_rounds() {
        let runtime = asyncrt::shared_test_runtime();
        runtime.block_on(async {
            // Overlap leg: 8 cells, one write each. Every PUT parks on the
            // store gate, so all eight dirty cells must reach their upload
            // together before any is released. A loop that ran one cell's
            // round at a time can park only one PUT and trips the bounded
            // wait below; no wall-clock overlap window is assumed.
            {
                let _temp = test_watch();
                let watch = _temp.path().to_path_buf();
                let store = Arc::new(ProbeStore::new(Duration::from_millis(50)));
                let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
                for i in 0..8 {
                    activate_epoch(&repl, &format!("c{i}"), 1).await;
                }
                // Activation uploads are not the phase's rounds.
                store.clear_spans();
                let puts_at_start = store.puts();
                store.hold_puts();
                let phase = async {
                    let repl = &repl;
                    let mut waits = Vec::new();
                    for i in 0..8 {
                        let cell = format!("c{i}");
                        let db = db_path(&watch, &cell, 1);
                        asyncrt::blocking(move || sql_write(&db)).await.unwrap();
                        let cell_owned = cell.clone();
                        waits.push(async move { repl.await_durable(&cell_owned, 1, 0).await });
                    }
                    futures_util::future::join_all(waits).await
                };
                let gate = async {
                    let parked =
                        asyncrt::timeout(Duration::from_secs(10), store.wait_puts_parked(8)).await;
                    store.release_puts();
                    parked.expect(
                        "eight dirty cells upload together; serialized rounds park only one PUT",
                    );
                };
                let (results, ()) = asyncrt::timeout(
                    Duration::from_secs(30),
                    futures_util::future::join(phase, gate),
                )
                .await
                .expect("eight concurrent single writes resolve together");
                assert_eq!(results.len(), 8, "every cell's write resolved");
                for result in &results {
                    let (_, source) = result.as_ref().expect("every waiter resolves");
                    assert_eq!(
                        *source,
                        cello_logic::ProofSource::Bucket,
                        "the lone-node ack rides the per-cell bucket upload"
                    );
                }
                assert_eq!(
                    store.puts() - puts_at_start,
                    8,
                    "one concurrent write per cell costs one PUT each, no more"
                );
                assert_eq!(
                    store.max_concurrent_puts(),
                    8,
                    "eight dirty cells upload together; serialized rounds would show 1"
                );
                shutdown(repl).await;
            }
            // Throughput leg: the same 64 writes (8 writers x 8) on one cell
            // vs spread over eight, faster rep of two kept per shape.
            let mut walls_ms = Vec::new();
            for (cells, writers, writes_each) in
                [(1usize, 8usize, 8usize), (8usize, 8usize, 8usize)]
            {
                let mut best = u64::MAX;
                for _ in 0..2 {
                    let _temp = test_watch();
                    let watch = _temp.path().to_path_buf();
                    let store = Arc::new(ProbeStore::new(Duration::from_millis(50)));
                    let repl = LtxRepl::start_with_store_for_test(&watch, store.clone());
                    for i in 0..cells {
                        activate_epoch(&repl, &format!("c{i}"), 1).await;
                    }
                    let phase = async {
                        let (repl, watch) = (&repl, &watch);
                        let mut writer_futs = Vec::new();
                        for w in 0..writers {
                            let cell = format!("c{}", w % cells);
                            writer_futs.push(async move {
                                for _ in 0..writes_each {
                                    let db = db_path(watch, &cell, 1);
                                    asyncrt::blocking(move || sql_write(&db)).await.unwrap();
                                    repl.await_durable(&cell, 1, 0)
                                        .await
                                        .expect("the background loop proves every ticket");
                                }
                            });
                        }
                        futures_util::future::join_all(writer_futs).await;
                    };
                    let begin_us = asyncrt::mono_us();
                    if asyncrt::timeout(Duration::from_secs(60), phase)
                        .await
                        .is_err()
                    {
                        panic!("fan-out throughput leg with {cells} cells stalled past 60 s");
                    }
                    best = best.min(asyncrt::mono_us().saturating_sub(begin_us) / 1_000);
                    shutdown(repl).await;
                }
                crate::diagnostic!("fanout non-collapse cells={cells} best_wall_ms={best}");
                walls_ms.push(best);
            }
            assert!(
                walls_ms[1] <= walls_ms[0] * 3,
                "64 writes spread over 8 cells finish within 3x the single-cell wall \
                 ({} ms vs {} ms); serialized rounds would take ~8x",
                walls_ms[1],
                walls_ms[0],
            );
        });
    }
}
