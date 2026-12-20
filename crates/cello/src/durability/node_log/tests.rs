use super::*;

#[cfg(test)]
mod seal_absent_log_tests {
    use super::*;
    use crate::ownership_store::{NodeLeaseWire, NodeLoadWire, NodeLogWire};

    fn test_manager(dir: &std::path::Path) -> (NodeLogManager, Arc<Bucket>) {
        let database = dir.join("objects.sqlite3");
        let bucket = Arc::new(crate::dev::open_local_bucket(&database).expect("dev bucket"));
        let replication = crate::ltx_repl::Replication::start(
            bucket.as_ref().clone(),
            &dir.join("watch"),
            None,
            "test".into(),
            None,
        )
        .expect("replication starts");
        let ownership = Arc::new(crate::ownership_store::BucketOwnership::new(
            bucket.as_ref().clone(),
            bucket.as_ref().clone(),
            "n0".into(),
            "test-probe-key".into(),
        ));
        let own_log = Arc::new(OwnLog {
            ownership,
            nudge: Box::new(|| {}),
            write_lock: tokio::sync::Mutex::new(()),
        });
        let auth = Arc::new(PeerAuth::new([0u8; 32], "n0").expect("test auth"));
        let manager = NodeLogManager::new(
            "n0/gen1",
            bucket.clone(),
            own_log,
            replication.ltx(),
            auth,
            cello_logic::log_evict::EvictionPolicy::default(),
        );
        (manager, bucket)
    }

    fn lease(expires_ms: u64, log: Option<NodeLogWire>) -> NodeLeaseWire {
        NodeLeaseWire {
            node: "dead".into(),
            expires_ms,
            addr: String::new(),
            probe_public_key: String::new(),
            peer_protocol: 1,
            paced_handoff: false,
            generation: String::new(),
            serving: None,
            log,
            load: NodeLoadWire::default(),
        }
    }

    fn open_log() -> NodeLogWire {
        NodeLogWire {
            state: "open".into(),
            epoch: 1,
            ensemble: Vec::new(),
            tiered: 0,
            may_have_fleet_acks: false,
            bucket: false,
            claimant: None,
            claimed_ms: None,
        }
    }

    /// A missing lease proves the node never acked past the bucket.
    #[test]
    fn absent_lease_is_a_proof() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, _) = test_manager(dir.path());
        let proved = runtime
            .block_on(manager.seal_absent_log("dead"))
            .expect("seal runs");
        assert!(proved, "a missing lease proves the bucket complete");
    }

    /// A lease that reads live refuses the seal instead of fencing a
    /// session that may still be writing.
    #[test]
    fn live_lease_refuses_the_seal() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            let now = crate::ownership_store::now_ms();
            bucket
                .put(
                    &lease_key("dead"),
                    serde_json::to_vec(&lease(now + 3_600_000, None)).expect("wire encodes"),
                )
                .await
                .expect("seed lease");
            let error = manager
                .seal_absent_log("dead")
                .await
                .expect_err("a live lease refuses");
            assert!(
                error.to_string().contains("live again"),
                "the refusal names the live lease: {error}"
            );
        });
    }

    /// A dead lease with no log seals: the written record carries a
    /// sealed epoch-zero log and keeps the dead expiry, so the seal
    /// fences without reviving.
    #[test]
    fn dead_logless_lease_seals() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            bucket
                .put(
                    &lease_key("dead"),
                    serde_json::to_vec(&lease(1, None)).expect("wire encodes"),
                )
                .await
                .expect("seed lease");
            let sealed = manager.seal_absent_log("dead").await.expect("seal runs");
            assert!(sealed, "the seal wins on a dead logless lease");
            let (bytes, _) = bucket
                .get(&lease_key("dead"))
                .await
                .expect("read back")
                .expect("record exists");
            let wire: NodeLeaseWire = serde_json::from_slice(&bytes).expect("wire parses");
            assert_eq!(wire.expires_ms, 1, "the seal extends no expiry");
            let log = wire.log.expect("the seal wrote a log");
            assert_eq!(log.state, "sealed");
            assert_eq!(log.epoch, 0);
        });
    }

    /// A dead lease that gained a log is not sealed: `false` re-reads
    /// and the record goes through normal recovery instead.
    #[test]
    fn log_gaining_lease_rereads() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            bucket
                .put(
                    &lease_key("dead"),
                    serde_json::to_vec(&lease(1, Some(open_log()))).expect("wire encodes"),
                )
                .await
                .expect("seed lease");
            let sealed = manager.seal_absent_log("dead").await.expect("seal runs");
            assert!(!sealed, "a log-gaining lease re-reads");
        });
    }

    /// The CAS-conflict arm: a renewal landing between the seal's read
    /// and its write moves the etag, so the write applies nothing and
    /// the seal reports `false` (re-read) rather than fencing on stale
    /// state. The seal reads fresh on every call, so the conflict is
    /// driven here through the write it performs.
    #[test]
    fn stale_token_loses_the_seal_cas() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (_, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            let key = lease_key("dead");
            bucket
                .put(
                    &key,
                    serde_json::to_vec(&lease(1, None)).expect("wire encodes"),
                )
                .await
                .expect("seed lease");
            let (bytes, token) = bucket
                .get(&key)
                .await
                .expect("read back")
                .expect("record exists");
            let wire: NodeLeaseWire = serde_json::from_slice(&bytes).expect("wire parses");
            // A renewal lands after the read and moves the etag.
            let mut renewed = wire.clone();
            renewed.expires_ms = crate::ownership_store::now_ms() + 3_600_000;
            bucket
                .put(&key, serde_json::to_vec(&renewed).expect("wire encodes"))
                .await
                .expect("renew lease");
            let applied = write_dead_record(
                &bucket,
                "dead",
                &wire,
                &log_tier::sealed_absent(),
                false,
                &token,
            )
            .await
            .expect("cas runs");
            assert!(applied.is_none(), "a stale token loses the CAS race");
        });
    }

    /// An operator-deleted session whose objects survive declares its loss
    /// loudly instead of sealing "absent" (upstream #245): the deletion
    /// orphans acked rows, and "loss is a record" — the loss object names
    /// what the deletion orphaned. Fail-before: the seal returned `true`
    /// with no loss record and no line.
    #[test]
    fn deleted_session_with_objects_declares_loss() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            bucket
                .put("log/dead/gen9/bundle/e1-1.ltxb", vec![0xA5u8; 64])
                .await
                .expect("orphan object");
            let proved = manager.seal_absent_log("dead").await.expect("seal runs");
            assert!(proved, "the seal still unblocks activation");
            let (bytes, _) = bucket
                .get("log/dead.loss.json")
                .await
                .expect("read back")
                .expect("a deleted session with objects leaves a loss record");
            let loss: serde_json::Value = serde_json::from_slice(&bytes).expect("loss parses");
            assert_eq!(loss["leader"], "dead");
        });
    }

    /// A later pass over the still-deleted session keeps the first loss
    /// record (upstream #245): `declared_at_ms` / `declared_by` name the
    /// first declaration, not the latest pass. Fail-before: the pass
    /// unconditionally overwrote the record with its own declaration.
    #[test]
    fn loss_record_keeps_the_first_declaration() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            bucket
                .put("log/dead/gen9/bundle/e1-1.ltxb", vec![0xA5u8; 64])
                .await
                .expect("orphan object");
            manager
                .seal_absent_log("dead")
                .await
                .expect("first seal runs");
            // An earlier declaration, as the first pass would have left it.
            let first = serde_json::json!({
                "leader": "dead",
                "declared_at_ms": 111,
                "declared_by": "original",
                "note": "first declaration",
            });
            bucket
                .put(
                    "log/dead.loss.json",
                    serde_json::to_vec(&first).expect("loss encodes"),
                )
                .await
                .expect("first record stands");
            let proved = manager
                .seal_absent_log("dead")
                .await
                .expect("second seal runs");
            assert!(proved, "the seal still unblocks activation");
            let (bytes, _) = bucket
                .get("log/dead.loss.json")
                .await
                .expect("read back")
                .expect("the loss record survives the second pass");
            let loss: serde_json::Value = serde_json::from_slice(&bytes).expect("loss parses");
            assert_eq!(
                loss["declared_at_ms"], 111,
                "the first declaration time stands"
            );
            assert_eq!(loss["declared_by"], "original", "the first declarer stands");
        });
    }

    /// The control: a session that never existed still seals absent with
    /// no loss record — nothing was orphaned.
    #[test]
    fn never_existed_session_seals_absent_quietly() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            let proved = manager.seal_absent_log("dead").await.expect("seal runs");
            assert!(proved, "a missing lease proves the bucket complete");
            assert!(
                bucket
                    .get("log/dead.loss.json")
                    .await
                    .expect("read back")
                    .is_none(),
                "nothing orphaned, no loss record"
            );
        });
    }

    /// Upstream #245 / #273: if an ensemble follower's lease object is absent,
    /// recovery must still respect the dead leader's witness grace before
    /// declaring bounded loss, and once past the grace it must declare loss
    /// and seal instead of wedging in "refusing to seal" forever.
    #[test]
    fn missing_follower_lease_respects_grace_then_declares_loss_and_seals() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let (manager, bucket) = test_manager(dir.path());
        runtime.block_on(async {
            let now = crate::ownership_store::now_ms();
            let make_dead_lease = |expires_ms: u64| {
                let mut log = open_log();
                log.ensemble = vec!["ghost-follower".to_string()];
                log.may_have_fleet_acks = true;
                lease(expires_ms, Some(log))
            };

            // Within the witness grace (just expired 1s ago): must refuse to seal.
            bucket
                .put(
                    &lease_key("dead"),
                    serde_json::to_vec(&make_dead_lease(now.saturating_sub(1_000))).unwrap(),
                )
                .await
                .unwrap();
            let within_grace = manager.recover("dead").await;
            assert!(
                within_grace.is_err(),
                "missing follower lease within witness grace must stay inconclusive"
            );
            assert!(
                bucket.get("log/dead.e1.loss.json").await.unwrap().is_none(),
                "no premature loss record within witness grace"
            );

            // Past the witness grace (expired 120s ago): must declare bounded
            // loss and seal instead of wedging forever.
            bucket
                .put(
                    &lease_key("dead"),
                    serde_json::to_vec(&make_dead_lease(now.saturating_sub(120_000))).unwrap(),
                )
                .await
                .unwrap();
            manager
                .recover("dead")
                .await
                .expect("missing follower lease past witness grace must seal with loss record");
            let (loss_bytes, _) = bucket
                .get("log/dead.e1.loss.json")
                .await
                .unwrap()
                .expect("loss record must be written when sealing with absent follower");
            let loss: serde_json::Value = serde_json::from_slice(&loss_bytes).unwrap();
            assert_eq!(loss["leader"], "dead");
            let (lease_bytes, _) = bucket.get(&lease_key("dead")).await.unwrap().unwrap();
            let updated: NodeLeaseWire = serde_json::from_slice(&lease_bytes).unwrap();
            assert_eq!(updated.log.unwrap().state, "sealed");
        });
    }

    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{CopyOptions, Error, ObjectStore, PutMode, PutOptions, PutPayload};

    fn test_manager_with_store(
        dir: &std::path::Path,
        store: Arc<dyn ObjectStore>,
    ) -> (NodeLogManager, Arc<Bucket>) {
        let bucket = Arc::new(Bucket::with_store_for_test(store));
        let database = dir.join("objects.sqlite3");
        let dev = Arc::new(crate::dev::open_local_bucket(&database).expect("dev bucket"));
        let replication = crate::ltx_repl::Replication::start(
            dev.as_ref().clone(),
            &dir.join("watch"),
            None,
            "test".into(),
            None,
        )
        .expect("replication starts");
        let ownership = Arc::new(crate::ownership_store::BucketOwnership::new(
            bucket.as_ref().clone(),
            bucket.as_ref().clone(),
            "n0".into(),
            "test-probe-key".into(),
        ));
        let own_log = Arc::new(OwnLog {
            ownership,
            nudge: Box::new(|| {}),
            write_lock: tokio::sync::Mutex::new(()),
        });
        let auth = Arc::new(PeerAuth::new([0u8; 32], "n0").expect("test auth"));
        let manager = NodeLogManager::new(
            "n0/gen1",
            bucket.clone(),
            own_log,
            replication.ltx(),
            auth,
            cello_logic::log_evict::EvictionPolicy::default(),
        );
        (manager, bucket)
    }

    /// A store that answers the first `conflicts` conditional PUTs with a
    /// CLEAN 409 (`AlreadyExists` with no `OperationAborted`): the key
    /// stays absent, the way a racing same-key create looks to the loser.
    /// Everything else delegates to memory.
    #[derive(Debug)]
    struct CleanConflictStore {
        inner: InMemory,
        conflicts: std::sync::Mutex<u32>,
    }

    impl std::fmt::Display for CleanConflictStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("clean-conflict-store")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CleanConflictStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let conditional = !matches!(opts.mode, PutMode::Overwrite);
            if conditional {
                let mut conflicts = self.conflicts.lock().expect("conflict lock");
                if *conflicts > 0 {
                    *conflicts -= 1;
                    return Err(Error::AlreadyExists {
                        path: location.to_string(),
                        source: "the key already exists".to_string().into(),
                    });
                }
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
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

    /// A clean 409 conflict on the loss create is NOT proof the record
    /// exists: the same-guard retry wins it, and the declaration lands.
    /// Fail-before: the seal returned `true` with no loss record behind
    /// the surviving objects.
    #[test]
    fn loss_create_conflict_retries_and_declares() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let store = Arc::new(CleanConflictStore {
            inner: InMemory::new(),
            conflicts: std::sync::Mutex::new(1),
        });
        let (manager, bucket) = test_manager_with_store(dir.path(), store);
        runtime.block_on(async {
            bucket
                .put("log/dead/gen9/bundle/e1-1.ltxb", vec![0xA5u8; 64])
                .await
                .expect("orphan object");
            let proved = manager.seal_absent_log("dead").await.expect("seal runs");
            assert!(
                proved,
                "the seal still unblocks activation once the retry lands"
            );
            assert!(
                bucket
                    .get("log/dead.loss.json")
                    .await
                    .expect("read back")
                    .is_some(),
                "the retried create declares the loss; no silent seal without it"
            );
        });
    }

    /// A loss create that keeps conflicting while the key reads absent is a
    /// loud error, never a silent `true`. Fail-before: the seal reported
    /// the session sealed absent with no loss record behind its objects.
    #[test]
    fn loss_create_conflict_without_a_record_is_loud() {
        let runtime = crate::asyncrt::shared_test_runtime();
        let dir = tempfile::tempdir().expect("test dir");
        let store = Arc::new(CleanConflictStore {
            inner: InMemory::new(),
            conflicts: std::sync::Mutex::new(u32::MAX),
        });
        let (manager, bucket) = test_manager_with_store(dir.path(), store);
        runtime.block_on(async {
            bucket
                .put("log/dead/gen9/bundle/e1-1.ltxb", vec![0xA5u8; 64])
                .await
                .expect("orphan object");
            let error = manager
                .seal_absent_log("dead")
                .await
                .expect_err("no record, no seal");
            assert!(
                error.to_string().contains("refusing to seal"),
                "the refusal names the missing record: {error}"
            );
            assert!(
                bucket
                    .get("log/dead.loss.json")
                    .await
                    .expect("read back")
                    .is_none(),
                "no record was ever declared"
            );
        });
    }
}

/// Invariant (d): a format-2 (`.10`) reader fails closed on a bucket-session
/// record. `.10` has no `deny_unknown_fields` and no log version field, so it
/// silently accepts the `bucket` key — this module freezes the `.10` wire shape
/// and the `.10` gate/guard logic beside the new encoder and proves the silent
/// acceptance is safe: never `BucketComplete`, never a loss declaration, and a
/// fold that either proceeds on bundle coverage (marker false) or refuses
/// (marker corrupted true). Plain `#[cfg(test)]`: CI runs without the
/// `cello_internal_tests` cfg.
#[cfg(test)]
mod bucket_session_interop_tests {
    use super::*;
    use crate::ownership_store::NodeLogWire;

    /// Frozen copy of the `.10` (format-2) node-log wire shape: no `bucket`
    /// key, no `deny_unknown_fields`. Decoding the new record with this is what
    /// a `.10` binary does with these bytes.
    #[derive(serde::Deserialize)]
    struct V10LogWire {
        state: String,
        epoch: u64,
        ensemble: Vec<String>,
        tiered: u64,
        #[serde(default, rename = "active")]
        may_have_fleet_acks: bool,
        #[serde(default)]
        claimant: Option<String>,
        #[serde(default)]
        claimed_ms: Option<u64>,
    }

    /// Frozen `.10` state match (`log_from_wire`): unknown states error.
    fn v10_state(state: &str) -> anyhow::Result<LogState> {
        match state {
            "open" => Ok(LogState::Open),
            "recovering" => Ok(LogState::Recovering),
            "sealed" => Ok(LogState::Sealed),
            other => anyhow::bail!("unknown log record state {other:?}"),
        }
    }

    /// Frozen `.10` takeover gate: `None`/sealed is complete, else recover.
    fn v10_takeover_gate(state: Option<&LogState>) -> log_tier::TakeoverGate {
        match state {
            None => log_tier::TakeoverGate::BucketComplete,
            Some(state) if *state == LogState::Sealed => log_tier::TakeoverGate::BucketComplete,
            Some(_) => log_tier::TakeoverGate::RecoverFirst,
        }
    }

    /// Frozen `.10` bounded-loss guard static part (`recover_serial`): with zero
    /// complete witnesses, only an active non-empty ensemble declares.
    fn v10_may_declare_loss(
        complete_witnesses: usize,
        may_have_fleet_acks: bool,
        ensemble: &[String],
    ) -> bool {
        complete_witnesses == 0 && may_have_fleet_acks && !ensemble.is_empty()
    }

    /// Frozen `.10` fold witness guard (`fold_cell`): an epoch without fleet
    /// acks proceeds without a follower tail.
    fn v10_fold_proceeds(may_have_fleet_acks: bool, complete_witnesses: usize) -> bool {
        !may_have_fleet_acks || complete_witnesses > 0
    }

    fn bucket_wire(state: LogState) -> Vec<u8> {
        let mut record = log_tier::create_bucket_record();
        record.state = state;
        // Bucket sessions never carry fleet acks: the marker stays false.
        let wire = log_to_wire(&record, false);
        assert!(wire.bucket, "the new encoder names the bucket flavour");
        serde_json::to_vec(&wire).expect("wire encodes")
    }

    /// The current decoder round-trips the flavour; the `.10` shape accepts the
    /// same bytes (unknown key ignored) and reads open / ensemble-less / no
    /// fleet acks.
    #[test]
    fn old_reader_accepts_and_misreads_nothing() {
        let json = bucket_wire(LogState::Open);
        let current: NodeLogWire = serde_json::from_slice(&json).expect("current decodes");
        assert_eq!(
            log_from_wire(&current).expect("current maps").kind,
            log_tier::SessionKind::Bucket
        );
        let old: V10LogWire = serde_json::from_slice(&json).expect(".10 accepts the bytes");
        assert_eq!(old.state, "open");
        assert!(old.ensemble.is_empty());
        assert!(!old.may_have_fleet_acks);
        // Every frozen field is read: the shape must stay byte-compatible with
        // what `.10` parsed, not just the fields the gate consults.
        assert_eq!(old.epoch, 1);
        assert_eq!(old.tiered, 0);
        assert_eq!(old.claimant, None);
        assert_eq!(old.claimed_ms, None);
        assert_eq!(v10_state(&old.state).expect("state maps"), LogState::Open);
    }

    /// Invariant (d): `.10` never treats a bucket-session record as complete —
    /// open or recovering recovers first (whole-prefix fold, no loss), sealed
    /// proves complete. So a `.10` successor or a `.10` restart either folds
    /// every bundle or refuses; it never takes the bucket as complete.
    #[test]
    fn old_reader_never_treats_a_bucket_record_as_complete() {
        for (state, complete) in [
            (LogState::Open, false),
            (LogState::Recovering, false),
            (LogState::Sealed, true),
        ] {
            let json = bucket_wire(state);
            let old: V10LogWire = serde_json::from_slice(&json).expect(".10 accepts");
            let mapped = v10_state(&old.state).expect("state maps");
            let gate = v10_takeover_gate(Some(&mapped));
            assert_eq!(
                gate == log_tier::TakeoverGate::BucketComplete,
                complete,
                ".10 gate on {state:?}"
            );
            // Zero witnesses (empty ensemble has none): no loss declared, and
            // the fold proceeds on bundle coverage alone.
            assert!(
                !v10_may_declare_loss(0, old.may_have_fleet_acks, &old.ensemble),
                ".10 declares no loss for {state:?}"
            );
            assert!(
                v10_fold_proceeds(old.may_have_fleet_acks, 0),
                ".10 folds without a follower tail for {state:?}"
            );
        }
    }

    /// Defence in depth: even with a corrupted ack-history marker (`active`
    /// true, which bucket sessions never persist), `.10` stays fail-closed —
    /// the empty ensemble still exempts the loss declaration, and the fold
    /// refuses instead of restoring past unwitnessed rows.
    #[test]
    fn old_reader_stays_closed_on_a_corrupted_marker() {
        let mut record = log_tier::create_bucket_record();
        record.state = LogState::Recovering;
        let json = serde_json::to_vec(&log_to_wire(&record, true)).expect("wire encodes");
        let old: V10LogWire = serde_json::from_slice(&json).expect(".10 accepts");
        assert!(old.may_have_fleet_acks, "the corrupted marker survives");
        assert!(
            !v10_may_declare_loss(0, old.may_have_fleet_acks, &old.ensemble),
            "empty ensemble exempts the loss declaration"
        );
        assert!(
            !v10_fold_proceeds(old.may_have_fleet_acks, 0),
            "the fold refuses without a follower tail instead of losing rows"
        );
    }
}

#[cfg(test)]
mod degraded_ensemble_resume_tests {
    use super::*;
    use crate::ownership_store::{NodeLeaseWire, NodeLoadWire};

    fn bucket_in(dir: &std::path::Path) -> Arc<Bucket> {
        let database = dir.join("objects.sqlite3");
        Arc::new(crate::dev::open_local_bucket(&database).expect("dev bucket"))
    }

    fn manager_for(
        bucket: &Arc<Bucket>,
        local: &std::path::Path,
        session: &str,
        node: &str,
    ) -> NodeLogManager {
        let replication = crate::ltx_repl::Replication::start(
            bucket.as_ref().clone(),
            &local.join("watch"),
            None,
            "test".into(),
            None,
        )
        .expect("replication starts");
        let ownership = Arc::new(crate::ownership_store::BucketOwnership::new(
            bucket.as_ref().clone(),
            bucket.as_ref().clone(),
            node.into(),
            "test-probe-key".into(),
        ));
        let own_log = Arc::new(OwnLog {
            ownership,
            nudge: Box::new(|| {}),
            write_lock: tokio::sync::Mutex::new(()),
        });
        let auth = Arc::new(PeerAuth::new([0u8; 32], node).expect("test auth"));
        NodeLogManager::new(
            session,
            bucket.clone(),
            own_log,
            replication.ltx(),
            auth,
            cello_logic::log_evict::EvictionPolicy::default(),
        )
    }

    async fn publish_lease(
        bucket: &Bucket,
        node: &str,
        generation: &str,
        expires_ms: u64,
        record: Option<(&log_tier::LogRecord, bool)>,
    ) {
        let wire = NodeLeaseWire {
            node: node.into(),
            expires_ms,
            addr: String::new(),
            probe_public_key: String::new(),
            peer_protocol: 1,
            paced_handoff: false,
            generation: generation.into(),
            serving: None,
            log: record.map(|(record, marker)| log_to_wire(record, marker)),
            load: NodeLoadWire::default(),
        };
        bucket
            .put(
                &lease_key(node),
                serde_json::to_vec(&wire).expect("lease encodes"),
            )
            .await
            .expect("lease publishes");
    }

    /// A minimal but fully valid LTX file carrying one row: the recovery
    /// upload parses the header (`write_ltx_file`) and the tail merge
    /// decodes it (`Compactor`), so arbitrary bytes cannot stand in.
    /// Checksum tracking is off (as for the staged files the merge already
    /// handles), with the encoder-computed file checksum intact.
    /// Upstream #268: a degraded ensemble whose eligible membership matches
    /// its record resumes its epoch instead of stepping it — no record
    /// churn, no lease write, no fragment wipe. A single-member ensemble
    /// whose member is only transiently sick flapped through a
    /// degrade/reopen/lease-write cycle per batch; the resume keeps the
    /// live ledger and continues the sequence. Fail-before: maintain
    /// stepped the epoch (and stalled on the lease write the renewal loop
    /// would have carried) on every degraded pass.
    #[test]
    fn degraded_same_ensemble_resumes_without_an_epoch_step() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let shared = tempfile::tempdir().expect("test dir");
            let bucket = bucket_in(shared.path());
            let local = tempfile::tempdir().expect("test dir");
            let manager = manager_for(&bucket, local.path(), "n0/gen1", "n0");
            // One live peer: the single-member ensemble.
            publish_lease(
                &bucket,
                "n1",
                "gen9",
                crate::ownership_store::now_ms() + 3_600_000,
                None,
            )
            .await;
            let ensemble: BTreeSet<String> = BTreeSet::from(["n1".to_string()]);
            let record = log_tier::create_record(ensemble, 0).expect("nonempty ensemble");
            let shipper = FleetShipper {
                node: "n0/gen1".to_string(),
                transport: manager.transport.clone(),
                live_log: manager.live_log.clone(),
                record: record.clone(),
                activated: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                epoch: record.epoch,
                members: vec![Member {
                    node: "n1".to_string(),
                    addr: String::new(),
                }],
                lanes: Vec::new(),
                pipeline: 4,
                seq: std::sync::atomic::AtomicU64::new(359),
                degraded: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                outstanding: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                policy: manager.policy.clone(),
                stream: None,
                stream_transport: false,
            };
            *manager.inner.lock().unwrap() = Some(Arc::new(shipper));
            // Mirror the live lease chain: the slot holds the installed
            // record once its `transition.write` applies, so the resume
            // guard reads the shipper it serves (upstream #268).
            manager
                .ownership
                .set_own_log(Some(log_to_wire(&record, false)));
            let outcome = manager.maintain().await.expect("maintain runs");
            assert_eq!(outcome, MaintainOutcome::Other);
            let inner = manager
                .inner
                .lock()
                .unwrap()
                .clone()
                .expect("the shipper stays installed");
            assert_eq!(inner.epoch, 1, "same ensemble: no epoch step");
            assert!(inner.is_active(), "the epoch resumes");
            assert_eq!(
                inner.seq.load(Ordering::SeqCst),
                359,
                "the ledger is intact: the next batch continues the sequence"
            );
            assert_eq!(
                manager.same_ensemble_resumes.load(Ordering::SeqCst),
                1,
                "the resume spends the budget"
            );
        });
    }

    /// Upstream #268 follow-up: the resume compares addresses too. A member
    /// that restarted with its pinned id at a new address keeps its name
    /// but moves: resuming would keep the stale lanes dialing the dead
    /// address, so the pass stays degraded and the drain below reinstalls
    /// once the in-flight batch credits. Fail-before: the name-only
    /// comparison resumed the live epoch and kept the dead lanes.
    #[test]
    fn degraded_same_names_new_address_reinstalls() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let shared = tempfile::tempdir().expect("test dir");
            let bucket = bucket_in(shared.path());
            let local = tempfile::tempdir().expect("test dir");
            let manager = manager_for(&bucket, local.path(), "n0/gen1", "n0");
            // Same name, new address: the member restarted elsewhere.
            let wire = NodeLeaseWire {
                node: "n1".into(),
                expires_ms: crate::ownership_store::now_ms() + 3_600_000,
                addr: "10.0.0.2:9".into(),
                probe_public_key: String::new(),
                peer_protocol: 1,
                paced_handoff: false,
                generation: "gen9".into(),
                serving: None,
                log: None,
                load: NodeLoadWire::default(),
            };
            bucket
                .put(
                    &lease_key("n1"),
                    serde_json::to_vec(&wire).expect("lease encodes"),
                )
                .await
                .expect("lease publishes");
            let ensemble: BTreeSet<String> = BTreeSet::from(["n1".to_string()]);
            let record = log_tier::create_record(ensemble, 0).expect("nonempty ensemble");
            let shipper = FleetShipper {
                node: "n0/gen1".to_string(),
                transport: manager.transport.clone(),
                live_log: manager.live_log.clone(),
                record: record.clone(),
                activated: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                epoch: record.epoch,
                members: vec![Member {
                    node: "n1".into(),
                    addr: "10.0.0.1:9".into(),
                }],
                lanes: Vec::new(),
                pipeline: 4,
                seq: std::sync::atomic::AtomicU64::new(359),
                degraded: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                // A batch between capture and credit parks the pass at the
                // barrier, so the address mismatch is observable without a
                // lease writer to carry a reinstall.
                outstanding: Arc::new(std::sync::atomic::AtomicU64::new(1)),
                policy: manager.policy.clone(),
                stream: None,
                stream_transport: false,
            };
            *manager.inner.lock().unwrap() = Some(Arc::new(shipper));
            // Mirror the live lease chain: the slot holds the installed
            // record, so only the address move blocks the resume.
            manager
                .ownership
                .set_own_log(Some(log_to_wire(&record, false)));
            let outcome = manager.maintain().await.expect("maintain runs");
            assert_eq!(
                outcome,
                MaintainOutcome::Other,
                "the mismatched pass parks at the barrier"
            );
            let inner = manager
                .inner
                .lock()
                .unwrap()
                .clone()
                .expect("the shipper stays installed");
            assert!(
                inner.degraded.load(Ordering::SeqCst),
                "the address move blocks the resume: the shipper stays degraded for the drain below"
            );
            assert_eq!(
                manager.same_ensemble_resumes.load(Ordering::SeqCst),
                0,
                "no resume budget is spent on an address change"
            );
        });
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // Test tempdirs live outside the injected filesystem.
mod fragment_gc_tests {
    use super::*;

    fn test_bucket(dir: &std::path::Path) -> Arc<Bucket> {
        let database = dir.join("objects.sqlite3");
        Arc::new(Bucket::open_dev(&database).expect("dev bucket"))
    }

    /// A sealed session record for `node`, as recovery leaves it: the epoch
    /// is closed, so every follower copy is redundant by write-all.
    async fn write_sealed_record(bucket: &Bucket, node: &str, generation: &str, epoch: u64) {
        let record = log_tier::LogRecord {
            epoch,
            ensemble: ["f1".to_string(), node.to_string()].into_iter().collect(),
            tiered: 0,
            state: LogState::Sealed,
            kind: log_tier::SessionKind::Fleet,
            claimant: None,
            claimed_ms: None,
        };
        let wire = crate::ownership_store::NodeLeaseWire {
            node: node.to_string(),
            expires_ms: crate::ownership_store::now_ms() + 3_600_000,
            addr: String::new(),
            probe_public_key: String::new(),
            peer_protocol: 1,
            paced_handoff: false,
            generation: generation.to_string(),
            serving: None,
            log: Some(log_to_wire(&record, false)),
            load: Default::default(),
        };
        bucket
            .put(
                &lease_key(node),
                serde_json::to_vec(&wire).expect("lease encodes"),
            )
            .await
            .expect("lease puts");
    }

    fn write_fragment(dir: &std::path::Path, epoch: u64, end: u64) {
        std::fs::create_dir_all(dir).expect("fragment dir");
        let state = FollowerState {
            fragment_epoch: epoch,
            base: 0,
            end,
            sealed_to: 0,
        };
        std::fs::write(
            dir.join("state.json"),
            serde_json::to_vec(&state).expect("state encodes"),
        )
        .expect("state writes");
        for seq in 1..=end {
            std::fs::write(dir.join(format!("{seq}.entry")), b"x").expect("entry writes");
        }
    }

    fn entry_count(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .expect("read fragment dir")
            .filter_map(|item| item.ok())
            .filter(|item| {
                item.file_name()
                    .to_str()
                    .is_some_and(|name| name.ends_with(".entry"))
            })
            .count()
    }

    /// Upstream #259: a follower drops the fragments of a sealed session
    /// even though the dead session never opens a new epoch. The GC pass
    /// reads the bucket record (no new epoch involved), deletes every
    /// entry file, and extends the seal mark so a straggling append is
    /// refused rather than resurrected.
    #[test]
    fn sealed_session_fragments_are_collected_without_a_new_epoch() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            write_sealed_record(&bucket, "dead", "", 7).await;
            let fragment = dir.path().join("peerlog/dead");
            write_fragment(&fragment, 7, 5);
            store.gc_fragments().await;
            assert_eq!(entry_count(&fragment), 0, "closed entries are removed");
            assert!(
                fragment.join("state.json").is_file(),
                "the state file stays as the seal-mark carrier"
            );
            let state: FollowerState = serde_json::from_slice(
                &std::fs::read(fragment.join("state.json")).expect("state reads"),
            )
            .expect("state decodes");
            assert_eq!(state.base, 5, "the range collapses to the covered end");
            assert_eq!(state.end, 5);
            assert!(
                state.sealed_to >= 7,
                "the seal mark covers the collected epoch"
            );
        });
    }

    /// The generation-scoped layout a fleet follower actually uses is
    /// collected the same way.
    #[test]
    fn sealed_generation_scoped_fragments_are_collected() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            write_sealed_record(&bucket, "dead", "gen2", 9).await;
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 9, 3);
            store.gc_fragments().await;
            assert_eq!(entry_count(&fragment), 0, "closed entries are removed");
            let state: FollowerState = serde_json::from_slice(
                &std::fs::read(fragment.join("state.json")).expect("state reads"),
            )
            .expect("state decodes");
            assert!(state.sealed_to >= 9);
        });
    }

    /// Upstream #259: when a leader restarts, its lease moves to the new
    /// generation, so the dead generation's record is absent — and the old
    /// session never opens a new epoch. The sweep still collects the
    /// orphaned fragments instead of waiting for an epoch that never
    /// comes, and the seal mark refuses a straggling append.
    #[test]
    fn superseded_generation_fragments_are_collected_without_a_record() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            // The node restarted: its lease now carries the new generation,
            // so the dead one's record reads back absent.
            write_sealed_record(&bucket, "dead", "gen9", 4).await;
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 6, 3);
            store.gc_fragments().await;
            assert_eq!(entry_count(&fragment), 0, "orphaned entries are removed");
            let state: FollowerState = serde_json::from_slice(
                &std::fs::read(fragment.join("state.json")).expect("state reads"),
            )
            .expect("state decodes");
            assert_eq!(state.base, 3, "the range collapses to the covered end");
            assert_eq!(state.end, 3);
            assert!(
                state.sealed_to >= 6,
                "the seal mark covers the collected epoch"
            );
        });
    }

    /// Same for a flat session whose lease record is gone (a decommissioned
    /// node, a deleted lease): no record, no new epoch, no leftovers.
    #[test]
    fn deleted_lease_fragments_are_collected_without_a_record() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let fragment = dir.path().join("peerlog/dead");
            write_fragment(&fragment, 7, 5);
            store.gc_fragments().await;
            assert_eq!(entry_count(&fragment), 0, "orphaned entries are removed");
            let state: FollowerState = serde_json::from_slice(
                &std::fs::read(fragment.join("state.json")).expect("state reads"),
            )
            .expect("state decodes");
            assert!(state.sealed_to >= 7);
        });
    }

    /// A live lease for the fragment's session, with no folded log yet.
    async fn write_logless_lease(bucket: &Bucket, node: &str, generation: &str) {
        let wire = crate::ownership_store::NodeLeaseWire {
            node: node.to_string(),
            expires_ms: crate::ownership_store::now_ms() + 3_600_000,
            addr: String::new(),
            probe_public_key: String::new(),
            peer_protocol: 1,
            paced_handoff: false,
            generation: generation.to_string(),
            serving: None,
            log: None,
            load: Default::default(),
        };
        bucket
            .put(
                &lease_key(node),
                serde_json::to_vec(&wire).expect("lease encodes"),
            )
            .await
            .expect("lease puts");
    }

    /// Upstream #259: a lease that names the session but carries no folded
    /// log yet is not terminal — the session may still open its log and
    /// adopt these fragments — so the sweep keeps them. Fail-before: the
    /// sweep lumped this absence with the dead sessions, deleted the
    /// entries, and extended the seal mark over a live session's epoch.
    #[test]
    fn live_logless_lease_fragments_are_kept() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            write_logless_lease(&bucket, "dead", "gen2").await;
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 6, 3);
            store.gc_fragments().await;
            assert_eq!(entry_count(&fragment), 3, "live-session fragments are kept");
            let state: FollowerState = serde_json::from_slice(
                &std::fs::read(fragment.join("state.json")).expect("state reads"),
            )
            .expect("state decodes");
            assert_eq!(
                state.sealed_to, 0,
                "no seal mark extends over a live session"
            );
            assert_eq!(state.base, 0, "the retained range is untouched");
            assert_eq!(state.end, 3);
        });
    }
}

#[allow(clippy::disallowed_methods)]
mod wal_segment_tests {
    use super::super::*;
    use std::sync::Arc;

    fn test_bucket(dir: &std::path::Path) -> Arc<Bucket> {
        let database = dir.join("objects.sqlite3");
        Arc::new(Bucket::open_dev(&database).expect("dev bucket"))
    }

    async fn open_record(bucket: &Bucket, node: &str, generation: &str, epoch: u64) {
        let record = log_tier::LogRecord {
            epoch,
            ensemble: ["f1".to_string(), node.to_string()].into_iter().collect(),
            tiered: 0,
            state: LogState::Open,
            kind: log_tier::SessionKind::Fleet,
            claimant: None,
            claimed_ms: None,
        };
        let wire = crate::ownership_store::NodeLeaseWire {
            node: node.to_string(),
            expires_ms: crate::ownership_store::now_ms() + 3_600_000,
            addr: String::new(),
            probe_public_key: String::new(),
            peer_protocol: 1,
            paced_handoff: false,
            generation: generation.to_string(),
            serving: None,
            log: Some(log_to_wire(&record, true)),
            load: Default::default(),
        };
        bucket
            .put(
                &lease_key(node),
                serde_json::to_vec(&wire).expect("lease encodes"),
            )
            .await
            .expect("lease puts");
    }

    fn entry(seq: u64, payload: &[u8]) -> Entry {
        Entry {
            seq,
            cell: format!("do:c{seq}"),
            cell_epoch: 1,
            txid: seq,
            bytes: payload.to_vec(),
        }
    }

    #[test]
    fn wal_round_trip_restart_stream_and_fail_closed_corruption() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let bucket = test_bucket(dir.path());
            open_record(&bucket, "leader", "gen1", 3).await;
            let leader = "leader/gen1".to_string();

            // 1. Append through serve_log_stream (exercises BytesMut, coalesced
            // answers, preallocated WAL segment, and fdatasync on blocking pool).
            let store = Arc::new(FollowerStore::new(dir.path(), Some(bucket.clone()), "f1"));
            let (mut client, server) = tokio::io::duplex(64 * 1024);
            let serve = crate::asyncrt::spawn(serve_log_stream(server, store.clone()));

            let req1 = AppendReq {
                leader: leader.clone(),
                epoch: 3,
                entries: vec![entry(1, b"alpha"), entry(2, b"beta")],
                truncate_to: 0,
            };
            let req2 = AppendReq {
                leader: leader.clone(),
                epoch: 3,
                entries: vec![entry(3, b"gamma")],
                truncate_to: 1,
            };
            write_preframed(&mut client, &frame_append(&req1))
                .await
                .expect("write frame 1");
            let resp1: AppendResp = serde_json::from_slice(
                &read_frame(&mut client)
                    .await
                    .expect("read resp 1")
                    .expect("frame 1"),
            )
            .expect("decode resp 1");
            assert!(resp1.ok && resp1.end == 2);

            write_preframed(&mut client, &frame_append(&req2))
                .await
                .expect("write frame 2");
            let resp2: AppendResp = serde_json::from_slice(
                &read_frame(&mut client)
                    .await
                    .expect("read resp 2")
                    .expect("frame 2"),
            )
            .expect("decode resp 2");
            assert!(resp2.ok && resp2.end == 3);
            drop(client);
            serve.await.expect("serve join").expect("serve ok");

            let seg1 = dir.path().join("peerlog/leader/gen1/seg-00000001.wal");
            assert!(seg1.is_file(), "preallocated WAL segment created");
            assert_eq!(
                std::fs::metadata(&seg1).expect("stat").len(),
                WAL_SEGMENT_SIZE,
                "WAL segment is preallocated to fixed size"
            );

            // 2. Drop and reopen FollowerStore (simulates crash/restart).
            drop(store);
            let reopened = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let state = reopened.load(&leader).expect("load recovered");
            assert_eq!(state.fragment_epoch, 3);
            assert_eq!(state.base, 1);
            assert_eq!(state.end, 3);
            let tail = reopened
                .tail(&TailReq {
                    leader: leader.clone(),
                })
                .await
                .expect("tail");
            assert!(tail.range.complete);
            assert_eq!(tail.entries.len(), 2);
            assert_eq!(tail.entries[0].seq, 2);
            assert_eq!(tail.entries[1].seq, 3);

            // 3. Appending after restart opens seg-00000002.wal without overwriting seg-00000001.wal.
            let resp3 = reopened
                .append(AppendReq {
                    leader: leader.clone(),
                    epoch: 3,
                    entries: vec![entry(4, b"delta")],
                    truncate_to: 0,
                })
                .await;
            assert!(resp3.ok && resp3.end == 4);
            let seg2 = dir.path().join("peerlog/leader/gen1/seg-00000002.wal");
            assert!(seg2.is_file(), "restart opens a fresh WAL segment");

            let sealed = reopened
                .seal(&SealReq {
                    leader: leader.clone(),
                    epoch: 3,
                })
                .await
                .expect("seal");
            assert_eq!(sealed.fragment_epoch, 3);
            assert_eq!(sealed.end, 4);

            // 4. Corrupt non-zero bytes in the zero tail of seg-00000002.wal -> must fail closed!
            drop(reopened);
            let mut raw = std::fs::read(&seg2).expect("read seg2");
            let last_idx = raw.len() - 1;
            raw[last_idx] = 0xAA;
            std::fs::write(&seg2, &raw).expect("write corrupt seg2");

            let corrupt = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let tail_corrupt = corrupt
                .tail(&TailReq {
                    leader: leader.clone(),
                })
                .await
                .expect("tail corrupt");
            assert!(
                !tail_corrupt.range.complete,
                "corrupt WAL tail must fail closed and refuse completeness"
            );
            let seal_corrupt = corrupt
                .seal(&SealReq {
                    leader: leader.clone(),
                    epoch: 3,
                })
                .await
                .expect("seal corrupt");
            assert_eq!(
                seal_corrupt.fragment_epoch, 0,
                "corrupt WAL must not certify fragment_epoch"
            );
        });
    }

    #[test]
    fn wal_reclaims_pre_restart_segments_and_legacy_files_on_watermark_advance() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("tempdir");
            let bucket = test_bucket(dir.path());
            open_record(&bucket, "leader", "gen-gc", 1).await;
            let leader = "leader/gen-gc".to_string();

            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let resp1 = store
                .append(AppendReq {
                    leader: leader.clone(),
                    epoch: 1,
                    entries: vec![entry(1, b"one"), entry(2, b"two")],
                    truncate_to: 0,
                })
                .await;
            assert!(resp1.ok && resp1.end == 2);
            drop(store);

            // Simulate a leftover legacy .batch file alongside pre-restart seg-00000001.wal.
            let leader_dir = dir.path().join("peerlog/leader/gen-gc");
            let seg1 = leader_dir.join("seg-00000001.wal");
            assert!(seg1.is_file());
            let legacy = leader_dir.join("00000000000000000001-0000000000000002.batch");
            std::fs::write(&legacy, b"legacy").expect("write legacy batch");

            let reopened = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let resp2 = reopened
                .append(AppendReq {
                    leader: leader.clone(),
                    epoch: 1,
                    entries: vec![entry(3, b"three")],
                    truncate_to: 2,
                })
                .await;
            assert!(resp2.ok && resp2.end == 3);
            let seg2 = leader_dir.join("seg-00000002.wal");
            assert!(
                !seg1.exists(),
                "pre-restart WAL segment covered by watermark must be reclaimed"
            );
            assert!(
                !legacy.exists(),
                "legacy .batch file covered by watermark must be reclaimed"
            );
            assert!(seg2.is_file(), "uncovered post-restart WAL segment remains");

            let tail = reopened
                .tail(&TailReq {
                    leader: leader.clone(),
                })
                .await
                .expect("tail");
            assert!(tail.range.complete);
            assert_eq!(tail.entries.len(), 1);
            assert_eq!(tail.entries[0].seq, 3);
        });
    }

    #[test]
    fn wal_rejects_incomplete_header_at_eof() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("tempdir");
            let bucket = test_bucket(dir.path());
            open_record(&bucket, "leader", "gen-eof", 2).await;
            let leader = "leader/gen-eof".to_string();

            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let resp = store
                .append(AppendReq {
                    leader: leader.clone(),
                    epoch: 2,
                    entries: vec![entry(1, b"first")],
                    truncate_to: 0,
                })
                .await;
            assert!(resp.ok && resp.end == 1);
            drop(store);

            // Truncate seg-00000001.wal right after the valid record and append
            // a torn 4-byte `CWAL` header (< 8 bytes) at EOF.
            let seg1 = dir.path().join("peerlog/leader/gen-eof/seg-00000001.wal");
            let raw = std::fs::read(&seg1).expect("read seg1");
            let rec_len = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]) as usize;
            let mut torn = raw[..8 + rec_len].to_vec();
            torn.extend_from_slice(WAL_SEGMENT_MAGIC);
            std::fs::write(&seg1, &torn).expect("write torn eof seg1");

            let reopened = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let tail = reopened
                .tail(&TailReq {
                    leader: leader.clone(),
                })
                .await
                .expect("tail");
            assert!(
                !tail.range.complete,
                "incomplete 4-byte WAL header at EOF must fail closed"
            );
            let sealed = reopened
                .seal(&SealReq {
                    leader: leader.clone(),
                    epoch: 2,
                })
                .await
                .expect("seal");
            assert_eq!(
                sealed.fragment_epoch, 0,
                "incomplete 4-byte WAL header at EOF must not certify fragment_epoch"
            );
        });
    }

    #[test]
    fn encoded_append_size_matches_wire_encoding() {
        let batch = vec![
            crate::ltx_repl::ShipEntry {
                cell: "do:alpha".to_string(),
                epoch: 7,
                txid: 1,
                bytes: b"payload-one".to_vec(),
            },
            crate::ltx_repl::ShipEntry {
                cell: "Queue:beta".to_string(),
                epoch: 8,
                txid: 2,
                bytes: vec![0xAB; 512],
            },
        ];
        let req = AppendReq {
            leader: "node-1/gen-42".to_string(),
            epoch: 3,
            truncate_to: 10,
            entries: batch
                .iter()
                .enumerate()
                .map(|(i, e)| Entry {
                    seq: i as u64 + 1,
                    cell: e.cell.clone(),
                    cell_epoch: e.epoch,
                    txid: e.txid,
                    bytes: e.bytes.clone(),
                })
                .collect(),
        };
        let wire = encode_append(&req);
        assert_eq!(encoded_append_size(&req.leader, &batch), Some(wire.len()));
        assert_eq!(encoded_append_req_size(&req), Some(wire.len()));
    }

    #[test]
    fn wal_segment_max_seq_distinguishes_read_error_from_corrupt() {
        let dir = tempfile::tempdir().expect("tempdir");
        let fs = cello_ltx::DirectFileSystem;
        // Reading a directory as a file returns an I/O error -> ReadError (retryable).
        assert!(matches!(
            wal_segment_max_seq(&fs, dir.path()),
            WalSegmentScan::ReadError
        ));
        // A file with invalid magic -> Corrupt (retained without rescanning).
        let corrupt_path = dir.path().join("seg-00000001.wal");
        std::fs::write(&corrupt_path, b"BAD!1234").expect("write corrupt");
        assert!(matches!(
            wal_segment_max_seq(&fs, &corrupt_path),
            WalSegmentScan::Corrupt
        ));
    }

    #[test]
    fn evict_closed_session_caches_reclaims_writers_guards_and_logs_while_locked() {
        let rt = crate::asyncrt::shared_test_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().expect("tempdir");
            let store = FollowerStore::new(dir.path(), None, "n0");
            let leader = "node-closed/gen-1";
            // Populate guard, wal_writer, synced_namespaces, and logs cache.
            let guard = store.guard(leader);
            let _held = guard.lock().await;
            let _writer = store.wal_writer(leader);
            store
                .synced_namespaces
                .lock()
                .unwrap()
                .insert(leader.to_string());
            store.logs.lock().unwrap().insert(
                leader.to_string(),
                LoadedFollowerState {
                    state: FollowerState {
                        fragment_epoch: 1,
                        base: 5,
                        end: 5,
                        sealed_to: 1,
                    },
                    disk_recovery_gap: None,
                },
            );
            // If another caller holds a clone of `guard`, guards/logs stay intact.
            let peer_ref = store.guard(leader);
            store.evict_closed_session_caches(leader, &guard);
            assert!(!store.wal_writers.lock().unwrap().contains_key(leader));
            assert!(!store.synced_namespaces.lock().unwrap().contains(leader));
            assert!(store.guards.lock().unwrap().contains_key(leader));
            assert!(store.logs.lock().unwrap().contains_key(leader));
            drop(peer_ref);

            // Once no other caller references `guard`, calling while holding
            // `_held` evicts guards and logs too (strong count == 2).
            store.evict_closed_session_caches(leader, &guard);
            assert!(!store.guards.lock().unwrap().contains_key(leader));
            assert!(!store.logs.lock().unwrap().contains_key(leader));
            drop(_held);
        });
    }
}

#[cfg(test)]
mod log_wire_cell_tests {
    use super::*;

    fn decode_cell(cell: &str) -> anyhow::Result<Entry> {
        let mut out = Vec::new();
        encode_entry(
            &Entry {
                seq: 1,
                cell: cell.to_string(),
                cell_epoch: 1,
                txid: 1,
                bytes: vec![1],
            },
            &mut out,
        );
        decode_entry(&mut &out[..])
    }

    /// The tail reply crosses as an unauthenticated body, so entry cell
    /// names are fenced at decode: plain scopes and the `/facets/<hex>`
    /// streams facets build pass, everything else is refused before its
    /// bytes can land in `cells/<cell>/` during recovery.
    #[test]
    fn entry_decode_fences_cell_scopes() {
        for cell in [
            "Class:instance",
            "bare-instance",
            "Class:instance/facets/0123456789abcdef0123456789abcdef",
            "Class:instance/facets/0123456789abcdef0123456789abcdef/facets/abcdef0123456789abcdef0123456789",
        ] {
            assert!(
                decode_cell(cell).is_ok(),
                "{cell:?} is a real cell form and must decode"
            );
        }
        for cell in [
            "",
            ".",
            "..",
            "../evil",
            "a/b",
            "Class:instance/",
            "/facets/0123456789abcdef0123456789abcdef",
            "Class:instance/facets/short",
            "Class:instance/facets/0123456789abcdef0123456789abcdeg",
            "Class:instance/facets/0123456789abcdef0123456789abcdef/evil",
            "Class:instance/facets/",
        ] {
            assert!(
                decode_cell(cell).is_err(),
                "{cell:?} is not a cell and must be refused"
            );
        }
    }
}
