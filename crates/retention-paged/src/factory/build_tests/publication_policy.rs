use super::*;

#[derive(Debug)]
struct QuotedStore<'a> {
    inner: &'a dyn ArtifactStore,
    memory: &'a SharedMemoryBudget,
    quote: AtomicUsize,
    queries: AtomicUsize,
    immediate: AtomicUsize,
    batched: AtomicUsize,
}

impl ArtifactStore for QuotedStore<'_> {
    fn publish(
        &self,
        _: ArtifactManifestSeed,
        _: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest> {
        unreachable!()
    }
    fn open(&self, _: &ArtifactKey, _: &Digest) -> Result<ArtifactSnapshot> {
        unreachable!()
    }
    fn contains(&self, key: &ArtifactKey) -> Result<bool> {
        self.inner.contains(key)
    }
    fn quarantine(&self, _: &ArtifactKey, _: &str) -> Result<ArtifactQuarantineReceipt> {
        unreachable!()
    }
    fn sweep_quarantine(&self, _: u64, _: u32) -> Result<ArtifactSweepReport> {
        unreachable!()
    }
    fn publish_workspace(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        self.immediate.fetch_add(1, Ordering::SeqCst);
        self.inner.publish_workspace(seed, producer)
    }
    fn workspace_sync_memory_bytes(&self, _: ArtifactWorkspacePlan, _: usize) -> Result<usize> {
        self.queries.fetch_add(1, Ordering::SeqCst);
        Ok(self.quote.load(Ordering::SeqCst))
    }
    fn publish_workspace_with_sync(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        memory: &SharedMemoryBudget,
        participants: usize,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        assert!(memory.shares_account(self.memory));
        self.batched.fetch_add(1, Ordering::SeqCst);
        self.inner
            .publish_workspace_with_sync(seed, producer, memory, participants)
    }
    fn open_range(&self, key: &ArtifactKey, digest: &Digest) -> Result<ArtifactRangeSnapshot> {
        self.inner.open_range(key, digest)
    }
}

fn store(fixture: &Fixture, quote: usize) -> QuotedStore<'_> {
    QuotedStore {
        inner: &fixture.store.inner,
        memory: &fixture.memory,
        quote: AtomicUsize::new(quote),
        queries: AtomicUsize::new(0),
        immediate: AtomicUsize::new(0),
        batched: AtomicUsize::new(0),
    }
}

fn operation(fixture: &Fixture) -> cognivium_resource_governor::DeviceIoScopedOperation {
    fixture
        .governor
        .observe_scoped_operation(
            &fixture.memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 512 * 1024 * 1024,
                maximum_metadata_operations: 100_000,
            },
            fixture.deadline,
        )
        .unwrap()
}

fn final_open_peak(fixture: &Fixture) -> u64 {
    fixture
        .registry
        .prepare_open(RetentionOpenRequest {
            descriptor: &fixture.descriptor,
            provider_config: &fixture.wire,
            base_seq: fixture.seed.watermark.base_seq,
            delta: super::super::tests::delta(),
            deadline: fixture.deadline,
        })
        .unwrap()
        .plan()
        .memory
        .aggregate_peak()
        .unwrap() as u64
}

#[test]
fn bound_policy_real_four_tables_empty_and_external_runs_use_original_account_and_frozen_peak() {
    for (empty, external) in [(true, false), (false, false), (false, true)] {
        for participants in [1, 4, 8] {
            let fixture = Fixture::with_sort_mode(empty, 64 * 1024 * 1024, external);
            let io = operation(&fixture);
            let prepared = io.run(|| fixture.prepare()).unwrap();
            let base = prepared.plan().clone();
            let open_peak = final_open_peak(&fixture);
            let extra = fixture
                .store
                .inner
                .workspace_sync_memory_bytes(base.workspace, participants)
                .unwrap();
            let store = store(&fixture, extra);
            let bound = prepared
                .bind_publication(&store, RetentionPublicationPolicy::Batched { participants })
                .unwrap();
            assert_eq!(bound.additional_memory_bytes(), extra);
            assert_eq!(
                bound.plan().maximum_operation_memory_bytes,
                (base.maximum_operation_memory_bytes + extra as u64).max(open_peak)
            );
            assert_eq!(bound.plan().workspace, base.workspace);
            let candidate = io.run(|| bound.publish_and_open()).unwrap();
            assert!(candidate.opened().verification.full_artifact);
            assert_eq!(candidate.proof().authority, fixture.source.authority);
            assert_eq!(candidate.manifest().body.files.len(), 8);
            assert_eq!(store.batched.load(Ordering::SeqCst), 1);
            assert_eq!(store.immediate.load(Ordering::SeqCst), 0);
            assert_eq!(store.queries.load(Ordering::SeqCst), 2);
            let receipt = io.seal().unwrap();
            assert!(receipt.metadata_operations >= 8);
            assert!(receipt.metadata_operations <= 100_000);
            assert_eq!(receipt.completed_unclassified_bytes, 0);
            // Short reads and the EOF probe spend admission without completing
            // that many bytes. Completion is classified; admission is bounded.
            assert!(receipt.admitted_data_bytes >= receipt.completed_data_bytes);
            assert!(receipt.admitted_data_bytes <= 512 * 1024 * 1024);
            assert!(receipt.completed_read_bytes > 0);
            assert!(receipt.completed_write_bytes >= candidate.manifest().body.total_bytes);
            assert_eq!(
                receipt.completed_data_bytes,
                receipt.completed_read_bytes + receipt.completed_write_bytes
            );
            assert_eq!(receipt.failed_operations, 0);
            assert_eq!(receipt.cancelled_operations, 0);
            let memory = fixture.memory.clone();
            drop(candidate);
            drop(io);
            drop(fixture);
            assert_eq!(memory.usage().used, 0);
        }
    }
}

#[test]
fn immediate_binding_preserves_original_plan_and_does_not_query_batched_spi() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let prepared = fixture.prepare().unwrap();
    let base = prepared.plan().clone();
    let store = store(&fixture, usize::MAX);
    let bound = prepared
        .bind_publication(&store, RetentionPublicationPolicy::Immediate)
        .unwrap();
    assert_eq!(bound.plan(), &base);
    assert_eq!(bound.additional_memory_bytes(), 0);
    let candidate = bound.publish_and_open().unwrap();
    assert!(candidate.opened().verification.full_artifact);
    assert_eq!(store.queries.load(Ordering::SeqCst), 0);
    assert_eq!(store.immediate.load(Ordering::SeqCst), 1);
    assert_eq!(store.batched.load(Ordering::SeqCst), 0);
}

#[test]
fn invalid_unknown_zero_overflow_and_original_operation_limit_refuse_before_publication() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    for participants in [0, 9, usize::MAX] {
        assert!(
            fixture
                .prepare()
                .unwrap()
                .bind_publication(
                    &fixture.store.inner,
                    RetentionPublicationPolicy::Batched { participants }
                )
                .is_err()
        );
    }
    assert_eq!(
        fixture
            .prepare()
            .unwrap()
            .bind_publication(
                &fixture.store,
                RetentionPublicationPolicy::Batched { participants: 4 }
            )
            .unwrap_err()
            .code,
        "ARTIFACT_WORKSPACE_SYNC_UNSUPPORTED"
    );
    for quote in [0, usize::MAX] {
        let store = store(&fixture, quote);
        assert!(
            fixture
                .prepare()
                .unwrap()
                .bind_publication(
                    &store,
                    RetentionPublicationPolicy::Batched { participants: 4 }
                )
                .is_err()
        );
        assert_eq!(store.batched.load(Ordering::SeqCst), 0);
    }
    let prepared = fixture.prepare().unwrap();
    let base = prepared
        .plan()
        .maximum_operation_memory_bytes
        .max(final_open_peak(&fixture));
    drop(prepared);
    let mut request = fixture.request();
    request.limits.maximum_operation_memory_bytes = base;
    let prepared = fixture
        .registry
        .prepare_build(request, fixture.verification.clone())
        .unwrap();
    // This valid quote deliberately exceeds the original, valid default peak.
    // A smaller real store fee can be hidden beneath the final-open peak.
    let store = store(&fixture, usize::try_from(base).unwrap());
    assert_eq!(
        prepared
            .bind_publication(
                &store,
                RetentionPublicationPolicy::Batched { participants: 4 }
            )
            .unwrap_err()
            .code,
        "RETENTION_OPEN_LIMIT"
    );
    assert_eq!(store.batched.load(Ordering::SeqCst), 0);
    assert!(!fixture.store.inner.contains(&fixture.seed.key).unwrap());
}

#[test]
fn quote_drift_refuses_publish_and_recovery_before_source_replay_or_store_action() {
    for recovery in [false, true] {
        let fixture = Fixture::new(false, 64 * 1024 * 1024);
        let prepared = fixture.prepare().unwrap();
        let extra = fixture
            .store
            .inner
            .workspace_sync_memory_bytes(prepared.plan().workspace, 4)
            .unwrap();
        let store = store(&fixture, extra);
        let bound = prepared
            .bind_publication(
                &store,
                RetentionPublicationPolicy::Batched { participants: 4 },
            )
            .unwrap();
        let scans = fixture.source.calls.load(Ordering::SeqCst);
        store.quote.store(extra + 1, Ordering::SeqCst);
        let error = if recovery {
            bound.quarantine_interrupted_publication().unwrap_err()
        } else {
            bound.publish_and_open().unwrap_err()
        };
        assert_eq!(error.code, "RETENTION_OPEN_CONTRACT");
        assert_eq!(fixture.source.calls.load(Ordering::SeqCst), scans);
        assert_eq!(store.batched.load(Ordering::SeqCst), 0);
        assert!(!fixture.store.inner.contains(&fixture.seed.key).unwrap());
    }
}

#[test]
fn original_parent_competition_and_missing_write_scope_never_return_verified_candidate() {
    for at_execution in [false, true] {
        let fixture = Fixture::new(false, 64 * 1024 * 1024);
        let mut prepared = Some(fixture.prepare().unwrap());
        let bound = if at_execution {
            Some(
                prepared
                    .take()
                    .unwrap()
                    .bind_publication(
                        &fixture.store.inner,
                        RetentionPublicationPolicy::Batched { participants: 4 },
                    )
                    .unwrap(),
            )
        } else {
            None
        };
        let free = fixture.memory.usage().limit - fixture.memory.usage().used;
        let held = fixture.memory.reserve(free - 1).unwrap();
        let result = if let Some(bound) = bound {
            bound.publish_and_open().map(|_| ())
        } else {
            prepared
                .take()
                .unwrap()
                .bind_publication(
                    &fixture.store.inner,
                    RetentionPublicationPolicy::Batched { participants: 4 },
                )
                .map(|_| ())
        };
        assert!(result.is_err());
        assert!(!fixture.store.inner.contains(&fixture.seed.key).unwrap());
        drop(held);
    }
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let bound = fixture
        .prepare()
        .unwrap()
        .bind_publication(
            &fixture.store.inner,
            RetentionPublicationPolicy::Batched { participants: 4 },
        )
        .unwrap();
    assert_eq!(
        bound.publish_and_open().unwrap_err().code,
        "IO_OPERATION_REQUIRED"
    );
    assert!(!fixture.store.inner.contains(&fixture.seed.key).unwrap());
}
