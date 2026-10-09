use super::*;
use cognivium_common::{Result as CommonResult, StableError};
use cognivium_index_api::{
    ArtifactManifest, ArtifactQuarantineReceipt, ArtifactRangeSnapshot, ArtifactSnapshot,
    ArtifactStore, ArtifactSweepReport,
};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture {
    db: Database,
    runtime: ActiveRetentionRuntime,
    memory: SharedMemoryBudget,
    active: RetentionGenerationRecord,
    _root: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let root = persistent_directory();
        let mut config = crate::engine::test_config::bounded_database_fixture(root.path());
        config.index_artifact_emergency_reserve_bytes = 0;
        let db = Database::open(config).unwrap();
        db.upsert_resource("tenant", "seed", &artifact_request("original", 5000))
            .unwrap();
        let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
        let registry = candidate_open::registry(&db, &memory);
        let ready = candidate_open::build_ready(&db, &registry, 7);
        db.upsert_resource("tenant", "later", &artifact_request("later", 6000))
            .unwrap();
        let catalog = RetentionCatalog::default();
        catalog.publish_ready(ready).unwrap();
        catalog
            .activate(Generation(7), None, CommitSeq(2), CommitSeq(2))
            .unwrap();
        Self {
            runtime: ActiveRetentionRuntime::new(RetentionRuntimeConfig::default(), registry)
                .unwrap(),
            active: catalog.active().unwrap().unwrap(),
            db,
            memory,
            _root: root,
        }
    }

    fn restore(&self) -> Arc<dyn cognivium_retention_api::delta::RetentionMutableProvider> {
        self.runtime
            .restore_active_snapshot(
                Some(self.active.clone()),
                CommitSeq(2),
                &self.db.artifact_store,
                &self.db.storage,
                || Ok((Some(self.active.clone()), CommitSeq(2))),
            )
            .unwrap()
            .unwrap()
    }
}

#[derive(Debug)]
struct BlockingRangeStore {
    calls: AtomicUsize,
    entered: Barrier,
    release: Barrier,
}

impl BlockingRangeStore {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            entered: Barrier::new(2),
            release: Barrier::new(2),
        }
    }
}

impl ArtifactStore for BlockingRangeStore {
    fn publish(
        &self,
        _: ArtifactManifestSeed,
        _: BTreeMap<String, Vec<u8>>,
    ) -> CommonResult<ArtifactManifest> {
        panic!("admission must not publish")
    }

    fn open(&self, _: &ArtifactKey, _: &Digest) -> CommonResult<ArtifactSnapshot> {
        panic!("admission must not buffered-open")
    }

    fn open_range(&self, _: &ArtifactKey, _: &Digest) -> CommonResult<ArtifactRangeSnapshot> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
            self.entered.wait();
            self.release.wait();
        }
        Err(StableError::new(
            "TEST_RANGE_FAILURE",
            "injected range error",
        ))
    }

    fn contains(&self, _: &ArtifactKey) -> CommonResult<bool> {
        panic!("admission must not check presence")
    }

    fn quarantine(&self, _: &ArtifactKey, _: &str) -> CommonResult<ArtifactQuarantineReceipt> {
        panic!("admission must not quarantine")
    }

    fn sweep_quarantine(&self, _: u64, _: u32) -> CommonResult<ArtifactSweepReport> {
        panic!("admission must not sweep")
    }
}

#[test]
fn competing_runtime_open_is_busy_before_second_io_or_attempt_mutation() {
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = runtime(&memory);
    let baseline_memory = memory.usage().used;
    let catalog = active_catalog(PageCodecKey::raw());
    let store = BlockingRangeStore::new();
    let (first, second, before, after, calls) = std::thread::scope(|threads| {
        let first = threads
            .spawn(|| runtime.restore_active(&catalog, CommitSeq(2), &store, &NeverAuthority));
        store.entered.wait();
        let before = runtime.snapshot().unwrap();
        let second = runtime.restore_active(&catalog, CommitSeq(2), &store, &NeverAuthority);
        let after = runtime.snapshot().unwrap();
        let calls = store.calls.load(Ordering::Relaxed);
        // Always release/join before assertions, including the baseline failure.
        store.release.wait();
        (first.join().unwrap(), second, before, after, calls)
    });
    assert!(matches!(first, Err(crate::Error::Corruption { .. })));
    assert!(
        matches!(second, Err(crate::Error::Backpressure { ref code, .. }) if code == "RETENTION_OPERATION_BUSY"),
        "second open result: {second:?}"
    );
    assert_eq!(before, after);
    assert_eq!(calls, 1);
    assert_eq!(before.opening_attempt, Some(1));
    assert_eq!(
        runtime.snapshot().unwrap().phase,
        super::super::RetentionRuntimePhase::Unavailable
    );
    assert_eq!(memory.usage().used, baseline_memory);
    // The failed first owner must release admission for a fresh attempt.
    assert!(matches!(
        runtime.restore_active(&catalog, CommitSeq(2), &store, &NeverAuthority),
        Err(crate::Error::Corruption { .. })
    ));
    assert_eq!(store.calls.load(Ordering::Relaxed), 2);
    drop(runtime);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn revalidation_error_clears_opening_preserves_error_and_allows_retry() {
    let fixture = Fixture::new();
    let baseline_memory = fixture.memory.usage().used;
    let before_io = fixture.db.artifact_store.range_read_snapshot();
    let result = fixture.runtime.restore_active_snapshot(
        Some(fixture.active.clone()),
        CommitSeq(2),
        &fixture.db.artifact_store,
        &fixture.db.storage,
        || {
            Err(crate::Error::CodedConflict {
                code: "TEST_REVALIDATE".into(),
                message: "injected revalidation failure".into(),
            })
        },
    );
    assert!(matches!(result, Err(crate::Error::CodedConflict { .. })));
    assert_ne!(fixture.db.artifact_store.range_read_snapshot(), before_io);
    let snapshot = fixture.runtime.snapshot().unwrap();
    assert_eq!(
        snapshot.phase,
        super::super::RetentionRuntimePhase::Unavailable
    );
    assert_eq!(snapshot.opening_attempt, None);
    assert_eq!(snapshot.last_error_code.as_deref(), Some("TEST_REVALIDATE"));
    assert!(fixture.runtime.read_status().unwrap().has_error);
    assert_eq!(fixture.memory.usage().used, baseline_memory);
    drop(fixture.restore());
    let snapshot = fixture.runtime.snapshot().unwrap();
    assert_eq!(snapshot.phase, super::super::RetentionRuntimePhase::Active);
    assert_eq!(snapshot.last_error_code, None);
    let memory = fixture.memory.clone();
    drop(fixture);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn revalidation_unwind_clears_opening_and_reports_abort_without_poisoning() {
    let fixture = Fixture::new();
    let baseline_memory = fixture.memory.usage().used;
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            fixture.runtime.restore_active_snapshot(
                Some(fixture.active.clone()),
                CommitSeq(2),
                &fixture.db.artifact_store,
                &fixture.db.storage,
                || panic!("injected revalidation unwind"),
            )
        }))
        .is_err()
    );
    let snapshot = fixture.runtime.snapshot().unwrap();
    assert_eq!(
        snapshot.phase,
        super::super::RetentionRuntimePhase::Unavailable
    );
    assert_eq!(snapshot.opening_attempt, None);
    assert_eq!(
        snapshot.last_error_code.as_deref(),
        Some("RETENTION_RUNTIME_OPEN_ABORTED")
    );
    assert!(fixture.runtime.read_status().unwrap().has_error);
    assert_eq!(fixture.memory.usage().used, baseline_memory);
    drop(fixture.restore());
    assert!(!fixture.runtime.read_status().unwrap().has_error);
    let memory = fixture.memory.clone();
    drop(fixture);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn installed_exact_reuse_and_queries_bypass_held_expensive_operation_permit() {
    let fixture = Fixture::new();
    let installed = fixture.restore();
    let before_io = fixture.db.artifact_store.range_read_snapshot();
    let before_runtime = fixture.runtime.snapshot().unwrap();
    let before_memory = fixture.memory.usage().used;
    let permit = fixture.runtime.try_admit_operation().unwrap();
    let reused = fixture
        .runtime
        .restore_active_snapshot(
            Some(fixture.active.clone()),
            CommitSeq(2),
            &fixture.db.artifact_store,
            &NeverAuthority,
            || panic!("exact reuse must not revalidate or reopen"),
        )
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&installed, &reused));
    assert_eq!(fixture.db.artifact_store.range_read_snapshot(), before_io);
    assert!(Arc::ptr_eq(
        &installed,
        &fixture.runtime.active_provider_at(CommitSeq(2)).unwrap()
    ));
    let mut work = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    let due = reused
        .due_artifacts(
            &TenantId::parse("tenant").unwrap(),
            6000,
            None,
            10,
            &mut work,
        )
        .unwrap();
    assert_eq!(due.len(), 2);
    assert_eq!(fixture.runtime.snapshot().unwrap(), before_runtime);
    assert_eq!(fixture.memory.usage().used, before_memory);
    drop(permit);
    drop(reused);
    drop(installed);
    let memory = fixture.memory.clone();
    drop(fixture);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn replacement_error_and_unwind_preserve_previous_installed_provider() {
    let fixture = Fixture::new();
    let installed = fixture.restore();
    fixture
        .db
        .upsert_resource("tenant", "third", &artifact_request("third", 7000))
        .unwrap();
    let baseline_memory = fixture.memory.usage().used;
    for unwind in [false, true] {
        let result = catch_unwind(AssertUnwindSafe(|| {
            fixture.runtime.restore_active_snapshot(
                Some(fixture.active.clone()),
                CommitSeq(3),
                &fixture.db.artifact_store,
                &fixture.db.storage,
                || {
                    if unwind {
                        panic!("injected replacement unwind");
                    } else {
                        Err(crate::Error::NotFound)
                    }
                },
            )
        }));
        if unwind {
            assert!(result.is_err());
        } else {
            assert!(matches!(result.unwrap(), Err(crate::Error::NotFound)));
        }
        let snapshot = fixture.runtime.snapshot().unwrap();
        assert_eq!(snapshot.phase, super::super::RetentionRuntimePhase::Active);
        assert_eq!(snapshot.durable_head, Some(2));
        assert_eq!(snapshot.opening_attempt, None);
        assert!(Arc::ptr_eq(
            &installed,
            &fixture.runtime.active_provider_at(CommitSeq(2)).unwrap()
        ));
        assert_eq!(fixture.memory.usage().used, baseline_memory);
    }
    let new = fixture
        .runtime
        .restore_active_snapshot(
            Some(fixture.active.clone()),
            CommitSeq(3),
            &fixture.db.artifact_store,
            &fixture.db.storage,
            || Ok((Some(fixture.active.clone()), CommitSeq(3))),
        )
        .unwrap()
        .unwrap();
    assert!(!Arc::ptr_eq(&installed, &new));
    assert_eq!(new.watermark().delta_seq, CommitSeq(3));
    drop(new);
    drop(installed);
    let memory = fixture.memory.clone();
    drop(fixture);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn absent_active_is_lightweight_and_does_not_steal_held_permit() {
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = runtime(&memory);
    let permit = runtime.try_admit_operation().unwrap();
    let store = BlockingRangeStore::new();
    assert!(
        runtime
            .restore_active(
                &RetentionCatalog::default(),
                CommitSeq(0),
                &store,
                &NeverAuthority
            )
            .unwrap()
            .is_none()
    );
    assert!(
        matches!(runtime.try_admit_operation(), Err(crate::Error::Backpressure { ref code, .. }) if code == "RETENTION_OPERATION_BUSY")
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    drop(permit);
    drop(runtime.try_admit_operation().unwrap());
}
