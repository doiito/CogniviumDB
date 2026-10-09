use super::*;
use cognivium_common::{Result as CommonResult, StableError};
use cognivium_index_api::{
    ArtifactManifest, ArtifactQuarantineReceipt, ArtifactRangeSnapshot, ArtifactSnapshot,
    ArtifactStore, ArtifactSweepReport,
};
use std::sync::atomic::{AtomicUsize, Ordering};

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
