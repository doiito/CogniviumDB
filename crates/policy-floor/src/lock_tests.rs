use super::*;
use crate::tests::{fixture, open, until};

#[test]
fn published_snapshot_reads_do_not_queue_behind_refresh_writer() {
    let (_temp, db, source) = fixture();
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let provider = PrivateFilePolicyFloors::open(
        &source,
        &db,
        "control-a",
        memory.clone(),
        MAXIMUM_FRESHNESS,
        until(),
    )
    .unwrap();
    let pinned = provider.state.load_full().unwrap();
    let original_expiry = pinned.expires;
    let one_snapshot = memory.usage().used;
    provider.refresh(until()).unwrap();
    let current = provider.current_floor("tenant-a", until()).unwrap();
    assert!(current.valid_until > original_expiry);
    assert_eq!(current.catalog_generation, pinned.catalog.generation);
    assert_eq!(
        memory.usage().used,
        one_snapshot + crate::manifest::RETAINED_BYTES
    );
    drop(pinned);
    assert_eq!(memory.usage().used, one_snapshot);

    // Writers remain non-queuing, while readers never depend on the writer gate.
    let gate = provider.reload.lock().unwrap();
    assert_eq!(provider.refresh(until()), Err(FloorError::Busy));
    provider.current_floor("tenant-a", until()).unwrap();
    drop(gate);
}

#[test]
fn poisoned_refresh_and_exhausted_epochs_fail_closed() {
    let (_temp, db, source) = fixture();
    let provider = open(&source, &db);
    let _panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = provider.reload.lock().unwrap();
        panic!("injected control-loop panic");
    }));
    assert_eq!(provider.refresh(until()), Err(FloorError::Unavailable));
    assert_eq!(
        provider.current_floor("tenant-a", until()),
        Err(FloorError::Unavailable)
    );
    let provider = open(&source, &db);
    provider
        .invalidations
        .store(u64::MAX - 1, Ordering::Release);
    provider.invalidate();
    assert_eq!(provider.refresh(until()), Err(FloorError::Unavailable));
    assert_eq!(
        provider.current_floor("tenant-a", until()),
        Err(FloorError::Unavailable)
    );
}
