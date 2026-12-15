//! Actual Root producers under nonempty logical leases, including WAL reentry.
use super::kms::observe_wal_control;
use super::storage_pressure::RetainedFixture;
use super::*;
use crate::model::IndexReclaimRequest;
use cognivium_index_catalog::IndexArtifactSnapshot;
use std::sync::atomic::AtomicUsize;

fn id() -> IndexId {
    IndexId::parse("claim-fulltext").unwrap()
}
fn capture(f: &ReencryptionRuntimeFixture) -> Result<IndexArtifactSnapshot> {
    f.runtime.capture_index_artifact_snapshot_for_test(
        &f.catalog_memory,
        Deadline::after(Duration::from_secs(30)),
    )
}
fn wal_calls(f: &ReencryptionRuntimeFixture) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    observe_wal_control(
        &f.provider,
        Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    );
    count
}
fn blocked<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "INDEX_ARTIFACT_SNAPSHOT_BUSY"),
        "{result:?}"
    );
}
fn digests(f: &ReencryptionRuntimeFixture) -> (Digest, Digest) {
    f.runtime
        .index_artifact_digests_for_test(&id(), f.target_generation)
        .unwrap()
}
fn assert_original(
    f: &ReencryptionRuntimeFixture,
    head: u64,
    original: &(Digest, Digest),
    active: &Arc<dyn MutableIndex>,
) {
    assert_eq!(f.runtime.heads().unwrap(), (head, head, head));
    assert!(!f.runtime.test_publication_fenced_even_if_engine_poisoned());
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(&digests(f), original);
    let current = f.runtime.active_index_for_test(&id()).unwrap().unwrap();
    assert!(Arc::ptr_eq(active, &current));
}
fn reclaim_request() -> IndexReclaimRequest {
    IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 1,
        quarantine_grace_seconds: 3600,
    }
}
fn reclaim(f: &ReencryptionRuntimeFixture) -> Result<crate::model::IndexReclaimResponse> {
    f.runtime.reclaim_index_generations(
        "system",
        id().as_str(),
        "owned-catalog-snapshot-reclamation",
        &reclaim_request(),
    )
}

fn rotation_fixture(layout: ReencryptionTarget) -> RetainedFixture {
    let f = RetainedFixture::new(reencryption_runtime_fixture_with_wal(
        layout,
        false,
        crate::engine::DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
        Some(1024),
    ));
    // Existing WAL-boundary fixtures fill the fresh authenticated writer so
    // the next real record requires rotation and its actual KMS preparation.
    let head = f.runtime.heads().unwrap().0;
    let mut input = crate::engine::tests::input();
    input.text = "actual Catalog snapshot WAL rotation predecessor ".repeat(128);
    assert_eq!(
        f.runtime
            .ingest("snapshot-predecessor", "fill-current", input)
            .unwrap()
            .commit_seq,
        head + 1
    );
    f
}

#[test]
fn captured_ready_active_retired_bindings_reject_rebind_before_wal_until_last_clone() {
    for (layout, lifecycle, replaces) in [
        (ReencryptionTarget::Ready, LifecycleState::Ready, false),
        (ReencryptionTarget::Active, LifecycleState::Active, true),
        (ReencryptionTarget::Retired, LifecycleState::Retired, false),
    ] {
        let f = RetainedFixture::new(reencryption_runtime_fixture_for(layout));
        let head = f.runtime.heads().unwrap().0;
        let active = f.runtime.active_index_for_test(&id()).unwrap().unwrap();
        let original = digests(&f);
        let calls = wal_calls(&f);
        let snapshot = capture(&f).unwrap();
        assert!(!snapshot.bindings().is_empty());
        let binding = snapshot
            .bindings()
            .iter()
            .find(|b| b.index_id() == &id() && b.generation() == f.target_generation)
            .unwrap();
        assert_eq!(binding.lifecycle(), lifecycle);
        assert_eq!(
            binding.encryption().unwrap().encrypted_manifest_digest,
            original.1
        );
        let clone = snapshot.clone();
        blocked(
            f.runtime
                .reencrypt_index_generation_once(&id(), f.target_generation),
        );
        assert_original(&f, head, &original, &active);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        drop(snapshot);
        blocked(
            f.runtime
                .reencrypt_index_generation_once(&id(), f.target_generation),
        );
        assert_original(&f, head, &original, &active);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        drop(clone);
        let response = f
            .runtime
            .reencrypt_index_generation_once(&id(), f.target_generation)
            .unwrap();
        assert!(response.migrated);
        assert_eq!(response.active_handle_replaced, replaces);
        assert_eq!(response.commit_seq, Some(head + 1));
        assert_ne!(digests(&f).1, original.1);
        assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
        assert!(!f.runtime.test_publication_fenced_even_if_engine_poisoned());
    }
}

#[test]
fn captured_retired_binding_rejects_reclamation_before_wal_until_last_clone() {
    let f = RetainedFixture::new(reencryption_runtime_fixture_for(
        ReencryptionTarget::Retired,
    ));
    let head = f.runtime.heads().unwrap().0;
    let active = f.runtime.active_index_for_test(&id()).unwrap().unwrap();
    let original = digests(&f);
    let calls = wal_calls(&f);
    let snapshot = capture(&f).unwrap();
    assert!(
        snapshot
            .bindings()
            .iter()
            .any(|b| b.generation() == f.target_generation
                && b.lifecycle() == LifecycleState::Retired)
    );
    let clone = snapshot.clone();
    blocked(reclaim(&f));
    assert_original(&f, head, &original, &active);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(quarantine_count(f.directory.path()), 0);
    drop(snapshot);
    blocked(reclaim(&f));
    assert_original(&f, head, &original, &active);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(clone);
    let response = reclaim(&f).unwrap();
    assert_eq!(response.transaction.commit_seq, head + 1);
    assert_eq!(response.reclaimed_generations, [f.target_generation.0]);
    assert_eq!(response.physical_pending, 0);
    assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
    assert!(!f.runtime.test_publication_fenced_even_if_engine_poisoned());
}

type CapturedWindow = Arc<std::sync::Mutex<Option<Result<IndexArtifactSnapshot>>>>;

fn capture_at_first_wal_phase(f: &ReencryptionRuntimeFixture) -> CapturedWindow {
    let captured = Arc::new(std::sync::Mutex::new(None));
    let observed = captured.clone();
    let runtime = Arc::downgrade(&f.runtime);
    let memory = f.catalog_memory.clone();
    let calls = AtomicUsize::new(0);
    observe_wal_control(
        &f.provider,
        Arc::new(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                // This actual provider invocation cannot return before capture.
                // try_lock proves Engine was released; the external holder keeps
                // the lease alive across the resumed real producer's final check.
                // Weak avoids a provider -> runtime -> provider ownership cycle.
                let snapshot = runtime
                    .upgrade()
                    .ok_or(Error::NotFound)
                    .and_then(|runtime| {
                        runtime.capture_index_artifact_snapshot_for_test(
                            &memory,
                            Deadline::after(Duration::from_secs(30)),
                        )
                    });
                *observed.lock().unwrap() = Some(snapshot);
            }
            Ok(())
        }),
    );
    captured
}

fn take_capture(
    f: &ReencryptionRuntimeFixture,
    captured: &CapturedWindow,
) -> IndexArtifactSnapshot {
    // Drop hooks before any assertion or snapshot release. Missing callbacks
    // fail the test; no synthetic success or phase timing threshold is used.
    observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
    captured
        .lock()
        .unwrap()
        .take()
        .expect("actual WAL preparation phase must capture a snapshot")
        .unwrap()
}

#[test]
fn snapshot_captured_in_actual_rebinding_wal_window_rejects_final_commit_without_fencing() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for layout in [
        ReencryptionTarget::Ready,
        ReencryptionTarget::Active,
        ReencryptionTarget::Retired,
    ] {
        let f = rotation_fixture(layout);
        let head = f.runtime.heads().unwrap().0;
        let active = f.runtime.active_index_for_test(&id()).unwrap().unwrap();
        let original = digests(&f);
        let captured = capture_at_first_wal_phase(&f);
        let runtime = f.runtime.clone();
        let generation = f.target_generation;
        let worker =
            std::thread::spawn(move || runtime.reencrypt_index_generation_once(&id(), generation));
        let result = worker.join().unwrap();
        let snapshot = take_capture(&f, &captured);
        assert!(!snapshot.bindings().is_empty());
        blocked(result);
        assert_original(&f, head, &original, &active);
        drop(snapshot);
        let response = f
            .runtime
            .reencrypt_index_generation_once(&id(), generation)
            .unwrap();
        assert!(response.migrated);
        assert_eq!(response.commit_seq, Some(head + 1));
        assert!(!f.runtime.test_publication_fenced_even_if_engine_poisoned());
    }
}

#[test]
fn snapshot_captured_in_actual_reclamation_wal_window_rejects_final_commit_without_fencing() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = rotation_fixture(ReencryptionTarget::Retired);
    let head = f.runtime.heads().unwrap().0;
    let active = f.runtime.active_index_for_test(&id()).unwrap().unwrap();
    let original = digests(&f);
    let captured = capture_at_first_wal_phase(&f);
    let runtime = f.runtime.clone();
    let worker = std::thread::spawn(move || {
        runtime.reclaim_index_generations(
            "system",
            id().as_str(),
            "owned-catalog-snapshot-reclamation",
            &reclaim_request(),
        )
    });
    let result = worker.join().unwrap();
    let snapshot = take_capture(&f, &captured);
    assert!(
        snapshot
            .bindings()
            .iter()
            .any(|b| b.lifecycle() == LifecycleState::Retired)
    );
    blocked(result);
    assert_original(&f, head, &original, &active);
    assert_eq!(quarantine_count(f.directory.path()), 0);
    drop(snapshot);
    let response = reclaim(&f).unwrap();
    assert_eq!(response.transaction.commit_seq, head + 1);
    assert_eq!(response.reclaimed_generations, [f.target_generation.0]);
    assert_eq!(response.physical_pending, 0);
    assert!(!f.runtime.test_publication_fenced_even_if_engine_poisoned());
}
