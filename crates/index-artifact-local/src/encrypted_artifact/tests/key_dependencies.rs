use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::time::Duration;

fn run(
    check: impl FnOnce(&EncryptedLocalArtifactStore, &EncryptedArtifactPhysicalBinding, &Provider),
) {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        directory.path(),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ArtifactLoadMemory::new(memory.clone()),
        memory,
        provider.clone(),
        root_config(),
    )
    .unwrap()
    .with_capacity_emergency_reserve_bytes(0);
    let owner = store
        .publish_buffered_for_catalog(
            seed(),
            BTreeMap::from([
                ("audit-one.bin".into(), vec![17; 513]),
                ("audit-two.bin".into(), vec![19; 257]),
            ]),
        )
        .unwrap();
    let physical = EncryptedArtifactPhysicalBinding::new(
        owner.receipt().format_version(),
        owner.receipt().encrypted_manifest_digest().clone(),
    )
    .unwrap();
    // Preserve the genuine receipt's files as the immutable reader fixture.
    owner.begin_catalog_commit();
    let result = catch_unwind(AssertUnwindSafe(|| check(&store, &physical, &provider)));
    if let Err(panic) = result {
        eprintln!("retained_key_audit_fixture={:?}", directory.keep());
        resume_unwind(panic);
    }
}

fn work(candidates: usize, bytes: u64) -> ResourceBudget {
    ResourceBudget::new(candidates, bytes, Deadline::after(Duration::from_secs(30)))
}

#[test]
fn authenticated_logical_validator_and_cumulative_work_precede_dependency_report_without_payload_kms()
 {
    run(|store, physical, provider| {
        let baseline = store.load_memory_snapshot().memory.used;
        let generates = provider.generate_calls.load(Ordering::SeqCst);
        let decrypts = provider.decrypt_calls.load(Ordering::SeqCst);
        let called = AtomicUsize::new(0);
        let mut budget = work(2, 1024 * 1024);
        let result = store
            .key_dependency_snapshot_bound_validated_controlled(
                &key(),
                physical,
                &mut budget,
                |body, digest| {
                    called.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(body.seed, seed());
                    assert_eq!(body.files.len(), 2);
                    assert_eq!(body.total_bytes, 770);
                    assert_eq!(*digest, Digest::blake3(&serde_json::to_vec(body).unwrap()));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(result.total_files, 2);
        assert_eq!(result.historical_files, 0);
        assert_eq!(called.load(Ordering::SeqCst), 1);
        assert_eq!(budget.remaining_candidates(), 1);
        assert!(budget.remaining_io_bytes() < 1024 * 1024);
        let error = store
            .key_dependency_snapshot_bound_validated_controlled(
                &key(),
                physical,
                &mut budget,
                |_, _| {
                    Err(StableError::new(
                        "TEST_CATALOG_BINDING",
                        "original logical authority differs",
                    ))
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "TEST_CATALOG_BINDING");
        assert_eq!(budget.remaining_candidates(), 0);
        assert_eq!(provider.generate_calls.load(Ordering::SeqCst), generates);
        assert_eq!(provider.decrypt_calls.load(Ordering::SeqCst), decrypts);
        assert_eq!(store.load_memory_snapshot().memory.used, baseline);
    });
}

#[test]
fn short_work_wrong_physical_binding_expiry_and_validator_unwind_never_return_dependencies() {
    run(|store, physical, provider| {
        let baseline = store.load_memory_snapshot().memory.used;
        let generates = provider.generate_calls.load(Ordering::SeqCst);
        let decrypts = provider.decrypt_calls.load(Ordering::SeqCst);
        for mut budget in [
            work(0, 1024 * 1024),
            work(1, 1),
            ResourceBudget::new(1, 1024 * 1024, Deadline::after(Duration::ZERO)),
        ] {
            assert!(
                store
                    .key_dependency_snapshot_bound_validated_controlled(
                        &key(),
                        physical,
                        &mut budget,
                        |_, _| panic!("unfunded input reached callback")
                    )
                    .is_err()
            );
            assert_eq!(store.load_memory_snapshot().memory.used, baseline);
        }
        let wrong = EncryptedArtifactPhysicalBinding::new(
            physical.format_version(),
            Digest::blake3(b"wrong physical selection"),
        )
        .unwrap();
        assert!(
            store
                .key_dependency_snapshot_bound_validated_controlled(
                    &key(),
                    &wrong,
                    &mut work(1, 1024 * 1024),
                    |_, _| panic!("foreign binding reached callback")
                )
                .is_err()
        );
        let mut budget = work(1, 1024 * 1024);
        assert!(
            catch_unwind(AssertUnwindSafe(|| store
                .key_dependency_snapshot_bound_validated_controlled(
                    &key(),
                    physical,
                    &mut budget,
                    |_, _| panic!("original validator unwind")
                )))
            .is_err()
        );
        assert_eq!(budget.remaining_candidates(), 0);
        assert_eq!(store.load_memory_snapshot().memory.used, baseline);
        assert_eq!(provider.generate_calls.load(Ordering::SeqCst), generates);
        assert_eq!(provider.decrypt_calls.load(Ordering::SeqCst), decrypts);
        assert_eq!(
            store
                .key_dependency_snapshot_bound(&key(), physical)
                .unwrap()
                .total_files,
            2
        );
    });
}

#[test]
fn expired_generation_inventory_deadline_preserves_the_valid_directory() {
    run(|store, physical, _| {
        let directory = physical_binding::directory_path(&store.store, &key(), physical).unwrap();
        let context = store.store.io_context();
        let (manifest, _) = store
            .load_authenticated_manifest(&directory, &key(), physical, root(&[]), context, None)
            .unwrap();
        let baseline = store.load_memory_snapshot().memory.used;
        let error = store
            .validate_generation_inventory(
                &directory,
                &manifest,
                context,
                Some(Deadline::after(Duration::ZERO)),
            )
            .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert_eq!(store.load_memory_snapshot().memory.used, baseline);
        store
            .validate_generation_inventory(&directory, &manifest, context, None)
            .unwrap();
        assert_eq!(store.load_memory_snapshot().memory.used, baseline);
    });
}

#[test]
fn directory_timeouts_keep_their_original_retry_policy() {
    for code in ["IO_ADMISSION_TIMEOUT", "IO_OPERATION_DEADLINE"] {
        let error = StableError {
            code: code.into(),
            message: "device wait expired".into(),
            retryable: true,
        };
        assert_eq!(directory_error(error.clone()), error);
    }
}
