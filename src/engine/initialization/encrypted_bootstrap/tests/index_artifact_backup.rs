//! Actual Root phase, original account and physical pins through plan lifetime.
use super::storage_pressure::RetainedFixture;
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};

fn capture(f: &ReencryptionRuntimeFixture) -> Result<Arc<CapturedIndexArtifactBackup>> {
    f.runtime
        .capture_index_artifact_backup_for_test(Deadline::after(Duration::from_secs(30)))
}
fn plan(f: &ReencryptionRuntimeFixture) -> BackupPlan {
    BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&f.catalog_memory)
        .unwrap()
}
fn busy<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "INDEX_ARTIFACT_SNAPSHOT_BUSY"),
        "{result:?}"
    );
}
fn reclaim(
    runtime: &index_runtime::EncryptedDatabaseRuntime,
    key: &str,
) -> Result<crate::model::IndexReclaimResponse> {
    runtime.reclaim_index_generations(
        "system",
        "claim-fulltext",
        key,
        &crate::model::IndexReclaimRequest {
            retain_retired_generations: 0,
            minimum_retired_commits: 0,
            max_reclaims: 1,
            quarantine_grace_seconds: 3600,
        },
    )
}

fn physically_leased(
    response: Result<crate::model::IndexReclaimResponse>,
    generation: Generation,
    head: u64,
) {
    let response = response.unwrap();
    assert!(!response.transaction.idempotent_replay, "{response:?}");
    assert!(response.reclaimed_generations.is_empty());
    assert_eq!(response.leased_generations, [generation.0], "{response:?}");
    // The original API records its audit even when physical leases exclude
    // every candidate. This is not a logical reclamation of the captured row.
    assert_eq!(response.transaction.commit_seq, head + 1);
}

#[test]
fn capture_uses_stored_original_account_before_any_provider_or_filesystem_work() {
    let f = RetainedFixture::new(reencryption_runtime_fixture());
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    kms::observe(
        &f.provider,
        Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    );
    let io = f.device_io.snapshot().unwrap();
    let before = f.catalog_memory.usage().used;
    let captured = capture(&f).unwrap();
    assert!(f.catalog_memory.usage().used > before);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(f.device_io.snapshot().unwrap(), io);
    drop(captured);
    let usage = f.catalog_memory.usage();
    let full = f.catalog_memory.reserve(usage.limit - usage.used).unwrap();
    let error = capture(&f).unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED")
    );
    assert_eq!(f.catalog_memory.usage().used, usage.limit);
    drop(full);
    assert_eq!(f.catalog_memory.usage().used, usage.used);
    assert!(
        f.runtime
            .capture_index_artifact_backup_for_test(Deadline::after(Duration::ZERO))
            .is_err()
    );
    assert_eq!(f.catalog_memory.usage().used, usage.used);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(f.device_io.snapshot().unwrap(), io);
}

#[test]
fn actual_artifact_kms_can_reenter_engine_commit_and_plan_retains_selective_leases() {
    for layout in [ReencryptionTarget::Active, ReencryptionTarget::Retired] {
        let retired = matches!(layout, ReencryptionTarget::Retired);
        let f = RetainedFixture::new(reencryption_runtime_fixture_for(layout));
        let phase = capture(&f).unwrap();
        let head = f.runtime.heads().unwrap().0;
        let runtime = Arc::downgrade(&f.runtime);
        let generation = f.target_generation;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let first = AtomicBool::new(true);
        kms::observe(
            &f.provider,
            Arc::new(move |kind| {
                if kind == kms::Phase::Decrypt && first.swap(false, Ordering::SeqCst) {
                    let runtime = runtime.upgrade().unwrap();
                    // try_lock in the actual reentrant capture proves Engine is
                    // available at this exact provider invocation, without polling.
                    let reentrant = runtime
                        .capture_index_artifact_backup_for_test(Deadline::after(
                            Duration::from_secs(30),
                        ))
                        .unwrap();
                    drop(reentrant);
                    assert!(runtime.metrics_snapshot().unwrap().ready);
                    busy(runtime.reencrypt_index_generation_once(
                        &IndexId::parse("claim-fulltext").unwrap(),
                        generation,
                    ));
                    if retired {
                        physically_leased(
                            reclaim(&runtime, "artifact-backup-kms"),
                            generation,
                            head,
                        );
                    }
                    assert_eq!(
                        runtime
                            .ingest(
                                "tenant-live-set",
                                "artifact-backup-independent",
                                crate::engine::tests::input()
                            )
                            .unwrap()
                            .commit_seq,
                        head + 1 + u64::from(retired)
                    );
                    observed.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            }),
        );
        let authenticated = phase.clone().authenticate().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let advanced = head + 1 + u64::from(retired);
        assert_eq!(f.runtime.heads().unwrap(), (advanced, advanced, advanced));
        let mut plan = plan(&f);
        authenticated.add_to_plan(&mut plan).unwrap();
        drop(phase);
        assert!(plan.sources().contains_key("index-artifacts/FORMAT"));
        assert!(plan.sources().len() > 2);
        for source in plan.sources().values() {
            let bytes = std::fs::read(&source.source).unwrap();
            assert_eq!(source.bytes, bytes.len() as u64);
            assert_eq!(
                source.expected_digest.as_ref(),
                Some(&Digest::blake3(&bytes))
            );
        }
        busy(f.runtime.reencrypt_index_generation_once(
            &IndexId::parse("claim-fulltext").unwrap(),
            f.target_generation,
        ));
        if retired {
            physically_leased(
                reclaim(&f.runtime, "artifact-backup-plan-held"),
                f.target_generation,
                advanced,
            );
        }
        drop(plan);
        assert!(
            f.runtime
                .reencrypt_index_generation_once(
                    &IndexId::parse("claim-fulltext").unwrap(),
                    f.target_generation
                )
                .unwrap()
                .migrated
        );
        if retired {
            let response = reclaim(&f.runtime, "artifact-backup-plan-released").unwrap();
            assert!(!response.transaction.idempotent_replay, "{response:?}");
            assert_eq!(
                response.reclaimed_generations,
                [f.target_generation.0],
                "{response:?}"
            );
        }
    }
}

#[test]
fn plan_admission_refusal_preserves_existing_inventory_and_original_parent() {
    for existing in [11, 121] {
        let f = RetainedFixture::new(reencryption_runtime_fixture());
        // Warm the original shared root owner and logical registry once.
        drop(capture(&f).unwrap());
        let mut plan = plan(&f);
        let path = f.directory.path().join("FORMAT");
        let bytes = std::fs::read(&path).unwrap();
        let digest = Digest::blake3(&bytes);
        for index in 0..existing {
            plan.add(
                format!("existing/input-{index:03}"),
                cognivium_backup_local::BackupSource {
                    source: path.clone(),
                    bytes: bytes.len() as u64,
                    expected_digest: Some(digest.clone()),
                },
            )
            .unwrap();
        }
        let before = f.catalog_memory.usage().used;
        let phase = capture(&f).unwrap();
        let authenticated = phase.clone().authenticate().unwrap();
        let usage = f.catalog_memory.usage();
        let pressure = f
            .catalog_memory
            .reserve(usage.limit - usage.used - 1)
            .unwrap();
        let error = authenticated.add_to_plan(&mut plan).unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED"),
            "{error:?}"
        );
        assert_eq!(plan.sources().len(), existing);
        for (name, source) in plan.sources() {
            assert!(name.starts_with("existing/input-"));
            assert_eq!(source.source, path);
            assert_eq!(source.bytes, bytes.len() as u64);
            assert_eq!(source.expected_digest.as_ref(), Some(&digest));
        }
        drop(pressure);
        drop(phase);
        assert_eq!(f.catalog_memory.usage().used, before);
        assert!(
            f.runtime
                .reencrypt_index_generation_once(
                    &IndexId::parse("claim-fulltext").unwrap(),
                    f.target_generation
                )
                .unwrap()
                .migrated
        );
    }
}

#[test]
fn last_plan_owner_keeps_actual_root_lock_after_original_runtime_drops() {
    struct Owner(Option<ReencryptionRuntimeFixture>);
    impl Drop for Owner {
        fn drop(&mut self) {
            if std::thread::panicking()
                && let Some(fixture) = self.0.take()
            {
                eprintln!(
                    "artifact backup retained_failure_root={:?}",
                    fixture.directory.keep()
                );
            }
        }
    }
    let mut owner = Owner(Some(reencryption_runtime_fixture()));
    let fixture = owner.0.as_ref().unwrap();
    let phase = capture(fixture).unwrap();
    let mut plan = plan(fixture);
    phase
        .authenticate()
        .unwrap()
        .add_to_plan(&mut plan)
        .unwrap();
    let ReencryptionRuntimeFixture {
        runtime,
        directory,
        device_io,
        catalog_memory,
        ..
    } = owner.0.take().unwrap();
    let input = super::super::captured_storage_prefix::Input::from(directory);
    drop(runtime);
    let retained = catalog_memory.usage().used;
    assert!(retained > 0);
    assert!(
        DatabaseLock::acquire_with_mode(
            input.path(),
            &device_io,
            IoContext::commit_recovery(),
            DatabaseLockMode::WritableOwner
        )
        .is_err()
    );
    for source in plan.sources().values() {
        assert!(source.source.is_file());
    }
    drop(plan);
    assert_eq!(catalog_memory.usage().used, 0);
    drop(
        DatabaseLock::acquire_with_mode(
            input.path(),
            &device_io,
            IoContext::commit_recovery(),
            DatabaseLockMode::WritableOwner,
        )
        .unwrap(),
    );
}
