use super::*;

#[test]
fn encrypted_restart_active_key_cutover_spans_wal_storage_and_index_artifacts() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("rotation-database");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let old_config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]);
    let old = EncryptedDatabase::open(old_config, runtime.clone()).unwrap();
    let mut old_input = input("entity:rotation-old");
    old_input.text = "encrypted rotation oldneedle".into();
    assert_eq!(
        old.ingest("tenant-rotation", "rotation-old", old_input)
            .unwrap()
            .commit_seq,
        1
    );
    assert!(old.metrics().unwrap().storage.freezes_total >= 1);
    let build = IndexBuildRequest {
        index_id: "claim-fulltext".into(),
        provider: "builtin.bm25.paged".into(),
        config: paged_fulltext_config(),
    };
    let old_generation = old
        .build_index_generation("system", "rotation-build-a", &build)
        .unwrap();
    assert_eq!((old_generation.commit_seq, old_generation.version), (2, 2));
    old.activate_index_generation(
        "system",
        "claim-fulltext",
        "rotation-activate-a",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    assert_eq!(old.commit_seq().unwrap(), 3);
    assert!(
        provider
            .generated_keys()
            .iter()
            .all(|key_id| key_id == ROTATION_KEY_A)
    );
    drop(old);

    let generated_before_cutover = provider.generated_keys().len();
    let decrypt_a_before_cutover = provider.decrypt_count(ROTATION_KEY_A);
    let mut rotated_config =
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[ROTATION_KEY_A]);
    rotated_config.storage_reencryption.enabled = true;
    let rotated = EncryptedDatabase::open(rotated_config.clone(), runtime.clone()).unwrap();
    assert_eq!(rotated.commit_seq().unwrap(), 3);
    assert!(provider.decrypt_count(ROTATION_KEY_A) > decrypt_a_before_cutover);
    let generates_before_audit = provider.generated_keys().len();
    let decrypts_before_audit = provider.decrypts.lock().unwrap().len();
    let cutover_dependencies = rotated.key_dependency_snapshot().unwrap();
    assert_eq!(
        provider.generated_keys().len(),
        generates_before_audit,
        "dependency audit must not generate data keys"
    );
    assert_eq!(
        provider.decrypts.lock().unwrap().len(),
        decrypts_before_audit,
        "dependency audit must not decrypt owner payloads or call KMS"
    );
    assert_eq!(cutover_dependencies.snapshot_seq, 3);
    assert!(cutover_dependencies.storage_historical_files >= 1);
    assert!(cutover_dependencies.wal_historical_objects >= 2);
    assert!(!cutover_dependencies.recovery_pack_uses_historical_key);
    assert_eq!(cutover_dependencies.index_historical_generations, 1);
    assert!(cutover_dependencies.index_historical_files >= 1);
    assert!(!cutover_dependencies.local_retirement_ready);
    assert!(cutover_dependencies.external_backup_attestation_required);
    let old_result = rotated
        .retrieve(
            "tenant-rotation",
            &RetrievalRequest {
                query: "oldneedle".into(),
                valid_time: Some(1),
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(old_result.trace.text_index_generation, 2);
    assert_eq!(old_result.facts.len(), 1);
    drop(old_result);

    let mut new_input = input("entity:rotation-new");
    new_input.text = "encrypted rotation newneedle".into();
    assert_eq!(
        rotated
            .ingest("tenant-rotation", "rotation-new", new_input)
            .unwrap()
            .commit_seq,
        4
    );
    assert!(rotated.metrics().unwrap().storage.freezes_total >= 1);
    let new_generation = rotated
        .build_index_generation("system", "rotation-build-b", &build)
        .unwrap();
    assert_eq!((new_generation.commit_seq, new_generation.version), (5, 3));
    rotated
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "rotation-activate-b",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(2),
            },
        )
        .unwrap();
    assert_eq!(rotated.commit_seq().unwrap(), 6);
    let generated = provider.generated_keys();
    assert!(generated.len() > generated_before_cutover);
    assert!(
        generated[generated_before_cutover..]
            .iter()
            .all(|key_id| key_id == ROTATION_KEY_B)
    );
    for _ in 0..100 {
        let dependencies = rotated.key_dependency_snapshot().unwrap();
        if dependencies.storage_historical_files == 0
            && !dependencies.storage_control_uses_historical_key
        {
            assert!(dependencies.wal_historical_objects >= 2);
            assert_eq!(dependencies.index_historical_generations, 1);
            assert!(dependencies.index_historical_files >= 1);
            assert!(!dependencies.local_retirement_ready);
            break;
        }
        rotated
            .run_background_maintenance()
            .unwrap()
            .expect("enabled Storage reencryption must report progress");
    }
    let storage_converged = rotated.key_dependency_snapshot().unwrap();
    assert_eq!(storage_converged.storage_historical_files, 0);
    assert!(!storage_converged.storage_control_uses_historical_key);
    assert!(!storage_converged.local_retirement_ready);
    drop(rotated);

    let decrypt_a_before_b_only = provider.decrypt_count(ROTATION_KEY_A);
    let b_only = rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[]);
    let error = EncryptedDatabase::open(b_only, runtime.clone()).unwrap_err();
    assert_eq!(
        provider.decrypt_count(ROTATION_KEY_A),
        decrypt_a_before_b_only,
        "an excluded historical key must be rejected before provider access"
    );
    let diagnostic = error.to_string();
    assert!(!diagnostic.contains(ROTATION_KEY_A));
    assert!(!diagnostic.contains(ROTATION_KEY_B));

    let decrypt_a_before_unrelated = provider.decrypt_count(ROTATION_KEY_A);
    let unrelated = rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[ROTATION_KEY_OTHER]);
    assert!(EncryptedDatabase::open(unrelated, runtime.clone()).is_err());
    assert_eq!(
        provider.decrypt_count(ROTATION_KEY_A),
        decrypt_a_before_unrelated
    );

    let decrypts_before_wrong_identity = provider.decrypts.lock().unwrap().len();
    let wrong_identity = rotation_config(&target, [93; 16], ROTATION_KEY_B, &[ROTATION_KEY_A]);
    assert!(EncryptedDatabase::open(wrong_identity, runtime.clone()).is_err());
    assert_eq!(
        provider.decrypts.lock().unwrap().len(),
        decrypts_before_wrong_identity
    );

    let reopened = EncryptedDatabase::open(rotated_config.clone(), runtime.clone()).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 6);
    assert_eq!(
        reopened
            .active_index_generation("system", "claim-fulltext")
            .unwrap()
            .unwrap()
            .generation,
        3
    );
    for needle in ["oldneedle", "newneedle"] {
        let result = reopened
            .retrieve(
                "tenant-rotation",
                &RetrievalRequest {
                    query: needle.into(),
                    valid_time: Some(1),
                    ..RetrievalRequest::default()
                },
            )
            .unwrap();
        assert_eq!(result.trace.text_index_generation, 3);
        assert_eq!(result.facts.len(), 1);
    }
    assert!(!format!("{reopened:?}").contains(ROTATION_KEY_A));
    assert!(!format!("{reopened:?}").contains(ROTATION_KEY_B));
    let online_dependencies = reopened.key_dependency_snapshot().unwrap();
    drop(reopened);
    let tree_before_inspection = snapshot_tree(&target);
    let generates_before_inspection = provider.generated_keys().len();
    let decrypts_before_inspection = provider.decrypts.lock().unwrap().len();
    let inspected = EncryptedDatabase::inspect_key_dependencies(rotated_config, runtime).unwrap();
    assert_eq!(inspected, online_dependencies);
    assert_eq!(provider.generated_keys().len(), generates_before_inspection);
    assert!(provider.decrypts.lock().unwrap().len() > decrypts_before_inspection);
    assert_eq!(snapshot_tree(&target), tree_before_inspection);
    assert_tree_not_plaintext(&target, b"encrypted rotation oldneedle");
    assert_tree_not_plaintext(&target, b"encrypted rotation newneedle");
}

#[test]
fn local_key_retirement_converges_storage_wal_pack_and_index_without_attesting_backup() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("local-retirement-database");
    let backup = parent.path().join("external-a-key-backup");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();

    let a_config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]);
    let database = EncryptedDatabase::open(a_config, runtime.clone()).unwrap();
    let mut observation = input("entity:local-retirement-a");
    observation.text = "encrypted local retirement crossownerneedle".into();
    assert_eq!(
        database
            .ingest("tenant-local-retirement", "local-retirement-a", observation)
            .unwrap()
            .commit_seq,
        1
    );
    let generation = database
        .build_index_generation(
            "system",
            "local-retirement-build-a",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25.paged".into(),
                config: paged_fulltext_config(),
            },
        )
        .unwrap();
    assert_eq!((generation.commit_seq, generation.version), (2, 2));
    database
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "local-retirement-activate-a",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    let cancel = AtomicBool::new(false);
    let advanced = database
        .checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: cognivium_common::Deadline::after(std::time::Duration::from_secs(120)),
            },
            &cancel,
        )
        .unwrap();
    assert_eq!(
        advanced.disposition,
        EncryptedCheckpointDisposition::Advanced
    );
    assert_eq!(advanced.checkpoint_seq, Some(3));
    let mut suffix = input("entity:local-retirement-a-suffix");
    suffix.text = "encrypted local retirement suffixneedle".into();
    assert_eq!(
        database
            .ingest(
                "tenant-local-retirement",
                "local-retirement-a-suffix",
                suffix,
            )
            .unwrap()
            .commit_seq,
        4
    );
    database.backup(&backup).unwrap();
    let backup_before_rotation = snapshot_tree(&backup);
    drop(database);

    let mut rotated_config =
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[ROTATION_KEY_A]);
    rotated_config.storage_reencryption.enabled = true;
    rotated_config.index_reencryption.enabled = true;
    rotated_config.index_reencryption.catalog_scan_candidates = 1;
    rotated_config.index_reencryption.timeout_millis = 120_000;
    let rotated = EncryptedDatabase::open(rotated_config.clone(), runtime.clone()).unwrap();
    let initial = rotated.key_dependency_snapshot().unwrap();
    assert!(initial.storage_historical_files > 0);
    assert!(initial.wal_historical_objects > 0);
    assert!(initial.recovery_pack_uses_historical_key);
    assert_eq!(initial.index_historical_generations, 1);
    assert!(initial.index_historical_files > 0);
    assert!(!initial.local_retirement_ready);
    assert!(initial.external_backup_attestation_required);

    let mut index_ready = false;
    for _ in 0..256 {
        let progress = rotated
            .run_background_maintenance()
            .unwrap()
            .expect("enabled local reencryption must report progress");
        index_ready |= progress.index_retirement_ready == Some(true);
        let dependencies = rotated.key_dependency_snapshot().unwrap();
        if dependencies.storage_historical_files == 0
            && !dependencies.storage_control_uses_historical_key
            && dependencies.index_historical_files == 0
            && index_ready
        {
            break;
        }
    }
    assert!(index_ready);
    let owner_partial = rotated.key_dependency_snapshot().unwrap();
    assert_eq!(owner_partial.storage_historical_files, 0);
    assert!(!owner_partial.storage_control_uses_historical_key);
    assert_eq!(owner_partial.index_historical_generations, 0);
    assert_eq!(owner_partial.index_historical_files, 0);
    assert!(owner_partial.wal_historical_objects > 0);
    assert!(owner_partial.recovery_pack_uses_historical_key);
    assert!(!owner_partial.local_retirement_ready);

    let refreshed = rotated
        .checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: cognivium_common::Deadline::after(std::time::Duration::from_secs(120)),
            },
            &cancel,
        )
        .unwrap();
    assert_eq!(
        refreshed.disposition,
        EncryptedCheckpointDisposition::Advanced
    );
    assert_eq!(refreshed.checkpoint_seq, Some(owner_partial.snapshot_seq));
    for retirement in [refreshed.wal, refreshed.recovery_pack] {
        assert_eq!(
            retirement.state,
            EncryptedCheckpointRetirementState::Complete
        );
        assert!(retirement.verified_active_key_only);
    }
    let ready = rotated.key_dependency_snapshot().unwrap();
    assert_eq!(ready.storage_historical_files, 0);
    assert!(!ready.storage_control_uses_historical_key);
    assert_eq!(ready.wal_historical_objects, 0);
    assert!(!ready.recovery_pack_uses_historical_key);
    assert_eq!(ready.index_historical_generations, 0);
    assert_eq!(ready.index_historical_files, 0);
    assert!(ready.local_retirement_ready);
    assert!(ready.external_backup_attestation_required);
    assert_eq!(snapshot_tree(&backup), backup_before_rotation);
    drop(rotated);

    let inspected =
        EncryptedDatabase::inspect_key_dependencies(rotated_config, runtime.clone()).unwrap();
    assert_eq!(inspected, ready);
    assert_eq!(snapshot_tree(&backup), backup_before_rotation);

    let b_only_config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[]);
    let b_only = EncryptedDatabase::open(b_only_config, runtime).unwrap();
    let result = b_only
        .retrieve(
            "tenant-local-retirement",
            &RetrievalRequest {
                query: "crossownerneedle".into(),
                valid_time: Some(1),
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(result.trace.text_index_generation, 2);
    assert_eq!(result.facts.len(), 1);
    drop(result);
    assert_eq!(
        b_only
            .ingest(
                "tenant-local-retirement",
                "local-retirement-b-only-write",
                input("entity:local-retirement-b"),
            )
            .unwrap()
            .commit_seq,
        ready.snapshot_seq + 1
    );
    drop(b_only);
    assert_tree_not_plaintext(&target, b"crossownerneedle");
}

#[cfg(feature = "fault-injection")]
#[test]
fn key_dependency_audit_rejects_foreground_commit_between_index_scan_and_recapture() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("dependency-audit-race");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let controller = EncryptedKeyDependencyAuditFaultController::default();
    let mut config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[]);
    config.key_dependency_audit_faults = Some(controller.clone());
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    database
        .ingest(
            "tenant-dependency-audit-race",
            "dependency-audit-race-base",
            input("entity:dependency-audit-race-base"),
        )
        .unwrap();
    let generation = database
        .build_index_generation(
            "system",
            "dependency-audit-race-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25.paged".into(),
                config: paged_fulltext_config(),
            },
        )
        .unwrap();
    database
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "dependency-audit-race-activate",
            &IndexActivationRequest {
                generation: generation.version,
                expected_active_generation: None,
            },
        )
        .unwrap();

    let pause = controller
        .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
        .unwrap();
    let audit_database = database.clone();
    let audit = std::thread::spawn(move || audit_database.key_dependency_snapshot());
    pause
        .wait_until_hit(std::time::Duration::from_secs(30))
        .unwrap();
    let write = database
        .ingest(
            "tenant-dependency-audit-race",
            "dependency-audit-race-concurrent",
            input("entity:dependency-audit-race-concurrent"),
        )
        .unwrap();
    assert_eq!(write.commit_seq, 4);
    pause.release().unwrap();
    let error = audit.join().unwrap().unwrap_err();
    assert!(matches!(
        error,
        cogniviumdb::Error::Backpressure { ref code, .. }
            if code == "ENCRYPTION_DEPENDENCY_AUDIT_STALE"
    ));
    let retry = database.key_dependency_snapshot().unwrap();
    assert_eq!(retry.snapshot_seq, 4);
    assert!(retry.local_retirement_ready);
}

#[test]
fn read_only_encrypted_key_inspection_excludes_writer_and_permits_shared_readers() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("inspection-database");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]);
    assert!(EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime.clone()).is_err());
    assert!(!target.exists());
    assert!(provider.generated_keys().is_empty());
    assert!(provider.decrypts.lock().unwrap().is_empty());

    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-inspection",
                "inspection-ingest",
                input("entity:inspection")
            )
            .unwrap()
            .commit_seq,
        1
    );
    let expected = database.key_dependency_snapshot().unwrap();
    let generates_while_locked = provider.generated_keys().len();
    let decrypts_while_locked = provider.decrypts.lock().unwrap().len();
    assert!(EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime.clone()).is_err());
    assert_eq!(provider.generated_keys().len(), generates_while_locked);
    assert_eq!(
        provider.decrypts.lock().unwrap().len(),
        decrypts_while_locked
    );
    drop(database);

    let tree_before_inspection = snapshot_tree(&target);
    let generates_before_inspection = provider.generated_keys().len();
    let decrypts_before_inspection = provider.decrypts.lock().unwrap().len();
    assert_eq!(
        EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime.clone()).unwrap(),
        expected
    );
    assert_eq!(provider.generated_keys().len(), generates_before_inspection);
    assert!(provider.decrypts.lock().unwrap().len() > decrypts_before_inspection);
    assert_eq!(snapshot_tree(&target), tree_before_inspection);

    let wrong_identity = rotation_config(&target, [94; 16], ROTATION_KEY_A, &[]);
    let generates_before_wrong_identity = provider.generated_keys().len();
    let decrypts_before_wrong_identity = provider.decrypts.lock().unwrap().len();
    assert!(EncryptedDatabase::inspect_key_dependencies(wrong_identity, runtime.clone()).is_err());
    assert_eq!(
        provider.generated_keys().len(),
        generates_before_wrong_identity
    );
    assert_eq!(
        provider.decrypts.lock().unwrap().len(),
        decrypts_before_wrong_identity
    );
    assert_eq!(snapshot_tree(&target), tree_before_inspection);

    let (gate, entered) = BuildGate::new();
    let gate = Arc::new(gate);
    *provider.inspection_gate.lock().unwrap() = Some(gate.clone());
    let holder_config = config.clone();
    let holder_runtime = runtime.clone();
    let holder = std::thread::Builder::new()
        .name("encrypted-key-inspection-holder".into())
        .spawn(move || EncryptedDatabase::inspect_key_dependencies(holder_config, holder_runtime))
        .unwrap();
    entered
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("first read-only inspection must reach authenticated owner read");
    let concurrent_config = config.clone();
    let concurrent_runtime = runtime.clone();
    let (completed, result) = std::sync::mpsc::channel();
    let concurrent = std::thread::spawn(move || {
        let inspection =
            EncryptedDatabase::inspect_key_dependencies(concurrent_config, concurrent_runtime);
        completed.send(inspection).unwrap();
    });
    let concurrent_result = result.recv_timeout(std::time::Duration::from_secs(10));
    gate.release();
    let holder_result = holder.join().unwrap();
    concurrent.join().unwrap();
    assert_eq!(concurrent_result.unwrap().unwrap(), expected);
    assert_eq!(holder_result.unwrap(), expected);
    assert_eq!(snapshot_tree(&target), tree_before_inspection);
}

#[cfg(unix)]
struct InspectionProcessChild(Option<std::process::Child>);

#[cfg(unix)]
impl Drop for InspectionProcessChild {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[cfg(unix)]
#[test]
#[ignore = "child process fixture; parent selects it explicitly"]
fn read_only_encrypted_key_inspection_process_child() {
    let target = std::path::PathBuf::from(
        std::env::var_os(INSPECTION_PROCESS_ROOT).expect("inspection root must be explicit"),
    );
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]);
    EncryptedDatabase::inspect_key_dependencies(config, runtime)
        .expect("inspection child should pause before completion");
    panic!("inspection child did not pause at its selected boundary");
}

#[cfg(unix)]
#[test]
fn read_only_encrypted_key_inspection_term_kill_process_matrix_recovers() {
    use rustix::process::{Pid, Signal, kill_process};

    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("inspection-process-database");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let config = rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]);
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-inspection-process",
                "inspection-process-initial",
                input("entity:inspection-process-initial"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let generation = database
        .build_index_generation(
            "system",
            "inspection-process-index",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25.paged".into(),
                config: paged_fulltext_config(),
            },
        )
        .unwrap();
    assert_eq!(generation.commit_seq, 2);
    drop(database);
    assert_eq!(
        EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime.clone())
            .unwrap()
            .snapshot_seq,
        2
    );

    let mut expected_head = 2_u64;
    let mut case = 0_u64;
    for boundary in ["wal-head", "storage-head", "index-manifest"] {
        for signal in [Signal::TERM, Signal::KILL] {
            case += 1;
            let signal_name = if signal == Signal::TERM {
                "term"
            } else {
                "kill"
            };
            let marker = parent
                .path()
                .join(format!("inspection-{boundary}-{signal_name}.marker"));
            let before = snapshot_tree(&target);
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("key_rotation_tests::read_only_encrypted_key_inspection_process_child")
                .args(["--ignored", "--exact", "--test-threads=1"])
                .env(INSPECTION_PROCESS_ROOT, &target)
                .env(INSPECTION_PROCESS_BOUNDARY, boundary)
                .env(INSPECTION_PROCESS_MARKER, &marker)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            let mut child = InspectionProcessChild(Some(child));
            let pause_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                if marker.is_file() {
                    break;
                }
                if let Some(status) = child.0.as_mut().unwrap().try_wait().unwrap() {
                    child.0.take();
                    panic!(
                        "inspection child exited before {boundary} pause under {signal_name}: {status}"
                    );
                }
                assert!(
                    std::time::Instant::now() < pause_deadline,
                    "inspection child did not reach {boundary} pause under {signal_name}"
                );
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            kill_process(Pid::from_child(child.0.as_ref().unwrap()), signal).unwrap();
            let exit_deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            let status = loop {
                if let Some(status) = child.0.as_mut().unwrap().try_wait().unwrap() {
                    break status;
                }
                assert!(
                    std::time::Instant::now() < exit_deadline,
                    "inspection child ignored {signal_name} at {boundary}"
                );
                std::thread::sleep(std::time::Duration::from_millis(10));
            };
            child.0.take();
            assert!(!status.success());
            assert_eq!(snapshot_tree(&target), before);

            let reopened = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
            assert_eq!(reopened.commit_seq().unwrap(), expected_head);
            expected_head += 1;
            assert_eq!(
                reopened
                    .ingest(
                        "tenant-inspection-process",
                        &format!("inspection-process-{case}"),
                        input(&format!("entity:inspection-process-{case}")),
                    )
                    .unwrap()
                    .commit_seq,
                expected_head
            );
            drop(reopened);
            assert_eq!(
                EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime.clone())
                    .unwrap()
                    .snapshot_seq,
                expected_head
            );
        }
    }
    assert_tree_not_plaintext(&target, b"entity:inspection-process");
}
