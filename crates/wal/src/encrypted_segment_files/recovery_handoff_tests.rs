    #[test]
    fn combined_recovery_checks_root_before_kms_and_stages_verified_records() {
        let (root, config, governor, memory, provider) = fixture();
        let resources = crate::encrypted_recovery::EncryptedRecoveryResources {
            config: &config,
            governor: &governor,
            memory: &memory,
            provider: &provider,
            root: trusted_root(),
        };
        let format = b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n";
        std::fs::write(root.path().join("FORMAT"), format).unwrap();
        let mut identity = [0_u8; 24];
        identity[..8].copy_from_slice(b"CGVDBID1");
        identity[8..].copy_from_slice(&DATABASE);
        std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let expected = manifest(current.identity().clone());
        current
            .activate(&manifests.publish(&expected, &Hooks::default()).unwrap())
            .unwrap();
        current
            .append(1, b"verified-recovery", &Hooks::default())
            .unwrap();
        drop(current);
        drop(manifests);

        let mut seen = Vec::new();
        let verified = crate::encrypted_recovery::visit_writable(
            root.path(),
            resources,
            |frame| {
                seen.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen, [(1, b"verified-recovery".to_vec())]);
        assert_eq!(verified.summary.next_commit_seq, 2);
        assert_eq!(verified.summary.witnessed_head, 1);
        assert_eq!(verified.manifest.durable_head, 0);

        let decrypts = provider.decrypts.load(Ordering::SeqCst);
        std::fs::write(root.path().join("FORMAT"), b"wrong").unwrap();
        let mut called = false;
        let error = crate::encrypted_recovery::visit_writable(
            root.path(),
            resources,
            |_| {
                called = true;
                Ok(())
            },
        )
        .err()
        .unwrap();
        assert_eq!(error.code, "INCOMPATIBLE_FORMAT");
        assert!(!called);
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

        std::fs::write(root.path().join("FORMAT"), format).unwrap();
        identity[8] ^= 1;
        std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
        assert_eq!(
            crate::encrypted_recovery::visit_writable(
                root.path(),
                resources,
                |_| Ok(())
            )
            .err()
            .unwrap()
            .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            identity[8] ^= 1;
            std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
            let external = tempfile::tempdir().unwrap();
            std::fs::write(external.path().join("FORMAT"), format).unwrap();
            std::fs::remove_file(root.path().join("FORMAT")).unwrap();
            symlink(external.path().join("FORMAT"), root.path().join("FORMAT")).unwrap();
            assert_eq!(
                crate::encrypted_recovery::visit_writable(
                    root.path(),
                    resources,
                    |_| Ok(())
                )
                .err()
                .unwrap()
                .code,
                "INCOMPATIBLE_FORMAT"
            );
            assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
        }

        identity[8..].copy_from_slice(&DATABASE);
        std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
        std::fs::remove_file(root.path().join("FORMAT")).unwrap();
        std::fs::write(root.path().join("FORMAT"), format).unwrap();
        std::fs::rename(&directory, root.path().join("wal-moved")).unwrap();
        assert_eq!(
            crate::encrypted_recovery::visit_writable(
                root.path(),
                resources,
                |_| Ok(())
            )
            .err()
            .unwrap()
            .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert!(!directory.exists());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            symlink(root.path().join("wal-moved"), &directory).unwrap();
            assert_eq!(
                crate::encrypted_recovery::visit_writable(
                    root.path(),
                    resources,
                    |_| Ok(())
                )
                .err()
                .unwrap()
                .code,
                "INCOMPATIBLE_FORMAT"
            );
            assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
        }
    }

    #[test]
    fn combined_writable_restart_retires_old_segment_and_appends_to_new_one() {
        let (root, config, governor, memory, provider) = fixture();
        let resources = crate::encrypted_recovery::EncryptedRecoveryResources {
            config: &config,
            governor: &governor,
            memory: &memory,
            provider: &provider,
            root: trusted_root(),
        };
        let format = b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n";
        std::fs::write(root.path().join("FORMAT"), format).unwrap();
        let mut identity = [0_u8; 24];
        identity[..8].copy_from_slice(b"CGVDBID1");
        identity[8..].copy_from_slice(&DATABASE);
        std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut old = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let old_object = old.identity().object_id;
        let initial = manifest(old.identity().clone());
        let receipt = manifests.publish(&initial, &Hooks::default()).unwrap();
        old.activate(&receipt).unwrap();
        old.append(1, b"before-restart", &Hooks::default())
            .unwrap();
        drop(old);
        drop(manifests);

        let decrypts = provider.decrypts.load(Ordering::SeqCst);
        std::fs::write(root.path().join("FORMAT"), b"wrong").unwrap();
        let mut called = false;
        assert_eq!(
            crate::encrypted_recovery::restart_writable(
                root.path(),
                resources,
                &Hooks::default(),
                |_| {
                    called = true;
                    Ok(())
                },
            )
            .err()
            .unwrap()
            .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert!(!called);
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
        std::fs::write(root.path().join("FORMAT"), format).unwrap();

        let interrupted = Hooks::default();
        interrupted
            .controller
            .arm(FaultPoint::V4RestartSegmentSynced, 1, FaultAction::Error)
            .unwrap();
        let mut staged_before_error = 0;
        assert!(
            crate::encrypted_recovery::restart_writable(
                root.path(),
                resources,
                &interrupted,
                |_| {
                    staged_before_error += 1;
                    Ok(())
                },
            )
            .is_err()
        );
        assert_eq!(staged_before_error, 1);
        let (_, still_selected) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert_eq!(still_selected.generation, 1);

        let mut staged = Vec::new();
        let mut restarted = crate::encrypted_recovery::restart_writable(
            root.path(),
            resources,
            &Hooks::default(),
            |frame| {
                staged.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(staged, [(1, b"before-restart".to_vec())]);
        assert_eq!(restarted.coverage.witnessed_head, 1);
        assert_eq!(restarted.coverage.recovered_head, 1);
        assert_eq!(restarted.manifest.generation, 2);
        assert_eq!(restarted.manifest.current.id, 2);
        assert_ne!(restarted.manifest.current.object_id, old_object);
        restarted
            .current
            .append(2, b"after-restart", &Hooks::default())
            .unwrap();
        drop(restarted);

        let mut recovered = Vec::new();
        let verified = crate::encrypted_recovery::visit_writable(
            root.path(),
            resources,
            |frame| {
                recovered.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            recovered,
            [
                (1, b"before-restart".to_vec()),
                (2, b"after-restart".to_vec())
            ]
        );
        assert_eq!(verified.summary.next_commit_seq, 3);
        assert_eq!(verified.summary.witnessed_head, 2);
        assert_eq!(verified.manifest.generation, 2);
    }

    #[test]
    fn published_writer_owns_config_and_governor_after_creation_scope_ends() {
        let (root, mut writer) = {
            let (root, config, governor, memory, provider) = fixture();
            std::fs::write(
                root.path().join("FORMAT"),
                b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n",
            )
            .unwrap();
            let mut identity = [0_u8; 24];
            identity[..8].copy_from_slice(b"CGVDBID1");
            identity[8..].copy_from_slice(&DATABASE);
            std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
            let directory = root.path().join("wal");
            let mut manifests = EncryptedManifestFiles::initialize(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            let segments = EncryptedSegmentFiles::new(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            let mut writer = segments.create_current(seed(1), &Hooks::default()).unwrap();
            let receipt = manifests
                .publish(&manifest(writer.identity().clone()), &Hooks::default())
                .unwrap();
            writer.activate(&receipt).unwrap();
            assert_eq!(writer.config, config);
            assert!(writer.governor.shares_domain(&governor));
            (root, writer)
        };
        writer
            .append(1, b"owned-after-scope", &Hooks::default())
            .unwrap();
        drop(writer);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let provider = FakeProvider::default();
        let mut seen = Vec::new();
        crate::encrypted_recovery::visit_writable(
            root.path(),
            crate::encrypted_recovery::EncryptedRecoveryResources {
                config: &config,
                governor: &governor,
                memory: &memory,
                provider: &provider,
                root: trusted_root(),
            },
            |frame| {
                seen.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen, [(1, b"owned-after-scope".to_vec())]);
    }
    use std::sync::Arc;

    fn write_runtime_root(path: &std::path::Path) {
        std::fs::write(
            path.join("FORMAT"),
            b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n",
        )
        .unwrap();
        let mut identity = [0_u8; 24];
        identity[..8].copy_from_slice(b"CGVDBID1");
        identity[8..].copy_from_slice(&DATABASE);
        std::fs::write(path.join("DATABASE_ID"), identity).unwrap();
    }

    fn runtime_resources(
        config: WalConfig,
        governor: DeviceIoGovernor,
        memory: WalRecoveryMemory,
        provider: Arc<dyn KeyProvider>,
    ) -> crate::encrypted_runtime::EncryptedWalResources {
        crate::encrypted_runtime::EncryptedWalResources {
            config,
            governor,
            memory,
            provider,
            root: crate::encrypted_runtime::OwnedEncryptedRoot {
                database_id: DATABASE,
                security_domain: DOMAIN,
                key_id: KEY.to_owned(),
                historical_key_ids: Vec::new(),
            },
        }
    }

    #[test]
    fn long_lived_runtime_reclaims_only_after_reauthenticating_publication() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, Arc::new(provider)),
            Hooks::default(),
        )
        .unwrap();
        let directory = root.path().join("wal");
        let old_segment = files::encrypted_segment_path(&directory, 99);
        let old_witness = files::encrypted_witness_path(&directory, 99);
        let high_segment = files::encrypted_segment_path(&directory, 100);
        let high_witness = files::encrypted_witness_path(&directory, 100);
        let temporary = directory.join(format!(".MANIFEST.head.tmp-{}", "a".repeat(32)));
        for path in [
            &old_segment,
            &old_witness,
            &high_segment,
            &high_witness,
            &temporary,
        ] {
            std::fs::write(path, b"unpublished").unwrap();
        }
        let unknown = directory.join("unknown");
        std::fs::write(&unknown, b"preserve").unwrap();
        assert!(runtime.reconcile_unreferenced_segments().is_err());
        assert!(old_segment.exists());
        assert!(temporary.exists());
        std::fs::remove_file(unknown).unwrap();
        #[cfg(unix)]
        {
            let symlink = files::encrypted_segment_path(&directory, 101);
            std::os::unix::fs::symlink(&old_segment, &symlink).unwrap();
            assert!(runtime.reconcile_unreferenced_segments().is_err());
            assert!(old_segment.exists());
            assert!(temporary.exists());
            std::fs::remove_file(symlink).unwrap();
        }

        let head_path = directory.join("MANIFEST.head");
        let original_head = std::fs::read(&head_path).unwrap();
        let mut corrupt_head = original_head.clone();
        corrupt_head[0] ^= 1;
        std::fs::write(&head_path, corrupt_head).unwrap();
        assert!(runtime.reconcile_unreferenced_segments().is_err());
        assert!(old_segment.exists());
        std::fs::write(&head_path, original_head).unwrap();

        let report = runtime.reconcile_unreferenced_segments().unwrap();
        assert_eq!(report.deleted_segments, 1);
        assert_eq!(report.deleted_witnesses, 1);
        assert_eq!(report.deleted_temporaries, 1);
        assert_eq!(report.pending_files, 0);
        assert!(!report.directory_sync_pending);
        assert!(!old_segment.exists());
        assert!(!old_witness.exists());
        assert!(!temporary.exists());
        assert!(high_segment.exists());
        assert!(high_witness.exists());
        assert_eq!(runtime.reconcile_unreferenced_segments().unwrap().deleted_segments, 0);
    }

    #[test]
    fn long_lived_runtime_backup_view_restores_only_selected_ciphertext() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"first-backup-record").unwrap(), 1);
        runtime.rotate().unwrap();
        assert_eq!(runtime.append(b"second-backup-record").unwrap(), 2);
        let directory = root.path().join("wal");
        let orphan = files::encrypted_segment_path(&directory, 99);
        std::fs::write(&orphan, b"unpublished ciphertext").unwrap();
        let temporary = directory.join(format!(".MANIFEST.head.tmp-{}", "a".repeat(32)));
        std::fs::write(&temporary, b"unfinished publication").unwrap();
        let head_path = directory.join("MANIFEST.head");
        let intact_head = std::fs::read(&head_path).unwrap();
        let mut corrupt_head = intact_head.clone();
        corrupt_head[0] ^= 1;
        std::fs::write(&head_path, corrupt_head).unwrap();
        assert!(runtime.backup_view().is_err());
        std::fs::write(&head_path, intact_head).unwrap();

        let target = tempfile::tempdir().unwrap();
        write_runtime_root(target.path());
        std::fs::create_dir(target.path().join("wal")).unwrap();
        let view = runtime.backup_view().unwrap();
        assert_eq!(view.head(), 2);
        assert_eq!(view.files().len(), 6);
        assert!(!view.files().contains(&orphan));
        assert!(!view.files().contains(&temporary));
        let selected_slot = view.files()[1].clone();
        let unselected_slot = if selected_slot.ends_with("MANIFEST-0.enc") {
            directory.join("MANIFEST-1.enc")
        } else {
            directory.join("MANIFEST-0.enc")
        };
        assert!(unselected_slot.exists());
        assert!(!view.files().contains(&unselected_slot));
        let referenced_witness = view
            .files()
            .iter()
            .find(|source| {
                source
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("WITNESS-"))
            })
            .unwrap()
            .clone();
        for source in view.files() {
            let name = source.file_name().unwrap();
            std::fs::copy(source, target.path().join("wal").join(name)).unwrap();
        }
        drop(view);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let resources = runtime_resources(config, governor, memory, provider.clone());
        let selected_head = target.path().join("wal/MANIFEST.head");
        let before_read_only = std::fs::read(&selected_head).unwrap();
        let read_only = crate::encrypted_runtime::EncryptedWalReadOnly::open_existing_with_resources(
            target.path(),
            resources,
        )
        .unwrap();
        assert_eq!(read_only.head(), 2);
        assert!(read_only.settlement_checkpoint().unwrap().is_none());
        let mut read_only_records = Vec::new();
        assert_eq!(
            read_only
                .visit_authenticated_records(|frame| {
                    read_only_records.push((frame.commit_seq, frame.payload));
                    Ok(())
                })
                .unwrap(),
            2
        );
        assert_eq!(
            read_only_records,
            [
                (1, b"first-backup-record".to_vec()),
                (2, b"second-backup-record".to_vec())
            ]
        );
        assert_eq!(std::fs::read(&selected_head).unwrap(), before_read_only);
        let mut changed_head = before_read_only.clone();
        changed_head[0] ^= 1;
        std::fs::write(&selected_head, changed_head).unwrap();
        assert!(read_only.visit_authenticated_records(|_| Ok(())).is_err());
        std::fs::write(&selected_head, before_read_only).unwrap();
        drop(read_only);
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let resources = runtime_resources(config, governor, memory, provider);
        assert_eq!(
            crate::encrypted_runtime::EncryptedWalRuntime::inspect_existing_with_resources(
                target.path(),
                &resources,
            )
            .unwrap(),
            2
        );
        assert_eq!(runtime.append(b"after-view-release").unwrap(), 3);
        let reclaim = runtime.reconcile_unreferenced_segments().unwrap();
        assert_eq!(reclaim.deleted_temporaries, 1);
        assert!(orphan.exists());
        std::fs::remove_file(referenced_witness).unwrap();
        assert!(runtime.backup_view().is_err());
    }

    #[test]
    fn long_lived_encrypted_runtime_initializes_rotates_and_reopens() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.head(), 0);
        assert!(runtime.key_dependency_snapshot().unwrap().retirement_ready());
        assert_eq!(runtime.append(b"first-runtime-record").unwrap(), 1);
        runtime.rotate().unwrap();
        assert_eq!(
            runtime
                .key_dependency_snapshot()
                .unwrap()
                .historical_objects,
            0
        );
        assert_eq!(runtime.append(b"second-runtime-record").unwrap(), 2);
        drop(runtime);

        let read_only_config = WalConfig::default();
        let read_only_governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let read_only_memory =
            WalRecoveryMemory::standalone(read_only_config.recovery_memory_hard_bytes);
        let read_only = crate::encrypted_runtime::EncryptedWalReadOnly::open_existing_with_resources(
            root.path(),
            runtime_resources(
                read_only_config,
                read_only_governor,
                read_only_memory,
                provider.clone(),
            ),
        )
        .unwrap();
        assert_eq!(read_only.head(), 2);
        assert!(
            read_only
                .key_dependency_snapshot()
                .unwrap()
                .retirement_ready()
        );
        drop(read_only);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let resources = runtime_resources(config, governor, memory, provider.clone());
        let head_path = root.path().join("wal/MANIFEST.head");
        let head_before = std::fs::read(&head_path).unwrap();
        assert_eq!(
            crate::encrypted_runtime::EncryptedWalRuntime::inspect_existing_with_resources(
                root.path(),
                &resources,
            )
            .unwrap(),
            2
        );
        assert_eq!(std::fs::read(&head_path).unwrap(), head_before);
        let mut staged = Vec::new();
        let (mut reopened, coverage) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            resources,
            Hooks::default(),
            |frame| {
                staged.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(coverage.witnessed_head, 2);
        assert_eq!(coverage.recovered_head, 2);
        assert_eq!(reopened.head(), 2);
        assert_eq!(
            staged,
            [
                (1, b"first-runtime-record".to_vec()),
                (2, b"second-runtime-record".to_vec())
            ]
        );
        assert_eq!(reopened.append(b"third-runtime-record").unwrap(), 3);
        drop(reopened);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let mut final_records = Vec::new();
        let (final_runtime, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |frame| {
                final_records.push(frame.commit_seq);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(final_runtime.head(), 3);
        assert_eq!(final_records, [1, 2, 3]);
        let mut replayed = Vec::new();
        assert_eq!(
            final_runtime
                .visit_authenticated_records(|frame| {
                    replayed.push((frame.commit_seq, frame.payload));
                    Ok(())
                })
                .unwrap(),
            3
        );
        assert_eq!(
            replayed,
            [
                (1, b"first-runtime-record".to_vec()),
                (2, b"second-runtime-record".to_vec()),
                (3, b"third-runtime-record".to_vec())
            ]
        );

        let later_segment = files::encrypted_segment_path(&root.path().join("wal"), 3);
        let mut bytes = std::fs::read(&later_segment).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(later_segment, bytes).unwrap();
        let mut provisional = Vec::new();
        assert!(final_runtime
            .visit_authenticated_records(|frame| {
                provisional.push(frame.commit_seq);
                Ok(())
            })
            .is_err());
        assert!(provisional.starts_with(&[1, 2]));
    }

    #[test]
    fn frozen_range_reader_delivers_exact_intersections_with_bounded_amplification() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let operation_base = governor.clone();
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        for sequence in 1_u64..=6 {
            assert_eq!(
                runtime
                    .append(format!("range-record-{sequence}").as_bytes())
                    .unwrap(),
                sequence
            );
            if sequence == 2 || sequence == 4 {
                runtime.rotate().unwrap();
            }
        }

        let mut delivered = Vec::new();
        let inspection = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(3, 5).unwrap(), |frame| {
                delivered.push((frame.commit_seq, frame.payload));
                Ok(())
            })
            .unwrap();
        assert_eq!(
            delivered,
            [
                (3, b"range-record-3".to_vec()),
                (4, b"range-record-4".to_vec()),
                (5, b"range-record-5".to_vec())
            ]
        );
        assert_eq!(inspection.first_commit_seq, 3);
        assert_eq!(inspection.last_commit_seq, 5);
        assert_eq!(inspection.record_count, 3);
        assert_eq!(inspection.selected_segments, 2);
        assert_eq!(inspection.scanned_records, 4);

        let operation_memory = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        let (operation_io, observer) = operation_base
            .observe_operation(
                &operation_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024,
                    maximum_metadata_operations: 1024,
                },
                Deadline::after(std::time::Duration::from_secs(30)),
            )
            .unwrap();
        let mut observed = Vec::new();
        runtime
            .visit_authenticated_range_with_io_until(
                crate::WalCommitRange::new(3, 5).unwrap(),
                &operation_io,
                Deadline::after(std::time::Duration::from_secs(30)),
                |frame| {
                    observed.push(frame.commit_seq);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(observed, [3, 4, 5]);
        let operation_receipt = observer.seal().unwrap();
        assert!(operation_receipt.completed_read_bytes > 0);
        assert_eq!(operation_receipt.completed_write_bytes, 0);

        let foreign = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let foreign_memory = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        let (foreign, observer) = foreign
            .observe_operation(
                &foreign_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024,
                    maximum_metadata_operations: 1024,
                },
                Deadline::after(std::time::Duration::from_secs(30)),
            )
            .unwrap();
        let decrypts = provider.decrypts.load(Ordering::SeqCst);
        let mut called = false;
        let error = runtime
            .visit_authenticated_range_with_io_until(
                crate::WalCommitRange::new(3, 5).unwrap(),
                &foreign,
                Deadline::after(std::time::Duration::from_secs(30)),
                |_| {
                    called = true;
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "IO_OPERATION_DOMAIN");
        assert!(!called);
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
        assert_eq!(observer.seal().unwrap().completed_data_bytes, 0);

        let mut sealed_only = Vec::new();
        let inspection = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(1, 2).unwrap(), |frame| {
                sealed_only.push(frame.commit_seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(sealed_only, [1, 2]);
        assert_eq!(inspection.selected_segments, 1);
        assert_eq!(inspection.scanned_records, 2);

        let mut called = false;
        let ahead = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(6, 7).unwrap(), |_| {
                called = true;
                Ok(())
            })
            .unwrap_err();
        assert_eq!(ahead.code, "REPLICATION_RANGE_AHEAD");
        assert!(!called);

        let deadline = runtime
            .visit_authenticated_range_until(
                crate::WalCommitRange::new(1, 1).unwrap(),
                Deadline::after(std::time::Duration::ZERO),
                |_| {
                    called = true;
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(deadline.code, "DEADLINE_EXCEEDED");
        assert!(!called);

        let callback = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(3, 3).unwrap(), |_| {
                Err(cognivium_common::StableError::new(
                    "TEST_RANGE_ABORT",
                    "test range callback rejected the record",
                ))
            })
            .unwrap_err();
        assert_eq!(callback.code, "TEST_RANGE_ABORT");

        drop(runtime);
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let read_only = crate::encrypted_runtime::EncryptedWalReadOnly::open_existing_with_resources(
            root.path(),
            runtime_resources(config, governor, memory, provider),
        )
        .unwrap();
        let mut read_only_records = Vec::new();
        let inspection = read_only
            .visit_authenticated_range(crate::WalCommitRange::new(4, 6).unwrap(), |frame| {
                read_only_records.push(frame.commit_seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(read_only_records, [4, 5, 6]);
        assert_eq!(inspection.selected_segments, 2);
        assert_eq!(inspection.scanned_records, 4);
    }

    #[test]
    fn frozen_range_reader_skips_unselected_bytes_and_rejects_selected_corruption() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, Arc::new(provider)),
            Hooks::default(),
        )
        .unwrap();
        for sequence in 1_u64..=5 {
            assert_eq!(runtime.append(&sequence.to_le_bytes()).unwrap(), sequence);
            if sequence == 2 || sequence == 4 {
                runtime.rotate().unwrap();
            }
        }

        let head = root.path().join("wal/MANIFEST.head");
        let intact_head = std::fs::read(&head).unwrap();
        let mut corrupt_head = intact_head.clone();
        corrupt_head[0] ^= 1;
        std::fs::write(&head, corrupt_head).unwrap();
        let mut called = false;
        assert!(runtime
            .visit_authenticated_range(crate::WalCommitRange::new(3, 5).unwrap(), |_| {
                called = true;
                Ok(())
            })
            .is_err());
        assert!(!called);
        std::fs::write(head, intact_head).unwrap();

        let prefix = files::encrypted_segment_path(&root.path().join("wal"), 1);
        let mut bytes = std::fs::read(&prefix).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(prefix, bytes).unwrap();
        let mut delivered = Vec::new();
        let inspection = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(3, 5).unwrap(), |frame| {
                delivered.push(frame.commit_seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(delivered, [3, 4, 5]);
        assert_eq!(inspection.selected_segments, 2);

        let selected = files::encrypted_segment_path(&root.path().join("wal"), 2);
        let mut bytes = std::fs::read(&selected).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(selected, bytes).unwrap();
        let mut provisional = Vec::new();
        let error = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(3, 5).unwrap(), |frame| {
                provisional.push(frame.commit_seq);
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.code, "WAL_CORRUPT");
        assert!(provisional.iter().all(|sequence| (3..=5).contains(sequence)));
    }

    #[test]
    fn frozen_range_reader_requires_reseed_below_retention_anchor() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, Arc::new(provider)),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"retained-1").unwrap(), 1);
        runtime.rotate().unwrap();
        assert_eq!(runtime.append(b"retained-2").unwrap(), 2);
        runtime
            .advance_retention(crate::WalRetentionAnchor {
                commit_seq: 2,
                provider: "cognivium.recovery-pack.local.v2".into(),
                artifact_path: "recovery-encrypted/PACK-00000000000000000001.cvpack.enc".into(),
                artifact_format_version: 2,
                artifact_bytes: 128,
                artifact_digest: cognivium_common::Digest::blake3(b"range-retention-pack"),
                first_commit_seq: 1,
                last_commit_seq: 2,
                record_count: 2,
                provider_descriptor: serde_json::json!({"validated": true}),
            })
            .unwrap();

        let mut called = false;
        let error = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(2, 2).unwrap(), |_| {
                called = true;
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.code, "REPLICA_RESEED_REQUIRED");
        assert!(!called);

        assert_eq!(runtime.append(b"live-suffix").unwrap(), 3);
        let mut suffix = Vec::new();
        let inspection = runtime
            .visit_authenticated_range(crate::WalCommitRange::new(3, 3).unwrap(), |frame| {
                suffix.push((frame.commit_seq, frame.payload));
                Ok(())
            })
            .unwrap();
        assert_eq!(suffix, [(3, b"live-suffix".to_vec())]);
        assert_eq!(inspection.record_count, 1);
        assert_eq!(inspection.selected_segments, 1);
    }

    #[test]
    fn retention_plan_is_redacted_owner_bound_monotonic_and_suffix_stable() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"planned-prefix").unwrap(), 1);
        let next_epoch = runtime.next_retention_epoch().unwrap();
        let error = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap_err();
        assert_eq!(error.code, "WAL_RETENTION_ROTATION_REQUIRED");
        assert_eq!(runtime.next_retention_epoch().unwrap(), next_epoch);

        runtime.rotate().unwrap();
        let kms_before_plan = (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        );
        let first = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        assert_eq!(first.frozen_head(), 1);
        assert_eq!(first.mode(), crate::EncryptedWalRetentionPlanMode::Advance);
        first.validate_predecessor_snapshot(None, None).unwrap();
        assert!(
            first
                .validate_predecessor_snapshot(None, Some(0))
                .is_err()
        );
        first
            .validate_candidate_context(DATABASE, DOMAIN, first.retention_epoch())
            .unwrap();
        assert!(
            first
                .validate_candidate_context([99; 16], DOMAIN, first.retention_epoch())
                .is_err()
        );
        let debug = format!("{first:?}");
        assert!(!debug.contains(KEY));
        assert!(!debug.contains(root.path().to_string_lossy().as_ref()));
        runtime.validate_retention_plan(&first).unwrap();
        assert_eq!(
            (
                provider.generates.load(Ordering::SeqCst),
                provider.decrypts.load(Ordering::SeqCst),
            ),
            kms_before_plan
        );

        assert_eq!(runtime.append(b"concurrent-suffix").unwrap(), 2);
        runtime.validate_retention_plan(&first).unwrap();
        runtime.rotate().unwrap();
        runtime.validate_retention_plan(&first).unwrap();

        let decrypts_before_prefix = provider.decrypts.load(Ordering::SeqCst);
        let mut frozen = Vec::new();
        assert_eq!(
            first
                .visit_authenticated_records(|frame| {
                    frozen.push((frame.commit_seq, frame.payload));
                    Ok(())
                })
                .unwrap(),
            1
        );
        assert_eq!(frozen, [(1, b"planned-prefix".to_vec())]);
        assert_eq!(
            provider.decrypts.load(Ordering::SeqCst),
            decrypts_before_prefix + 1
        );

        let suffix_path = files::encrypted_segment_path(&root.path().join("wal"), 2);
        let mut suffix_bytes = std::fs::read(&suffix_path).unwrap();
        *suffix_bytes.last_mut().unwrap() ^= 1;
        std::fs::write(&suffix_path, suffix_bytes).unwrap();
        let mut prefix_only = Vec::new();
        first
            .visit_authenticated_records(|frame| {
                prefix_only.push(frame.commit_seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(prefix_only, [1]);

        let second = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        assert!(second.retention_epoch() > first.retention_epoch());
        assert_eq!(
            runtime.validate_retention_plan(&first).unwrap_err().code,
            "ENCRYPTION_RETENTION_PLAN_STALE"
        );
        runtime.validate_retention_plan(&second).unwrap();

        let (other_root, config, governor, memory, provider) = fixture();
        write_runtime_root(other_root.path());
        let other = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            other_root.path(),
            runtime_resources(config, governor, memory, Arc::new(provider)),
            Hooks::default(),
        )
        .unwrap();
        let error = other.validate_retention_plan(&second).unwrap_err();
        assert_eq!(error.code, "ENCRYPTION_RETENTION_PLAN_STALE");
        assert!(error.retryable);

        let prefix_path = files::encrypted_segment_path(&root.path().join("wal"), 1);
        let mut prefix_bytes = std::fs::read(&prefix_path).unwrap();
        *prefix_bytes.last_mut().unwrap() ^= 1;
        std::fs::write(prefix_path, prefix_bytes).unwrap();
        assert!(first.visit_authenticated_records(|_| Ok(())).is_err());
    }

    #[test]
    fn retained_head_only_prepares_refresh_mode_with_a_new_epoch() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"refresh-source").unwrap(), 1);
        let anchor = crate::WalRetentionAnchor {
            commit_seq: 1,
            provider: "cognivium.recovery-pack.local.v2".into(),
            artifact_path: "recovery-encrypted/PACK-00000000000000000001.cvpack.enc".into(),
            artifact_format_version: 2,
            artifact_bytes: 128,
            artifact_digest: cognivium_common::Digest::blake3(b"old-pack"),
            first_commit_seq: 1,
            last_commit_seq: 1,
            record_count: 1,
            provider_descriptor: serde_json::json!({"validated": true}),
        };
        runtime.advance_retention(anchor.clone()).unwrap();
        assert_eq!(
            runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap_err()
                .code,
            "WAL_RETENTION_PLAN_MODE_INVALID"
        );
        let previous_epoch = runtime.retention_anchor_epoch().unwrap();
        let refresh = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Refresh,
            )
            .unwrap();
        assert_eq!(refresh.frozen_head(), 1);
        assert_eq!(refresh.mode(), crate::EncryptedWalRetentionPlanMode::Refresh);
        assert!(refresh.retention_epoch() > previous_epoch);
        refresh
            .validate_predecessor_snapshot(Some(&anchor), Some(previous_epoch))
            .unwrap();
        let mut wrong_anchor = anchor.clone();
        wrong_anchor.artifact_bytes += 1;
        assert!(
            refresh
                .validate_predecessor_snapshot(Some(&wrong_anchor), Some(previous_epoch))
                .is_err()
        );
        runtime.validate_retention_plan(&refresh).unwrap();
        let decrypts = provider.decrypts.load(Ordering::SeqCst);
        let mut visited = false;
        assert_eq!(
            refresh
                .visit_authenticated_records(|_| {
                    visited = true;
                    Ok(())
                })
                .unwrap(),
            1
        );
        assert!(!visited);
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
    }

    #[test]
    fn planned_retention_preserves_current_and_rotated_suffix_on_reopen() {
        for rotate_suffix in [false, true] {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(provider);
            let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                Hooks::default(),
            )
            .unwrap();
            assert_eq!(runtime.append(b"planned-prefix").unwrap(), 1);
            runtime.rotate().unwrap();
            let plan = runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap();
            let epoch = plan.retention_epoch();
            assert_eq!(runtime.append(b"live-suffix-2").unwrap(), 2);
            let expected = if rotate_suffix {
                runtime.rotate().unwrap();
                assert_eq!(runtime.append(b"live-suffix-3").unwrap(), 3);
                vec![
                    (2, b"live-suffix-2".to_vec()),
                    (3, b"live-suffix-3".to_vec()),
                ]
            } else {
                vec![(2, b"live-suffix-2".to_vec())]
            };
            let anchor = planned_anchor(1, if rotate_suffix { "advance-b" } else { "advance-a" });
            runtime
                .publish_retention_plan(plan, anchor.clone())
                .unwrap();
            assert_eq!(runtime.retention_anchor(), Some(&anchor));
            assert_eq!(runtime.retention_anchor_epoch(), Some(epoch));
            assert_eq!(runtime.head(), expected.last().unwrap().0);
            let mut selected = Vec::new();
            assert_eq!(
                runtime
                    .visit_authenticated_records(|frame| {
                        selected.push((frame.commit_seq, frame.payload));
                        Ok(())
                    })
                    .unwrap(),
                runtime.head()
            );
            assert_eq!(selected, expected);
            drop(runtime);

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let mut reopened_records = Vec::new();
            let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                root.path(),
                runtime_resources(config, governor, memory, provider),
                Hooks::default(),
                |frame| {
                    reopened_records.push((frame.commit_seq, frame.payload));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(reopened.retention_anchor(), Some(&anchor));
            assert_eq!(reopened.retention_anchor_epoch(), Some(epoch));
            assert_eq!(reopened_records, expected);
        }
    }

    #[test]
    fn prepared_retention_generates_four_keys_outside_runtime_and_publishes_suffix() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"prepared-prefix").unwrap(), 1);
        runtime.rotate().unwrap();
        let plan = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        assert_eq!(runtime.append(b"prepared-suffix").unwrap(), 2);
        let anchor = planned_anchor(1, "prepared-success");
        let directory = root.path().join("wal");
        let entries_before = std::fs::read_dir(&directory).unwrap().count();
        let head_before = std::fs::read(directory.join("MANIFEST.head")).unwrap();
        let kms_before_capture = (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        );
        let request = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap();
        let request_debug = format!("{request:?}");
        assert!(!request_debug.contains(KEY));
        assert!(!request_debug.contains(root.path().to_string_lossy().as_ref()));
        assert_eq!(
            (
                provider.generates.load(Ordering::SeqCst),
                provider.decrypts.load(Ordering::SeqCst),
            ),
            kms_before_capture
        );

        let prepared = request.prepare().unwrap();
        let prepared_debug = format!("{prepared:?}");
        assert!(!prepared_debug.contains(KEY));
        assert!(!prepared_debug.contains(root.path().to_string_lossy().as_ref()));
        assert_eq!(
            provider.generates.load(Ordering::SeqCst),
            kms_before_capture.0 + 4
        );
        assert_eq!(std::fs::read_dir(&directory).unwrap().count(), entries_before);
        assert_eq!(
            std::fs::read(directory.join("MANIFEST.head")).unwrap(),
            head_before
        );
        let generates_before_publish = provider.generates.load(Ordering::SeqCst);
        runtime
            .publish_prepared_retention(&plan, &anchor, prepared)
            .unwrap();
        let consumed = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap_err();
        assert_eq!(consumed.code, "ENCRYPTION_RETENTION_PLAN_STALE");
        assert!(consumed.retryable);
        assert_eq!(
            provider.generates.load(Ordering::SeqCst),
            generates_before_publish
        );
        assert_eq!(runtime.retention_anchor(), Some(&anchor));
        assert_eq!(runtime.head(), 2);
        let mut records = Vec::new();
        runtime
            .visit_authenticated_records(|frame| {
                records.push((frame.commit_seq, frame.payload));
                Ok(())
            })
            .unwrap();
        assert_eq!(records, [(2, b"prepared-suffix".to_vec())]);
    }

    #[test]
    fn retention_deadlines_stop_prefix_prepare_and_c3_without_poisoning_writer() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"deadline-prefix").unwrap(), 1);
        runtime.rotate().unwrap();
        let plan = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        let callbacks = AtomicUsize::new(0);
        let decrypts_before = provider.decrypts.load(Ordering::SeqCst);
        let error = plan
            .visit_authenticated_records_until(
                Deadline::after(std::time::Duration::ZERO),
                |_| {
                    callbacks.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts_before);

        let anchor = planned_anchor(1, "deadline-retention");
        let request = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap();
        let directory = root.path().join("wal");
        let entries_before = std::fs::read_dir(&directory).unwrap().count();
        let generates_before = provider.generates.load(Ordering::SeqCst);
        let error = request
            .prepare_until(Deadline::after(std::time::Duration::ZERO))
            .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert_eq!(
            provider.generates.load(Ordering::SeqCst),
            generates_before
        );
        assert_eq!(std::fs::read_dir(&directory).unwrap().count(), entries_before);

        let prepared = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap()
            .prepare()
            .unwrap();
        let error = runtime
            .publish_prepared_retention_with_retirement_until(
                &plan,
                &anchor,
                prepared,
                Deadline::after(std::time::Duration::ZERO),
            )
            .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert_eq!(runtime.append(b"deadline-c3-live").unwrap(), 2);

        let prepared = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap()
            .prepare()
            .unwrap();
        let deadline = Deadline::after(std::time::Duration::from_secs(2));
        runtime
            .publish_prepared_retention_with_retirement_until(
                &plan, &anchor, prepared, deadline,
            )
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2_100));
        assert_eq!(runtime.append(b"deadline-new-current").unwrap(), 3);
    }

    #[test]
    fn late_retention_kms_decrypt_does_not_deliver_prefix_records() {
        let (root, config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(GatedProvider::default());
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"late-decrypt-prefix").unwrap(), 1);
        runtime.rotate().unwrap();
        let plan = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        let callbacks = Arc::new(AtomicUsize::new(0));
        let thread_callbacks = callbacks.clone();
        provider.arm_next_decrypt();
        let visit_thread = std::thread::spawn(move || {
            plan.visit_authenticated_records_until(
                Deadline::after(std::time::Duration::from_millis(100)),
                |_| {
                    thread_callbacks.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
            )
        });
        provider.wait_until_entered();
        std::thread::sleep(std::time::Duration::from_millis(150));
        provider.release();
        let error = visit_thread.join().unwrap().unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(runtime.append(b"late-decrypt-live").unwrap(), 2);
    }

    #[test]
    fn prepared_retention_binds_candidate_fingerprint_without_consuming_proof() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"candidate-fingerprint").unwrap(), 1);
        runtime.rotate().unwrap();
        let plan = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        let anchor = planned_anchor(1, "candidate-correct");
        let prepared = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap()
            .prepare()
            .unwrap();
        let wrong = planned_anchor(1, "candidate-wrong");
        let directory = root.path().join("wal");
        let head_before = std::fs::read(directory.join("MANIFEST.head")).unwrap();
        let entries_before = std::fs::read_dir(&directory).unwrap().count();
        let kms_before = (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        );
        let error = runtime
            .publish_prepared_retention(&plan, &wrong, prepared)
            .unwrap_err();
        assert_eq!(error.code, "ENCRYPTION_RETENTION_PLAN_STALE");
        assert!(error.retryable);
        assert_eq!(
            std::fs::read(directory.join("MANIFEST.head")).unwrap(),
            head_before
        );
        assert_eq!(std::fs::read_dir(&directory).unwrap().count(), entries_before);
        assert_eq!(
            (
                provider.generates.load(Ordering::SeqCst),
                provider.decrypts.load(Ordering::SeqCst),
            ),
            kms_before
        );

        let retry = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap()
            .prepare()
            .unwrap();
        runtime
            .publish_prepared_retention(&plan, &anchor, retry)
            .unwrap();
        assert_eq!(runtime.retention_anchor(), Some(&anchor));
    }

    #[test]
    fn prepared_retention_kms_gate_does_not_borrow_live_runtime() {
        let (root, config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(GatedProvider::default());
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"gate-prefix").unwrap(), 1);
        runtime.rotate().unwrap();
        let plan = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        let anchor = planned_anchor(1, "kms-gate");
        let request = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap();
        let generates_before = provider.generates.load(Ordering::SeqCst);
        provider.arm_next();
        let prepare_thread = std::thread::spawn(move || request.prepare());
        provider.wait_until_entered();

        assert_eq!(runtime.append(b"foreground-during-kms").unwrap(), 2);
        provider.release();
        let prepared = prepare_thread.join().unwrap().unwrap();
        assert_eq!(
            provider.generates.load(Ordering::SeqCst),
            generates_before + 4
        );
        let error = runtime
            .publish_prepared_retention(&plan, &anchor, prepared)
            .unwrap_err();
        assert_eq!(error.code, "ENCRYPTION_RETENTION_PLAN_STALE");
        assert!(error.retryable);
        let retry = runtime
            .capture_retention_publication(&plan, &anchor)
            .unwrap()
            .prepare()
            .unwrap();
        runtime
            .publish_prepared_retention(&plan, &anchor, retry)
            .unwrap();
        assert_eq!(runtime.append(b"foreground-after-stale").unwrap(), 3);
    }

    #[test]
    fn prepared_retention_each_kms_failure_leaves_no_files_and_writer_live() {
        for fail_offset in 1..=4 {
            let (root, config, governor, memory, _) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(GatedProvider::default());
            let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                Hooks::default(),
            )
            .unwrap();
            assert_eq!(runtime.append(b"kms-failure-prefix").unwrap(), 1);
            runtime.rotate().unwrap();
            let plan = runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap();
            let anchor = planned_anchor(1, &format!("kms-failure-{fail_offset}"));
            let request = runtime
                .capture_retention_publication(&plan, &anchor)
                .unwrap();
            let directory = root.path().join("wal");
            let entries_before = std::fs::read_dir(&directory).unwrap().count();
            let head_before = std::fs::read(directory.join("MANIFEST.head")).unwrap();
            provider.fail_generate_offset(fail_offset);
            assert!(request.prepare().is_err(), "offset {fail_offset}");
            assert_eq!(
                std::fs::read_dir(&directory).unwrap().count(),
                entries_before,
                "offset {fail_offset}"
            );
            assert_eq!(
                std::fs::read(directory.join("MANIFEST.head")).unwrap(),
                head_before,
                "offset {fail_offset}"
            );
            let retry = runtime
                .capture_retention_publication(&plan, &anchor)
                .unwrap()
                .prepare()
                .unwrap();
            runtime
                .publish_prepared_retention(&plan, &anchor, retry)
                .unwrap();
            assert_eq!(runtime.retention_anchor(), Some(&anchor));
            assert_eq!(
                runtime.append(b"writer-after-kms-failure").unwrap(),
                2,
                "offset {fail_offset}"
            );
        }
    }

    #[test]
    fn prepared_retention_is_owner_bound_before_publication_io() {
        let (first_root, config, governor, memory, first_provider) = fixture();
        write_runtime_root(first_root.path());
        let first_provider = Arc::new(first_provider);
        let mut first = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            first_root.path(),
            runtime_resources(config, governor, memory, first_provider),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(first.append(b"cross-owner-prefix").unwrap(), 1);
        first.rotate().unwrap();
        let plan = first
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        let anchor = planned_anchor(1, "cross-owner");
        let prepared = first
            .capture_retention_publication(&plan, &anchor)
            .unwrap()
            .prepare()
            .unwrap();

        let (second_root, config, governor, memory, second_provider) = fixture();
        write_runtime_root(second_root.path());
        let second_provider = Arc::new(second_provider);
        let mut second = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            second_root.path(),
            runtime_resources(
                config,
                governor,
                memory,
                second_provider.clone(),
            ),
            Hooks::default(),
        )
        .unwrap();
        let directory = second_root.path().join("wal");
        let head_before = std::fs::read(directory.join("MANIFEST.head")).unwrap();
        let kms_before = (
            second_provider.generates.load(Ordering::SeqCst),
            second_provider.decrypts.load(Ordering::SeqCst),
        );
        let error = second
            .publish_prepared_retention(&plan, &anchor, prepared)
            .unwrap_err();
        assert_eq!(error.code, "ENCRYPTION_RETENTION_PLAN_STALE");
        assert!(error.retryable);
        assert_eq!(
            std::fs::read(directory.join("MANIFEST.head")).unwrap(),
            head_before
        );
        assert_eq!(
            (
                second_provider.generates.load(Ordering::SeqCst),
                second_provider.decrypts.load(Ordering::SeqCst),
            ),
            kms_before
        );
        assert_eq!(second.append(b"second-owner-live").unwrap(), 1);
    }

    #[test]
    fn prepared_retention_faults_reopen_only_complete_old_or_new_publication() {
        for point in [
            FaultPoint::V4SegmentFileSynced,
            FaultPoint::V4WitnessFileSynced,
            FaultPoint::V4SlotFileSynced,
            FaultPoint::V4HeadReplaced,
        ] {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(provider);
            let hooks = Hooks::default();
            let controller = hooks.controller.clone();
            let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                hooks,
            )
            .unwrap();
            assert_eq!(runtime.append(b"prepared-fault-prefix").unwrap(), 1);
            runtime.rotate().unwrap();
            let plan = runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap();
            assert_eq!(runtime.append(b"prepared-fault-suffix").unwrap(), 2);
            let anchor = planned_anchor(1, &format!("prepared-fault-{point:?}"));
            let prepared = runtime
                .capture_retention_publication(&plan, &anchor)
                .unwrap()
                .prepare()
                .unwrap();
            let generates_before_publish = provider.generates.load(Ordering::SeqCst);
            controller.arm(point, 1, FaultAction::Error).unwrap();
            assert_eq!(
                runtime
                    .publish_prepared_retention(&plan, &anchor, prepared)
                    .unwrap_err()
                    .code,
                "INJECTED_IO_ERROR",
                "{point:?}"
            );
            assert!(controller.was_triggered(), "{point:?}");
            assert_eq!(
                provider.generates.load(Ordering::SeqCst),
                generates_before_publish,
                "{point:?}"
            );
            assert_eq!(
                runtime.append(b"must-reopen").unwrap_err().code,
                "RECOVERY_REQUIRED",
                "{point:?}"
            );
            drop(runtime);

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let mut records = Vec::new();
            let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                Hooks::default(),
                |frame| {
                    records.push((frame.commit_seq, frame.payload));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(reopened.head(), 2, "{point:?}");
            if point == FaultPoint::V4HeadReplaced {
                assert_eq!(reopened.retention_anchor(), Some(&anchor), "{point:?}");
                assert_eq!(
                    records,
                    [(2, b"prepared-fault-suffix".to_vec())],
                    "{point:?}"
                );
            } else {
                assert!(reopened.retention_anchor().is_none(), "{point:?}");
                assert_eq!(
                    records,
                    [
                        (1, b"prepared-fault-prefix".to_vec()),
                        (2, b"prepared-fault-suffix".to_vec())
                    ],
                    "{point:?}"
                );
            }
        }
    }

    #[test]
    fn prepared_retention_rejects_append_and_orphan_before_consuming_current() {
        for drift in ["append", "rotation", "new-plan", "orphan"] {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(provider);
            let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                Hooks::default(),
            )
            .unwrap();
            assert_eq!(runtime.append(b"stale-prefix").unwrap(), 1);
            runtime.rotate().unwrap();
            let plan = runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap();
            let anchor = planned_anchor(1, drift);
            let request = runtime
                .capture_retention_publication(&plan, &anchor)
                .unwrap();
            let prepared = request.prepare().unwrap();
            let directory = root.path().join("wal");
            match drift {
                "append" => assert_eq!(runtime.append(b"raced-append").unwrap(), 2),
                "rotation" => runtime.rotate().unwrap(),
                "new-plan" => {
                    let _new_plan = runtime
                        .prepare_retention_plan_at_sealed_head(
                            crate::EncryptedWalRetentionPlanMode::Advance,
                        )
                        .unwrap();
                }
                "orphan" => {
                    std::fs::write(directory.join("WAL-999999.enc"), b"orphan").unwrap();
                }
                _ => unreachable!(),
            }
            let head_before = std::fs::read(directory.join("MANIFEST.head")).unwrap();
            let entries_before = std::fs::read_dir(&directory).unwrap().count();
            let generates_before = provider.generates.load(Ordering::SeqCst);
            let error = runtime
                .publish_prepared_retention(&plan, &anchor, prepared)
                .unwrap_err();
            assert_eq!(error.code, "ENCRYPTION_RETENTION_PLAN_STALE", "{drift}");
            assert!(error.retryable, "{drift}");
            assert_eq!(
                std::fs::read(directory.join("MANIFEST.head")).unwrap(),
                head_before,
                "{drift}"
            );
            assert_eq!(
                std::fs::read_dir(&directory).unwrap().count(),
                entries_before,
                "{drift}"
            );
            assert_eq!(
                provider.generates.load(Ordering::SeqCst),
                generates_before,
                "{drift}"
            );
            assert!(runtime.append(b"writer-remains-live").is_ok(), "{drift}");
        }
    }

    #[test]
    fn planned_refresh_preserves_suffix_and_wrong_anchor_has_no_io() {
        {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(provider);
            let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                Hooks::default(),
            )
            .unwrap();
            assert_eq!(runtime.append(b"wrong-anchor-prefix").unwrap(), 1);
            runtime.rotate().unwrap();
            let stale = runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap();
            let plan = runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap();
            let before_head = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
            let before_entries = std::fs::read_dir(root.path().join("wal")).unwrap().count();
            let before_kms = (
                provider.generates.load(Ordering::SeqCst),
                provider.decrypts.load(Ordering::SeqCst),
            );
            let stale_error = runtime
                .publish_retention_plan(stale, planned_anchor(1, "stale-plan"))
                .unwrap_err();
            assert_eq!(stale_error.code, "ENCRYPTION_RETENTION_PLAN_STALE");
            assert!(stale_error.retryable);
            assert!(
                runtime
                    .publish_retention_plan(plan, planned_anchor(2, "wrong-head"))
                    .is_err()
            );
            assert_eq!(
                std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
                before_head
            );
            assert_eq!(
                std::fs::read_dir(root.path().join("wal")).unwrap().count(),
                before_entries
            );
            assert_eq!(
                (
                    provider.generates.load(Ordering::SeqCst),
                    provider.decrypts.load(Ordering::SeqCst),
                ),
                before_kms
            );
            assert_eq!(runtime.append(b"still-active").unwrap(), 2);
        }

        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"refresh-prefix").unwrap(), 1);
        let old = planned_anchor(1, "old-refresh");
        runtime.advance_retention(old).unwrap();
        let plan = runtime
            .prepare_retention_plan_at_sealed_head(
                crate::EncryptedWalRetentionPlanMode::Refresh,
            )
            .unwrap();
        let epoch = plan.retention_epoch();
        assert_eq!(runtime.append(b"refresh-suffix").unwrap(), 2);
        let refreshed = planned_anchor(1, "new-refresh");
        runtime
            .publish_retention_plan(plan, refreshed.clone())
            .unwrap();
        assert_eq!(runtime.retention_anchor(), Some(&refreshed));
        assert_eq!(runtime.retention_anchor_epoch(), Some(epoch));
        let mut suffix = Vec::new();
        assert_eq!(
            runtime
                .visit_authenticated_records(|frame| {
                    suffix.push((frame.commit_seq, frame.payload));
                    Ok(())
                })
                .unwrap(),
            2
        );
        assert_eq!(suffix, [(2, b"refresh-suffix".to_vec())]);
    }

    #[test]
    fn long_lived_runtime_publishes_retention_and_reopens_suffix() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"first-retained-record").unwrap(), 1);
        runtime.rotate().unwrap();
        assert_eq!(runtime.append(b"second-retained-record").unwrap(), 2);
        assert_eq!(runtime.next_retention_generation().unwrap(), 3);

        let artifact = b"caller-validated-durable-recovery-artifact";
        let recovery = root.path().join("recovery-encrypted");
        std::fs::create_dir(&recovery).unwrap();
        let file_name = "PACK-00000000000000000001.cvpack.enc";
        let file = std::fs::File::create(recovery.join(file_name)).unwrap();
        use std::io::Write;
        (&file).write_all(artifact).unwrap();
        file.sync_all().unwrap();
        let anchor = crate::WalRetentionAnchor {
            commit_seq: 2,
            provider: "cognivium.recovery-pack.local.v2".into(),
            artifact_path: format!("recovery-encrypted/{file_name}"),
            artifact_format_version: 2,
            artifact_bytes: artifact.len() as u64,
            artifact_digest: cognivium_common::Digest::blake3(artifact),
            first_commit_seq: 1,
            last_commit_seq: 2,
            record_count: 2,
            provider_descriptor: serde_json::json!({"validated": true}),
        };
        let head_path = root.path().join("wal/MANIFEST.head");
        let before = std::fs::read(&head_path).unwrap();
        let mut premature = anchor.clone();
        premature.commit_seq = 1;
        premature.last_commit_seq = 1;
        premature.record_count = 1;
        assert!(runtime.advance_retention(premature).is_err());
        assert_eq!(std::fs::read(&head_path).unwrap(), before);
        runtime.advance_retention(anchor.clone()).unwrap();
        assert_eq!(runtime.retention_anchor(), Some(&anchor));
        assert_eq!(runtime.retention_anchor_generation(), Some(3));
        assert_eq!(runtime.head(), 2);
        let mut retained_records = Vec::new();
        assert_eq!(
            runtime
                .visit_authenticated_records(|frame| {
                    retained_records.push(frame.commit_seq);
                    Ok(())
                })
                .unwrap(),
            2
        );
        assert!(retained_records.is_empty());
        assert!(files::encrypted_segment_path(&root.path().join("wal"), 1).is_file());
        assert_eq!(runtime.append(b"suffix-record").unwrap(), 3);
        drop(runtime);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let mut suffix = Vec::new();
        let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |frame| {
                suffix.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(reopened.retention_anchor(), Some(&anchor));
        assert_eq!(reopened.retention_anchor_generation(), Some(3));
        assert_eq!(reopened.head(), 3);
        assert_eq!(suffix, [(3, b"suffix-record".to_vec())]);
    }

    #[test]
    fn long_lived_retention_keeps_crash_uncertainty_and_settlement() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut initial = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        let witness = root.path().join("wal/WITNESS-000001.enc");
        let witnessed_bytes = std::fs::metadata(&witness).unwrap().len();
        assert_eq!(initial.append(b"uncertain-record").unwrap(), 1);
        drop(initial);
        let witness_file = std::fs::OpenOptions::new()
            .write(true)
            .open(&witness)
            .unwrap();
        witness_file.set_len(witnessed_bytes).unwrap();
        witness_file.sync_all().unwrap();

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let (mut runtime, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(runtime.unresolved_commits().len(), 1);
        let artifact = b"verified-crash-recovery-artifact";
        std::fs::create_dir(root.path().join("recovery-encrypted")).unwrap();
        std::fs::write(
            root.path().join("recovery-encrypted/PACK-00000000000000000001.cvpack.enc"),
            artifact,
        )
        .unwrap();
        let anchor = crate::WalRetentionAnchor {
            commit_seq: 1,
            provider: "cognivium.recovery-pack.local.v2".into(),
            artifact_path: "recovery-encrypted/PACK-00000000000000000001.cvpack.enc".into(),
            artifact_format_version: 2,
            artifact_bytes: artifact.len() as u64,
            artifact_digest: cognivium_common::Digest::blake3(artifact),
            first_commit_seq: 1,
            last_commit_seq: 1,
            record_count: 1,
            provider_descriptor: serde_json::json!({"validated": true}),
        };
        let pointer = root.path().join("wal/MANIFEST.head");
        let before = std::fs::read(&pointer).unwrap();
        assert!(runtime.advance_retention(anchor.clone()).is_err());
        assert_eq!(std::fs::read(&pointer).unwrap(), before);
        let proof = crate::encrypted_runtime::EncryptedWalSettlementProof {
            covered_range_count: 1,
            covered_head: 1,
            record_count: 1,
            replay_digest: [0x5a; 32],
        };
        runtime.publish_settlement(proof).unwrap();
        assert_eq!(runtime.next_retention_generation().unwrap(), 4);
        runtime.advance_retention(anchor.clone()).unwrap();
        assert_eq!(runtime.unresolved_commits().len(), 1);
        assert_eq!(runtime.retention_anchor_generation(), Some(4));
        assert_eq!(runtime.settlement_checkpoint().unwrap(), Some(proof));
        drop(runtime);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let mut suffix = Vec::new();
        let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |frame| {
                suffix.push(frame.commit_seq);
                Ok(())
            },
        )
        .unwrap();
        assert!(suffix.is_empty());
        assert_eq!(reopened.retention_anchor(), Some(&anchor));
        assert_eq!(reopened.retention_anchor_generation(), Some(4));
        assert_eq!(reopened.unresolved_commits().len(), 1);
        assert_eq!(reopened.settlement_checkpoint().unwrap(), Some(proof));
    }

    #[test]
    fn retention_publication_fault_selects_complete_old_or_new_head() {
        for point in [FaultPoint::V4SlotFileSynced, FaultPoint::V4HeadReplaced] {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(provider);
            let hooks = Hooks::default();
            let controller = hooks.controller.clone();
            let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                hooks,
            )
            .unwrap();
            assert_eq!(runtime.append(b"retention-fault-record").unwrap(), 1);
            let artifact = b"verified-retention-fault-artifact";
            let recovery = root.path().join("recovery-encrypted");
            std::fs::create_dir(&recovery).unwrap();
            std::fs::write(
                recovery.join("PACK-00000000000000000001.cvpack.enc"),
                artifact,
            )
            .unwrap();
            let anchor = crate::WalRetentionAnchor {
                commit_seq: 1,
                provider: "cognivium.recovery-pack.local.v2".into(),
                artifact_path: "recovery-encrypted/PACK-00000000000000000001.cvpack.enc".into(),
                artifact_format_version: 2,
                artifact_bytes: artifact.len() as u64,
                artifact_digest: cognivium_common::Digest::blake3(artifact),
                first_commit_seq: 1,
                last_commit_seq: 1,
                record_count: 1,
                provider_descriptor: serde_json::json!({"validated": true}),
            };
            controller.arm(point, 1, FaultAction::Error).unwrap();
            assert_eq!(
                runtime.advance_retention(anchor.clone()).unwrap_err().code,
                "INJECTED_IO_ERROR"
            );
            assert!(controller.was_triggered());
            assert_eq!(
                runtime.append(b"must-reopen").unwrap_err().code,
                "RECOVERY_REQUIRED"
            );
            drop(runtime);

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let mut records = Vec::new();
            let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                root.path(),
                runtime_resources(config, governor, memory, provider),
                Hooks::default(),
                |frame| {
                    records.push((frame.commit_seq, frame.payload));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(reopened.head(), 1);
            if point == FaultPoint::V4HeadReplaced {
                assert_eq!(reopened.retention_anchor(), Some(&anchor));
                assert!(records.is_empty());
            } else {
                assert!(reopened.retention_anchor().is_none());
                assert_eq!(records, [(1, b"retention-fault-record".to_vec())]);
            }
        }
    }

    #[test]
    fn planned_retention_fault_preserves_complete_prefix_or_suffix_model() {
        for point in [FaultPoint::V4SlotFileSynced, FaultPoint::V4HeadReplaced] {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(provider);
            let hooks = Hooks::default();
            let controller = hooks.controller.clone();
            let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                hooks,
            )
            .unwrap();
            assert_eq!(runtime.append(b"planned-fault-prefix").unwrap(), 1);
            runtime.rotate().unwrap();
            let plan = runtime
                .prepare_retention_plan_at_sealed_head(
                    crate::EncryptedWalRetentionPlanMode::Advance,
                )
                .unwrap();
            assert_eq!(runtime.append(b"planned-fault-suffix").unwrap(), 2);
            let anchor = planned_anchor(1, "planned-fault");
            controller.arm(point, 1, FaultAction::Error).unwrap();
            assert_eq!(
                runtime
                    .publish_retention_plan(plan, anchor.clone())
                    .unwrap_err()
                    .code,
                "INJECTED_IO_ERROR"
            );
            assert!(controller.was_triggered());
            assert_eq!(
                runtime.append(b"must-reopen").unwrap_err().code,
                "RECOVERY_REQUIRED"
            );
            drop(runtime);

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let mut records = Vec::new();
            let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                root.path(),
                runtime_resources(config, governor, memory, provider),
                Hooks::default(),
                |frame| {
                    records.push((frame.commit_seq, frame.payload));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(reopened.head(), 2);
            if point == FaultPoint::V4HeadReplaced {
                assert_eq!(reopened.retention_anchor(), Some(&anchor));
                assert_eq!(records, [(2, b"planned-fault-suffix".to_vec())]);
            } else {
                assert!(reopened.retention_anchor().is_none());
                assert_eq!(
                    records,
                    [
                        (1, b"planned-fault-prefix".to_vec()),
                        (2, b"planned-fault-suffix".to_vec()),
                    ]
                );
            }
        }
    }

    #[test]
    fn long_lived_runtime_fences_failed_rotation_until_reopen() {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let hooks = Hooks::default();
        hooks
            .controller
            .arm(FaultPoint::V4SegmentCreated, 2, FaultAction::Error)
            .unwrap();
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            hooks,
        )
        .unwrap();
        runtime.append(b"before-failed-rotation").unwrap();
        assert!(runtime.rotate().is_err());
        assert_eq!(runtime.append(b"must-not-continue").unwrap_err().code, "RECOVERY_REQUIRED");
        assert_eq!(runtime.backup_view().err().unwrap().code, "RECOVERY_REQUIRED");
        drop(runtime);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let mut recovered = Vec::new();
        let (mut reopened, coverage) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |frame| {
                recovered.push(frame.payload);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(coverage.recovered_head, 1);
        assert_eq!(recovered, [b"before-failed-rotation".to_vec()]);
        assert_eq!(reopened.append(b"after-reopen").unwrap(), 2);
    }

    #[test]
    fn settlement_publication_fault_preserves_unresolved_range_and_fences_writer() {
        for point in [FaultPoint::V4SlotFileSynced, FaultPoint::V4HeadReplaced] {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let provider = Arc::new(provider);
            let mut initial = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                Hooks::default(),
            )
            .unwrap();
            let witness = root.path().join("wal/WITNESS-000001.enc");
            let witnessed_bytes = std::fs::metadata(&witness).unwrap().len();
            assert_eq!(initial.append(b"unresolved-settlement-record").unwrap(), 1);
            drop(initial);
            let witness_file = std::fs::OpenOptions::new()
                .write(true)
                .open(&witness)
                .unwrap();
            witness_file.set_len(witnessed_bytes).unwrap();
            witness_file.sync_all().unwrap();

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let hooks = Hooks::default();
            let controller = hooks.controller.clone();
            let (mut runtime, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                root.path(),
                runtime_resources(config, governor, memory, provider.clone()),
                hooks,
                |_| Ok(()),
            )
            .unwrap();
            assert_eq!(runtime.head(), 1);
            assert_eq!(runtime.unresolved_commits().len(), 1);
            let proof = crate::encrypted_runtime::EncryptedWalSettlementProof {
                covered_range_count: 1,
                covered_head: 1,
                record_count: 1,
                replay_digest: [0x5a; 32],
            };
            controller.arm(point, 1, FaultAction::Error).unwrap();
            assert_eq!(
                runtime.publish_settlement(proof).unwrap_err().code,
                "INJECTED_IO_ERROR"
            );
            assert!(controller.was_triggered());
            assert_eq!(
                runtime.append(b"must-not-continue").unwrap_err().code,
                "RECOVERY_REQUIRED"
            );
            drop(runtime);

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                root.path(),
                runtime_resources(config, governor, memory, provider),
                Hooks::default(),
                |_| Ok(()),
            )
            .unwrap();
            assert_eq!(reopened.head(), 1);
            assert_eq!(reopened.unresolved_commits().len(), 1);
            let expected_checkpoint = if point == FaultPoint::V4HeadReplaced {
                Some(proof)
            } else {
                None
            };
            assert_eq!(reopened.settlement_checkpoint().unwrap(), expected_checkpoint);
            let mut records = Vec::new();
            assert_eq!(
                reopened
                    .visit_authenticated_records(|frame| {
                        records.push((frame.commit_seq, frame.payload));
                        Ok(())
                    })
                    .unwrap(),
                1
            );
            assert_eq!(records, [(1, b"unresolved-settlement-record".to_vec())]);
        }
    }

    #[test]
    #[cfg(unix)]
    fn process_settlement_worker() {
        let Some(root) = std::env::var_os("COGNIVIUM_V4_SETTLEMENT_PROCESS_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let point = match std::env::var("COGNIVIUM_V4_SETTLEMENT_PROCESS_POINT")
            .unwrap()
            .as_str()
        {
            "before-head" => FaultPoint::V4SlotFileSynced,
            "after-head" => FaultPoint::V4HeadReplaced,
            _ => panic!("unknown settlement fault point"),
        };
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let hooks = Hooks::default();
        let controller = hooks.controller.clone();
        let (mut runtime, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            &root,
            runtime_resources(config, governor, memory, Arc::new(FakeProvider::default())),
            hooks,
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(runtime.head(), 1);
        assert_eq!(runtime.unresolved_commits().len(), 1);
        controller
            .arm_pause(
                point,
                1,
                root.join("settlement-pause"),
                b"paused".to_vec(),
            )
            .unwrap();
        runtime
            .publish_settlement(crate::encrypted_runtime::EncryptedWalSettlementProof {
                covered_range_count: 1,
                covered_head: 1,
                record_count: 1,
                replay_digest: [0x5a; 32],
            })
            .unwrap();
        panic!("settlement process fault did not trigger");
    }

    #[test]
    #[cfg(unix)]
    fn process_settlement_sigkill_selects_complete_checkpoint_generation() {
        for (mode, expected_checkpoint) in [("before-head", false), ("after-head", true)] {
            let (root, config, governor, memory, provider) = fixture();
            write_runtime_root(root.path());
            let mut initial = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
                root.path(),
                runtime_resources(config, governor, memory, Arc::new(provider)),
                Hooks::default(),
            )
            .unwrap();
            let witness = root.path().join("wal/WITNESS-000001.enc");
            let witnessed_bytes = std::fs::metadata(&witness).unwrap().len();
            assert_eq!(initial.append(b"unresolved-settlement-record").unwrap(), 1);
            drop(initial);
            let witness_file = std::fs::OpenOptions::new()
                .write(true)
                .open(&witness)
                .unwrap();
            witness_file.set_len(witnessed_bytes).unwrap();
            witness_file.sync_all().unwrap();

            let canonical_root = root.path().canonicalize().unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg(SETTLEMENT_WORKER)
                .arg("--test-threads=1")
                .env("COGNIVIUM_V4_SETTLEMENT_PROCESS_ROOT", &canonical_root)
                .env("COGNIVIUM_V4_SETTLEMENT_PROCESS_POINT", mode);
            let mut child = ChildGuard::start(&mut command).unwrap();
            let pause = canonical_root.join("settlement-pause");
            wait_for_pause_marker(&mut child, &pause).unwrap();
            let status = signal_and_wait(&mut child, ChildSignal::Kill).unwrap();
            assert_eq!(status.signal(), Some(9), "{mode}");
            std::fs::remove_file(pause).unwrap();

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                &canonical_root,
                runtime_resources(
                    config,
                    governor,
                    memory,
                    Arc::new(FakeProvider::default()),
                ),
                Hooks::default(),
                |_| Ok(()),
            )
            .unwrap();
            assert_eq!(reopened.head(), 1, "{mode}");
            assert_eq!(reopened.unresolved_commits().len(), 1, "{mode}");
            let checkpoint = reopened.settlement_checkpoint().unwrap();
            assert_eq!(checkpoint.is_some(), expected_checkpoint, "{mode}");
            if let Some(checkpoint) = checkpoint {
                assert_eq!(checkpoint.covered_range_count, 1);
                assert_eq!(checkpoint.covered_head, 1);
                assert_eq!(checkpoint.record_count, 1);
                assert_eq!(checkpoint.replay_digest, [0x5a; 32]);
            }
            let mut records = Vec::new();
            assert_eq!(
                reopened
                    .visit_authenticated_records(|frame| {
                        records.push((frame.commit_seq, frame.payload));
                        Ok(())
                    })
                    .unwrap(),
                1
            );
            assert_eq!(records, [(1, b"unresolved-settlement-record".to_vec())]);
        }
    }

    #[test]
    fn long_lived_runtime_rotates_when_segment_reaches_target() {
        let (root, mut config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        config.segment_bytes = 1024;
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config.clone(), governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(&vec![b'x'; 900]).unwrap(), 1);
        let initial_keys = provider.generates.load(Ordering::SeqCst);
        assert_eq!(runtime.append(b"after-threshold").unwrap(), 2);
        assert!(provider.generates.load(Ordering::SeqCst) > initial_keys);
        drop(runtime);

        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let mut seen = Vec::new();
        let (reopened, coverage) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |frame| {
                seen.push(frame.commit_seq);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(coverage.recovered_head, 2);
        assert_eq!(reopened.head(), 2);
        assert_eq!(seen, [1, 2]);
    }

    #[test]
    fn long_lived_runtime_rejects_wrong_root_before_kms() {
        let (root, config, governor, memory, provider) = fixture();
        std::fs::write(root.path().join("FORMAT"), b"wrong-format").unwrap();
        let provider = Arc::new(provider);
        let result = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        );
        assert_eq!(result.err().unwrap().code, "INCOMPATIBLE_FORMAT");
        assert_eq!(provider.generates.load(Ordering::SeqCst), 0);
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), 0);
    }
