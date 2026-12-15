use super::*;
use std::time::Duration;

fn resources(readers: usize, lag: u64, pinned: u64) -> EncryptedWorkspaceResourceLimits {
    EncryptedWorkspaceResourceLimits {
        maximum_live_readers: readers,
        maximum_rewrite_lag_bytes: lag,
        maximum_pinned_scratch_bytes: pinned,
    }
}

#[test]
fn authenticated_bounded_open_releases_old_endpoint_but_never_renews_the_original_io_scope() {
    guarded_case(|path| {
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            path.join("artifacts"),
            governor.clone(),
            ArtifactLoadMemory::isolated(128 * 1024 * 1024),
            SharedMemoryBudget::new(16 * 1024 * 1024),
            Arc::new(Provider::default()),
            root_config(),
        )
        .unwrap();
        let bytes = b"permanent-reader";
        let publication = store
            .publish_buffered_for_catalog(
                seed(),
                BTreeMap::from([("data.bin".into(), bytes.to_vec())]),
            )
            .unwrap();
        let binding = EncryptedArtifactPhysicalBinding::new(
            1,
            publication.receipt().encrypted_manifest_digest().clone(),
        )
        .unwrap();
        publication.begin_catalog_commit();
        drop(store.open_range_bound(&key(), &binding).unwrap());
        let deadline = Deadline::after(Duration::from_millis(100));
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 8 * 1024 * 1024,
            maximum_metadata_operations: 1_000,
        };
        let operation = governor
            .observe_scoped_operation(&memory, limits, deadline)
            .unwrap();
        let mut saved = None;
        assert!(
            operation
                .run(|| {
                    saved = Some(store.open_range_bound_until(&key(), &binding, deadline)?);
                    let mut output = vec![0; bytes.len()];
                    saved.as_ref().unwrap().files["data.bin"]
                        .source
                        .read_exact_at(0, &mut output)
                        .unwrap();
                    assert_eq!(output, bytes);
                    while deadline.check().is_ok() {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    let before = operation.receipt()?.admitted_data_bytes;
                    assert!(
                        saved.as_ref().unwrap().files["data.bin"]
                            .source
                            .read_exact_at(0, &mut output)
                            .is_err()
                    );
                    assert_eq!(operation.receipt()?.admitted_data_bytes, before);
                    Ok(())
                })
                .is_err()
        );
        let query = governor
            .observe_scoped_operation(&memory, limits, Deadline::after(Duration::from_secs(5)))
            .unwrap();
        query
            .run(|| {
                let mut output = vec![0; bytes.len()];
                saved.as_ref().unwrap().files["data.bin"]
                    .source
                    .read_exact_at(0, &mut output)
                    .unwrap();
                assert_eq!(output, bytes);
                Ok(())
            })
            .unwrap();
        assert!(query.receipt().unwrap().completed_read_bytes > 0);
    });
}

#[test]
fn frozen_workspace_quote_publishes_real_rewrite_and_range_opens_with_original_accounts() {
    for batched in [false, true] {
        guarded_case(|path| {
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let load = SharedMemoryBudget::new(128 * 1024 * 1024);
            let crypto = SharedMemoryBudget::new(16 * 1024 * 1024);
            let sync = SharedMemoryBudget::new(2 * 1024 * 1024);
            let provider = Arc::new(Provider::default());
            let store = EncryptedLocalArtifactStore::open_writable_with_resources(
                path.join("artifacts"),
                governor.clone(),
                ArtifactLoadMemory::new(load.clone()),
                crypto.clone(),
                provider.clone(),
                root_config(),
            )
            .unwrap();
            let (producer, expected) = workspace_producer(b"joined-sync-private-marker");
            let pinned = maximum_physical_bytes(producer.sequential.len() as u64).unwrap();
            let plan = store
                .prepare_workspace_publication(
                    &seed(),
                    producer.plan(),
                    resources(4, (2 * CHUNK_BYTES) as u64, pinned),
                    batched.then_some((&sync, 2)),
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap();
            let quote = plan.quote();
            assert!(quote.maximum_manifest_bytes() < MAX_MANIFEST_BYTES);
            assert!(quote.maximum_workspace_bytes() > producer.plan().maximum_workspace_bytes);
            assert!(
                quote.maximum_crypto_memory_bytes()
                    >= cognivium_envelope_immutable::ENCRYPTED_IO_MEMORY_HARD_BYTES
            );
            let before_io = governor.snapshot().unwrap();
            plan.preflight().unwrap();
            assert_eq!(governor.snapshot().unwrap(), before_io);
            assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
            let operation = governor
                .observe_scoped_operation(
                    &SharedMemoryBudget::new(1024 * 1024),
                    DeviceIoOperationLimits {
                        maximum_admitted_data_bytes: 512 * 1024 * 1024,
                        maximum_metadata_operations: 10_000,
                    },
                    plan.deadline(),
                )
                .unwrap();
            let prepared = operation
                .run(|| plan.publish_for_catalog(Box::new(producer)))
                .unwrap();
            let (publication, _output, _usage) = prepared.into_catalog_parts();
            let opened = plan
                .open_range(
                    &publication,
                    &key(),
                    publication.receipt().logical_manifest_digest(),
                    plan.deadline(),
                )
                .unwrap();
            let mut actual = vec![0; expected.len()];
            opened.files["workspace.bin"]
                .source
                .read_exact_at(0, &mut actual)
                .unwrap();
            assert_eq!(actual, expected);
            let directory = store.store.generation_path(&key()).unwrap();
            let persisted: u64 = std::fs::read_dir(directory)
                .unwrap()
                .map(|p| p.unwrap().metadata().unwrap().len())
                .sum();
            assert!(persisted <= quote.maximum_final_bytes());
            drop(opened);
            publication.quarantine("quoted native control").unwrap();
            drop(plan);
            assert_eq!(load.usage().used, 0);
            assert_eq!(crypto.usage().used, 0);
            assert_eq!(sync.usage().used, 0);
        });
    }
}

#[derive(Debug)]
struct Bytes(usize);
impl ArtifactFileEmitter for Bytes {
    fn maximum_bytes(&self) -> u64 {
        self.0 as u64
    }
    fn emit(&mut self, target: &mut dyn Write) -> Result<()> {
        target
            .write_all(&vec![7; self.0])
            .map_err(|e| StableError::new("TEST_IO", e.to_string()))
    }
}
#[derive(Debug)]
struct Rewrite;
impl ArtifactSeekableFileEmitter for Rewrite {
    fn maximum_bytes(&self) -> u64 {
        65_536
    }
    fn maximum_rewrite_lag_bytes(&self) -> Option<u64> {
        Some(1)
    }
    fn emit(&mut self, _: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        panic!("excess rewrite must reject before emission")
    }
}
#[derive(Debug)]
struct LimitsProducer {
    mode: u8,
    provider: Arc<Provider>,
}
impl ArtifactWorkspaceProducer for LimitsProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_workspace_bytes: 131_072,
            maximum_scratch_bytes: 65_536,
            maximum_scratch_entries: 1,
            maximum_final_bytes: 65_536,
            final_file_count: 1,
        }
    }
    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        if self.mode == 1 {
            workspace.write_seekable_scratch(&mut Rewrite)?;
            unreachable!();
        }
        let first = workspace.write_scratch(&mut Bytes(65_536))?;
        if self.mode == 0 {
            let before = self.provider.decrypt_calls.load(Ordering::Relaxed);
            let error = workspace.open_scratch(first.id).unwrap_err();
            assert_eq!(self.provider.decrypt_calls.load(Ordering::Relaxed), before);
            return Err(error);
        }
        workspace.remove_scratch(first.id)?;
        let _second = workspace.write_scratch(&mut Bytes(65_536))?;
        // The unlinked first file is still pinned by a real open reader. Its
        // allocation cannot disappear from the physical byte ledger.
        workspace.write_final("final.bin", &mut Bytes(65_536))?;
        unreachable!("unquoted pinned allocation must reject before final KMS")
    }
}

#[test]
fn frozen_workspace_reader_rewrite_and_pinned_file_limits_refuse_before_additional_kms() {
    for mode in 0..3 {
        guarded_case(|path| {
            let provider = Arc::new(Provider::default());
            let store = EncryptedLocalArtifactStore::open_writable_with_resources(
                path.join("artifacts"),
                DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                ArtifactLoadMemory::isolated(128 * 1024 * 1024),
                SharedMemoryBudget::new(16 * 1024 * 1024),
                provider.clone(),
                root_config(),
            )
            .unwrap();
            let producer = LimitsProducer {
                mode,
                provider: provider.clone(),
            };
            let plan = store
                .prepare_workspace_publication(
                    &seed(),
                    producer.plan(),
                    resources(if mode == 0 { 1 } else { 4 }, 0, 0),
                    None,
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap();
            assert!(plan.publish_for_catalog(Box::new(producer)).is_err());
            assert_eq!(
                provider.generate_calls.load(Ordering::Relaxed),
                match mode {
                    0 => 1,
                    1 => 0,
                    _ => 2,
                }
            );
            assert!(!store.store.generation_path(&key()).unwrap().exists());
        });
    }
}

#[test]
fn frozen_workspace_writer_quote_and_shared_ancestor_preflight_use_actual_charges() {
    guarded_case(|path| {
        for (i, lag) in [0, 2 * CHUNK_BYTES as u64, 3 * CHUNK_BYTES as u64 + 1]
            .into_iter()
            .enumerate()
        {
            let bytes = cognivium_envelope_immutable::maximum_writer_memory_bytes(1024 * 1024, lag)
                .unwrap();
            let provider = Provider::default();
            let identity = ObjectIdentity {
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                object_id: [9; 16],
                generation: 7,
                kind: ObjectKind::Index,
            };
            let file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(path.join(format!("short-{i}")))
                .unwrap();
            assert!(
                cognivium_envelope_immutable::EncryptedSink::new_with_rewrite_lag(
                    file,
                    &provider,
                    KEY_ID,
                    identity,
                    1024 * 1024,
                    lag,
                    &SharedMemoryBudget::new(bytes - 1)
                )
                .is_err()
            );
            assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
            let memory = SharedMemoryBudget::new(bytes);
            let file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(path.join(format!("exact-{i}")))
                .unwrap();
            let mut sink = cognivium_envelope_immutable::EncryptedSink::new_with_rewrite_lag(
                file,
                &provider,
                KEY_ID,
                identity,
                1024 * 1024,
                lag,
                &memory,
            )
            .unwrap();
            assert_eq!(memory.usage().used, bytes);
            sink.write_all(b"exact-writer-charge").unwrap();
            sink.finish().unwrap();
            assert_eq!(memory.usage().used, 0);
        }
        let root = SharedMemoryBudget::new(64 * 1024 * 1024);
        let load = root.child(32 * 1024 * 1024);
        let crypto = root.child(16 * 1024 * 1024);
        let sync = root.child(2 * 1024 * 1024);
        let provider = Arc::new(Provider::default());
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            path.join("artifacts"),
            governor.clone(),
            ArtifactLoadMemory::new(load.clone()),
            crypto.clone(),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let (producer, _) = workspace_producer(b"joined-sync-private-marker");
        let plan = store
            .prepare_workspace_publication(
                &seed(),
                producer.plan(),
                resources(
                    4,
                    2 * CHUNK_BYTES as u64,
                    maximum_physical_bytes(producer.sequential.len() as u64).unwrap(),
                ),
                Some((&sync, 2)),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let quote = plan.quote();
        let leave = quote
            .maximum_load_memory_bytes()
            .max(quote.maximum_crypto_memory_bytes())
            .max(quote.maximum_sync_memory_bytes());
        let pressure = root.reserve(root.available_bytes() - leave).unwrap();
        drop(load.reserve(quote.maximum_load_memory_bytes()).unwrap());
        drop(crypto.reserve(quote.maximum_crypto_memory_bytes()).unwrap());
        drop(sync.reserve(quote.maximum_sync_memory_bytes()).unwrap());
        let io = governor.snapshot().unwrap();
        assert_eq!(plan.preflight().unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(
            plan.publish_for_catalog(Box::new(producer))
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
        assert_eq!(governor.snapshot().unwrap(), io);
        drop(pressure);
    });
}

#[test]
fn frozen_workspace_plan_rejects_foreign_store_overflow_and_original_expiry_without_io() {
    guarded_case(|path| {
        let provider = Arc::new(Provider::default());
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let load = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let crypto = SharedMemoryBudget::new(16 * 1024 * 1024);
        let root = path.join("artifacts");
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &root,
            governor.clone(),
            load.clone(),
            crypto.clone(),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let foreign = EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
            &root,
            governor.clone(),
            load.clone(),
            crypto,
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let (producer, _) = workspace_producer(b"joined-sync-private-marker");
        let io = governor.snapshot().unwrap();
        assert!(
            store
                .prepare_workspace_publication(
                    &seed(),
                    producer.plan(),
                    resources(4, 2 * CHUNK_BYTES as u64, u64::MAX),
                    None,
                    Deadline::after(Duration::from_secs(30))
                )
                .is_err()
        );
        assert_eq!(governor.snapshot().unwrap(), io);
        let deadline = Deadline::after(Duration::from_millis(20));
        let plan = store
            .prepare_workspace_publication(
                &seed(),
                producer.plan(),
                resources(4, 2 * CHUNK_BYTES as u64, 0),
                None,
                deadline,
            )
            .unwrap();
        plan.require_original_store(&store).unwrap();
        assert_eq!(
            plan.require_original_store(&foreign).unwrap_err().code,
            "ARTIFACT_PUBLICATION_SOURCE"
        );
        assert!(
            plan.publish_for_catalog(Box::new(LimitsProducer {
                mode: 1,
                provider: provider.clone()
            }))
            .is_err()
        );
        plan.preflight().unwrap();
        while deadline.check().is_ok() {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(plan.preflight().is_err());
        assert!(plan.publish_for_catalog(Box::new(producer)).is_err());
        assert_eq!(governor.snapshot().unwrap(), io);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);
        drop(plan);
        assert_eq!(load.snapshot().memory.used, 0);
    });
}
