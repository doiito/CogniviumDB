use super::*;
use std::time::Duration;

struct Fixture {
    store: EncryptedLocalArtifactStore,
    provider: Arc<Provider>,
    load: ArtifactLoadMemory,
    governor: DeviceIoGovernor,
    root: Option<tempfile::TempDir>,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let provider = Arc::new(Provider::default());
        let load = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            root.path().join("artifacts"),
            governor.clone(),
            load.clone(),
            SharedMemoryBudget::new(4 * 1024 * 1024),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        Self {
            store,
            provider,
            load,
            governor,
            root: Some(root),
        }
    }
    fn publish(&self) -> Digest {
        let receipt = self
            .store
            .publish_buffered(
                seed(),
                BTreeMap::from([("data.bin".into(), "实际恢复密文内容".as_bytes().to_vec())]),
            )
            .unwrap();
        receipt.encrypted_manifest_digest().clone()
    }
    fn directory(&self) -> std::path::PathBuf {
        self.store.store.generation_path(&key()).unwrap()
    }
    fn calls(&self) -> (usize, usize) {
        (
            self.provider.generate_calls.load(Ordering::SeqCst),
            self.provider.decrypt_calls.load(Ordering::SeqCst),
        )
    }
    fn plan(&self, deadline: Deadline) -> EncryptedWorkspacePublicationPlan<'_> {
        self.store
            .prepare_workspace_publication(
                &seed(),
                cognivium_index_api::ArtifactWorkspacePlan {
                    maximum_workspace_bytes: 4096,
                    maximum_final_bytes: 4096,
                    maximum_scratch_bytes: 0,
                    maximum_scratch_entries: 0,
                    final_file_count: 1,
                },
                EncryptedWorkspaceResourceLimits {
                    maximum_live_readers: 1,
                    maximum_rewrite_lag_bytes: 0,
                    maximum_pinned_scratch_bytes: 0,
                },
                None,
                deadline,
            )
            .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.root.take()
        {
            eprintln!(
                "retained interrupted recovery fixture={}",
                root.keep().display()
            );
        }
    }
}
fn budget(deadline: Deadline) -> ResourceBudget {
    ResourceBudget::new(1000, 64 * 1024 * 1024, deadline)
}

#[test]
fn unbound_seed_claim_is_opaque_plan_owned_reader_exclusive_and_drop_only_releases() {
    let f = Fixture::new();
    let outer = f.publish();
    let deadline = Deadline::after(Duration::from_secs(30));
    let plan = f.plan(deadline);
    let another = f.plan(deadline);
    let before = f.calls();
    let used = f.load.snapshot().memory.used;
    let mut work = budget(deadline);
    let claim = plan
        .prepare_interrupted_publication(&seed(), &mut work)
        .unwrap()
        .unwrap();
    claim.require_original_plan(&plan).unwrap();
    assert_eq!(
        claim.require_original_plan(&another).unwrap_err().code,
        "ARTIFACT_RECOVERY_PLAN"
    );
    assert_eq!(f.calls(), before);
    assert!(f.load.snapshot().memory.used > used);
    assert_eq!(
        f.store.open_range(&key(), &outer).unwrap_err().code,
        "ARTIFACT_GENERATION_BUSY"
    );
    drop(claim);
    assert_eq!(f.load.snapshot().memory.used, used);
    assert!(f.directory().exists());
    let read = f.store.open_range(&key(), &outer).unwrap();
    let source = read.files["data.bin"].source.clone();
    drop(read);
    assert_eq!(
        plan.prepare_interrupted_publication(&seed(), &mut work)
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    drop(source);
    let calls = f.calls();
    let claim = plan
        .prepare_interrupted_publication(&seed(), &mut work)
        .unwrap()
        .unwrap();
    // Corrupt payload remains opaque debt; recovery never decrypts or adopts it.
    let payload = f.directory().join("data.bin");
    let mut bytes = std::fs::read(&payload).unwrap();
    bytes[0] ^= 1;
    std::fs::write(payload, bytes).unwrap();
    let mut moved = None;
    let receipt = claim
        .quarantine("original frozen Building", &mut moved)
        .unwrap();
    assert_eq!(moved, Some(receipt));
    assert!(receipt.moved_bytes > 0);
    assert!(!f.directory().exists());
    assert_eq!(f.calls(), calls);
    assert_eq!(f.load.snapshot().memory.used, used);
    drop((plan, another));
    assert_eq!(f.load.snapshot().memory.used, 0);
}

#[test]
fn untrusted_manifest_seed_root_topology_and_legacy_name_refuse_without_mutation() {
    for mode in 0..8 {
        let f = Fixture::new();
        f.publish();
        let manifest = f.directory().join(MANIFEST_FILE);
        if mode <= 4 {
            let mut value: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
            match mode {
                0 => {
                    value["body"]["logical"]["seed"]["config_digest"] =
                        serde_json::to_value(Digest::blake3(b"foreign config")).unwrap()
                }
                1 => value["body"]["database_id"][0] = serde_json::json!(99),
                2 => value["body"]["format_version"] = serde_json::json!(2),
                3 => value["body"]["unknown"] = serde_json::json!(true),
                _ => value["manifest_digest"]["value"] = serde_json::json!("0".repeat(64)),
            }
            if mode < 4 {
                value["manifest_digest"] = serde_json::to_value(Digest::blake3(
                    &serde_json::to_vec(&value["body"]).unwrap(),
                ))
                .unwrap();
            }
            std::fs::write(&manifest, serde_json::to_vec(&value).unwrap()).unwrap();
        } else if mode == 5 {
            std::fs::write(f.directory().join("unexpected"), b"foreign").unwrap();
        } else if mode == 6 {
            std::fs::create_dir(f.directory().join("nested")).unwrap();
        } else {
            std::fs::remove_file(&manifest).unwrap();
            std::os::unix::fs::symlink("data.bin", &manifest).unwrap();
        }
        let before = f.calls();
        let deadline = Deadline::after(Duration::from_secs(30));
        let plan = f.plan(deadline);
        let result = plan.prepare_interrupted_publication(&seed(), &mut budget(deadline));
        assert!(result.is_err(), "mode={mode}");
        assert_eq!(f.calls(), before);
        assert!(f.directory().exists());
        assert_eq!(
            std::fs::read_dir(f.store.store.root.join("quarantine"))
                .unwrap()
                .count(),
            0
        );
    }
}

#[test]
fn recovery_original_memory_work_deadline_and_readonly_refuse_before_io() {
    let f = Fixture::new();
    f.publish();
    let deadline = Deadline::after(Duration::from_secs(30));
    let plan = f.plan(deadline);
    let baseline = f.governor.snapshot().unwrap();
    let calls = f.calls();
    let mut foreign = seed();
    foreign.watermark.delta_seq.0 += 1;
    assert!(
        plan.prepare_interrupted_publication(&foreign, &mut budget(deadline))
            .is_err()
    );
    assert!(
        plan.prepare_interrupted_publication(&seed(), &mut budget(Deadline::after(Duration::ZERO)))
            .is_err()
    );
    assert!(
        plan.prepare_interrupted_publication(&seed(), &mut ResourceBudget::new(0, 1024, deadline))
            .is_err()
    );
    assert!(
        plan.prepare_interrupted_publication(&seed(), &mut ResourceBudget::new(1, 0, deadline))
            .is_err()
    );
    let held = f
        .load
        .budget()
        .reserve(f.load.budget().available_bytes() - 1)
        .unwrap();
    assert!(
        plan.prepare_interrupted_publication(&seed(), &mut budget(deadline))
            .is_err()
    );
    drop(held);
    assert_eq!(f.governor.snapshot().unwrap(), baseline);
    assert_eq!(f.calls(), calls);
    let reader = EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
        &f.store.store.root,
        f.governor.clone(),
        f.load.clone(),
        SharedMemoryBudget::new(4 * 1024 * 1024),
        f.provider.clone(),
        root_config(),
    )
    .unwrap();
    let baseline = f.governor.snapshot().unwrap();
    assert!(
        reader
            .prepare_workspace_publication(
                &seed(),
                plan.workspace(),
                EncryptedWorkspaceResourceLimits {
                    maximum_live_readers: 1,
                    maximum_rewrite_lag_bytes: 0,
                    maximum_pinned_scratch_bytes: 0
                },
                None,
                deadline
            )
            .is_err()
    );
    assert_eq!(f.governor.snapshot().unwrap(), baseline);
}

#[test]
fn actual_rename_faults_and_inode_drift_report_mutation_without_adopting_payload() {
    use crate::ReclamationFaultPoint as Point;
    for point in [
        Point::BeforeRename,
        Point::Renamed,
        Point::BeforeGenerationsSync,
        Point::BeforeQuarantineSync,
    ] {
        let f = Fixture::new();
        f.publish();
        let deadline = Deadline::after(Duration::from_secs(30));
        let plan = f.plan(deadline);
        let claim = plan
            .prepare_interrupted_publication(&seed(), &mut budget(deadline))
            .unwrap()
            .unwrap();
        let calls = f.calls();
        f.store
            .store
            .reclamation_faults()
            .arm(point, 1, FaultAction::Error)
            .unwrap();
        let mut moved = None;
        assert!(
            claim
                .quarantine("original recovery phase", &mut moved)
                .is_err()
        );
        assert!(f.store.store.reclamation_faults().was_triggered());
        assert_eq!(moved.is_some(), point != Point::BeforeRename);
        assert_eq!(f.directory().exists(), point == Point::BeforeRename);
        assert_eq!(f.calls(), calls);
    }
    let f = Fixture::new();
    f.publish();
    let deadline = Deadline::after(Duration::from_secs(30));
    let plan = f.plan(deadline);
    let claim = plan
        .prepare_interrupted_publication(&seed(), &mut budget(deadline))
        .unwrap()
        .unwrap();
    let old = f.store.store.root.join("protected-original");
    std::fs::rename(f.directory(), &old).unwrap();
    std::fs::create_dir(f.directory()).unwrap();
    std::fs::write(f.directory().join("foreign"), b"keep foreign inode").unwrap();
    let mut moved = None;
    assert_eq!(
        claim
            .quarantine("reject inode drift", &mut moved)
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_CHANGED"
    );
    assert!(moved.is_none());
    assert_eq!(
        std::fs::read(f.directory().join("foreign")).unwrap(),
        b"keep foreign inode"
    );
    assert!(old.exists());
}
