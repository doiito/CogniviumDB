//! The original source cap must refuse before immutable I/O or publication.
use super::*;

struct Root(Option<::tempfile::TempDir>);
impl Root {
    fn new() -> Self {
        Self(Some(::tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_storage_source_preflight_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[test]
fn original_source_hard_limit_refuses_before_io_and_preserves_committed_delta_backup_and_replay() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    assert_eq!(config.range_source_hard_limit, 8);
    for value in 1..=8 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
        assert!(storage.is_write_healthy());
        assert_eq!(
            storage
                .encrypted_operational_snapshot()
                .unwrap()
                .durable_delta_watermark,
            CommitSeq(u64::from(value))
        );
    }
    publish(&storage, 9);
    let before = storage.encrypted_operational_snapshot().unwrap();
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let calls = provider.calls.load(Ordering::SeqCst);
    let Err(error) = storage.freeze_encrypted_captured(None) else {
        panic!("original hard source cap admitted an uncaptured ninth freeze");
    };
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    let after = storage.encrypted_operational_snapshot().unwrap();
    assert!(
        storage.is_write_healthy(),
        "known source pressure fenced committed Delta: {:?}",
        after.publication
    );
    assert!(!after.publication.recovery_required && !after.prepared_write_pending);
    assert_eq!(
        (
            after.logical_head,
            after.durable_delta_watermark,
            after.freezes_total
        ),
        (CommitSeq(9), CommitSeq(8), 8)
    );
    assert_eq!(
        (after.active_bytes, after.managed_bytes),
        (before.active_bytes, before.managed_bytes)
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(
        storage.read_state().unwrap().last_error_code.as_deref(),
        None
    );
    let view = storage.read_state().unwrap().file_view.clone();
    let Err(error) = storage.freeze_encrypted_captured(Some((CommitSeq(9), &view))) else {
        panic!("forced pressure exceeded its original source cap");
    };
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable && storage.is_write_healthy());
    assert_eq!(
        storage
            .source_policy
            .freeze_rejections
            .load(Ordering::Relaxed),
        2
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(
        storage
            .snapshot(CommitSeq(9))
            .unwrap()
            .get(&batch(9).mutations[0].resource_id)
            .unwrap(),
        Some(vec![9; 8])
    );
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    assert_eq!(
        (captured.logical_head(), captured.durable_head()),
        (CommitSeq(9), CommitSeq(8))
    );
    let captured = captured.authenticate().unwrap();
    assert_eq!(
        (captured.logical_head(), captured.durable_head()),
        (CommitSeq(9), CommitSeq(8))
    );
    drop(captured);
    drop(view);
    drop(storage);
    let physical = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(physical.read_state().unwrap().head, CommitSeq(8));
    drop(physical);
    let replayed = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    replayed
        .replay_encrypted_writable_verified(
            &batch(9),
            CommitReceipt {
                commit_seq: CommitSeq(9),
                durable_lsn: 9,
            },
        )
        .unwrap();
    replayed
        .finish_encrypted_writable_replay_verified(CommitSeq(9))
        .unwrap();
    assert!(replayed.is_write_healthy());
    for value in [8_u8, 9] {
        assert_eq!(
            replayed
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&batch(value).mutations[0].resource_id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
}

#[test]
fn ninth_disjoint_source_with_peak_one_keeps_original_hard_limit_and_publishes() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider);
    for value in 1..=9 {
        let mut distinct = batch(value);
        distinct.mutations[0].resource_id =
            ResourceId::parse(format!("disjoint-{value:02}")).unwrap();
        let prepared = storage.prepare(&distinct).unwrap();
        storage
            .publish_encrypted_commit_deferred(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(u64::from(value)),
                    durable_lsn: u64::from(value),
                },
            )
            .unwrap();
        storage.finish_encrypted_commit_maintenance().unwrap();
        assert!(storage.is_write_healthy());
    }
    let stats = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        (stats.range_sources.peak, stats.range_sources.hard_limit),
        (1, 8)
    );
    assert_eq!(stats.range_sources.freeze_rejections, 0);
    let physical = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            physical.logical_head,
            physical.durable_delta_watermark,
            physical.freezes_total
        ),
        (CommitSeq(9), CommitSeq(9), 9)
    );
    assert!(!physical.publication.recovery_required && !physical.prepared_write_pending);
    for value in 1..=9 {
        let id = ResourceId::parse(format!("disjoint-{value:02}")).unwrap();
        assert_eq!(
            storage.snapshot(CommitSeq(9)).unwrap().get(&id).unwrap(),
            Some(vec![value; 8])
        );
    }
}
