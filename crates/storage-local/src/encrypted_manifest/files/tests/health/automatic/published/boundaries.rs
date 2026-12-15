use super::*;
use cognivium_resource_governor::{
    DeviceIoOperationLimits, IoClass, IoOutcome, IoRequest, WorkloadId,
};

#[test]
fn identical_shared_account_foreign_owner_and_bad_receipts_refund_before_visibility() {
    let _physical = crate::test_load_admission::physical_maintenance_permit();
    let a = root();
    let b = root();
    let provider = Arc::new(PausedProvider::new());
    let config = LocalStorageConfig::default();
    let (resources, parent) = shared_resources(&config);
    let original = open_shared(a.path(), &config, resources.clone(), provider.clone());
    let foreign = open_shared(b.path(), &config, resources, provider);
    let baseline = parent.usage().used;
    let write = original.prepare(&batch(1)).unwrap();
    assert_eq!(
        foreign
            .publish_encrypted_commit_held(write, receipt(1))
            .unwrap_err()
            .code,
        "INVALID_PREPARED_WRITE"
    );
    assert_eq!(parent.usage().used, baseline);
    for bad in [
        receipt(0),
        receipt(2),
        CommitReceipt {
            commit_seq: CommitSeq(1),
            durable_lsn: 0,
        },
    ] {
        let write = original.prepare(&batch(1)).unwrap();
        assert!(original.publish_encrypted_commit_held(write, bad).is_err());
        assert_eq!(original.head().unwrap(), CommitSeq(0));
        assert_eq!(foreign.head().unwrap(), CommitSeq(0));
        assert_eq!(parent.usage().used, baseline);
        assert!(
            !original
                .encrypted_operational_snapshot()
                .unwrap()
                .prepared_write_pending
        );
    }
    let write = original.prepare(&batch(1)).unwrap();
    let held = original
        .publish_encrypted_commit_held(write, receipt(1))
        .unwrap();
    assert_eq!(
        held.require_current(&foreign).unwrap_err().code,
        "STORAGE_PUBLISHED_COMMIT_STALE"
    );
    held.require_current(&original).unwrap();
    assert_eq!(foreign.head().unwrap(), CommitSeq(0));
}

#[test]
fn old_deferred_entry_releases_gate_and_plaintext_or_foreign_provider_cannot_create_hold() {
    let _physical = crate::test_load_admission::physical_maintenance_permit();
    let root = root();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider);
    publish(&storage, 1);
    assert!(
        !storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    drop(storage.prepare(&batch(2)).unwrap());
    let plain_root = super::root();
    let plain = LocalStorage::open(plain_root.path()).unwrap();
    let write = plain.prepare(&batch(1)).unwrap();
    assert_eq!(
        plain
            .publish_encrypted_commit_held(write, receipt(1))
            .unwrap_err()
            .code,
        "STORAGE_ENCRYPTION_REQUIRED"
    );
    assert_eq!(plain.head().unwrap(), CommitSeq(0));
    assert!(!plain.maintenance_snapshot().unwrap().prepared_write_pending);
    #[derive(Debug)]
    struct Fake;
    impl PreparedWrite for Fake {
        fn mutation_count(&self) -> usize {
            1
        }
        fn commit_seq(&self) -> CommitSeq {
            CommitSeq(2)
        }
        fn into_any(self: Box<Self>) -> Box<dyn std::any::Any + Send> {
            self
        }
    }
    assert_eq!(
        storage
            .publish_encrypted_commit_held(Box::new(Fake), receipt(2))
            .unwrap_err()
            .code,
        "INVALID_PREPARED_WRITE"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
}

#[test]
fn unwind_releases_only_storage_exclusion_without_undoing_published_head() {
    let _physical = crate::test_load_admission::physical_maintenance_permit();
    let root = root();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    let result = catch_unwind(AssertUnwindSafe(|| {
        let write = storage.prepare(&batch(1)).unwrap();
        let _held = storage
            .publish_encrypted_commit_held(write, receipt(1))
            .unwrap();
        assert!(
            storage
                .encrypted_operational_snapshot()
                .unwrap()
                .prepared_write_pending
        );
        panic!("caller unwind after a definite Storage publication");
    }));
    assert!(result.is_err());
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert!(storage.is_write_healthy());
    assert!(
        !storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    publish(&storage, 2);
    storage.finish_encrypted_commit_maintenance().unwrap();
    drop(storage);
    let storage = reopen(root.path(), &config, provider, 2);
    assert_eq!(
        storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&batch(2).mutations[0].resource_id)
            .unwrap(),
        Some(vec![2; 8])
    );
}

#[test]
fn original_zero_io_read_scope_expires_after_actual_resident_tail_without_canceling_head() {
    let _physical = crate::test_load_admission::physical_maintenance_permit();
    let root = root();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider);
    let input = MutationBatch {
        mutations: (0..2)
            .map(|v| Mutation {
                resource_id: ResourceId::parse(format!("new-head-coverage-{v}")).unwrap(),
                type_url: "test.fixed-coverage".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![v; 88],
            })
            .collect(),
    };
    let write = storage.prepare(&input).unwrap();
    let deadline = Deadline::after(Duration::from_millis(200));
    let io = storage
        .device_io
        .observe_scoped_read_operation(
            &storage.delta_budget,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            deadline,
        )
        .unwrap();
    let mut holder = None;
    let mut observed = false;
    let mut phase = "before preload";
    let result = io.run(|| {
        // The original governor forbids a zero-cap observer. Spend the entire
        // smallest valid allowance on an actual governed open and one-byte
        // read before publication; the paid tail has zero allowance remaining.
        phase = "metadata admission";
        let request = IoRequest::metadata(IoClass::CommitRecovery, WorkloadId(98_601));
        let permit = storage.device_io.acquire(request, deadline)?;
        let mut file = std::fs::File::open(root.path().join("FORMAT")).unwrap();
        permit.finish(0, IoOutcome::Success)?;
        phase = "one byte read admission";
        let permit = storage.device_io.acquire(
            IoRequest::read(IoClass::CommitRecovery, WorkloadId(98_601), 1),
            deadline,
        )?;
        let mut first = [0; 1];
        std::io::Read::read_exact(&mut file, &mut first).unwrap();
        assert_eq!(first, [b'c']);
        permit.finish(1, IoOutcome::Success)?;
        let prepaid = io.receipt()?;
        assert_eq!(
            (prepaid.admitted_data_bytes, prepaid.metadata_operations),
            (1, 1)
        );
        assert!(
            deadline.check().is_ok(),
            "preload must finish at the original endpoint"
        );
        phase = "actual publication";
        holder = Some(storage.publish_encrypted_commit_held(write, receipt(1))?);
        std::thread::sleep(deadline.remaining());
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
        phase = "published owner validation";
        holder.as_ref().unwrap().require_current(&storage)?;
        phase = "snapshot capture";
        let snapshot = storage.snapshot(CommitSeq(1))?;
        phase = "resident bounded point reads";
        for row in &input.mutations {
            let actual = snapshot
                .get_row_with_payload_limit(&row.resource_id, 88, PointBatchOptions::default())?
                .unwrap();
            assert_eq!(actual.payload, row.payload);
        }
        observed = true;
        Ok(())
    });
    assert!(
        observed,
        "the actual resident paid closure must complete after the original endpoint; phase={phase} result={result:?}"
    );
    assert_eq!(result.unwrap_err().code, "IO_OPERATION_DEADLINE");
    let device = io.receipt().unwrap();
    assert_eq!(
        (
            device.completed_read_bytes,
            device.completed_write_bytes,
            device.metadata_operations
        ),
        (1, 0, 1)
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert!(
        storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    drop(holder);
    assert!(
        !storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
}
