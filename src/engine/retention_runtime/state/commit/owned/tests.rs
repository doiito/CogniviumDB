use super::*;
use crate::engine::Database;
use crate::engine::projection_sync::tests::boundaries::{
    active_fixture, next_record, publish_authority,
};
use cognivium_common::Deadline;
use cognivium_page_codec::PageCodecRuntime;
use std::time::Duration;

mod publication;

fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}
fn runtime(db: &Database) -> Arc<ActiveRetentionRuntime> {
    let memory = db.resource_governor.retained_memory().clone();
    let runtime = Arc::new(
        crate::engine::retention_runtime::with_paged_defaults(
            db.config.retention_runtime,
            memory.clone(),
            PageCodecRuntime::with_builtins(memory).unwrap(),
            None,
        )
        .unwrap(),
    );
    let state = db.state.read().unwrap();
    runtime
        .restore_active(
            &state.catalog.retention_catalog,
            CommitSeq(state.commit_seq),
            &db.artifact_store,
            &db.storage,
        )
        .unwrap();
    runtime
}
fn prepare(
    runtime: &Arc<ActiveRetentionRuntime>,
    db: &Database,
    record: &DurableRecord,
    deadline: Option<Deadline>,
) -> Result<OwnedRetentionCommitAdmission> {
    let head = record.commit_seq() - 1;
    runtime
        .prepare_owned_commit(
            record,
            db.storage.capture_authority(head, head)?,
            || serde_json::to_vec(record).unwrap().len(),
            deadline,
        )?
        .ok_or_else(|| commit_error("test requires the real installed Active provider"))
}
fn publish(db: &Database, record: &DurableRecord) {
    let _guard = db.lock_commit().unwrap();
    let prepared = db.prepare_storage_record(record).unwrap();
    publish_authority(db, record, prepared);
    assert!(db.synchronize_retention_after_commit(record, record.commit_seq()));
}
fn certify(durable: DurableRetentionCommit, db: &Database, seq: u64) -> CertifiedRetentionCommit {
    let state = db.state.read().unwrap();
    durable
        .certify(&state.catalog.retention_catalog, CommitSeq(seq))
        .unwrap()
}

#[test]
fn owned_slot_cancel_unwind_and_old_nonce_refund_without_replacing_the_active_provider() {
    let _physical = physical();
    active_fixture(|db, _| {
        let runtime = runtime(&db);
        let record = next_record(&db, "owned-cancel");
        let memory = runtime.registry.memory();
        drop(prepare(&runtime, &db, &record, None).unwrap());
        let before = memory.usage().used;
        let first = prepare(&runtime, &db, &record, None).unwrap();
        let nonce = first.nonce;
        assert!(
            matches!(prepare(&runtime, &db, &record, None), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_COMMIT_BUSY")
        );
        drop(first);
        assert_eq!(memory.usage().used, before);
        let second = prepare(&runtime, &db, &record, None).unwrap();
        drop(OwnedRetentionCommitAdmission {
            runtime: runtime.clone(),
            nonce,
            deadline: None,
            transferred: false,
        });
        assert!(
            runtime
                .state
                .read()
                .unwrap()
                .commit
                .as_ref()
                .is_some_and(|s| s.nonce == second.nonce)
        );
        drop(second);
        assert_eq!(memory.usage().used, before);
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _original = prepare(&runtime, &db, &record, None).unwrap();
            panic!("owned retention pre-WAL caller unwind");
        }));
        assert!(unwind.is_err());
        assert_eq!(memory.usage().used, before);
        assert_eq!(
            runtime.snapshot().unwrap().phase,
            super::super::super::RetentionRuntimePhase::Active
        );
        assert_eq!(db.storage.head().unwrap().0, record.commit_seq() - 1);
    });
}

#[test]
fn owned_original_instance_record_head_and_catalog_are_revalidated_without_copying_config() {
    let _physical = physical();
    active_fixture(|db, _| {
        let runtime = runtime(&db);
        let foreign = self::runtime(&db);
        let record = next_record(&db, "owned-original");
        let admission = prepare(&runtime, &db, &record, None).unwrap();
        let state = db.state.read().unwrap();
        let head = CommitSeq(record.commit_seq() - 1);
        admission
            .require_current(&runtime, &state.catalog.retention_catalog, head, &record)
            .unwrap();
        assert!(
            admission
                .require_current(&foreign, &state.catalog.retention_catalog, head, &record)
                .is_err()
        );
        assert!(
            admission
                .require_current(
                    &runtime,
                    &state.catalog.retention_catalog,
                    CommitSeq(head.0 + 1),
                    &record
                )
                .is_err()
        );
        let empty = RetentionCatalog::with_memory(runtime.registry.memory()).unwrap();
        assert!(
            admission
                .require_current(&runtime, &empty, head, &record)
                .is_err()
        );
        let mut altered = record.clone();
        let DurableRecord::Integration(changed) = &mut altered else {
            unreachable!()
        };
        changed.audit.subject.push_str("-foreign");
        assert!(
            admission
                .require_current(&runtime, &state.catalog.retention_catalog, head, &altered)
                .is_err()
        );
        drop(state);
        assert!(admission.into_durable(&altered).is_err());
        assert!(runtime.state.read().unwrap().commit.is_none());
        drop(prepare(&runtime, &db, &record, None).unwrap());
    });
}

#[test]
fn owned_real_authority_tail_finishes_after_the_original_deadline_and_parent_is_full() {
    let _physical = physical();
    active_fixture(|db, _| {
        db.checkpoint().unwrap();
        let runtime = runtime(&db);
        let record = next_record(&db, "owned-expired-tail");
        let deadline = Deadline::after(Duration::from_secs(5));
        let admission = prepare(&runtime, &db, &record, Some(deadline)).unwrap();
        let old_provider = runtime
            .active_provider_at(CommitSeq(record.commit_seq() - 1))
            .unwrap();
        publish(&db, &record);
        let certified = certify(
            admission.into_durable(&record).unwrap(),
            &db,
            record.commit_seq(),
        );
        let memory = runtime.registry.memory();
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        while deadline.check().is_ok() {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(matches!(
            certified.finish(&db.storage),
            Ok(RetentionCommitSync::Applied)
        ));
        assert_eq!(
            runtime.snapshot().unwrap().durable_head,
            Some(record.commit_seq())
        );
        assert_eq!(old_provider.watermark().delta_seq.0, record.commit_seq());
        drop(pressure);
        assert!(runtime.state.read().unwrap().commit.is_none());
        let next = next_record(&db, "owned-after-tail");
        drop(prepare(&runtime, &db, &next, None).unwrap());
        // An actual catalog-only commit must advance the same lineage with
        // zero projected mutations, without retaining its config/envelope.
        let previous = runtime
            .active_provider_at(CommitSeq(record.commit_seq()))
            .unwrap()
            .delta_target()
            .lineage()
            .unwrap();
        let before = db
            .storage
            .capture_authority(record.commit_seq(), record.commit_seq())
            .unwrap();
        crate::engine::retention_control::tests::fixture::register(&db, 2);
        let head = db.storage.head().unwrap().0;
        let mut records =
            crate::engine::persistence::load_checkpoint_records(&db.storage, head).unwrap();
        let noop = records.pop().unwrap();
        let admitted = runtime
            .prepare_owned_commit(&noop, before, || 0, None)
            .unwrap()
            .unwrap();
        let certified = certify(admitted.into_durable(&noop).unwrap(), &db, head);
        assert!(matches!(
            certified.finish(&db.storage),
            Ok(RetentionCommitSync::Applied)
        ));
        let current = runtime
            .active_provider_at(CommitSeq(head))
            .unwrap()
            .delta_target()
            .lineage()
            .unwrap();
        assert_ne!(current, previous);
        assert_eq!(current.watermark(), CommitSeq(head));
    });
}

#[test]
fn durable_compact_proof_rejects_missing_or_drifted_authority_and_abandonment_fences() {
    let _physical = physical();
    active_fixture(|db, _| {
        let runtime = runtime(&db);
        let record = next_record(&db, "owned-bad-after");
        let admission = prepare(&runtime, &db, &record, None).unwrap();
        // Change only the published projection, preserving the seq/envelope.
        let mut actual = record.clone();
        let DurableRecord::Integration(integration) = &mut actual else {
            unreachable!()
        };
        let IntegrationOperation::UpsertResource { object } = &mut integration.operation else {
            unreachable!()
        };
        let crate::model::ResourcePayload::Artifact {
            retention_until, ..
        } = &mut object.payload
        else {
            unreachable!()
        };
        *retention_until = Some(9999);
        publish(&db, &actual);
        let certified = certify(
            admission.into_durable(&record).unwrap(),
            &db,
            record.commit_seq(),
        );
        assert!(certified.finish(&db.storage).is_err());
        assert_eq!(
            runtime.snapshot().unwrap().phase,
            super::super::super::RetentionRuntimePhase::Fenced
        );
        assert_eq!(
            runtime.snapshot().unwrap().durable_head,
            Some(record.commit_seq() - 1)
        );
        assert!(runtime.state.read().unwrap().commit.is_none());
        // A separate real restored instance proves that dropping an already
        // durable owner fences even without invoking any authority callback.
        let second = self::runtime(&db);
        let next = next_record(&db, "owned-abandoned-durable");
        let admission = prepare(&second, &db, &next, None).unwrap();
        publish(&db, &next);
        drop(admission.into_durable(&next).unwrap());
        assert_eq!(
            second.snapshot().unwrap().phase,
            super::super::super::RetentionRuntimePhase::Fenced
        );
        assert!(second.state.read().unwrap().commit.is_none());
        struct UnwindAuthority;
        impl AuthorityRepository for UnwindAuthority {
            fn capture_authority(&self, _: u64, _: u64) -> Result<Box<dyn AuthorityReadSnapshot>> {
                panic!("actual post-durable authority callback unwind");
            }
        }
        let third = self::runtime(&db);
        let next = next_record(&db, "owned-authority-unwind");
        let admission = prepare(&third, &db, &next, None).unwrap();
        publish(&db, &next);
        let certified = certify(
            admission.into_durable(&next).unwrap(),
            &db,
            next.commit_seq(),
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || certified.finish(&UnwindAuthority)
            ))
            .is_err()
        );
        assert_eq!(
            third.snapshot().unwrap().phase,
            super::super::super::RetentionRuntimePhase::Fenced
        );
        assert!(third.state.read().unwrap().commit.is_none());
        publication::verify_missing_and_publication_failures(&db);
    });
}

#[test]
fn owned_original_memory_refusal_and_expiry_preserve_source_slot_and_provider_lineage() {
    let _physical = physical();
    active_fixture(|db, _| {
        let runtime = runtime(&db);
        let record = next_record(&db, "owned-pressure");
        let memory = runtime.registry.memory();
        let baseline = memory.usage().used;
        let lineage = runtime
            .active_provider_at(CommitSeq(record.commit_seq() - 1))
            .unwrap()
            .delta_target()
            .lineage()
            .unwrap();
        assert!(
            prepare(
                &runtime,
                &db,
                &record,
                Some(Deadline::after(Duration::ZERO))
            )
            .is_err()
        );
        assert_eq!(memory.usage().used, baseline);
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        assert!(prepare(&runtime, &db, &record, None).is_err());
        drop(pressure);
        assert_eq!(memory.usage().used, baseline);
        assert!(runtime.state.read().unwrap().commit.is_none());
        assert_eq!(
            runtime
                .active_provider_at(CommitSeq(record.commit_seq() - 1))
                .unwrap()
                .delta_target()
                .lineage()
                .unwrap(),
            lineage
        );
        assert_eq!(db.storage.head().unwrap().0, record.commit_seq() - 1);
        drop(prepare(&runtime, &db, &record, None).unwrap());
    });
}

#[test]
fn owned_provider_publication_rejects_forged_parent_sequence_and_canonical_lineage() {
    #[derive(Debug)]
    struct Ticket {
        previous: CommitSeq,
        seq: CommitSeq,
        lineage: RetentionDeltaLineage,
    }
    impl RetentionDeltaPublication for Ticket {
        fn expected_previous(&self) -> CommitSeq {
            self.previous
        }
        fn commit_seq(&self) -> CommitSeq {
            self.seq
        }
        fn lineage(&self) -> RetentionDeltaLineage {
            self.lineage
        }
        fn publish(self: Box<Self>) -> cognivium_common::Result<CommitSeq> {
            panic!("untrusted publication must not publish during admission")
        }
    }
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let batch = cognivium_retention_api::delta::RetentionDeltaBatch {
        expected_previous: CommitSeq(4),
        commit_seq: CommitSeq(5),
        mutations: Vec::new(),
    };
    let canonical =
        PreparedRetentionDeltaBatch::prepare(&batch, 16, &parent, Deadline::unbounded()).unwrap();
    let expected = RetentionDeltaLineage::initial(CommitSeq(4))
        .advance(&canonical, Deadline::unbounded())
        .unwrap();
    let ticket = Ticket {
        previous: CommitSeq(4),
        seq: CommitSeq(5),
        lineage: expected,
    };
    validate_publication(&ticket, CommitSeq(5), Some(expected)).unwrap();
    for forged in [
        Ticket {
            previous: CommitSeq(3),
            ..ticket
        },
        Ticket {
            seq: CommitSeq(6),
            ..ticket
        },
        Ticket {
            lineage: RetentionDeltaLineage::initial(CommitSeq(5)),
            ..ticket
        },
    ] {
        assert!(validate_publication(&forged, CommitSeq(5), Some(expected)).is_err());
    }
}
