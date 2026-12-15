use super::*;
use crate::engine::authority::{AuthorityReadSnapshot, AuthorityRepository, EvidencePointRead};
use crate::model::{AuditEvent, IntegrationOperation, IntegrationRecord};
use cognivium_common::{Deadline, ResourceBudget};
use std::time::Duration;

mod bad_authority;

#[test]
fn small_batch_prepays_actual_canonical_count_with_original_mutation_cap() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, _| {
        let durable = next_record(&db, "small-canonical-batch");
        let parent = db.resource_governor.retained_memory();
        let scratch = projection_scratch_bytes(
            db.config
                .retention_runtime
                .maximum_delta_mutations_per_commit,
        )
        .unwrap();
        let retained = parent
            .reserve(parent.available_bytes() - scratch - 1024 * 1024)
            .unwrap();
        let previous = db
            .retention_runtime
            .snapshot()
            .unwrap()
            .catch_up_applied_mutations;
        let _guard = db.lock_commit().unwrap();
        let prepared = db.prepare_storage_record(&durable).unwrap();
        drop(retained);
        publish_authority(&db, &durable, prepared);
        assert!(db.synchronize_retention_after_commit(&durable, durable.commit_seq()));
        assert_eq!(
            db.retention_runtime
                .snapshot()
                .unwrap()
                .catch_up_applied_mutations,
            previous + 2
        );
        assert!(db.is_ready());
    });
}

pub(in crate::engine) fn active_fixture(
    f: impl FnOnce(std::sync::Arc<Database>, &std::path::Path),
) {
    let (root, db) = ready(1, true);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        activate(&db, 1, None);
        f(db, root.path());
    }));
    if let Err(error) = outcome {
        eprintln!("retained_test_failure_root={:?}", root.keep());
        std::panic::resume_unwind(error);
    }
}

pub(in crate::engine) fn next_record(db: &Database, key: &str) -> DurableRecord {
    let head = db.storage.head().unwrap().0;
    let view = db.storage.capture_authority(head, head).unwrap();
    let mut object = view
        .resource_version("tenant-a", "inspection-artifact")
        .unwrap();
    object.version += 1;
    object.system_from = head + 1;
    object.system_to = None;
    if let ResourcePayload::Artifact {
        retention_until, ..
    } = &mut object.payload
    {
        *retention_until = Some(6000);
    }
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: head + 1,
        committed_at: 1,
        tenant_id: "tenant-a".into(),
        idempotency_key: key.into(),
        request_digest: None,
        hook_stamp: None,
        operation: IntegrationOperation::UpsertResource { object },
        audit: AuditEvent {
            id: format!("audit-{key}"),
            tenant_id: "tenant-a".into(),
            action: "resource.upsert".into(),
            subject: "system".into(),
            object_ids: vec!["inspection-artifact".into()],
            outcome: "committed".into(),
            timestamp: 1,
            commit_seq: head + 1,
            hook: None,
        },
        outbox: None,
    }))
}

pub(in crate::engine) fn publish_authority(
    db: &Database,
    durable: &DurableRecord,
    prepared: crate::engine::authority::PreparedStorageRecord<'_>,
) {
    let DurableRecord::Integration(record) = durable else {
        unreachable!()
    };
    let catalog = db
        .state
        .read()
        .unwrap()
        .resource
        .prepare_resource_catalog_admission(&record.operation, record.commit_seq)
        .unwrap();
    db.append_wal_record(durable).unwrap();
    db.publish_prepared_record(prepared, durable.commit_seq())
        .unwrap();
    let mut state = db.state.write().unwrap();
    crate::engine::persistence::apply_integration_record_with_admissions(
        &mut state,
        (**record).clone(),
        crate::engine::persistence::IntegrationApplyAdmissions {
            resource_catalog: catalog,
            ..Default::default()
        },
    )
    .unwrap();
    db.synchronize_indexes_after_commit(&state, durable.commit_seq())
        .unwrap();
}

#[test]
fn abandonment_refunds_shadow_and_blocks_runtime_replacement_until_drop() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, _| {
        let durable = next_record(&db, "abandon");
        let parent = db.resource_governor.retained_memory();
        let baseline = parent.usage().used;
        let head = db.storage.head().unwrap();
        let prepared = db.prepare_storage_record(&durable).unwrap();
        assert!(parent.usage().used > baseline);
        let refused = db.retention_runtime.restore_active_snapshot(
            None,
            head,
            &db.artifact_store,
            &db.storage,
            || panic!("pending commit must refuse before revalidation"),
        );
        assert!(
            matches!(refused, Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_COMMIT_BUSY")
        );
        assert_eq!(db.wal.lock().unwrap().snapshot().head, head.0);
        assert_eq!(db.storage.head().unwrap(), head);
        drop(prepared);
        assert_eq!(parent.usage().used, baseline);
        // A second preparation proves both runtime and provider leases retired.
        drop(db.prepare_storage_record(&durable).unwrap());
        assert_eq!(parent.usage().used, baseline);
        assert!(db.is_ready());
    });
}

#[test]
fn durable_retention_finishes_from_prepaid_memory_after_original_deadline_expires() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, path| {
        // Force the old Resource out of the in-memory delta. Post-WAL
        // verification must remain funded through the real file point path.
        db.checkpoint().unwrap();
        let durable = next_record(&db, "expired-after-wal");
        let deadline = Deadline::after(Duration::from_secs(5));
        {
            let _guard = db.lock_commit().unwrap();
            let prepared = db.prepare_storage_record_until(&durable, deadline).unwrap();
            publish_authority(&db, &durable, prepared);
            let parent = db.resource_governor.retained_memory();
            let pressure = parent.reserve(parent.available_bytes()).unwrap();
            assert_eq!(parent.available_bytes(), 0);
            while deadline.check().is_ok() {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(db.synchronize_retention_after_commit(&durable, durable.commit_seq()));
            assert!(db.is_ready());
            assert_eq!(
                db.retention_runtime.snapshot().unwrap().durable_head,
                Some(durable.commit_seq())
            );
            drop(pressure);
        }
        let seq = durable.commit_seq();
        drop(db);
        let reopened = crate::engine::retention_control::tests::reopen(path);
        assert_eq!(reopened.storage.head().unwrap().0, seq);
        assert_eq!(
            reopened.retention_runtime.snapshot().unwrap().durable_head,
            Some(seq)
        );
        assert!(reopened.is_ready());
    });
}

#[test]
fn altered_record_cannot_publish_a_prepared_retention_root() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, path| {
        let durable = next_record(&db, "record-binding");
        {
            let _guard = db.lock_commit().unwrap();
            let prepared = db.prepare_storage_record(&durable).unwrap();
            publish_authority(&db, &durable, prepared);
            let active = db
                .state
                .read()
                .unwrap()
                .catalog
                .retention_catalog
                .active()
                .unwrap()
                .unwrap();
            let provider = db.retention_runtime.active_provider().unwrap().unwrap();
            let mut altered = durable.clone();
            let DurableRecord::Integration(value) = &mut altered else {
                unreachable!()
            };
            value.idempotency_key.push_str("-forged");
            let error = db
                .retention_runtime
                .synchronize_commit(&altered, Some(&active), &db.storage)
                .unwrap_err();
            assert!(
                matches!(error, Error::RecoveryRequired { ref code, .. } if code == "RETENTION_COMMIT_ADMISSION")
            );
            assert_eq!(provider.watermark().delta_seq.0 + 1, durable.commit_seq());
            assert_eq!(db.wal.lock().unwrap().snapshot().head, durable.commit_seq());
            db.retention_runtime.fence(&error).unwrap();
        }
        let seq = durable.commit_seq();
        drop(db);
        let reopened = crate::engine::retention_control::tests::reopen(path);
        assert_eq!(
            reopened.retention_runtime.snapshot().unwrap().durable_head,
            Some(seq)
        );
    });
}

#[test]
fn actual_authority_projection_is_verified_before_the_paid_root_is_published() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, _| {
        let durable = next_record(&db, "authority-binding");
        let _guard = db.lock_commit().unwrap();
        let prepared = db.prepare_storage_record(&durable).unwrap();
        publish_authority(&db, &durable, prepared);
        let active = db
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .active()
            .unwrap()
            .unwrap();
        let provider = db.retention_runtime.active_provider().unwrap().unwrap();
        let repository = bad_authority::AlteredAuthority(&db.storage);
        let error = db
            .retention_runtime
            .synchronize_commit(&durable, Some(&active), &repository)
            .unwrap_err();
        assert!(matches!(error, Error::Corruption { .. }));
        assert_eq!(provider.watermark().delta_seq.0 + 1, durable.commit_seq());
        assert_eq!(db.storage.head().unwrap().0, durable.commit_seq());
        db.retention_runtime.fence(&error).unwrap();
    });
}

#[test]
fn borrowed_resource_points_preserve_original_accounts_and_historical_closures() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, _| {
        let head = db.storage.head().unwrap().0;
        let current = db.storage.capture_authority(head, head).unwrap();
        let memory = db.resource_governor.retained_memory();
        let initial = memory.usage().used;
        let mut work = ResourceBudget::new(1, 0, Deadline::unbounded());
        let mut read = EvidencePointRead {
            memory,
            maximum_payload_bytes: 16 * 1024,
            deadline: None,
            work: &mut work,
        };
        assert!(
            current
                .visit_retention_resource_bounded(
                    "tenant-a",
                    "inspection-artifact",
                    &mut read,
                    &mut |_, _| panic!("zero I/O must refuse before callback")
                )
                .is_err()
        );
        assert_eq!(memory.usage().used, initial);
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        let mut work = ResourceBudget::new(1, 16384, Deadline::unbounded());
        let mut read = EvidencePointRead {
            memory,
            maximum_payload_bytes: 16384,
            deadline: None,
            work: &mut work,
        };
        assert!(
            current
                .visit_retention_resource_bounded(
                    "tenant-a",
                    "inspection-artifact",
                    &mut read,
                    &mut |_, _| panic!("unfunded decode must refuse before callback")
                )
                .is_err()
        );
        drop(pressure);
        let durable = next_record(&db, "history-point");
        {
            let _guard = db.lock_commit().unwrap();
            let prepared = db.prepare_storage_record(&durable).unwrap();
            publish_authority(&db, &durable, prepared);
            assert!(db.synchronize_retention_after_commit(&durable, durable.commit_seq()));
        }
        let historical = db
            .storage
            .capture_authority(durable.commit_seq(), head)
            .unwrap();
        let before_read = memory.usage().used;
        let mut work = ResourceBudget::new(2, 16384, Deadline::unbounded());
        let mut read = EvidencePointRead {
            memory,
            maximum_payload_bytes: 16384,
            deadline: None,
            work: &mut work,
        };
        let mut seen = 0;
        assert!(
            historical
                .visit_retention_resource_bounded(
                    "tenant-a",
                    "inspection-artifact",
                    &mut read,
                    &mut |object, bytes| {
                        seen += 1;
                        assert_eq!(object.version, 1);
                        assert_eq!(object.system_to, Some(durable.commit_seq()));
                        assert!(bytes > 0 && memory.usage().used > before_read);
                        Ok(true)
                    }
                )
                .unwrap()
        );
        assert_eq!(seen, 1);
        assert_eq!(work.remaining_candidates(), 0);
        assert!(work.remaining_io_bytes() < 16384);
        assert_eq!(memory.usage().used, before_read);
    });
}

#[test]
fn knowledge_verification_uses_prepaid_evidence_and_claim_points_when_parent_is_full() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, _| {
        let before = db.storage.head().unwrap().0;
        let memory = db.resource_governor.retained_memory().clone();
        let pressure = std::sync::Arc::new(std::sync::Mutex::new(None));
        let retained_pressure = pressure.clone();
        let checking = db.clone();
        let observed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let checked = observed.clone();
        let mut input = crate::engine::tests::input();
        input.evidence.artifact_id = Some("inspection-artifact".into());
        input.evidence.artifact_uri = "urn:inspection-artifact".into();
        input.evidence.content_hash = "sha256:inspection00000000".into();
        let committed = crate::engine::authority::with_evidence_read_hook(
            Box::new(move || {
                assert_eq!(checking.wal.lock().unwrap().snapshot().head, before + 1);
                assert_eq!(checking.state.read().unwrap().commit_seq, before + 1);
                *retained_pressure.lock().unwrap() =
                    Some(memory.reserve(memory.available_bytes()).unwrap());
                assert_eq!(memory.available_bytes(), 0);
                checked.store(true, Ordering::Release);
            }),
            || db.ingest("tenant-a", "knowledge-prepaid", input),
        )
        .unwrap();
        assert!(observed.load(Ordering::Acquire));
        assert_eq!(committed.commit_seq, before + 1);
        assert!(!committed.claim_ids.is_empty());
        assert!(db.is_ready());
        assert_eq!(
            db.retention_runtime.snapshot().unwrap().durable_head,
            Some(before + 1)
        );
        drop(pressure.lock().unwrap().take());
    });
}

#[test]
fn large_review_only_commit_does_not_reserve_decoders_for_unread_bodies() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for active in [false, true] {
        let (root, db) = ready(1, true);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if active {
                activate(&db, 1, None);
            }
            let before = db.storage.head().unwrap().0;
            let parent = db.resource_governor.retained_memory();
            let available = 128 * 1024 * 1024;
            let competition = parent
                .reserve(parent.available_bytes() - available)
                .unwrap();
            let mut input = crate::engine::tests::input();
            input.confidence = 0.1;
            input.text = "知识".repeat(24 * 1024);
            input.attributes.insert(
                "large-attribute".into(),
                serde_json::Value::String("attribute".repeat(8 * 1024)),
            );
            input.embedding = vec![0.25; 256];
            let result = db.ingest("tenant-a", "large-review-pressure", input);
            let wal = db.wal.lock().unwrap().snapshot().head;
            let authority = db.storage.head().unwrap().0;
            let state = db.state.read().unwrap().commit_seq;
            let healthy = db.is_ready();
            eprintln!(
                "RETENTION_OVERRESERVATION_CASE active={active} available={available} before={before} wal={wal} authority={authority} state={state} ready={healthy} result={result:?}"
            );
            drop(competition);
            let committed = result.unwrap();
            assert!(committed.claim_ids.is_empty());
            assert_eq!(wal, before + 1);
            assert_eq!(authority, wal);
            assert_eq!(state, wal);
            assert!(healthy);
            if active {
                assert_eq!(
                    db.retention_runtime.snapshot().unwrap().durable_head,
                    Some(wal)
                );
            }
        }));
        if let Err(error) = outcome {
            eprintln!("retained_test_failure_root={:?}", root.keep());
            std::panic::resume_unwind(error);
        }
    }
}
