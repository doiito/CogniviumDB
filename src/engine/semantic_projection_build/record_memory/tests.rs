use super::*;
use crate::engine::encrypted_index_commit::OwnedSemanticRecord;
use std::time::Duration;

fn build(
    memory: &SharedMemoryBudget,
    name_len: usize,
    generation: u64,
) -> Result<OwnedSemanticRecord<ManagementRecord, ProjectionRecordMemory>> {
    let tenant = "t".repeat(name_len);
    let key = "k".repeat(name_len);
    let actor = "a".repeat(name_len);
    let id = "p".repeat(name_len);
    // These are borrowed caller inputs. Admit before the real digest, Event
    // route and native record builder make any retained envelope allocations.
    let owner = reserve_record_envelope(memory, &tenant, &key, &actor, &id)?;
    let deadline = cognivium_common::Deadline::after(Duration::from_secs(30));
    let digest = super::super::projection_result_digest_bounded(&[], deadline, memory)?;
    let record =
        super::super::projection_set_build_record(super::super::ProjectionBuildRecordInput {
            tenant: &tenant,
            idempotency_key: &key,
            actor: &actor,
            projection_set_id: &id,
            generation,
            snapshot_seq: 0,
            commit_seq: 1,
            committed_at: 100,
            rows: Vec::new(),
            failure_count: 0,
            result_digest: digest,
            event: Some(OutboxHookRoute {
                stamp: cognivium_hook_ir::RuleStamp {
                    generation: 1,
                    digest: [7; 32],
                },
                route: Some("r".repeat(cognivium_hook_ir::MAX_ROUTE_BYTES)),
            }),
        });
    super::super::validate_projection_set_build_envelope(&record)?;
    assert!(owner.bytes() >= retained_envelope_bytes(&record));
    Ok(OwnedSemanticRecord::new(
        record,
        deadline,
        ProjectionRecordMemory::new(ProjectionBuildMemory::default(), owner),
    ))
}

fn retained_envelope_bytes(record: &ManagementRecord) -> usize {
    fn allocation(bytes: usize) -> usize {
        if bytes == 0 { 0 } else { bytes + 64 }
    }
    let mut bytes = allocation(size_of::<ManagementRecord>());
    for text in [
        &record.tenant_id,
        &record.idempotency_key,
        &record.audit.id,
        &record.audit.tenant_id,
        &record.audit.action,
        &record.audit.subject,
        &record.audit.outcome,
        &record.outbox.id,
        &record.outbox.tenant_id,
        &record.outbox.event_type,
        &record.outbox.aggregate_id,
    ] {
        bytes += allocation(text.capacity());
    }
    bytes += allocation(record.audit.object_ids.capacity() * size_of::<String>());
    for id in &record.audit.object_ids {
        bytes += allocation(id.capacity());
    }
    let ManagementOperation::BuildProjectionSet {
        projection_set_id,
        result_digest,
        rows,
        ..
    } = &record.operation
    else {
        unreachable!()
    };
    assert!(rows.is_empty());
    bytes += allocation(projection_set_id.capacity()) + allocation(result_digest.capacity());
    if let Some(route) = record
        .outbox
        .hook
        .as_ref()
        .and_then(|event| event.route.as_ref())
    {
        bytes += allocation(route.capacity());
    }
    bytes
}

#[test]
fn projection_native_envelope_and_original_digest_have_exact_peak_and_parent_pressure_bounds() {
    let calibration = SharedMemoryBudget::new(1024 * 1024);
    let owned = build(&calibration, 64, 1).unwrap();
    let peak = calibration.usage().peak;
    let retained = calibration.usage().used;
    assert!(retained > 0 && peak > retained);
    drop(owned);
    assert_eq!(calibration.usage().used, 0);
    let parent = SharedMemoryBudget::new(peak);
    assert!(matches!(
        build(&parent.child(peak - 1), 64, 1),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(parent.usage().used, 0);
    let held = parent.reserve(1).unwrap();
    assert!(matches!(
        build(&parent.child(peak), 64, 1),
        Err(Error::Backpressure { .. })
    ));
    drop(held);
    let owned = build(&parent.child(peak), 64, 1).unwrap();
    assert_eq!(parent.usage().used, retained);
    assert!(parent.reserve(peak - retained + 1).is_err());
    drop(owned);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn projection_envelope_tracks_real_identity_shape_and_refunds_native_validation_and_unwind() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let small = build(&memory, 8, 1).unwrap();
    let small_bytes = memory.usage().used;
    drop(small);
    let large = build(&memory, 128, 1).unwrap();
    assert!(memory.usage().used > small_bytes);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _owned = large;
            panic!("cancel real native ProjectionSet envelope");
        }))
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
    assert!(build(&memory, 64, 0).is_err());
    assert_eq!(memory.usage().used, 0);
}
