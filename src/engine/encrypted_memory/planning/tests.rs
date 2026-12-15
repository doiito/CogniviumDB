use super::*;
use crate::engine::{encrypted_index_commit::OwnedBusinessRecord, memory_authority};
use crate::model::{DeleteRequest, IntegrationOperation, MemoryKind};
use cognivium_common::Deadline;
use std::time::Duration;

fn request() -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some("owned-memory".into()),
        kind: MemoryKind::Episodic,
        agent_id: "owned-agent".into(),
        content: serde_json::json!({"nested": ["a".repeat(32 * 1024), {"text": "b".repeat(16 * 1024)}]}),
        text: "c".repeat(32 * 1024),
        source_digest: Some("sha256:12345678".into()),
        provenance_ids: Vec::new(),
        event_time: None,
        expires_at: None,
        expected_version: None,
    }
}

fn build_upsert(state: &State, memory: &SharedMemoryBudget) -> Result<OwnedBusinessRecord> {
    let request = request();
    let owner = reserve_upsert(memory, "tenant-a", "owned-upsert", &request)?;
    let plan =
        memory_authority::plan_upsert(state, "tenant-a", "owned-memory".into(), &request, 1)?;
    let record = super::super::into_record("tenant-a", "owned-upsert", plan, 100, None)?;
    let IntegrationOperation::UpsertMemory { memory: payload } = &record.operation else {
        unreachable!()
    };
    assert!(memory_state_memory::record_clone_bytes(payload)? < owner.bytes());
    Ok(OwnedBusinessRecord::new(
        record,
        Some(owner),
        Deadline::after(Duration::from_secs(30)),
    ))
}

fn state() -> State {
    let mut state = State::default();
    let plan =
        memory_authority::plan_upsert(&state, "tenant-a", "owned-memory".into(), &request(), 1)
            .unwrap();
    let IntegrationOperation::UpsertMemory { memory } = plan.operation else {
        unreachable!()
    };
    state.resource.memories.insert(memory.id.clone(), memory);
    state
}

fn build_delete(
    state: &State,
    memory: &SharedMemoryBudget,
    expected_version: u64,
) -> Result<OwnedBusinessRecord> {
    let owner = reserve_delete(memory, state, "tenant-a", "owned-delete", "owned-memory")?;
    let plan = memory_authority::plan_delete(
        state,
        "tenant-a",
        "owned-memory",
        &DeleteRequest {
            expected_version,
            reason: "owned deletion".into(),
        },
        2,
    )?;
    let record = super::super::into_record("tenant-a", "owned-delete", plan, 100, None)?;
    let IntegrationOperation::DeleteMemory { memory: payload } = &record.operation else {
        unreachable!()
    };
    assert!(payload.deleted);
    assert_eq!(payload.version, 2);
    assert!(memory_state_memory::record_clone_bytes(payload)? < owner.bytes());
    Ok(OwnedBusinessRecord::new(
        record,
        Some(owner),
        Deadline::after(Duration::from_secs(30)),
    ))
}

#[test]
fn mutation_upsert_actual_builder_copies_have_exact_and_parent_pressure_admission() {
    let state = State::default();
    let calibration = SharedMemoryBudget::new(1024 * 1024);
    let owned = build_upsert(&state, &calibration).unwrap();
    let exact_bytes = calibration.usage().used;
    assert!(exact_bytes > 80 * 1024 && exact_bytes < 512 * 1024);
    drop(owned);
    assert_eq!(calibration.usage().used, 0);
    let parent = SharedMemoryBudget::new(exact_bytes);
    assert!(matches!(
        build_upsert(&state, &parent.child(exact_bytes - 1)),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(parent.usage().used, 0);
    let held = parent.reserve(1).unwrap();
    assert!(matches!(
        build_upsert(&state, &parent.child(exact_bytes)),
        Err(Error::Backpressure { .. })
    ));
    drop(held);
    let owned = build_upsert(&state, &parent.child(exact_bytes)).unwrap();
    assert_eq!(parent.usage().used, exact_bytes);
    assert!(parent.reserve(1).is_err());
    drop(owned);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(state.commit_seq, 0);
    assert!(state.resource.memories.is_empty());
}

#[test]
fn mutation_delete_original_payload_clone_stays_owned_and_one_byte_short_refuses() {
    let state = state();
    let calibration = SharedMemoryBudget::new(1024 * 1024);
    let owned = build_delete(&state, &calibration, 1).unwrap();
    let exact_bytes = calibration.usage().used;
    assert!(exact_bytes > 80 * 1024 && exact_bytes < 512 * 1024);
    drop(owned);
    assert_eq!(calibration.usage().used, 0);
    let parent = SharedMemoryBudget::new(exact_bytes);
    assert!(matches!(
        build_delete(&state, &parent.child(exact_bytes - 1), 1),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(parent.usage().used, 0);
    let owned = build_delete(&state, &parent.child(exact_bytes), 1).unwrap();
    assert_eq!(parent.usage().used, exact_bytes);
    drop(owned);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(state.resource.memories["owned-memory"].version, 1);
    assert!(!state.resource.memories["owned-memory"].deleted);
}

#[test]
fn mutation_original_validation_errors_and_owned_unwind_refund_the_same_parent() {
    let state = state();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    assert!(matches!(
        build_delete(&state, &memory, 7),
        Err(Error::Conflict(_))
    ));
    assert_eq!(memory.usage().used, 0);
    assert!(matches!(
        build_upsert(&state, &memory),
        Err(Error::Conflict(_))
    ));
    assert_eq!(memory.usage().used, 0);
    assert!(reserve_delete(&memory, &state, "tenant-other", "hidden", "owned-memory").is_err());
    assert_eq!(memory.usage().used, 0);
    let owned = build_delete(&state, &memory, 1).unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _owned = owned;
            panic!("cancel actual native Memory payload");
        }))
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
    assert!(memory.usage().peak > 80 * 1024);
}
