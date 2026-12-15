use super::*;

fn large_capacity_input() -> ObservationInput {
    let mut input = crate::engine::tests::input();
    input.text = String::with_capacity(32 * 1024);
    input.text.push_str("small text, large retained capacity");
    input.embedding = Vec::with_capacity(1024);
    input.embedding.extend_from_slice(&[0.1, 0.2]);
    let mut value = String::with_capacity(16 * 1024);
    value.push_str("nested value");
    let mut array = Vec::with_capacity(128);
    array.push(serde_json::Value::String(value));
    input.object = TypedValue::Json(serde_json::Value::Array(array));
    input
        .attributes
        .insert("nested".into(), serde_json::json!({"n": [1, true, null]}));
    input
}

#[test]
fn ingest_planning_exact_short_and_parent_pressure_cover_original_spare_capacities() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(root.path()).unwrap();
    let config = DatabaseConfig::new(root.path());
    let state = State::default();
    let input = large_capacity_input();
    let pointer = input.text.as_ptr();
    let bytes = planning_bytes("tenant-a", "owned", &input).unwrap();
    assert!(
        bytes > 48 * 1024,
        "retained capacities must be admitted, not only logical lengths"
    );
    let parent = SharedMemoryBudget::new(bytes);
    let short = parent.child(bytes - 1);
    assert!(
        matches!(prepare_owned_knowledge_ingest(&config, &storage, &state, &short,
        "tenant-a", "owned", large_capacity_input()),
        Err(Error::Backpressure { ref code, .. }) if code == "KNOWLEDGE_PLANNING_MEMORY")
    );
    assert_eq!(parent.usage().used, 0);
    let exact = parent.child(bytes);
    let held = parent.reserve(1).unwrap();
    assert!(matches!(
        prepare_owned_knowledge_ingest(
            &config,
            &storage,
            &state,
            &exact,
            "tenant-a",
            "owned",
            large_capacity_input()
        ),
        Err(Error::Backpressure { .. })
    ));
    drop(held);
    let owned = prepare_owned_knowledge_ingest(
        &config, &storage, &state, &exact, "tenant-a", "owned", input,
    )
    .unwrap();
    assert_eq!(owned.record.observation.input.text.as_ptr(), pointer);
    assert_eq!(exact.usage().used, bytes);
    assert_eq!(parent.usage().used, bytes);
    assert!(parent.reserve(1).is_err());
    drop(owned);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn ingest_planning_keeps_original_committed_review_and_rejected_records_owned() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(root.path()).unwrap();
    let config = DatabaseConfig::new(root.path());
    let state = State::default();
    for status in [
        ObservationStatus::Committed,
        ObservationStatus::ReviewRequired,
        ObservationStatus::Rejected,
    ] {
        let mut input = crate::engine::tests::input();
        match status {
            ObservationStatus::ReviewRequired => input.confidence = 0.1,
            ObservationStatus::Rejected => input.subject.clear(),
            _ => {}
        }
        let bytes = planning_bytes("tenant-a", "status", &input).unwrap();
        let memory = SharedMemoryBudget::new(bytes);
        let owned = prepare_owned_knowledge_ingest(
            &config, &storage, &state, &memory, "tenant-a", "status", input,
        )
        .unwrap();
        assert_eq!(owned.record.observation.status, status);
        assert_eq!(owned.record.observation.tenant_id, "tenant-a");
        assert_eq!(
            owned.record.claim.is_some(),
            status == ObservationStatus::Committed
        );
        assert_eq!(
            owned.record.evidence.is_some(),
            status == ObservationStatus::Committed
        );
        assert_eq!(memory.usage().used, bytes);
        drop(owned);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn ingest_planning_original_builder_error_and_unwind_refund_all_transient_memory() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(root.path()).unwrap();
    let config = DatabaseConfig::new(root.path());
    let state = State::default();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    assert!(matches!(
        prepare_owned_knowledge_ingest(
            &config,
            &storage,
            &state,
            &memory,
            "",
            "invalid",
            large_capacity_input()
        ),
        Err(Error::InvalidInput(_))
    ));
    assert!(memory.usage().peak > 0);
    assert_eq!(memory.usage().used, 0);
    let owned = prepare_owned_knowledge_ingest(
        &config,
        &storage,
        &state,
        &memory,
        "tenant-a",
        "cancel",
        large_capacity_input(),
    )
    .unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _owned = owned;
            panic!("cancel owned Knowledge plan");
        }))
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
}
