use super::*;

fn setup() -> (tempfile::TempDir, Database, IngestResponse) {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let mut input = crate::engine::tests::input();
    input.confidence = 0.1;
    input.attributes.insert(
        "nested".into(),
        serde_json::json!({"list": [1, true, "text"]}),
    );
    let seed = db.ingest("tenant-a", "review", input).unwrap();
    assert_eq!(seed.status, ObservationStatus::ReviewRequired);
    (root, db, seed)
}

fn request(seed: &IngestResponse) -> PromotionRequest {
    PromotionRequest {
        expected_commit_seq: seed.commit_seq,
        reviewer: "reviewer".repeat(64),
        reason: "verified source ".repeat(128),
    }
}

fn plan(
    db: &Database,
    seed: &IngestResponse,
    request: &PromotionRequest,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<OwnedKnowledgeRecord<Deadline>> {
    let state = db.state.read().unwrap();
    prepare_owned_knowledge_promotion(
        &db.storage,
        &state,
        memory,
        KnowledgePromotionInput {
            tenant: "tenant-a",
            observation_id: &seed.external_observation_id,
            idempotency_key: "promote",
            request,
            deadline,
            committed_at: now_millis(),
        },
    )
}

#[test]
fn promotion_memory_keeps_original_clock_and_transfers_record_and_predecessor_ownership() {
    let (_root, db, seed) = setup();
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let request = request(&seed);
    let deadline = Deadline::after(std::time::Duration::from_secs(30));
    let owned = plan(&db, &seed, &request, &memory, deadline).unwrap();
    let live = memory.usage().used;
    let peak = memory.usage().peak;
    assert!(live > request.reviewer.len() + request.reason.len());
    assert_eq!(
        peak, live,
        "the real predecessor remains owned until final apply"
    );
    assert_eq!(owned.deadline(), deadline);
    let parts = owned.into_parts();
    let owner = parts.2;
    let record = parts.0;
    assert_eq!(
        owner.predecessor().unwrap().id,
        seed.external_observation_id
    );
    assert_eq!(parts.1, deadline);
    assert_eq!(record.observation.id, seed.external_observation_id);
    assert_eq!(record.observation.status, ObservationStatus::Committed);
    assert_eq!(record.audit.subject, request.reviewer);
    assert_eq!(
        record.audit.outcome,
        format!("committed:{}", request.reason)
    );
    assert_eq!(owner.bytes(), live);
    drop(record);
    assert_eq!(memory.usage().used, live);
    drop(owner);
    assert_eq!(memory.usage().used, 0);
    let exact = memory.child(peak);
    drop(plan(&db, &seed, &request, &exact, deadline).unwrap());
    assert_eq!(exact.usage().peak, peak);
    assert_eq!(memory.usage().used, 0);
    let short = memory.child(peak - 1);
    assert!(matches!(plan(&db, &seed, &request, &short, deadline),
        Err(Error::Backpressure { ref code, .. }) if code == "KNOWLEDGE_PLANNING_MEMORY"));
    assert_eq!(short.usage().used, 0);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn promotion_memory_decoder_refusal_version_error_and_unwind_refund_both_owners() {
    let (_root, db, seed) = setup();
    let request = request(&seed);
    let deadline = Deadline::after(std::time::Duration::from_secs(30));
    let empty = SharedMemoryBudget::new(0);
    assert!(matches!(plan(&db, &seed, &request, &empty, deadline),
        Err(Error::Backpressure { ref code, .. }) if code == "AUTHORITY_RETRIEVAL_MEMORY"));
    assert_eq!(empty.usage().used, 0);
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let mut wrong = request.clone();
    wrong.expected_commit_seq += 1;
    assert!(matches!(
        plan(&db, &seed, &wrong, &memory, deadline),
        Err(Error::Conflict(_))
    ));
    assert!(memory.usage().peak > 0);
    assert_eq!(memory.usage().used, 0);
    let owned = plan(&db, &seed, &request, &memory, deadline).unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _record = owned;
            panic!("cancel owned promotion");
        }))
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn promotion_source_is_one_admitted_point_and_cannot_renew_its_original_clock() {
    let (_root, db, seed) = setup();
    let request = request(&seed);
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let input = KnowledgePromotionInput {
        tenant: "tenant-a",
        observation_id: &seed.external_observation_id,
        idempotency_key: "original-source",
        request: &request,
        committed_at: now_millis(),
        deadline: Deadline::after(std::time::Duration::from_secs(30)),
    };
    let head = db.state.read().unwrap().commit_seq;
    let before = authority::observation_point_calls();
    let source = read_source(&db.storage, head, &memory, &input).unwrap();
    assert_eq!(authority::observation_point_calls(), before + 1);
    assert!(memory.usage().used > 0);
    let mut renewed = input;
    renewed.deadline = Deadline::after(std::time::Duration::from_secs(30));
    assert!(matches!(
        select_admission(&db.state.read().unwrap(), &source, &renewed),
        Err(Error::Conflict(_))
    ));
    assert_eq!(authority::observation_point_calls(), before + 1);
    drop(source);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn ordinary_record_duplicate_requires_its_own_exact_charge_and_refunds_after_data() {
    let (_root, db, seed) = setup();
    let request = request(&seed);
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let owned = plan(
        &db,
        &seed,
        &request,
        &memory,
        Deadline::after(std::time::Duration::from_secs(30)),
    )
    .unwrap();
    let original = memory.usage().used;
    assert!(matches!(owned.duplicate_record(&memory.child(0)),
        Err(Error::Backpressure { ref code, .. }) if code == "KNOWLEDGE_PLANNING_MEMORY"));
    assert_eq!(memory.usage().used, original);
    let duplicate = owned.duplicate_record(&memory).unwrap();
    let ticket = duplicate.1;
    let record = duplicate.0;
    let bytes = ticket.bytes();
    assert_eq!(memory.usage().used, original + bytes);
    assert_eq!(record.observation.id, seed.external_observation_id);
    drop(record);
    assert_eq!(memory.usage().used, original + bytes);
    drop(ticket);
    assert_eq!(memory.usage().used, original);
    assert!(matches!(owned.duplicate_record(&memory.child(bytes - 1)),
        Err(Error::Backpressure { ref code, .. }) if code == "KNOWLEDGE_PLANNING_MEMORY"));
    let exact = memory.child(bytes);
    drop(owned.duplicate_record(&exact).unwrap());
    assert_eq!(exact.usage().peak, bytes);
    assert_eq!(exact.usage().used, 0);
    drop(owned);
    assert_eq!(memory.usage().used, 0);
}
