use super::super::tests::{observation, record, stored_record};
use super::*;

#[test]
fn initial_exact_one_short_and_parent_competition_precede_new_projection_allocations() {
    let record = record(observation(ObservationStatus::ReviewRequired, 1));
    let plan = Plan::for_record(&record, false).unwrap().unwrap();
    assert!(Plan::from_totals(usize::MAX, 1, false).is_err());
    assert!(Plan::from_totals(1, usize::MAX, false).is_err());
    assert!(WriteProjection::new(&record, None, None).is_err());
    for limit in [plan.bytes - 1, plan.bytes] {
        let parent = SharedMemoryBudget::new(limit);
        let child = parent.child(plan.bytes);
        let result = WriteProjection::new(&record, Some(&child), None);
        if limit < plan.bytes {
            assert!(
                matches!(result.unwrap_err(),Error::Backpressure {ref code,..} if code=="OBSERVATION_REVIEW_DIRECTORY_MEMORY")
            );
        } else {
            let projection = result.unwrap().unwrap();
            assert_eq!(parent.usage().used, plan.bytes);
            assert_eq!(child.usage().used, plan.bytes);
            assert!(!format!("{projection:?}").contains("observation:projection"));
            drop(projection);
        }
        assert_eq!(parent.usage().used, 0);
        assert_eq!(child.usage().used, 0);
    }
    let parent = SharedMemoryBudget::new(2 * plan.bytes - 1);
    let first = parent.child(2 * plan.bytes);
    let second = parent.child(2 * plan.bytes);
    let kept = WriteProjection::new(&record, Some(&first), None).unwrap();
    assert!(WriteProjection::new(&record, Some(&second), None).is_err());
    assert_eq!(second.usage().used, 0);
    drop(kept);
    drop(WriteProjection::new(&record, Some(&second), None).unwrap());
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn plan_ignores_business_payload_and_pending_rows_release_on_error_or_unwind() {
    let mut small = observation(ObservationStatus::ReviewRequired, 1);
    let first = Plan::for_record(&record(small.clone()), false)
        .unwrap()
        .unwrap();
    small.input.text = "x".repeat(1024 * 1024);
    let record = record(small.clone());
    assert_eq!(
        Plan::for_record(&record, false).unwrap().unwrap().bytes,
        first.bytes
    );
    for unwind in [false, true] {
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut projection = WriteProjection::new(&record, Some(&memory), None)
                .unwrap()
                .unwrap();
            projection.transition(None, &small).unwrap();
            if unwind {
                panic!("controlled projection unwind");
            } else {
                let _competition = memory
                    .reserve(memory.usage().limit - memory.usage().used)
                    .unwrap();
                assert!(projection.finish(&mut Vec::new()).is_err());
            }
        }));
        if unwind {
            assert!(result.is_err());
        }
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn final_container_and_complete_prepare_clone_exact_one_short_preserve_original_batch() {
    let observation = observation(ObservationStatus::ReviewRequired, 1);
    let record = record(observation.clone());
    for short in [false, true] {
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut projection = WriteProjection::new(&record, Some(&memory), None)
            .unwrap()
            .unwrap();
        projection.transition(None, &observation).unwrap();
        let original = Mutation {
            resource_id: ResourceId::parse("core:row").unwrap(),
            type_url: "core".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![4; 8192],
        };
        let mut mutations = vec![original.clone()];
        let count = mutations.len() + projection.pending.len();
        let extra = count.max(mutations.capacity()) * size_of::<Mutation>()
            + 64
            + clone_plan(mutations.iter().chain(projection.pending.iter()), count).unwrap();
        let competition = memory
            .reserve(memory.usage().limit - memory.usage().used - extra + usize::from(short))
            .unwrap();
        let result = projection.finish(&mut mutations);
        if short {
            assert!(
                matches!(result.unwrap_err(),Error::Backpressure {ref code,..} if code=="OBSERVATION_REVIEW_DIRECTORY_MEMORY")
            );
            assert_eq!(mutations.len(), 1);
            assert_eq!(mutations[0].payload, original.payload);
        } else {
            let owner = result.unwrap();
            assert_eq!(mutations.len(), 2);
            assert_eq!(memory.usage().peak, memory.usage().limit);
            assert_eq!(
                memory.usage().limit - memory.usage().used,
                Plan::for_record(&record, false)
                    .unwrap()
                    .unwrap()
                    .pending_vec
            );
            drop(mutations);
            drop(owner);
        }
        drop(competition);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn complete_clone_plan_counts_existing_payloads_and_checks_overflow() {
    assert!(clone_plan(std::iter::empty(), usize::MAX).is_err());
    let mut row = Mutation {
        resource_id: ResourceId::parse("core:row").unwrap(),
        type_url: "core".into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: vec![0; 17],
    };
    let initial = clone_plan(std::iter::once(&row), 1).unwrap();
    row.payload.resize(4097, 0);
    assert_eq!(
        clone_plan(std::iter::once(&row), 1).unwrap() - initial,
        4080
    );
}

#[test]
fn coverage_only_projection_reserves_its_new_row_at_the_exact_boundary() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let request = serde_json::from_str(
        r#"{"id":"coverage-only","payload":{"kind":"resource","iri":"urn:coverage-only","scope":"test"}}"#,
    ).unwrap();
    db.upsert_resource("tenant-review", "coverage-only", &request)
        .unwrap();
    let record = stored_record(&db, 1);
    let empty = AuthorityRepository::capture_authority(&db.storage, 0, 0).unwrap();
    let mut source = empty.projection_source().unwrap();
    let prefix = empty.review_directory_prefix(source).unwrap().unwrap();
    source.append_record(&record).unwrap();
    let coverage = prefix.advance(source).unwrap();
    assert!(Plan::for_record(&record, false).unwrap().is_none());
    let plan = Plan::for_record(&record, true).unwrap().unwrap();
    assert_eq!(plan.rows, 1);
    let short = SharedMemoryBudget::new(plan.bytes - 1);
    assert!(
        matches!(WriteProjection::new(&record, Some(&short), Some(coverage)), Err(Error::Backpressure {ref code, ..}) if code == "OBSERVATION_REVIEW_DIRECTORY_MEMORY")
    );
    assert_eq!(short.usage().used, 0);
    let exact = SharedMemoryBudget::new(plan.bytes);
    let projection = WriteProjection::new(&record, Some(&exact), Some(coverage))
        .unwrap()
        .unwrap();
    assert_eq!(exact.usage().used, plan.bytes);
    drop(projection);
    assert_eq!(exact.usage().used, 0);
}
