use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_types::ResourceId;

fn row() -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse("界".repeat(1364) + "abcd").unwrap(),
        commit_seq: CommitSeq(7),
        type_url: "型".repeat(1364) + "abcd",
        schema_version: 1,
        operation: RowOperation::Put,
        payload: vec![42; 8],
    }
}

#[test]
fn metadata_refuses_before_materialization_then_raw_fences_refund_after_packing() {
    let rows = [row()];
    let parent = SharedMemoryBudget::new(128 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
    let parts = MetadataPlan::with_rows(&rows, |plan| {
        let quote = plan.heap_bytes(None)?;
        let prepaid = crate::directory_owner::allocation_plan(1)?.1;
        let growth = quote - prepaid;
        let before = pool.usage().directory.used;
        let mut held = parent
            .reserve(parent.available_bytes() - growth + 1)
            .unwrap();
        let error = ParseAdmission::source(&pool, &mut builder)
            .metadata(plan, None)
            .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert_eq!(pool.usage().directory.used, before);
        assert_eq!(pool.usage().directory_rejections, 1);
        held.shrink(1)?;
        ParseAdmission::source(&pool, &mut builder).metadata(plan, None)?;
        assert_eq!(pool.usage().directory.used, before + growth);
        assert_eq!(parent.available_bytes(), 0);
        plan.materialize()
    })
    .unwrap();
    let after_clone = pool.usage().directory.used;
    builder
        .push(GroupMetadata {
            offset: 0,
            length: 1,
            first_row: 0,
            row_count: 1,
            decoded_estimated_bytes: 1,
            governed_header_memory: None,
            min_commit: CommitSeq(7),
            max_commit: CommitSeq(7),
            fences: crate::model::OwnedFenceStrings {
                min_id: parts.min_id,
                max_id: parts.max_id,
            },
            unique_resource_ids: true,
            homogeneous_put_type: parts.homogeneous_put_type,
            source_schema_summary: parts.source_schema_summary,
            storage: crate::model::GroupStorage::V2,
        })
        .unwrap();
    assert!(
        pool.usage().directory.used < after_clone,
        "raw duplicate IDs refund more than their shared block retains"
    );
    let directory = builder.finish().unwrap().freeze().unwrap();
    let key = directory[0].fences.clone();
    drop(directory);
    assert!(pool.usage().directory.used > 0);
    drop(key);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn decode_pre_admission_reuses_the_segment_peak_and_cancellation_releases() {
    let values = [row()];
    let columns = crate::codec::encode_authority_columns(&values).unwrap();
    let limits = ColumnarLimits::default();
    let parent = SharedMemoryBudget::new(256 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
    let required = header_memory_plan(&columns[0], &columns[2], 1, &limits)
        .unwrap()
        .peak_bytes();
    let required = pool.parse_reservation_bytes(required).unwrap();
    let held = parent
        .reserve(parent.available_bytes() - required + 1)
        .unwrap();
    let error = ParseAdmission::source(&pool, &mut builder)
        .authority(&columns[0], &columns[2], 1, 0, 0, 0, &limits)
        .unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert_eq!(pool.usage().lazy_decode.used, 0);
    assert_eq!(pool.usage().lazy_decode.peak, 0);
    drop(held);
    for _ in 0..3 {
        ParseAdmission::source(&pool, &mut builder)
            .authority(&columns[0], &columns[2], 1, 0, 0, 0, &limits)
            .unwrap();
        assert_eq!(pool.usage().lazy_decode.used, required);
    }
    assert!(builder.finish().is_err());
    assert_eq!(parent.usage().used, 0);
    assert!(
        std::panic::catch_unwind(|| {
            let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
            ParseAdmission::source(&pool, &mut builder)
                .authority(&columns[0], &columns[2], 1, 0, 0, 0, &limits)
                .unwrap();
            panic!("cancel materialization");
        })
        .is_err()
    );
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn mvcc_boundary_buffer_preserves_old_value_on_rejection_and_reuses_capacity() {
    let parent = SharedMemoryBudget::new(1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut key = PreviousKey::default();
    key.update("é", CommitSeq(1), &pool).unwrap();
    let before = parent.usage().used;
    let held = parent.reserve(parent.available_bytes()).unwrap();
    assert_eq!(
        key.update(&"z".repeat(128), CommitSeq(2), &pool)
            .unwrap_err()
            .code,
        "COLUMNAR_READ_MEMORY"
    );
    assert_eq!(key.value, "é");
    assert_eq!(key.commit, CommitSeq(1));
    drop(held);
    assert_eq!(parent.usage().used, before);
    key.update(&"z".repeat(128), CommitSeq(2), &pool).unwrap();
    let charged = parent.usage().used;
    key.update("x", CommitSeq(3), &pool).unwrap();
    assert_eq!(parent.usage().used, charged);
    assert!(key.precedes("x", CommitSeq(4)));
    assert!(!key.precedes("x", CommitSeq(3)));
    drop(key);
    assert_eq!(parent.usage().used, 0);
}
