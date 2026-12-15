use super::*;
use cognivium_common::{Deadline, ResourceBudget};

fn empty() -> LocalSnapshot {
    let config = crate::LocalStorageConfig::default();
    LocalSnapshot {
        seq: CommitSeq(0),
        files: FileReadView::new(
            crate::manifest::Manifest::empty(),
            Vec::new(),
            Vec::new(),
            &config,
        )
        .unwrap(),
        delta: DeltaSnapshot::default(),
        point: Arc::default(),
        max_point_batch_rows: config.max_point_batch_rows,
        max_point_batch_materialized_bytes: config.max_point_batch_materialized_bytes,
        max_range_page_rows: config.max_range_page_rows,
        max_range_page_materialized_bytes: config.max_range_page_materialized_bytes,
    }
}

#[test]
fn adapter_frame_exact_one_short_reject_before_work_and_empty_eof_needs_no_page() {
    let lower = ResourceId::parse("a").unwrap();
    let upper = ResourceId::parse("z").unwrap();
    let account_size = {
        let memory = SharedMemoryBudget::new(4096);
        let _work =
            SharedResourceBudget::new(ResourceBudget::new(1, 0, Deadline::unbounded()), &memory)
                .unwrap();
        memory.usage().used
    };
    let probe = SharedMemoryBudget::new(1024 * 1024);
    let probe_work =
        SharedResourceBudget::new(ResourceBudget::new(1, 0, Deadline::unbounded()), &probe)
            .unwrap();
    let merge_frame = GovernedRangeMergeCursor::frame_bytes(
        0,
        &GovernedRangeMergeOptions {
            lower: &lower,
            upper: &upper,
            after: None,
            snapshot: CommitSeq(0),
            work: probe_work,
            memory: probe,
            observer: None,
        },
    )
    .unwrap();
    let total = account_size + frame_bytes(0).unwrap() + merge_frame;
    assert!(frame_bytes(usize::MAX).is_err());
    for limit in [total - 1, total] {
        let memory = SharedMemoryBudget::new(limit);
        let work =
            SharedResourceBudget::new(ResourceBudget::new(10, 0, Deadline::unbounded()), &memory)
                .unwrap();
        let request = GovernedIdRangeRequest {
            lower_inclusive: lower.clone(),
            upper_exclusive: upper.clone(),
            after: None,
            max_rows: 4096,
            max_scanned_ids: 4096,
            max_materialized_bytes: 1,
            max_row_payload_bytes: None,
            work: work.clone(),
            memory: memory.clone(),
            observer: None,
        };
        let result = open(&empty(), &request);
        if limit < total {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(work.snapshot().unwrap().remaining_candidates, 10);
        } else {
            let mut cursor = result.unwrap();
            assert_eq!(memory.usage().used, total);
            assert!(cursor.next_page().unwrap().is_none());
            assert!(cursor.next_page().unwrap().is_none());
            assert_eq!(work.snapshot().unwrap().remaining_candidates, 9);
        }
        assert_eq!(memory.usage().used, account_size);
    }
}
