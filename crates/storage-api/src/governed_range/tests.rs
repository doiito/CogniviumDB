use super::*;
use cognivium_common::{Deadline, ResourceBudget};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Legacy {
    calls: AtomicUsize,
}
impl SnapshotReader for Legacy {
    fn get_row(&self, _: &ResourceId) -> Result<Option<SnapshotRow>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        panic!("must not emulate governed ranges with get")
    }
    fn scan_type_batches(&self, _: &str, _: usize, _: &mut SnapshotBatchVisitor<'_>) -> Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        panic!("must not scan")
    }
}
fn row(memory: &SharedMemoryBudget) -> Retained<SnapshotRow> {
    Retained::new(memory, 128, || SnapshotRow {
        resource_id: ResourceId::parse("owned-row").unwrap(),
        commit_seq: CommitSeq(1),
        type_url: "test".into(),
        schema_version: 1,
        payload: vec![7; 16],
    })
    .unwrap()
}

#[test]
fn legacy_provider_defaults_to_unsupported_without_get_or_scan() {
    let provider = Legacy::default();
    let memory = SharedMemoryBudget::new(4096);
    let work = SharedResourceBudget::new(ResourceBudget::new(1, 1, Deadline::unbounded()), &memory)
        .unwrap();
    let request = GovernedIdRangeRequest {
        lower_inclusive: ResourceId::parse("a").unwrap(),
        upper_exclusive: ResourceId::parse("z").unwrap(),
        after: None,
        max_rows: 1,
        max_scanned_ids: 1,
        max_materialized_bytes: 1024,
        max_row_payload_bytes: None,
        work: work.clone(),
        memory,
        observer: None,
    };
    assert_eq!(
        provider.open_governed_id_range(&request).unwrap_err().code,
        "UNSUPPORTED_STORAGE_OPERATION"
    );
    assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 1);
}

#[test]
fn page_frame_exact_and_one_short_and_overflow_fail_before_allocation() {
    let bytes = GovernedIdRangePageBuilder::frame_bytes(2).unwrap();
    assert!(GovernedIdRangePageBuilder::frame_bytes(0).is_err());
    assert!(GovernedIdRangePageBuilder::frame_bytes(usize::MAX).is_err());
    for limit in [bytes - 1, bytes] {
        let memory = SharedMemoryBudget::new(limit);
        let result = GovernedIdRangePageBuilder::new(&memory, 2);
        if limit < bytes {
            assert_eq!(result.err().unwrap().code, "MEMORY_BUDGET_EXCEEDED");
        } else {
            let page = result
                .unwrap()
                .finish(2, StorageReadReceipt::default())
                .unwrap();
            assert!(page.rows().is_empty());
            assert_eq!(page.processed_ids(), 2);
            assert_eq!(memory.usage().used, limit);
            drop(page);
        }
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn builder_rejects_overflow_and_zero_progress_without_releasing_live_rows() {
    let memory = SharedMemoryBudget::new(8192);
    let mut builder = GovernedIdRangePageBuilder::new(&memory, 1).unwrap();
    builder.push(row(&memory)).unwrap();
    assert!(!format!("{builder:?}").contains("owned-row"));
    let before = memory.usage().used;
    assert_eq!(
        builder.push(row(&memory)).unwrap_err().code,
        "INVALID_RANGE_PAGE"
    );
    assert_eq!(memory.usage().used, before);
    assert_eq!(
        builder
            .finish(0, StorageReadReceipt::default())
            .unwrap_err()
            .code,
        "INVALID_RANGE_PAGE"
    );
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        GovernedIdRangePageBuilder::new(&memory, 1)
            .unwrap()
            .finish(0, StorageReadReceipt::default())
            .unwrap_err()
            .code,
        "INVALID_RANGE_PAGE"
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn page_owns_rows_and_parent_charge_after_builder_and_other_page_drop() {
    let parent = SharedMemoryBudget::new(16384);
    let memory = parent.child(8192);
    let mut builder = GovernedIdRangePageBuilder::new(&memory, 1).unwrap();
    builder.push(row(&memory)).unwrap();
    let page = builder.finish(1, StorageReadReceipt::default()).unwrap();
    let retained = memory.usage().used;
    assert_eq!(parent.usage().used, retained);
    let other = GovernedIdRangePageBuilder::new(&memory, 1)
        .unwrap()
        .finish(1, StorageReadReceipt::default())
        .unwrap();
    drop(other);
    assert_eq!(memory.usage().used, retained);
    assert_eq!(page.rows()[0].payload, vec![7; 16]);
    assert!(!format!("{page:?}").contains("owned-row"));
    drop(page);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(parent.usage().used, 0);
}
