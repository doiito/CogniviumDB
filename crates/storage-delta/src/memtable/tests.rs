use super::*;
use cognivium_storage_columnar::{LazyPhysicalRow, RowOperation};

pub(super) fn row(id: usize, seq: u64, bytes: usize) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse(format!("r-{id:05}")).unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: "test".into(),
        schema_version: 1,
        operation: RowOperation::Put,
        payload: vec![seq as u8; bytes],
    }
}

#[test]
fn snapshot_and_point_share_payloads_and_preserve_every_version() {
    let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
    let mut old = Vec::new();
    for seq in 1..=8 {
        let rows: Vec<_> = (0..100).map(|id| row(id, seq, 4096)).collect();
        table.apply(&rows).unwrap();
        let usage = table.retained_usage();
        let snapshot = table.snapshot();
        assert_eq!(table.retained_usage(), usage);
        let id = rows[0].resource_id.clone();
        assert!(std::ptr::eq(
            snapshot.visible(&id, CommitSeq(seq)).unwrap(),
            table.snapshot().visible(&id, CommitSeq(seq)).unwrap()
        ));
        old.push(snapshot);
    }
    table.remove_through(CommitSeq(4)).unwrap();
    assert_eq!(table.len(), 400);
    for (index, snapshot) in old.iter().enumerate() {
        for id in 0..100 {
            for seq in 0..=9 {
                let expected = seq.min(index as u64 + 1);
                let value = snapshot.visible(&row(id, 1, 0).resource_id, CommitSeq(seq));
                assert_eq!(
                    value,
                    (expected > 0).then(|| row(id, expected, 4096)).as_ref()
                );
            }
        }
        assert!(
            snapshot
                .visible(&ResourceId::parse("r-99999").unwrap(), CommitSeq(100))
                .is_none()
        );
    }
    table.remove_through(CommitSeq(100)).unwrap();
    assert!(table.retained_usage().used > 0);
    drop(old);
    assert_eq!(table.retained_usage().used, 0);
}

#[test]
fn mid_batch_reservation_failure_rolls_back_visibility_and_all_charges() {
    let limits = DeltaLimits {
        max_retained_bytes: 100_000,
        ..Default::default()
    };
    let budget = SharedMemoryBudget::new(limits.max_retained_bytes);
    let mut table = DeltaMemTable::with_budget(limits, budget.clone()).unwrap();
    table.apply(&[row(0, 1, 512)]).unwrap();
    let old = table.snapshot();
    let used = budget.usage().used;
    let occupied = budget.reserve(100_000 - used - 5_000).unwrap();
    let before = budget.usage().used;
    let batch: Vec<_> = (1..30).map(|id| row(id, 2, 512)).collect();
    let error = table.apply(&batch).unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    assert_eq!(table.snapshot().all_rows(), old.all_rows());
    assert_eq!(table.logical_bytes(), old.logical_bytes());
    assert_eq!(budget.usage().used, before);
    assert!(budget.usage().peak > before + 2_000);
    drop(occupied);
    table.apply(&batch).unwrap();
    assert_eq!(table.len(), 30);
    assert_eq!(old.len(), 1);
}

#[test]
fn deferred_handle_keeps_payload_charge_after_writer_snapshot_and_cursor_drop() {
    let limits = DeltaLimits {
        max_retained_bytes: 2500,
        ..Default::default()
    };
    let budget = SharedMemoryBudget::new(limits.max_retained_bytes);
    let mut table = DeltaMemTable::with_budget(limits, budget.clone()).unwrap();
    table.apply(&[row(0, 1, 1500)]).unwrap();
    let snapshot = table.snapshot();
    let shared = snapshot.cursor().next().unwrap();
    let lazy = LazyPhysicalRow::retained(shared);
    table.remove_through(CommitSeq(1)).unwrap();
    drop(snapshot);
    assert!(budget.usage().used >= 1500);
    assert_eq!(
        table.apply(&[row(0, 2, 1500)]).unwrap_err().code,
        "STORAGE_BACKPRESSURE"
    );
    assert!(table.is_empty());
    assert_eq!(lazy.materialize().unwrap(), row(0, 1, 1500));
    assert_eq!(
        LazyPhysicalRow::materialize_batch(vec![lazy.clone()]).unwrap(),
        vec![row(0, 1, 1500)]
    );
    drop(lazy);
    assert_eq!(budget.usage().used, 0);
    table.apply(&[row(0, 2, 1500)]).unwrap();
}

#[test]
fn reader_cursor_isolated_from_concurrent_writer_and_early_scan_stops() {
    let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
    table
        .apply(&(0..1000).map(|id| row(id, 1, 128)).collect::<Vec<_>>())
        .unwrap();
    let snapshot = table.snapshot();
    let cursor = snapshot.cursor();
    let thread = std::thread::spawn(move || {
        for (id, shared) in cursor.enumerate() {
            assert_eq!(**shared, row(id, 1, 128));
        }
    });
    table
        .apply(&(0..1000).map(|id| row(id, 2, 128)).collect::<Vec<_>>())
        .unwrap();
    table.remove_through(CommitSeq(1)).unwrap();
    thread.join().unwrap();
    let mut calls = 0;
    crate::visit_visible_puts_of_type_readers(
        &[],
        &snapshot,
        "test",
        CommitSeq(1),
        1,
        &mut |rows| {
            calls += 1;
            assert_eq!(rows, &[row(0, 1, 128)]);
            Ok(false)
        },
    )
    .unwrap();
    assert_eq!(calls, 1);
}
