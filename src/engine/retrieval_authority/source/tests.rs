use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const FEE: usize = 512;
struct Row {
    id: usize,
    memory: SharedMemoryBudget,
    minimum: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}
impl Drop for Row {
    fn drop(&mut self) {
        let minimum = self.minimum.load(Ordering::SeqCst);
        assert!(
            self.memory.usage().used >= minimum,
            "source data destructor ran after fee refund: id={}, used={}, minimum={minimum}",
            self.id,
            self.memory.usage().used
        );
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
fn row(
    id: usize,
    memory: &SharedMemoryBudget,
    minimum: &Arc<AtomicUsize>,
    drops: &Arc<AtomicUsize>,
) -> Row {
    Row {
        id,
        memory: memory.clone(),
        minimum: minimum.clone(),
        drops: drops.clone(),
    }
}

#[test]
fn original_parent_exact_one_short_pays_before_growth_and_refunds_after_all_drops() {
    const ROWS: usize = 64;
    for short in [false, true] {
        let parent = SharedMemoryBudget::new(ROWS * FEE - usize::from(short));
        let memory = parent.child(2 * ROWS * FEE);
        let minimum = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let mut source = AdmittedSources::new(&memory).unwrap();
        let mut admitted = 0;
        for ordinal in 0..ROWS {
            let owner = match memory.reserve(FEE) {
                Ok(owner) => owner,
                Err(error) => {
                    assert!(short && ordinal == ROWS - 1);
                    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
                    break;
                }
            };
            admitted += 1;
            source
                .push_with(row(ordinal, &parent, &minimum, &drops), owner, |rows| {
                    assert_eq!(
                        parent.usage().used,
                        admitted * FEE,
                        "admission precedes reserve"
                    );
                    rows.try_reserve(1).unwrap();
                    Ok(())
                })
                .unwrap();
            assert!(
                source.owner.bytes()
                    >= source.rows.capacity() * std::mem::size_of::<(Row, usize)>()
            );
        }
        assert_eq!(admitted, ROWS - usize::from(short));
        minimum.store(admitted * FEE, Ordering::SeqCst);
        let mut result_owner = memory.reserve(0).unwrap();
        source.release_to(|_| false, &mut result_owner).unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), admitted);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(memory.usage().used, 0);
        assert_eq!(result_owner.bytes(), 0);
    }
}

#[test]
fn full_parent_mixed_selection_transfers_without_readmission_and_last_lease_refunds() {
    let parent = SharedMemoryBudget::new(3 * FEE);
    let memory = parent.child(3 * FEE);
    let minimum = Arc::new(AtomicUsize::new(3 * FEE));
    let drops = Arc::new(AtomicUsize::new(0));
    let mut source = AdmittedSources::new(&memory).unwrap();
    for id in 0..3 {
        let owner = memory.reserve(FEE).unwrap();
        source
            .push(row(id, &parent, &minimum, &drops), owner)
            .unwrap();
    }
    assert!(parent.reserve(1).is_err());
    let mut result_owner = memory.reserve(0).unwrap();
    source
        .release_to(|value| value.id != 1, &mut result_owner)
        .unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 3);
    assert_eq!(result_owner.bytes(), 2 * FEE);
    assert_eq!(parent.usage().used, 2 * FEE);
    assert_eq!(memory.usage().used, 2 * FEE);
    let lease = crate::model::QueryResultLease::new(result_owner);
    let last = lease.clone();
    drop(lease);
    assert_eq!(parent.usage().used, 2 * FEE);
    drop(last);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn underpaid_and_foreign_owner_fail_before_growth_and_drop_data_first() {
    for foreign in [false, true] {
        let parent = SharedMemoryBudget::new(4 * FEE);
        let memory = parent.child(4 * FEE);
        let producer = if foreign {
            SharedMemoryBudget::new(FEE)
        } else {
            memory.clone()
        };
        let bytes = if foreign {
            FEE
        } else {
            minimum_entry_fee::<Row>().unwrap() - 1
        };
        let minimum = Arc::new(AtomicUsize::new(bytes));
        let drops = Arc::new(AtomicUsize::new(0));
        let mut source = AdmittedSources::new(&memory).unwrap();
        let owner = producer.reserve(bytes).unwrap();
        let result = source.push_with(row(0, &producer, &minimum, &drops), owner, |_| {
            panic!("invalid fee must precede allocation")
        });
        assert!(
            matches!(result, Err(Error::Conflict(ref message)) if message.contains("RETRIEVAL_SOURCE_MEMORY_CONTRACT"))
        );
        assert_eq!(source.rows.capacity(), 0);
        assert_eq!(source.owner.bytes(), 0);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(producer.usage().used, 0);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn allocation_error_and_unwind_destroy_values_and_backing_before_source_owner() {
    for unwind in [false, true] {
        let parent = SharedMemoryBudget::new(FEE);
        let memory = parent.child(FEE);
        let minimum = Arc::new(AtomicUsize::new(FEE));
        let drops = Arc::new(AtomicUsize::new(0));
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut source = AdmittedSources::new(&memory).unwrap();
            let owner = memory.reserve(FEE).unwrap();
            let result = source.push_with(row(0, &parent, &minimum, &drops), owner, |rows| {
                assert_eq!(parent.usage().used, FEE);
                rows.try_reserve(1).unwrap();
                if unwind {
                    panic!("injected source allocator unwind after growth");
                }
                Err(Error::Forbidden)
            });
            assert!(matches!(result, Err(Error::Forbidden)));
            assert!(source.rows.is_empty() && source.rows.capacity() != 0);
            assert_eq!(
                source.owner.bytes(),
                FEE,
                "live spare backing retains its fee"
            );
            assert_eq!(parent.usage().used, FEE);
        }));
        assert_eq!(outcome.is_err(), unwind);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn predicate_unwind_and_foreign_result_owner_release_every_source_fee() {
    for unwind in [false, true] {
        let parent = SharedMemoryBudget::new(3 * FEE);
        let memory = parent.child(3 * FEE);
        let minimum = Arc::new(AtomicUsize::new(3 * FEE));
        let drops = Arc::new(AtomicUsize::new(0));
        let mut source = AdmittedSources::new(&memory).unwrap();
        for id in 0..3 {
            let owner = memory.reserve(FEE).unwrap();
            source
                .push(row(id, &parent, &minimum, &drops), owner)
                .unwrap();
        }
        let foreign = SharedMemoryBudget::new(0);
        let mut result_owner = foreign.reserve(0).unwrap();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            source.release_to(
                |value| {
                    if unwind && value.id == 1 {
                        panic!("injected source selection unwind");
                    }
                    value.id == 0
                },
                &mut result_owner,
            )
        }));
        if unwind {
            assert!(outcome.is_err());
        } else {
            assert!(
                matches!(outcome.unwrap(), Err(Error::Backpressure { ref code, .. }) if code == "RETRIEVAL_QUERY_MEMORY")
            );
        }
        assert_eq!(drops.load(Ordering::SeqCst), 3);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(memory.usage().used, 0);
        assert_eq!(foreign.usage().used, 0);
    }
}

#[test]
fn empty_source_needs_no_paid_capacity_and_does_not_construct_rows() {
    let memory = SharedMemoryBudget::new(0);
    let source = AdmittedSources::<Row>::new(&memory).unwrap();
    assert_eq!(source.rows.capacity(), 0);
    assert_eq!(source.values().count(), 0);
    let mut result = memory.reserve(0).unwrap();
    source
        .release_to(
            |_| panic!("empty source must not call predicate"),
            &mut result,
        )
        .unwrap();
    assert_eq!(result.bytes(), 0);
    assert_eq!(memory.usage().used, 0);
}
