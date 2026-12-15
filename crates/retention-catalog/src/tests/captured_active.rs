use super::*;
use cognivium_common::Deadline;
use std::{collections::BTreeMap, mem::size_of};

#[test]
fn active_capture_pays_actual_metadata_before_copy_and_survives_catalog_drop() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    let original = catalog.active().unwrap().unwrap();
    let bytes = original.clone_admission_bytes().unwrap()
        + size_of::<Retained<RetentionGenerationRecord>>()
        + 4 * size_of::<usize>();
    for short in [0, 1] {
        let memory = SharedMemoryBudget::new(bytes - short);
        let result = catalog.capture_active(&memory, Deadline::unbounded());
        if short == 1 {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(memory.usage().used, 0);
        } else {
            let snapshot = result.unwrap().unwrap();
            assert_eq!(*snapshot, original);
            assert_eq!(memory.usage().used, bytes);
            assert!(catalog.matches_active(&snapshot).unwrap());
            drop(snapshot);
            assert_eq!(memory.usage().used, 0);
        }
        assert_eq!(catalog.summary().unwrap().revision, 2);
    }
    let memory = SharedMemoryBudget::new(bytes);
    let captured = catalog
        .capture_active(&memory, Deadline::unbounded())
        .unwrap()
        .unwrap();
    drop(catalog);
    assert_eq!(*captured, original);
    assert_eq!(memory.usage().used, bytes);
    drop(captured);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn absent_expired_busy_and_changed_active_are_bounded_without_mutation() {
    let catalog = RetentionCatalog::default();
    let empty = SharedMemoryBudget::new(0);
    assert!(
        catalog
            .capture_active(&empty, Deadline::unbounded())
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .capture_active(&empty, Deadline::after(std::time::Duration::ZERO))
            .is_err()
    );
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    let original = catalog.active().unwrap().unwrap();
    let held = catalog.write().unwrap();
    assert_eq!(
        catalog
            .capture_active(&empty, Deadline::unbounded())
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_BUSY"
    );
    drop(held);
    assert!(catalog.matches_active(&original).unwrap());
    catalog.publish_ready(ready(2, 10, 10)).unwrap();
    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(12),
            CommitSeq(12),
        )
        .unwrap();
    assert!(!catalog.matches_active(&original).unwrap());
    assert_eq!(empty.usage().used, 0);
}

#[test]
fn physical_owner_visits_original_bound_records_including_failed_without_cloning() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    catalog.publish_ready(ready(2, 10, 10)).unwrap();
    catalog.mark_failed(Generation(2), "OPEN_FAILED").unwrap();
    let pointers = {
        let state = catalog.read().unwrap();
        state
            .entries
            .iter()
            .map(|(g, r)| (*g, std::ptr::from_ref(&r.record)))
            .collect::<BTreeMap<_, _>>()
    };
    let mut seen = Vec::new();
    catalog
        .visit_bound_generations(|record, binding| {
            assert!(std::ptr::eq(
                record,
                pointers[&record.descriptor.generation]
            ));
            assert!(std::ptr::eq(binding, record.artifact.as_ref().unwrap()));
            seen.push(record.descriptor.generation.0);
            Ok::<(), ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(seen, [1, 2]);
    catalog
        .discard_failed(&[Generation(2)], CommitSeq(11))
        .unwrap();
    let mut seen = Vec::new();
    catalog
        .visit_bound_generations(|r, _| {
            seen.push(r.descriptor.generation.0);
            Ok::<(), ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(seen, [1]);
}
