use super::*;

#[test]
fn typed_nonclone_identity_keeps_its_parent_charge_until_last_cursor() {
    let parent = SharedMemoryBudget::new(4096);
    let identity = Arc::new(crate::Retained::new(&parent, 128, || ()).unwrap());
    let fee = parent.usage().used;
    let output = SharedMemoryBudget::new(4096);
    let entries = BTreeMap::from([(1_u64, 1), (2, 2)]);
    let progress = visit_window(
        CatalogScanRequest {
            identity: &identity,
            after: None,
            context: &7_u64,
            maximum_examined: 1,
            maximum_key_heap_bytes: 0,
            context_heap_bytes: 0,
        },
        entries.iter(),
        &output,
        &mut work(2),
        |_| 0,
        |_, _| Ok(true),
    )
    .unwrap();
    drop(identity);
    assert_eq!(parent.usage().used, fee);
    drop(progress);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(output.usage().used, 0);
}
use crate::Deadline;
use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
    panic::{AssertUnwindSafe, catch_unwind},
};

fn work(count: usize) -> ResourceBudget {
    ResourceBudget::new(count, 37, Deadline::unbounded())
}

fn page(
    map: &BTreeMap<u64, u64>,
    identity: &Arc<()>,
    after: Option<&CatalogScanCursor<u64, u64>>,
    memory: &SharedMemoryBudget,
    budget: &mut ResourceBudget,
    visitor: impl FnMut(&u64, &u64) -> Result<bool>,
) -> Result<CatalogScanProgress<u64, u64>> {
    let lower = after.map_or(Unbounded, |cursor| Excluded(*cursor.after()));
    let upper = after.map_or(Unbounded, |cursor| Included(*cursor.upper()));
    visit_window(
        CatalogScanRequest {
            identity,
            after,
            context: &7,
            maximum_examined: 2,
            maximum_key_heap_bytes: 0,
            context_heap_bytes: 0,
        },
        map.range((lower, upper)),
        memory,
        budget,
        |_| 0,
        visitor,
    )
}

#[test]
fn fixed_upper_and_empty_matching_pages_finish_despite_continuous_appends() {
    let mut map: BTreeMap<_, _> = (1..=5).map(|key| (key, key)).collect();
    let identity = Arc::new(());
    let parent = SharedMemoryBudget::new(4096);
    let memory = parent.child(2048);
    let mut budget = work(100);
    let first = page(&map, &identity, None, &memory, &mut budget, |_, _| {
        Ok(false)
    })
    .unwrap();
    assert_eq!((first.examined, first.matched), (2, 0));
    let mut cursor = first.into_continuation();
    assert_eq!(*cursor.as_ref().unwrap().upper(), 5);
    assert!(parent.usage().used > 0);
    let mut visited = Vec::new();
    for appended in 6..=7 {
        map.insert(appended, appended);
        let result = page(
            &map,
            &identity,
            cursor.as_ref(),
            &memory,
            &mut budget,
            |key, _| {
                visited.push(*key);
                Ok(true)
            },
        )
        .unwrap();
        cursor = result.into_continuation();
    }
    assert!(cursor.is_none());
    assert_eq!(visited, [3, 4, 5]);
    assert_eq!(budget.remaining_candidates(), 95);
    assert_eq!(budget.remaining_io_bytes(), 37);
    assert_eq!(parent.usage().used, 0);
    assert!(parent.usage().peak <= 2 * (size_of::<CatalogScanCursor<u64, u64>>() + 128));
    let next = page(&map, &identity, None, &memory, &mut budget, |_, _| Ok(true)).unwrap();
    assert_eq!(*next.continuation().unwrap().upper(), 7);
}

#[test]
fn rejects_foreign_context_zero_budget_and_expiration_before_visitor() {
    let map: BTreeMap<_, _> = (1..=3).map(|key| (key, key)).collect();
    let identity = Arc::new(());
    let memory = SharedMemoryBudget::new(4096);
    let mut budget = work(10);
    let cursor = page(&map, &identity, None, &memory, &mut budget, |_, _| Ok(true))
        .unwrap()
        .into_continuation()
        .unwrap();
    let prior = budget.remaining_candidates();
    let foreign = Arc::new(());
    assert_eq!(
        page(
            &map,
            &foreign,
            Some(&cursor),
            &memory,
            &mut budget,
            |_, _| panic!("foreign visitor")
        )
        .unwrap_err()
        .code,
        "CATALOG_SCAN_CURSOR"
    );
    let request = CatalogScanRequest {
        identity: &identity,
        after: Some(&cursor),
        context: &8,
        maximum_examined: 2,
        maximum_key_heap_bytes: 0,
        context_heap_bytes: 0,
    };
    assert_eq!(
        visit_window(
            request,
            map.iter(),
            &memory,
            &mut budget,
            |_| 0,
            |_, _| panic!("context visitor")
        )
        .unwrap_err()
        .code,
        "CATALOG_SCAN_CURSOR"
    );
    assert_eq!(budget.remaining_candidates(), prior);
    assert_eq!(
        page(&map, &identity, None, &memory, &mut work(0), |_, _| panic!(
            "zero visitor"
        ))
        .unwrap_err()
        .code,
        "BUDGET_EXCEEDED"
    );
    let mut expired = ResourceBudget::new(10, 37, Deadline::after(std::time::Duration::ZERO));
    assert_eq!(
        page(&map, &identity, None, &memory, &mut expired, |_, _| panic!(
            "expired visitor"
        ))
        .unwrap_err()
        .code,
        "DEADLINE_EXCEEDED"
    );
    drop(cursor);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn original_parent_admission_failure_and_visitor_error_unwind_release() {
    let map: BTreeMap<_, _> = (1..=3).map(|key| (key, key)).collect();
    let identity = Arc::new(());
    let parent = SharedMemoryBudget::new(2048);
    let memory = parent.child(4096);
    let held = parent.reserve(2047).unwrap();
    assert_eq!(
        page(
            &map,
            &identity,
            None,
            &memory,
            &mut work(10),
            |_, _| panic!("unpaid visitor")
        )
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(memory.usage().used, 0);
    drop(held);
    let mut budget = work(10);
    assert_eq!(
        page(&map, &identity, None, &memory, &mut budget, |_, _| Err(
            StableError::new("VISITOR", "original")
        ))
        .unwrap_err()
        .code,
        "VISITOR"
    );
    assert_eq!(budget.remaining_candidates(), 9);
    assert_eq!(parent.usage().used, 0);
    assert!(
        catch_unwind(AssertUnwindSafe(|| page(
            &map,
            &identity,
            None,
            &memory,
            &mut work(10),
            |_, _| panic!("visitor unwind")
        )))
        .is_err()
    );
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn cursor_key_clones_remain_charged_after_catalog_identity_owner_drops() {
    let map = BTreeMap::from([("a".repeat(100), 1), ("b".repeat(100), 2)]);
    let identity = Arc::new(());
    let memory = SharedMemoryBudget::new(4096);
    let result = visit_window(
        CatalogScanRequest {
            identity: &identity,
            after: None,
            context: &"scope".to_owned(),
            maximum_examined: 1,
            maximum_key_heap_bytes: 100,
            context_heap_bytes: 5,
        },
        map.iter(),
        &memory,
        &mut work(2),
        String::len,
        |_, _| Ok(true),
    )
    .unwrap();
    let cursor = result.into_continuation().unwrap();
    drop(map);
    drop(identity);
    assert_eq!(cursor.after().len(), 100);
    assert_eq!(
        memory.usage().used,
        200 + 5 + size_of::<CatalogScanCursor<String, String>>() + 128
    );
    drop(cursor);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn exact_work_ceiling_has_no_lookahead_and_bad_range_is_rejected() {
    let map: BTreeMap<_, _> = (1..=3).map(|key| (key, key)).collect();
    let identity = Arc::new(());
    let memory = SharedMemoryBudget::new(4096);
    let mut budget = work(2);
    let result = page(&map, &identity, None, &memory, &mut budget, |_, _| Ok(true)).unwrap();
    assert_eq!((result.examined, result.matched), (2, 2));
    assert_eq!(budget.remaining_candidates(), 0);
    let cursor = result.into_continuation().unwrap();
    assert_eq!(
        page(
            &map,
            &identity,
            Some(&cursor),
            &memory,
            &mut work(1),
            |_, _| Ok(true)
        )
        .unwrap()
        .examined,
        1
    );
    let request = CatalogScanRequest {
        identity: &identity,
        after: Some(&cursor),
        context: &7,
        maximum_examined: 2,
        maximum_key_heap_bytes: 0,
        context_heap_bytes: 0,
    };
    assert_eq!(
        visit_window(
            request,
            map.iter(),
            &memory,
            &mut work(2),
            |_| 0,
            |_, _| panic!("outside range")
        )
        .unwrap_err()
        .code,
        "CATALOG_SCAN_RANGE"
    );
}

#[test]
fn malformed_shapes_oversized_heap_and_empty_catalog_do_not_invent_progress() {
    let identity = Arc::new(());
    let memory = SharedMemoryBudget::new(4096);
    let map: BTreeMap<u64, u64> = BTreeMap::new();
    let result = page(&map, &identity, None, &memory, &mut work(1), |_, _| {
        panic!("empty visitor")
    })
    .unwrap();
    assert_eq!((result.examined, result.matched), (0, 0));
    assert!(result.continuation().is_none());
    assert_eq!(memory.usage().peak, 0);
    for maximum in [0, 257] {
        let request = CatalogScanRequest {
            identity: &identity,
            after: None,
            context: &7_u64,
            maximum_examined: maximum,
            maximum_key_heap_bytes: 0,
            context_heap_bytes: 0,
        };
        assert_eq!(
            visit_window(
                request,
                map.iter(),
                &memory,
                &mut work(1),
                |_| 0,
                |_, _| panic!("invalid shape")
            )
            .unwrap_err()
            .code,
            "CATALOG_SCAN_LIMIT"
        );
    }
    let keys = BTreeMap::from([("too long".to_owned(), 1)]);
    let request = CatalogScanRequest {
        identity: &identity,
        after: None,
        context: &7_u64,
        maximum_examined: 1,
        maximum_key_heap_bytes: 1,
        context_heap_bytes: 0,
    };
    assert_eq!(
        visit_window(
            request,
            keys.iter(),
            &memory,
            &mut work(1),
            String::len,
            |_, _| panic!("oversized key")
        )
        .unwrap_err()
        .code,
        "CATALOG_SCAN_KEY"
    );
    assert_eq!(memory.usage().used, 0);
}
