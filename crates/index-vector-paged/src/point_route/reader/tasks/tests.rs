use super::*;
use cognivium_types::{ResourceId, TenantId};

fn key(id: usize) -> PointRouteKey {
    PointRouteKey::new(
        TenantId::parse("tenant").unwrap(),
        ResourceId::parse(format!("resource-{id:04}")).unwrap(),
    )
}

fn fixture() -> (PointRouteNode, NodeLocator) {
    let children = [(0, 49, 256), (60, 99, 512)]
        .into_iter()
        .map(|(first, last, offset)| {
            PointRouteNodeEntry::Internal(PointRouteChild {
                first_key: key(first),
                last_key: key(last),
                child_offset: offset,
                child_bytes: 256,
                child_level: 0,
                entry_count: (last - first + 1) as u32,
                child_crc32: offset as u32,
            })
        })
        .collect();
    (
        PointRouteNode {
            kind: PointRouteNodeKind::Internal,
            level: 1,
            first_key: key(0),
            last_key: key(99),
            next_leaf_offset: 0,
            entries: children,
        },
        NodeLocator {
            offset: 768,
            bytes: 256,
            level: 1,
            crc32: 7,
        },
    )
}

#[test]
fn adjacent_candidates_emit_one_borrowed_child_run() {
    let (node, parent) = fixture();
    let keys = (0..100).map(key).collect::<Vec<_>>();
    let mut ranges = Vec::new();
    visit_child_runs(&node, parent, &keys, 0..keys.len(), |run| {
        let expected = if run.locator.offset == 256 { 0 } else { 1 };
        let PointRouteNodeEntry::Internal(child) = &node.entries[expected] else {
            panic!("fixture child");
        };
        assert!(std::ptr::eq(child, run.child));
        ranges.push(run.candidate_range);
        Ok(())
    })
    .unwrap();
    assert_eq!(ranges, vec![0..50, 60..100]);
}

#[test]
fn invalid_next_locator_is_rejected_before_flushing_the_previous_run() {
    let (mut node, parent) = fixture();
    let PointRouteNodeEntry::Internal(child) = &mut node.entries[1] else {
        panic!("fixture child");
    };
    child.child_offset = parent.offset;
    let keys = vec![key(0), key(60)];
    let mut emitted = 0;
    let error = visit_child_runs(&node, parent, &keys, 0..2, |_| {
        emitted += 1;
        Ok(())
    })
    .unwrap_err();
    assert_eq!(
        error.message,
        "point-route child is not before its declared parent"
    );
    assert_eq!(emitted, 0);
}

#[test]
fn enqueue_preserves_missing_ranges_and_complete_owned_fences() {
    let (node, parent) = fixture();
    let keys = (0..100).map(key).collect::<Vec<_>>();
    let mut pending = BTreeMap::new();
    enqueue_children(
        &node,
        parent,
        &keys,
        0..100,
        &mut pending,
        &BTreeSet::new(),
        2,
    )
    .unwrap();
    assert_eq!(pending.len(), 2);
    for (ordinal, task) in pending.values().enumerate() {
        let PointRouteNodeEntry::Internal(child) = &node.entries[ordinal] else {
            panic!("fixture child");
        };
        let fence = task.fence.as_ref().unwrap();
        assert_eq!(fence.first_key, child.first_key);
        assert_eq!(fence.last_key, child.last_key);
        assert_eq!(fence.entry_count, child.entry_count);
        assert!(!std::ptr::eq(&fence.first_key, &child.first_key));
    }
    assert_eq!(pending[&256].candidate_range, 0..50);
    assert_eq!(pending[&512].candidate_range, 60..100);
}

#[test]
fn enqueue_rejects_aliases_and_declared_frontier_exhaustion() {
    let (node, parent) = fixture();
    let keys = vec![key(0), key(60)];
    let mut pending = BTreeMap::new();
    let error = enqueue_children(
        &node,
        parent,
        &keys,
        0..2,
        &mut pending,
        &BTreeSet::new(),
        1,
    )
    .unwrap_err();
    assert_eq!(
        error.message,
        "point-route frontier exceeds its declared leaf count"
    );
    assert_eq!(pending.len(), 1);
    assert!(!pending.contains_key(&512));
    let visited = BTreeSet::from([256]);
    pending.clear();
    assert_eq!(
        enqueue_children(&node, parent, &keys, 0..2, &mut pending, &visited, 0)
            .unwrap_err()
            .message,
        "point-route child is referenced more than once"
    );
    assert!(pending.is_empty());
    enqueue_children(
        &node,
        parent,
        &keys,
        0..1,
        &mut pending,
        &BTreeSet::new(),
        2,
    )
    .unwrap();
    assert_eq!(
        enqueue_children(
            &node,
            parent,
            &keys,
            0..1,
            &mut pending,
            &BTreeSet::new(),
            2
        )
        .unwrap_err()
        .message,
        "point-route child is referenced more than once"
    );
    assert_eq!(pending.len(), 1);
}
