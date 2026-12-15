use super::*;

#[test]
fn streamed_tree_matches_independent_inventory_and_releases_parent_ownership() {
    let mut store = Store::default();
    let mut root = empty_root();
    let mut expected = BTreeMap::new();
    for i in 0..64_u64 {
        let key = key(i);
        let value = i.to_le_bytes().to_vec();
        root = put(&mut store, root, key, &value);
        expected.insert(key, value);
    }
    let parent = memory();
    let mut actual = BTreeMap::new();
    assert_eq!(
        visit_tree(root, &store, &parent, &mut work(), &mut |key, value| {
            assert!(actual.insert(*key, value.to_vec()).is_none());
            Ok(())
        })
        .unwrap(),
        64
    );
    assert_eq!(actual, expected);
    assert_eq!(parent.usage().used, 0);
    assert!(parent.usage().peak >= OWNED_SHAPE_BYTES);
    assert_eq!(
        visit_tree(
            empty_root(),
            &store,
            &parent,
            &mut work(),
            &mut |_, _| panic!("empty tree callback")
        )
        .unwrap(),
        0
    );
}

#[test]
fn traversal_budget_and_source_failures_cannot_forge_completion() {
    let mut store = Store::default();
    let root = put(&mut store, empty_root(), key(1), b"v");
    store.calls.store(0, Ordering::Relaxed);
    assert_eq!(
        visit_tree(
            root,
            &store,
            &SharedMemoryBudget::new(OWNED_SHAPE_BYTES - 1),
            &mut work(),
            &mut |_, _| Ok(())
        ),
        Err(MapError::MemoryBudgetExceeded)
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    for (candidates, bytes, deadline, error) in [
        (
            0,
            1000,
            Deadline::after(Duration::from_secs(30)),
            MapError::WorkBudgetExceeded,
        ),
        (
            1,
            42,
            Deadline::after(Duration::from_secs(30)),
            MapError::WorkBudgetExceeded,
        ),
        (
            1,
            1000,
            Deadline::after(Duration::ZERO),
            MapError::DeadlineExceeded,
        ),
    ] {
        assert_eq!(
            visit_tree(
                root,
                &store,
                &memory(),
                &mut ResourceBudget::new(candidates, bytes, deadline),
                &mut |_, _| Ok(())
            ),
            Err(error)
        );
        assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    }
    store.nodes.clear();
    assert_eq!(
        visit_tree(root, &store, &memory(), &mut work(), &mut |_, _| Ok(())),
        Err(MapError::SourceUnavailable)
    );
}

#[test]
fn complete_hashes_with_wrong_routes_or_decreasing_bits_are_rejected() {
    let mut store = Store::default();
    let mut a = [0; 32];
    a[0] = 0x80;
    let b = [0; 32];
    let left = format::leaf(&a, b"a");
    let right = format::leaf(&b, b"b");
    let lh = format::hash(&left);
    let rh = format::hash(&right);
    store.nodes.insert(lh, left);
    store.nodes.insert(rh, right);
    let branch = format::branch(format::Branch {
        bit: 0,
        left: lh,
        right: rh,
    });
    let root = format::hash(&branch);
    store.nodes.insert(root, branch);
    assert_eq!(
        visit_tree(root, &store, &memory(), &mut work(), &mut |_, _| Ok(())),
        Err(MapError::InvalidProof)
    );
    let branch = format::branch(format::Branch {
        bit: 0,
        left: rh,
        right: lh,
    });
    let child = format::hash(&branch);
    store.nodes.insert(child, branch);
    let upper = format::branch(format::Branch {
        bit: 0,
        left: child,
        right: lh,
    });
    let root = format::hash(&upper);
    store.nodes.insert(root, upper);
    assert_eq!(
        visit_tree(root, &store, &memory(), &mut work(), &mut |_, _| Ok(())),
        Err(MapError::InvalidProof)
    );
}

#[test]
fn provider_ignoring_callback_errors_or_skipping_callback_is_not_success() {
    struct Source {
        raw: Vec<u8>,
        count: u8,
    }
    impl NodeSource for Source {
        fn visit_node(
            &self,
            _: &NodeDigest,
            _: usize,
            _: Deadline,
            visitor: &mut NodeVisitor<'_>,
        ) -> Result<(), MapError> {
            for _ in 0..self.count {
                let _ = visitor(&self.raw);
            }
            Ok(())
        }
    }
    let raw = format::leaf(&[0; 32], b"v");
    let root = format::hash(&raw);
    for count in [0, 2] {
        assert!(
            visit_tree(
                root,
                &Source {
                    raw: raw.clone(),
                    count
                },
                &memory(),
                &mut work(),
                &mut |_, _| Ok(())
            )
            .is_err()
        );
    }
    let mut corrupt = raw;
    corrupt[0] ^= 1;
    assert_eq!(
        visit_tree(
            root,
            &Source {
                raw: corrupt,
                count: 1
            },
            &memory(),
            &mut work(),
            &mut |_, _| Ok(())
        ),
        Err(MapError::InvalidNode)
    );
}
