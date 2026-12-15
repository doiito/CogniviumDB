use super::*;
mod batch;
mod traversal;
use cognivium_common::ResourceBudget;
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

#[derive(Default)]
struct Store {
    nodes: BTreeMap<NodeDigest, Vec<u8>>,
    calls: AtomicUsize,
}

impl NodeSource for Store {
    fn visit_node(
        &self,
        hash: &NodeDigest,
        maximum: usize,
        deadline: Deadline,
        visitor: &mut NodeVisitor<'_>,
    ) -> Result<(), MapError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        deadline.check().map_err(budget_error)?;
        let node = self.nodes.get(hash).ok_or(MapError::SourceUnavailable)?;
        if node.len() > maximum {
            return Err(MapError::BoundaryExceeded);
        }
        visitor(node)
    }

    fn visit_nodes(
        &self,
        digests: &[NodeDigest],
        maximum_node_bytes: usize,
        maximum_total_bytes: usize,
        deadline: Deadline,
        visitor: &mut BatchNodeVisitor<'_>,
    ) -> Result<(), MapError> {
        deadline.check().map_err(budget_error)?;
        let mut total = 0_usize;
        for digest in digests {
            let node = self.nodes.get(digest).ok_or(MapError::SourceUnavailable)?;
            if node.len() > maximum_node_bytes {
                return Err(MapError::BoundaryExceeded);
            }
            total = total
                .checked_add(node.len())
                .ok_or(MapError::BoundaryExceeded)?;
        }
        if total > maximum_total_bytes {
            return Err(MapError::BoundaryExceeded);
        }
        self.calls.fetch_add(digests.len(), Ordering::Relaxed);
        for (index, digest) in digests.iter().enumerate() {
            visitor(index, &self.nodes[digest])?;
        }
        Ok(())
    }
}

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(8 * 1024 * 1024)
}
fn work() -> ResourceBudget {
    ResourceBudget::new(4096, 1024 * 1024, Deadline::after(Duration::from_secs(30)))
}
fn key(number: u64) -> MapKey {
    *blake3::hash(&number.to_le_bytes()).as_bytes()
}
fn put(store: &mut Store, root: NodeDigest, key: MapKey, value: &[u8]) -> NodeDigest {
    let memory = memory();
    let mut work = work();
    let proof = AuthenticatedProof::load(root, key, store, &memory, &mut work).unwrap();
    let update = proof.prepare_update(value, &memory, &mut work).unwrap();
    assert_eq!(update.previous_root(), root);
    assert_eq!(update.key(), key);
    for node in update.nodes() {
        store.nodes.insert(node.digest(), node.bytes().to_vec());
    }
    update.root()
}
fn read(store: &Store, root: NodeDigest, key: MapKey) -> AuthenticatedProof {
    AuthenticatedProof::load(root, key, store, &memory(), &mut work()).unwrap()
}

#[test]
fn empty_membership_absence_replace_and_old_roots_are_exact() {
    let mut store = Store::default();
    let root = empty_root();
    let absent = read(&store, root, key(1));
    assert!(absent.value().is_none());
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    let root1 = put(&mut store, root, key(1), b"first");
    let root2 = put(&mut store, root1, key(2), b"second");
    let root3 = put(&mut store, root2, key(1), b"revoked");
    assert_eq!(
        read(&store, root3, key(1)).value(),
        Some(b"revoked".as_slice())
    );
    assert_eq!(
        read(&store, root3, key(2)).value(),
        Some(b"second".as_slice())
    );
    assert!(read(&store, root3, key(3)).value().is_none());
    assert_eq!(
        read(&store, root1, key(1)).value(),
        Some(b"first".as_slice())
    );
    assert!(read(&store, root1, key(2)).value().is_none());
    assert_eq!(
        read(&store, root2, key(1)).value(),
        Some(b"first".as_slice())
    );
    let proof = read(&store, root3, key(1));
    let update = proof
        .prepare_update(b"revoked", &memory(), &mut work())
        .unwrap();
    assert_eq!(update.root(), root3);
    assert!(update.nodes().is_empty());
    let root4 = put(&mut store, root3, key(4), b"");
    assert_eq!(read(&store, root4, key(4)).value(), Some(b"".as_slice()));
}

#[test]
fn canonical_root_is_independent_of_insert_order_and_matches_reference_values() {
    let mut expected = None;
    for order in 0..4 {
        let mut store = Store::default();
        let mut root = empty_root();
        for step in 0..128_u64 {
            let index = match order {
                0 => step,
                1 => 127 - step,
                2 => (step + 31) % 128,
                _ => (step * 73) % 128,
            };
            root = put(&mut store, root, key(index), &index.to_le_bytes());
        }
        if let Some(expected) = expected {
            assert_eq!(root, expected);
        } else {
            expected = Some(root);
        }
        for index in 0..128_u64 {
            assert_eq!(
                read(&store, root, key(index)).value(),
                Some(index.to_le_bytes().as_slice())
            );
        }
        assert!(read(&store, root, key(128)).value().is_none());
    }
}

#[test]
fn incremental_roots_match_an_independent_recursive_canonical_oracle() {
    fn digest(raw: &[u8]) -> NodeDigest {
        let mut bytes = b"cognivium.authenticated-map.node.v1\0".to_vec();
        bytes.extend_from_slice(raw);
        *blake3::hash(&bytes).as_bytes()
    }
    fn oracle(entries: &[(&MapKey, &Vec<u8>)]) -> NodeDigest {
        if entries.len() == 1 {
            let mut raw = b"CGAMAP01\x00".to_vec();
            raw.extend_from_slice(entries[0].0);
            raw.extend_from_slice(&(entries[0].1.len() as u16).to_le_bytes());
            raw.extend_from_slice(entries[0].1);
            return digest(&raw);
        }
        let mut bit = 0_usize;
        let mask = |bit: usize| 0x80_u8 >> (bit % 8);
        while entries[0].0[bit / 8] & mask(bit) == entries.last().unwrap().0[bit / 8] & mask(bit) {
            bit += 1;
        }
        let split = entries
            .iter()
            .position(|e| e.0[bit / 8] & mask(bit) != 0)
            .unwrap();
        let mut raw = b"CGAMAP01\x01".to_vec();
        raw.extend_from_slice(&(bit as u16).to_le_bytes());
        raw.extend_from_slice(&oracle(&entries[..split]));
        raw.extend_from_slice(&oracle(&entries[split..]));
        digest(&raw)
    }
    let mut store = Store::default();
    let mut expected = BTreeMap::new();
    let mut root = empty_root();
    for step in 0..96_u64 {
        let index = (step * 37) % 64;
        let value = step.to_le_bytes().to_vec();
        expected.insert(key(index), value.clone());
        root = put(&mut store, root, key(index), &value);
        assert_eq!(
            root,
            oracle(&expected.iter().collect::<Vec<_>>()),
            "step={step}"
        );
    }
    for (key, value) in expected {
        assert_eq!(read(&store, root, key).value(), Some(value.as_slice()));
    }
}

#[test]
fn membership_and_absence_proofs_reject_wrong_root_wrong_path_truncation_and_extras() {
    let mut store = Store::default();
    let a = [0; 32];
    let mut b = a;
    b[0] = 128;
    let root = put(&mut store, empty_root(), a, b"a");
    let root = put(&mut store, root, b, b"b");
    let proof = read(&store, root, a);
    assert!(
        AuthenticatedProof::from_nodes(root, b, proof.nodes(), &memory(), &mut work()).is_err()
    );
    assert!(
        AuthenticatedProof::from_nodes([9; 32], a, proof.nodes(), &memory(), &mut work()).is_err()
    );
    assert!(
        AuthenticatedProof::from_nodes(root, a, &proof.nodes()[..1], &memory(), &mut work())
            .is_err()
    );
    let mut extra = proof.nodes().to_vec();
    extra.push(extra.last().unwrap().clone());
    assert!(AuthenticatedProof::from_nodes(root, a, &extra, &memory(), &mut work()).is_err());
    let mut changed = proof.nodes().to_vec();
    changed.last_mut().unwrap()[9] ^= 1;
    assert!(AuthenticatedProof::from_nodes(root, a, &changed, &memory(), &mut work()).is_err());
    assert!(
        AuthenticatedProof::from_nodes(empty_root(), a, proof.nodes(), &memory(), &mut work())
            .is_err()
    );
    let imported =
        AuthenticatedProof::from_nodes(root, a, proof.nodes(), &memory(), &mut work()).unwrap();
    assert_eq!(imported.value(), Some(b"a".as_slice()));
}

#[test]
fn authenticated_malformed_encodings_and_false_leaf_routes_are_rejected() {
    let leaf = format::leaf(&[0; 32], b"value");
    for case in 0..5 {
        let mut raw = leaf.clone();
        match case {
            0 => raw[0] ^= 1,
            1 => raw[8] = 9,
            2 => raw.push(0),
            3 => raw[41] ^= 1,
            _ => raw.truncate(42),
        }
        assert!(encoded_node_digest(&raw).is_err());
        assert!(
            AuthenticatedProof::from_nodes(
                format::hash(&raw),
                [0; 32],
                &[raw],
                &memory(),
                &mut work()
            )
            .is_err()
        );
    }
    let left = format::hash(&leaf);
    let other = format::hash(&format::leaf(&[255; 32], b"other"));
    for branch in [
        format::Branch {
            bit: 256,
            left,
            right: other,
        },
        format::Branch {
            bit: 0,
            left,
            right: left,
        },
        format::Branch {
            bit: 0,
            left,
            right: empty_root(),
        },
        format::Branch {
            bit: 0,
            left,
            right: [0; 32],
        },
    ] {
        assert!(encoded_node_digest(&format::branch(branch)).is_err());
    }
    // Self-consistent hashes alone cannot make a leaf on the wrong branch
    // into an authenticated absence proof.
    let bad = format::branch(format::Branch {
        bit: 0,
        left: other,
        right: left,
    });
    assert!(
        AuthenticatedProof::from_nodes(
            format::hash(&bad),
            [0; 32],
            &[bad, format::leaf(&[255; 32], b"other")],
            &memory(),
            &mut work()
        )
        .is_err()
    );
    let child = format::branch(format::Branch {
        bit: 1,
        left,
        right: other,
    });
    let parent = format::branch(format::Branch {
        bit: 5,
        left: format::hash(&child),
        right: other,
    });
    assert!(
        AuthenticatedProof::from_nodes(
            format::hash(&parent),
            [0; 32],
            &[parent, child, leaf],
            &memory(),
            &mut work()
        )
        .is_err()
    );
}

#[test]
fn exact_value_and_full_256_bit_path_fit_fixed_proof_and_update_caps() {
    let mut store = Store::default();
    let zero = [0; 32];
    let value = vec![7; MAXIMUM_VALUE_BYTES];
    let mut root = put(&mut store, empty_root(), zero, &value);
    for bit in 0..256 {
        let mut key = zero;
        key[bit / 8] = 0x80 >> (bit % 8);
        root = put(&mut store, root, key, b"sibling");
    }
    let proof = read(&store, root, zero);
    assert_eq!(proof.nodes().len(), MAXIMUM_PROOF_NODES);
    assert_eq!(
        proof.nodes().iter().map(Vec::len).sum::<usize>(),
        MAXIMUM_PROOF_BYTES
    );
    assert_eq!(proof.value(), Some(value.as_slice()));
    let update = proof
        .prepare_update(&vec![8; MAXIMUM_VALUE_BYTES], &memory(), &mut work())
        .unwrap();
    assert_eq!(update.nodes().len(), MAXIMUM_PROOF_NODES);
    assert_eq!(
        update
            .nodes()
            .iter()
            .map(|n| n.bytes().len())
            .sum::<usize>(),
        MAXIMUM_PROOF_BYTES
    );
    assert_eq!(
        proof
            .prepare_update(&vec![8; MAXIMUM_VALUE_BYTES + 1], &memory(), &mut work())
            .unwrap_err(),
        MapError::BoundaryExceeded
    );
    let mut excess = proof.nodes().to_vec();
    excess.push(Vec::new());
    assert_eq!(
        AuthenticatedProof::from_nodes(root, zero, &excess, &memory(), &mut work()).unwrap_err(),
        MapError::BoundaryExceeded
    );
    let mut oversized = proof.nodes().to_vec();
    oversized[0] = vec![0; MAXIMUM_NODE_BYTES + 1];
    assert_eq!(
        AuthenticatedProof::from_nodes(root, zero, &oversized, &memory(), &mut work()).unwrap_err(),
        MapError::BoundaryExceeded
    );
}

#[test]
fn shared_parent_ownership_precedes_reads_and_returns_on_failure_and_drop() {
    let parent = SharedMemoryBudget::new(2 * OWNED_SHAPE_BYTES);
    let memory = parent.child(2 * OWNED_SHAPE_BYTES);
    let mut store = Store::default();
    let root = put(&mut store, empty_root(), key(1), b"one");
    let proof = AuthenticatedProof::load(root, key(1), &store, &memory, &mut work()).unwrap();
    assert_eq!(parent.usage().used, OWNED_SHAPE_BYTES);
    let update = proof.prepare_update(b"two", &memory, &mut work()).unwrap();
    assert_eq!(parent.usage().used, 2 * OWNED_SHAPE_BYTES);
    let calls = store.calls.load(Ordering::Relaxed);
    assert_eq!(
        AuthenticatedProof::load(root, key(1), &store, &memory, &mut work()).unwrap_err(),
        MapError::MemoryBudgetExceeded
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), calls);
    drop(update);
    assert_eq!(parent.usage().used, OWNED_SHAPE_BYTES);
    assert!(
        AuthenticatedProof::from_nodes(root, key(1), &[vec![0]], &memory, &mut work()).is_err()
    );
    assert_eq!(parent.usage().used, OWNED_SHAPE_BYTES);
    drop(proof);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn shared_work_and_read_budgets_refuse_before_work_without_extending_deadline() {
    let mut store = Store::default();
    let root = put(&mut store, empty_root(), key(1), b"one");
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut no_work = ResourceBudget::new(0, 1000, deadline);
    assert_eq!(
        AuthenticatedProof::load(root, key(1), &store, &memory(), &mut no_work).unwrap_err(),
        MapError::WorkBudgetExceeded
    );
    let calls = store.calls.load(Ordering::Relaxed);
    let mut no_io = ResourceBudget::new(10, 42, deadline);
    assert_eq!(
        AuthenticatedProof::load(root, key(1), &store, &memory(), &mut no_io).unwrap_err(),
        MapError::WorkBudgetExceeded
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), calls);
    let mut exact = ResourceBudget::new(1, 46, deadline);
    let proof = AuthenticatedProof::load(root, key(1), &store, &memory(), &mut exact).unwrap();
    assert_eq!(exact.remaining_io_bytes(), 0);
    assert_eq!(exact.remaining_candidates(), 0);
    assert_eq!(
        proof
            .prepare_update(b"two", &memory(), &mut exact)
            .unwrap_err(),
        MapError::WorkBudgetExceeded
    );
    let mut expired = ResourceBudget::new(10, 1000, Deadline::after(Duration::ZERO));
    assert_eq!(
        AuthenticatedProof::load(root, key(1), &store, &memory(), &mut expired).unwrap_err(),
        MapError::DeadlineExceeded
    );
    assert_eq!(
        proof
            .prepare_update(b"two", &memory(), &mut expired)
            .unwrap_err(),
        MapError::DeadlineExceeded
    );
}

#[test]
fn missing_unsupported_and_misbehaving_visitors_fail_closed() {
    struct Unsupported;
    impl NodeSource for Unsupported {}
    assert_eq!(
        AuthenticatedProof::load([1; 32], key(1), &Unsupported, &memory(), &mut work())
            .unwrap_err(),
        MapError::Unsupported
    );
    assert_eq!(
        AuthenticatedProof::load([1; 32], key(1), &Store::default(), &memory(), &mut work())
            .unwrap_err(),
        MapError::SourceUnavailable
    );
    struct Bad {
        raw: Vec<u8>,
        mode: u8,
    }
    impl NodeSource for Bad {
        fn visit_node(
            &self,
            _: &NodeDigest,
            _: usize,
            _: Deadline,
            v: &mut NodeVisitor<'_>,
        ) -> Result<(), MapError> {
            match self.mode {
                0 => {}
                1 => {
                    let _ = v(&self.raw);
                    let _ = v(&self.raw);
                }
                2 => {
                    let _ = v(b"bad");
                }
                _ => {
                    v(&self.raw)?;
                    return Err(MapError::SourceUnavailable);
                }
            }
            Ok(())
        }
    }
    let raw = format::leaf(&key(1), b"value");
    let root = format::hash(&raw);
    for mode in 0..4 {
        assert!(
            AuthenticatedProof::load(
                root,
                key(1),
                &Bad {
                    raw: raw.clone(),
                    mode
                },
                &memory(),
                &mut work()
            )
            .is_err()
        );
    }
}

#[test]
fn canonical_binary_golden_and_redacted_debug_are_stable() {
    let mut expected = b"CGAMAP01\x00".to_vec();
    expected.extend_from_slice(&[0xa5; 32]);
    expected.extend_from_slice(&[3, 0, 0, 127, 255]);
    assert_eq!(format::leaf(&[0xa5; 32], &[0, 127, 255]), expected);
    let mut golden = b"cognivium.authenticated-map.node.v1\0".to_vec();
    golden.extend_from_slice(&expected);
    assert_eq!(
        encoded_node_digest(&expected).unwrap(),
        *blake3::hash(&golden).as_bytes()
    );
    let branch = format::Branch {
        bit: 129,
        left: [1; 32],
        right: [2; 32],
    };
    let encoded = format::branch(branch);
    assert_eq!(&encoded[..11], b"CGAMAP01\x01\x81\x00");
    assert_eq!(encoded.len(), 75);
    let mut store = Store::default();
    let root = put(&mut store, empty_root(), key(1), b"private-owner-value");
    let proof = read(&store, root, key(1));
    let update = proof
        .prepare_update(b"private-next-value", &memory(), &mut work())
        .unwrap();
    for debug in [
        format!("{proof:?}"),
        format!("{update:?}"),
        format!("{:?}", update.nodes()),
    ] {
        assert!(!debug.contains("private"));
        assert!(!debug.contains(&format!("{:?}", key(1))));
    }
}
