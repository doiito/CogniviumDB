use std::{
    io::{self, Cursor, Read, Seek, SeekFrom, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use cognivium_common::Deadline;

use super::*;

fn configuration() -> TreeConfiguration {
    TreeConfiguration::new(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
    )
    .unwrap()
}

fn payload(length: usize) -> Vec<u8> {
    (0..length)
        .map(|ordinal| {
            let value = ordinal as u64;
            value
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .rotate_left((ordinal % 63) as u32) as u8
        })
        .collect()
}

fn build(bytes: &[u8]) -> (TreeBuildPlan, TreeBuildReceipt, Vec<u8>) {
    let registry = IntegrityTreeRegistry::with_builtins();
    let plan = TreeBuildPlan::new(
        bytes.len() as u64,
        configuration(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let mut input = Cursor::new(bytes);
    let mut sidecar = Vec::new();
    let receipt = build_tree(&mut input, &mut sidecar, &plan, &registry).unwrap();
    assert_eq!(sidecar.len() as u64, plan.sidecar_bytes);
    (plan, receipt, sidecar)
}

fn open(receipt: &TreeBuildReceipt, sidecar: &[u8]) -> TreeIndex {
    TreeIndex::open(
        &mut Cursor::new(sidecar),
        receipt.envelope.clone(),
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
    )
    .unwrap()
}

fn open_paged(receipt: &TreeBuildReceipt, sidecar: &[u8]) -> TreeIndex {
    TreeIndex::open_paged(
        Cursor::new(sidecar.to_vec()),
        receipt.envelope.clone(),
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
        TreePageCacheConfig {
            page_bytes: 4 * 1024,
            slots: 2,
        },
    )
    .unwrap()
}

#[test]
fn plan_covers_empty_boundaries_odd_levels_and_exact_limits() {
    let registry = IntegrityTreeRegistry::with_builtins();
    let leaf = u64::from(MINIMUM_LEAF_BYTES);
    let cases = [
        (0, vec![1]),
        (1, vec![1]),
        (leaf, vec![1]),
        (leaf + 1, vec![2, 1]),
        (leaf * 5, vec![5, 3, 2, 1]),
    ];
    for (bytes, expected_levels) in cases {
        let plan =
            TreeBuildPlan::new(bytes, configuration(), &registry, TreeLimits::default()).unwrap();
        assert_eq!(plan.level_counts, expected_levels);
        assert_eq!(plan.node_count, plan.level_counts.iter().sum::<u64>());
        assert_eq!(plan.header_bytes % 64, 0);
        assert_eq!(plan.sidecar_bytes, plan.header_bytes + plan.node_count * 32);

        let one_short = TreeLimits {
            maximum_resident_bytes: plan.resident_bytes - 1,
            ..TreeLimits::default()
        };
        assert!(
            TreeBuildPlan::new(bytes, configuration(), &registry, one_short).is_err(),
            "bytes={bytes}"
        );
        let exact = TreeLimits {
            maximum_resident_bytes: plan.resident_bytes,
            maximum_sidecar_bytes: plan.sidecar_bytes,
            ..TreeLimits::default()
        };
        TreeBuildPlan::new(bytes, configuration(), &registry, exact).unwrap();
    }
    assert!(
        TreeConfiguration::new(
            AlgorithmKey::blake3_binary_v1(),
            MINIMUM_LEAF_BYTES + 1,
            Vec::new()
        )
        .is_err()
    );
}

#[test]
fn build_open_range_full_and_difference_proofs_are_exact() {
    let leaf = MINIMUM_LEAF_BYTES as usize;
    for length in [0, 1, leaf - 1, leaf, leaf + 1, leaf * 5 + 17] {
        let bytes = payload(length);
        let (plan, receipt, sidecar) = build(&bytes);
        let index = open(&receipt, &sidecar);
        let full = index.full_scrub(&mut Cursor::new(&bytes)).unwrap();
        assert_eq!(full.payload_bytes, bytes.len() as u64);
        assert_eq!(full.leaf_count, plan.leaf_count);
        assert_eq!(full.file_digest, Digest::blake3(&bytes));
        assert_eq!(full.root_digest, receipt.envelope.descriptor.root_digest);

        let range = if bytes.is_empty() {
            0..0
        } else {
            let start = (bytes.len() / 3) as u64;
            start..((start + leaf as u64 + 19).min(bytes.len() as u64))
        };
        let proof = index
            .verify_range(&mut Cursor::new(&bytes), range.clone(), (leaf * 3) as u64)
            .unwrap();
        assert_eq!(proof.requested_offset, range.start);
        assert_eq!(proof.requested_bytes, range.end - range.start);
        assert!(proof.verified_offset <= range.start);
        assert!(proof.verified_offset + proof.verified_bytes >= range.end);
        if proof.verified_bytes > 0 {
            assert!(
                index
                    .verify_range(&mut Cursor::new(&bytes), range, proof.verified_bytes - 1)
                    .is_err()
            );
        }
    }

    let original = payload(leaf * 5);
    let mut changed = original.clone();
    changed[leaf + 7] ^= 0x80;
    changed[leaf * 2 + 9] ^= 0x40;
    changed[leaf * 4 + 11] ^= 0x20;
    let (_, first_receipt, first_sidecar) = build(&original);
    let (_, second_receipt, second_sidecar) = build(&changed);
    let first = open(&first_receipt, &first_sidecar);
    let second = open(&second_receipt, &second_sidecar);
    assert_eq!(
        first.differing_leaf_ranges(&second, 3).unwrap(),
        vec![
            LeafRange { first: 1, end: 3 },
            LeafRange { first: 4, end: 5 }
        ]
    );
    assert!(first.differing_leaf_ranges(&second, 1).is_err());
    assert!(first.differing_leaf_ranges(&first, 1).unwrap().is_empty());
}

#[test]
fn owned_sidecar_open_matches_reader_and_is_deadline_bounded() {
    let bytes = payload(MINIMUM_LEAF_BYTES as usize * 9 + 17);
    let (_, receipt, sidecar) = build(&bytes);
    let reader = open(&receipt, &sidecar);
    let owned = TreeIndex::open_owned_with_deadline(
        sidecar.clone(),
        receipt.envelope.clone(),
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
        Deadline::after(Duration::from_secs(1)),
    )
    .unwrap();
    assert_eq!(
        reader.full_scrub(&mut Cursor::new(&bytes)).unwrap(),
        owned.full_scrub(&mut Cursor::new(&bytes)).unwrap()
    );

    let expired = TreeIndex::open_owned_with_deadline(
        sidecar.clone(),
        receipt.envelope.clone(),
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
        Deadline::after(Duration::ZERO),
    )
    .unwrap_err();
    assert_eq!(expired.code, "DEADLINE_EXCEEDED");

    let mut corrupt = sidecar;
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0x80;
    assert!(
        TreeIndex::open_owned(
            corrupt,
            receipt.envelope,
            &IntegrityTreeRegistry::with_builtins(),
            TreeLimits::default(),
        )
        .is_err()
    );
}

#[test]
fn paged_reader_matches_resident_and_uses_a_strict_smaller_memory_plan() {
    let leaf = MINIMUM_LEAF_BYTES as usize;
    let bytes = payload(leaf * 193 + 17);
    let (build_plan, receipt, sidecar) = build(&bytes);
    let resident = open(&receipt, &sidecar);
    let paged = open_paged(&receipt, &sidecar);
    assert_eq!(
        resident.full_scrub(&mut Cursor::new(&bytes)).unwrap(),
        paged.full_scrub(&mut Cursor::new(&bytes)).unwrap()
    );
    let range = (leaf * 31 + 3) as u64..(leaf * 143 + 29) as u64;
    assert_eq!(
        resident
            .verify_range(&mut Cursor::new(&bytes), range.clone(), bytes.len() as u64)
            .unwrap(),
        paged
            .verify_range(&mut Cursor::new(&bytes), range, bytes.len() as u64)
            .unwrap()
    );

    let registry = IntegrityTreeRegistry::with_builtins();
    let cache = TreePageCacheConfig {
        page_bytes: 4 * 1024,
        slots: 2,
    };
    let read_plan = TreeReadPlan::paged(
        bytes.len() as u64,
        configuration(),
        &registry,
        TreeLimits::default(),
        cache,
    )
    .unwrap();
    assert!(read_plan.resident_bytes() < build_plan.resident_bytes());
    let paged_limits = TreeLimits {
        maximum_resident_bytes: read_plan.resident_bytes(),
        ..TreeLimits::default()
    };
    assert!(
        TreeIndex::open(
            &mut Cursor::new(&sidecar),
            receipt.envelope.clone(),
            &registry,
            paged_limits,
        )
        .is_err()
    );
    TreeIndex::open_paged(
        Cursor::new(sidecar.clone()),
        receipt.envelope.clone(),
        &registry,
        paged_limits,
        cache,
    )
    .unwrap();
    assert!(
        TreeIndex::open_paged(
            NoIoReader,
            receipt.envelope,
            &registry,
            TreeLimits {
                maximum_resident_bytes: read_plan.resident_bytes() - 1,
                ..TreeLimits::default()
            },
            cache,
        )
        .is_err()
    );
}

#[test]
fn paged_reader_fails_closed_for_structure_io_and_deadline() {
    let bytes = payload(MINIMUM_LEAF_BYTES as usize * 97 + 7);
    let (plan, receipt, sidecar) = build(&bytes);
    let cache = TreePageCacheConfig {
        page_bytes: 4 * 1024,
        slots: 2,
    };
    let registry = IntegrityTreeRegistry::with_builtins();

    let mut corrupt = sidecar.clone();
    corrupt[plan.header_bytes() as usize + 33] ^= 0x80;
    let mut envelope = receipt.envelope.clone();
    envelope.sidecar_digest = Digest::blake3(&corrupt);
    assert!(
        TreeIndex::open_paged(
            Cursor::new(corrupt),
            envelope,
            &registry,
            TreeLimits::default(),
            cache,
        )
        .is_err()
    );

    let short = ShortReader {
        inner: Cursor::new(sidecar.clone()),
        maximum: 37,
        interrupt_next: true,
    };
    let index = TreeIndex::open_paged(
        short,
        receipt.envelope.clone(),
        &registry,
        TreeLimits::default(),
        cache,
    )
    .unwrap();
    index.full_scrub(&mut Cursor::new(bytes)).unwrap();

    let expired = TreeIndex::open_paged_with_deadline(
        Cursor::new(sidecar),
        receipt.envelope,
        &registry,
        TreeLimits::default(),
        cache,
        Deadline::after(Duration::ZERO),
    )
    .unwrap_err();
    assert_eq!(expired.code, "DEADLINE_EXCEEDED");
}

#[test]
fn paged_reader_reuses_the_leaf_page_across_progressive_batches() {
    let leaf = MINIMUM_LEAF_BYTES as usize;
    let bytes = payload(leaf * 193 + 17);
    let (_, receipt, sidecar) = build(&bytes);
    let read_bytes = Arc::new(AtomicU64::new(0));
    let reader = CountingReader {
        inner: Cursor::new(sidecar.clone()),
        read_bytes: read_bytes.clone(),
    };
    let index = TreeIndex::open_paged(
        reader,
        receipt.envelope,
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
        TreePageCacheConfig {
            page_bytes: 4 * 1024,
            slots: 2,
        },
    )
    .unwrap();
    let after_open = read_bytes.load(Ordering::SeqCst);
    assert!(after_open >= sidecar.len() as u64);

    index
        .verify_leaf_range(&mut Cursor::new(&bytes), 0..1, leaf as u64)
        .unwrap();
    let after_first = read_bytes.load(Ordering::SeqCst);
    assert!(after_first - after_open <= 4 * 1024);
    index
        .verify_leaf_range(&mut Cursor::new(&bytes), 1..2, leaf as u64)
        .unwrap();
    assert_eq!(read_bytes.load(Ordering::SeqCst), after_first);
}

#[test]
fn paged_reader_reauthenticates_a_page_after_eviction() {
    let leaf = MINIMUM_LEAF_BYTES as usize;
    let bytes = payload(leaf * 400 + 17);
    let (plan, receipt, sidecar) = build(&bytes);
    let shared = Arc::new(Mutex::new(sidecar));
    let reader = MutableReader {
        bytes: shared.clone(),
        position: 0,
    };
    let index = TreeIndex::open_paged(
        reader,
        receipt.envelope,
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
        TreePageCacheConfig {
            page_bytes: 4 * 1024,
            slots: 2,
        },
    )
    .unwrap();
    let mut payload = Cursor::new(&bytes);
    index
        .verify_leaf_range(&mut payload, 0..1, leaf as u64)
        .unwrap();
    index
        .verify_leaf_range(&mut payload, 130..131, leaf as u64)
        .unwrap();
    shared.lock().unwrap()[plan.header_bytes() as usize] ^= 0x80;
    index
        .verify_leaf_range(&mut payload, 260..261, leaf as u64)
        .unwrap();
    let failure = index
        .verify_leaf_range(&mut payload, 0..1, leaf as u64)
        .unwrap_err();
    assert_eq!(failure.code, "INTEGRITY_TREE_CORRUPT");
    assert_eq!(
        failure.message,
        "integrity sidecar cache page digest differs"
    );
}

#[test]
fn progressive_leaf_ranges_are_exact_contiguous_and_domain_bound() {
    let leaf = MINIMUM_LEAF_BYTES as usize;
    let bytes = payload(leaf * 3 + 17);
    let (_, receipt, sidecar) = build(&bytes);
    let index = open(&receipt, &sidecar);
    let mut reader = Cursor::new(&bytes);

    let first = index
        .verify_leaf_range(&mut reader, 0..2, (leaf * 2) as u64)
        .unwrap();
    assert_eq!(first.leaves, LeafRange { first: 0, end: 2 });
    assert_eq!(first.verified_offset, 0);
    assert_eq!(first.verified_bytes, (leaf * 2) as u64);
    assert_eq!(first.payload_bytes, bytes.len() as u64);
    assert_eq!(first.root_digest, receipt.envelope.descriptor.root_digest);
    assert_eq!(first.sidecar_digest, receipt.envelope.sidecar_digest);

    let final_leaf = index
        .verify_leaf_range(&mut reader, 3..4, leaf as u64)
        .unwrap();
    assert_eq!(final_leaf.verified_offset, (leaf * 3) as u64);
    assert_eq!(final_leaf.verified_bytes, 17);
    assert_ne!(
        first.coverage_event_digest,
        final_leaf.coverage_event_digest
    );
    assert!(index.verify_leaf_range(&mut reader, 1..1, 0).is_err());
    assert!(
        index
            .verify_leaf_range(&mut reader, 0..2, (leaf * 2 - 1) as u64)
            .is_err()
    );

    let empty = Vec::new();
    let (_, empty_receipt, empty_sidecar) = build(&empty);
    let empty_index = open(&empty_receipt, &empty_sidecar);
    let empty_proof = empty_index
        .verify_leaf_range(&mut Cursor::new(empty), 0..1, 0)
        .unwrap();
    assert_eq!(empty_proof.leaves, LeafRange { first: 0, end: 1 });
    assert_eq!(empty_proof.verified_bytes, 0);
}

#[test]
fn every_header_and_node_bit_is_covered_by_an_independent_integrity_layer() {
    let bytes = payload(MINIMUM_LEAF_BYTES as usize + 1);
    let (plan, receipt, sidecar) = build(&bytes);
    let registry = IntegrityTreeRegistry::with_builtins();
    for byte in 0..sidecar.len() {
        for bit in 0..8 {
            let mut changed = sidecar.clone();
            changed[byte] ^= 1 << bit;
            let mut envelope = receipt.envelope.clone();
            envelope.sidecar_digest = Digest::blake3(&changed);
            let error = TreeIndex::open(
                &mut Cursor::new(&changed),
                envelope,
                &registry,
                TreeLimits::default(),
            )
            .unwrap_err();
            assert_eq!(
                error.code, "INTEGRITY_TREE_CORRUPT",
                "byte={byte} bit={bit}"
            );
        }
    }
    assert!(plan.header_bytes() < plan.sidecar_bytes());
}

#[test]
fn every_integrity_layer_fails_closed_even_when_outer_digest_is_reforged() {
    let leaf = MINIMUM_LEAF_BYTES as usize;
    let bytes = payload(leaf * 3 + 7);
    let (plan, receipt, sidecar) = build(&bytes);

    let mut corrupt_header = sidecar.clone();
    corrupt_header[31] ^= 1;
    let mut reforged = receipt.envelope.clone();
    reforged.sidecar_digest = Digest::blake3(&corrupt_header);
    assert!(
        TreeIndex::open(
            &mut Cursor::new(&corrupt_header),
            reforged,
            &IntegrityTreeRegistry::with_builtins(),
            TreeLimits::default()
        )
        .is_err()
    );

    let mut corrupt_node = sidecar.clone();
    corrupt_node[plan.header_bytes as usize + 4] ^= 1;
    let mut reforged = receipt.envelope.clone();
    reforged.sidecar_digest = Digest::blake3(&corrupt_node);
    assert!(
        TreeIndex::open(
            &mut Cursor::new(&corrupt_node),
            reforged,
            &IntegrityTreeRegistry::with_builtins(),
            TreeLimits::default()
        )
        .is_err()
    );

    let index = open(&receipt, &sidecar);
    let mut corrupt_payload = bytes.clone();
    corrupt_payload[leaf + 3] ^= 1;
    assert!(
        index
            .verify_range(
                &mut Cursor::new(&corrupt_payload),
                leaf as u64..leaf as u64 + 1,
                leaf as u64
            )
            .is_err()
    );
    assert!(
        index
            .full_scrub(&mut Cursor::new(&corrupt_payload))
            .is_err()
    );
    assert!(
        index
            .full_scrub(&mut Cursor::new(&bytes[..bytes.len() - 1]))
            .is_err()
    );

    let mut trailing = sidecar.clone();
    trailing.push(0);
    assert!(
        TreeIndex::open(
            &mut Cursor::new(&trailing),
            receipt.envelope,
            &IntegrityTreeRegistry::with_builtins(),
            TreeLimits::default()
        )
        .is_err()
    );
}

#[test]
fn short_and_interrupted_io_produces_the_same_portable_sidecar() {
    let bytes = payload(MINIMUM_LEAF_BYTES as usize * 3 + 19);
    let registry = IntegrityTreeRegistry::with_builtins();
    let plan = TreeBuildPlan::new(
        bytes.len() as u64,
        configuration(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let mut input = ShortReader {
        inner: Cursor::new(bytes.clone()),
        maximum: 197,
        interrupt_next: true,
    };
    let mut output = ShortWriter {
        bytes: Vec::new(),
        maximum: 113,
        interrupt_next: true,
    };
    let receipt = build_tree(&mut input, &mut output, &plan, &registry).unwrap();
    let (_, direct_receipt, direct) = build(&bytes);
    assert_eq!(output.bytes, direct);
    assert_eq!(receipt, direct_receipt);

    let mut sidecar_input = ShortReader {
        inner: Cursor::new(output.bytes.clone()),
        maximum: 71,
        interrupt_next: true,
    };
    let index = TreeIndex::open(
        &mut sidecar_input,
        receipt.envelope,
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    index.full_scrub(&mut Cursor::new(bytes)).unwrap();
}

#[test]
fn sidecar_and_root_have_fixed_cross_architecture_goldens() {
    let bytes = payload(MINIMUM_LEAF_BYTES as usize * 3 + 17);
    let (_, receipt, sidecar) = build(&bytes);
    assert_eq!(
        receipt.envelope.descriptor.root_digest.value,
        "2f48932d9f14d92152b06487edd8d0eee3af7d76713e7e9a8d1007a1ee846d4d"
    );
    assert_eq!(
        receipt.envelope.descriptor.file_digest.value,
        "71d37b8302636997ec0a54969d0804d10f664620a00645bc8703af3edc106bff"
    );
    assert_eq!(
        receipt.envelope.sidecar_digest.value,
        "bf2b3b8fb8c9b9830b5eefe57ed3d68a49cb9a98015e693b0efb192dd061a486"
    );
    assert_eq!(receipt.envelope.sidecar_bytes, 480);
    assert_eq!(sidecar.len(), 480);
}

#[test]
fn registry_is_versioned_bounded_and_never_falls_back() {
    let mut registry = IntegrityTreeRegistry::new();
    assert!(registry.is_empty());
    assert!(registry.require(AlgorithmKey::blake3_binary_v1()).is_err());
    assert!(
        registry
            .register(Arc::new(TestAlgorithm {
                id: 1,
                required_config: None,
            }))
            .is_err()
    );
    registry
        .register(Arc::new(TestAlgorithm {
            id: FIRST_EXTENSION_ALGORITHM_ID,
            required_config: None,
        }))
        .unwrap();
    assert_eq!(registry.len(), 1);
    assert!(
        registry
            .register(Arc::new(TestAlgorithm {
                id: FIRST_EXTENSION_ALGORITHM_ID,
                required_config: None,
            }))
            .is_err()
    );

    let configured_key = AlgorithmKey::new(FIRST_EXTENSION_ALGORITHM_ID + 1, 1);
    registry
        .register(Arc::new(TestAlgorithm {
            id: configured_key.id,
            required_config: Some(b"required-v1"),
        }))
        .unwrap();
    assert!(
        TreeBuildPlan::new(
            1,
            TreeConfiguration::new(configured_key, MINIMUM_LEAF_BYTES, Vec::new()).unwrap(),
            &registry,
            TreeLimits::default(),
        )
        .is_err()
    );
    TreeBuildPlan::new(
        1,
        TreeConfiguration::new(configured_key, MINIMUM_LEAF_BYTES, b"required-v1".to_vec())
            .unwrap(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
}

#[derive(Debug)]
struct TestAlgorithm {
    id: u16,
    required_config: Option<&'static [u8]>,
}

impl IntegrityTreeAlgorithm for TestAlgorithm {
    fn key(&self) -> AlgorithmKey {
        AlgorithmKey::new(self.id, 1)
    }

    fn name(&self) -> &'static str {
        "test-tree"
    }

    fn session_memory_bound(
        &self,
        _leaf_bytes: usize,
        config: &[u8],
    ) -> cognivium_common::Result<usize> {
        self.validate_config(config)?;
        Ok(1)
    }

    fn validate_config(&self, config: &[u8]) -> cognivium_common::Result<()> {
        if self
            .required_config
            .is_none_or(|required| config == required)
        {
            Ok(())
        } else {
            Err(cognivium_common::StableError::new(
                "TEST_CONFIG",
                "test algorithm configuration differs",
            ))
        }
    }

    fn hash_leaf(&self, config_digest: &[u8; 32], ordinal: u64, payload: &[u8]) -> [u8; 32] {
        test_hash(config_digest, 0, ordinal, payload, None)
    }

    fn hash_parent(
        &self,
        config_digest: &[u8; 32],
        level: u32,
        ordinal: u64,
        left: &[u8; 32],
        right: Option<&[u8; 32]>,
    ) -> [u8; 32] {
        test_hash(
            config_digest,
            level,
            ordinal,
            left,
            right.map(|value| &value[..]),
        )
    }
}

fn test_hash(
    config: &[u8; 32],
    level: u32,
    ordinal: u64,
    first: &[u8],
    second: Option<&[u8]>,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"test-tree\0");
    hasher.update(config);
    hasher.update(&level.to_be_bytes());
    hasher.update(&ordinal.to_be_bytes());
    hasher.update(first);
    if let Some(second) = second {
        hasher.update(second);
    }
    *hasher.finalize().as_bytes()
}

struct ShortReader {
    inner: Cursor<Vec<u8>>,
    maximum: usize,
    interrupt_next: bool,
}

struct CountingReader {
    inner: Cursor<Vec<u8>>,
    read_bytes: Arc<AtomicU64>,
}

struct NoIoReader;

impl Read for NoIoReader {
    fn read(&mut self, _bytes: &mut [u8]) -> io::Result<usize> {
        panic!("paged plan rejection performed sidecar read")
    }
}

impl Seek for NoIoReader {
    fn seek(&mut self, _position: SeekFrom) -> io::Result<u64> {
        panic!("paged plan rejection performed sidecar seek")
    }
}

struct MutableReader {
    bytes: Arc<Mutex<Vec<u8>>>,
    position: u64,
}

impl Read for MutableReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(self.position)
            .map_err(|_| io::Error::other("mutable reader position exceeds usize"))?;
        let Some(available) = bytes.get(start..) else {
            return Ok(0);
        };
        let length = available.len().min(output.len());
        output[..length].copy_from_slice(&available[..length]);
        self.position += length as u64;
        Ok(length)
    }
}

impl Seek for MutableReader {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let length = self.bytes.lock().unwrap().len() as i128;
        let current = i128::from(self.position);
        let next = match position {
            SeekFrom::Start(offset) => i128::from(offset),
            SeekFrom::End(offset) => length + i128::from(offset),
            SeekFrom::Current(offset) => current + i128::from(offset),
        };
        if !(0..=i128::from(u64::MAX)).contains(&next) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mutable reader seek is outside u64",
            ));
        }
        self.position = next as u64;
        Ok(self.position)
    }
}

impl Read for CountingReader {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(bytes)?;
        self.read_bytes.fetch_add(read as u64, Ordering::SeqCst);
        Ok(read)
    }
}

impl Seek for CountingReader {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.inner.seek(position)
    }
}

impl Read for ShortReader {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if self.interrupt_next {
            self.interrupt_next = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.interrupt_next = true;
        let length = bytes.len().min(self.maximum);
        self.inner.read(&mut bytes[..length])
    }
}

impl Seek for ShortReader {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.inner.seek(position)
    }
}

struct ShortWriter {
    bytes: Vec<u8>,
    maximum: usize,
    interrupt_next: bool,
}

impl Write for ShortWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.interrupt_next {
            self.interrupt_next = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.interrupt_next = true;
        let length = bytes.len().min(self.maximum);
        self.bytes.extend_from_slice(&bytes[..length]);
        Ok(length)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
