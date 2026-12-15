use super::*;
use crate::batch::{owned_shape_bytes, retained_allocation_bytes, value_owned_bytes};
use std::mem;

fn batch(
    store: &Store,
    root: NodeDigest,
    keys: &[MapKey],
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<AuthenticatedValues, MapError> {
    AuthenticatedValues::load(root, keys, store, memory, work)
}

fn batch_work(candidates: usize, bytes: u64) -> ResourceBudget {
    ResourceBudget::new(candidates, bytes, Deadline::after(Duration::from_secs(30)))
}

#[test]
fn batch_values_match_individual_proofs_with_shared_reads_and_duplicates() {
    let mut store = Store::default();
    let mut root = empty_root();
    for index in 0..128_u64 {
        root = put(&mut store, root, key(index), &index.to_le_bytes());
    }
    store.calls.store(0, Ordering::Relaxed);
    let mut keys = (0..128_u64).map(key).collect::<Vec<_>>();
    keys.extend([key(128), key(129), key(7), key(7)]);
    let mut work = batch_work(100_000, 16 * 1024 * 1024);
    let values = batch(&store, root, &keys, &memory(), &mut work).unwrap();
    assert_eq!(values.len(), keys.len());
    assert!(!values.is_empty());
    assert!(!format!("{values:?}").contains("private"));
    let batch_reads = store.calls.load(Ordering::Relaxed);
    for (index, expected_key) in keys.iter().enumerate() {
        assert_eq!(values.key(index), Some(expected_key));
        let expected = read(&store, root, *expected_key);
        assert_eq!(values.value(index).unwrap(), expected.value());
    }
    let individual_reads = store.calls.load(Ordering::Relaxed) - batch_reads;
    assert!(batch_reads < individual_reads);
    assert_eq!(values.value(keys.len()), None);
}

#[test]
fn empty_root_and_empty_input_do_not_touch_the_source() {
    let store = Store::default();
    let memory = memory();
    let mut work = batch_work(1, 1);
    let values = batch(&store, empty_root(), &[key(1), key(1)], &memory, &mut work).unwrap();
    assert_eq!(values.value(0), Some(None));
    assert_eq!(values.value(1), Some(None));
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    drop(values);
    assert_eq!(memory.usage().used, 0);

    let values = batch(&store, [7; 32], &[], &memory, &mut work).unwrap();
    assert!(values.is_empty());
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
}

#[test]
fn batch_memory_work_io_and_deadline_refuse_without_partial_success() {
    let mut store = Store::default();
    let root = put(&mut store, empty_root(), key(1), b"one");
    store.calls.store(0, Ordering::Relaxed);
    let base = crate::batch::owned_shape_bytes(1).unwrap();
    assert_eq!(
        batch(
            &store,
            root,
            &[key(1)],
            &SharedMemoryBudget::new(base - 1),
            &mut batch_work(1, 1024),
        )
        .unwrap_err(),
        MapError::MemoryBudgetExceeded
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);

    let exact = base + crate::batch::value_owned_bytes(3).unwrap();
    let exact_memory = SharedMemoryBudget::new(exact);
    let values = batch(
        &store,
        root,
        &[key(1)],
        &exact_memory,
        &mut batch_work(1, 46),
    )
    .unwrap();
    assert_eq!(values.value(0), Some(Some(b"one".as_slice())));
    drop(values);
    assert_eq!(exact_memory.usage().used, 0);
    assert_eq!(
        batch(
            &store,
            root,
            &[key(1)],
            &SharedMemoryBudget::new(exact - 1),
            &mut batch_work(1, 46),
        )
        .unwrap_err(),
        MapError::MemoryBudgetExceeded
    );
    assert_eq!(
        batch(&store, root, &[key(1)], &memory(), &mut batch_work(0, 46),).unwrap_err(),
        MapError::WorkBudgetExceeded
    );
    assert_eq!(
        batch(&store, root, &[key(1)], &memory(), &mut batch_work(1, 45),).unwrap_err(),
        MapError::BoundaryExceeded
    );
    assert_eq!(
        batch(
            &store,
            root,
            &[key(1)],
            &memory(),
            &mut ResourceBudget::new(1, 46, Deadline::after(Duration::ZERO)),
        )
        .unwrap_err(),
        MapError::DeadlineExceeded
    );
}

#[test]
fn successful_batch_reconciles_peak_scratch_to_actual_retained_capacity() {
    let mut store = Store::default();
    let mut root = empty_root();
    let keys = (0..256_u64).map(key).collect::<Vec<_>>();
    for (index, key) in keys.iter().copied().enumerate() {
        root = put(
            &mut store,
            root,
            key,
            &u64::try_from(index).unwrap().to_le_bytes(),
        );
    }
    let value_bytes = value_owned_bytes(mem::size_of::<u64>()).unwrap();
    let peak = owned_shape_bytes(keys.len()).unwrap() + keys.len() * value_bytes;
    let probe_memory = SharedMemoryBudget::new(peak);
    let probe = batch(
        &store,
        root,
        &keys,
        &probe_memory,
        &mut batch_work(100_000, 16 * 1024 * 1024),
    )
    .unwrap();
    let retained = probe.retained_bytes();
    assert_eq!(probe_memory.usage().used, retained);
    assert!(retained < peak);
    assert_eq!(probe_memory.usage().peak, peak);
    drop(probe);
    assert_eq!(probe_memory.usage().used, 0);

    let owners = 16;
    let limit = peak + (owners - 1) * retained;
    let memory = SharedMemoryBudget::new(limit);
    let mut values = Vec::new();
    for index in 0..owners {
        values.push(
            batch(
                &store,
                root,
                &keys,
                &memory,
                &mut batch_work(100_000, 16 * 1024 * 1024),
            )
            .unwrap(),
        );
        assert_eq!(memory.usage().used, (index + 1) * retained);
    }
    assert_eq!(memory.usage().peak, limit);
    drop(values);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn retained_allocation_arithmetic_is_exact_empty_and_overflow_safe() {
    assert_eq!(retained_allocation_bytes::<u64>(0).unwrap(), 0);
    assert_eq!(
        retained_allocation_bytes::<u64>(3).unwrap(),
        3 * mem::size_of::<u64>() + 4 * mem::size_of::<usize>()
    );
    assert_eq!(
        retained_allocation_bytes::<u64>(usize::MAX),
        Err(MapError::BoundaryExceeded)
    );
}

#[test]
fn unsupported_missing_and_misordered_batch_sources_fail_closed() {
    struct Unsupported;
    impl NodeSource for Unsupported {}
    assert_eq!(
        AuthenticatedValues::load(
            [1; 32],
            &[key(1)],
            &Unsupported,
            &memory(),
            &mut batch_work(1, 1024),
        )
        .unwrap_err(),
        MapError::Unsupported
    );
    assert_eq!(
        batch(
            &Store::default(),
            [1; 32],
            &[key(1)],
            &memory(),
            &mut batch_work(1, 1024),
        )
        .unwrap_err(),
        MapError::SourceUnavailable
    );

    struct Bad {
        raw: Vec<u8>,
        mode: u8,
    }
    impl NodeSource for Bad {
        fn visit_nodes(
            &self,
            _: &[NodeDigest],
            _: usize,
            _: usize,
            _: Deadline,
            visitor: &mut BatchNodeVisitor<'_>,
        ) -> Result<(), MapError> {
            match self.mode {
                0 => Ok(()),
                1 => {
                    let _ = visitor(1, &self.raw);
                    Ok(())
                }
                2 => {
                    let _ = visitor(0, &self.raw);
                    let _ = visitor(0, &self.raw);
                    Ok(())
                }
                _ => visitor(0, &self.raw),
            }
        }
    }
    let raw = format::leaf(&key(1), b"one");
    let root = format::hash(&raw);
    for mode in 0..3 {
        assert!(
            AuthenticatedValues::load(
                root,
                &[key(1)],
                &Bad {
                    raw: raw.clone(),
                    mode,
                },
                &memory(),
                &mut batch_work(2, 1024),
            )
            .is_err()
        );
    }
    let mut corrupt = raw;
    corrupt[0] ^= 1;
    assert_eq!(
        AuthenticatedValues::load(
            root,
            &[key(1)],
            &Bad {
                raw: corrupt,
                mode: 3,
            },
            &memory(),
            &mut batch_work(1, 1024),
        )
        .unwrap_err(),
        MapError::InvalidProof
    );
}

#[test]
fn excessive_batch_key_count_is_rejected_before_source_access() {
    let store = Store::default();
    let keys = vec![[0; 32]; MAXIMUM_BATCH_KEYS + 1];
    assert_eq!(
        batch(
            &store,
            [1; 32],
            &keys,
            &memory(),
            &mut batch_work(usize::MAX, u64::MAX),
        )
        .unwrap_err(),
        MapError::BoundaryExceeded
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
}

#[test]
fn maximum_batch_fits_the_production_candidate_allowance() {
    let mut store = Store::default();
    let mut root = empty_root();
    let keys = (0..MAXIMUM_BATCH_KEYS as u64).map(key).collect::<Vec<_>>();
    for (index, key) in keys.iter().copied().enumerate() {
        root = put(&mut store, root, key, &index.to_le_bytes());
    }
    let memory = memory();
    let mut work = batch_work(65_536, 64 * 1024 * 1024);
    work.consume_candidates(keys.len()).unwrap();
    let values = batch(&store, root, &keys, &memory, &mut work).unwrap();
    assert_eq!(values.len(), keys.len());
    for index in 0..keys.len() {
        assert_eq!(
            values.value(index),
            Some(Some(index.to_le_bytes().as_slice()))
        );
    }
    assert!(work.remaining_candidates() > 0);
    drop(values);
    assert_eq!(memory.usage().used, 0);
}
