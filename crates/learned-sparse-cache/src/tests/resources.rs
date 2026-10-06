use super::*;

#[test]
fn config_rejects_half_disabled_overflow_and_unknown_fields() {
    assert!(DocumentReuseConfig::default().validate().is_ok());
    for invalid in [
        DocumentReuseConfig {
            maximum_entries: 1,
            memory_hard_bytes: 0,
        },
        DocumentReuseConfig {
            maximum_entries: 0,
            memory_hard_bytes: 1,
        },
        DocumentReuseConfig {
            maximum_entries: 1,
            memory_hard_bytes: u64::MAX,
        },
    ] {
        assert!(invalid.validate().is_err());
    }
    assert!(
        serde_json::from_str::<DocumentReuseConfig>(
            r#"{"maximum_entries":1,"memory_hard_bytes":1000,"unknown":true}"#
        )
        .is_err()
    );
}

#[test]
fn owner_is_admitted_before_cloning_and_released_on_drop() {
    let producer = Arc::new(Producer::new());
    let parent = SharedMemoryBudget::new(config().memory_hard_bytes as usize);
    let wrong_child = parent.child(1);
    assert!(DocumentReuseProducer::new(producer.clone(), config(), wrong_child).is_err());
    let tiny = DocumentReuseConfig {
        maximum_entries: 1,
        memory_hard_bytes: 1,
    };
    assert!(DocumentReuseProducer::new(producer.clone(), tiny, parent.child(1)).is_err());
    assert_eq!(parent.usage().used, 0);
    let wrapper =
        DocumentReuseProducer::new(producer, config(), parent.child(parent.usage().limit)).unwrap();
    assert!(parent.usage().used > 0);
    wrapper.embed(document("owned"), &mut budget()).unwrap();
    assert!(parent.usage().used > 1_024);
    drop(wrapper);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn cache_entry_exact_byte_boundary_and_parent_contention_bypass_without_extra_inference() {
    let (_, probe, probe_memory) = fixture();
    probe.embed(document("boundary"), &mut budget()).unwrap();
    let exact = probe_memory.usage().used;
    for delta in [0, 1] {
        let producer = Arc::new(Producer::new());
        let memory = SharedMemoryBudget::new(exact - delta);
        let limits = DocumentReuseConfig {
            maximum_entries: 8,
            memory_hard_bytes: (exact - delta) as u64,
        };
        let wrapper = DocumentReuseProducer::new(producer.clone(), limits, memory.clone()).unwrap();
        let first = wrapper.embed(document("boundary"), &mut budget()).unwrap();
        assert_eq!(wrapper.snapshot().unwrap().cache.entries, 1 - delta);
        assert_eq!(
            first,
            wrapper.embed(document("boundary"), &mut budget()).unwrap()
        );
        assert_eq!(producer.calls.load(Ordering::Relaxed), 1 + delta);
        assert!(memory.usage().peak <= exact - delta);
    }
    let producer = Arc::new(Producer::new());
    let parent = SharedMemoryBudget::new(config().memory_hard_bytes as usize);
    let wrapper = DocumentReuseProducer::new(
        producer.clone(),
        config(),
        parent.child(parent.usage().limit),
    )
    .unwrap();
    let other = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    wrapper.embed(document("contended"), &mut budget()).unwrap();
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 0);
    assert_eq!(producer.calls.load(Ordering::Relaxed), 1);
    drop(other);
    wrapper.embed(document("contended"), &mut budget()).unwrap();
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 1);
}

#[test]
fn lru_eviction_and_pins_hold_reservations_until_last_owner() {
    let producer = Arc::new(Producer::new());
    let memory = SharedMemoryBudget::new(config().memory_hard_bytes as usize);
    let wrapper = DocumentReuseProducer::new(
        producer.clone(),
        DocumentReuseConfig {
            maximum_entries: 2,
            ..config()
        },
        memory.clone(),
    )
    .unwrap();
    for text in ["a", "b", "a", "c"] {
        wrapper.embed(document(text), &mut budget()).unwrap();
    }
    assert_eq!(producer.calls.load(Ordering::Relaxed), 3);
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 2);
    assert_eq!(wrapper.snapshot().unwrap().cache.evictions, 1);
    let state = wrapper.state.as_ref().unwrap();
    let a = state.cache.get(&entry::key("a")).unwrap().unwrap();
    let c = state.cache.get(&entry::key("c")).unwrap().unwrap();
    wrapper.embed(document("d"), &mut budget()).unwrap();
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 2);
    assert_eq!(wrapper.snapshot().unwrap().cache.bypasses, 1);
    wrapper.clear().unwrap();
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 0);
    let pinned_usage = memory.usage().used;
    drop(wrapper);
    assert!(memory.usage().used > 0 && memory.usage().used < pinned_usage);
    drop(a);
    assert!(memory.usage().used > 0);
    drop(c);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn concurrent_cold_misses_never_hold_cache_lock_during_inference() {
    let mut producer = Producer::new();
    producer.barrier = Some(Arc::new(Barrier::new(2)));
    let producer = Arc::new(producer);
    let memory = SharedMemoryBudget::new(config().memory_hard_bytes as usize);
    let wrapper =
        Arc::new(DocumentReuseProducer::new(producer.clone(), config(), memory.clone()).unwrap());
    std::thread::scope(|scope| {
        let first = scope.spawn(|| wrapper.embed(document("same"), &mut budget()).unwrap());
        let second = scope.spawn(|| wrapper.embed(document("same"), &mut budget()).unwrap());
        assert_eq!(first.join().unwrap(), second.join().unwrap());
    });
    assert_eq!(producer.calls.load(Ordering::Relaxed), 2);
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 1);
    drop(wrapper);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn full_batch_estimate_covers_all_wrapper_slots_and_preserves_model_estimate() {
    let (producer, wrapper, _) = fixture();
    let shape = SparseInferenceShape {
        input_bytes: 8_192,
        token_upper_bound: 256,
        batch_size: 8,
    };
    let baseline = producer.estimate_memory(shape).unwrap();
    let decorated = wrapper.estimate_memory(shape).unwrap();
    let slots = size_of::<Option<SparseEmbedding>>()
        + size_of::<SparseEmbeddingRequest<'_>>()
        + size_of::<usize>()
        + size_of::<SparseEmbedding>();
    assert!(decorated.transient_bytes >= baseline.transient_bytes + 8 * slots as u64);
    assert_eq!(decorated.output_bytes, baseline.output_bytes);
    for batch_size in [0, 9, u64::MAX] {
        assert!(
            wrapper
                .estimate_memory(SparseInferenceShape {
                    batch_size,
                    ..shape
                })
                .is_err()
        );
    }
}
