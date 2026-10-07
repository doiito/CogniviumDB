use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::sparse::{
    SparseEmbeddingProducer, SparseEmbeddingRequest, SparseInputRole,
};
use cognivium_learned_sparse_cache::{DocumentReuseConfig, DocumentReuseProducer};
use cognivium_learned_sparse_fastembed::{
    FastEmbedSpladeConfig, FastEmbedSpladeProducer, initialize_onnx_runtime,
};
use cognivium_learned_sparse_model::{ModelBundleLimits, open_verified_bundle};

use super::assets::{Fixture, budget};
use super::inference::compare;

pub fn verify(fixture: &Fixture) {
    initialize_onnx_runtime(
        &fixture.native_library,
        &fixture.native_digest,
        512 * 1024 * 1024,
        &mut budget(),
    )
    .unwrap();
    let bundle = open_verified_bundle(
        &fixture.bundle_root,
        ModelBundleLimits::default(),
        &mut budget(),
    )
    .unwrap();
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024 * 1024);
    let raw = Arc::new(
        FastEmbedSpladeProducer::from_verified_bundle(
            &bundle,
            FastEmbedSpladeConfig::default(),
            &memory,
            &mut budget(),
        )
        .unwrap(),
    );
    let cached = DocumentReuseProducer::new(
        raw.clone(),
        DocumentReuseConfig {
            maximum_entries: 4,
            memory_hard_bytes: 64 * 1024 * 1024,
        },
        memory.child(64 * 1024 * 1024),
    )
    .unwrap();
    let documents = [
        "The car is parked outside.",
        "An automobile is a motor vehicle used for transportation on roads.",
        "Quantum physics describes the behavior of matter and energy.",
        "car",
    ];
    let requests = documents.map(|text| SparseEmbeddingRequest {
        role: SparseInputRole::Document,
        text,
    });
    let baseline = raw.embed_batch(&requests, &mut budget()).unwrap();
    let initial = raw.execution_snapshot();
    // A single cold request followed by a mixed batch changes the native batch
    // shape. Support and the established raw/batched 2e-4 tolerance must hold.
    cached.embed(requests[1], &mut budget()).unwrap();
    let mixed = cached.embed_batch(&requests, &mut budget()).unwrap();
    assert_eq!(
        raw.execution_snapshot().forward.attempts_total,
        initial.forward.attempts_total + 2
    );
    for (expected, actual) in baseline.iter().zip(&mixed) {
        compare(&expected.entries, &actual.entries, 2.0e-4);
        assert_eq!(expected.usage, actual.usage);
        assert_eq!(expected.identity, actual.identity);
    }
    let before_hot = raw.execution_snapshot();
    let mut allowance = budget();
    let initial_allowance = allowance.remaining_candidates();
    let hot = cached.embed_batch(&requests, &mut allowance).unwrap();
    assert_eq!(
        hot, mixed,
        "hot values and original usage must be exact clones"
    );
    assert_eq!(raw.execution_snapshot(), before_hot);
    assert_eq!(
        initial_allowance - allowance.remaining_candidates(),
        hot.iter().map(|v| v.entries.len()).sum::<usize>()
    );
    let query = SparseEmbeddingRequest {
        role: SparseInputRole::Query,
        text: requests[0].text,
    };
    cached.embed(query, &mut budget()).unwrap();
    assert_eq!(
        raw.execution_snapshot().forward.attempts_total,
        before_hot.forward.attempts_total + 1
    );
    let before_reject = raw.execution_snapshot();
    let mut zero = ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(60)));
    assert!(cached.embed(requests[0], &mut zero).is_err());
    let mut expired = ResourceBudget::new(1_000_000, 0, Deadline::after(Duration::ZERO));
    assert!(cached.embed(requests[0], &mut expired).is_err());
    assert_eq!(raw.execution_snapshot(), before_reject);
    cached.clear().unwrap();
    let cold_again = cached.embed_batch(&requests, &mut budget()).unwrap();
    assert_eq!(
        raw.execution_snapshot().forward.attempts_total,
        before_reject.forward.attempts_total + 1
    );
    for (expected, actual) in baseline.iter().zip(&cold_again) {
        compare(&expected.entries, &actual.entries, 2.0e-4);
    }
    eprintln!(
        "document reuse real-model numerical/budget/query/cold-hot-clear: {:?}; parent={:?}",
        cached.snapshot().unwrap(),
        memory.usage()
    );
    drop(cached);
    drop(raw);
    assert_eq!(memory.usage().used, 0);
}
