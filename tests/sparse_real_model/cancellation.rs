use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::sparse::{
    SparseEmbeddingProducer, SparseEmbeddingRequest, SparseInputRole,
};
use cognivium_learned_sparse_fastembed::{
    FastEmbedSpladeConfig, FastEmbedSpladeProducer, initialize_onnx_runtime,
};
use cognivium_learned_sparse_model::{ModelBundleLimits, open_verified_bundle};

use super::assets::{Fixture, budget};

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
    let producer = FastEmbedSpladeProducer::from_verified_bundle(
        &bundle,
        FastEmbedSpladeConfig::default(),
        &memory,
        &mut budget(),
    )
    .unwrap();
    let text = "The car is parked outside near the transportation station. ".repeat(64);
    let requests = vec![
        SparseEmbeddingRequest {
            role: SparseInputRole::Document,
            text: &text
        };
        usize::from(producer.limits().maximum_batch_size)
    ];
    for iteration in 0..3 {
        let before = producer.execution_snapshot();
        let mut short =
            ResourceBudget::new(1_000_000, 0, Deadline::after(Duration::from_millis(200)));
        let error = producer.embed_batch(&requests, &mut short).unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        let after = producer.execution_snapshot();
        assert_eq!(
            after.preparation.errors_total, before.preparation.errors_total,
            "tokenizer expiry is not a native cancellation proof"
        );
        assert_eq!(
            after.forward.attempts_total,
            before.forward.attempts_total + 1
        );
        assert_eq!(
            after.forward.deadline_errors_total,
            before.forward.deadline_errors_total + 1
        );
        assert_eq!(
            after.postprocess.attempts_total,
            before.postprocess.attempts_total
        );
        assert_eq!(
            after.cancellation.cancellation_attempts_total,
            before.cancellation.cancellation_attempts_total + 1,
            "post-return deadline checks alone do not prove cancellation"
        );
        assert_eq!(after.cancellation.cancellation_errors_total, 0);
        assert_eq!(after.cancellation.active_registrations, 0);
        assert!(!after.cancellation.faulted);
        let pool = producer.pool_snapshot().unwrap();
        assert_eq!(
            (
                pool.available_sessions,
                pool.in_use_sessions,
                pool.queued_waiters
            ),
            (1, 0, 0)
        );
        let recovered = producer
            .embed(
                SparseEmbeddingRequest {
                    role: SparseInputRole::Query,
                    text: "car",
                },
                &mut budget(),
            )
            .unwrap();
        recovered
            .validate(producer.identity(), producer.limits())
            .unwrap();
        assert!(!recovered.entries.is_empty());
        eprintln!(
            "native cancellation iteration={iteration} stable_deadline=true session_reused=true"
        );
    }
    drop(producer);
    assert_eq!(memory.usage().used, 0);
}
