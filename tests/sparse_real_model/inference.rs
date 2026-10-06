use std::fs;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::sparse::{
    SparseEmbeddingProducer, SparseEmbeddingRequest, SparseInputRole,
};
use cognivium_learned_sparse_fastembed::{
    FastEmbedSpladeConfig, FastEmbedSpladeProducer, initialize_onnx_runtime,
};
use cognivium_learned_sparse_model::{ModelBundleLimits, open_verified_bundle};
use fastembed::{
    InitOptionsUserDefined, SparseModel, SparseTextEmbedding, TokenizerFiles,
    UserDefinedSparseModel,
};
use ort::session::{Session, builder::GraphOptimizationLevel};
use ort::value::Tensor;

use super::assets::{Fixture, budget};

const TEXTS: [&str; 4] = [
    "The car is parked outside.",
    "An automobile is a motor vehicle used for transportation on roads.",
    "Quantum physics describes the behavior of matter and energy.",
    "car",
];

pub fn verify(fixture: &Fixture) {
    initialize_onnx_runtime(
        &fixture.native_library,
        &fixture.native_digest,
        512 * 1024 * 1024,
        &mut budget(),
    )
    .unwrap();
    let metadata_session = Session::builder()
        .unwrap()
        .with_intra_threads(1)
        .unwrap()
        .commit_from_file(fixture.bundle_root.join("model.onnx"))
        .unwrap();
    eprintln!(
        "actual model inputs={:?} outputs={:?} opset={:?}",
        metadata_session.inputs(),
        metadata_session.outputs(),
        metadata_session.opset_for_domain("")
    );
    drop(metadata_session);
    super::admission::reject_wrong_contracts(fixture);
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
    let requests: Vec<_> = TEXTS
        .iter()
        .map(|text| SparseEmbeddingRequest {
            role: SparseInputRole::Document,
            text,
        })
        .collect();
    let batch = producer.embed_batch(&requests, &mut budget()).unwrap();
    assert_eq!(batch.len(), TEXTS.len());
    for (text, embedding) in TEXTS.iter().zip(&batch) {
        embedding
            .validate(producer.identity(), producer.limits())
            .unwrap();
        assert!(!embedding.entries.is_empty());
        let single = producer
            .embed(
                SparseEmbeddingRequest {
                    role: SparseInputRole::Query,
                    text,
                },
                &mut budget(),
            )
            .unwrap();
        compare(&single.entries, &embedding.entries, 2.0e-4);
        assert_eq!(single.usage.token_count, embedding.usage.token_count);
    }
    let execution = producer.execution_snapshot();
    for phase in [
        execution.admission,
        execution.preparation,
        execution.forward,
        execution.postprocess,
    ] {
        assert_eq!(phase.attempts_total, (TEXTS.len() + 1) as u64);
        assert_eq!(phase.errors_total, 0);
    }
    assert_eq!(execution.input_records_total, (TEXTS.len() * 2) as u64);
    assert!(execution.active_tokens_total > 0);
    assert!(
        execution.padded_tokens_total > execution.active_tokens_total,
        "unequal-length batch must retain padding measurements"
    );
    let mut expired = ResourceBudget::new(10_000, 0, Deadline::after(Duration::ZERO));
    assert!(producer.embed(requests[0], &mut expired).is_err());
    assert_eq!(
        producer.execution_snapshot(),
        execution,
        "preflight expiry must not infer"
    );
    let mut insufficient = ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(60)));
    assert!(producer.embed(requests[0], &mut insufficient).is_err());
    let failed = producer.execution_snapshot();
    assert_eq!(
        failed.forward.attempts_total,
        execution.forward.attempts_total + 1
    );
    assert_eq!(failed.forward.errors_total, 0);
    assert_eq!(failed.postprocess.errors_total, 1);
    let oversized = "x".repeat(producer.limits().maximum_input_bytes as usize + 1);
    assert!(
        producer
            .embed(
                SparseEmbeddingRequest {
                    role: SparseInputRole::Document,
                    text: &oversized
                },
                &mut budget()
            )
            .is_err()
    );
    let rejected = producer.execution_snapshot();
    assert_eq!(
        rejected.preparation.errors_total,
        failed.preparation.errors_total + 1
    );
    assert_eq!(rejected.forward, failed.forward);
    assert_eq!(rejected.postprocess, failed.postprocess);
    assert_eq!(rejected.input_records_total, failed.input_records_total);
    let pool = producer.pool_snapshot().unwrap();
    assert_eq!(pool.available_sessions, 1);
    assert_eq!(pool.in_use_sessions, 0);
    assert_eq!(pool.queued_waiters, 0);
    drop(producer);
    assert_eq!(memory.usage().used, 0);

    // Independent pooling oracle over raw runtime logits, not a second call to embed().
    let load = |name| fs::read(fixture.bundle_root.join(name)).unwrap();
    let tokenizer_host = SparseTextEmbedding::try_new_from_user_defined(
        UserDefinedSparseModel::new(
            load("model.onnx"),
            TokenizerFiles {
                tokenizer_file: load("tokenizer.json"),
                config_file: load("config.json"),
                tokenizer_config_file: load("tokenizer_config.json"),
                special_tokens_map_file: load("special_tokens_map.json"),
            },
            SparseModel::SPLADEPPV1,
        ),
        InitOptionsUserDefined::new()
            .with_max_length(128)
            .with_intra_threads(1),
    )
    .unwrap();
    let encoded = tokenizer_host
        .tokenizer
        .encode_batch(TEXTS.to_vec(), true)
        .unwrap();
    let tokens = encoded[0].len();
    assert!(encoded.iter().all(|item| item.len() == tokens));
    let ids = encoded
        .iter()
        .flat_map(|item| item.get_ids().iter().map(|&id| i64::from(id)))
        .collect::<Vec<_>>();
    let masks = encoded
        .iter()
        .flat_map(|item| item.get_attention_mask().iter().map(|&id| i64::from(id)))
        .collect::<Vec<_>>();
    let types = encoded
        .iter()
        .flat_map(|item| item.get_type_ids().iter().map(|&id| i64::from(id)))
        .collect::<Vec<_>>();
    assert!(
        masks.contains(&0),
        "unequal-length batch must exercise masked padding"
    );
    let mut session = Session::builder()
        .unwrap()
        .with_intra_threads(1)
        .unwrap()
        .with_optimization_level(GraphOptimizationLevel::Level3)
        .unwrap()
        .commit_from_file(fixture.bundle_root.join("model.onnx"))
        .unwrap();
    let shape = [TEXTS.len(), tokens];
    let outputs = session
        .run(ort::inputs! {
            "input_ids" => Tensor::from_array((shape, ids)).unwrap(),
            "attention_mask" => Tensor::from_array((shape, masks.clone())).unwrap(),
            "token_type_ids" => Tensor::from_array((shape, types)).unwrap(),
        })
        .unwrap();
    let (shape, logits) = outputs["logits"].try_extract_tensor::<f32>().unwrap();
    assert_eq!(shape.as_ref(), &[TEXTS.len() as i64, tokens as i64, 30_522]);
    for (index, expected) in batch.iter().enumerate() {
        let start = index * tokens * 30_522;
        let mask = masks[index * tokens..(index + 1) * tokens]
            .iter()
            .map(|&value| u8::try_from(value).unwrap())
            .collect::<Vec<_>>();
        let actual = reference_pool(&logits[start..start + tokens * 30_522], &mask);
        compare(&actual, &expected.entries, 2.0e-4);
    }
    eprintln!(
        "real inference: canonical single/batch/roles, padded raw-logit oracle and rejection/session-return checks passed"
    );
}

// Intentionally simple independent f64 oracle. Production uses the budgeted f32 kernel.
fn reference_pool(logits: &[f32], mask: &[u8]) -> Vec<cognivium_index_api::sparse::SparseEntry> {
    let mut output = Vec::new();
    for term in 0..30_522 {
        let mut maximum = 0.0_f64;
        for (token, active) in mask.iter().enumerate() {
            let logit = logits[token * 30_522 + term];
            assert!(logit.is_finite());
            if *active == 1 {
                maximum = maximum.max(f64::from(logit).max(0.0).ln_1p());
            }
        }
        if maximum > 0.0 {
            output.push(cognivium_index_api::sparse::SparseEntry {
                term_id: term as u32,
                weight: maximum as f32,
            });
        }
    }
    output
}

pub(super) fn compare(
    left: &[cognivium_index_api::sparse::SparseEntry],
    right: &[cognivium_index_api::sparse::SparseEntry],
    tolerance: f32,
) {
    assert_eq!(left.len(), right.len(), "sparse support changed");
    for (left, right) in left.iter().zip(right) {
        assert_eq!(left.term_id, right.term_id);
        assert!(
            (left.weight - right.weight).abs() <= tolerance,
            "weight mismatch: {left:?} / {right:?}"
        );
    }
}
