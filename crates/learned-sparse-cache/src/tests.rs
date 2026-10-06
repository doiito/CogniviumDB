use super::*;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::sparse::{SparseEntry, SparseInferenceUsage, SparseOutputTransform};
use cognivium_types::ProviderId;

#[path = "tests/resources.rs"]
mod resources;

#[derive(Debug)]
struct Producer {
    identities: [SparseModelIdentity; 2],
    identity_index: AtomicUsize,
    drift_limits: AtomicBool,
    reusable: AtomicBool,
    calls: AtomicUsize,
    batches: AtomicUsize,
    invalid_output: AtomicBool,
    wrong_usage: AtomicBool,
    short_batch: AtomicBool,
    fail: AtomicBool,
    barrier: Option<Arc<Barrier>>,
}

impl Producer {
    fn new() -> Self {
        let identity = SparseModelIdentity {
            provider_id: ProviderId::parse("fixture.sparse.reusable").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture-v1".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocabulary"),
            pipeline_digest: Digest::blake3(b"pipeline"),
            vocabulary_size: 64,
            output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
        };
        let mut changed = identity.clone();
        changed.pipeline_digest = Digest::blake3(b"other-pipeline");
        Self {
            identities: [identity, changed],
            identity_index: AtomicUsize::new(0),
            drift_limits: AtomicBool::new(false),
            reusable: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
            batches: AtomicUsize::new(0),
            invalid_output: AtomicBool::new(false),
            wrong_usage: AtomicBool::new(false),
            short_batch: AtomicBool::new(false),
            fail: AtomicBool::new(false),
            barrier: None,
        }
    }
}

impl SparseEmbeddingProducer for Producer {
    fn identity(&self) -> &SparseModelIdentity {
        &self.identities[self.identity_index.load(Ordering::Relaxed)]
    }

    fn limits(&self) -> SparseEmbeddingLimits {
        SparseEmbeddingLimits {
            maximum_input_bytes: 1_024,
            maximum_tokens: if self.drift_limits.load(Ordering::Relaxed) {
                16
            } else {
                32
            },
            maximum_batch_size: 8,
            maximum_non_zero: 64,
        }
    }

    fn supports_document_reuse(&self) -> bool {
        self.reusable.load(Ordering::Relaxed)
    }

    fn estimate_memory(&self, _: SparseInferenceShape) -> Result<SparseMemoryEstimate> {
        Ok(SparseMemoryEstimate {
            transient_bytes: 4_096,
            output_bytes: 8_192,
        })
    }

    fn embed(
        &self,
        request: SparseEmbeddingRequest<'_>,
        budget: &mut ResourceBudget,
    ) -> Result<SparseEmbedding> {
        budget.check_deadline()?;
        if request.text.len() > self.limits().maximum_input_bytes as usize {
            return Err(StableError::new("FIXTURE_INPUT", "input too long"));
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(barrier) = &self.barrier {
            barrier.wait();
        }
        if self.fail.load(Ordering::Relaxed) {
            return Err(StableError {
                code: "FIXTURE_MODEL".into(),
                message: "private failure".into(),
                retryable: true,
            });
        }
        budget.consume_candidates(1)?;
        let term_id = request.text.bytes().map(u32::from).sum::<u32>() % 64;
        let weight = if self.invalid_output.load(Ordering::Relaxed) && request.text == "bad" {
            f32::NAN
        } else {
            request.text.len() as f32
                + if request.role == SparseInputRole::Document {
                    1.0
                } else {
                    10.0
                }
        };
        Ok(SparseEmbedding {
            identity: self.identity().clone(),
            entries: vec![SparseEntry { term_id, weight }],
            usage: SparseInferenceUsage {
                input_bytes: if self.wrong_usage.load(Ordering::Relaxed) {
                    0
                } else {
                    request.text.len() as u64
                },
                token_count: 2,
                output_non_zero: 1,
            },
        })
    }

    fn embed_batch(
        &self,
        requests: &[SparseEmbeddingRequest<'_>],
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseEmbedding>> {
        self.batches.fetch_add(1, Ordering::Relaxed);
        if requests.is_empty() || requests.len() > usize::from(self.limits().maximum_batch_size) {
            return Err(StableError::new("FIXTURE_BATCH", "bad batch"));
        }
        let mut values = requests
            .iter()
            .map(|r| self.embed(*r, budget))
            .collect::<Result<Vec<_>>>()?;
        if self.short_batch.load(Ordering::Relaxed) {
            values.pop();
        }
        Ok(values)
    }
}

fn config() -> DocumentReuseConfig {
    DocumentReuseConfig {
        maximum_entries: 8,
        memory_hard_bytes: 1_048_576,
    }
}

fn budget() -> ResourceBudget {
    ResourceBudget::new(10_000, 1_000, Deadline::after(Duration::from_secs(30)))
}

fn document(text: &str) -> SparseEmbeddingRequest<'_> {
    SparseEmbeddingRequest {
        role: SparseInputRole::Document,
        text,
    }
}

fn fixture() -> (Arc<Producer>, DocumentReuseProducer, SharedMemoryBudget) {
    let producer = Arc::new(Producer::new());
    let memory = SharedMemoryBudget::new(config().memory_hard_bytes as usize);
    let wrapper = DocumentReuseProducer::new(producer.clone(), config(), memory.clone()).unwrap();
    (producer, wrapper, memory)
}

#[test]
fn miss_then_hit_preserves_output_usage_and_work_accounting() {
    let (producer, wrapper, _) = fixture();
    let mut allowance = budget();
    let initial = allowance.remaining_candidates();
    let first = wrapper.embed(document("same"), &mut allowance).unwrap();
    let second = wrapper.embed(document("same"), &mut allowance).unwrap();
    assert_eq!(first, second);
    assert_eq!(allowance.remaining_candidates(), initial - 2);
    assert_eq!(producer.calls.load(Ordering::Relaxed), 1);
    let usage = wrapper.snapshot().unwrap();
    assert_eq!(
        (
            usage.document_hits,
            usage.document_misses,
            usage.cache.entries
        ),
        (1, 1, 1)
    );
}

#[test]
fn mixed_batch_retains_order_and_queries_always_infer() {
    let (producer, wrapper, _) = fixture();
    wrapper.embed(document("warm"), &mut budget()).unwrap();
    let query = SparseEmbeddingRequest {
        role: SparseInputRole::Query,
        text: "warm",
    };
    let requests = [document("new"), document("warm"), query, document("tail")];
    let output = wrapper.embed_batch(&requests, &mut budget()).unwrap();
    let reference = Producer::new()
        .embed_batch(&requests, &mut budget())
        .unwrap();
    assert_eq!(output, reference);
    assert_eq!(producer.calls.load(Ordering::Relaxed), 4);
    assert_eq!(producer.batches.load(Ordering::Relaxed), 2);
    assert_eq!(wrapper.embed(query, &mut budget()).unwrap(), output[2]);
    wrapper.embed_batch(&[query, query], &mut budget()).unwrap();
    assert_eq!(producer.calls.load(Ordering::Relaxed), 7);
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 3);
}

#[test]
fn disabled_does_not_allocate_bind_or_modify_calls_and_estimates() {
    let producer = Arc::new(Producer::new());
    producer.reusable.store(false, Ordering::Relaxed);
    let memory = SharedMemoryBudget::new(0);
    let wrapper = DocumentReuseProducer::new(
        producer.clone(),
        DocumentReuseConfig::default(),
        memory.clone(),
    )
    .unwrap();
    for _ in 0..2 {
        wrapper.embed(document("repeat"), &mut budget()).unwrap();
    }
    assert_eq!(producer.calls.load(Ordering::Relaxed), 2);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        wrapper.snapshot().unwrap(),
        DocumentReuseSnapshot::default()
    );
    let shape = SparseInferenceShape {
        input_bytes: 6,
        token_upper_bound: 4,
        batch_size: 1,
    };
    assert_eq!(
        wrapper.estimate_memory(shape).unwrap(),
        producer.estimate_memory(shape).unwrap()
    );
}

#[test]
fn capability_is_required_and_identity_limits_drift_fail_closed() {
    for mode in 0..3 {
        let (producer, wrapper, _) = fixture();
        wrapper.embed(document("warm"), &mut budget()).unwrap();
        match mode {
            0 => producer.identity_index.store(1, Ordering::Relaxed),
            1 => producer.drift_limits.store(true, Ordering::Relaxed),
            _ => producer.reusable.store(false, Ordering::Relaxed),
        }
        let failure = wrapper.embed(document("warm"), &mut budget()).unwrap_err();
        assert_eq!(failure.code, "SPARSE_DOCUMENT_REUSE");
        assert_eq!(producer.calls.load(Ordering::Relaxed), 1);
    }
    let producer = Arc::new(Producer::new());
    producer.reusable.store(false, Ordering::Relaxed);
    let memory = SharedMemoryBudget::new(config().memory_hard_bytes as usize);
    assert!(DocumentReuseProducer::new(producer, config(), memory.clone()).is_err());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn hot_values_do_not_bypass_deadline_or_candidate_allowance() {
    let (producer, wrapper, _) = fixture();
    wrapper.embed(document("warm"), &mut budget()).unwrap();
    let mut no_work = ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(30)));
    assert_eq!(
        wrapper
            .embed(document("warm"), &mut no_work)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    let before = wrapper.snapshot().unwrap();
    let mut expired = ResourceBudget::new(10, 0, Deadline::after(Duration::ZERO));
    assert_eq!(
        wrapper
            .embed(document("warm"), &mut expired)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(wrapper.snapshot().unwrap(), before);
    assert_eq!(producer.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn malformed_admission_keeps_original_errors() {
    let (producer, wrapper, _) = fixture();
    assert_eq!(
        wrapper.embed_batch(&[], &mut budget()).unwrap_err().code,
        "FIXTURE_BATCH"
    );
    assert_eq!(
        wrapper
            .embed_batch(&[document("x"); 9], &mut budget())
            .unwrap_err()
            .code,
        "FIXTURE_BATCH"
    );
    let oversized = "x".repeat(1_025);
    assert_eq!(
        wrapper
            .embed(document(&oversized), &mut budget())
            .unwrap_err()
            .code,
        "FIXTURE_INPUT"
    );
    assert_eq!(producer.calls.load(Ordering::Relaxed), 0);
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 0);
}

#[test]
fn whole_invalid_batch_is_rejected_without_partial_cache_admission() {
    let (producer, wrapper, _) = fixture();
    producer.invalid_output.store(true, Ordering::Relaxed);
    assert!(
        wrapper
            .embed_batch(&[document("good"), document("bad")], &mut budget())
            .is_err()
    );
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 0);
    producer.invalid_output.store(false, Ordering::Relaxed);
    producer.wrong_usage.store(true, Ordering::Relaxed);
    assert!(wrapper.embed(document("good"), &mut budget()).is_err());
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 0);
    producer.wrong_usage.store(false, Ordering::Relaxed);
    producer.short_batch.store(true, Ordering::Relaxed);
    assert!(wrapper.embed(document("good"), &mut budget()).is_err());
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 0);
}

#[test]
fn model_failure_is_not_swallowed_or_retried_and_hit_work_is_retained() {
    let (producer, wrapper, _) = fixture();
    wrapper.embed(document("warm"), &mut budget()).unwrap();
    producer.fail.store(true, Ordering::Relaxed);
    let mut allowance = budget();
    let before = allowance.remaining_candidates();
    let failure = wrapper
        .embed_batch(&[document("warm"), document("cold")], &mut allowance)
        .unwrap_err();
    assert_eq!(failure.code, "FIXTURE_MODEL");
    assert!(failure.retryable);
    assert_eq!(failure.message, "private failure");
    assert_eq!(allowance.remaining_candidates(), before - 1);
    assert_eq!(producer.calls.load(Ordering::Relaxed), 2);
    assert_eq!(wrapper.snapshot().unwrap().cache.entries, 1);
}

#[test]
fn collision_cannot_substitute_text_even_on_insert_race() {
    let (producer, wrapper, _) = fixture();
    let wrong = producer
        .embed(document("different"), &mut budget())
        .unwrap();
    let state = wrapper.state.as_ref().unwrap();
    state
        .cache
        .get_or_load(
            entry::key("target"),
            entry::heap_bytes("different", &wrong).unwrap(),
            || DocumentValue::copy_from("different", &wrong),
        )
        .unwrap();
    let result = wrapper.embed(document("target"), &mut budget()).unwrap();
    assert_ne!(result, wrong);
    assert_eq!(result.usage.input_bytes, 6);
    let again = wrapper.embed(document("target"), &mut budget()).unwrap();
    assert_eq!(again, result);
    assert_eq!(wrapper.snapshot().unwrap().digest_collisions, 2);
    assert_eq!(wrapper.snapshot().unwrap().document_hits, 0);
}

#[test]
fn internal_cache_failure_bypasses_without_exposing_private_data() {
    let (producer, wrapper, _) = fixture();
    let state = wrapper.state.as_ref().unwrap();
    let mut corrupt = producer
        .embed(document("private text"), &mut budget())
        .unwrap();
    corrupt.usage.input_bytes = 0;
    state
        .cache
        .get_or_load(
            entry::key("private text"),
            entry::heap_bytes("private text", &corrupt).unwrap(),
            || DocumentValue::copy_from("private text", &corrupt),
        )
        .unwrap();
    let value = wrapper
        .embed(document("private text"), &mut budget())
        .unwrap();
    assert_eq!(value.usage.input_bytes, 12);
    assert_eq!(wrapper.snapshot().unwrap().cache_errors, 1);
    for rendered in [
        format!("{wrapper:?}"),
        serde_json::to_string(&wrapper.snapshot().unwrap()).unwrap(),
        format!("{:?}", state.cache),
    ] {
        assert!(!rendered.contains("private text"));
        assert!(!rendered.contains("fixture.sparse"));
        assert!(!rendered.contains("SparseEntry"));
    }
}

#[test]
fn metrics_saturate_and_input_keys_are_domain_separated() {
    let counter = std::sync::atomic::AtomicU64::new(u64::MAX);
    increment(&counter);
    assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
    assert_ne!(entry::key("abc"), *blake3::hash(b"abc").as_bytes());
    assert_ne!(entry::key("abc"), entry::key("ab\0c"));
    assert_ne!(entry::key(""), entry::key("\0"));
}
