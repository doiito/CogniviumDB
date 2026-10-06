use super::generation_source::{BatchPlan, SparseAuthoritySource};
use super::tests::{FixtureProducer, claim};
use super::*;
use cognivium_common::{Deadline, StableError};
use cognivium_index_api::IndexDeltaSource;
use cognivium_index_api::sparse::{
    SparseEmbeddingLimits, SparseMemoryEstimate, SparseModelIdentity,
};
use std::time::Duration;

fn state(records: usize) -> State {
    let mut state = State {
        commit_seq: 10,
        ..State::default()
    };
    for index in 0..records {
        let id = format!("claim:{index}");
        let mut value = claim(&id, "tenant-a", ClaimStatus::Verified, 7);
        value.text = "text ".repeat(index + 1);
        state.knowledge.claims.insert(id, value);
    }
    state
}

fn budget() -> ResourceBudget {
    ResourceBudget::new(100, 0, Deadline::after(Duration::from_secs(60)))
}

fn source<'a>(
    state: &'a State,
    producer: Arc<dyn SparseEmbeddingProducer>,
    memory: &SharedMemoryBudget,
) -> cognivium_common::Result<SparseAuthoritySource<'a>> {
    let shape = sparse_authority_shape(state, producer.limits().maximum_non_zero).unwrap();
    SparseAuthoritySource::new(state, shape, producer, memory, budget())
}

#[test]
fn generation_batches_match_scalar_oracle_and_release_parent_charge() {
    let mut state = state(5);
    state.knowledge.claims.insert(
        "ignored".into(),
        claim("ignored", "tenant-a", ClaimStatus::Rejected, 9),
    );
    state.knowledge.claims.get_mut("claim:1").unwrap().status = ClaimStatus::Contested;
    let producer = Arc::new(FixtureProducer::new());
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let child = parent.child(1024 * 1024);
    let mut source = source(&state, producer.clone(), &child).unwrap();
    assert!(
        producer.observed_batches.lock().unwrap().is_empty(),
        "constructor must not infer"
    );
    assert!(parent.usage().used > 0);
    assert_eq!(parent.usage().used, child.usage().used);
    let mut actual = Vec::new();
    while let Some(document) = source.next_sparse().unwrap() {
        actual.push(document);
    }
    assert!(source.next_sparse().unwrap().is_none());
    assert_eq!(*producer.observed_batches.lock().unwrap(), vec![2, 2, 1]);
    actual.sort_by(|a, b| a.key.cmp(&b.key));
    let oracle = project_claim_documents(
        &state,
        &FixtureProducer::new(),
        &SharedMemoryBudget::new(1024 * 1024),
        &mut budget(),
    )
    .unwrap();
    assert_eq!(actual, oracle.documents());
    drop(source);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(child.usage().used, 0);
}

#[test]
fn generation_admits_largest_static_batch_and_rejects_parent_contention() {
    let state = state(3);
    let producer = Arc::new(FixtureProducer::new());
    let shape = sparse_authority_shape(&state, 2).unwrap();
    let two = BatchPlan::select(shape, producer.as_ref(), usize::MAX, &budget()).unwrap();
    assert_eq!(two.batch_size, 2);
    let one = BatchPlan::select(shape, producer.as_ref(), two.peak_bytes - 1, &budget()).unwrap();
    assert_eq!(one.batch_size, 1);
    assert!(one.peak_bytes < two.peak_bytes);
    assert!(BatchPlan::select(shape, producer.as_ref(), one.peak_bytes - 1, &budget()).is_err());
    let memory = SharedMemoryBudget::new(one.peak_bytes);
    let mut single = source(&state, producer.clone(), &memory).unwrap();
    while single.next_sparse().unwrap().is_some() {}
    assert_eq!(*producer.observed_batches.lock().unwrap(), vec![1, 1, 1]);
    drop(single);
    assert_eq!(memory.usage().used, 0);

    let producer = Arc::new(FixtureProducer::new());
    let parent = SharedMemoryBudget::new(two.peak_bytes);
    let child = parent.child(two.peak_bytes);
    let competing = parent.reserve(1).unwrap();
    assert_eq!(
        source(&state, producer.clone(), &child).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert!(producer.observed_batches.lock().unwrap().is_empty());
    assert_eq!(child.usage().used, 0);
    assert_eq!(parent.usage().used, 1);
    drop(competing);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn empty_generation_does_not_allocate_or_infer() {
    let state = state(0);
    let producer = Arc::new(FixtureProducer::new());
    let memory = SharedMemoryBudget::new(0);
    let mut source = source(&state, producer.clone(), &memory).unwrap();
    assert!(source.next_sparse().unwrap().is_none());
    assert_eq!(memory.usage().peak, 0);
    assert!(producer.observed_batches.lock().unwrap().is_empty());
}

#[test]
fn invalid_text_key_and_snapshot_fail_before_inference() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let producer = Arc::new(FixtureProducer::new());
    let mut too_long = state(1);
    too_long.knowledge.claims.get_mut("claim:0").unwrap().text = "x".repeat(1025);
    assert!(source(&too_long, producer.clone(), &memory).is_err());
    for invalid_key in [true, false] {
        let mut state = state(1);
        let claim = state.knowledge.claims.get_mut("claim:0").unwrap();
        if invalid_key {
            claim.tenant_id.clear();
        } else {
            claim.system_from = 11;
        }
        let mut source = source(&state, producer.clone(), &memory).unwrap();
        assert!(source.next_sparse().is_err());
        assert!(source.next_sparse().is_err());
    }
    assert!(producer.observed_batches.lock().unwrap().is_empty());
    assert_eq!(memory.usage().used, 0);
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    Length,
    Identity,
    Usage,
    Entry,
    Error,
    EstimateOverflow,
}

#[derive(Debug)]
struct FaultProducer {
    inner: FixtureProducer,
    fault: Fault,
}

impl SparseEmbeddingProducer for FaultProducer {
    fn identity(&self) -> &SparseModelIdentity {
        self.inner.identity()
    }
    fn limits(&self) -> SparseEmbeddingLimits {
        self.inner.limits()
    }
    fn estimate_memory(
        &self,
        shape: SparseInferenceShape,
    ) -> cognivium_common::Result<SparseMemoryEstimate> {
        if matches!(self.fault, Fault::EstimateOverflow) {
            Ok(SparseMemoryEstimate {
                transient_bytes: u64::MAX,
                output_bytes: 1,
            })
        } else {
            self.inner.estimate_memory(shape)
        }
    }
    fn embed(
        &self,
        request: SparseEmbeddingRequest<'_>,
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<SparseEmbedding> {
        self.inner.embed(request, budget)
    }
    fn embed_batch(
        &self,
        requests: &[SparseEmbeddingRequest<'_>],
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<Vec<SparseEmbedding>> {
        let mut embeddings = self.inner.embed_batch(requests, budget)?;
        match self.fault {
            Fault::Length => {
                embeddings.pop();
            }
            Fault::Identity => {
                embeddings.last_mut().unwrap().identity.revision = "wrong".into();
            }
            Fault::Usage => {
                embeddings.last_mut().unwrap().usage.input_bytes = 0;
            }
            Fault::Entry => {
                embeddings.last_mut().unwrap().entries[0].weight = f32::NAN;
            }
            Fault::Error => {
                return Err(StableError::new("FIXTURE_ERROR", "inference failure"));
            }
            Fault::EstimateOverflow => unreachable!(),
        }
        Ok(embeddings)
    }
}

#[test]
fn bad_batch_never_exposes_valid_prefix_or_retries_failed_input() {
    let state = state(5);
    for fault in [
        Fault::Length,
        Fault::Identity,
        Fault::Usage,
        Fault::Entry,
        Fault::Error,
    ] {
        let producer = Arc::new(FaultProducer {
            inner: FixtureProducer::new(),
            fault,
        });
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut source = source(&state, producer.clone(), &memory).unwrap();
        assert!(
            source.next_sparse().is_err(),
            "fault {fault:?} exposed a record"
        );
        assert!(source.next_sparse().is_err());
        assert_eq!(*producer.inner.observed_batches.lock().unwrap(), vec![2]);
        drop(source);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn overflow_and_exhausted_work_reject_without_partial_results() {
    let state = state(3);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let overflowing = Arc::new(FaultProducer {
        inner: FixtureProducer::new(),
        fault: Fault::EstimateOverflow,
    });
    assert!(source(&state, overflowing.clone(), &memory).is_err());
    assert!(
        overflowing
            .inner
            .observed_batches
            .lock()
            .unwrap()
            .is_empty()
    );
    let producer = Arc::new(FixtureProducer::new());
    let shape = sparse_authority_shape(&state, 2).unwrap();
    let mut source = SparseAuthoritySource::new(
        &state,
        shape,
        producer.clone(),
        &memory,
        ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(60))),
    )
    .unwrap();
    assert!(source.next_sparse().is_err());
    assert!(source.next_sparse().is_err());
    assert_eq!(*producer.observed_batches.lock().unwrap(), vec![2]);
    drop(source);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expired_generation_rejects_even_empty_source_without_new_deadline() {
    let state = state(0);
    let producer = Arc::new(FixtureProducer::new());
    let shape = sparse_authority_shape(&state, 2).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let expired = ResourceBudget::new(100, 0, Deadline::after(Duration::ZERO));
    assert_eq!(
        SparseAuthoritySource::new(&state, shape, producer.clone(), &memory, expired)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert!(producer.observed_batches.lock().unwrap().is_empty());
    assert_eq!(memory.usage().used, 0);
}
