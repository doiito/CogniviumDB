//! Bounded authority batches; artifact ordering/publication belongs to the builder.

use std::collections::hash_map::Values;
use std::mem::size_of;
use std::sync::Arc;

use cognivium_common::{
    MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_index_api::memory::{MemoryEstimator, checked_add, checked_mul, to_usize};
use cognivium_index_api::sparse::{
    SparseDocument, SparseDocumentKey, SparseEmbeddingProducer, SparseEmbeddingRequest,
    SparseInferenceShape, SparseInputRole,
};
use cognivium_index_api::{ExternalBuildSourceShape, IndexDelta, IndexDeltaSource};
use cognivium_types::CommitSeq;

use super::{Claim, State, eligible, mutation_key, projection_input};

#[derive(Debug, Clone, Copy)]
pub(super) struct BatchPlan {
    pub batch_size: usize,
    pub peak_bytes: usize,
}

impl BatchPlan {
    pub(super) fn select(
        shape: ExternalBuildSourceShape,
        producer: &dyn SparseEmbeddingProducer,
        memory_limit: usize,
        budget: &ResourceBudget,
    ) -> Result<Self> {
        budget.check_deadline()?;
        shape.validate()?;
        producer.identity().validate()?;
        let limits = producer
            .limits()
            .validate(producer.identity().vocabulary_size)?;
        if shape.maximum_text_bytes > u64::from(limits.maximum_input_bytes) {
            return Err(contract("claim text exceeds the model input limit"));
        }
        if shape.maximum_records == 0 {
            return Ok(Self {
                batch_size: 0,
                peak_bytes: 0,
            });
        }
        let maximum = shape
            .maximum_records
            .min(u64::from(limits.maximum_batch_size));
        for batch_size in (1..=maximum).rev() {
            budget.check_deadline()?;
            let input_bytes = checked_mul(shape.maximum_text_bytes, batch_size)?;
            let inference = producer.estimate_memory(SparseInferenceShape {
                input_bytes,
                token_upper_bound: checked_mul(u64::from(limits.maximum_tokens), batch_size)?,
                batch_size,
            })?;
            let mut estimate = MemoryEstimator::new();
            estimate.add(inference.checked_total()?)?;
            // All keys, texts, requests, returned embeddings and document containers can
            // coexist. The full record bound also covers key/text/entry payloads. An
            // extra record covers the builder's previous result during the next pull.
            let owned_record = checked_add(
                shape.maximum_record_bytes,
                checked_add(
                    producer.identity().cloned_memory_bytes()?,
                    super::DOCUMENT_OWNERSHIP_OVERHEAD_BYTES,
                )?,
            )?;
            estimate.add_product(checked_add(batch_size, 1)?, owned_record)?;
            let count = to_usize(batch_size)?;
            for element in [
                size_of::<(SparseDocumentKey, CommitSeq)>(),
                size_of::<String>(),
                size_of::<SparseEmbeddingRequest<'static>>(),
                size_of::<SparseDocument>(),
            ] {
                estimate.add_vec_capacity(count, element as u64)?;
            }
            // claim_search_text briefly owns an object rendering as well as its output.
            estimate.add_allocation(shape.maximum_text_bytes)?;
            let peak_bytes = to_usize(estimate.bytes())?;
            if peak_bytes <= memory_limit {
                return Ok(Self {
                    batch_size: count,
                    peak_bytes,
                });
            }
        }
        Err(StableError::new(
            "MEMORY_BUDGET_EXCEEDED",
            "sparse generation cannot admit even one inference record",
        ))
    }
}

#[derive(Debug)]
pub(super) struct SparseAuthoritySource<'a> {
    shape: ExternalBuildSourceShape,
    claims: Values<'a, String, Claim>,
    producer: Arc<dyn SparseEmbeddingProducer>,
    budget: ResourceBudget,
    plan: BatchPlan,
    pending: std::vec::IntoIter<SparseDocument>,
    consumed: u64,
    failed: bool,
    _memory: MemoryReservation,
}

impl<'a> SparseAuthoritySource<'a> {
    pub(super) fn new(
        state: &'a State,
        shape: ExternalBuildSourceShape,
        producer: Arc<dyn SparseEmbeddingProducer>,
        memory: &SharedMemoryBudget,
        budget: ResourceBudget,
    ) -> Result<Self> {
        let plan = BatchPlan::select(shape, producer.as_ref(), memory.usage().limit, &budget)?;
        // Admission is atomic in the shared parent, not inferred from a free-memory snapshot.
        let reservation = memory.reserve(plan.peak_bytes)?;
        Ok(Self {
            shape,
            claims: state.knowledge.claims.values(),
            producer,
            budget,
            plan,
            pending: Vec::new().into_iter(),
            consumed: 0,
            failed: false,
            _memory: reservation,
        })
    }

    fn pull(&mut self) -> Result<Option<SparseDocument>> {
        self.budget.check_deadline()?;
        if let Some(document) = self.pending.next() {
            return Ok(Some(document));
        }
        // Drop the exhausted allocation before admitting another full batch.
        self.pending = Vec::new().into_iter();
        if self.plan.batch_size == 0 || self.consumed == self.shape.maximum_records {
            return Ok(None);
        }
        let mut keys = batch_vec(self.plan.batch_size)?;
        let mut texts = batch_vec(self.plan.batch_size)?;
        for claim in self.claims.by_ref() {
            self.budget.check_deadline()?;
            if !eligible(claim) {
                continue;
            }
            if claim.system_from > self.shape.snapshot.0 {
                return Err(contract("sparse source commit exceeds its snapshot"));
            }
            let key = mutation_key(claim).map_err(|_| contract("invalid sparse source key"))?;
            let text = projection_input(claim, self.producer.as_ref())
                .map_err(|_| contract("invalid sparse source text"))?;
            if text.len() as u64 > self.shape.maximum_text_bytes {
                return Err(contract("sparse source text exceeds its planned shape"));
            }
            keys.push((key, CommitSeq(claim.system_from)));
            texts.push(text);
            if texts.len() == self.plan.batch_size {
                break;
            }
        }
        if texts.is_empty() {
            return Err(contract(
                "sparse authority ended before its planned record count",
            ));
        }
        let next_consumed = checked_add(self.consumed, texts.len() as u64)?;
        if next_consumed > self.shape.maximum_records {
            return Err(contract(
                "sparse authority exceeds its planned record count",
            ));
        }
        let mut requests = batch_vec(texts.len())?;
        requests.extend(texts.iter().map(|text| SparseEmbeddingRequest {
            role: SparseInputRole::Document,
            text,
        }));
        let embeddings = self.producer.embed_batch(&requests, &mut self.budget)?;
        self.budget.check_deadline()?;
        if embeddings.len() != keys.len() {
            return Err(contract("sparse producer returned the wrong batch length"));
        }
        // Validate the entire batch before exposing even the first record.
        for (embedding, text) in embeddings.iter().zip(&texts) {
            embedding.validate(self.producer.identity(), self.producer.limits())?;
            if embedding.usage.input_bytes != text.len() as u64 {
                return Err(contract("sparse producer returned mismatched input usage"));
            }
        }
        let mut documents = batch_vec(keys.len())?;
        documents.extend(keys.into_iter().zip(embeddings).map(
            |((key, source_commit), embedding)| SparseDocument {
                key,
                source_commit,
                embedding,
            },
        ));
        self.consumed = next_consumed;
        self.pending = documents.into_iter();
        self.budget.check_deadline()?;
        Ok(self.pending.next())
    }
}

impl IndexDeltaSource for SparseAuthoritySource<'_> {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Err(StableError::new(
            "UNSUPPORTED_EXTERNAL_SOURCE",
            "claim-sparse authority source cannot emit generic deltas",
        ))
    }

    fn next_sparse(&mut self) -> Result<Option<SparseDocument>> {
        if self.failed {
            return Err(contract(
                "sparse authority source cannot resume after failure",
            ));
        }
        let result = self.pull();
        if result.is_err() {
            self.failed = true;
            self.pending = Vec::new().into_iter();
        }
        result
    }
}

fn batch_vec<T>(capacity: usize) -> Result<Vec<T>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(capacity)
        .map_err(|_| contract("sparse source batch allocation failed"))?;
    Ok(values)
}

fn contract(message: &'static str) -> StableError {
    StableError::new("SPARSE_PROJECTION_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{FixtureProducer, claim};
    use super::*;
    use crate::model::ClaimStatus;
    use cognivium_common::Deadline;
    use std::time::Duration;

    #[test]
    fn buffered_output_and_eof_still_check_original_deadline() {
        let mut state = State {
            commit_seq: 10,
            ..State::default()
        };
        for id in ["a", "b"] {
            state
                .knowledge
                .claims
                .insert(id.into(), claim(id, "tenant", ClaimStatus::Verified, 7));
        }
        let producer = Arc::new(FixtureProducer::new());
        let shape = super::super::sparse_authority_shape(&state, 2).unwrap();
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut source = SparseAuthoritySource::new(
            &state,
            shape,
            producer.clone(),
            &memory,
            ResourceBudget::new(10, 0, Deadline::after(Duration::from_secs(60))),
        )
        .unwrap();
        assert!(source.next_sparse().unwrap().is_some());
        assert_eq!(source.pending.len(), 1);
        // Deterministic expiry of this private account, not a scheduler-sensitive sleep.
        source.budget = ResourceBudget::new(10, 0, Deadline::after(Duration::ZERO));
        assert_eq!(source.next_sparse().unwrap_err().code, "DEADLINE_EXCEEDED");
        assert_eq!(source.pending.len(), 0);
        assert!(source.next_sparse().is_err());
        assert_eq!(*producer.observed_batches.lock().unwrap(), vec![2]);
        drop(source);
        assert_eq!(memory.usage().used, 0);

        let mut source = SparseAuthoritySource::new(
            &state,
            shape,
            producer.clone(),
            &memory,
            ResourceBudget::new(10, 0, Deadline::after(Duration::from_secs(60))),
        )
        .unwrap();
        assert!(source.next_sparse().unwrap().is_some());
        assert!(source.next_sparse().unwrap().is_some());
        source.budget = ResourceBudget::new(10, 0, Deadline::after(Duration::ZERO));
        assert_eq!(source.next_sparse().unwrap_err().code, "DEADLINE_EXCEEDED");
        assert_eq!(*producer.observed_batches.lock().unwrap(), vec![2, 2]);
        drop(source);
        assert_eq!(memory.usage().used, 0);
    }
}
