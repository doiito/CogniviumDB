//! Optional, producer-neutral document projection reuse under a shared ledger.
//! Callers still admit `estimate_memory` for transient work and returned values;
//! this decorator separately owns all resident cache reservations.

mod config;
mod entry;
mod metrics;

use std::fmt;
use std::sync::Arc;

use cognivium_common::cache::{BoundedCache, Cached};
use cognivium_common::{
    MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_index_api::memory::{MemoryEstimator, checked_add, to_usize};
use cognivium_index_api::sparse::{
    SparseEmbedding, SparseEmbeddingLimits, SparseEmbeddingProducer, SparseEmbeddingRequest,
    SparseInferenceShape, SparseInputRole, SparseMemoryEstimate, SparseModelIdentity,
};

pub use config::DocumentReuseConfig;
use entry::DocumentValue;
pub use metrics::DocumentReuseSnapshot;
use metrics::{Metrics, increment};

struct DocumentCache {
    cache: BoundedCache<[u8; 32], DocumentValue>,
    identity: SparseModelIdentity,
    limits: SparseEmbeddingLimits,
    metrics: Metrics,
    _owner: MemoryReservation,
}

/// Reuses only explicitly reusable Document projections. Query is never cached.
pub struct DocumentReuseProducer {
    inner: Arc<dyn SparseEmbeddingProducer>,
    state: Option<DocumentCache>,
}

impl fmt::Debug for DocumentReuseProducer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DocumentReuseProducer")
            .field("enabled", &self.state.is_some())
            .finish_non_exhaustive()
    }
}

impl DocumentReuseProducer {
    pub fn new(
        inner: Arc<dyn SparseEmbeddingProducer>,
        config: DocumentReuseConfig,
        memory: SharedMemoryBudget,
    ) -> Result<Self> {
        let config = config.validate()?;
        if !config.enabled() {
            return Ok(Self { inner, state: None });
        }
        if !inner.supports_document_reuse() {
            return Err(error("producer does not permit document projection reuse"));
        }
        if memory.usage().limit != to_usize(config.memory_hard_bytes)? {
            return Err(error(
                "document reuse child limit does not match configuration",
            ));
        }
        inner.identity().validate()?;
        let limits = inner.limits().validate(inner.identity().vocabulary_size)?;
        // Reserve the wrapper, identity clone, common cache shared control,
        // mutex/tree headers and reservation-owner allocations before cloning.
        let owner_bytes = checked_add(
            inner.identity().cloned_memory_bytes()?,
            size_of::<Self>() as u64 + 1_024,
        )?;
        let owner = memory.reserve(to_usize(owner_bytes)?)?;
        let state = DocumentCache {
            cache: BoundedCache::with_budget(config.maximum_entries as usize, memory),
            identity: inner.identity().clone(),
            limits,
            metrics: Metrics::default(),
            _owner: owner,
        };
        Ok(Self {
            inner,
            state: Some(state),
        })
    }

    /// Concurrent counters are advisory, not an atomic cross-field receipt.
    pub fn snapshot(&self) -> Result<DocumentReuseSnapshot> {
        self.state.as_ref().map_or_else(
            || Ok(DocumentReuseSnapshot::default()),
            |state| Ok(state.metrics.snapshot(state.cache.usage()?)),
        )
    }

    pub fn clear(&self) -> Result<()> {
        self.state
            .as_ref()
            .map_or(Ok(()), |state| state.cache.clear())
    }

    fn check_binding(&self, state: &DocumentCache) -> Result<()> {
        if !self.inner.supports_document_reuse()
            || self.inner.identity() != &state.identity
            || self.inner.limits() != state.limits
        {
            return Err(error("document reuse producer identity or limits changed"));
        }
        Ok(())
    }

    fn cached_batch(
        &self,
        state: &DocumentCache,
        requests: &[SparseEmbeddingRequest<'_>],
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseEmbedding>> {
        self.check_binding(state)?;
        budget.check_deadline()?;
        if requests.is_empty()
            || requests.len() > usize::from(state.limits.maximum_batch_size)
            || requests
                .iter()
                .any(|r| r.text.len() > state.limits.maximum_input_bytes as usize)
        {
            // Preserve the underlying producer's original admission error.
            return self.inner.embed_batch(requests, budget);
        }
        let mut slots = reserved_vec(requests.len())?;
        let mut missing = reserved_vec(requests.len())?;
        let mut indices = reserved_vec(requests.len())?;
        for (index, request) in requests.iter().enumerate() {
            budget.check_deadline()?;
            let hit = if request.role == SparseInputRole::Document {
                state.lookup(request.text)
            } else {
                None
            };
            if let Some(value) = hit {
                budget.consume_candidates(value.embedding.entries.len())?;
                slots.push(Some(entry::clone_embedding(&value.embedding)?));
                increment(&state.metrics.hits);
            } else {
                slots.push(None);
                missing.push(*request);
                indices.push(index);
                if request.role == SparseInputRole::Document {
                    increment(&state.metrics.misses);
                }
            }
        }
        if !missing.is_empty() {
            let produced = self.inner.embed_batch(&missing, budget)?;
            self.check_binding(state)?;
            if produced.len() != missing.len() {
                return Err(error(
                    "document reuse producer returned an invalid batch length",
                ));
            }
            // Validate the ENTIRE batch before any value becomes reusable.
            for (request, embedding) in missing.iter().zip(&produced) {
                validate_output(request.text, embedding, state)?;
            }
            budget.check_deadline()?;
            for ((request, index), embedding) in missing.iter().zip(indices).zip(produced) {
                if request.role == SparseInputRole::Document {
                    state.insert(request.text, &embedding);
                }
                slots[index] = Some(embedding);
            }
        }
        let mut output = reserved_vec(requests.len())?;
        for slot in slots {
            output.push(slot.ok_or_else(|| error("document reuse output slot is absent"))?);
        }
        self.check_binding(state)?;
        budget.check_deadline()?;
        Ok(output)
    }
}

impl DocumentCache {
    fn lookup(&self, text: &str) -> Option<Arc<Cached<DocumentValue>>> {
        match self.cache.get(&entry::key(text)) {
            Ok(Some(value)) if value.text != text => {
                increment(&self.metrics.collisions);
                None
            }
            Ok(Some(value)) if validate_output(text, &value.embedding, self).is_err() => {
                increment(&self.metrics.errors);
                None
            }
            Ok(value) => value,
            Err(_) => {
                increment(&self.metrics.errors);
                None
            }
        }
    }

    fn insert(&self, text: &str, embedding: &SparseEmbedding) {
        let result = entry::heap_bytes(text, embedding).and_then(|bytes| {
            self.cache.get_or_load(entry::key(text), bytes, || {
                DocumentValue::copy_from(text, embedding)
            })
        });
        // Admission bypass is normal. Never replace a fresh result with a
        // concurrent insertion or digest collision returned by get_or_load.
        if result.is_err() {
            increment(&self.metrics.errors);
        }
    }
}

impl SparseEmbeddingProducer for DocumentReuseProducer {
    fn identity(&self) -> &SparseModelIdentity {
        self.state
            .as_ref()
            .map_or_else(|| self.inner.identity(), |state| &state.identity)
    }

    fn limits(&self) -> SparseEmbeddingLimits {
        self.state
            .as_ref()
            .map_or_else(|| self.inner.limits(), |state| state.limits)
    }

    fn supports_document_reuse(&self) -> bool {
        self.inner.supports_document_reuse()
    }

    fn estimate_memory(&self, shape: SparseInferenceShape) -> Result<SparseMemoryEstimate> {
        let mut estimate = self.inner.estimate_memory(shape)?;
        if let Some(state) = &self.state {
            self.check_binding(state)?;
            if shape.batch_size == 0
                || shape.batch_size > u64::from(state.limits.maximum_batch_size)
            {
                return Err(error("document reuse estimate batch exceeds contract"));
            }
            let mut extra = MemoryEstimator::new();
            for slot_bytes in [
                size_of::<Option<SparseEmbedding>>(),
                size_of::<SparseEmbeddingRequest<'_>>(),
                size_of::<usize>(),
                size_of::<SparseEmbedding>(),
            ] {
                extra.add_vec_capacity(to_usize(shape.batch_size)?, slot_bytes as u64)?;
            }
            extra.add(512)?;
            estimate.transient_bytes = checked_add(estimate.transient_bytes, extra.bytes())?;
            estimate.checked_total()?;
        }
        Ok(estimate)
    }

    fn embed(
        &self,
        request: SparseEmbeddingRequest<'_>,
        budget: &mut ResourceBudget,
    ) -> Result<SparseEmbedding> {
        if self.state.is_none() || request.role == SparseInputRole::Query {
            if let Some(state) = &self.state {
                self.check_binding(state)?;
            }
            return self.inner.embed(request, budget);
        }
        self.embed_batch(&[request], budget)?
            .pop()
            .ok_or_else(|| error("document reuse producer returned no output"))
    }

    fn embed_batch(
        &self,
        requests: &[SparseEmbeddingRequest<'_>],
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseEmbedding>> {
        match &self.state {
            Some(state) => self.cached_batch(state, requests, budget),
            None => self.inner.embed_batch(requests, budget),
        }
    }
}

fn validate_output(text: &str, embedding: &SparseEmbedding, state: &DocumentCache) -> Result<()> {
    embedding.validate(&state.identity, state.limits)?;
    if embedding.usage.input_bytes != text.len() as u64 {
        return Err(error(
            "document reuse output input usage differs from request",
        ));
    }
    Ok(())
}

fn reserved_vec<T>(len: usize) -> Result<Vec<T>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(len)
        .map_err(|_| error("document reuse batch allocation failed"))?;
    Ok(values)
}

fn error(message: &str) -> StableError {
    StableError::new("SPARSE_DOCUMENT_REUSE", message)
}

#[cfg(test)]
mod tests;
