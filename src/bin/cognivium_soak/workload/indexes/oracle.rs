use cognivium_soak_certification::{SoakPlan, WorkloadPlan};
use cogniviumdb::Database;
use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::model::EvidenceBundle;

use super::super::memory_witness::MemoryWitness;
use super::super::query_budget::QueryBudget;
use super::analytics_oracle::{self, GraphAnalyticsExpectation};
use super::graph_oracle::{GraphExpectation, SaturatedGraphProof};
use super::memory_oracle;
use super::memory_query::MemoryIndexExpectation;
use super::memory_temporal_oracle;
use super::resource_oracle::{self, ResourceScalarExpectation};
use super::sparse_oracle::{SparseBinding, SparseQueryProbe};
use crate::window_program::WindowProgram;

use super::super::BusinessWitness;
use super::vector_base_oracle::VectorBaseWitness;
use crate::error::{AppError, Result};
use crate::index_registry::IndexOracle;

const MAXIMUM_ACTIVE_EXPECTATIONS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ActiveIndexExpectation {
    kind: IndexOracle,
    generation: u64,
    base_snapshot: u64,
    delta_watermark: u64,
    fresh: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ActiveIndexExpectations {
    entries: Vec<ActiveIndexExpectation>,
    memory_witness: Option<MemoryWitness>,
    vector_base: Option<VectorBaseWitness>,
    sparse: Option<SparseBinding>,
    graph_budget: Option<QueryBudget>,
}

pub(crate) struct BaseRetrievalEvidence {
    pub response: EvidenceBundle,
    pub saturation: Option<SaturatedGraphProof>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct VectorCounters {
    quantized_queries: u64,
    quantized_code_records: u64,
    quantized_code_pages: u64,
    quantized_code_bytes: u64,
    budget_aborts: u64,
    deadline_aborts: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexQueryProbe {
    vector: Option<VectorCounters>,
    sparse: Option<SparseQueryProbe>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum GraphAnalyticsEvidence {
    NotConfigured,
    Fresh(Vec<cognivium_graph_analytics_api::GraphAnalyticsResponse>),
    Stale {
        generation: u64,
        runtime_watermark: u64,
        trigger_sequence: u64,
    },
}

impl ActiveIndexExpectations {
    pub(super) fn ensure_supported(kind: IndexOracle) -> Result<()> {
        match kind {
            IndexOracle::ClaimFullText
            | IndexOracle::ClaimVector
            | IndexOracle::ClaimGraph
            | IndexOracle::GraphAnalytics
            | IndexOracle::Resource
            | IndexOracle::MemoryFullText
            | IndexOracle::MemoryTemporal
            | IndexOracle::LearnedSparse => Ok(()),
        }
    }

    pub(super) fn new(entries: Vec<(IndexOracle, u64, u64, u64, bool)>) -> Result<Self> {
        if entries.is_empty() || entries.len() > MAXIMUM_ACTIVE_EXPECTATIONS {
            return Err(AppError::corrupt(
                "active index query expectation count is outside its bound",
            ));
        }
        let mut normalized = Vec::with_capacity(entries.len());
        for (kind, generation, base_snapshot, delta_watermark, fresh) in entries {
            Self::ensure_supported(kind)?;
            if generation == 0 {
                return Err(AppError::corrupt(
                    "active index query expectation has generation zero",
                ));
            }
            if delta_watermark < base_snapshot {
                return Err(AppError::corrupt(
                    "active index query expectation watermark regresses below its base",
                ));
            }
            if kind != IndexOracle::GraphAnalytics && !fresh {
                return Err(AppError::corrupt(
                    "only graph analytics may carry a stale active expectation",
                ));
            }
            if normalized
                .iter()
                .any(|entry: &ActiveIndexExpectation| entry.kind == kind)
            {
                return Err(AppError::corrupt(
                    "active index query expectation kind is duplicated",
                ));
            }
            normalized.push(ActiveIndexExpectation {
                kind,
                generation,
                base_snapshot,
                delta_watermark,
                fresh,
            });
        }
        Ok(Self {
            entries: normalized,
            memory_witness: None,
            vector_base: None,
            sparse: None,
            graph_budget: None,
        })
    }

    pub(crate) fn bind_query_plan(
        mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
    ) -> Result<Self> {
        if self
            .entries
            .iter()
            .any(|entry| entry.kind == IndexOracle::ClaimVector)
        {
            self.vector_base = Some(VectorBaseWitness::from_plan(plan, workload)?);
        }
        if self
            .entries
            .iter()
            .any(|entry| entry.kind == IndexOracle::ClaimGraph)
        {
            self.graph_budget = Some(QueryBudget::from_plan(workload)?);
        }
        Ok(self)
    }

    pub(crate) fn bind_sparse_runtime(
        mut self,
        database: &Database,
        document: Option<&LearnedSparseConfigDocument>,
    ) -> Result<Self> {
        if let Some(entry) = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::LearnedSparse)
        {
            self.sparse = Some(SparseBinding::bind(database, entry.generation, document)?);
        }
        Ok(self)
    }

    pub(crate) fn validate_vector_base(
        &self,
        database: &Database,
        workload: &WorkloadPlan,
    ) -> Result<Option<BaseRetrievalEvidence>> {
        let Some(entry) = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::ClaimVector)
        else {
            return Ok(None);
        };
        let sparse = self.sparse_probe(database)?;
        let witness = self
            .vector_base
            .as_ref()
            .ok_or_else(|| AppError::corrupt("vector base oracle has no immutable plan anchor"))?;
        let response = witness.validate(database, workload, entry.generation)?;
        let expected = witness.expected_claim(&response)?;
        let saturation = self.validate_graph(database, &response, witness.tenant(), expected)?;
        if let Some(probe) = sparse {
            self.validate_sparse(database, probe, &response, witness.tenant())?;
        }
        Ok(Some(BaseRetrievalEvidence {
            response,
            saturation,
        }))
    }

    pub(crate) fn bind_memory_window(
        mut self,
        workload: &WorkloadPlan,
        program: &WindowProgram,
    ) -> Result<Self> {
        if self.entries.iter().any(|entry| {
            matches!(
                entry.kind,
                IndexOracle::MemoryFullText | IndexOracle::MemoryTemporal
            )
        }) {
            self.memory_witness = Some(MemoryWitness::from_window(workload, program, 0)?);
        }
        Ok(self)
    }

    pub(crate) fn validate_memory_fulltext(
        &self,
        database: &Database,
        workload: &WorkloadPlan,
        head: u64,
    ) -> Result<Vec<cogniviumdb::model::MemorySearchResponse>> {
        let Some((witness, expectation)) = self.bound_memory(IndexOracle::MemoryFullText)? else {
            return Ok(Vec::new());
        };
        memory_oracle::validate(database, workload, head, witness, expectation)
    }

    pub(crate) fn validate_memory_temporal(
        &self,
        database: &Database,
        workload: &WorkloadPlan,
        head: u64,
    ) -> Result<Vec<cogniviumdb::model::MemorySearchResponse>> {
        let Some((witness, expectation)) = self.bound_memory(IndexOracle::MemoryTemporal)? else {
            return Ok(Vec::new());
        };
        memory_temporal_oracle::validate(database, workload, head, witness, expectation)
    }

    fn bound_memory(
        &self,
        kind: IndexOracle,
    ) -> Result<Option<(&MemoryWitness, MemoryIndexExpectation)>> {
        let Some(entry) = self.entries.iter().find(|entry| entry.kind == kind) else {
            return Ok(None);
        };
        let witness = self.memory_witness.as_ref().ok_or_else(|| {
            AppError::corrupt("Memory index expectation has no immutable witness")
        })?;
        Ok(Some((
            witness,
            MemoryIndexExpectation {
                generation: entry.generation,
                base_snapshot: entry.base_snapshot,
                watermark: entry.delta_watermark,
            },
        )))
    }

    #[cfg(test)]
    pub(crate) fn generation_for(&self, index_id: &str) -> Option<u64> {
        self.entries
            .iter()
            .find_map(|entry| (oracle_index_id(entry.kind) == index_id).then_some(entry.generation))
    }

    pub(crate) fn begin(&self, database: &Database) -> Result<IndexQueryProbe> {
        let metrics = database.metrics()?;
        let mut vector = None;
        for entry in &self.entries {
            match entry.kind {
                IndexOracle::ClaimFullText => {
                    if metrics.claim_index_generation != entry.generation {
                        return Err(AppError::corrupt(
                            "Claim full-text runtime generation differs from the active expectation",
                        ));
                    }
                }
                IndexOracle::ClaimVector => {
                    if metrics.claim_vector_index_generation != entry.generation {
                        return Err(AppError::corrupt(
                            "Claim vector runtime generation differs from the active expectation",
                        ));
                    }
                    let counters = metrics.paged_vector_io;
                    vector = Some(VectorCounters {
                        quantized_queries: counters.quantized_queries,
                        quantized_code_records: counters.quantized_code_records,
                        quantized_code_pages: counters.quantized_code_pages,
                        quantized_code_bytes: counters.quantized_code_bytes,
                        budget_aborts: counters.budget_aborts,
                        deadline_aborts: counters.deadline_aborts,
                    });
                }
                IndexOracle::ClaimGraph => {
                    if metrics.claim_graph_index_generation != entry.generation {
                        return Err(AppError::corrupt(
                            "Claim graph runtime generation differs from the active expectation",
                        ));
                    }
                }
                IndexOracle::GraphAnalytics => {}
                IndexOracle::MemoryFullText => {
                    if metrics.memory_fulltext_index_generation != entry.generation {
                        return Err(AppError::corrupt(
                            "Memory full-text runtime generation differs from the active expectation",
                        ));
                    }
                }
                IndexOracle::MemoryTemporal => {
                    if metrics.memory_temporal_index_generation != entry.generation {
                        return Err(AppError::corrupt(
                            "Memory temporal runtime generation differs from the active expectation",
                        ));
                    }
                }
                IndexOracle::Resource => {
                    if metrics.resource_index_generation != entry.generation {
                        return Err(AppError::corrupt(
                            "Resource Scalar runtime generation differs from the active expectation",
                        ));
                    }
                }
                IndexOracle::LearnedSparse => {}
            }
        }
        Ok(IndexQueryProbe {
            vector,
            sparse: self.sparse_probe(database)?,
        })
    }

    fn sparse_probe(&self, database: &Database) -> Result<Option<SparseQueryProbe>> {
        let Some(entry) = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::LearnedSparse)
        else {
            return Ok(None);
        };
        self.sparse
            .as_ref()
            .ok_or_else(|| AppError::corrupt("sparse oracle has no immutable model binding"))?
            .begin(database, entry.generation, entry.delta_watermark)
            .map(Some)
    }

    fn validate_sparse(
        &self,
        database: &Database,
        before: SparseQueryProbe,
        response: &EvidenceBundle,
        tenant: &str,
    ) -> Result<()> {
        let entry = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::LearnedSparse)
            .ok_or_else(|| AppError::corrupt("sparse probe has no active expectation"))?;
        self.sparse
            .as_ref()
            .ok_or_else(|| AppError::corrupt("sparse oracle has no immutable model binding"))?
            .validate(
                database,
                before,
                response,
                tenant,
                entry.generation,
                entry.delta_watermark,
            )
    }

    pub(crate) fn validate_retrieval(
        &self,
        database: &Database,
        before: IndexQueryProbe,
        response: &EvidenceBundle,
        tenant: &str,
        expected_claim: &str,
    ) -> Result<Option<SaturatedGraphProof>> {
        let expected = response
            .facts
            .iter()
            .find(|fact| fact.claim.id == expected_claim)
            .ok_or_else(|| AppError::corrupt("index query oracle lost its expected Claim"))?;
        let metrics = database.metrics()?;
        for entry in &self.entries {
            match entry.kind {
                IndexOracle::ClaimFullText => {
                    if response.trace.text_index_generation != entry.generation
                        || response.trace.text_candidates == 0
                        || !expected
                            .channels
                            .iter()
                            .any(|channel| channel == "fulltext")
                        || metrics.claim_index_generation != entry.generation
                    {
                        return Err(AppError::corrupt(
                            "Claim full-text query did not use the activated generation and channel",
                        ));
                    }
                }
                IndexOracle::ClaimVector => {
                    let prior = before.vector.ok_or_else(|| {
                        AppError::corrupt("Claim vector query lacks its pre-query metrics probe")
                    })?;
                    let after = metrics.paged_vector_io;
                    if response.trace.vector_index_generation != entry.generation
                        || metrics.claim_vector_index_generation != entry.generation
                        || response.trace.vector_candidates == 0
                        || !expected
                            .channels
                            .iter()
                            .any(|channel| channel == "vector_exact")
                        || after.quantized_queries <= prior.quantized_queries
                        || after.quantized_code_records == 0
                        || after.quantized_code_records < prior.quantized_code_records
                        || after.quantized_code_pages == 0
                        || after.quantized_code_pages < prior.quantized_code_pages
                        || after.quantized_code_bytes == 0
                        || after.quantized_code_bytes < prior.quantized_code_bytes
                        || after.budget_aborts != prior.budget_aborts
                        || after.deadline_aborts != prior.deadline_aborts
                    {
                        return Err(AppError::corrupt(format!(
                            "Claim vector query did not use the activated quantized generation with exact final scoring: expected_generation={}, trace_generation={}, runtime_generation={}, candidates={}, expected_channels={:?}, before={prior:?}, after={after:?}",
                            entry.generation,
                            response.trace.vector_index_generation,
                            metrics.claim_vector_index_generation,
                            response.trace.vector_candidates,
                            expected.channels,
                        )));
                    }
                }
                IndexOracle::ClaimGraph => {}
                IndexOracle::GraphAnalytics => {}
                IndexOracle::Resource => {}
                IndexOracle::MemoryFullText | IndexOracle::MemoryTemporal => {}
                IndexOracle::LearnedSparse => {
                    let probe = before.sparse.ok_or_else(|| {
                        AppError::corrupt("sparse query has no pre-query inference probe")
                    })?;
                    self.validate_sparse(database, probe, response, tenant)?;
                }
            }
        }
        self.validate_graph(database, response, tenant, expected_claim)
    }

    fn validate_graph(
        &self,
        database: &Database,
        response: &EvidenceBundle,
        tenant: &str,
        expected_claim: &str,
    ) -> Result<Option<SaturatedGraphProof>> {
        let Some(entry) = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::ClaimGraph)
        else {
            return Ok(None);
        };
        let budget = self
            .graph_budget
            .ok_or_else(|| AppError::corrupt("graph oracle has no immutable query plan"))?;
        GraphExpectation {
            generation: entry.generation,
            watermark: entry.delta_watermark,
        }
        .validate(database, budget, tenant, expected_claim, response)
    }

    pub(crate) fn validate_graph_analytics(
        &self,
        database: &Database,
        tenant: &str,
    ) -> Result<GraphAnalyticsEvidence> {
        let Some(analytics) = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::GraphAnalytics)
        else {
            return Ok(GraphAnalyticsEvidence::NotConfigured);
        };
        let source_generation = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::ClaimGraph)
            .map(|entry| entry.generation)
            .ok_or_else(|| {
                AppError::corrupt("active graph analytics expectation lacks its Claim graph source")
            })?;
        let expectation = GraphAnalyticsExpectation {
            result_generation: analytics.generation,
            source_generation,
            source_snapshot: analytics.base_snapshot,
            runtime_watermark: analytics.delta_watermark,
        };
        if analytics.fresh {
            analytics_oracle::validate(database, tenant, expectation)
                .map(GraphAnalyticsEvidence::Fresh)
        } else {
            let stale = analytics_oracle::validate_stale(database, expectation)?;
            Ok(GraphAnalyticsEvidence::Stale {
                generation: stale.generation,
                runtime_watermark: stale.runtime_watermark,
                trigger_sequence: stale.trigger_sequence,
            })
        }
    }

    pub(crate) fn validate_resource_scalar(
        &self,
        database: &Database,
        workload: &WorkloadPlan,
        authority_head: u64,
        witnesses: &[BusinessWitness],
    ) -> Result<Vec<cogniviumdb::model::QueryResponse>> {
        let Some(resource) = self
            .entries
            .iter()
            .find(|entry| entry.kind == IndexOracle::Resource)
        else {
            return Ok(Vec::new());
        };
        let witness = witnesses
            .first()
            .ok_or_else(|| AppError::corrupt("Resource Scalar oracle has no business witness"))?;
        resource_oracle::validate(
            database,
            workload,
            authority_head,
            witness,
            ResourceScalarExpectation {
                generation: resource.generation,
                watermark: resource.delta_watermark,
            },
        )
    }
}

#[cfg(test)]
const fn oracle_index_id(kind: IndexOracle) -> &'static str {
    match kind {
        IndexOracle::ClaimFullText => "claim-fulltext",
        IndexOracle::ClaimVector => "claim-vector",
        IndexOracle::ClaimGraph => "claim-graph",
        IndexOracle::GraphAnalytics => "claim-graph-analytics",
        IndexOracle::Resource => "resource-current",
        IndexOracle::MemoryFullText => "memory-fulltext",
        IndexOracle::MemoryTemporal => "memory-temporal",
        IndexOracle::LearnedSparse => "claim-sparse",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_typed_lifecycle_oracles_are_admitted_and_the_set_is_bounded() {
        for kind in [
            IndexOracle::ClaimFullText,
            IndexOracle::ClaimVector,
            IndexOracle::ClaimGraph,
            IndexOracle::GraphAnalytics,
            IndexOracle::Resource,
            IndexOracle::MemoryFullText,
            IndexOracle::MemoryTemporal,
            IndexOracle::LearnedSparse,
        ] {
            assert!(ActiveIndexExpectations::ensure_supported(kind).is_ok());
        }
        assert!(
            ActiveIndexExpectations::new(vec![(IndexOracle::ClaimVector, 0, 1, 1, true)]).is_err()
        );
        assert!(
            ActiveIndexExpectations::new(vec![(IndexOracle::ClaimFullText, 2, 3, 2, true,)])
                .is_err()
        );
        assert!(
            ActiveIndexExpectations::new(vec![(IndexOracle::ClaimGraph, 2, 1, 2, false,)]).is_err()
        );
        assert!(
            ActiveIndexExpectations::new(vec![
                (IndexOracle::ClaimVector, 2, 1, 1, true),
                (IndexOracle::ClaimVector, 3, 1, 1, true),
            ])
            .is_err()
        );
        let expectations = ActiveIndexExpectations::new(vec![
            (IndexOracle::ClaimFullText, 2, 1, 3, true),
            (IndexOracle::ClaimVector, 2, 1, 3, true),
            (IndexOracle::ClaimGraph, 2, 1, 3, true),
            (IndexOracle::GraphAnalytics, 2, 273, 276, true),
            (IndexOracle::Resource, 2, 277, 280, true),
        ])
        .unwrap();
        assert_eq!(expectations.generation_for("claim-graph"), Some(2));
        assert_eq!(expectations.generation_for("resource-current"), Some(2));
    }
}
