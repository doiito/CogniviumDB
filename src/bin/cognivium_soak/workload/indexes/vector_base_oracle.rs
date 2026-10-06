use cognivium_soak_certification::{SoakPlan, WindowRequest, WorkloadPlan};
use cogniviumdb::Database;
use cogniviumdb::model::{EvidenceBundle, RetrievalMode, RetrievalRequest};

use super::super::planned_identity::PlannedIdentity;
use crate::error::{AppError, Result};
use crate::window_program::{ProgramKind, WindowProgram};

#[derive(Debug, Clone, PartialEq)]
pub(super) struct VectorBaseWitness {
    tenant: String,
    token: String,
    embedding: Vec<f32>,
    digest: String,
}

impl VectorBaseWitness {
    pub(super) fn tenant(&self) -> &str {
        &self.tenant
    }

    pub(super) fn expected_claim<'a>(&self, response: &'a EvidenceBundle) -> Result<&'a str> {
        let mut matching = response.facts.iter().filter(|fact| {
            fact.claim.tenant_id == self.tenant
                && fact
                    .claim
                    .attributes
                    .get("soak_identity")
                    .and_then(serde_json::Value::as_str)
                    == Some(self.digest.as_str())
        });
        let fact = matching
            .next()
            .ok_or_else(|| AppError::corrupt("vector base response lost its planned identity"))?;
        if matching.next().is_some() {
            return Err(AppError::corrupt(
                "vector base response duplicated its planned identity",
            ));
        }
        Ok(&fact.claim.id)
    }

    pub(super) fn from_plan(plan: &SoakPlan, workload: &WorkloadPlan) -> Result<Self> {
        let request = WindowRequest::new(plan, workload, 0, 1, [0; 32], None, None, 1)?;
        let program =
            WindowProgram::build(ProgramKind::ProductionComplete, plan, workload, &request, 0)?;
        let identity = PlannedIdentity::new(program.knowledge_mutation(0)?);
        Ok(Self {
            tenant: identity.tenant()?,
            token: identity.token(),
            embedding: identity.embedding(workload.embedding_dimensions),
            digest: identity.digest(),
        })
    }

    pub(super) fn validate(
        &self,
        database: &Database,
        workload: &WorkloadPlan,
        generation: u64,
    ) -> Result<EvidenceBundle> {
        let before = database.metrics()?;
        let response = database.retrieve(
            &self.tenant,
            &RetrievalRequest {
                query: self.token.clone(),
                query_vector: self.embedding.clone(),
                max_hops: 1,
                max_candidates: usize::try_from(workload.max_results_per_operation).map_err(
                    |_| AppError::limit("vector base candidate budget exceeds this platform"),
                )?,
                max_evidence: usize::try_from(workload.max_results_per_operation).map_err(
                    |_| AppError::limit("vector base evidence budget exceeds this platform"),
                )?,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
            },
        )?;
        let after = database.metrics()?;
        let anchor_vector_match = response.facts.iter().any(|fact| {
            fact.claim.tenant_id == self.tenant
                && fact
                    .claim
                    .attributes
                    .get("soak_identity")
                    .and_then(serde_json::Value::as_str)
                    == Some(self.digest.as_str())
                && fact
                    .channels
                    .iter()
                    .any(|channel| channel == "vector_exact")
        });
        if response.snapshot_seq != before.commit_seq
            || after.commit_seq != before.commit_seq
            || response.truncated
            || !response.degradation.is_empty()
            || response.trace.index_degradation_reason.is_some()
            || response.trace.vector_index_generation != generation
            || after.claim_vector_index_generation != generation
            || !anchor_vector_match
            || after.paged_vector_io.quantized_queries <= before.paged_vector_io.quantized_queries
            || after.paged_vector_io.quantized_code_records
                <= before.paged_vector_io.quantized_code_records
            || after.paged_vector_io.quantized_code_pages
                <= before.paged_vector_io.quantized_code_pages
            || after.paged_vector_io.quantized_code_bytes
                <= before.paged_vector_io.quantized_code_bytes
            || after.paged_vector_io.budget_aborts != before.paged_vector_io.budget_aborts
            || after.paged_vector_io.deadline_aborts != before.paged_vector_io.deadline_aborts
        {
            return Err(AppError::corrupt(format!(
                "quantized base query did not prove its immutable identity and physical code scan: expected_generation={generation}, head_before={}, head_after={}, response_snapshot={}, trace_generation={}, runtime_generation={}, facts={}, anchor_vector_match={anchor_vector_match}, truncated={}, degradation_count={}, index_degraded={}, before={:?}, after={:?}",
                before.commit_seq,
                after.commit_seq,
                response.snapshot_seq,
                response.trace.vector_index_generation,
                after.claim_vector_index_generation,
                response.facts.len(),
                response.truncated,
                response.degradation.len(),
                response.trace.index_degradation_reason.is_some(),
                before.paged_vector_io,
                after.paged_vector_io,
            )));
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_base_anchor_is_deterministic_and_run_seed_bound() {
        let (mut plan, workload) = super::super::super::rotation_test_support::plan_and_workload();
        let first = VectorBaseWitness::from_plan(&plan, &workload).unwrap();
        assert_eq!(
            first,
            VectorBaseWitness::from_plan(&plan, &workload).unwrap()
        );
        assert_eq!(first.tenant, "soak-tenant-0000");
        assert_eq!(
            first.embedding.len(),
            usize::from(workload.embedding_dimensions)
        );
        assert!(first.embedding.iter().all(|value| value.is_finite()));
        plan.seed ^= 1;
        let changed = VectorBaseWitness::from_plan(&plan, &workload).unwrap();
        assert_ne!(first.token, changed.token);
        assert_ne!(first.digest, changed.digest);
        assert_ne!(first.embedding, changed.embedding);
    }
}
