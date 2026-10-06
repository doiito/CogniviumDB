use std::collections::BTreeSet;

use cogniviumdb::Database;
use cogniviumdb::engine::MetricsSnapshot;
use cogniviumdb::model::{EvidenceBundle, ExplainMode, QueryResponse};

use super::super::query_budget::{QueryBudget, VALID_TIME};
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy)]
pub(super) struct GraphExpectation {
    pub generation: u64,
    pub watermark: u64,
}

/// Only the complete public authority-set comparison can construct this proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SaturatedGraphProof {
    digest: [u8; 32],
    count: u64,
}

impl SaturatedGraphProof {
    pub(crate) fn digest(self) -> [u8; 32] {
        self.digest
    }
    pub(crate) fn count(self) -> u64 {
        self.count
    }
}

impl GraphExpectation {
    pub(super) fn validate(
        self,
        database: &Database,
        budget: QueryBudget,
        tenant: &str,
        expected_claim: &str,
        response: &EvidenceBundle,
    ) -> Result<Option<SaturatedGraphProof>> {
        self.validate_runtime(&database.metrics()?)?;
        let ids = self.validate_facts(budget, tenant, response)?;
        if !ids.contains(expected_claim) {
            return Err(AppError::corrupt("graph oracle lost its planned Claim"));
        }
        if response.trace.expanded_candidates > 0 {
            if !response.facts.iter().any(|fact| {
                fact.claim.id != expected_claim
                    && fact
                        .channels
                        .iter()
                        .any(|channel| channel == "graph_proximity")
            }) {
                return Err(AppError::corrupt(
                    "nonempty graph expansion has no independent graph channel",
                ));
            }
            return Ok(None);
        }
        if response.facts.iter().any(|fact| {
            fact.channels
                .iter()
                .any(|channel| channel == "graph_proximity")
        }) {
            return Err(AppError::corrupt(
                "zero graph expansion contradicts a graph channel",
            ));
        }
        let request = budget.request(format!(
            "EXPLAIN ANALYZE MATCH (c:Claim) AS OF SYSTEM TIME {} RETURN c.id ORDER BY c.id LIMIT {}",
            self.watermark, budget.max_rows,
        ));
        let authority = database.query(tenant, &request)?;
        validate_authority(&authority, budget, self.watermark, &ids)?;
        self.validate_runtime(&database.metrics()?)?;

        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium-soak-saturated-graph-proof-v1\0");
        put_bytes(&mut hash, tenant.as_bytes());
        for value in [
            self.watermark,
            self.generation,
            VALID_TIME as u64,
            response.trace.graph_adjacency_visits.unwrap_or(0),
            budget.max_rows as u64,
            budget.max_scan_rows as u64,
            budget.max_join_rows as u64,
            budget.deadline_ms,
            ids.len() as u64,
        ] {
            hash.update(&value.to_le_bytes());
        }
        for id in ids {
            put_bytes(&mut hash, id.as_bytes());
        }
        Ok(Some(SaturatedGraphProof {
            digest: *hash.finalize().as_bytes(),
            count: authority.rows.len() as u64,
        }))
    }

    fn validate_runtime(self, metrics: &MetricsSnapshot) -> Result<()> {
        if self.generation == 0
            || metrics.commit_seq != self.watermark
            || metrics.claim_graph_index_generation != self.generation
            || metrics.claim_graph_index_delta_seq != self.watermark
        {
            return Err(AppError::corrupt(
                "graph proof runtime generation or watermark drifted",
            ));
        }
        Ok(())
    }

    fn validate_facts<'a>(
        self,
        budget: QueryBudget,
        tenant: &str,
        response: &'a EvidenceBundle,
    ) -> Result<BTreeSet<&'a str>> {
        if response.snapshot_seq != self.watermark
            || response.trace.snapshot_seq != self.watermark
            || response.valid_time != VALID_TIME
            || response.truncated
            || !response.degradation.is_empty()
            || response.trace.index_degradation_reason.is_some()
            || response.trace.graph_index_generation != self.generation
            || response.trace.graph_access_operator.as_deref() != Some("CsrCscGraphExpand")
            || response
                .trace
                .graph_adjacency_visits
                .is_none_or(|visits| visits == 0)
            || response.facts.is_empty()
            || response.facts.len() > budget.max_rows
        {
            return Err(AppError::corrupt(
                "graph response lacks a bounded current CSR/CSC proof",
            ));
        }
        let mut ids = BTreeSet::new();
        for fact in &response.facts {
            if fact.claim.tenant_id != tenant
                || fact.claim.id.is_empty()
                || !fact.claim.visible_at(self.watermark, VALID_TIME)
                || !ids.insert(fact.claim.id.as_str())
            {
                return Err(AppError::corrupt(
                    "graph response has foreign, invisible or duplicate Claims",
                ));
            }
        }
        Ok(ids)
    }
}

fn validate_authority(
    authority: &QueryResponse,
    budget: QueryBudget,
    head: u64,
    ids: &BTreeSet<&str>,
) -> Result<()> {
    if authority.mode != ExplainMode::Analyze
        || authority.snapshot_seq != head
        || authority.valid_time != VALID_TIME
        || authority.plan.degraded
        || authority.plan.degradation_reason.is_some()
        || authority.rows.len() >= budget.max_rows
        || authority.rows.len() != ids.len()
        || authority.plan.actual_rows != Some(authority.rows.len())
        || authority
            .plan
            .scanned_rows
            .is_none_or(|count| count > budget.max_scan_rows)
    {
        return Err(AppError::corrupt(
            "graph authority query cannot prove complete bounded coverage",
        ));
    }
    // ORDER BY plus strict increase proves uniqueness without another owned ID set.
    let mut previous = None;
    for row in &authority.rows {
        let id = row
            .get("id")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| AppError::corrupt("graph authority query returned an untyped ID"))?;
        if !ids.contains(id) || previous.is_some_and(|prior| prior >= id) {
            return Err(AppError::corrupt(
                "graph authority and response ID sets differ",
            ));
        }
        previous = Some(id);
    }
    Ok(())
}

fn put_bytes(hash: &mut blake3::Hasher, bytes: &[u8]) {
    hash.update(&(bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}

#[cfg(test)]
#[path = "graph_oracle_tests.rs"]
mod tests;
