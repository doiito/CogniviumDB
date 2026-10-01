use cogniviumdb::Database;
use cogniviumdb::model::EvidenceBundle;

use super::registry::IndexOracle;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ActiveIndexExpectation {
    kind: IndexOracle,
    generation: u64,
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
}

impl ActiveIndexExpectation {
    pub(super) fn ensure_supported(kind: IndexOracle) -> Result<()> {
        match kind {
            IndexOracle::ClaimFullText | IndexOracle::ClaimVector => Ok(()),
            _ => Err(AppError::invalid(
                "selected index lifecycle slot has no production typed query oracle",
            )),
        }
    }

    pub(super) fn new(kind: IndexOracle, generation: u64) -> Result<Self> {
        Self::ensure_supported(kind)?;
        if generation == 0 {
            return Err(AppError::corrupt(
                "active index query expectation has generation zero",
            ));
        }
        Ok(Self { kind, generation })
    }

    #[cfg(test)]
    pub(crate) const fn generation(self) -> u64 {
        self.generation
    }

    pub(crate) fn begin(self, database: &Database) -> Result<IndexQueryProbe> {
        let metrics = database.metrics()?;
        let vector = match self.kind {
            IndexOracle::ClaimFullText => {
                if metrics.claim_index_generation != self.generation {
                    return Err(AppError::corrupt(
                        "Claim full-text runtime generation differs from the active expectation",
                    ));
                }
                None
            }
            IndexOracle::ClaimVector => {
                if metrics.claim_vector_index_generation != self.generation {
                    return Err(AppError::corrupt(
                        "Claim vector runtime generation differs from the active expectation",
                    ));
                }
                let counters = metrics.paged_vector_io;
                Some(VectorCounters {
                    quantized_queries: counters.quantized_queries,
                    quantized_code_records: counters.quantized_code_records,
                    quantized_code_pages: counters.quantized_code_pages,
                    quantized_code_bytes: counters.quantized_code_bytes,
                    budget_aborts: counters.budget_aborts,
                    deadline_aborts: counters.deadline_aborts,
                })
            }
            _ => {
                return Err(AppError::corrupt(
                    "unsupported index query oracle reached execution",
                ));
            }
        };
        Ok(IndexQueryProbe { vector })
    }

    pub(crate) fn validate_retrieval(
        self,
        database: &Database,
        before: IndexQueryProbe,
        response: &EvidenceBundle,
        expected_claim: &str,
    ) -> Result<()> {
        let expected = response
            .facts
            .iter()
            .find(|fact| fact.claim.id == expected_claim)
            .ok_or_else(|| AppError::corrupt("index query oracle lost its expected Claim"))?;
        match self.kind {
            IndexOracle::ClaimFullText => {
                if response.trace.text_index_generation != self.generation
                    || response.trace.text_candidates == 0
                    || !expected
                        .channels
                        .iter()
                        .any(|channel| channel == "fulltext")
                    || database.metrics()?.claim_index_generation != self.generation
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
                let metrics = database.metrics()?;
                let after = metrics.paged_vector_io;
                if response.trace.vector_index_generation != self.generation
                    || metrics.claim_vector_index_generation != self.generation
                    || response.trace.vector_candidates == 0
                    || !expected
                        .channels
                        .iter()
                        .any(|channel| channel == "vector_exact")
                    || after.quantized_queries <= prior.quantized_queries
                    || after.quantized_code_records <= prior.quantized_code_records
                    || after.quantized_code_pages <= prior.quantized_code_pages
                    || after.quantized_code_bytes <= prior.quantized_code_bytes
                    || after.budget_aborts != prior.budget_aborts
                    || after.deadline_aborts != prior.deadline_aborts
                {
                    return Err(AppError::corrupt(
                        "Claim vector query did not use the activated quantized generation with exact final scoring",
                    ));
                }
            }
            _ => {
                return Err(AppError::corrupt(
                    "unsupported index query oracle reached validation",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_lifecycle_oracles_fail_before_execution() {
        for kind in [
            IndexOracle::ClaimGraph,
            IndexOracle::GraphAnalytics,
            IndexOracle::Resource,
            IndexOracle::MemoryFullText,
            IndexOracle::MemoryTemporal,
            IndexOracle::LearnedSparse,
        ] {
            assert!(ActiveIndexExpectation::ensure_supported(kind).is_err());
        }
        assert!(ActiveIndexExpectation::ensure_supported(IndexOracle::ClaimFullText).is_ok());
        assert!(ActiveIndexExpectation::ensure_supported(IndexOracle::ClaimVector).is_ok());
        assert!(ActiveIndexExpectation::new(IndexOracle::ClaimVector, 0).is_err());
    }
}
