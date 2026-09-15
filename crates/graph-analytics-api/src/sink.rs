use std::fmt::Debug;

use cognivium_common::{Result, StableError};
use cognivium_types::TenantId;

use crate::{GraphOrdinalRange, Membership, Score};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ResultStreamKind {
    VertexScore,
    Similarity,
    Membership,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultStreamDeclaration {
    pub job_id: String,
    pub tenant: TenantId,
    pub kind: ResultStreamKind,
    pub tenant_range: GraphOrdinalRange,
    pub expected_rows: u64,
}

impl ResultStreamDeclaration {
    pub fn validate(&self) -> Result<()> {
        GraphOrdinalRange::new(self.tenant_range.first, self.tenant_range.last)?;
        if self.job_id.is_empty() || self.job_id.len() > 4_096 {
            return Err(invalid("result stream job ID is empty or too long"));
        }
        let maximum_rows = match self.kind {
            ResultStreamKind::VertexScore | ResultStreamKind::Membership => u64::from(
                self.tenant_range
                    .last
                    .checked_sub(self.tenant_range.first)
                    .and_then(|difference| difference.checked_add(1))
                    .ok_or_else(|| invalid("result tenant range row count overflow"))?,
            ),
            ResultStreamKind::Similarity => u64::from(u32::MAX) + 1,
        };
        if self.expected_rows > maximum_rows {
            return Err(invalid("result stream rows exceed ordinal space"));
        }
        Ok(())
    }

    pub fn first_row_ordinal(&self) -> u32 {
        match self.kind {
            ResultStreamKind::VertexScore | ResultStreamKind::Membership => self.tenant_range.first,
            ResultStreamKind::Similarity => 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SimilarityResult {
    pub pair_ordinal: u32,
    pub left: u32,
    pub right: u32,
    pub value: f64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResultSinkReceipt {
    pub streams: u64,
    pub rows: u64,
    pub scores: u64,
    pub similarities: u64,
    pub memberships: u64,
}

impl ResultSinkReceipt {
    pub fn validate(self) -> Result<Self> {
        let typed = self
            .scores
            .checked_add(self.similarities)
            .and_then(|value| value.checked_add(self.memberships))
            .ok_or_else(|| limit("result sink receipt count overflow"))?;
        if typed != self.rows || (self.streams == 0 && self.rows != 0) {
            return Err(invalid("result sink receipt is not conserved"));
        }
        Ok(self)
    }

    pub fn checked_add(self, other: Self) -> Result<Self> {
        Self {
            streams: add(self.streams, other.streams)?,
            rows: add(self.rows, other.rows)?,
            scores: add(self.scores, other.scores)?,
            similarities: add(self.similarities, other.similarities)?,
            memberships: add(self.memberships, other.memberships)?,
        }
        .validate()
    }
}

pub trait ResultSink: Debug {
    fn begin_stream(&mut self, declaration: &ResultStreamDeclaration) -> Result<()>;

    fn emit_score(&mut self, job_id: &str, tenant: &TenantId, row: Score) -> Result<()>;

    fn emit_similarity(
        &mut self,
        job_id: &str,
        tenant: &TenantId,
        row: SimilarityResult,
    ) -> Result<()>;

    fn emit_membership(&mut self, job_id: &str, tenant: &TenantId, row: Membership) -> Result<()>;

    fn end_stream(&mut self) -> Result<()>;

    fn finish(&mut self) -> Result<ResultSinkReceipt>;
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("result sink receipt count overflow"))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_GRAPH_RESULT_STREAM", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_RESULT_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declaration_derives_first_ordinal_and_bounds_rows() {
        let tenant = TenantId::parse("tenant-a").unwrap();
        let mut declaration = ResultStreamDeclaration {
            job_id: "rank".into(),
            tenant,
            kind: ResultStreamKind::VertexScore,
            tenant_range: GraphOrdinalRange::new(10, 19).unwrap(),
            expected_rows: 10,
        };
        declaration.validate().unwrap();
        assert_eq!(declaration.first_row_ordinal(), 10);
        declaration.kind = ResultStreamKind::Similarity;
        assert_eq!(declaration.first_row_ordinal(), 0);
        declaration.kind = ResultStreamKind::Membership;
        declaration.expected_rows = 11;
        assert!(declaration.validate().is_err());
    }

    #[test]
    fn receipt_requires_typed_count_conservation() {
        let receipt = ResultSinkReceipt {
            streams: 2,
            rows: 5,
            scores: 2,
            similarities: 0,
            memberships: 3,
        };
        assert_eq!(receipt.validate().unwrap(), receipt);
        assert!(ResultSinkReceipt { rows: 6, ..receipt }.validate().is_err());
        assert_eq!(
            ResultSinkReceipt {
                streams: 1,
                ..ResultSinkReceipt::default()
            }
            .validate()
            .unwrap()
            .streams,
            1
        );
    }
}
