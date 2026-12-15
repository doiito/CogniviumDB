use cognivium_common::{Result, StableError};
use cognivium_types::CommitSeq;

mod limits;
mod lineage;
mod mutable;
mod prepare;
#[cfg(test)]
mod tests;

pub use limits::RetentionDeltaLimits;
pub use lineage::RetentionDeltaLineage;
pub use mutable::{RetentionDeltaPublication, RetentionDeltaTarget, RetentionMutableProvider};
pub use prepare::{
    PreparedMutation, PreparedRetentionDeltaBatch, retention_delta_preparation_bytes,
    validate_record,
};

use crate::{RetentionKey, RetentionRecord};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionDeltaMutation {
    Put(RetentionRecord),
    Delete(RetentionKey),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionDeltaBatch {
    pub expected_previous: CommitSeq,
    pub commit_seq: CommitSeq,
    pub mutations: Vec<RetentionDeltaMutation>,
}

impl RetentionDeltaBatch {
    pub fn empty(expected_previous: CommitSeq, commit_seq: CommitSeq) -> Self {
        Self {
            expected_previous,
            commit_seq,
            mutations: Vec::new(),
        }
    }
}

fn validate_sequence(current: CommitSeq, expected: CommitSeq, commit: CommitSeq) -> Result<()> {
    let next = current
        .0
        .checked_add(1)
        .ok_or_else(|| sequence("retention delta sequence is exhausted"))?;
    if expected != current || commit != CommitSeq(next) {
        return Err(sequence(
            "retention delta batch is not the exact next durable commit",
        ));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_DELTA_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("RETENTION_DELTA_LIMIT", message)
}

fn sequence(message: impl Into<String>) -> StableError {
    StableError::new("RETENTION_DELTA_SEQUENCE", message)
}
