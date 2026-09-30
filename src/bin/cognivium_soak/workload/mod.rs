use cogniviumdb::Database;

use crate::error::{AppError, Result};

mod knowledge;
mod maintenance;
mod retrieval;

pub(crate) use knowledge::execute as execute_knowledge;
pub(crate) use maintenance::execute as execute_maintenance;
pub(crate) use retrieval::execute as execute_retrieval;

#[derive(Debug, Clone)]
pub(crate) struct KnowledgeWitness {
    pub(super) tenant: String,
    pub(super) claim_id: String,
    pub(super) token: String,
    pub(super) embedding: Vec<f32>,
    pub(super) commit_seq: u64,
}

pub(super) fn require_head(database: &Database, expected: u64, operation: &str) -> Result<()> {
    if database.metrics()?.commit_seq != expected {
        return Err(AppError::corrupt(format!(
            "database head changed during {operation}"
        )));
    }
    Ok(())
}

pub(super) fn due(sequence: u64, period: u32) -> Result<bool> {
    sequence
        .checked_add(1)
        .map(|ordinal| period != 0 && ordinal.is_multiple_of(u64::from(period)))
        .ok_or_else(|| AppError::limit("workload sequence overflows"))
}
