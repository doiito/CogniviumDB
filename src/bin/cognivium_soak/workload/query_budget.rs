use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::model::QueryRequest;

use crate::error::{AppError, Result};

pub(super) const VALID_TIME: i64 = 1;

/// The immutable plan's existing query bounds, shared by workload and proof reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct QueryBudget {
    pub max_rows: usize,
    pub max_scan_rows: usize,
    pub max_join_rows: usize,
    pub deadline_ms: u64,
}

impl QueryBudget {
    pub fn from_plan(workload: &WorkloadPlan) -> Result<Self> {
        let budget = Self {
            max_rows: usize::try_from(workload.max_results_per_operation)
                .map_err(|_| AppError::limit("query row limit exceeds this platform"))?,
            max_scan_rows: usize::try_from(workload.max_query_scan_rows)
                .map_err(|_| AppError::limit("query scan limit exceeds this platform"))?,
            max_join_rows: usize::try_from(workload.max_query_join_rows)
                .map_err(|_| AppError::limit("query join limit exceeds this platform"))?,
            deadline_ms: workload.window_deadline_ms.min(30_000),
        };
        if budget.max_rows == 0
            || budget.max_scan_rows == 0
            || budget.max_join_rows == 0
            || budget.deadline_ms == 0
        {
            return Err(AppError::limit("query proof requires nonzero plan budgets"));
        }
        Ok(budget)
    }

    pub fn request(self, cypher: String) -> QueryRequest {
        QueryRequest {
            cypher,
            parameters: Default::default(),
            valid_time: Some(VALID_TIME),
            max_rows: self.max_rows,
            max_scan_rows: self.max_scan_rows,
            max_join_build_rows: self.max_join_rows,
            max_path_frontier: self.max_join_rows,
            max_expanded_edges: self.max_scan_rows,
            max_sort_rows: self.max_scan_rows,
            deadline_ms: self.deadline_ms,
            consistency: "strict".into(),
        }
    }
}
