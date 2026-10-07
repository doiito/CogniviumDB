//! Typed periodic-read proof; graph algorithms remain behind the public Database API.
use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::Database;

use super::super::planned_identity::PlannedIdentity;
use super::executor::collect_active_expectations;
use super::lifecycle_progress::CompletedLifecycles;
use super::oracle::{ActiveIndexExpectations, GraphAnalyticsEvidence};
use crate::error::{AppError, Result};
use crate::oracle::WindowOracle;
use crate::window_program::WindowProgram;

pub(super) fn read_fresh(
    database: &Database,
    workload: &WorkloadPlan,
    program: &WindowProgram,
    completed: CompletedLifecycles,
    oracle: &mut WindowOracle,
) -> Result<ActiveIndexExpectations> {
    completed.validate_for(database, program)?;
    let expectation = collect_active_expectations(database)?
        .ok_or_else(|| AppError::corrupt("periodic graph maintenance lacks active indexes"))?;
    for tenant in 0..workload.tenant_count {
        let mutation = program.knowledge_mutation(u32::from(tenant))?;
        let tenant = PlannedIdentity::new(mutation).tenant()?;
        let GraphAnalyticsEvidence::Fresh(responses) =
            expectation.validate_graph_analytics(database, &tenant)?
        else {
            return Err(AppError::corrupt(
                "periodic graph maintenance did not produce fresh typed results",
            ));
        };
        for response in responses {
            oracle.graph_analytics(&response)?;
        }
    }
    completed.validate_for(database, program)?;
    Ok(expectation)
}
