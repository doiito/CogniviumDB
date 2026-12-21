//! Closed WAL shape accounting for the two in-memory history directories.
use super::*;

pub(super) fn appended_versions(record: &DurableRecord) -> Result<usize> {
    match record {
        DurableRecord::Knowledge(record) => Ok(usize::from(record.claim.is_some())),
        DurableRecord::Management(record) => match &record.operation {
            ManagementOperation::ClaimTransition { .. } => Ok(1),
            ManagementOperation::ClaimBatchTransition { transitions, .. } => Ok(transitions.len()),
            ManagementOperation::ApplyContradiction {
                claim_transitions, ..
            } => claim_transitions
                .len()
                .checked_add(1)
                .ok_or_else(|| Error::InvalidInput("history version count overflow".into())),
            _ => Ok(0),
        },
        DurableRecord::Integration(record) => match &record.operation {
            IntegrationOperation::IngestObservationBatch { publication } => Ok(publication
                .observations
                .iter()
                .filter(|c| c.claim.is_some())
                .count()),
            IntegrationOperation::ApplyArtifactRetention { application } => {
                Ok(application.claims.len())
            }
            _ => Ok(0),
        },
    }
}
