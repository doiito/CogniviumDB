//! Shared borrowed lifecycle view for actual authority objects and resident metadata.
use super::super::*;

#[derive(Clone, Copy)]
pub(in crate::engine) struct ObservationLifecycle<'a> {
    pub id: &'a str,
    pub tenant_id: &'a str,
    pub status: ObservationStatus,
    pub created_at: TimestampMillis,
    pub commit_seq: u64,
    pub quarantine: Option<&'a ObservationQuarantine>,
}

impl<'a> From<&'a Observation> for ObservationLifecycle<'a> {
    fn from(value: &'a Observation) -> Self {
        Self {
            id: &value.id,
            tenant_id: &value.tenant_id,
            status: value.status,
            created_at: value.created_at,
            commit_seq: value.commit_seq,
            quarantine: value.quarantine.as_ref(),
        }
    }
}

impl<'a> From<&'a state::ObservationMetadata> for ObservationLifecycle<'a> {
    fn from(value: &'a state::ObservationMetadata) -> Self {
        Self {
            id: &value.id,
            tenant_id: &value.tenant_id,
            status: value.status,
            created_at: value.created_at,
            commit_seq: value.commit_seq,
            quarantine: value.quarantine.as_ref(),
        }
    }
}
