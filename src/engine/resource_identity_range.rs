//! Ordered, bounded candidate identities. This is not an authority read.
use super::indexed_candidates::{candidate_error, read_before};
use super::*;
use cognivium_index_ordered::OrderedIdentityDomain;
use cognivium_types::CommitSeq;
use serde::{Deserialize, Serialize};

const MAX_ID_BYTES: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceIdentityRangeRequest {
    pub after: String,
    pub upper_exclusive: String,
    pub limit: usize,
    pub snapshot_seq: Option<u64>,
    pub deadline_ms: u64,
    pub max_identity_bytes: usize,
}

/// A head-directory superset for subsequent authority reads at snapshot_seq.
/// New, deleted or retired identities can occur; they do not prove visibility.
#[derive(Debug, Serialize, Deserialize)]
pub struct ResourceIdentityRangeResponse {
    pub snapshot_seq: u64,
    pub directory_seq: u64,
    pub tenant_identity_checked: bool,
    pub visited: usize,
    pub ids: Vec<String>,
    #[serde(skip)]
    _result_memory: Option<QueryResultLease>,
}

impl Database {
    pub fn resource_identity_range(
        &self,
        tenant: &str,
        request: &ResourceIdentityRangeRequest,
    ) -> Result<ResourceIdentityRangeResponse> {
        let tenant = TenantId::parse(tenant).map_err(candidate_error)?;
        if request.after.len() > MAX_ID_BYTES
            || request.upper_exclusive.is_empty()
            || request.upper_exclusive.len() > MAX_ID_BYTES
            || request.after >= request.upper_exclusive
            || !(1..=1000).contains(&request.limit)
            || !(1..=1000).contains(&request.deadline_ms)
            || !(1..=4 * 1024 * 1024).contains(&request.max_identity_bytes)
        {
            return Err(Error::InvalidInput(
                "bounded Resource identity range required".into(),
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let memory = self
            .query_result_memory
            .retain_bytes(request.limit * (MAX_ID_BYTES + 64) + 256)?;
        let state = read_before(&self.state, deadline)?;
        let directory_seq = state.commit_seq;
        let snapshot_seq = request.snapshot_seq.unwrap_or(directory_seq);
        if snapshot_seq > directory_seq {
            return Err(Error::CodedConflict {
                code: "RESOURCE_IDENTITY_SNAPSHOT".into(),
                message: "future Resource identity authority snapshot".into(),
            });
        }
        let identities = self
            .ordered_identities
            .capture(CommitSeq(directory_seq))
            .map_err(candidate_error)?;
        drop(state);
        deadline.check().map_err(candidate_error)?;
        if identities.watermark() != CommitSeq(directory_seq) {
            return Err(Error::CodedConflict {
                code: "RESOURCE_IDENTITY_WATERMARK".into(),
                message: "Resource identity directory lost its watermark".into(),
            });
        }
        let mut ids = Vec::new();
        ids.try_reserve_exact(request.limit)
            .map_err(|_| Error::Backpressure {
                code: "QUERY_RESULT_MEMORY".into(),
                message: "Resource identity allocation failed".into(),
            })?;
        let mut bytes = 0usize;
        let mut failure = None;
        let receipt = identities
            .visit_after(
                OrderedIdentityDomain::Resource,
                &tenant,
                Some(&request.after),
                request.limit,
                &mut |id| {
                    if let Err(error) = deadline.check().map_err(candidate_error) {
                        failure = Some(error);
                        return false;
                    }
                    if id >= request.upper_exclusive.as_str() {
                        return false;
                    }
                    if id <= request.after.as_str()
                        || ids
                            .last()
                            .is_some_and(|prior: &String| prior.as_str() >= id)
                    {
                        failure = Some(Error::Corruption {
                            offset: 0,
                            reason: "Resource identity provider returned unordered IDs".into(),
                        });
                        return false;
                    }
                    bytes = bytes.saturating_add(id.len());
                    if id.len() > MAX_ID_BYTES || bytes > request.max_identity_bytes {
                        failure = Some(Error::Backpressure {
                            code: "RESOURCE_IDENTITY_BYTES".into(),
                            message: "Resource identity byte limit exceeded".into(),
                        });
                        return false;
                    }
                    ids.push(id.to_owned());
                    true
                },
            )
            .map_err(candidate_error)?;
        if let Some(error) = failure {
            return Err(error);
        }
        deadline.check().map_err(candidate_error)?;
        if receipt.visited > request.limit || ids.len() > request.limit {
            return Err(Error::Corruption {
                offset: 0,
                reason: "Resource identity provider exceeded its limit".into(),
            });
        }
        Ok(ResourceIdentityRangeResponse {
            snapshot_seq,
            directory_seq,
            tenant_identity_checked: true,
            visited: receipt.visited,
            ids,
            _result_memory: Some(memory),
        })
    }
}

#[cfg(test)]
#[path = "resource_identity_range_tests.rs"]
mod tests;
