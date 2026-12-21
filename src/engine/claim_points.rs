//! Authoritative, bounded, snapshot-pinned Claim point reads, without a query scan.
use super::indexed_candidates::read_before;
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimPointReadRequest {
    pub ids: Vec<String>,
    pub snapshot_seq: Option<u64>,
    pub deadline_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ClaimPointReadResponse {
    pub snapshot_seq: u64,
    pub requested_ids: usize,
    pub resolved_claims: usize,
    /// Logical serialized bytes of authority rows, not physical disk I/O.
    pub authority_payload_bytes: usize,
    pub tenant_identity_checked: bool,
    /// Caller order and missing slots are preserved, including duplicate IDs.
    /// Records retain their actual status; consumers apply visibility/policy.
    pub claims: Vec<Option<Claim>>,
    pub elapsed_micros: u64,
    #[serde(skip)]
    _result_memory: Vec<QueryResultLease>,
}

impl Database {
    pub fn claim_points_at(
        &self,
        tenant: &str,
        request: &ClaimPointReadRequest,
    ) -> Result<ClaimPointReadResponse> {
        self.read_claim_points(tenant, request, None, None)
    }

    /// Bound aggregate authority payload before typed decoding. The original
    /// unbounded-payload wrapper remains source compatible.
    pub fn claim_points_bounded_at(
        &self,
        tenant: &str,
        request: &ClaimPointReadRequest,
        max_payload_bytes: usize,
    ) -> Result<ClaimPointReadResponse> {
        self.read_claim_points(tenant, request, None, Some(max_payload_bytes))
    }

    pub(super) fn read_claim_points(
        &self,
        tenant: &str,
        request: &ClaimPointReadRequest,
        frozen: Option<(u64, &authority::LocalAuthoritySnapshot)>,
        max_payload_bytes: Option<usize>,
    ) -> Result<ClaimPointReadResponse> {
        let started = Instant::now();
        TenantId::parse(tenant).map_err(point_error)?;
        if request.ids.is_empty()
            || request.ids.len() > 256
            || request.deadline_ms == 0
            || request.deadline_ms > 1000
            || request
                .ids
                .iter()
                .any(|id| id.trim().is_empty() || id.len() > 4096)
        {
            return Err(Error::InvalidInput(
                "Claim point read requires 1..256 bounded IDs and deadline 1..1000 ms".into(),
            ));
        }
        if max_payload_bytes.is_some_and(|limit| !(1..=64 * 1024 * 1024).contains(&limit)) {
            return Err(Error::InvalidInput(
                "Claim point payload cap must be within 1..64 MiB".into(),
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let container = request
            .ids
            .len()
            .checked_mul(std::mem::size_of::<Option<Claim>>() + 256)
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| Error::InvalidInput("point result size overflow".into()))?;
        let header_memory = self.query_result_memory.retain_bytes(container)?;
        let owned_authority;
        let (snapshot, authority) = if let Some((snapshot, authority)) = frozen {
            if request.snapshot_seq.is_some_and(|value| value != snapshot) {
                return Err(Error::CodedConflict {
                    code: "FROZEN_CLAIM_SNAPSHOT".into(),
                    message: "Claim request differs from frozen authority snapshot".into(),
                });
            }
            (snapshot, authority)
        } else {
            let state = read_before(&self.state, deadline)?;
            let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
            owned_authority = authority::LocalAuthoritySnapshot::capture_before(
                &self.storage,
                state.commit_seq,
                snapshot,
                deadline,
            )?;
            drop(state);
            (snapshot, &owned_authority)
        };
        let rows = authority.claim_point_rows(tenant, &request.ids, deadline)?;
        if rows.len() != request.ids.len() {
            return Err(Error::Corruption {
                offset: 0,
                reason: "authority point batch lost caller-order alignment".into(),
            });
        }
        let payload_bytes = rows
            .iter()
            .flatten()
            .try_fold(0usize, |sum, row| sum.checked_add(row.payload.len()))
            .ok_or_else(|| Error::InvalidInput("point authority payload size overflow".into()))?;
        if max_payload_bytes.is_some_and(|limit| payload_bytes > limit) {
            return Err(Error::Backpressure {
                code: "CLAIM_POINT_BYTES".into(),
                message: "Claim point authority payload exceeds request limit".into(),
            });
        }
        // Raw storage materialization keeps its existing provider limits.
        // Admit typed results before deserializing any payload, using the same
        // conservative wire multiplier as the existing query result collector.
        let payload_memory = self
            .query_result_memory
            .retain_encoded_payload(payload_bytes)?;
        let mut claims = Vec::new();
        claims
            .try_reserve_exact(rows.len())
            .map_err(|_| Error::Backpressure {
                code: "QUERY_RESULT_MEMORY".into(),
                message: "Claim result container allocation failed".into(),
            })?;
        for (row, id) in rows.into_iter().zip(&request.ids) {
            deadline.check().map_err(point_error)?;
            claims.push(
                row.map(|row| authority.decode_claim_point(&row, tenant, id, deadline))
                    .transpose()?,
            );
        }
        deadline.check().map_err(point_error)?;
        let resolved = claims.iter().flatten().count();
        self.metrics.queries.fetch_add(1, Ordering::Relaxed);
        Ok(ClaimPointReadResponse {
            snapshot_seq: snapshot,
            requested_ids: request.ids.len(),
            resolved_claims: resolved,
            authority_payload_bytes: payload_bytes,
            tenant_identity_checked: true,
            claims,
            elapsed_micros: started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
            _result_memory: vec![header_memory, payload_memory],
        })
    }
}

fn point_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        return Error::DeadlineExceeded;
    }
    Error::CodedConflict {
        code: error.code,
        message: error.message,
    }
}

#[cfg(test)]
#[path = "claim_points_frozen_tests.rs"]
mod frozen_tests;
