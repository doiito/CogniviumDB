//! Metadata seek and authoritative points from one immutable request snapshot.
use super::indexed_candidates::{candidate_error, read_before};
use super::*;
use std::sync::atomic::AtomicBool;
pub(super) mod directory;
mod maintenance;
pub use maintenance::{
    ClaimFieldMaintenanceControl, ClaimFieldMaintenanceReceipt, ClaimFieldRebuildError,
};

pub struct FrozenClaimFields {
    db: Arc<Database>,
    tenant: TenantId,
    snapshot: u64,
    end: usize,
    authority: authority::LocalAuthoritySnapshot,
    _memory: QueryResultLease,
}

impl std::fmt::Debug for FrozenClaimFields {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrozenClaimFields")
            .field("tenant", &self.tenant)
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct ClaimFieldReadPage {
    pub snapshot_seq: u64,
    pub ids: Vec<String>,
    /// Slots preserve every selected ID; missing authority is never hidden.
    pub claims: Vec<Option<Claim>>,
    pub visited_postings: usize,
    pub exhausted: bool,
    pub authority_payload_bytes: usize,
    _memory: Vec<QueryResultLease>,
}

impl Database {
    pub fn freeze_claim_fields(
        self: &Arc<Self>,
        tenant: &str,
        snapshot: Option<u64>,
        budget: &ResourceBudget,
    ) -> Result<FrozenClaimFields> {
        budget.check_deadline().map_err(candidate_error)?;
        let memory = self.query_result_memory.retain_bytes(4096)?;
        let tenant = TenantId::parse(tenant).map_err(candidate_error)?;
        let state = read_before(&self.state, budget.deadline())?;
        let snapshot = snapshot.unwrap_or(state.commit_seq);
        let authority = authority::LocalAuthoritySnapshot::capture_before(
            &self.storage,
            state.commit_seq,
            snapshot,
            budget.deadline(),
        )?;
        let end = state
            .knowledge
            .claim_versions
            .partition_point(|c| c.system_from <= snapshot);
        drop(state);
        Ok(FrozenClaimFields {
            db: Arc::clone(self),
            tenant,
            snapshot,
            end,
            authority,
            _memory: memory,
        })
    }
}

impl FrozenClaimFields {
    pub fn snapshot_seq(&self) -> u64 {
        self.snapshot
    }

    pub fn read_exact_page(
        &self,
        field: &str,
        value: &str,
        after: Option<&str>,
        limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<ClaimFieldReadPage> {
        budget.check_deadline().map_err(candidate_error)?;
        if !(1..=256).contains(&limit)
            || field.is_empty()
            || field.len() > 256
            || value.len() > 4096
            || after.is_some_and(|id| id.is_empty() || id.len() > 4096)
        {
            return Err(Error::InvalidInput(
                "field page requires bounded field/value/cursor and 1..256 rows".into(),
            ));
        }
        if !matches!(field, "subject" | "predicate") {
            return Err(Error::InvalidInput("expected subject or predicate".into()));
        }
        let header = self.db.query_result_memory.retain_bytes(
            limit
                * (4096
                    + 128
                    + std::mem::size_of::<Option<Claim>>()
                    + std::mem::size_of::<QueryResultLease>())
                + 16384,
        )?;
        let mut memory = Vec::with_capacity(limit + 1);
        memory.push(header);
        directory::ensure(
            &self.db,
            self.end,
            budget,
            &AtomicBool::new(false),
            512,
            4 * 1024 * 1024,
        )?;
        let selection = read_before(&self.db.claim_fields, budget.deadline())?
            .select(self, field, value, after, limit, budget)?;
        let (ids, versions): (Vec<_>, Vec<_>) = selection.ids.into_iter().unzip();
        budget
            .consume_candidates(ids.len())
            .map_err(candidate_error)?;
        let rows = if ids.is_empty() {
            Vec::new()
        } else {
            self.authority
                .claim_point_rows(self.tenant.as_str(), &ids, budget.deadline())?
        };
        if rows.len() != ids.len() {
            return Err(corrupt_message(
                "field selection and authoritative point slots differ",
            ));
        }
        let mut claims = Vec::with_capacity(ids.len());
        let mut bytes = 0usize;
        for ((id, version), row) in ids.iter().zip(versions).zip(rows) {
            budget.check_deadline().map_err(candidate_error)?;
            let Some(row) = row else {
                return Err(corrupt_message("field selection missing authority row"));
            };
            budget
                .consume_io(row.payload.len() as u64)
                .map_err(candidate_error)?;
            bytes = bytes
                .checked_add(row.payload.len())
                .ok_or_else(|| Error::InvalidInput("field authority byte overflow".into()))?;
            memory.push(
                self.db
                    .query_result_memory
                    .retain_encoded_payload(row.payload.len())?,
            );
            let claim = self.authority.decode_claim_point(
                &row,
                self.tenant.as_str(),
                id,
                budget.deadline(),
            )?;
            let actual = if field == "subject" {
                &claim.subject
            } else {
                &claim.predicate
            };
            if claim.system_from != version
                || actual != value
                || !matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested)
            {
                return Err(corrupt_message("field and authority version differ"));
            }
            claims.push(Some(claim));
        }
        budget.check_deadline().map_err(candidate_error)?;
        self.db.metrics.queries.fetch_add(1, Ordering::Relaxed);
        Ok(ClaimFieldReadPage {
            snapshot_seq: self.snapshot,
            ids,
            claims,
            visited_postings: selection.visited,
            exhausted: selection.exhausted,
            authority_payload_bytes: bytes,
            _memory: memory,
        })
    }
}

#[cfg(test)]
mod tests;
