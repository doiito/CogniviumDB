//! Bounded authority projections; no dense embedding survives in the response.
use super::*;
use crate::model::{ClaimStatus, TypedValue};

#[derive(Debug, Serialize)]
pub struct ClaimMetadata {
    pub id: String,
    pub tenant_id: String,
    pub subject: String,
    pub predicate: String,
    pub object: TypedValue,
    pub status: ClaimStatus,
    pub valid_from: TimestampMillis,
    pub valid_to: Option<TimestampMillis>,
    pub system_from: u64,
    pub system_to: Option<u64>,
    pub evidence_ids: Vec<String>,
    pub confidence: f32,
    pub text: String,
    pub observation_id: String,
    pub attributes: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub superseded_by: Option<String>,
}
impl ClaimMetadata {
    pub fn visible_at(&self, snapshot: u64, valid_time: TimestampMillis) -> bool {
        self.system_from <= snapshot
            && self.system_to.is_none_or(|end| snapshot < end)
            && self.valid_from <= valid_time
            && self.valid_to.is_none_or(|end| valid_time < end)
            && matches!(self.status, ClaimStatus::Verified | ClaimStatus::Contested)
    }
}

impl From<Claim> for ClaimMetadata {
    fn from(claim: Claim) -> Self {
        Self {
            id: claim.id,
            tenant_id: claim.tenant_id,
            subject: claim.subject,
            predicate: claim.predicate,
            object: claim.object,
            status: claim.status,
            valid_from: claim.valid_from,
            valid_to: claim.valid_to,
            system_from: claim.system_from,
            system_to: claim.system_to,
            evidence_ids: claim.evidence_ids,
            confidence: claim.confidence,
            text: claim.text,
            observation_id: claim.observation_id,
            attributes: claim.attributes,
            superseded_by: claim.superseded_by,
        }
    }
}

/// Metadata and exact scoring from one complete, authenticated authority row.
#[derive(Debug, Serialize)]
pub struct FrozenClaimProjection {
    pub metadata: ClaimMetadata,
    /// Digest of the entire original row, including the actual dense embedding.
    pub authority_digest: [u8; 32],
    pub embedding_dimension: usize,
    /// None for lexical reads or an undefined cosine; never an ANN approximation.
    pub exact_cosine: Option<f32>,
}

#[derive(Debug, Serialize)]
pub struct FrozenProjectedResponse {
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub channel: IndexedCandidateChannel,
    /// Aligned with channel.scores, preserving missing authority slots.
    pub claims: Vec<Option<FrozenClaimProjection>>,
    pub tenant_identity_checked: bool,
    /// Full authority bytes read, charged to the native I/O budget.
    pub authority_payload_bytes: usize,
    /// Returned projection bytes, excluding dense vectors.
    pub projected_payload_bytes: usize,
    pub remaining_index_work: usize,
    pub remaining_index_io_bytes: u64,
    pub elapsed_micros: u64,
    #[serde(skip)]
    _memory: Vec<QueryResultLease>,
}

impl FrozenClaimIndex {
    /// Same frozen candidates and authority as search(), with exact scoring
    /// performed before dropping dense vectors from the retained response.
    pub fn search_projected(&self, request: &FrozenClaimQuery) -> Result<FrozenProjectedResponse> {
        self.search_projected_eligible(request, None)
    }

    pub fn search_projected_filtered(
        &self,
        request: &FrozenClaimQuery,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
    ) -> Result<FrozenProjectedResponse> {
        self.search_projected_eligible(request, Some(eligibility))
    }

    fn search_projected_eligible(
        &self,
        request: &FrozenClaimQuery,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
    ) -> Result<FrozenProjectedResponse> {
        let FrozenSearch {
            channel,
            mut budget,
            deadline,
            mut memory,
            started,
        } = self.begin_search(request, eligibility)?;
        let mut claims = Vec::with_capacity(channel.scores.len());
        let mut authority_payload_bytes = 0usize;
        let mut projected_payload_bytes = 0usize;
        for batch in channel.scores.chunks(256) {
            let ids = batch
                .iter()
                .map(|score| score.id.as_str().to_owned())
                .collect::<Vec<_>>();
            budget
                .consume_candidates(ids.len())
                .map_err(candidate_error)?;
            let rows =
                self.runtime()
                    .authority
                    .claim_point_rows(self.tenant.as_str(), &ids, deadline)?;
            if rows.len() != ids.len() {
                return Err(corrupt_message(
                    "frozen projected point batch lost ID alignment",
                ));
            }
            for (id, row) in ids.iter().zip(rows) {
                budget.check_deadline().map_err(candidate_error)?;
                let Some(row) = row else {
                    claims.push(None);
                    continue;
                };
                let size = row.payload.len();
                budget
                    .consume_io(
                        u64::try_from(size).map_err(|_| {
                            Error::InvalidInput("projection payload overflow".into())
                        })?,
                    )
                    .map_err(candidate_error)?;
                authority_payload_bytes = authority_payload_bytes
                    .checked_add(size)
                    .ok_or_else(|| Error::InvalidInput("projection payload overflow".into()))?;
                // Pre-admit the full temporary decode, with bounded room for
                // digest/dimension/score metadata. Keep it until the returned
                // projection has its own lifetime-bound reservation.
                let temporary = self
                    .db
                    .query_result_memory
                    .retain_encoded_payload(size.checked_add(512).ok_or_else(|| {
                        Error::InvalidInput("projection payload overflow".into())
                    })?)?;
                let authority_digest = *blake3::hash(&row.payload).as_bytes();
                let claim = self.runtime().authority.decode_claim_point(
                    &row,
                    self.tenant.as_str(),
                    id,
                    deadline,
                )?;
                let embedding_dimension = claim.embedding.len();
                let exact_cosine = if request.vector.is_empty() {
                    None
                } else {
                    let score = cosine(&request.vector, &claim.embedding);
                    score.is_finite().then_some(score)
                };
                let projected = FrozenClaimProjection {
                    metadata: claim.into(),
                    authority_digest,
                    embedding_dimension,
                    exact_cosine,
                };
                let (lease, bytes) = self.db.query_result_memory.retain_projection(&projected)?;
                projected_payload_bytes = projected_payload_bytes
                    .checked_add(bytes)
                    .ok_or_else(|| Error::InvalidInput("projection payload overflow".into()))?;
                memory.push(lease);
                claims.push(Some(projected));
                drop(temporary);
            }
        }
        budget.check_deadline().map_err(candidate_error)?;
        self.db.metrics.queries.fetch_add(1, Ordering::Relaxed);
        Ok(FrozenProjectedResponse {
            snapshot_seq: self.runtime().snapshot,
            valid_time: request.valid_time,
            channel,
            claims,
            tenant_identity_checked: true,
            authority_payload_bytes,
            projected_payload_bytes,
            remaining_index_work: budget.remaining_candidates(),
            remaining_index_io_bytes: budget.remaining_io_bytes(),
            elapsed_micros: started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
            _memory: memory,
        })
    }
}

// Preserve the original UDKP exact ranking algorithm: ordered f64 accumulation,
// final f32 conversion; no normalized-vector shortcut or ANN score substitution.
fn cosine(left: &[f32], right: &[f32]) -> f32 {
    if left.len() != right.len() || left.is_empty() {
        return f32::NAN;
    }
    let (dot, a, b) =
        left.iter()
            .zip(right)
            .fold((0.0f64, 0.0f64, 0.0f64), |(dot, a, b), (&x, &y)| {
                let x = f64::from(x);
                let y = f64::from(y);
                (dot + x * y, a + x * x, b + y * y)
            });
    (dot / (a.sqrt() * b.sqrt())) as f32
}
