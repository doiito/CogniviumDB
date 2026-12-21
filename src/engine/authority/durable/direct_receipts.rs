//! Authenticate one original single-operation receipt without issuing a mutation.
use super::*;
use cognivium_storage_api::SnapshotRow;
use serde::Deserialize;

const MAX_RECEIPT_RECORD_BYTES: usize = 64 * 1024 * 1024;

#[derive(Deserialize)]
struct DirectRecord {
    format_version: u16,
    commit_seq: u64,
    observation: OriginalObservation,
    audit: AuditEvent,
    claim: Option<ClaimIdentity>,
}
#[derive(Deserialize)]
struct OriginalObservation {
    id: String,
    tenant_id: String,
    idempotency_key: String,
    status: ObservationStatus,
    commit_seq: u64,
    input: OriginalInput,
    violations: Vec<GateViolation>,
}
#[derive(Deserialize)]
struct OriginalInput {
    attributes: BTreeMap<String, serde_json::Value>,
}
#[derive(Deserialize)]
struct ClaimIdentity {
    id: String,
}
#[derive(Deserialize)]
struct ReviewVersion {
    id: String,
    tenant_id: String,
    commit_seq: u64,
    status: ObservationStatus,
}
enum Expected<'a> {
    Creation,
    Promotion(&'a str, &'a PromotionRequest),
}
fn mismatch() -> Error {
    Error::Conflict("existing native receipt belongs to another direct command".into())
}
impl Database {
    /// Bounded, immutable creation receipt. The selected string attribute must
    /// be an application-owned binding to the complete original input.
    pub fn verified_creation_receipt(
        &self,
        tenant: &str,
        key: &str,
        binding: (&str, &str),
        deadline_ms: u64,
    ) -> Result<Option<IngestResponse>> {
        self.verified_direct_receipt(tenant, key, binding, Expected::Creation, deadline_ms)
    }
    /// Verify the version before promotion, the owning scope attribute, and
    /// the original audit identity and reason. Does not promote an observation.
    pub fn verified_promotion_receipt(
        &self,
        tenant: &str,
        key: &str,
        binding: (&str, &str),
        observation: &str,
        review: &PromotionRequest,
        deadline_ms: u64,
    ) -> Result<Option<IngestResponse>> {
        self.verified_direct_receipt(
            tenant,
            key,
            binding,
            Expected::Promotion(observation, review),
            deadline_ms,
        )
    }

    fn verified_direct_receipt(
        &self,
        tenant: &str,
        key: &str,
        binding: (&str, &str),
        expected: Expected<'_>,
        deadline_ms: u64,
    ) -> Result<Option<IngestResponse>> {
        if binding.0.is_empty()
            || binding.1.is_empty()
            || binding.0.len() > 4096
            || binding.1.len() > 4096
            || !(1..=1000).contains(&deadline_ms)
            || key.len() > 512
        {
            return Err(Error::InvalidInput(
                "invalid direct receipt binding or budget".into(),
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(deadline_ms));
        let mut lookup = self.ingest_receipts(
            tenant,
            &IngestReceiptRequest {
                keys: vec![key.to_owned()],
                deadline_ms,
            },
        )?;
        let Some(header) = lookup.receipts.pop().flatten() else {
            return Ok(None);
        };
        let head = lookup.snapshot_seq;
        let seq = header.commit_seq;
        let authority =
            LocalAuthoritySnapshot::capture_before(&self.storage, head, head, deadline)?;
        let (original, _record_memory): (DirectRecord, _) = self.direct_proof_row(
            &authority,
            durable_record_key(seq)?,
            DURABLE_RECORD_TYPE_URL,
            seq,
            deadline,
        )?;
        let obs = original.observation;
        let audit = original.audit;
        if original.format_version != 1
            || original.commit_seq != seq
            || audit.commit_seq != seq
            || audit.tenant_id != tenant
            || obs.commit_seq != seq
            || obs.tenant_id != tenant
            || obs.id != header.external_observation_id
            || obs.idempotency_key != key
            || obs.status != header.status
            || original
                .claim
                .as_ref()
                .map(|c| &c.id)
                .into_iter()
                .ne(header.claim_ids.iter())
        {
            return Err(corrupt_message(
                "original direct receipt differs from the idempotency index",
            ));
        }
        if obs
            .input
            .attributes
            .get(binding.0)
            .and_then(serde_json::Value::as_str)
            != Some(binding.1)
        {
            return Err(mismatch());
        }
        match expected {
            Expected::Creation if audit.action != "knowledge.ingest" => return Err(mismatch()),
            Expected::Creation => (),
            Expected::Promotion(id, review) => {
                if audit.action != "knowledge.promote"
                    || obs.id != id
                    || obs.status != ObservationStatus::Committed
                    || audit.subject != review.reviewer
                    || audit.outcome.strip_prefix("committed:") != Some(review.reason.as_str())
                    || review.expected_commit_seq == 0
                    || review.expected_commit_seq >= seq
                {
                    return Err(mismatch());
                }
                let before =
                    LocalAuthoritySnapshot::capture_before(&self.storage, head, seq - 1, deadline)?;
                let (stored, _review_memory): (StoredObject<ReviewVersion>, _) = self
                    .direct_proof_row(
                        &before,
                        object_key::<Observation>(tenant, id),
                        Observation::TYPE_URL,
                        review.expected_commit_seq,
                        deadline,
                    )?;
                let previous = stored.object;
                if stored.version != 1
                    || previous.id != id
                    || previous.tenant_id != tenant
                    || previous.commit_seq != review.expected_commit_seq
                    || previous.status != ObservationStatus::ReviewRequired
                {
                    return Err(mismatch());
                }
            }
        }
        deadline
            .check()
            .map_err(super::super::read::authority_read_error)?;
        let returned_bytes = obs.violations.iter().fold(0usize, |total, v| {
            total
                .saturating_add(std::mem::size_of::<GateViolation>())
                .saturating_add(v.rule_id.len())
                .saturating_add(v.reason_code.len())
                .saturating_add(v.message.len())
        });
        if returned_bytes > 256 * 1024 || audit.id.len() > 4096 {
            return Err(Error::Backpressure {
                code: "DIRECT_RECEIPT_BYTES".into(),
                message: "direct receipt metadata exceeds the response budget".into(),
            });
        }
        Ok(Some(IngestResponse {
            status: obs.status,
            external_observation_id: obs.id,
            claim_ids: header.claim_ids,
            violations: obs.violations,
            commit_seq: seq,
            trace_id: audit.id,
            idempotent_replay: true,
        }))
    }
    fn direct_proof_row<T: serde::de::DeserializeOwned>(
        &self,
        authority: &LocalAuthoritySnapshot,
        key: ResourceId,
        type_url: &str,
        seq: u64,
        deadline: Deadline,
    ) -> Result<(T, QueryResultLease)> {
        let mut rows = authority
            .objects
            .get_rows_with_options(
                std::slice::from_ref(&key),
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(super::super::read::authority_read_error)?;
        if rows.len() != 1 {
            return Err(corrupt_message("unaligned direct receipt point result"));
        }
        let row: SnapshotRow = rows.pop().flatten().ok_or_else(mismatch)?;
        if row.resource_id != key || row.type_url != type_url || row.schema_version != 1 {
            return Err(corrupt_message("invalid direct receipt point identity"));
        }
        if row.commit_seq.0 != seq {
            return Err(mismatch());
        }
        if row.payload.len() > MAX_RECEIPT_RECORD_BYTES {
            return Err(Error::Backpressure {
                code: "DIRECT_RECEIPT_BYTES".into(),
                message: "direct receipt payload exceeds 64 MiB".into(),
            });
        }
        let memory = self
            .query_result_memory
            .retain_encoded_payload(row.payload.len())?;
        let result = serde_json::from_slice(&row.payload)
            .map_err(|_| corrupt_message("invalid direct receipt payload"))?;
        deadline
            .check()
            .map_err(super::super::read::authority_read_error)?;
        Ok((result, memory))
    }
}
