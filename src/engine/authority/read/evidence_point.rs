//! Paid raw materialization and decoding, borrowing an original mutable budget.
use super::*;

const RAW_FACTOR: usize = 2;
const RAW_FIXED: usize = 4096;

impl LocalAuthoritySnapshot {
    pub(super) fn read_evidence_point(
        &self,
        tenant: &str,
        id: &str,
        read: &mut EvidencePointRead<'_>,
        visitor: &mut AuthorityEvidenceVisitor<'_>,
    ) -> Result<bool> {
        let EvidencePointRead {
            memory,
            maximum_payload_bytes,
            deadline,
            work,
        } = read;
        let endpoint = deadline.map_or(work.deadline(), |d| d.min(work.deadline()));
        endpoint.check().map_err(authority_read_error)?;
        work.ensure_candidates(1).map_err(authority_read_error)?;
        work.ensure_io(1).map_err(authority_read_error)?;
        let affordable = memory
            .available_bytes()
            .saturating_sub(RAW_FIXED + RETRIEVAL_DECODER_FIXED)
            / (RAW_FACTOR + RETRIEVAL_DECODER_FACTOR);
        let maximum = (*maximum_payload_bytes).min(affordable);
        let effective =
            maximum.min(usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX));
        if effective == 0 {
            return Err(evidence::memory_limit());
        }
        let _raw_owner = memory
            .reserve(effective * RAW_FACTOR + RAW_FIXED)
            .map_err(|_| evidence::memory_limit())?;
        let key = object_key::<Evidence>(tenant, id);
        #[cfg(test)]
        super::evidence_probe::note();
        let requested = cognivium_storage_api::read_point_with_budget_options(
            self.objects.as_ref(),
            &key,
            maximum,
            PointBatchOptions {
                deadline: *deadline,
                observer: None,
            },
            work,
        )
        .map_err(|e| {
            if e.code == "STORAGE_LIMIT" && maximum < *maximum_payload_bytes {
                evidence::memory_limit()
            } else if e.code == "STORAGE_LIMIT" {
                Error::Backpressure {
                    code: "AUTHORITY_EVIDENCE_PAYLOAD_LIMIT".into(),
                    message: "Evidence exceeds the caller's admitted payload limit".into(),
                }
            } else {
                authority_read_error(e)
            }
        })?;
        let Some(requested) = requested else {
            return Ok(false);
        };
        let _decoder = reserve_retrieval_decoder(memory, requested.payload.len())?;
        let row = requested;
        let value = self.decode_requested::<Evidence>(&row, tenant, id)?;
        endpoint.check().map_err(authority_read_error)?;
        visitor(&value)?;
        endpoint.check().map_err(authority_read_error)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
