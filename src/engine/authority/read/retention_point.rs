//! Borrowed Claim/Resource bodies, paid before raw materialization and decode.
use super::*;

const RAW_FIXED: usize = 4096;
const CLOSURE_FIXED: usize = 8192;
const MAXIMUM_CLOSURE_BYTES: usize = 4096;

impl LocalAuthoritySnapshot {
    pub(super) fn read_retention_point<T: AuthorityObject>(
        &self,
        tenant: &str,
        id: &str,
        read: &mut EvidencePointRead<'_>,
        visitor: &mut dyn FnMut(&T, usize) -> Result<bool>,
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
        let fixed = RAW_FIXED
            + if self.closures.is_some() {
                CLOSURE_FIXED
            } else {
                0
            };
        let affordable = memory
            .available_bytes()
            .saturating_sub(fixed + RETRIEVAL_DECODER_FIXED)
            / (2 + RETRIEVAL_DECODER_FACTOR);
        let maximum = (*maximum_payload_bytes).min(affordable);
        let effective =
            maximum.min(usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX));
        if effective == 0 {
            return Err(evidence::memory_limit());
        }
        let _raw = memory
            .reserve(effective * 2 + fixed)
            .map_err(|_| evidence::memory_limit())?;
        let options = PointBatchOptions {
            deadline: *deadline,
            observer: None,
        };
        let row = cognivium_storage_api::read_point_with_budget_options(
            self.objects.as_ref(),
            &object_key::<T>(tenant, id),
            maximum,
            options.clone(),
            work,
        )
        .map_err(|error| {
            if error.code == "STORAGE_LIMIT" && maximum < *maximum_payload_bytes {
                evidence::memory_limit()
            } else {
                authority_read_error(error)
            }
        })?;
        let Some(row) = row else {
            return Ok(false);
        };
        let payload_bytes = row.payload.len();
        let _decoder = reserve_retrieval_decoder(memory, payload_bytes)?;
        let object = self.decode_requested::<T>(&row, tenant, id)?;
        let closure = if let Some(closures) = &self.closures {
            cognivium_storage_api::read_point_with_budget_options(
                closures.as_ref(),
                &closure_key(&object),
                MAXIMUM_CLOSURE_BYTES,
                options,
                work,
            )
            .map_err(authority_read_error)?
        } else {
            None
        };
        let object = self.apply_closure(object, closure.as_ref())?;
        endpoint.check().map_err(authority_read_error)?;
        visitor(&object, payload_bytes)?;
        endpoint.check().map_err(authority_read_error)?;
        Ok(true)
    }
}
