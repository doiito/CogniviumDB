//! Prepaid Evidence and current Claim points under one query work account.
use super::*;

// Local bounded points own one payload Vec plus fixed-size internal identity
// and type metadata. Allow Vec growth while retaining the separate decoder fee.
const RAW_FACTOR: usize = 2;
const RAW_FIXED: usize = 4096;

impl LocalAuthoritySnapshot {
    pub(super) fn read_retrieval_evidence(
        &self,
        tenant: &str,
        ids: &[String],
        maximum_payload_bytes: usize,
        options: &cognivium_storage_api::TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityRetrievalEvidenceVisitor<'_>,
    ) -> Result<()> {
        if maximum_payload_bytes == 0 {
            return Err(Error::InvalidInput(
                "retrieval Evidence payload limit must be positive".into(),
            ));
        }
        self.read_retrieval_points::<Evidence>(
            tenant,
            ids,
            maximum_payload_bytes,
            options,
            memory,
            visitor,
        )
    }

    pub(super) fn read_retrieval_points<T: AuthorityObject>(
        &self,
        tenant: &str,
        ids: &[String],
        maximum_payload_bytes: usize,
        options: &cognivium_storage_api::TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut dyn FnMut(T, cognivium_common::MemoryReservation) -> Result<bool>,
    ) -> Result<()> {
        let deadline = options
            .work
            .with_budget(|work| Ok(options.deadline.min(work.deadline())))
            .map_err(authority_read_error)?;
        for id in ids {
            deadline.check().map_err(authority_read_error)?;
            let io = options
                .work
                .with_budget(|work| {
                    work.ensure_io(1)?;
                    Ok(usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX))
                })
                .map_err(authority_read_error)?;
            // Derive an affordable ceiling from the existing decoder plan,
            // not a new record cap. Only its small raw portion is prepaid;
            // actual decoding pays its actual envelope after the bounded read.
            let affordable = memory
                .available_bytes()
                .saturating_sub(RAW_FIXED + RETRIEVAL_DECODER_FIXED)
                / (RAW_FACTOR + RETRIEVAL_DECODER_FACTOR);
            let maximum = maximum_payload_bytes.min(affordable);
            let effective = maximum.min(io);
            if effective == 0 {
                return Err(memory_limit());
            }
            let raw_bytes = effective
                .checked_mul(RAW_FACTOR)
                .and_then(|n| n.checked_add(RAW_FIXED))
                .ok_or_else(memory_limit)?;
            let raw_owner = memory.reserve(raw_bytes).map_err(|_| memory_limit())?;
            let key = object_key::<T>(tenant, id);
            let requested = options
                .work
                .with_budget(|work| {
                    #[cfg(test)]
                    if T::TYPE_URL == Evidence::TYPE_URL {
                        super::evidence_probe::note();
                    }
                    cognivium_storage_api::read_point_with_budget_at(
                        self.objects.as_ref(),
                        &key,
                        maximum,
                        deadline,
                        work,
                    )
                })
                .map_err(|error| {
                    if error.code == "STORAGE_LIMIT" && maximum < maximum_payload_bytes {
                        memory_limit()
                    } else if error.code == "STORAGE_LIMIT" {
                        Error::Backpressure {
                            code: "AUTHORITY_EVIDENCE_PAYLOAD_LIMIT".into(),
                            message: "Evidence exceeds the caller's admitted payload limit".into(),
                        }
                    } else {
                        authority_read_error(error)
                    }
                })?;
            let Some(requested) = requested else {
                continue;
            };
            let owner = reserve_retrieval_decoder(memory, requested.payload.len())?;
            // Rebind after the decoder owner for data-before-owner unwinding.
            let row = requested;
            let object = self.decode_keyed::<T>(&row, tenant, id, &key)?;
            deadline.check().map_err(authority_read_error)?;
            drop(row);
            drop(key);
            drop(raw_owner);
            if !visitor(object, owner)? {
                break;
            }
        }
        deadline.check().map_err(authority_read_error)
    }
}

pub(super) fn memory_limit() -> Error {
    Error::Backpressure {
        code: "AUTHORITY_RETRIEVAL_MEMORY".into(),
        message: "original query memory cannot admit authority input and decoder".into(),
    }
}

#[cfg(test)]
mod tests;
