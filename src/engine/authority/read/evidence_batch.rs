//! Bounded, borrowed Evidence batches; no independent account or payload cache.
use super::*;
use cognivium_storage_api::TypeScanOptions;

const MAXIMUM_BATCH: usize = 256;
const RAW_FIXED: usize = 4096;
const RAW_PER_SLOT: usize = 4096;
const KEY_PER_SLOT: usize = 256;

impl LocalAuthoritySnapshot {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn read_evidence_batch(
        &self,
        tenant: &str,
        ids: &[String],
        maximum_payload_bytes: usize,
        options: &TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<()> {
        if ids.len() > MAXIMUM_BATCH || maximum_payload_bytes == 0 {
            return Err(Error::InvalidInput(
                "Evidence batch needs at most 256 slots and a positive payload limit".into(),
            ));
        }
        let deadline = options
            .work
            .with_budget(|work| Ok(options.deadline.min(work.deadline())))
            .map_err(authority_read_error)?;
        let read = BatchRead {
            snapshot: self,
            tenant,
            maximum_payload_bytes,
            options,
            memory,
            deadline,
        };
        read.visit(ids, 0, visitor)?;
        deadline.check().map_err(authority_read_error)
    }
}

struct BatchRead<'a> {
    snapshot: &'a LocalAuthoritySnapshot,
    tenant: &'a str,
    maximum_payload_bytes: usize,
    options: &'a TypeScanOptions,
    memory: &'a SharedMemoryBudget,
    deadline: Deadline,
}

enum Attempt {
    Complete(bool),
    Split,
    Singles,
}

impl BatchRead<'_> {
    fn visit(
        &self,
        ids: &[String],
        offset: usize,
        visitor: &mut AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<bool> {
        self.deadline.check().map_err(authority_read_error)?;
        if ids.is_empty() {
            return Ok(true);
        }
        if ids.len() == 1 {
            return self.single(ids, offset, visitor);
        }
        // attempt's entire backing and raw reservation drop before splitting.
        // At most eight bisections for 256 slots; attempts never refund work.
        match self.attempt(ids, offset, visitor)? {
            Attempt::Complete(keep_going) => Ok(keep_going),
            Attempt::Split => {
                let middle = ids.len() / 2;
                if !self.visit(&ids[..middle], offset, visitor)? {
                    return Ok(false);
                }
                self.visit(&ids[middle..], offset + middle, visitor)
            }
            Attempt::Singles => {
                for (index, id) in ids.iter().enumerate() {
                    if !self.single(std::slice::from_ref(id), offset + index, visitor)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }

    fn single(
        &self,
        ids: &[String],
        offset: usize,
        visitor: &mut AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<bool> {
        let mut seen = false;
        let mut keep_going = true;
        self.snapshot.read_retrieval_evidence(
            self.tenant,
            ids,
            self.maximum_payload_bytes,
            self.options,
            self.memory,
            &mut |value, owner| {
                // The callback borrows; it cannot retain the decoder's fee.
                let owned = (value, owner);
                seen = true;
                keep_going = visitor(offset, Some(&owned.0))?;
                Ok(keep_going)
            },
        )?;
        if !seen {
            keep_going = visitor(offset, None)?;
        }
        self.deadline.check().map_err(authority_read_error)?;
        Ok(keep_going)
    }

    fn attempt(
        &self,
        ids: &[String],
        offset: usize,
        visitor: &mut AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<Attempt> {
        let fixed = RAW_FIXED + ids.len() * RAW_PER_SLOT;
        let affordable = self
            .memory
            .available_bytes()
            .saturating_sub(fixed + RETRIEVAL_DECODER_FIXED)
            / (2 + RETRIEVAL_DECODER_FACTOR);
        let maximum = self.maximum_payload_bytes.min(affordable);
        if maximum == 0 {
            return Ok(Attempt::Split);
        }
        let raw_bytes = 2 * maximum + fixed;
        debug_assert!(
            object_key_max_bytes::<Evidence>() + std::mem::size_of::<ResourceId>() <= KEY_PER_SLOT
        );
        // Key metadata is retained alongside provider-owned materialization.
        let provider_peak = raw_bytes - ids.len() * KEY_PER_SLOT;
        let _raw_owner = self.memory.reserve(raw_bytes).map_err(|_| memory_limit())?;
        let mut keys = Vec::new();
        keys.try_reserve_exact(ids.len())
            .map_err(|_| memory_limit())?;
        keys.extend(ids.iter().map(|id| object_key::<Evidence>(self.tenant, id)));
        let rows = self.options.work.with_budget(|work| {
            let deadline = self.deadline.min(work.deadline());
            deadline.check()?;
            work.ensure_io(1)?;
            // A peak includes metadata and duplicate copies. It is not a
            // logical I/O bill. Tight I/O uses prepaid points instead.
            if work.remaining_io_bytes() < provider_peak as u64 {
                return Ok(None);
            }
            work.consume_candidates(ids.len())?;
            #[cfg(test)]
            super::evidence_probe::note();
            let rows = self.snapshot.objects.get_rows_with_payload_limits(
                &keys,
                maximum,
                provider_peak,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )?;
            if rows.len() != ids.len() {
                return Err(batch_contract("provider changed the number of input slots"));
            }
            let mut bytes = 0_u64;
            for row in rows.iter().flatten() {
                if row.payload.len() > maximum {
                    return Err(batch_contract(
                        "provider exceeded the per-row payload limit",
                    ));
                }
                bytes = bytes
                    .checked_add(row.payload.len() as u64)
                    .ok_or_else(|| batch_contract("batch payload size overflows"))?;
            }
            if bytes > provider_peak as u64 {
                return Err(batch_contract("provider exceeded the materialization peak"));
            }
            work.consume_io(bytes)?;
            deadline.check()?;
            Ok(Some(rows))
        });
        let rows = match rows {
            Ok(Some(rows)) => rows,
            Ok(None) => return Ok(Attempt::Singles),
            Err(error) if error.code == "STORAGE_LIMIT" => return Ok(Attempt::Split),
            Err(error) if error.code == "UNSUPPORTED_STORAGE_OPERATION" => {
                return Ok(Attempt::Singles);
            }
            Err(error) => return Err(authority_read_error(error)),
        };
        // The aggregate raw owner outlives the complete iterator backing,
        // including early stop, decode failure and callback unwind.
        for (slot, requested) in rows.into_iter().enumerate() {
            self.deadline.check().map_err(authority_read_error)?;
            let keep_going = if let Some(requested) = requested {
                let _decoder = reserve_retrieval_decoder(self.memory, requested.payload.len())?;
                let row = requested;
                let value =
                    self.snapshot
                        .decode_requested::<Evidence>(&row, self.tenant, &ids[slot])?;
                visitor(offset + slot, Some(&value))?
            } else {
                visitor(offset + slot, None)?
            };
            self.deadline.check().map_err(authority_read_error)?;
            if !keep_going {
                return Ok(Attempt::Complete(false));
            }
        }
        Ok(Attempt::Complete(true))
    }
}

fn batch_contract(message: &str) -> cognivium_common::StableError {
    cognivium_common::StableError::new("POINT_BUDGET_CONTRACT", message)
}

fn memory_limit() -> Error {
    Error::Backpressure {
        code: "AUTHORITY_RETRIEVAL_MEMORY".into(),
        message: "original query memory cannot admit an Evidence batch".into(),
    }
}

#[cfg(test)]
mod tests;
