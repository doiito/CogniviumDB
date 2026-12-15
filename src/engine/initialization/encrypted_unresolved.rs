//! Bounded, private evidence for commits whose client acknowledgement is
//! unknown. This is not a durable settlement or a permission to write.

use std::time::Duration;

use cognivium_common::{Deadline, stream_io::DigestWriter};
use cognivium_storage_local::LocalStorage;

use super::{encrypted_history::EncryptedRecordSource, encrypted_replay::visit_decoded_records};
use crate::engine::authority::AuthorityRepository;
use crate::{
    engine::{Error, Result, State, authority, storage_error},
    model::{DurableRecord, IntegrationOperation},
};

const DIGEST_DOMAIN: &[u8] = b"cognivium.encrypted.unresolved.replay.v1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct UnresolvedReplayEvidence {
    pub wal_head: u64,
    pub range_count: u64,
    pub record_count: u64,
    pub digest: [u8; 32],
}

/// The caller has already reconstructed State and Storage from the complete
/// authenticated WAL. Revisit every unresolved record against the *final*
/// receipts so a later duplicate key cannot silently replace an earlier one.
pub(super) fn verify(
    source: &impl EncryptedRecordSource,
    storage: &LocalStorage,
    state: &State,
) -> Result<Option<UnresolvedReplayEvidence>> {
    if source.unresolved_commits().is_empty() {
        return Ok(None);
    }
    let range_count = u64::try_from(source.unresolved_commits().len())
        .map_err(|_| corrupt("unresolved range count exceeds platform capacity"))?;
    verify_prefix(source, storage, state, source.head(), range_count).map(Some)
}

/// Recompute an earlier cumulative prefix after the WAL has gained more
/// records or unresolved ranges. The caller compares the returned digest to
/// authenticated, durable settlement metadata before adopting it.
pub(super) fn verify_prefix(
    source: &impl EncryptedRecordSource,
    storage: &LocalStorage,
    state: &State,
    covered_head: u64,
    covered_range_count: u64,
) -> Result<UnresolvedReplayEvidence> {
    let range_count = usize::try_from(covered_range_count)
        .map_err(|_| corrupt("unresolved prefix range count exceeds platform capacity"))?;
    let all_ranges = source.unresolved_commits();
    if range_count == 0 || range_count > all_ranges.len() {
        return Err(corrupt("unresolved prefix range count is invalid"));
    }
    let ranges = &all_ranges[..range_count];
    if covered_head < ranges[range_count - 1].last_commit_seq || covered_head > source.head() {
        return Err(corrupt("unresolved prefix head is outside WAL coverage"));
    }
    let head = storage.head().map_err(storage_error)?.0;
    if head != source.head() || state.commit_seq != head {
        return Err(corrupt(
            "unresolved replay head differs from private State or Storage",
        ));
    }
    let authority = storage.capture_authority(head, head)?;
    let mut digest = blake3::Hasher::new();
    digest.update(DIGEST_DOMAIN);
    digest.update(&covered_head.to_le_bytes());
    digest.update(&covered_range_count.to_le_bytes());
    let mut expected_count = 0_u64;
    for range in ranges {
        let length = range
            .last_commit_seq
            .checked_sub(range.first_commit_seq)
            .and_then(|delta| delta.checked_add(1))
            .ok_or_else(|| corrupt("unresolved range has invalid sequence coverage"))?;
        expected_count = expected_count
            .checked_add(length)
            .ok_or_else(|| corrupt("unresolved record count overflow"))?;
        for number in [
            range.segment_id,
            range.first_commit_seq,
            range.last_commit_seq,
        ] {
            digest.update(&number.to_le_bytes());
        }
    }
    let mut range_index = 0_usize;
    let mut next = ranges[0].first_commit_seq;
    let mut observed_count = 0_u64;
    let visited_head = visit_decoded_records(source, |record| {
        let seq = record.commit_seq();
        while range_index < ranges.len() && seq > ranges[range_index].last_commit_seq {
            if next != ranges[range_index].last_commit_seq.saturating_add(1) {
                return Err(corrupt("unresolved WAL range has a missing record"));
            }
            range_index += 1;
            if let Some(range) = ranges.get(range_index) {
                next = range.first_commit_seq;
            }
        }
        let Some(range) = ranges.get(range_index) else {
            return Ok(());
        };
        if seq < range.first_commit_seq {
            return Ok(());
        }
        if seq != next {
            return Err(corrupt("unresolved WAL record order differs from manifest"));
        }
        let mut canonical = DigestWriter::default();
        serde_json::to_writer(&mut canonical, &record)?;
        let (record_digest, _) = canonical.finish();
        let receipt_digest = receipt_digest(&record, state, authority.as_ref())?;
        digest.update(&seq.to_le_bytes());
        digest.update(&record_digest);
        digest.update(&receipt_digest);
        next = next
            .checked_add(1)
            .ok_or_else(|| corrupt("unresolved WAL sequence exhausted"))?;
        observed_count = observed_count
            .checked_add(1)
            .ok_or_else(|| corrupt("unresolved observed count overflow"))?;
        Ok(())
    })?;
    if visited_head != source.head() || observed_count != expected_count {
        return Err(corrupt(
            "unresolved replay evidence does not cover its WAL ranges",
        ));
    }
    Ok(UnresolvedReplayEvidence {
        wal_head: covered_head,
        range_count: covered_range_count,
        record_count: observed_count,
        digest: *digest.finalize().as_bytes(),
    })
}

fn receipt_digest(
    record: &DurableRecord,
    state: &State,
    authority: &dyn authority::AuthorityReadSnapshot,
) -> Result<[u8; 32]> {
    let mut writer = DigestWriter::default();
    match record {
        DurableRecord::Knowledge(item) => {
            let key = (
                item.observation.tenant_id.clone(),
                item.observation.idempotency_key.clone(),
            );
            let receipt = state
                .knowledge
                .idempotency
                .get(&key)
                .ok_or_else(|| corrupt("unresolved Knowledge receipt is missing"))?;
            if receipt.commit_seq != item.commit_seq {
                return Err(corrupt("unresolved Knowledge receipt sequence differs"));
            }
            serde_json::to_writer(&mut writer, receipt)?;
        }
        DurableRecord::Management(item) => {
            let key = (item.tenant_id.clone(), item.idempotency_key.clone());
            let receipt = state
                .knowledge
                .management_idempotency
                .get(&key)
                .ok_or_else(|| corrupt("unresolved Management receipt is missing"))?;
            if receipt.commit_seq != item.commit_seq {
                return Err(corrupt("unresolved Management receipt sequence differs"));
            }
            serde_json::to_writer(&mut writer, receipt)?;
        }
        DurableRecord::Integration(item) => match &item.operation {
            IntegrationOperation::RecordQueryAudit { page } => {
                let before = item
                    .commit_seq
                    .checked_sub(1)
                    .ok_or_else(|| corrupt("unresolved Query audit sequence is zero"))?;
                let locators = authority.query_audit_locators(
                    &item.tenant_id,
                    before,
                    item.commit_seq,
                    1,
                    2 * 1024,
                    Deadline::after(Duration::from_secs(30)),
                )?;
                let Some(locator) = locators.entries.first() else {
                    return Err(corrupt("unresolved Query audit locator is missing"));
                };
                if locators.entries.len() != 1
                    || locator.commit_seq != item.commit_seq
                    || locator.tenant_id != item.tenant_id
                    || locator.execution_id != page.execution_id
                    || locator.page_ordinal != page.page_ordinal
                {
                    return Err(corrupt("unresolved Query audit locator differs"));
                }
                serde_json::to_writer(
                    &mut writer,
                    &(
                        &item.tenant_id,
                        &page.execution_id,
                        page.page_ordinal,
                        item.commit_seq,
                    ),
                )?;
            }
            IntegrationOperation::ExpireMemoryBatch { batch } => {
                let key = (item.tenant_id.clone(), item.idempotency_key.clone());
                let receipt = state
                    .resource
                    .memory_ttl_idempotency
                    .get(&key)
                    .ok_or_else(|| corrupt("unresolved Memory TTL receipt is missing"))?;
                if receipt.response.commit_seq != item.commit_seq
                    || receipt.request_digest != batch.request_digest
                {
                    return Err(corrupt("unresolved Memory TTL receipt differs"));
                }
                serde_json::to_writer(&mut writer, &receipt.response)?;
            }
            _ => {
                let key = (item.tenant_id.clone(), item.idempotency_key.clone());
                let receipt = state
                    .resource
                    .integration_idempotency
                    .get(&key)
                    .ok_or_else(|| corrupt("unresolved Integration receipt is missing"))?;
                if receipt.commit_seq != item.commit_seq
                    || item.request_digest.as_ref().is_some_and(|expected| {
                        state.resource.integration_request_digests.get(&key) != Some(expected)
                    })
                {
                    return Err(corrupt("unresolved Integration receipt differs"));
                }
                serde_json::to_writer(&mut writer, receipt)?;
            }
        },
    }
    Ok(writer.finish().0)
}

fn corrupt(reason: &'static str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}
