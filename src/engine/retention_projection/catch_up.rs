use std::mem::size_of;

use cognivium_common::{Deadline, Digest, ResourceBudget, SharedMemoryBudget, StableError};
use cognivium_retention_api::RetentionAuthorityBinding;
use cognivium_retention_api::delta::{
    PreparedRetentionDeltaBatch, RetentionDeltaLineage, RetentionDeltaTarget,
};
use cognivium_types::CommitSeq;

use super::delta::{project_delta_batch, projection_scratch_bytes};
use crate::engine::authority::{AuthorityProjectionSourceDigest, AuthorityRepository};
use crate::engine::persistence::corrupt_message;
use crate::model::DurableRecord;
use crate::{Error, Result};

const MAX_DURABLE_RECORD_BATCH_ROWS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct RetentionCatchUpConfig {
    pub maximum_commits: usize,
    pub maximum_mutations_per_commit: usize,
    pub durable_record_batch_rows: usize,
}

impl RetentionCatchUpConfig {
    fn validate(self, store: &dyn RetentionDeltaTarget) -> Result<()> {
        if self.maximum_commits == 0
            || self.maximum_mutations_per_commit == 0
            || self.maximum_mutations_per_commit > store.maximum_batch_mutations()
            || self.durable_record_batch_rows == 0
            || self.durable_record_batch_rows > MAX_DURABLE_RECORD_BATCH_ROWS
        {
            return Err(Error::InvalidInput(
                "retention catch-up limits are invalid".into(),
            ));
        }
        Ok(())
    }

    fn scratch_bytes(self) -> Result<usize> {
        // Old/new authority projections and canonical-key maps are caller-owned.
        // PreparedRetentionDeltaBatch separately owns its one preparation charge.
        let projection =
            projection_scratch_bytes(self.maximum_mutations_per_commit).map_err(common_error)?;
        let batch_keys = self
            .durable_record_batch_rows
            .checked_mul(size_of::<String>() + 64)
            .ok_or_else(|| Error::InvalidInput("retention catch-up scratch overflows".into()))?;
        projection
            .checked_add(batch_keys)
            .ok_or_else(|| Error::InvalidInput("retention catch-up scratch overflows".into()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::engine) struct RetentionCatchUpReport {
    pub base_seq: CommitSeq,
    pub previous_delta_seq: CommitSeq,
    pub delta_seq: CommitSeq,
    pub examined_commits: u64,
    pub applied_commits: u64,
    pub applied_mutations: u64,
    pub authority_source_digest: Digest,
    pub delta_lineage_digest: Digest,
}

#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn catch_up_retention_delta(
    repository: &dyn AuthorityRepository,
    store: &dyn RetentionDeltaTarget,
    memory: &SharedMemoryBudget,
    base_authority: &RetentionAuthorityBinding,
    durable_head: CommitSeq,
    config: RetentionCatchUpConfig,
    deadline: Deadline,
    budget: &mut ResourceBudget,
) -> Result<RetentionCatchUpReport> {
    base_authority.validate().map_err(common_error)?;
    config.validate(store)?;
    if !store.shares_parent_memory(memory)
        || store.base_seq().0 != base_authority.head
        || durable_head < store.base_seq()
    {
        return Err(corrupt_message(
            "retention catch-up base, head, store, or parent memory disagree",
        ));
    }
    let commits = durable_head
        .0
        .checked_sub(base_authority.head)
        .ok_or_else(|| corrupt_message("retention catch-up commit range underflow"))?;
    if commits > u64::try_from(config.maximum_commits).unwrap_or(u64::MAX) {
        return Err(Error::Backpressure {
            code: "RETENTION_CATCH_UP_LIMIT".into(),
            message: "retention catch-up commit range exceeds its hard limit".into(),
        });
    }
    let previous_delta_seq = store.watermark();
    if previous_delta_seq < store.base_seq() || previous_delta_seq > durable_head {
        return Err(corrupt_message(
            "retention delta watermark is outside the catch-up range",
        ));
    }
    let _scratch = memory
        .reserve(config.scratch_bytes()?)
        .map_err(common_error)?;
    let base_digest = decode_blake3_digest(&base_authority.source_digest)?;
    let base = repository.capture_authority(durable_head.0, store.base_seq().0)?;
    let certified_base = base.projection_source()?;
    if certified_base.head() != base_authority.head || certified_base.digest() != base_digest {
        return Err(corrupt_message(
            "retention base authority binding does not match durable coverage",
        ));
    }
    let fixed = repository.capture_authority(durable_head.0, durable_head.0)?;
    let certified = fixed.projection_source()?;
    if certified.head() != durable_head.0 {
        return Err(corrupt_message(
            "fixed retention authority coverage does not match durable head",
        ));
    }
    let mut source_chain =
        AuthorityProjectionSourceDigest::resume(base_authority.head, base_digest);
    let mut expected_lineage = RetentionDeltaLineage::initial(store.base_seq());
    let actual_start_lineage = store.lineage().map_err(common_error)?;
    if previous_delta_seq == store.base_seq() && actual_start_lineage != expected_lineage {
        return Err(corrupt_message(
            "empty retention delta lineage does not match its base",
        ));
    }
    let mut examined_commits = 0_u64;
    let mut applied_commits = 0_u64;
    let mut applied_mutations = 0_u64;
    fixed.visit_durable_records(
        store.base_seq(),
        durable_head,
        config.durable_record_batch_rows,
        deadline,
        &mut |record: &DurableRecord| {
            budget.consume_candidates(1).map_err(common_error)?;
            source_chain.append_record(record)?;
            examined_commits = examined_commits
                .checked_add(1)
                .ok_or_else(|| corrupt_message("retention catch-up commit count overflow"))?;
            let seq = record.commit_seq();
            let before = repository.capture_authority(durable_head.0, seq - 1)?;
            let after = repository.capture_authority(durable_head.0, seq)?;
            let batch = project_delta_batch(
                record,
                before.as_ref(),
                after.as_ref(),
                config.maximum_mutations_per_commit,
            )?;
            budget
                .consume_candidates(batch.mutations.len())
                .map_err(common_error)?;
            let prepared = PreparedRetentionDeltaBatch::prepare(
                &batch,
                config.maximum_mutations_per_commit,
                memory,
                deadline,
            )
            .map_err(common_error)?;
            expected_lineage = expected_lineage
                .advance(&prepared, deadline)
                .map_err(common_error)?;
            if CommitSeq(seq) <= previous_delta_seq {
                if CommitSeq(seq) == previous_delta_seq && expected_lineage != actual_start_lineage
                {
                    return Err(corrupt_message(
                        "retention delta prefix lineage disagrees with durable authority",
                    ));
                }
                return Ok(());
            }
            store
                .apply_prepared(prepared, deadline)
                .map_err(common_error)?;
            if store.lineage().map_err(common_error)? != expected_lineage {
                return Err(corrupt_message(
                    "retention delta lineage changed during catch-up",
                ));
            }
            applied_commits = applied_commits
                .checked_add(1)
                .ok_or_else(|| corrupt_message("retention applied commit count overflow"))?;
            applied_mutations =
                applied_mutations
                    .checked_add(u64::try_from(batch.mutations.len()).map_err(|_| {
                        corrupt_message("retention applied mutation count exceeds u64")
                    })?)
                    .ok_or_else(|| corrupt_message("retention applied mutation count overflow"))?;
            Ok(())
        },
    )?;
    if examined_commits != commits
        || source_chain.head() != certified.head()
        || source_chain.digest() != certified.digest()
        || store.watermark() != durable_head
        || store.lineage().map_err(common_error)? != expected_lineage
    {
        return Err(corrupt_message(
            "retention catch-up coverage, source digest, watermark, or lineage disagrees",
        ));
    }
    store.verify_delta(budget).map_err(common_error)?;
    Ok(RetentionCatchUpReport {
        base_seq: store.base_seq(),
        previous_delta_seq,
        delta_seq: store.watermark(),
        examined_commits,
        applied_commits,
        applied_mutations,
        authority_source_digest: Digest::from_blake3_bytes(certified.digest()),
        delta_lineage_digest: expected_lineage.digest(),
    })
}

fn decode_blake3_digest(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt_message(
            "retention authority source digest format is invalid",
        ));
    }
    let mut output = [0_u8; 32];
    for (index, pair) in digest
        .value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .enumerate()
    {
        let high = hex(pair[0])?;
        let low = hex(pair[1])?;
        output[index] = (high << 4) | low;
    }
    Ok(output)
}

fn hex(value: u8) -> Result<u8> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err(corrupt_message(
            "retention authority source digest is not canonical lowercase hex",
        )),
    }
}

fn common_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable
        || matches!(
            error.code.as_str(),
            "BUDGET_EXCEEDED" | "RETENTION_DELTA_LIMIT" | "RETENTION_CATCH_UP_LIMIT"
        )
    {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        corrupt_message(format!("{}: {}", error.code, error.message))
    }
}
