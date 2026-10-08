//! Bounded logical discard; never deletes artifacts or certifies physical space.
use cognivium_common::Result;
use cognivium_types::{CommitSeq, Generation};
use serde::{Deserialize, Serialize};

use super::{
    RetentionCatalog, RetentionGenerationRecord, RetentionLifecycleState, invalid, missing,
    transition, validate_bound_artifact, validate_failure_code, validate_record,
};

pub const MAX_RETENTION_FAILED_DISCARD_GENERATIONS: usize = 256;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionFailedDiscard {
    pub generations: Vec<Generation>,
    pub commit_seq: CommitSeq,
}

impl RetentionFailedDiscard {
    pub fn validate(&self) -> Result<()> {
        if self.commit_seq.0 == 0
            || self.generations.is_empty()
            || self.generations.len() > MAX_RETENTION_FAILED_DISCARD_GENERATIONS
            || self.generations[0].0 == 0
            || self.generations.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(transition(
                "failed retention discard requires a bounded ordered unique set and commit",
            ));
        }
        Ok(())
    }
}

impl RetentionCatalog {
    /// Read-only preflight, not a revision/lease authorization. Hold the owner's
    /// mutation gate across this call, durable commit and actual application.
    pub fn prepare_failed_discard(
        &self,
        generations: &[Generation],
        commit_seq: CommitSeq,
    ) -> Result<RetentionFailedDiscard> {
        let discard = bounded_discard(generations, commit_seq)?;
        let state = self.read()?;
        prepared_summary(&state, &discard)?;
        Ok(discard)
    }

    /// One atomic revision. Retains tombstones, failure evidence and optional
    /// artifact identity; callers separately govern leases and physical cleanup.
    pub fn discard_failed(
        &self,
        generations: &[Generation],
        commit_seq: CommitSeq,
    ) -> Result<RetentionFailedDiscard> {
        let discard = bounded_discard(generations, commit_seq)?;
        let mut state = self.write()?;
        let summary = prepared_summary(&state, &discard)?;
        // All keys, record shapes and arithmetic were validated under this
        // same write lock. No fallible work or allocation after mutation starts.
        for generation in &discard.generations {
            let record = state
                .entries
                .get_mut(generation)
                .expect("validated key under write lock");
            record.state = RetentionLifecycleState::Reclaimed;
            record.reclaimed_at = Some(commit_seq);
        }
        state.summary = summary;
        Ok(discard)
    }
}

fn bounded_discard(
    generations: &[Generation],
    commit_seq: CommitSeq,
) -> Result<RetentionFailedDiscard> {
    // Reject the bound before copying any caller-controlled collection.
    if generations.len() > MAX_RETENTION_FAILED_DISCARD_GENERATIONS {
        return Err(transition(
            "failed retention discard exceeds its batch limit",
        ));
    }
    let discard = RetentionFailedDiscard {
        generations: generations.to_vec(),
        commit_seq,
    };
    discard.validate()?;
    Ok(discard)
}

fn prepared_summary(
    state: &super::State,
    discard: &RetentionFailedDiscard,
) -> Result<super::RetentionCatalogSummary> {
    let mut summary = state.summary.next_revision()?;
    for generation in &discard.generations {
        let record = state.entries.get(generation).ok_or_else(missing)?;
        if record.state != RetentionLifecycleState::Failed
            || state.active == Some(*generation)
            || discard.commit_seq <= record.target_seq
            || discard.commit_seq <= record.watermark.delta_seq
        {
            return Err(transition(
                "only an older failed retention generation can be discarded",
            ));
        }
        validate_record(record)?;
        summary = summary.transitioned(
            RetentionLifecycleState::Failed,
            RetentionLifecycleState::Reclaimed,
        )?;
        if let Some(artifact) = &record.artifact {
            summary = summary.remove_artifact(artifact.total_bytes)?;
        }
    }
    Ok(summary)
}

pub(super) fn validate_failed_origin(record: &RetentionGenerationRecord) -> Result<()> {
    validate_failure_code(
        record
            .failure_code
            .as_deref()
            .ok_or_else(|| invalid("failed retention origin has no code"))?,
    )?;
    if record.activated_at.is_some() || record.retired_at.is_some() {
        return Err(invalid(
            "failed retention origin has live lifecycle timestamps",
        ));
    }
    if record.artifact.is_some() {
        validate_bound_artifact(record)
    } else if record.watermark.base_seq.0 == 0 && record.watermark.delta_seq.0 == 0 {
        Ok(())
    } else {
        Err(invalid(
            "unbound failed retention origin must keep its zero watermark",
        ))
    }
}

pub(super) fn validate_reclaimed(record: &RetentionGenerationRecord) -> Result<()> {
    let reclaimed = record
        .reclaimed_at
        .ok_or_else(|| invalid("reclaimed retention has no commit"))?;
    if reclaimed <= record.target_seq || reclaimed <= record.watermark.delta_seq {
        return Err(invalid(
            "reclaimed retention commit is not after its source prefix",
        ));
    }
    if record.failure_code.is_some() {
        validate_failed_origin(record)
    } else {
        validate_bound_artifact(record)?;
        let activated = record
            .activated_at
            .ok_or_else(|| invalid("retired reclamation has no activation"))?;
        if activated != record.watermark.delta_seq
            || record
                .retired_at
                .is_none_or(|retired| retired <= activated || retired >= reclaimed)
        {
            return Err(invalid("retired reclamation lifecycle timestamps disagree"));
        }
        Ok(())
    }
}
