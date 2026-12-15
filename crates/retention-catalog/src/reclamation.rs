//! Atomic logical Retired tombstones, not artifact deletion or lease authority.
use cognivium_common::Result;
use cognivium_types::{CommitSeq, Generation};
use serde::{Deserialize, Serialize};

use super::{RetentionCatalog, RetentionLifecycleState, RetentionOpenState, generation_batch};

pub const MAX_RETENTION_RECLAMATION_GENERATIONS: usize = generation_batch::MAX_GENERATIONS;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionReclamation {
    pub generations: Vec<Generation>,
    pub commit_seq: CommitSeq,
}

impl RetentionReclamation {
    pub fn validate(&self) -> Result<()> {
        generation_batch::validate(&self.generations, self.commit_seq)
    }
}

impl RetentionCatalog {
    /// Borrowed read-only preflight. The owner must hold its mutation gate
    /// across preflight/WAL/apply; this is neither a lease nor a revision token.
    pub fn validate_reclamation(&self, reclamation: &RetentionReclamation) -> Result<()> {
        reclamation.validate()?;
        let state = self.read()?;
        prepared_summary(&state, &reclamation.generations, reclamation.commit_seq)?;
        Ok(())
    }

    pub fn prepare_reclamation(
        &self,
        generations: &[Generation],
        commit_seq: CommitSeq,
    ) -> Result<RetentionReclamation> {
        generation_batch::validate(generations, commit_seq)?;
        let state = self.read()?;
        prepared_summary(&state, generations, commit_seq)?;
        Ok(RetentionReclamation {
            generations: generations.to_vec(),
            commit_seq,
        })
    }

    /// One all-or-error catalog revision. Does not perform physical I/O.
    pub fn reclaim(
        &self,
        generations: &[Generation],
        commit_seq: CommitSeq,
    ) -> Result<RetentionReclamation> {
        generation_batch::validate(generations, commit_seq)?;
        let mut state = self.write()?;
        let summary = prepared_summary(&state, generations, commit_seq)?;
        // Allocate the bounded receipt before any catalog mutation.
        let reclamation = RetentionReclamation {
            generations: generations.to_vec(),
            commit_seq,
        };
        for generation in generations {
            let record = state
                .entries
                .get_mut(generation)
                .expect("validated key under the same write lock");
            record.state = RetentionLifecycleState::Reclaimed;
            record.reclaimed_at = Some(commit_seq);
            record.artifact_pin = None;
        }
        state.summary = summary;
        Ok(reclamation)
    }
}

fn prepared_summary(
    state: &super::State,
    generations: &[Generation],
    commit_seq: CommitSeq,
) -> Result<super::RetentionCatalogSummary> {
    // Every caller validates the nonzero canonical commit before this helper.
    let durable_head = CommitSeq(commit_seq.0 - 1);
    let mut summary = state.summary.next_revision()?;
    for generation in generations {
        let record = state.entries.get(generation).ok_or_else(super::missing)?;
        super::artifact_snapshot::require_unpinned(record)?;
        if state.active == Some(*generation) {
            return Err(super::transition(
                "active retention generation cannot be reclaimed",
            ));
        }
        record.validate_for_open(RetentionOpenState::Retired, durable_head)?;
        summary = summary.transitioned(
            RetentionLifecycleState::Retired,
            RetentionLifecycleState::Reclaimed,
        )?;
        summary = summary.remove_artifact(
            record
                .artifact
                .as_ref()
                .expect("validated artifact binding")
                .total_bytes,
        )?;
    }
    Ok(summary)
}
