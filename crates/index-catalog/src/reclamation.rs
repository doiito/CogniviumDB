//! Borrowed canonical admission before a durable reclamation is appended.
use super::*;

pub const MAX_INDEX_RECLAMATION_GENERATIONS: usize = 256;

impl IndexCatalog {
    /// Owner holds its mutation gate through preflight/WAL/apply. Empty sets
    /// preserve policy no-op receipts; nonempty selections must be canonical.
    pub fn validate_reclamation(&self, request: &Reclamation) -> Result<()> {
        validate_selection(&request.generations, request.commit_seq)?;
        let state = self.read()?;
        require_retired(
            &state,
            &request.index_id,
            &request.generations,
            request.commit_seq,
        )
    }

    /// Selected-only borrowed inventory; no FS or reentry under this read lock.
    pub fn visit_selected_bindings<E>(
        &self,
        index_id: &IndexId,
        generations: &[Generation],
        mut visitor: impl FnMut(Generation, Option<&Digest>) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        validate_generations(generations)?;
        let state = self.read()?;
        let mut key = (index_id.clone(), Generation(0));
        for generation in generations {
            key.1 = *generation;
            if !state.entries.contains_key(&key) {
                return Err(StableError::new(
                    "GENERATION_NOT_FOUND",
                    "index generation is missing",
                ));
            }
        }
        for generation in generations {
            key.1 = *generation;
            let record = &state.entries[&key];
            if let Err(error) = visitor(
                *generation,
                record
                    .artifact
                    .as_ref()
                    .map(|binding| &binding.manifest_digest),
            ) {
                return Ok(Err(error));
            }
        }
        Ok(Ok(()))
    }
}

fn validate_selection(generations: &[Generation], commit_seq: CommitSeq) -> Result<()> {
    if commit_seq.0 == 0 {
        return Err(invalid_transition("reclamation commit must be nonzero"));
    }
    validate_generations(generations)
}

fn validate_generations(generations: &[Generation]) -> Result<()> {
    if generations.len() > MAX_INDEX_RECLAMATION_GENERATIONS
        || generations
            .first()
            .is_some_and(|generation| generation.0 == 0)
        || generations.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(invalid_transition(
            "reclamation selection must be bounded and canonical",
        ));
    }
    Ok(())
}

pub(super) fn require_retired(
    state: &State,
    index_id: &IndexId,
    generations: &[Generation],
    commit_seq: CommitSeq,
) -> Result<()> {
    // One scratch key, not a clone per record or a copy of provider config.
    let mut key = (index_id.clone(), Generation(0));
    for generation in generations {
        key.1 = *generation;
        let record = state.entries.get(&key).ok_or_else(|| {
            StableError::new("GENERATION_NOT_FOUND", "index generation is missing")
        })?;
        if record.state != LifecycleState::Retired
            || record
                .retired_at
                .is_none_or(|retired| retired >= commit_seq)
            || record.reclaimed_at.is_some()
            || state.active.get(index_id) == Some(generation)
            || record.descriptor.id != *index_id
            || record.descriptor.generation != *generation
        {
            return Err(invalid_transition(
                "only a previously retired generation can be reclaimed",
            ));
        }
        state
            .live
            .require_membership(&key, Some(record.descriptor.capabilities.consistency))?;
    }
    artifact_snapshot::require_unpinned(state, index_id, generations)
}

#[cfg(test)]
mod tests;
