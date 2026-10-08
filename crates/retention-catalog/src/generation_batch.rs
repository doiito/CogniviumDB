//! Canonical borrowed bounds shared by logical terminal transitions.
use cognivium_common::Result;
use cognivium_types::{CommitSeq, Generation};

pub(super) const MAX_GENERATIONS: usize = 256;

pub(super) fn validate(generations: &[Generation], commit_seq: CommitSeq) -> Result<()> {
    if commit_seq.0 == 0
        || generations.is_empty()
        || generations.len() > MAX_GENERATIONS
        || generations[0].0 == 0
        || generations.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(super::transition(
            "retention terminal transition requires a bounded ordered unique set and commit",
        ));
    }
    Ok(())
}
