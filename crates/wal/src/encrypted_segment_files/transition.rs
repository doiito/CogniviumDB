//! Authenticated in-memory manifest transitions after physical WAL verification.

use cognivium_common::Result;

use super::RecoveredCurrent;
use crate::{
    WalConfig, WalRetentionAnchor,
    encrypted_manifest::{Digest32, EncryptedManifest, SealedSegment, SettlementCheckpoint},
    model::{corrupt, limit},
};

pub(crate) enum ReplacementTransition {
    Rotate,
    RecoveredUnresolved(crate::encrypted_manifest::UnresolvedCommitRange),
    Settlement(SettlementCheckpoint),
    Retention {
        anchor: WalRetentionAnchor,
        epoch: u64,
    },
    PlannedRetention(PlannedRetentionTransition),
}

pub(crate) struct PlannedRetentionTransition {
    anchor: WalRetentionAnchor,
    epoch: u64,
    frozen_head: u64,
    prefix_len: usize,
}

impl PlannedRetentionTransition {
    pub(crate) fn new(
        anchor: WalRetentionAnchor,
        epoch: u64,
        frozen_head: u64,
        prefix_len: usize,
    ) -> Self {
        Self {
            anchor,
            epoch,
            frozen_head,
            prefix_len,
        }
    }
}

impl ReplacementTransition {
    pub(super) const fn requires_sealed_verification(&self) -> bool {
        matches!(self, Self::Retention { .. } | Self::PlannedRetention(_))
    }

    pub(super) fn apply(
        self,
        next: &mut EncryptedManifest,
        manifest: &EncryptedManifest,
        verified: &RecoveredCurrent,
        config: &WalConfig,
    ) -> Result<Option<u64>> {
        match self {
            Self::Retention { anchor, epoch } => {
                if anchor.commit_seq.checked_add(1) != Some(verified.next_commit_seq) {
                    return Err(corrupt(
                        "encrypted WAL retention anchor differs from verified head",
                    ));
                }
                next.sealed.clear();
                next.retention_anchor = Some(anchor);
                next.durable_head = verified.next_commit_seq - 1;
                Ok(Some(epoch))
            }
            Self::PlannedRetention(planned) => {
                apply_planned(next, manifest, verified, config, planned)
            }
            Self::Rotate => {
                append_verified_current(next, manifest, verified, config)?;
                Ok(None)
            }
            Self::RecoveredUnresolved(range) => {
                append_verified_current(next, manifest, verified, config)?;
                next.unresolved_commits.push(range);
                Ok(None)
            }
            Self::Settlement(checkpoint) => {
                append_verified_current(next, manifest, verified, config)?;
                next.settlement = Some(checkpoint);
                Ok(None)
            }
        }
    }
}

fn apply_planned(
    next: &mut EncryptedManifest,
    manifest: &EncryptedManifest,
    verified: &RecoveredCurrent,
    config: &WalConfig,
    planned: PlannedRetentionTransition,
) -> Result<Option<u64>> {
    let prefix_head = planned.prefix_len.checked_sub(1).map_or_else(
        || {
            next.retention_anchor
                .as_ref()
                .map_or(0, |anchor| anchor.commit_seq)
        },
        |index| {
            next.sealed
                .get(index)
                .map_or(0, |sealed| sealed.last_commit_seq)
        },
    );
    if planned.anchor.commit_seq != planned.frozen_head
        || planned.prefix_len > next.sealed.len()
        || prefix_head != planned.frozen_head
    {
        return Err(corrupt("encrypted WAL planned retention prefix differs"));
    }
    next.sealed.drain(..planned.prefix_len);
    if let Some(first) = next.sealed.first_mut() {
        first.previous_digest = None;
    }
    append_verified_current(next, manifest, verified, config)?;
    next.retention_anchor = Some(planned.anchor);
    Ok(Some(planned.epoch))
}

fn append_verified_current(
    next: &mut EncryptedManifest,
    manifest: &EncryptedManifest,
    verified: &RecoveredCurrent,
    config: &WalConfig,
) -> Result<()> {
    if verified.next_commit_seq <= manifest.current.first_commit_seq {
        return Ok(());
    }
    if next.sealed.len() >= config.max_sealed_segments {
        return Err(limit("encrypted WAL sealed segment capacity exhausted"));
    }
    let previous_digest = next.sealed.last().map(|old| old.digest);
    next.sealed.push(SealedSegment {
        identity: manifest.current.clone(),
        last_commit_seq: verified.next_commit_seq - 1,
        bytes: verified.observed_bytes,
        frame_count: verified.frame_count,
        digest: Digest32::blake3(verified.file_digest),
        previous_digest,
    });
    next.durable_head = verified.next_commit_seq - 1;
    Ok(())
}
