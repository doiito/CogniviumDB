//! Domain-separated, allocation-free fingerprints for retention plan facts.

use std::io::Write;

use cognivium_common::Result;

use crate::{
    WalRetentionAnchor,
    encrypted_manifest::{Digest32, EncryptedManifest, SealedSegment, SegmentIdentity},
    model::{corrupt, limit},
};

pub(in crate::encrypted_runtime) fn history(manifest: &EncryptedManifest) -> Result<[u8; 32]> {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.encrypted.wal.retention-history.v1\0");
    match &manifest.retention_anchor {
        Some(anchor) => {
            digest.update(&[1]);
            serde_json::to_writer(HashWriter(&mut digest), anchor)
                .map_err(|_| corrupt("encrypted WAL retention anchor is invalid"))?;
            digest.update(b"\0anchor-end");
        }
        None => {
            digest.update(&[0]);
        }
    };
    digest.update(&manifest.retention_generation.unwrap_or(0).to_le_bytes());
    digest.update(&checked_len(manifest.unresolved_commits.len())?.to_le_bytes());
    for range in &manifest.unresolved_commits {
        digest.update(&range.segment_id.to_le_bytes());
        digest.update(&range.first_commit_seq.to_le_bytes());
        digest.update(&range.last_commit_seq.to_le_bytes());
    }
    match &manifest.settlement {
        Some(settlement) => {
            digest.update(&[1]);
            digest.update(&settlement.covered_range_count.to_le_bytes());
            digest.update(&settlement.covered_head.to_le_bytes());
            digest.update(&settlement.record_count.to_le_bytes());
            digest.update(&settlement.replay_digest.blake3_bytes());
            update_optional_digest(&mut digest, settlement.predecessor.as_ref());
        }
        None => {
            digest.update(&[0]);
        }
    };
    Ok(*digest.finalize().as_bytes())
}

pub(in crate::encrypted_runtime) fn manifest_model(
    manifest: &EncryptedManifest,
) -> Result<[u8; 32]> {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.encrypted.wal.retention-manifest-model.v1\0");
    digest.update(&manifest.format_version.to_le_bytes());
    digest.update(&manifest.generation.to_le_bytes());
    digest.update(&manifest.database_id);
    digest.update(&manifest.security_domain);
    digest.update(&manifest.durable_head.to_le_bytes());
    digest.update(&prefix(&manifest.sealed)?);
    digest.update(&history(manifest)?);
    digest.update(&identity(&manifest.current)?);
    Ok(*digest.finalize().as_bytes())
}

pub(super) fn predecessor(
    anchor: Option<&WalRetentionAnchor>,
    epoch: Option<u64>,
) -> Result<[u8; 32]> {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.encrypted.wal.retention-predecessor.v1\0");
    match anchor {
        Some(anchor) => {
            digest.update(&[1]);
            serde_json::to_writer(HashWriter(&mut digest), anchor)
                .map_err(|_| corrupt("encrypted WAL retention predecessor is invalid"))?;
            digest.update(b"\0anchor-end");
        }
        None => {
            digest.update(&[0]);
        }
    }
    match epoch {
        Some(epoch) => {
            digest.update(&[1]);
            digest.update(&epoch.to_le_bytes());
        }
        None => {
            digest.update(&[0]);
        }
    }
    Ok(*digest.finalize().as_bytes())
}

pub(super) fn prefix(segments: &[SealedSegment]) -> Result<[u8; 32]> {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.encrypted.wal.retention-prefix.v1\0");
    digest.update(&checked_len(segments.len())?.to_le_bytes());
    for segment in segments {
        digest.update(&identity(&segment.identity)?);
        digest.update(&segment.last_commit_seq.to_le_bytes());
        digest.update(&segment.bytes.to_le_bytes());
        digest.update(&segment.frame_count.to_le_bytes());
        digest.update(&segment.digest.blake3_bytes());
        update_optional_digest(&mut digest, segment.previous_digest.as_ref());
    }
    Ok(*digest.finalize().as_bytes())
}

pub(super) fn identity(identity: &SegmentIdentity) -> Result<[u8; 32]> {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.encrypted.wal.retention-identity.v1\0");
    digest.update(&identity.id.to_le_bytes());
    digest.update(&identity.generation.to_le_bytes());
    digest.update(&identity.object_id);
    digest.update(&checked_len(identity.key_id.len())?.to_le_bytes());
    digest.update(identity.key_id.as_bytes());
    digest.update(&identity.first_commit_seq.to_le_bytes());
    digest.update(&identity.header_digest.blake3_bytes());
    digest.update(&identity.witness_header_digest.blake3_bytes());
    Ok(*digest.finalize().as_bytes())
}

fn update_optional_digest(hasher: &mut blake3::Hasher, value: Option<&Digest32>) {
    match value {
        Some(value) => {
            hasher.update(&[1]);
            hasher.update(&value.blake3_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

fn checked_len(length: usize) -> Result<u64> {
    u64::try_from(length).map_err(|_| limit("encrypted WAL retention count exhausted"))
}

struct HashWriter<'a>(&'a mut blake3::Hasher);

impl Write for HashWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
