use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::{bounded_json, corrupt, error};

pub(super) const LEDGER_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct DownloadProgress {
    pub package_digest: Digest,
    pub manifest_digest: Digest,
    pub verified_pages: u32,
    pub persisted_bytes: u64,
    pub prefix_digest: Digest,
    pub created_at_millis: u64,
    pub updated_at_millis: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LedgerEnvelope {
    format_version: u16,
    progress: DownloadProgress,
    progress_digest: Digest,
}

impl DownloadProgress {
    pub(super) fn initial(
        package_digest: Digest,
        manifest_digest: Digest,
        now_millis: u64,
    ) -> Self {
        Self {
            package_digest,
            manifest_digest,
            verified_pages: 0,
            persisted_bytes: 0,
            prefix_digest: Digest::blake3(&[]),
            created_at_millis: now_millis,
            updated_at_millis: now_millis,
        }
    }

    pub(super) fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-download-progress-v1\0");
        update_digest(&mut hasher, &self.package_digest);
        update_digest(&mut hasher, &self.manifest_digest);
        hasher.update(&self.verified_pages.to_be_bytes());
        hasher.update(&self.persisted_bytes.to_be_bytes());
        update_digest(&mut hasher, &self.prefix_digest);
        hasher.update(&self.created_at_millis.to_be_bytes());
        hasher.update(&self.updated_at_millis.to_be_bytes());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    pub(super) fn validate_basic(&self) -> Result<()> {
        for digest in [
            &self.package_digest,
            &self.manifest_digest,
            &self.prefix_digest,
        ] {
            validate_digest(digest)?;
        }
        if self.created_at_millis == 0 || self.updated_at_millis < self.created_at_millis {
            return Err(corrupt("replication download ledger time is invalid"));
        }
        Ok(())
    }
}

pub(super) fn encode(progress: &DownloadProgress, maximum: u64) -> Result<Vec<u8>> {
    progress.validate_basic()?;
    bounded_json::serialize(
        &LedgerEnvelope {
            format_version: LEDGER_FORMAT_VERSION,
            progress: progress.clone(),
            progress_digest: progress.canonical_digest(),
        },
        maximum,
    )
    .map_err(|value| {
        error(
            "REPLICATION_DOWNLOAD_LEDGER_WRITE",
            format!("replication download ledger serialization failed: {value}"),
        )
    })
}

pub(super) fn decode(bytes: &[u8]) -> Result<DownloadProgress> {
    let envelope: LedgerEnvelope = serde_json::from_slice(bytes)
        .map_err(|value| corrupt(format!("replication download ledger is invalid: {value}")))?;
    envelope.progress.validate_basic()?;
    if envelope.format_version != LEDGER_FORMAT_VERSION
        || envelope.progress_digest != envelope.progress.canonical_digest()
    {
        return Err(corrupt(
            "replication download ledger version or digest is invalid",
        ));
    }
    Ok(envelope.progress)
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Err(corrupt("replication download ledger digest is invalid"))
    } else {
        Ok(())
    }
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}
