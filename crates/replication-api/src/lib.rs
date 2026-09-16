#![forbid(unsafe_code)]

use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};

mod source_state;

pub use source_state::ReplicationSourceState;

pub const REPLICATION_FORMAT_VERSION: u16 = 1;
pub const MAX_REPLICATION_PAGES: usize = 1_048_576;
pub const MAX_REPLICATION_RECORD_BYTES: u32 = 64 * 1024 * 1024;
pub const MAX_REPLICATION_PAGE_BYTES: u32 = MAX_REPLICATION_RECORD_BYTES + 16;

macro_rules! replication_id {
    ($name:ident, $label:literal) => {
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn parse(value: impl Into<String>) -> Result<Self> {
                let value = value.into();
                if value.is_empty()
                    || value.len() > 128
                    || !value.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
                {
                    return Err(invalid(concat!($label, " is invalid")));
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

replication_id!(LineageId, "replication lineage");
replication_id!(SourceId, "replication source");

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationSeed {
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
    pub base_commit_seq: u64,
    pub backup_manifest_digest: Digest,
}

impl ReplicationSeed {
    pub fn validate(&self) -> Result<()> {
        if self.term == 0 {
            return Err(invalid("replication seed term must be nonzero"));
        }
        validate_digest(&self.backup_manifest_digest, "replication seed digest")
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-seed-v1\0");
        update_string(&mut hasher, self.lineage_id.as_str());
        update_string(&mut hasher, self.source_id.as_str());
        hasher.update(&self.term.to_be_bytes());
        hasher.update(&self.base_commit_seq.to_be_bytes());
        update_digest(&mut hasher, &self.backup_manifest_digest);
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReplicationCodec {
    Raw,
    AdaptiveLz4Fast,
    AdaptiveZstdLevel1,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationPage {
    pub ordinal: u32,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub encoded_offset: u64,
    pub encoded_bytes: u32,
    pub decoded_bytes: u32,
    pub codec: ReplicationCodec,
    pub decoded_crc32: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationBatch {
    pub format_version: u16,
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
    pub seed_digest: Digest,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub record_count: u64,
    pub previous_package_digest: Digest,
    pub payload_bytes: u64,
    pub payload_digest: Digest,
    pub pages: Vec<ReplicationPage>,
    pub package_digest: Digest,
}

impl ReplicationBatch {
    pub fn validate(&self) -> Result<()> {
        if self.format_version != REPLICATION_FORMAT_VERSION || self.term == 0 {
            return Err(invalid("replication batch version or term is invalid"));
        }
        let expected_records = self
            .last_commit_seq
            .checked_sub(self.first_commit_seq)
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| invalid("replication batch commit range is invalid"))?;
        if expected_records != self.record_count
            || self.payload_bytes == 0
            || self.pages.is_empty()
            || self.pages.len() > MAX_REPLICATION_PAGES
        {
            return Err(invalid("replication batch shape is invalid"));
        }
        for (name, digest) in [
            ("seed", &self.seed_digest),
            ("previous package", &self.previous_package_digest),
            ("payload", &self.payload_digest),
            ("package", &self.package_digest),
        ] {
            validate_digest(digest, name)?;
        }
        let mut next_commit = self.first_commit_seq;
        let mut next_offset = 0_u64;
        for (ordinal, page) in self.pages.iter().enumerate() {
            if page.ordinal as usize != ordinal
                || page.first_commit_seq != next_commit
                || page.last_commit_seq < page.first_commit_seq
                || page.encoded_offset != next_offset
                || page.encoded_bytes == 0
                || page.encoded_bytes > MAX_REPLICATION_PAGE_BYTES
                || page.decoded_bytes == 0
                || page.decoded_bytes > MAX_REPLICATION_PAGE_BYTES
            {
                return Err(invalid("replication page coverage is invalid"));
            }
            next_commit = page
                .last_commit_seq
                .checked_add(1)
                .ok_or_else(|| invalid("replication page commit range overflows"))?;
            next_offset = next_offset
                .checked_add(u64::from(page.encoded_bytes))
                .ok_or_else(|| invalid("replication page payload range overflows"))?;
        }
        if next_commit != self.last_commit_seq.saturating_add(1)
            || next_offset != self.payload_bytes
            || self.canonical_digest() != self.package_digest
        {
            return Err(invalid("replication batch coverage or digest disagrees"));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-batch-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_string(&mut hasher, self.lineage_id.as_str());
        update_string(&mut hasher, self.source_id.as_str());
        hasher.update(&self.term.to_be_bytes());
        update_digest(&mut hasher, &self.seed_digest);
        hasher.update(&self.first_commit_seq.to_be_bytes());
        hasher.update(&self.last_commit_seq.to_be_bytes());
        hasher.update(&self.record_count.to_be_bytes());
        update_digest(&mut hasher, &self.previous_package_digest);
        hasher.update(&self.payload_bytes.to_be_bytes());
        update_digest(&mut hasher, &self.payload_digest);
        hasher.update(&(self.pages.len() as u64).to_be_bytes());
        for page in &self.pages {
            hasher.update(&page.ordinal.to_be_bytes());
            hasher.update(&page.first_commit_seq.to_be_bytes());
            hasher.update(&page.last_commit_seq.to_be_bytes());
            hasher.update(&page.encoded_offset.to_be_bytes());
            hasher.update(&page.encoded_bytes.to_be_bytes());
            hasher.update(&page.decoded_bytes.to_be_bytes());
            hasher.update(&[match page.codec {
                ReplicationCodec::Raw => 0,
                ReplicationCodec::AdaptiveLz4Fast => 1,
                ReplicationCodec::AdaptiveZstdLevel1 => 2,
            }]);
            hasher.update(&page.decoded_crc32.to_be_bytes());
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationReceiverState {
    pub seed: ReplicationSeed,
    pub source_id: SourceId,
    pub installed_head: u64,
    pub term: u64,
    pub last_package_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationTermTransition {
    pub lineage_id: LineageId,
    pub previous_source_id: SourceId,
    pub next_source_id: SourceId,
    pub previous_term: u64,
    pub next_term: u64,
    pub installed_head: u64,
    pub last_package_digest: Digest,
    pub seed_digest: Digest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchAdmission {
    Install,
    AlreadyInstalled,
}

impl ReplicationReceiverState {
    pub fn from_seed(seed: ReplicationSeed) -> Result<Self> {
        seed.validate()?;
        let digest = seed.canonical_digest();
        Ok(Self {
            installed_head: seed.base_commit_seq,
            term: seed.term,
            last_package_digest: digest,
            source_id: seed.source_id.clone(),
            seed,
        })
    }

    pub fn admit(&self, batch: &ReplicationBatch) -> Result<BatchAdmission> {
        self.seed.validate()?;
        batch.validate()?;
        if batch.lineage_id != self.seed.lineage_id
            || batch.source_id != self.source_id
            || batch.seed_digest != self.seed.canonical_digest()
        {
            return Err(conflict(
                "REPLICA_SOURCE_MISMATCH",
                "replication source or seed differs",
            ));
        }
        if batch.term != self.term {
            let code = if batch.term < self.term {
                "REPLICA_TERM_STALE"
            } else {
                "REPLICA_TERM_TRANSITION_REQUIRED"
            };
            return Err(conflict(code, "replication term is not the installed term"));
        }
        if batch.last_commit_seq == self.installed_head
            && batch.package_digest == self.last_package_digest
        {
            return Ok(BatchAdmission::AlreadyInstalled);
        }
        let expected_first = self
            .installed_head
            .checked_add(1)
            .ok_or_else(|| invalid("installed replication head is exhausted"))?;
        if batch.first_commit_seq != expected_first
            || batch.previous_package_digest != self.last_package_digest
        {
            return Err(conflict(
                "REPLICA_CONTINUITY",
                "replication batch has a gap, overlap or digest-chain mismatch",
            ));
        }
        Ok(BatchAdmission::Install)
    }

    pub fn advance_term(&mut self, transition: &ReplicationTermTransition) -> Result<()> {
        validate_digest(&transition.last_package_digest, "term transition package")?;
        validate_digest(&transition.seed_digest, "term transition seed")?;
        if transition.lineage_id != self.seed.lineage_id
            || transition.previous_source_id != self.source_id
            || transition.previous_term != self.term
            || transition.next_term <= transition.previous_term
            || transition.installed_head != self.installed_head
            || transition.last_package_digest != self.last_package_digest
            || transition.seed_digest != self.seed.canonical_digest()
        {
            return Err(conflict(
                "REPLICA_TERM_TRANSITION",
                "replication term transition does not fence the installed state",
            ));
        }
        self.source_id = transition.next_source_id.clone();
        self.term = transition.next_term;
        Ok(())
    }

    pub fn install(&mut self, batch: &ReplicationBatch) -> Result<BatchAdmission> {
        let admission = self.admit(batch)?;
        if admission == BatchAdmission::Install {
            self.installed_head = batch.last_commit_seq;
            self.last_package_digest = batch.package_digest.clone();
        }
        Ok(admission)
    }
}

pub trait PackageSource: Send + Sync + std::fmt::Debug {
    fn next_batch(&self, after_commit_seq: u64) -> Result<Option<ReplicationBatch>>;
    fn read_page(&self, package: &Digest, ordinal: u32, output: &mut [u8]) -> Result<usize>;
}

pub trait PackageSink: Send + Sync + std::fmt::Debug {
    fn begin(&self, batch: &ReplicationBatch) -> Result<Box<dyn PackageWriter>>;
}

pub trait PackageWriter: Send + std::fmt::Debug {
    fn verified_pages(&self) -> u32;
    fn write_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()>;
    fn finish(self: Box<Self>) -> Result<()>;
}

fn validate_digest(digest: &Digest, name: &str) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Err(invalid(format!("{name} digest is invalid")))
    } else {
        Ok(())
    }
}

fn update_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_string(hasher, &digest.algorithm);
    update_string(hasher, &digest.value);
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_REPLICATION", message)
}

fn conflict(code: &str, message: &str) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests;
