use std::collections::BTreeSet;

use cognivium_common::{Digest, Result, stream_io::FileIntegrity};
use cognivium_replication_api::ReplicationReceiverState;
use serde::{Deserialize, Serialize};

use crate::{corrupt, error};

pub const GENERATION_FORMAT_VERSION: u16 = 1;
pub const MAX_GENERATION_FILES: usize = 65_536;
pub const MAX_GENERATION_PATH_BYTES: usize = 1_024;
pub const RECEIVER_CONTROL_PATH: &str = "RECEIVER.json";
pub const DATABASE_PREFIX: &str = "database/";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationFile {
    pub relative_path: String,
    pub bytes: u64,
    pub digest: Digest,
}

impl GenerationFile {
    pub fn new(relative_path: impl Into<String>, integrity: FileIntegrity) -> Result<Self> {
        let value = Self {
            relative_path: relative_path.into(),
            bytes: integrity.bytes,
            digest: integrity.digest,
        };
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<()> {
        validate_path(&self.relative_path)?;
        validate_digest(&self.digest, "generation file")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaGenerationManifest {
    pub format_version: u16,
    pub parent_generation_digest: Option<Digest>,
    pub receiver: ReplicationReceiverState,
    pub receiver_state_digest: Digest,
    pub files: Vec<GenerationFile>,
    pub file_count: u64,
    pub total_bytes: u64,
    pub generation_digest: Digest,
}

impl ReplicaGenerationManifest {
    pub fn new(
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        mut files: Vec<GenerationFile>,
    ) -> Result<Self> {
        receiver.validate()?;
        if let Some(parent) = &parent_generation_digest {
            validate_digest(parent, "parent generation")?;
        }
        files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        let file_count =
            u64::try_from(files.len()).map_err(|_| limit("generation file count exceeds u64"))?;
        let total_bytes = files.iter().try_fold(0_u64, |total, file| {
            total
                .checked_add(file.bytes)
                .ok_or_else(|| limit("generation total bytes overflow"))
        })?;
        let mut value = Self {
            format_version: GENERATION_FORMAT_VERSION,
            parent_generation_digest,
            receiver_state_digest: receiver.canonical_digest(),
            receiver,
            files,
            file_count,
            total_bytes,
            generation_digest: Digest::blake3(b"replica-generation-pending"),
        };
        value.validate_shape()?;
        value.generation_digest = value.canonical_digest();
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_shape()?;
        if self.generation_digest != self.canonical_digest() {
            return Err(corrupt("replica generation canonical digest differs"));
        }
        Ok(())
    }

    pub fn generation_name(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "g-{:020}-{}",
            self.receiver.installed_head,
            &self.generation_digest.value[..16]
        ))
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replica-generation-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        match &self.parent_generation_digest {
            Some(parent) => {
                hasher.update(&[1]);
                update_digest(&mut hasher, parent);
            }
            None => {
                hasher.update(&[0]);
            }
        }
        update_digest(&mut hasher, &self.receiver_state_digest);
        hasher.update(&self.file_count.to_be_bytes());
        hasher.update(&self.total_bytes.to_be_bytes());
        for file in &self.files {
            update_string(&mut hasher, &file.relative_path);
            hasher.update(&file.bytes.to_be_bytes());
            update_digest(&mut hasher, &file.digest);
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    fn validate_shape(&self) -> Result<()> {
        self.receiver.validate()?;
        validate_digest(&self.receiver_state_digest, "receiver state")?;
        validate_digest(&self.generation_digest, "generation")?;
        if let Some(parent) = &self.parent_generation_digest {
            validate_digest(parent, "parent generation")?;
        }
        if self.format_version != GENERATION_FORMAT_VERSION
            || self.receiver_state_digest != self.receiver.canonical_digest()
            || self.files.is_empty()
            || self.files.len() > MAX_GENERATION_FILES
            || self.file_count != self.files.len() as u64
        {
            return Err(corrupt("replica generation shape is invalid"));
        }
        let mut total_bytes = 0_u64;
        let mut previous: Option<&str> = None;
        let mut receiver_count = 0_u8;
        let mut database_count = 0_u64;
        let mut paths = BTreeSet::new();
        for file in &self.files {
            file.validate()?;
            if previous.is_some_and(|value| value >= file.relative_path.as_str()) {
                return Err(corrupt(
                    "replica generation file inventory is not strictly sorted",
                ));
            }
            for ancestor in ancestors(&file.relative_path) {
                if paths.contains(ancestor) {
                    return Err(corrupt(
                        "replica generation inventory has a file prefix conflict",
                    ));
                }
            }
            receiver_count = receiver_count
                .checked_add(u8::from(file.relative_path == RECEIVER_CONTROL_PATH))
                .ok_or_else(|| corrupt("replica receiver file count overflows"))?;
            database_count = database_count
                .checked_add(u64::from(file.relative_path.starts_with(DATABASE_PREFIX)))
                .ok_or_else(|| corrupt("replica database file count overflows"))?;
            total_bytes = total_bytes
                .checked_add(file.bytes)
                .ok_or_else(|| limit("generation total bytes overflow"))?;
            previous = Some(&file.relative_path);
            paths.insert(file.relative_path.as_str());
        }
        if receiver_count != 1 || database_count == 0 || total_bytes != self.total_bytes {
            return Err(corrupt(
                "replica generation receiver or byte totals disagree",
            ));
        }
        Ok(())
    }
}

fn validate_path(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > MAX_GENERATION_PATH_BYTES
        || value.starts_with('/')
        || value.ends_with('/')
        || value.contains('\\')
        || value.bytes().any(|byte| byte.is_ascii_control())
        || !(value == RECEIVER_CONTROL_PATH || value.starts_with(DATABASE_PREFIX))
        || value
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err(corrupt("replica generation relative path is invalid"));
    }
    Ok(())
}

fn ancestors(value: &str) -> impl Iterator<Item = &str> {
    value.match_indices('/').map(|(index, _)| &value[..index])
}

fn validate_digest(digest: &Digest, name: &str) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Err(corrupt(format!("replica {name} digest is invalid")))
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

fn limit(message: impl Into<String>) -> cognivium_common::StableError {
    error("REPLICA_GENERATION_LIMIT", message)
}
