use cognivium_common::{Digest, Result};
use cognivium_integrity_tree::{AlgorithmKey, ProgressiveRangeProof};
use serde::{Deserialize, Serialize};

use crate::{
    GenerationFile, ReplicaGenerationManifest, corrupt, error, generation_manifest::validate_digest,
};

const CURSOR_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenerationScrubFileMode {
    Flat,
    Merkle {
        algorithm: AlgorithmKey,
        algorithm_config_digest: Digest,
        root_digest: Digest,
        sidecar_digest: Digest,
        leaf_bytes: u32,
        leaf_count: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct GenerationScrubCompletion {
    pub(super) cycle: u64,
    pub(super) completed_at_millis: u64,
    pub(super) payload_bytes: u64,
    pub(super) file_count: u64,
    pub(super) batch_count: u64,
    pub(super) coverage_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct GenerationScrubCursor {
    format_version: u16,
    pub(super) revision: u64,
    pub(super) cycle: u64,
    pub(super) generation_name: String,
    pub(super) generation_digest: Digest,
    receiver_state_digest: Digest,
    pub(super) file_ordinal: u64,
    pub(super) relative_path: String,
    file_digest: Digest,
    pub(super) file_bytes: u64,
    pub(super) file_mode: GenerationScrubFileMode,
    pub(super) next_leaf: u64,
    pub(super) verified_payload_bytes: u64,
    pub(super) completed_files: u64,
    pub(super) batch_count: u64,
    pub(super) coverage_accumulator: Digest,
    pub(super) started_at_millis: u64,
    pub(super) updated_at_millis: u64,
    pub(super) last_completion: Option<GenerationScrubCompletion>,
    cursor_digest: Digest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CursorAdvance {
    pub(super) file_completed: bool,
    pub(super) cycle_completed: bool,
}

impl GenerationScrubCursor {
    pub(super) fn initial(
        generation_name: String,
        manifest: &ReplicaGenerationManifest,
        now_millis: u64,
    ) -> Result<Self> {
        manifest.validate()?;
        if manifest.generation_name()? != generation_name {
            return Err(corrupt("scrub generation name differs from its manifest"));
        }
        let first = manifest
            .files
            .first()
            .ok_or_else(|| corrupt("scrub generation has no files"))?;
        let cycle = 1;
        let mut cursor = Self {
            format_version: CURSOR_FORMAT_VERSION,
            revision: 1,
            cycle,
            generation_name,
            generation_digest: manifest.generation_digest.clone(),
            receiver_state_digest: manifest.receiver_state_digest.clone(),
            file_ordinal: 0,
            relative_path: first.relative_path.clone(),
            file_digest: first.digest.clone(),
            file_bytes: first.bytes,
            file_mode: mode(first),
            next_leaf: 0,
            verified_payload_bytes: 0,
            completed_files: 0,
            batch_count: 0,
            coverage_accumulator: initial_coverage(&manifest.generation_digest, cycle),
            started_at_millis: now_millis,
            updated_at_millis: now_millis,
            last_completion: None,
            cursor_digest: Digest::blake3(b"pending-scrub-cursor"),
        };
        cursor.cursor_digest = cursor.canonical_digest();
        cursor.validate(manifest)?;
        Ok(cursor)
    }

    pub(super) fn validate(&self, manifest: &ReplicaGenerationManifest) -> Result<()> {
        manifest.validate()?;
        self.validate_envelope()?;
        if self.generation_name != manifest.generation_name()?
            || self.generation_digest != manifest.generation_digest
            || self.receiver_state_digest != manifest.receiver_state_digest
            || self.verified_payload_bytes > manifest.total_bytes
        {
            return Err(corrupt("generation scrub cursor identity is invalid"));
        }
        let ordinal = usize::try_from(self.file_ordinal)
            .map_err(|_| cursor_limit("scrub file ordinal exceeds usize"))?;
        let file = manifest
            .files
            .get(ordinal)
            .ok_or_else(|| corrupt("scrub file ordinal is outside the manifest"))?;
        if self.relative_path != file.relative_path
            || self.file_digest != file.digest
            || self.file_bytes != file.bytes
            || self.file_mode != mode(file)
        {
            return Err(corrupt("generation scrub cursor file binding differs"));
        }
        match &self.file_mode {
            GenerationScrubFileMode::Flat if self.next_leaf != 0 => {
                return Err(corrupt("flat scrub cursor has a leaf offset"));
            }
            GenerationScrubFileMode::Merkle { leaf_count, .. } if self.next_leaf >= *leaf_count => {
                return Err(corrupt("Merkle scrub cursor leaf is outside the file"));
            }
            _ => {}
        }
        if let Some(completion) = &self.last_completion
            && (completion.payload_bytes != manifest.total_bytes
                || completion.file_count != manifest.file_count)
        {
            return Err(corrupt("generation scrub completion totals differ"));
        }
        Ok(())
    }

    pub(super) fn validate_envelope(&self) -> Result<()> {
        validate_digest(&self.cursor_digest, "scrub cursor")?;
        validate_digest(&self.coverage_accumulator, "scrub coverage")?;
        if self.format_version != CURSOR_FORMAT_VERSION
            || self.revision == 0
            || self.cycle == 0
            || self.started_at_millis > self.updated_at_millis
            || self.completed_files != self.file_ordinal
            || self.cursor_digest != self.canonical_digest()
        {
            return Err(corrupt("generation scrub cursor identity is invalid"));
        }
        if let Some(completion) = &self.last_completion {
            validate_digest(&completion.coverage_digest, "scrub completion coverage")?;
            if completion.cycle >= self.cycle
                || completion.completed_at_millis > self.started_at_millis
                || completion.batch_count == 0
            {
                return Err(corrupt("generation scrub completion is invalid"));
            }
        }
        Ok(())
    }

    pub(super) fn advance_merkle(
        &mut self,
        manifest: &ReplicaGenerationManifest,
        proof: &ProgressiveRangeProof,
        now_millis: u64,
    ) -> Result<CursorAdvance> {
        self.validate(manifest)?;
        let GenerationScrubFileMode::Merkle {
            algorithm,
            algorithm_config_digest,
            root_digest,
            sidecar_digest,
            leaf_count,
            ..
        } = &self.file_mode
        else {
            return Err(corrupt("Merkle scrub proof was applied to a flat file"));
        };
        let algorithm = *algorithm;
        let algorithm_config_digest = algorithm_config_digest.clone();
        let root_digest = root_digest.clone();
        let sidecar_digest = sidecar_digest.clone();
        let leaf_count = *leaf_count;
        if proof.algorithm != algorithm
            || proof.algorithm_config_digest != algorithm_config_digest
            || proof.root_digest != root_digest
            || proof.sidecar_digest != sidecar_digest
            || proof.payload_bytes != self.file_bytes
            || proof.leaf_count != leaf_count
            || proof.leaves.first != self.next_leaf
            || proof.leaves.end <= proof.leaves.first
            || proof.leaves.end > leaf_count
        {
            return Err(corrupt("progressive scrub proof differs from its cursor"));
        }
        self.next_leaf = proof.leaves.end;
        self.record_batch(
            proof.verified_bytes,
            &proof.coverage_event_digest,
            now_millis,
        )?;
        let completed = self.next_leaf == leaf_count;
        if completed {
            self.advance_file_or_cycle(manifest, now_millis)
        } else {
            self.seal(manifest)?;
            Ok(CursorAdvance {
                file_completed: false,
                cycle_completed: false,
            })
        }
    }

    pub(super) fn advance_flat(
        &mut self,
        manifest: &ReplicaGenerationManifest,
        actual_digest: &Digest,
        now_millis: u64,
    ) -> Result<CursorAdvance> {
        self.validate(manifest)?;
        if !matches!(self.file_mode, GenerationScrubFileMode::Flat)
            || actual_digest != &self.file_digest
        {
            return Err(corrupt("flat scrub proof differs from its cursor"));
        }
        let event = flat_event_digest(
            self.file_ordinal,
            &self.relative_path,
            self.file_bytes,
            actual_digest,
        );
        self.record_batch(self.file_bytes, &event, now_millis)?;
        self.advance_file_or_cycle(manifest, now_millis)
    }

    fn record_batch(&mut self, verified_bytes: u64, event: &Digest, now_millis: u64) -> Result<()> {
        if now_millis < self.updated_at_millis {
            return Err(corrupt("scrub clock moved backwards"));
        }
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| cursor_limit("scrub revision overflows"))?;
        self.batch_count = self
            .batch_count
            .checked_add(1)
            .ok_or_else(|| cursor_limit("scrub batch count overflows"))?;
        self.verified_payload_bytes = self
            .verified_payload_bytes
            .checked_add(verified_bytes)
            .ok_or_else(|| cursor_limit("scrub verified bytes overflow"))?;
        self.coverage_accumulator =
            chain_coverage(&self.coverage_accumulator, self.file_ordinal, event);
        self.updated_at_millis = now_millis;
        Ok(())
    }

    fn advance_file_or_cycle(
        &mut self,
        manifest: &ReplicaGenerationManifest,
        now_millis: u64,
    ) -> Result<CursorAdvance> {
        let next = self
            .file_ordinal
            .checked_add(1)
            .ok_or_else(|| cursor_limit("scrub file ordinal overflows"))?;
        if next < manifest.file_count {
            self.bind_file(manifest, next)?;
            self.seal(manifest)?;
            return Ok(CursorAdvance {
                file_completed: true,
                cycle_completed: false,
            });
        }
        if self.verified_payload_bytes != manifest.total_bytes || next != manifest.file_count {
            return Err(corrupt(
                "scrub cycle totals differ from the generation manifest",
            ));
        }
        self.last_completion = Some(GenerationScrubCompletion {
            cycle: self.cycle,
            completed_at_millis: now_millis,
            payload_bytes: self.verified_payload_bytes,
            file_count: manifest.file_count,
            batch_count: self.batch_count,
            coverage_digest: self.coverage_accumulator.clone(),
        });
        self.cycle = self
            .cycle
            .checked_add(1)
            .ok_or_else(|| cursor_limit("scrub cycle overflows"))?;
        self.started_at_millis = now_millis;
        self.updated_at_millis = now_millis;
        self.verified_payload_bytes = 0;
        self.completed_files = 0;
        self.batch_count = 0;
        self.coverage_accumulator = initial_coverage(&manifest.generation_digest, self.cycle);
        self.bind_file(manifest, 0)?;
        self.seal(manifest)?;
        Ok(CursorAdvance {
            file_completed: true,
            cycle_completed: true,
        })
    }

    fn bind_file(&mut self, manifest: &ReplicaGenerationManifest, ordinal: u64) -> Result<()> {
        let index = usize::try_from(ordinal)
            .map_err(|_| cursor_limit("scrub file ordinal exceeds usize"))?;
        let file = manifest
            .files
            .get(index)
            .ok_or_else(|| corrupt("scrub next file is outside the manifest"))?;
        self.file_ordinal = ordinal;
        self.completed_files = ordinal;
        self.relative_path.clone_from(&file.relative_path);
        self.file_digest.clone_from(&file.digest);
        self.file_bytes = file.bytes;
        self.file_mode = mode(file);
        self.next_leaf = 0;
        Ok(())
    }

    fn seal(&mut self, manifest: &ReplicaGenerationManifest) -> Result<()> {
        self.cursor_digest = self.canonical_digest();
        self.validate(manifest)
    }

    pub(super) fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-scrub-cursor-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        hasher.update(&self.revision.to_be_bytes());
        hasher.update(&self.cycle.to_be_bytes());
        update_string(&mut hasher, &self.generation_name);
        update_digest(&mut hasher, &self.generation_digest);
        update_digest(&mut hasher, &self.receiver_state_digest);
        hasher.update(&self.file_ordinal.to_be_bytes());
        update_string(&mut hasher, &self.relative_path);
        update_digest(&mut hasher, &self.file_digest);
        hasher.update(&self.file_bytes.to_be_bytes());
        update_mode(&mut hasher, &self.file_mode);
        hasher.update(&self.next_leaf.to_be_bytes());
        hasher.update(&self.verified_payload_bytes.to_be_bytes());
        hasher.update(&self.completed_files.to_be_bytes());
        hasher.update(&self.batch_count.to_be_bytes());
        update_digest(&mut hasher, &self.coverage_accumulator);
        hasher.update(&self.started_at_millis.to_be_bytes());
        hasher.update(&self.updated_at_millis.to_be_bytes());
        match &self.last_completion {
            Some(completion) => {
                hasher.update(&[1]);
                hasher.update(&completion.cycle.to_be_bytes());
                hasher.update(&completion.completed_at_millis.to_be_bytes());
                hasher.update(&completion.payload_bytes.to_be_bytes());
                hasher.update(&completion.file_count.to_be_bytes());
                hasher.update(&completion.batch_count.to_be_bytes());
                update_digest(&mut hasher, &completion.coverage_digest);
            }
            None => {
                hasher.update(&[0]);
            }
        };
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

fn mode(file: &GenerationFile) -> GenerationScrubFileMode {
    match &file.merkle {
        Some(tree) => GenerationScrubFileMode::Merkle {
            algorithm: tree.descriptor.algorithm,
            algorithm_config_digest: tree.descriptor.algorithm_config_digest.clone(),
            root_digest: tree.descriptor.root_digest.clone(),
            sidecar_digest: tree.sidecar_digest.clone(),
            leaf_bytes: tree.descriptor.leaf_bytes,
            leaf_count: tree.descriptor.leaf_count,
        },
        None => GenerationScrubFileMode::Flat,
    }
}

fn initial_coverage(generation: &Digest, cycle: u64) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-scrub-cycle-v1\0");
    update_digest(&mut hasher, generation);
    hasher.update(&cycle.to_be_bytes());
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn chain_coverage(previous: &Digest, ordinal: u64, event: &Digest) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-scrub-coverage-v1\0");
    update_digest(&mut hasher, previous);
    hasher.update(&ordinal.to_be_bytes());
    update_digest(&mut hasher, event);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn flat_event_digest(ordinal: u64, path: &str, bytes: u64, digest: &Digest) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-flat-scrub-event-v1\0");
    hasher.update(&ordinal.to_be_bytes());
    update_string(&mut hasher, path);
    hasher.update(&bytes.to_be_bytes());
    update_digest(&mut hasher, digest);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_mode(hasher: &mut blake3::Hasher, mode: &GenerationScrubFileMode) {
    match mode {
        GenerationScrubFileMode::Flat => {
            hasher.update(&[0]);
        }
        GenerationScrubFileMode::Merkle {
            algorithm,
            algorithm_config_digest,
            root_digest,
            sidecar_digest,
            leaf_bytes,
            leaf_count,
        } => {
            hasher.update(&[1]);
            hasher.update(&algorithm.id.to_be_bytes());
            hasher.update(&algorithm.version.to_be_bytes());
            update_digest(hasher, algorithm_config_digest);
            update_digest(hasher, root_digest);
            update_digest(hasher, sidecar_digest);
            hasher.update(&leaf_bytes.to_be_bytes());
            hasher.update(&leaf_count.to_be_bytes());
        }
    };
}

fn update_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn update_digest(hasher: &mut blake3::Hasher, value: &Digest) {
    update_string(hasher, &value.algorithm);
    update_string(hasher, &value.value);
}

fn cursor_limit(message: &'static str) -> cognivium_common::StableError {
    error("REPLICA_SCRUB_LIMIT", message)
}
