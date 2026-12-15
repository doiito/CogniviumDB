use std::path::Path;

use cognivium_common::{Digest, Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{
    GenerationRepairPlan, ReplicaGenerationManifest, error, generation_manifest::validate_digest,
};

use super::{
    GenerationRepairWorkspaceProgress,
    file_identity::{FileIdentity, named_identity, require_named_identity},
    integrity::absolute_sidecar_path,
};

const REPAIR_ATTEMPT_COVERAGE_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct VerifiedRepairFileIdentities {
    pub(super) payload: FileIdentity,
    pub(super) sidecar: Option<FileIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairAttemptCoverage {
    format_version: u16,
    execution_digest: Digest,
    source_generation_digest: Digest,
    source_receiver_state_digest: Digest,
    completed_files: u64,
    completed_ranges: u64,
    member_count: u64,
    ledger_coverage_digest: Digest,
    member_identity_digest: Digest,
}

impl RepairAttemptCoverage {
    pub(super) fn execution_digest(&self) -> &Digest {
        &self.execution_digest
    }

    pub(super) fn initial(
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution_digest: &Digest,
    ) -> Result<Self> {
        logical.validate()?;
        source.validate()?;
        validate_digest(execution_digest, "repair coverage execution").map_err(map_invalid)?;
        if logical.source.generation_digest != source.generation_digest
            || logical.source.receiver_state_digest != source.receiver_state_digest
        {
            return Err(conflict(
                "repair attempt coverage inputs belong to different sources",
            ));
        }
        let ledger_coverage_digest = super::repair_ledger::initial_coverage_digest(
            &logical.basis.generation_digest,
            &source.generation_digest,
            execution_digest,
        );
        Ok(Self {
            format_version: REPAIR_ATTEMPT_COVERAGE_VERSION,
            execution_digest: execution_digest.clone(),
            source_generation_digest: source.generation_digest.clone(),
            source_receiver_state_digest: source.receiver_state_digest.clone(),
            completed_files: 0,
            completed_ranges: 0,
            member_count: 0,
            ledger_coverage_digest,
            member_identity_digest: initial_member_identity_digest(
                execution_digest,
                &source.generation_digest,
                &source.receiver_state_digest,
            ),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn advance_file(
        &mut self,
        root: &Path,
        source: &ReplicaGenerationManifest,
        file_ordinal: u64,
        completed_ranges: u64,
        ledger_coverage_digest: &Digest,
        verified: VerifiedRepairFileIdentities,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<()> {
        self.validate_identity(source)?;
        validate_digest(ledger_coverage_digest, "repair ledger coverage").map_err(map_invalid)?;
        if file_ordinal != self.completed_files || completed_ranges < self.completed_ranges {
            return Err(conflict(
                "repair attempt coverage is not the next canonical file prefix",
            ));
        }
        let ordinal = usize::try_from(file_ordinal)
            .map_err(|_| limit("repair coverage file ordinal exceeds usize"))?;
        let file = source
            .files
            .get(ordinal)
            .ok_or_else(|| conflict("repair attempt coverage exceeds the source manifest"))?;
        let payload_path = root.join(&file.relative_path);
        require_named_identity(&payload_path, verified.payload, governor, context)?;
        self.append_member(file_ordinal, 1, &file.relative_path, &verified.payload)?;
        if let Some(tree) = &file.merkle {
            let sidecar_path = absolute_sidecar_path(root, ordinal)?;
            let sidecar_relative = super::integrity::relative_sidecar_path(ordinal)?;
            let sidecar = verified.sidecar.ok_or_else(|| {
                invalid("repair attempt coverage is missing a verified sidecar identity")
            })?;
            require_named_identity(&sidecar_path, sidecar, governor, context)?;
            if super::io::regular_file_length(&sidecar_path, governor, context)?
                != tree.sidecar_bytes
            {
                return Err(invalid(
                    "repair attempt coverage sidecar length differs from the manifest",
                ));
            }
            self.append_member(file_ordinal, 2, &sidecar_relative, &sidecar)?;
        } else if verified.sidecar.is_some() {
            return Err(invalid(
                "repair flat member has an unexpected verified sidecar identity",
            ));
        }
        self.completed_files = self
            .completed_files
            .checked_add(1)
            .ok_or_else(|| limit("repair coverage completed file count overflows"))?;
        self.completed_ranges = completed_ranges;
        self.ledger_coverage_digest = ledger_coverage_digest.clone();
        Ok(())
    }

    pub(super) fn validate_complete(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution_digest: &Digest,
        progress: &GenerationRepairWorkspaceProgress,
    ) -> Result<()> {
        self.validate_identity(source)?;
        logical.validate()?;
        if &self.execution_digest != execution_digest
            || self.completed_files != logical.file_count
            || self.completed_ranges != logical.range_count
            || self.completed_files != progress.completed_files
            || self.completed_ranges != progress.completed_ranges
            || self.ledger_coverage_digest != progress.coverage_digest
            || self.member_count != source.file_count + source.integrity_file_count
        {
            return Err(conflict(
                "repair attempt coverage does not completely cover its ledger",
            ));
        }
        Ok(())
    }

    pub(super) fn verify_current_identities(
        &self,
        root: &Path,
        source: &ReplicaGenerationManifest,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<()> {
        self.validate_identity(source)?;
        let (member_count, digest) = complete_member_identity_digest(
            root,
            source,
            &self.execution_digest,
            governor,
            context,
        )?;
        if member_count != self.member_count || digest != self.member_identity_digest {
            return Err(conflict(
                "repair candidate file identity changed after content proof",
            ));
        }
        Ok(())
    }

    fn append_member(
        &mut self,
        file_ordinal: u64,
        member_kind: u8,
        relative_path: &str,
        identity: &FileIdentity,
    ) -> Result<()> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-attempt-member-v1\0");
        update_digest(&mut hasher, &self.member_identity_digest);
        update_digest(&mut hasher, &self.execution_digest);
        hasher.update(&file_ordinal.to_be_bytes());
        hasher.update(&[member_kind]);
        update_bytes(&mut hasher, relative_path.as_bytes());
        identity.update_attempt_digest(&mut hasher);
        self.member_identity_digest = Digest::from_blake3_bytes(*hasher.finalize().as_bytes());
        self.member_count = self
            .member_count
            .checked_add(1)
            .ok_or_else(|| limit("repair coverage member count overflows"))?;
        Ok(())
    }

    fn validate_identity(&self, source: &ReplicaGenerationManifest) -> Result<()> {
        for (digest, label) in [
            (&self.execution_digest, "repair coverage execution"),
            (&self.source_generation_digest, "repair coverage generation"),
            (
                &self.source_receiver_state_digest,
                "repair coverage receiver",
            ),
            (&self.ledger_coverage_digest, "repair coverage ledger"),
            (
                &self.member_identity_digest,
                "repair coverage member identity",
            ),
        ] {
            validate_digest(digest, label).map_err(map_invalid)?;
        }
        if self.format_version != REPAIR_ATTEMPT_COVERAGE_VERSION
            || self.source_generation_digest != source.generation_digest
            || self.source_receiver_state_digest != source.receiver_state_digest
        {
            return Err(invalid("repair attempt coverage identity is invalid"));
        }
        Ok(())
    }
}

fn complete_member_identity_digest(
    root: &Path,
    source: &ReplicaGenerationManifest,
    execution_digest: &Digest,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<(u64, Digest)> {
    let mut digest = initial_member_identity_digest(
        execution_digest,
        &source.generation_digest,
        &source.receiver_state_digest,
    );
    let mut count = 0_u64;
    for (ordinal, file) in source.files.iter().enumerate() {
        let ordinal_u64 =
            u64::try_from(ordinal).map_err(|_| limit("repair identity ordinal exceeds u64"))?;
        let payload = named_identity(&root.join(&file.relative_path), governor, context)?;
        digest = member_identity_digest(
            &digest,
            execution_digest,
            ordinal_u64,
            1,
            &file.relative_path,
            &payload,
        );
        count = count
            .checked_add(1)
            .ok_or_else(|| limit("repair identity member count overflows"))?;
        if file.merkle.is_some() {
            let relative = super::integrity::relative_sidecar_path(ordinal)?;
            let sidecar =
                named_identity(&absolute_sidecar_path(root, ordinal)?, governor, context)?;
            digest = member_identity_digest(
                &digest,
                execution_digest,
                ordinal_u64,
                2,
                &relative,
                &sidecar,
            );
            count = count
                .checked_add(1)
                .ok_or_else(|| limit("repair identity member count overflows"))?;
        }
    }
    Ok((count, digest))
}

fn initial_member_identity_digest(
    execution: &Digest,
    source: &Digest,
    receiver: &Digest,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-attempt-coverage-v1\0");
    for digest in [execution, source, receiver] {
        update_digest(&mut hasher, digest);
    }
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn member_identity_digest(
    previous: &Digest,
    execution: &Digest,
    file_ordinal: u64,
    member_kind: u8,
    relative_path: &str,
    identity: &FileIdentity,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-attempt-member-v1\0");
    update_digest(&mut hasher, previous);
    update_digest(&mut hasher, execution);
    hasher.update(&file_ordinal.to_be_bytes());
    hasher.update(&[member_kind]);
    update_bytes(&mut hasher, relative_path.as_bytes());
    identity.update_attempt_digest(&mut hasher);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!("repair coverage digest is invalid: {value}"))
}

fn invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_COVERAGE_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_COVERAGE_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_COVERAGE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        io::Write,
        time::{Duration, SystemTime},
    };

    use super::*;

    #[test]
    fn member_identity_detects_same_length_replacement_in_constant_space() {
        let root_parent = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
        fs::create_dir_all(&root_parent).unwrap();
        let temporary = tempfile::tempdir_in(root_parent).unwrap();
        fs::create_dir(temporary.path().join("database")).unwrap();
        let path = temporary.path().join("database/data.bin");
        fs::write(&path, b"payload").unwrap();
        assert!(std::mem::size_of::<RepairAttemptCoverage>() < 512);
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let identity = named_identity(&path, &governor, IoContext::maintenance()).unwrap();
        let before = member_identity_digest(
            &Digest::blake3(b"before"),
            &Digest::blake3(b"execution"),
            1,
            1,
            "database/data.bin",
            &identity,
        );
        let replacement = temporary.path().join("database/replacement.bin");
        fs::write(&replacement, b"Payload").unwrap();
        #[cfg(not(unix))]
        fs::remove_file(&path).unwrap();
        fs::rename(replacement, &path).unwrap();
        let changed = named_identity(&path, &governor, IoContext::maintenance()).unwrap();
        assert!(
            require_named_identity(&path, identity, &governor, IoContext::maintenance(),).is_err()
        );
        let after = member_identity_digest(
            &Digest::blake3(b"before"),
            &Digest::blake3(b"execution"),
            1,
            1,
            "database/data.bin",
            &changed,
        );
        assert_ne!(before, after);
    }

    #[test]
    fn member_identity_detects_metadata_visible_same_length_write() {
        let root_parent = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
        fs::create_dir_all(&root_parent).unwrap();
        let temporary = tempfile::tempdir_in(root_parent).unwrap();
        let path = temporary.path().join("data.bin");
        fs::write(&path, b"payload").unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let identity = named_identity(&path, &governor, IoContext::maintenance()).unwrap();
        let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all(b"P").unwrap();
        file.sync_all().unwrap();
        file.set_modified(SystemTime::now() + Duration::from_secs(1))
            .unwrap();
        assert!(
            require_named_identity(&path, identity, &governor, IoContext::maintenance(),).is_err()
        );
    }

    #[test]
    fn action_range_counts_are_derived_without_member_allocation() {
        let fixture = crate::generation_repair_tests::fixture();
        let logical = crate::plan_generation_repair(
            &fixture.basis,
            &fixture.source,
            fixture.differences,
            fixture.limits,
        )
        .unwrap();
        let ranges = logical.files.iter().fold(0_u64, |total, file| {
            total
                + match &file.action {
                    crate::GenerationRepairFileAction::PatchMerkleRanges {
                        difference_report,
                        ..
                    } => difference_report.ranges.len() as u64,
                    crate::GenerationRepairFileAction::ReuseWhole
                    | crate::GenerationRepairFileAction::ReplaceWhole => 0,
                }
        });
        assert_eq!(ranges, logical.range_count);
    }
}
