use std::path::{Path, PathBuf};

use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};

use crate::{
    bounded_json,
    faults::{RepairPublicationFaultPoint, RepairPublicationHooks},
    generation_manifest::validate_digest,
    io,
};

use super::{
    LocalGenerationStore, LocalReplicationConfig, read_directory,
    repair_publish_journal::{
        REPAIR_PUBLICATION_BOOTSTRAP_FILE, REPAIR_PUBLICATION_SLOT_FILES,
        RepairPublicationJournalInspection, RepairPublicationPhase, journal_path,
    },
    validate_generation_name,
};

pub(super) const REPAIR_AUDIT_FILE: &str = "REPLICA-REPAIR-AUDIT.json";
pub(super) const REPAIR_AUDIT_NEXT_FILE: &str = "REPLICA-REPAIR-AUDIT.next";
pub(super) const RETIRED_JOURNAL_PREFIX: &str = "repair-publish-gc-";
pub(super) const MAX_TERMINAL_RECLAIMS_PER_OPEN: usize = 256;

const AUDIT_FORMAT_VERSION: u16 = 1;
const TERMINAL_JOURNAL_SEQUENCE: u64 = 5;
const TERMINAL_JOURNAL_MEMBER_LIMIT: usize = 3;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct RepairPublicationAuditRecord {
    format_version: u16,
    sequence: u64,
    previous_audit_digest: Option<Digest>,
    execution_digest: Digest,
    basis_generation_digest: Digest,
    source_generation_digest: Digest,
    source_receiver_state_digest: Digest,
    previous_generation_name: String,
    target_generation_name: String,
    publication_bootstrap_digest: Digest,
    terminal_slot_digest: Digest,
    publication_journal_sequence: u64,
    semantic_profile_digest: Digest,
    semantic_receipt_digest: Digest,
    manifest_document_digest: Digest,
    deadline_millis: u64,
    audit_digest: Digest,
}

impl RepairPublicationAuditRecord {
    fn new(
        previous: Option<&Self>,
        inspection: &RepairPublicationJournalInspection,
        previous_generation_name: &str,
    ) -> Result<Self> {
        require_terminal(inspection)?;
        validate_generation_name(previous_generation_name).map_err(map_invalid)?;
        let sequence = match previous {
            Some(value) => value
                .sequence
                .checked_add(1)
                .ok_or_else(|| limit("repair publication audit sequence overflows"))?,
            None => 1,
        };
        let mut value = Self {
            format_version: AUDIT_FORMAT_VERSION,
            sequence,
            previous_audit_digest: previous.map(|value| value.audit_digest.clone()),
            execution_digest: inspection.execution_digest.clone(),
            basis_generation_digest: inspection.basis_generation_digest().clone(),
            source_generation_digest: inspection.source_generation_digest().clone(),
            source_receiver_state_digest: inspection.source_receiver_state_digest().clone(),
            previous_generation_name: previous_generation_name.to_owned(),
            target_generation_name: inspection.target_generation_name().to_owned(),
            publication_bootstrap_digest: inspection.bootstrap_digest()?,
            terminal_slot_digest: inspection.slot_digest().clone(),
            publication_journal_sequence: inspection.sequence(),
            semantic_profile_digest: inspection.semantic_profile_digest().clone(),
            semantic_receipt_digest: inspection.semantic_receipt_digest().clone(),
            manifest_document_digest: inspection.manifest_document_digest().clone(),
            deadline_millis: inspection.deadline_millis(),
            audit_digest: Digest::blake3(b"pending-repair-publication-audit"),
        };
        value.audit_digest = value.canonical_digest();
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<()> {
        for (digest, label) in [
            (&self.execution_digest, "audit execution"),
            (&self.basis_generation_digest, "audit basis generation"),
            (&self.source_generation_digest, "audit source generation"),
            (
                &self.source_receiver_state_digest,
                "audit source receiver state",
            ),
            (
                &self.publication_bootstrap_digest,
                "audit publication bootstrap",
            ),
            (&self.terminal_slot_digest, "audit terminal slot"),
            (&self.semantic_profile_digest, "audit semantic profile"),
            (&self.semantic_receipt_digest, "audit semantic receipt"),
            (&self.manifest_document_digest, "audit manifest document"),
            (&self.audit_digest, "audit record"),
        ] {
            require_blake3(digest, label)?;
        }
        if let Some(digest) = &self.previous_audit_digest {
            require_blake3(digest, "audit predecessor")?;
        }
        validate_generation_name(&self.previous_generation_name).map_err(map_invalid)?;
        validate_generation_name(&self.target_generation_name).map_err(map_invalid)?;
        if self.format_version != AUDIT_FORMAT_VERSION
            || self.sequence == 0
            || (self.sequence == 1) != self.previous_audit_digest.is_none()
            || self.publication_journal_sequence != TERMINAL_JOURNAL_SEQUENCE
            || self.deadline_millis == 0
            || self.audit_digest != self.canonical_digest()
        {
            return Err(invalid("repair publication audit identity is invalid"));
        }
        Ok(())
    }

    fn matches_terminal(
        &self,
        inspection: &RepairPublicationJournalInspection,
        previous_generation_name: &str,
    ) -> Result<bool> {
        require_terminal(inspection)?;
        Ok(self.execution_digest == inspection.execution_digest
            && self.basis_generation_digest == *inspection.basis_generation_digest()
            && self.source_generation_digest == *inspection.source_generation_digest()
            && self.source_receiver_state_digest == *inspection.source_receiver_state_digest()
            && self.previous_generation_name == previous_generation_name
            && self.target_generation_name == inspection.target_generation_name()
            && self.publication_bootstrap_digest == inspection.bootstrap_digest()?
            && self.terminal_slot_digest == *inspection.slot_digest()
            && self.publication_journal_sequence == inspection.sequence()
            && self.semantic_profile_digest == *inspection.semantic_profile_digest()
            && self.semantic_receipt_digest == *inspection.semantic_receipt_digest()
            && self.manifest_document_digest == *inspection.manifest_document_digest()
            && self.deadline_millis == inspection.deadline_millis())
    }

    fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-publication-audit-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        hasher.update(&self.sequence.to_be_bytes());
        match &self.previous_audit_digest {
            Some(digest) => {
                hasher.update(&[1]);
                update_digest(&mut hasher, digest);
            }
            None => {
                hasher.update(&[0]);
            }
        }
        for digest in [
            &self.execution_digest,
            &self.basis_generation_digest,
            &self.source_generation_digest,
            &self.source_receiver_state_digest,
        ] {
            update_digest(&mut hasher, digest);
        }
        update_bytes(&mut hasher, self.previous_generation_name.as_bytes());
        update_bytes(&mut hasher, self.target_generation_name.as_bytes());
        for digest in [
            &self.publication_bootstrap_digest,
            &self.terminal_slot_digest,
        ] {
            update_digest(&mut hasher, digest);
        }
        hasher.update(&self.publication_journal_sequence.to_be_bytes());
        for digest in [
            &self.semantic_profile_digest,
            &self.semantic_receipt_digest,
            &self.manifest_document_digest,
        ] {
            update_digest(&mut hasher, digest);
        }
        hasher.update(&self.deadline_millis.to_be_bytes());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    pub(super) const fn sequence(&self) -> u64 {
        self.sequence
    }

    pub(super) fn audit_digest(&self) -> &Digest {
        &self.audit_digest
    }

    pub(super) fn execution_digest(&self) -> &Digest {
        &self.execution_digest
    }

    pub(super) fn basis_generation_digest(&self) -> &Digest {
        &self.basis_generation_digest
    }

    pub(super) fn source_generation_digest(&self) -> &Digest {
        &self.source_generation_digest
    }

    pub(super) fn source_receiver_state_digest(&self) -> &Digest {
        &self.source_receiver_state_digest
    }

    pub(super) fn previous_generation_name(&self) -> &str {
        &self.previous_generation_name
    }

    pub(super) fn target_generation_name(&self) -> &str {
        &self.target_generation_name
    }

    pub(super) fn publication_bootstrap_digest(&self) -> &Digest {
        &self.publication_bootstrap_digest
    }

    pub(super) const fn publication_journal_sequence(&self) -> u64 {
        self.publication_journal_sequence
    }

    pub(super) fn semantic_profile_digest(&self) -> &Digest {
        &self.semantic_profile_digest
    }

    pub(super) fn manifest_document_digest(&self) -> &Digest {
        &self.manifest_document_digest
    }

    pub(super) const fn deadline_millis(&self) -> u64 {
        self.deadline_millis
    }
}

pub(super) fn confirm_and_reclaim(
    store: &LocalGenerationStore,
    inspection: &RepairPublicationJournalInspection,
    previous_generation_name: &str,
    hooks: &RepairPublicationHooks,
) -> Result<RepairPublicationAuditRecord> {
    require_terminal(inspection)?;
    let current = read(store)?;
    let audit = match current {
        Some(value) if value.execution_digest() == &inspection.execution_digest => {
            if !value.matches_terminal(inspection, previous_generation_name)? {
                return Err(conflict(
                    "existing repair publication audit differs from its terminal journal",
                ));
            }
            value
        }
        previous => {
            let next = RepairPublicationAuditRecord::new(
                previous.as_ref(),
                inspection,
                previous_generation_name,
            )?;
            publish(store, &next, hooks)?;
            next
        }
    };
    retire_journal(store, &inspection.execution_digest, hooks)?;
    Ok(audit)
}

pub(super) fn read(store: &LocalGenerationStore) -> Result<Option<RepairPublicationAuditRecord>> {
    read_at(&store.root, &store.governor, store.context, store.config)
}

fn read_at(
    root: &Path,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    config: LocalReplicationConfig,
) -> Result<Option<RepairPublicationAuditRecord>> {
    let path = root.join(REPAIR_AUDIT_FILE);
    if !io::path_exists(&path, governor, context)? {
        return Ok(None);
    }
    let bytes = io::read_bounded(
        &path,
        config.max_control_bytes,
        "repair publication audit",
        governor,
        context,
    )?;
    let value: RepairPublicationAuditRecord = serde_json::from_slice(&bytes)
        .map_err(|error| invalid(format!("repair publication audit is invalid: {error}")))?;
    value.validate()?;
    let canonical = bounded_json::serialize(&value, config.max_control_bytes)
        .map_err(|error| limit(format!("repair publication audit encoding failed: {error}")))?;
    if canonical != bytes {
        return Err(invalid(
            "repair publication audit encoding is not canonical",
        ));
    }
    Ok(Some(value))
}

fn publish(
    store: &LocalGenerationStore,
    value: &RepairPublicationAuditRecord,
    hooks: &RepairPublicationHooks,
) -> Result<()> {
    value.validate()?;
    discard_pending(store)?;
    let bytes = bounded_json::serialize(value, store.config.max_control_bytes)
        .map_err(|error| limit(format!("repair publication audit encoding failed: {error}")))?;
    let next = store.root.join(REPAIR_AUDIT_NEXT_FILE);
    let mut file = io::create_new_file(&next, &store.governor, store.context)?;
    hooks.hit(RepairPublicationFaultPoint::AuditNextCreated)?;
    io::write_bytes(&mut file, &bytes, &store.governor, store.context)?;
    hooks.hit(RepairPublicationFaultPoint::AuditNextWritten)?;
    io::sync_file(&file, &store.governor, store.context)?;
    hooks.hit(RepairPublicationFaultPoint::AuditNextSynced)?;
    drop(file);
    hooks.hit(RepairPublicationFaultPoint::BeforeAuditReplace)?;
    io::rename_replace(
        &next,
        &store.root.join(REPAIR_AUDIT_FILE),
        &store.governor,
        store.context,
    )?;
    hooks.hit(RepairPublicationFaultPoint::AuditReplaced)?;
    io::sync_directory(&store.root, &store.governor, store.context)?;
    hooks.hit(RepairPublicationFaultPoint::AuditRootSynced)?;
    let actual = read(store)?.ok_or_else(|| {
        conflict("repair publication audit disappeared after durable publication")
    })?;
    hooks.hit(RepairPublicationFaultPoint::AuditReadBack)?;
    if actual != *value {
        return Err(conflict(
            "repair publication audit readback differs from its candidate",
        ));
    }
    Ok(())
}

pub(super) fn discard_pending(store: &LocalGenerationStore) -> Result<()> {
    let next = store.root.join(REPAIR_AUDIT_NEXT_FILE);
    if !io::path_exists(&next, &store.governor, store.context)? {
        return Ok(());
    }
    let entries = read_directory(&store.root, &store.governor, store.context)?;
    let (_, _, kind) = entries
        .iter()
        .find(|(name, _, _)| name == REPAIR_AUDIT_NEXT_FILE)
        .ok_or_else(|| conflict("repair publication audit next disappeared"))?;
    if !kind.is_file() || kind.is_symlink() {
        return Err(invalid(
            "repair publication audit next is not a regular file",
        ));
    }
    io::remove_file(&next, &store.governor, store.context)?;
    io::sync_directory(&store.root, &store.governor, store.context)
}

fn retire_journal(
    store: &LocalGenerationStore,
    execution_digest: &Digest,
    hooks: &RepairPublicationHooks,
) -> Result<()> {
    let source = journal_path(&store.staging, execution_digest)?;
    let name = retired_name(execution_digest, uuid::Uuid::now_v7())?;
    let target = store.staging.join(name);
    if !io::rename_no_replace(&source, &target, &store.governor, store.context)? {
        return Err(conflict(
            "repair publication retired journal name already exists",
        ));
    }
    hooks.hit(RepairPublicationFaultPoint::JournalRetired)?;
    io::sync_directory(&store.staging, &store.governor, store.context)?;
    hooks.hit(RepairPublicationFaultPoint::RetirementStagingSynced)?;
    remove_retired_namespace(store, &target, hooks)
}

pub(super) fn validate_retired_namespace(
    name: &str,
    path: &Path,
    store: &LocalGenerationStore,
) -> Result<Digest> {
    inspect_retired_namespace(name, path, store).map(|(execution, _)| execution)
}

fn inspect_retired_namespace(
    name: &str,
    path: &Path,
    store: &LocalGenerationStore,
) -> Result<(Digest, Vec<PathBuf>)> {
    let execution = execution_digest_from_retired_name(name)
        .ok_or_else(|| invalid("repair retired journal name is invalid"))?;
    io::require_real_directory(path, &store.governor, store.context)?;
    let entries = read_directory(path, &store.governor, store.context)?;
    if entries.len() > TERMINAL_JOURNAL_MEMBER_LIMIT {
        return Err(limit("repair retired journal inventory exceeds its bound"));
    }
    let mut members = Vec::new();
    members
        .try_reserve_exact(entries.len())
        .map_err(|_| limit("repair retired journal member inventory allocation failed"))?;
    for (member, path, kind) in entries {
        if (!REPAIR_PUBLICATION_SLOT_FILES.contains(&member.as_str())
            && member != REPAIR_PUBLICATION_BOOTSTRAP_FILE)
            || !kind.is_file()
            || kind.is_symlink()
        {
            return Err(invalid(
                "repair retired journal contains an unknown or special member",
            ));
        }
        members.push(path);
    }
    Ok((execution, members))
}

pub(super) fn remove_retired_namespace(
    store: &LocalGenerationStore,
    path: &Path,
    hooks: &RepairPublicationHooks,
) -> Result<()> {
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| invalid("repair retired journal path is invalid"))?;
    let (_, members) = inspect_retired_namespace(name, path, store)?;
    for member in members {
        io::remove_file(&member, &store.governor, store.context)?;
        hooks.hit(RepairPublicationFaultPoint::RetiredMemberRemoved)?;
    }
    io::remove_directory(path, &store.governor, store.context)?;
    hooks.hit(RepairPublicationFaultPoint::RetirementDirectoryRemoved)?;
    io::sync_directory(&store.staging, &store.governor, store.context)?;
    hooks.hit(RepairPublicationFaultPoint::RetirementDirectorySynced)
}

pub(super) fn is_retired_journal_name(name: &str) -> bool {
    execution_digest_from_retired_name(name).is_some()
}

pub(super) fn validate_terminal_reclaim_count(
    terminal_journals: usize,
    retired_journals: usize,
) -> Result<usize> {
    let count = terminal_journals
        .checked_add(retired_journals)
        .ok_or_else(|| limit("repair publication terminal reclaim count overflows"))?;
    if count > MAX_TERMINAL_RECLAIMS_PER_OPEN {
        return Err(limit(
            "repair publication terminal reclaims exceed the per-open bound",
        ));
    }
    Ok(count)
}

fn retired_name(execution_digest: &Digest, id: uuid::Uuid) -> Result<String> {
    require_blake3(execution_digest, "retired journal execution")?;
    Ok(format!(
        "{RETIRED_JOURNAL_PREFIX}{}-{id}",
        execution_digest.value
    ))
}

fn execution_digest_from_retired_name(name: &str) -> Option<Digest> {
    let rest = name.strip_prefix(RETIRED_JOURNAL_PREFIX)?;
    if rest.len() != 64 + 1 + 36 || rest.as_bytes().get(64) != Some(&b'-') {
        return None;
    }
    let digest = &rest[..64];
    if !valid_lower_blake3_hex(digest) {
        return None;
    }
    let uuid = uuid::Uuid::parse_str(&rest[65..]).ok()?;
    if uuid.to_string() != rest[65..] || uuid.get_version_num() != 7 {
        return None;
    }
    Some(Digest {
        algorithm: "blake3".to_owned(),
        value: digest.to_owned(),
    })
}

fn require_terminal(inspection: &RepairPublicationJournalInspection) -> Result<()> {
    if inspection.phase != RepairPublicationPhase::CurrentVisible
        || inspection.observed_phase != RepairPublicationPhase::CurrentVisible
        || inspection.sequence() != TERMINAL_JOURNAL_SEQUENCE
    {
        return Err(conflict(
            "repair publication journal is not a confirmed terminal state",
        ));
    }
    Ok(())
}

fn require_blake3(digest: &Digest, label: &str) -> Result<()> {
    validate_digest(digest, label).map_err(map_invalid)?;
    if digest.algorithm != "blake3" {
        return Err(invalid(format!("{label} must use blake3")));
    }
    Ok(())
}

fn valid_lower_blake3_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!(
        "repair publication audit input is invalid: {value}"
    ))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_PUBLICATION_AUDIT_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_PUBLICATION_AUDIT_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_PUBLICATION_AUDIT_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(label: &[u8]) -> Digest {
        Digest::blake3(label)
    }

    fn record() -> RepairPublicationAuditRecord {
        let mut value = RepairPublicationAuditRecord {
            format_version: AUDIT_FORMAT_VERSION,
            sequence: 1,
            previous_audit_digest: None,
            execution_digest: digest(b"execution"),
            basis_generation_digest: digest(b"basis"),
            source_generation_digest: digest(b"source"),
            source_receiver_state_digest: digest(b"receiver"),
            previous_generation_name: "g-00000000000000000001-0123456789abcdef".to_owned(),
            target_generation_name: "g-00000000000000000002-fedcba9876543210".to_owned(),
            publication_bootstrap_digest: digest(b"bootstrap"),
            terminal_slot_digest: digest(b"slot"),
            publication_journal_sequence: TERMINAL_JOURNAL_SEQUENCE,
            semantic_profile_digest: digest(b"profile"),
            semantic_receipt_digest: digest(b"receipt"),
            manifest_document_digest: digest(b"manifest"),
            deadline_millis: 60_000,
            audit_digest: digest(b"pending"),
        };
        value.audit_digest = value.canonical_digest();
        value.validate().unwrap();
        value
    }

    #[test]
    fn audit_codec_is_canonical_and_tamper_evident() {
        let value = record();
        assert_eq!(
            value.audit_digest.value,
            "aa75aa3cfe2d0d005e7c9a140af3d21fed34e24311c4118e3536a9d92b546a4a"
        );
        let bytes = bounded_json::serialize(&value, 64 * 1024).unwrap();
        let decoded: RepairPublicationAuditRecord = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, value);
        decoded.validate().unwrap();

        let mut changed = decoded;
        changed.deadline_millis += 1;
        assert_eq!(
            changed.validate().unwrap_err().code,
            "REPLICA_REPAIR_PUBLICATION_AUDIT_INVALID"
        );
        let mut document: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        document["unknown"] = serde_json::json!(true);
        assert!(
            serde_json::from_value::<RepairPublicationAuditRecord>(document).is_err(),
            "unknown audit fields must fail closed"
        );
    }

    #[test]
    fn retired_journal_name_requires_lower_blake3_and_uuid_v7() {
        let execution = digest(b"execution");
        let name = retired_name(&execution, uuid::Uuid::now_v7()).unwrap();
        assert_eq!(
            execution_digest_from_retired_name(&name).as_ref(),
            Some(&execution)
        );
        let v4 = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let invalid = format!("{RETIRED_JOURNAL_PREFIX}{}-{v4}", execution.value);
        assert!(execution_digest_from_retired_name(&invalid).is_none());
        assert!(execution_digest_from_retired_name(&name.to_ascii_uppercase()).is_none());
    }

    #[test]
    fn terminal_reclaim_count_is_exactly_bounded() {
        assert_eq!(
            validate_terminal_reclaim_count(MAX_TERMINAL_RECLAIMS_PER_OPEN - 1, 1).unwrap(),
            MAX_TERMINAL_RECLAIMS_PER_OPEN
        );
        assert_eq!(
            validate_terminal_reclaim_count(MAX_TERMINAL_RECLAIMS_PER_OPEN, 1)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_PUBLICATION_AUDIT_LIMIT"
        );
    }
}
