use std::path::Path;

use cognivium_common::Digest;
use cognivium_replication_local::{GenerationBuildFile, ReplicaGenerationManifest};
use cognivium_resource_governor::DeviceIoGovernor;

use super::super::*;
use super::generation::freeze_generation_member;

const ENCRYPTED_GENERATION_CONTEXT_DOMAIN: &[u8] =
    b"cognivium-encrypted-replica-generation-validation-context-v1\0";
const ENCRYPTED_GENERATION_CONTEXT_FORMAT: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EncryptedGenerationContext {
    pub(super) hook_snapshot_digest: Digest,
    pub(super) validation_context_digest: Digest,
}

pub(super) fn encrypted_generation_context(
    config: &DatabaseConfig,
) -> Result<EncryptedGenerationContext> {
    let snapshot =
        backup::hook_trust_snapshot_digest(config)?.ok_or_else(|| Error::CodedConflict {
            code: "HOOK_TRUST_SNAPSHOT_REQUIRED".into(),
            message: "encrypted managed replica requires a Hook trust snapshot".into(),
        })?;
    let snapshot_hash = canonical_blake3(&snapshot, "Hook trust snapshot")?;
    let encryption = config.encryption.as_ref().ok_or_else(|| {
        Error::InvalidInput("encrypted managed replica requires an encryption profile".into())
    })?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(ENCRYPTED_GENERATION_CONTEXT_DOMAIN);
    hasher.update(&ENCRYPTED_GENERATION_CONTEXT_FORMAT.to_be_bytes());
    hasher.update(&[1]);
    hasher.update(snapshot_hash.as_bytes());
    hasher.update(&encryption.database_id());
    hasher.update(&encryption.security_domain());
    let key_count = encryption
        .historical_key_ids()
        .len()
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput("encrypted key policy count overflows".into()))?;
    hasher.update(
        &u64::try_from(key_count)
            .map_err(|_| Error::InvalidInput("encrypted key policy count overflows".into()))?
            .to_be_bytes(),
    );
    update_key(&mut hasher, encryption.active_key_id())?;
    for key in encryption.historical_key_ids() {
        update_key(&mut hasher, key)?;
    }
    Ok(EncryptedGenerationContext {
        hook_snapshot_digest: snapshot,
        validation_context_digest: Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
    })
}

pub(super) fn freeze_encrypted_generation_files(
    database: &EncryptedDatabase,
    database_dir: &Path,
    expected_head: u64,
    governor: &DeviceIoGovernor,
) -> Result<Vec<GenerationBuildFile>> {
    database.with_replica_physical_backup_plan(|physical| {
        if physical.commit_seq != expected_head {
            return Err(corrupt_message(
                "encrypted replica physical view head differs from receiver",
            ));
        }
        let capacity = physical
            .plan
            .sources()
            .len()
            .checked_add(physical.private_files.len())
            .and_then(|count| count.checked_add(1))
            .ok_or_else(|| {
                Error::InvalidInput("encrypted replica generation file count overflows".into())
            })?;
        let mut files = Vec::new();
        files
            .try_reserve_exact(capacity)
            .map_err(|_| Error::Backpressure {
                code: "MEMORY_ALLOCATION_FAILED".into(),
                message: "encrypted replica inventory allocation failed".into(),
            })?;
        for (relative, source) in physical.plan.sources() {
            let expected_path = database_dir.join(relative);
            if source.source != expected_path || relative.starts_with("replication-encrypted/") {
                return Err(corrupt_message(
                    "encrypted replica physical source differs from its database member",
                ));
            }
            files.push(freeze_generation_member(
                &source.source,
                format!("database/{relative}"),
                Some(source.bytes),
                source.expected_digest.clone(),
                governor,
            )?);
        }
        for source in &physical.private_files {
            let relative = source.strip_prefix(database_dir).map_err(|_| {
                corrupt_message("encrypted private generation member escapes database root")
            })?;
            let relative = relative
                .to_str()
                .ok_or_else(|| corrupt_message("encrypted private generation path is not UTF-8"))?;
            files.push(freeze_generation_member(
                source,
                format!("database/{relative}"),
                None,
                None,
                governor,
            )?);
        }
        files.push(freeze_generation_member(
            &database_dir.join("LOCK"),
            "database/LOCK",
            None,
            None,
            governor,
        )?);
        files.sort_unstable_by(|left, right| left.relative_path().cmp(right.relative_path()));
        Ok(files)
    })
}

pub(super) fn verify_current_encrypted_generation(
    config: &DatabaseConfig,
    runtime: &DatabaseRuntime,
    current: &cognivium_replication_local::InstalledGeneration,
    context: &EncryptedGenerationContext,
) -> Result<()> {
    validate_encrypted_generation_manifest(current, context)?;
    let mut current_config = config.clone();
    current_config.data_dir = current.path.join("database");
    EncryptedDatabase::verify_managed_generation_read_only(
        &current_config,
        runtime,
        current.manifest.receiver.installed_head,
    )
}

pub(super) fn validate_encrypted_generation_manifest(
    current: &cognivium_replication_local::InstalledGeneration,
    context: &EncryptedGenerationContext,
) -> Result<()> {
    if current.manifest.validation_context_digest.as_ref()
        != Some(&context.validation_context_digest)
    {
        return Err(Error::CodedConflict {
            code: "ENCRYPTED_GENERATION_CONTEXT_MISMATCH".into(),
            message: "encrypted managed generation validation context differs".into(),
        });
    }
    require_encrypted_database_members(&current.manifest)?;
    Ok(())
}

fn require_encrypted_database_members(manifest: &ReplicaGenerationManifest) -> Result<()> {
    manifest.validate().map_err(replication_error)?;
    let mut lock = false;
    for file in manifest
        .files
        .iter()
        .filter(|file| file.relative_path.starts_with("database/"))
    {
        let relative = file
            .relative_path
            .strip_prefix("database/")
            .expect("filtered prefix");
        if relative == "LOCK" {
            lock = true;
        }
        if relative == cognivium_backup_local::MANIFEST
            || relative == "replication-encrypted"
            || relative.starts_with("replication-encrypted/")
        {
            return Err(corrupt_message(
                "encrypted receiver generation contains backup or source authority",
            ));
        }
    }
    if !lock {
        return Err(corrupt_message(
            "encrypted receiver generation has no database lock member",
        ));
    }
    Ok(())
}

fn update_key(hasher: &mut blake3::Hasher, key: &str) -> Result<()> {
    let bytes = key.as_bytes();
    hasher.update(
        &u64::try_from(bytes.len())
            .map_err(|_| Error::InvalidInput("encrypted key identity is too large".into()))?
            .to_be_bytes(),
    );
    hasher.update(bytes);
    Ok(())
}

fn canonical_blake3(digest: &Digest, label: &str) -> Result<blake3::Hash> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || digest
            .value
            .bytes()
            .any(|byte| !byte.is_ascii_hexdigit() || byte.is_ascii_uppercase())
    {
        return Err(Error::InvalidInput(format!(
            "{label} identity is not canonical BLAKE3"
        )));
    }
    blake3::Hash::from_hex(&digest.value)
        .map_err(|_| Error::InvalidInput(format!("{label} identity is not canonical BLAKE3")))
}

pub(super) fn total_generation_bytes(files: &[GenerationBuildFile]) -> Result<u64> {
    files.iter().try_fold(0_u64, |total, file| {
        total.checked_add(file.bytes()).ok_or_else(|| {
            Error::InvalidInput("encrypted replica database byte count overflows".into())
        })
    })
}
