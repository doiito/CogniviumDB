//! Quarantine age is a stable transition identity, never generation directory mtime.
use std::ffi::OsStr;

use super::*;

pub(super) fn move_generation(
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    reason: &str,
) -> Result<ArtifactQuarantineReceipt> {
    move_generation_with_memory(store, key, reason, None)
}

pub(super) fn move_generation_with_memory(
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    reason: &str,
    prepaid: Option<crate::memory::ArtifactLoadReservation>,
) -> Result<ArtifactQuarantineReceipt> {
    if reason.trim().is_empty() || reason.len() > 1024 {
        return Err(error("INVALID_QUARANTINE", "bounded reason is required"));
    }
    let context = store.io_context();
    let source = store.generation_path(key)?;
    let present = io::metadata(&store.device_io, context, || {
        match fs::symlink_metadata(&source) {
            Ok(metadata) => Ok(Some(metadata)),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(value) => Err(value),
        }
    })?;
    let Some(metadata) = present else {
        return Err(error(
            "ARTIFACT_NOT_FOUND",
            "artifact generation is missing",
        ));
    };
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "quarantine source is not a real directory",
        ));
    }
    let memory = match prepaid {
        Some(memory) => memory,
        None => store.load_memory.reserve_generation_guard(
            crate::generation_lock::GenerationProtection::charge_exclusive_path_bytes(
                source.as_os_str().len(),
            )?,
        )?,
    };
    let claim = crate::generation_lock::GenerationProtection::acquire_prepaid(
        store,
        &source,
        cognivium_file_lock::FileLockMode::Exclusive,
        context,
        memory,
    )?;
    move_generation_locked(store, key, reason, &source, &claim)
}

pub(super) fn move_generation_with_claim(
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    reason: &str,
    claim: &crate::generation_lock::GenerationProtection,
) -> Result<ArtifactQuarantineReceipt> {
    store.require_writable()?;
    if reason.trim().is_empty() || reason.len() > 1024 {
        return Err(error("INVALID_QUARANTINE", "bounded reason is required"));
    }
    let source = store.generation_path(key)?;
    move_generation_locked(store, key, reason, &source, claim)
}

fn move_generation_locked(
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    reason: &str,
    source: &Path,
    claim: &crate::generation_lock::GenerationProtection,
) -> Result<ArtifactQuarantineReceipt> {
    claim.require_exclusive_mode()?;
    let namespace = crate::quarantine_namespace::QuarantineNamespace::acquire(
        store,
        io::OperationIo {
            governor: claim.device_io(),
            context: claim.context(),
            deadline: claim.deadline(),
        },
        claim.reserved_memory_bytes(),
    )?;
    move_generation_in_namespace(store, key, reason, source, claim, &namespace)
}

pub(crate) fn move_generation_in_namespace(
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    reason: &str,
    source: &Path,
    claim: &crate::generation_lock::GenerationProtection,
    namespace: &crate::quarantine_namespace::QuarantineNamespace,
) -> Result<ArtifactQuarantineReceipt> {
    let context = claim.context();
    let device_io = claim.device_io();
    claim.revalidate_exclusive(source)?;
    namespace.revalidate()?;
    let deadline = claim.deadline();
    let inventory = deadline
        .map(|deadline| crate::quarantine_inventory::bytes(device_io, source, context, deadline))
        .transpose()?;
    let index = Digest::blake3(key.index_id.as_str().as_bytes());
    let reason = Digest::blake3(reason.as_bytes());
    let destination =
        io::rename_no_replace_with_target_deadline(source, device_io, context, deadline, || {
            #[cfg(any(test, feature = "fault-injection"))]
            store.hit_reclamation_fault(crate::ReclamationFaultPoint::BeforeRename)?;
            let millis = system_time_millis(SystemTime::now())?;
            Ok(store.root.join("quarantine").join(format!(
                "q-{}-g-{:020}-{}-t-{millis:020}",
                index.value,
                key.generation.0,
                &reason.value[..16]
            )))
        })?
        .ok_or_else(|| error("QUARANTINE_EXISTS", "quarantine target already exists"))?;
    #[cfg(any(test, feature = "fault-injection"))]
    store.hit_reclamation_fault(crate::ReclamationFaultPoint::Renamed)?;
    namespace.sync_both(store)?;
    // Moving corrupt content succeeds even when its bounded byte inventory cannot be certified.
    let moved_bytes = inventory.unwrap_or_else(|| checked_tree_bytes(&destination).unwrap_or(0));
    Ok(ArtifactQuarantineReceipt { moved_bytes })
}

pub(super) fn uncertain_publish(store: &LocalArtifactStore, final_path: &Path, context: IoContext) {
    let Ok(claim) = crate::generation_lock::GenerationProtection::acquire(
        store,
        final_path,
        cognivium_file_lock::FileLockMode::Exclusive,
        context,
    ) else {
        // Preserve uncertainty rather than moving content pinned by a reader.
        return;
    };
    let Ok(namespace) = crate::quarantine_namespace::QuarantineNamespace::acquire(
        store,
        io::OperationIo {
            governor: claim.device_io(),
            context,
            deadline: None,
        },
        claim.reserved_memory_bytes(),
    ) else {
        return;
    };
    let result = io::rename_no_replace_with_target(final_path, &store.device_io, context, || {
        Ok(store
            .root
            .join("quarantine")
            .join(format!("uncertain-{}", Uuid::now_v7())))
    });
    if matches!(result, Ok(Some(_))) {
        let _ = namespace.sync_both(store);
    }
}

/// Old/unknown/noncanonical names do not provide trusted transition-age evidence.
pub(super) fn transition_millis(name: &OsStr) -> Option<u64> {
    let name = name.to_str()?;
    if let Some(suffix) = name.strip_prefix("uncertain-") {
        let id = Uuid::parse_str(suffix).ok()?;
        if id.get_version_num() != 7
            || id.get_variant() != uuid::Variant::RFC4122
            || id.to_string() != suffix
        {
            return None;
        }
        let (seconds, nanos) = id.get_timestamp()?.to_unix();
        return seconds
            .checked_mul(1000)?
            .checked_add(u64::from(nanos) / 1_000_000);
    }
    let mut parts = name.split('-');
    if parts.next()? != "q" || !lower_hex(parts.next()?, 64) || parts.next()? != "g" {
        return None;
    }
    let generation = decimal(parts.next()?)?;
    if generation == 0 || !lower_hex(parts.next()?, 16) || parts.next()? != "t" {
        return None;
    }
    let millis = decimal(parts.next()?)?;
    (parts.next().is_none()).then_some(millis)
}

fn decimal(value: &str) -> Option<u64> {
    if value.len() != 20 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

fn lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
