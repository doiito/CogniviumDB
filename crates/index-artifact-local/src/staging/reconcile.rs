use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::directory_io::{
    DIRECTORY_BATCH_MEMORY_BYTES, DIRECTORY_HANDLE_MEMORY_BYTES, GovernedDirectory,
    MAX_DIRECTORY_PATH_BYTES,
};

use super::*;

const IDENTITIES_BYTES: usize = MAX_STAGING_DIRECTORIES * std::mem::size_of::<Uuid>();
pub(super) const RECONCILE_MEMORY_BYTES: usize = IDENTITIES_BYTES
    + 2 * (DIRECTORY_HANDLE_MEMORY_BYTES + DIRECTORY_BATCH_MEMORY_BYTES)
    + 4 * MAX_DIRECTORY_PATH_BYTES;

pub(super) fn initialize(store: &LocalArtifactStore) -> Result<()> {
    let memory = store
        .load_memory
        .reserve_reconcile(RECONCILE_MEMORY_BYTES)?
        .into_prepaid_budget();
    let context = store.io_context();
    let staging = store.root.join(DIRECTORY);
    let generations = store.root.join("generations");
    let marker = staging.join(LAYOUT_MARKER_DIRECTORY);
    if !validate_optional_empty_directory(&marker, context, store, &memory)? {
        reconcile_candidates(&generations, LEGACY_PREFIX, false, store, context, &memory)?;
        crate::io::metadata(&store.device_io, context, || fs::create_dir(&marker))?;
        crate::io::sync_directory(&staging, &store.device_io, context)?;
    }
    reconcile_candidates(&staging, BUILD_PREFIX, true, store, context, &memory)
}

fn reconcile_candidates(
    parent: &Path,
    prefix: &str,
    reject_unknown: bool,
    store: &LocalArtifactStore,
    context: IoContext,
    memory: &SharedMemoryBudget,
) -> Result<()> {
    let _identities = memory.reserve(IDENTITIES_BYTES)?;
    let mut candidates = Vec::new();
    candidates
        .try_reserve_exact(MAX_STAGING_DIRECTORIES)
        .map_err(|_| staging_corrupt("staging identity allocation failed"))?;
    let mut entries = GovernedDirectory::open(parent, &store.device_io, context, memory)
        .map_err(directory_error)?;
    while let Some(batch) = entries.next_batch().map_err(directory_error)? {
        for entry in batch.entries() {
            let Some(name) = entry.name().to_str() else {
                if reject_unknown {
                    return Err(staging_corrupt("staging entry name is not UTF-8"));
                }
                continue;
            };
            if reject_unknown && name == LAYOUT_MARKER_DIRECTORY {
                validate_optional_empty_directory(
                    &parent.join(entry.name()),
                    context,
                    store,
                    memory,
                )?;
                continue;
            }
            if !name.starts_with(prefix) {
                if reject_unknown {
                    return Err(staging_corrupt("staging contains an unknown entry"));
                }
                continue;
            }
            if candidates.len() >= MAX_STAGING_DIRECTORIES {
                return Err(staging_corrupt("staging directory count exceeds its limit"));
            }
            let id = validate_candidate_name(name, prefix)?;
            validate_candidate(&parent.join(entry.name()), store, context, memory)?;
            candidates.push(id);
        }
    }
    candidates.sort_unstable();
    for candidate in candidates {
        let path = parent.join(format!("{prefix}{candidate}"));
        cleanup_directory(
            &path,
            store,
            &store.capacity_counters.staging.reclamation,
            context,
            memory,
            |_event| {
                #[cfg(test)]
                store
                    .cleanup_fault
                    .hit(_event)
                    .map_err(|error| crate::error("INJECTED_IO_ERROR", error.to_string()))?;
                Ok(())
            },
        )?;
    }
    crate::io::sync_directory(parent, &store.device_io, context)
}

pub(super) fn validate_candidate_name(name: &str, prefix: &str) -> Result<Uuid> {
    let suffix = name
        .strip_prefix(prefix)
        .ok_or_else(|| staging_corrupt("staging name prefix is invalid"))?;
    let id = Uuid::parse_str(suffix)
        .map_err(|_| staging_corrupt("staging name does not contain a UUID"))?;
    if id.get_version_num() != 7 || id.to_string() != suffix {
        return Err(staging_corrupt("staging name is not a canonical UUIDv7"));
    }
    Ok(id)
}

fn validate_candidate(
    path: &Path,
    store: &LocalArtifactStore,
    context: IoContext,
    memory: &SharedMemoryBudget,
) -> Result<()> {
    let maximum_bytes = store
        .max_generation_bytes
        .checked_add(MAX_MANIFEST_BYTES as u64)
        .ok_or_else(|| staging_corrupt("staging byte limit overflows"))?;
    let root = crate::io::metadata(&store.device_io, context, || fs::symlink_metadata(path))?;
    if root.file_type().is_symlink() || !root.is_dir() {
        return Err(staging_corrupt("staging candidate is not a real directory"));
    }
    let mut entries = GovernedDirectory::open(path, &store.device_io, context, memory)
        .map_err(directory_error)?;
    let mut members = 0usize;
    let mut total = 0u64;
    while let Some(batch) = entries.next_batch().map_err(directory_error)? {
        for entry in batch.entries() {
            members = members
                .checked_add(1)
                .ok_or_else(|| staging_corrupt("staging member count overflows"))?;
            if members > MAX_STAGING_MEMBER_ENTRIES {
                return Err(staging_corrupt("staging candidate has too many members"));
            }
            let name = entry
                .name()
                .to_str()
                .ok_or_else(|| staging_corrupt("staging member name is not UTF-8"))?;
            if name != MANIFEST_FILE && validate_filename(name).is_err() {
                return Err(staging_corrupt("staging member name is invalid"));
            }
            let metadata = crate::io::metadata(&store.device_io, context, || {
                fs::symlink_metadata(path.join(entry.name()))
            })?;
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err(staging_corrupt("staging member is not a regular file"));
            }
            total = total
                .checked_add(metadata.len())
                .ok_or_else(|| staging_corrupt("staging member bytes overflow"))?;
            if total > maximum_bytes {
                return Err(staging_corrupt("staging candidate exceeds its byte limit"));
            }
        }
    }
    Ok(())
}

fn validate_optional_empty_directory(
    path: &Path,
    context: IoContext,
    store: &LocalArtifactStore,
    memory: &SharedMemoryBudget,
) -> Result<bool> {
    let metadata = crate::io::metadata(&store.device_io, context, || {
        match fs::symlink_metadata(path) {
            Ok(value) => Ok(Some(value)),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(value) => Err(value),
        }
    })?;
    if metadata
        .as_ref()
        .is_some_and(|value| value.file_type().is_symlink() || !value.is_dir())
    {
        return Err(staging_corrupt("staging migration marker is invalid"));
    }
    if metadata.is_some() {
        let mut entries = GovernedDirectory::open(path, &store.device_io, context, memory)
            .map_err(directory_error)?;
        if entries.next_batch().map_err(directory_error)?.is_some() {
            return Err(staging_corrupt("staging migration marker is not empty"));
        }
    }
    Ok(metadata.is_some())
}

fn directory_error(mut error: cognivium_common::StableError) -> cognivium_common::StableError {
    if error.code == "IO_ERROR" {
        error.code = "ARTIFACT_IO".into();
    }
    error
}
