//! Export metadata only. Manifest/load and encryption scratch keep their own
//! original sponsors; no configured maximum filename is multiplied by N.
use super::*;

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(overflow)
}

fn multiply(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(overflow)
}

fn overflow() -> StableError {
    error(
        "ARTIFACT_MEMORY_SIZE",
        "encrypted export metadata charge overflows",
    )
}

pub(super) fn initial_charge(
    store: &EncryptedLocalArtifactStore,
    binding: &EncryptedArtifactPhysicalBinding,
) -> Result<usize> {
    let paths = physical_binding::path_bytes_bound(&store.store, binding)?;
    let keys = multiply(store.root.historical_key_ids.len(), size_of::<&str>())?;
    add(
        size_of::<EncryptedArtifactExportOwner>() + 2 * size_of::<usize>() + 1024,
        add(multiply(paths, 6)?, keys)?,
    )
}

pub(super) fn inventory_charge(
    directory: &Path,
    manifest: &AuthenticatedEncryptedArtifactManifest,
) -> Result<usize> {
    let mut total = 0;
    for name in manifest
        .logical_body()
        .files
        .keys()
        .map(String::as_str)
        .chain(std::iter::once(MANIFEST_FILE))
    {
        let path = add(add(directory.as_os_str().len(), 1)?, name.len())?;
        // Rust 1.98 BTree nodes have at most 11 key/value slots and 12 edges.
        // Charge a complete node per entry, including the one-entry root and
        // split overlap, plus owned path growth/relative string and digest.
        let node = 12 * size_of::<(String, (std::path::PathBuf, FileIntegrity))>() + 512;
        total = add(
            total,
            add(node + 2 * ("blake3".len() + 64), multiply(path, 6)?)?,
        )?;
    }
    Ok(total)
}
