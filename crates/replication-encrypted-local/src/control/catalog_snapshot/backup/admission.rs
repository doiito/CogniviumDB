//! Allocation-free admission derived from fixed namespace widths, not an
//! operator's unrelated maximum authorized pathname length.
use super::*;
use crate::control::CATALOG_DIRECTORY;
use crate::store::{PACKAGES_DIRECTORY, PRIVATE_MEMBERS};

const DIGEST_HEX_BYTES: usize = 64;
const MAX_U64_DECIMAL_BYTES: usize = 20;
const FILE_MODEL_ENVELOPE_BYTES: usize = 2048;

// Keep the existing fixed envelope for retained models and their arrays.
// Dynamic paths/strings and temporary decoding retain their separate fees.
const _: () = assert!(
    size_of::<RetainedBackupEntry>()
        + 3 * size_of::<crate::control_model::BackupFileBinding>()
        + size_of::<crate::EncryptedPackageReference>()
        < 4 * FILE_MODEL_ENVELOPE_BYTES
);

pub(super) struct Admission {
    pub(super) metadata: usize,
    pub(super) total: usize,
}

const fn generated_relative_path_bytes() -> usize {
    let mut maximum = CATALOG_DIRECTORY.len()
        + 1
        + "c-".len()
        + MAX_U64_DECIMAL_BYTES
        + 1
        + DIGEST_HEX_BYTES
        + ".enc".len();
    let package_directory = PACKAGES_DIRECTORY.len()
        + 1
        + "p-".len()
        + DIGEST_HEX_BYTES
        + "-r-".len()
        + DIGEST_HEX_BYTES;
    let mut index = 0;
    while index < PRIVATE_MEMBERS.len() {
        let member = package_directory + 1 + PRIVATE_MEMBERS[index].len();
        if member > maximum {
            maximum = member;
        }
        index += 1;
    }
    let controls = [SOURCE_FILE, RETENTION_FILE, BACKUP_ANCHOR_FILE];
    index = 0;
    while index < controls.len() {
        if controls[index].len() > maximum {
            maximum = controls[index].len();
        }
        index += 1;
    }
    maximum
}

fn metadata_bytes(root_bytes: usize, captured_metadata: usize, files: usize) -> Result<usize> {
    let each = root_bytes
        .checked_add(1)
        .and_then(|n| n.checked_add(generated_relative_path_bytes()))
        // Retain the four-copy path/transient allowance. PathBuf joining and
        // binding clones remain sponsored before any allocation or callback.
        .and_then(|n| n.checked_mul(4))
        .and_then(|n| {
            n.checked_add(size_of::<EncryptedSourceBackupFile>() + FILE_MODEL_ENVELOPE_BYTES)
        })
        .ok_or_else(|| allocation("owned backup path admission overflows"))?;
    files
        .checked_mul(each)
        .and_then(|n| n.checked_add(captured_metadata))
        .and_then(|n| n.checked_add(size_of::<Inventory>() + 4096))
        .ok_or_else(|| allocation("owned backup metadata admission overflows"))
}

pub(super) fn quote(snapshot: &EncryptedSourceCatalogSnapshot) -> Result<Admission> {
    let storage = &snapshot.0.storage;
    let config = storage.store.config;
    let files = file_count(snapshot.entry_count(), snapshot.retention_state().is_some())?;
    let metadata = metadata_bytes(
        storage.store.root().as_os_str().as_encoded_bytes().len(),
        super::super::metadata_bytes(storage)?,
        files,
    )?;
    let ciphertext = usize::try_from(maximum_physical_bytes(config.max_backup_anchor_bytes)?)
        .map_err(|_| allocation("owned backup ciphertext exceeds address space"))?;
    let total = backup::minimum_source_tail_backup_memory_bytes(config)?
        .checked_add(metadata)
        .and_then(|n| n.checked_add(ciphertext))
        .and_then(|n| n.checked_add(3 * input::input_memory_bytes()))
        .ok_or_else(|| allocation("owned backup admission overflows"))?;
    Ok(Admission { metadata, total })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_bound_covers_longest_catalog_revision_and_every_physical_role() {
        let digest = "f".repeat(DIGEST_HEX_BYTES);
        let catalog = format!("{CATALOG_DIRECTORY}/c-{}-{digest}.enc", u64::MAX);
        let mut observed = catalog.len();
        for member in PRIVATE_MEMBERS {
            let relative = format!("{PACKAGES_DIRECTORY}/p-{digest}-r-{digest}/{member}");
            observed = observed.max(relative.len());
            assert!(relative.len() <= generated_relative_path_bytes());
        }
        for relative in [SOURCE_FILE, RETENTION_FILE, BACKUP_ANCHOR_FILE] {
            assert!(relative.len() <= generated_relative_path_bytes());
        }
        assert_eq!(observed, generated_relative_path_bytes());
    }

    #[test]
    fn metadata_scales_by_real_root_bytes_and_refuses_arithmetic_overflow() {
        for files in [2, 7, 66, 4002, 300008] {
            let initial = metadata_bytes(64, 8192, files).unwrap();
            let longer = metadata_bytes(65, 8192, files).unwrap();
            assert_eq!(longer - initial, 4 * files);
        }
        assert!(metadata_bytes(usize::MAX, 0, 2).is_err());
        assert!(metadata_bytes(64, usize::MAX, 2).is_err());
        assert!(metadata_bytes(64, 8192, usize::MAX).is_err());
    }
}
