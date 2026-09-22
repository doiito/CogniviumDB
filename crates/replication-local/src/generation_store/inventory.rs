use std::{
    fs,
    path::{Path, PathBuf},
};

use cognivium_common::Result;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, stream_io::metadata_result_operation,
};

use crate::{
    GenerationIntegrityRuntime, ReplicaGenerationManifest, corrupt, error, io,
    receiver_control::verify_state_at, store::LocalReplicationConfig,
};

use super::{GENERATION_FILE, integrity};

#[derive(Debug)]
pub(super) struct VerifiedInventory {
    pub(super) directories_deepest_first: Vec<PathBuf>,
}

#[derive(Debug)]
struct EnumeratedInventory {
    files: Vec<(String, PathBuf, u64)>,
    integrity_files: Vec<(String, PathBuf, u64)>,
    directories: Vec<PathBuf>,
    has_integrity_directory: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RootMode {
    Installed,
    RepairCandidate,
}

pub(super) fn verify(
    root: &Path,
    manifest: &ReplicaGenerationManifest,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    integrity_runtime: Option<&GenerationIntegrityRuntime>,
) -> Result<VerifiedInventory> {
    manifest.validate()?;
    io::require_real_directory(root, governor, context)?;
    let mut inventory = enumerate(root, governor, context, config, RootMode::Installed)?;
    verify_inventory_shape(&inventory, manifest)?;
    for (ordinal, ((relative_path, path, bytes), expected)) in
        inventory.files.iter().zip(&manifest.files).enumerate()
    {
        if relative_path != &expected.relative_path || *bytes != expected.bytes {
            return Err(corrupt(
                "replica generation inventory path or length differs from its manifest",
            ));
        }
        if expected.merkle.is_some() {
            integrity::verify_full_payload(
                root,
                ordinal,
                expected,
                integrity_runtime,
                governor,
                context,
            )?;
        } else {
            let actual = io::file_integrity(path, governor, context)?;
            if actual.bytes != expected.bytes || actual.digest != expected.digest {
                return Err(corrupt(format!(
                    "replica generation file integrity differs: {}",
                    expected.relative_path
                )));
            }
        }
    }
    let receiver = verify_state_at(root, governor, context, config, &manifest.receiver)?;
    let expected_receiver = manifest
        .files
        .iter()
        .find(|file| file.relative_path == crate::RECEIVER_CONTROL_PATH)
        .ok_or_else(|| corrupt("replica generation receiver member is absent"))?;
    if receiver.bytes != expected_receiver.bytes || receiver.digest != expected_receiver.digest {
        return Err(corrupt(
            "replica receiver envelope integrity differs from its generation manifest",
        ));
    }
    inventory
        .directories
        .sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    Ok(VerifiedInventory {
        directories_deepest_first: inventory.directories,
    })
}

/// Proves that deletion stays inside the exact regular-file namespace bound by
/// the manifest. It deliberately does not read payload bytes or claim content
/// integrity; full verification remains [`verify`].
pub(super) fn verify_namespace(
    root: &Path,
    manifest: &ReplicaGenerationManifest,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<VerifiedInventory> {
    verify_namespace_with_mode(
        root,
        manifest,
        governor,
        context,
        config,
        RootMode::Installed,
    )
}

/// Candidate data namespace only. The publication control subtree is checked
/// by its repair workspace owner, not by the generation payload inventory.
pub(super) fn verify_repair_candidate_namespace(
    root: &Path,
    manifest: &ReplicaGenerationManifest,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<()> {
    verify_namespace_with_mode(
        root,
        manifest,
        governor,
        context,
        config,
        RootMode::RepairCandidate,
    )
    .map(|_| ())
}

fn verify_namespace_with_mode(
    root: &Path,
    manifest: &ReplicaGenerationManifest,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    root_mode: RootMode,
) -> Result<VerifiedInventory> {
    manifest.validate()?;
    io::require_real_directory(root, governor, context)?;
    let mut inventory = enumerate(root, governor, context, config, root_mode)?;
    verify_inventory_shape(&inventory, manifest)?;
    for ((relative_path, _, bytes), expected) in inventory.files.iter().zip(&manifest.files) {
        if relative_path != &expected.relative_path || *bytes != expected.bytes {
            return Err(corrupt(
                "replica generation namespace path or length differs from its manifest",
            ));
        }
    }
    if root_mode == RootMode::Installed {
        inventory
            .directories
            .sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    }
    Ok(VerifiedInventory {
        directories_deepest_first: inventory.directories,
    })
}

fn enumerate(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    root_mode: RootMode,
) -> Result<EnumeratedInventory> {
    let mut files = Vec::new();
    let mut integrity_files = Vec::new();
    let mut directories = if root_mode == RootMode::Installed {
        vec![root.to_path_buf()]
    } else {
        Vec::new()
    };
    let mut entries_seen = 0usize;
    let mut saw_database = false;
    let mut integrity_directory = None;
    let mut stack = vec![("database".to_owned(), root.join("database"))];

    let mut root_entries = read_directory(root, governor, context)?;
    while let Some(entry) = next_entry(&mut root_entries, governor, context)? {
        count(&mut entries_seen, config.max_inventory_entries)?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| corrupt("replica generation root entry is not UTF-8"))?;
        let kind = entry_kind(&entry, governor, context)?;
        match name.as_str() {
            GENERATION_FILE if kind.is_file() && !kind.is_symlink() => {}
            crate::RECEIVER_CONTROL_PATH if kind.is_file() && !kind.is_symlink() => {
                let bytes = entry_bytes(&entry, governor, context)?;
                files.push((name, entry.path(), bytes));
            }
            "database" if kind.is_dir() && !kind.is_symlink() => {
                saw_database = true;
                if root_mode == RootMode::Installed {
                    directories.push(entry.path());
                }
            }
            "integrity" if kind.is_dir() && !kind.is_symlink() => {
                integrity_directory = Some(entry.path());
                if root_mode == RootMode::Installed {
                    directories.push(entry.path());
                }
            }
            "repair-control"
                if root_mode == RootMode::RepairCandidate
                    && kind.is_dir()
                    && !kind.is_symlink() => {}
            "GENERATION.json.next"
                if root_mode == RootMode::RepairCandidate
                    && kind.is_file()
                    && !kind.is_symlink() => {}
            _ => {
                return Err(corrupt(
                    "replica generation contains an unknown or special root entry",
                ));
            }
        }
    }
    if !saw_database {
        return Err(corrupt("replica generation database directory is absent"));
    }

    while let Some((relative, directory)) = stack.pop() {
        let mut entries = read_directory(&directory, governor, context)?;
        while let Some(entry) = next_entry(&mut entries, governor, context)? {
            count(&mut entries_seen, config.max_inventory_entries)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("replica generation database entry is not UTF-8"))?;
            if name.is_empty()
                || name == "."
                || name == ".."
                || name.contains('\\')
                || name.bytes().any(|byte| byte.is_ascii_control())
            {
                return Err(corrupt("replica generation database path is invalid"));
            }
            let child_relative = format!("{relative}/{name}");
            if child_relative.len() > crate::MAX_GENERATION_PATH_BYTES {
                return Err(corrupt("replica generation database path is too long"));
            }
            let kind = entry_kind(&entry, governor, context)?;
            if kind.is_file() && !kind.is_symlink() {
                let bytes = entry_bytes(&entry, governor, context)?;
                files.push((child_relative, entry.path(), bytes));
            } else if kind.is_dir() && !kind.is_symlink() {
                if root_mode == RootMode::Installed {
                    directories.push(entry.path());
                }
                stack.push((child_relative, entry.path()));
            } else {
                return Err(corrupt(
                    "replica generation contains a symbolic link or special member",
                ));
            }
        }
    }
    if let Some(directory) = &integrity_directory {
        let mut entries = read_directory(directory, governor, context)?;
        while let Some(entry) = next_entry(&mut entries, governor, context)? {
            count(&mut entries_seen, config.max_inventory_entries)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("replica generation integrity entry is not UTF-8"))?;
            let kind = entry_kind(&entry, governor, context)?;
            if !kind.is_file() || kind.is_symlink() {
                return Err(corrupt(
                    "replica generation integrity namespace contains a special member",
                ));
            }
            let relative = format!("integrity/{name}");
            if relative.len() > crate::MAX_GENERATION_PATH_BYTES {
                return Err(corrupt("replica generation integrity path is too long"));
            }
            let bytes = entry_bytes(&entry, governor, context)?;
            integrity_files.push((relative, entry.path(), bytes));
        }
    }
    files.sort_by(|left, right| left.0.cmp(&right.0));
    integrity_files.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(EnumeratedInventory {
        files,
        integrity_files,
        directories,
        has_integrity_directory: integrity_directory.is_some(),
    })
}

fn read_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<fs::ReadDir> {
    metadata_result_operation(governor, context, || {
        fs::read_dir(path).map_err(crate::io_error)
    })
}

fn next_entry(
    entries: &mut fs::ReadDir,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Option<fs::DirEntry>> {
    metadata_result_operation(governor, context, || {
        entries.next().transpose().map_err(crate::io_error)
    })
}

fn entry_kind(
    entry: &fs::DirEntry,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<fs::FileType> {
    metadata_result_operation(governor, context, || {
        entry.file_type().map_err(crate::io_error)
    })
}

fn entry_bytes(
    entry: &fs::DirEntry,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<u64> {
    metadata_result_operation(governor, context, || {
        entry
            .metadata()
            .map(|metadata| metadata.len())
            .map_err(crate::io_error)
    })
}

fn verify_inventory_shape(
    inventory: &EnumeratedInventory,
    manifest: &ReplicaGenerationManifest,
) -> Result<()> {
    if inventory.files.len() != manifest.files.len() {
        return Err(corrupt(
            "replica generation payload inventory differs from its manifest",
        ));
    }
    let expected_integrity = usize::try_from(manifest.integrity_file_count)
        .map_err(|_| inventory_limit("replica integrity file count exceeds usize"))?;
    if inventory.integrity_files.len() != expected_integrity
        || inventory.has_integrity_directory != (expected_integrity != 0)
    {
        return Err(corrupt(
            "replica generation integrity namespace differs from its manifest",
        ));
    }
    let mut actual = inventory.integrity_files.iter();
    for (ordinal, file) in manifest.files.iter().enumerate() {
        let Some(tree) = &file.merkle else {
            continue;
        };
        let (relative_path, _, bytes) = actual.next().ok_or_else(|| {
            corrupt("replica generation integrity sidecar is absent from its namespace")
        })?;
        if relative_path != &integrity::relative_sidecar_path(ordinal)?
            || *bytes != tree.sidecar_bytes
        {
            return Err(corrupt(
                "replica generation integrity sidecar path or length differs",
            ));
        }
    }
    if actual.next().is_some() {
        return Err(corrupt(
            "replica generation integrity namespace has an unknown sidecar",
        ));
    }
    Ok(())
}

fn count(value: &mut usize, maximum: usize) -> Result<()> {
    *value = value
        .checked_add(1)
        .ok_or_else(|| inventory_limit("replica generation inventory count overflows"))?;
    if *value > maximum {
        return Err(inventory_limit(
            "replica generation inventory exceeds its configured limit",
        ));
    }
    Ok(())
}

fn inventory_limit(message: impl Into<String>) -> cognivium_common::StableError {
    error("REPLICATION_INVENTORY_LIMIT", message)
}
