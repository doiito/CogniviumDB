use std::path::{Path, PathBuf};

use cognivium_common::Result;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, filesystem_capacity, stream_io::metadata_result_operation,
};

use crate::{
    LocalReplicationConfig, bounded_json, capacity, corrupt, error,
    faults::{ScrubFaultPoint, ScrubHooks},
    io,
};

use super::cursor::GenerationScrubCursor;

pub(in crate::generation_store) const MAINTENANCE_DIRECTORY: &str = "maintenance";
const SCRUB_DIRECTORY: &str = "scrub";
const CURSOR_FILE: &str = "SCRUB-CURSOR.json";
const CURSOR_NEXT_FILE: &str = "SCRUB-CURSOR.next";

pub(super) struct ScrubStorage {
    directory: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    hooks: ScrubHooks,
}

impl ScrubStorage {
    pub(super) fn open_or_create(
        root: &Path,
        governor: DeviceIoGovernor,
        context: IoContext,
        config: LocalReplicationConfig,
        hooks: ScrubHooks,
    ) -> Result<Self> {
        validate_maintenance_layout(root, &governor, context, config)?;
        let maintenance = root.join(MAINTENANCE_DIRECTORY);
        let directory = maintenance.join(SCRUB_DIRECTORY);
        let filesystem =
            metadata_result_operation(&governor, context, || filesystem_capacity(root))?;
        let directory_capacity = filesystem
            .allocation_unit_bytes
            .checked_mul(2)
            .ok_or_else(|| capacity_error("scrub directory capacity overflows"))?;
        let _capacity = governor.reserve_capacity(
            filesystem.available_bytes,
            directory_capacity,
            config.capacity_emergency_reserve_bytes,
        )?;
        ensure_directory(&maintenance, root, &governor, context)?;
        ensure_directory(&directory, &maintenance, &governor, context)?;
        let storage = Self {
            directory,
            governor,
            context,
            config,
            hooks,
        };
        storage.recover_next()?;
        storage.validate_scrub_directory()?;
        Ok(storage)
    }

    pub(super) fn load(&self) -> Result<Option<GenerationScrubCursor>> {
        let path = self.directory.join(CURSOR_FILE);
        if !io::path_exists(&path, &self.governor, self.context)? {
            return Ok(None);
        }
        let bytes = io::read_bounded(
            &path,
            self.config.max_control_bytes,
            "generation scrub cursor",
            &self.governor,
            self.context,
        )?;
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|value| corrupt(format!("generation scrub cursor is invalid: {value}")))
    }

    pub(super) fn publish(&self, cursor: &GenerationScrubCursor) -> Result<()> {
        let bytes =
            bounded_json::serialize(cursor, self.config.max_control_bytes).map_err(|value| {
                error(
                    "REPLICA_SCRUB_WRITE",
                    format!("generation scrub cursor serialization failed: {value}"),
                )
            })?;
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.directory)
        })?;
        let requested = capacity::file_publication_upper_bound(
            self.config.max_control_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        let _capacity = self.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            self.config.capacity_emergency_reserve_bytes,
        )?;
        let next = self.directory.join(CURSOR_NEXT_FILE);
        if io::path_exists(&next, &self.governor, self.context)? {
            return Err(corrupt("generation scrub cursor next file already exists"));
        }
        let mut file = io::create_new_file(&next, &self.governor, self.context)?;
        self.hooks.hit(ScrubFaultPoint::CursorNextCreated)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)?;
        self.hooks.hit(ScrubFaultPoint::CursorNextWritten)?;
        io::sync_file(&file, &self.governor, self.context)?;
        self.hooks.hit(ScrubFaultPoint::CursorNextSynced)?;
        drop(file);
        self.hooks.hit(ScrubFaultPoint::BeforeCursorReplace)?;
        io::rename_replace(
            &next,
            &self.directory.join(CURSOR_FILE),
            &self.governor,
            self.context,
        )?;
        self.hooks.hit(ScrubFaultPoint::CursorReplaced)?;
        io::sync_directory(&self.directory, &self.governor, self.context)?;
        self.hooks.hit(ScrubFaultPoint::CursorDirectorySynced)
    }

    fn recover_next(&self) -> Result<()> {
        let next = self.directory.join(CURSOR_NEXT_FILE);
        if io::path_exists(&next, &self.governor, self.context)? {
            io::remove_file(&next, &self.governor, self.context)?;
            io::sync_directory(&self.directory, &self.governor, self.context)?;
        }
        Ok(())
    }

    fn validate_scrub_directory(&self) -> Result<()> {
        validate_scrub_directory(&self.directory, &self.governor, self.context, self.config)
    }
}

pub(in crate::generation_store) fn validate_maintenance_layout(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<()> {
    let maintenance = root.join(MAINTENANCE_DIRECTORY);
    if !io::path_exists(&maintenance, governor, context)? {
        return Ok(());
    }
    io::require_real_directory(&maintenance, governor, context)?;
    let entries = super::super::read_directory(&maintenance, governor, context)?;
    if entries.len() > config.max_inventory_entries {
        return Err(inventory_limit(
            "replica maintenance inventory exceeds its limit",
        ));
    }
    for (name, path, kind) in entries {
        if name != SCRUB_DIRECTORY || !kind.is_dir() || kind.is_symlink() {
            return Err(corrupt(
                "replica maintenance contains an unknown or special entry",
            ));
        }
        validate_scrub_directory(&path, governor, context, config)?;
    }
    Ok(())
}

fn validate_scrub_directory(
    directory: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<()> {
    io::require_real_directory(directory, governor, context)?;
    let entries = super::super::read_directory(directory, governor, context)?;
    if entries.len() > config.max_inventory_entries {
        return Err(inventory_limit("replica scrub inventory exceeds its limit"));
    }
    for (name, _, kind) in entries {
        if !matches!(name.as_str(), CURSOR_FILE | CURSOR_NEXT_FILE)
            || !kind.is_file()
            || kind.is_symlink()
        {
            return Err(corrupt(
                "replica scrub directory contains an unknown or special entry",
            ));
        }
    }
    Ok(())
}

fn ensure_directory(
    path: &Path,
    parent: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    if io::path_exists(path, governor, context)? {
        return io::require_real_directory(path, governor, context);
    }
    io::create_directory(path, governor, context)?;
    io::sync_directory(parent, governor, context)?;
    io::require_real_directory(path, governor, context)
}

fn inventory_limit(message: &'static str) -> cognivium_common::StableError {
    error("REPLICATION_INVENTORY_LIMIT", message)
}

fn capacity_error(message: &'static str) -> cognivium_common::StableError {
    error("REPLICATION_CAPACITY_LIMIT", message)
}
