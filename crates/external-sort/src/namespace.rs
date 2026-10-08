use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_common::checksum;
use cognivium_common::{ExclusiveGate, ExclusivePermit, Result, SharedMemoryBudget};
use cognivium_resource_governor::directory_cleanup::{
    CleanupEvent, FlatCleanupPolicy, remove_flat_directory,
};
use cognivium_resource_governor::directory_io::GovernedDirectory;
use cognivium_resource_governor::stream_io::{GovernedReader, GovernedWriter, metadata_operation};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use uuid::Uuid;

use crate::faults::{FaultPoint, Hooks};
use crate::telemetry::{ExternalSortIoTelemetry, MeteredWriter};
use crate::{SortPlan, busy, corrupt, invalid, io_error, limit};

pub(crate) const WORKSPACE_PREFIX: &str = ".cognivium-sort-";
const OWNER_FILE: &str = "owner.cgm";
const OWNER_TEMPORARY: &str = "owner.cgm.tmp";
const OWNER_MAGIC: &[u8; 8] = b"CGXSOWN1";
const OWNER_BYTES: usize = 68;
const RECONCILE_MEMORY_BYTES: usize = 512 * 1024;
const MAX_ROOT_PATH_BYTES: usize = 4 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScratchLimits {
    pub maximum_workspaces: u16,
    pub maximum_entries_per_workspace: u32,
}

impl Default for ScratchLimits {
    fn default() -> Self {
        Self {
            maximum_workspaces: 64,
            maximum_entries_per_workspace: 65_536,
        }
    }
}

impl ScratchLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_workspaces == 0
            || self.maximum_workspaces > 1_024
            || self.maximum_entries_per_workspace == 0
            || self.maximum_entries_per_workspace > 1_000_000
        {
            return Err(invalid(
                "external sort scratch limits are outside hard bounds",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScratchReconcileReport {
    pub validation_passes: u8,
    pub mutation_passes: u8,
    pub validated_workspaces: u64,
    pub validated_entries: u64,
    pub removed_workspaces: u64,
}

#[derive(Debug)]
struct ScratchRootInner {
    root: PathBuf,
    governor: DeviceIoGovernor,
    limits: ScratchLimits,
    gate: ExclusiveGate,
    hooks: Hooks,
}

/// One process-local capability for a scratch root. The database owner must
/// additionally hold its cross-process writer lock before constructing this.
#[derive(Debug, Clone)]
pub struct ScratchRoot(Arc<ScratchRootInner>);

#[derive(Debug)]
pub(crate) struct ScratchPermit(ExclusivePermit);

impl ScratchRoot {
    pub fn open(root: &Path, governor: DeviceIoGovernor, limits: ScratchLimits) -> Result<Self> {
        Self::open_with_hooks(root, governor, limits, Hooks::default())
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_fault_controller(
        root: &Path,
        governor: DeviceIoGovernor,
        limits: ScratchLimits,
        controller: crate::FaultController,
    ) -> Result<Self> {
        Self::open_with_hooks(root, governor, limits, Hooks { controller })
    }

    fn open_with_hooks(
        root: &Path,
        governor: DeviceIoGovernor,
        limits: ScratchLimits,
        hooks: Hooks,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        validate_root(root, &governor)?;
        let canonical = metadata_operation(&governor, IoContext::maintenance(), || {
            fs::canonicalize(root)
        })?;
        if canonical.as_os_str().as_bytes().len() > MAX_ROOT_PATH_BYTES {
            return Err(limit("external sort scratch root path exceeds its limit"));
        }
        Ok(Self(Arc::new(ScratchRootInner {
            root: canonical,
            governor,
            limits,
            gate: ExclusiveGate::default(),
            hooks,
        })))
    }

    pub fn root(&self) -> &Path {
        &self.0.root
    }

    pub fn limits(&self) -> ScratchLimits {
        self.0.limits
    }

    pub fn reconcile(&self, memory: &SharedMemoryBudget) -> Result<ScratchReconcileReport> {
        let _permit = self.acquire()?;
        let memory = memory
            .reserve(RECONCILE_MEMORY_BYTES)?
            .into_prepaid_budget();
        validate_root(&self.0.root, &self.0.governor)?;
        let context = IoContext::maintenance();
        let validated = scan_root(self, context, false, &memory)?;
        let removed = scan_root(self, context, true, &memory)?;
        // Also repair a prior rmdir whose parent sync was interrupted.
        sync_directory(&self.0.root, &self.0.governor, context)?;
        self.hit(FaultPoint::ReconcileRootSynced)?;
        Ok(ScratchReconcileReport {
            validation_passes: 1,
            mutation_passes: 1,
            validated_workspaces: validated.workspaces,
            validated_entries: validated.entries,
            removed_workspaces: removed.workspaces,
        })
    }

    pub(crate) fn acquire(&self) -> Result<ScratchPermit> {
        self.0
            .gate
            .try_acquire()
            .map(ScratchPermit)
            .ok_or_else(|| busy("external sort scratch root is already in use"))
    }

    pub(crate) fn governor(&self) -> &DeviceIoGovernor {
        &self.0.governor
    }

    pub(crate) fn hit(&self, point: FaultPoint) -> Result<()> {
        self.0.hooks.hit(point)
    }

    /// Called with an existing exclusive workspace permit, including Drop.
    pub(crate) fn cleanup_owned_workspace(
        &self,
        path: &Path,
        memory: &SharedMemoryBudget,
        context: IoContext,
        telemetry: &ExternalSortIoTelemetry,
    ) -> Result<()> {
        let name = path
            .file_name()
            .and_then(OsStr::to_str)
            .ok_or_else(|| invalid("owned workspace name is invalid"))?;
        let id = parse_workspace_name(name)?
            .ok_or_else(|| invalid("owned workspace prefix is invalid"))?;
        if path.parent() != Some(self.root()) {
            return Err(invalid("owned workspace has a foreign parent"));
        }
        validate_workspace(self, path, id, context, memory)?;
        remove_flat_directory(
            path,
            self.governor(),
            context,
            memory,
            FlatCleanupPolicy {
                maximum_entries: self.limits().maximum_entries_per_workspace as usize,
                marker_last: Some(OsStr::new(OWNER_FILE)),
            },
            |event| {
                if event == CleanupEvent::DirectoryRemoved {
                    telemetry.workspace_removed();
                }
                if event == CleanupEvent::ParentSynced {
                    telemetry.workspace_parent_synced()?;
                }
                Ok(())
            },
        )
        .map_err(directory_error)?;
        Ok(())
    }

    pub(crate) fn sync_root(
        &self,
        context: IoContext,
        telemetry: &ExternalSortIoTelemetry,
    ) -> Result<()> {
        telemetry.directory_sync(|| sync_directory(&self.0.root, &self.0.governor, context))?;
        self.hit(FaultPoint::WorkspaceRootSynced)
    }

    pub(crate) fn create_workspace_directory(
        &self,
        id: Uuid,
        telemetry: &ExternalSortIoTelemetry,
    ) -> Result<PathBuf> {
        let path = self
            .0
            .root
            .join(format!("{WORKSPACE_PREFIX}{}", id.as_hyphenated()));
        telemetry.metadata(|| {
            metadata_operation(&self.0.governor, IoContext::maintenance(), || {
                let mut builder = fs::DirBuilder::new();
                builder.mode(0o700).create(&path)
            })
        })?;
        telemetry.workspace_created()?;
        self.hit(FaultPoint::WorkspaceCreated)?;
        Ok(path)
    }

    pub(crate) fn publish_owner(
        &self,
        directory: &Path,
        id: Uuid,
        plan: SortPlan,
        telemetry: &ExternalSortIoTelemetry,
    ) -> Result<()> {
        let context = IoContext::maintenance();
        let temporary = directory.join(OWNER_TEMPORARY);
        let final_path = directory.join(OWNER_FILE);
        let bytes = encode_owner(id, plan)?;
        let file = telemetry.metadata(|| {
            metadata_operation(&self.0.governor, context, || {
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&temporary)
            })
        })?;
        self.hit(FaultPoint::OwnerTemporaryCreated)?;
        let governed = GovernedWriter::new(file, self.0.governor.clone(), context);
        let mut writer = MeteredWriter::new(governed, telemetry.clone());
        writer.write_all(&bytes).map_err(io_error)?;
        writer.flush().map_err(io_error)?;
        self.hit(FaultPoint::OwnerWritten)?;
        let file = writer.into_inner().into_inner();
        telemetry
            .file_sync(|| metadata_operation(&self.0.governor, context, || file.sync_all()))?;
        self.hit(FaultPoint::OwnerFileSynced)?;
        telemetry.metadata(|| {
            metadata_operation(&self.0.governor, context, || {
                fs::rename(&temporary, &final_path)
            })
        })?;
        telemetry.owner_installed()?;
        self.hit(FaultPoint::OwnerInstalled)?;
        telemetry.directory_sync(|| sync_directory(directory, &self.0.governor, context))?;
        self.hit(FaultPoint::OwnerDirectorySynced)
    }
}

impl ScratchPermit {
    pub(crate) fn belongs_to(&self, root: &ScratchRoot) -> bool {
        self.0.belongs_to(&root.0.gate)
    }
}

#[derive(Debug, Default)]
struct ScanCounts {
    workspaces: u64,
    entries: u64,
}

fn scan_root(
    root: &ScratchRoot,
    context: IoContext,
    remove: bool,
    memory: &SharedMemoryBudget,
) -> Result<ScanCounts> {
    let governor = root.governor();
    let mut iterator =
        GovernedDirectory::open(root.root(), governor, context, memory).map_err(directory_error)?;
    let mut counts = ScanCounts::default();
    while let Some(entries) = iterator.next_batch().map_err(directory_error)? {
        for entry in entries.entries() {
            let name = match entry.name().to_str() {
                Some(name) => name,
                None if entry
                    .name()
                    .as_bytes()
                    .starts_with(WORKSPACE_PREFIX.as_bytes()) =>
                {
                    return Err(corrupt(
                        "external sort reserved workspace name is malformed",
                    ));
                }
                None => continue,
            };
            let Some(id) = parse_workspace_name(name)? else {
                continue;
            };
            if !entry.file_type().is_dir() || entry.file_type().is_symlink() {
                return Err(corrupt("external sort workspace is not a real directory"));
            }
            counts.workspaces = counts
                .workspaces
                .checked_add(1)
                .ok_or_else(|| limit("external sort workspace count overflows"))?;
            if counts.workspaces > u64::from(root.limits().maximum_workspaces) {
                return Err(limit("external sort workspace count exceeds its limit"));
            }
            let path = root.root().join(entry.name());
            let workspace_entries = validate_workspace(root, &path, id, context, memory)?;
            counts.entries = counts
                .entries
                .checked_add(workspace_entries)
                .ok_or_else(|| limit("external sort workspace entry count overflows"))?;
            if remove {
                root.hit(FaultPoint::BeforeReconcileWorkspaceRemove)?;
                remove_flat_directory(
                    &path,
                    governor,
                    context,
                    memory,
                    FlatCleanupPolicy {
                        maximum_entries: root.limits().maximum_entries_per_workspace as usize,
                        marker_last: Some(OsStr::new(OWNER_FILE)),
                    },
                    |event| {
                        root.hit(match event {
                            CleanupEvent::BeforeMemberRemove => {
                                FaultPoint::BeforeReconcileMemberRemove
                            }
                            CleanupEvent::MemberRemoved => FaultPoint::ReconcileMemberRemoved,
                            CleanupEvent::MembersSynced => FaultPoint::ReconcileMembersSynced,
                            CleanupEvent::BeforeMarkerRemove => {
                                FaultPoint::BeforeReconcileOwnerRemove
                            }
                            CleanupEvent::MarkerRemoved => FaultPoint::ReconcileOwnerRemoved,
                            CleanupEvent::EmptyDirectorySynced => {
                                FaultPoint::ReconcileEmptyDirectorySynced
                            }
                            CleanupEvent::DirectoryRemoved => FaultPoint::ReconcileWorkspaceRemoved,
                            CleanupEvent::ParentSynced => FaultPoint::ReconcileParentSynced,
                        })
                    },
                )
                .map_err(directory_error)?;
            }
        }
    }
    Ok(counts)
}

fn validate_workspace(
    root: &ScratchRoot,
    directory: &Path,
    id: Uuid,
    context: IoContext,
    memory: &SharedMemoryBudget,
) -> Result<u64> {
    let governor = root.governor();
    let metadata = metadata_operation(governor, context, || fs::symlink_metadata(directory))?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(corrupt("external sort workspace identity changed"));
    }
    let mut iterator =
        GovernedDirectory::open(directory, governor, context, memory).map_err(directory_error)?;
    let mut entries = 0_u64;
    let mut owner = false;
    let mut temporary = false;
    let mut runs = 0_u64;
    while let Some(chunk) = iterator.next_batch().map_err(directory_error)? {
        for entry in chunk.entries() {
            entries = entries
                .checked_add(1)
                .ok_or_else(|| limit("external sort workspace entries overflow"))?;
            if entries > u64::from(root.limits().maximum_entries_per_workspace) {
                return Err(limit("external sort workspace entries exceed their limit"));
            }
            if !entry.file_type().is_file() || entry.file_type().is_symlink() {
                return Err(corrupt("external sort workspace contains a special entry"));
            }
            let name = entry
                .name()
                .to_str()
                .ok_or_else(|| corrupt("external sort workspace entry name is invalid"))?;
            match name {
                OWNER_FILE => {
                    if owner {
                        return Err(corrupt("external sort workspace repeats its owner marker"));
                    }
                    verify_owner(&directory.join(entry.name()), id, governor, context)?;
                    owner = true;
                }
                OWNER_TEMPORARY => {
                    if temporary {
                        return Err(corrupt("external sort workspace repeats owner temporary"));
                    }
                    let bytes = metadata_operation(governor, context, || {
                        fs::metadata(directory.join(entry.name())).map(|metadata| metadata.len())
                    })?;
                    if bytes > OWNER_BYTES as u64 {
                        return Err(corrupt("external sort owner temporary is oversized"));
                    }
                    temporary = true;
                }
                name if parse_run_name(name) => runs += 1,
                _ => {
                    return Err(corrupt("external sort workspace contains an unknown file"));
                }
            }
        }
    }
    if (owner && temporary) || (!owner && runs != 0) {
        return Err(corrupt(
            "external sort workspace publication state is invalid",
        ));
    }
    Ok(entries)
}

fn directory_error(mut error: cognivium_common::StableError) -> cognivium_common::StableError {
    if error.code == "IO_ERROR" {
        error.code = "EXTERNAL_SORT_IO".into();
        error.retryable = true;
    } else if error.code == "DIRECTORY_LIMIT" {
        error.code = "EXTERNAL_SORT_LIMIT".into();
    } else if error.code == "DIRECTORY_CLEANUP_INVALID" {
        error.code = "EXTERNAL_SORT_CORRUPT".into();
    }
    error
}

fn parse_workspace_name(name: &str) -> Result<Option<Uuid>> {
    let Some(encoded) = name.strip_prefix(WORKSPACE_PREFIX) else {
        return Ok(None);
    };
    let id = Uuid::parse_str(encoded)
        .map_err(|_| corrupt("external sort reserved workspace name is malformed"))?;
    if encoded != id.as_hyphenated().to_string() {
        return Err(corrupt(
            "external sort reserved workspace name is not canonical",
        ));
    }
    Ok(Some(id))
}

fn parse_run_name(name: &str) -> bool {
    let Some(number) = name
        .strip_prefix("run-")
        .and_then(|name| name.strip_suffix(".cgs"))
    else {
        return false;
    };
    number.len() == 20
        && number.bytes().all(|byte| byte.is_ascii_digit())
        && number.parse::<u64>().is_ok_and(|value| value != 0)
}

fn encode_owner(id: Uuid, plan: SortPlan) -> Result<[u8; OWNER_BYTES]> {
    let mut bytes = [0_u8; OWNER_BYTES];
    bytes[..8].copy_from_slice(OWNER_MAGIC);
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&0_u16.to_le_bytes());
    bytes[12..16].copy_from_slice(&0_u32.to_le_bytes());
    bytes[16..32].copy_from_slice(id.as_bytes());
    bytes[32..64].copy_from_slice(&plan.digest_bytes()?);
    let crc = checksum::hash(&bytes[..64]);
    bytes[64..].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

fn verify_owner(
    path: &Path,
    id: Uuid,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let before = metadata_operation(governor, context, || fs::symlink_metadata(path))?;
    if !before.file_type().is_file() || before.len() != OWNER_BYTES as u64 {
        return Err(corrupt("external sort owner marker shape is invalid"));
    }
    let file = metadata_operation(governor, context, || File::open(path))?;
    let after = metadata_operation(governor, context, || file.metadata())?;
    if !after.file_type().is_file() || after.len() != OWNER_BYTES as u64 {
        return Err(corrupt("external sort owner marker identity changed"));
    }
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    let mut bytes = [0_u8; OWNER_BYTES];
    reader.read_exact(&mut bytes).map_err(io_error)?;
    if &bytes[..8] != OWNER_MAGIC
        || u16::from_le_bytes(bytes[8..10].try_into().expect("fixed owner major")) != 1
        || u16::from_le_bytes(bytes[10..12].try_into().expect("fixed owner minor")) != 0
        || u32::from_le_bytes(bytes[12..16].try_into().expect("fixed owner flags")) != 0
        || &bytes[16..32] != id.as_bytes()
        || checksum::hash(&bytes[..64])
            != u32::from_le_bytes(bytes[64..].try_into().expect("fixed owner CRC"))
    {
        return Err(corrupt("external sort owner marker is corrupt"));
    }
    Ok(())
}

fn validate_root(root: &Path, governor: &DeviceIoGovernor) -> Result<()> {
    if root.as_os_str() == OsStr::new("") {
        return Err(invalid("external sort scratch root is empty"));
    }
    let metadata = metadata_operation(governor, IoContext::maintenance(), || {
        fs::symlink_metadata(root)
    })?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(invalid(
            "external sort scratch root must be an existing real directory",
        ));
    }
    Ok(())
}

pub(crate) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let directory = metadata_operation(governor, context, || File::open(path))?;
    metadata_operation(governor, context, || directory.sync_all())
}

#[cfg(test)]
mod tests {
    mod cleanup;
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    use cognivium_resource_governor::IoGovernorConfig;

    use super::*;
    use crate::{SortPolicy, SourceShape};

    fn root() -> (tempfile::TempDir, ScratchRoot, SharedMemoryBudget) {
        let directory = tempfile::Builder::new()
            .prefix(".cognivium-sort-namespace-test-")
            .tempdir_in(std::env::current_dir().unwrap())
            .unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let root = ScratchRoot::open(directory.path(), governor, ScratchLimits::default()).unwrap();
        (directory, root, SharedMemoryBudget::new(1024 * 1024))
    }

    fn plan() -> SortPlan {
        SortPlan::build(
            SourceShape {
                records: 1,
                key_bytes: 1,
                value_bytes: 1,
                maximum_key_bytes: 1,
                maximum_value_bytes: 1,
            },
            SortPolicy::default(),
        )
        .unwrap()
    }

    fn owned_workspace(root: &ScratchRoot, id: Uuid) -> PathBuf {
        let telemetry = ExternalSortIoTelemetry::new();
        let directory = root.create_workspace_directory(id, &telemetry).unwrap();
        sync_directory(root.root(), root.governor(), IoContext::maintenance()).unwrap();
        root.publish_owner(&directory, id, plan(), &telemetry)
            .unwrap();
        directory
    }

    #[test]
    fn reconciliation_removes_only_valid_reserved_workspaces() {
        let (directory, root, memory) = root();
        fs::write(directory.path().join("authority.db"), b"keep").unwrap();
        fs::write(
            directory
                .path()
                .join(OsString::from_vec(vec![0xff, b'd', b'b'])),
            b"keep-binary",
        )
        .unwrap();
        let first = owned_workspace(&root, Uuid::now_v7());
        let second = owned_workspace(&root, Uuid::now_v7());
        let report = root.reconcile(&memory).unwrap();
        assert_eq!(report.validation_passes, 1);
        assert_eq!(report.mutation_passes, 1);
        assert_eq!(report.validated_workspaces, 2);
        assert_eq!(report.validated_entries, 2);
        assert_eq!(report.removed_workspaces, 2);
        assert!(!first.exists());
        assert!(!second.exists());
        assert_eq!(
            fs::read(directory.path().join("authority.db")).unwrap(),
            b"keep"
        );
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn validation_failure_precedes_every_deletion() {
        let (_directory, root, memory) = root();
        let valid = owned_workspace(&root, Uuid::now_v7());
        let invalid = owned_workspace(&root, Uuid::now_v7());
        fs::write(invalid.join("unknown"), b"preserve").unwrap();
        assert_eq!(
            root.reconcile(&memory).unwrap_err().code,
            "EXTERNAL_SORT_CORRUPT"
        );
        assert!(valid.exists());
        assert!(invalid.exists());
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn corrupt_marker_and_reconcile_memory_pressure_preserve_namespace() {
        let (_directory, root, memory) = root();
        let workspace = owned_workspace(&root, Uuid::now_v7());
        let marker = workspace.join(OWNER_FILE);
        let mut bytes = fs::read(&marker).unwrap();
        bytes[32] ^= 0x80;
        fs::write(&marker, bytes).unwrap();
        assert_eq!(
            root.reconcile(&memory).unwrap_err().code,
            "EXTERNAL_SORT_CORRUPT"
        );
        assert!(workspace.exists());

        let insufficient = SharedMemoryBudget::new(RECONCILE_MEMORY_BYTES - 1);
        assert_eq!(
            root.reconcile(&insufficient).unwrap_err().code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert!(workspace.exists());
        assert_eq!(insufficient.usage().used, 0);
    }

    #[test]
    fn reserved_names_limits_and_exclusive_use_fail_closed() {
        let (directory, root, memory) = root();
        fs::create_dir(directory.path().join(format!("{WORKSPACE_PREFIX}invalid"))).unwrap();
        assert!(root.reconcile(&memory).is_err());
        fs::remove_dir(directory.path().join(format!("{WORKSPACE_PREFIX}invalid"))).unwrap();
        let permit = root.acquire().unwrap();
        assert!(permit.belongs_to(&root));
        assert_eq!(
            root.reconcile(&memory).unwrap_err().code,
            "EXTERNAL_SORT_BUSY"
        );
        drop(permit);
        assert_eq!(root.reconcile(&memory).unwrap().removed_workspaces, 0);
    }
}
