use std::{
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

use cognivium_backup_local::{
    BackupIo, BackupLimits, BackupManifest, BackupPlan, BackupVerification,
    seed_verified_snapshot_with_io, verify_with_manifest_and_governor,
};
use cognivium_common::{Digest, StableError};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_replication_api::{
    LineageId, PromotionAuthority, ReplicationPromotionChallenge, ReplicationPromotionRecord,
    ReplicationSeed, ReplicationSourceState, SourceId,
};
use cognivium_replication_local::InstalledGeneration;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, ResourceGovernor,
    stream_io::{metadata_operation, metadata_result_operation, read_exact, write_all},
};

use super::super::*;
use super::generation::ManagedGenerationRuntime;

#[derive(Debug)]
pub struct ManagedReplicaPromotionRequest<'a> {
    pub seed_backup_directory: PathBuf,
    pub target_database_directory: PathBuf,
    pub next_lineage_id: LineageId,
    pub next_source_id: SourceId,
    pub authority: &'a dyn PromotionAuthority,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ManagedReplicaPromotionReceipt {
    pub source_generation_digest: Digest,
    pub source_receiver_state_digest: Digest,
    pub promoted_head: u64,
    pub seed_manifest_digest: Digest,
    pub seed_files: usize,
    pub seed_bytes: u64,
    pub next_lineage_id: LineageId,
    pub next_source_id: SourceId,
    pub next_term: u64,
    pub challenge_digest: Digest,
    pub authorization_digest: Digest,
    pub promotion_record_digest: Digest,
    pub authority_id: cognivium_replication_api::PromotionAuthorityId,
    pub decision_id: cognivium_replication_api::PromotionDecisionId,
    pub fence_token: u64,
    pub seed_reused: bool,
    pub elapsed_millis: u64,
}

impl Database {
    pub fn promote_managed_replica(
        config: DatabaseConfig,
        request: ManagedReplicaPromotionRequest<'_>,
    ) -> Result<ManagedReplicaPromotionReceipt> {
        Self::promote_managed_replica_with_runtime(config, request, DatabaseRuntime::default())
    }

    pub fn promote_managed_replica_with_runtime(
        config: DatabaseConfig,
        request: ManagedReplicaPromotionRequest<'_>,
        runtime: DatabaseRuntime,
    ) -> Result<ManagedReplicaPromotionReceipt> {
        promote_inner(config, request, runtime)
    }
}

fn promote_inner(
    config: DatabaseConfig,
    request: ManagedReplicaPromotionRequest<'_>,
    runtime: DatabaseRuntime,
) -> Result<ManagedReplicaPromotionReceipt> {
    let started = Instant::now();
    if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
        return Err(Error::InvalidInput(
            "managed replica promotion requires ReadOnlyReplica source configuration".into(),
        ));
    }
    let paths = PromotionPaths::resolve(
        &config.data_dir,
        &request.seed_backup_directory,
        &request.target_database_directory,
    )?;
    let source_io =
        runtime.acquire_existing_directory(&paths.replica_root, &config.resources.io)?;
    let resources = ResourceGovernor::with_device_io(config.resources.clone(), source_io.clone())
        .map_err(resource_error)?;
    let generation_runtime = ManagedGenerationRuntime::new(
        &config.replication_generation,
        &resources,
        runtime.integrity_tree_registry(),
    )?;
    let store = generation_runtime.open_store(
        &paths.replica_root,
        source_io.clone(),
        config.replication,
    )?;
    let current = store.current().map_err(replication_error)?.ok_or_else(|| {
        Error::IncompatibleFormat("managed replica has no current generation".into())
    })?;
    let source_database =
        Database::open_managed_generation(config.clone(), runtime.clone(), &current, None, None)?;
    let source_verification = source_database.verify()?;
    if source_verification.commit_seq != current.manifest.receiver.installed_head {
        return Err(corrupt_message(
            "promotion source database head differs from receiver authority",
        ));
    }
    let (seed_manifest, seed_verification, seed_reused) = prepare_seed_backup(
        &source_database,
        &current,
        &paths.seed_backup,
        &runtime,
        &config,
    )?;
    drop(source_database);

    let stable = store
        .current()
        .map_err(replication_error)?
        .ok_or_else(|| corrupt_message("managed replica current disappeared during promotion"))?;
    if stable != current {
        return Err(Error::CodedConflict {
            code: "REPLICA_GENERATION_CHANGED".into(),
            message: "managed replica CURRENT changed during promotion".into(),
        });
    }
    let next_seed = ReplicationSeed {
        lineage_id: request.next_lineage_id,
        source_id: request.next_source_id,
        term: 1,
        base_commit_seq: current.manifest.receiver.installed_head,
        backup_manifest_digest: seed_verification.manifest_digest.clone(),
    };
    let challenge = ReplicationPromotionChallenge::new(
        current.manifest.generation_digest.clone(),
        current.manifest.receiver.clone(),
        next_seed.clone(),
    )
    .map_err(replication_error)?;
    let authorization = request
        .authority
        .authorize(&challenge)
        .map_err(replication_error)?;
    authorization
        .validate_binding(&challenge)
        .map_err(replication_error)?;
    let initial_source = ReplicationSourceState::from_seed(next_seed).map_err(replication_error)?;
    let record =
        ReplicationPromotionRecord::new(challenge.clone(), authorization.clone(), initial_source)
            .map_err(replication_error)?;

    let target_io = runtime.acquire_target_directory(&paths.target, &config.resources.io)?;
    let _target_lock = PromotionTargetLock::acquire(
        &paths.target,
        &target_io,
        config.replication.max_inventory_entries,
    )?;
    if path_exists(&paths.target, &target_io)? {
        return verify_existing_target(
            &paths.target,
            &config,
            runtime,
            &current,
            &seed_verification,
            &record,
            elapsed_millis(started),
        );
    }
    authorization
        .validate_at(&challenge, now_millis())
        .map_err(replication_error)?;
    let mut staging = PromotionStaging::create(&paths.target, &target_io)?;
    let backup_io = BackupIo::new(
        runtime.acquire_existing_directory(&paths.seed_backup, &config.resources.io)?,
        target_io.clone(),
        IoContext::bulk(),
    )
    .with_capacity_emergency_reserve_bytes(config.backup_capacity_emergency_reserve_bytes)
    .map_err(backup::backup_error)?;
    let copied = seed_verified_snapshot_with_io(
        &paths.seed_backup,
        staging.path(),
        &BackupLimits::default(),
        &backup_io,
    )
    .map_err(backup::backup_error)?;
    if copied != seed_manifest {
        return Err(corrupt_message(
            "promotion seed manifest changed while creating the writable target",
        ));
    }

    let mut target_config = config.clone();
    target_config.data_dir = staging.path().to_path_buf();
    target_config.access_mode = DatabaseAccessMode::ReadWrite;
    let target_database = Database::open_with_runtime(target_config, runtime)?;
    let status = target_database.initialize_promoted_replication_source(record.clone())?;
    let target_verification = target_database.verify()?;
    if target_verification.commit_seq != record.initial_source.exported_head
        || status.exported_head != record.initial_source.exported_head
        || status.seed_digest != record.initial_source.seed.canonical_digest()
    {
        return Err(corrupt_message(
            "promoted target verification differs from its source authority",
        ));
    }
    authorization
        .validate_at(&challenge, now_millis())
        .map_err(replication_error)?;
    let final_source = store.current().map_err(replication_error)?.ok_or_else(|| {
        corrupt_message("managed replica current disappeared before promotion publication")
    })?;
    if final_source != current {
        return Err(Error::CodedConflict {
            code: "REPLICA_GENERATION_CHANGED".into(),
            message: "managed replica CURRENT changed before promotion publication".into(),
        });
    }
    drop(target_database);
    staging.publish(&paths.target, &target_io)?;
    drop(store);

    Ok(receipt(
        &current,
        &seed_verification,
        seed_reused,
        &record,
        elapsed_millis(started),
    ))
}

fn prepare_seed_backup(
    database: &Database,
    current: &InstalledGeneration,
    output: &Path,
    runtime: &DatabaseRuntime,
    config: &DatabaseConfig,
) -> Result<(BackupManifest, BackupVerification, bool)> {
    let limits = BackupLimits::default();
    let existed = match fs::symlink_metadata(output) {
        Ok(metadata) => {
            if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
                return Err(Error::InvalidInput(
                    "promotion seed backup must be a real directory".into(),
                ));
            }
            true
        }
        Err(value) if value.kind() == std::io::ErrorKind::NotFound => false,
        Err(value) => return Err(value.into()),
    };
    if !existed {
        let output_io = runtime.acquire_target_directory(output, &config.resources.io)?;
        let _output_lock = PromotionTargetLock::acquire(
            output,
            &output_io,
            config.replication.max_inventory_entries,
        )?;
        if path_exists(output, &output_io)? {
            return Err(Error::CodedConflict {
                code: "REPLICATION_PROMOTION_SEED_EXISTS".into(),
                message: "promotion seed appeared while acquiring its publication lock".into(),
            });
        }
        let mut staging = PromotionStaging::create(output, &output_io)?;
        database.backup(staging.path())?;
        let stage_governor =
            runtime.acquire_existing_directory(staging.path(), &config.resources.io)?;
        let (stage_manifest, stage_verification) = verify_with_manifest_and_governor(
            staging.path(),
            &limits,
            &stage_governor,
            IoContext::bulk(),
        )
        .map_err(backup::backup_error)?;
        backup::validate_hook_trust_snapshot(&stage_manifest, config)?;
        database.with_physical_backup_plan(|physical| {
            verify_seed_plan(
                current,
                &stage_manifest,
                &stage_verification,
                &physical.plan,
                physical.commit_seq,
            )
        })?;
        staging.publish(output, &output_io)?;
    }
    let governor = runtime.acquire_existing_directory(output, &config.resources.io)?;
    let (manifest, verification) =
        verify_with_manifest_and_governor(output, &limits, &governor, IoContext::bulk())
            .map_err(backup::backup_error)?;
    backup::validate_hook_trust_snapshot(&manifest, config)?;
    database.with_physical_backup_plan(|physical| {
        verify_seed_plan(
            current,
            &manifest,
            &verification,
            &physical.plan,
            physical.commit_seq,
        )
    })?;
    Ok((manifest, verification, existed))
}

fn verify_seed_plan(
    current: &InstalledGeneration,
    manifest: &BackupManifest,
    verification: &BackupVerification,
    plan: &BackupPlan,
    commit_seq: u64,
) -> Result<()> {
    if commit_seq != current.manifest.receiver.installed_head
        || plan.sources().len() != manifest.files.len()
        || plan.hook_trust_snapshot_digest() != manifest.hook_trust_snapshot_digest.as_ref()
    {
        return Err(corrupt_message(
            "promotion seed inventory differs from the current backup plan",
        ));
    }
    for (name, source) in plan.sources() {
        let Some(file) = manifest.files.get(name) else {
            return Err(corrupt_message(
                "promotion seed is missing a current backup-plan member",
            ));
        };
        if file.bytes != source.bytes {
            return Err(corrupt_message(
                "promotion seed member length differs from the current backup plan",
            ));
        }
    }
    verify_seed_binding(current, manifest, verification)
}

fn verify_existing_target(
    target: &Path,
    source_config: &DatabaseConfig,
    runtime: DatabaseRuntime,
    current: &InstalledGeneration,
    seed: &BackupVerification,
    expected: &ReplicationPromotionRecord,
    elapsed_millis: u64,
) -> Result<ManagedReplicaPromotionReceipt> {
    let metadata = fs::symlink_metadata(target)?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(Error::CodedConflict {
            code: "REPLICATION_PROMOTION_TARGET_EXISTS".into(),
            message: "promotion target exists but is not a real directory".into(),
        });
    }
    for relative in [
        "FORMAT",
        "CURRENT",
        "replication/SOURCE.json",
        "replication/PROMOTION.json",
    ] {
        let member = target.join(relative);
        let Ok(metadata) = fs::symlink_metadata(&member) else {
            return Err(Error::CodedConflict {
                code: "REPLICATION_PROMOTION_TARGET_EXISTS".into(),
                message: "promotion target exists without a complete promoted-source marker".into(),
            });
        };
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Err(Error::CodedConflict {
                code: "REPLICATION_PROMOTION_TARGET_EXISTS".into(),
                message: "promotion target control member is not a real file".into(),
            });
        }
    }
    let mut target_config = source_config.clone();
    target_config.data_dir = target.to_path_buf();
    target_config.access_mode = DatabaseAccessMode::ReadWrite;
    let database = Database::open_with_runtime(target_config, runtime)?;
    let installed = database.replication_promotion_record()?;
    let verification = database.verify()?;
    let status = database.replication_source_status()?;
    if installed != *expected
        || verification.commit_seq < expected.initial_source.exported_head
        || status.exported_head < expected.initial_source.exported_head
        || status.exported_head > verification.commit_seq
        || status.lineage_id != expected.initial_source.seed.lineage_id
        || status.seed_base_commit_seq != expected.initial_source.seed.base_commit_seq
        || status.seed_digest != expected.initial_source.seed.canonical_digest()
    {
        return Err(Error::CodedConflict {
            code: "REPLICATION_PROMOTION_TARGET_EXISTS".into(),
            message: "existing promotion target does not match the requested decision".into(),
        });
    }
    drop(database);
    Ok(receipt(current, seed, true, expected, elapsed_millis))
}

fn verify_seed_binding(
    current: &InstalledGeneration,
    manifest: &BackupManifest,
    verification: &BackupVerification,
) -> Result<()> {
    if manifest.commit_seq != current.manifest.receiver.installed_head
        || verification.commit_seq != current.manifest.receiver.installed_head
    {
        return Err(Error::CodedConflict {
            code: "REPLICATION_PROMOTION_SEED_HEAD".into(),
            message: "promotion seed backup is not at the CURRENT receiver head".into(),
        });
    }
    for (name, backup_file) in &manifest.files {
        let relative = format!("database/{name}");
        let Some(generation_file) = current
            .manifest
            .files
            .iter()
            .find(|file| file.relative_path == relative)
        else {
            return Err(corrupt_message(
                "promotion seed contains a file absent from the source generation",
            ));
        };
        if generation_file.bytes != backup_file.bytes
            || generation_file.digest.algorithm != "blake3"
            || generation_file.digest.value != backup_file.blake3
        {
            return Err(corrupt_message(
                "promotion seed file differs from the source generation",
            ));
        }
    }
    Ok(())
}

#[derive(Debug)]
struct PromotionPaths {
    replica_root: PathBuf,
    seed_backup: PathBuf,
    target: PathBuf,
}

impl PromotionPaths {
    fn resolve(replica_root: &Path, seed_backup: &Path, target: &Path) -> Result<Self> {
        let replica_root = existing_real_directory(replica_root, "managed replica root")?;
        let seed_backup = normalized_target(seed_backup, "promotion seed backup")?;
        let target = normalized_target(target, "promoted database target")?;
        for (left, right) in [
            (&replica_root, &seed_backup),
            (&replica_root, &target),
            (&seed_backup, &target),
        ] {
            if left.starts_with(right) || right.starts_with(left) {
                return Err(Error::InvalidInput(
                    "promotion source, seed backup and target paths must not overlap".into(),
                ));
            }
        }
        Ok(Self {
            replica_root,
            seed_backup,
            target,
        })
    }
}

fn existing_real_directory(path: &Path, name: &str) -> Result<PathBuf> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(Error::InvalidInput(format!(
            "{name} must be an absolute UTF-8 path"
        )));
    }
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(Error::InvalidInput(format!(
            "{name} must be a real directory"
        )));
    }
    Ok(fs::canonicalize(path)?)
}

fn normalized_target(path: &Path, name: &str) -> Result<PathBuf> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(Error::InvalidInput(format!(
            "{name} must be an absolute UTF-8 path"
        )));
    }
    let file_name = path
        .file_name()
        .and_then(|value| value.to_str())
        .filter(|value| {
            !matches!(*value, "." | "..")
                && !value.is_empty()
                && !value.chars().any(char::is_control)
        })
        .ok_or_else(|| Error::InvalidInput(format!("{name} has no safe UTF-8 filename")))?;
    let parent = path
        .parent()
        .ok_or_else(|| Error::InvalidInput(format!("{name} has no parent")))?;
    Ok(existing_real_directory(parent, &format!("{name} parent"))?.join(file_name))
}

#[derive(Debug)]
struct PromotionStaging {
    workspace: PathBuf,
    payload: PathBuf,
    published: bool,
}

impl PromotionStaging {
    fn create(target: &Path, governor: &DeviceIoGovernor) -> Result<Self> {
        if path_exists(target, governor)? {
            return Err(Error::CodedConflict {
                code: "REPLICATION_PROMOTION_TARGET_EXISTS".into(),
                message: "promoted database target already exists".into(),
            });
        }
        let parent = target
            .parent()
            .ok_or_else(|| Error::InvalidInput("promotion target has no parent".into()))?;
        let name = target
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| Error::InvalidInput("promotion target filename is invalid".into()))?;
        let workspace = parent.join(format!(
            ".{name}.cognivium-promotion-{}",
            uuid::Uuid::now_v7()
        ));
        if path_exists(&workspace, governor)? {
            return Err(Error::Conflict(
                "promotion staging identity already exists".into(),
            ));
        }
        metadata_operation(governor, IoContext::maintenance(), || {
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&workspace)
        })
        .map_err(resource_error)?;
        let marker_path = workspace.join(PROMOTION_WORKSPACE_MARKER);
        let marker = workspace_marker(name);
        let mut marker_file = metadata_result_operation(governor, IoContext::maintenance(), || {
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            options
                .open(&marker_path)
                .map_err(|value| StableError::new("REPLICATION_IO", value.to_string()))
        })
        .map_err(replication_error)?;
        write_all(
            &mut marker_file,
            &marker,
            governor,
            IoContext::maintenance(),
        )
        .map_err(resource_error)?;
        metadata_operation(governor, IoContext::maintenance(), || {
            marker_file.sync_all()?;
            fs::File::open(&workspace)?.sync_all()?;
            fs::File::open(parent)?.sync_all()
        })
        .map_err(resource_error)?;
        let payload = workspace.join("database");
        Ok(Self {
            workspace,
            payload,
            published: false,
        })
    }

    fn path(&self) -> &Path {
        &self.payload
    }

    fn publish(&mut self, target: &Path, governor: &DeviceIoGovernor) -> Result<()> {
        let parent = target
            .parent()
            .ok_or_else(|| Error::InvalidInput("promotion target has no parent".into()))?;
        let installed = metadata_result_operation(governor, IoContext::maintenance(), || {
            match rustix::fs::renameat_with(
                rustix::fs::CWD,
                &self.payload,
                rustix::fs::CWD,
                target,
                rustix::fs::RenameFlags::NOREPLACE,
            ) {
                Ok(()) => Ok(true),
                Err(rustix::io::Errno::EXIST | rustix::io::Errno::NOTEMPTY) => Ok(false),
                Err(value) => Err(StableError::new(
                    "REPLICATION_IO",
                    std::io::Error::from_raw_os_error(value.raw_os_error()).to_string(),
                )),
            }
        })
        .map_err(replication_error)?;
        if !installed {
            return Err(Error::CodedConflict {
                code: "REPLICATION_PROMOTION_TARGET_EXISTS".into(),
                message: "promoted database target appeared during publication".into(),
            });
        }
        self.published = true;
        metadata_operation(governor, IoContext::maintenance(), || {
            fs::File::open(parent)?.sync_all()
        })
        .map_err(resource_error)
        .map_err(|value| Error::CodedConflict {
            code: "REPLICATION_PROMOTION_PUBLICATION_UNCERTAIN".into(),
            message: format!(
                "promoted target rename succeeded but parent sync failed; verify target before retry: {value}"
            ),
        })?;
        let _ = metadata_operation(governor, IoContext::maintenance(), || {
            fs::remove_dir_all(&self.workspace)?;
            fs::File::open(parent)?.sync_all()
        });
        Ok(())
    }
}

impl Drop for PromotionStaging {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_dir_all(&self.workspace);
        }
    }
}

const PROMOTION_WORKSPACE_MARKER: &str = "PROMOTION-WORKSPACE";

#[derive(Debug)]
struct PromotionTargetLock {
    _lock: OwnedFileLock,
}

impl PromotionTargetLock {
    fn acquire(target: &Path, governor: &DeviceIoGovernor, maximum_entries: usize) -> Result<Self> {
        let parent = target
            .parent()
            .ok_or_else(|| Error::InvalidInput("promotion target has no parent".into()))?;
        let name = target
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| Error::InvalidInput("promotion target filename is invalid".into()))?;
        let path = parent.join(format!(".{name}.cognivium-promotion.lock"));
        let existed = path_exists(&path, governor)?;
        let file = metadata_result_operation(governor, IoContext::maintenance(), || {
            let descriptor = rustix::fs::openat(
                rustix::fs::CWD,
                &path,
                rustix::fs::OFlags::RDWR
                    | rustix::fs::OFlags::CREATE
                    | rustix::fs::OFlags::CLOEXEC
                    | rustix::fs::OFlags::NOFOLLOW,
                rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            )
            .map_err(|value| {
                StableError::new(
                    "REPLICATION_IO",
                    std::io::Error::from_raw_os_error(value.raw_os_error()).to_string(),
                )
            })?;
            let file = fs::File::from(descriptor);
            if !file
                .metadata()
                .map_err(|value| StableError::new("REPLICATION_IO", value.to_string()))?
                .is_file()
            {
                return Err(StableError::new(
                    "REPLICATION_PACKAGE_CORRUPT",
                    "promotion target lock is not a regular file",
                ));
            }
            Ok(file)
        })
        .map_err(replication_error)?;
        let lock = match OwnedFileLock::try_acquire(file, FileLockMode::Exclusive) {
            Ok(lock) => lock,
            Err(fs::TryLockError::WouldBlock) => {
                return Err(Error::CodedConflict {
                    code: "REPLICATION_PROMOTION_ALREADY_RUNNING".into(),
                    message: "another promotion is already building this target".into(),
                });
            }
            Err(fs::TryLockError::Error(value)) => return Err(value.into()),
        };
        let owner = Self { _lock: lock };
        validate_lock_identity(&path, owner._lock.as_file())?;
        if !existed {
            metadata_operation(governor, IoContext::maintenance(), || {
                fs::File::open(parent)?.sync_all()
            })
            .map_err(resource_error)?;
        }
        reconcile_promotion_workspaces(target, governor, maximum_entries)?;
        Ok(owner)
    }
}

#[cfg(unix)]
fn validate_lock_identity(path: &Path, file: &fs::File) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let handle = file.metadata()?;
    let named = fs::symlink_metadata(path)?;
    if !named.file_type().is_file()
        || named.file_type().is_symlink()
        || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
    {
        return Err(corrupt_message(
            "promotion target lock identity changed while opening",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_lock_identity(path: &Path, file: &fs::File) -> Result<()> {
    let handle = file.metadata()?;
    let named = fs::symlink_metadata(path)?;
    if !handle.is_file() || !named.file_type().is_file() || named.file_type().is_symlink() {
        return Err(corrupt_message(
            "promotion target lock identity changed while opening",
        ));
    }
    Ok(())
}

fn reconcile_promotion_workspaces(
    target: &Path,
    governor: &DeviceIoGovernor,
    maximum_entries: usize,
) -> Result<()> {
    let parent = target
        .parent()
        .ok_or_else(|| Error::InvalidInput("promotion target has no parent".into()))?;
    let name = target
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| Error::InvalidInput("promotion target filename is invalid".into()))?;
    let prefix = format!(".{name}.cognivium-promotion-");
    let mut workspaces = metadata_result_operation(governor, IoContext::maintenance(), || {
        let mut values = Vec::new();
        for entry in fs::read_dir(parent)
            .map_err(|value| StableError::new("REPLICATION_IO", value.to_string()))?
        {
            let entry =
                entry.map_err(|value| StableError::new("REPLICATION_IO", value.to_string()))?;
            let Some(entry_name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if entry_name.starts_with(&prefix) {
                values.push(entry.path());
                if values.len() > maximum_entries {
                    return Err(StableError::new(
                        "REPLICATION_INVENTORY_LIMIT",
                        "promotion workspace inventory exceeds its configured limit",
                    ));
                }
            }
        }
        Ok(values)
    })
    .map_err(replication_error)?;
    workspaces.sort();
    let expected_marker = workspace_marker(name);
    for workspace in workspaces {
        let metadata = fs::symlink_metadata(&workspace)?;
        if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
            return Err(corrupt_message(
                "promotion workspace is not a real directory",
            ));
        }
        let mut entries = fs::read_dir(&workspace)?.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(fs::DirEntry::file_name);
        if entries.is_empty() {
            fs::remove_dir(&workspace)?;
            continue;
        }
        for entry in &entries {
            let entry_name = entry.file_name();
            let valid = entry_name == PROMOTION_WORKSPACE_MARKER
                || (entry_name == "database"
                    && entry.file_type()?.is_dir()
                    && !entry.file_type()?.is_symlink());
            if !valid {
                return Err(corrupt_message(
                    "promotion workspace contains an unknown or special entry",
                ));
            }
        }
        let marker = workspace.join(PROMOTION_WORKSPACE_MARKER);
        let marker_metadata = fs::symlink_metadata(&marker)?;
        if !marker_metadata.file_type().is_file()
            || marker_metadata.file_type().is_symlink()
            || marker_metadata.len() != expected_marker.len() as u64
        {
            return Err(corrupt_message(
                "promotion workspace owner marker is invalid",
            ));
        }
        let mut marker_file = metadata_result_operation(governor, IoContext::maintenance(), || {
            let descriptor = rustix::fs::openat(
                rustix::fs::CWD,
                &marker,
                rustix::fs::OFlags::RDONLY
                    | rustix::fs::OFlags::CLOEXEC
                    | rustix::fs::OFlags::NOFOLLOW,
                rustix::fs::Mode::empty(),
            )
            .map_err(|value| {
                StableError::new(
                    "REPLICATION_IO",
                    std::io::Error::from_raw_os_error(value.raw_os_error()).to_string(),
                )
            })?;
            Ok(fs::File::from(descriptor))
        })
        .map_err(replication_error)?;
        let mut marker_bytes = vec![0_u8; expected_marker.len()];
        read_exact(
            &mut marker_file,
            &mut marker_bytes,
            governor,
            IoContext::maintenance(),
        )
        .map_err(resource_error)?;
        if marker_bytes != expected_marker {
            return Err(corrupt_message(
                "promotion workspace owner marker is invalid",
            ));
        }
        metadata_operation(governor, IoContext::maintenance(), || {
            fs::remove_dir_all(&workspace)
        })
        .map_err(resource_error)?;
    }
    metadata_operation(governor, IoContext::maintenance(), || {
        fs::File::open(parent)?.sync_all()
    })
    .map_err(resource_error)
}

fn workspace_marker(target_name: &str) -> Vec<u8> {
    format!("cognivium-promotion-workspace\nformat=1\ntarget={target_name}\n").into_bytes()
}

fn path_exists(path: &Path, governor: &DeviceIoGovernor) -> Result<bool> {
    metadata_result_operation(
        governor,
        IoContext::maintenance(),
        || match fs::symlink_metadata(path) {
            Ok(_) => Ok(true),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(value) => Err(StableError::new("REPLICATION_IO", value.to_string())),
        },
    )
    .map_err(replication_error)
}

fn receipt(
    current: &InstalledGeneration,
    seed: &BackupVerification,
    seed_reused: bool,
    record: &ReplicationPromotionRecord,
    elapsed_millis: u64,
) -> ManagedReplicaPromotionReceipt {
    ManagedReplicaPromotionReceipt {
        source_generation_digest: current.manifest.generation_digest.clone(),
        source_receiver_state_digest: current.manifest.receiver_state_digest.clone(),
        promoted_head: current.manifest.receiver.installed_head,
        seed_manifest_digest: seed.manifest_digest.clone(),
        seed_files: seed.files,
        seed_bytes: seed.bytes,
        next_lineage_id: record.challenge.next_seed.lineage_id.clone(),
        next_source_id: record.challenge.next_seed.source_id.clone(),
        next_term: record.challenge.next_seed.term,
        challenge_digest: record.challenge_digest.clone(),
        authorization_digest: record.authorization_digest.clone(),
        promotion_record_digest: record.record_digest.clone(),
        authority_id: record.authorization.authority_id.clone(),
        decision_id: record.authorization.decision_id.clone(),
        fence_token: record.authorization.fence_token,
        seed_reused,
        elapsed_millis,
    }
}

fn elapsed_millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_resource_governor::IoGovernorConfig;

    fn persistent_directory() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::current_dir().expect("current directory")).unwrap()
    }

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
    }

    #[test]
    fn target_lock_serializes_and_reclaims_only_bound_crash_workspace() {
        let parent = persistent_directory();
        let target = parent.path().join("promoted-primary");
        let governor = governor();
        let workspace = {
            let lock = PromotionTargetLock::acquire(&target, &governor, 32).unwrap();
            let staging = PromotionStaging::create(&target, &governor).unwrap();
            fs::create_dir(staging.path()).unwrap();
            fs::write(staging.path().join("partial"), b"partial").unwrap();
            let workspace = staging.workspace.clone();
            assert!(matches!(
                PromotionTargetLock::acquire(&target, &governor, 32),
                Err(Error::CodedConflict { ref code, .. })
                    if code == "REPLICATION_PROMOTION_ALREADY_RUNNING"
            ));
            std::mem::forget(staging);
            drop(lock);
            workspace
        };
        assert!(workspace.is_dir());
        let recovered = PromotionTargetLock::acquire(&target, &governor, 32).unwrap();
        assert!(!workspace.exists());
        drop(recovered);
    }

    #[test]
    fn target_lock_rejects_unowned_matching_workspace_without_deleting_it() {
        let parent = persistent_directory();
        let target = parent.path().join("promoted-primary");
        let unknown = parent
            .path()
            .join(".promoted-primary.cognivium-promotion-attacker");
        fs::create_dir(&unknown).unwrap();
        fs::write(unknown.join(PROMOTION_WORKSPACE_MARKER), b"wrong-owner").unwrap();
        let error = PromotionTargetLock::acquire(&target, &governor(), 32).unwrap_err();
        assert!(matches!(error, Error::Corruption { .. }));
        assert!(unknown.is_dir());
    }
}
