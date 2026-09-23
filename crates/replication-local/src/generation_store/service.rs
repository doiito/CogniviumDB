use std::{
    collections::BTreeSet,
    fs::{self, File, TryLockError},
    io::{Seek, SeekFrom},
    path::{Path, PathBuf},
};

use cognivium_common::{Digest, Result};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use super::lock::ReplicaRootReadLease;
use super::{
    FORMAT_CONTENT, FORMAT_FILE, GENERATIONS_DIRECTORY, InstalledGeneration, SERVICE_LOCK_FILE,
    STAGING_DIRECTORY, current_generation, current_generation_name, load_generation,
    load_generation_manifest, validate_exact_file, validate_root_layout,
    validated_generation_entries,
};
use crate::{
    GenerationIntegrityRuntime, LocalReplicationConfig, corrupt, error, faults::ScrubHooks, io,
};

/// Exclusive online-service authority with read-only access to immutable generations.
#[derive(Debug)]
pub struct LocalGenerationReader {
    pub(super) root: PathBuf,
    pub(super) generations: PathBuf,
    pub(super) governor: DeviceIoGovernor,
    pub(super) context: IoContext,
    pub(super) config: LocalReplicationConfig,
    pub(super) integrity_runtime: Option<GenerationIntegrityRuntime>,
    pub(super) scrub_hooks: ScrubHooks,
    _lock: ReaderLease,
}

#[derive(Debug, Clone, Copy)]
enum ReaderMode {
    OnlineService,
    Verification,
}

#[derive(Debug)]
enum ReaderLease {
    OnlineService { _lock: ReplicaServiceLock },
    Verification { _lock: ReplicaRootReadLease },
}

impl LocalGenerationReader {
    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        Self::open_inner(
            root,
            governor,
            config,
            None,
            ScrubHooks::default(),
            ReaderMode::OnlineService,
        )
    }

    pub fn open_with_integrity(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: GenerationIntegrityRuntime,
    ) -> Result<Self> {
        Self::open_inner(
            root,
            governor,
            config,
            Some(integrity_runtime),
            ScrubHooks::default(),
            ReaderMode::OnlineService,
        )
    }

    /// Pins an existing managed root without creating or modifying any lock.
    /// This mode blocks concurrent installers for the duration of verification.
    pub fn open_verification(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        Self::open_inner(
            root,
            governor,
            config,
            None,
            ScrubHooks::default(),
            ReaderMode::Verification,
        )
    }

    pub fn open_verification_with_integrity(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: GenerationIntegrityRuntime,
    ) -> Result<Self> {
        Self::open_inner(
            root,
            governor,
            config,
            Some(integrity_runtime),
            ScrubHooks::default(),
            ReaderMode::Verification,
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_integrity_and_scrub_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: GenerationIntegrityRuntime,
        controller: crate::ScrubFaultController,
    ) -> Result<Self> {
        Self::open_inner(
            root,
            governor,
            config,
            Some(integrity_runtime),
            ScrubHooks { controller },
            ReaderMode::OnlineService,
        )
    }

    fn open_inner(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: Option<GenerationIntegrityRuntime>,
        scrub_hooks: ScrubHooks,
        mode: ReaderMode,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        validate_exact_file(
            &root.join(FORMAT_FILE),
            FORMAT_CONTENT,
            config.max_control_bytes,
            &governor,
            context,
        )?;
        let generations = root.join(GENERATIONS_DIRECTORY);
        let staging = root.join(STAGING_DIRECTORY);
        io::require_real_directory(&generations, &governor, context)?;
        io::require_real_directory(&staging, &governor, context)?;
        let lock = match mode {
            ReaderMode::OnlineService => ReaderLease::OnlineService {
                _lock: ReplicaServiceLock::acquire(&root, &governor, context)?,
            },
            ReaderMode::Verification => ReaderLease::Verification {
                _lock: ReplicaRootReadLease::acquire(&root, &governor, context)?,
            },
        };
        validate_root_layout(&root, &generations, &staging, &governor, context, config)?;
        Ok(Self {
            root,
            generations,
            governor,
            context,
            config,
            integrity_runtime,
            scrub_hooks,
            _lock: lock,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn current(&self) -> Result<Option<InstalledGeneration>> {
        current_generation(
            &self.root,
            &self.generations,
            &self.governor,
            self.context,
            self.config,
            self.integrity_runtime.as_ref(),
        )
    }

    /// Reads only the bounded atomic CURRENT pointer. The returned name is
    /// syntactically validated but its generation is not opened or hashed.
    pub fn current_name(&self) -> Result<Option<String>> {
        current_generation_name(&self.root, &self.governor, self.context, self.config)
    }

    /// Loads and validates the Manifest for one explicitly named immutable
    /// generation while retaining this reader's root lease.
    pub fn generation_manifest(&self, name: &str) -> Result<crate::ReplicaGenerationManifest> {
        load_generation_manifest(
            &self.generations,
            name,
            &self.governor,
            self.context,
            self.config,
        )
        .map(|installed| installed.manifest)
    }

    /// Returns the authenticated forward chain after `active_digest` through
    /// CURRENT. CURRENT receives a full content proof; intermediate ancestors
    /// receive bounded manifest proofs. An empty chain means CURRENT is active.
    pub fn chain_after(&self, active_digest: &Digest) -> Result<Vec<InstalledGeneration>> {
        let Some(current_name) = self.current_name()? else {
            return Err(corrupt("managed replica current is absent"));
        };
        let current = load_generation(
            &self.generations,
            &current_name,
            &self.governor,
            self.context,
            self.config,
            self.integrity_runtime.as_ref(),
        )?;
        if &current.manifest.generation_digest == active_digest {
            return Ok(Vec::new());
        }

        let mut names = validated_generation_entries(
            &self.generations,
            &self.governor,
            self.context,
            self.config,
        )?;
        names.sort_by(|left, right| left.0.cmp(&right.0));

        let mut reverse = vec![current];
        let mut visited = BTreeSet::new();
        visited.insert(reverse[0].manifest.generation_digest.value.clone());
        loop {
            let generation = reverse
                .last()
                .ok_or_else(|| corrupt("replica transition chain is empty"))?;
            let Some(parent) = generation.manifest.parent_generation_digest.as_ref() else {
                return Err(error(
                    "REPLICA_GENERATION_TRANSITION",
                    "current generation does not descend from the active generation",
                ));
            };
            if parent == active_digest {
                break;
            }
            if !visited.insert(parent.value.clone()) {
                return Err(corrupt("replica generation parent chain contains a cycle"));
            }
            let suffix = format!("-{}", &parent.value[..16]);
            let mut matched = None;
            for (name, _, _) in names.iter().filter(|(name, _, _)| name.ends_with(&suffix)) {
                let candidate = load_generation_manifest(
                    &self.generations,
                    name,
                    &self.governor,
                    self.context,
                    self.config,
                )?;
                if candidate.manifest.generation_digest == *parent {
                    if matched.is_some() {
                        return Err(corrupt(
                            "replica generation namespace contains a duplicate digest",
                        ));
                    }
                    matched = Some(candidate);
                }
            }
            reverse.push(matched.ok_or_else(|| {
                error(
                    "REPLICA_GENERATION_TRANSITION",
                    "replica generation parent is missing from the managed root",
                )
            })?);
            if reverse.len() > self.config.max_inventory_entries {
                return Err(error(
                    "REPLICATION_INVENTORY_LIMIT",
                    "replica transition chain exceeds its configured bound",
                ));
            }
        }
        reverse.reverse();
        Ok(reverse)
    }
}

#[derive(Debug)]
struct ReplicaServiceLock {
    // Never unlink: all service processes must contend on the same inode.
    _lock: OwnedFileLock,
}

impl ReplicaServiceLock {
    fn acquire(root: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<Self> {
        let path = root.join(SERVICE_LOCK_FILE);
        match fs::symlink_metadata(&path) {
            Ok(metadata)
                if !metadata.file_type().is_file() || metadata.file_type().is_symlink() =>
            {
                return Err(corrupt("replica service lock is not a real regular file"));
            }
            Err(value) if value.kind() != std::io::ErrorKind::NotFound => {
                return Err(crate::io_error(value));
            }
            _ => {}
        }
        let existed = path.exists();
        let file = io::open_lock_file(&path, governor, context)?;
        let lock = match OwnedFileLock::try_acquire(file, FileLockMode::Exclusive) {
            Ok(lock) => lock,
            Err(TryLockError::WouldBlock) => {
                return Err(error(
                    "REPLICA_SERVICE_ALREADY_OPEN",
                    "replica root is already held by another online service",
                ));
            }
            Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
        };
        let mut owner = Self { _lock: lock };
        validate_identity(&path, owner._lock.as_file())?;
        io::truncate_file(owner._lock.as_file(), governor, context)?;
        owner
            ._lock
            .as_file_mut()
            .seek(SeekFrom::Start(0))
            .map_err(crate::io_error)?;
        io::write_bytes(
            owner._lock.as_file_mut(),
            format!("{}\n", std::process::id()).as_bytes(),
            governor,
            context,
        )?;
        io::sync_file(owner._lock.as_file(), governor, context)?;
        if !existed {
            io::sync_directory(root, governor, context)?;
        }
        Ok(owner)
    }
}

#[cfg(unix)]
fn validate_identity(path: &Path, file: &File) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let handle = file.metadata().map_err(crate::io_error)?;
    let named = fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !named.file_type().is_file()
        || named.file_type().is_symlink()
        || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
    {
        return Err(corrupt(
            "replica service lock identity changed while opening",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_identity(path: &Path, _file: &File) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt(
            "replica service lock identity changed while opening",
        ));
    }
    Ok(())
}
