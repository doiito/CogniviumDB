//! Short-lived encrypted owners over resources held by LocalStorage.

mod automatic;
mod automatic_compaction;
pub(crate) mod backup_snapshot;
mod compaction;
mod explicit;
mod history;
mod reclaim;

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, MutexGuard};

use cognivium_common::publication::{PublicationPhase, RecoveryStatus};
use cognivium_common::{Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::KeyProvider;

use crate::encrypted_manifest::EncryptedManifest;
use crate::encrypted_manifest::files::{
    DetachedEncryptedManifestFiles, EncryptedManifestFiles, EncryptedOwnerDependencies,
    ReencryptionPreparation, SemanticReaders,
};
use crate::encrypted_manifest::root::TrustedEncryptedRoot;
use cognivium_types::CommitSeq;

use crate::{
    BackupFiles, LocalStorage, StorageKeyDependencySnapshot, StorageReencryptionProgress, corrupt,
    limit, publication_faults::FaultPoint,
};

#[derive(Debug)]
struct OwnedRoot {
    database_id: [u8; 16],
    security_domain: [u8; 16],
    active_key_id: String,
    historical_key_ids: Vec<String>,
}

impl OwnedRoot {
    fn from_trusted(root: TrustedEncryptedRoot<'_>) -> Result<Self> {
        root.validate()?;
        Ok(Self {
            database_id: root.database_id,
            security_domain: root.security_domain,
            active_key_id: root.active_key_id.to_owned(),
            historical_key_ids: root
                .historical_key_ids
                .iter()
                .map(|key| (*key).to_owned())
                .collect(),
        })
    }
}

pub(crate) struct EncryptedRuntime {
    database_dir: PathBuf,
    root: OwnedRoot,
    provider: Arc<dyn KeyProvider>,
    memory: SharedMemoryBudget,
    owner: Option<DetachedEncryptedManifestFiles>,
    pub(crate) manifest: EncryptedManifest,
    backup: Option<BackupFiles>,
    physical_metrics: Arc<crate::physical_metrics::PhysicalMetrics>,
}

impl fmt::Debug for EncryptedRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedRuntime")
            .field("database_dir", &self.database_dir)
            .field("generation", &self.manifest.generation)
            .field("recovery", &self.recovery_status())
            .finish_non_exhaustive()
    }
}

impl EncryptedRuntime {
    pub(crate) fn new(
        database_dir: PathBuf,
        root: TrustedEncryptedRoot<'_>,
        provider: Arc<dyn KeyProvider>,
        memory: SharedMemoryBudget,
        owner: DetachedEncryptedManifestFiles,
        manifest: EncryptedManifest,
        backup: BackupFiles,
    ) -> Result<Self> {
        let physical_metrics = owner.physical_metrics();
        Ok(Self {
            database_dir,
            root: OwnedRoot::from_trusted(root)?,
            provider,
            memory,
            owner: Some(owner),
            manifest,
            backup: Some(backup),
            physical_metrics,
        })
    }

    pub(crate) fn recovery_status(&self) -> RecoveryStatus {
        self.owner.as_ref().map_or(
            RecoveryStatus {
                recovery_required: true,
                first_failed_phase: Some(PublicationPhase::MemoryInstall),
            },
            DetachedEncryptedManifestFiles::recovery_status,
        )
    }

    pub(crate) fn invalidate_backup(&mut self, manifest: EncryptedManifest) {
        self.manifest = manifest;
        self.backup = None;
    }

    pub(crate) fn backup_files(&mut self, storage: &LocalStorage) -> Result<BackupFiles> {
        if self.recovery_status().recovery_required {
            return Err(StableError::new(
                "STORAGE_RECOVERY_REQUIRED",
                "encrypted Storage backup requires authenticated reopen",
            ));
        }
        if let Some(files) = &self.backup {
            return Ok(files.clone());
        }
        let files = self.with_owner(storage, |owner, manifest| owner.backup_inventory(manifest))?;
        self.backup = Some(files.clone());
        Ok(files)
    }

    pub(crate) fn with_owner<T>(
        &mut self,
        storage: &LocalStorage,
        operation: impl FnOnce(&mut EncryptedManifestFiles<'_>, &EncryptedManifest) -> Result<T>,
    ) -> Result<T> {
        let historical: Vec<&str> = self
            .root
            .historical_key_ids
            .iter()
            .map(String::as_str)
            .collect();
        let root = TrustedEncryptedRoot {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            active_key_id: &self.root.active_key_id,
            historical_key_ids: &historical,
        };
        let mut owner = EncryptedManifestFiles::rebind(
            EncryptedOwnerDependencies {
                database_dir: &self.database_dir,
                config: &storage.config,
                readers: SemanticReaders {
                    cache: &storage.row_group_cache,
                    codecs: &storage.column_codecs,
                },
                governor: &storage.device_io,
                memory: &self.memory,
                provider: self.provider.as_ref(),
                root,
            },
            &mut self.owner,
        )?;
        let handoff = self.physical_metrics.handoff();
        let result = operation(&mut owner, &self.manifest);
        self.owner = Some(owner.detach().map_err(|_| {
            StableError::new(
                "STORAGE_RECOVERY_REQUIRED",
                "encrypted Storage owner lost its authenticated state",
            )
        })?);
        handoff.complete();
        result
    }
}

impl LocalStorage {
    pub(crate) fn lock_encrypted_runtime(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, EncryptedRuntime>> {
        self.encrypted_runtime
            .as_ref()
            .ok_or_else(incomplete)?
            .try_lock()
            .map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => crate::transaction::maintenance_busy(),
                std::sync::TryLockError::Poisoned(_) => {
                    StableError::new("LOCK_POISONED", "encrypted Storage runtime lock poisoned")
                }
            })
    }

    /// Authenticates the selected encrypted Control and reports only bounded
    /// historical-key counts. No payload bytes are read or decrypted.
    pub fn encrypted_key_dependency_snapshot(&self) -> Result<StorageKeyDependencySnapshot> {
        if !self.encrypted {
            return Err(StableError::new(
                "STORAGE_ENCRYPTION_REQUIRED",
                "Storage key dependency audit requires an encrypted owner",
            ));
        }
        if self.read_only {
            return self.encrypted_key_dependencies.ok_or_else(|| {
                corrupt("encrypted read-only Storage key dependencies are unavailable")
            });
        }
        self.require_writable()?;
        let _maintenance = self.lock_maintenance()?;
        let previous = self.read_state()?.file_view.manifest.clone();
        let mut runtime = self.lock_encrypted_runtime()?;
        if runtime.manifest.logical != previous {
            return Err(corrupt(
                "encrypted Storage physical and logical views differ",
            ));
        }
        runtime.with_owner(self, |owner, physical| {
            owner.key_dependency_snapshot(physical)
        })
    }

    /// The caller holds the maintenance lock throughout inventory creation.
    pub(crate) fn encrypted_backup_files(&self) -> Result<BackupFiles> {
        if let Some(runtime) = &self.encrypted_runtime {
            let _ = runtime;
            return self.lock_encrypted_runtime()?.backup_files(self);
        }
        self.encrypted_backup
            .clone()
            .ok_or_else(|| corrupt("encrypted Storage backup inventory is unavailable"))
    }

    /// Explicit reencryption waits for an existing backup lease without
    /// holding State or the encrypted format owner during that wait.
    fn lock_reencryption_maintenance(&self) -> Result<MutexGuard<'_, ()>> {
        self.ensure_write_healthy()?;
        let guard = self
            .maintenance
            .lock()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage maintenance lock poisoned"))?;
        self.ensure_write_healthy()?;
        if self.prepared_gate.is_held() {
            return Err(crate::transaction::pending());
        }
        Ok(guard)
    }

    /// Re-encrypts at most one active encrypted Storage file with the trusted
    /// active key. The caller cannot select identities, paths or key IDs.
    pub fn reencrypt_next_storage_file(&self) -> Result<StorageReencryptionProgress> {
        self.require_writable()?;
        if !self.encrypted {
            return Err(StableError::new(
                "STORAGE_ENCRYPTION_REQUIRED",
                "Storage reencryption requires an encrypted writable owner",
            ));
        }
        let _maintenance = self.lock_reencryption_maintenance()?;
        let _context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let previous = self.read_state()?.file_view.manifest.clone();
        let mut runtime = self.lock_encrypted_runtime()?;
        if runtime.manifest.logical != previous {
            return Err(corrupt(
                "encrypted Storage physical and logical views differ",
            ));
        }
        let outcome = runtime.with_owner(self, |owner, physical| {
            let prepared = owner.prepare_next_reencryption(physical)?;
            let ReencryptionPreparation::Publish {
                file_reencrypted,
                remaining_historical_files,
                ..
            } = &prepared
            else {
                let ReencryptionPreparation::Complete { generation } = prepared else {
                    unreachable!();
                };
                return Ok(ReencryptionOutcome::Complete(StorageReencryptionProgress {
                    generation,
                    manifest_advanced: false,
                    file_reencrypted: false,
                    remaining_historical_files: 0,
                    retirement_ready: self
                        .encrypted_physical
                        .as_ref()
                        .ok_or_else(incomplete)?
                        .key_owners
                        .snapshot()?
                        .0
                        == 0,
                }));
            };
            let file_reencrypted = *file_reencrypted;
            let remaining_historical_files = *remaining_historical_files;
            // The candidate now has a durable create-new name. Any later
            // failure fences this process until authenticated reopen.
            let mut publication = self
                .publication_fence
                .begin_io(PublicationPhase::DataWrite)?;
            self.publication_hooks
                .hit(FaultPoint::EncryptedReencryptionPrepared)?;
            if self.read_state()?.file_view.manifest != previous {
                return Err(corrupt(
                    "encrypted Storage state changed during reencryption",
                ));
            }
            publication.at(PublicationPhase::PointerReplace);
            let published = owner.publish_prepared_reencryption(physical, prepared)?;
            self.publication_hooks.hit(FaultPoint::BeforeInstall)?;
            let mut state = self
                .state
                .write()
                .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
            if state.file_view.manifest != previous {
                return Err(corrupt(
                    "encrypted Storage state changed before reencryption install",
                ));
            }
            state.file_view = published.file_view.clone();
            state.last_error_code = None;
            publication.at(PublicationPhase::MemoryInstall);
            self.publication_hooks.hit(FaultPoint::Installed)?;
            publication.complete();
            debug_assert_eq!(published.file_reencrypted, file_reencrypted);
            debug_assert_eq!(
                published.remaining_historical_files,
                remaining_historical_files
            );
            Ok(ReencryptionOutcome::Published(published))
        })?;
        match outcome {
            ReencryptionOutcome::Complete(progress) => Ok(progress),
            ReencryptionOutcome::Published(publication) => {
                // Release the previous cached Control before checking all live
                // historical owners. External snapshots/readers retain theirs.
                let generation = publication.manifest.generation;
                let file_reencrypted = publication.file_reencrypted;
                let remaining_historical_files = publication.remaining_historical_files;
                runtime.invalidate_backup(publication.manifest);
                let progress = StorageReencryptionProgress {
                    generation,
                    manifest_advanced: true,
                    file_reencrypted,
                    remaining_historical_files,
                    retirement_ready: remaining_historical_files == 0
                        && runtime.physical_metrics.key_owners.snapshot()?.0 == 0,
                };
                Ok(progress)
            }
        }
    }
}

enum ReencryptionOutcome {
    Complete(StorageReencryptionProgress),
    Published(crate::encrypted_manifest::files::ReencryptedStoragePublication),
}

pub(crate) fn incomplete() -> StableError {
    StableError::new(
        "STORAGE_ENCRYPTED_PROFILE_INCOMPLETE",
        "encrypted Storage maintenance path is not implemented",
    )
}
