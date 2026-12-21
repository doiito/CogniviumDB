use std::fs;
use std::path::{Path, PathBuf};

use cognivium_common::{Deadline, Result, SharedMemoryBudget};
use cognivium_resource_governor::IoContext;
use cognivium_resource_governor::directory_cleanup::{
    CleanupEvent, FLAT_CLEANUP_MEMORY_BYTES, FlatCleanupPolicy, remove_flat_directory,
};
use uuid::Uuid;

use crate::{
    LocalArtifactStore, MANIFEST_FILE, MAX_ARTIFACT_FILES, MAX_MANIFEST_BYTES, error,
    validate_filename,
};

pub(crate) const DIRECTORY: &str = "staging";
const BUILD_PREFIX: &str = "build-";
const LEGACY_PREFIX: &str = ".tmp-";
pub(crate) const LAYOUT_MARKER_DIRECTORY: &str = ".layout-v1";
const MAX_STAGING_DIRECTORIES: usize = 4_096;
const MAX_STAGING_MEMBER_ENTRIES: usize = MAX_ARTIFACT_FILES + 1;

pub(crate) mod metrics;
mod reconcile;
#[cfg(test)]
use reconcile::validate_candidate_name;

pub(crate) struct OwnedStaging<'a> {
    store: &'a LocalArtifactStore,
    pub(crate) path: PathBuf,
    context: IoContext,
    cleanup_memory: SharedMemoryBudget,
    installed: bool,
}

impl<'a> OwnedStaging<'a> {
    pub(crate) fn create(store: &'a LocalArtifactStore, context: IoContext) -> Result<Self> {
        Self::create_inner(store, context, None)
    }

    pub(crate) fn create_until(
        store: &'a LocalArtifactStore,
        context: IoContext,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::create_inner(store, context, Some(deadline))
    }

    fn create_inner(
        store: &'a LocalArtifactStore,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        let cleanup_memory = store
            .load_memory
            .reserve_reconcile(FLAT_CLEANUP_MEMORY_BYTES)?
            .into_prepaid_budget();
        let parent = store.root.join(DIRECTORY);
        let path = parent.join(format!("{BUILD_PREFIX}{}", Uuid::now_v7()));
        crate::io::metadata_with_deadline(&store.device_io, context, deadline, || {
            fs::create_dir(&path)
        })?;
        let staging = Self {
            store,
            path,
            context,
            cleanup_memory,
            installed: false,
        };
        crate::io::sync_directory_with_deadline(&parent, &store.device_io, context, deadline)?;
        Ok(staging)
    }

    /// Consumes the owning guard only after both namespace parents are durable.
    /// On any error the original Drop cleanup remains armed, including rename
    /// uncertainty and failure of either parent synchronization.
    pub(crate) fn install(mut self, final_path: &Path) -> Result<()> {
        self.install_inner(final_path, None)
    }

    pub(crate) fn install_until(mut self, final_path: &Path, deadline: Deadline) -> Result<()> {
        self.install_inner(final_path, Some(deadline))
    }

    fn install_inner(&mut self, final_path: &Path, deadline: Option<Deadline>) -> Result<()> {
        self.store
            .install_staging(&self.path, final_path, self.context, deadline)?;
        self.installed = true;
        Ok(())
    }

    /// Deterministically removes an unpublished staging generation. Drop
    /// remains armed when cleanup fails, so callers never mistake an
    /// uncertain candidate for a clean rollback.
    pub(crate) fn discard(mut self) -> Result<()> {
        cleanup_directory(
            &self.path,
            self.store,
            &self.store.capacity_counters.staging.discard,
            self.context,
            &self.cleanup_memory,
            |_| Ok(()),
        )?;
        self.installed = true;
        Ok(())
    }
}

impl Drop for OwnedStaging<'_> {
    fn drop(&mut self) {
        if self.installed {
            return;
        }
        let _ = cleanup_directory(
            &self.path,
            self.store,
            &self.store.capacity_counters.staging.drop_guard,
            self.context,
            &self.cleanup_memory,
            |_| Ok(()),
        );
    }
}

impl LocalArtifactStore {
    pub(crate) fn initialize_staging(&self) -> Result<()> {
        reconcile::initialize(self)
    }

    fn install_staging(
        &self,
        staging: &Path,
        final_path: &Path,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.maybe_fail(crate::PublishFailurePoint::TemporaryDirectorySync)?;
        crate::io::sync_directory_with_deadline(staging, &self.device_io, context, deadline)?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.maybe_fail(crate::PublishFailurePoint::Rename)?;
        if !crate::io::rename_no_replace_with_deadline(
            staging,
            final_path,
            &self.device_io,
            context,
            deadline,
        )? {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }

        let generations = self.root.join("generations");
        let staging_parent = self.root.join(DIRECTORY);
        #[cfg(any(test, feature = "fault-injection"))]
        self.maybe_fail(crate::PublishFailurePoint::ParentDirectorySync)
            .inspect_err(|_| self.quarantine_uncertain_install(final_path, context))?;
        if let Err(value) = crate::io::sync_directory_with_deadline(
            &generations,
            &self.device_io,
            context,
            deadline,
        ) {
            self.quarantine_uncertain_install(final_path, context);
            return Err(value);
        }
        #[cfg(any(test, feature = "fault-injection"))]
        self.maybe_fail(crate::PublishFailurePoint::StagingDirectorySync)
            .inspect_err(|_| self.quarantine_uncertain_install(final_path, context))?;
        if let Err(value) = crate::io::sync_directory_with_deadline(
            &staging_parent,
            &self.device_io,
            context,
            deadline,
        ) {
            self.quarantine_uncertain_install(final_path, context);
            return Err(value);
        }
        Ok(())
    }

    fn quarantine_uncertain_install(&self, final_path: &Path, context: IoContext) {
        self.quarantine_uncertain_publish(final_path, context);
        let _ = crate::io::sync_directory(&self.root.join(DIRECTORY), &self.device_io, context);
    }
}

fn staging_corrupt(message: impl Into<String>) -> cognivium_common::StableError {
    error("ARTIFACT_STAGING_CORRUPT", message)
}

fn cleanup_directory(
    path: &Path,
    store: &LocalArtifactStore,
    counters: &metrics::CleanupCounters,
    context: IoContext,
    memory: &SharedMemoryBudget,
    event: impl FnMut(CleanupEvent) -> Result<()>,
) -> Result<()> {
    counters
        .track(|| {
            remove_flat_directory(
                path,
                &store.device_io,
                context,
                memory,
                FlatCleanupPolicy {
                    maximum_entries: MAX_STAGING_MEMBER_ENTRIES,
                    marker_last: None,
                },
                event,
            )
        })
        .map_err(|mut error| {
            if error.code == "IO_ERROR" {
                error.code = "ARTIFACT_IO".into();
            } else if error.code == "DIRECTORY_CLEANUP_INVALID" {
                error.code = "ARTIFACT_STAGING_CORRUPT".into();
            }
            error
        })
}

#[cfg(test)]
mod tests {
    mod crash;
    mod governed;
    mod install;
    use super::*;
    use std::fs::File;

    fn persistent_root() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap()
    }

    fn candidate(root: &Path) -> PathBuf {
        root.join(DIRECTORY)
            .join(format!("{BUILD_PREFIX}{}", Uuid::now_v7()))
    }

    #[test]
    fn staging_name_requires_canonical_v7() {
        let valid = format!("{BUILD_PREFIX}{}", Uuid::now_v7());
        validate_candidate_name(&valid, BUILD_PREFIX).unwrap();
        assert!(validate_candidate_name("build-not-a-uuid", BUILD_PREFIX).is_err());
        assert!(
            validate_candidate_name("build-00000000-0000-4000-8000-000000000000", BUILD_PREFIX)
                .is_err()
        );
    }

    #[test]
    fn reserved_names_are_distinct() {
        assert_ne!(
            std::ffi::OsStr::new(DIRECTORY),
            std::ffi::OsStr::new("generations")
        );
        assert_ne!(
            std::ffi::OsStr::new(DIRECTORY),
            std::ffi::OsStr::new("quarantine")
        );
    }

    #[test]
    fn writable_reopen_removes_only_fully_validated_private_candidates() {
        let root = persistent_root();
        drop(LocalArtifactStore::open(root.path()).unwrap());
        let first = candidate(root.path());
        let second = candidate(root.path());
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        fs::write(first.join(".scratch-00000000000000000001.run"), b"partial").unwrap();
        fs::write(second.join(MANIFEST_FILE), b"partial").unwrap();

        let reopened = LocalArtifactStore::open(root.path()).unwrap();
        let stats = reopened.staging_cleanup_snapshot();
        assert_eq!(stats.reclamation.attempts, 2);
        assert_eq!(stats.reclamation.failures, 0);
        assert_eq!(stats.reclamation.removed_directories, 2);
        assert_eq!(stats.reclamation.removed_members, 2);
        assert_eq!(stats.discard.attempts + stats.drop_guard.attempts, 0);
        assert!(
            fs::read_dir(root.path().join(DIRECTORY))
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == LAYOUT_MARKER_DIRECTORY)
        );
    }

    #[test]
    fn private_cleanup_accounts_for_discard_drop_and_protected_entries() {
        let root = persistent_root();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let context = IoContext::maintenance();
        let first = OwnedStaging::create(&store, context).unwrap();
        fs::write(first.path.join("data.bin"), b"payload").unwrap();
        first.discard().unwrap();
        let second = OwnedStaging::create(&store, context).unwrap();
        drop(second);
        let third = OwnedStaging::create(&store, context).unwrap();
        let protected = third.path.join("unexpected");
        fs::create_dir(&protected).unwrap();
        assert!(third.discard().is_err());
        assert!(protected.is_dir());
        let stats = store.staging_cleanup_snapshot();
        assert_eq!(stats.discard.attempts, 2);
        assert_eq!(stats.discard.failures, 1);
        assert_eq!(stats.discard.removed_directories, 1);
        assert_eq!(stats.discard.removed_members, 1);
        assert_eq!(stats.drop_guard.attempts, 2);
        assert_eq!(stats.drop_guard.failures, 1);
        assert_eq!(stats.drop_guard.removed_directories, 1);
        assert_eq!(stats.drop_guard.removed_members, 0);
        assert_eq!(stats.reclamation.attempts, 0);
    }

    #[test]
    fn unknown_or_unsafe_staging_causes_zero_deletion() {
        let root = persistent_root();
        drop(LocalArtifactStore::open(root.path()).unwrap());
        let valid = candidate(root.path());
        fs::create_dir(&valid).unwrap();
        fs::write(valid.join("data.bin"), b"owned").unwrap();
        fs::write(root.path().join(DIRECTORY).join("foreign"), b"unknown").unwrap();

        let error = LocalArtifactStore::open(root.path()).unwrap_err();
        assert_eq!(error.code, "ARTIFACT_STAGING_CORRUPT");
        assert!(valid.exists(), "validation must precede every deletion");
    }

    #[test]
    fn nested_and_excessive_candidates_fail_closed() {
        let root = persistent_root();
        drop(LocalArtifactStore::open(root.path()).unwrap());
        let nested = candidate(root.path());
        fs::create_dir(&nested).unwrap();
        fs::create_dir(nested.join("nested")).unwrap();
        assert_eq!(
            LocalArtifactStore::open(root.path()).unwrap_err().code,
            "ARTIFACT_STAGING_CORRUPT"
        );
        fs::remove_dir_all(&nested).unwrap();

        let excessive = candidate(root.path());
        fs::create_dir(&excessive).unwrap();
        for ordinal in 0..=MAX_STAGING_MEMBER_ENTRIES {
            File::create(excessive.join(format!("f-{ordinal:05}"))).unwrap();
        }
        assert_eq!(
            LocalArtifactStore::open(root.path()).unwrap_err().code,
            "ARTIFACT_STAGING_CORRUPT"
        );
        assert!(excessive.exists());
    }

    #[cfg(unix)]
    #[test]
    fn staging_symbolic_link_fails_before_other_candidate_cleanup() {
        let root = persistent_root();
        drop(LocalArtifactStore::open(root.path()).unwrap());
        let valid = candidate(root.path());
        fs::create_dir(&valid).unwrap();
        fs::write(valid.join("data.bin"), b"owned").unwrap();
        let linked = candidate(root.path());
        std::os::unix::fs::symlink(&valid, &linked).unwrap();

        assert_eq!(
            LocalArtifactStore::open(root.path()).unwrap_err().code,
            "ARTIFACT_STAGING_CORRUPT"
        );
        assert!(valid.exists());
    }

    #[test]
    fn legacy_private_namespace_is_migrated_once_and_marker_is_strict() {
        let root = persistent_root();
        for name in ["generations", "quarantine", DIRECTORY] {
            fs::create_dir(root.path().join(name)).unwrap();
        }
        let legacy = root
            .path()
            .join("generations")
            .join(format!("{LEGACY_PREFIX}{}", Uuid::now_v7()));
        fs::create_dir(&legacy).unwrap();
        fs::write(legacy.join("data.bin"), b"partial").unwrap();

        drop(LocalArtifactStore::open(root.path()).unwrap());
        assert!(!legacy.exists());
        let marker = root.path().join(DIRECTORY).join(LAYOUT_MARKER_DIRECTORY);
        assert!(fs::metadata(&marker).unwrap().is_dir());

        File::create(marker.join("damage")).unwrap();
        assert_eq!(
            LocalArtifactStore::open(root.path()).unwrap_err().code,
            "ARTIFACT_STAGING_CORRUPT"
        );
    }

    #[test]
    fn read_only_open_never_reconciles_private_staging() {
        let root = persistent_root();
        drop(LocalArtifactStore::open(root.path()).unwrap());
        let orphan = candidate(root.path());
        fs::create_dir(&orphan).unwrap();
        fs::write(orphan.join("data.bin"), b"partial").unwrap();
        let governor =
            cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap();
        let memory = crate::ArtifactLoadMemory::isolated(1024 * 1024);

        drop(
            LocalArtifactStore::open_existing_read_only_with_resources(
                root.path(),
                governor,
                memory,
            )
            .unwrap(),
        );
        assert!(orphan.exists());
    }
}
