use std::fs;
use std::path::{Path, PathBuf};

use cognivium_common::Result;
use cognivium_resource_governor::IoContext;
use uuid::Uuid;

use crate::{
    LocalArtifactStore, MANIFEST_FILE, MAX_ARTIFACT_FILES, MAX_MANIFEST_BYTES, error,
    validate_filename,
};

pub(crate) const DIRECTORY: &str = "staging";
const BUILD_PREFIX: &str = "build-";
const LEGACY_PREFIX: &str = ".tmp-";
const LAYOUT_MARKER_DIRECTORY: &str = ".layout-v1";
const MAX_STAGING_DIRECTORIES: usize = 4_096;
const MAX_STAGING_MEMBER_ENTRIES: usize = MAX_ARTIFACT_FILES + 1;

pub(crate) struct OwnedStaging<'a> {
    store: &'a LocalArtifactStore,
    pub(crate) path: PathBuf,
    context: IoContext,
}

impl<'a> OwnedStaging<'a> {
    pub(crate) fn create(store: &'a LocalArtifactStore, context: IoContext) -> Result<Self> {
        let parent = store.root.join(DIRECTORY);
        let path = parent.join(format!("{BUILD_PREFIX}{}", Uuid::now_v7()));
        crate::io::metadata(&store.device_io, context, || fs::create_dir(&path))?;
        let staging = Self {
            store,
            path,
            context,
        };
        crate::io::sync_directory(&parent, &store.device_io, context)?;
        Ok(staging)
    }
}

impl Drop for OwnedStaging<'_> {
    fn drop(&mut self) {
        if crate::io::metadata(
            &self.store.device_io,
            self.context,
            || match fs::remove_dir_all(&self.path) {
                Ok(()) => Ok(true),
                Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(false),
                Err(value) => Err(value),
            },
        )
        .unwrap_or(false)
        {
            let _ = crate::io::sync_directory(
                &self.store.root.join(DIRECTORY),
                &self.store.device_io,
                self.context,
            );
        }
    }
}

impl LocalArtifactStore {
    pub(crate) fn initialize_staging(&self) -> Result<()> {
        let context = self.io_context();
        let staging = self.root.join(DIRECTORY);
        let generations = self.root.join("generations");
        let marker = staging.join(LAYOUT_MARKER_DIRECTORY);

        let marker_exists = validate_optional_empty_directory(&marker, context, self)?;
        if !marker_exists {
            reconcile_candidates(
                &generations,
                LEGACY_PREFIX,
                false,
                self.max_generation_bytes,
                self,
                context,
            )?;
            crate::io::metadata(&self.device_io, context, || fs::create_dir(&marker))?;
            crate::io::sync_directory(&staging, &self.device_io, context)?;
        }
        reconcile_candidates(
            &staging,
            BUILD_PREFIX,
            true,
            self.max_generation_bytes,
            self,
            context,
        )
    }

    pub(crate) fn install_staging(
        &self,
        staging: &Path,
        final_path: &Path,
        context: IoContext,
    ) -> Result<()> {
        #[cfg(test)]
        self.maybe_fail(crate::PublishFailurePoint::TemporaryDirectorySync)?;
        crate::io::sync_directory(staging, &self.device_io, context)?;
        #[cfg(test)]
        self.maybe_fail(crate::PublishFailurePoint::Rename)?;
        if !crate::io::rename_no_replace(staging, final_path, &self.device_io, context)? {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }

        let generations = self.root.join("generations");
        let staging_parent = self.root.join(DIRECTORY);
        #[cfg(test)]
        self.maybe_fail(crate::PublishFailurePoint::ParentDirectorySync)
            .inspect_err(|_| self.quarantine_uncertain_install(final_path, context))?;
        if let Err(value) = crate::io::sync_directory(&generations, &self.device_io, context) {
            self.quarantine_uncertain_install(final_path, context);
            return Err(value);
        }
        #[cfg(test)]
        self.maybe_fail(crate::PublishFailurePoint::StagingDirectorySync)
            .inspect_err(|_| self.quarantine_uncertain_install(final_path, context))?;
        if let Err(value) = crate::io::sync_directory(&staging_parent, &self.device_io, context) {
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

fn reconcile_candidates(
    parent: &Path,
    prefix: &str,
    reject_unknown: bool,
    maximum_generation_bytes: u64,
    store: &LocalArtifactStore,
    context: IoContext,
) -> Result<()> {
    let entries = crate::io::metadata(&store.device_io, context, || {
        fs::read_dir(parent)?.collect::<std::io::Result<Vec<_>>>()
    })?;
    let mut candidates = Vec::new();
    for entry in entries {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            if reject_unknown {
                return Err(staging_corrupt("staging entry name is not UTF-8"));
            }
            continue;
        };
        if reject_unknown && name == LAYOUT_MARKER_DIRECTORY {
            validate_optional_empty_directory(&entry.path(), context, store)?;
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
        validate_candidate_name(name, prefix)?;
        validate_candidate(&entry.path(), maximum_generation_bytes, store, context)?;
        candidates.push(entry.path());
    }
    candidates.sort();
    for candidate in candidates {
        crate::io::metadata(&store.device_io, context, || fs::remove_dir_all(candidate))?;
    }
    crate::io::sync_directory(parent, &store.device_io, context)
}

fn validate_candidate_name(name: &str, prefix: &str) -> Result<()> {
    let suffix = name
        .strip_prefix(prefix)
        .ok_or_else(|| staging_corrupt("staging name prefix is invalid"))?;
    let id = Uuid::parse_str(suffix)
        .map_err(|_| staging_corrupt("staging name does not contain a UUID"))?;
    if id.get_version_num() != 7 || id.to_string() != suffix {
        return Err(staging_corrupt("staging name is not a canonical UUIDv7"));
    }
    Ok(())
}

fn validate_candidate(
    path: &Path,
    maximum_generation_bytes: u64,
    store: &LocalArtifactStore,
    context: IoContext,
) -> Result<()> {
    let maximum_bytes = maximum_generation_bytes
        .checked_add(MAX_MANIFEST_BYTES as u64)
        .ok_or_else(|| staging_corrupt("staging byte limit overflows"))?;
    let root = crate::io::metadata(&store.device_io, context, || fs::symlink_metadata(path))?;
    if root.file_type().is_symlink() || !root.is_dir() {
        return Err(staging_corrupt("staging candidate is not a real directory"));
    }
    let entries = crate::io::metadata(&store.device_io, context, || {
        fs::read_dir(path)?.collect::<std::io::Result<Vec<_>>>()
    })?;
    if entries.len() > MAX_STAGING_MEMBER_ENTRIES {
        return Err(staging_corrupt("staging candidate has too many members"));
    }
    let mut total = 0_u64;
    for entry in entries {
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| staging_corrupt("staging member name is not UTF-8"))?;
        if name != MANIFEST_FILE && validate_filename(name).is_err() {
            return Err(staging_corrupt("staging member name is invalid"));
        }
        let metadata = crate::io::metadata(&store.device_io, context, || {
            fs::symlink_metadata(entry.path())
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
    Ok(())
}

fn validate_optional_empty_directory(
    path: &Path,
    context: IoContext,
    store: &LocalArtifactStore,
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
    if metadata.is_some()
        && !crate::io::metadata(&store.device_io, context, || {
            Ok(fs::read_dir(path)?.next().transpose()?.is_none())
        })?
    {
        return Err(staging_corrupt("staging migration marker is not empty"));
    }
    Ok(metadata.is_some())
}

fn staging_corrupt(message: impl Into<String>) -> cognivium_common::StableError {
    error("ARTIFACT_STAGING_CORRUPT", message)
}

#[cfg(test)]
mod tests {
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

        drop(LocalArtifactStore::open(root.path()).unwrap());
        assert!(
            fs::read_dir(root.path().join(DIRECTORY))
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == LAYOUT_MARKER_DIRECTORY)
        );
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
