//! Metadata-only snapshot export. Hold this owned view until copying ends.
use super::*;
use cognivium_common::stream_io::FileIntegrity;

#[derive(Debug)]
pub struct ArtifactExportView {
    pub manifest: ArtifactManifest,
    /// Names are relative to this artifact store root, not the database root.
    pub files: BTreeMap<String, (PathBuf, FileIntegrity)>,
    pub(crate) manifest_encoded_bytes: usize,
    pub(crate) _generation_guard: Arc<crate::generation_lock::GenerationProtection>,
}

impl ArtifactExportView {
    /// Opaque owned pin for copying the validated source inventory. It cannot
    /// expose a descriptor, unlock the guard or change its physical identity.
    pub fn source_owner(&self) -> Arc<dyn std::fmt::Debug + Send + Sync> {
        self._generation_guard.clone()
    }
}

impl LocalArtifactStore {
    pub fn export_view(
        &self,
        key: &ArtifactKey,
        expected_manifest: &Digest,
    ) -> Result<ArtifactExportView> {
        let context = self.io_context();
        let directory = self.generation_path(key)?;
        validate_digest(expected_manifest)?;
        let generation_guard = crate::generation_lock::GenerationProtection::acquire(
            self,
            &directory,
            cognivium_file_lock::FileLockMode::Shared,
            context,
        )?;
        let crate::bound_manifest::BoundManifest {
            manifest,
            encoded_bytes,
            encoded_digest,
            _memory: _manifest_memory,
        } = crate::bound_manifest::load(self, &directory, key, expected_manifest, None)?;
        let mut expected_entries = manifest.body.files.keys().cloned().collect::<BTreeSet<_>>();
        expected_entries.insert(MANIFEST_FILE.to_owned());
        let mut actual_entries = BTreeSet::new();
        for entry in fs::read_dir(&directory).map_err(io_error)? {
            if actual_entries.len() > MAX_ARTIFACT_FILES {
                return Err(error(
                    "ARTIFACT_CORRUPT",
                    "artifact directory contains too many entries",
                ));
            }
            let entry = entry.map_err(io_error)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| error("ARTIFACT_CORRUPT", "artifact filename is not UTF-8"))?;
            actual_entries.insert(name);
        }
        if actual_entries != expected_entries {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact directory entries do not match manifest",
            ));
        }
        let mut files = BTreeMap::new();
        let mut total_bytes = 0_u64;
        for (name, metadata) in &manifest.body.files {
            validate_filename(name)?;
            validate_digest(&metadata.digest)?;
            if metadata.bytes > self.max_file_bytes {
                return Err(error("ARTIFACT_CORRUPT", "artifact file exceeds limit"));
            }
            let path = directory.join(name);
            let observed = fs::symlink_metadata(&path).map_err(io_error)?;
            if !observed.is_file()
                || observed.file_type().is_symlink()
                || observed.len() != metadata.bytes
            {
                return Err(error(
                    "ARTIFACT_CORRUPT",
                    "artifact entry type or length mismatch",
                ));
            }
            total_bytes = total_bytes
                .checked_add(metadata.bytes)
                .ok_or_else(|| error("ARTIFACT_CORRUPT", "artifact size overflow"))?;
            let relative = path
                .strip_prefix(&self.root)
                .map_err(|e| error("ARTIFACT_CORRUPT", e.to_string()))?
                .to_str()
                .ok_or_else(|| error("ARTIFACT_CORRUPT", "non UTF-8 artifact path"))?
                .to_owned();
            files.insert(
                relative,
                (
                    path,
                    FileIntegrity {
                        bytes: metadata.bytes,
                        digest: metadata.digest.clone(),
                    },
                ),
            );
        }
        if total_bytes != manifest.body.total_bytes {
            return Err(error("ARTIFACT_CORRUPT", "artifact total size mismatch"));
        }
        let path = directory.join(MANIFEST_FILE);
        let relative = path
            .strip_prefix(&self.root)
            .map_err(|e| error("ARTIFACT_CORRUPT", e.to_string()))?
            .to_str()
            .ok_or_else(|| error("ARTIFACT_CORRUPT", "non UTF-8 artifact path"))?
            .to_owned();
        files.insert(
            relative,
            (
                path,
                FileIntegrity {
                    bytes: encoded_bytes as u64,
                    digest: encoded_digest,
                },
            ),
        );
        Ok(ArtifactExportView {
            manifest,
            files,
            manifest_encoded_bytes: encoded_bytes,
            _generation_guard: generation_guard,
        })
    }
}
