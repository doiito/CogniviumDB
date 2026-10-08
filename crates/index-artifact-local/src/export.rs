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
        let directory_metadata = fs::symlink_metadata(&directory).map_err(io_error)?;
        if directory_metadata.file_type().is_symlink() || !directory_metadata.is_dir() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact generation is not a regular directory",
            ));
        }
        let manifest_path = directory.join(MANIFEST_FILE);
        let manifest_metadata = fs::symlink_metadata(&manifest_path).map_err(io_error)?;
        if manifest_metadata.file_type().is_symlink() || !manifest_metadata.is_file() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact manifest is not a regular file",
            ));
        }
        if manifest_metadata.len() > MAX_MANIFEST_BYTES as u64 {
            return Err(error("ARTIFACT_CORRUPT", "artifact manifest exceeds limit"));
        }
        let manifest_charge = memory::manifest_working_charge(
            usize::try_from(manifest_metadata.len())
                .map_err(|_| error("ARTIFACT_LIMIT", "artifact manifest exceeds address space"))?,
        )?;
        let manifest_reservation = self.load_memory.reserve_manifest(manifest_charge)?;
        let manifest_bytes = io::read_bounded_accounted(
            &manifest_path,
            MAX_MANIFEST_BYTES as u64,
            &self.device_io,
            context,
            &manifest_reservation,
        )?;
        if manifest_bytes.len() as u64 != manifest_metadata.len() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact manifest length changed while reading",
            ));
        }
        if manifest_bytes.len() > MAX_MANIFEST_BYTES {
            return Err(error("ARTIFACT_CORRUPT", "artifact manifest exceeds limit"));
        }
        let manifest: ArtifactManifest = serde_json::from_slice(&manifest_bytes)
            .map_err(|value| error("ARTIFACT_CORRUPT", value.to_string()))?;
        if manifest.body.files.is_empty() || manifest.body.files.len() > MAX_ARTIFACT_FILES {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact file count is outside the allowed range",
            ));
        }
        validate_digest(&manifest.manifest_digest)
            .map_err(|value| error("ARTIFACT_CORRUPT", value.message))?;
        validate_digest(&manifest.body.seed.descriptor_digest)
            .map_err(|value| error("ARTIFACT_CORRUPT", value.message))?;
        validate_digest(&manifest.body.seed.config_digest)
            .map_err(|value| error("ARTIFACT_CORRUPT", value.message))?;
        if manifest.body.total_bytes > self.max_generation_bytes {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact generation exceeds limit",
            ));
        }
        let body_bytes = serde_json::to_vec(&manifest.body).map_err(json_error)?;
        if &manifest.manifest_digest != expected_manifest
            || Digest::blake3(&body_bytes) != manifest.manifest_digest
            || &manifest.body.seed.key != key
        {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact manifest identity or digest mismatch",
            ));
        }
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
                    bytes: manifest_bytes.len() as u64,
                    digest: Digest::blake3(&manifest_bytes),
                },
            ),
        );
        Ok(ArtifactExportView {
            manifest,
            files,
            manifest_encoded_bytes: manifest_bytes.len(),
            _generation_guard: generation_guard,
        })
    }
}
