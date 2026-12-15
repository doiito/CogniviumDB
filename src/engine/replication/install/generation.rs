use std::{fs, path::Path, sync::Arc};

use cognivium_common::{Digest, StableError, stream_io::FileIntegrity};
use cognivium_integrity_tree::{IntegrityTreeRegistry, TreeLimits};
use cognivium_replication_api::ReplicationReceiverState;
use cognivium_replication_local::{
    GenerationBuildFile, GenerationFile, GenerationIntegrityPolicy, GenerationIntegrityRuntime,
    GenerationStaging, InstalledGeneration, LocalGenerationReader, LocalGenerationStore,
    LocalReplicationConfig, ReplicaGenerationManifest,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, ResourceGovernor, ResourceGovernorConfig,
    stream_io::{GovernedReader, metadata_result_operation},
};

use super::super::*;

const GENERATION_VALIDATION_CONTEXT_DOMAIN: &[u8] =
    b"cognivium-replica-generation-validation-context-v1\0";
const GENERATION_VALIDATION_CONTEXT_FORMAT: u16 = 1;

pub(in crate::engine::replication) fn generation_validation_context_digest(
    config: &DatabaseConfig,
) -> Result<Option<Digest>> {
    let Some(snapshot_digest) = backup::hook_trust_snapshot_digest(config)? else {
        return Ok(None);
    };
    if snapshot_digest.algorithm != "blake3"
        || snapshot_digest.value.len() != 64
        || snapshot_digest
            .value
            .bytes()
            .any(|byte| !byte.is_ascii_hexdigit() || byte.is_ascii_uppercase())
    {
        return Err(Error::InvalidInput(
            "Hook trust snapshot identity is not canonical BLAKE3".into(),
        ));
    }
    let snapshot_hash = blake3::Hash::from_hex(&snapshot_digest.value).map_err(|_| {
        Error::InvalidInput("Hook trust snapshot identity is not canonical BLAKE3".into())
    })?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(GENERATION_VALIDATION_CONTEXT_DOMAIN);
    hasher.update(&GENERATION_VALIDATION_CONTEXT_FORMAT.to_be_bytes());
    hasher.update(&[1]);
    hasher.update(snapshot_hash.as_bytes());
    Ok(Some(Digest::from_blake3_bytes(
        *hasher.finalize().as_bytes(),
    )))
}

pub(in crate::engine::replication) fn validate_generation_context_mode(
    config: &DatabaseConfig,
    manifest: &ReplicaGenerationManifest,
) -> Result<Option<Digest>> {
    let current = generation_validation_context_digest(config)?;
    if manifest.validation_context_digest.is_some() && current.is_none() {
        return Err(Error::CodedConflict {
            code: "HOOK_TRUST_GENERATION_CONTEXT_REQUIRED".into(),
            message: "managed replica generation requires a v2 Hook trust snapshot".into(),
        });
    }
    Ok(current)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationGenerationFormat {
    V1,
    V2(GenerationIntegrityPolicy),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationGenerationConfig {
    pub format: ReplicationGenerationFormat,
    pub memory_hard_bytes: usize,
    pub tree_limits: TreeLimits,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ManagedGenerationBuildSummary {
    pub format_version: u16,
    pub payload_file_count: u64,
    pub payload_total_bytes: u64,
    pub integrity_file_count: u64,
    pub integrity_total_bytes: u64,
    pub maximum_resident_bytes: usize,
    pub maximum_scratch_bytes: u64,
    pub reserved_capacity_bytes: u64,
}

pub(super) struct ManagedGenerationPublication {
    parent_generation_digest: Option<Digest>,
    receiver: ReplicationReceiverState,
    validation_context_digest: Option<Digest>,
    files: Vec<GenerationBuildFile>,
}

impl ManagedGenerationPublication {
    pub(super) fn new(
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        validation_context_digest: Option<Digest>,
        files: Vec<GenerationBuildFile>,
    ) -> Self {
        Self {
            parent_generation_digest,
            receiver,
            validation_context_digest,
            files,
        }
    }
}

impl Default for ReplicationGenerationConfig {
    fn default() -> Self {
        Self {
            format: ReplicationGenerationFormat::V1,
            memory_hard_bytes: TreeLimits::default().maximum_resident_bytes,
            tree_limits: TreeLimits::default(),
        }
    }
}

impl ReplicationGenerationConfig {
    pub fn validate(
        &self,
        resources: &ResourceGovernorConfig,
        registry: &IntegrityTreeRegistry,
    ) -> cognivium_common::Result<()> {
        resources.validate_child_memory_limit(self.memory_hard_bytes)?;
        self.tree_limits.validate()?;
        match &self.format {
            ReplicationGenerationFormat::V1 => Ok(()),
            ReplicationGenerationFormat::V2(policy) => {
                policy.validate()?;
                if let Some(algorithm) = policy.required_algorithm() {
                    registry.require(algorithm)?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(in crate::engine::replication) struct ManagedGenerationRuntime {
    format: ReplicationGenerationFormat,
    integrity: Option<GenerationIntegrityRuntime>,
    #[cfg(feature = "fault-injection")]
    faults: Option<cognivium_replication_local::FaultController>,
}

impl ManagedGenerationRuntime {
    pub(in crate::engine::replication) fn new(
        config: &ReplicationGenerationConfig,
        resources: &ResourceGovernor,
        registry: Arc<IntegrityTreeRegistry>,
    ) -> Result<Self> {
        config
            .validate(resources.config(), &registry)
            .map_err(resource_error)?;
        let integrity = match &config.format {
            ReplicationGenerationFormat::V1 => None,
            ReplicationGenerationFormat::V2(_) => Some(
                GenerationIntegrityRuntime::new(
                    registry,
                    resources
                        .memory_pool(config.memory_hard_bytes)
                        .map_err(resource_error)?,
                    config.tree_limits,
                )
                .map_err(replication_error)?,
            ),
        };
        Ok(Self {
            format: config.format.clone(),
            integrity,
            #[cfg(feature = "fault-injection")]
            faults: None,
        })
    }

    #[cfg(feature = "fault-injection")]
    pub(super) fn with_faults(
        mut self,
        faults: Option<cognivium_replication_local::FaultController>,
    ) -> Self {
        self.faults = faults;
        self
    }

    pub(super) fn initialize_store(
        &self,
        root: &Path,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<LocalGenerationStore> {
        #[cfg(feature = "fault-injection")]
        if let Some(faults) = &self.faults {
            return match &self.integrity {
                Some(runtime) => LocalGenerationStore::initialize_with_integrity_and_faults(
                    root,
                    governor,
                    config,
                    runtime.clone(),
                    faults.clone(),
                ),
                None => LocalGenerationStore::initialize_with_faults(
                    root,
                    governor,
                    config,
                    faults.clone(),
                ),
            }
            .map_err(replication_error);
        }
        match &self.integrity {
            Some(runtime) => LocalGenerationStore::initialize_with_integrity(
                root,
                governor,
                config,
                runtime.clone(),
            ),
            None => LocalGenerationStore::initialize(root, governor, config),
        }
        .map_err(replication_error)
    }

    pub(in crate::engine::replication) fn open_store(
        &self,
        root: &Path,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<LocalGenerationStore> {
        #[cfg(feature = "fault-injection")]
        if let Some(faults) = &self.faults {
            return match &self.integrity {
                Some(runtime) => LocalGenerationStore::open_with_integrity_and_faults(
                    root,
                    governor,
                    config,
                    runtime.clone(),
                    faults.clone(),
                ),
                None => {
                    LocalGenerationStore::open_with_faults(root, governor, config, faults.clone())
                }
            }
            .map_err(replication_error);
        }
        match &self.integrity {
            Some(runtime) => {
                LocalGenerationStore::open_with_integrity(root, governor, config, runtime.clone())
            }
            None => LocalGenerationStore::open(root, governor, config),
        }
        .map_err(replication_error)
    }

    pub(super) fn open_reader(
        &self,
        root: &Path,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<LocalGenerationReader> {
        match &self.integrity {
            Some(runtime) => {
                LocalGenerationReader::open_with_integrity(root, governor, config, runtime.clone())
            }
            None => LocalGenerationReader::open(root, governor, config),
        }
        .map_err(replication_error)
    }

    pub(in crate::engine::replication) fn open_verification_reader(
        &self,
        root: &Path,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<LocalGenerationReader> {
        match &self.integrity {
            Some(runtime) => LocalGenerationReader::open_verification_with_integrity(
                root,
                governor,
                config,
                runtime.clone(),
            ),
            None => LocalGenerationReader::open_verification(root, governor, config),
        }
        .map_err(replication_error)
    }

    pub(super) fn publish(
        &self,
        store: &mut LocalGenerationStore,
        mut staging: GenerationStaging,
        publication: ManagedGenerationPublication,
        governor: &DeviceIoGovernor,
    ) -> Result<(InstalledGeneration, ManagedGenerationBuildSummary)> {
        let ManagedGenerationPublication {
            parent_generation_digest,
            receiver,
            validation_context_digest,
            mut files,
        } = publication;
        files.sort_by(|left, right| left.relative_path().cmp(right.relative_path()));
        let (manifest, build) = match &self.format {
            ReplicationGenerationFormat::V1 => {
                let files = materialize_v1_files(staging.path(), files, governor)?;
                let manifest = match validation_context_digest {
                    Some(context) => ReplicaGenerationManifest::new_v3(
                        parent_generation_digest,
                        receiver,
                        files,
                        context,
                    ),
                    None => {
                        ReplicaGenerationManifest::new(parent_generation_digest, receiver, files)
                    }
                }
                .map_err(replication_error)?;
                (manifest, None)
            }
            ReplicationGenerationFormat::V2(policy) => {
                let result = match validation_context_digest {
                    Some(context) => store.prepare_v4_manifest(
                        &mut staging,
                        parent_generation_digest,
                        receiver,
                        files,
                        context,
                        policy.clone(),
                    ),
                    None => store.prepare_v2_manifest(
                        &mut staging,
                        parent_generation_digest,
                        receiver,
                        files,
                        policy.clone(),
                    ),
                };
                let (manifest, receipt) = result.map_err(replication_error)?;
                (manifest, Some(receipt))
            }
        };
        let summary = ManagedGenerationBuildSummary {
            format_version: manifest.format_version,
            payload_file_count: manifest.file_count,
            payload_total_bytes: manifest.total_bytes,
            integrity_file_count: manifest.integrity_file_count,
            integrity_total_bytes: manifest.integrity_total_bytes,
            maximum_resident_bytes: build
                .as_ref()
                .map_or(0, |receipt| receipt.maximum_resident_bytes()),
            maximum_scratch_bytes: build
                .as_ref()
                .map_or(0, |receipt| receipt.maximum_scratch_bytes()),
            reserved_capacity_bytes: build
                .as_ref()
                .map_or(0, |receipt| receipt.reserved_capacity_bytes()),
        };
        let installed = store
            .publish(staging, &manifest)
            .map_err(replication_error)?;
        Ok((installed, summary))
    }
}

impl ManagedGenerationBuildSummary {
    pub(super) fn from_manifest(manifest: &ReplicaGenerationManifest) -> Self {
        Self {
            format_version: manifest.format_version,
            payload_file_count: manifest.file_count,
            payload_total_bytes: manifest.total_bytes,
            integrity_file_count: manifest.integrity_file_count,
            integrity_total_bytes: manifest.integrity_total_bytes,
            maximum_resident_bytes: 0,
            maximum_scratch_bytes: 0,
            reserved_capacity_bytes: 0,
        }
    }
}

pub(super) fn freeze_generation_member(
    path: &Path,
    relative_path: impl Into<String>,
    expected_bytes: Option<u64>,
    expected_digest: Option<Digest>,
    governor: &DeviceIoGovernor,
) -> Result<GenerationBuildFile> {
    let named = metadata_result_operation(governor, IoContext::maintenance(), || {
        let named = fs::symlink_metadata(path).map_err(replication_io)?;
        if !named.file_type().is_file() || named.file_type().is_symlink() {
            return Err(corrupt_stable(
                "managed replica generation member is not a real file",
            ));
        }
        if expected_bytes.is_some_and(|expected| expected != named.len()) {
            return Err(corrupt_stable(
                "managed replica generation member length differs from its provider proof",
            ));
        }
        Ok(named)
    })
    .map_err(replication_error)?;
    let file = metadata_result_operation(governor, IoContext::maintenance(), || {
        fs::File::open(path).map_err(replication_io)
    })
    .map_err(replication_error)?;
    let opened = metadata_result_operation(governor, IoContext::maintenance(), || {
        file.metadata().map_err(replication_io)
    })
    .map_err(replication_error)?;
    if !opened.is_file() || opened.len() != named.len() {
        return Err(replication_error(corrupt_stable(
            "managed replica generation member changed while opening",
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
            return Err(replication_error(corrupt_stable(
                "managed replica generation member identity changed",
            )));
        }
    }
    let bytes = opened.len();
    GenerationBuildFile::new(relative_path, bytes, expected_digest).map_err(replication_error)
}

fn materialize_v1_files(
    root: &Path,
    files: Vec<GenerationBuildFile>,
    governor: &DeviceIoGovernor,
) -> Result<Vec<GenerationFile>> {
    let mut materialized = Vec::new();
    materialized
        .try_reserve_exact(files.len())
        .map_err(|_| Error::Backpressure {
            code: "MEMORY_ALLOCATION_FAILED".into(),
            message: "replica generation inventory allocation failed".into(),
        })?;
    for input in files {
        let integrity = file_integrity(&root.join(input.relative_path()), governor)?;
        if integrity.bytes != input.bytes()
            || input
                .expected_digest()
                .is_some_and(|expected| expected != &integrity.digest)
        {
            return Err(corrupt_message(
                "managed replica generation member differs from its frozen proof",
            ));
        }
        materialized.push(
            GenerationFile::new(input.relative_path().to_owned(), integrity)
                .map_err(replication_error)?,
        );
    }
    Ok(materialized)
}

fn file_integrity(path: &Path, governor: &DeviceIoGovernor) -> Result<FileIntegrity> {
    let (file, bytes) = metadata_result_operation(governor, IoContext::maintenance(), || {
        let named = fs::symlink_metadata(path).map_err(replication_io)?;
        if !named.file_type().is_file() || named.file_type().is_symlink() {
            return Err(corrupt_stable(
                "managed replica generated control member is not a real file",
            ));
        }
        let file = fs::File::open(path).map_err(replication_io)?;
        let opened = file.metadata().map_err(replication_io)?;
        if !opened.is_file() || opened.len() != named.len() {
            return Err(corrupt_stable(
                "managed replica generated control member changed while opening",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
                return Err(corrupt_stable(
                    "managed replica generated control identity changed",
                ));
            }
        }
        Ok((file, opened.len()))
    })
    .map_err(replication_error)?;
    let mut reader = GovernedReader::new(file, governor.clone(), IoContext::maintenance());
    let digest =
        cognivium_common::stream_io::blake3_read_exact(&mut reader, bytes).map_err(stream_error)?;
    Ok(FileIntegrity { bytes, digest })
}

fn corrupt_stable(message: &'static str) -> StableError {
    StableError::new("REPLICATION_PACKAGE_CORRUPT", message)
}

fn replication_io(value: std::io::Error) -> StableError {
    StableError::new("REPLICATION_IO", value.to_string())
}

fn stream_error(value: std::io::Error) -> Error {
    if let Some(stable) = value
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        replication_error(stable.clone())
    } else {
        Error::Io(value)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, SharedMemoryBudget};
    use cognivium_integrity_tree::{AlgorithmKey, IntegrityTreeRegistry, MINIMUM_LEAF_BYTES};
    use cognivium_resource_governor::{
        DeviceIoGovernor, DeviceIoOperationLimits, IoClass, IoGovernorConfig,
    };

    use super::*;

    #[test]
    fn defaults_to_v1_and_validates_parent_memory() {
        let resources = ResourceGovernorConfig::default();
        let registry = IntegrityTreeRegistry::with_builtins();
        let config = ReplicationGenerationConfig::default();
        assert!(matches!(config.format, ReplicationGenerationFormat::V1));
        config.validate(&resources, &registry).unwrap();

        let mut invalid = config;
        invalid.memory_hard_bytes = resources.retained_memory_hard_bytes + 1;
        assert_eq!(
            invalid.validate(&resources, &registry).unwrap_err().code,
            "RESOURCE_GOVERNOR_CONFIG"
        );
    }

    #[test]
    fn v2_requires_the_exact_registered_algorithm() {
        let resources = ResourceGovernorConfig::default();
        let policy = GenerationIntegrityPolicy::merkle_v1(
            AlgorithmKey::new(2048, 1),
            MINIMUM_LEAF_BYTES,
            Vec::new(),
            1,
            1024 * 1024,
        )
        .unwrap();
        let config = ReplicationGenerationConfig {
            format: ReplicationGenerationFormat::V2(policy),
            ..ReplicationGenerationConfig::default()
        };
        assert_eq!(
            config
                .validate(&resources, &IntegrityTreeRegistry::with_builtins())
                .unwrap_err()
                .code,
            "INTEGRITY_TREE_ALGORITHM_UNAVAILABLE"
        );
    }

    #[test]
    fn v2_runtime_uses_a_parented_child_pool() {
        let governor = ResourceGovernor::new(ResourceGovernorConfig::default()).unwrap();
        let config = ReplicationGenerationConfig {
            format: ReplicationGenerationFormat::V2(GenerationIntegrityPolicy::flat_v2()),
            memory_hard_bytes: 1024 * 1024,
            ..ReplicationGenerationConfig::default()
        };
        let runtime = ManagedGenerationRuntime::new(
            &config,
            &governor,
            Arc::new(IntegrityTreeRegistry::with_builtins()),
        )
        .unwrap();
        assert!(matches!(runtime.format, ReplicationGenerationFormat::V2(_)));
        assert_eq!(governor.retained_memory().usage().used, 0);
    }

    #[test]
    fn frozen_generation_member_uses_metadata_io_only() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let path = directory.path().join("payload.bin");
        fs::write(&path, vec![0x5a; 1024 * 1024]).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let before = governor.snapshot().unwrap();

        let frozen = freeze_generation_member(
            &path,
            "database/payload.bin",
            Some(1024 * 1024),
            None,
            &governor,
        )
        .unwrap();

        let after = governor.snapshot().unwrap();
        let before = &before.classes[&IoClass::Maintenance];
        let after = &after.classes[&IoClass::Maintenance];
        assert_eq!(frozen.bytes(), 1024 * 1024);
        assert!(frozen.expected_digest().is_none());
        assert_eq!(after.data_admitted_total, before.data_admitted_total);
        assert!(after.metadata_admitted_total > before.metadata_admitted_total);
    }

    #[test]
    fn frozen_member_admits_path_open_and_fd_metadata_independently() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let path = directory.path().join("payload.bin");
        fs::write(&path, b"payload").unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(30));
        let limits = |maximum_metadata_operations| DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1024,
            maximum_metadata_operations,
        };

        let (observed, observer) = governor
            .observe_read_operation(&memory, limits(3), deadline)
            .unwrap();
        let frozen =
            freeze_generation_member(&path, "database/payload.bin", Some(7), None, &observed)
                .unwrap();
        assert_eq!(frozen.bytes(), 7);
        drop(observed);
        let receipt = observer.seal().unwrap();
        assert_eq!(receipt.metadata_operations, 3);
        assert_eq!(receipt.completed_write_bytes, 0);

        let (observed, observer) = governor
            .observe_read_operation(&memory, limits(2), deadline)
            .unwrap();
        assert!(matches!(
            freeze_generation_member(&path, "database/payload.bin", Some(7), None, &observed),
            Err(Error::Backpressure { code, .. }) if code == "IO_OPERATION_LIMIT"
        ));
        drop(observed);
        assert_eq!(observer.seal().unwrap().metadata_operations, 2);
        assert_eq!(fs::read(&path).unwrap(), b"payload");

        assert!(
            freeze_generation_member(&path, "database/payload.bin", Some(8), None, &governor,)
                .is_err()
        );
        #[cfg(unix)]
        {
            let link = directory.path().join("symlink.bin");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            assert!(
                freeze_generation_member(&link, "database/symlink.bin", None, None, &governor,)
                    .is_err()
            );
        }
    }
}
