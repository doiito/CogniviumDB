use std::{collections::BTreeSet, fs, io::Read, path::Path};

use cognivium_common::{
    Digest, MemoryReservation, Result, StableError, stream_io::blake3_read_exact,
};
use cognivium_integrity_tree::build_tree;
use cognivium_replication_api::ReplicationReceiverState;
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_capacity,
    stream_io::{GovernedReader, GovernedWriter, metadata_result_operation},
};

use crate::{
    GenerationBuildFile, GenerationFile, GenerationIntegrityBuildReceipt,
    GenerationIntegrityPolicy, ReplicaGenerationManifest, capacity, corrupt, error,
    faults::FaultPoint, generation_manifest::ancestors, io,
};

use super::{GenerationStaging, LocalGenerationStore, StagedIntegrityBuild, integrity};

#[derive(Debug)]
struct FrozenBuildPlan {
    merkle_sidecar_bytes: Vec<u64>,
    payload_file_count: u64,
    payload_total_bytes: u64,
    integrity_file_count: u64,
    integrity_total_bytes: u64,
    maximum_resident_bytes: usize,
}

impl LocalGenerationStore {
    pub fn prepare_v2_manifest(
        &self,
        staging: &mut GenerationStaging,
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        files: Vec<GenerationBuildFile>,
        policy: GenerationIntegrityPolicy,
    ) -> Result<(ReplicaGenerationManifest, GenerationIntegrityBuildReceipt)> {
        self.require_healthy()?;
        staging.require_owner(&self.staging)?;
        if staging.integrity.is_some() {
            return Err(error(
                "REPLICA_INTEGRITY_BUILD_CONFLICT",
                "generation staging already owns an integrity build",
            ));
        }
        policy.validate()?;
        let plan = self.freeze_integrity_build_plan(&files, &policy)?;
        let _memory = self.reserve_integrity_build_memory(&plan)?;
        let capacity = self.reserve_integrity_build_capacity(&plan)?;
        let integrity_path = staging.path.join("integrity");
        if io::path_exists(&integrity_path, &self.governor, self.context)? {
            return Err(corrupt(
                "generation staging contains an unexpected integrity namespace",
            ));
        }
        let mut cleanup = if plan.integrity_file_count == 0 {
            None
        } else {
            io::create_directory(&integrity_path, &self.governor, self.context)?;
            let directory = PrivateIntegrityDirectory::new(&integrity_path);
            self.hooks
                .hit(FaultPoint::GenerationIntegrityDirectoryCreated)?;
            Some(directory)
        };

        let mut built = Vec::new();
        built
            .try_reserve_exact(files.len())
            .map_err(|_| limit("generation build inventory allocation failed"))?;
        for (ordinal, input) in files.iter().enumerate() {
            let member = if plan.merkle_sidecar_bytes[ordinal] == 0 {
                self.build_flat_member(&staging.path, input)?
            } else {
                self.build_merkle_member(&staging.path, ordinal, input, &policy)?
            };
            built.push(member);
        }
        let manifest =
            ReplicaGenerationManifest::new_v2(parent_generation_digest, receiver, built)?;
        if manifest.file_count != plan.payload_file_count
            || manifest.total_bytes != plan.payload_total_bytes
            || manifest.integrity_file_count != plan.integrity_file_count
            || manifest.integrity_total_bytes != plan.integrity_total_bytes
        {
            return Err(corrupt(
                "generation integrity build output differs from its frozen plan",
            ));
        }
        let policy_digest = policy.canonical_digest();
        let receipt = GenerationIntegrityBuildReceipt {
            policy_digest: policy_digest.clone(),
            generation_digest: manifest.generation_digest.clone(),
            payload_file_count: manifest.file_count,
            payload_total_bytes: manifest.total_bytes,
            integrity_file_count: manifest.integrity_file_count,
            integrity_total_bytes: manifest.integrity_total_bytes,
            maximum_resident_bytes: plan.maximum_resident_bytes,
            reserved_capacity_bytes: capacity
                .as_ref()
                .map_or(0, DeviceCapacityPermit::reserved_bytes),
        };
        self.hooks
            .hit(FaultPoint::GenerationIntegrityReceiptFrozen)?;
        if let Some(directory) = cleanup.as_mut() {
            directory.disarm();
        }
        if let Some(capacity) = capacity {
            staging.integrity = Some(StagedIntegrityBuild {
                _policy_digest: policy_digest,
                generation_digest: manifest.generation_digest.clone(),
                payload_file_count: manifest.file_count,
                payload_total_bytes: manifest.total_bytes,
                integrity_file_count: manifest.integrity_file_count,
                integrity_total_bytes: manifest.integrity_total_bytes,
                _capacity: capacity,
            });
        }
        Ok((manifest, receipt))
    }

    fn freeze_integrity_build_plan(
        &self,
        files: &[GenerationBuildFile],
        policy: &GenerationIntegrityPolicy,
    ) -> Result<FrozenBuildPlan> {
        if files.is_empty() || files.len() > crate::MAX_GENERATION_FILES {
            return Err(limit("generation build file count is outside its limit"));
        }
        let mut previous: Option<&str> = None;
        let mut paths = BTreeSet::new();
        let mut receiver_count = 0_u8;
        let mut database_count = 0_u64;
        let mut payload_total_bytes = 0_u64;
        let mut integrity_file_count = 0_u64;
        let mut integrity_total_bytes = 0_u64;
        let mut maximum_resident_bytes = 0_usize;
        let mut merkle_sidecar_bytes = Vec::new();
        merkle_sidecar_bytes
            .try_reserve_exact(files.len())
            .map_err(|_| limit("generation build plan allocation failed"))?;
        for file in files {
            if previous.is_some_and(|value| value >= file.relative_path.as_str()) {
                return Err(corrupt("generation build inventory is not strictly sorted"));
            }
            if ancestors(&file.relative_path).any(|ancestor| paths.contains(ancestor)) {
                return Err(corrupt(
                    "generation build inventory has a file prefix conflict",
                ));
            }
            receiver_count = receiver_count
                .checked_add(u8::from(file.relative_path == crate::RECEIVER_CONTROL_PATH))
                .ok_or_else(|| limit("generation receiver count overflows"))?;
            database_count = database_count
                .checked_add(u64::from(
                    file.relative_path.starts_with(crate::DATABASE_PREFIX),
                ))
                .ok_or_else(|| limit("generation database count overflows"))?;
            payload_total_bytes = payload_total_bytes
                .checked_add(file.bytes)
                .ok_or_else(|| limit("generation payload bytes overflow"))?;
            let sidecar_bytes = if let Some(configuration) =
                policy.configuration_for(&file.relative_path, file.bytes)
            {
                let runtime = self
                    .integrity_runtime
                    .as_ref()
                    .ok_or_else(runtime_required)?;
                let tree = runtime.build_plan(file.bytes, configuration)?;
                maximum_resident_bytes = maximum_resident_bytes.max(tree.resident_bytes());
                integrity_file_count = integrity_file_count
                    .checked_add(1)
                    .ok_or_else(|| limit("generation integrity file count overflows"))?;
                integrity_total_bytes = integrity_total_bytes
                    .checked_add(tree.sidecar_bytes())
                    .ok_or_else(|| limit("generation integrity bytes overflow"))?;
                tree.sidecar_bytes()
            } else {
                0
            };
            merkle_sidecar_bytes.push(sidecar_bytes);
            previous = Some(&file.relative_path);
            paths.insert(file.relative_path.as_str());
        }
        if receiver_count != 1 || database_count == 0 {
            return Err(corrupt(
                "generation build requires one receiver and database members",
            ));
        }
        if integrity_total_bytes > policy.maximum_total_sidecar_bytes() {
            return Err(limit(
                "generation total sidecar bytes exceed the policy limit",
            ));
        }
        Ok(FrozenBuildPlan {
            merkle_sidecar_bytes,
            payload_file_count: files.len() as u64,
            payload_total_bytes,
            integrity_file_count,
            integrity_total_bytes,
            maximum_resident_bytes,
        })
    }

    fn reserve_integrity_build_capacity(
        &self,
        plan: &FrozenBuildPlan,
    ) -> Result<Option<DeviceCapacityPermit>> {
        if plan.integrity_file_count == 0 {
            return Ok(None);
        }
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let requested = capacity::generation_integrity_upper_bound(
            plan.merkle_sidecar_bytes
                .iter()
                .copied()
                .filter(|bytes| *bytes != 0),
            self.config.max_manifest_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        self.governor
            .reserve_capacity(
                filesystem.available_bytes,
                requested,
                self.config.capacity_emergency_reserve_bytes,
            )
            .map(Some)
    }

    fn reserve_integrity_build_memory(
        &self,
        plan: &FrozenBuildPlan,
    ) -> Result<Option<MemoryReservation>> {
        if plan.maximum_resident_bytes == 0 {
            return Ok(None);
        }
        let runtime = self
            .integrity_runtime
            .as_ref()
            .ok_or_else(runtime_required)?;
        runtime.reserve_bytes(plan.maximum_resident_bytes).map(Some)
    }

    fn build_flat_member(
        &self,
        root: &Path,
        input: &GenerationBuildFile,
    ) -> Result<GenerationFile> {
        let (file, before) = open_frozen(
            &root.join(&input.relative_path),
            input.bytes,
            &self.governor,
            self.context,
        )?;
        let mut reader = GovernedReader::new(file, self.governor.clone(), self.context);
        let digest = blake3_read_exact(&mut reader, input.bytes).map_err(stream_error)?;
        require_eof(&mut reader)?;
        let file = reader.into_inner();
        verify_frozen(
            &root.join(&input.relative_path),
            &file,
            before,
            &self.governor,
            self.context,
        )?;
        require_expected(input, &digest)?;
        self.hooks
            .hit(FaultPoint::GenerationIntegrityPayloadVerified)?;
        GenerationFile::new(
            input.relative_path.clone(),
            cognivium_common::stream_io::FileIntegrity {
                bytes: input.bytes,
                digest,
            },
        )
    }

    fn build_merkle_member(
        &self,
        root: &Path,
        ordinal: usize,
        input: &GenerationBuildFile,
        policy: &GenerationIntegrityPolicy,
    ) -> Result<GenerationFile> {
        let runtime = self
            .integrity_runtime
            .as_ref()
            .ok_or_else(runtime_required)?;
        let configuration = policy
            .configuration_for(&input.relative_path, input.bytes)
            .ok_or_else(|| corrupt("generation Merkle plan lost its selected policy"))?;
        let plan = runtime.build_plan(input.bytes, configuration)?;
        let source_path = root.join(&input.relative_path);
        let (source, before) =
            open_frozen(&source_path, input.bytes, &self.governor, self.context)?;
        let sidecar_path = integrity::absolute_sidecar_path(root, ordinal)?;
        let target = io::create_new_file(&sidecar_path, &self.governor, self.context)?;
        self.hooks
            .hit(FaultPoint::GenerationIntegritySidecarCreated)?;
        let mut reader = GovernedReader::new(source, self.governor.clone(), self.context);
        let mut writer = GovernedWriter::new(target, self.governor.clone(), self.context);
        let built = build_tree(&mut reader, &mut writer, &plan, runtime.registry())
            .map_err(map_integrity_error)?;
        self.hooks
            .hit(FaultPoint::GenerationIntegritySidecarWritten)?;
        let source = reader.into_inner();
        let target = writer.into_inner();
        verify_frozen(&source_path, &source, before, &self.governor, self.context)?;
        require_expected(input, &built.envelope.descriptor.file_digest)?;
        self.hooks
            .hit(FaultPoint::GenerationIntegrityPayloadVerified)?;
        io::sync_file(&target, &self.governor, self.context)?;
        self.hooks
            .hit(FaultPoint::GenerationIntegritySidecarSynced)?;
        drop(target);
        integrity::verify_tree_only_admitted(
            root,
            ordinal,
            &built.envelope,
            runtime,
            &self.governor,
            self.context,
        )?;
        self.hooks
            .hit(FaultPoint::GenerationIntegritySidecarReadback)?;
        GenerationFile::new_merkle(input.relative_path.clone(), built.envelope)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    bytes: u64,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    modified_seconds: i64,
    #[cfg(unix)]
    modified_nanoseconds: i64,
    #[cfg(unix)]
    changed_seconds: i64,
    #[cfg(unix)]
    changed_nanoseconds: i64,
    #[cfg(not(unix))]
    modified: std::time::SystemTime,
}

fn open_frozen(
    path: &Path,
    expected_bytes: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<(fs::File, FileIdentity)> {
    let named = named_identity(path, governor, context)?;
    if named.bytes != expected_bytes {
        return Err(corrupt(
            "generation source length differs from its frozen input",
        ));
    }
    let file = io::open_regular(path, governor, context)?;
    let opened = opened_identity(&file, governor, context)?;
    if opened != named {
        return Err(corrupt("generation source identity changed while opening"));
    }
    Ok((file, opened))
}

fn verify_frozen(
    path: &Path,
    file: &fs::File,
    expected: FileIdentity,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    if opened_identity(file, governor, context)? != expected
        || named_identity(path, governor, context)? != expected
    {
        return Err(corrupt("generation source identity changed while scanning"));
    }
    Ok(())
}

fn named_identity(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<FileIdentity> {
    metadata_result_operation(governor, context, || {
        let metadata = fs::symlink_metadata(path).map_err(crate::io_error)?;
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Err(corrupt("generation source is not a real regular file"));
        }
        file_identity(&metadata)
    })
}

fn opened_identity(
    file: &fs::File,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<FileIdentity> {
    metadata_result_operation(governor, context, || {
        let metadata = file.metadata().map_err(crate::io_error)?;
        if !metadata.is_file() {
            return Err(corrupt("opened generation source is not a regular file"));
        }
        file_identity(&metadata)
    })
}

fn file_identity(metadata: &fs::Metadata) -> Result<FileIdentity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(FileIdentity {
            bytes: metadata.len(),
            device: metadata.dev(),
            inode: metadata.ino(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(FileIdentity {
            bytes: metadata.len(),
            modified: metadata.modified().map_err(crate::io_error)?,
        })
    }
}

fn require_expected(input: &GenerationBuildFile, actual: &Digest) -> Result<()> {
    if input
        .expected_digest
        .as_ref()
        .is_some_and(|expected| expected != actual)
    {
        return Err(corrupt(format!(
            "generation source digest differs: {}",
            input.relative_path
        )));
    }
    Ok(())
}

fn require_eof(reader: &mut impl Read) -> Result<()> {
    let mut extra = [0_u8; 1];
    loop {
        match reader.read(&mut extra) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(corrupt("generation source exceeds its frozen length")),
            Err(value) if value.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(value) => return Err(stream_error(value)),
        }
    }
}

fn stream_error(value: std::io::Error) -> StableError {
    if let Some(stable) = value
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        stable.clone()
    } else {
        crate::io_error(value)
    }
}

fn map_integrity_error(value: StableError) -> StableError {
    match value.code.as_str() {
        "MEMORY_BUDGET_EXCEEDED" | "MEMORY_SIZE_OVERFLOW" => value,
        "INTEGRITY_TREE_IO" => StableError::new("REPLICATION_IO", value.message),
        "INTEGRITY_TREE_LIMIT" => StableError::new("REPLICA_GENERATION_LIMIT", value.message),
        "INTEGRITY_TREE_ALGORITHM_UNAVAILABLE" => value,
        _ => corrupt(format!("generation integrity build failed: {value}")),
    }
}

fn runtime_required() -> StableError {
    error(
        "REPLICA_INTEGRITY_RUNTIME_REQUIRED",
        "Merkle build policy requires a governed integrity runtime",
    )
}

fn limit(message: impl Into<String>) -> StableError {
    error("REPLICA_GENERATION_LIMIT", message)
}

struct PrivateIntegrityDirectory<'a> {
    path: &'a Path,
    armed: bool,
}

impl<'a> PrivateIntegrityDirectory<'a> {
    fn new(path: &'a Path) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PrivateIntegrityDirectory<'_> {
    fn drop(&mut self) {
        if self.armed {
            io::remove_private(self.path);
        }
    }
}
