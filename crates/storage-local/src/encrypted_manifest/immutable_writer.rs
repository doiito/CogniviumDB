//! Governed encrypted Base/Run staging. The caller holds the database root
//! lock and must publish the returned binding through the v7 Control owner.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_common::{Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{KeyProvider, ObjectIdentity, ObjectKind};
use cognivium_envelope_immutable::{
    EncryptedSink, ImmutableBinding, ReencryptRequest, maximum_physical_bytes, reencrypt_immutable,
};
use cognivium_resource_governor::stream_io::metadata_result_operation;
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, current_io_context, filesystem_available_bytes,
};

use super::files::AdmittedControlPair;
use super::{EncryptedFileBinding, root::TrustedEncryptedRoot};
use crate::config::LocalStorageConfig;
use crate::file_source::FileByteSource;
use crate::manifest::FileRole;
use crate::{metadata_io, publisher};

pub(crate) struct EncryptedStageContext<'a> {
    pub database_dir: &'a Path,
    pub config: &'a LocalStorageConfig,
    pub governor: &'a DeviceIoGovernor,
    pub memory: &'a SharedMemoryBudget,
    pub provider: &'a dyn KeyProvider,
    pub root: TrustedEncryptedRoot<'a>,
    pub physical_metrics: &'a Arc<crate::physical_metrics::PhysicalMetrics>,
}

#[derive(Debug)]
pub(crate) struct EncryptedStagedImmutable {
    sink: EncryptedSink<publisher::StagedImmutable>,
    identity: ObjectIdentity,
    file_id: String,
    name: String,
    key_id: String,
    origin: Arc<crate::physical_metrics::PhysicalMetrics>,
    account: SharedMemoryBudget,
    control_pair: Option<AdmittedControlPair>,
    _capacity: DeviceCapacityPermit,
}

pub(crate) struct StorageReencryptRequest<'a> {
    pub source_path: &'a Path,
    pub source_key_id: &'a str,
    pub source_identity: ObjectIdentity,
    pub source_binding: ImmutableBinding,
    pub target_object_id: [u8; 16],
    pub target_ordinal: usize,
    pub role: FileRole,
}

pub(crate) struct ReencryptedImmutable {
    pub name: String,
    pub binding: EncryptedFileBinding,
    pub data: PreparedDataOutput,
}

mod durability;
pub(crate) use durability::{PreparedDataOutput, PreparedDataOutputs};

struct PreparedOutput {
    staged: publisher::StagedImmutable,
    identity: ObjectIdentity,
    file_id: String,
    name: String,
    capacity: DeviceCapacityPermit,
}

impl EncryptedStagedImmutable {
    pub(crate) fn begin(
        context: EncryptedStageContext<'_>,
        generation: u64,
        ordinal: usize,
        role: FileRole,
    ) -> Result<Self> {
        Self::begin_with_creation_hook(context, generation, ordinal, role, || Ok(None))
    }

    /// Existing admission precedes the caller's publication responsibility.
    /// The callback runs immediately before the first namespace mutation.
    pub(crate) fn begin_with_creation_hook(
        context: EncryptedStageContext<'_>,
        generation: u64,
        ordinal: usize,
        role: FileRole,
        before_create: impl FnOnce()
            -> Result<Option<crate::publisher::staging_cleanup::CleanupTracker>>,
    ) -> Result<Self> {
        let maximum_logical = maximum_logical_output_bytes(context.config, role)?;
        let PreparedOutput {
            staged,
            identity,
            file_id,
            name,
            capacity,
        } = prepare_output_with_creation_hook(
            &context,
            generation,
            ordinal,
            role,
            None,
            before_create,
        )?;
        let sink = EncryptedSink::new(
            staged,
            context.provider,
            context.root.active_key_id,
            identity,
            maximum_logical,
            context.memory,
        )
        .map_err(crypto_error)?;
        Ok(Self {
            sink,
            identity,
            file_id,
            name,
            key_id: context.root.active_key_id.to_owned(),
            origin: context.physical_metrics.clone(),
            account: context.memory.clone(),
            control_pair: None,
            _capacity: capacity,
        })
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(in crate::encrypted_manifest) fn with_control_pair(
        mut self,
        admitted: AdmittedControlPair,
    ) -> Self {
        self.control_pair = Some(admitted);
        self
    }

    #[cfg(test)]
    pub(crate) fn finish(self) -> Result<(PathBuf, EncryptedFileBinding)> {
        let finished = self.finish_ciphertext()?;
        let path = finished.staged.commit()?;
        Ok((path, finished.binding))
    }

    /// Private prepared output; Control must finish its directory obligation.
    pub(crate) fn finish_for_control(
        self,
    ) -> Result<(PathBuf, EncryptedFileBinding, PreparedDataOutput)> {
        let finished = self.finish_ciphertext()?;
        let (path, synced) = finished.staged.link_for_control()?;
        let data = PreparedDataOutput::new(
            synced,
            finished.origin,
            finished.account,
            finished.identity,
            finished.binding.physical_digest,
            &path,
        )
        .with_control_pair(finished.control_pair);
        Ok((path, finished.binding, data))
    }

    fn finish_ciphertext(self) -> Result<FinishedEncryptedOutput> {
        let Self {
            sink,
            identity,
            file_id,
            key_id,
            origin,
            account,
            control_pair,
            _capacity,
            ..
        } = self;
        if sink.logical_len() == 0 {
            return Err(corrupt("encrypted Storage output is empty"));
        }
        let (mut staged, binding) = sink.finish().map_err(crypto_error)?;
        staged.confirm_physical_length(binding.physical_bytes);
        Ok(FinishedEncryptedOutput {
            staged,
            identity,
            origin,
            account,
            control_pair,
            _capacity,
            binding: EncryptedFileBinding {
                file_id,
                object_id: identity.object_id,
                generation: identity.generation,
                key_id,
                logical_bytes: binding.logical_bytes,
                logical_digest: binding.logical_digest,
                physical_bytes: binding.physical_bytes,
                physical_digest: binding.physical_digest,
                header_digest: binding.header_digest,
                terminal_digest: binding.terminal_digest,
                data_frames: binding.data_frames,
            },
        })
    }
}

struct FinishedEncryptedOutput {
    staged: publisher::StagedImmutable,
    identity: ObjectIdentity,
    binding: EncryptedFileBinding,
    origin: Arc<crate::physical_metrics::PhysicalMetrics>,
    account: SharedMemoryBudget,
    control_pair: Option<AdmittedControlPair>,
    _capacity: DeviceCapacityPermit,
}

pub(in crate::encrypted_manifest) fn reencrypt_file(
    context: EncryptedStageContext<'_>,
    request: StorageReencryptRequest<'_>,
    control_pair: AdmittedControlPair,
) -> Result<ReencryptedImmutable> {
    let maximum_logical = maximum_logical_output_bytes(context.config, request.role)?;
    let PreparedOutput {
        staged,
        identity,
        file_id,
        name,
        capacity: _capacity,
    } = prepare_output(
        &context,
        request.source_identity.generation,
        request.target_ordinal,
        request.role,
        Some(request.target_object_id),
    )?;
    let source = FileByteSource::open(request.source_path, context.governor.clone())?;
    let (mut staged, binding) = reencrypt_immutable(
        source,
        staged,
        context.provider,
        ReencryptRequest {
            source_key_id: request.source_key_id,
            source_identity: request.source_identity,
            source_binding: request.source_binding,
            target_key_id: context.root.active_key_id,
            target_identity: identity,
            max_logical_bytes: maximum_logical,
        },
        context.memory,
    )
    .map_err(crypto_error)?;
    staged.confirm_physical_length(binding.physical_bytes);
    let (path, synced) = staged.link_for_control()?;
    let data = PreparedDataOutput::new(
        synced,
        context.physical_metrics.clone(),
        context.memory.clone(),
        identity,
        binding.physical_digest,
        &path,
    )
    .with_control_pair(Some(control_pair));
    Ok(ReencryptedImmutable {
        name,
        data,
        binding: EncryptedFileBinding {
            file_id,
            object_id: identity.object_id,
            generation: identity.generation,
            key_id: context.root.active_key_id.to_owned(),
            logical_bytes: binding.logical_bytes,
            logical_digest: binding.logical_digest,
            physical_bytes: binding.physical_bytes,
            physical_digest: binding.physical_digest,
            header_digest: binding.header_digest,
            terminal_digest: binding.terminal_digest,
            data_frames: binding.data_frames,
        },
    })
}

fn prepare_output(
    context: &EncryptedStageContext<'_>,
    generation: u64,
    ordinal: usize,
    role: FileRole,
    object_id: Option<[u8; 16]>,
) -> Result<PreparedOutput> {
    prepare_output_with_creation_hook(context, generation, ordinal, role, object_id, || Ok(None))
}

fn prepare_output_with_creation_hook(
    context: &EncryptedStageContext<'_>,
    generation: u64,
    ordinal: usize,
    role: FileRole,
    object_id: Option<[u8; 16]>,
    before_create: impl FnOnce() -> Result<Option<crate::publisher::staging_cleanup::CleanupTracker>>,
) -> Result<PreparedOutput> {
    context.config.validate()?;
    context
        .root
        .validate_disk(context.database_dir, context.governor)?;
    if generation == 0 || ordinal > 9_999 {
        return Err(corrupt("encrypted Storage output identity is invalid"));
    }
    let io_context = current_io_context();
    let directory = context.database_dir.join("base");
    let metadata = metadata_io::symlink_metadata(&directory, context.governor, io_context)?;
    if !metadata.file_type().is_dir()
        || metadata_io::optional_symlink_metadata(
            &directory.join("MANIFEST.json"),
            context.governor,
            io_context,
        )?
        .is_some()
    {
        return Err(corrupt("encrypted Storage output namespace is invalid"));
    }
    let head = metadata_io::optional_symlink_metadata(
        &directory.join("MANIFEST.head"),
        context.governor,
        io_context,
    )?
    .ok_or_else(|| corrupt("encrypted Storage head is missing"))?;
    if !head.file_type().is_file() {
        return Err(corrupt("encrypted Storage head is not a regular file"));
    }
    let maximum_physical = maximum_physical_output_bytes(context.config, role)?;
    let available = metadata_result_operation(context.governor, io_context, || {
        filesystem_available_bytes(&directory)
    })?;
    let capacity = context.governor.reserve_capacity(
        available,
        maximum_physical,
        context.config.storage_capacity_emergency_reserve_bytes,
    )?;
    let object_id = match object_id {
        Some(object_id) => object_id,
        None => random_object_id()?,
    };
    if object_id == [0; 16] {
        return Err(corrupt("encrypted Storage object ID is zero"));
    }
    let identity = ObjectIdentity {
        database_id: context.root.database_id,
        security_domain: context.root.security_domain,
        object_id,
        generation,
        kind: match role {
            FileRole::Base => ObjectKind::Storage,
            FileRole::DeltaRun => ObjectKind::Delta,
        },
    };
    let file_id = publisher::file_id(generation, ordinal);
    let name = match role {
        FileRole::Base => format!("{}.enc", publisher::base_name(generation, ordinal)),
        FileRole::DeltaRun => format!("{}.enc", publisher::run_name(generation, ordinal)),
    };
    let progress = context.physical_metrics.track_file()?;
    let cleanup = before_create()?;
    let staged = publisher::stage_immutable_governed(&directory, &name, context.governor)?
        .with_cleanup(cleanup)
        .with_physical_bytes(progress);
    Ok(PreparedOutput {
        staged,
        identity,
        file_id,
        name,
        capacity,
    })
}

fn random_object_id() -> Result<[u8; 16]> {
    let mut object_id = [0; 16];
    getrandom::fill(&mut object_id)
        .map_err(|_| StableError::new("STORAGE_ENCRYPTION_ERROR", "object ID unavailable"))?;
    Ok(object_id)
}

pub(crate) fn maximum_physical_output_bytes(
    config: &LocalStorageConfig,
    role: FileRole,
) -> Result<u64> {
    maximum_physical_bytes(maximum_logical_output_bytes(config, role)?).map_err(|_| limit())
}

fn maximum_logical_output_bytes(config: &LocalStorageConfig, role: FileRole) -> Result<u64> {
    let bytes = match role {
        FileRole::Base => config
            .max_base_segment_bytes
            .min(config.columnar.max_segment_bytes),
        FileRole::DeltaRun => config
            .columnar
            .max_segment_bytes
            .checked_add(1_024)
            .ok_or_else(limit)?,
    };
    u64::try_from(bytes).map_err(|_| limit())
}

impl Read for EncryptedStagedImmutable {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.sink.read(buffer)
    }
}

impl Write for EncryptedStagedImmutable {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.sink.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.sink.flush()
    }
}

impl Seek for EncryptedStagedImmutable {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.sink.seek(position)
    }
}

fn crypto_error(error: io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    match error.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => StableError {
            code: "STORAGE_ENCRYPTION_RETRY".into(),
            message: "encrypted Storage writer temporarily unavailable".into(),
            retryable: true,
        },
        io::ErrorKind::PermissionDenied => {
            StableError::new("STORAGE_KEY_DENIED", "encrypted Storage writer key denied")
        }
        io::ErrorKind::InvalidInput => limit(),
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
            corrupt("encrypted Storage writer verification failed")
        }
        _ => StableError::new("IO_ERROR", "encrypted Storage writer I/O failed"),
    }
}

fn corrupt(message: &'static str) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

fn limit() -> StableError {
    StableError::new(
        "STORAGE_LIMIT",
        "encrypted Storage writer exceeds configured limit",
    )
}
