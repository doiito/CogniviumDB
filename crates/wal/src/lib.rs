//! Framed WAL foundation. The embedder must exclude other writers/processes for
//! the complete instance lifetime; the Database layer supplies the kernel lock.
//! Read-only inspection likewise requires an externally stable directory view.
#![forbid(unsafe_code)]

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
};

mod capacity;
mod config;
mod deadline_io;
#[allow(dead_code, reason = "encrypted WAL segment owner is not wired yet")]
mod encrypted_io;
#[allow(dead_code, reason = "encrypted WAL manifest owner is not wired yet")]
mod encrypted_manifest;
#[allow(dead_code, reason = "v4 WAL root and segment owner are not wired yet")]
mod encrypted_manifest_files;
#[allow(dead_code, reason = "encrypted WAL head publication is not wired yet")]
mod encrypted_manifest_head;
#[allow(
    dead_code,
    reason = "encrypted WAL manifest file owner is not wired yet"
)]
mod encrypted_manifest_stream;
// The new format is staged until the WAL owner gains a KMS-backed writer and
// recovery path. Keep its checked codec in production builds for that wiring.
#[allow(
    dead_code,
    reason = "encrypted WAL writer and recovery are not wired yet"
)]
mod encrypted_record;
#[allow(
    dead_code,
    reason = "encrypted WAL recovery is not wired to Engine yet"
)]
mod encrypted_recovery;
#[allow(
    dead_code,
    reason = "encrypted WAL root policy is not wired to Engine yet"
)]
mod encrypted_root_policy;
#[allow(dead_code, reason = "encrypted WAL runtime is not wired to Engine yet")]
mod encrypted_runtime;
pub use encrypted_manifest::UnresolvedCommitRange as EncryptedWalUnresolvedCommitRange;
pub use encrypted_runtime::{
    AuthenticatedEncryptedWalBackupSnapshot, AuthenticatedEncryptedWalControlVersion,
    AuthenticatedEncryptedWalFreeze, EncryptedWalBackupFile, EncryptedWalBackupFileName,
    EncryptedWalBackupSnapshot, EncryptedWalBackupView, EncryptedWalControlVersion,
    EncryptedWalFreezeRequest, EncryptedWalHistoryLease, EncryptedWalKeyDependencySnapshot,
    EncryptedWalRangeInspection, EncryptedWalReadOnly, EncryptedWalRecoveryCoverage,
    EncryptedWalResources, EncryptedWalRetentionPlan, EncryptedWalRetentionPlanMode,
    EncryptedWalRetentionPublicationRequest, EncryptedWalRetirement, EncryptedWalRuntime,
    EncryptedWalSettlementProof, OwnedEncryptedRoot, PreparedEncryptedWalFreeze,
    PreparedEncryptedWalRetentionPublication, RotatedEncryptedWalAppend,
};
#[allow(dead_code, reason = "encrypted WAL segment owner is not wired yet")]
mod encrypted_segment;
#[allow(dead_code, reason = "v4 segment owner is not wired to Engine yet")]
mod encrypted_segment_files;
pub use encrypted_segment_files::{
    AuthenticatedEncryptedWalCurrentPrefix, EncryptedWalCurrentPrefix,
};
#[allow(dead_code, reason = "v4 commit witness file owner is not wired yet")]
mod encrypted_witness;
mod faults;
mod files;
mod frame;
mod manifest;
mod model;
mod namespace;
mod publication_error;
mod range_visit;
mod reclaim;
mod recovery;
mod recovery_memory;
mod retention;
mod rotation;
mod writer;
pub use capacity::WalCapacitySnapshot;
pub use config::{
    DEFAULT_RECOVERY_MEMORY_HARD_BYTES, MAX_RECOVERY_MEMORY_HARD_BYTES, OpenMode, WalConfig,
};
#[cfg(any(test, feature = "fault-injection"))]
pub use faults::{FaultAction, FaultController, FaultPoint};
pub use model::{
    RecoveredFrame, SegmentDescriptor, WalHealth, WalInspection, WalManifest, WalReclaimReport,
    WalRetentionAnchor, WalRetentionPublication,
};
pub use namespace::{EncryptedReclaimReport, WalNamespaceSnapshot};
pub use range_visit::{
    WalCommitRange, WalRangeInspection, visit_range, visit_range_with_governor,
    visit_range_with_governor_and_context, visit_range_with_resources_and_context,
};
pub use recovery_memory::{WalRecoveryMemory, WalRecoveryMemorySnapshot};

/// Maximum canonical payload accepted by one WAL frame.
pub const MAX_FRAME_PAYLOAD_BYTES: usize = frame::MAX_FRAME_BYTES as usize;

#[derive(Debug)]
pub struct SegmentedWal {
    directory: PathBuf,
    file: File,
    manifest: WalManifest,
    valid_len: u64,
    config: WalConfig,
    last_seq: u64,
    health: WalHealth,
    hooks: faults::Hooks,
    device_io: DeviceIoGovernor,
    capacity: capacity::WalCapacityState,
    namespace: Arc<namespace::WalNamespaceCounters>,
    recovery_memory: WalRecoveryMemory,
    read_only: bool,
}

impl SegmentedWal {
    pub fn open(
        database_dir: &Path,
        max_segment_bytes: u64,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        Self::open_with_config(
            database_dir,
            WalConfig {
                segment_bytes: max_segment_bytes,
                ..Default::default()
            },
            OpenMode::OpenOrCreate,
        )
    }
    pub fn open_with_config(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        Self::open_with_governor(database_dir, config, mode, default_governor()?)
    }

    pub fn open_with_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        let recovery_memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        Self::open_with_resources(database_dir, config, mode, device_io, recovery_memory)
    }

    pub fn open_with_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        Self::open_with_hooks(
            database_dir,
            config,
            mode,
            faults::Hooks::default(),
            device_io,
            recovery_memory,
        )
    }
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: FaultController,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        Self::open_with_faults_and_governor(
            database_dir,
            config,
            mode,
            controller,
            default_governor()?,
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults_and_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: FaultController,
        device_io: DeviceIoGovernor,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        let recovery_memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        Self::open_with_faults_and_resources(
            database_dir,
            config,
            mode,
            controller,
            device_io,
            recovery_memory,
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults_and_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: FaultController,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        Self::open_with_hooks(
            database_dir,
            config,
            mode,
            faults::Hooks { controller },
            device_io,
            recovery_memory,
        )
    }
    fn open_with_hooks(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        hooks: faults::Hooks,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        let mut frames = Vec::new();
        let wal = Self::open_with_visitor_hooks(
            database_dir,
            config,
            mode,
            hooks,
            device_io,
            recovery_memory.clone(),
            &mut |frame| recovery_memory.push_frame(&mut frames, frame),
        )?;
        Ok((wal, frames))
    }

    /// Validate payloads without collecting frames. The callback must only stage
    /// transient state: sealed digests are checked after their last frame. Callback
    /// failure occurs before existing WAL synchronization or tail truncation.
    pub fn open_with_visitor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<Self> {
        Self::open_with_visitor_and_governor(
            database_dir,
            config,
            mode,
            default_governor()?,
            visitor,
        )
    }

    pub fn open_with_visitor_and_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<Self> {
        let recovery_memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        Self::open_with_visitor_and_resources(
            database_dir,
            config,
            mode,
            device_io,
            recovery_memory,
            visitor,
        )
    }

    pub fn open_with_visitor_and_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
        mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<Self> {
        Self::open_with_visitor_hooks(
            database_dir,
            config,
            mode,
            faults::Hooks::default(),
            device_io,
            recovery_memory,
            &mut visitor,
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_visitor_and_faults(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: FaultController,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<Self> {
        Self::open_with_visitor_faults_and_governor(
            database_dir,
            config,
            mode,
            controller,
            default_governor()?,
            visitor,
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_visitor_faults_and_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: FaultController,
        device_io: DeviceIoGovernor,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<Self> {
        let recovery_memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        Self::open_with_visitor_faults_and_resources(
            database_dir,
            config,
            mode,
            controller,
            device_io,
            recovery_memory,
            visitor,
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_visitor_faults_and_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: FaultController,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
        mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<Self> {
        Self::open_with_visitor_hooks(
            database_dir,
            config,
            mode,
            faults::Hooks { controller },
            device_io,
            recovery_memory,
            &mut visitor,
        )
    }

    fn open_with_visitor_hooks(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        hooks: faults::Hooks,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<Self> {
        config.validate()?;
        recovery_memory.validate_limit(config.recovery_memory_hard_bytes)?;
        let health = WalHealth::default();
        let namespace = Arc::new(namespace::WalNamespaceCounters::default());
        let scanned = recovery::open(
            database_dir,
            &config,
            mode,
            recovery::OpenResources {
                hooks: &hooks,
                health: &health,
                governor: &device_io,
                namespace: &namespace,
                recovery_memory: &recovery_memory,
            },
            visitor,
        )?;
        let inspection = scanned.inspection;
        Ok(Self {
            directory: database_dir.join("wal"),
            file: scanned.current,
            manifest: inspection.manifest,
            valid_len: inspection.valid_current_bytes,
            config,
            last_seq: inspection.recovered_head,
            health,
            hooks,
            device_io,
            capacity: capacity::WalCapacityState::default(),
            namespace,
            recovery_memory,
            read_only: mode == OpenMode::ExistingReadOnly,
        })
    }
    pub(crate) fn require_writable(&self) -> Result<()> {
        if self.read_only {
            return Err(StableError::new(
                "WAL_READ_ONLY",
                "read-only WAL cannot publish, append, rotate or reclaim",
            ));
        }
        Ok(())
    }
    /// Payload-aware callers may cross-check, but never override, the frame ordinal.
    pub fn set_recovered_head(&mut self, commit_seq: u64) -> Result<()> {
        self.health.ensure_healthy()?;
        if commit_seq != self.last_seq {
            return Err(model::corrupt(
                "payload sequence differs from recovered physical WAL head",
            ));
        }
        Ok(())
    }
    pub fn health(&self) -> WalHealth {
        self.health.clone()
    }
    pub fn manifest(&self) -> &WalManifest {
        &self.manifest
    }
    pub fn current_path(&self) -> PathBuf {
        files::segment_path(&self.directory, self.manifest.current_segment_id)
    }
    pub fn valid_len(&self) -> u64 {
        self.valid_len
    }
    pub fn head(&self) -> u64 {
        self.last_seq
    }
    pub fn config(&self) -> &WalConfig {
        &self.config
    }
    pub fn device_io(&self) -> &DeviceIoGovernor {
        &self.device_io
    }
    pub fn capacity_snapshot(&self) -> WalCapacitySnapshot {
        self.capacity.snapshot()
    }
    pub fn namespace_snapshot(&self) -> WalNamespaceSnapshot {
        self.namespace.snapshot()
    }
    pub fn recovery_memory(&self) -> &WalRecoveryMemory {
        &self.recovery_memory
    }
    pub fn recovery_memory_snapshot(&self) -> WalRecoveryMemorySnapshot {
        self.recovery_memory.snapshot()
    }
    pub fn retention_anchor(&self) -> Option<&WalRetentionAnchor> {
        self.manifest.retention_anchor.as_ref()
    }
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn fault_controller(&self) -> FaultController {
        self.hooks.controller.clone()
    }
}

/// Offline read-only validation: no file creation, synchronization, truncation or GC.
/// The caller must exclude concurrent writers for a coherent inspection.
pub fn inspect(database_dir: &Path, config: &WalConfig) -> Result<WalInspection> {
    inspect_with_governor(database_dir, config, &default_governor()?)
}

pub fn inspect_with_governor(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
) -> Result<WalInspection> {
    let recovery_memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    inspect_with_resources(database_dir, config, device_io, &recovery_memory)
}

pub fn inspect_with_resources(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    recovery_memory: &WalRecoveryMemory,
) -> Result<WalInspection> {
    config.validate()?;
    recovery_memory.validate_limit(config.recovery_memory_hard_bytes)?;
    let namespace = namespace::WalNamespaceCounters::default();
    Ok(recovery::scan(
        &database_dir.join("wal"),
        config,
        false,
        device_io,
        IoContext::maintenance(),
        &namespace,
        recovery_memory,
    )?
    .inspection)
}

pub fn verify(database_dir: &Path) -> Result<Vec<RecoveredFrame>> {
    Ok(inspect(database_dir, &WalConfig::default())?.frames)
}

#[derive(Debug)]
pub struct WalStreamInspection {
    pub manifest: WalManifest,
    pub recovered_head: u64,
    pub valid_current_bytes: u64,
    pub observed_current_bytes: u64,
    pub namespace: WalNamespaceSnapshot,
    pub recovery_memory: WalRecoveryMemorySnapshot,
}

/// Bounded, read-only frame traversal over a caller-pinned namespace. Callbacks
/// must not publish effects until the entire scan succeeds (sealed hashes follow
/// their frames). The caller decides whether a legal incomplete tail is allowed.
pub fn visit(
    database_dir: &Path,
    config: &WalConfig,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalStreamInspection> {
    visit_with_governor(database_dir, config, &default_governor()?, visitor)
}

pub fn visit_with_governor(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalStreamInspection> {
    visit_with_governor_and_context(
        database_dir,
        config,
        device_io,
        IoContext::commit_recovery(),
        visitor,
    )
}

pub fn visit_with_governor_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    context: IoContext,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalStreamInspection> {
    let recovery_memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    visit_with_resources_and_context(
        database_dir,
        config,
        device_io,
        &recovery_memory,
        context,
        visitor,
    )
}

pub fn visit_with_resources_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    recovery_memory: &WalRecoveryMemory,
    context: IoContext,
    mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalStreamInspection> {
    config.validate()?;
    recovery_memory.validate_limit(config.recovery_memory_hard_bytes)?;
    let namespace = namespace::WalNamespaceCounters::default();
    let scanned = recovery::scan_with(
        &database_dir.join("wal"),
        config,
        false,
        recovery::ScanResources {
            governor: device_io,
            context,
            namespace: &namespace,
            recovery_memory,
        },
        &mut visitor,
    )?
    .inspection;
    Ok(WalStreamInspection {
        manifest: scanned.manifest,
        recovered_head: scanned.recovered_head,
        valid_current_bytes: scanned.valid_current_bytes,
        observed_current_bytes: scanned.observed_current_bytes,
        namespace: namespace.snapshot(),
        recovery_memory: recovery_memory.snapshot(),
    })
}

fn default_governor() -> Result<DeviceIoGovernor> {
    DeviceIoGovernor::new(IoGovernorConfig::default())
}

#[cfg(test)]
mod tests;
