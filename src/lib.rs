#![forbid(unsafe_code)]

pub mod api;
pub mod config;
pub mod device_io;
pub mod engine;
pub mod error;
#[cfg(feature = "hdd-benchmark")]
pub mod hdd_benchmark;
pub mod model;
pub mod retrieval;
pub(crate) mod statistics;
pub mod wal;
pub(crate) mod wire_json;

pub use cognivium_retention_catalog::{
    DEFAULT_MAX_RETENTION_BUILDING_GENERATIONS, DEFAULT_MAX_RETENTION_CONFIG_BYTES,
    DEFAULT_MAX_RETENTION_HISTORY_GENERATIONS, DEFAULT_MAX_RETENTION_LIVE_GENERATIONS,
    RetentionCatalogLimits,
};
pub use cognivium_retention_control_api::{
    RetentionBuildIoProgress, RetentionBuildProgressResponse, RetentionBuildRequest,
    RetentionCatchUpRequest, RetentionCatchUpResponse, RetentionDiscardFailedRequest,
    RetentionFailRequest, RetentionGenerationMetadata, RetentionGenerationsRequest,
    RetentionGenerationsResponse, RetentionHealthResponse, RetentionInspectionLimits,
    RetentionLifecycleState, RetentionReadRequest, RetentionReadRuntimePhase,
    RetentionReclaimRequest, RetentionReclamationContinuation, RetentionReclamationDisposition,
    RetentionReclamationPlanRequest, RetentionReclamationPlanResponse, RetentionReclamationPlanRow,
    RetentionRegisterRequest, RetentionScrubRequest, RetentionScrubResponse, RetentionScrubScope,
    RetentionSwitchBody, RetentionSwitchLimits, RetentionSwitchRequest,
    RetentionTerminalHttpResponse, RetentionTerminalKind, RetentionTerminalResponse,
    RetentionWriteResponse,
};
pub use engine::{
    RetentionBuildFailure, RetentionBuildProgress, RetentionBuildReceipt, RetentionCatchUpReceipt,
    RetentionCaughtUpGeneration, RetentionGenerationsPage, RetentionManageScope,
    RetentionReadScope, RetentionReclamationPlanPage, RetentionScrubReceipt,
    RetentionTerminalProgress, RetentionTerminalReceipt, RetentionWriteReceipt,
};

pub use cognivium_common::{Deadline, SharedMemoryBudget};
pub use cognivium_index_ordered::{
    BUILTIN_ORDERED_IDENTITY_PROVIDER, OrderedIdentityProvider, OrderedIdentityProviderKey,
    OrderedIdentityProviderRegistry, PersistentAvlOrderedIdentityProvider,
};
pub use cognivium_integrity_tree::{
    AlgorithmKey as IntegrityAlgorithmKey, IntegrityTreeAlgorithm, IntegrityTreeRegistry,
    TreeLimits as IntegrityTreeLimits,
};
pub use cognivium_recovery_pack_local::{PackCompression, RecoveryPackConfig};
pub use cognivium_replication_api::{
    LineageId, ReplicaId, ReplicationAcknowledgement, ReplicationBatch, ReplicationSeed, SourceId,
};
pub use cognivium_replication_local::{
    GenerationIntegrityPolicy, LocalReplicationConfig, PackageReclamationReceipt,
};
pub use cognivium_resource_governor::{
    DEFAULT_IO_DEADLINE_SLACK_MILLIS, DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES,
    DEFAULT_QUERY_WIRE_MEMORY_HARD_BYTES, DeviceIdentity, DeviceIoOperationLimits,
    DeviceIoOperationObserver, DeviceIoOperationReceipt, DeviceIoRegistry,
    DeviceIoRegistrySnapshot, IoClass, IoDirection, IoGovernorConfig, IoWeights,
    OPERATION_OBSERVER_MEMORY_BYTES, ResourceGovernorConfig,
};
pub use cognivium_retention_runtime::RetentionBuildPhysicalObservation;
pub use cognivium_storage_api::{CheckpointRange, RangeCheckpoint, RangeCheckpointStats};
pub use cognivium_storage_columnar::PayloadCompression;
pub use cognivium_storage_local::LocalStorageConfig;
pub use cognivium_wal::WalConfig;
pub use device_io::{
    DEVICE_IDENTITY_RESOLUTION_RECEIPT_VERSION, DatabaseRuntime, DeviceIdentityResolutionContext,
    DeviceIdentityResolutionReceipt, DeviceIdentityResolver, FilesystemDeviceIdentityResolver,
};
pub use engine::QUERY_FAILURE_RECEIPT_VERSION;
pub use engine::database_root_format_digest;
pub use engine::{
    ArtifactPurgeConfig, Database, DatabaseAccessMode, DatabaseConfig, DeletionGovernanceApproval,
    DeletionHoldReleaseRequest, DeletionHoldRequest, DeletionReconcileReceipt,
    DeletionReconcileRequest, DeletionScheduleCandidate, DeletionScheduleCursor,
    DeletionSchedulePage, DeletionSchedulePageRequest, DeletionSweepReceipt, DeletionSweepRequest,
    EngineRepairSemanticConfig, EngineRepairSemanticVerifier, GenerationReclamationReceipt,
    ManagedGenerationBuildSummary, ManagedReplicaInstallReceipt, ManagedReplicaInstallRequest,
    ManagedReplicaQueryLease, ManagedReplicaRefreshReceipt, ManagedReplicaRepairConfig,
    ManagedReplicaRepairPublishedReceipt, ManagedReplicaRepairReceipt, ManagedReplicaRepairRequest,
    ManagedReplicaRepairResourceReceipt, ManagedReplicaRepairSemanticCertificationReceipt,
    ManagedReplicaRepairSemanticCertificationRequest,
    ManagedReplicaRepairSemanticCertificationResourceReceipt, ManagedReplicaRepairSourceReceipt,
    ManagedReplicaScrubReceipt, ManagedReplicaScrubStatus, ManagedReplicaSeedReceipt,
    ManagedReplicaSeedRequest, ManagedReplicaService, MemoryFeedbackPrincipal,
    ObservationQuarantineConfig, PackageSource, QueryFailure, QueryPageConfig, RecoveryConfig,
    RecoveryStats, ReplicationExportRequest, ReplicationGenerationConfig,
    ReplicationGenerationFormat, ReplicationInstallConfig, ReplicationInstallPlanSummary,
    ReplicationRetentionStatus, ReplicationScrubConfig, ReplicationSourceEnableRequest,
    ReplicationSourceStatus, RetentionRuntimeConfig, RetentionRuntimePhase,
    RetentionRuntimeSnapshot,
};
pub use error::{Error, Result};
