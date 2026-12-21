#![forbid(unsafe_code)]

pub mod api;
pub use cognivium_common::{
    ResourceBudget as CandidateBudget, StableError as CandidateFilterError,
};
pub use cognivium_index_api::CandidateEligibility;
pub use cognivium_index_api::sparse::{
    SparseEmbedding, SparseEntry, SparseInferenceUsage, SparseModelIdentity,
};
pub use cognivium_learned_sparse_fastembed::bge_m3::{BgeM3Batch, BgeM3Row, BgeM3Tokenizer};
pub use cognivium_learned_sparse_model::bge_m3::{
    BGE_M3_DIMENSIONS, BgeM3, BgeM3Precision, BgeM3SparseRow,
};
pub use cognivium_semantic::GraphPattern;
pub use cognivium_types::ScoredId;
pub use cognivium_types::{ResourceId as CandidateId, TenantId as CandidateTenant};
pub use engine::{
    BGE_M3_ATTRIBUTE, BGE_M3_PAIR_ATTRIBUTE, BgeM3ProjectionFormat, BgeM3ProjectionMigration,
    BgeM3ProjectionProgress, CommitActivity, CommitWait, PrecomputedSparseConfig,
};
pub use engine::{
    ClaimFieldMaintenanceControl, ClaimFieldMaintenanceReceipt, ClaimFieldReadPage,
    ClaimFieldRebuildError, FrozenClaimFields,
};
pub use engine::{
    ClaimMetadata, ClaimPointReadRequest, ClaimPointReadResponse, FrozenClaimIndex,
    FrozenClaimProjection, FrozenClaimQuery, FrozenClaimResponse, FrozenProjectedResponse,
    FrozenResourceSnapshot, IndexedCandidateChannel, IndexedCandidatesRequest,
    IndexedCandidatesResponse, ResourceIdentityRangeRequest, ResourceIdentityRangeResponse,
    ResourcePointReadRequest, ResourcePointReadResponse,
};
pub use engine::{
    FrozenHybridClaims, HybridAssignment, HybridAttributePredicate, HybridAuthorityStats,
    HybridChannel, HybridChannelCost, HybridClaimFilter, HybridClaimQuery, HybridClaimResponse,
    HybridCost, HybridExplanation, HybridGenerations, HybridOptimizer, HybridPolicy,
    HybridPredicateOperator, HybridRank, HybridRerank, HybridRerankBudget, HybridRerankContext,
    HybridReranker, HybridRole, HybridRoute, HybridSearchOptions, HybridText, PreparedHybridFilter,
    PreparedHybridSparse, RrfContribution, SparsePreparationStats, SparseRankMode, SparseRankStats,
};
pub mod config;
pub mod device_io;
pub mod engine;
pub mod error;
#[cfg(feature = "hdd-benchmark")]
pub mod hdd_benchmark;
/// Canonical request identities, bounds and replay verification for native publication.
pub mod knowledge_batch;
pub mod model;
pub use engine::{
    IngestReceipt, IngestReceiptRequest, IngestReceiptResponse, ObservationBatchReceiptRead,
};
pub mod retrieval;
mod security_wire;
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
    EncryptedRetentionCaughtUpGeneration, RetentionBuildFailure, RetentionBuildProgress,
    RetentionBuildReceipt, RetentionCatchUpReceipt, RetentionCaughtUpGeneration,
    RetentionGenerationsPage, RetentionManageScope, RetentionReadScope,
    RetentionReclamationPlanPage, RetentionScrubReceipt, RetentionTerminalProgress,
    RetentionTerminalReceipt, RetentionWriteReceipt,
};

pub use cognivium_common::{Deadline, SharedMemoryBudget};
pub use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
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
pub use cognivium_storage_local::{LocalStorageConfig, OnlineMergeFailure, OnlineWriteActivity};
pub use cognivium_wal::WalConfig;
pub use device_io::{
    DEVICE_IDENTITY_RESOLUTION_RECEIPT_VERSION, DatabaseRuntime, DeviceIdentityResolutionContext,
    DeviceIdentityResolutionReceipt, DeviceIdentityResolver, FilesystemDeviceIdentityResolver,
};
pub use engine::DatabaseName;
pub use engine::QUERY_FAILURE_RECEIPT_VERSION;
pub use engine::database_root_format_digest;
pub use engine::{
    ArtifactPurgeConfig, AuthorizedQueryBatch, AuthorizedQueryPageResponse, BackupFile,
    BackupInstallMode, BackupInstallReceipt, BackupManifest,
    DEFAULT_ENCRYPTED_REPLICATION_BACKUP_MEMORY_HARD_BYTES, Database, DatabaseAccessMode,
    DatabaseConfig, DatabaseEncryptionConfig, DeletionGovernanceApproval,
    DeletionHoldReleaseRequest, DeletionHoldRequest, DeletionReconcileReceipt,
    DeletionReconcileRequest, DeletionScheduleCandidate, DeletionScheduleCursor,
    DeletionSchedulePage, DeletionSchedulePageRequest, DeletionSweepReceipt, DeletionSweepRequest,
    EncryptedCheckpointDisposition, EncryptedCheckpointInterruption, EncryptedCheckpointMode,
    EncryptedCheckpointOptions, EncryptedCheckpointRetirementReport,
    EncryptedCheckpointRetirementState, EncryptedClaimGovernanceSnapshot, EncryptedDatabase,
    EncryptedDatabaseMetricsSnapshot, EncryptedDatabaseRegistration, EncryptedDatabaseRegistry,
    EncryptedDeviceIoMetricsSnapshot, EncryptedHistoryCheckpointReport,
    EncryptedHookRuleCommitReceipt, EncryptedIndexGenerationSnapshot,
    EncryptedKeyDependencySnapshot, EncryptedMaintenanceProgress,
    EncryptedManagedReplicaInstallReceipt, EncryptedManagedReplicaInstallRequest,
    EncryptedManagedReplicaQueryLease, EncryptedManagedReplicaSeedReceipt,
    EncryptedManagedReplicaService, EncryptedPackageSource, EncryptedReplicationRuntimeConfig,
    EncryptedResourceCommitReceipt, EncryptedStorageMetricsSnapshot, EngineRepairSemanticConfig,
    EngineRepairSemanticVerifier, GenerationReclamationReceipt, GovernedQueryBatchCursor,
    IndexReencryptionConfig, IndexReencryptionPhase, MAX_DATABASE_HISTORICAL_KEY_IDS,
    MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES,
    MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES, ManagedGenerationBuildSummary,
    ManagedReplicaInstallReceipt, ManagedReplicaInstallRequest, ManagedReplicaQueryLease,
    ManagedReplicaRefreshReceipt, ManagedReplicaRepairConfig, ManagedReplicaRepairPublishedReceipt,
    ManagedReplicaRepairReceipt, ManagedReplicaRepairRequest, ManagedReplicaRepairResourceReceipt,
    ManagedReplicaRepairSemanticCertificationReceipt,
    ManagedReplicaRepairSemanticCertificationRequest,
    ManagedReplicaRepairSemanticCertificationResourceReceipt, ManagedReplicaRepairSourceReceipt,
    ManagedReplicaScrubReceipt, ManagedReplicaScrubStatus, ManagedReplicaSeedReceipt,
    ManagedReplicaSeedRequest, ManagedReplicaService, MemoryFeedbackPrincipal,
    ObservationQuarantineConfig, PackageSource, QueryBatchSchema, QueryFailure, QueryPageConfig,
    RecoveryConfig, RecoveryStats, ReplicationExportRequest, ReplicationGenerationConfig,
    ReplicationGenerationFormat, ReplicationInstallConfig, ReplicationInstallPlanSummary,
    ReplicationRetentionStatus, ReplicationScrubConfig, ReplicationSourceEnableRequest,
    ReplicationSourceStatus, RetentionRuntimeConfig, RetentionRuntimePhase,
    RetentionRuntimeSnapshot, SchemaReadScope, SemanticReadScope, StorageReencryptionConfig,
    minimum_encrypted_replication_backup_memory_hard_bytes,
    minimum_encrypted_replication_control_memory_hard_bytes,
};
pub use engine::{
    AuthorizedContradictionRelation, AuthorizedObservation, AuthorizedQueryObject,
    AuthorizedQueryRelationship, AuthorizedQueryResponse, AuthorizedResource,
    QueryIdentityAuthority, QueryIdentityGrant, QueryIdentityVerifier,
    QueryObjectAuthorizationDecision, QueryRelationshipAuthorizationDecision,
    QueryRelationshipDecision, SecurityQueryContext, SecurityQueryOptions, SecurityQueryPrincipal,
};
#[cfg(feature = "fault-injection")]
pub use engine::{
    EncryptedIndexReencryptionFaults, EncryptedKeyDependencyAuditFaultController,
    EncryptedKeyDependencyAuditFaultPoint, EncryptedKeyDependencyAuditPause,
    IndexReencryptionCommitFaultController, IndexReencryptionCommitFaultPoint,
};
pub use engine::{
    ObjectPolicyFilePublishOptions, ObjectSecurityAnchorControl, ObjectSecurityAnchorControlReport,
};
pub use error::{Error, Result};

#[cfg(feature = "sql")]
pub use engine::{
    SqlAttribute, SqlGraphScope, SqlRequest, SqlResponse, SqlRetrievalInfo, SqlScanMetrics,
};
