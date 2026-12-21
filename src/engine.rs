use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs;
#[cfg(test)]
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use uuid::Uuid;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_deletion_api::DeletionProofRegistry;
use cognivium_graph_analytics_api::{GraphAnalyticsQuery, GraphAnalyticsResponse};
use cognivium_index_ann::AnnIndexProvider;
use cognivium_index_api::partitioning::VectorPartitionerRegistry;
use cognivium_index_api::quantization::VectorQuantizerRegistry;
use cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry;
use cognivium_index_api::{
    AnalyzerRegistry, ArtifactKey, ArtifactManifest, ArtifactManifestSeed, ArtifactOpenMode,
    ArtifactStore, DeltaOperation, FormatVersion, FullTextMode, GraphEdgeDelta, Index, IndexDelta,
    IndexDescriptor, IndexProvider, IndexQuery, IndexRegistry, MutableIndex, QueryCapability,
    VectorAlgorithmRegistry, descriptor_digest,
};
use cognivium_index_artifact_local::{
    ArtifactRangeReadSnapshot, DEFAULT_ARTIFACT_EMERGENCY_RESERVE_BYTES,
    DEFAULT_MAX_ARTIFACT_FILE_BYTES, DEFAULT_MAX_ARTIFACT_GENERATION_BYTES, LocalArtifactStore,
};
use cognivium_index_bm25::Bm25IndexProvider;
use cognivium_index_bm25_paged::{
    PagedFullTextIndexProvider, PagedFullTextMetrics, PagedFullTextMetricsSnapshot,
    PagedFullTextQueryMemory, PagedFullTextResources,
};
use cognivium_index_catalog::{GenerationArtifact, IndexCatalog};
use cognivium_index_graph::GraphIndexProvider;
use cognivium_index_memory::MemoryIndexProvider;
use cognivium_index_ordered::{OrderedIdentityDirectory, OrderedIdentityProviderKey};
use cognivium_index_runtime::{GovernedBuildOutput, IndexMemoryRuntime};
use cognivium_index_scalar::{PersistentScalarSnapshotProvider, ScalarIndexProvider};
use cognivium_index_vector_paged::{
    PagedVectorIndexProvider, PagedVectorMetrics, PagedVectorMetricsSnapshot,
    PagedVectorQueryMemory, PagedVectorResources,
};
use cognivium_page_codec::{PageCodecMemorySnapshot, PageCodecRuntime};
use cognivium_query::{
    AccessConstraint, AccessMethod, AccessPathCandidate, BoundPredicate, BoundProjection,
    BoundQuery, BuiltinCostPlanner, EntityKind, ExplainMode, PhysicalOperator, PhysicalPlan,
    PhysicalPlanner, PredicateOperator, QueryStatistics, RelationshipAccessStrategy,
    RelationshipKind, RelationshipSeekCandidate, StatisticsProvider, StatisticsSource,
};
use cognivium_recovery_pack_local::{
    RecoveryPackCapacityCounters, RecoveryPackConfig, RecoveryPackNamespaceCounters,
};
use cognivium_resource_governor::{IoContext, ResourceGovernor, ResourceGovernorConfig};
use cognivium_semantic::{
    CompiledOntology, CompiledProjectionSet, CompiledShapeSet, ProcessingProfile, SemanticLimits,
    ShapeTarget, canonical_json, canonical_json_digest, compile_registered_context,
    execute_projection, export_compacted_json_ld, export_nquads, infer_document, validate_node,
};
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::ColumnCodecRegistry;
use cognivium_storage_local::{LocalStorage, LocalStorageConfig, StorageResources};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_graph::DeterministicLayeredGraph;
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
use cognivium_vector_partition_single::PortableSinglePartitioner;
use cognivium_vector_product_quantized::{
    register_builtins as register_product_quantizers,
    register_whole_builtins as register_product_whole_quantizers,
};
use cognivium_vector_quantized::{PortableBf16, PortableFp16, PortableSq8};
use cognivium_vector_rabitq::{
    PortableRaBitQ1, PortableRaBitQ4, PortableRaBitQ7, RaBitQKernelPolicy, SegmentedRaBitQ4,
    SegmentedRaBitQ7,
};
use cognivium_vector_rabitq_graph::QuantizedLayeredGraph;
use cognivium_vector_segmented_exact::SegmentedExactFp32;

use crate::device_io::DatabaseRuntime;
use crate::error::{Error, Result};
use crate::model::*;
use crate::retrieval;

mod delivery_log;
mod encrypted_commit_receipt;
mod encrypted_memory;
mod encrypted_resource_write;
mod encrypted_semantic;
mod governance_memory;
#[cfg(feature = "fault-injection")]
mod hook_commit_faults;
mod hook_rules;
mod hook_trust;
mod memory_state_memory;
mod object_labels;
mod object_policy;
mod outbox_page;
mod provenance_execution;
mod resource_catalog_memory;
mod resource_hook_transform;
mod security_record_memory;
mod semantic_state_memory;
mod semantic_write_memory;
use crate::statistics::{
    StatisticsCatalog, StatisticsDocument, StatisticsDomain, ValidTimeInterval,
};
use crate::wal::{self, Wal};
pub use encrypted_commit_receipt::{
    EncryptedHookRuleCommitReceipt, EncryptedResourceCommitReceipt,
};
pub use encrypted_resource_write::EncryptedResourceWriteCapability;
#[cfg(feature = "fault-injection")]
pub use hook_commit_faults::{
    HookCommitFaultController, HookCommitFaultPoint, HookRuleCommitFaultController,
    HookTrustCommitFaultController, HookTrustCommitFaultPoint, HookedResourceCommitFaultController,
};
pub use object_labels::{
    ObjectLabelCapabilities, ObjectLabelLease, ObjectLabelPrincipal, ObjectLabelRequestScope,
};
pub use object_policy::{
    ActiveObjectPolicyLease, ActiveObjectSecurityLease, EncryptedActiveObjectSecurityLease,
    EncryptedObjectPolicyLease, EncryptedObjectSecurityAnchorControl,
    EncryptedObjectSecurityHistoryChunk, EncryptedPreparedObjectSecurityHistory,
    EncryptedPreparedObjectSecuritySuccession, ObjectPolicyFilePublishOptions, ObjectPolicyLease,
    ObjectPolicyPrincipal, ObjectPolicyRequestScope, ObjectSecurityAnchorAuthority,
    ObjectSecurityAnchorBootstrapAuthority, ObjectSecurityAnchorControl,
    ObjectSecurityAnchorControlReport, ObjectSecurityHistoryChunk,
    ObjectSecurityHistoryMaintenanceAuthority, ObjectSecurityHistoryStats, ObjectSecurityState,
    PreparedObjectSecurityHistory, PreparedObjectSecuritySuccession,
};

mod admission;
pub use admission::{CommitActivity, CommitWait};
#[cfg(all(test, not(feature = "fault-injection")))]
mod admission_bench;
mod artifact_debt;
mod artifact_purge;
mod context_registration_memory;
mod index_reencryption;
#[cfg(feature = "fault-injection")]
mod index_reencryption_faults;
#[cfg(feature = "fault-injection")]
mod key_dependency_audit_faults;
mod ontology_activation;
mod ontology_activation_memory;
mod ontology_registration;
mod ontology_registration_memory;
mod projection_set_activation;
mod projection_set_activation_memory;
mod projection_set_registration;
mod projection_set_registration_memory;
mod shape_set_activation;
mod shape_set_activation_memory;
mod shape_set_registration;
mod shape_set_registration_memory;
mod storage_reencryption;
pub use artifact_purge::ArtifactPurgeConfig;
pub use index_reencryption::{
    DEFAULT_INDEX_REENCRYPTION_CATALOG_SCAN_CANDIDATES, DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
    DEFAULT_INDEX_REENCRYPTION_TIMEOUT_MILLIS, IndexReencryptionConfig, IndexReencryptionPhase,
    MAX_INDEX_REENCRYPTION_IO_BUDGET_BYTES, MAX_INDEX_REENCRYPTION_TIMEOUT_MILLIS,
};
#[cfg(feature = "fault-injection")]
pub use index_reencryption_faults::{
    EncryptedIndexReencryptionFaults, IndexReencryptionCommitFaultController,
    IndexReencryptionCommitFaultPoint,
};
#[cfg(feature = "fault-injection")]
pub use key_dependency_audit_faults::{
    EncryptedKeyDependencyAuditFaultController, EncryptedKeyDependencyAuditFaultPoint,
    EncryptedKeyDependencyAuditPause,
};
pub use storage_reencryption::StorageReencryptionConfig;
mod artifact_evidence;
#[cfg(test)]
mod artifact_evidence_tests;
mod artifact_reclamation;
mod artifact_retention;
mod authority;
mod backup;
pub use backup::{BackupInstallMode, BackupInstallReceipt};
#[cfg(all(test, feature = "fault-injection"))]
mod checkpoint_recovery_tests;
mod claim_batch_transition;
#[cfg(test)]
mod claim_batch_transition_tests;
mod claim_lifecycle;
#[cfg(test)]
mod claim_lifecycle_tests;
mod codec_resources;
mod contradiction;
#[cfg(test)]
mod contradiction_tests;
mod deletion_ledger;
mod encrypted_database;
mod encrypted_database_registry;
mod encrypted_replication;
mod encryption_profile;
pub use self::deletion_ledger::hold::{
    DeletionGovernanceApproval, DeletionHoldReleaseRequest, DeletionHoldRequest,
};
pub use self::deletion_ledger::reconcile::{DeletionReconcileReceipt, DeletionReconcileRequest};
pub use self::deletion_ledger::selector::{
    DeletionScheduleCandidate, DeletionScheduleCursor, DeletionSchedulePage,
    DeletionSchedulePageRequest,
};
pub use self::deletion_ledger::worker::{DeletionSweepReceipt, DeletionSweepRequest};
pub use self::replication::{
    EncryptedManagedReplicaInstallReceipt, EncryptedManagedReplicaInstallRequest,
    EncryptedManagedReplicaQueryLease, EncryptedManagedReplicaSeedReceipt,
    EncryptedManagedReplicaService, EncryptedPackageSource, EngineRepairSemanticConfig,
    EngineRepairSemanticVerifier, GenerationReclamationReceipt, ManagedGenerationBuildSummary,
    ManagedReplicaInstallReceipt, ManagedReplicaInstallRequest, ManagedReplicaPromotionReceipt,
    ManagedReplicaPromotionRequest, ManagedReplicaQueryLease, ManagedReplicaRefreshReceipt,
    ManagedReplicaRepairConfig, ManagedReplicaRepairPublishedReceipt, ManagedReplicaRepairReceipt,
    ManagedReplicaRepairRequest, ManagedReplicaRepairResourceReceipt,
    ManagedReplicaRepairSemanticCertificationReceipt,
    ManagedReplicaRepairSemanticCertificationRequest,
    ManagedReplicaRepairSemanticCertificationResourceReceipt, ManagedReplicaRepairSourceReceipt,
    ManagedReplicaScrubReceipt, ManagedReplicaScrubStatus, ManagedReplicaSeedReceipt,
    ManagedReplicaSeedRequest, ManagedReplicaService, PackageSource, RepairAuthorityProof,
    RepairCandidateCoreProof, RepairCandidateCoreRequest, RepairQueryOracleLimits,
    RepairQueryOracleProof, RepairQueryWitness, ReplicationExportEncoding,
    ReplicationExportRequest, ReplicationGenerationConfig, ReplicationGenerationFormat,
    ReplicationInstallConfig, ReplicationInstallPlanSummary, ReplicationRetentionStatus,
    ReplicationScrubConfig, ReplicationSourceEnableRequest, ReplicationSourceStatus,
};
pub(crate) use encrypted_database::EncryptedSemanticWrite;
pub use encrypted_database::{
    EncryptedCheckpointDisposition, EncryptedCheckpointInterruption, EncryptedCheckpointMode,
    EncryptedCheckpointOptions, EncryptedCheckpointRetirementReport,
    EncryptedCheckpointRetirementState, EncryptedClaimGovernanceSnapshot, EncryptedDatabase,
    EncryptedDatabaseMetricsSnapshot, EncryptedDeviceIoMetricsSnapshot,
    EncryptedHistoryCheckpointReport, EncryptedIndexGenerationSnapshot,
    EncryptedKeyDependencySnapshot, EncryptedMaintenanceProgress,
    EncryptedRetentionCaughtUpGeneration, EncryptedStorageMetricsSnapshot,
};
pub use encrypted_database_registry::{
    DatabaseName, EncryptedDatabaseRegistration, EncryptedDatabaseRegistry,
    MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES,
};
pub use encrypted_replication::{
    DEFAULT_ENCRYPTED_REPLICATION_BACKUP_MEMORY_HARD_BYTES,
    DEFAULT_ENCRYPTED_REPLICATION_CONTROL_MEMORY_HARD_BYTES,
    DEFAULT_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES,
    DEFAULT_ENCRYPTED_REPLICATION_OPERATION_IO_BYTES,
    DEFAULT_ENCRYPTED_REPLICATION_OPERATION_METADATA,
    DEFAULT_ENCRYPTED_REPLICATION_OWNER_TIMEOUT_MILLIS, EncryptedReplicationRuntimeConfig,
    MAX_ENCRYPTED_REPLICATION_OWNER_TIMEOUT_MILLIS,
    MINIMUM_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES,
    minimum_encrypted_replication_backup_memory_hard_bytes,
    minimum_encrypted_replication_control_memory_hard_bytes,
};
pub use encryption_profile::{DatabaseEncryptionConfig, MAX_DATABASE_HISTORICAL_KEY_IDS};
mod claim_fields;
pub use claim_fields::{
    ClaimFieldMaintenanceControl, ClaimFieldMaintenanceReceipt, ClaimFieldReadPage,
    ClaimFieldRebuildError, FrozenClaimFields,
};
mod claim_points;
#[allow(dead_code)] // Later public encrypted operations share this transaction core.
mod encrypted_index_commit;
mod frozen_claim_index;
#[cfg(test)]
mod graph_analytics_tests;
#[cfg(test)]
mod graph_tests;
mod hybrid_claims;
#[cfg(test)]
mod idempotency_replay_tests;
#[cfg(test)]
mod index_artifact_memory_tests;
#[cfg(test)]
mod index_artifact_rebinding_tests;
#[cfg(test)]
mod index_idempotency_tests;
#[cfg(test)]
mod index_provider_memory_tests;
mod index_resources;
mod indexed_candidates;
mod lease_init;
pub use hybrid_claims::{
    FrozenHybridClaims, HybridAssignment, HybridAttributePredicate, HybridAuthorityStats,
    HybridChannel, HybridChannelCost, HybridClaimFilter, HybridClaimQuery, HybridClaimResponse,
    HybridCost, HybridExplanation, HybridGenerations, HybridOptimizer, HybridPolicy,
    HybridPredicateOperator, HybridRank, HybridRerank, HybridRerankBudget, HybridRerankContext,
    HybridReranker, HybridRole, HybridRoute, HybridSearchOptions, HybridText, PreparedHybridFilter,
    PreparedHybridSparse, RrfContribution, SparsePreparationStats, SparseRankMode, SparseRankStats,
};
mod resource_identity_range;
mod resource_points;
pub use claim_points::{ClaimPointReadRequest, ClaimPointReadResponse};
pub use frozen_claim_index::{
    ClaimMetadata, FrozenClaimIndex, FrozenClaimProjection, FrozenClaimQuery, FrozenClaimResponse,
    FrozenProjectedResponse,
};
pub use indexed_candidates::{
    IndexedCandidateChannel, IndexedCandidatesRequest, IndexedCandidatesResponse,
};
pub use resource_identity_range::{ResourceIdentityRangeRequest, ResourceIdentityRangeResponse};
pub use resource_points::{
    FrozenResourceSnapshot, ResourcePointReadRequest, ResourcePointReadResponse,
};
mod indexes;
mod ingest_receipts;
mod initialization;
#[cfg(test)]
mod initialization_tests;
mod knowledge;
mod knowledge_batch;
pub use ingest_receipts::{IngestReceipt, IngestReceiptRequest, IngestReceiptResponse};
pub use knowledge_batch::ObservationBatchReceiptRead;
mod learned_sparse;
mod memory;
mod memory_authority;
#[cfg(all(test, not(feature = "fault-injection")))]
mod memory_bench;
mod memory_consolidation;
#[cfg(all(test, not(feature = "fault-injection")))]
mod memory_consolidation_bench;
mod memory_consolidation_memory;
#[cfg(all(test, not(feature = "fault-injection")))]
mod memory_consolidation_pipeline_bench;
mod memory_consolidation_plan;
mod memory_consolidation_replay;
#[cfg(test)]
mod memory_consolidation_replay_tests;
#[cfg(test)]
mod memory_consolidation_tests;
mod memory_feedback;
pub use memory_feedback::MemoryFeedbackPrincipal;
#[cfg(test)]
mod evidence_authority_tests;
mod memory_feedback_adjudication;
#[cfg(test)]
mod memory_feedback_adjudication_tests;
#[cfg(test)]
mod memory_feedback_tests;
#[cfg(test)]
mod memory_tests;
mod memory_ttl;
#[cfg(test)]
mod memory_ttl_bench;
#[cfg(test)]
mod memory_ttl_tests;
mod observation_quarantine;
mod operation_readonly;
mod operations;
#[cfg(test)]
mod ordered_identity_provider_tests;
#[cfg(test)]
mod test_clock;
#[cfg(test)]
mod test_native_admission;
#[cfg(test)]
mod test_native_phase;
#[cfg(test)]
mod test_native_wait;
#[cfg(test)]
mod test_tempdir;
pub use observation_quarantine::ObservationQuarantineConfig;
mod instance;
mod integration_participant;
#[cfg(test)]
mod paged_fulltext_tests;
#[cfg(test)]
mod paged_vector_tests;
mod persistence;
mod projection_migration;
mod projection_sync;
#[cfg(all(test, feature = "fault-injection"))]
mod publication_tests;
mod query;
mod query_audit;
mod query_batch;
mod query_context;
mod query_egress;
mod query_observation;
pub use query_observation::{QueryCountersSnapshot, QueryOperationsSnapshot, QuerySafeJson};
mod retrieval_authority;
pub use query::{QUERY_FAILURE_RECEIPT_VERSION, QueryFailure};
pub(crate) use query_context::AuthorizedQueryPageWire;
pub(crate) use query_context::AuthorizedQueryPageWitness;
pub use query_context::{
    AuthorizedContradictionRelation, AuthorizedObservation, AuthorizedQueryObject,
    AuthorizedQueryRelationship, AuthorizedQueryResponse, AuthorizedResource,
    QueryIdentityAuthority, QueryIdentityGrant, QueryIdentityVerifier,
    QueryObjectAuthorizationDecision, QueryRelationshipAuthorizationDecision,
    QueryRelationshipDecision, SecurityQueryContext, SecurityQueryOptions, SecurityQueryPrincipal,
};
pub(crate) use query_context::{AuthorizedPointWire, AuthorizedQueryWire};
#[cfg(all(test, feature = "fault-injection"))]
mod query_page_maintenance_tests;
#[cfg(test)]
mod query_page_tests;
#[cfg(test)]
mod query_tests;
mod query_wire;
#[cfg(test)]
mod read_only_tests;
mod recovery;
mod recovery_pack;
mod replication;
#[cfg(test)]
mod resource_governor_tests;
#[cfg(feature = "hdd-benchmark")]
mod resource_observation;
#[cfg(feature = "hdd-benchmark")]
pub use resource_observation::DatabaseResourceObserver;
#[cfg(test)]
mod commit_test_hooks;
mod resources;
pub(crate) use resources::AuthenticatedWriteIdentity;
mod retention_catalog;
mod retention_catalog_admission;
pub(crate) mod retention_control;
pub use retention_control::{
    RetentionBuildFailure, RetentionBuildProgress, RetentionBuildReceipt, RetentionCatchUpReceipt,
    RetentionCaughtUpGeneration, RetentionGenerationsPage, RetentionManageScope,
    RetentionReadScope, RetentionReclamationPlanPage, RetentionScrubReceipt,
    RetentionTerminalProgress, RetentionTerminalReceipt, RetentionWriteReceipt,
};
#[cfg(test)]
mod retention_catalog_tests;
#[allow(dead_code)] // wired into the retention provider publication stage
mod retention_projection;
mod retention_runtime;
pub use self::learned_sparse::{
    BGE_M3_ATTRIBUTE, BGE_M3_PAIR_ATTRIBUTE, LearnedSparseInferenceSnapshot,
    LearnedSparseOnnxRuntimeConfig, LearnedSparseRuntimeConfig, PrecomputedSparseConfig,
};
pub use authority::{
    BgeM3ProjectionFormat, BgeM3ProjectionMigration, BgeM3ProjectionProgress,
    SecurityHistoryBackfillReport,
};
pub use recovery::{RecoveryConfig, RecoveryStats};
mod history_admission;
mod schema_list;
pub(crate) use schema_list::SCHEMA_LIST_DEADLINE;
pub(crate) use schema_page::SchemaKind;
mod schema_page;
pub use schema_page::SchemaReadScope;
mod semantic;
pub(crate) use semantic::export::validate as validate_semantic_export;
pub(crate) use semantic::{MAX_SEMANTIC_DEADLINE_MS, validate_semantic_deadline};
mod semantic_page;
mod semantic_process;
pub use semantic_page::SemanticReadScope;
mod semantic_projection_build;
mod semantic_read;
use semantic_projection_build::{
    ProjectionBuildApplyProof, ProjectionBuildRecordInput, prepare_projection_build_apply_proof,
    project_snapshot, projection_result_digest_bounded, projection_set_build_record,
    reserve_projection_durable_payload, typed_projection_rows_retained_bytes,
};
pub(crate) use semantic_read::SEMANTIC_READ_DEADLINE;
#[cfg(test)]
mod semantic_export_tests;
mod state;
#[cfg(test)]
mod test_config;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod vector_quantization_tests;
mod verification;
#[cfg(all(test, feature = "fault-injection"))]
mod wal_tests;

use self::indexes::*;
use self::initialization::*;
use self::persistence::*;
use self::projection_migration::ProjectionMigrationRuntime;
pub use self::projection_migration::{
    ProjectionMigrationConfig, ProjectionMigrationStats, ProjectionSortPlanStats,
};
use self::query::*;
pub use self::query::{AuthorizedQueryPageResponse, QueryPageConfig};
pub use self::query_batch::{AuthorizedQueryBatch, GovernedQueryBatchCursor, QueryBatchSchema};
use self::resources::*;
pub use self::retention_runtime::{
    RetentionRuntimeConfig, RetentionRuntimePhase, RetentionRuntimeSnapshot,
};
use self::semantic::*;
pub(crate) use self::state::State;
pub use self::verification::{IndexScrubVerification, VerificationReport};
pub use cognivium_backup_local::{BackupFile, BackupManifest};
const FORMAT_CONTENT: &str = "cogniviumdb\nformat=1\nwal=1\n";

pub use initialization::database_root_format_digest;
pub const DEFAULT_INDEX_SCRUB_IO_BUDGET_BYTES: u64 = DEFAULT_MAX_ARTIFACT_GENERATION_BYTES * 6 * 3;
pub const DEFAULT_INDEX_SCRUB_TIMEOUT_MILLIS: u64 = 24 * 60 * 60 * 1_000;
pub const MAX_INDEX_SCRUB_TIMEOUT_MILLIS: u64 = 7 * 24 * 60 * 60 * 1_000;

type IndexGenerationKey = (IndexId, Generation);
type RetainedIndexHandles = BTreeMap<IndexGenerationKey, Arc<dyn MutableIndex>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum DatabaseAccessMode {
    ReadWrite,
    ReadOnlyReplica,
}

impl DatabaseAccessMode {
    pub const fn writable(self) -> bool {
        matches!(self, Self::ReadWrite)
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    pub data_dir: PathBuf,
    /// Optional envelope-encrypted persistence profile. Key material and KMS
    /// credentials are supplied only through `DatabaseRuntime`.
    pub encryption: Option<DatabaseEncryptionConfig>,
    /// Operator-controlled Hook verification keys; never sourced from a rule body.
    pub hook_trust_roots: cognivium_hook_ir::TrustedKeys,
    /// Rotation-aware operator snapshot. This is mutually exclusive with the
    /// legacy roots field and is loaded once from the operator-owned private file.
    pub hook_trust_snapshot: Option<cognivium_hook_ir::HookTrustSnapshotV2>,
    pub access_mode: DatabaseAccessMode,
    pub storage: LocalStorageConfig,
    pub wal: cognivium_wal::WalConfig,
    pub recovery: RecoveryConfig,
    pub resources: ResourceGovernorConfig,
    /// Optional cap for WAL-derived Claim and contradiction history directories.
    /// `None` borrows from the complete retained-memory allowance.
    pub history_directory_memory_hard_bytes: Option<usize>,
    pub query_pages: QueryPageConfig,
    /// Engine execution threshold for slow query warnings. Zero disables them.
    pub slow_query_millis: u64,
    pub ordered_identity_provider: OrderedIdentityProviderKey,
    pub projection_migration: ProjectionMigrationConfig,
    pub retention_runtime: RetentionRuntimeConfig,
    pub retention_catalog_limits: cognivium_retention_catalog::RetentionCatalogLimits,
    pub artifact_purge: ArtifactPurgeConfig,
    pub storage_reencryption: StorageReencryptionConfig,
    pub index_reencryption: IndexReencryptionConfig,
    #[cfg(feature = "fault-injection")]
    pub index_reencryption_faults: Option<EncryptedIndexReencryptionFaults>,
    #[cfg(feature = "fault-injection")]
    pub key_dependency_audit_faults: Option<EncryptedKeyDependencyAuditFaultController>,
    pub index_artifact_max_file_bytes: u64,
    pub index_artifact_max_generation_bytes: u64,
    pub index_artifact_emergency_reserve_bytes: u64,
    /// Logical read ceiling shared by all active index scrubs in one verify.
    pub index_scrub_io_budget_bytes: u64,
    /// Absolute wall-clock deadline for all active index scrubs in one verify.
    pub index_scrub_timeout_millis: u64,
    pub backup_capacity_emergency_reserve_bytes: u64,
    pub replication: cognivium_replication_local::LocalReplicationConfig,
    pub replication_control_memory_hard_bytes: usize,
    pub replication_export_memory_hard_bytes: usize,
    pub replication_transfer_memory_hard_bytes: usize,
    pub replication_transfer_max_concurrent_requests: usize,
    pub replication_install: ReplicationInstallConfig,
    pub replication_generation: ReplicationGenerationConfig,
    pub replication_scrub: ReplicationScrubConfig,
    pub encrypted_replication: EncryptedReplicationRuntimeConfig,
    #[cfg(feature = "fault-injection")]
    pub wal_faults: Option<cognivium_wal::FaultController>,
    #[cfg(feature = "fault-injection")]
    pub recovery_pack_faults: Option<cognivium_recovery_pack_local::FaultController>,
    #[cfg(feature = "fault-injection")]
    pub hook_trust_commit_faults: Option<HookTrustCommitFaultController>,
    #[cfg(feature = "fault-injection")]
    pub hook_rule_commit_faults: Option<HookRuleCommitFaultController>,
    #[cfg(feature = "fault-injection")]
    pub hooked_resource_commit_faults: Option<HookedResourceCommitFaultController>,
    pub max_text_bytes: usize,
    pub max_embedding_dimensions: usize,
    pub auto_promote_confidence: f32,
    pub min_source_trust: f32,
    /// Authorize this trusted embedded application to adjudicate confidence
    /// for explicitly committed batches. Source trust is always required.
    pub accept_reviewed_batch_confidence: bool,
    /// Maximum metadata bytes per opportunistic Claim field warmup on open
    /// or after a commit. Zero (default) leaves all work to readers/maintenance.
    pub claim_field_warmup_bytes: usize,
    pub observation_quarantine: observation_quarantine::ObservationQuarantineConfig,
    /// Optional offline Rust learned-sparse runtime. Absence preserves the
    /// legacy provider set and performs no model or bundle I/O.
    pub learned_sparse: Option<LearnedSparseRuntimeConfig>,
    /// Optional external BGE-M3 projection for claim-sparse. Exclusive with learned_sparse.
    pub precomputed_sparse: Option<PrecomputedSparseConfig>,
}

impl DatabaseConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            encryption: None,
            hook_trust_roots: cognivium_hook_ir::TrustedKeys::default(),
            hook_trust_snapshot: None,
            access_mode: DatabaseAccessMode::ReadWrite,
            storage: LocalStorageConfig::default(),
            wal: cognivium_wal::WalConfig::default(),
            recovery: RecoveryConfig::default(),
            resources: ResourceGovernorConfig::default(),
            history_directory_memory_hard_bytes: None,
            query_pages: QueryPageConfig::default(),
            slow_query_millis: 1_000,
            ordered_identity_provider: OrderedIdentityProviderKey::builtin(),
            projection_migration: ProjectionMigrationConfig::default(),
            retention_runtime: RetentionRuntimeConfig::default(),
            retention_catalog_limits: cognivium_retention_catalog::RetentionCatalogLimits::default(
            ),
            artifact_purge: ArtifactPurgeConfig::default(),
            storage_reencryption: StorageReencryptionConfig::default(),
            index_reencryption: IndexReencryptionConfig::default(),
            #[cfg(feature = "fault-injection")]
            index_reencryption_faults: None,
            #[cfg(feature = "fault-injection")]
            key_dependency_audit_faults: None,
            index_artifact_max_file_bytes: DEFAULT_MAX_ARTIFACT_FILE_BYTES,
            index_artifact_max_generation_bytes: DEFAULT_MAX_ARTIFACT_GENERATION_BYTES,
            index_artifact_emergency_reserve_bytes: DEFAULT_ARTIFACT_EMERGENCY_RESERVE_BYTES,
            index_scrub_io_budget_bytes: DEFAULT_INDEX_SCRUB_IO_BUDGET_BYTES,
            index_scrub_timeout_millis: DEFAULT_INDEX_SCRUB_TIMEOUT_MILLIS,
            backup_capacity_emergency_reserve_bytes:
                cognivium_backup_local::DEFAULT_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES,
            replication: cognivium_replication_local::LocalReplicationConfig::default(),
            replication_control_memory_hard_bytes: 1024 * 1024,
            replication_export_memory_hard_bytes: 256 * 1024 * 1024,
            replication_transfer_memory_hard_bytes: 192 * 1024 * 1024,
            replication_transfer_max_concurrent_requests: 16,
            replication_install: ReplicationInstallConfig::default(),
            replication_generation: ReplicationGenerationConfig::default(),
            replication_scrub: ReplicationScrubConfig::default(),
            encrypted_replication: EncryptedReplicationRuntimeConfig::default(),
            #[cfg(feature = "fault-injection")]
            wal_faults: None,
            #[cfg(feature = "fault-injection")]
            recovery_pack_faults: None,
            #[cfg(feature = "fault-injection")]
            hook_trust_commit_faults: None,
            #[cfg(feature = "fault-injection")]
            hook_rule_commit_faults: None,
            #[cfg(feature = "fault-injection")]
            hooked_resource_commit_faults: None,
            max_text_bytes: 1024 * 1024,
            max_embedding_dimensions: 4096,
            auto_promote_confidence: 0.80,
            min_source_trust: 0.60,
            accept_reviewed_batch_confidence: false,
            claim_field_warmup_bytes: 0,
            observation_quarantine: observation_quarantine::ObservationQuarantineConfig::default(),
            learned_sparse: None,
            precomputed_sparse: None,
        }
    }

    pub fn with_encryption(mut self, encryption: DatabaseEncryptionConfig) -> Self {
        self.encryption = Some(encryption);
        self
    }

    fn history_directory_limit(&self) -> usize {
        self.history_directory_memory_hard_bytes
            .unwrap_or(self.resources.retained_memory_hard_bytes)
    }
}

#[derive(Debug, Default)]
pub struct Metrics {
    ingested: AtomicU64,
    rejected: AtomicU64,
    reviewed: AtomicU64,
    queries: AtomicU64,
    operations: query_observation::Operations,
    recoveries: AtomicU64,
    query_egress_handoffs: AtomicU64,
    query_egress_handoff_bytes: AtomicU64,
    query_egress_continuations: AtomicU64,
    index_artifact_opens: AtomicU64,
    index_artifact_fallbacks: AtomicU64,
    index_artifact_quarantines: AtomicU64,
    index_generations_reclaimed: AtomicU64,
    index_reclaim_lease_skips: AtomicU64,
    index_artifact_physical_pending: AtomicU64,
    index_quarantine_purged: AtomicU64,
    index_quarantine_purged_bytes: AtomicU64,
    ordered_identity_sync_failures: AtomicU64,
    ordered_identity_startup_degradations: AtomicU64,
    ordered_relationship_target_sync_failures: AtomicU64,
    ordered_relationship_target_startup_degradations: AtomicU64,
    index_sync_failures: AtomicU64,
    index_exact_fallbacks: AtomicU64,
    index_rebuild_attempts: AtomicU64,
    index_rebuild_successes: AtomicU64,
    index_rebuild_failures: AtomicU64,
    memory_searches: AtomicU64,
    memory_index_plans: AtomicU64,
    memory_index_fallbacks: AtomicU64,
    memory_index_candidates: AtomicU64,
    memory_authority_examined: AtomicU64,
    memory_authority_matched: AtomicU64,
    memory_expired_filtered: AtomicU64,
    memory_deadline_rejections: AtomicU64,
    memory_budget_rejections: AtomicU64,
    memory_ttl_reaper_runs: AtomicU64,
    memory_ttl_reaper_candidates: AtomicU64,
    memory_ttl_reaper_reaped: AtomicU64,
    memory_ttl_reaper_concurrent_skips: AtomicU64,
    memory_ttl_reaper_deadline_exhausted: AtomicU64,
    memory_ttl_reaper_failures: AtomicU64,
    memory_ttl_reaper_last_cutoff: AtomicI64,
    memory_ttl_reaper_last_commit_seq: AtomicU64,
    observation_ttl_reaper_runs: AtomicU64,
    observation_ttl_reaper_candidates: AtomicU64,
    observation_ttl_reaper_reaped: AtomicU64,
    observation_ttl_reaper_concurrent_skips: AtomicU64,
    observation_ttl_reaper_deadline_exhausted: AtomicU64,
    observation_ttl_reaper_failures: AtomicU64,
    observation_ttl_reaper_last_cutoff: AtomicI64,
    observation_ttl_reaper_last_commit_seq: AtomicU64,
    artifact_retention_runs: AtomicU64,
    artifact_retention_candidates: AtomicU64,
    artifact_retention_reaped: AtomicU64,
    artifact_retention_concurrent_skips: AtomicU64,
    artifact_retention_legal_hold_skips: AtomicU64,
    artifact_retention_dependency_limit_skips: AtomicU64,
    artifact_retention_expired_claims: AtomicU64,
    artifact_retention_deleted_chunks: AtomicU64,
    artifact_retention_deadline_exhausted: AtomicU64,
    artifact_retention_failures: AtomicU64,
    artifact_retention_last_cutoff: AtomicI64,
    artifact_retention_last_commit_seq: AtomicU64,
    wal_reclaimed_segments: AtomicU64,
    wal_reclaimed_bytes: AtomicU64,
    wal_reclaim_pending: AtomicU64,
    recovery_pack_reclaimed_files: AtomicU64,
    recovery_pack_reclaimed_bytes: AtomicU64,
    recovery_pack_reclaim_pending: AtomicU64,
    ready: AtomicBool,
}

#[derive(Debug, Serialize)]
pub struct MetricsSnapshot {
    pub access_mode: DatabaseAccessMode,
    pub writable: bool,
    pub commit_seq: u64,
    pub observations: usize,
    pub claims: usize,
    pub evidence: usize,
    pub resources: usize,
    pub memories: usize,
    pub memory_versions: usize,
    pub provenance_refs: usize,
    pub execution_receipts: usize,
    pub semantic_documents: usize,
    pub derived_semantics: usize,
    pub projection_rows: usize,
    pub outbox_pending: usize,
    pub outbox_consumer_lag_max: u64,
    pub ingested_total: u64,
    pub rejected_total: u64,
    pub reviewed_total: u64,
    pub queries_total: u64,
    /// Per-entry counts can overlap when one operation invokes another.
    pub query_operations: QueryOperationsSnapshot,
    pub recoveries_total: u64,
    pub recovery_proof_memory: recovery::RecoveryProofMemorySnapshot,
    pub projection_migration_memory: cognivium_common::MemoryUsage,
    pub projection_migration_execution: ProjectionMigrationStats,
    pub projection_scratch_maximum_workspaces: u16,
    pub projection_scratch_maximum_entries_per_workspace: u32,
    pub projection_scratch_validated_workspaces: u64,
    pub projection_scratch_validated_entries: u64,
    pub projection_scratch_removed_workspaces: u64,
    pub index_artifact_opens_total: u64,
    pub index_artifact_fallbacks_total: u64,
    pub index_artifact_quarantines_total: u64,
    pub index_artifact_load_memory: cognivium_common::MemoryUsage,
    pub index_artifact_manifest_memory_admissions_total: u64,
    pub index_artifact_snapshot_memory_admissions_total: u64,
    pub index_artifact_load_memory_rejections: u64,
    pub index_artifact_buffered_capacity_admissions_total: u64,
    pub index_artifact_streaming_capacity_admissions_total: u64,
    pub index_artifact_external_capacity_admissions_total: u64,
    pub index_artifact_capacity_rejections_total: u64,
    pub index_artifact_capacity_last_required_bytes: u64,
    pub index_artifact_capacity_max_required_bytes: u64,
    pub index_artifact_staging_cleanup: cognivium_index_artifact_local::StagingCleanupSnapshot,
    pub index_artifact_range_read: ArtifactRangeReadSnapshot,
    pub index_provider_memory: cognivium_common::MemoryUsage,
    pub index_provider_build_memory_admissions_total: u64,
    pub index_provider_external_profile_admissions_total: u64,
    pub index_provider_external_profile_rejections_total: u64,
    pub index_provider_external_build_admissions_total: u64,
    pub index_provider_external_build_rejections_total: u64,
    pub index_external_build: cognivium_index_runtime::ExternalBuildMetricsSnapshot,
    pub index_provider_open_memory_admissions_total: u64,
    pub index_provider_apply_memory_admissions_total: u64,
    pub index_provider_memory_rejections: u64,
    pub index_provider_memory_contract_violations: u64,
    pub query_result_memory: cognivium_common::MemoryUsage,
    pub query_result_memory_admissions_total: u64,
    pub query_result_memory_rejections: u64,
    pub query_wire_memory: cognivium_common::MemoryUsage,
    pub query_wire_memory_admissions_total: u64,
    pub query_wire_memory_rejections: u64,
    pub query_wire_encoded_responses_total: u64,
    pub query_wire_encoded_bytes_total: u64,
    pub query_egress_handoffs_total: u64,
    pub query_egress_handoff_bytes_total: u64,
    pub query_egress_continuations_total: u64,
    pub query_wire_allocation_failures_total: u64,
    pub query_wire_serialization_failures_total: u64,
    pub query_wire_contract_failures_total: u64,
    pub memory_consolidation_memory: cognivium_common::MemoryUsage,
    pub memory_consolidation_memory_admissions_total: u64,
    pub memory_consolidation_memory_rejections_total: u64,
    pub memory_consolidation_memory_last_required_bytes: u64,
    pub memory_consolidation_memory_maximum_required_bytes: u64,
    pub memory_consolidation_replay_memory: cognivium_common::MemoryUsage,
    pub memory_consolidation_replay_memory_admissions_total: u64,
    pub memory_consolidation_replay_memory_rejections_total: u64,
    pub memory_consolidation_replay_memory_last_required_bytes: u64,
    pub memory_consolidation_replay_memory_maximum_required_bytes: u64,
    pub query_page_active_sessions: usize,
    pub query_page_active_tokens: usize,
    pub query_page_issued_sessions_total: u64,
    pub query_page_issued_tokens_total: u64,
    pub query_page_replayed_pages_total: u64,
    pub query_page_expired_sessions_total: u64,
    pub query_page_capacity_rejections_total: u64,
    pub query_page_materialized_sessions_total: u64,
    pub query_page_streaming_sessions_total: u64,
    pub query_page_materialized_pages_total: u64,
    pub query_page_streaming_pages_total: u64,
    pub query_page_auto_fallbacks_total: u64,
    pub query_page_streaming_rejections_total: u64,
    pub ordered_identity_provider_id: String,
    pub ordered_identity_provider_version: u32,
    pub ordered_identity_available: bool,
    pub ordered_identity_watermark: u64,
    pub ordered_identity_entries: usize,
    pub ordered_identity_memory: cognivium_common::MemoryUsage,
    pub ordered_identity_sync_failures_total: u64,
    pub ordered_identity_startup_degradations_total: u64,
    pub ordered_relationship_target_available: bool,
    pub ordered_relationship_target_watermark: u64,
    pub ordered_relationship_target_entries: usize,
    pub ordered_relationship_target_sync_failures_total: u64,
    pub ordered_relationship_target_startup_degradations_total: u64,
    pub paged_vector_query_memory: cognivium_common::MemoryUsage,
    pub paged_vector_query_memory_admissions_total: u64,
    pub paged_vector_query_memory_rejections: u64,
    pub paged_vector_io: PagedVectorMetricsSnapshot,
    pub paged_fulltext_query_memory: cognivium_common::MemoryUsage,
    pub paged_fulltext_query_memory_admissions_total: u64,
    pub paged_fulltext_query_memory_rejections: u64,
    pub paged_fulltext_io: PagedFullTextMetricsSnapshot,
    pub learned_sparse_inference: Option<LearnedSparseInferenceSnapshot>,
    pub retention_runtime: RetentionRuntimeSnapshot,
    pub retention_catalog_limits: cognivium_retention_catalog::RetentionCatalogLimits,
    pub retention_catalog: cognivium_retention_catalog::RetentionCatalogSummary,
    pub index_generations_reclaimed_total: u64,
    pub index_reclaim_lease_skips_total: u64,
    pub index_artifact_physical_pending_total: u64,
    pub index_quarantine_purged_total: u64,
    pub index_quarantine_purged_bytes_total: u64,
    pub index_sync_failures_total: u64,
    pub index_exact_fallbacks_total: u64,
    pub index_rebuild_attempts_total: u64,
    pub index_rebuild_successes_total: u64,
    pub index_rebuild_failures_total: u64,
    pub memory_searches_total: u64,
    pub memory_index_plans_total: u64,
    pub memory_index_fallbacks_total: u64,
    pub memory_index_candidates_total: u64,
    pub memory_authority_examined_total: u64,
    pub memory_authority_matched_total: u64,
    pub memory_expired_filtered_total: u64,
    pub memory_deadline_rejections_total: u64,
    pub memory_budget_rejections_total: u64,
    pub memory_expiration_entries: usize,
    pub memory_ttl_reaper_runs_total: u64,
    pub memory_ttl_reaper_candidates_total: u64,
    pub memory_ttl_reaper_reaped_total: u64,
    pub memory_ttl_reaper_concurrent_skips_total: u64,
    pub memory_ttl_reaper_deadline_exhausted_total: u64,
    pub memory_ttl_reaper_failures_total: u64,
    pub memory_ttl_reaper_last_cutoff: i64,
    pub memory_ttl_reaper_last_commit_seq: u64,
    pub observation_ttl_reaper_runs_total: u64,
    pub observation_ttl_reaper_candidates_total: u64,
    pub observation_ttl_reaper_reaped_total: u64,
    pub observation_ttl_reaper_concurrent_skips_total: u64,
    pub observation_ttl_reaper_deadline_exhausted_total: u64,
    pub observation_ttl_reaper_failures_total: u64,
    pub observation_ttl_reaper_last_cutoff: i64,
    pub observation_ttl_reaper_last_commit_seq: u64,
    pub artifact_retention_runs_total: u64,
    pub artifact_retention_candidates_total: u64,
    pub artifact_retention_reaped_total: u64,
    pub artifact_retention_concurrent_skips_total: u64,
    pub artifact_retention_legal_hold_skips_total: u64,
    pub artifact_retention_dependency_limit_skips_total: u64,
    pub artifact_retention_expired_claims_total: u64,
    pub artifact_retention_deleted_chunks_total: u64,
    pub artifact_retention_deadline_exhausted_total: u64,
    pub artifact_retention_failures_total: u64,
    pub artifact_retention_last_cutoff: i64,
    pub artifact_retention_last_commit_seq: u64,
    pub wal_reclaimed_segments_total: u64,
    pub wal_reclaimed_bytes_total: u64,
    pub wal_reclaim_pending: u64,
    pub recovery_pack_reclaimed_files_total: u64,
    pub recovery_pack_reclaimed_bytes_total: u64,
    pub recovery_pack_reclaim_pending: u64,
    pub recovery_pack_namespace_capacity_admissions_total: u64,
    pub recovery_pack_growth_capacity_admissions_total: u64,
    pub recovery_pack_capacity_rejections_total: u64,
    pub recovery_pack_capacity_last_growth_required_bytes: u64,
    pub recovery_pack_capacity_max_growth_required_bytes: u64,
    pub recovery_pack_inventory_scan_passes_total: u64,
    pub recovery_pack_inventory_entries_total: u64,
    pub recovery_pack_inventory_quanta_total: u64,
    pub recovery_pack_reconcile_validation_passes_total: u64,
    pub recovery_pack_reconcile_mutation_passes_total: u64,
    pub recovery_pack_reconcile_entries_total: u64,
    pub recovery_pack_reconcile_quanta_total: u64,
    pub recovery_pack_verified_opens_total: u64,
    pub recovery_pack_namespace_admission_failures_total: u64,
    pub index_rebuild_pending: usize,
    pub index_rebuild_oldest_lag: u64,
    pub ready: bool,
    pub index_delta_seq: u64,
    pub claim_index_generation: u64,
    pub claim_vector_index_delta_seq: u64,
    pub claim_vector_index_generation: u64,
    pub claim_sparse_index_delta_seq: Option<u64>,
    pub claim_sparse_index_generation: Option<u64>,
    pub claim_graph_index_delta_seq: u64,
    pub claim_graph_index_generation: u64,
    pub resource_index_delta_seq: u64,
    pub resource_index_generation: u64,
    pub memory_fulltext_index_delta_seq: u64,
    pub memory_fulltext_index_generation: u64,
    pub memory_temporal_index_delta_seq: u64,
    pub memory_temporal_index_generation: u64,
    pub storage_head: u64,
    pub storage_base_watermark: u64,
    pub storage_durable_delta_watermark: u64,
    pub storage_range_watermark_bands: usize,
    pub storage_maximum_range_watermark: u64,
    pub storage_range_checkpoints_total: u64,
    pub storage_last_range_checkpoint: Option<cognivium_storage_api::RangeCheckpointStats>,
    pub storage_memtable_rows: usize,
    pub storage_memtable_bytes: usize,
    pub storage_memtable_retained_bytes: usize,
    pub storage_memtable_retained_peak_bytes: usize,
    pub storage_memtable_retained_limit_bytes: usize,
    pub storage_metadata_scan_memory: cognivium_common::MemoryUsage,
    pub storage_metadata_scan_memory_rejections: u64,
    pub storage_output_inventory_scans_total: u64,
    pub storage_output_inventory_admissions_total: u64,
    pub storage_output_inventory_reused_admissions_total: u64,
    pub storage_output_capacity_manifest_admissions_total: u64,
    pub storage_output_capacity_file_admissions_total: u64,
    pub storage_output_capacity_rejections_total: u64,
    pub storage_output_capacity_last_file_required_bytes: u64,
    pub storage_output_capacity_max_file_required_bytes: u64,
    pub storage_prepared_write_pending: bool,
    pub storage_base_segments: usize,
    pub storage_base_rows: u64,
    pub storage_base_bytes: u64,
    pub storage_base_min_segment_rows: u64,
    pub storage_base_max_segment_rows: u64,
    pub storage_base_average_segment_rows: u64,
    pub storage_base_min_segment_bytes: u64,
    pub storage_base_max_segment_bytes: u64,
    pub storage_base_average_segment_bytes: u64,
    pub storage_point_gets_total: u64,
    pub storage_point_base_readers_touched_total: u64,
    pub storage_point_run_readers_touched_total: u64,
    pub storage_point_delta_hits_total: u64,
    pub storage_point_future_runs_pruned_total: u64,
    pub storage_point_range_runs_pruned_total: u64,
    pub storage_point_checkpoint_runs_pruned_total: u64,
    pub storage_filter: cognivium_storage_columnar::PointFilterUsage,
    pub storage_filter_cache: cognivium_common::cache::CacheUsage,
    pub storage_range_sources: cognivium_storage_local::RangeSourceMetrics,
    pub storage_last_checkpoint_input_rows: usize,
    pub storage_last_checkpoint_output_segments: usize,
    pub storage_last_checkpoint_max_buffered_rows: usize,
    pub storage_last_checkpoint_max_buffered_bytes: usize,
    pub storage_last_checkpoint_encoded_bytes: usize,
    pub storage_last_checkpoint_elapsed_micros: u64,
    pub storage_row_group_cache_registered_segments: usize,
    pub storage_row_group_cache_registered_groups: usize,
    pub storage_row_group_cache_registered_estimated_bytes: usize,
    pub storage_row_group_cache_groups: usize,
    pub storage_row_group_cache_estimated_bytes: usize,
    pub storage_row_group_cache_pinned_groups: usize,
    pub storage_row_group_cache_authority_metadata_entries: usize,
    pub storage_row_group_cache_authority_metadata_bytes: usize,
    pub storage_row_group_cache_authority_metadata_pinned_entries: usize,
    pub storage_row_group_cache_authority_metadata_hits: u64,
    pub storage_row_group_cache_authority_metadata_misses: u64,
    pub storage_row_group_cache_authority_metadata_insertions: u64,
    pub storage_row_group_cache_authority_metadata_evictions: u64,
    pub storage_row_group_cache_authority_metadata_oversized_bypasses: u64,
    pub storage_row_group_cache_authority_metadata_capacity_bypasses: u64,
    pub storage_row_group_cache_authority_metadata_duplicate_loads: u64,
    pub storage_row_group_cache_authority_metadata_pinned_eviction_skips: u64,
    pub storage_row_group_cache_authority_metadata_resident_loads: u64,
    pub storage_row_group_cache_authority_metadata_transient_loads: u64,
    pub storage_row_group_cache_authority_metadata_loader_failures: u64,
    pub storage_row_group_cache_authority_metadata_memory_rejections: u64,
    pub storage_row_group_cache_hits: u64,
    pub storage_row_group_cache_misses: u64,
    pub storage_row_group_cache_insertions: u64,
    pub storage_row_group_cache_evictions: u64,
    pub storage_row_group_cache_oversized_bypasses: u64,
    pub storage_row_group_cache_capacity_bypasses: u64,
    pub storage_row_group_cache_duplicate_decodes: u64,
    pub storage_row_group_cache_pinned_eviction_skips: u64,
    pub storage_row_group_cache_resident_loads: u64,
    pub storage_row_group_cache_transient_loads: u64,
    pub storage_row_group_cache_loader_failures: u64,
    pub storage_row_group_cache_memory_rejections: u64,
    pub storage_row_group_cache_resident_memory_used_bytes: usize,
    pub storage_row_group_cache_resident_memory_peak_bytes: usize,
    pub storage_row_group_cache_resident_memory_limit_bytes: usize,
    pub storage_row_group_cache_transient_memory_used_bytes: usize,
    pub storage_row_group_cache_transient_memory_peak_bytes: usize,
    pub storage_row_group_cache_transient_memory_limit_bytes: usize,
    pub storage_source_buffer_memory: cognivium_common::MemoryUsage,
    pub storage_source_buffer_memory_rejections: u64,
    pub storage_lazy_extent_memory: cognivium_common::MemoryUsage,
    pub storage_lazy_extent_memory_rejections: u64,
    pub storage_lazy_decode_memory: cognivium_common::MemoryUsage,
    pub storage_lazy_decode_memory_rejections: u64,
    pub storage_encode_buffered_memory: cognivium_common::MemoryUsage,
    pub storage_encode_buffered_memory_rejections: u64,
    pub storage_encode_scratch_memory: cognivium_common::MemoryUsage,
    pub storage_encode_scratch_memory_rejections: u64,
    pub storage_source_file_readers: usize,
    pub storage_source_memory_readers: usize,
    pub storage_source_other_readers: usize,
    pub storage_source_format_v2_readers: usize,
    pub storage_source_format_v3_readers: usize,
    pub storage_segment_full_opens: u64,
    pub storage_segment_deferred_opens: u64,
    pub storage_segment_full_verifications: u64,
    pub storage_segment_full_verification_failures: u64,
    pub storage_deferred_open_payload_pages: u64,
    pub storage_deferred_open_payload_bytes: u64,
    pub storage_deferred_open_coalesced_groups: u64,
    pub storage_deferred_open_legacy_groups: u64,
    pub storage_deferred_open_metadata_bytes: u64,
    pub storage_source_schema_summary_available_groups: u64,
    pub storage_source_schema_summary_unavailable_groups: u64,
    pub storage_source_schema_summary_retained_bytes: u64,
    pub storage_source_read_calls: u64,
    pub storage_source_read_bytes: u64,
    pub storage_source_read_errors: u64,
    pub storage_source_backend_calls: u64,
    pub storage_source_backend_interrupts: u64,
    pub storage_source_backend_short_progress: u64,
    pub storage_lazy_metadata_read_calls: u64,
    pub storage_lazy_metadata_read_bytes: u64,
    pub storage_lazy_payload_materializations: u64,
    pub storage_lazy_payload_read_pages: u64,
    pub storage_lazy_payload_read_extents: u64,
    pub storage_lazy_payload_extent_cache_hits: u64,
    pub storage_lazy_payload_read_bytes: u64,
    pub storage_lazy_payload_decoded_bytes: u64,
    pub storage_lazy_payload_available_bytes: u64,
    pub storage_lazy_payload_materialized_bytes: u64,
    pub storage_lazy_payload_errors: u64,
    pub storage_payload_codec: cognivium_storage_columnar::PayloadCodecUsage,
    pub storage_active_runs: usize,
    pub storage_freezes_total: u64,
    pub storage_compactions_total: u64,
    pub storage_last_compaction_input_rows: usize,
    pub storage_last_compaction_input_bytes: usize,
    pub storage_last_compaction_output_rows: usize,
    pub storage_last_compaction_output_bytes: usize,
    pub storage_last_compaction_max_buffered_rows: usize,
    pub storage_last_compaction_max_buffered_bytes: usize,
    pub storage_last_compaction_elapsed_micros: u64,
    pub storage_compaction_max_input_rows: usize,
    pub storage_compaction_max_input_bytes: usize,
    pub storage_compaction_max_buffered_rows: usize,
    pub storage_compaction_max_buffered_bytes: usize,
    pub storage_retired_pending: usize,
    pub storage_reclaim_lease_skips_total: u64,
    pub storage_quarantined_files_total: u64,
    pub storage_quarantined_bytes_total: u64,
    pub storage_purged_files_total: u64,
    pub storage_purged_bytes_total: u64,
    pub storage_orphan_reconciled_total: u64,
    pub storage_active_bytes: u64,
    pub storage_managed_bytes: u64,
    pub storage_physical_amplification_millis: u64,
    pub storage_maintenance_last_error_code: Option<String>,
    pub storage_publication: cognivium_common::publication::RecoveryStatus,
    pub wal: crate::wal::WalSnapshot,
    pub recovery: RecoveryStats,
    pub resource_governor: cognivium_resource_governor::ResourceGovernorSnapshot,
    pub page_codec_memory: PageCodecMemorySnapshot,
    pub device_io_registry: cognivium_resource_governor::DeviceIoRegistrySnapshot,
}

#[derive(Debug)]
pub struct Database {
    // Join the compactor before releasing the database instance or root leases.
    storage: cognivium_storage_local::OnlineStorage,
    instance: Arc<instance::DatabaseInstance>,
    config: DatabaseConfig,
    state: RwLock<State>,
    wal: Mutex<Wal>,
    wal_health: cognivium_wal::WalHealth,
    recovery_stats: RecoveryStats,
    recovery_proof_memory: recovery::RecoveryProofMemory,
    recovery_pack_capacity: RecoveryPackCapacityCounters,
    recovery_pack_namespace: Arc<RecoveryPackNamespaceCounters>,
    resource_governor: ResourceGovernor,
    page_codecs: PageCodecRuntime,
    retention_runtime: retention_runtime::ActiveRetentionRuntime,
    deletion_proofs: DeletionProofRegistry,
    device_io_runtime: DatabaseRuntime,
    commit_lock: Mutex<()>,
    commit_activity: admission::Activity,
    retention_participant_completed_seq: AtomicU64,
    #[cfg(test)]
    integration_storage_prepared_pause: commit_test_hooks::StoragePreparedPauseSlot,
    #[cfg(test)]
    semantic_payload_prepared_pause: commit_test_hooks::StoragePreparedPauseSlot,
    #[cfg(test)]
    semantic_operation_prepared_pause: commit_test_hooks::StoragePreparedPauseSlot,
    #[cfg(test)]
    neutral_extension_staged_pause: commit_test_hooks::StoragePreparedPauseSlot,
    #[cfg(test)]
    neutral_extension_committed_pause: commit_test_hooks::StoragePreparedPauseSlot,
    #[cfg(test)]
    reclamation_committed_pause: commit_test_hooks::StoragePreparedPauseSlot,
    metrics: Metrics,
    claim_index: RwLock<Arc<dyn MutableIndex>>,
    claim_vector_index: RwLock<Arc<dyn MutableIndex>>,
    claim_sparse_index: RwLock<Option<Arc<dyn MutableIndex>>>,
    claim_graph_index: RwLock<Arc<dyn MutableIndex>>,
    claim_fields: Arc<RwLock<claim_fields::directory::Directory>>,
    frozen_claim_indexes: Mutex<frozen_claim_index::FrozenClaimHandles>,
    frozen_hybrid_claims: Mutex<hybrid_claims::HybridHandles>,
    claim_graph_analytics_index: RwLock<Option<Arc<dyn MutableIndex>>>,
    resource_index: RwLock<Arc<dyn MutableIndex>>,
    memory_fulltext_index: RwLock<Arc<dyn MutableIndex>>,
    memory_temporal_index: RwLock<Arc<dyn MutableIndex>>,
    index_registry: Arc<IndexRegistry>,
    artifact_store: LocalArtifactStore,
    artifact_debt: Mutex<artifact_debt::Coordinator>,
    artifact_purge: Mutex<artifact_purge::Coordinator>,
    index_memory: IndexMemoryRuntime,
    #[cfg(feature = "sql")]
    visibility_cache: query::temporal::Cache,
    query_result_memory: query::result_memory::QueryResultMemory,
    query_wire_memory: query_wire::QueryWireMemory,
    schema_page_signer: schema_page::token::SchemaPageSigner,
    semantic_page_signer: semantic_page::token::SemanticPageSigner,
    retention_read_memory: cognivium_common::SharedMemoryBudget,
    memory_consolidation_memory: memory_consolidation_memory::MemoryConsolidationMemory,
    memory_consolidation_replay_memory: memory_consolidation_memory::MemoryConsolidationMemory,
    ordered_identities: Arc<dyn OrderedIdentityDirectory>,
    query_pages: query::page::QueryPageRegistry,
    paged_vector_query_memory: PagedVectorQueryMemory,
    paged_vector_metrics: PagedVectorMetrics,
    paged_fulltext_query_memory: PagedFullTextQueryMemory,
    paged_fulltext_metrics: PagedFullTextMetrics,
    learned_sparse_runtime: Option<learned_sparse::LearnedSparseRuntime>,
    retained_indexes: Mutex<RetainedIndexHandles>,
    rebuild_queue: Mutex<BTreeMap<IndexId, PendingRebuild>>,
    projection_migration: Option<ProjectionMigrationRuntime>,
    replication: replication::ReplicationRuntime,
    _lock: DatabaseLock,
    // Must be dropped last so the managed-root lease outlives every database handle.
    _managed_replica: Option<Arc<cognivium_replication_local::LocalGenerationReader>>,
}

#[derive(Debug)]
struct BuiltIndexes {
    registry: Arc<IndexRegistry>,
    claim: Arc<dyn MutableIndex>,
    claim_vector: Arc<dyn MutableIndex>,
    claim_sparse: Option<Arc<dyn MutableIndex>>,
    claim_graph: Arc<dyn MutableIndex>,
    claim_graph_analytics: Option<Arc<dyn MutableIndex>>,
    resource: Arc<dyn MutableIndex>,
    memory_fulltext: Arc<dyn MutableIndex>,
    memory_temporal: Arc<dyn MutableIndex>,
    artifact_opens: u64,
    artifact_fallbacks: u64,
    artifact_quarantines: u64,
    pending_rebuilds: BTreeMap<IndexId, PendingRebuild>,
}

#[derive(Debug, Default)]
struct ArtifactReconcileReport {
    quarantined: u64,
    quarantined_bytes: u64,
    physical_pending: u64,
}

#[derive(Debug, Clone)]
struct PendingRebuild {
    generation: Generation,
    epoch: u64,
    trigger_seq: u64,
    reason_code: String,
    attempts: u32,
    status: IndexHealthStatus,
    next_retry_at: TimestampMillis,
}

impl Database {
    pub fn open(config: DatabaseConfig) -> Result<Self> {
        Self::open_with_runtime(config, DatabaseRuntime::default())
    }

    pub fn open_with_runtime(config: DatabaseConfig, runtime: DatabaseRuntime) -> Result<Self> {
        Self::open_inner(config, runtime, DatabaseLockMode::WritableOwner, None, None)
    }

    /// Opens the explicit encrypted owner without widening the plaintext
    /// `Database` operation surface.
    pub fn open_encrypted(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
    ) -> Result<EncryptedDatabase> {
        EncryptedDatabase::open(config, runtime)
    }

    fn open_inner(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
        lock_mode: DatabaseLockMode,
        managed_replica: Option<Arc<cognivium_replication_local::LocalGenerationReader>>,
        injected_resources: Option<ResourceGovernor>,
    ) -> Result<Self> {
        verification::validate_config(&config)?;
        if runtime.binary_bge_m3_projections && config.precomputed_sparse.is_none() {
            return Err(Error::InvalidInput(
                "binary BGE-M3 projections require precomputed_sparse".into(),
            ));
        }
        encryption_profile::reject_pending_open(&config, &runtime)?;
        let validation = verification::validate_open_policies(&config, &runtime)?;
        let ordered_identity_provider = validation.ordered_identity_provider;
        let recovery_proof_memory_limit = validation.recovery_proof_memory_limit;
        if !config.access_mode.writable() {
            require_existing_replica_directory(&config.data_dir)?;
        }
        let bootstrap_io = if config.access_mode.writable() {
            runtime.acquire_target_directory(&config.data_dir, &config.resources.io)?
        } else {
            runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?
        };
        let root_io_context = IoContext::commit_recovery();
        if config.access_mode.writable() {
            create_data_directory(&config.data_dir, &bootstrap_io, root_io_context)?;
        }
        let device_io =
            runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let resource_governor = match injected_resources {
            Some(resources)
                if resources.config() == &config.resources
                    && resources.device_io().shares_domain(&device_io) =>
            {
                resources
            }
            Some(_) => {
                return Err(Error::InvalidInput(
                    "injected resource governor differs from the database device or policy".into(),
                ));
            }
            None => ResourceGovernor::with_device_io(config.resources.clone(), device_io)
                .map_err(resource_error)?,
        };
        let instance = instance::DatabaseInstance::new(resource_governor.retained_memory())?;
        let learned_sparse_runtime = if let Some(external) = &config.precomputed_sparse {
            Some(learned_sparse::LearnedSparseRuntime::open_precomputed(
                external,
                &resource_governor,
            )?)
        } else {
            learned_sparse::LearnedSparseRuntime::open_optional(
                config.learned_sparse.as_ref(),
                &resource_governor,
            )?
        };
        let wal_recovery_memory = cognivium_wal::WalRecoveryMemory::from_budget(
            resource_governor
                .memory_pool(config.wal.recovery_memory_hard_bytes)
                .map_err(resource_error)?,
        );
        let recovery_proof_memory = recovery::RecoveryProofMemory::from_budget(
            resource_governor
                .memory_pool(recovery_proof_memory_limit)
                .map_err(resource_error)?,
            &config.recovery,
        )?;
        let artifact_load_memory =
            index_resources::artifact_load_memory(&resource_governor, &config)?;
        let index_memory = index_resources::provider_memory(&resource_governor, &config)?;
        let query_result_memory = query::result_memory::QueryResultMemory::new(
            resource_governor
                .memory_pool(config.resources.query_result_memory_hard_bytes)
                .map_err(resource_error)?,
        );
        let query_wire_memory = query_wire::QueryWireMemory::new(
            resource_governor
                .memory_pool(config.resources.query_wire_memory_hard_bytes)
                .map_err(resource_error)?,
        );
        // Shared across requests and linked to the process-wide parent.
        let retention_read_memory = resource_governor
            .memory_pool(
                cognivium_retention_control_api::RETENTION_READ_MEMORY_HARD_BYTES
                    .min(config.resources.retained_memory_hard_bytes),
            )
            .map_err(resource_error)?;
        let memory_consolidation_memory =
            memory_consolidation_memory::MemoryConsolidationMemory::new(
                resource_governor
                    .memory_pool(config.resources.memory_consolidation_memory_hard_bytes)
                    .map_err(resource_error)?,
            );
        let memory_consolidation_replay_memory =
            memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
                resource_governor
                    .memory_pool(config.resources.retained_memory_hard_bytes)
                    .map_err(resource_error)?,
            );
        let ordered_identity_memory = resource_governor
            .memory_pool(config.resources.ordered_identity_memory_hard_bytes)
            .map_err(resource_error)?;
        let query_pages = query::page::QueryPageRegistry::new(config.query_pages)?;
        let page_codec_memory = resource_governor
            .memory_pool(config.resources.page_codec_session_hard_bytes)
            .map_err(resource_error)?;
        let page_codecs =
            PageCodecRuntime::with_builtins(page_codec_memory.clone()).map_err(resource_error)?;
        let recovery_pack_namespace = Arc::new(RecoveryPackNamespaceCounters::default());
        let mut proof = recovery::RecoveryProof::new_with_resources(
            &config.recovery,
            page_codecs.clone(),
            recovery_proof_memory.clone(),
        )?
        .with_namespace_counters(recovery_pack_namespace.clone());
        let mut column_codecs =
            ColumnCodecRegistry::with_builtins_and_page_codecs(page_codecs.clone());
        authority::register_authority_typed_columns(&mut column_codecs).map_err(storage_error)?;
        let column_codecs = Arc::new(column_codecs);
        let storage_resources = StorageResources::new_with_memory_domains(
            resource_governor
                .memory_pool(config.storage.memtable_retained_hard_bytes)
                .map_err(resource_error)?,
            resource_governor.retained_memory().clone(),
            resource_governor
                .memory_pool(config.storage.metadata_scan_memory_hard_bytes)
                .map_err(resource_error)?,
            column_codecs,
            resource_governor.device_io().clone(),
        );
        let lock = DatabaseLock::acquire_with_mode(
            &config.data_dir,
            resource_governor.device_io(),
            root_io_context,
            lock_mode,
        )?;
        let has_format = initialization::format_present(&config.data_dir)?;
        if has_format {
            validate_format(
                &config.data_dir,
                resource_governor.device_io(),
                root_io_context,
            )?;
        }
        let mode = match (has_format, config.access_mode.writable()) {
            (true, true) => cognivium_wal::OpenMode::Existing,
            (true, false) => cognivium_wal::OpenMode::ExistingReadOnly,
            (false, true) => cognivium_wal::OpenMode::InitializeEmpty,
            (false, false) => {
                return Err(Error::RecoveryRequired {
                    code: "DATABASE_FORMAT_MISSING".into(),
                    message: "read-only replica requires an existing database format".into(),
                });
            }
        };
        #[cfg(feature = "fault-injection")]
        let wal = if let Some(controller) = &config.wal_faults {
            Wal::open_with_visitor_faults_and_resources(
                &config.data_dir,
                config.wal.clone(),
                mode,
                controller.clone(),
                resource_governor.device_io().clone(),
                wal_recovery_memory.clone(),
                |record| proof.append(record),
            )?
        } else {
            Wal::open_with_visitor_and_resources(
                &config.data_dir,
                config.wal.clone(),
                mode,
                resource_governor.device_io().clone(),
                wal_recovery_memory.clone(),
                |record| proof.append(record),
            )?
        };
        #[cfg(not(feature = "fault-injection"))]
        let wal = Wal::open_with_visitor_and_resources(
            &config.data_dir,
            config.wal.clone(),
            mode,
            resource_governor.device_io().clone(),
            wal_recovery_memory,
            |record| proof.append(record),
        )?;
        let wal_snapshot = wal.snapshot();
        proof.attach_anchor(
            &config.data_dir,
            &config.recovery,
            wal_snapshot.retention_anchor.as_ref(),
            resource_governor.device_io(),
            cognivium_resource_governor::IoContext::commit_recovery(),
        )?;
        let active_pack = wal_snapshot
            .retention_anchor
            .as_ref()
            .map(recovery_pack::descriptor_from_anchor)
            .transpose()?;
        let (pack_reclaim, wal_reclaim) = if config.access_mode.writable() {
            (
                recovery_pack::reconcile(
                    &config.data_dir,
                    &config.recovery.pack,
                    active_pack.as_ref(),
                    resource_governor.device_io(),
                    cognivium_resource_governor::IoContext::maintenance(),
                    &recovery_pack_namespace,
                )?,
                wal.reconcile_unreferenced_segments()?,
            )
        } else {
            (
                cognivium_recovery_pack_local::ReclaimReport::default(),
                cognivium_wal::WalReclaimReport::default(),
            )
        };
        let projection_migration = if config.access_mode.writable() {
            Some(ProjectionMigrationRuntime::open(
                &config.data_dir,
                &config.projection_migration,
                &resource_governor,
                page_codecs.clone(),
            )?)
        } else {
            None
        };
        let retention_runtime = retention_runtime::with_paged_defaults(
            config.retention_runtime,
            resource_governor.retained_memory().clone(),
            page_codecs.clone(),
            projection_migration.as_ref(),
        )?;
        if !has_format {
            initialize_directory(
                &config.data_dir,
                resource_governor.device_io(),
                root_io_context,
            )?;
        }
        let wal_health = wal.health();
        let storage = if config.access_mode.writable() {
            LocalStorage::open_with_resources(
                &config.data_dir,
                config.storage.clone(),
                storage_resources,
            )
        } else {
            LocalStorage::open_existing_read_only_with_resources(
                &config.data_dir,
                config.storage.clone(),
                storage_resources,
            )
        }
        .map_err(storage_error)?;
        let artifact_io_scope = IoContext::commit_recovery()
            .enter()
            .map_err(resource_error)?;
        let artifact_root = config.data_dir.join("index-artifacts");
        let artifact_store = if config.access_mode.writable() {
            LocalArtifactStore::open_with_resources(
                artifact_root,
                resource_governor.device_io().clone(),
                artifact_load_memory,
            )
        } else {
            LocalArtifactStore::open_existing_read_only_with_resources(
                artifact_root,
                resource_governor.device_io().clone(),
                artifact_load_memory,
            )
        }
        .and_then(|store| {
            store.with_limits(
                config.index_artifact_max_file_bytes,
                config.index_artifact_max_generation_bytes,
            )
        })
        .map(|store| {
            store.with_capacity_emergency_reserve_bytes(
                config.index_artifact_emergency_reserve_bytes,
            )
        })
        .map_err(index_error)?;
        let (mut state, recovery_stats) = proof.restore(
            &config,
            &wal,
            &storage,
            projection_migration.as_ref(),
            &memory_consolidation_replay_memory,
            resource_governor.retained_memory(),
        )?;
        state.knowledge.activate_live_history()?;
        let ordered_identity_rebuild = query::ordered_identity::rebuild(
            &state,
            ordered_identity_memory,
            ordered_identity_provider.as_ref(),
        )?;
        let replication =
            replication::ReplicationRuntime::open(&config, &resource_governor, wal_snapshot.head)?;
        observation_quarantine::verify_persistent_schedule(&storage, &state)?;
        let index_startup_mode = if config.access_mode.writable() {
            IndexStartupMode::WritableRecovery
        } else {
            IndexStartupMode::ImmutableReplica
        };
        let mut artifact_debt = artifact_debt::Coordinator::new();
        let artifact_recovery = artifact_debt
            .startup(
                &artifact_debt::CatalogView::from_state(&state),
                &artifact_store,
                index_startup_mode,
                Deadline::after(Duration::from_millis(
                    resource_governor.config().io.default_wait_millis,
                )),
            )
            .map_err(index_error)?;
        let paged_resources =
            index_resources::paged_index_resources(&resource_governor, &config, &page_codecs)?;
        let paged_vector_resources = paged_resources.vector;
        let paged_vector_query_memory = paged_vector_resources.query_memory.clone();
        let paged_vector_metrics = paged_vector_resources.metrics.clone();
        let paged_fulltext_resources = paged_resources.fulltext;
        let paged_fulltext_query_memory = paged_fulltext_resources.query_memory.clone();
        let paged_fulltext_metrics = paged_fulltext_resources.metrics.clone();
        let indexes = build_indexes(
            &state,
            &artifact_store,
            &index_memory,
            &paged_vector_resources,
            &paged_fulltext_resources,
            learned_sparse_runtime.as_ref(),
            index_startup_mode,
        )?;
        // Absence is normal. An invalid or temporarily unavailable Active
        // generation is retained as an observable runtime error while the
        // authoritative path remains available; no unverified handle escapes.
        let _retention_restore = retention_runtime.restore_active(
            &state.catalog.retention_catalog,
            CommitSeq(state.commit_seq),
            &artifact_store,
            &storage,
        );
        drop(artifact_io_scope);
        let mut retained_indexes = BTreeMap::new();
        for index in [
            &indexes.claim,
            &indexes.claim_vector,
            &indexes.claim_graph,
            &indexes.resource,
            &indexes.memory_fulltext,
            &indexes.memory_temporal,
        ] {
            retained_indexes.insert(
                (index.descriptor().id.clone(), index.descriptor().generation),
                index.clone(),
            );
        }
        if let Some(index) = &indexes.claim_graph_analytics {
            retained_indexes.insert(
                (index.descriptor().id.clone(), index.descriptor().generation),
                index.clone(),
            );
        }
        if let Some(index) = &indexes.claim_sparse {
            retained_indexes.insert(
                (index.descriptor().id.clone(), index.descriptor().generation),
                index.clone(),
            );
        }
        let metrics = Metrics::default();
        metrics.recoveries.store(1, Ordering::Relaxed);
        metrics.ordered_identity_startup_degradations.store(
            u64::from(ordered_identity_rebuild.degraded),
            Ordering::Relaxed,
        );
        metrics
            .ordered_relationship_target_startup_degradations
            .store(
                u64::from(ordered_identity_rebuild.relationship_degraded),
                Ordering::Relaxed,
            );
        metrics
            .index_artifact_opens
            .store(indexes.artifact_opens, Ordering::Relaxed);
        metrics
            .index_artifact_fallbacks
            .store(indexes.artifact_fallbacks, Ordering::Relaxed);
        metrics.index_artifact_quarantines.store(
            indexes
                .artifact_quarantines
                .saturating_add(artifact_recovery.quarantined),
            Ordering::Relaxed,
        );
        metrics
            .index_artifact_physical_pending
            .store(artifact_recovery.physical_pending, Ordering::Relaxed);
        metrics
            .wal_reclaimed_segments
            .store(wal_reclaim.deleted_segments, Ordering::Relaxed);
        metrics
            .wal_reclaimed_bytes
            .store(wal_reclaim.deleted_bytes, Ordering::Relaxed);
        metrics.wal_reclaim_pending.store(
            wal_reclaim
                .pending_segments
                .saturating_add(wal_reclaim.pending_temporaries)
                .saturating_add(u64::from(wal_reclaim.directory_sync_pending)),
            Ordering::Relaxed,
        );
        metrics
            .recovery_pack_reclaimed_files
            .store(pack_reclaim.deleted_files, Ordering::Relaxed);
        metrics
            .recovery_pack_reclaimed_bytes
            .store(pack_reclaim.deleted_bytes, Ordering::Relaxed);
        metrics.recovery_pack_reclaim_pending.store(
            pack_reclaim
                .pending_files
                .saturating_add(u64::from(pack_reclaim.directory_sync_pending)),
            Ordering::Relaxed,
        );
        metrics.ready.store(true, Ordering::Release);
        let recovered_commit_seq = state.commit_seq;
        let db = Self {
            instance,
            config,
            state: RwLock::new(state),
            wal: Mutex::new(wal),
            wal_health,
            recovery_stats,
            recovery_proof_memory,
            recovery_pack_capacity: RecoveryPackCapacityCounters::default(),
            recovery_pack_namespace,
            #[cfg(feature = "sql")]
            visibility_cache: query::temporal::Cache::new(resource_governor.retained_memory()),
            resource_governor,
            page_codecs,
            retention_runtime,
            deletion_proofs: DeletionProofRegistry::new(),
            device_io_runtime: runtime,
            commit_lock: Mutex::new(()),
            commit_activity: admission::Activity::default(),
            retention_participant_completed_seq: AtomicU64::new(recovered_commit_seq),
            #[cfg(test)]
            integration_storage_prepared_pause: Mutex::new(None),
            #[cfg(test)]
            semantic_payload_prepared_pause: Mutex::new(None),
            #[cfg(test)]
            semantic_operation_prepared_pause: Mutex::new(None),
            #[cfg(test)]
            neutral_extension_staged_pause: Mutex::new(None),
            #[cfg(test)]
            neutral_extension_committed_pause: Mutex::new(None),
            #[cfg(test)]
            reclamation_committed_pause: Mutex::new(None),
            metrics,
            claim_index: RwLock::new(indexes.claim),
            claim_vector_index: RwLock::new(indexes.claim_vector),
            claim_sparse_index: RwLock::new(indexes.claim_sparse),
            claim_graph_index: RwLock::new(indexes.claim_graph),
            claim_fields: Default::default(),
            frozen_claim_indexes: Mutex::new(BTreeMap::new()),
            frozen_hybrid_claims: Mutex::default(),
            claim_graph_analytics_index: RwLock::new(indexes.claim_graph_analytics),
            resource_index: RwLock::new(indexes.resource),
            memory_fulltext_index: RwLock::new(indexes.memory_fulltext),
            memory_temporal_index: RwLock::new(indexes.memory_temporal),
            index_registry: indexes.registry,
            artifact_store,
            artifact_debt: Mutex::new(artifact_debt),
            artifact_purge: Mutex::new(artifact_purge::Coordinator::default()),
            index_memory,
            query_result_memory,
            query_wire_memory,
            schema_page_signer: schema_page::token::SchemaPageSigner::default(),
            semantic_page_signer: semantic_page::token::SemanticPageSigner::default(),
            retention_read_memory,
            memory_consolidation_memory,
            memory_consolidation_replay_memory,
            ordered_identities: ordered_identity_rebuild.directory,
            query_pages,
            paged_vector_query_memory,
            paged_vector_metrics,
            paged_fulltext_query_memory,
            paged_fulltext_metrics,
            learned_sparse_runtime,
            retained_indexes: Mutex::new(retained_indexes),
            rebuild_queue: Mutex::new(indexes.pending_rebuilds),
            storage: cognivium_storage_local::OnlineStorage::new(storage),
            projection_migration,
            replication,
            _lock: lock,
            _managed_replica: managed_replica,
        };
        if db.config.claim_field_warmup_bytes != 0 {
            claim_fields::directory::warm(&db, &*db.state.read().map_err(lock_error)?);
        }
        Ok(db)
    }
}

pub fn now_millis() -> TimestampMillis {
    #[cfg(test)]
    if let Some(timestamp) = test_clock::current() {
        return timestamp;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
        })
}

fn resource_id(tenant: &str, kind: &str) -> String {
    format!("cv:{tenant}:{kind}:{}", Uuid::now_v7())
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> Error {
    Error::Conflict("internal state lock poisoned".into())
}

#[cfg(feature = "sql")]
pub(crate) use query::page::SqlWire;
#[cfg(feature = "sql")]
pub use query::page::{
    SqlAttribute, SqlGraphScope, SqlRequest, SqlResponse, SqlRetrievalInfo, SqlScanMetrics,
};
