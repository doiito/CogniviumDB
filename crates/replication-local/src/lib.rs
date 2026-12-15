#![forbid(unsafe_code)]

mod backup;
mod bounded_json;
mod capacity;
mod codec;
mod control;
mod download;
mod export;
mod export_sink;
#[cfg(test)]
mod export_sink_tests;
mod faults;
mod format;
mod generation_integrity;
mod generation_manifest;
mod generation_repair;
#[cfg(test)]
mod generation_repair_tests;
mod generation_store;
#[cfg(feature = "fault-injection")]
pub mod hdd_benchmark;
mod io;
mod mirror_control;
mod package_reader;
mod promotion_control;
mod publication;
mod receiver_control;
mod reclamation;
mod retention;
mod store;
mod writer;

pub use backup::ReplicationBackupFile;
pub use control::{LocalSourceControl, SourceControlSession, SourceStateHandle};
pub use download::{
    DownloadObserver, DownloadProgress, DownloadStage, DownloadStageEvent, ResumablePackageWriter,
};
pub use export::{
    RawExportPlan, RawExportReceipt, RawPackageExporter, ReplicationExportCodecStats,
    ReplicationExportEncoding,
};
pub use export_sink::{PackageExportSink, PackageExportSinkFactory, PackageExportSinkLimits};
#[cfg(any(test, feature = "fault-injection"))]
pub use faults::{
    DownloadFaultController, DownloadFaultPoint, FaultAction, FaultController, FaultPoint,
    GenerationReclamationFaultController, GenerationReclamationFaultPoint,
    ReclamationFaultController, ReclamationFaultPoint, RepairPublicationFaultController,
    RepairPublicationFaultPoint, RepairWorkspaceFaultController, RepairWorkspaceFaultPoint,
    RetentionFaultController, RetentionFaultPoint, ScrubFaultController, ScrubFaultPoint,
    SourceFaultController, SourceFaultPoint,
};
pub use format::{
    EncodedRawPage, ReplicationRecord, encode_raw_page, validate_raw_page, visit_raw_page,
};
pub use generation_integrity::{
    GenerationBuildFile, GenerationIntegrityBuildReceipt, GenerationIntegrityPolicy,
    GenerationIntegrityRuntime,
};
pub use generation_manifest::{
    DATABASE_PREFIX, GENERATION_FORMAT_V1, GENERATION_FORMAT_V2, GENERATION_FORMAT_V3,
    GENERATION_FORMAT_V4, GENERATION_FORMAT_VERSION, GenerationFile, GenerationFileIntegrityRef,
    INTEGRITY_PREFIX, MAX_GENERATION_FILES, MAX_GENERATION_PATH_BYTES, RECEIVER_CONTROL_PATH,
    ReplicaGenerationManifest, integrity_sidecar_path,
};
pub use generation_repair::{
    GENERATION_REPAIR_PLAN_VERSION, GenerationRepairDifference, GenerationRepairFileAction,
    GenerationRepairFileIdentity, GenerationRepairFilePlan, GenerationRepairGenerationIdentity,
    GenerationRepairMerkleIdentity, GenerationRepairPlan, GenerationRepairPlanLimits,
    plan_generation_repair,
};
pub use generation_store::{
    GENERATION_REPAIR_EXECUTION_PLAN_VERSION, GENERATION_REPAIR_EXTENT_FORMAT_VERSION,
    GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES, GENERATION_REPAIR_SEMANTIC_RECEIPT_VERSION,
    GENERATION_REPAIR_SEMANTIC_VERSION, GENERATION_REPAIR_TRANSFER_FORMAT_VERSION,
    GenerationCloneReceipt, GenerationReclamationReceipt, GenerationRepairAdmission,
    GenerationRepairExecutionEnvironment, GenerationRepairExecutionLimits,
    GenerationRepairExecutionPlan, GenerationRepairExecutionStep, GenerationRepairExtentIdentity,
    GenerationRepairExtentMember, GenerationRepairExtentReader, GenerationRepairExtentRequest,
    GenerationRepairExtentResponse, GenerationRepairExtentSource,
    GenerationRepairExtentSourceIdentity, GenerationRepairFileExecutionAction,
    GenerationRepairFileExecutionReceipt, GenerationRepairManifestResponse,
    GenerationRepairPlanningLimits, GenerationRepairPlanningReceipt,
    GenerationRepairPreparationReceipt, GenerationRepairPublicationReceipt,
    GenerationRepairRangeExecutionReceipt, GenerationRepairSemanticLimits,
    GenerationRepairSemanticProfile, GenerationRepairSemanticReceipt,
    GenerationRepairSemanticRequest, GenerationRepairSemanticVerifier, GenerationRepairSource,
    GenerationRepairTransferLayer, GenerationRepairTransferReceipt, GenerationRepairWorkspace,
    GenerationRepairWorkspacePhase, GenerationRepairWorkspaceProgress, GenerationScrubBatchReceipt,
    GenerationScrubConfig, GenerationScrubFileMode, GenerationScrubSession, GenerationStaging,
    InstalledGeneration, LocalGenerationReader, LocalGenerationRepairExtentSession,
    LocalGenerationRepairExtentSource, LocalGenerationStore, ValidatedGenerationRepairExtent,
    plan_generation_repair_execution, verify_repair_candidate_namespace, verify_repair_semantics,
};
pub use mirror_control::{LocalMirrorControl, MirrorState};
pub use package_reader::{
    VerifiedPackageReceipt, package_reader_memory_upper_bound, visit_verified_package,
    visit_verified_raw_package,
};
pub use promotion_control::{LocalPromotionControl, PROMOTION_FILE};
pub use receiver_control::{LocalReceiverControl, ReceiverStateHandle};
pub use reclamation::PackageReclamationReceipt;
pub use retention::{LocalRetentionControl, RETENTION_FILE, RetentionStateHandle};
pub use store::{LocalPackageStore, LocalReplicationConfig};

#[cfg(test)]
mod tests;

use cognivium_common::StableError;

fn error(code: &str, message: impl Into<String>) -> StableError {
    StableError::new(code, message)
}

fn io_error(value: std::io::Error) -> StableError {
    cognivium_common::io_errors::stable_io_error("REPLICATION_IO", value)
}

fn corrupt(message: impl Into<String>) -> StableError {
    error("REPLICATION_PACKAGE_CORRUPT", message)
}
