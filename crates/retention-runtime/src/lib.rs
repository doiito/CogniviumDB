#![forbid(unsafe_code)]

mod bind;
mod build;
mod build_contract;
mod factory;
mod open;
mod options;
mod registry;

pub use bind::{BoundRetentionConfiguration, RetentionBindRequest, RetentionConfiguration};
pub use build::{
    PreparedRetentionBuild, PreparedRetentionPublication, RetentionPublicationOwner,
    RetentionPublicationPlanning, RetentionPublicationPolicy,
    RetentionPublicationResourceAdmission, RetentionPublicationResources,
    RetentionWorkspacePublication, VerifiedRetentionBuild,
};
pub use build_contract::{
    RetentionBuildAlgorithm, RetentionBuildLimits, RetentionBuildOperation,
    RetentionBuildPhysicalObservation, RetentionBuildPlan, RetentionBuildRequest,
    RetentionPublicationNormalizer, RetentionPublicationProof,
};
pub use factory::{
    OpenedRetentionProvider, RetentionGenerationFactory, RetentionOpenAlgorithm,
    RetentionOpenMemoryPlan, RetentionOpenPlan, RetentionOpenRequest,
};
pub use open::{PreparedRetentionOpen, RETENTION_ARTIFACT_INDEX_ID, RetentionArtifactOpenBinding};
pub use options::CanonicalRetentionOptions;
pub use registry::{
    MAX_RETENTION_FACTORIES, RetentionFactoryRegistry, RetentionFactoryRegistryBuilder,
};

pub const MAX_RETENTION_CONFIG_BYTES: usize = 64 * 1024;

fn contract(message: impl Into<String>) -> cognivium_common::StableError {
    cognivium_common::StableError::new("RETENTION_OPEN_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> cognivium_common::StableError {
    cognivium_common::StableError {
        code: "RETENTION_OPEN_LIMIT".into(),
        message: message.into(),
        retryable: true,
    }
}

#[cfg(test)]
mod tests;
