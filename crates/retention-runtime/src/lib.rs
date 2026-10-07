#![forbid(unsafe_code)]

mod factory;
mod open;
mod registry;

pub use factory::{
    OpenedRetentionProvider, RetentionOpenAlgorithm, RetentionOpenFactory, RetentionOpenMemoryPlan,
    RetentionOpenPlan, RetentionOpenRequest,
};
pub use open::{PreparedRetentionOpen, RETENTION_ARTIFACT_INDEX_ID, RetentionArtifactOpenBinding};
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
