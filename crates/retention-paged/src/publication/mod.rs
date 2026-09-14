mod producer;

#[cfg(test)]
mod tests;

pub use cognivium_retention_api::RetentionAuthorityBinding;
pub use producer::{RetentionGenerationPublicationReceipt, RetentionGenerationWorkspaceProducer};
