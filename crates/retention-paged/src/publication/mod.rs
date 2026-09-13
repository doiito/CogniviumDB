mod producer;

#[cfg(test)]
mod tests;

pub use producer::{
    RetentionAuthorityBinding, RetentionGenerationPublicationReceipt,
    RetentionGenerationWorkspaceProducer,
};
