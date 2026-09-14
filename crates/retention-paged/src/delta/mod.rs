mod config;
mod model;
pub(crate) mod state;
mod store;

pub use config::RetentionDeltaConfig;
pub use model::{RetentionDeltaBatch, RetentionDeltaMutation};
pub use state::RetentionDeltaSnapshot;
pub use store::{RetentionDeltaLineage, RetentionDeltaStore};

#[cfg(test)]
mod tests;
