mod config;
mod model;
mod state;
mod store;

pub use config::RetentionDeltaConfig;
pub use model::{RetentionDeltaBatch, RetentionDeltaMutation};
pub use state::{RetentionDeltaCursor, RetentionDeltaEntry, RetentionDeltaSnapshot};
pub use store::RetentionDeltaStore;

#[cfg(test)]
mod tests;
