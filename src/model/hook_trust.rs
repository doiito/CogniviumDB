use serde::{Deserialize, Serialize};
use std::fmt;

/// Exact public transition material. Signing keys never enter the database.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HookTrustTransitionChange {
    pub document: String,
    pub previous_signature_base64: String,
    pub next_signature_base64: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HookTrustTransitionRequest {
    pub change: HookTrustTransitionChange,
    pub deadline_ms: u64,
}

impl fmt::Debug for HookTrustTransitionChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HookTrustTransitionChange")
            .field("document_bytes", &self.document.len())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for HookTrustTransitionRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HookTrustTransitionRequest")
            .field("change", &self.change)
            .field("deadline_ms", &self.deadline_ms)
            .finish()
    }
}
