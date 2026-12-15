use std::fmt;

use cognivium_common::Digest;
use serde::{Deserialize, Serialize};

/// Body data only. Authentication and bootstrap authority are separate.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectPolicyPublishRequest {
    pub document: String,
    pub expected_generation: Option<u64>,
    #[serde(default = "default_deadline")]
    pub deadline_ms: u64,
}

const fn default_deadline() -> u64 {
    30_000
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectPolicyPublication {
    #[serde(skip)]
    pub(crate) decode_owner: Option<std::sync::Arc<cognivium_common::MemoryReservation>>,
    pub document: String,
    pub generation: u64,
    pub expected_generation: Option<u64>,
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub digest: Digest,
    pub identity_generation: u64,
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub context_digest: Digest,
    pub bootstrap_authority: bool,
    pub request_agent: Option<String>,
    pub request_purpose: Option<String>,
    pub request_workspace: Option<String>,
}

impl fmt::Debug for ObjectPolicyPublishRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectPolicyPublishRequest")
            .field("expected_generation", &self.expected_generation)
            .field("deadline_ms", &self.deadline_ms)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for ObjectPolicyPublication {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectPolicyPublication")
            .field("generation", &self.generation)
            .field("identity_generation", &self.identity_generation)
            .finish_non_exhaustive()
    }
}
