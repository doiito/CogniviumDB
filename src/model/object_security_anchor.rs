use super::*;
use cognivium_common::Digest;
use std::{fmt, sync::Arc};

/// Durable data; the opaque trusted-host selector is a separate Engine type.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectSecurityAnchorBinding {
    #[serde(skip)]
    pub(crate) decode_owner: Option<Arc<MemoryReservation>>,
    pub authority: String,
    pub predecessor: ObjectSecurityPredecessor,
    pub policy_generation: u64,
    pub policy_digest: [u8; 32],
    pub identity_generation: u64,
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub context_digest: Digest,
    pub request_agent: Option<String>,
    pub request_purpose: Option<String>,
    pub request_workspace: Option<String>,
    pub deadline_ms: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkedObjectPolicyPublication {
    #[serde(skip)]
    pub(crate) decode_owner: Option<Arc<MemoryReservation>>,
    pub policy: ObjectPolicyPublication,
    pub predecessor: ObjectSecurityPredecessor,
}
impl fmt::Debug for ObjectSecurityAnchorBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectSecurityAnchorBinding")
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for LinkedObjectPolicyPublication {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkedObjectPolicyPublication")
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Clone, Serialize)]
pub struct ObjectSecurityAnchorRegistration {
    pub result: ManagedWriteResponse,
    pub activation: ObjectSecurityAnchorActivation,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectSecurityAnchorActivation {
    DurableStaged,
}

impl IntegrationOperation {
    pub(crate) fn policy_publication(&self) -> Option<&ObjectPolicyPublication> {
        match self {
            Self::PublishObjectPolicy { publication } => Some(publication),
            Self::PublishLinkedObjectPolicy { publication } => Some(&publication.policy),
            _ => None,
        }
    }
    pub(crate) fn into_policy_publication(self) -> Option<Box<ObjectPolicyPublication>> {
        match self {
            Self::PublishObjectPolicy { publication } => Some(publication),
            Self::PublishLinkedObjectPolicy { publication } => Some(Box::new(publication.policy)),
            _ => None,
        }
    }
    pub(crate) fn is_security_transaction(&self) -> bool {
        matches!(
            self,
            Self::CreateLabeledResource { .. }
                | Self::PublishObjectPolicy { .. }
                | Self::PublishLinkedObjectPolicy { .. }
                | Self::BindObjectSecurityAnchor { .. }
                | Self::UpdateObjectLabels { .. }
        )
    }
    pub(crate) fn uses_owned_security_decoder(&self) -> bool {
        matches!(
            self,
            Self::CreateLabeledResource { .. }
                | Self::WriteAuthorizedResource { .. }
                | Self::PublishLinkedObjectPolicy { .. }
                | Self::BindObjectSecurityAnchor { .. }
                | Self::UpdateObjectLabels { .. }
        )
    }
}
