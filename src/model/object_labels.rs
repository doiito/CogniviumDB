use cognivium_policy::ObjectKind;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};
mod bounds;

pub(crate) const MAX_HOOK_RESOURCE_LIST_VALUES: usize = 64;
pub(crate) const MAX_HOOK_RESOURCE_LIST_BYTES: usize = 16 * 1024;

/// Durable raw-input witness for one signed Resource Hook list rewrite.
///
/// `Debug` is intentionally redacted because aliases and type identifiers may
/// contain tenant data. The effective canonical list lives in the object.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceListTransformation {
    pub field: cognivium_hook_ir::ResourceListField,
    #[serde(deserialize_with = "bounds::resource_list_values")]
    pub original_values: Vec<String>,
}

impl fmt::Debug for ResourceListTransformation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResourceListTransformation")
            .field("field", &self.field)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectLabelTarget {
    pub kind: ObjectKind,
    pub id: String,
}
impl ObjectLabelTarget {
    pub(crate) fn for_resource(id: &str, payload: &super::ResourcePayload) -> Self {
        let kind = match payload {
            super::ResourcePayload::Resource { .. } => ObjectKind::Resource,
            super::ResourcePayload::Entity { .. } => ObjectKind::Entity,
            super::ResourcePayload::Artifact { .. } => ObjectKind::Artifact,
            super::ResourcePayload::Chunk { .. } => ObjectKind::Chunk,
        };
        Self {
            kind,
            id: id.to_owned(),
        }
    }
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectLabelConstraints {
    #[serde(default, deserialize_with = "bounds::targets")]
    pub targets: Option<Vec<ObjectLabelTarget>>,
    #[serde(default, deserialize_with = "bounds::set")]
    pub sources: Option<std::collections::BTreeSet<String>>,
    #[serde(default, deserialize_with = "bounds::set")]
    pub classifications: Option<std::collections::BTreeSet<String>>,
}

/// Trusted only after the native label authority has authorized and committed
/// this data. Business attributes never supply these fields implicitly.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectLabelMetadata {
    pub workspace: Option<String>,
    pub owner: Option<String>,
    pub classification: Option<String>,
    pub source: Option<String>,
    #[serde(deserialize_with = "bounds::labels")]
    pub labels: BTreeMap<String, String>,
    pub denied: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectLabelUpdateRequest {
    pub target: ObjectLabelTarget,
    pub expected_object_version: u64,
    pub expected_object_commit: u64,
    pub expected_revision: Option<u64>,
    pub metadata: ObjectLabelMetadata,
    pub deadline_ms: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredObjectLabels {
    pub format_version: u16,
    pub tenant: String,
    pub target: ObjectLabelTarget,
    pub object_version: u64,
    pub object_commit: u64,
    pub revision: u64,
    pub commit_seq: u64,
    pub metadata: ObjectLabelMetadata,
}

/// Durable history data, deliberately distinct from the opaque runtime lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectSecurityPredecessor {
    pub generation: u64,
    pub digest: [u8; 32],
    pub labels_root: [u8; 32],
    pub commit_seq: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectLabelApplication {
    #[serde(skip)]
    pub(crate) decode_owner: Option<std::sync::Arc<cognivium_common::MemoryReservation>>,
    pub value: StoredObjectLabels,
    pub expected_revision: Option<u64>,
    pub predecessor: ObjectSecurityPredecessor,
    #[serde(deserialize_with = "bounds::proof")]
    pub proof: Vec<String>,
    pub policy_generation: u64,
    pub policy_digest: [u8; 32],
    pub constraints: ObjectLabelConstraints,
    pub identity_generation: u64,
    pub context_digest: [u8; 32],
    pub request_agent: Option<String>,
    pub request_purpose: Option<String>,
    pub request_workspace: Option<String>,
    pub bootstrap_authority: bool,
    pub deadline_ms: u64,
}

/// One first creation and its trusted labels share a single durable commit.
/// This is a separate format-2 application: format-1 label updates must keep
/// their pre-existing-object and bootstrap semantics.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AtomicCreateApplication {
    #[serde(skip)]
    pub(crate) decode_owner: Option<std::sync::Arc<cognivium_common::MemoryReservation>>,
    pub value: StoredObjectLabels,
    pub predecessor: ObjectSecurityPredecessor,
    #[serde(deserialize_with = "bounds::proof")]
    pub proof: Vec<String>,
    pub policy_generation: u64,
    pub policy_digest: [u8; 32],
    pub identity_generation: u64,
    pub context_digest: [u8; 32],
    pub request_subject: String,
    pub request_purpose: Option<String>,
    pub request_workspace: Option<String>,
    pub request_id_implicit: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_list_transformation: Option<ResourceListTransformation>,
    pub deadline_ms: u64,
}

/// Canonical inputs of one authenticated update or deletion of an existing
/// labeled resource. Runtime identity/source leases are deliberately excluded;
/// the trusted coordinator verifies them before WAL and persists their exact
/// security inputs for bounded replay validation.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceWriteAuthorization {
    #[serde(skip)]
    pub(crate) decode_owner: Option<std::sync::Arc<cognivium_common::MemoryReservation>>,
    pub target: ObjectLabelTarget,
    pub expected_object_version: u64,
    pub expected_object_commit: u64,
    pub expected_label_revision: u64,
    pub expected_label_commit: u64,
    pub predecessor: ObjectSecurityPredecessor,
    #[serde(deserialize_with = "bounds::proof")]
    pub proof: Vec<String>,
    pub policy_generation: u64,
    pub policy_digest: [u8; 32],
    pub identity_generation: u64,
    pub context_digest: [u8; 32],
    pub request_subject: String,
    pub request_purpose: Option<String>,
    pub request_workspace: Option<String>,
    /// Present only for deletion; updates are reconstructed from the durable
    /// object. It remains part of the original HTTP request digest.
    pub request_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_list_transformation: Option<ResourceListTransformation>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ObjectLabelWriteResponse {
    pub result: super::ManagedWriteResponse,
    /// This receipt alone never proves independent activation/currentness.
    pub activation: ObjectLabelActivation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectLabelActivation {
    DurableStaged,
}

macro_rules! redacted {
    ($($t:ty),* $(,)?) => {$(impl fmt::Debug for $t {
        fn fmt(&self,f:&mut fmt::Formatter<'_>)->fmt::Result {f.debug_struct(stringify!($t)).finish_non_exhaustive()}
    })*};
}
redacted!(
    ObjectLabelConstraints,
    ObjectLabelTarget,
    ObjectLabelMetadata,
    ObjectLabelUpdateRequest,
    StoredObjectLabels,
    ObjectLabelApplication,
    AtomicCreateApplication,
    ResourceWriteAuthorization
);
