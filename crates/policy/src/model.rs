use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectKind {
    SecurityPolicy,
    Claim,
    Evidence,
    Observation,
    Resource,
    Entity,
    Artifact,
    Chunk,
    Memory,
    Relationship,
    Provenance,
    ExecutionReceipt,
}

/// Capabilities and identity must come from an authenticated adapter. This
/// view deliberately cannot be deserialized from an untrusted HTTP payload.
pub struct RequestContext<'a> {
    pub tenant: &'a str,
    pub subject: &'a str,
    pub agent: Option<&'a str>,
    pub purpose: Option<&'a str>,
    pub workspace: Option<&'a str>,
    pub action: &'a str,
    pub capabilities: &'a BTreeSet<String>,
    pub policy_generation: u64,
}

/// The caller must obtain this metadata from a trusted authority, separately
/// from user-writable business properties. Relationships require endpoint
/// grants in addition to a grant on their own ResourceView.
pub struct ResourceView<'a> {
    pub tenant: &'a str,
    pub id: &'a str,
    pub kind: ObjectKind,
    pub workspace: Option<&'a str>,
    pub owner: Option<&'a str>,
    pub classification: Option<&'a str>,
    pub source: Option<&'a str>,
    pub labels: &'a BTreeMap<String, String>,
}

/// Endpoint identities must come from the authoritative relationship record.
/// Trusted relation metadata supplied by an adapter that has already resolved
/// the actual directed edge and both endpoint identities. This view is not a
/// substitute for authenticating a durable or derived relationship record.
pub struct RelationshipView<'a> {
    pub object: ResourceView<'a>,
    pub relationship_type: &'a str,
    pub direction: RelationshipDirection,
    pub traversal_from: (ObjectKind, &'a str),
    pub source: (ObjectKind, &'a str),
    pub target: (ObjectKind, &'a str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationshipDirection {
    Outgoing,
    Incoming,
}

impl fmt::Debug for RelationshipView<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelationshipView").finish_non_exhaustive()
    }
}

impl fmt::Debug for RequestContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestContext")
            .field("policy_generation", &self.policy_generation)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for ResourceView<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResourceView")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Effect {
    Allow,
    Deny,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Configuration {
    pub format: String,
    pub tenant: String,
    pub generation: u64,
    pub rules: Vec<Rule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create_defaults: Option<CreateDefaults>,
}

/// Operator-published defaults for a genuinely new object. Identity-scoped
/// owner and workspace are intentionally absent from this configuration.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateDefaults {
    pub classification: String,
    pub source: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rule {
    pub id: String,
    pub effect: Effect,
    pub actions: BTreeSet<String>,
    pub selector: Selector,
    pub fields: FieldScope,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selector {
    #[serde(default)]
    pub ids: BTreeSet<String>,
    #[serde(default)]
    pub subjects: BTreeSet<String>,
    #[serde(default)]
    pub agents: BTreeSet<String>,
    #[serde(default)]
    pub purposes: BTreeSet<String>,
    #[serde(default)]
    pub workspaces: BTreeSet<String>,
    #[serde(default)]
    pub kinds: BTreeSet<ObjectKind>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub relationship_types: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub relationship_directions: BTreeSet<RelationshipDirection>,
    #[serde(default)]
    pub classifications: BTreeSet<String>,
    #[serde(default)]
    pub sources: BTreeSet<String>,
    #[serde(default)]
    pub owners: BTreeSet<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FieldScope {
    pub all: bool,
    pub names: BTreeSet<String>,
}

pub(crate) fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

/// The canonical field-name grammar consumed by policy publication and
/// object grants. Adapters use this before any authority I/O.
pub fn valid_field_name(value: &str) -> bool {
    valid_identifier(value)
}

pub(crate) fn valid_action(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-:".contains(&b))
}
