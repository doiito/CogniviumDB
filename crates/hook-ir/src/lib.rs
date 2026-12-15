//! Signed, bounded, deterministic database Hook expression IR.
//! This crate has no database, filesystem, network or callback access.

use cognivium_common::Deadline;
use ring::{digest, signature};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{SeqAccess, Visitor},
};
use std::{collections::BTreeMap, fmt};

mod catalog;
pub use catalog::{HookCatalog, PreparedChange, PreparedTrustTransition, RuleStamp};
mod trust_transition;
pub use trust_transition::{
    HOOK_TRUST_STAGES, HookTrustSnapshotPlan, HookTrustSnapshotPlanKind, HookTrustSnapshotV2,
    MAX_TRUST_TRANSITION_BYTES, TrustHead, TrustLineage, TrustTransitionDocument,
    VerifiedTrustTransition, hook_catalog_digest,
};

pub const MAX_RULE_BYTES: usize = 16 * 1024;
pub const MAX_CLAUSES: usize = 64;
pub const MAX_VALUE_BYTES: usize = 256;
pub const MAX_TRUST_ROOTS: usize = 128;
pub const MAX_KEY_ID_BYTES: usize = 64;
pub const MAX_ROUTE_BYTES: usize = 64;
pub const MAX_AUDIT_TAG_BYTES: usize = 64;
pub const MAX_DERIVED_ID_PREFIX_BYTES: usize = 64;
pub const MAX_QUERY_ID_PREFIX_BYTES: usize = 128;
const SIGNING_DOMAIN: &[u8] = b"cognivium-hook-ir-v1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookError {
    Invalid,
    Signature,
    Expired,
    Exhausted,
    Deadline,
    Rejected,
    Revoked,
}

impl fmt::Display for HookError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Invalid => "invalid database hook rule",
            Self::Signature => "database hook signature is invalid",
            Self::Expired => "database hook rule has expired",
            Self::Exhausted => "database hook fuel is exhausted",
            Self::Deadline => "database hook deadline exceeded",
            Self::Rejected => "database hook rejected the operation",
            Self::Revoked => "database hook rule is revoked",
        })
    }
}

impl std::error::Error for HookError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    ResourceWrite,
    ResourceTrigger,
    KnowledgePromotion,
    Query,
    Event,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Field {
    Tenant,
    Subject,
    ResourceKind,
    Classification,
    Purpose,
    Workspace,
    EventType,
    KnowledgeSubject,
    KnowledgePredicate,
}

/// The only collection fields that the bounded Resource write action may
/// canonicalize. This is deliberately separate from predicate fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceListField {
    Types,
    Aliases,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Clause {
    pub field: Field,
    pub equals: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Reject,
    DeriveResourceId {
        prefix: String,
    },
    CanonicalizeResourceList {
        field: ResourceListField,
    },
    AllowKnowledgePromotion,
    QuarantineKnowledgePromotion,
    TagAudit {
        tag: String,
    },
    TightenQueryRows {
        maximum: u32,
    },
    ConstrainQuery {
        maximum: u32,
        primary_id_prefix: String,
    },
    AuditQuery {
        maximum: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        primary_id_prefix: Option<String>,
    },
    RouteOutbox {
        route: String,
    },
    Revoke,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailurePolicy {
    Reject,
    Quarantine,
    FailClosed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryDecision<'a> {
    Execute {
        maximum_rows: u32,
        primary_id_prefix: Option<&'a str>,
    },
    AuditRequired {
        maximum_rows: u32,
        primary_id_prefix: Option<&'a str>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceWriteDecision<'a> {
    Allow,
    Reject,
    DeriveResourceId { prefix: &'a str },
    CanonicalizeResourceList { field: ResourceListField },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnowledgePromotionDecision {
    Allow,
    Reject,
    Quarantine,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub format: String,
    pub tenant: String,
    pub key_id: String,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_previous_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_previous_digest: Option<[u8; 32]>,
    pub stage: Stage,
    pub expires_at_unix_ms: u64,
    pub failure: FailurePolicy,
    #[serde(deserialize_with = "bounded_clauses")]
    pub clauses: Vec<Clause>,
    pub action: Action,
}

fn bounded_clauses<'de, D>(deserializer: D) -> Result<Vec<Clause>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Bounded;
    impl<'de> Visitor<'de> for Bounded {
        type Value = Vec<Clause>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("at most 64 Hook clauses")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut clauses = Vec::new();
            loop {
                if clauses.len() == MAX_CLAUSES {
                    if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                        return Err(serde::de::Error::custom("too many Hook clauses"));
                    }
                    break;
                }
                match seq.next_element()? {
                    Some(clause) => clauses.push(clause),
                    None => break,
                }
            }
            Ok(clauses)
        }
    }
    deserializer.deserialize_seq(Bounded)
}

#[derive(Clone)]
pub struct VerifiedRule {
    rule: Rule,
    digest: [u8; 32],
}

impl fmt::Debug for VerifiedRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("VerifiedRule([REDACTED])")
    }
}

impl VerifiedRule {
    pub fn digest(&self) -> &[u8; 32] {
        &self.digest
    }

    pub fn generation(&self) -> u64 {
        self.rule.generation
    }

    pub fn stage(&self) -> Stage {
        self.rule.stage
    }

    pub fn tenant(&self) -> &str {
        &self.rule.tenant
    }

    pub fn key_id(&self) -> &str {
        &self.rule.key_id
    }

    pub fn expected_previous(&self) -> Option<(u64, [u8; 32])> {
        self.rule
            .expected_previous_generation
            .zip(self.rule.expected_previous_digest)
    }

    pub fn is_revocation(&self) -> bool {
        matches!(self.rule.action, Action::Revoke)
    }

    /// Structural replay check. The runtime separately proves that the signed
    /// predicate matched the request before it may append an audit receipt.
    pub fn is_query_audit_action(&self) -> bool {
        self.rule.stage == Stage::Query && matches!(self.rule.action, Action::AuditQuery { .. })
    }

    pub fn expires_at_unix_ms(&self) -> u64 {
        self.rule.expires_at_unix_ms
    }

    pub fn failure_policy(&self) -> FailurePolicy {
        self.rule.failure
    }

    pub fn reject_write(
        &self,
        input: &HookInput<'_>,
        deadline: Deadline,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<(), HookError> {
        match self.resource_write_decision(input, deadline, now_unix_ms, fuel)? {
            ResourceWriteDecision::Allow => Ok(()),
            ResourceWriteDecision::Reject => Err(HookError::Rejected),
            ResourceWriteDecision::DeriveResourceId { .. }
            | ResourceWriteDecision::CanonicalizeResourceList { .. } => Err(HookError::Invalid),
        }
    }

    pub fn resource_write_decision(
        &self,
        input: &HookInput<'_>,
        deadline: Deadline,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<ResourceWriteDecision<'_>, HookError> {
        self.resource_write_decision_inner(input, Some(deadline), now_unix_ms, fuel)
    }

    /// Revalidate a durable Resource write at its recorded commit time.
    pub fn resource_write_decision_replay(
        &self,
        input: &HookInput<'_>,
        committed_at_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<ResourceWriteDecision<'_>, HookError> {
        self.resource_write_decision_inner(input, None, committed_at_unix_ms, fuel)
    }

    fn resource_write_decision_inner(
        &self,
        input: &HookInput<'_>,
        deadline: Option<Deadline>,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<ResourceWriteDecision<'_>, HookError> {
        if self.rule.stage != Stage::ResourceWrite {
            return Err(HookError::Invalid);
        }
        match self.evaluate(input, deadline, now_unix_ms, fuel)? {
            Outcome::NoMatch => Ok(ResourceWriteDecision::Allow),
            Outcome::Reject => Ok(ResourceWriteDecision::Reject),
            Outcome::DeriveResourceId(prefix) => {
                Ok(ResourceWriteDecision::DeriveResourceId { prefix })
            }
            Outcome::CanonicalizeResourceList(field) => {
                Ok(ResourceWriteDecision::CanonicalizeResourceList { field })
            }
            _ => Err(HookError::Invalid),
        }
    }

    pub fn knowledge_promotion_decision(
        &self,
        input: &HookInput<'_>,
        deadline: Deadline,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<KnowledgePromotionDecision, HookError> {
        self.knowledge_promotion_decision_inner(input, Some(deadline), now_unix_ms, fuel)
    }

    /// Revalidate a durable knowledge promotion at its recorded commit time.
    pub fn knowledge_promotion_decision_replay(
        &self,
        input: &HookInput<'_>,
        committed_at_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<KnowledgePromotionDecision, HookError> {
        self.knowledge_promotion_decision_inner(input, None, committed_at_unix_ms, fuel)
    }

    fn knowledge_promotion_decision_inner(
        &self,
        input: &HookInput<'_>,
        deadline: Option<Deadline>,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<KnowledgePromotionDecision, HookError> {
        if self.rule.stage != Stage::KnowledgePromotion {
            return Err(HookError::Invalid);
        }
        match self.evaluate(input, deadline, now_unix_ms, fuel)? {
            Outcome::NoMatch | Outcome::AllowKnowledgePromotion => {
                Ok(KnowledgePromotionDecision::Allow)
            }
            Outcome::Reject => Ok(KnowledgePromotionDecision::Reject),
            Outcome::QuarantineKnowledgePromotion => Ok(KnowledgePromotionDecision::Quarantine),
            _ => Err(HookError::Invalid),
        }
    }

    pub fn tighten_query_rows(
        &self,
        input: &HookInput<'_>,
        current_maximum: u32,
        deadline: Deadline,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<u32, HookError> {
        if self.rule.stage != Stage::Query || current_maximum == 0 {
            return Err(HookError::Invalid);
        }
        match self.evaluate(input, Some(deadline), now_unix_ms, fuel)? {
            Outcome::NoMatch => Ok(current_maximum),
            Outcome::TightenQueryRows(maximum) => Ok(current_maximum.min(maximum)),
            // Older consumers must not accept a rule while omitting its predicate.
            Outcome::ConstrainQuery(_, _) => Err(HookError::Invalid),
            Outcome::AuditQuery(_, _) => Err(HookError::Invalid),
            Outcome::Reject => Err(HookError::Invalid),
            Outcome::DeriveResourceId(_) => Err(HookError::Invalid),
            Outcome::CanonicalizeResourceList(_) => Err(HookError::Invalid),
            Outcome::AllowKnowledgePromotion => Err(HookError::Invalid),
            Outcome::QuarantineKnowledgePromotion => Err(HookError::Invalid),
            Outcome::TagAudit(_) => Err(HookError::Invalid),
            Outcome::RouteOutbox(_) => Err(HookError::Invalid),
            Outcome::Revoke => Err(HookError::Invalid),
        }
    }

    pub fn query_decision(
        &self,
        input: &HookInput<'_>,
        current_maximum: u32,
        deadline: Deadline,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<QueryDecision<'_>, HookError> {
        if self.rule.stage != Stage::Query || current_maximum == 0 {
            return Err(HookError::Invalid);
        }
        match self.evaluate(input, Some(deadline), now_unix_ms, fuel)? {
            Outcome::NoMatch => Ok(QueryDecision::Execute {
                maximum_rows: current_maximum,
                primary_id_prefix: None,
            }),
            Outcome::TightenQueryRows(maximum) => Ok(QueryDecision::Execute {
                maximum_rows: current_maximum.min(maximum),
                primary_id_prefix: None,
            }),
            Outcome::ConstrainQuery(maximum, prefix) => Ok(QueryDecision::Execute {
                maximum_rows: current_maximum.min(maximum),
                primary_id_prefix: Some(prefix),
            }),
            Outcome::AuditQuery(maximum, prefix) => Ok(QueryDecision::AuditRequired {
                maximum_rows: current_maximum.min(maximum),
                primary_id_prefix: prefix,
            }),
            _ => Err(HookError::Invalid),
        }
    }

    pub fn route_outbox(
        &self,
        input: &HookInput<'_>,
        deadline: Deadline,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<Option<&str>, HookError> {
        self.route_outbox_inner(input, Some(deadline), now_unix_ms, fuel)
    }

    pub fn tag_audit(
        &self,
        input: &HookInput<'_>,
        deadline: Deadline,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<Option<&str>, HookError> {
        self.tag_audit_inner(input, Some(deadline), now_unix_ms, fuel)
    }

    /// Validate a committed audit tag with historical time and bounded fuel.
    pub fn tag_audit_replay(
        &self,
        input: &HookInput<'_>,
        committed_at_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<Option<&str>, HookError> {
        self.tag_audit_inner(input, None, committed_at_unix_ms, fuel)
    }

    fn tag_audit_inner(
        &self,
        input: &HookInput<'_>,
        deadline: Option<Deadline>,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<Option<&str>, HookError> {
        if self.rule.stage != Stage::ResourceTrigger {
            return Err(HookError::Invalid);
        }
        match self.evaluate(input, deadline, now_unix_ms, fuel)? {
            Outcome::NoMatch => Ok(None),
            Outcome::TagAudit(tag) => Ok(Some(tag)),
            Outcome::Reject
            | Outcome::DeriveResourceId(_)
            | Outcome::CanonicalizeResourceList(_)
            | Outcome::AllowKnowledgePromotion
            | Outcome::QuarantineKnowledgePromotion
            | Outcome::TightenQueryRows(_)
            | Outcome::ConstrainQuery(_, _)
            | Outcome::AuditQuery(_, _)
            | Outcome::RouteOutbox(_)
            | Outcome::Revoke => Err(HookError::Invalid),
        }
    }

    /// Revalidate a historical durable route with the recorded commit time.
    /// Fixed fuel still bounds work; an arbitrary fresh one-second timer must
    /// not turn a slow restart into apparent WAL corruption.
    pub fn route_outbox_replay(
        &self,
        input: &HookInput<'_>,
        committed_at_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<Option<&str>, HookError> {
        self.route_outbox_inner(input, None, committed_at_unix_ms, fuel)
    }

    fn route_outbox_inner(
        &self,
        input: &HookInput<'_>,
        deadline: Option<Deadline>,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<Option<&str>, HookError> {
        if self.rule.stage != Stage::Event {
            return Err(HookError::Invalid);
        }
        match self.evaluate(input, deadline, now_unix_ms, fuel)? {
            Outcome::NoMatch => Ok(None),
            Outcome::RouteOutbox(route) => Ok(Some(route)),
            Outcome::Reject
            | Outcome::DeriveResourceId(_)
            | Outcome::CanonicalizeResourceList(_)
            | Outcome::AllowKnowledgePromotion
            | Outcome::QuarantineKnowledgePromotion
            | Outcome::TagAudit(_)
            | Outcome::TightenQueryRows(_)
            | Outcome::ConstrainQuery(_, _)
            | Outcome::AuditQuery(_, _)
            | Outcome::Revoke => Err(HookError::Invalid),
        }
    }

    fn evaluate<'a>(
        &'a self,
        input: &HookInput<'_>,
        deadline: Option<Deadline>,
        now_unix_ms: u64,
        fuel: &mut u64,
    ) -> Result<Outcome<'a>, HookError> {
        check_deadline(deadline)?;
        if input.field(Field::Tenant) != Some(self.rule.tenant.as_str()) {
            return Err(HookError::Invalid);
        }
        if now_unix_ms >= self.rule.expires_at_unix_ms {
            return Err(HookError::Expired);
        }
        for clause in &self.rule.clauses {
            spend(fuel, deadline)?;
            if input.field(clause.field) != Some(clause.equals.as_str()) {
                return Ok(Outcome::NoMatch);
            }
        }
        spend(fuel, deadline)?;
        Ok(match &self.rule.action {
            Action::Reject => Outcome::Reject,
            Action::DeriveResourceId { prefix } => Outcome::DeriveResourceId(prefix),
            Action::CanonicalizeResourceList { field } => Outcome::CanonicalizeResourceList(*field),
            Action::AllowKnowledgePromotion => Outcome::AllowKnowledgePromotion,
            Action::QuarantineKnowledgePromotion => Outcome::QuarantineKnowledgePromotion,
            Action::TagAudit { tag } => Outcome::TagAudit(tag),
            Action::TightenQueryRows { maximum } => Outcome::TightenQueryRows(*maximum),
            Action::ConstrainQuery {
                maximum,
                primary_id_prefix,
            } => Outcome::ConstrainQuery(*maximum, primary_id_prefix),
            Action::AuditQuery {
                maximum,
                primary_id_prefix,
            } => Outcome::AuditQuery(*maximum, primary_id_prefix.as_deref()),
            Action::RouteOutbox { route } => Outcome::RouteOutbox(route),
            Action::Revoke => Outcome::Revoke,
        })
    }
}

/// A fixed borrowed view. The IR runtime never invokes caller callbacks.
#[derive(Clone, Copy)]
pub struct HookInput<'a> {
    pub tenant: &'a str,
    pub subject: Option<&'a str>,
    pub resource_kind: Option<&'a str>,
    pub classification: Option<&'a str>,
    pub purpose: Option<&'a str>,
    pub workspace: Option<&'a str>,
    pub event_type: Option<&'a str>,
    pub knowledge_subject: Option<&'a str>,
    pub knowledge_predicate: Option<&'a str>,
}

impl fmt::Debug for HookInput<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HookInput([REDACTED])")
    }
}

impl<'a> HookInput<'a> {
    pub const fn new(tenant: &'a str) -> Self {
        Self {
            tenant,
            subject: None,
            resource_kind: None,
            classification: None,
            purpose: None,
            workspace: None,
            event_type: None,
            knowledge_subject: None,
            knowledge_predicate: None,
        }
    }

    fn field(&self, field: Field) -> Option<&str> {
        match field {
            Field::Tenant => Some(self.tenant),
            Field::Subject => self.subject,
            Field::ResourceKind => self.resource_kind,
            Field::Classification => self.classification,
            Field::Purpose => self.purpose,
            Field::Workspace => self.workspace,
            Field::EventType => self.event_type,
            Field::KnowledgeSubject => self.knowledge_subject,
            Field::KnowledgePredicate => self.knowledge_predicate,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome<'a> {
    NoMatch,
    Reject,
    DeriveResourceId(&'a str),
    CanonicalizeResourceList(ResourceListField),
    AllowKnowledgePromotion,
    QuarantineKnowledgePromotion,
    TagAudit(&'a str),
    TightenQueryRows(u32),
    ConstrainQuery(u32, &'a str),
    AuditQuery(u32, Option<&'a str>),
    RouteOutbox(&'a str),
    Revoke,
}

fn valid_hook_label(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value
            .as_bytes()
            .first()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

fn valid_query_id_prefix(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_QUERY_ID_PREFIX_BYTES
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

/// Operator-provided trust root. Never deserialize this from a rule or request.
#[derive(Clone)]
pub struct TrustedKey {
    pub tenant: String,
    pub key_id: String,
    pub public_key: [u8; 32],
}

impl fmt::Debug for TrustedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TrustedKey([REDACTED])")
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct TrustedKeys {
    entries: BTreeMap<(String, String), [u8; 32]>,
}

impl fmt::Debug for TrustedKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrustedKeys")
            .field("count", &self.entries.len())
            .finish()
    }
}

impl TrustedKeys {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn from_operator_roots(
        roots: impl IntoIterator<Item = TrustedKey>,
    ) -> Result<Self, HookError> {
        let mut entries = BTreeMap::new();
        for root in roots {
            if entries.len() >= MAX_TRUST_ROOTS
                || !valid_tenant(&root.tenant)
                || !valid_key_id(&root.key_id)
                || root.public_key == [0; 32]
                || entries
                    .insert((root.tenant, root.key_id), root.public_key)
                    .is_some()
            {
                return Err(HookError::Invalid);
            }
        }
        Ok(Self { entries })
    }

    pub fn verify_rule(
        &self,
        bytes: &[u8],
        signature_bytes: &[u8],
        expected_tenant: &str,
        expected_key_id: &str,
        expected_stage: Stage,
        now_unix_ms: u64,
    ) -> Result<VerifiedRule, HookError> {
        if !valid_tenant(expected_tenant) || !valid_key_id(expected_key_id) {
            return Err(HookError::Invalid);
        }
        let key = self
            .entries
            .get(&(expected_tenant.to_owned(), expected_key_id.to_owned()))
            .ok_or(HookError::Signature)?;
        verify_rule_with_key(
            bytes,
            key,
            signature_bytes,
            expected_tenant,
            expected_key_id,
            expected_stage,
            now_unix_ms,
        )
    }
}

fn valid_tenant(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_VALUE_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':'))
}

fn valid_key_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_KEY_ID_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// The signature covers the exact bytes under a domain separator, before parsing.
fn verify_rule_with_key(
    bytes: &[u8],
    public_key: &[u8],
    signature_bytes: &[u8],
    expected_tenant: &str,
    expected_key_id: &str,
    expected_stage: Stage,
    now_unix_ms: u64,
) -> Result<VerifiedRule, HookError> {
    if bytes.is_empty()
        || bytes.len() > MAX_RULE_BYTES
        || !valid_tenant(expected_tenant)
        || !valid_key_id(expected_key_id)
    {
        return Err(HookError::Invalid);
    }
    if public_key.len() != 32 || signature_bytes.len() != 64 {
        return Err(HookError::Signature);
    }
    let mut signed = Vec::new();
    signed
        .try_reserve_exact(SIGNING_DOMAIN.len() + bytes.len())
        .map_err(|_| HookError::Exhausted)?;
    signed.extend_from_slice(SIGNING_DOMAIN);
    signed.extend_from_slice(bytes);
    signature::UnparsedPublicKey::new(&signature::ED25519, public_key)
        .verify(&signed, signature_bytes)
        .map_err(|_| HookError::Signature)?;
    let rule: Rule = serde_json::from_slice(bytes).map_err(|_| HookError::Invalid)?;
    if rule.format != "cognivium-hook-ir.v1"
        || rule.tenant != expected_tenant
        || rule.key_id != expected_key_id
        || rule.tenant.len() > MAX_VALUE_BYTES
        || rule.generation == 0
        || rule.expected_previous_generation.is_some() != rule.expected_previous_digest.is_some()
        || rule.expected_previous_generation == Some(0)
        || rule.stage != expected_stage
        || rule.clauses.len() > MAX_CLAUSES
        || rule.clauses.iter().any(|clause| {
            clause.equals.len() > MAX_VALUE_BYTES || clause.equals.chars().any(char::is_control)
        })
        || (rule.failure == FailurePolicy::Quarantine && rule.stage != Stage::KnowledgePromotion)
        || (rule.stage == Stage::ResourceWrite
            && rule.clauses.iter().any(|clause| {
                !matches!(
                    clause.field,
                    Field::Tenant | Field::Subject | Field::ResourceKind
                )
            }))
        || (rule.stage == Stage::ResourceTrigger
            && rule.clauses.iter().any(|clause| {
                !matches!(
                    clause.field,
                    Field::Tenant | Field::Subject | Field::ResourceKind
                )
            }))
        || (rule.stage == Stage::KnowledgePromotion
            && rule.clauses.iter().any(|clause| {
                !matches!(
                    clause.field,
                    Field::Tenant | Field::KnowledgeSubject | Field::KnowledgePredicate
                )
            }))
        || (rule.stage == Stage::Query
            && rule.clauses.iter().any(|clause| {
                !matches!(
                    clause.field,
                    Field::Tenant | Field::Subject | Field::Purpose | Field::Workspace
                )
            }))
        || (rule.stage == Stage::Event
            && rule.clauses.iter().any(|clause| {
                !matches!(
                    clause.field,
                    Field::Tenant | Field::Subject | Field::EventType
                )
            }))
        || match (rule.stage, &rule.action) {
            (Stage::ResourceWrite, Action::Reject) => false,
            (Stage::ResourceWrite, Action::DeriveResourceId { prefix }) => {
                !valid_hook_label(prefix, MAX_DERIVED_ID_PREFIX_BYTES)
            }
            (Stage::ResourceWrite, Action::CanonicalizeResourceList { .. }) => false,
            (Stage::KnowledgePromotion, Action::AllowKnowledgePromotion)
            | (Stage::KnowledgePromotion, Action::QuarantineKnowledgePromotion)
            | (Stage::KnowledgePromotion, Action::Reject) => false,
            (Stage::ResourceTrigger, Action::TagAudit { tag }) => {
                !valid_hook_label(tag, MAX_AUDIT_TAG_BYTES)
            }
            (Stage::Query, Action::TightenQueryRows { maximum }) => *maximum == 0,
            (
                Stage::Query,
                Action::ConstrainQuery {
                    maximum,
                    primary_id_prefix,
                },
            ) => *maximum == 0 || !valid_query_id_prefix(primary_id_prefix),
            (
                Stage::Query,
                Action::AuditQuery {
                    maximum,
                    primary_id_prefix,
                },
            ) => {
                *maximum == 0
                    || primary_id_prefix
                        .as_deref()
                        .is_some_and(|prefix| !valid_query_id_prefix(prefix))
            }
            (Stage::Event, Action::RouteOutbox { route }) => {
                !valid_hook_label(route, MAX_ROUTE_BYTES)
            }
            (_, Action::Revoke) => !rule.clauses.is_empty(),
            _ => true,
        }
    {
        return Err(HookError::Invalid);
    }
    if now_unix_ms >= rule.expires_at_unix_ms {
        return Err(HookError::Expired);
    }
    let mut digest_bytes = [0u8; 32];
    digest_bytes.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    Ok(VerifiedRule {
        rule,
        digest: digest_bytes,
    })
}

fn check_deadline(deadline: Option<Deadline>) -> Result<(), HookError> {
    if let Some(deadline) = deadline {
        deadline.check().map_err(|_| HookError::Deadline)?;
    }
    Ok(())
}

fn spend(fuel: &mut u64, deadline: Option<Deadline>) -> Result<(), HookError> {
    check_deadline(deadline)?;
    *fuel = fuel.checked_sub(1).ok_or(HookError::Exhausted)?;
    Ok(())
}

#[cfg(test)]
mod tests;
