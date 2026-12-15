use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::authorization::{
    Action, AuthorizationDenial, AuthorizationMetrics, AuthorizationObservation,
    AuthorizationProvider, AuthorizedPrincipal, DenialReason, RequestSecurityContext,
    SharedAuthorizer, current_time_millis,
};
use crate::error::Error;

const MAX_ENTRIES: usize = 4_096;
const MAX_ID_BYTES: usize = 128;
const LEGACY_OWNER_CAPABILITIES: u64 = (1_u64 << 24) - 1;
const ALL_CAPABILITIES: u64 = (1_u64 << 30) - 1;

#[derive(Clone)]
pub struct ApiKeys {
    provider: Arc<StaticKeyProvider>,
}

impl ApiKeys {
    pub fn parse(specification: &str) -> Result<Self, Error> {
        Ok(Self {
            provider: Arc::new(StaticKeyProvider::parse(specification)?),
        })
    }

    pub fn policy_generation(&self) -> u64 {
        self.provider.policy_generation
    }

    pub fn legacy_owner_entries(&self) -> usize {
        self.provider.legacy_owner_entries
    }

    pub fn authorizer(&self) -> SharedAuthorizer {
        self.provider.clone()
    }

    pub fn authorize_deletion_governance(
        &self,
        initiator_credential: &str,
        approver_credential: &str,
    ) -> Result<(String, crate::DeletionGovernanceApproval), Error> {
        let context = RequestSecurityContext {
            action: Action::DeletionGovern,
            purpose: None,
            workspace: None,
            resource_domain: Action::DeletionGovern.resource_domain(),
        };
        let initiator = self.authorize_governor(initiator_credential, &context)?;
        let approver = self.authorize_governor(approver_credential, &context)?;
        if initiator.tenant() != approver.tenant()
            || initiator.subject() == approver.subject()
            || initiator.policy_generation() != approver.policy_generation()
        {
            return Err(Error::Forbidden);
        }
        let tenant = initiator.tenant().to_owned();
        Ok((
            tenant,
            super::authorization::governance_approval(&initiator, &approver),
        ))
    }

    /// Authorizes an embedded/FFI memory-feedback mutation with the same
    /// principal semantics as the HTTP action extractor.
    pub fn authorize_memory_feedback(
        &self,
        credential: &str,
        reviewed: bool,
    ) -> Result<AuthorizedPrincipal, Error> {
        let action = if reviewed {
            Action::MemoryManage
        } else {
            Action::MemoryWrite
        };
        let context = RequestSecurityContext {
            action,
            purpose: None,
            workspace: None,
            resource_domain: action.resource_domain(),
        };
        self.authorize_governor(credential, &context)
    }

    fn authorize_governor(
        &self,
        credential: &str,
        context: &RequestSecurityContext,
    ) -> Result<AuthorizedPrincipal, Error> {
        self.provider.observe(AuthorizationObservation::Attempt);
        if cognivium_credentials::validate_static_key(credential.as_bytes()).is_err() {
            self.provider.observe(AuthorizationObservation::Denied(
                DenialReason::InvalidCredential,
            ));
            return Err(Error::Unauthorized);
        }
        match self
            .provider
            .authorize(credential.as_bytes(), context, current_time_millis())
        {
            Ok(principal) => {
                self.provider.observe(AuthorizationObservation::Authorized);
                Ok(principal)
            }
            Err(denial) => {
                self.provider
                    .observe(AuthorizationObservation::Denied(denial.reason));
                if denial.reason.is_unauthorized() {
                    Err(Error::Unauthorized)
                } else {
                    Err(Error::Forbidden)
                }
            }
        }
    }
}

impl fmt::Debug for ApiKeys {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ApiKeys")
            .field("entries", &self.provider.entries.len())
            .field("policy_generation", &self.provider.policy_generation)
            .field("legacy_owner_entries", &self.provider.legacy_owner_entries)
            .finish()
    }
}

impl AuthorizationProvider for ApiKeys {
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.provider.query_identity_epoch()
    }
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        self.provider.authorize(credential, context, now_ms)
    }

    fn policy_generation(&self) -> u64 {
        self.provider.policy_generation()
    }

    fn metrics(&self) -> AuthorizationMetrics {
        self.provider.metrics()
    }

    fn observe(&self, observation: AuthorizationObservation) {
        self.provider.observe(observation);
    }
}

struct StaticKeyEntry {
    credential_digest: [u8; 32],
    tenant: String,
    subject: String,
    capabilities: u64,
    purposes: BTreeSet<String>,
    workspaces: BTreeSet<String>,
    resources: BTreeSet<String>,
    not_before_ms: Option<u64>,
    expires_at_ms: Option<u64>,
    legacy_owner: bool,
}

impl fmt::Debug for StaticKeyEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StaticKeyEntry")
            .field("tenant", &self.tenant)
            .field("subject", &self.subject)
            .field("capabilities", &"redacted")
            .field("constraints", &"redacted")
            .field("legacy_owner", &self.legacy_owner)
            .finish()
    }
}

#[derive(Default)]
struct Metrics {
    attempts: AtomicU64,
    authenticated: AtomicU64,
    authorized: AtomicU64,
    unauthorized: AtomicU64,
    forbidden: AtomicU64,
    expired: AtomicU64,
    constraint_denied: AtomicU64,
}

impl fmt::Debug for Metrics {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Metrics { .. }")
    }
}

pub(crate) struct StaticKeyProvider {
    entries: Vec<StaticKeyEntry>,
    policy_generation: u64,
    legacy_owner_entries: usize,
    metrics: Metrics,
}

impl fmt::Debug for StaticKeyProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StaticKeyProvider")
            .field("entries", &self.entries.len())
            .field("policy_generation", &self.policy_generation)
            .field("legacy_owner_entries", &self.legacy_owner_entries)
            .finish_non_exhaustive()
    }
}

impl StaticKeyProvider {
    fn parse(specification: &str) -> Result<Self, Error> {
        let mut entries = Vec::new();
        let mut policy_generation = None;
        for item in specification
            .split(',')
            .filter(|item| !item.trim().is_empty())
        {
            if entries.len() == MAX_ENTRIES {
                return Err(invalid("API key configuration exceeds the entry limit"));
            }
            let (entry, generation) = parse_entry(item)?;
            if let Some(expected) = policy_generation {
                if expected != generation {
                    return Err(invalid(
                        "all API key entries must use the same policy_generation",
                    ));
                }
            } else {
                policy_generation = Some(generation);
            }
            if entries.iter().any(|existing: &StaticKeyEntry| {
                constant_time_equal(&existing.credential_digest, &entry.credential_digest)
            }) {
                return Err(invalid("duplicate API key credential"));
            }
            entries.push(entry);
        }
        if entries.is_empty() {
            return Err(invalid("at least one API key is required"));
        }
        let legacy_owner_entries = entries.iter().filter(|entry| entry.legacy_owner).count();
        Ok(Self {
            entries,
            policy_generation: policy_generation.unwrap_or(1),
            legacy_owner_entries,
            metrics: Metrics::default(),
        })
    }

    fn snapshot_metrics(&self) -> AuthorizationMetrics {
        AuthorizationMetrics {
            attempts: self.metrics.attempts.load(Ordering::Relaxed),
            authenticated: self.metrics.authenticated.load(Ordering::Relaxed),
            authorized: self.metrics.authorized.load(Ordering::Relaxed),
            unauthorized: self.metrics.unauthorized.load(Ordering::Relaxed),
            forbidden: self.metrics.forbidden.load(Ordering::Relaxed),
            expired: self.metrics.expired.load(Ordering::Relaxed),
            constraint_denied: self.metrics.constraint_denied.load(Ordering::Relaxed),
            unavailable: 0,
            configuration_generation: self.policy_generation,
            configuration_reload_successes: 0,
            configuration_reload_failures: 0,
            configuration_available: true,
            signature_verifications: 0,
            signature_cache_hits: 0,
            signature_verification_overloads: 0,
            ..AuthorizationMetrics::default()
        }
    }
}

impl AuthorizationProvider for StaticKeyProvider {
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        // This provider is immutable and the witness retains this exact Arc.
        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium.static-key.data-identity.v1\0");
        hash.update(&self.policy_generation.to_le_bytes());
        Some(*hash.finalize().as_bytes())
    }
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        let digest = blake3::hash(credential);
        let mut matched = None;
        for (index, entry) in self.entries.iter().enumerate() {
            if constant_time_equal(&entry.credential_digest, digest.as_bytes()) {
                matched = Some(index);
            }
        }
        let entry = matched
            .and_then(|index| self.entries.get(index))
            .ok_or_else(|| AuthorizationDenial::new(DenialReason::InvalidCredential))?;

        if entry.not_before_ms.is_some_and(|start| now_ms < start) {
            return Err(AuthorizationDenial::new(DenialReason::NotYetValid));
        }
        if entry.expires_at_ms.is_some_and(|end| now_ms >= end) {
            return Err(AuthorizationDenial::new(DenialReason::Expired));
        }
        if entry.capabilities & context.action.bit() == 0 {
            return Err(AuthorizationDenial::new(DenialReason::CapabilityDenied));
        }
        if !constraint_matches(&entry.purposes, context.purpose.as_deref())
            || !constraint_matches(&entry.workspaces, context.workspace.as_deref())
            || (!entry.resources.is_empty() && !entry.resources.contains(context.resource_domain))
        {
            return Err(AuthorizationDenial::new(DenialReason::ConstraintDenied));
        }

        Ok(AuthorizedPrincipal::new(
            entry.tenant.clone(),
            entry.subject.clone(),
            entry.capabilities,
            self.policy_generation,
            context_digest(entry, context, self.policy_generation),
        )
        .with_credential_expiry(entry.expires_at_ms))
    }

    fn policy_generation(&self) -> u64 {
        self.policy_generation
    }

    fn metrics(&self) -> AuthorizationMetrics {
        self.snapshot_metrics()
    }

    fn observe(&self, observation: AuthorizationObservation) {
        match observation {
            AuthorizationObservation::Attempt => increment(&self.metrics.attempts),
            AuthorizationObservation::Authorized => {
                increment(&self.metrics.authenticated);
                increment(&self.metrics.authorized);
            }
            AuthorizationObservation::Denied(DenialReason::ProviderUnavailable) => {}
            AuthorizationObservation::Denied(reason) if reason.is_unauthorized() => {
                increment(&self.metrics.unauthorized);
            }
            AuthorizationObservation::Denied(reason) => {
                increment(&self.metrics.authenticated);
                increment(&self.metrics.forbidden);
                if reason == DenialReason::Expired {
                    increment(&self.metrics.expired);
                }
                if reason == DenialReason::ConstraintDenied {
                    increment(&self.metrics.constraint_denied);
                }
            }
        }
    }
}

fn parse_entry(item: &str) -> Result<(StaticKeyEntry, u64), Error> {
    if item.trim() != item {
        return Err(invalid(
            "API key records cannot have surrounding whitespace",
        ));
    }
    let mut fields = item.split('|');
    let first = fields
        .next()
        .ok_or_else(|| invalid("API key record is empty"))?;
    let (key, tenant) = first
        .split_once('=')
        .ok_or_else(|| invalid("API key configuration must begin with key=tenant"))?;
    validate_key(key)?;
    validate_identifier("tenant", tenant)?;
    let digest = *blake3::hash(key.as_bytes()).as_bytes();
    let remaining: Vec<_> = fields.collect();
    let legacy_owner = remaining.is_empty();
    let mut seen = BTreeSet::new();
    let mut subject = None;
    let mut roles = None;
    let mut allow = None;
    let mut deny = 0_u64;
    let mut purposes = BTreeSet::new();
    let mut workspaces = BTreeSet::new();
    let mut resources = BTreeSet::new();
    let mut not_before_ms = None;
    let mut expires_at_ms = None;
    let mut generation = 1_u64;

    for field in remaining {
        let (name, value) = field
            .split_once('=')
            .ok_or_else(|| invalid("extended API key fields must use name=value"))?;
        if !seen.insert(name) {
            return Err(invalid("extended API key fields cannot be repeated"));
        }
        match name {
            "subject" => {
                validate_identifier("subject", value)?;
                subject = Some(value.to_owned());
            }
            "roles" => roles = Some(parse_roles(value)?),
            "allow" => allow = Some(parse_actions(value)?),
            "deny" => deny = parse_actions(value)?,
            "purposes" => purposes = parse_identifiers("purpose", value)?,
            "workspaces" => workspaces = parse_identifiers("workspace", value)?,
            "resources" => resources = parse_resources(value)?,
            "not_before_ms" => not_before_ms = Some(parse_u64(name, value)?),
            "expires_at_ms" => expires_at_ms = Some(parse_u64(name, value)?),
            "policy_generation" => {
                generation = parse_u64(name, value)?;
                if generation == 0 {
                    return Err(invalid("policy_generation must be non-zero"));
                }
            }
            _ => return Err(invalid("unknown extended API key field")),
        }
    }

    if let (Some(start), Some(end)) = (not_before_ms, expires_at_ms)
        && start >= end
    {
        return Err(invalid("API key time window must be non-empty"));
    }
    if expires_at_ms.is_some_and(|end| end <= current_time_millis()) {
        return Err(invalid("API key entry is already expired"));
    }

    let capabilities = if legacy_owner {
        LEGACY_OWNER_CAPABILITIES
    } else {
        if roles.is_none() && allow.is_none() {
            return Err(invalid(
                "extended API key entries require roles or an allow list",
            ));
        }
        let role_capabilities = roles.unwrap_or(ALL_CAPABILITIES);
        let allowed = allow.map_or(role_capabilities, |explicit| role_capabilities & explicit);
        allowed & !deny
    };
    if capabilities == 0 {
        return Err(invalid("API key entry grants no effective capabilities"));
    }

    Ok((
        StaticKeyEntry {
            credential_digest: digest,
            tenant: tenant.to_owned(),
            subject: subject.unwrap_or_else(|| default_subject(&digest, legacy_owner)),
            capabilities,
            purposes,
            workspaces,
            resources,
            not_before_ms,
            expires_at_ms,
            legacy_owner,
        },
        generation,
    ))
}

fn parse_roles(value: &str) -> Result<u64, Error> {
    let values = split_unique("role", value)?;
    let mut capabilities = 0_u64;
    for role in values {
        capabilities |= match role {
            "reader" => reader_capabilities(),
            "writer" => {
                reader_capabilities()
                    | Action::KnowledgeWrite.bit()
                    | Action::SemanticWrite.bit()
                    | Action::ResourceWrite.bit()
                    | Action::MemoryWrite.bit()
                    | Action::ProvenanceWrite.bit()
                    | Action::ReceiptWrite.bit()
                    | Action::EventAck.bit()
            }
            "schema_admin" => {
                Action::SchemaRead.bit()
                    | Action::SchemaManage.bit()
                    | Action::SemanticRead.bit()
                    | Action::SemanticWrite.bit()
            }
            "index_admin" => Action::IndexRead.bit() | Action::IndexManage.bit(),
            "auditor" => Action::AuditRead.bit(),
            "operator" => {
                Action::MetricsRead.bit()
                    | Action::KnowledgeManage.bit()
                    | Action::ResourceManage.bit()
                    | Action::MemoryManage.bit()
                    | Action::IndexRead.bit()
                    | Action::IndexManage.bit()
                    | Action::SecurityPolicyManage.bit()
            }
            "deletion_governor" => Action::DeletionGovern.bit(),
            "replica" => Action::ReplicationRead.bit(),
            "owner" => ALL_CAPABILITIES,
            _ => return Err(invalid("unknown API key role")),
        };
    }
    Ok(capabilities)
}

fn reader_capabilities() -> u64 {
    Action::KnowledgeRead.bit()
        | Action::SchemaRead.bit()
        | Action::SemanticRead.bit()
        | Action::ResourceRead.bit()
        | Action::MemoryRead.bit()
        | Action::ProvenanceRead.bit()
        | Action::ReceiptRead.bit()
        | Action::EventRead.bit()
        | Action::QueryExecute.bit()
        | Action::RetrievalExecute.bit()
}

fn parse_actions(value: &str) -> Result<u64, Error> {
    let values = split_unique("capability", value)?;
    let mut actions = 0_u64;
    for value in values {
        let action = Action::parse(value).ok_or_else(|| invalid("unknown API capability"))?;
        actions |= action.bit();
    }
    Ok(actions)
}

fn parse_identifiers(name: &str, value: &str) -> Result<BTreeSet<String>, Error> {
    split_unique(name, value)?
        .into_iter()
        .map(|value| {
            validate_identifier(name, value)?;
            Ok(value.to_owned())
        })
        .collect()
}

fn parse_resources(value: &str) -> Result<BTreeSet<String>, Error> {
    let allowed: BTreeSet<_> = Action::ALL
        .into_iter()
        .map(Action::resource_domain)
        .collect();
    split_unique("resource", value)?
        .into_iter()
        .map(|value| {
            if !allowed.contains(value) {
                return Err(invalid("unknown API resource domain"));
            }
            Ok(value.to_owned())
        })
        .collect()
}

fn split_unique<'a>(name: &str, value: &'a str) -> Result<BTreeSet<&'a str>, Error> {
    let mut values = BTreeSet::new();
    for item in value.split('+') {
        if item.is_empty() || !values.insert(item) {
            return Err(invalid(&format!(
                "{name} list must contain unique non-empty values"
            )));
        }
    }
    Ok(values)
}

fn parse_u64(name: &str, value: &str) -> Result<u64, Error> {
    value
        .parse()
        .map_err(|_| invalid(&format!("{name} must be an unsigned integer")))
}

fn validate_key(key: &str) -> Result<(), Error> {
    if cognivium_credentials::validate_static_key(key.as_bytes()).is_err() {
        return Err(invalid(
            "API keys require 8 to 512 token-safe ASCII characters",
        ));
    }
    Ok(())
}

fn validate_identifier(name: &str, value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > MAX_ID_BYTES
        || value.trim() != value
        || value
            .chars()
            .any(|character| character.is_control() || matches!(character, '|' | '+' | ',' | '='))
    {
        return Err(invalid(&format!("invalid {name} value")));
    }
    Ok(())
}

fn constraint_matches(constraints: &BTreeSet<String>, request: Option<&str>) -> bool {
    constraints.is_empty() || request.is_some_and(|value| constraints.contains(value))
}

fn default_subject(digest: &[u8; 32], legacy: bool) -> String {
    let prefix = if legacy { "legacy" } else { "key" };
    let short = digest[..6]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("{prefix}-{short}")
}

fn context_digest(
    entry: &StaticKeyEntry,
    context: &RequestSecurityContext,
    policy_generation: u64,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    append(&mut hasher, b"cognivium.authorization-context.v1");
    append(&mut hasher, b"static-key");
    append(&mut hasher, &policy_generation.to_le_bytes());
    append(&mut hasher, entry.tenant.as_bytes());
    append(&mut hasher, entry.subject.as_bytes());
    append(&mut hasher, &entry.capabilities.to_le_bytes());
    append_optional(&mut hasher, context.purpose.as_deref());
    append_optional(&mut hasher, context.workspace.as_deref());
    append(&mut hasher, context.resource_domain.as_bytes());
    append_optional_u64(&mut hasher, entry.not_before_ms);
    append_optional_u64(&mut hasher, entry.expires_at_ms);
    append_set(&mut hasher, &entry.purposes);
    append_set(&mut hasher, &entry.workspaces);
    append_set(&mut hasher, &entry.resources);
    *hasher.finalize().as_bytes()
}

fn append(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    let length = u32::try_from(bytes.len()).expect("authorized fields are bounded by parser");
    hasher.update(&length.to_le_bytes());
    hasher.update(bytes);
}

fn append_optional(hasher: &mut blake3::Hasher, value: Option<&str>) {
    hasher.update(&[u8::from(value.is_some())]);
    if let Some(value) = value {
        append(hasher, value.as_bytes());
    }
}

fn append_optional_u64(hasher: &mut blake3::Hasher, value: Option<u64>) {
    hasher.update(&[u8::from(value.is_some())]);
    if let Some(value) = value {
        append(hasher, &value.to_le_bytes());
    }
}

fn append_set(hasher: &mut blake3::Hasher, values: &BTreeSet<String>) {
    let count = u32::try_from(values.len()).expect("configuration entry count is bounded");
    hasher.update(&count.to_le_bytes());
    for value in values {
        append(hasher, value.as_bytes());
    }
}

fn constant_time_equal(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (a, b)| difference | (a ^ b))
        == 0
}

fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(action: Action) -> RequestSecurityContext {
        RequestSecurityContext {
            action,
            purpose: None,
            workspace: None,
            resource_domain: action.resource_domain(),
        }
    }

    #[test]
    fn legacy_entries_are_owner_compatible_without_retaining_secrets() {
        let keys = ApiKeys::parse("test-key=tenant-a").unwrap();
        assert_eq!(keys.legacy_owner_entries(), 1);
        let principal = keys
            .provider
            .authorize(
                b"test-key",
                &context(Action::KnowledgeWrite),
                current_time_millis(),
            )
            .unwrap();
        assert_eq!(principal.tenant(), "tenant-a");
        assert!(principal.permits(Action::AuditRead));
        let debug = format!("{keys:?}");
        assert!(!debug.contains("test-key"));
        assert!(!debug.contains("tenant-a"));
    }

    #[test]
    fn role_allow_deny_and_constraints_are_intersected() {
        let keys = ApiKeys::parse(
            "extended-key=tenant-a|subject=agent-a|roles=reader+writer|allow=knowledge.read+knowledge.write+audit.read|deny=knowledge.read|purposes=rag|workspaces=prod|resources=knowledge|policy_generation=7",
        )
        .unwrap();
        let mut request = context(Action::KnowledgeWrite);
        request.purpose = Some("rag".into());
        request.workspace = Some("prod".into());
        let principal = keys
            .provider
            .authorize(b"extended-key", &request, current_time_millis())
            .unwrap();
        assert_eq!(principal.subject(), "agent-a");
        assert_eq!(principal.policy_generation(), 7);
        assert!(!principal.permits(Action::KnowledgeRead));
        assert!(matches!(
            keys.provider.authorize(
                b"extended-key",
                &context(Action::KnowledgeRead),
                current_time_millis()
            ),
            Err(AuthorizationDenial {
                reason: DenialReason::CapabilityDenied
            })
        ));
    }

    #[test]
    fn memory_maintenance_is_operator_or_explicit_but_not_writer_capability() {
        let keys = ApiKeys::parse(
            "operator-key=tenant-a|roles=operator,writer-key=tenant-a|roles=writer,explicit-key=tenant-a|allow=memory.manage",
        )
        .unwrap();
        let request = context(Action::MemoryManage);
        assert!(
            keys.provider
                .authorize(b"operator-key", &request, current_time_millis())
                .is_ok()
        );
        assert!(
            keys.provider
                .authorize(b"explicit-key", &request, current_time_millis())
                .is_ok()
        );
        assert_eq!(
            keys.provider
                .authorize(b"writer-key", &request, current_time_millis())
                .unwrap_err()
                .reason,
            DenialReason::CapabilityDenied
        );
    }

    #[test]
    fn observation_maintenance_is_operator_or_explicit_but_not_writer_capability() {
        let keys = ApiKeys::parse(
            "operator-key=tenant-a|roles=operator,writer-key=tenant-a|roles=writer,explicit-key=tenant-a|allow=knowledge.manage",
        )
        .unwrap();
        let request = context(Action::KnowledgeManage);
        for key in [b"operator-key".as_slice(), b"explicit-key".as_slice()] {
            assert!(
                keys.provider
                    .authorize(key, &request, current_time_millis())
                    .is_ok()
            );
        }
        assert_eq!(
            keys.provider
                .authorize(b"writer-key", &request, current_time_millis())
                .unwrap_err()
                .reason,
            DenialReason::CapabilityDenied
        );
    }

    #[test]
    fn artifact_retention_is_operator_or_explicit_but_not_writer_capability() {
        let keys = ApiKeys::parse(
            "operator-key=tenant-a|roles=operator,writer-key=tenant-a|roles=writer,explicit-key=tenant-a|allow=resource.manage",
        )
        .unwrap();
        let request = context(Action::ResourceManage);
        assert!(
            keys.authorize(b"operator-key", &request, current_time_millis())
                .is_ok()
        );
        assert!(
            keys.authorize(b"explicit-key", &request, current_time_millis())
                .is_ok()
        );
        assert_eq!(
            keys.authorize(b"writer-key", &request, current_time_millis())
                .unwrap_err()
                .reason,
            DenialReason::CapabilityDenied
        );
    }

    #[test]
    fn security_policy_management_is_operator_owner_or_explicit_not_legacy() {
        let keys = ApiKeys::parse(
            "legacy-key=tenant-a,operator-key=tenant-a|roles=operator,owner-key=tenant-a|roles=owner,explicit-key=tenant-a|allow=security.policy.manage",
        )
        .unwrap();
        let request = context(Action::SecurityPolicyManage);
        for key in [
            b"operator-key".as_slice(),
            b"owner-key".as_slice(),
            b"explicit-key".as_slice(),
        ] {
            assert!(keys.authorize(key, &request, current_time_millis()).is_ok());
        }
        assert_eq!(
            keys.authorize(b"legacy-key", &request, current_time_millis())
                .unwrap_err()
                .reason,
            DenialReason::CapabilityDenied
        );
    }

    #[test]
    fn deletion_governance_is_explicit_and_not_granted_to_legacy_owner_or_operator() {
        let keys = ApiKeys::parse(
            "legacy-owner=tenant-a,operator-key=tenant-a|roles=operator,governor-key=tenant-a|roles=deletion_governor,explicit-key=tenant-a|allow=deletion.govern",
        )
        .unwrap();
        let request = context(Action::DeletionGovern);
        for key in [b"governor-key".as_slice(), b"explicit-key".as_slice()] {
            assert!(keys.authorize(key, &request, current_time_millis()).is_ok());
        }
        for key in [b"legacy-owner".as_slice(), b"operator-key".as_slice()] {
            assert_eq!(
                keys.authorize(key, &request, current_time_millis())
                    .unwrap_err()
                    .reason,
                DenialReason::CapabilityDenied
            );
        }
    }

    #[test]
    fn replication_read_is_replica_or_explicit_and_not_a_legacy_capability() {
        let keys = ApiKeys::parse(
            "legacy-owner=tenant-a,reader-key=tenant-a|roles=reader,writer-key=tenant-a|roles=writer,operator-key=tenant-a|roles=operator,replica-key=tenant-a|roles=replica,explicit-key=tenant-a|allow=replication.read",
        )
        .unwrap();
        let request = context(Action::ReplicationRead);
        for key in [b"replica-key".as_slice(), b"explicit-key".as_slice()] {
            assert!(keys.authorize(key, &request, current_time_millis()).is_ok());
        }
        for key in [
            b"legacy-owner".as_slice(),
            b"reader-key".as_slice(),
            b"writer-key".as_slice(),
            b"operator-key".as_slice(),
        ] {
            assert_eq!(
                keys.authorize(key, &request, current_time_millis())
                    .unwrap_err()
                    .reason,
                DenialReason::CapabilityDenied
            );
        }
    }

    #[test]
    fn time_windows_and_context_digest_are_stable_and_sensitive() {
        let now = current_time_millis();
        let specification = format!(
            "extended-key=tenant-a|roles=reader|purposes=rag+verify|resources=query|not_before_ms={}|expires_at_ms={}",
            now.saturating_add(10_000),
            now.saturating_add(100_000)
        );
        let keys = ApiKeys::parse(&specification).unwrap();
        let mut request = context(Action::QueryExecute);
        request.purpose = Some("rag".into());
        assert_eq!(
            keys.provider
                .authorize(b"extended-key", &request, now)
                .unwrap_err()
                .reason,
            DenialReason::NotYetValid
        );
        let first = keys
            .provider
            .authorize(b"extended-key", &request, now.saturating_add(10_001))
            .unwrap();
        let repeated = keys
            .provider
            .authorize(b"extended-key", &request, now.saturating_add(10_001))
            .unwrap();
        assert_eq!(first.context_digest(), repeated.context_digest());
        request.purpose = Some("verify".into());
        let changed = keys
            .provider
            .authorize(b"extended-key", &request, now.saturating_add(10_001))
            .unwrap();
        assert_ne!(first.context_digest(), changed.context_digest());
        assert_eq!(
            keys.provider
                .authorize(b"extended-key", &request, now.saturating_add(100_000))
                .unwrap_err()
                .reason,
            DenialReason::Expired
        );
    }

    #[test]
    fn malformed_or_ambiguous_configuration_fails_closed() {
        for specification in [
            "short=x",
            "duplicate-key=tenant-a,duplicate-key=tenant-b",
            "extended-key=tenant-a|unknown=value|roles=reader",
            "extended-key=tenant-a|roles=reader+reader",
            "extended-key=tenant-a|roles=reader|allow=audit.read",
            "extended-key=tenant-a|roles=unknown",
            "extended-key=tenant-a|roles=reader|policy_generation=0",
            "space key=tenant-a",
            "first-key=tenant-a|roles=reader|policy_generation=1,second-key=tenant-a|roles=reader|policy_generation=2",
        ] {
            assert!(ApiKeys::parse(specification).is_err(), "{specification}");
        }
    }
}
