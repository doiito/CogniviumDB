use std::fmt;
use std::sync::Arc;

use axum::extract::FromRequestParts;
use axum::http::{HeaderMap, request::Parts};
use serde::Serialize;

use cognivium_transport_tls::{ReloadableTls, TransportPolicyDenial, TransportSession};

use super::{ApiError, AppState};
use crate::engine::{MemoryFeedbackPrincipal, now_millis};
use crate::error::Error;

pub const PURPOSE_HEADER: &str = "x-cognivium-purpose";
pub const WORKSPACE_HEADER: &str = "x-cognivium-workspace";
pub const APPROVAL_AUTHORIZATION_HEADER: &str = "x-cognivium-approval-authorization";
const MAX_CONTEXT_VALUE_BYTES: usize = 128;
mod data_query;
mod resource_point;
mod resource_write;
pub(in crate::api) mod retention_write;
pub use data_query::{
    DataQueryTransport, authorize_data_query, authorize_data_query_with_transport,
};
pub(super) use resource_point::PointAuthorization;
pub(crate) use resource_point::{ObservationPointRead, ResourcePointRead};
pub use resource_write::AuthenticatedResourceWrite;
pub(crate) use resource_write::ResourceWrite;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Action {
    MetricsRead,
    KnowledgeRead,
    KnowledgeWrite,
    SchemaRead,
    SchemaManage,
    SemanticRead,
    SemanticWrite,
    ResourceRead,
    ResourceWrite,
    ResourceManage,
    MemoryRead,
    MemoryWrite,
    MemoryManage,
    ProvenanceRead,
    ProvenanceWrite,
    ReceiptRead,
    ReceiptWrite,
    EventRead,
    EventAck,
    QueryExecute,
    RetrievalExecute,
    IndexRead,
    IndexManage,
    AuditRead,
    DeletionGovern,
    KnowledgeManage,
    ReplicationRead,
    RetentionRead,
    RetentionManage,
    SecurityPolicyManage,
}

impl Action {
    pub const ALL: [Self; 30] = [
        Self::MetricsRead,
        Self::KnowledgeRead,
        Self::KnowledgeWrite,
        Self::SchemaRead,
        Self::SchemaManage,
        Self::SemanticRead,
        Self::SemanticWrite,
        Self::ResourceRead,
        Self::ResourceWrite,
        Self::ResourceManage,
        Self::MemoryRead,
        Self::MemoryWrite,
        Self::MemoryManage,
        Self::ProvenanceRead,
        Self::ProvenanceWrite,
        Self::ReceiptRead,
        Self::ReceiptWrite,
        Self::EventRead,
        Self::EventAck,
        Self::QueryExecute,
        Self::RetrievalExecute,
        Self::IndexRead,
        Self::IndexManage,
        Self::AuditRead,
        Self::DeletionGovern,
        Self::KnowledgeManage,
        Self::ReplicationRead,
        Self::RetentionRead,
        Self::RetentionManage,
        Self::SecurityPolicyManage,
    ];

    pub const fn bit(self) -> u64 {
        1_u64 << (self as u8)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MetricsRead => "metrics.read",
            Self::KnowledgeRead => "knowledge.read",
            Self::KnowledgeWrite => "knowledge.write",
            Self::SchemaRead => "schema.read",
            Self::SchemaManage => "schema.manage",
            Self::SemanticRead => "semantic.read",
            Self::SemanticWrite => "semantic.write",
            Self::ResourceRead => "resource.read",
            Self::ResourceWrite => "resource.write",
            Self::ResourceManage => "resource.manage",
            Self::MemoryRead => "memory.read",
            Self::MemoryWrite => "memory.write",
            Self::MemoryManage => "memory.manage",
            Self::ProvenanceRead => "provenance.read",
            Self::ProvenanceWrite => "provenance.write",
            Self::ReceiptRead => "receipt.read",
            Self::ReceiptWrite => "receipt.write",
            Self::EventRead => "event.read",
            Self::EventAck => "event.ack",
            Self::QueryExecute => "query.execute",
            Self::RetrievalExecute => "retrieval.execute",
            Self::IndexRead => "index.read",
            Self::IndexManage => "index.manage",
            Self::AuditRead => "audit.read",
            Self::DeletionGovern => "deletion.govern",
            Self::KnowledgeManage => "knowledge.manage",
            Self::ReplicationRead => "replication.read",
            Self::RetentionRead => "retention.read",
            Self::RetentionManage => "retention.manage",
            Self::SecurityPolicyManage => "security.policy.manage",
        }
    }

    pub const fn resource_domain(self) -> &'static str {
        match self {
            Self::MetricsRead => "metrics",
            Self::KnowledgeRead | Self::KnowledgeWrite | Self::KnowledgeManage => "knowledge",
            Self::SchemaRead | Self::SchemaManage => "schema",
            Self::SemanticRead | Self::SemanticWrite => "semantic",
            Self::ResourceRead | Self::ResourceWrite | Self::ResourceManage => "resource",
            Self::MemoryRead | Self::MemoryWrite | Self::MemoryManage => "memory",
            Self::ProvenanceRead | Self::ProvenanceWrite => "provenance",
            Self::ReceiptRead | Self::ReceiptWrite => "receipt",
            Self::EventRead | Self::EventAck => "event",
            Self::QueryExecute => "query",
            Self::RetrievalExecute => "retrieval",
            Self::IndexRead | Self::IndexManage => "index",
            Self::AuditRead => "audit",
            Self::DeletionGovern => "deletion",
            Self::ReplicationRead => "replication",
            Self::RetentionRead | Self::RetentionManage => "retention",
            Self::SecurityPolicyManage => "security",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|action| action.as_str() == value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestSecurityContext {
    pub action: Action,
    pub purpose: Option<String>,
    pub workspace: Option<String>,
    pub resource_domain: &'static str,
}

impl RequestSecurityContext {
    pub fn for_action(
        action: Action,
        purpose: Option<&str>,
        workspace: Option<&str>,
    ) -> Result<Self, AuthorizationDenial> {
        Ok(Self {
            action,
            purpose: validated_context_value(purpose)?,
            workspace: validated_context_value(workspace)?,
            resource_domain: action.resource_domain(),
        })
    }

    pub(crate) fn from_headers(
        action: Action,
        headers: &HeaderMap,
    ) -> Result<Self, AuthorizationDenial> {
        let purpose = single_context_header(headers, PURPOSE_HEADER)?;
        let workspace = single_context_header(headers, WORKSPACE_HEADER)?;
        Self::for_action(action, purpose.as_deref(), workspace.as_deref())
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct AuthorizedPrincipal {
    tenant: String,
    subject: String,
    effective_capabilities: u64,
    policy_generation: u64,
    context_digest: [u8; 32],
    credential_expires_at_ms: Option<u64>,
}

impl AuthorizedPrincipal {
    pub fn new(
        tenant: String,
        subject: String,
        effective_capabilities: u64,
        policy_generation: u64,
        context_digest: [u8; 32],
    ) -> Self {
        Self {
            tenant,
            subject,
            effective_capabilities,
            policy_generation,
            context_digest,
            credential_expires_at_ms: None,
        }
    }

    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Absolute nominal credential expiry, captured only by the trusted provider.
    pub fn with_credential_expiry(mut self, expires_at_ms: Option<u64>) -> Self {
        self.credential_expires_at_ms = expires_at_ms;
        self
    }

    pub fn subject(&self) -> &str {
        &self.subject
    }

    pub fn policy_generation(&self) -> u64 {
        self.policy_generation
    }

    pub fn context_digest(&self) -> &[u8; 32] {
        &self.context_digest
    }

    pub fn permits(&self, action: Action) -> bool {
        self.effective_capabilities & action.bit() != 0
    }

    fn bind_transport(mut self, session: &TransportSession) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium.authorization.transport.v1\0");
        hasher.update(&self.context_digest);
        hasher.update(&session.generation().to_le_bytes());
        hasher.update(&[u8::from(session.is_mutual_tls())]);
        if let Some(identity) = session.identity() {
            hash_transport_field(&mut hasher, identity.as_str().as_bytes());
        } else {
            hash_transport_field(&mut hasher, &[]);
        }
        if let Some(fingerprint) = session.leaf_fingerprint() {
            hash_transport_field(&mut hasher, fingerprint);
        } else {
            hash_transport_field(&mut hasher, &[]);
        }
        self.context_digest = *hasher.finalize().as_bytes();
        self
    }

    pub(crate) fn bind_database(mut self, database_id: &[u8; 16]) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium.authorization.database.v1\0");
        hasher.update(database_id);
        hasher.update(&self.context_digest);
        self.context_digest = *hasher.finalize().as_bytes();
        self
    }
}

fn hash_transport_field(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

impl fmt::Debug for AuthorizedPrincipal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AuthorizedPrincipal")
            .field("tenant", &self.tenant)
            .field("subject", &self.subject)
            .field("policy_generation", &self.policy_generation)
            .field("security_context", &"redacted")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DenialReason {
    MissingCredential,
    InvalidCredential,
    ProviderUnavailable,
    Expired,
    NotYetValid,
    CapabilityDenied,
    ConstraintDenied,
}

impl DenialReason {
    pub const fn is_unauthorized(self) -> bool {
        matches!(self, Self::MissingCredential | Self::InvalidCredential)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MissingCredential => "missing_credential",
            Self::InvalidCredential => "invalid_credential",
            Self::ProviderUnavailable => "provider_unavailable",
            Self::Expired => "expired",
            Self::NotYetValid => "not_yet_valid",
            Self::CapabilityDenied => "capability_denied",
            Self::ConstraintDenied => "constraint_denied",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthorizationDenial {
    pub reason: DenialReason,
}

impl AuthorizationDenial {
    pub const fn new(reason: DenialReason) -> Self {
        Self { reason }
    }

    fn into_api_error(self) -> ApiError {
        match self.reason {
            DenialReason::MissingCredential | DenialReason::InvalidCredential => {
                ApiError::new(Error::Unauthorized)
            }
            DenialReason::ProviderUnavailable => ApiError::new(Error::Backpressure {
                code: "AUTHORIZATION_PROVIDER_UNAVAILABLE".to_owned(),
                message: "authorization provider is unavailable".to_owned(),
            }),
            _ => ApiError::new(Error::Forbidden),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationMetrics {
    pub attempts: u64,
    pub authenticated: u64,
    pub authorized: u64,
    pub unauthorized: u64,
    pub forbidden: u64,
    pub expired: u64,
    pub constraint_denied: u64,
    pub unavailable: u64,
    pub configuration_generation: u64,
    pub configuration_reload_successes: u64,
    pub configuration_reload_failures: u64,
    pub configuration_available: bool,
    pub signature_verifications: u64,
    pub signature_cache_hits: u64,
    pub signature_verification_overloads: u64,
    pub oidc_discovery_attempts: u64,
    pub oidc_discovery_successes: u64,
    pub oidc_discovery_not_modified: u64,
    pub oidc_discovery_failures: u64,
    pub oidc_jwks_attempts: u64,
    pub oidc_jwks_successes: u64,
    pub oidc_jwks_not_modified: u64,
    pub oidc_jwks_failures: u64,
    pub oidc_fetch_latency_micros: u64,
    pub oidc_fetch_latency_buckets: [u64; 8],
    pub oidc_refresh_attempts: u64,
    pub oidc_refresh_successes: u64,
    pub oidc_refresh_failures: u64,
    pub oidc_cache_publications: u64,
    pub oidc_cache_failures: u64,
    pub oidc_semantic_changes: u64,
    pub oidc_validated_at_unix_seconds: u64,
    pub oidc_consecutive_failures: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizationObservation {
    Attempt,
    Authorized,
    Denied(DenialReason),
}

pub trait AuthorizationProvider: fmt::Debug + Send + Sync + 'static {
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial>;

    fn policy_generation(&self) -> u64;

    /// Non-blocking lifecycle receipt for long-lived data results. Unknown
    /// providers fail closed until they implement revocation/recovery fencing.
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        None
    }

    /// Authorizes two credentials against one provider instance. Reloadable
    /// wrappers override this method so a governed request cannot cross an
    /// authorization snapshot activation between its two credentials.
    fn authorize_pair(
        &self,
        initiator: &[u8],
        approver: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<(AuthorizedPrincipal, AuthorizedPrincipal), AuthorizationDenial> {
        let initiator = self.authorize(initiator, context, now_ms)?;
        let approver = self.authorize(approver, context, now_ms)?;
        Ok((initiator, approver))
    }

    fn is_available(&self) -> bool {
        true
    }

    fn metrics(&self) -> AuthorizationMetrics {
        AuthorizationMetrics {
            configuration_generation: self.policy_generation(),
            configuration_available: self.is_available(),
            ..AuthorizationMetrics::default()
        }
    }

    fn observe(&self, _observation: AuthorizationObservation) {}
}

pub type SharedAuthorizer = Arc<dyn AuthorizationProvider>;

pub(crate) fn current_time_millis() -> u64 {
    u64::try_from(now_millis()).unwrap_or(0)
}

pub(crate) fn bearer<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<&'a [u8], AuthorizationDenial> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .ok_or_else(|| AuthorizationDenial::new(DenialReason::MissingCredential))?;
    if values.next().is_some() {
        return Err(AuthorizationDenial::new(DenialReason::InvalidCredential));
    }
    let value = value
        .to_str()
        .map_err(|_| AuthorizationDenial::new(DenialReason::InvalidCredential))?;
    let token = value
        .strip_prefix("Bearer ")
        .filter(|token| cognivium_credentials::validate_bearer(token.as_bytes()).is_ok())
        .ok_or_else(|| AuthorizationDenial::new(DenialReason::InvalidCredential))?;
    Ok(token.as_bytes())
}

fn single_context_header(
    headers: &HeaderMap,
    name: &'static str,
) -> Result<Option<String>, AuthorizationDenial> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(AuthorizationDenial::new(DenialReason::ConstraintDenied));
    }
    let value = value
        .to_str()
        .map_err(|_| AuthorizationDenial::new(DenialReason::ConstraintDenied))?;
    validated_context_value(Some(value))
}

fn validated_context_value(value: Option<&str>) -> Result<Option<String>, AuthorizationDenial> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_empty()
        || value.len() > MAX_CONTEXT_VALUE_BYTES
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
    {
        return Err(AuthorizationDenial::new(DenialReason::ConstraintDenied));
    }
    Ok(Some(value.to_owned()))
}

async fn extract_authorized(
    parts: &mut Parts,
    state: &AppState,
    action: Action,
) -> Result<AuthorizedPrincipal, ApiError> {
    extract_authorized_header(parts, state, action, "authorization").await
}

async fn extract_authorized_header(
    parts: &mut Parts,
    state: &AppState,
    action: Action,
    header: &'static str,
) -> Result<AuthorizedPrincipal, ApiError> {
    extract_authorized_request(
        parts,
        &state.authorizer,
        state.transport.as_ref(),
        action,
        header,
    )
}

pub(super) fn extract_authorized_request(
    parts: &mut Parts,
    authorizer: &SharedAuthorizer,
    transport: Option<&Arc<ReloadableTls>>,
    action: Action,
    header: &'static str,
) -> Result<AuthorizedPrincipal, ApiError> {
    authorizer.observe(AuthorizationObservation::Attempt);
    let result = authorize_request(parts, authorizer, transport, action, header);
    observe_authorization_result(authorizer, action, result)
}

fn authorize_request(
    parts: &Parts,
    authorizer: &SharedAuthorizer,
    transport: Option<&Arc<ReloadableTls>>,
    action: Action,
    header: &'static str,
) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
    let credential = bearer(&parts.headers, header)?;
    let now_ms = current_time_millis();
    match RequestSecurityContext::from_headers(action, &parts.headers) {
        Ok(context) => authorizer
            .authorize(credential, &context, now_ms)
            .and_then(|principal| {
                if matches!(action, Action::RetentionRead | Action::RetentionManage)
                    && principal.tenant() != "system"
                {
                    Err(AuthorizationDenial::new(DenialReason::ConstraintDenied))
                } else {
                    bind_transport(parts, transport, action, principal)
                }
            }),
        Err(context_denial) => {
            let neutral_context = RequestSecurityContext {
                action,
                purpose: None,
                workspace: None,
                resource_domain: action.resource_domain(),
            };
            match authorizer.authorize(credential, &neutral_context, now_ms) {
                Err(denial) if denial.reason != DenialReason::ConstraintDenied => Err(denial),
                Ok(_) | Err(_) => Err(context_denial),
            }
        }
    }
}

async fn extract_authorized_header_guarded<F>(
    parts: &mut Parts,
    state: &AppState,
    action: Action,
    header: &'static str,
    guard: F,
) -> Result<AuthorizedPrincipal, ApiError>
where
    F: FnOnce(&AuthorizedPrincipal, &AppState) -> Result<(), AuthorizationDenial>,
{
    state.authorizer.observe(AuthorizationObservation::Attempt);
    let result = authorize_request(
        parts,
        &state.authorizer,
        state.transport.as_ref(),
        action,
        header,
    )
    .and_then(|principal| {
        guard(&principal, state)?;
        Ok(principal)
    });
    observe_authorization_result(&state.authorizer, action, result)
}

fn bind_transport(
    parts: &Parts,
    transport: Option<&Arc<ReloadableTls>>,
    action: Action,
    principal: AuthorizedPrincipal,
) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
    let Some(transport) = transport else {
        return Ok(principal);
    };
    let session = parts.extensions.get::<TransportSession>();
    transport
        .authorize(
            session,
            principal.tenant(),
            principal.subject(),
            action.as_str(),
        )
        .map_err(|denial| {
            AuthorizationDenial::new(match denial {
                TransportPolicyDenial::Unavailable | TransportPolicyDenial::StaleSession => {
                    DenialReason::ProviderUnavailable
                }
                _ => DenialReason::ConstraintDenied,
            })
        })?;
    let session =
        session.ok_or_else(|| AuthorizationDenial::new(DenialReason::ConstraintDenied))?;
    Ok(principal.bind_transport(session))
}

fn observe_authorization_result(
    authorizer: &SharedAuthorizer,
    action: Action,
    result: Result<AuthorizedPrincipal, AuthorizationDenial>,
) -> Result<AuthorizedPrincipal, ApiError> {
    match result {
        Ok(principal) => {
            authorizer.observe(AuthorizationObservation::Authorized);
            Ok(principal)
        }
        Err(denial) => {
            authorizer.observe(AuthorizationObservation::Denied(denial.reason));
            tracing::warn!(
                action = action.as_str(),
                reason = denial.reason.as_str(),
                "request authorization denied"
            );
            Err(denial.into_api_error())
        }
    }
}

macro_rules! action_extractor {
    ($name:ident, $action:ident) => {
        #[derive(Debug, Clone)]
        pub(crate) struct $name(AuthorizedPrincipal);

        impl $name {
            pub(crate) fn tenant(&self) -> &str {
                self.0.tenant()
            }
        }

        impl FromRequestParts<AppState> for $name {
            type Rejection = ApiError;

            async fn from_request_parts(
                parts: &mut Parts,
                state: &AppState,
            ) -> Result<Self, Self::Rejection> {
                extract_authorized(parts, state, Action::$action)
                    .await
                    .map(Self)
            }
        }
    };
}

action_extractor!(MetricsRead, MetricsRead);
action_extractor!(KnowledgeRead, KnowledgeRead);
action_extractor!(KnowledgeWrite, KnowledgeWrite);
action_extractor!(KnowledgeManage, KnowledgeManage);
action_extractor!(SchemaRead, SchemaRead);
action_extractor!(SchemaManage, SchemaManage);
action_extractor!(SemanticRead, SemanticRead);
action_extractor!(SemanticWrite, SemanticWrite);
action_extractor!(ResourceRead, ResourceRead);
action_extractor!(ResourceManage, ResourceManage);
action_extractor!(MemoryRead, MemoryRead);
action_extractor!(MemoryWrite, MemoryWrite);
action_extractor!(MemoryManage, MemoryManage);
action_extractor!(ProvenanceRead, ProvenanceRead);
action_extractor!(ProvenanceWrite, ProvenanceWrite);
action_extractor!(ReceiptRead, ReceiptRead);
action_extractor!(ReceiptWrite, ReceiptWrite);
action_extractor!(EventRead, EventRead);
action_extractor!(EventAck, EventAck);
action_extractor!(RetrievalExecute, RetrievalExecute);
action_extractor!(IndexRead, IndexRead);
action_extractor!(IndexManage, IndexManage);
action_extractor!(AuditRead, AuditRead);
action_extractor!(ReplicationRead, ReplicationRead);
action_extractor!(RetentionRead, RetentionRead);
action_extractor!(RetentionManage, RetentionManage);

#[derive(Debug, Clone)]
pub(crate) struct SecurityPolicyManage {
    principal: AuthorizedPrincipal,
    purpose: Option<String>,
    workspace: Option<String>,
}

impl SecurityPolicyManage {
    pub(crate) fn object_policy_principal(
        &self,
    ) -> Result<crate::engine::ObjectPolicyPrincipal, Error> {
        crate::engine::ObjectPolicyPrincipal::authenticated(
            self.principal.tenant(),
            self.principal.subject(),
            self.principal.policy_generation(),
            *self.principal.context_digest(),
            crate::engine::ObjectPolicyRequestScope {
                agent: None,
                purpose: self.purpose.as_deref(),
                workspace: self.workspace.as_deref(),
            },
        )
    }
}

impl FromRequestParts<AppState> for SecurityPolicyManage {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let principal = extract_authorized(parts, state, Action::SecurityPolicyManage).await?;
        let context =
            RequestSecurityContext::from_headers(Action::SecurityPolicyManage, &parts.headers)
                .map_err(AuthorizationDenial::into_api_error)?;
        Ok(Self {
            principal,
            purpose: context.purpose,
            workspace: context.workspace,
        })
    }
}

pub(crate) struct QueryExecute {
    authorization: PointAuthorization,
    deadline: cognivium_common::Deadline,
    origin: std::time::Instant,
}

impl QueryExecute {
    pub(crate) fn into_authorization(
        self,
    ) -> (
        PointAuthorization,
        cognivium_common::Deadline,
        std::time::Instant,
    ) {
        (self.authorization, self.deadline, self.origin)
    }
}
impl fmt::Debug for QueryExecute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QueryExecute([REDACTED])")
    }
}

impl FromRequestParts<AppState> for QueryExecute {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        use cognivium_common::Deadline;
        use std::time::{Duration, Instant};
        let deadline = Deadline::after(Duration::from_secs(30));
        let origin = Instant::now();
        let now_ms = current_time_millis();
        let epoch = state.authorizer.query_identity_epoch();
        let tls = state
            .transport
            .as_ref()
            .map(|tls| tls.data_identity_receipt());
        let principal = extract_authorized_header_guarded(
            parts,
            state,
            Action::QueryExecute,
            "authorization",
            |principal, state| {
                if state.object_security.is_some() && !principal.permits(Action::ResourceRead) {
                    Err(AuthorizationDenial::new(DenialReason::ConstraintDenied))
                } else {
                    Ok(())
                }
            },
        )
        .await?;
        if state.object_security.is_none() {
            return Ok(Self {
                authorization: PointAuthorization::Legacy(principal),
                deadline,
                origin,
            });
        }
        let unavailable =
            || AuthorizationDenial::new(DenialReason::ProviderUnavailable).into_api_error();
        let epoch = epoch.ok_or_else(unavailable)?;
        let tls_receipt = match tls {
            None => None,
            Some(Some(receipt)) => Some(receipt),
            Some(None) => return Err(unavailable()),
        };
        let transport = state
            .transport
            .as_ref()
            .map(|controller| {
                let session = parts
                    .extensions
                    .get::<TransportSession>()
                    .cloned()
                    .ok_or_else(unavailable)?;
                Ok::<_, ApiError>(DataQueryTransport::new(controller.clone(), session))
            })
            .transpose()?;
        let context = RequestSecurityContext::from_headers(Action::QueryExecute, &parts.headers)
            .map_err(AuthorizationDenial::into_api_error)?;
        let credential =
            bearer(&parts.headers, "authorization").map_err(AuthorizationDenial::into_api_error)?;
        let expected = data_query::ExpectedAuthentication {
            principal,
            epoch,
            transport: tls_receipt,
            origin,
            now_ms,
        };
        let principal = data_query::authorize_expected_data_query(
            &state.db,
            state.authorizer.clone(),
            credential,
            context,
            deadline,
            transport,
            expected,
        )?;
        Ok(Self {
            authorization: PointAuthorization::Secured(principal),
            deadline,
            origin,
        })
    }
}

pub(crate) struct QueryPageExecute(QueryExecute);
impl QueryPageExecute {
    pub(crate) fn into_authorization(
        self,
    ) -> (
        PointAuthorization,
        cognivium_common::Deadline,
        std::time::Instant,
    ) {
        self.0.into_authorization()
    }
}
impl FromRequestParts<AppState> for QueryPageExecute {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        QueryExecute::from_request_parts(parts, state)
            .await
            .map(Self)
    }
}

impl RetentionManage {
    pub(crate) fn scope(&self) -> Result<crate::RetentionManageScope, Error> {
        crate::RetentionManageScope::new(
            self.0.subject(),
            self.0.policy_generation(),
            *self.0.context_digest(),
        )
    }
}

impl RetentionRead {
    pub(crate) fn scope(&self) -> Result<crate::engine::RetentionReadScope, Error> {
        crate::engine::RetentionReadScope::new(
            self.0.subject(),
            self.0.policy_generation(),
            *self.0.context_digest(),
        )
    }
}

impl AuthorizedPrincipal {
    pub(crate) fn schema_read_scope(&self) -> Result<crate::engine::SchemaReadScope, Error> {
        crate::engine::SchemaReadScope::new(
            self.subject(),
            self.policy_generation(),
            *self.context_digest(),
        )
    }

    pub(crate) fn semantic_read_scope(&self) -> Result<crate::engine::SemanticReadScope, Error> {
        crate::engine::SemanticReadScope::new(
            self.subject(),
            self.policy_generation(),
            *self.context_digest(),
        )
    }
}

impl SchemaRead {
    pub(crate) fn scope(&self) -> Result<crate::engine::SchemaReadScope, Error> {
        self.0.schema_read_scope()
    }
}
impl SemanticRead {
    pub(crate) fn scope(&self) -> Result<crate::engine::SemanticReadScope, Error> {
        self.0.semantic_read_scope()
    }
}

impl MemoryWrite {
    pub(crate) fn feedback_principal(&self) -> Result<MemoryFeedbackPrincipal, Error> {
        MemoryFeedbackPrincipal::authenticated(
            self.0.subject(),
            self.0.policy_generation(),
            *self.0.context_digest(),
        )
    }
}

impl MemoryManage {
    pub(crate) fn reviewed_feedback_principal(&self) -> Result<MemoryFeedbackPrincipal, Error> {
        MemoryFeedbackPrincipal::reviewed(
            self.0.subject(),
            self.0.policy_generation(),
            *self.0.context_digest(),
        )
    }
}

#[derive(Debug, Clone)]
pub(crate) struct DeletionGovern {
    initiator: AuthorizedPrincipal,
    approver: AuthorizedPrincipal,
}

impl DeletionGovern {
    pub(crate) fn tenant(&self) -> &str {
        self.initiator.tenant()
    }

    pub(crate) fn approval(&self) -> crate::DeletionGovernanceApproval {
        governance_approval(&self.initiator, &self.approver)
    }
}

impl FromRequestParts<AppState> for DeletionGovern {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let (initiator, approver) =
            extract_authorized_pair(parts, state, Action::DeletionGovern).await?;
        if initiator.tenant() != approver.tenant()
            || initiator.subject() == approver.subject()
            || initiator.policy_generation() != approver.policy_generation()
        {
            return Err(ApiError::new(Error::Forbidden));
        }
        Ok(Self {
            initiator,
            approver,
        })
    }
}

async fn extract_authorized_pair(
    parts: &mut Parts,
    state: &AppState,
    action: Action,
) -> Result<(AuthorizedPrincipal, AuthorizedPrincipal), ApiError> {
    state.authorizer.observe(AuthorizationObservation::Attempt);
    let result = (|| {
        let initiator = bearer(&parts.headers, "authorization")?;
        let approver = bearer(&parts.headers, APPROVAL_AUTHORIZATION_HEADER)?;
        let now_ms = current_time_millis();
        match RequestSecurityContext::from_headers(action, &parts.headers) {
            Ok(context) => state
                .authorizer
                .authorize_pair(initiator, approver, &context, now_ms)
                .and_then(|(initiator, approver)| {
                    Ok((
                        bind_transport(parts, state.transport.as_ref(), action, initiator)?,
                        bind_transport(parts, state.transport.as_ref(), action, approver)?,
                    ))
                }),
            Err(context_denial) => {
                let neutral_context = RequestSecurityContext {
                    action,
                    purpose: None,
                    workspace: None,
                    resource_domain: action.resource_domain(),
                };
                match state
                    .authorizer
                    .authorize_pair(initiator, approver, &neutral_context, now_ms)
                {
                    Err(denial) if denial.reason != DenialReason::ConstraintDenied => Err(denial),
                    Ok(_) | Err(_) => Err(context_denial),
                }
            }
        }
    })();
    match result {
        Ok(principals) => {
            state
                .authorizer
                .observe(AuthorizationObservation::Authorized);
            Ok(principals)
        }
        Err(denial) => {
            state
                .authorizer
                .observe(AuthorizationObservation::Denied(denial.reason));
            tracing::warn!(
                action = action.as_str(),
                reason = denial.reason.as_str(),
                "paired request authorization denied"
            );
            Err(denial.into_api_error())
        }
    }
}

fn hash_approval_field(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

pub(super) fn governance_approval(
    initiator: &AuthorizedPrincipal,
    approver: &AuthorizedPrincipal,
) -> crate::DeletionGovernanceApproval {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.deletion.governance.approval.v1\0");
    hash_approval_field(&mut hasher, initiator.subject().as_bytes());
    hash_approval_field(&mut hasher, approver.subject().as_bytes());
    hasher.update(&initiator.policy_generation().to_le_bytes());
    hasher.update(initiator.context_digest());
    hasher.update(approver.context_digest());
    crate::DeletionGovernanceApproval {
        initiator: initiator.subject().to_owned(),
        approver: approver.subject().to_owned(),
        policy_generation: initiator.policy_generation(),
        context_digest: cognivium_common::Digest {
            algorithm: "blake3".into(),
            value: hasher.finalize().to_hex().to_string(),
        },
    }
}

#[cfg(test)]
mod bearer_contract_tests {
    use axum::http::{HeaderMap, HeaderValue};

    use super::{APPROVAL_AUTHORIZATION_HEADER, DenialReason, bearer};

    fn header(token: &str) -> HeaderValue {
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap()
    }

    #[test]
    fn primary_and_approval_bearers_share_exact_boundary() {
        for name in ["authorization", APPROVAL_AUTHORIZATION_HEADER] {
            let mut headers = HeaderMap::new();
            let minimum = "a".repeat(cognivium_credentials::MIN_BEARER_BYTES);
            headers.insert(name, header(&minimum));
            assert_eq!(bearer(&headers, name).unwrap(), minimum.as_bytes());

            let maximum = "b".repeat(cognivium_credentials::MAX_BEARER_BYTES);
            headers.insert(name, header(&maximum));
            assert_eq!(bearer(&headers, name).unwrap(), maximum.as_bytes());
        }
    }

    #[test]
    fn bearer_framing_duplicates_and_invalid_lexemes_fail_closed() {
        for token in [
            "a".repeat(cognivium_credentials::MIN_BEARER_BYTES - 1),
            "a".repeat(cognivium_credentials::MAX_BEARER_BYTES + 1),
            "token=padding".to_owned(),
            "token:colon".to_owned(),
            "token\u{5bc6}\u{94a5}".to_owned(),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert("authorization", header(&token));
            assert_eq!(
                bearer(&headers, "authorization").unwrap_err().reason,
                DenialReason::InvalidCredential
            );
        }

        let mut wrong_scheme = HeaderMap::new();
        wrong_scheme.insert(
            "authorization",
            HeaderValue::from_static("bearer secret-token"),
        );
        assert_eq!(
            bearer(&wrong_scheme, "authorization").unwrap_err().reason,
            DenialReason::InvalidCredential
        );

        let mut duplicate = HeaderMap::new();
        duplicate.append(
            "authorization",
            HeaderValue::from_static("Bearer token-one"),
        );
        duplicate.append(
            "authorization",
            HeaderValue::from_static("Bearer token-two"),
        );
        assert_eq!(
            bearer(&duplicate, "authorization").unwrap_err().reason,
            DenialReason::InvalidCredential
        );
    }
}
