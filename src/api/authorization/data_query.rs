//! Real credential lifecycle bridge for native, owned data-query results.
use super::*;
use crate::{
    Database, QueryIdentityAuthority, QueryIdentityGrant, QueryIdentityVerifier,
    SecurityQueryPrincipal,
};
use cognivium_common::{Deadline, MemoryReservation};
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};
use zeroize::Zeroizing;
mod transport;
pub use transport::DataQueryTransport;
use transport::TransportWitness;

// Owned identity material is bounded before allocation and charged before adoption.
// Shared provider configuration/cache retain their existing owners.
struct CredentialWitness {
    credential: Zeroizing<Vec<u8>>,
    context: RequestSecurityContext,
    principal: AuthorizedPrincipal,
    authorizer: SharedAuthorizer,
    epoch: [u8; 32],
    transport: Option<TransportWitness>,
    _owner: MemoryReservation,
}

pub(super) struct ExpectedAuthentication {
    pub(super) principal: AuthorizedPrincipal,
    pub(super) epoch: [u8; 32],
    pub(super) transport: Option<cognivium_transport_tls::TransportDataIdentity>,
    pub(super) origin: Instant,
    pub(super) now_ms: u64,
}

pub(super) fn authorize_expected_data_query(
    db: &Database,
    authorizer: SharedAuthorizer,
    credential: &[u8],
    context: RequestSecurityContext,
    deadline: Deadline,
    transport: Option<DataQueryTransport>,
    expected: ExpectedAuthentication,
) -> crate::Result<SecurityQueryPrincipal> {
    authorize_data_query_inner(
        db,
        authorizer,
        credential,
        context,
        deadline,
        transport,
        Some(expected),
    )
}
impl fmt::Debug for CredentialWitness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialWitness([REDACTED])")
    }
}
impl QueryIdentityVerifier for CredentialWitness {
    fn verify(&self, deadline: Deadline) -> crate::Result<()> {
        check_deadline(deadline)?;
        if self.authorizer.query_identity_epoch() != Some(self.epoch) {
            return Err(Error::Forbidden);
        }
        // Revalidate actual expiry and all original credential constraints. A
        // generation comparison alone cannot enforce token or API-key expiry.
        let mut principal = self
            .authorizer
            .authorize(&self.credential, &self.context, current_time_millis())
            .map_err(|_| Error::Forbidden)?;
        if !principal.permits(self.context.action) || !principal.permits(Action::ResourceRead) {
            return Err(Error::Forbidden);
        }
        if let Some(transport) = &self.transport {
            transport.verify(&principal, self.context.action, deadline)?;
            principal = principal.bind_transport(transport.session());
        }
        check_deadline(deadline)?;
        if principal != self.principal || self.authorizer.query_identity_epoch() != Some(self.epoch)
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }
}

/// Authenticates an original credential and issues a native data principal.
/// The provider must support lifecycle fencing. The grant issues only
/// resource.read; QueryExecute and KnowledgeRead additionally require their
/// respective request capabilities.
/// This does not replace transport/session or security-source guards.
pub fn authorize_data_query(
    db: &Database,
    authorizer: SharedAuthorizer,
    credential: &[u8],
    context: RequestSecurityContext,
    deadline: Deadline,
) -> crate::Result<SecurityQueryPrincipal> {
    authorize_data_query_inner(db, authorizer, credential, context, deadline, None, None)
}

/// The transport/session must be supplied by the trusted server listener.
pub fn authorize_data_query_with_transport(
    db: &Database,
    authorizer: SharedAuthorizer,
    credential: &[u8],
    context: RequestSecurityContext,
    deadline: Deadline,
    transport: DataQueryTransport,
) -> crate::Result<SecurityQueryPrincipal> {
    authorize_data_query_inner(
        db,
        authorizer,
        credential,
        context,
        deadline,
        Some(transport),
        None,
    )
}

fn authorize_data_query_inner(
    db: &Database,
    authorizer: SharedAuthorizer,
    credential: &[u8],
    context: RequestSecurityContext,
    deadline: Deadline,
    transport: Option<DataQueryTransport>,
    expected: Option<ExpectedAuthentication>,
) -> crate::Result<SecurityQueryPrincipal> {
    check_deadline(deadline)?;
    if deadline.remaining() > Duration::from_secs(30)
        || !matches!(
            context.action,
            Action::ResourceRead | Action::QueryExecute | Action::KnowledgeRead
        )
        || context.resource_domain != context.action.resource_domain()
        || [context.purpose.as_deref(), context.workspace.as_deref()]
            .into_iter()
            .flatten()
            .any(|s| {
                s.is_empty()
                    || s.len() > MAX_CONTEXT_VALUE_BYTES
                    || !s.bytes().all(|c| {
                        c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b':' | b'-')
                    })
            })
    {
        return Err(Error::InvalidInput(
            "data identity context is invalid".into(),
        ));
    }
    cognivium_credentials::validate_bearer(credential).map_err(|_| Error::Unauthorized)?;
    // Never retain caller-controlled String capacities under a small identity
    // reservation. Only the already validated, bounded contents are adopted.
    let context = RequestSecurityContext {
        action: context.action,
        resource_domain: context.resource_domain,
        purpose: context.purpose.as_deref().map(str::to_owned),
        workspace: context.workspace.as_deref().map(str::to_owned),
    };
    let owner = db.retain_query_identity()?;
    let (origin, now_ms) = expected
        .as_ref()
        .map(|e| (e.origin, e.now_ms))
        .unwrap_or_else(|| (Instant::now(), current_time_millis()));
    let epoch = authorizer.query_identity_epoch().ok_or(Error::Forbidden)?;
    let transport = transport.map(TransportWitness::capture).transpose()?;
    let mut principal = authorizer
        .authorize(credential, &context, current_time_millis())
        .map_err(|denial| {
            if denial.reason.is_unauthorized() {
                Error::Unauthorized
            } else {
                Error::Forbidden
            }
        })?;
    check_deadline(deadline)?;
    if !principal.permits(context.action)
        || !principal.permits(Action::ResourceRead)
        || principal.tenant.len() > 256
        || principal.subject.len() > 256
        || authorizer.query_identity_epoch() != Some(epoch)
    {
        return Err(Error::Forbidden);
    }
    let mut deadline =
        tighten_expiry(deadline, principal.credential_expires_at_ms, origin, now_ms)?;
    if let Some(transport) = &transport {
        deadline = tighten_expiry(deadline, transport.expiry_ms()?, origin, now_ms)?;
        transport.verify(&principal, context.action, deadline)?;
        principal = principal.bind_transport(transport.session());
    }
    if let Some(expected) = expected
        && (principal != expected.principal
            || epoch != expected.epoch
            || transport.as_ref().map(TransportWitness::receipt) != expected.transport)
    {
        return Err(Error::Forbidden);
    }
    check_deadline(deadline)?;
    let grant = QueryIdentityGrant {
        capabilities: BTreeSet::from([Action::ResourceRead.as_str().to_owned()]),
        agent: None,
        purpose: context.purpose.as_deref().map(str::to_owned),
        workspace: context.workspace.as_deref().map(str::to_owned),
        sources: None,
        classifications: None,
        targets: None,
        expires_at: deadline,
    };
    let tenant = principal.tenant.clone();
    let subject = principal.subject.clone();
    let generation = principal.policy_generation;
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.data-query.identity.v2\0");
    hash.update(principal.context_digest());
    hash.update(&epoch);
    // A page capability must not pass to another credential for the same
    // subject, even when its policy and request context are identical.
    hash.update(blake3::hash(credential).as_bytes());
    if context.action == Action::QueryExecute {
        hash.update(b"cognivium.data-query.query-execute.v1\0");
    }
    if context.action == Action::KnowledgeRead {
        hash.update(b"cognivium.data-query.knowledge-read.v1\0");
    }
    if let Some(transport) = &transport {
        hash.update(b"cognivium.data-query.tls.v1\0");
        hash.update(transport.digest());
    }
    let digest = *hash.finalize().as_bytes();
    let verifier = Arc::new(CredentialWitness {
        credential: Zeroizing::new(credential.to_vec()),
        context,
        principal,
        authorizer,
        epoch,
        transport,
        _owner: owner,
    });
    QueryIdentityAuthority::with_verifier(verifier)
        .issue(&tenant, &subject, generation, digest, grant)
}

fn check_deadline(deadline: Deadline) -> crate::Result<()> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}

pub(super) fn tighten_expiry(
    deadline: Deadline,
    expiry_ms: Option<u64>,
    origin: Instant,
    now_ms: u64,
) -> crate::Result<Deadline> {
    let Some(expiry) = expiry_ms else {
        return Ok(deadline);
    };
    let remaining = expiry
        .checked_sub(now_ms)
        .and_then(|n| n.checked_sub(1))
        .ok_or(Error::Forbidden)?;
    let endpoint = origin
        .checked_add(Duration::from_millis(remaining))
        .ok_or(Error::Forbidden)?;
    Ok(deadline.min(Deadline::at(endpoint)))
}
