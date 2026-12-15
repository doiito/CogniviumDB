//! Original HTTP writer identity retained through the final pre-WAL boundary.
use super::*;
use crate::engine::{AuthenticatedWriteIdentity, Database};
use crate::model::{DeleteRequest, ManagedWriteResponse, ResourceWriteRequest};
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_transport_tls::{ReloadableTls, TransportDataIdentity};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

struct WriteTransport {
    controller: Arc<ReloadableTls>,
    session: TransportSession,
    receipt: TransportDataIdentity,
}

impl WriteTransport {
    fn expiry_ms(&self) -> crate::Result<Option<u64>> {
        self.receipt
            .expires_at_unix_seconds()
            .map(|seconds| seconds.checked_mul(1_000).ok_or(Error::Forbidden))
            .transpose()
    }

    fn verify(&self, principal: &AuthorizedPrincipal, deadline: Deadline) -> crate::Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if self.controller.data_identity_receipt() != Some(self.receipt) {
            return Err(Error::Forbidden);
        }
        self.controller
            .authorize(
                Some(&self.session),
                principal.tenant(),
                principal.subject(),
                Action::ResourceWrite.as_str(),
            )
            .map_err(|_| Error::Forbidden)?;
        if self.controller.data_identity_receipt() != Some(self.receipt) {
            return Err(Error::Forbidden);
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
}

struct WriteWitness {
    credential: Zeroizing<Vec<u8>>,
    context: RequestSecurityContext,
    principal: AuthorizedPrincipal,
    authorizer: SharedAuthorizer,
    epoch: [u8; 32],
    transport: Option<WriteTransport>,
    _owner: MemoryReservation,
}

impl WriteWitness {
    fn verify(&self, deadline: Deadline) -> crate::Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if self.authorizer.query_identity_epoch() != Some(self.epoch) {
            return Err(Error::Forbidden);
        }
        let mut principal = self
            .authorizer
            .authorize(&self.credential, &self.context, current_time_millis())
            .map_err(|_| Error::Forbidden)?;
        if !principal.permits(Action::ResourceWrite) {
            return Err(Error::Forbidden);
        }
        if let Some(transport) = &self.transport {
            transport.verify(&principal, deadline)?;
            principal = principal.bind_transport(&transport.session);
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if principal != self.principal || self.authorizer.query_identity_epoch() != Some(self.epoch)
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }
}

pub struct AuthenticatedResourceWrite {
    principal: AuthorizedPrincipal,
    witness: WriteWitness,
    deadline: Deadline,
    object_security: Option<Arc<crate::ObjectSecurityAnchorControl>>,
}

impl fmt::Debug for AuthenticatedResourceWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ResourceWrite([REDACTED])")
    }
}

impl AuthenticatedResourceWrite {
    pub fn authorize(
        db: &Database,
        authorizer: SharedAuthorizer,
        object_security: Arc<crate::ObjectSecurityAnchorControl>,
        tenant: &str,
        credential: &[u8],
        purpose: Option<&str>,
        workspace: Option<&str>,
    ) -> crate::Result<Self> {
        let origin = Instant::now();
        let now_ms = current_time_millis();
        let deadline = Deadline::after(Duration::from_secs(30));
        let epoch = authorizer
            .query_identity_epoch()
            .ok_or_else(provider_unavailable)?;
        authorizer.observe(AuthorizationObservation::Attempt);
        let context =
            match RequestSecurityContext::for_action(Action::ResourceWrite, purpose, workspace) {
                Ok(context) => context,
                Err(denial) => {
                    authorizer.observe(AuthorizationObservation::Denied(denial.reason));
                    return Err(denial_error(denial));
                }
            };
        if cognivium_credentials::validate_bearer(credential).is_err() {
            let denial = AuthorizationDenial::new(DenialReason::InvalidCredential);
            authorizer.observe(AuthorizationObservation::Denied(denial.reason));
            return Err(Error::Unauthorized);
        }
        let principal = match authorizer.authorize(credential, &context, now_ms) {
            Ok(principal)
                if principal.permits(Action::ResourceWrite) && principal.tenant() == tenant =>
            {
                authorizer.observe(AuthorizationObservation::Authorized);
                principal
            }
            Ok(_) => {
                let denial = AuthorizationDenial::new(DenialReason::ConstraintDenied);
                authorizer.observe(AuthorizationObservation::Denied(denial.reason));
                return Err(denial_error(denial));
            }
            Err(denial) => {
                authorizer.observe(AuthorizationObservation::Denied(denial.reason));
                return Err(denial_error(denial));
            }
        };
        if authorizer.query_identity_epoch() != Some(epoch) {
            return Err(provider_unavailable());
        }
        let owner = db.retain_write_identity()?;
        let deadline = data_query::tighten_expiry(
            deadline,
            principal.credential_expires_at_ms,
            origin,
            now_ms,
        )?;
        let witness = WriteWitness {
            credential: Zeroizing::new(credential.to_vec()),
            context,
            principal: principal.clone(),
            authorizer,
            epoch,
            transport: None,
            _owner: owner,
        };
        witness.verify(deadline)?;
        Ok(Self {
            principal,
            witness,
            deadline,
            object_security: Some(object_security),
        })
    }

    pub fn upsert(
        &self,
        db: &Database,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
    ) -> crate::Result<ManagedWriteResponse> {
        db.upsert_resource_authenticated(self.tenant(), idempotency_key, request, self.identity())
    }

    pub fn delete(
        &self,
        db: &Database,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> crate::Result<ManagedWriteResponse> {
        db.delete_resource_authenticated(
            self.tenant(),
            id,
            idempotency_key,
            request,
            self.identity(),
        )
    }

    fn identity(&self) -> AuthenticatedWriteIdentity<'_> {
        AuthenticatedWriteIdentity {
            subject: self.subject(),
            policy_generation: self.policy_generation(),
            context_digest: self.context_digest(),
            purpose: self.purpose(),
            workspace: self.workspace(),
            object_security: self.object_security.as_ref(),
            verifier: self,
            deadline: self.deadline(),
        }
    }

    pub(crate) fn tenant(&self) -> &str {
        self.principal.tenant()
    }
    pub(crate) fn subject(&self) -> &str {
        self.principal.subject()
    }
    pub(crate) fn policy_generation(&self) -> u64 {
        self.principal.policy_generation()
    }
    pub(crate) fn context_digest(&self) -> &[u8; 32] {
        self.principal.context_digest()
    }
    pub(crate) fn purpose(&self) -> Option<&str> {
        self.witness.context.purpose.as_deref()
    }
    pub(crate) fn workspace(&self) -> Option<&str> {
        self.witness.context.workspace.as_deref()
    }
    pub(crate) fn deadline(&self) -> Deadline {
        self.deadline
    }
}

impl crate::QueryIdentityVerifier for AuthenticatedResourceWrite {
    fn verify(&self, deadline: Deadline) -> crate::Result<()> {
        self.witness.verify(deadline.min(self.deadline))
    }
}

impl FromRequestParts<AppState> for AuthenticatedResourceWrite {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        let origin = Instant::now();
        let now_ms = current_time_millis();
        let deadline = Deadline::after(Duration::from_secs(30));
        let epoch = state.authorizer.query_identity_epoch();
        let tls = state
            .transport
            .as_ref()
            .map(|controller| controller.data_identity_receipt());
        // Preserve the coarse pre-body action and its original denial metrics.
        let principal = extract_authorized(parts, state, Action::ResourceWrite).await?;
        let unavailable =
            || AuthorizationDenial::new(DenialReason::ProviderUnavailable).into_api_error();
        let epoch = epoch.ok_or_else(unavailable)?;
        if state.authorizer.query_identity_epoch() != Some(epoch) {
            return Err(unavailable());
        }
        let transport = match (&state.transport, tls) {
            (None, None) => None,
            (Some(controller), Some(Some(receipt))) => {
                if controller.data_identity_receipt() != Some(receipt) {
                    return Err(unavailable());
                }
                let session = parts
                    .extensions
                    .get::<TransportSession>()
                    .cloned()
                    .ok_or_else(unavailable)?;
                Some(WriteTransport {
                    controller: controller.clone(),
                    session,
                    receipt,
                })
            }
            _ => return Err(unavailable()),
        };
        let context = RequestSecurityContext::from_headers(Action::ResourceWrite, &parts.headers)
            .map_err(AuthorizationDenial::into_api_error)?;
        let credential =
            bearer(&parts.headers, "authorization").map_err(AuthorizationDenial::into_api_error)?;
        let owner = state.db.retain_write_identity()?;
        let mut deadline = data_query::tighten_expiry(
            deadline,
            principal.credential_expires_at_ms,
            origin,
            now_ms,
        )?;
        if let Some(transport) = &transport {
            deadline =
                data_query::tighten_expiry(deadline, transport.expiry_ms()?, origin, now_ms)?;
        }
        let witness = WriteWitness {
            credential: Zeroizing::new(credential.to_vec()),
            context,
            principal: principal.clone(),
            authorizer: state.authorizer.clone(),
            epoch,
            transport,
            _owner: owner,
        };
        witness.verify(deadline)?;
        Ok(Self {
            principal,
            witness,
            deadline,
            object_security: state.object_security.clone(),
        })
    }
}

pub(crate) type ResourceWrite = AuthenticatedResourceWrite;

fn provider_unavailable() -> Error {
    Error::Backpressure {
        code: "AUTHORIZATION_PROVIDER_UNAVAILABLE".to_owned(),
        message: "authorization provider is unavailable".to_owned(),
    }
}

fn denial_error(denial: AuthorizationDenial) -> Error {
    match denial.reason {
        DenialReason::MissingCredential | DenialReason::InvalidCredential => Error::Unauthorized,
        DenialReason::ProviderUnavailable => provider_unavailable(),
        _ => Error::Forbidden,
    }
}
