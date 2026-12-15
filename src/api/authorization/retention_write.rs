//! Live, paid administrative witness retained to the original pre-WAL boundary.
use super::*;
use crate::{EncryptedDatabase, QueryIdentityVerifier, RetentionManageScope};
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_transport_tls::TransportDataIdentity;
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

struct RetentionTransport {
    controller: Arc<ReloadableTls>,
    session: TransportSession,
    receipt: TransportDataIdentity,
}

pub(in crate::api) struct RetentionAuthorization {
    credential: Zeroizing<Vec<u8>>,
    context: RequestSecurityContext,
    principal: AuthorizedPrincipal,
    scope: RetentionManageScope,
    authorizer: SharedAuthorizer,
    epoch: [u8; 32],
    transport: Option<RetentionTransport>,
    database_id: [u8; 16],
    started: Instant,
    expiry: Deadline,
    _owner: MemoryReservation,
}
impl fmt::Debug for RetentionAuthorization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RetentionAuthorization([REDACTED])")
    }
}
impl RetentionAuthorization {
    pub(in crate::api) fn capture(
        parts: &mut Parts,
        db: &EncryptedDatabase,
        authorizer: &SharedAuthorizer,
        transport: Option<&Arc<ReloadableTls>>,
    ) -> Result<Self, ApiError> {
        let started = Instant::now();
        let now = current_time_millis();
        let epoch = authorizer.query_identity_epoch();
        let tls = transport.map(|t| t.data_identity_receipt());
        let principal = extract_authorized_request(
            parts,
            authorizer,
            transport,
            Action::RetentionManage,
            "authorization",
        )?;
        let unavailable =
            || AuthorizationDenial::new(DenialReason::ProviderUnavailable).into_api_error();
        let epoch = epoch.ok_or_else(unavailable)?;
        if authorizer.query_identity_epoch() != Some(epoch) {
            return Err(unavailable());
        }
        if principal.tenant() != "system"
            || !principal.permits(Action::RetentionManage)
            || principal.subject().is_empty()
            || principal.subject().len() > 128
            || principal.subject().trim() != principal.subject()
            || principal.subject().bytes().any(|b| b.is_ascii_control())
            || principal.policy_generation() == 0
        {
            return Err(Error::Forbidden.into());
        }
        let credential =
            bearer(&parts.headers, "authorization").map_err(AuthorizationDenial::into_api_error)?;
        let bytes = 8192usize
            .checked_add(credential.len())
            .and_then(|n| n.checked_add(principal.subject().len().checked_mul(4)?))
            .and_then(|n| n.checked_add(principal.tenant().len().checked_mul(4)?))
            .ok_or(Error::Forbidden)?;
        let owner = db.reserve_retention_http(bytes)?;
        let context = RequestSecurityContext::from_headers(Action::RetentionManage, &parts.headers)
            .map_err(AuthorizationDenial::into_api_error)?;
        let transport = match (transport, tls) {
            (None, None) => None,
            (Some(controller), Some(Some(receipt)))
                if controller.data_identity_receipt() == Some(receipt) =>
            {
                let session = parts
                    .extensions
                    .get::<TransportSession>()
                    .cloned()
                    .ok_or_else(unavailable)?;
                Some(RetentionTransport {
                    controller: controller.clone(),
                    session,
                    receipt,
                })
            }
            _ => return Err(unavailable()),
        };
        let mut expiry = data_query::tighten_expiry(
            Deadline::unbounded(),
            principal.credential_expires_at_ms,
            started,
            now,
        )?;
        if let Some(tls) = &transport {
            let millis = tls
                .receipt
                .expires_at_unix_seconds()
                .map(|s| s.checked_mul(1000).ok_or(Error::Forbidden))
                .transpose()?;
            expiry = data_query::tighten_expiry(expiry, millis, started, now)?;
        }
        let database_id = db.retention_database_id();
        let principal = principal.bind_database(&database_id);
        let scope = RetentionManageScope::new(
            principal.subject(),
            principal.policy_generation(),
            *principal.context_digest(),
        )?;
        let result = Self {
            credential: Zeroizing::new(credential.to_vec()),
            context,
            principal,
            scope,
            authorizer: authorizer.clone(),
            epoch,
            transport,
            database_id,
            started,
            expiry,
            _owner: owner,
        };
        result.verify(expiry)?;
        Ok(result)
    }
    pub(in crate::api) fn started(&self) -> Instant {
        self.started
    }
    pub(in crate::api) fn deadline(&self, millis: u64) -> Deadline {
        self.expiry
            .min(Deadline::at(self.started + Duration::from_millis(millis)))
    }
    pub(in crate::api) fn scope(&self) -> &RetentionManageScope {
        &self.scope
    }
    pub(in crate::api) fn require_database(&self, db: &EncryptedDatabase) -> crate::Result<()> {
        if self.database_id != db.retention_database_id() {
            return Err(Error::Forbidden);
        }
        Ok(())
    }
}
impl QueryIdentityVerifier for RetentionAuthorization {
    fn verify(&self, deadline: Deadline) -> crate::Result<()> {
        let deadline = deadline.min(self.expiry);
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if self.authorizer.query_identity_epoch() != Some(self.epoch) {
            return Err(Error::Forbidden);
        }
        let mut principal = self
            .authorizer
            .authorize(&self.credential, &self.context, current_time_millis())
            .map_err(|_| Error::Forbidden)?;
        if principal.tenant() != "system" || !principal.permits(Action::RetentionManage) {
            return Err(Error::Forbidden);
        }
        if let Some(tls) = &self.transport {
            if tls.controller.data_identity_receipt() != Some(tls.receipt) {
                return Err(Error::Forbidden);
            }
            tls.controller
                .authorize(
                    Some(&tls.session),
                    principal.tenant(),
                    principal.subject(),
                    Action::RetentionManage.as_str(),
                )
                .map_err(|_| Error::Forbidden)?;
            if tls.controller.data_identity_receipt() != Some(tls.receipt) {
                return Err(Error::Forbidden);
            }
            principal = principal.bind_transport(&tls.session);
        }
        principal = principal.bind_database(&self.database_id);
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if principal != self.principal || self.authorizer.query_identity_epoch() != Some(self.epoch)
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }
}
