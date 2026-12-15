//! Owner-bound authenticated Resource capability for the encrypted runtime.

use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};
use cognivium_resource_api::{ManagedWriteResponse, ResourceWriteRequest};

use super::{
    AuthenticatedWriteIdentity, EncryptedDatabase, EncryptedResourceCommitReceipt, Error,
    ObjectLabelMetadata, ObjectLabelTarget, QueryIdentityVerifier, Result, SecurityQueryPrincipal,
    instance, resources,
};
pub(in crate::engine) mod control;
use crate::model::DeleteRequest;

const MAXIMUM_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const CAPABILITY_OWNER_BYTES: usize = 64 * 1024;

/// A request-scoped, live identity capability bound to one encrypted database
/// owner. It cannot be serialized, cloned, or reused after authenticated reopen.
pub struct EncryptedResourceWriteCapability {
    principal: SecurityQueryPrincipal,
    deadline: Deadline,
    instance: Arc<instance::DatabaseInstance>,
    memory: SharedMemoryBudget,
    control: Option<Arc<super::EncryptedObjectSecurityAnchorControl>>,
    _owner: MemoryReservation,
}

pub(in crate::engine) struct PreparedEncryptedResourceUpsert {
    pub(in crate::engine) request: ResourceWriteRequest,
    pub(in crate::engine) idempotency_key: String,
    pub(in crate::engine) request_digest: String,
    _owner: MemoryReservation,
}

pub(in crate::engine) struct PreparedEncryptedResourceDelete {
    pub(in crate::engine) id: String,
    pub(in crate::engine) request: DeleteRequest,
    pub(in crate::engine) idempotency_key: String,
    pub(in crate::engine) request_digest: String,
    _owner: MemoryReservation,
}

pub(in crate::engine) struct PreparedEncryptedResourceReceiptBinding {
    pub(in crate::engine) requested_id: Option<String>,
    pub(in crate::engine) requested_kind: cognivium_policy::ObjectKind,
    pub(in crate::engine) idempotency_key: String,
    pub(in crate::engine) request_digest: String,
}

impl std::fmt::Debug for EncryptedResourceWriteCapability {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedResourceWriteCapability")
            .field("identity_generation", &self.principal.identity_generation())
            .finish_non_exhaustive()
    }
}

impl EncryptedResourceWriteCapability {
    pub(in crate::engine) fn new(
        principal: SecurityQueryPrincipal,
        instance: Arc<instance::DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        principal.require_resource_write()?;
        let deadline = principal
            .expires_at()
            .min(Deadline::after(Duration::from_secs(30)));
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let owner = memory
            .reserve(CAPABILITY_OWNER_BYTES)
            .map_err(|_| Error::Backpressure {
                code: "WRITE_IDENTITY_BUDGET".into(),
                message: "encrypted write identity memory unavailable".into(),
            })?;
        let capability = Self {
            principal,
            deadline,
            instance,
            memory: memory.clone(),
            control: None,
            _owner: owner,
        };
        capability.verify(capability.deadline)?;
        Ok(capability)
    }

    pub(in crate::engine) fn with_control(
        mut self,
        control: Arc<super::EncryptedObjectSecurityAnchorControl>,
    ) -> Self {
        self.control = Some(control);
        self
    }

    pub fn upsert(
        &self,
        database: &EncryptedDatabase,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        let prepared = self.prepare_upsert(idempotency_key, request)?;
        database.upsert_resource_authenticated(self, prepared)
    }

    /// Publishes or replays the same authorized Resource request and returns
    /// its exact durable Hook/Audit/Outbox observation.
    pub fn upsert_with_receipt(
        &self,
        database: &EncryptedDatabase,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
    ) -> Result<EncryptedResourceCommitReceipt> {
        let prepared = self.prepare_upsert(idempotency_key, request)?;
        database.upsert_resource_authenticated_with_receipt(self, prepared)
    }

    pub fn delete(
        &self,
        database: &EncryptedDatabase,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        let prepared = self.prepare_delete(id, idempotency_key, request)?;
        database.delete_resource_authenticated(self, prepared)
    }

    pub(in crate::engine) fn tenant(&self) -> &str {
        self.principal.tenant()
    }

    pub(in crate::engine) fn subject(&self) -> &str {
        self.principal.subject()
    }

    pub(in crate::engine) fn deadline(&self) -> Deadline {
        self.deadline
    }

    pub(in crate::engine) fn identity(&self) -> AuthenticatedWriteIdentity<'_> {
        AuthenticatedWriteIdentity {
            subject: self.principal.subject(),
            policy_generation: self.principal.identity_generation(),
            context_digest: self.principal.context_digest(),
            purpose: self.principal.purpose(),
            workspace: self.principal.workspace(),
            object_security: None,
            verifier: self,
            deadline: self.deadline,
        }
    }

    pub(in crate::engine) fn verify_owner(
        &self,
        instance: &Arc<instance::DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<()> {
        if !Arc::ptr_eq(&self.instance, instance) || !self.memory.shares_account(memory) {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_RESOURCE_CAPABILITY_DATABASE_MISMATCH".into(),
                message: "encrypted Resource capability belongs to another database owner".into(),
            });
        }
        self.verify(self.deadline)
    }

    pub(in crate::engine) fn authorize_metadata(
        &self,
        target: &ObjectLabelTarget,
        metadata: &ObjectLabelMetadata,
    ) -> Result<()> {
        self.principal.authorize_resource_write(target, metadata)
    }

    fn prepare_upsert(
        &self,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
    ) -> Result<PreparedEncryptedResourceUpsert> {
        self.verify(self.deadline)?;
        resources::validate_integration_identity(self.tenant(), idempotency_key)?;
        request.payload.validate().map_err(super::resource_error)?;
        resources::validate_resource_valid_time(&request.attributes)?;
        let (request_digest, bytes) = resources::authenticated_resource_request_digest_with_size(
            resources::AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN,
            self.tenant(),
            self.subject(),
            self.principal.identity_generation(),
            self.principal.context_digest(),
            request,
        )?;
        let owner = self.reserve_request(bytes)?;
        Ok(PreparedEncryptedResourceUpsert {
            request: request.clone(),
            idempotency_key: idempotency_key.to_owned(),
            request_digest,
            _owner: owner,
        })
    }

    fn prepare_delete(
        &self,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<PreparedEncryptedResourceDelete> {
        self.verify(self.deadline)?;
        resources::validate_integration_identity(self.tenant(), idempotency_key)?;
        let (request_digest, bytes) = resources::authenticated_resource_request_digest_with_size(
            resources::AUTHENTICATED_RESOURCE_DELETE_DIGEST_DOMAIN,
            self.tenant(),
            self.subject(),
            self.principal.identity_generation(),
            self.principal.context_digest(),
            &(id, request),
        )?;
        let owner = self.reserve_request(bytes)?;
        Ok(PreparedEncryptedResourceDelete {
            id: id.to_owned(),
            request: request.clone(),
            idempotency_key: idempotency_key.to_owned(),
            request_digest,
            _owner: owner,
        })
    }

    fn reserve_request(&self, bytes: usize) -> Result<MemoryReservation> {
        if bytes == 0 || bytes > MAXIMUM_REQUEST_BYTES {
            return Err(Error::InvalidInput(
                "authenticated Resource request exceeds 4 MiB".into(),
            ));
        }
        self.memory.reserve(bytes).map_err(|_| Error::Backpressure {
            code: "RESOURCE_WRITE_MEMORY".into(),
            message: "authenticated Resource request memory unavailable".into(),
        })
    }
}

impl PreparedEncryptedResourceUpsert {
    pub(in crate::engine) fn receipt_binding(&self) -> PreparedEncryptedResourceReceiptBinding {
        PreparedEncryptedResourceReceiptBinding {
            requested_id: self.request.id.clone(),
            requested_kind: ObjectLabelTarget::for_resource("receipt", &self.request.payload).kind,
            idempotency_key: self.idempotency_key.clone(),
            request_digest: self.request_digest.clone(),
        }
    }
}

impl QueryIdentityVerifier for EncryptedResourceWriteCapability {
    fn verify(&self, deadline: Deadline) -> Result<()> {
        let deadline = deadline.min(self.deadline);
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.principal.check()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
}
