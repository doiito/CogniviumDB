//! Public typed writes backed by the encrypted semantic transaction owner.
use super::EncryptedDatabase;
use crate::Result;
use crate::engine::encrypted_index_commit::CommitFault;
use crate::model::{
    ContextRegistrationRequest, ManagementResponse, OntologyActivationRequest,
    OntologyRegistrationRequest, ProjectionSetActivationRequest, ProjectionSetBuildRequest,
    ProjectionSetRegistrationRequest, SemanticDocumentWriteRequest, ShapeSetActivationRequest,
    ShapeSetRegistrationRequest,
};
use cognivium_resource_api::ManagedWriteResponse;
use std::time::Instant;

pub(crate) enum EncryptedSemanticWrite {
    RegisterContext(ContextRegistrationRequest),
    RegisterShapeSet(ShapeSetRegistrationRequest),
    ActivateShapeSet(String, ShapeSetActivationRequest),
    RegisterOntology(OntologyRegistrationRequest),
    ActivateOntology(String, OntologyActivationRequest),
    RegisterProjectionSet(ProjectionSetRegistrationRequest),
    BuildProjectionSet(String, ProjectionSetBuildRequest),
    ActivateProjectionSet(String, ProjectionSetActivationRequest),
    UpsertSemanticDocument(SemanticDocumentWriteRequest),
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub(crate) enum SemanticWriteReceipt {
    Management(ManagementResponse),
    Document(ManagedWriteResponse),
}

impl EncryptedSemanticWrite {
    pub(crate) fn deadline_ms(&self) -> u64 {
        match self {
            Self::RegisterContext(r) => r.deadline_ms,
            Self::RegisterShapeSet(r) => r.deadline_ms,
            Self::ActivateShapeSet(_, r) => r.deadline_ms,
            Self::RegisterOntology(r) => r.deadline_ms,
            Self::ActivateOntology(_, r) => r.deadline_ms,
            Self::RegisterProjectionSet(r) => r.deadline_ms,
            Self::BuildProjectionSet(_, r) => r.deadline_ms,
            Self::ActivateProjectionSet(_, r) => r.deadline_ms,
            Self::UpsertSemanticDocument(r) => r.deadline_ms,
        }
    }

    pub(crate) fn path_bytes(&self) -> usize {
        match self {
            Self::ActivateShapeSet(id, _)
            | Self::ActivateOntology(id, _)
            | Self::BuildProjectionSet(id, _)
            | Self::ActivateProjectionSet(id, _) => id.capacity(),
            _ => 0,
        }
    }

    pub(crate) fn commit(
        self,
        db: &EncryptedDatabase,
        tenant: &str,
        key: &str,
        started: Instant,
    ) -> Result<SemanticWriteReceipt> {
        let runtime = &db.runtime;
        let fault = CommitFault::None;
        match self {
            Self::RegisterContext(r) => runtime
                .register_context_using(tenant, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::RegisterShapeSet(r) => runtime
                .register_shape_set_using(tenant, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::ActivateShapeSet(id, r) => runtime
                .activate_shape_set_using(tenant, &id, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::RegisterOntology(r) => runtime
                .register_ontology_using(tenant, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::ActivateOntology(id, r) => runtime
                .activate_ontology_using(tenant, &id, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::RegisterProjectionSet(r) => runtime
                .register_projection_set_using(tenant, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::BuildProjectionSet(id, r) => runtime
                .build_projection_set_using(tenant, &id, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::ActivateProjectionSet(id, r) => runtime
                .activate_projection_set_using(tenant, &id, key, &r, fault, started)
                .map(SemanticWriteReceipt::Management),
            Self::UpsertSemanticDocument(r) => runtime
                .upsert_semantic_document_using(tenant, key, &r, fault, started)
                .map(SemanticWriteReceipt::Document),
        }
    }
}

impl EncryptedDatabase {
    pub(crate) fn reserve_semantic_http(
        &self,
        bytes: usize,
    ) -> Result<cognivium_common::MemoryReservation> {
        self.resources
            .resource_governor
            .retained_memory()
            .reserve(bytes)
            .map_err(|_| crate::Error::Backpressure {
                code: "SEMANTIC_HTTP_MEMORY".into(),
                message: "encrypted semantic HTTP input memory unavailable".into(),
            })
    }

    pub(crate) fn encode_schema_list(
        &self,
        kind: crate::engine::SchemaKind,
        tenant: &str,
        deadline: cognivium_common::Deadline,
    ) -> Result<bytes::Bytes> {
        self.runtime.encode_schema_list(
            kind,
            tenant,
            deadline,
            self.resources.resource_governor.retained_memory(),
            &self.resources.query_wire_memory,
        )
    }

    pub(crate) fn export_semantic_document(
        &self,
        tenant: &str,
        id: &str,
        request: &crate::model::SemanticExportRequest,
        deadline: cognivium_common::Deadline,
    ) -> Result<crate::model::SemanticDocumentExport<bytes::Bytes>> {
        self.runtime.export_semantic_document(
            tenant,
            id,
            request,
            deadline,
            self.resources.resource_governor.retained_memory(),
            &self.resources.query_wire_memory,
        )
    }

    pub(crate) fn encode_semantic_document(
        &self,
        tenant: &str,
        id: &str,
        snapshot: Option<u64>,
        deadline: cognivium_common::Deadline,
    ) -> Result<bytes::Bytes> {
        self.runtime.encode_semantic_document(
            tenant,
            id,
            snapshot,
            deadline,
            self.resources.resource_governor.retained_memory(),
            &self.resources.query_wire_memory,
        )
    }

    pub fn register_context(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .register_context(tenant, idempotency_key, request)
    }

    pub fn register_shape_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .register_shape_set(tenant, idempotency_key, request)
    }

    pub fn activate_shape_set(
        &self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .activate_shape_set(tenant, shape_set_id, idempotency_key, request)
    }

    pub fn register_ontology(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .register_ontology(tenant, idempotency_key, request)
    }

    pub fn activate_ontology(
        &self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .activate_ontology(tenant, ontology_id, idempotency_key, request)
    }

    pub fn register_projection_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .register_projection_set(tenant, idempotency_key, request)
    }

    pub fn build_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetBuildRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .build_projection_set(tenant, projection_set_id, idempotency_key, request)
    }

    pub fn activate_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .activate_projection_set(tenant, projection_set_id, idempotency_key, request)
    }

    pub fn upsert_semantic_document(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &SemanticDocumentWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.runtime
            .upsert_semantic_document(tenant, idempotency_key, request)
    }
}
