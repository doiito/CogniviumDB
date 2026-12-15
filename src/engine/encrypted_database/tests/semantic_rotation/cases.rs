//! Actual private native producers and their committed prerequisites.
use super::*;
use crate::engine::encrypted_index_commit::CommitFault;
use crate::model::{
    OntologyActivationRequest, OntologyRegistrationRequest, ProjectionSetActivationRequest,
    ProjectionSetBuildRequest, ProjectionSetRegistrationRequest, SemanticDocumentWriteRequest,
    ShapeSetActivationRequest, ShapeSetRegistrationRequest,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine::encrypted_database) enum Kind {
    Context,
    ShapeRegister,
    ShapeActivate,
    OntologyRegister,
    OntologyActivate,
    ProjectionRegister,
    ProjectionBuild,
    EmptyBuild,
    FailedBuild,
    ProjectionActivate,
    Document,
    DocumentUpdate,
}
impl Kind {
    pub(in crate::engine::encrypted_database) const ALL: [Self; 12] = [
        Self::Context,
        Self::ShapeRegister,
        Self::ShapeActivate,
        Self::OntologyRegister,
        Self::OntologyActivate,
        Self::ProjectionRegister,
        Self::ProjectionBuild,
        Self::EmptyBuild,
        Self::FailedBuild,
        Self::ProjectionActivate,
        Self::Document,
        Self::DocumentUpdate,
    ];
}

#[derive(Clone)]
pub(in crate::engine::encrypted_database) enum Case {
    Context(ContextRegistrationRequest),
    ShapeRegister(ShapeSetRegistrationRequest),
    ShapeActivate(ShapeSetActivationRequest),
    OntologyRegister(OntologyRegistrationRequest),
    OntologyActivate(OntologyActivationRequest),
    ProjectionRegister(ProjectionSetRegistrationRequest),
    ProjectionBuild(ProjectionSetBuildRequest),
    ProjectionActivate(ProjectionSetActivationRequest),
    Document(SemanticDocumentWriteRequest),
}
fn shapes() -> ShapeSetRegistrationRequest {
    ShapeSetRegistrationRequest {
        shape_set_id: "rotation-shapes".into(),
        document: serde_json::json!({"shapes": [{"shape_id": "person", "target": "entity", "properties": [
            {"path": "name", "min_count": 1, "max_count": 1, "datatype": "string"}]}]}),
        actor: "rotation-admin".into(),
        deadline_ms: 5_000,
    }
}
fn ontology() -> OntologyRegistrationRequest {
    OntologyRegistrationRequest {
        ontology_id: "rotation-ontology".into(),
        document: serde_json::json!({"axioms": [{"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"}]}),
        actor: "rotation-admin".into(),
        deadline_ms: 5_000,
    }
}
fn projection(failed: bool) -> ProjectionSetRegistrationRequest {
    ProjectionSetRegistrationRequest {
        projection_set_id: "rotation-projection".into(),
        document: serde_json::json!({"rules": [{"rule_id": "person", "target_type": "urn:type:Person", "target_kind": "entity", "fields": [{
            "source": if failed { "urn:missing" } else { "@id" }, "target": "id", "datatype": "iri", "cardinality": "one", "required": true
        }]}]}),
        actor: "rotation-admin".into(),
        deadline_ms: 5_000,
    }
}
fn document(context_hash: String) -> SemanticDocumentWriteRequest {
    SemanticDocumentWriteRequest {
        id: Some("rotation-document".into()),
        context_hash,
        document: serde_json::json!({"@id": "urn:rotation:person", "@type": "urn:type:Person", "name": "Original"}),
        ontology_id: None,
        projection_set_id: None,
        expected_version: None,
        deadline_ms: 5_000,
    }
}
pub(super) fn build() -> ProjectionSetBuildRequest {
    ProjectionSetBuildRequest {
        generation: 1,
        actor: "rotation-admin".into(),
        deadline_ms: 5_000,
    }
}

impl Case {
    pub(super) fn request_deadline_ms(&self) -> u64 {
        match self {
            Self::Context(request) => request.deadline_ms,
            Self::ShapeRegister(request) => request.deadline_ms,
            Self::ShapeActivate(request) => request.deadline_ms,
            Self::OntologyRegister(request) => request.deadline_ms,
            Self::OntologyActivate(request) => request.deadline_ms,
            Self::ProjectionRegister(request) => request.deadline_ms,
            Self::ProjectionBuild(request) => request.deadline_ms,
            Self::ProjectionActivate(request) => request.deadline_ms,
            Self::Document(request) => request.deadline_ms,
        }
    }

    pub(super) fn setup(f: &Fixture, kind: Kind) -> Self {
        Self::setup_database(&f.db, kind)
    }

    pub(in crate::engine::encrypted_database) fn setup_database(
        db: &EncryptedDatabase,
        kind: Kind,
    ) -> Self {
        match kind {
            Kind::Context => Self::Context(context()),
            Kind::ShapeRegister => Self::ShapeRegister(shapes()),
            Kind::ShapeActivate => {
                db.runtime
                    .register_shape_set("tenant-a", "seed-shapes", &shapes())
                    .unwrap();
                Self::ShapeActivate(ShapeSetActivationRequest {
                    generation: 1,
                    expected_active_generation: None,
                    actor: "rotation-admin".into(),
                    deadline_ms: 5_000,
                })
            }
            Kind::OntologyRegister => Self::OntologyRegister(ontology()),
            Kind::OntologyActivate => {
                db.runtime
                    .register_ontology("tenant-a", "seed-ontology", &ontology())
                    .unwrap();
                Self::OntologyActivate(OntologyActivationRequest {
                    generation: 1,
                    expected_active_generation: None,
                    actor: "rotation-admin".into(),
                    deadline_ms: 5_000,
                })
            }
            Kind::ProjectionRegister => Self::ProjectionRegister(projection(false)),
            Kind::ProjectionBuild
            | Kind::EmptyBuild
            | Kind::FailedBuild
            | Kind::ProjectionActivate => {
                db.runtime
                    .register_projection_set(
                        "tenant-a",
                        "seed-projection",
                        &projection(kind == Kind::FailedBuild),
                    )
                    .unwrap();
                if kind != Kind::EmptyBuild {
                    let hash = db
                        .runtime
                        .register_context("tenant-a", "seed-context", &context())
                        .unwrap()
                        .resource_id;
                    db.runtime
                        .upsert_semantic_document("tenant-a", "seed-document", &document(hash))
                        .unwrap();
                }
                if kind == Kind::ProjectionActivate {
                    db.runtime
                        .build_projection_set(
                            "tenant-a",
                            "rotation-projection",
                            "seed-build",
                            &build(),
                        )
                        .unwrap();
                    Self::ProjectionActivate(ProjectionSetActivationRequest {
                        generation: 1,
                        expected_active_generation: None,
                        actor: "rotation-admin".into(),
                        deadline_ms: 5_000,
                    })
                } else {
                    Self::ProjectionBuild(build())
                }
            }
            Kind::Document | Kind::DocumentUpdate => {
                let hash = db
                    .runtime
                    .register_context("tenant-a", "seed-context", &context())
                    .unwrap()
                    .resource_id;
                let mut request = document(hash);
                if kind == Kind::DocumentUpdate {
                    db.runtime
                        .upsert_semantic_document("tenant-a", "seed-document", &request)
                        .unwrap();
                    request.expected_version = Some(1);
                    request.document["name"] = serde_json::json!("Updated");
                }
                Self::Document(request)
            }
        }
    }

    pub(in crate::engine::encrypted_database) fn execute(
        &self,
        db: &EncryptedDatabase,
        key: &str,
    ) -> Result<(u64, bool)> {
        let response = match self {
            Self::Context(request) => db.runtime.register_context("tenant-a", key, request),
            Self::ShapeRegister(request) => db.runtime.register_shape_set("tenant-a", key, request),
            Self::ShapeActivate(request) => {
                db.runtime
                    .activate_shape_set("tenant-a", "rotation-shapes", key, request)
            }
            Self::OntologyRegister(request) => {
                db.runtime.register_ontology("tenant-a", key, request)
            }
            Self::OntologyActivate(request) => {
                db.runtime
                    .activate_ontology("tenant-a", "rotation-ontology", key, request)
            }
            Self::ProjectionRegister(request) => {
                db.runtime.register_projection_set("tenant-a", key, request)
            }
            Self::ProjectionBuild(request) => {
                db.runtime
                    .build_projection_set("tenant-a", "rotation-projection", key, request)
            }
            Self::ProjectionActivate(request) => {
                db.runtime
                    .activate_projection_set("tenant-a", "rotation-projection", key, request)
            }
            Self::Document(request) => {
                return db
                    .runtime
                    .upsert_semantic_document("tenant-a", key, request)
                    .map(|response| (response.commit_seq, response.idempotent_replay));
            }
        }?;
        Ok((response.commit_seq, response.idempotent_replay))
    }

    pub(super) fn execute_fault(
        &self,
        db: &EncryptedDatabase,
        key: &str,
        fault: CommitFault,
    ) -> Result<(u64, bool)> {
        let response = match self {
            Self::Context(request) => db
                .runtime
                .register_context_with_fault("tenant-a", key, request, fault),
            Self::ShapeRegister(request) => db
                .runtime
                .register_shape_set_with_fault("tenant-a", key, request, fault),
            Self::ShapeActivate(request) => db.runtime.activate_shape_set_with_fault(
                "tenant-a",
                "rotation-shapes",
                key,
                request,
                fault,
            ),
            Self::OntologyRegister(request) => db
                .runtime
                .register_ontology_with_fault("tenant-a", key, request, fault),
            Self::OntologyActivate(request) => db.runtime.activate_ontology_with_fault(
                "tenant-a",
                "rotation-ontology",
                key,
                request,
                fault,
            ),
            Self::ProjectionRegister(request) => db
                .runtime
                .register_projection_set_with_fault("tenant-a", key, request, fault),
            Self::ProjectionBuild(request) => db.runtime.build_projection_set_with_fault(
                "tenant-a",
                "rotation-projection",
                key,
                request,
                fault,
            ),
            Self::ProjectionActivate(request) => db.runtime.activate_projection_set_with_fault(
                "tenant-a",
                "rotation-projection",
                key,
                request,
                fault,
            ),
            Self::Document(request) => {
                return db
                    .runtime
                    .upsert_semantic_document_with_fault("tenant-a", key, request, fault)
                    .map(|response| (response.commit_seq, response.idempotent_replay));
            }
        }?;
        Ok((response.commit_seq, response.idempotent_replay))
    }
}
