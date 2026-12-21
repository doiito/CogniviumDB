use std::sync::Arc;

use cognivium_common::{Result as StableResult, StableError};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, FiniteF64, TypedColumnProjector, TypedColumnValue, TypedField,
    TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey, TypedValueKind,
};

use super::format::{StoredObject, object_key_max_bytes};
use crate::model::{Claim, ClaimStatus, ResourceObject, ResourcePayload, TypedValue};

const RESOURCE_PROJECTOR: TypedProjectorKey = TypedProjectorKey::new(1, 1);
const CLAIM_PROJECTOR: TypedProjectorKey = TypedProjectorKey::new(2, 1);
pub(in crate::engine) const RESOURCE_SCHEMA_ID: u32 = 1;
pub(in crate::engine) const CLAIM_SCHEMA_ID: u32 = 2;
pub(in crate::engine) const TENANT_FIELD_ID: u32 = 1;
const PROJECTION_GENERATION: u64 = 1;
const MAX_IDENTIFIER: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct AuthorityCandidateKeySpace {
    pub max_resource_id_bytes: usize,
}

pub(in crate::engine) const fn authority_candidate_key_space(
    schema_id: u32,
    schema_version: u16,
) -> Option<AuthorityCandidateKeySpace> {
    let max_resource_id_bytes = match (schema_id, schema_version) {
        (RESOURCE_SCHEMA_ID, 1) => object_key_max_bytes::<ResourceObject>(),
        (CLAIM_SCHEMA_ID, 1) => object_key_max_bytes::<Claim>(),
        _ => return None,
    };
    Some(AuthorityCandidateKeySpace {
        max_resource_id_bytes,
    })
}

pub(in crate::engine) fn register_authority_typed_columns(
    codecs: &mut ColumnCodecRegistry,
) -> StableResult<()> {
    let registry = codecs.typed_projections_mut();
    registry.register_projector(Arc::new(ResourceProjector))?;
    registry.register_projector(Arc::new(ClaimProjector))?;
    registry.register_schema(resource_schema()?)?;
    registry.register_schema(claim_schema()?)
}

fn field(
    field_id: u32,
    name: &str,
    kind: TypedValueKind,
    nullable: bool,
    max_value_bytes: usize,
) -> TypedField {
    TypedField {
        field_id,
        name: name.into(),
        kind,
        nullable,
        max_value_bytes,
    }
}

fn resource_schema() -> StableResult<TypedProjectionSchema> {
    TypedProjectionSchema::new(
        RESOURCE_SCHEMA_ID,
        1,
        PROJECTION_GENERATION,
        RESOURCE_PROJECTOR,
        "cognivium.object.resource.v1",
        1,
        1,
        vec![
            field(
                TENANT_FIELD_ID,
                "tenant",
                TypedValueKind::Utf8String,
                false,
                MAX_IDENTIFIER,
            ),
            field(2, "kind", TypedValueKind::Utf8String, false, 16),
            field(3, "version", TypedValueKind::UnsignedInteger, false, 8),
            field(4, "system_from", TypedValueKind::UnsignedInteger, false, 8),
            field(5, "deleted", TypedValueKind::Boolean, false, 1),
            field(
                6,
                "primary",
                TypedValueKind::Utf8String,
                false,
                MAX_IDENTIFIER,
            ),
            field(
                7,
                "secondary",
                TypedValueKind::Utf8String,
                false,
                MAX_IDENTIFIER,
            ),
            field(8, "state", TypedValueKind::Utf8String, true, MAX_IDENTIFIER),
            field(
                9,
                "retention_until",
                TypedValueKind::TimestampMillis,
                true,
                8,
            ),
            field(10, "legal_hold", TypedValueKind::Boolean, true, 1),
        ],
    )
}

fn claim_schema() -> StableResult<TypedProjectionSchema> {
    TypedProjectionSchema::new(
        CLAIM_SCHEMA_ID,
        1,
        PROJECTION_GENERATION,
        CLAIM_PROJECTOR,
        "cognivium.object.claim.v1",
        1,
        1,
        vec![
            field(
                TENANT_FIELD_ID,
                "tenant",
                TypedValueKind::Utf8String,
                false,
                MAX_IDENTIFIER,
            ),
            field(
                2,
                "subject",
                TypedValueKind::ResourceReference,
                false,
                MAX_IDENTIFIER,
            ),
            field(
                3,
                "predicate",
                TypedValueKind::Utf8String,
                false,
                MAX_IDENTIFIER,
            ),
            field(4, "object_kind", TypedValueKind::Utf8String, false, 16),
            field(
                5,
                "object_text",
                TypedValueKind::Utf8String,
                true,
                MAX_IDENTIFIER,
            ),
            field(6, "object_integer", TypedValueKind::SignedInteger, true, 8),
            field(7, "object_float", TypedValueKind::FiniteFloat, true, 8),
            field(8, "object_boolean", TypedValueKind::Boolean, true, 1),
            field(9, "status", TypedValueKind::Utf8String, false, 16),
            field(10, "valid_from", TypedValueKind::TimestampMillis, false, 8),
            field(11, "valid_to", TypedValueKind::TimestampMillis, true, 8),
            field(12, "system_from", TypedValueKind::UnsignedInteger, false, 8),
            field(13, "confidence", TypedValueKind::FiniteFloat, false, 8),
            field(
                14,
                "observation",
                TypedValueKind::ResourceReference,
                false,
                MAX_IDENTIFIER,
            ),
        ],
    )
}

#[derive(Debug)]
struct ResourceProjector;

impl TypedColumnProjector for ResourceProjector {
    fn key(&self) -> TypedProjectorKey {
        RESOURCE_PROJECTOR
    }

    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> StableResult<()> {
        let stored: StoredObject<ResourceObject> = decode(source.payload)?;
        if stored.version != 1 {
            return Err(invalid(
                "resource authority envelope version is unsupported",
            ));
        }
        let object = stored.object;
        let (kind, primary, secondary, state, retention, hold) = match object.payload {
            ResourcePayload::Resource { iri, scope, .. } => {
                ("resource", iri, scope, None, None, None)
            }
            ResourcePayload::Entity {
                canonical_id,
                entity_type,
                state,
                ..
            } => ("entity", canonical_id, entity_type, Some(state), None, None),
            ResourcePayload::Artifact {
                uri,
                mime_type,
                retention_until,
                legal_hold,
                ..
            } => (
                "artifact",
                uri,
                mime_type,
                None,
                retention_until,
                Some(legal_hold),
            ),
            ResourcePayload::Chunk {
                artifact_id,
                locator,
                ..
            } => ("chunk", artifact_id, locator, None, None, None),
        };
        output.extend([
            Some(TypedColumnValue::Utf8String(object.tenant_id)),
            Some(TypedColumnValue::Utf8String(kind.into())),
            Some(TypedColumnValue::UnsignedInteger(object.version)),
            Some(TypedColumnValue::UnsignedInteger(object.system_from)),
            Some(TypedColumnValue::Boolean(object.deleted)),
            Some(TypedColumnValue::Utf8String(primary)),
            Some(TypedColumnValue::Utf8String(secondary)),
            state.map(TypedColumnValue::Utf8String),
            retention.map(TypedColumnValue::TimestampMillis),
            hold.map(TypedColumnValue::Boolean),
        ]);
        Ok(())
    }
}

#[derive(Debug)]
struct ClaimProjector;

impl TypedColumnProjector for ClaimProjector {
    fn key(&self) -> TypedProjectorKey {
        CLAIM_PROJECTOR
    }

    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> StableResult<()> {
        let stored: StoredObject<Claim> = super::paired::decode(source.payload)
            .map_err(|_| invalid("invalid claim authority envelope"))?;
        if stored.version != 1 {
            return Err(invalid("claim authority envelope version is unsupported"));
        }
        let claim = stored.object;
        let (object_kind, object_text, object_integer, object_float, object_boolean) =
            typed_object(claim.object)?;
        output.extend([
            Some(TypedColumnValue::Utf8String(claim.tenant_id)),
            Some(TypedColumnValue::ResourceReference(claim.subject)),
            Some(TypedColumnValue::Utf8String(claim.predicate)),
            Some(TypedColumnValue::Utf8String(object_kind.into())),
            object_text.map(TypedColumnValue::Utf8String),
            object_integer.map(TypedColumnValue::SignedInteger),
            object_float.map(TypedColumnValue::FiniteFloat),
            object_boolean.map(TypedColumnValue::Boolean),
            Some(TypedColumnValue::Utf8String(status(claim.status).into())),
            Some(TypedColumnValue::TimestampMillis(claim.valid_from)),
            claim.valid_to.map(TypedColumnValue::TimestampMillis),
            Some(TypedColumnValue::UnsignedInteger(claim.system_from)),
            Some(TypedColumnValue::FiniteFloat(FiniteF64::new(f64::from(
                claim.confidence,
            ))?)),
            Some(TypedColumnValue::ResourceReference(claim.observation_id)),
        ]);
        Ok(())
    }
}

type TypedObjectParts = (
    &'static str,
    Option<String>,
    Option<i64>,
    Option<FiniteF64>,
    Option<bool>,
);

fn typed_object(value: TypedValue) -> StableResult<TypedObjectParts> {
    Ok(match value {
        TypedValue::String(value) => ("string", Some(value), None, None, None),
        TypedValue::Integer(value) => ("integer", None, Some(value), None, None),
        TypedValue::Float(value) => ("float", None, None, Some(FiniteF64::new(value)?), None),
        TypedValue::Boolean(value) => ("boolean", None, None, None, Some(value)),
        TypedValue::Resource(value) => ("resource", Some(value), None, None, None),
        TypedValue::Json(_) => ("json", None, None, None, None),
    })
}

const fn status(value: ClaimStatus) -> &'static str {
    match value {
        ClaimStatus::Proposed => "proposed",
        ClaimStatus::Verified => "verified",
        ClaimStatus::Contested => "contested",
        ClaimStatus::Rejected => "rejected",
        ClaimStatus::Superseded => "superseded",
        ClaimStatus::Expired => "expired",
    }
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> StableResult<T> {
    serde_json::from_slice(bytes).map_err(|error| invalid(format!("authority JSON: {error}")))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_TYPED_PROJECTION", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::authority::format::object_key;

    #[test]
    fn resource_and_claim_schemas_are_registered_and_deterministic() {
        let mut first = ColumnCodecRegistry::with_builtins();
        register_authority_typed_columns(&mut first).unwrap();
        let mut second = ColumnCodecRegistry::with_builtins();
        register_authority_typed_columns(&mut second).unwrap();
        assert_eq!(
            first.typed_projections().digest(),
            second.typed_projections().digest()
        );
        assert!(
            first
                .typed_projections()
                .schema_for("cognivium.object.resource.v1", 1)
                .is_some()
        );
        assert!(
            first
                .typed_projections()
                .schema_for("cognivium.object.claim.v1", 1)
                .is_some()
        );

        let resource = serde_json::json!({
            "version": 1,
            "object": {
                "id": "artifact-1",
                "tenant_id": "tenant-a",
                "payload": {
                    "kind": "artifact",
                    "uri": "file:///artifact",
                    "content_digest": "blake3:0123456789abcdef",
                    "mime_type": "text/plain",
                    "retention_class": "short",
                    "retention_until": 1234,
                    "legal_hold": true
                },
                "attributes": {},
                "version": 7,
                "system_from": 9,
                "system_to": null,
                "deleted": false
            }
        });
        let bytes = serde_json::to_vec(&resource).unwrap();
        let projected = first
            .typed_projections()
            .project(TypedProjectionSource {
                type_url: "cognivium.object.resource.v1",
                schema_version: 1,
                payload: &bytes,
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            projected.values[1],
            Some(TypedColumnValue::Utf8String("artifact".into()))
        );
        assert_eq!(
            projected.values[8],
            Some(TypedColumnValue::TimestampMillis(1234))
        );
        assert_eq!(projected.values[9], Some(TypedColumnValue::Boolean(true)));

        let claim = serde_json::json!({
            "version": 1,
            "object": {
                "id": "claim-1", "tenant_id": "tenant-a",
                "subject": "resource-1", "predicate": "urn:knows",
                "object": {"type": "integer", "value": -7},
                "status": "verified", "valid_from": -5, "valid_to": 10,
                "system_from": 11, "system_to": null,
                "evidence_ids": ["evidence-1"], "confidence": 0.75,
                "text": "", "embedding": [], "observation_id": "observation-1",
                "attributes": {}, "superseded_by": null
            }
        });
        let bytes = serde_json::to_vec(&claim).unwrap();
        let projected = first
            .typed_projections()
            .project(TypedProjectionSource {
                type_url: "cognivium.object.claim.v1",
                schema_version: 1,
                payload: &bytes,
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            projected.values[5],
            Some(TypedColumnValue::SignedInteger(-7))
        );
        assert_eq!(
            projected.values[8],
            Some(TypedColumnValue::Utf8String("verified".into()))
        );
    }

    #[test]
    fn candidate_key_spaces_are_schema_version_bound_and_cover_maximum_inputs() {
        let maximum = "x".repeat(MAX_IDENTIFIER);
        let resource = object_key::<ResourceObject>(&maximum, &maximum);
        let claim = object_key::<Claim>(&maximum, &maximum);
        let resource_space = authority_candidate_key_space(RESOURCE_SCHEMA_ID, 1).unwrap();
        let claim_space = authority_candidate_key_space(CLAIM_SCHEMA_ID, 1).unwrap();
        assert_eq!(
            resource.allocation_bytes(),
            resource_space.max_resource_id_bytes
        );
        assert_eq!(claim.allocation_bytes(), claim_space.max_resource_id_bytes);
        assert!(resource_space.max_resource_id_bytes < MAX_IDENTIFIER);
        assert!(authority_candidate_key_space(RESOURCE_SCHEMA_ID, 2).is_none());
        assert!(authority_candidate_key_space(u32::MAX, 1).is_none());
    }
}
