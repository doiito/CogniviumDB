use std::collections::BTreeMap;
use std::sync::Arc;

use cognivium_common::{Result, StableError};

use super::contract::{
    MAX_TYPED_FIELDS, ProjectedTypedRow, TypedColumnProjector, TypedColumnValue,
    TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey, invalid,
};

const MAX_PROJECTORS: usize = 1_024;
const MAX_SCHEMAS: usize = 4_096;

#[derive(Debug, Clone, Default)]
pub struct TypedProjectionRegistry {
    projectors: BTreeMap<TypedProjectorKey, Arc<dyn TypedColumnProjector>>,
    schemas: BTreeMap<(u32, u16), Arc<TypedProjectionSchema>>,
}

impl TypedProjectionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_projector(&mut self, projector: Arc<dyn TypedColumnProjector>) -> Result<()> {
        let key = projector.key();
        key.validate()?;
        if self.projectors.len() >= MAX_PROJECTORS {
            return Err(invalid("typed projector registry exceeds its hard limit"));
        }
        if self.projectors.contains_key(&key) {
            return Err(invalid("typed projector identity is already registered"));
        }
        self.projectors.insert(key, projector);
        Ok(())
    }

    pub fn register_schema(&mut self, schema: TypedProjectionSchema) -> Result<()> {
        if self.schemas.len() >= MAX_SCHEMAS {
            return Err(invalid("typed schema registry exceeds its hard limit"));
        }
        if !self.projectors.contains_key(&schema.projector) {
            return Err(invalid("typed schema references an unregistered projector"));
        }
        let key = (schema.schema_id, schema.version);
        if self.schemas.contains_key(&key) {
            return Err(invalid("typed schema identity is already registered"));
        }
        if self.schemas.values().any(|current| {
            current.type_url == schema.type_url
                && ranges_overlap(
                    current.source_schema_min,
                    current.source_schema_max,
                    schema.source_schema_min,
                    schema.source_schema_max,
                )
        }) {
            return Err(invalid("typed schema source ranges overlap"));
        }
        self.schemas.insert(key, Arc::new(schema));
        Ok(())
    }

    pub fn schema_for(
        &self,
        type_url: &str,
        source_schema: u32,
    ) -> Option<&Arc<TypedProjectionSchema>> {
        self.schemas
            .values()
            .find(|schema| schema.accepts(type_url, source_schema))
    }

    pub fn schema(&self, id: u32, version: u16) -> Option<&Arc<TypedProjectionSchema>> {
        self.schemas.get(&(id, version))
    }

    pub fn project(&self, source: TypedProjectionSource<'_>) -> Result<Option<ProjectedTypedRow>> {
        let Some(schema) = self.schema_for(source.type_url, source.schema_version) else {
            return Ok(None);
        };
        let projector = self.projectors.get(&schema.projector).ok_or_else(|| {
            StableError::new(
                "INCOMPATIBLE_FORMAT",
                "typed projection schema requires an unavailable projector",
            )
        })?;
        let mut values = Vec::new();
        values
            .try_reserve_exact(schema.fields.len().min(MAX_TYPED_FIELDS))
            .map_err(|_| invalid("typed projection output allocation failed"))?;
        projector.project(source, schema, &mut values)?;
        validate_output(schema, &values)?;
        Ok(Some(ProjectedTypedRow {
            schema_digest: schema.digest(),
            values,
        }))
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium.typed-projection-registry.v1\0");
        hasher.update(&(self.projectors.len() as u32).to_le_bytes());
        for key in self.projectors.keys() {
            hasher.update(&key.id.to_le_bytes());
            hasher.update(&key.version.to_le_bytes());
        }
        hasher.update(&(self.schemas.len() as u32).to_le_bytes());
        for ((id, version), schema) in &self.schemas {
            hasher.update(&id.to_le_bytes());
            hasher.update(&version.to_le_bytes());
            hasher.update(&schema.digest());
        }
        *hasher.finalize().as_bytes()
    }
}

fn validate_output(
    schema: &TypedProjectionSchema,
    values: &[Option<TypedColumnValue>],
) -> Result<()> {
    if values.len() != schema.fields.len() {
        return Err(invalid("typed projector returned the wrong field count"));
    }
    for (field, value) in schema.fields.iter().zip(values) {
        let Some(value) = value else {
            if field.nullable {
                continue;
            }
            return Err(invalid("typed projector omitted a required field"));
        };
        if value.kind() != field.kind || value.value_bytes() > field.max_value_bytes {
            return Err(invalid(
                "typed projector returned an incompatible or oversized value",
            ));
        }
    }
    Ok(())
}

const fn ranges_overlap(left_min: u32, left_max: u32, right_min: u32, right_max: u32) -> bool {
    left_min <= right_max && right_min <= left_max
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TypedField, TypedValueKind};

    #[derive(Debug)]
    struct Projector;

    impl TypedColumnProjector for Projector {
        fn key(&self) -> TypedProjectorKey {
            TypedProjectorKey::new(7, 1)
        }

        fn project(
            &self,
            source: TypedProjectionSource<'_>,
            _: &TypedProjectionSchema,
            output: &mut Vec<Option<TypedColumnValue>>,
        ) -> Result<()> {
            output.push(Some(TypedColumnValue::Utf8String(
                std::str::from_utf8(source.payload).unwrap().into(),
            )));
            Ok(())
        }
    }

    fn schema(range: (u32, u32)) -> TypedProjectionSchema {
        TypedProjectionSchema::new(
            range.0,
            1,
            1,
            TypedProjectorKey::new(7, 1),
            "type.test",
            range.0,
            range.1,
            vec![TypedField {
                field_id: 1,
                name: "name".into(),
                kind: TypedValueKind::Utf8String,
                nullable: false,
                max_value_bytes: 16,
            }],
        )
        .unwrap()
    }

    #[test]
    fn registry_is_deterministic_and_source_ranges_do_not_overlap() {
        let mut first = TypedProjectionRegistry::new();
        first.register_projector(Arc::new(Projector)).unwrap();
        first.register_schema(schema((1, 2))).unwrap();
        let digest = first.digest();
        assert_eq!(digest, first.clone().digest());
        assert_eq!(
            first.register_schema(schema((2, 3))).unwrap_err().code,
            "INVALID_TYPED_PROJECTION"
        );
        assert_eq!(first.digest(), digest);

        assert_eq!(
            first
                .register_projector(Arc::new(Projector))
                .unwrap_err()
                .code,
            "INVALID_TYPED_PROJECTION"
        );
        assert_eq!(first.digest(), digest);

        let duplicate_identity = TypedProjectionSchema::new(
            1,
            1,
            2,
            TypedProjectorKey::new(7, 1),
            "different.type",
            8,
            8,
            vec![TypedField {
                field_id: 1,
                name: "other".into(),
                kind: TypedValueKind::Utf8String,
                nullable: false,
                max_value_bytes: 16,
            }],
        )
        .unwrap();
        assert_eq!(
            first.register_schema(duplicate_identity).unwrap_err().code,
            "INVALID_TYPED_PROJECTION"
        );
        assert_eq!(first.digest(), digest);
    }

    #[test]
    fn projection_enforces_schema_and_value_bounds() {
        let mut registry = TypedProjectionRegistry::new();
        registry.register_projector(Arc::new(Projector)).unwrap();
        registry.register_schema(schema((1, 1))).unwrap();
        let projected = registry
            .project(TypedProjectionSource {
                type_url: "type.test",
                schema_version: 1,
                payload: b"value",
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            projected.values,
            vec![Some(TypedColumnValue::Utf8String("value".into()))]
        );
        assert!(
            registry
                .project(TypedProjectionSource {
                    type_url: "other",
                    schema_version: 1,
                    payload: b"value",
                })
                .unwrap()
                .is_none()
        );
        assert_eq!(
            registry
                .project(TypedProjectionSource {
                    type_url: "type.test",
                    schema_version: 1,
                    payload: b"value-too-large-for-the-field",
                })
                .unwrap_err()
                .code,
            "INVALID_TYPED_PROJECTION"
        );
    }
}
