use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use cognivium_common::{Result, StableError};

use super::TypedSourceFilter;
use super::contract::{
    MAX_TYPED_FIELDS, MAX_TYPED_PROJECTED_ROW_BYTES, MAX_TYPED_PROJECTOR_SCRATCH_BYTES,
    ProjectedTypedRow, TypedColumnProjector, TypedColumnValue, TypedProjectionSchema,
    TypedProjectionSource, TypedProjectorKey, invalid,
};
use crate::{PhysicalRow, RowOperation};

const MAX_PROJECTORS: usize = 1_024;
const MAX_SCHEMAS: usize = 4_096;

#[derive(Debug, Clone, Default)]
pub struct TypedProjectionRegistry {
    projectors: BTreeMap<TypedProjectorKey, Arc<dyn TypedColumnProjector>>,
    schemas: BTreeMap<(u32, u16), Arc<TypedProjectionSchema>>,
    // Same immutable entries, ordered by source type and disjoint version ranges.
    by_source: Vec<Arc<TypedProjectionSchema>>,
}

impl TypedProjectionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns whether this runtime has no typed projection capability.
    pub fn is_empty(&self) -> bool {
        self.projectors.is_empty() && self.schemas.is_empty()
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
        schema.validate_registration()?;
        let position = match self.by_source.binary_search_by(|current| {
            compare_source(
                current,
                &schema.type_url,
                schema.source_schema_min,
                schema.source_schema_max,
            )
        }) {
            Ok(_) => return Err(invalid("typed schema source ranges overlap")),
            Err(position) => position,
        };
        self.by_source
            .try_reserve(1)
            .map_err(|_| invalid("typed source directory allocation failed"))?;
        let schema = Arc::new(schema);
        self.by_source.insert(position, Arc::clone(&schema));
        self.schemas.insert(key, schema);
        Ok(())
    }

    pub fn schema_for(
        &self,
        type_url: &str,
        source_schema: u32,
    ) -> Option<&Arc<TypedProjectionSchema>> {
        self.find_source(|schema| compare_source(schema, type_url, source_schema, source_schema))
    }

    fn find_source(
        &self,
        mut compare: impl FnMut(&TypedProjectionSchema) -> Ordering,
    ) -> Option<&Arc<TypedProjectionSchema>> {
        if self.by_source.len() <= 4 {
            return self.by_source.iter().find(|schema| compare(schema).is_eq());
        }
        let index = self
            .by_source
            .binary_search_by(|schema| compare(schema))
            .ok()?;
        self.by_source.get(index)
    }

    pub fn schema(&self, id: u32, version: u16) -> Option<&Arc<TypedProjectionSchema>> {
        self.schemas.get(&(id, version))
    }

    /// Returns an immutable source filter derived from a schema owned by this
    /// registry. It can be passed to legacy readers without injecting the
    /// current projection runtime into those readers.
    pub fn source_filter(&self, id: u32, version: u16) -> Option<TypedSourceFilter> {
        self.schema(id, version)
            .map(|schema| TypedSourceFilter::from_schema(schema))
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

    /// Conservative simultaneous scratch and output allocation bound for one
    /// authority projection. Query coordinators use this before invoking a
    /// pluggable projector.
    pub fn project_memory_bound(&self, source: TypedProjectionSource<'_>) -> Result<Option<usize>> {
        let Some(schema) = self.schema_for(source.type_url, source.schema_version) else {
            return Ok(None);
        };
        let projector = self.projectors.get(&schema.projector).ok_or_else(|| {
            StableError::new(
                "INCOMPATIBLE_FORMAT",
                "typed projection schema requires an unavailable projector",
            )
        })?;
        let scratch = projector.scratch_memory_bound(source, schema)?;
        if scratch > MAX_TYPED_PROJECTOR_SCRATCH_BYTES {
            return Err(invalid(
                "typed projector scratch bound exceeds its hard limit",
            ));
        }
        let output = schema.fields.iter().try_fold(
            schema
                .fields
                .len()
                .checked_mul(std::mem::size_of::<Option<TypedColumnValue>>())
                .ok_or_else(|| invalid("typed projection output slots overflow"))?,
            |bytes, field| {
                bytes
                    .checked_add(field.max_value_bytes)
                    .ok_or_else(|| invalid("typed projection output bound overflows"))
            },
        )?;
        scratch
            .checked_add(output)
            .map(Some)
            .ok_or_else(|| invalid("typed projection memory bound overflows"))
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

    pub(crate) fn encode_scratch_memory_bound(
        &self,
        rows: &[PhysicalRow],
        maximum_fields: usize,
        maximum_pack_bytes: usize,
    ) -> Result<usize> {
        let mut schemas = BTreeMap::new();
        let mut projector_scratch = 0_usize;
        for row in rows {
            if row.operation == RowOperation::Delete {
                continue;
            }
            let Some(schema) = self.schema_for(&row.type_url, row.schema_version) else {
                continue;
            };
            let projector = self.projectors.get(&schema.projector).ok_or_else(|| {
                invalid("typed projection schema requires an unavailable projector")
            })?;
            let source = TypedProjectionSource {
                type_url: &row.type_url,
                schema_version: row.schema_version,
                payload: &row.payload,
            };
            let bound = projector.scratch_memory_bound(source, schema)?;
            if bound > MAX_TYPED_PROJECTOR_SCRATCH_BYTES {
                return Err(invalid(
                    "typed projector scratch bound exceeds its hard limit",
                ));
            }
            projector_scratch = projector_scratch.max(bound);
            let (_, count) = schemas
                .entry((schema.schema_id, schema.version))
                .or_insert_with(|| (schema.clone(), 0_usize));
            *count = count
                .checked_add(1)
                .ok_or_else(|| invalid("typed applicable row count overflows"))?;
        }
        if schemas.is_empty() {
            return Ok(0);
        }
        let fields = schemas.values().try_fold(0_usize, |total, (schema, _)| {
            total
                .checked_add(schema.fields.len())
                .ok_or_else(|| invalid("typed scratch field count overflows"))
        })?;
        if fields > maximum_fields {
            return Err(invalid(
                "typed scratch field count exceeds the row-group limit",
            ));
        }
        // Builders own one enum slot per physical ordinal. The directory-map
        // charge covers allocator nodes without depending on their layout.
        let directory_nodes = fields
            .checked_mul(512)
            .ok_or_else(|| invalid("typed directory node estimate overflows"))?;
        let slots = fields
            .checked_mul(rows.len())
            .and_then(|count| count.checked_mul(std::mem::size_of::<Option<TypedColumnValue>>()))
            .and_then(|bytes| bytes.checked_add(directory_nodes))
            .ok_or_else(|| invalid("typed scratch slot estimate overflows"))?;
        let presence_bytes = rows.len().div_ceil(8);
        let mut encoded_upper = 256_usize;
        let mut string_heap_upper = 0_usize;
        let mut dictionary_nodes_upper = 0_usize;
        for (schema, present) in schemas.values() {
            for field in &schema.fields {
                let data = match field.kind {
                    super::TypedValueKind::Boolean => present
                        .div_ceil(8)
                        .checked_add(2)
                        .ok_or_else(|| invalid("typed boolean column estimate overflows"))?,
                    super::TypedValueKind::SignedInteger
                    | super::TypedValueKind::UnsignedInteger
                    | super::TypedValueKind::FiniteFloat
                    | super::TypedValueKind::TimestampMillis => present
                        .checked_mul(8)
                        .and_then(|bytes| bytes.checked_add(16))
                        .ok_or_else(|| invalid("typed numeric column estimate overflows"))?,
                    super::TypedValueKind::Utf8String
                    | super::TypedValueKind::ResourceReference => {
                        let values = present
                            .checked_mul(field.max_value_bytes)
                            .ok_or_else(|| invalid("typed string value estimate overflows"))?;
                        string_heap_upper = string_heap_upper
                            .checked_add(values)
                            .ok_or_else(|| invalid("typed string heap estimate overflows"))?;
                        dictionary_nodes_upper =
                            dictionary_nodes_upper.max(present.checked_mul(256).ok_or_else(
                                || invalid("typed dictionary node estimate overflows"),
                            )?);
                        let ordinal_bytes = present
                            .checked_mul(4)
                            .ok_or_else(|| invalid("typed ordinal estimate overflows"))?;
                        let statistic_bytes = field
                            .max_value_bytes
                            .checked_mul(2)
                            .ok_or_else(|| invalid("typed statistic estimate overflows"))?;
                        present
                            .checked_add(1)
                            .and_then(|count| count.checked_mul(8))
                            .and_then(|bytes| bytes.checked_add(ordinal_bytes))
                            .and_then(|bytes| bytes.checked_add(values))
                            .and_then(|bytes| bytes.checked_add(statistic_bytes))
                            .and_then(|bytes| bytes.checked_add(16))
                            .ok_or_else(|| invalid("typed string column estimate overflows"))?
                    }
                };
                encoded_upper = encoded_upper
                    .checked_add(256)
                    .and_then(|bytes| bytes.checked_add(presence_bytes))
                    .and_then(|bytes| bytes.checked_add(data))
                    .ok_or_else(|| invalid("typed pack upper bound overflows"))?;
            }
        }
        let pack_upper = encoded_upper.min(maximum_pack_bytes);
        let retained_strings = string_heap_upper.min(
            maximum_pack_bytes
                .checked_add(MAX_TYPED_PROJECTED_ROW_BYTES)
                .ok_or_else(|| invalid("typed string retention estimate overflows"))?,
        );
        let pack_copies = pack_upper
            .checked_mul(2)
            .ok_or_else(|| invalid("typed pack scratch estimate overflows"))?;
        slots
            .checked_add(pack_copies)
            .and_then(|bytes| bytes.checked_add(retained_strings))
            .and_then(|bytes| bytes.checked_add(dictionary_nodes_upper))
            .and_then(|bytes| bytes.checked_add(projector_scratch))
            .ok_or_else(|| invalid("typed encode scratch estimate overflows"))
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

// Existing ranges are disjoint. Relative to a proposed interval, all
// overlapping ranges form one contiguous run of Equal results.
fn compare_source(current: &TypedProjectionSchema, type_url: &str, min: u32, max: u32) -> Ordering {
    current.type_url.as_str().cmp(type_url).then_with(|| {
        if current.source_schema_max < min {
            Ordering::Less
        } else if current.source_schema_min > max {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    })
}

#[cfg(test)]
mod tests {
    mod source_lookup;

    use super::*;
    use crate::{TypedField, TypedValueKind};
    use cognivium_types::{CommitSeq, ResourceId};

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
                .project_memory_bound(TypedProjectionSource {
                    type_url: "type.test",
                    schema_version: 1,
                    payload: b"value",
                })
                .unwrap()
                .unwrap()
                > b"value".len()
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
        assert!(
            registry
                .project_memory_bound(TypedProjectionSource {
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

        let rows = [PhysicalRow {
            resource_id: ResourceId::parse("typed-row").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "type.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: b"value".to_vec(),
        }];
        assert!(
            registry
                .encode_scratch_memory_bound(&rows, 16, 1_000_000)
                .unwrap()
                > 0
        );
        assert_eq!(
            TypedProjectionRegistry::new()
                .encode_scratch_memory_bound(&rows, 16, 1_000_000)
                .unwrap(),
            0
        );
    }
}
