use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const BTREE_ENTRY_UPPER_BYTES: usize = 256;
const ROW_WIRE_OVERHEAD_BYTES: usize = 4_096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionExecutionPlan {
    document_digest: Digest,
    ontology_digest: Option<Digest>,
    projection_digest: Digest,
    limits: [usize; 5],
    maximum_output_bytes: usize,
    rows: usize,
    extracted_values: usize,
    planning_bytes: usize,
    retained_bytes: usize,
    scratch_bytes: usize,
    encoded_upper_bytes: usize,
}

impl ProjectionExecutionPlan {
    pub const fn rows(&self) -> usize {
        self.rows
    }

    pub const fn extracted_values(&self) -> usize {
        self.extracted_values
    }

    pub const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub const fn planning_bytes(&self) -> usize {
        self.planning_bytes
    }

    pub const fn scratch_bytes(&self) -> usize {
        self.scratch_bytes
    }

    pub const fn encoded_upper_bytes(&self) -> usize {
        self.encoded_upper_bytes
    }

    pub fn execute(
        &self,
        document: &ProcessedDocument,
        ontology: Option<&CompiledOntology>,
        projection: &CompiledProjectionSet,
        limits: SemanticLimits,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Result<BoundedProjectionRows> {
        let recomputed = plan_projection_execution(
            document,
            ontology,
            projection,
            limits,
            self.maximum_output_bytes,
            deadline,
            memory,
        )?;
        if recomputed != *self {
            return Err(error(
                "PROJECTION_MEMORY_PLAN",
                "projection execution plan does not match its immutable inputs",
            ));
        }
        let output_memory = reserve_projection_memory(memory, self.retained_bytes)?;
        let scratch_memory = reserve_projection_memory(memory, self.scratch_bytes)?;
        let rows = execute_projection(document, ontology, projection, limits, deadline)?;
        let actual_retained = projected_rows_retained_bytes(&rows)?;
        let actual_encoded = serialized_bytes(&rows)?;
        if rows.len() != self.rows
            || actual_retained > self.retained_bytes
            || actual_encoded > self.encoded_upper_bytes
            || actual_encoded > self.maximum_output_bytes
        {
            return Err(error(
                "PROJECTION_MEMORY_PLAN",
                "projection execution exceeded its admitted output plan",
            ));
        }
        drop(scratch_memory);
        Ok(BoundedProjectionRows {
            rows,
            memory: output_memory,
        })
    }
}

#[derive(Debug)]
pub struct BoundedProjectionRows {
    rows: Vec<ProjectedRow>,
    memory: MemoryReservation,
}

impl BoundedProjectionRows {
    pub fn rows(&self) -> &[ProjectedRow] {
        &self.rows
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (Vec<ProjectedRow>, MemoryReservation) {
        (self.rows, self.memory)
    }
}

#[allow(clippy::too_many_arguments)]
pub fn plan_projection_execution(
    document: &ProcessedDocument,
    ontology: Option<&CompiledOntology>,
    projection: &CompiledProjectionSet,
    limits: SemanticLimits,
    maximum_output_bytes: usize,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionExecutionPlan> {
    deadline.check()?;
    let planning_bytes = planning_memory_bound(document)?;
    let _planning_memory = reserve_projection_memory(memory, planning_bytes)?;
    let mut node_ids = BTreeSet::new();
    let mut rows = 0_usize;
    let mut extracted_values = 0_usize;
    let mut retained_bytes = ALLOCATION_OVERHEAD_BYTES;
    let mut encoded_upper_bytes = 2_usize;
    let mut scratch_bytes = 0_usize;
    for node in &document.flattened {
        deadline.check()?;
        let object = node
            .as_object()
            .ok_or_else(|| error("INVALID_CANONICAL_NODE", "canonical node must be an object"))?;
        let node_id = object
            .get("@id")
            .and_then(Value::as_str)
            .ok_or_else(|| error("PROJECTION_FAILED", "projected nodes require @id"))?;
        validate_named_iri(node_id, "canonical node ID")?;
        if !node_ids.insert(node_id) {
            return Err(error(
                "PROJECTION_FAILED",
                "canonical node IDs must be unique within a document",
            ));
        }
        let type_scratch = effective_type_memory_bound(object, ontology)?;
        for rule in &projection.rules {
            deadline.check()?;
            if let Some(target) = rule.target_type.as_deref()
                && !effective_type_contains(object, ontology, target)?
            {
                continue;
            }
            rows = checked_add(rows, 1, "projected row count overflow")?;
            if rows > 10_000 {
                return Err(error("PROJECTION_LIMIT", "projected row budget exceeded"));
            }
            let mut row_retained = checked_add(
                size_of::<ProjectedRow>()
                    .checked_mul(2)
                    .ok_or_else(|| projection_limit("projected row memory overflows"))?,
                ALLOCATION_OVERHEAD_BYTES,
                "projected row memory overflows",
            )?;
            row_retained = checked_add(
                row_retained,
                owned_string_bound(node_id.len())?,
                "projected row memory overflows",
            )?;
            row_retained = checked_add(
                row_retained,
                owned_string_bound(rule.rule_id.len())?,
                "projected row memory overflows",
            )?;
            row_retained = checked_add(
                row_retained,
                owned_string_bound(rule.target_kind.len())?,
                "projected row memory overflows",
            )?;
            row_retained = checked_add(
                row_retained,
                owned_string_bound(128)?,
                "projected row memory overflows",
            )?;
            row_retained = checked_add(
                row_retained,
                digest_owned_bound(&document.dataset_digest)?,
                "projected row memory overflows",
            )?;
            row_retained = checked_add(
                row_retained,
                digest_owned_bound(&projection.digest)?,
                "projected row memory overflows",
            )?;
            if let Some(ontology) = ontology {
                row_retained = checked_add(
                    row_retained,
                    digest_owned_bound(&ontology.digest)?,
                    "projected row memory overflows",
                )?;
            }
            let mut row_encoded = ROW_WIRE_OVERHEAD_BYTES;
            let mut raw_pointer_peak = 0_usize;
            for field in &rule.fields {
                let mut field_values = 0_usize;
                let mut values_retained = 0_usize;
                let mut values_encoded = 0_usize;
                visit_projection_source_values(object, ontology, &field.source, |value| {
                    field_values = checked_add(field_values, 1, "projection value count overflow")?;
                    extracted_values = checked_add(
                        extracted_values,
                        1,
                        "projection extracted value count overflow",
                    )?;
                    if extracted_values > limits.max_values {
                        return Err(error("PROJECTION_LIMIT", "extracted value budget exceeded"));
                    }
                    let (retained, encoded) = converted_value_bounds(value, field.datatype)?;
                    values_retained = checked_add(
                        values_retained,
                        retained,
                        "projection value memory overflows",
                    )?;
                    values_encoded =
                        checked_add(values_encoded, encoded, "projection encoded size overflows")?;
                    Ok(())
                })?;
                raw_pointer_peak = raw_pointer_peak.max(
                    field_values
                        .checked_mul(size_of::<&Value>())
                        .and_then(|bytes| bytes.checked_add(ALLOCATION_OVERHEAD_BYTES))
                        .ok_or_else(|| projection_limit("projection scratch memory overflows"))?,
                );
                if field.required && field_values == 0 {
                    return Err(error(
                        "PROJECTION_FAILED",
                        format!("required field {} is missing", field.target),
                    ));
                }
                if field.cardinality == ProjectionCardinality::One && field_values > 1 {
                    return Err(error(
                        "PROJECTION_FAILED",
                        format!("field {} exceeds one value", field.target),
                    ));
                }
                if field_values == 0 {
                    continue;
                }
                let field_entry = checked_add(
                    BTREE_ENTRY_UPPER_BYTES,
                    owned_string_bound(field.target.len())?,
                    "projection field memory overflows",
                )?;
                row_retained = checked_add(
                    row_retained,
                    checked_add(
                        field_entry,
                        values_retained,
                        "projection field memory overflows",
                    )?,
                    "projected row memory overflows",
                )?;
                if field.cardinality == ProjectionCardinality::Many {
                    let array = field_values
                        .checked_mul(size_of::<Value>())
                        .and_then(|bytes| bytes.checked_add(ALLOCATION_OVERHEAD_BYTES))
                        .ok_or_else(|| projection_limit("projection array memory overflows"))?;
                    row_retained =
                        checked_add(row_retained, array, "projected row memory overflows")?;
                    values_encoded = checked_add(
                        values_encoded,
                        field_values.saturating_sub(1),
                        "projection encoded size overflows",
                    )?;
                    values_encoded =
                        checked_add(values_encoded, 2, "projection encoded size overflows")?;
                }
                row_encoded = checked_add(
                    row_encoded,
                    checked_add(
                        serialized_string_bytes(&field.target)?,
                        checked_add(values_encoded, 2, "projection encoded size overflows")?,
                        "projection encoded size overflows",
                    )?,
                    "projection encoded size overflows",
                )?;
            }
            if row_encoded > limits.max_bytes {
                return Err(error(
                    "PROJECTION_LIMIT",
                    "projected row identity byte budget exceeded",
                ));
            }
            retained_bytes = checked_add(
                retained_bytes,
                row_retained,
                "projection retained memory overflows",
            )?;
            encoded_upper_bytes = checked_add(
                encoded_upper_bytes,
                checked_add(row_encoded, 1, "projection encoded size overflows")?,
                "projection encoded size overflows",
            )?;
            let identity_scratch = row_retained
                .checked_mul(2)
                .and_then(|bytes| bytes.checked_add(row_encoded))
                .and_then(|bytes| bytes.checked_add(ALLOCATION_OVERHEAD_BYTES))
                .ok_or_else(|| projection_limit("projection identity scratch overflows"))?;
            scratch_bytes = scratch_bytes.max(checked_add(
                type_scratch,
                checked_add(
                    raw_pointer_peak,
                    identity_scratch,
                    "projection scratch memory overflows",
                )?,
                "projection scratch memory overflows",
            )?);
        }
    }
    if encoded_upper_bytes > maximum_output_bytes {
        return Err(error(
            "PROJECTION_LIMIT",
            "projection output byte budget exceeded",
        ));
    }
    Ok(ProjectionExecutionPlan {
        document_digest: document.dataset_digest.clone(),
        ontology_digest: ontology.map(|value| value.digest.clone()),
        projection_digest: projection.digest.clone(),
        limits: [
            limits.max_bytes,
            limits.max_depth,
            limits.max_nodes,
            limits.max_terms,
            limits.max_values,
        ],
        maximum_output_bytes,
        rows,
        extracted_values,
        planning_bytes,
        retained_bytes,
        scratch_bytes,
        encoded_upper_bytes,
    })
}

pub fn projection_planning_memory_bytes(document: &ProcessedDocument) -> Result<usize> {
    planning_memory_bound(document)
}

fn planning_memory_bound(document: &ProcessedDocument) -> Result<usize> {
    let mut bytes = ALLOCATION_OVERHEAD_BYTES;
    for node in &document.flattened {
        let id = node
            .as_object()
            .and_then(|object| object.get("@id"))
            .and_then(Value::as_str)
            .ok_or_else(|| error("PROJECTION_FAILED", "projected nodes require @id"))?;
        bytes = checked_add(
            bytes,
            checked_add(
                BTREE_ENTRY_UPPER_BYTES,
                owned_string_bound(id.len())?,
                "projection planning memory overflows",
            )?,
            "projection planning memory overflows",
        )?;
    }
    Ok(bytes)
}

fn effective_type_contains(
    object: &Map<String, Value>,
    ontology: Option<&CompiledOntology>,
    target: &str,
) -> Result<bool> {
    let mut explicit_match = false;
    visit_string_values(object.get("@type"), |value| {
        if value == target
            || ontology
                .and_then(|ontology| ontology.superclasses.get(value))
                .is_some_and(|values| values.iter().any(|value| value == target))
        {
            explicit_match = true;
        }
        Ok(())
    })?;
    if explicit_match {
        return Ok(true);
    }
    Ok(ontology.is_some_and(|ontology| {
        object
            .keys()
            .filter(|key| !key.starts_with('@'))
            .any(|key| {
                let canonical = ontology
                    .aliases
                    .get(key)
                    .map_or(key.as_str(), String::as_str);
                ontology
                    .domains
                    .get(canonical)
                    .is_some_and(|values| values.iter().any(|value| value == target))
            })
    }))
}

fn effective_type_memory_bound(
    object: &Map<String, Value>,
    ontology: Option<&CompiledOntology>,
) -> Result<usize> {
    let mut bytes = ALLOCATION_OVERHEAD_BYTES;
    visit_string_values(object.get("@type"), |value| {
        bytes = add_type_memory(bytes, value)?;
        if let Some(values) = ontology.and_then(|ontology| ontology.superclasses.get(value)) {
            for value in values {
                bytes = add_type_memory(bytes, value)?;
            }
        }
        Ok(())
    })?;
    if let Some(ontology) = ontology {
        for key in object.keys().filter(|key| !key.starts_with('@')) {
            let canonical = ontology
                .aliases
                .get(key)
                .map_or(key.as_str(), String::as_str);
            if let Some(values) = ontology.domains.get(canonical) {
                for value in values {
                    bytes = add_type_memory(bytes, value)?;
                }
            }
        }
    }
    Ok(bytes)
}

fn add_type_memory(current: usize, value: &str) -> Result<usize> {
    checked_add(
        current,
        checked_add(
            BTREE_ENTRY_UPPER_BYTES,
            owned_string_bound(value.len())?,
            "projection type scratch overflows",
        )?,
        "projection type scratch overflows",
    )
}

fn visit_string_values(
    value: Option<&Value>,
    mut visit: impl FnMut(&str) -> Result<()>,
) -> Result<()> {
    match value {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(value)) => visit(value),
        Some(Value::Array(values)) => {
            for value in values {
                visit(
                    value
                        .as_str()
                        .ok_or_else(|| error("INVALID_CANONICAL_NODE", "expected string array"))?,
                )?;
            }
            Ok(())
        }
        Some(_) => Err(error(
            "INVALID_CANONICAL_NODE",
            "expected string or string array",
        )),
    }
}

fn visit_projection_source_values(
    object: &Map<String, Value>,
    ontology: Option<&CompiledOntology>,
    source: &str,
    mut visit: impl FnMut(&Value) -> Result<()>,
) -> Result<()> {
    if let Some(value) = object.get(source) {
        return visit_array_or_one(value, visit);
    }
    let Some(ontology) = ontology else {
        return Ok(());
    };
    if let Some(canonical) = ontology.aliases.get(source)
        && let Some(value) = object.get(canonical)
    {
        return visit_array_or_one(value, visit);
    }
    for (alias, canonical) in &ontology.aliases {
        if canonical == source
            && let Some(value) = object.get(alias)
        {
            visit_array_or_one(value, &mut visit)?;
        }
    }
    Ok(())
}

fn visit_array_or_one(value: &Value, mut visit: impl FnMut(&Value) -> Result<()>) -> Result<()> {
    match value {
        Value::Null => Ok(()),
        Value::Array(values) => {
            for value in values {
                visit(value)?;
            }
            Ok(())
        }
        value => visit(value),
    }
}

fn converted_value_bounds(value: &Value, datatype: ProjectionDatatype) -> Result<(usize, usize)> {
    let literal = value
        .as_object()
        .and_then(|object| object.get("@value"))
        .unwrap_or(value);
    let iri = value
        .as_object()
        .and_then(|object| object.get("@id"))
        .unwrap_or(value);
    match datatype {
        ProjectionDatatype::String => literal
            .as_str()
            .map(|value| {
                Ok((
                    owned_string_bound(value.len())?,
                    serialized_string_bytes(value)?,
                ))
            })
            .unwrap_or_else(projection_conversion_failed),
        ProjectionDatatype::Integer if literal.as_i64().is_some() || literal.as_u64().is_some() => {
            Ok((0, serialized_bytes(literal)?))
        }
        ProjectionDatatype::Number if literal.is_number() => Ok((0, serialized_bytes(literal)?)),
        ProjectionDatatype::Boolean if literal.is_boolean() => Ok((0, serialized_bytes(literal)?)),
        ProjectionDatatype::Iri => iri
            .as_str()
            .filter(|value| is_absolute_iri(value) && !value.starts_with("_:"))
            .map(|value| {
                Ok((
                    owned_string_bound(value.len())?,
                    serialized_string_bytes(value)?,
                ))
            })
            .unwrap_or_else(projection_conversion_failed),
        ProjectionDatatype::Json => Ok((owned_value_heap_bound(value)?, serialized_bytes(value)?)),
        _ => projection_conversion_failed(),
    }
}

fn projection_conversion_failed<T>() -> Result<T> {
    Err(error(
        "PROJECTION_FAILED",
        "projection datatype conversion failed",
    ))
}

pub fn projected_rows_retained_bytes(rows: &[ProjectedRow]) -> Result<usize> {
    let mut bytes = ALLOCATION_OVERHEAD_BYTES;
    for row in rows {
        bytes = checked_add(
            bytes,
            projected_row_retained_bytes(row)?,
            "projection retained memory overflows",
        )?;
    }
    Ok(bytes)
}

pub fn projected_row_retained_bytes(row: &ProjectedRow) -> Result<usize> {
    let mut row_bytes = size_of::<ProjectedRow>()
        .checked_mul(2)
        .and_then(|value| value.checked_add(ALLOCATION_OVERHEAD_BYTES))
        .ok_or_else(|| projection_limit("projected row memory overflows"))?;
    for value in [
        &row.row_id,
        &row.canonical_node_id,
        &row.rule_id,
        &row.target_kind,
    ] {
        row_bytes = checked_add(
            row_bytes,
            owned_string_bound(value.len())?,
            "projected row memory overflows",
        )?;
    }
    row_bytes = checked_add(
        row_bytes,
        digest_owned_bound(&row.canonical_dataset_digest)?,
        "projected row memory overflows",
    )?;
    row_bytes = checked_add(
        row_bytes,
        digest_owned_bound(&row.projection_digest)?,
        "projected row memory overflows",
    )?;
    if let Some(digest) = &row.ontology_digest {
        row_bytes = checked_add(
            row_bytes,
            digest_owned_bound(digest)?,
            "projected row memory overflows",
        )?;
    }
    for (key, value) in &row.fields {
        row_bytes = checked_add(
            row_bytes,
            checked_add(
                BTREE_ENTRY_UPPER_BYTES,
                checked_add(
                    owned_string_bound(key.len())?,
                    owned_value_heap_bound(value)?,
                    "projection field memory overflows",
                )?,
                "projection field memory overflows",
            )?,
            "projected row memory overflows",
        )?;
    }
    Ok(row_bytes)
}

fn owned_value_heap_bound(value: &Value) -> Result<usize> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(0),
        Value::String(value) => owned_string_bound(value.len()),
        Value::Array(values) => {
            let mut bytes = values
                .len()
                .checked_mul(size_of::<Value>())
                .and_then(|value| value.checked_add(ALLOCATION_OVERHEAD_BYTES))
                .ok_or_else(|| projection_limit("projection JSON array memory overflows"))?;
            for value in values {
                bytes = checked_add(
                    bytes,
                    owned_value_heap_bound(value)?,
                    "projection JSON array memory overflows",
                )?;
            }
            Ok(bytes)
        }
        Value::Object(values) => {
            let mut bytes = ALLOCATION_OVERHEAD_BYTES;
            for (key, value) in values {
                bytes = checked_add(
                    bytes,
                    checked_add(
                        BTREE_ENTRY_UPPER_BYTES,
                        checked_add(
                            owned_string_bound(key.len())?,
                            owned_value_heap_bound(value)?,
                            "projection JSON object memory overflows",
                        )?,
                        "projection JSON object memory overflows",
                    )?,
                    "projection JSON object memory overflows",
                )?;
            }
            Ok(bytes)
        }
    }
}

fn digest_owned_bound(digest: &Digest) -> Result<usize> {
    checked_add(
        owned_string_bound(digest.algorithm.len())?,
        owned_string_bound(digest.value.len())?,
        "projection digest memory overflows",
    )
}

fn owned_string_bound(bytes: usize) -> Result<usize> {
    checked_add(
        bytes,
        ALLOCATION_OVERHEAD_BYTES,
        "projection string memory overflows",
    )
}

fn serialized_string_bytes(value: &str) -> Result<usize> {
    serialized_bytes(&value)
}

fn serialized_bytes(value: &impl Serialize) -> Result<usize> {
    let mut bytes = ByteCounter::default();
    serde_json::to_writer(&mut bytes, value)
        .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?;
    Ok(bytes.bytes)
}

fn reserve_projection_memory(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "PROJECTION_MEMORY".into(),
        message: format!(
            "projection execution memory is exhausted: {}",
            error.message
        ),
        retryable: true,
    })
}

fn checked_add(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| projection_limit(message))
}

fn projection_limit(message: &str) -> StableError {
    error("PROJECTION_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn document() -> ProcessedDocument {
        let flattened = vec![serde_json::json!({
            "@id": "urn:person:ada",
            "@type": ["urn:type:Person"],
            "urn:name": [{"@value": "Ada"}],
            "urn:tags": [{"@value": "engineer"}, {"@value": "researcher"}]
        })];
        ProcessedDocument {
            profile: SEMANTIC_PROFILE.into(),
            context_digest: Digest::blake3(b"context"),
            expanded: flattened[0].clone(),
            canonical_json: "canonical".into(),
            dataset_digest: Digest::blake3(b"dataset"),
            flattened,
        }
    }

    fn projection() -> CompiledProjectionSet {
        compile_projection(
            &serde_json::json!({"rules": [{
                "rule_id": "person-v1",
                "target_type": "urn:type:Person",
                "target_kind": "entity",
                "fields": [
                    {"source": "@id", "target": "id", "datatype": "iri", "cardinality": "one", "required": true},
                    {"source": "urn:name", "target": "name", "datatype": "string", "cardinality": "one", "required": true},
                    {"source": "urn:tags", "target": "tags", "datatype": "string", "cardinality": "many"}
                ]
            }]}),
            SemanticLimits::default(),
        )
        .unwrap()
    }

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(1))
    }

    #[test]
    fn bounded_projection_reserves_before_execution_and_retains_output_charge() {
        let document = document();
        let projection = projection();
        let planning_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let plan = plan_projection_execution(
            &document,
            None,
            &projection,
            SemanticLimits::default(),
            16 * 1024 * 1024,
            deadline(),
            &planning_memory,
        )
        .unwrap();
        assert_eq!(plan.rows(), 1);
        assert_eq!(plan.extracted_values(), 4);
        assert_eq!(planning_memory.usage().used, 0);

        let required = plan
            .retained_bytes()
            .checked_add(plan.scratch_bytes())
            .unwrap();
        let insufficient = SharedMemoryBudget::new(required - 1);
        let error = plan
            .execute(
                &document,
                None,
                &projection,
                SemanticLimits::default(),
                deadline(),
                &insufficient,
            )
            .unwrap_err();
        assert_eq!(error.code, "PROJECTION_MEMORY");
        assert_eq!(insufficient.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let rows = plan
            .execute(
                &document,
                None,
                &projection,
                SemanticLimits::default(),
                deadline(),
                &exact,
            )
            .unwrap();
        let direct = execute_projection(
            &document,
            None,
            &projection,
            SemanticLimits::default(),
            deadline(),
        )
        .unwrap();
        assert_eq!(rows.rows(), direct);
        assert_eq!(rows.rows().len(), 1);
        assert_eq!(rows.rows()[0].fields["name"], "Ada");
        assert_eq!(rows.memory_bytes(), plan.retained_bytes());
        assert_eq!(exact.usage().used, plan.retained_bytes());
        drop(rows);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn projection_plan_rejects_drift_output_overflow_and_semantic_failure() {
        let document = document();
        let projection = projection();
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let plan = plan_projection_execution(
            &document,
            None,
            &projection,
            SemanticLimits::default(),
            16 * 1024 * 1024,
            deadline(),
            &memory,
        )
        .unwrap();

        let mut drifted = plan.clone();
        drifted.retained_bytes -= 1;
        assert_eq!(
            drifted
                .execute(
                    &document,
                    None,
                    &projection,
                    SemanticLimits::default(),
                    deadline(),
                    &memory,
                )
                .unwrap_err()
                .code,
            "PROJECTION_MEMORY_PLAN"
        );
        assert_eq!(memory.usage().used, 0);

        assert_eq!(
            plan_projection_execution(
                &document,
                None,
                &projection,
                SemanticLimits::default(),
                plan.encoded_upper_bytes() - 1,
                deadline(),
                &memory,
            )
            .unwrap_err()
            .code,
            "PROJECTION_LIMIT"
        );

        let mut missing = document;
        missing.flattened[0]
            .as_object_mut()
            .unwrap()
            .remove("urn:name");
        assert_eq!(
            plan_projection_execution(
                &missing,
                None,
                &projection,
                SemanticLimits::default(),
                16 * 1024 * 1024,
                deadline(),
                &memory,
            )
            .unwrap_err()
            .code,
            "PROJECTION_FAILED"
        );
        assert_eq!(memory.usage().used, 0);
    }
}
