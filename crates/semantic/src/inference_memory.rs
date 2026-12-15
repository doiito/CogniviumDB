use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use super::*;
use crate::document_memory::{
    allocation_bytes, cloned_json_heap_bytes, owned_json_heap_bytes, serialized_bytes,
    streamed_digest,
};

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;
const STATEMENT_ID_UPPER_BYTES: usize = 256;
const TRANSIENT_FIXED_BYTES: usize = 4 * 1024;
const TRANSIENT_MULTIPLIER: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InferenceExecutionPlan {
    document_digest: Digest,
    ontology_digest: Digest,
    limits: [usize; 5],
    shape: InferenceShape,
    statements: usize,
    planning_bytes: usize,
    retained_bytes: usize,
    scratch_bytes: usize,
    encoded_upper_bytes: usize,
}

#[derive(Debug)]
pub struct BoundedDerivedStatements {
    statements: Vec<DerivedStatement>,
    memory: MemoryReservation,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct InferenceShape {
    candidates: usize,
    maximum_reference_slots: usize,
    document_encoded_bytes: usize,
    ontology_encoded_bytes: usize,
}

impl InferenceExecutionPlan {
    pub const fn candidates(&self) -> usize {
        self.shape.candidates
    }

    pub const fn statements(&self) -> usize {
        self.statements
    }

    pub const fn planning_bytes(&self) -> usize {
        self.planning_bytes
    }

    pub const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub const fn scratch_bytes(&self) -> usize {
        self.scratch_bytes
    }

    pub const fn encoded_upper_bytes(&self) -> usize {
        self.encoded_upper_bytes
    }

    pub fn execution_memory_bytes(&self) -> Result<usize> {
        checked_add(
            self.retained_bytes,
            self.scratch_bytes,
            "ontology inference execution memory overflows",
        )
    }

    pub fn required_memory_bytes(&self) -> Result<usize> {
        Ok(self.planning_bytes.max(self.execution_memory_bytes()?))
    }

    pub fn execute(
        &self,
        document: &ProcessedDocument,
        ontology: &CompiledOntology,
        limits: SemanticLimits,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Result<BoundedDerivedStatements> {
        let recomputed = plan_inference_execution(document, ontology, limits, deadline, memory)?;
        if recomputed != *self {
            return Err(memory_plan_error(
                "ontology inference plan does not match its immutable inputs",
            ));
        }
        deadline.check()?;
        let mut output_memory = reserve_inference_memory(memory, self.execution_memory_bytes()?)?;
        let scratch_memory = output_memory
            .split_off(self.scratch_bytes)
            .map_err(|error| memory_plan_error(&error.message))?;
        deadline.check()?;
        let statements = infer_document(document, ontology, limits, deadline)?;
        let actual_retained = derived_statements_retained_bytes(&statements)?;
        let actual_encoded = serialized_bytes(&statements)?;
        if statements.len() != self.statements
            || actual_retained > self.retained_bytes
            || actual_encoded > self.encoded_upper_bytes
        {
            return Err(memory_plan_error(
                "ontology inference exceeded its admitted output plan",
            ));
        }
        drop(scratch_memory);
        Ok(BoundedDerivedStatements {
            statements,
            memory: output_memory,
        })
    }
}

impl BoundedDerivedStatements {
    pub fn statements(&self) -> &[DerivedStatement] {
        &self.statements
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (Vec<DerivedStatement>, MemoryReservation) {
        (self.statements, self.memory)
    }
}

pub fn inference_planning_memory_bytes(
    document: &ProcessedDocument,
    ontology: &CompiledOntology,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<usize> {
    let shape = inference_shape(document, ontology, limits, deadline)?;
    planning_memory_bytes(shape)
}

pub fn plan_inference_execution(
    document: &ProcessedDocument,
    ontology: &CompiledOntology,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<InferenceExecutionPlan> {
    deadline.check()?;
    let shape = inference_shape(document, ontology, limits, deadline)?;
    let planning_bytes = planning_memory_bytes(shape)?;
    let _planning_memory = reserve_inference_memory(memory, planning_bytes)?;
    deadline.check()?;

    let document_digest = streamed_digest(document)?;
    let ontology_digest = streamed_digest(ontology)?;
    let mut statement_ids = BTreeSet::new();
    let mut statement_heap_bytes = 0_usize;
    let mut encoded_upper_bytes = 2_usize;
    let observed_candidates =
        walk_inference_candidates(document, ontology, limits, deadline, |candidate| {
            let statement = build_derived_statement(candidate, ontology, limits)?;
            if statement_ids.insert(statement.statement_id.clone()) {
                statement_heap_bytes = checked_add(
                    statement_heap_bytes,
                    derived_statement_heap_bytes(&statement)?,
                    "ontology inference retained memory overflows",
                )?;
                encoded_upper_bytes = checked_add(
                    encoded_upper_bytes,
                    checked_add(
                        serialized_bytes(&statement)?,
                        1,
                        "ontology inference encoded bytes overflow",
                    )?,
                    "ontology inference encoded bytes overflow",
                )?;
            }
            Ok(())
        })?;
    if observed_candidates != shape.candidates {
        return Err(memory_plan_error(
            "ontology inference shape pass disagrees with candidate execution",
        ));
    }
    let statements = statement_ids.len();
    let vector_slots = allocation_bytes(checked_mul(
        checked_mul(
            statements,
            size_of::<DerivedStatement>(),
            "ontology inference result vector overflows",
        )?,
        2,
        "ontology inference result vector overflows",
    )?)?;
    let retained_bytes = checked_add(
        vector_slots,
        statement_heap_bytes,
        "ontology inference retained memory overflows",
    )?;
    let scratch_bytes = execution_scratch_bytes(shape, statements)?;
    deadline.check()?;
    Ok(InferenceExecutionPlan {
        document_digest,
        ontology_digest,
        limits: limits_array(limits),
        shape,
        statements,
        planning_bytes,
        retained_bytes,
        scratch_bytes,
        encoded_upper_bytes,
    })
}

pub fn derived_statements_retained_bytes(statements: &[DerivedStatement]) -> Result<usize> {
    let slots = allocation_bytes(checked_mul(
        statements.len(),
        size_of::<DerivedStatement>(),
        "ontology inference result vector overflows",
    )?)?;
    statements.iter().try_fold(slots, |total, statement| {
        checked_add(
            total,
            derived_statement_heap_bytes(statement)?,
            "ontology inference retained memory overflows",
        )
    })
}

pub fn derived_statement_retained_bytes(statement: &DerivedStatement) -> Result<usize> {
    checked_add(
        checked_mul(
            size_of::<DerivedStatement>(),
            2,
            "ontology inference statement memory overflows",
        )?,
        checked_add(
            ALLOCATION_OVERHEAD_BYTES,
            derived_statement_heap_bytes(statement)?,
            "ontology inference statement memory overflows",
        )?,
        "ontology inference statement memory overflows",
    )
}

/// Returns a stable upper bound for the heap retained by cloning a derived
/// statement, independent of source allocation capacities.
pub fn derived_statement_cloned_retained_bytes(statement: &DerivedStatement) -> Result<usize> {
    let mut heap = cloned_json_heap_bytes(&statement.object)?;
    for value in [
        &statement.statement_id,
        &statement.subject,
        &statement.predicate,
        &statement.rule,
        &statement.ontology_digest.algorithm,
        &statement.ontology_digest.value,
    ] {
        heap = checked_add(
            heap,
            cloned_allocation_bytes(value.len())?,
            "ontology cloned statement memory overflows",
        )?;
    }
    heap = checked_add(
        heap,
        cloned_allocation_bytes(checked_mul(
            statement.premises.len(),
            size_of::<String>(),
            "ontology cloned premise vector overflows",
        )?)?,
        "ontology cloned statement memory overflows",
    )?;
    for premise in &statement.premises {
        heap = checked_add(
            heap,
            cloned_allocation_bytes(premise.len())?,
            "ontology cloned statement memory overflows",
        )?;
    }
    checked_add(
        checked_mul(
            size_of::<DerivedStatement>(),
            2,
            "ontology cloned statement memory overflows",
        )?,
        checked_add(
            ALLOCATION_OVERHEAD_BYTES,
            heap,
            "ontology cloned statement memory overflows",
        )?,
        "ontology cloned statement memory overflows",
    )
}

fn derived_statement_heap_bytes(statement: &DerivedStatement) -> Result<usize> {
    let mut total = owned_json_heap_bytes(&statement.object)?;
    for value in [
        &statement.statement_id,
        &statement.subject,
        &statement.predicate,
        &statement.rule,
        &statement.ontology_digest.algorithm,
        &statement.ontology_digest.value,
    ] {
        total = checked_add(
            total,
            allocation_bytes(value.capacity())?,
            "ontology inference statement memory overflows",
        )?;
    }
    total = checked_add(
        total,
        allocation_bytes(checked_mul(
            statement.premises.capacity(),
            size_of::<String>(),
            "ontology inference premise vector overflows",
        )?)?,
        "ontology inference statement memory overflows",
    )?;
    statement.premises.iter().try_fold(total, |total, premise| {
        checked_add(
            total,
            allocation_bytes(premise.capacity())?,
            "ontology inference statement memory overflows",
        )
    })
}

fn cloned_allocation_bytes(bytes: usize) -> Result<usize> {
    allocation_bytes(checked_mul(
        bytes,
        2,
        "ontology cloned allocation memory overflows",
    )?)
}

fn inference_shape(
    document: &ProcessedDocument,
    ontology: &CompiledOntology,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<InferenceShape> {
    deadline.check()?;
    let mut shape = InferenceShape {
        document_encoded_bytes: serialized_bytes(document)?,
        ontology_encoded_bytes: serialized_bytes(ontology)?,
        ..InferenceShape::default()
    };
    for node in &document.flattened {
        deadline.check()?;
        let object = node
            .as_object()
            .ok_or_else(|| error("INVALID_CANONICAL_NODE", "canonical node must be an object"))?;
        let Some(subject) = object.get("@id").and_then(Value::as_str) else {
            continue;
        };
        validate_named_iri(subject, "canonical node ID")?;
        match object.get("@type") {
            None | Some(Value::Null) => {}
            Some(Value::String(value)) => {
                add_shape_candidates(
                    &mut shape,
                    ontology.superclasses.get(value).map_or(0, Vec::len),
                    limits,
                )?;
                shape.maximum_reference_slots = shape.maximum_reference_slots.max(1);
            }
            Some(Value::Array(values)) => {
                shape.maximum_reference_slots = shape.maximum_reference_slots.max(values.len());
                for value in values {
                    let value = value
                        .as_str()
                        .ok_or_else(|| error("INVALID_CANONICAL_NODE", "expected string array"))?;
                    add_shape_candidates(
                        &mut shape,
                        ontology.superclasses.get(value).map_or(0, Vec::len),
                        limits,
                    )?;
                }
            }
            Some(_) => {
                return Err(error(
                    "INVALID_CANONICAL_NODE",
                    "expected string or string array",
                ));
            }
        }
        for (raw_predicate, raw_values) in object {
            if raw_predicate.starts_with('@') {
                continue;
            }
            let predicate = ontology
                .aliases
                .get(raw_predicate)
                .map_or(raw_predicate.as_str(), String::as_str);
            let values = value_count(raw_values);
            shape.maximum_reference_slots = shape.maximum_reference_slots.max(values);
            if predicate != raw_predicate {
                add_shape_candidates(&mut shape, values, limits)?;
            }
            if let Some(properties) = ontology.superproperties.get(predicate) {
                add_shape_candidates(
                    &mut shape,
                    checked_mul(
                        properties.len(),
                        values,
                        "ontology inference candidate count overflows",
                    )?,
                    limits,
                )?;
            }
            if let Some(domains) = ontology.domains.get(predicate) {
                add_shape_candidates(&mut shape, domains.len(), limits)?;
            }
            if let Some(ranges) = ontology.ranges.get(predicate) {
                add_shape_candidates(
                    &mut shape,
                    checked_mul(
                        ranges.len(),
                        target_value_count(raw_values),
                        "ontology inference candidate count overflows",
                    )?,
                    limits,
                )?;
            }
            deadline.check()?;
        }
    }
    Ok(shape)
}

fn add_shape_candidates(
    shape: &mut InferenceShape,
    count: usize,
    limits: SemanticLimits,
) -> Result<()> {
    shape.candidates = checked_add(
        shape.candidates,
        count,
        "ontology inference candidate count overflows",
    )?;
    if shape.candidates > limits.max_values {
        return Err(error(
            "ONTOLOGY_LIMIT",
            "inference candidate work budget exceeded",
        ));
    }
    Ok(())
}

fn value_count(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Array(values) => values.len(),
        _ => 1,
    }
}

fn target_value_count(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Array(values) => values
            .iter()
            .filter(|value| target_iri(value).is_some())
            .count(),
        value => usize::from(target_iri(value).is_some()),
    }
}

fn target_iri(value: &Value) -> Option<&str> {
    value
        .as_object()
        .and_then(|entry| entry.get("@id"))
        .and_then(Value::as_str)
}

fn planning_memory_bytes(shape: InferenceShape) -> Result<usize> {
    checked_add(
        dedup_memory_bytes(shape.candidates)?,
        transient_memory_bytes(shape)?,
        "ontology inference planning memory overflows",
    )
}

fn execution_scratch_bytes(shape: InferenceShape, statements: usize) -> Result<usize> {
    checked_add(
        dedup_memory_bytes(statements)?,
        transient_memory_bytes(shape)?,
        "ontology inference scratch memory overflows",
    )
}

fn dedup_memory_bytes(entries: usize) -> Result<usize> {
    checked_mul(
        entries,
        checked_add(
            TREE_ENTRY_UPPER_BYTES,
            STATEMENT_ID_UPPER_BYTES,
            "ontology inference dedup entry overflows",
        )?,
        "ontology inference dedup memory overflows",
    )
}

fn transient_memory_bytes(shape: InferenceShape) -> Result<usize> {
    let serialized = checked_add(
        shape.document_encoded_bytes,
        shape.ontology_encoded_bytes,
        "ontology inference transient input bytes overflow",
    )?;
    let candidate = checked_mul(
        checked_add(
            serialized,
            TRANSIENT_FIXED_BYTES,
            "ontology inference transient input bytes overflow",
        )?,
        TRANSIENT_MULTIPLIER,
        "ontology inference transient memory overflows",
    )?;
    let references = checked_mul(
        shape.maximum_reference_slots,
        size_of::<&Value>() * 2,
        "ontology inference reference memory overflows",
    )?;
    checked_add(
        candidate,
        checked_add(
            references,
            ALLOCATION_OVERHEAD_BYTES,
            "ontology inference transient memory overflows",
        )?,
        "ontology inference transient memory overflows",
    )
}

fn limits_array(limits: SemanticLimits) -> [usize; 5] {
    [
        limits.max_bytes,
        limits.max_depth,
        limits.max_nodes,
        limits.max_terms,
        limits.max_values,
    ]
}

fn reserve_inference_memory(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "ONTOLOGY_MEMORY".into(),
        message: format!("ontology inference memory is exhausted: {}", error.message),
        retryable: true,
    })
}

fn checked_add(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| memory_plan_error(message))
}

fn checked_mul(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| memory_plan_error(message))
}

fn memory_plan_error(message: &str) -> StableError {
    error("ONTOLOGY_MEMORY_PLAN", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(2))
    }

    fn inputs() -> (ProcessedDocument, CompiledOntology) {
        let limits = SemanticLimits::default();
        let context = compile_context(
            &serde_json::json!({"@context": {
                "@vocab": "urn:type:",
                "employer": {"@id": "urn:employer", "@type": "@id"}
            }}),
            limits,
        )
        .unwrap();
        let node = serde_json::json!({
            "@id": "urn:employee:1",
            "@type": "Employee",
            "employer": "urn:organization:1"
        });
        // Persisted legacy inputs retain duplicate node definitions, so the
        // inference budget must still charge their work before deduplication.
        let processed = process_document_for_profile(
            &Value::Array(vec![node.clone(), node]),
            &context,
            limits,
            deadline(),
            ProcessingProfile::Legacy,
        )
        .unwrap();
        let ontology = compile_ontology(
            &serde_json::json!({"axioms": [
                {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
                {"kind": "alias", "subject": "urn:employer", "object": "urn:worksFor"},
                {"kind": "subproperty", "subject": "urn:worksFor", "object": "urn:relatedTo"},
                {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Person"},
                {"kind": "range", "subject": "urn:worksFor", "object": "urn:type:Organization"}
            ]}),
            limits,
            deadline(),
        )
        .unwrap();
        (processed, ontology)
    }

    #[test]
    fn bounded_inference_admits_planning_and_output_with_exact_owners() {
        let (document, ontology) = inputs();
        let limits = SemanticLimits::default();
        let planning =
            inference_planning_memory_bytes(&document, &ontology, limits, deadline()).unwrap();
        let short_planning = SharedMemoryBudget::new(planning - 1);
        let error =
            plan_inference_execution(&document, &ontology, limits, deadline(), &short_planning)
                .unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_MEMORY");
        assert_eq!(short_planning.usage().used, 0);

        let generous = SharedMemoryBudget::new(64 * 1024 * 1024);
        let plan =
            plan_inference_execution(&document, &ontology, limits, deadline(), &generous).unwrap();
        assert!(plan.candidates() > plan.statements());
        assert_eq!(generous.usage().used, 0);
        let required = plan.required_memory_bytes().unwrap();
        let short = SharedMemoryBudget::new(required - 1);
        let error = plan
            .execute(&document, &ontology, limits, deadline(), &short)
            .unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_MEMORY");
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let bounded = plan
            .execute(&document, &ontology, limits, deadline(), &exact)
            .unwrap();
        let expected = infer_document(&document, &ontology, limits, deadline()).unwrap();
        assert_eq!(bounded.statements(), expected);
        assert_eq!(bounded.memory_bytes(), plan.retained_bytes());
        assert_eq!(exact.usage().used, plan.retained_bytes());
        assert!(
            derived_statements_retained_bytes(bounded.statements()).unwrap()
                <= plan.retained_bytes()
        );
        drop(bounded);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn cloned_statement_size_is_stable_across_serialization() {
        let (document, ontology) = inputs();
        let statement = infer_document(&document, &ontology, SemanticLimits::default(), deadline())
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let serialized = serde_json::to_vec(&statement).unwrap();
        let round_trip: DerivedStatement = serde_json::from_slice(&serialized).unwrap();
        let planned = derived_statement_cloned_retained_bytes(&statement).unwrap();
        assert_eq!(
            planned,
            derived_statement_cloned_retained_bytes(&round_trip).unwrap()
        );
        assert!(derived_statement_retained_bytes(&statement.clone()).unwrap() <= planned);
    }

    #[test]
    fn inference_plan_binds_full_inputs_and_refunds_drift() {
        let (document, ontology) = inputs();
        let limits = SemanticLimits::default();
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let plan =
            plan_inference_execution(&document, &ontology, limits, deadline(), &memory).unwrap();

        let mut changed_document = document.clone();
        changed_document.canonical_json.push(' ');
        let error = plan
            .execute(&changed_document, &ontology, limits, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let mut forged_ontology = ontology.clone();
        let values = forged_ontology
            .superclasses
            .get_mut("urn:type:Employee")
            .unwrap();
        values[0] = "urn:type:Leader".into();
        let error = plan
            .execute(&document, &forged_ontology, limits, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let tighter = SemanticLimits {
            max_nodes: limits.max_nodes - 1,
            ..limits
        };
        let error = plan
            .execute(&document, &ontology, tighter, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let error = plan
            .execute(
                &document,
                &ontology,
                limits,
                Deadline::after(Duration::ZERO),
                &memory,
            )
            .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn candidate_work_is_bounded_before_dedup_allocation() {
        let (document, ontology) = inputs();
        let observed =
            infer_document(&document, &ontology, SemanticLimits::default(), deadline()).unwrap();
        let limits = SemanticLimits {
            max_values: observed.len(),
            ..SemanticLimits::default()
        };
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let error = plan_inference_execution(&document, &ontology, limits, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_LIMIT");
        assert_eq!(memory.usage().used, 0);
        let error = infer_document(&document, &ontology, limits, deadline()).unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_LIMIT");
    }
}
