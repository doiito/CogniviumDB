use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;
use crate::document_memory::{allocation_bytes, streamed_digest};

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;
const VALIDATION_FIXED_SCRATCH_BYTES: usize = 4 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShapeValidationPlan {
    input: ShapeInput,
    shapes_digest: Digest,
    node_digest: Digest,
    target: ShapeTarget,
    limits: [usize; 5],
    checked_values: usize,
    scratch_bytes: usize,
    first_violation: Option<FirstViolationPlan>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FirstViolationPlan {
    digest: [u8; 32],
    retained_bytes: usize,
}

#[derive(Debug)]
pub struct BoundedShapeValidation {
    checked_values: usize,
    violation: Option<ValidationViolation>,
    memory: MemoryReservation,
}

impl ShapeValidationPlan {
    pub const fn checked_values(&self) -> usize {
        self.checked_values
    }

    pub const fn scratch_bytes(&self) -> usize {
        self.scratch_bytes
    }

    pub fn retained_bytes(&self) -> usize {
        self.first_violation
            .as_ref()
            .map_or(0, |violation| violation.retained_bytes)
    }

    pub fn required_memory_bytes(&self) -> Result<usize> {
        checked_add(
            self.scratch_bytes,
            self.retained_bytes(),
            "Shape validation memory overflows",
        )
    }

    pub fn execute(
        &self,
        shapes: &CompiledShapeSet,
        target: ShapeTarget,
        node: &Value,
        limits: SemanticLimits,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Result<BoundedShapeValidation> {
        let recomputed = plan_shape_validation_with_input(
            shapes, target, node, limits, deadline, memory, self.input,
        )?;
        if recomputed != *self {
            return Err(memory_plan_error(
                "Shape validation plan does not match its immutable inputs",
            ));
        }
        deadline.check()?;
        let mut output_owner = reserve_shape_memory(memory, self.required_memory_bytes()?)?;
        let scratch_owner = output_owner
            .split_off(self.scratch_bytes)
            .map_err(|error| memory_plan_error(&error.message))?;
        let mut violation = None;
        let checked_values = visit_node_violations(
            shapes,
            target,
            node,
            limits,
            deadline,
            self.input,
            &mut |shape, path, constraint, message| {
                if violation.is_none() {
                    violation = Some(ValidationViolation {
                        shape_id: shape.shape_id.clone(),
                        path: path.to_owned(),
                        constraint: constraint.to_owned(),
                        severity: "violation".into(),
                        message: message.to_owned(),
                    });
                }
            },
        )?;
        let actual = violation.as_ref().map(first_violation_plan).transpose()?;
        if checked_values != self.checked_values
            || actual != self.first_violation
            || output_owner.bytes() != self.retained_bytes()
        {
            return Err(memory_plan_error(
                "Shape validation exceeded its admitted output plan",
            ));
        }
        drop(scratch_owner);
        Ok(BoundedShapeValidation {
            checked_values,
            violation,
            memory: output_owner,
        })
    }
}

impl BoundedShapeValidation {
    pub const fn checked_values(&self) -> usize {
        self.checked_values
    }

    pub fn violation(&self) -> Option<&ValidationViolation> {
        self.violation.as_ref()
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (Option<ValidationViolation>, MemoryReservation) {
        (self.violation, self.memory)
    }
}

pub fn plan_shape_validation(
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    node: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ShapeValidationPlan> {
    plan_shape_validation_with_input(
        shapes,
        target,
        node,
        limits,
        deadline,
        memory,
        ShapeInput::Json,
    )
}

pub fn plan_semantic_shape_validation(
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    node: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ShapeValidationPlan> {
    plan_shape_validation_with_input(
        shapes,
        target,
        node,
        limits,
        deadline,
        memory,
        ShapeInput::for_semantic(shapes)?,
    )
}

fn plan_shape_validation_with_input(
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    node: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    input: ShapeInput,
) -> Result<ShapeValidationPlan> {
    deadline.check()?;
    let mut scratch_bytes = shape_validation_scratch_bytes(shapes, target)?;
    if input == ShapeInput::RdfProperties
        && shapes.shapes.iter().any(|shape| shape.target == target)
    {
        validate_limits(node, limits)?;
        scratch_bytes = checked_add(
            scratch_bytes,
            shape_properties::scratch_bytes(node, deadline)?,
            "Shape RDF property scratch overflows",
        )?;
    }
    if input == ShapeInput::RdfTerms && shapes.shapes.iter().any(|shape| shape.target == target) {
        validate_limits(node, limits)?;
        scratch_bytes = checked_add(
            scratch_bytes,
            shape_terms::scratch_bytes(node, shapes, target, deadline)?,
            "canonical RDF item scratch overflows",
        )?;
    }
    let _scratch_owner = reserve_shape_memory(memory, scratch_bytes)?;
    let mut first_violation = None;
    let checked_values = visit_node_violations(
        shapes,
        target,
        node,
        limits,
        deadline,
        input,
        &mut |shape, path, constraint, message| {
            if first_violation.is_none() {
                first_violation = Some(first_violation_parts(
                    &shape.shape_id,
                    path,
                    constraint,
                    message,
                ));
            }
        },
    )?;
    Ok(ShapeValidationPlan {
        input,
        shapes_digest: streamed_digest(shapes)?,
        node_digest: streamed_digest(node)?,
        target,
        limits: limits_array(limits),
        checked_values,
        scratch_bytes,
        first_violation: first_violation.transpose()?,
    })
}

fn shape_validation_scratch_bytes(shapes: &CompiledShapeSet, target: ShapeTarget) -> Result<usize> {
    let maximum_entries = shapes
        .shapes
        .iter()
        .filter(|shape| shape.target == target && shape.closed)
        .try_fold(0_usize, |maximum, shape| {
            let entries = checked_add(
                shape.properties.len(),
                shape.ignored_properties.len(),
                "Shape closed-property count overflows",
            )?;
            Ok::<_, StableError>(maximum.max(entries))
        })?;
    checked_add(
        VALIDATION_FIXED_SCRATCH_BYTES,
        checked_add(
            ALLOCATION_OVERHEAD_BYTES,
            checked_mul(
                maximum_entries,
                TREE_ENTRY_UPPER_BYTES,
                "Shape closed-property scratch overflows",
            )?,
            "Shape validation scratch overflows",
        )?,
        "Shape validation scratch overflows",
    )
}

fn first_violation_plan(violation: &ValidationViolation) -> Result<FirstViolationPlan> {
    first_violation_parts(
        &violation.shape_id,
        &violation.path,
        &violation.constraint,
        &violation.message,
    )
}

fn first_violation_parts(
    shape_id: &str,
    path: &str,
    constraint: &str,
    message: &str,
) -> Result<FirstViolationPlan> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(
        &mut writer,
        &(shape_id, path, constraint, "violation", message),
    )
    .map_err(|source| error("SHAPE_MEMORY_PLAN", source.to_string()))?;
    let mut retained_bytes = allocation_bytes(checked_mul(
        size_of::<ValidationViolation>(),
        2,
        "Shape violation memory overflows",
    )?)?;
    for value in [shape_id, path, constraint, "violation", message] {
        retained_bytes = checked_add(
            retained_bytes,
            cloned_string_bytes(value.len())?,
            "Shape violation strings overflow",
        )?;
    }
    Ok(FirstViolationPlan {
        digest: writer.finish().0,
        retained_bytes,
    })
}

fn cloned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(checked_mul(
        len,
        2,
        "Shape violation string memory overflows",
    )?)
}

fn reserve_shape_memory(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "SHAPE_MEMORY".into(),
        message: format!("Shape validation memory is exhausted: {}", error.message),
        retryable: true,
    })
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

fn memory_plan_error(message: &str) -> StableError {
    error("SHAPE_MEMORY_PLAN", message)
}

fn checked_add(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| memory_plan_error(message))
}

fn checked_mul(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| memory_plan_error(message))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(1))
    }

    fn shapes() -> CompiledShapeSet {
        compile_shapes(
            &serde_json::json!({"shapes": [{
                "shape_id": "person",
                "target": "observation",
                "closed": true,
                "ignored_properties": ["@id", "@type"],
                "properties": [
                    {"path": "urn:name", "min_count": 1, "max_count": 1, "datatype": "string", "min_length": 2},
                    {"path": "urn:age", "datatype": "integer", "min_inclusive": 0}
                ]
            }]}),
            SemanticLimits::default(),
        )
        .unwrap()
    }

    #[test]
    fn bounded_shape_validation_matches_first_violation_and_owner_lifetime() {
        let shapes = shapes();
        let node = serde_json::json!({
            "@id": "urn:person:1",
            "@type": ["urn:type:Person"],
            "urn:name": ["A", "Ada"],
            "urn:age": -1
        });
        let limits = SemanticLimits::default();
        let generous = SharedMemoryBudget::new(64 * 1024 * 1024);
        let plan = plan_shape_validation(
            &shapes,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline(),
            &generous,
        )
        .unwrap();
        assert_eq!(generous.usage().used, 0);
        assert!(plan.retained_bytes() > 0);
        let legacy =
            validate_node(&shapes, ShapeTarget::Observation, &node, limits, deadline()).unwrap();

        let exact = SharedMemoryBudget::new(plan.required_memory_bytes().unwrap());
        let bounded = plan
            .execute(
                &shapes,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline(),
                &exact,
            )
            .unwrap();
        assert_eq!(bounded.violation(), legacy.violations.first());
        assert_eq!(bounded.checked_values(), legacy.checked_values);
        assert_eq!(bounded.memory_bytes(), plan.retained_bytes());
        assert_eq!(exact.usage().used, plan.retained_bytes());
        drop(bounded);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn shape_validation_rejects_short_memory_and_input_drift_without_leaks() {
        let shapes = shapes();
        let node = serde_json::json!({
            "@id": "urn:person:1",
            "@type": ["urn:type:Person"],
            "urn:name": "Ada",
            "urn:age": 42
        });
        let limits = SemanticLimits::default();
        let generous = SharedMemoryBudget::new(64 * 1024 * 1024);
        let plan = plan_shape_validation(
            &shapes,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline(),
            &generous,
        )
        .unwrap();
        assert_eq!(plan.retained_bytes(), 0);

        let short = SharedMemoryBudget::new(plan.scratch_bytes() - 1);
        let error = plan_shape_validation(
            &shapes,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline(),
            &short,
        )
        .unwrap_err();
        assert_eq!(error.code, "SHAPE_MEMORY");
        assert_eq!(short.usage().used, 0);

        let mut changed_node = node.clone();
        changed_node["urn:age"] = serde_json::json!(43);
        let error = plan
            .execute(
                &shapes,
                ShapeTarget::Observation,
                &changed_node,
                limits,
                deadline(),
                &generous,
            )
            .unwrap_err();
        assert_eq!(error.code, "SHAPE_MEMORY_PLAN");
        assert_eq!(generous.usage().used, 0);

        let mut forged = shapes.clone();
        forged.shapes[0].properties[0].min_length = Some(3);
        let error = plan
            .execute(
                &forged,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline(),
                &generous,
            )
            .unwrap_err();
        assert_eq!(error.code, "SHAPE_MEMORY_PLAN");
        assert_eq!(generous.usage().used, 0);
    }

    #[test]
    fn shape_validation_preserves_limit_and_deadline_errors_with_zero_output() {
        let shapes = shapes();
        let node = serde_json::json!({
            "@id": "urn:person:1",
            "@type": ["urn:type:Person"],
            "urn:name": ["Ada", "Grace"],
            "urn:age": 42
        });
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let limits = SemanticLimits {
            max_values: 1,
            ..SemanticLimits::default()
        };
        let error = plan_shape_validation(
            &shapes,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline(),
            &memory,
        )
        .unwrap_err();
        assert_eq!(error.code, "SHAPE_LIMIT");
        assert_eq!(memory.usage().used, 0);

        let error = plan_shape_validation(
            &shapes,
            ShapeTarget::Observation,
            &node,
            SemanticLimits::default(),
            Deadline::after(Duration::ZERO),
            &memory,
        )
        .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert_eq!(memory.usage().used, 0);
    }
}
