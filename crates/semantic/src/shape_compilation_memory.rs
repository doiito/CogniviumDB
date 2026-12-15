use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use super::*;
use crate::document_memory::{allocation_bytes, serialized_bytes, streamed_digest};

const TREE_ENTRY_UPPER_BYTES: usize = 512;
const COMPILATION_FIXED_UPPER_BYTES: usize = 256 * 1024;
const INPUT_TRANSIENT_MULTIPLIER: usize = 8;
const ENCODED_TRANSIENT_MULTIPLIER: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShapeCompilationPlan {
    profile: ShapeProfile,
    document_digest: Digest,
    compiled_digest: Digest,
    limits: [usize; 5],
    input_encoded_bytes: usize,
    input_clone_bytes: usize,
    planning_bytes: usize,
    retained_bytes: usize,
    encoded_upper_bytes: usize,
}

#[derive(Debug)]
pub struct BoundedCompiledShapeSet {
    compiled: CompiledShapeSet,
    memory: MemoryReservation,
}

impl ShapeCompilationPlan {
    pub const fn planning_bytes(&self) -> usize {
        self.planning_bytes
    }

    pub const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub const fn encoded_upper_bytes(&self) -> usize {
        self.encoded_upper_bytes
    }

    pub fn execute(
        &self,
        document: &Value,
        limits: SemanticLimits,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Result<BoundedCompiledShapeSet> {
        let recomputed =
            plan_shape_compilation_for_profile(document, limits, deadline, memory, self.profile)?;
        if recomputed != *self {
            return Err(memory_plan_error(
                "ShapeSet compilation plan does not match its immutable inputs",
            ));
        }
        deadline.check()?;
        let mut owner = reserve_shape_compilation_memory(memory, self.planning_bytes)?;
        let compiled = compile_shapes_at_deadline(document, limits, deadline, self.profile)?;
        let actual_retained = compiled_shape_set_retained_bytes(&compiled)?;
        let actual_encoded = serialized_bytes(&compiled)?;
        let actual_digest = streamed_digest(&compiled)?;
        if actual_retained > self.retained_bytes
            || actual_encoded > self.encoded_upper_bytes
            || actual_digest != self.compiled_digest
            || self.retained_bytes > self.planning_bytes
        {
            return Err(memory_plan_error(
                "ShapeSet compilation exceeded its admitted output plan",
            ));
        }
        owner
            .shrink(self.planning_bytes - self.retained_bytes)
            .map_err(|error| memory_plan_error(&error.message))?;
        Ok(BoundedCompiledShapeSet {
            compiled,
            memory: owner,
        })
    }
}

impl BoundedCompiledShapeSet {
    pub const fn compiled(&self) -> &CompiledShapeSet {
        &self.compiled
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (CompiledShapeSet, MemoryReservation) {
        (self.compiled, self.memory)
    }
}

pub fn plan_shape_compilation(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ShapeCompilationPlan> {
    plan_shape_compilation_for_profile(document, limits, deadline, memory, ShapeProfile::RdfTerms)
}

pub fn plan_shape_compilation_for_profile(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    profile: ShapeProfile,
) -> Result<ShapeCompilationPlan> {
    deadline.check()?;
    let input_encoded_bytes = validate_limits(document, limits)?;
    let input_clone_bytes = json_value_cloned_retained_bytes(document)?;
    let planning_bytes = checked_add(
        COMPILATION_FIXED_UPPER_BYTES,
        checked_add(
            checked_mul(
                input_clone_bytes,
                INPUT_TRANSIENT_MULTIPLIER,
                "ShapeSet compilation input memory overflows",
            )?,
            checked_mul(
                input_encoded_bytes,
                ENCODED_TRANSIENT_MULTIPLIER,
                "ShapeSet compilation encoded memory overflows",
            )?,
            "ShapeSet compilation memory overflows",
        )?,
        "ShapeSet compilation memory overflows",
    )?;
    let _planning_owner = reserve_shape_compilation_memory(memory, planning_bytes)?;
    deadline.check()?;
    let compiled = compile_shapes_at_deadline(document, limits, deadline, profile)?;
    let retained_bytes = compiled_shape_set_retained_bytes(&compiled)?;
    if retained_bytes > planning_bytes {
        return Err(memory_plan_error(
            "ShapeSet compilation planning bound was lower than its output",
        ));
    }
    Ok(ShapeCompilationPlan {
        profile,
        document_digest: streamed_digest(document)?,
        compiled_digest: streamed_digest(&compiled)?,
        limits: limits_array(limits),
        input_encoded_bytes,
        input_clone_bytes,
        planning_bytes,
        retained_bytes,
        encoded_upper_bytes: serialized_bytes(&compiled)?,
    })
}

pub fn compiled_shape_set_retained_bytes(compiled: &CompiledShapeSet) -> Result<usize> {
    let mut bytes = allocation_bytes(checked_mul(
        size_of::<CompiledShapeSet>(),
        2,
        "ShapeSet compiled record memory overflows",
    )?)?;
    for value in [
        &compiled.profile,
        &compiled.canonical_document,
        &compiled.digest.algorithm,
        &compiled.digest.value,
    ] {
        bytes = checked_add(
            bytes,
            cloned_string_bytes(value.len())?,
            "ShapeSet compiled strings overflow",
        )?;
    }
    bytes = checked_add(
        bytes,
        allocation_bytes(checked_mul(
            compiled.shapes.len(),
            checked_mul(
                size_of::<NodeShape>(),
                2,
                "ShapeSet node vector memory overflows",
            )?,
            "ShapeSet node vector memory overflows",
        )?)?,
        "ShapeSet compiled memory overflows",
    )?;
    for shape in &compiled.shapes {
        bytes = checked_add(
            bytes,
            cloned_string_bytes(shape.shape_id.len())?,
            "ShapeSet node strings overflow",
        )?;
        for ignored in &shape.ignored_properties {
            bytes = checked_add(
                bytes,
                checked_add(
                    TREE_ENTRY_UPPER_BYTES,
                    cloned_string_bytes(ignored.len())?,
                    "ShapeSet ignored-property entry overflows",
                )?,
                "ShapeSet ignored-property map overflows",
            )?;
        }
        bytes = checked_add(
            bytes,
            allocation_bytes(checked_mul(
                shape.properties.len(),
                checked_mul(
                    size_of::<PropertyShape>(),
                    2,
                    "ShapeSet property vector memory overflows",
                )?,
                "ShapeSet property vector memory overflows",
            )?)?,
            "ShapeSet property vector overflows",
        )?;
        for property in &shape.properties {
            bytes = checked_add(
                bytes,
                cloned_string_bytes(property.path.len())?,
                "ShapeSet property strings overflow",
            )?;
            if let Some(message) = &property.message {
                bytes = checked_add(
                    bytes,
                    cloned_string_bytes(message.len())?,
                    "ShapeSet property strings overflow",
                )?;
            }
            bytes = checked_add(
                bytes,
                allocation_bytes(checked_mul(
                    property.allowed_values.len(),
                    checked_mul(
                        size_of::<Value>(),
                        2,
                        "ShapeSet allowed-values vector overflows",
                    )?,
                    "ShapeSet allowed-values vector overflows",
                )?)?,
                "ShapeSet allowed-values memory overflows",
            )?;
            for value in &property.allowed_values {
                bytes = checked_add(
                    bytes,
                    json_value_cloned_retained_bytes(value)?,
                    "ShapeSet allowed value memory overflows",
                )?;
            }
            if let Some(value) = &property.has_value {
                bytes = checked_add(
                    bytes,
                    json_value_cloned_retained_bytes(value)?,
                    "ShapeSet required value memory overflows",
                )?;
            }
        }
    }
    Ok(bytes)
}

fn cloned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(checked_mul(
        len,
        2,
        "ShapeSet cloned string memory overflows",
    )?)
}

fn reserve_shape_compilation_memory(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "SHAPE_MEMORY".into(),
        message: format!(
            "ShapeSet compilation memory is exhausted: {}",
            error.message
        ),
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

fn checked_add(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| memory_plan_error(message))
}

fn checked_mul(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| memory_plan_error(message))
}

fn memory_plan_error(message: &str) -> StableError {
    error("SHAPE_MEMORY_PLAN", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document() -> Value {
        serde_json::json!({
            "shapes": [{
                "shape_id": "employee",
                "target": "entity",
                "closed": true,
                "ignored_properties": ["id"],
                "properties": [{
                    "path": "name",
                    "min_count": 1,
                    "max_count": 1,
                    "datatype": "string",
                    "in": ["Alice", "Bob"],
                    "message": "name is required"
                }]
            }]
        })
    }

    #[test]
    fn shape_compilation_is_prepaid_bound_and_content_bound() {
        let document = document();
        let limits = SemanticLimits::default();
        let generous = SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = Deadline::after(std::time::Duration::from_secs(1));
        let plan = plan_shape_compilation(&document, limits, deadline, &generous).unwrap();
        assert_eq!(generous.usage().used, 0);

        let short = SharedMemoryBudget::new(plan.planning_bytes() - 1);
        let error = plan
            .execute(&document, limits, deadline, &short)
            .unwrap_err();
        assert_eq!(error.code, "SHAPE_MEMORY");
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(plan.planning_bytes());
        let bounded = plan.execute(&document, limits, deadline, &exact).unwrap();
        assert_eq!(bounded.memory_bytes(), plan.retained_bytes());
        assert_eq!(
            bounded.compiled(),
            &compile_shapes(&document, limits).unwrap()
        );
        assert_eq!(exact.usage().used, plan.retained_bytes());

        let mut changed = document.clone();
        changed["shapes"][0]["properties"][0]["path"] = Value::String("title".into());
        assert_eq!(
            plan.execute(&changed, limits, deadline, &generous)
                .unwrap_err()
                .code,
            "SHAPE_MEMORY_PLAN"
        );
        let mut changed_limits = limits;
        changed_limits.max_values -= 1;
        assert_eq!(
            plan.execute(&document, changed_limits, deadline, &generous)
                .unwrap_err()
                .code,
            "SHAPE_MEMORY_PLAN"
        );
        assert_eq!(
            plan_shape_compilation(
                &document,
                limits,
                Deadline::after(std::time::Duration::ZERO),
                &generous,
            )
            .unwrap_err()
            .code,
            "DEADLINE_EXCEEDED"
        );
        assert_eq!(generous.usage().used, 0);
        drop(bounded);
        assert_eq!(exact.usage().used, 0);
    }
}
