use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use super::*;
use crate::document_memory::{allocation_bytes, serialized_bytes, streamed_digest};

const COMPILATION_FIXED_UPPER_BYTES: usize = 512 * 1024;
const INPUT_TRANSIENT_MULTIPLIER: usize = 16;
const ENCODED_TRANSIENT_MULTIPLIER: usize = 8;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ProjectionInputStats {
    rules: usize,
    fields: usize,
    max_string_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionCompilationPlan {
    document_digest: Digest,
    compiled_digest: Digest,
    limits: [usize; 5],
    stats: ProjectionInputStats,
    input_encoded_bytes: usize,
    input_clone_bytes: usize,
    planning_bytes: usize,
    retained_bytes: usize,
    encoded_upper_bytes: usize,
}

#[derive(Debug)]
pub struct BoundedCompiledProjectionSet {
    compiled: CompiledProjectionSet,
    memory: MemoryReservation,
}

impl ProjectionCompilationPlan {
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
    ) -> Result<BoundedCompiledProjectionSet> {
        let recomputed = plan_projection_compilation(document, limits, deadline, memory)?;
        if recomputed != *self {
            return Err(memory_plan_error(
                "ProjectionSet compilation plan does not match its immutable inputs",
            ));
        }
        deadline.check()?;
        let mut owner = reserve_projection_compilation_memory(memory, self.planning_bytes)?;
        let compiled = compile_projection_at_deadline(document, limits, deadline)?;
        let actual_retained = compiled_projection_set_retained_bytes(&compiled)?;
        let actual_encoded = serialized_bytes(&compiled)?;
        let actual_digest = streamed_digest(&compiled)?;
        if actual_retained > self.retained_bytes
            || actual_encoded > self.encoded_upper_bytes
            || actual_digest != self.compiled_digest
            || self.retained_bytes > self.planning_bytes
        {
            return Err(memory_plan_error(
                "ProjectionSet compilation exceeded its admitted output plan",
            ));
        }
        owner
            .shrink(self.planning_bytes - self.retained_bytes)
            .map_err(|error| memory_plan_error(&error.message))?;
        Ok(BoundedCompiledProjectionSet {
            compiled,
            memory: owner,
        })
    }
}

impl BoundedCompiledProjectionSet {
    pub const fn compiled(&self) -> &CompiledProjectionSet {
        &self.compiled
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (CompiledProjectionSet, MemoryReservation) {
        (self.compiled, self.memory)
    }
}

pub fn plan_projection_compilation(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionCompilationPlan> {
    deadline.check()?;
    let input_encoded_bytes = validate_limits(document, limits)?;
    let input_clone_bytes = json_value_cloned_retained_bytes(document)?;
    let stats = collect_stats(document, deadline)?;
    let planning_bytes = checked_add(
        COMPILATION_FIXED_UPPER_BYTES,
        checked_add(
            checked_mul(
                input_clone_bytes,
                INPUT_TRANSIENT_MULTIPLIER,
                "ProjectionSet compilation input memory overflows",
            )?,
            checked_mul(
                input_encoded_bytes,
                ENCODED_TRANSIENT_MULTIPLIER,
                "ProjectionSet compilation encoded memory overflows",
            )?,
            "ProjectionSet compilation memory overflows",
        )?,
        "ProjectionSet compilation memory overflows",
    )?;
    let _planning_owner = reserve_projection_compilation_memory(memory, planning_bytes)?;
    deadline.check()?;
    let compiled = compile_projection_at_deadline(document, limits, deadline)?;
    let retained_bytes = compiled_projection_set_retained_bytes(&compiled)?;
    if retained_bytes > planning_bytes {
        return Err(memory_plan_error(
            "ProjectionSet compilation planning bound was lower than its output",
        ));
    }
    Ok(ProjectionCompilationPlan {
        document_digest: streamed_digest(document)?,
        compiled_digest: streamed_digest(&compiled)?,
        limits: limits_array(limits),
        stats,
        input_encoded_bytes,
        input_clone_bytes,
        planning_bytes,
        retained_bytes,
        encoded_upper_bytes: serialized_bytes(&compiled)?,
    })
}

fn collect_stats(document: &Value, deadline: Deadline) -> Result<ProjectionInputStats> {
    let root = document.as_object().ok_or_else(|| {
        error(
            "INVALID_PROJECTION",
            "projection document must be an object",
        )
    })?;
    if root.len() != 1 || !root.contains_key("rules") {
        return Err(error(
            "INVALID_PROJECTION",
            "projection document only accepts rules",
        ));
    }
    let rules = root
        .get("rules")
        .and_then(Value::as_array)
        .ok_or_else(|| error("INVALID_PROJECTION", "projection document requires rules"))?;
    if rules.len() > 1_024 {
        return Err(error("PROJECTION_LIMIT", "projection rule budget exceeded"));
    }
    let mut stats = ProjectionInputStats {
        rules: rules.len(),
        ..ProjectionInputStats::default()
    };
    for rule in rules {
        deadline.check()?;
        let object = rule
            .as_object()
            .ok_or_else(|| error("INVALID_PROJECTION", "projection rule must be an object"))?;
        for name in ["rule_id", "target_type", "target_kind"] {
            if let Some(value) = object.get(name).and_then(Value::as_str) {
                stats.max_string_bytes = stats.max_string_bytes.max(value.len());
            }
        }
        let fields = object
            .get("fields")
            .and_then(Value::as_array)
            .ok_or_else(|| error("INVALID_PROJECTION", "projection rule requires fields"))?;
        if fields.is_empty() || fields.len() > 256 {
            return Err(error(
                "PROJECTION_LIMIT",
                "each projection rule requires 1..256 fields",
            ));
        }
        stats.fields = stats
            .fields
            .checked_add(fields.len())
            .ok_or_else(|| memory_plan_error("ProjectionSet field count overflows"))?;
        for field in fields {
            deadline.check()?;
            let object = field
                .as_object()
                .ok_or_else(|| error("INVALID_PROJECTION", "projection field must be an object"))?;
            for name in ["source", "target"] {
                if let Some(value) = object.get(name).and_then(Value::as_str) {
                    stats.max_string_bytes = stats.max_string_bytes.max(value.len());
                }
            }
        }
    }
    Ok(stats)
}

pub fn compiled_projection_set_retained_bytes(compiled: &CompiledProjectionSet) -> Result<usize> {
    let mut bytes = allocation_bytes(checked_mul(
        size_of::<CompiledProjectionSet>(),
        2,
        "ProjectionSet compiled record memory overflows",
    )?)?;
    for value in [
        &compiled.profile,
        &compiled.digest.algorithm,
        &compiled.digest.value,
    ] {
        bytes = checked_add(
            bytes,
            cloned_string_bytes(value.len())?,
            "ProjectionSet compiled strings overflow",
        )?;
    }
    bytes = checked_add(
        bytes,
        allocation_bytes(checked_mul(
            compiled.rules.len(),
            checked_mul(
                size_of::<ProjectionRule>(),
                2,
                "ProjectionSet rule vector memory overflows",
            )?,
            "ProjectionSet rule vector memory overflows",
        )?)?,
        "ProjectionSet compiled memory overflows",
    )?;
    for rule in &compiled.rules {
        for value in [&rule.rule_id, &rule.target_kind] {
            bytes = checked_add(
                bytes,
                cloned_string_bytes(value.len())?,
                "ProjectionSet rule strings overflow",
            )?;
        }
        if let Some(target_type) = &rule.target_type {
            bytes = checked_add(
                bytes,
                cloned_string_bytes(target_type.len())?,
                "ProjectionSet rule strings overflow",
            )?;
        }
        bytes = checked_add(
            bytes,
            allocation_bytes(checked_mul(
                rule.fields.len(),
                checked_mul(
                    size_of::<ProjectionFieldRule>(),
                    2,
                    "ProjectionSet field vector memory overflows",
                )?,
                "ProjectionSet field vector memory overflows",
            )?)?,
            "ProjectionSet field vector memory overflows",
        )?;
        for field in &rule.fields {
            for value in [&field.source, &field.target] {
                bytes = checked_add(
                    bytes,
                    cloned_string_bytes(value.len())?,
                    "ProjectionSet field strings overflow",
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
        "ProjectionSet cloned string memory overflows",
    )?)
}

fn reserve_projection_compilation_memory(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "PROJECTION_MEMORY".into(),
        message: format!(
            "ProjectionSet compilation memory is exhausted: {}",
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
    error("PROJECTION_MEMORY_PLAN", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(field_count: usize) -> Value {
        let fields = (0..field_count)
            .map(|index| {
                serde_json::json!({
                    "source": format!("urn:field:{index}"),
                    "target": format!("field_{index}"),
                    "datatype": "string",
                    "cardinality": "one",
                    "required": index == 0
                })
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "rules": [{
                "rule_id": "employee",
                "target_type": "urn:type:Employee",
                "target_kind": "entity",
                "fields": fields
            }]
        })
    }

    #[test]
    fn projection_compilation_is_prepaid_bound_and_content_bound() {
        let document = document(256);
        let limits = SemanticLimits::default();
        let generous = SharedMemoryBudget::new(128 * 1024 * 1024);
        let deadline = Deadline::after(std::time::Duration::from_secs(2));
        let plan = plan_projection_compilation(&document, limits, deadline, &generous).unwrap();
        assert_eq!(generous.usage().used, 0);
        assert!(plan.planning_bytes() >= plan.retained_bytes());

        let short = SharedMemoryBudget::new(plan.planning_bytes() - 1);
        let error = plan
            .execute(&document, limits, deadline, &short)
            .unwrap_err();
        assert_eq!(error.code, "PROJECTION_MEMORY");
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(plan.planning_bytes());
        let bounded = plan.execute(&document, limits, deadline, &exact).unwrap();
        assert_eq!(bounded.memory_bytes(), plan.retained_bytes());
        assert_eq!(
            bounded.compiled(),
            &compile_projection(&document, limits).unwrap()
        );
        assert_eq!(exact.usage().used, plan.retained_bytes());

        let mut changed = document.clone();
        changed["rules"][0]["fields"][0]["target"] = Value::String("other".into());
        assert_eq!(
            plan.execute(&changed, limits, deadline, &generous)
                .unwrap_err()
                .code,
            "PROJECTION_MEMORY_PLAN"
        );
        let mut changed_limits = limits;
        changed_limits.max_values -= 1;
        assert_eq!(
            plan.execute(&document, changed_limits, deadline, &generous)
                .unwrap_err()
                .code,
            "PROJECTION_MEMORY_PLAN"
        );
        assert_eq!(
            plan_projection_compilation(
                &document,
                limits,
                Deadline::after(std::time::Duration::ZERO),
                &generous,
            )
            .unwrap_err()
            .code,
            "DEADLINE_EXCEEDED"
        );
        drop(bounded);
        assert_eq!(exact.usage().used, 0);
        assert_eq!(generous.usage().used, 0);
    }
}
