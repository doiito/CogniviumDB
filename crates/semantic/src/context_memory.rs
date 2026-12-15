use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use super::*;
use crate::document_memory::{allocation_bytes, serialized_bytes, streamed_digest};

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;
const CONTEXT_FIXED_UPPER_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextCompilationPlan {
    rules: ContextRules,
    document_digest: Digest,
    context_digest: Digest,
    limits: [usize; 5],
    input: ContextInputShape,
    planning_bytes: usize,
    retained_bytes: usize,
    encoded_upper_bytes: usize,
}

#[derive(Debug)]
pub struct BoundedActiveContext {
    context: ActiveContext,
    memory: MemoryReservation,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ContextInputShape {
    compact_iris: usize,
    datatype_mappings: usize,
    has_prefix: bool,
    encoded_bytes: usize,
    nodes: usize,
    object_entries: usize,
    array_slots: usize,
    strings: usize,
    string_bytes: usize,
    key_bytes: usize,
}

impl ContextCompilationPlan {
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
    ) -> Result<BoundedActiveContext> {
        let recomputed = plan_with_rules(document, limits, deadline, memory, self.rules)?;
        if recomputed != *self {
            return Err(memory_plan_error(
                "Context compilation plan does not match its immutable inputs",
            ));
        }
        deadline.check()?;
        let mut owner = reserve_context_memory(memory, self.planning_bytes)?;
        let context = compile_context_at_deadline(document, limits, deadline, self.rules)?;
        let actual_retained = active_context_cloned_retained_bytes(&context)?;
        let actual_encoded = serialized_bytes(&context)?;
        let actual_digest = streamed_digest(&context)?;
        if actual_retained > self.retained_bytes
            || actual_encoded > self.encoded_upper_bytes
            || actual_digest != self.context_digest
            || self.retained_bytes > self.planning_bytes
        {
            return Err(memory_plan_error(
                "Context compilation exceeded its admitted output plan",
            ));
        }
        owner
            .shrink(self.planning_bytes - self.retained_bytes)
            .map_err(|error| memory_plan_error(&error.message))?;
        Ok(BoundedActiveContext {
            context,
            memory: owner,
        })
    }
}

impl BoundedActiveContext {
    pub const fn context(&self) -> &ActiveContext {
        &self.context
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (ActiveContext, MemoryReservation) {
        (self.context, self.memory)
    }
}

pub fn plan_context_compilation(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ContextCompilationPlan> {
    plan_with_rules(document, limits, deadline, memory, ContextRules::Current)
}

pub fn plan_registered_context_compilation(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    profile: &str,
    memory: &SharedMemoryBudget,
) -> Result<ContextCompilationPlan> {
    plan_with_rules(
        document,
        limits,
        deadline,
        memory,
        ContextRules::registered(profile)?,
    )
}

fn plan_with_rules(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    rules: ContextRules,
) -> Result<ContextCompilationPlan> {
    deadline.check()?;
    let input = context_input_shape(document, limits, deadline)?;
    let mut planning_bytes = context_planning_memory_bytes(input)?;
    if rules == ContextRules::Current {
        // A mapped datatype can reference a term directly. Other IRIs grow
        // only when the Context contains a prefix declaration.
        let candidates = input.datatype_mappings.saturating_add(if input.has_prefix {
            input.compact_iris
        } else {
            0
        });
        let growth = candidates
            .saturating_mul(input.encoded_bytes)
            .min(limits.max_bytes);
        planning_bytes = checked_add(
            planning_bytes,
            checked_mul(growth, 2, "Context IRI memory overflows")?,
            "Context IRI memory overflows",
        )?;
    }
    let _planning_owner = reserve_context_memory(memory, planning_bytes)?;
    deadline.check()?;
    let context = compile_context_at_deadline(document, limits, deadline, rules)?;
    let retained_bytes = active_context_cloned_retained_bytes(&context)?;
    if retained_bytes > planning_bytes {
        return Err(memory_plan_error(
            "Context compilation planning bound was lower than its output",
        ));
    }
    let encoded_upper_bytes = serialized_bytes(&context)?;
    Ok(ContextCompilationPlan {
        rules,
        document_digest: streamed_digest(document)?,
        context_digest: streamed_digest(&context)?,
        limits: limits_array(limits),
        input,
        planning_bytes,
        retained_bytes,
        encoded_upper_bytes,
    })
}

pub fn active_context_cloned_retained_bytes(context: &ActiveContext) -> Result<usize> {
    let mut bytes = allocation_bytes(checked_mul(
        size_of::<ActiveContext>(),
        2,
        "Context cloned record memory overflows",
    )?)?;
    bytes = checked_add(
        bytes,
        ALLOCATION_OVERHEAD_BYTES,
        "Context cloned term map memory overflows",
    )?;
    for (term, definition) in &context.terms {
        let mut entry = checked_add(
            TREE_ENTRY_UPPER_BYTES,
            cloned_string_bytes(term.len())?,
            "Context cloned term entry overflows",
        )?;
        entry = checked_add(
            entry,
            allocation_bytes(checked_mul(
                size_of::<TermDefinition>(),
                2,
                "Context cloned term definition overflows",
            )?)?,
            "Context cloned term entry overflows",
        )?;
        for value in [
            Some(&definition.iri),
            definition.type_mapping.as_ref(),
            definition.language.as_ref(),
            definition.container.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            entry = checked_add(
                entry,
                cloned_string_bytes(value.len())?,
                "Context cloned term strings overflow",
            )?;
        }
        bytes = checked_add(bytes, entry, "Context cloned term map overflows")?;
    }
    for value in [
        context.vocab.as_ref(),
        context.base.as_ref(),
        context.default_language.as_ref(),
        Some(&context.canonical_document),
        Some(&context.digest.algorithm),
        Some(&context.digest.value),
    ]
    .into_iter()
    .flatten()
    {
        bytes = checked_add(
            bytes,
            cloned_string_bytes(value.len())?,
            "Context cloned strings overflow",
        )?;
    }
    Ok(bytes)
}

fn context_input_shape(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<ContextInputShape> {
    let encoded_bytes = validate_limits(document, limits)?;
    let mut shape = ContextInputShape {
        encoded_bytes,
        ..ContextInputShape::default()
    };
    collect_shape(document, &mut shape, deadline)?;
    Ok(shape)
}

fn collect_shape(value: &Value, shape: &mut ContextInputShape, deadline: Deadline) -> Result<()> {
    deadline.check()?;
    shape.nodes = checked_add(shape.nodes, 1, "Context input node count overflows")?;
    match value {
        Value::Object(values) => {
            shape.object_entries = checked_add(
                shape.object_entries,
                values.len(),
                "Context object entry count overflows",
            )?;
            for (key, value) in values {
                shape.key_bytes =
                    checked_add(shape.key_bytes, key.len(), "Context key bytes overflow")?;
                if key == "@type" && value.as_str().is_some_and(|ty| !ty.starts_with('@')) {
                    shape.datatype_mappings = checked_add(
                        shape.datatype_mappings,
                        1,
                        "Context datatype count overflows",
                    )?;
                }
                shape.has_prefix |= key == "@prefix" && value.as_bool() == Some(true);
                collect_shape(value, shape, deadline)?;
            }
        }
        Value::Array(values) => {
            shape.array_slots = checked_add(
                shape.array_slots,
                values.len(),
                "Context array slot count overflows",
            )?;
            for value in values {
                collect_shape(value, shape, deadline)?;
            }
        }
        Value::String(value) => {
            if value
                .split_once(':')
                .is_some_and(|(_, suffix)| !suffix.starts_with("//"))
            {
                shape.compact_iris =
                    checked_add(shape.compact_iris, 1, "Context IRI count overflows")?;
            }
            shape.has_prefix |= super::datatype::implicit_prefix(value);
            shape.strings = checked_add(shape.strings, 1, "Context string count overflows")?;
            shape.string_bytes = checked_add(
                shape.string_bytes,
                value.len(),
                "Context string bytes overflow",
            )?;
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
    Ok(())
}

fn context_planning_memory_bytes(shape: ContextInputShape) -> Result<usize> {
    let entries = checked_mul(
        shape.object_entries,
        checked_add(
            checked_mul(TREE_ENTRY_UPPER_BYTES, 2, "Context entry bound overflows")?,
            checked_mul(
                size_of::<TermDefinition>(),
                2,
                "Context term bound overflows",
            )?,
            "Context entry bound overflows",
        )?,
        "Context entry bound overflows",
    )?;
    let strings = checked_mul(
        checked_add(
            shape.string_bytes,
            shape.key_bytes,
            "Context input string bound overflows",
        )?,
        4,
        "Context input string bound overflows",
    )?;
    let string_allocations = checked_mul(
        checked_add(
            shape.strings,
            shape.object_entries,
            "Context string allocation count overflows",
        )?,
        ALLOCATION_OVERHEAD_BYTES,
        "Context string allocation bound overflows",
    )?;
    let canonical = checked_mul(
        shape.encoded_bytes,
        2,
        "Context canonical JSON bound overflows",
    )?;
    let arrays = checked_mul(
        shape.array_slots,
        size_of::<Value>(),
        "Context array scratch bound overflows",
    )?;
    checked_add(
        CONTEXT_FIXED_UPPER_BYTES,
        checked_add(
            entries,
            checked_add(
                strings,
                checked_add(
                    string_allocations,
                    checked_add(canonical, arrays, "Context planning memory overflows")?,
                    "Context planning memory overflows",
                )?,
                "Context planning memory overflows",
            )?,
            "Context planning memory overflows",
        )?,
        "Context planning memory overflows",
    )
}

fn cloned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(checked_mul(
        len,
        2,
        "Context cloned string memory overflows",
    )?)
}

fn reserve_context_memory(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "CONTEXT_MEMORY".into(),
        message: format!("Context compilation memory is exhausted: {}", error.message),
        retryable: true,
    })
}

fn memory_plan_error(message: &str) -> StableError {
    error("CONTEXT_MEMORY_PLAN", message)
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(1))
    }

    fn document() -> Value {
        serde_json::json!({"@context": {
            "@vocab": "urn:type:",
            "@base": "urn:entity:",
            "@language": "en",
            "name": {"@id": "urn:name", "@language": "en", "@protected": true},
            "manager": {"@id": "urn:manager", "@type": "@id"},
            "tag": "urn:tag"
        }})
    }

    #[test]
    fn bounded_context_compilation_admits_before_output_and_retains_owner() {
        let document = document();
        let limits = SemanticLimits::default();
        let generous = SharedMemoryBudget::new(64 * 1024 * 1024);
        let plan = plan_context_compilation(&document, limits, deadline(), &generous).unwrap();
        assert_eq!(generous.usage().used, 0);
        assert!(plan.planning_bytes() >= plan.retained_bytes());
        assert!(plan.retained_bytes() > 1);

        let short = SharedMemoryBudget::new(plan.planning_bytes() - 1);
        let error = plan_context_compilation(&document, limits, deadline(), &short).unwrap_err();
        assert_eq!(error.code, "CONTEXT_MEMORY");
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(plan.planning_bytes());
        let bounded = plan.execute(&document, limits, deadline(), &exact).unwrap();
        let expected = compile_context(&document, limits).unwrap();
        assert_eq!(bounded.context(), &expected);
        assert_eq!(bounded.memory_bytes(), plan.retained_bytes());
        assert_eq!(exact.usage().used, plan.retained_bytes());
        drop(bounded);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn context_plan_binds_full_input_limits_and_refunds_failures() {
        let document = document();
        let limits = SemanticLimits::default();
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let plan = plan_context_compilation(&document, limits, deadline(), &memory).unwrap();

        let mut changed = document.clone();
        changed["@context"]["tag"] = serde_json::json!("urn:log");
        let error = plan
            .execute(&changed, limits, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "CONTEXT_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let tighter = SemanticLimits {
            max_terms: limits.max_terms - 1,
            ..limits
        };
        let error = plan
            .execute(&document, tighter, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "CONTEXT_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let error = plan
            .execute(&document, limits, Deadline::after(Duration::ZERO), &memory)
            .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert_eq!(memory.usage().used, 0);

        let invalid = serde_json::json!({"@context": "https://example.invalid/context"});
        let error = plan_context_compilation(&invalid, limits, deadline(), &memory).unwrap_err();
        assert_eq!(error.code, "REMOTE_CONTEXT_FORBIDDEN");
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn context_plan_scales_with_terms_and_is_serialization_stable() {
        let short = document();
        let mut terms = serde_json::Map::new();
        for index in 0..256 {
            terms.insert(
                format!("term-{index}"),
                Value::String(format!("urn:property:{index}")),
            );
        }
        let long = serde_json::json!({"@context": terms});
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let short_plan =
            plan_context_compilation(&short, SemanticLimits::default(), deadline(), &memory)
                .unwrap();
        let long_plan =
            plan_context_compilation(&long, SemanticLimits::default(), deadline(), &memory)
                .unwrap();
        assert!(long_plan.planning_bytes() > short_plan.planning_bytes());
        assert!(long_plan.retained_bytes() > short_plan.retained_bytes());

        let compiled = compile_context(&long, SemanticLimits::default()).unwrap();
        let serialized = serde_json::to_vec(&compiled).unwrap();
        let round_trip: ActiveContext = serde_json::from_slice(&serialized).unwrap();
        assert_eq!(
            active_context_cloned_retained_bytes(&compiled).unwrap(),
            active_context_cloned_retained_bytes(&round_trip).unwrap()
        );
    }
}
