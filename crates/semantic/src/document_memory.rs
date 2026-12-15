use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const MAP_ENTRY_UPPER_BYTES: usize = 512;
const VALUE_NODE_UPPER_BYTES: usize = 128;
const PROCESSED_FIXED_UPPER_BYTES: usize = 4 * 1024;
const EXPANSION_MULTIPLIER: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentProcessingPlan {
    profile: ProcessingProfile,
    document_digest: Digest,
    context_digest: Digest,
    limits: [usize; 5],
    input: InputStats,
    retained_bytes: usize,
    scratch_bytes: usize,
    encoded_upper_bytes: usize,
}

#[derive(Debug)]
pub struct BoundedProcessedDocument {
    document: ProcessedDocument,
    memory: MemoryReservation,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct InputStats {
    encoded_bytes: usize,
    nodes: usize,
    objects: usize,
    object_entries: usize,
    arrays: usize,
    array_slots: usize,
    strings: usize,
    scalars: usize,
    string_bytes: usize,
    key_bytes: usize,
}

impl DocumentProcessingPlan {
    pub const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub const fn scratch_bytes(&self) -> usize {
        self.scratch_bytes
    }

    pub const fn encoded_upper_bytes(&self) -> usize {
        self.encoded_upper_bytes
    }

    pub fn total_memory_bytes(&self) -> Result<usize> {
        checked_add(
            self.retained_bytes,
            self.scratch_bytes,
            "semantic processing memory plan overflows",
        )
    }

    pub fn execute(
        &self,
        document: &Value,
        context: &ActiveContext,
        limits: SemanticLimits,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Result<BoundedProcessedDocument> {
        let recomputed = plan_document_processing_for_profile(
            document,
            context,
            limits,
            deadline,
            self.profile,
        )?;
        if recomputed != *self {
            return Err(memory_plan_error(
                "semantic processing plan does not match its immutable inputs",
            ));
        }
        deadline.check()?;
        let mut output_memory = reserve_processing_memory(memory, self.total_memory_bytes()?)?;
        let scratch_memory = output_memory
            .split_off(self.scratch_bytes)
            .map_err(|error| memory_plan_error(&error.message))?;
        deadline.check()?;
        let processed =
            process_document_for_profile(document, context, limits, deadline, self.profile)?;
        let actual_retained = processed_document_retained_bytes(&processed)?;
        let actual_encoded = serialized_bytes(&processed)?;
        if actual_retained > self.retained_bytes || actual_encoded > self.encoded_upper_bytes {
            return Err(memory_plan_error(
                "semantic processing exceeded its admitted output plan",
            ));
        }
        drop(scratch_memory);
        Ok(BoundedProcessedDocument {
            document: processed,
            memory: output_memory,
        })
    }
}

impl BoundedProcessedDocument {
    pub const fn document(&self) -> &ProcessedDocument {
        &self.document
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (ProcessedDocument, MemoryReservation) {
        (self.document, self.memory)
    }
}

pub fn plan_document_processing(
    document: &Value,
    context: &ActiveContext,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<DocumentProcessingPlan> {
    plan_document_processing_for_profile(
        document,
        context,
        limits,
        deadline,
        ProcessingProfile::for_context(context),
    )
}

pub fn plan_document_processing_for_profile(
    document: &Value,
    context: &ActiveContext,
    limits: SemanticLimits,
    deadline: Deadline,
    profile: ProcessingProfile,
) -> Result<DocumentProcessingPlan> {
    ProcessingProfile::registered(profile.name(), context)?;
    deadline.check()?;
    let encoded_bytes = validate_limits(document, limits)?;
    let mut input = InputStats {
        encoded_bytes,
        ..InputStats::default()
    };
    collect_input_stats(
        document,
        &mut input,
        profile.uses_containers().then_some(context),
        deadline,
    )?;
    let document_digest = streamed_digest(document)?;
    let context_binding_digest = streamed_digest(context)?;
    let context_growth = context_growth_bytes(context)?;
    let growth_events = checked_add(
        checked_add(
            input.nodes,
            input.object_entries,
            "semantic expansion event count overflows",
        )?,
        checked_add(
            checked_mul(input.strings, 2, "semantic expansion event count overflows")?,
            checked_mul(input.scalars, 2, "semantic expansion event count overflows")?,
            "semantic expansion event count overflows",
        )?,
        "semantic expansion event count overflows",
    )?;
    let expanded_string_bytes = checked_add(
        checked_add(
            input.string_bytes,
            input.key_bytes,
            "semantic expanded string bytes overflow",
        )?,
        checked_mul(
            growth_events,
            checked_add(
                context_growth,
                64,
                "semantic Context growth bound overflows",
            )?,
            "semantic expanded string bytes overflow",
        )?,
        "semantic expanded string bytes overflow",
    )?;
    let expanded_nodes = checked_add(
        checked_mul(
            input.nodes,
            EXPANSION_MULTIPLIER,
            "semantic expanded node count overflows",
        )?,
        checked_add(
            checked_mul(
                input.object_entries,
                4,
                "semantic expanded node count overflows",
            )?,
            64,
            "semantic expanded node count overflows",
        )?,
        "semantic expanded node count overflows",
    )?;
    let expanded_entries = checked_add(
        checked_mul(
            input.object_entries,
            4,
            "semantic expanded entry count overflows",
        )?,
        checked_add(
            checked_mul(input.nodes, 4, "semantic expanded entry count overflows")?,
            64,
            "semantic expanded entry count overflows",
        )?,
        "semantic expanded entry count overflows",
    )?;
    let expanded_slots = checked_add(
        checked_mul(
            input.array_slots,
            4,
            "semantic expanded array count overflows",
        )?,
        checked_add(
            checked_mul(
                input.object_entries,
                4,
                "semantic expanded array count overflows",
            )?,
            checked_add(
                input.strings,
                checked_add(
                    checked_mul(input.nodes, 2, "semantic expanded array count overflows")?,
                    64,
                    "semantic expanded array count overflows",
                )?,
                "semantic expanded array count overflows",
            )?,
            "semantic expanded array count overflows",
        )?,
        "semantic expanded array count overflows",
    )?;
    let json_heap_upper = json_heap_upper(
        expanded_nodes,
        expanded_entries,
        expanded_slots,
        expanded_string_bytes,
        growth_events,
    )?;
    let canonical_upper = checked_add(
        checked_mul(
            expanded_string_bytes,
            6,
            "semantic canonical byte bound overflows",
        )?,
        checked_add(
            checked_mul(
                expanded_nodes,
                32,
                "semantic canonical byte bound overflows",
            )?,
            checked_add(
                checked_mul(
                    expanded_entries,
                    8,
                    "semantic canonical byte bound overflows",
                )?,
                2,
                "semantic canonical byte bound overflows",
            )?,
            "semantic canonical byte bound overflows",
        )?,
        "semantic canonical byte bound overflows",
    )?;
    let retained_bytes = checked_add(
        checked_mul(
            json_heap_upper,
            2,
            "semantic processed document memory overflows",
        )?,
        checked_add(
            checked_mul(
                canonical_upper,
                2,
                "semantic processed document memory overflows",
            )?,
            PROCESSED_FIXED_UPPER_BYTES,
            "semantic processed document memory overflows",
        )?,
        "semantic processed document memory overflows",
    )?;
    let scratch_bytes = checked_add(
        json_heap_upper,
        checked_add(
            checked_mul(canonical_upper, 2, "semantic processing scratch overflows")?,
            checked_mul(
                expanded_nodes,
                MAP_ENTRY_UPPER_BYTES,
                "semantic processing scratch overflows",
            )?,
            "semantic processing scratch overflows",
        )?,
        "semantic processing scratch overflows",
    )?;
    let scratch_bytes = if profile.uses_flattening() {
        checked_add(
            scratch_bytes,
            checked_mul(expanded_nodes, 256, "flattening index size overflows")?,
            "flattening memory plan overflows",
        )?
    } else {
        scratch_bytes
    };
    let encoded_upper_bytes = checked_add(
        checked_mul(
            canonical_upper,
            10,
            "semantic processed encoding bound overflows",
        )?,
        PROCESSED_FIXED_UPPER_BYTES,
        "semantic processed encoding bound overflows",
    )?;
    deadline.check()?;
    Ok(DocumentProcessingPlan {
        profile,
        document_digest,
        context_digest: context_binding_digest,
        limits: limits_array(limits),
        input,
        retained_bytes,
        scratch_bytes,
        encoded_upper_bytes,
    })
}

pub fn processed_document_retained_bytes(document: &ProcessedDocument) -> Result<usize> {
    let expanded = owned_json_heap_bytes(&document.expanded)?;
    let flattened_slots = allocation_bytes(checked_mul(
        document.flattened.capacity(),
        size_of::<Value>(),
        "semantic flattened vector memory overflows",
    )?)?;
    let flattened =
        document
            .flattened
            .iter()
            .try_fold(flattened_slots, |total, value| -> Result<usize> {
                checked_add(
                    total,
                    owned_json_heap_bytes(value)?,
                    "semantic flattened document memory overflows",
                )
            })?;
    let strings = [
        &document.profile,
        &document.context_digest.algorithm,
        &document.context_digest.value,
        &document.canonical_json,
        &document.dataset_digest.algorithm,
        &document.dataset_digest.value,
    ]
    .into_iter()
    .try_fold(0_usize, |total, value| {
        checked_add(
            total,
            allocation_bytes(value.capacity())?,
            "semantic processed string memory overflows",
        )
    })?;
    checked_add(
        size_of::<ProcessedDocument>(),
        checked_add(
            expanded,
            checked_add(
                flattened,
                strings,
                "semantic processed document memory overflows",
            )?,
            "semantic processed document memory overflows",
        )?,
        "semantic processed document memory overflows",
    )
}

/// Returns a stable upper bound for the heap retained by cloning a processed
/// document. Unlike [`processed_document_retained_bytes`], this deliberately
/// depends on lengths rather than source allocation capacities so the same
/// durable value has the same admission size before and after serialization.
pub fn processed_document_cloned_retained_bytes(document: &ProcessedDocument) -> Result<usize> {
    let expanded = cloned_json_heap_bytes(&document.expanded)?;
    let flattened_slots = cloned_allocation_bytes(checked_mul(
        document.flattened.len(),
        size_of::<Value>(),
        "semantic cloned flattened vector memory overflows",
    )?)?;
    let flattened =
        document
            .flattened
            .iter()
            .try_fold(flattened_slots, |total, value| -> Result<usize> {
                checked_add(
                    total,
                    cloned_json_heap_bytes(value)?,
                    "semantic cloned flattened document memory overflows",
                )
            })?;
    let strings = [
        &document.profile,
        &document.context_digest.algorithm,
        &document.context_digest.value,
        &document.canonical_json,
        &document.dataset_digest.algorithm,
        &document.dataset_digest.value,
    ]
    .into_iter()
    .try_fold(0_usize, |total, value| {
        checked_add(
            total,
            cloned_allocation_bytes(value.len())?,
            "semantic cloned processed string memory overflows",
        )
    })?;
    checked_add(
        size_of::<ProcessedDocument>(),
        checked_add(
            expanded,
            checked_add(
                flattened,
                strings,
                "semantic cloned processed document memory overflows",
            )?,
            "semantic cloned processed document memory overflows",
        )?,
        "semantic cloned processed document memory overflows",
    )
}

pub fn json_value_retained_bytes(value: &Value) -> Result<usize> {
    checked_add(
        checked_mul(
            size_of::<Value>(),
            2,
            "semantic JSON value memory overflows",
        )?,
        checked_add(
            ALLOCATION_OVERHEAD_BYTES,
            owned_json_heap_bytes(value)?,
            "semantic JSON value memory overflows",
        )?,
        "semantic JSON value memory overflows",
    )
}

/// Returns a stable upper bound for a cloned JSON value, independent of the
/// spare capacities of the source value.
pub fn json_value_cloned_retained_bytes(value: &Value) -> Result<usize> {
    checked_add(
        checked_mul(
            size_of::<Value>(),
            2,
            "semantic cloned JSON value memory overflows",
        )?,
        checked_add(
            ALLOCATION_OVERHEAD_BYTES,
            cloned_json_heap_bytes(value)?,
            "semantic cloned JSON value memory overflows",
        )?,
        "semantic cloned JSON value memory overflows",
    )
}

fn collect_input_stats(
    value: &Value,
    stats: &mut InputStats,
    containers: Option<&ActiveContext>,
    deadline: Deadline,
) -> Result<()> {
    deadline.check()?;
    stats.nodes = checked_add(stats.nodes, 1, "semantic input node count overflows")?;
    match value {
        Value::Object(values) => {
            stats.objects = checked_add(stats.objects, 1, "semantic object count overflows")?;
            stats.object_entries = checked_add(
                stats.object_entries,
                values.len(),
                "semantic object entry count overflows",
            )?;
            for (key, value) in values {
                if let Some(map) = value.as_object()
                    && containers
                        .and_then(|ctx| ctx.terms.get(key))
                        .and_then(|term| term.container.as_deref())
                        == Some("@language")
                {
                    for (language, items) in map {
                        deadline.check()?;
                        // Each tagged literal owns its language string in the expanded output.
                        let copies = items.as_array().map_or(1, Vec::len);
                        let bytes = checked_mul(
                            language.len(),
                            copies,
                            "language map byte bound overflows",
                        )?;
                        stats.key_bytes = checked_add(
                            stats.key_bytes,
                            bytes,
                            "language map byte bound overflows",
                        )?;
                    }
                }
                stats.key_bytes = checked_add(
                    stats.key_bytes,
                    key.len(),
                    "semantic input key bytes overflow",
                )?;
                collect_input_stats(value, stats, containers, deadline)?;
            }
        }
        Value::Array(values) => {
            stats.arrays = checked_add(stats.arrays, 1, "semantic array count overflows")?;
            stats.array_slots = checked_add(
                stats.array_slots,
                values.len(),
                "semantic array slot count overflows",
            )?;
            for value in values {
                collect_input_stats(value, stats, containers, deadline)?;
            }
        }
        Value::String(value) => {
            stats.strings = checked_add(stats.strings, 1, "semantic string count overflows")?;
            stats.string_bytes = checked_add(
                stats.string_bytes,
                value.len(),
                "semantic input string bytes overflow",
            )?;
            stats.scalars = checked_add(stats.scalars, 1, "semantic scalar count overflows")?;
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {
            stats.scalars = checked_add(stats.scalars, 1, "semantic scalar count overflows")?;
        }
    }
    Ok(())
}

fn context_growth_bytes(context: &ActiveContext) -> Result<usize> {
    let mut maximum = context
        .vocab
        .as_ref()
        .into_iter()
        .chain(context.base.as_ref())
        .chain(context.default_language.as_ref())
        .map(String::len)
        .max()
        .unwrap_or(0);
    for (term, definition) in &context.terms {
        maximum = maximum.max(term.len()).max(definition.iri.len());
        for value in [
            definition.type_mapping.as_ref(),
            definition.language.as_ref(),
            definition.container.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            maximum = maximum.max(value.len());
        }
    }
    checked_add(
        maximum,
        ALLOCATION_OVERHEAD_BYTES,
        "semantic Context growth bound overflows",
    )
}

fn json_heap_upper(
    nodes: usize,
    entries: usize,
    slots: usize,
    string_bytes: usize,
    string_allocations: usize,
) -> Result<usize> {
    let node_bytes = checked_mul(
        nodes,
        VALUE_NODE_UPPER_BYTES,
        "semantic JSON heap bound overflows",
    )?;
    let entry_bytes = checked_mul(
        entries,
        MAP_ENTRY_UPPER_BYTES,
        "semantic JSON heap bound overflows",
    )?;
    let slot_bytes = checked_mul(
        slots,
        size_of::<Value>(),
        "semantic JSON heap bound overflows",
    )?;
    let strings = checked_add(
        checked_mul(string_bytes, 2, "semantic JSON string bound overflows")?,
        checked_mul(
            string_allocations,
            ALLOCATION_OVERHEAD_BYTES,
            "semantic JSON string bound overflows",
        )?,
        "semantic JSON string bound overflows",
    )?;
    checked_add(
        node_bytes,
        checked_add(
            entry_bytes,
            checked_add(slot_bytes, strings, "semantic JSON heap bound overflows")?,
            "semantic JSON heap bound overflows",
        )?,
        "semantic JSON heap bound overflows",
    )
}

pub(crate) fn owned_json_heap_bytes(value: &Value) -> Result<usize> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(0),
        Value::String(value) => allocation_bytes(value.capacity()),
        Value::Array(values) => {
            let slots = allocation_bytes(checked_mul(
                values.capacity(),
                size_of::<Value>(),
                "semantic JSON array memory overflows",
            )?)?;
            values
                .iter()
                .try_fold(slots, |total, value| -> Result<usize> {
                    checked_add(
                        total,
                        owned_json_heap_bytes(value)?,
                        "semantic JSON array memory overflows",
                    )
                })
        }
        Value::Object(values) => values.iter().try_fold(
            ALLOCATION_OVERHEAD_BYTES,
            |total, (key, value)| -> Result<usize> {
                let entry = checked_add(
                    MAP_ENTRY_UPPER_BYTES,
                    checked_add(
                        allocation_bytes(key.capacity())?,
                        owned_json_heap_bytes(value)?,
                        "semantic JSON object memory overflows",
                    )?,
                    "semantic JSON object memory overflows",
                )?;
                checked_add(total, entry, "semantic JSON object memory overflows")
            },
        ),
    }
}

pub(crate) fn cloned_json_heap_bytes(value: &Value) -> Result<usize> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(0),
        Value::String(value) => cloned_allocation_bytes(value.len()),
        Value::Array(values) => {
            let slots = cloned_allocation_bytes(checked_mul(
                values.len(),
                size_of::<Value>(),
                "semantic cloned JSON array memory overflows",
            )?)?;
            values
                .iter()
                .try_fold(slots, |total, value| -> Result<usize> {
                    checked_add(
                        total,
                        cloned_json_heap_bytes(value)?,
                        "semantic cloned JSON array memory overflows",
                    )
                })
        }
        Value::Object(values) => values.iter().try_fold(
            ALLOCATION_OVERHEAD_BYTES,
            |total, (key, value)| -> Result<usize> {
                let entry = checked_add(
                    MAP_ENTRY_UPPER_BYTES,
                    checked_add(
                        cloned_allocation_bytes(key.len())?,
                        cloned_json_heap_bytes(value)?,
                        "semantic cloned JSON object memory overflows",
                    )?,
                    "semantic cloned JSON object memory overflows",
                )?;
                checked_add(total, entry, "semantic cloned JSON object memory overflows")
            },
        ),
    }
}

fn cloned_allocation_bytes(bytes: usize) -> Result<usize> {
    allocation_bytes(checked_mul(
        bytes,
        2,
        "semantic cloned allocation memory overflows",
    )?)
}

pub(crate) fn streamed_digest(value: &(impl Serialize + ?Sized)) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, value)
        .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

pub(crate) fn serialized_bytes(value: &impl Serialize) -> Result<usize> {
    let mut bytes = ByteCounter::default();
    serde_json::to_writer(&mut bytes, value)
        .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?;
    Ok(bytes.bytes)
}

pub(crate) fn allocation_bytes(capacity: usize) -> Result<usize> {
    if capacity == 0 {
        Ok(0)
    } else {
        checked_add(
            capacity,
            ALLOCATION_OVERHEAD_BYTES,
            "semantic allocation bound overflows",
        )
    }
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

fn reserve_processing_memory(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "SEMANTIC_MEMORY".into(),
        message: format!(
            "semantic document processing memory is exhausted: {}",
            error.message
        ),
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
    error("SEMANTIC_MEMORY_PLAN", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(1))
    }

    fn context() -> ActiveContext {
        compile_context(
            &serde_json::json!({"@context": {
                "@vocab": "urn:type:",
                "@base": "urn:entity:",
                "name": {"@id": "urn:name", "@language": "EN"},
                "manager": {"@id": "urn:manager", "@type": "@id"},
                "tag": "urn:tag"
            }}),
            SemanticLimits::default(),
        )
        .unwrap()
    }

    fn document() -> Value {
        serde_json::json!({
            "@id": "ada",
            "@type": ["Person", "Engineer"],
            "name": "Ada",
            "manager": "grace",
            "tag": ["database", "systems"],
            "urn:nested": {"@id": "urn:entity:child", "name": "Child"}
        })
    }

    #[test]
    fn bounded_processing_admits_before_output_and_retains_exact_owner() {
        let context = context();
        let document = document();
        let limits = SemanticLimits::default();
        let plan = plan_document_processing(&document, &context, limits, deadline()).unwrap();
        assert!(plan.retained_bytes() > 1);
        assert!(plan.scratch_bytes() > 0);
        let total = plan.total_memory_bytes().unwrap();

        let short = SharedMemoryBudget::new(total - 1);
        let error = plan
            .execute(&document, &context, limits, deadline(), &short)
            .unwrap_err();
        assert_eq!(error.code, "SEMANTIC_MEMORY");
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(total);
        let bounded = plan
            .execute(&document, &context, limits, deadline(), &exact)
            .unwrap();
        let expected = process_document(&document, &context, limits, deadline()).unwrap();
        assert_eq!(bounded.document(), &expected);
        assert_eq!(bounded.memory_bytes(), plan.retained_bytes());
        assert_eq!(exact.usage().used, plan.retained_bytes());
        assert!(
            processed_document_retained_bytes(bounded.document()).unwrap() <= plan.retained_bytes()
        );
        drop(bounded);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn processing_plan_binds_inputs_and_refunds_semantic_failures() {
        let context = context();
        let document = document();
        let limits = SemanticLimits::default();
        let plan = plan_document_processing(&document, &context, limits, deadline()).unwrap();
        let memory = SharedMemoryBudget::new(plan.total_memory_bytes().unwrap() * 2);

        let mut changed = document.clone();
        changed["name"] = Value::String("Eve".into());
        let error = plan
            .execute(&changed, &context, limits, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "SEMANTIC_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let mut changed_context = context.clone();
        changed_context.digest = Digest::blake3(b"changed");
        let error = plan
            .execute(&document, &changed_context, limits, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "SEMANTIC_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let mut forged_context = context.clone();
        forged_context.terms.get_mut("name").unwrap().iri = "urn:evil".into();
        let error = plan
            .execute(&document, &forged_context, limits, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "SEMANTIC_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let tighter = SemanticLimits {
            max_values: limits.max_values - 1,
            ..limits
        };
        let error = plan
            .execute(&document, &context, tighter, deadline(), &memory)
            .unwrap_err();
        assert_eq!(error.code, "SEMANTIC_MEMORY_PLAN");
        assert_eq!(memory.usage().used, 0);

        let invalid = serde_json::json!({"@context": {}, "name": "Ada"});
        let invalid_plan =
            plan_document_processing(&invalid, &context, limits, deadline()).unwrap();
        let invalid_memory = SharedMemoryBudget::new(invalid_plan.total_memory_bytes().unwrap());
        let error = invalid_plan
            .execute(&invalid, &context, limits, deadline(), &invalid_memory)
            .unwrap_err();
        assert_eq!(error.code, "INLINE_CONTEXT_FORBIDDEN");
        assert_eq!(invalid_memory.usage().used, 0);
    }

    #[test]
    fn cloned_retained_sizes_are_stable_across_serialization() {
        let source = document();
        let processed =
            process_document(&source, &context(), SemanticLimits::default(), deadline()).unwrap();
        let serialized = serde_json::to_vec(&processed).unwrap();
        let round_trip: ProcessedDocument = serde_json::from_slice(&serialized).unwrap();
        let planned = processed_document_cloned_retained_bytes(&processed).unwrap();
        assert_eq!(
            planned,
            processed_document_cloned_retained_bytes(&round_trip).unwrap()
        );
        assert!(processed_document_retained_bytes(&processed.clone()).unwrap() <= planned);

        let serialized = serde_json::to_vec(&source).unwrap();
        let round_trip: Value = serde_json::from_slice(&serialized).unwrap();
        let planned = json_value_cloned_retained_bytes(&source).unwrap();
        assert_eq!(
            planned,
            json_value_cloned_retained_bytes(&round_trip).unwrap()
        );
        assert!(json_value_retained_bytes(&source.clone()).unwrap() <= planned);
    }

    #[test]
    fn long_context_growth_is_admitted_without_a_fixed_global_reservation() {
        let short_context = context();
        // Stay below the semantic processor's 4 KiB expanded-key safety limit
        // while still making the context-dependent admission visibly larger.
        let long_iri = format!("urn:long:{}", "x".repeat(2 * 1024));
        let long_context = compile_context(
            &serde_json::json!({"@context": {"name": long_iri}}),
            SemanticLimits::default(),
        )
        .unwrap();
        let document = serde_json::json!({"name": "Ada"});
        let short = plan_document_processing(
            &document,
            &short_context,
            SemanticLimits::default(),
            deadline(),
        )
        .unwrap();
        let long = plan_document_processing(
            &document,
            &long_context,
            SemanticLimits::default(),
            deadline(),
        )
        .unwrap();
        assert!(long.retained_bytes() > short.retained_bytes());
        let memory = SharedMemoryBudget::new(long.total_memory_bytes().unwrap());
        let bounded = long
            .execute(
                &document,
                &long_context,
                SemanticLimits::default(),
                deadline(),
                &memory,
            )
            .unwrap();
        assert!(bounded.document().canonical_json.contains("urn:long:"));
        drop(bounded);
        assert_eq!(memory.usage().used, 0);
    }
}
