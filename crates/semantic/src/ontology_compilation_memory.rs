use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use super::*;
use crate::document_memory::{allocation_bytes, serialized_bytes, streamed_digest};

const TREE_ENTRY_UPPER_BYTES: usize = 512;
const COMPILATION_FIXED_UPPER_BYTES: usize = 256 * 1024;
const INPUT_TRANSIENT_MULTIPLIER: usize = 8;
const RELATION_TRANSIENT_MULTIPLIER: usize = 4;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct OntologyInputStats {
    axioms: usize,
    subclass: usize,
    subproperty: usize,
    domain: usize,
    range: usize,
    alias: usize,
    same_as: usize,
    max_term_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OntologyCompilationPlan {
    document_digest: Digest,
    compiled_digest: Digest,
    limits: [usize; 5],
    stats: OntologyInputStats,
    input_encoded_bytes: usize,
    input_clone_bytes: usize,
    planning_bytes: usize,
    retained_bytes: usize,
    encoded_upper_bytes: usize,
}

#[derive(Debug)]
pub struct BoundedCompiledOntology {
    compiled: CompiledOntology,
    memory: MemoryReservation,
}

impl OntologyCompilationPlan {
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
    ) -> Result<BoundedCompiledOntology> {
        let recomputed = plan_ontology_compilation(document, limits, deadline, memory)?;
        if recomputed != *self {
            return Err(memory_plan_error(
                "Ontology compilation plan does not match its immutable inputs",
            ));
        }
        deadline.check()?;
        let mut owner = reserve_compilation_memory(memory, self.planning_bytes)?;
        let compiled = compile_ontology(document, limits, deadline)?;
        let actual_retained = compiled_ontology_retained_bytes(&compiled)?;
        let actual_encoded = serialized_bytes(&compiled)?;
        let actual_digest = streamed_digest(&compiled)?;
        if actual_retained > self.retained_bytes
            || actual_encoded > self.encoded_upper_bytes
            || actual_digest != self.compiled_digest
            || self.retained_bytes > self.planning_bytes
        {
            return Err(memory_plan_error(
                "Ontology compilation exceeded its admitted output plan",
            ));
        }
        owner
            .shrink(self.planning_bytes - self.retained_bytes)
            .map_err(|error| memory_plan_error(&error.message))?;
        Ok(BoundedCompiledOntology {
            compiled,
            memory: owner,
        })
    }
}

impl BoundedCompiledOntology {
    pub const fn compiled(&self) -> &CompiledOntology {
        &self.compiled
    }

    pub const fn memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    pub fn into_parts(self) -> (CompiledOntology, MemoryReservation) {
        (self.compiled, self.memory)
    }
}

pub fn plan_ontology_compilation(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<OntologyCompilationPlan> {
    deadline.check()?;
    let input_encoded_bytes = validate_limits(document, limits)?;
    let input_clone_bytes = json_value_cloned_retained_bytes(document)?;
    let stats = collect_stats(document, deadline)?;
    if stats.axioms > 10_000 || stats.axioms > limits.max_nodes {
        return Err(error("ONTOLOGY_LIMIT", "ontology axiom budget exceeded"));
    }
    let planning_bytes = compilation_upper_bytes(
        stats,
        input_encoded_bytes,
        input_clone_bytes,
        limits.max_values,
    )?;
    let _planning_owner = reserve_compilation_memory(memory, planning_bytes)?;
    deadline.check()?;
    let compiled = compile_ontology(document, limits, deadline)?;
    let retained_bytes = compiled_ontology_retained_bytes(&compiled)?;
    if retained_bytes > planning_bytes {
        return Err(memory_plan_error(
            "Ontology compilation planning bound was lower than its output",
        ));
    }
    Ok(OntologyCompilationPlan {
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

pub fn compiled_ontology_retained_bytes(compiled: &CompiledOntology) -> Result<usize> {
    let mut bytes = allocation_bytes(checked_mul(
        size_of::<CompiledOntology>(),
        2,
        "Ontology compiled record memory overflows",
    )?)?;
    bytes = checked_add(
        bytes,
        cloned_string_bytes(compiled.profile.len())?,
        "Ontology compiled strings overflow",
    )?;
    bytes = checked_add(
        bytes,
        cloned_string_bytes(compiled.digest.algorithm.len())?,
        "Ontology compiled strings overflow",
    )?;
    bytes = checked_add(
        bytes,
        cloned_string_bytes(compiled.digest.value.len())?,
        "Ontology compiled strings overflow",
    )?;
    bytes = checked_add(
        bytes,
        allocation_bytes(checked_mul(
            compiled.axioms.len(),
            checked_mul(
                size_of::<OntologyAxiom>(),
                2,
                "Ontology axiom vector memory overflows",
            )?,
            "Ontology axiom vector memory overflows",
        )?)?,
        "Ontology compiled memory overflows",
    )?;
    for axiom in &compiled.axioms {
        bytes = checked_add(
            bytes,
            cloned_string_bytes(axiom.subject.len())?,
            "Ontology axiom strings overflow",
        )?;
        bytes = checked_add(
            bytes,
            cloned_string_bytes(axiom.object.len())?,
            "Ontology axiom strings overflow",
        )?;
    }
    for map in [
        &compiled.superclasses,
        &compiled.superproperties,
        &compiled.domains,
        &compiled.ranges,
    ] {
        bytes = checked_add(
            bytes,
            string_vector_map_bytes(map)?,
            "Ontology relation map memory overflows",
        )?;
    }
    for map in [&compiled.aliases, &compiled.same_as] {
        for (key, value) in map {
            let entry = checked_add(
                TREE_ENTRY_UPPER_BYTES,
                checked_add(
                    cloned_string_bytes(key.len())?,
                    cloned_string_bytes(value.len())?,
                    "Ontology scalar map entry overflows",
                )?,
                "Ontology scalar map entry overflows",
            )?;
            bytes = checked_add(bytes, entry, "Ontology scalar map memory overflows")?;
        }
    }
    Ok(bytes)
}

fn collect_stats(document: &Value, deadline: Deadline) -> Result<OntologyInputStats> {
    let root = document
        .as_object()
        .ok_or_else(|| error("INVALID_ONTOLOGY", "ontology document must be an object"))?;
    if root.len() != 1 || !root.contains_key("axioms") {
        return Err(error(
            "INVALID_ONTOLOGY",
            "ontology document only accepts axioms",
        ));
    }
    let axioms = root
        .get("axioms")
        .and_then(Value::as_array)
        .ok_or_else(|| error("INVALID_ONTOLOGY", "ontology document requires axioms"))?;
    let mut stats = OntologyInputStats {
        axioms: axioms.len(),
        ..OntologyInputStats::default()
    };
    for axiom in axioms {
        deadline.check()?;
        let object = axiom
            .as_object()
            .ok_or_else(|| error("INVALID_ONTOLOGY", "ontology axiom must be an object"))?;
        if object.len() != 3
            || !object.contains_key("kind")
            || !object.contains_key("subject")
            || !object.contains_key("object")
        {
            return Err(error(
                "INVALID_ONTOLOGY",
                "ontology axiom fields are inconsistent",
            ));
        }
        let subject = object
            .get("subject")
            .and_then(Value::as_str)
            .ok_or_else(|| error("INVALID_ONTOLOGY", "ontology subject must be a string"))?;
        let target = object
            .get("object")
            .and_then(Value::as_str)
            .ok_or_else(|| error("INVALID_ONTOLOGY", "ontology object must be a string"))?;
        stats.max_term_bytes = stats.max_term_bytes.max(subject.len()).max(target.len());
        match object.get("kind").and_then(Value::as_str) {
            Some("subclass") => stats.subclass = increment(stats.subclass)?,
            Some("subproperty") => stats.subproperty = increment(stats.subproperty)?,
            Some("domain") => stats.domain = increment(stats.domain)?,
            Some("range") => stats.range = increment(stats.range)?,
            Some("alias") => stats.alias = increment(stats.alias)?,
            Some("same_as") => stats.same_as = increment(stats.same_as)?,
            _ => {
                return Err(error(
                    "INVALID_ONTOLOGY",
                    "ontology axiom kind is unsupported",
                ));
            }
        }
    }
    Ok(stats)
}

fn compilation_upper_bytes(
    stats: OntologyInputStats,
    input_encoded_bytes: usize,
    input_clone_bytes: usize,
    max_values: usize,
) -> Result<usize> {
    let relation_upper = |edges: usize| -> Result<usize> {
        let vertices = checked_mul(edges, 2, "Ontology vertex bound overflows")?;
        let possible = checked_mul(vertices, vertices, "Ontology relation bound overflows")?;
        Ok(possible.min(max_values))
    };
    let closure_edges = checked_add(
        relation_upper(stats.subclass)?,
        relation_upper(stats.subproperty)?,
        "Ontology closure relation bound overflows",
    )?;
    let inherited_edges = checked_add(
        relation_upper(checked_add(
            stats.domain,
            stats.subproperty,
            "Ontology domain bound overflows",
        )?)?,
        relation_upper(checked_add(
            stats.range,
            stats.subproperty,
            "Ontology range bound overflows",
        )?)?,
        "Ontology inherited relation bound overflows",
    )?;
    let scalar_entries = checked_add(
        stats.alias,
        checked_mul(stats.same_as, 2, "Ontology same-as entry bound overflows")?,
        "Ontology scalar entry bound overflows",
    )?;
    let string_bytes = cloned_string_bytes(stats.max_term_bytes)?;
    let relation_entry = checked_add(
        TREE_ENTRY_UPPER_BYTES,
        checked_add(
            checked_mul(
                size_of::<String>(),
                2,
                "Ontology relation slot bound overflows",
            )?,
            string_bytes,
            "Ontology relation entry bound overflows",
        )?,
        "Ontology relation entry bound overflows",
    )?;
    let relation_bytes = checked_mul(
        checked_add(
            closure_edges,
            inherited_edges,
            "Ontology relation count overflows",
        )?,
        checked_mul(
            relation_entry,
            RELATION_TRANSIENT_MULTIPLIER,
            "Ontology relation transient bound overflows",
        )?,
        "Ontology relation memory overflows",
    )?;
    let scalar_bytes = checked_mul(
        scalar_entries,
        checked_mul(
            checked_add(
                TREE_ENTRY_UPPER_BYTES,
                checked_mul(string_bytes, 2, "Ontology scalar strings overflow")?,
                "Ontology scalar entry overflows",
            )?,
            RELATION_TRANSIENT_MULTIPLIER,
            "Ontology scalar transient bound overflows",
        )?,
        "Ontology scalar memory overflows",
    )?;
    let input_bytes = checked_mul(
        input_clone_bytes,
        INPUT_TRANSIENT_MULTIPLIER,
        "Ontology input transient memory overflows",
    )?;
    let canonical_bytes = checked_mul(
        input_encoded_bytes,
        INPUT_TRANSIENT_MULTIPLIER,
        "Ontology canonical memory overflows",
    )?;
    checked_add(
        COMPILATION_FIXED_UPPER_BYTES,
        checked_add(
            checked_add(
                input_bytes,
                canonical_bytes,
                "Ontology input memory overflows",
            )?,
            checked_add(
                relation_bytes,
                scalar_bytes,
                "Ontology graph memory overflows",
            )?,
            "Ontology compilation memory overflows",
        )?,
        "Ontology compilation memory overflows",
    )
}

fn string_vector_map_bytes(map: &BTreeMap<String, Vec<String>>) -> Result<usize> {
    let mut bytes = 0;
    for (key, values) in map {
        let mut entry = checked_add(
            TREE_ENTRY_UPPER_BYTES,
            cloned_string_bytes(key.len())?,
            "Ontology relation map entry overflows",
        )?;
        entry = checked_add(
            entry,
            allocation_bytes(checked_mul(
                values.len(),
                checked_mul(
                    size_of::<String>(),
                    2,
                    "Ontology relation vector memory overflows",
                )?,
                "Ontology relation vector memory overflows",
            )?)?,
            "Ontology relation vector memory overflows",
        )?;
        for value in values {
            entry = checked_add(
                entry,
                cloned_string_bytes(value.len())?,
                "Ontology relation strings overflow",
            )?;
        }
        bytes = checked_add(bytes, entry, "Ontology relation map memory overflows")?;
    }
    Ok(bytes)
}

fn cloned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(checked_mul(
        len,
        2,
        "Ontology cloned string memory overflows",
    )?)
}

fn reserve_compilation_memory(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| StableError {
        code: "ONTOLOGY_MEMORY".into(),
        message: format!(
            "Ontology compilation memory is exhausted: {}",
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

fn increment(value: usize) -> Result<usize> {
    value
        .checked_add(1)
        .ok_or_else(|| memory_plan_error("Ontology axiom count overflows"))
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
    use super::*;

    fn document() -> Value {
        serde_json::json!({"axioms": [
            {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
            {"kind": "subclass", "subject": "urn:type:Person", "object": "urn:type:Agent"},
            {"kind": "subproperty", "subject": "urn:worksFor", "object": "urn:affiliatedWith"},
            {"kind": "domain", "subject": "urn:affiliatedWith", "object": "urn:type:Agent"},
            {"kind": "same_as", "subject": "urn:alice", "object": "urn:employee:1"}
        ]})
    }

    #[test]
    fn ontology_compilation_is_prepaid_bound_and_content_bound() {
        let document = document();
        let limits = SemanticLimits::default();
        let generous = SharedMemoryBudget::new(256 * 1024 * 1024);
        let deadline = Deadline::after(std::time::Duration::from_secs(2));
        let plan = plan_ontology_compilation(&document, limits, deadline, &generous).unwrap();
        assert_eq!(generous.usage().used, 0);

        let short = SharedMemoryBudget::new(plan.planning_bytes() - 1);
        let error = plan
            .execute(&document, limits, deadline, &short)
            .unwrap_err();
        assert_eq!(error.code, "ONTOLOGY_MEMORY");
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(plan.planning_bytes());
        let bounded = plan.execute(&document, limits, deadline, &exact).unwrap();
        assert_eq!(bounded.memory_bytes(), plan.retained_bytes());
        assert_eq!(
            bounded.compiled(),
            &compile_ontology(&document, limits, deadline).unwrap()
        );
        assert_eq!(exact.usage().used, plan.retained_bytes());

        let mut changed = document.clone();
        changed["axioms"][0]["object"] = Value::String("urn:type:Being".into());
        assert_eq!(
            plan.execute(&changed, limits, deadline, &generous)
                .unwrap_err()
                .code,
            "ONTOLOGY_MEMORY_PLAN"
        );
        let mut changed_limits = limits;
        changed_limits.max_values -= 1;
        assert_eq!(
            plan.execute(&document, changed_limits, deadline, &generous)
                .unwrap_err()
                .code,
            "ONTOLOGY_MEMORY_PLAN"
        );
        assert_eq!(
            plan_ontology_compilation(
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

    #[test]
    fn ontology_compilation_accounts_for_transitive_closure_amplification() {
        let axioms = (0..48)
            .map(|index| {
                serde_json::json!({
                    "kind": "subclass",
                    "subject": format!("urn:type:{index}"),
                    "object": format!("urn:type:{}", index + 1)
                })
            })
            .collect::<Vec<_>>();
        let document = serde_json::json!({"axioms": axioms});
        let limits = SemanticLimits::default();
        let generous = SharedMemoryBudget::new(256 * 1024 * 1024);
        let deadline = Deadline::after(std::time::Duration::from_secs(2));
        let plan = plan_ontology_compilation(&document, limits, deadline, &generous).unwrap();
        assert_eq!(generous.usage().used, 0);
        let exact = SharedMemoryBudget::new(plan.planning_bytes());
        let bounded = plan.execute(&document, limits, deadline, &exact).unwrap();
        assert_eq!(
            bounded
                .compiled()
                .superclasses
                .values()
                .map(Vec::len)
                .sum::<usize>(),
            (1..=48).sum::<usize>()
        );
        assert!(plan.planning_bytes() > plan.retained_bytes());
        assert_eq!(exact.usage().used, plan.retained_bytes());
        drop(bounded);
        assert_eq!(exact.usage().used, 0);
    }
}
