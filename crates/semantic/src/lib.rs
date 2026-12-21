#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use cognivium_common::{Deadline, Digest, Result, StableError, stream_io::DigestWriter};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

mod containers;
use containers::ExpansionBudget;
pub use containers::{CONTAINER_PROFILE, FLATTENED_PROFILE, ProcessingProfile};
mod context_memory;
mod datatype;
pub use datatype::{DATATYPE_EXPORT_PROFILE, DATATYPE_PROFILE};
mod direction;
mod language;
pub use direction::{DIRECTION_EXPORT_PROFILE, DIRECTION_PROFILE, DirectionMapping};
use language::ContextRules;
pub use language::{LANGUAGE_EXPORT_PROFILE, LANGUAGE_PROFILE, compile_registered_context};
mod document_memory;
mod export;
mod flatten;
mod inference_memory;
mod ontology_compilation_memory;
mod projection_compilation_memory;
mod projection_memory;
mod shape;
mod shape_schema;
mod shape_values;
pub use shape::{
    ShapeProfile, compile_shapes, compile_shapes_for_profile, validate_node, validate_semantic_node,
};
use shape::{
    compile_shapes_at_deadline, matches_datatype, matches_node_kind, visit_node_violations,
};
use shape_values::{ShapeInput, ShapeValue};
mod rdf_literal;
mod shape_compilation_memory;
mod shape_memory;
mod shape_properties;
mod shape_terms;
pub use context_memory::{
    BoundedActiveContext, ContextCompilationPlan, active_context_cloned_retained_bytes,
    plan_context_compilation, plan_registered_context_compilation,
};
pub use document_memory::{
    BoundedProcessedDocument, DocumentProcessingPlan, json_value_cloned_retained_bytes,
    json_value_retained_bytes, plan_document_processing, plan_document_processing_for_profile,
    processed_document_cloned_retained_bytes, processed_document_retained_bytes,
};
pub use export::{
    CONTAINER_EXPORT_PROFILE, GraphEdge, GraphPattern, NUMERIC_EXPORT_PROFILE,
    SEMANTIC_EXPORT_PROFILE, compact_document, export_compacted_json_ld, export_nquads,
    graph_edges, query_graph, semantic_export_profile, validate_graph_pattern,
};
pub use inference_memory::{
    BoundedDerivedStatements, InferenceExecutionPlan, derived_statement_cloned_retained_bytes,
    derived_statement_retained_bytes, derived_statements_retained_bytes,
    inference_planning_memory_bytes, plan_inference_execution,
};
pub use ontology_compilation_memory::{
    BoundedCompiledOntology, OntologyCompilationPlan, compiled_ontology_retained_bytes,
    plan_ontology_compilation,
};
pub use projection_compilation_memory::{
    BoundedCompiledProjectionSet, ProjectionCompilationPlan,
    compiled_projection_set_retained_bytes, plan_projection_compilation,
};
pub use projection_memory::{
    BoundedProjectionRows, ProjectionExecutionPlan, plan_projection_execution,
    projected_row_retained_bytes, projected_rows_retained_bytes, projection_planning_memory_bytes,
};
pub use shape_compilation_memory::{
    BoundedCompiledShapeSet, ShapeCompilationPlan, compiled_shape_set_retained_bytes,
    plan_shape_compilation, plan_shape_compilation_for_profile,
};
pub use shape_memory::{
    BoundedShapeValidation, ShapeValidationPlan, plan_semantic_shape_validation,
    plan_shape_validation,
};

pub const SEMANTIC_PROFILE: &str = "cognivium-jsonld-safe-1";
pub const ONTOLOGY_PROFILE: &str = "cognivium-ontology-safe-1";
pub const PROJECTION_PROFILE: &str = "cognivium-projection-safe-1";

const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

#[derive(Debug, Clone, Copy)]
pub struct SemanticLimits {
    pub max_bytes: usize,
    pub max_depth: usize,
    pub max_nodes: usize,
    pub max_terms: usize,
    pub max_values: usize,
}

impl Default for SemanticLimits {
    fn default() -> Self {
        Self {
            max_bytes: 1024 * 1024,
            max_depth: 64,
            max_nodes: 100_000,
            max_terms: 4_096,
            max_values: 100_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TermDefinition {
    pub iri: String,
    pub type_mapping: Option<String>,
    pub language: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub language_reset: bool,
    #[serde(default, skip_serializing_if = "DirectionMapping::inherited")]
    pub direction: DirectionMapping,
    pub container: Option<String>,
    pub prefix: bool,
    pub protected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActiveContext {
    pub terms: BTreeMap<String, TermDefinition>,
    pub vocab: Option<String>,
    pub base: Option<String>,
    pub default_language: Option<String>,
    #[serde(default, skip_serializing_if = "DirectionMapping::inherited")]
    pub default_direction: DirectionMapping,
    pub protected: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub legacy_protected_language_conflict: bool,
    pub canonical_document: String,
    pub digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcessedDocument {
    pub profile: String,
    pub context_digest: Digest,
    pub expanded: Value,
    pub flattened: Vec<Value>,
    pub canonical_json: String,
    pub dataset_digest: Digest,
}

pub fn canonical_json(value: &Value, limits: SemanticLimits) -> Result<String> {
    let serialized_bytes = validate_limits(value, limits)?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(serialized_bytes)
        .map_err(allocation_error)?;
    write_canonical(value, &mut output)?;
    String::from_utf8(output).map_err(|error| StableError::new("INVALID_JSON", error.to_string()))
}

/// Hashes the exact canonical JSON byte stream without retaining that stream.
///
/// This is the bounded-memory counterpart to [`canonical_json`]. Both APIs use
/// the same traversal, key ordering and scalar serialization implementation.
pub fn canonical_json_digest(value: &Value, limits: SemanticLimits) -> Result<Digest> {
    validate_limits(value, limits)?;
    let mut output = DigestWriter::default();
    write_canonical(value, &mut output)?;
    let (digest, _) = output.finish();
    Ok(Digest::from_blake3_bytes(digest))
}

pub fn compile_context(document: &Value, limits: SemanticLimits) -> Result<ActiveContext> {
    compile_context_at_deadline(
        document,
        limits,
        Deadline::unbounded(),
        ContextRules::Current,
    )
}

pub(crate) fn compile_context_at_deadline(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    rules: ContextRules,
) -> Result<ActiveContext> {
    deadline.check()?;
    validate_limits(document, limits)?;
    deadline.check()?;
    let canonical_document = canonical_json(document, limits)?;
    deadline.check()?;
    let root = document
        .as_object()
        .ok_or_else(|| error("INVALID_CONTEXT", "context document must be an object"))?;
    let local = root
        .get("@context")
        .ok_or_else(|| error("INVALID_CONTEXT", "context document requires @context"))?;
    let mut builder = ContextBuilder::default();
    builder.apply(local, limits, deadline, rules)?;
    if builder.terms.len() > limits.max_terms {
        return Err(error("CONTEXT_LIMIT", "context term budget exceeded"));
    }
    validate_context_graph(&builder, deadline)?;
    deadline.check()?;
    let digest = Digest::blake3(canonical_document.as_bytes());
    Ok(ActiveContext {
        terms: builder.terms,
        vocab: builder.vocab,
        base: builder.base,
        default_language: builder.default_language,
        default_direction: builder.default_direction,
        protected: builder.protected,
        legacy_protected_language_conflict: builder.legacy_protected_language_conflict,
        canonical_document,
        digest,
    })
}

pub fn process_document(
    document: &Value,
    context: &ActiveContext,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<ProcessedDocument> {
    process_document_for_profile(
        document,
        context,
        limits,
        deadline,
        ProcessingProfile::for_context(context),
    )
}

pub fn process_document_for_profile(
    document: &Value,
    context: &ActiveContext,
    limits: SemanticLimits,
    deadline: Deadline,
    profile: ProcessingProfile,
) -> Result<ProcessedDocument> {
    ProcessingProfile::registered(profile.name(), context)?;
    validate_limits(document, limits)?;
    deadline.check()?;
    if !document.is_object()
        && !document
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_object))
    {
        return Err(error(
            "INVALID_JSONLD",
            "named-node profile requires an object or array of objects",
        ));
    }
    if contains_key(document, "@context") {
        return Err(error(
            "INLINE_CONTEXT_FORBIDDEN",
            "documents must reference a registered context hash",
        ));
    }
    let mut values = ExpansionBudget::new(profile, limits);
    let expanded = expand_value(document, context, None, 0, &mut values, limits, deadline)?;
    let canonical_json = canonical_json(&expanded, limits)?;
    let flattened = match profile {
        p if p.uses_flattening() => flatten::flatten(&expanded, limits, deadline)?,
        _ => match &expanded {
            Value::Array(items) => items.clone(),
            Value::Null => Vec::new(),
            value => vec![value.clone()],
        },
    };
    Ok(ProcessedDocument {
        profile: profile.name().into(),
        context_digest: context.digest.clone(),
        expanded,
        flattened,
        dataset_digest: Digest::blake3(canonical_json.as_bytes()),
        canonical_json,
    })
}

#[derive(Debug, Default)]
struct ContextBuilder {
    iri_growth: usize,
    terms: BTreeMap<String, TermDefinition>,
    vocab: Option<String>,
    base: Option<String>,
    default_language: Option<String>,
    default_direction: DirectionMapping,
    protected: bool,
    legacy_protected_language_conflict: bool,
}

impl ContextBuilder {
    fn apply(
        &mut self,
        local: &Value,
        limits: SemanticLimits,
        deadline: Deadline,
        rules: ContextRules,
    ) -> Result<()> {
        deadline.check()?;
        match local {
            Value::Null => {
                if self.terms.values().any(|term| term.protected) {
                    return Err(error("PROTECTED_TERM", "protected context cannot be reset"));
                }
                *self = Self::default();
                Ok(())
            }
            Value::Array(values) => {
                if values.len() > limits.max_terms {
                    return Err(error("CONTEXT_LIMIT", "context array is too large"));
                }
                for value in values {
                    deadline.check()?;
                    if value.is_string() {
                        return Err(remote_context());
                    }
                    self.apply(value, limits, deadline, rules)?;
                }
                Ok(())
            }
            Value::String(_) => Err(remote_context()),
            Value::Object(definitions) => self.apply_map(definitions, limits, deadline, rules),
            _ => Err(error(
                "INVALID_CONTEXT",
                "@context must be an object, array or null",
            )),
        }
    }

    fn apply_map(
        &mut self,
        definitions: &Map<String, Value>,
        limits: SemanticLimits,
        deadline: Deadline,
        rules: ContextRules,
    ) -> Result<()> {
        deadline.check()?;
        if definitions.contains_key("@import") {
            return Err(remote_context());
        }
        if let Some(version) = definitions.get("@version")
            && version.as_f64() != Some(1.1)
        {
            return Err(error(
                "PROCESSING_MODE_CONFLICT",
                "only JSON-LD 1.1 processing mode is accepted",
            ));
        }
        if definitions.contains_key("@vocab") {
            self.vocab = optional_absolute_iri(definitions.get("@vocab"), "@vocab")?;
        }
        if definitions.contains_key("@base") {
            self.base = optional_absolute_iri(definitions.get("@base"), "@base")?;
        }
        if definitions.contains_key("@language") {
            self.default_language = optional_string(definitions.get("@language"), "@language")?;
        }
        if definitions.contains_key("@direction") {
            self.default_direction = DirectionMapping::parse(definitions.get("@direction"))?;
        }
        if let Some(protected) = definitions.get("@protected") {
            self.protected = protected
                .as_bool()
                .ok_or_else(|| error("INVALID_CONTEXT", "@protected must be boolean"))?;
        }
        for (term, definition) in definitions {
            deadline.check()?;
            if term.starts_with('@') {
                if !matches!(
                    term.as_str(),
                    "@version" | "@vocab" | "@base" | "@language" | "@direction" | "@protected"
                ) {
                    return Err(error(
                        "UNSUPPORTED_CONTEXT_FEATURE",
                        format!("context keyword {term} is not supported"),
                    ));
                }
                continue;
            }
            validate_term_name(term)?;
            if is_security_term(term) {
                return Err(error(
                    "SECURITY_TERM_REDEFINITION",
                    "security-critical terms cannot be redefined",
                ));
            }
            if definition.is_null() {
                if self
                    .terms
                    .get(term)
                    .is_some_and(|current| current.protected)
                {
                    return Err(error("PROTECTED_TERM", "protected term cannot be removed"));
                }
                self.terms.remove(term);
                continue;
            }
            let mut compiled = compile_term(definition, self.protected, deadline, rules)?;
            if rules == ContextRules::Current {
                datatype::bind_term(
                    &mut compiled,
                    definition,
                    datatype::Vocabulary {
                        terms: &self.terms,
                        definitions: Some(definitions),
                        vocab: self.vocab.as_deref(),
                    },
                    limits,
                    &mut self.iri_growth,
                )?;
            }
            if let Some(current) = self.terms.get(term).filter(|term| term.protected) {
                let reset = compiled.language_reset;
                if rules == ContextRules::Legacy && reset != current.language_reset {
                    self.legacy_protected_language_conflict = true;
                    compiled.language_reset = current.language_reset;
                }
                if current != &compiled {
                    return Err(error("PROTECTED_TERM", "protected term cannot be changed"));
                }
                compiled.language_reset = reset;
            }
            self.terms.insert(term.clone(), compiled);
        }
        Ok(())
    }
}

fn compile_term(
    value: &Value,
    inherited_protected: bool,
    deadline: Deadline,
    rules: ContextRules,
) -> Result<TermDefinition> {
    deadline.check()?;
    if let Some(iri) = value.as_str() {
        return Ok(TermDefinition {
            iri: validate_iri_mapping(iri)?,
            type_mapping: None,
            language: None,
            language_reset: false,
            direction: DirectionMapping::Inherit,
            container: None,
            prefix: false,
            protected: inherited_protected,
        });
    }
    let object = value.as_object().ok_or_else(|| {
        error(
            "INVALID_TERM_DEFINITION",
            "term definition must be string or object",
        )
    })?;
    for key in object.keys() {
        deadline.check()?;
        if !matches!(
            key.as_str(),
            "@id" | "@type" | "@language" | "@direction" | "@container" | "@prefix" | "@protected"
        ) {
            return Err(error(
                "UNSUPPORTED_CONTEXT_FEATURE",
                format!("term option {key} is not supported"),
            ));
        }
    }
    let iri = object
        .get("@id")
        .and_then(Value::as_str)
        .ok_or_else(|| error("INVALID_TERM_DEFINITION", "term object requires string @id"))?;
    let type_mapping = optional_string(object.get("@type"), "@type")?;
    if rules != ContextRules::Current
        && type_mapping
            .as_deref()
            .is_some_and(|value| !matches!(value, "@id" | "@vocab") && !is_absolute_iri(value))
    {
        return Err(error(
            "INVALID_TERM_DEFINITION",
            "@type must be @id, @vocab or an absolute IRI",
        ));
    }
    let container = optional_string(object.get("@container"), "@container")?;
    if container
        .as_deref()
        .is_some_and(|value| !matches!(value, "@language" | "@graph"))
    {
        return Err(error(
            "UNSUPPORTED_CONTEXT_FEATURE",
            "only @language and @graph containers are supported",
        ));
    }
    Ok(TermDefinition {
        iri: validate_iri_mapping(iri)?,
        type_mapping,
        language: optional_string(object.get("@language"), "@language")?,
        language_reset: object.get("@language").is_some_and(Value::is_null),
        direction: DirectionMapping::parse(object.get("@direction"))?,
        container,
        prefix: object.get("@prefix").map_or(Ok(false), |value| {
            value
                .as_bool()
                .ok_or_else(|| error("INVALID_TERM_DEFINITION", "@prefix must be boolean"))
        })?,
        protected: object
            .get("@protected")
            .map_or(Ok(inherited_protected), |value| {
                value
                    .as_bool()
                    .ok_or_else(|| error("INVALID_TERM_DEFINITION", "@protected must be boolean"))
            })?,
    })
}

fn validate_context_graph(builder: &ContextBuilder, deadline: Deadline) -> Result<()> {
    let mut iris = BTreeMap::<&str, &str>::new();
    for (term, definition) in &builder.terms {
        deadline.check()?;
        if let Some(previous) = iris.insert(&definition.iri, term)
            && previous != term
        {
            return Err(error(
                "AMBIGUOUS_CONTEXT",
                "multiple terms map to the same IRI",
            ));
        }
        if definition.iri == *term {
            return Err(error(
                "RECURSIVE_CONTEXT",
                "term maps recursively to itself",
            ));
        }
    }
    Ok(())
}

fn expand_value(
    value: &Value,
    context: &ActiveContext,
    active_property: Option<&TermDefinition>,
    depth: usize,
    values: &mut ExpansionBudget,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<Value> {
    deadline.check()?;
    if depth > limits.max_depth {
        return Err(error("SEMANTIC_LIMIT", "expansion depth exceeded"));
    }
    values.consume()?;
    match value {
        Value::Null => Ok(Value::Null),
        Value::Array(items) if values.profile.uses_flattening() => {
            let mut expanded = Vec::with_capacity(items.len());
            for item in items {
                let member = expand_value(
                    item,
                    context,
                    active_property,
                    depth + 1,
                    values,
                    limits,
                    deadline,
                )?;
                if is_null_item(&member) {
                    continue;
                }
                match member {
                    Value::Array(nested) => expanded.extend(nested),
                    member => expanded.push(member),
                }
            }
            Ok(Value::Array(expanded))
        }
        Value::Array(items) => items
            .iter()
            .map(|item| {
                expand_value(
                    item,
                    context,
                    active_property,
                    depth + 1,
                    values,
                    limits,
                    deadline,
                )
            })
            .collect::<Result<Vec<_>>>()
            .map(Value::Array),
        Value::Object(object) => expand_object(object, context, depth, values, limits, deadline),
        scalar => expand_scalar(scalar, active_property, context, values.profile),
    }
}

fn is_null_item(item: &Value) -> bool {
    item.is_null() || item.get("@value").is_some_and(Value::is_null)
}

fn expand_object(
    object: &Map<String, Value>,
    context: &ActiveContext,
    depth: usize,
    values: &mut ExpansionBudget,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<Value> {
    let mut result = BTreeMap::<String, Value>::new();
    for (key, value) in object {
        if key == "@context" {
            return Err(error(
                "INLINE_CONTEXT_FORBIDDEN",
                "inline contexts are not accepted",
            ));
        }
        let expanded_key = expand_key(key, context)?;
        let expanded_value = match expanded_key.as_str() {
            "@id" => Value::String(expand_identifier(
                value
                    .as_str()
                    .ok_or_else(|| error("INVALID_JSONLD", "@id must be a string"))?,
                context,
            )?),
            "@type"
                if values.profile == ProcessingProfile::Typed
                    && (object.contains_key("@value")
                        || object
                            .keys()
                            .any(|k| context.terms.get(k).is_some_and(|t| t.iri == "@value"))) =>
            {
                if value.is_null() {
                    Value::Null
                } else {
                    datatype::explicit_type(value, context, limits)?
                }
            }
            "@type" => expand_types(value, context)?,
            "@value" => {
                if !value.is_string()
                    && !value.is_number()
                    && !value.is_boolean()
                    && !value.is_null()
                {
                    return Err(error("INVALID_JSONLD", "@value must be scalar"));
                }
                value.clone()
            }
            "@direction" if values.profile.uses_direction() => {
                let text = value
                    .as_str()
                    .filter(|dir| direction::valid(dir))
                    .ok_or_else(|| {
                        error("INVALID_JSONLD", "value @direction must be ltr or rtl")
                    })?;
                Value::String(text.into())
            }
            "@language" => Value::String(
                value
                    .as_str()
                    .ok_or_else(|| error("INVALID_JSONLD", "@language must be a string"))?
                    .to_ascii_lowercase(),
            ),
            "@graph" => expand_value(value, context, None, depth + 1, values, limits, deadline)?,
            _ if expanded_key.starts_with('@') => {
                return Err(error(
                    "UNSUPPORTED_JSONLD_FEATURE",
                    format!("keyword {expanded_key} is not supported"),
                ));
            }
            _ => {
                let term = context.terms.get(key);
                let container = term.and_then(|term| term.container.as_deref());
                if values.profile.uses_containers()
                    && container == Some("@language")
                    && let Some(map) = value.as_object()
                {
                    let direction = (values.profile.uses_direction())
                        .then(|| direction::effective(context, term))
                        .flatten();
                    values.language_map(map, direction, deadline)?
                } else {
                    let expanded =
                        expand_value(value, context, term, depth + 1, values, limits, deadline)?;
                    if values.profile.uses_containers() && container == Some("@graph") {
                        let mut graphs = Vec::new();
                        values.graph_items(expanded, deadline, &mut graphs)?;
                        Value::Array(graphs)
                    } else {
                        expanded
                    }
                }
            }
        };
        if values.profile.uses_flattening()
            && !expanded_key.starts_with('@')
            && (value.is_null() || is_null_item(&expanded_value))
        {
            continue;
        }
        merge_expanded(&mut result, expanded_key, expanded_value)?;
    }
    if values.profile == ProcessingProfile::Typed && result.get("@type").is_some_and(Value::is_null)
    {
        result.remove("@type");
    }
    if values.profile == ProcessingProfile::Typed
        && result.contains_key("@value")
        && result.contains_key("@type")
        && result.contains_key("@language")
    {
        return Err(error(
            "INVALID_JSONLD",
            "a typed literal cannot have a language",
        ));
    }
    if result.contains_key("@direction")
        && (result.contains_key("@type")
            || !result
                .get("@value")
                .is_some_and(|v| v.is_string() || v.is_null()))
    {
        return Err(error(
            "INVALID_JSONLD",
            "direction requires an untyped string literal",
        ));
    }
    if result.contains_key("@value")
        && result.keys().any(|key| {
            !matches!(
                key.as_str(),
                "@value" | "@type" | "@language" | "@direction"
            )
        })
    {
        return Err(error("INVALID_JSONLD", "unsupported value object member"));
    }
    Ok(Value::Object(result.into_iter().collect()))
}

fn expand_scalar(
    value: &Value,
    term: Option<&TermDefinition>,
    context: &ActiveContext,
    profile: ProcessingProfile,
) -> Result<Value> {
    if let Some(term) = term
        && matches!(term.type_mapping.as_deref(), Some("@id" | "@vocab"))
    {
        let identifier = value
            .as_str()
            .ok_or_else(|| error("INVALID_JSONLD", "IRI-valued term requires a string"))?;
        let expanded = if term.type_mapping.as_deref() == Some("@vocab") {
            expand_vocab(identifier, context)?
        } else {
            expand_identifier(identifier, context)?
        };
        return Ok(serde_json::json!({"@id": expanded}));
    }
    let mut object = Map::new();
    object.insert("@value".into(), value.clone());
    if let Some(datatype) = term.and_then(|definition| definition.type_mapping.as_ref()) {
        object.insert("@type".into(), Value::String(datatype.clone()));
    } else if let Some(language) = language::effective(context, term, profile)
        && value.is_string()
    {
        object.insert(
            "@language".into(),
            Value::String(language.to_ascii_lowercase()),
        );
    }
    if profile.uses_direction()
        && value.is_string()
        && !object.contains_key("@type")
        && let Some(direction) = direction::effective(context, term)
    {
        object.insert("@direction".into(), Value::String(direction.into()));
    }
    Ok(Value::Object(object))
}

fn expand_key(key: &str, context: &ActiveContext) -> Result<String> {
    if key.starts_with('@') {
        return Ok(key.into());
    }
    if let Some(term) = context.terms.get(key) {
        return Ok(term.iri.clone());
    }
    expand_vocab(key, context)
}

fn expand_vocab(value: &str, context: &ActiveContext) -> Result<String> {
    if let Some(expanded) = expand_compact_iri(value, context)? {
        return Ok(expanded);
    }
    if is_absolute_iri(value) {
        return reject_blank_node(value);
    }
    context
        .vocab
        .as_ref()
        .map(|vocab| format!("{vocab}{value}"))
        .ok_or_else(|| error("UNMAPPED_TERM", "term has no registered IRI mapping"))
}

fn expand_identifier(value: &str, context: &ActiveContext) -> Result<String> {
    if let Some(expanded) = expand_compact_iri(value, context)? {
        return Ok(expanded);
    }
    if is_absolute_iri(value) {
        return reject_blank_node(value);
    }
    context
        .base
        .as_ref()
        .map(|base| format!("{base}{value}"))
        .ok_or_else(|| error("RELATIVE_IRI", "relative @id requires a registered @base"))
}

fn expand_compact_iri(value: &str, context: &ActiveContext) -> Result<Option<String>> {
    let Some((prefix, suffix)) = value.split_once(':') else {
        return Ok(None);
    };
    if prefix == "_" {
        return Err(error(
            "BLANK_NODE_UNSUPPORTED",
            "blank nodes are not accepted",
        ));
    }
    Ok(context.terms.get(prefix).and_then(|term| {
        (term.prefix || term.iri.ends_with('/') || term.iri.ends_with('#'))
            .then(|| format!("{}{}", term.iri, suffix))
    }))
}

fn expand_types(value: &Value, context: &ActiveContext) -> Result<Value> {
    match value {
        Value::String(item) => Ok(Value::Array(vec![Value::String(expand_vocab(
            item, context,
        )?)])),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .ok_or_else(|| error("INVALID_JSONLD", "@type entries must be strings"))
                    .and_then(|item| expand_vocab(item, context))
                    .map(Value::String)
            })
            .collect::<Result<Vec<_>>>()
            .map(Value::Array),
        _ => Err(error("INVALID_JSONLD", "@type must be string or array")),
    }
}

fn merge_expanded(result: &mut BTreeMap<String, Value>, key: String, value: Value) -> Result<()> {
    if key.starts_with('@') {
        if result.insert(key, value).is_some() {
            return Err(error("DUPLICATE_KEYWORD", "JSON-LD keyword appears twice"));
        }
        return Ok(());
    }
    let values = match value {
        Value::Array(values) => values,
        value => vec![value],
    };
    if let Some(existing) = result.get_mut(&key) {
        existing
            .as_array_mut()
            .ok_or_else(|| error("INVALID_JSONLD", "expanded property is not an array"))?
            .extend(values);
    } else {
        result.insert(key, Value::Array(values));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShapeTarget {
    Observation,
    Resource,
    Entity,
    Artifact,
    Chunk,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ValueDatatype {
    String,
    Integer,
    Number,
    Boolean,
    Object,
    Array,
    Iri,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    Iri,
    Literal,
    IriOrLiteral,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PropertyShape {
    pub path: String,
    #[serde(default)]
    pub min_count: Option<usize>,
    #[serde(default)]
    pub max_count: Option<usize>,
    #[serde(default)]
    pub datatype: Option<ValueDatatype>,
    #[serde(default)]
    pub node_kind: Option<NodeKind>,
    #[serde(default)]
    pub min_length: Option<usize>,
    #[serde(default)]
    pub max_length: Option<usize>,
    #[serde(default)]
    pub min_inclusive: Option<f64>,
    #[serde(default)]
    pub max_inclusive: Option<f64>,
    #[serde(default, rename = "in")]
    pub allowed_values: Vec<Value>,
    #[serde(default)]
    pub has_value: Option<Value>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NodeShape {
    pub shape_id: String,
    pub target: ShapeTarget,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub ignored_properties: BTreeSet<String>,
    pub properties: Vec<PropertyShape>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CompiledShapeSet {
    pub profile: String,
    pub shapes: Vec<NodeShape>,
    pub canonical_document: String,
    pub digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ValidationViolation {
    pub shape_id: String,
    pub path: String,
    pub constraint: String,
    pub severity: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ValidationReport {
    pub conforms: bool,
    pub checked_values: usize,
    pub violations: Vec<ValidationViolation>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum OntologyAxiomKind {
    Subclass,
    Subproperty,
    Domain,
    Range,
    Alias,
    SameAs,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct OntologyAxiom {
    pub kind: OntologyAxiomKind,
    pub subject: String,
    pub object: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OntologyDocument {
    axioms: Vec<OntologyAxiom>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompiledOntology {
    pub profile: String,
    pub digest: Digest,
    pub axioms: Vec<OntologyAxiom>,
    pub superclasses: BTreeMap<String, Vec<String>>,
    pub superproperties: BTreeMap<String, Vec<String>>,
    pub domains: BTreeMap<String, Vec<String>>,
    pub ranges: BTreeMap<String, Vec<String>>,
    pub aliases: BTreeMap<String, String>,
    pub same_as: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DerivedStatement {
    pub statement_id: String,
    pub subject: String,
    pub predicate: String,
    pub object: Value,
    pub rule: String,
    pub premises: Vec<String>,
    pub ontology_digest: Digest,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionDatatype {
    String,
    Integer,
    Number,
    Boolean,
    Iri,
    Json,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionCardinality {
    One,
    Many,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct ProjectionFieldRule {
    pub source: String,
    pub target: String,
    pub datatype: ProjectionDatatype,
    pub cardinality: ProjectionCardinality,
    #[serde(default)]
    pub required: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct ProjectionRule {
    pub rule_id: String,
    #[serde(default)]
    pub target_type: Option<String>,
    pub target_kind: String,
    pub fields: Vec<ProjectionFieldRule>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectionDocument {
    rules: Vec<ProjectionRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompiledProjectionSet {
    pub profile: String,
    pub digest: Digest,
    pub rules: Vec<ProjectionRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProjectedRow {
    pub row_id: String,
    pub canonical_node_id: String,
    pub rule_id: String,
    pub target_kind: String,
    pub fields: BTreeMap<String, Value>,
    pub canonical_dataset_digest: Digest,
    pub ontology_digest: Option<Digest>,
    pub projection_digest: Digest,
}

pub fn compile_ontology(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<CompiledOntology> {
    validate_limits(document, limits)?;
    deadline.check()?;
    let parsed: OntologyDocument = serde_json::from_value(document.clone())
        .map_err(|err| error("INVALID_ONTOLOGY", err.to_string()))?;
    if parsed.axioms.len() > 10_000 || parsed.axioms.len() > limits.max_nodes {
        return Err(error("ONTOLOGY_LIMIT", "ontology axiom budget exceeded"));
    }
    let mut axioms = parsed.axioms;
    for axiom in &axioms {
        deadline.check()?;
        validate_named_iri(&axiom.subject, "ontology subject")?;
        validate_named_iri(&axiom.object, "ontology object")?;
        if axiom.subject == axiom.object && !matches!(axiom.kind, OntologyAxiomKind::SameAs) {
            return Err(error("ONTOLOGY_CYCLE", "self-referential ontology axiom"));
        }
    }
    axioms.sort();
    if axioms.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(error("INVALID_ONTOLOGY", "ontology axioms must be unique"));
    }

    let mut class_graph = BTreeMap::<String, BTreeSet<String>>::new();
    let mut property_graph = BTreeMap::<String, BTreeSet<String>>::new();
    let mut direct_domains = BTreeMap::<String, BTreeSet<String>>::new();
    let mut direct_ranges = BTreeMap::<String, BTreeSet<String>>::new();
    let mut alias_graph = BTreeMap::<String, BTreeSet<String>>::new();
    let mut same_graph = BTreeMap::<String, BTreeSet<String>>::new();
    for axiom in &axioms {
        let destination = match axiom.kind {
            OntologyAxiomKind::Subclass => &mut class_graph,
            OntologyAxiomKind::Subproperty => &mut property_graph,
            OntologyAxiomKind::Domain => &mut direct_domains,
            OntologyAxiomKind::Range => &mut direct_ranges,
            OntologyAxiomKind::Alias => &mut alias_graph,
            OntologyAxiomKind::SameAs => {
                same_graph
                    .entry(axiom.object.clone())
                    .or_default()
                    .insert(axiom.subject.clone());
                &mut same_graph
            }
        };
        destination
            .entry(axiom.subject.clone())
            .or_default()
            .insert(axiom.object.clone());
    }
    if alias_graph.values().any(|values| values.len() != 1) {
        return Err(error(
            "INVALID_ONTOLOGY",
            "an alias must have exactly one target",
        ));
    }
    let superclasses =
        transitive_closure(&class_graph, limits.max_depth, limits.max_values, deadline)?;
    let superproperties = transitive_closure(
        &property_graph,
        limits.max_depth,
        limits.max_values,
        deadline,
    )?;
    let aliases = resolve_aliases(&alias_graph, limits.max_depth, deadline)?;
    let same_as = same_as_representatives(&same_graph, limits.max_values, deadline)?;
    let domains = inherit_property_constraints(
        &direct_domains,
        &superproperties,
        limits.max_values,
        deadline,
    )?;
    let ranges = inherit_property_constraints(
        &direct_ranges,
        &superproperties,
        limits.max_values,
        deadline,
    )?;
    let normalized = serde_json::json!({"axioms": axioms});
    let digest = Digest::blake3(canonical_json(&normalized, limits)?.as_bytes());
    Ok(CompiledOntology {
        profile: ONTOLOGY_PROFILE.into(),
        digest,
        axioms,
        superclasses,
        superproperties,
        domains,
        ranges,
        aliases,
        same_as,
    })
}

pub fn infer_document(
    document: &ProcessedDocument,
    ontology: &CompiledOntology,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<Vec<DerivedStatement>> {
    let mut derived = BTreeMap::<String, DerivedStatement>::new();
    walk_inference_candidates(document, ontology, limits, deadline, |candidate| {
        let statement = build_derived_statement(candidate, ontology, limits)?;
        derived
            .entry(statement.statement_id.clone())
            .or_insert(statement);
        Ok(())
    })?;
    Ok(derived.into_values().collect())
}

pub(crate) struct InferenceCandidate<'a> {
    pub(crate) subject: &'a str,
    pub(crate) predicate: &'a str,
    pub(crate) object: Value,
    pub(crate) rule: &'static str,
    pub(crate) premises: Vec<String>,
}

pub(crate) fn walk_inference_candidates(
    document: &ProcessedDocument,
    ontology: &CompiledOntology,
    limits: SemanticLimits,
    deadline: Deadline,
    mut emit: impl FnMut(InferenceCandidate<'_>) -> Result<()>,
) -> Result<usize> {
    deadline.check()?;
    let mut candidates = 0_usize;
    for node in &document.flattened {
        deadline.check()?;
        let object = node
            .as_object()
            .ok_or_else(|| error("INVALID_CANONICAL_NODE", "canonical node must be an object"))?;
        let Some(subject) = object.get("@id").and_then(Value::as_str) else {
            continue;
        };
        validate_named_iri(subject, "canonical node ID")?;
        let canonical_subject = ontology
            .same_as
            .get(subject)
            .map_or(subject, String::as_str);
        for explicit_type in string_values(object.get("@type"))? {
            if let Some(superclasses) = ontology.superclasses.get(explicit_type) {
                for superclass in superclasses {
                    admit_inference_candidate(&mut candidates, limits, deadline)?;
                    emit(InferenceCandidate {
                        subject: canonical_subject,
                        predicate: RDF_TYPE,
                        object: Value::String(superclass.clone()),
                        rule: "subclass",
                        premises: vec![fact_digest(
                            subject,
                            RDF_TYPE,
                            &Value::String(explicit_type.into()),
                        )?],
                    })?;
                }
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
            let values = array_or_one(raw_values);
            if predicate != raw_predicate {
                for value in &values {
                    admit_inference_candidate(&mut candidates, limits, deadline)?;
                    emit(InferenceCandidate {
                        subject: canonical_subject,
                        predicate,
                        object: (*value).clone(),
                        rule: "alias",
                        premises: vec![fact_digest(subject, raw_predicate, value)?],
                    })?;
                }
            }
            if let Some(properties) = ontology.superproperties.get(predicate) {
                for property in properties {
                    for value in &values {
                        admit_inference_candidate(&mut candidates, limits, deadline)?;
                        emit(InferenceCandidate {
                            subject: canonical_subject,
                            predicate: property,
                            object: (*value).clone(),
                            rule: "subproperty",
                            premises: vec![fact_digest(subject, raw_predicate, value)?],
                        })?;
                    }
                }
            }
            if let Some(domains) = ontology.domains.get(predicate) {
                for domain in domains {
                    admit_inference_candidate(&mut candidates, limits, deadline)?;
                    emit(InferenceCandidate {
                        subject: canonical_subject,
                        predicate: RDF_TYPE,
                        object: Value::String(domain.clone()),
                        rule: "domain",
                        premises: vec![fact_digest(subject, raw_predicate, raw_values)?],
                    })?;
                }
            }
            if let Some(ranges) = ontology.ranges.get(predicate) {
                for value in &values {
                    let Some(target) = value
                        .as_object()
                        .and_then(|entry| entry.get("@id"))
                        .and_then(Value::as_str)
                    else {
                        continue;
                    };
                    for range in ranges {
                        admit_inference_candidate(&mut candidates, limits, deadline)?;
                        emit(InferenceCandidate {
                            subject: target,
                            predicate: RDF_TYPE,
                            object: Value::String(range.clone()),
                            rule: "range",
                            premises: vec![fact_digest(subject, raw_predicate, value)?],
                        })?;
                    }
                }
            }
            deadline.check()?;
        }
    }
    Ok(candidates)
}

fn admit_inference_candidate(
    candidates: &mut usize,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<()> {
    *candidates = candidates
        .checked_add(1)
        .ok_or_else(|| error("ONTOLOGY_LIMIT", "inference candidate count overflow"))?;
    if *candidates > limits.max_values {
        return Err(error(
            "ONTOLOGY_LIMIT",
            "inference candidate work budget exceeded",
        ));
    }
    deadline.check()
}

pub fn compile_projection(
    document: &Value,
    limits: SemanticLimits,
) -> Result<CompiledProjectionSet> {
    compile_projection_at_deadline(document, limits, Deadline::unbounded())
}

pub(crate) fn compile_projection_at_deadline(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<CompiledProjectionSet> {
    deadline.check()?;
    validate_limits(document, limits)?;
    deadline.check()?;
    let parsed: ProjectionDocument = serde_json::from_value(document.clone())
        .map_err(|err| error("INVALID_PROJECTION", err.to_string()))?;
    deadline.check()?;
    if parsed.rules.len() > 1_024 {
        return Err(error("PROJECTION_LIMIT", "projection rule budget exceeded"));
    }
    let mut rules = parsed.rules;
    let mut rule_ids = BTreeSet::new();
    for rule in &mut rules {
        deadline.check()?;
        validate_identifier(&rule.rule_id, "rule_id")?;
        validate_identifier(&rule.target_kind, "target_kind")?;
        if !rule_ids.insert(rule.rule_id.clone()) {
            return Err(error("INVALID_PROJECTION", "rule IDs must be unique"));
        }
        if let Some(target_type) = &rule.target_type {
            validate_named_iri(target_type, "projection target_type")?;
        }
        if rule.fields.is_empty() || rule.fields.len() > 256 {
            return Err(error(
                "PROJECTION_LIMIT",
                "each projection rule requires 1..256 fields",
            ));
        }
        let mut targets = BTreeSet::new();
        for field in &rule.fields {
            deadline.check()?;
            if !matches!(field.source.as_str(), "@id" | "@type") {
                validate_named_iri(&field.source, "projection source")?;
            }
            validate_identifier(&field.target, "projection target")?;
            if !targets.insert(field.target.clone()) {
                return Err(error(
                    "INVALID_PROJECTION",
                    "target fields must be unique within a rule",
                ));
            }
        }
        rule.fields.sort();
    }
    deadline.check()?;
    rules.sort_by(|left, right| left.rule_id.cmp(&right.rule_id));
    let normalized = serde_json::json!({"rules": rules});
    deadline.check()?;
    let canonical = canonical_json(&normalized, limits)?;
    deadline.check()?;
    let digest = Digest::blake3(canonical.as_bytes());
    Ok(CompiledProjectionSet {
        profile: PROJECTION_PROFILE.into(),
        digest,
        rules,
    })
}

pub fn execute_projection(
    document: &ProcessedDocument,
    ontology: Option<&CompiledOntology>,
    projection: &CompiledProjectionSet,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<Vec<ProjectedRow>> {
    let mut rows = Vec::new();
    let mut extracted = 0_usize;
    let mut node_ids = BTreeSet::new();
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
        let types = effective_types(object, ontology)?;
        for rule in &projection.rules {
            deadline.check()?;
            if rule
                .target_type
                .as_ref()
                .is_some_and(|target| !types.contains(target))
            {
                continue;
            }
            let mut fields = BTreeMap::new();
            for field in &rule.fields {
                let raw_values = match field.source.as_str() {
                    "@id" => object.get("@id").map_or_else(Vec::new, |value| vec![value]),
                    "@type" => array_or_one(object.get("@type").unwrap_or(&Value::Null)),
                    source => projection_source_values(object, ontology, source),
                };
                extracted = extracted
                    .checked_add(raw_values.len())
                    .ok_or_else(|| error("PROJECTION_LIMIT", "value count overflow"))?;
                if extracted > limits.max_values {
                    return Err(error("PROJECTION_LIMIT", "extracted value budget exceeded"));
                }
                if field.required && raw_values.is_empty() {
                    return Err(error(
                        "PROJECTION_FAILED",
                        format!("required field {} is missing", field.target),
                    ));
                }
                if field.cardinality == ProjectionCardinality::One && raw_values.len() > 1 {
                    return Err(error(
                        "PROJECTION_FAILED",
                        format!("field {} exceeds one value", field.target),
                    ));
                }
                if raw_values.is_empty() {
                    continue;
                }
                let converted = raw_values
                    .iter()
                    .map(|value| convert_projection_value(value, field.datatype))
                    .collect::<Result<Vec<_>>>()?;
                let output = if field.cardinality == ProjectionCardinality::Many {
                    Value::Array(converted)
                } else {
                    converted.into_iter().next().ok_or_else(|| {
                        error("PROJECTION_FAILED", "converted value unexpectedly missing")
                    })?
                };
                fields.insert(field.target.clone(), output);
            }
            let identity = serde_json::json!({
                "node": node_id,
                "rule": rule.rule_id,
                "fields": fields,
                "canonical": document.dataset_digest,
                "ontology": ontology.map(|value| &value.digest),
                "projection": projection.digest,
            });
            let row_id = digest_text(&Digest::blake3(
                canonical_json(&identity, limits)?.as_bytes(),
            ));
            rows.push(ProjectedRow {
                row_id,
                canonical_node_id: node_id.into(),
                rule_id: rule.rule_id.clone(),
                target_kind: rule.target_kind.clone(),
                fields,
                canonical_dataset_digest: document.dataset_digest.clone(),
                ontology_digest: ontology.map(|value| value.digest.clone()),
                projection_digest: projection.digest.clone(),
            });
            if rows.len() > 10_000 {
                return Err(error("PROJECTION_LIMIT", "projected row budget exceeded"));
            }
        }
    }
    rows.sort_by(|left, right| left.row_id.cmp(&right.row_id));
    Ok(rows)
}

fn transitive_closure(
    graph: &BTreeMap<String, BTreeSet<String>>,
    max_depth: usize,
    max_edges: usize,
    deadline: Deadline,
) -> Result<BTreeMap<String, Vec<String>>> {
    let mut output = BTreeMap::new();
    let mut edge_count = 0_usize;
    for start in graph.keys() {
        let mut found = BTreeSet::new();
        let mut visiting = BTreeSet::new();
        visit_graph(
            start,
            start,
            graph,
            &mut visiting,
            &mut found,
            0,
            max_depth,
            deadline,
        )?;
        edge_count = edge_count
            .checked_add(found.len())
            .ok_or_else(|| error("ONTOLOGY_LIMIT", "closure edge count overflow"))?;
        if edge_count > max_edges {
            return Err(error("ONTOLOGY_LIMIT", "ontology closure budget exceeded"));
        }
        if !found.is_empty() {
            output.insert(start.clone(), found.into_iter().collect());
        }
    }
    Ok(output)
}

#[allow(clippy::too_many_arguments)]
fn visit_graph(
    start: &str,
    current: &str,
    graph: &BTreeMap<String, BTreeSet<String>>,
    visiting: &mut BTreeSet<String>,
    found: &mut BTreeSet<String>,
    depth: usize,
    max_depth: usize,
    deadline: Deadline,
) -> Result<()> {
    deadline.check()?;
    if depth > max_depth {
        return Err(error("ONTOLOGY_LIMIT", "ontology closure depth exceeded"));
    }
    if !visiting.insert(current.into()) {
        return Err(error(
            "ONTOLOGY_CYCLE",
            "ontology hierarchy contains a cycle",
        ));
    }
    if let Some(parents) = graph.get(current) {
        for parent in parents {
            if parent == start || visiting.contains(parent) {
                return Err(error(
                    "ONTOLOGY_CYCLE",
                    "ontology hierarchy contains a cycle",
                ));
            }
            found.insert(parent.clone());
            visit_graph(
                start,
                parent,
                graph,
                visiting,
                found,
                depth + 1,
                max_depth,
                deadline,
            )?;
        }
    }
    visiting.remove(current);
    Ok(())
}

fn resolve_aliases(
    graph: &BTreeMap<String, BTreeSet<String>>,
    max_depth: usize,
    deadline: Deadline,
) -> Result<BTreeMap<String, String>> {
    let mut output = BTreeMap::new();
    for start in graph.keys() {
        let mut current = start.as_str();
        let mut visited = BTreeSet::new();
        for _ in 0..=max_depth {
            deadline.check()?;
            if !visited.insert(current.to_owned()) {
                return Err(error("ONTOLOGY_CYCLE", "ontology alias contains a cycle"));
            }
            let Some(target) = graph.get(current).and_then(|values| values.iter().next()) else {
                output.insert(start.clone(), current.to_owned());
                break;
            };
            current = target;
        }
        if !output.contains_key(start) {
            return Err(error("ONTOLOGY_LIMIT", "ontology alias depth exceeded"));
        }
    }
    Ok(output)
}

fn same_as_representatives(
    graph: &BTreeMap<String, BTreeSet<String>>,
    max_members: usize,
    deadline: Deadline,
) -> Result<BTreeMap<String, String>> {
    let mut all = BTreeSet::new();
    for (subject, objects) in graph {
        all.insert(subject.clone());
        all.extend(objects.iter().cloned());
    }
    if all.len() > max_members {
        return Err(error("ONTOLOGY_LIMIT", "same-as member budget exceeded"));
    }
    let mut completed = BTreeSet::new();
    let mut output = BTreeMap::new();
    for start in &all {
        if completed.contains(start) {
            continue;
        }
        let mut component = BTreeSet::new();
        let mut pending = vec![start.clone()];
        while let Some(current) = pending.pop() {
            deadline.check()?;
            if !component.insert(current.clone()) {
                continue;
            }
            if let Some(neighbors) = graph.get(&current) {
                pending.extend(neighbors.iter().cloned());
            }
        }
        let representative = component
            .iter()
            .next()
            .cloned()
            .ok_or_else(|| error("INVALID_ONTOLOGY", "empty same-as component"))?;
        for member in component {
            completed.insert(member.clone());
            output.insert(member, representative.clone());
        }
    }
    Ok(output)
}

fn inherit_property_constraints(
    direct: &BTreeMap<String, BTreeSet<String>>,
    superproperties: &BTreeMap<String, Vec<String>>,
    max_edges: usize,
    deadline: Deadline,
) -> Result<BTreeMap<String, Vec<String>>> {
    let mut properties: BTreeSet<String> = direct.keys().cloned().collect();
    properties.extend(superproperties.keys().cloned());
    let mut output = BTreeMap::new();
    let mut edge_count = 0_usize;
    for property in properties {
        deadline.check()?;
        let mut values = direct.get(&property).cloned().unwrap_or_default();
        if let Some(parents) = superproperties.get(&property) {
            for parent in parents {
                if let Some(inherited) = direct.get(parent) {
                    values.extend(inherited.iter().cloned());
                }
            }
        }
        edge_count = edge_count
            .checked_add(values.len())
            .ok_or_else(|| error("ONTOLOGY_LIMIT", "constraint edge count overflow"))?;
        if edge_count > max_edges {
            return Err(error(
                "ONTOLOGY_LIMIT",
                "constraint closure budget exceeded",
            ));
        }
        if !values.is_empty() {
            output.insert(property, values.into_iter().collect());
        }
    }
    Ok(output)
}

pub(crate) fn build_derived_statement(
    candidate: InferenceCandidate<'_>,
    ontology: &CompiledOntology,
    limits: SemanticLimits,
) -> Result<DerivedStatement> {
    if candidate.subject.starts_with("_:")
        || candidate
            .object
            .get("@id")
            .and_then(Value::as_str)
            .is_some_and(|id| id.starts_with("_:"))
    {
        return Err(error(
            "INVALID_ONTOLOGY_IRI",
            "document-local blank nodes cannot identify derived statements",
        ));
    }
    let identity = serde_json::json!({
        "subject": candidate.subject,
        "predicate": candidate.predicate,
        "object": candidate.object,
        "rule": candidate.rule,
        "premises": candidate.premises,
        "ontology": ontology.digest,
    });
    let statement_id = digest_text(&Digest::blake3(
        canonical_json(&identity, limits)?.as_bytes(),
    ));
    Ok(DerivedStatement {
        statement_id,
        subject: candidate.subject.into(),
        predicate: candidate.predicate.into(),
        object: candidate.object,
        rule: candidate.rule.into(),
        premises: candidate.premises,
        ontology_digest: ontology.digest.clone(),
    })
}

fn fact_digest(subject: &str, predicate: &str, object: &Value) -> Result<String> {
    let identity = serde_json::json!({
        "subject": subject,
        "predicate": predicate,
        "object": object,
    });
    let canonical = canonical_json(&identity, SemanticLimits::default())?;
    Ok(digest_text(&Digest::blake3(canonical.as_bytes())))
}

fn effective_types(
    object: &Map<String, Value>,
    ontology: Option<&CompiledOntology>,
) -> Result<BTreeSet<String>> {
    let mut types: BTreeSet<String> = string_values(object.get("@type"))?
        .into_iter()
        .map(str::to_owned)
        .collect();
    if let Some(ontology) = ontology {
        let explicit: Vec<_> = types.iter().cloned().collect();
        for value in explicit {
            if let Some(superclasses) = ontology.superclasses.get(&value) {
                types.extend(superclasses.iter().cloned());
            }
        }
        for predicate in object.keys().filter(|key| !key.starts_with('@')) {
            let canonical = ontology
                .aliases
                .get(predicate)
                .map_or(predicate.as_str(), String::as_str);
            if let Some(domains) = ontology.domains.get(canonical) {
                types.extend(domains.iter().cloned());
            }
        }
    }
    Ok(types)
}

fn projection_source_values<'a>(
    object: &'a Map<String, Value>,
    ontology: Option<&CompiledOntology>,
    source: &str,
) -> Vec<&'a Value> {
    if let Some(value) = object.get(source) {
        return array_or_one(value);
    }
    let Some(ontology) = ontology else {
        return Vec::new();
    };
    if let Some(canonical) = ontology.aliases.get(source)
        && let Some(value) = object.get(canonical)
    {
        return array_or_one(value);
    }
    let mut values = Vec::new();
    for (alias, canonical) in &ontology.aliases {
        if canonical == source
            && let Some(value) = object.get(alias)
        {
            values.extend(array_or_one(value));
        }
    }
    values
}

fn convert_projection_value(value: &Value, datatype: ProjectionDatatype) -> Result<Value> {
    let literal = value
        .as_object()
        .and_then(|object| object.get("@value"))
        .unwrap_or(value);
    let iri = value
        .as_object()
        .and_then(|object| object.get("@id"))
        .unwrap_or(value);
    let valid = match datatype {
        ProjectionDatatype::String => literal.as_str().map(|value| Value::String(value.into())),
        ProjectionDatatype::Integer => {
            if literal.as_i64().is_some() || literal.as_u64().is_some() {
                Some(literal.clone())
            } else {
                None
            }
        }
        ProjectionDatatype::Number => literal.is_number().then(|| literal.clone()),
        ProjectionDatatype::Boolean => literal.is_boolean().then(|| literal.clone()),
        ProjectionDatatype::Iri => iri
            .as_str()
            .filter(|value| is_absolute_iri(value) && !value.starts_with("_:"))
            .map(|value| Value::String(value.into())),
        ProjectionDatatype::Json => Some(value.clone()),
    };
    valid.ok_or_else(|| error("PROJECTION_FAILED", "projection datatype conversion failed"))
}

fn string_values(value: Option<&Value>) -> Result<Vec<&str>> {
    match value {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(value)) => Ok(vec![value]),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .ok_or_else(|| error("INVALID_CANONICAL_NODE", "expected string array"))
            })
            .collect(),
        Some(_) => Err(error(
            "INVALID_CANONICAL_NODE",
            "expected string or string array",
        )),
    }
}

fn array_or_one(value: &Value) -> Vec<&Value> {
    match value {
        Value::Null => Vec::new(),
        Value::Array(values) => values.iter().collect(),
        value => vec![value],
    }
}

fn validate_named_iri(value: &str, field: &str) -> Result<()> {
    if !is_absolute_iri(value) || value.starts_with("_:") || value.len() > 4_096 {
        return Err(error(
            "INVALID_ONTOLOGY_IRI",
            format!("{field} must be an absolute named IRI"),
        ));
    }
    Ok(())
}

fn validate_identifier(value: &str, field: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
    {
        return Err(error(
            "INVALID_PROJECTION",
            format!("{field} must be a bounded identifier"),
        ));
    }
    Ok(())
}

fn digest_text(digest: &Digest) -> String {
    format!("{}:{}", digest.algorithm, digest.value)
}

fn validate_limits(value: &Value, limits: SemanticLimits) -> Result<usize> {
    let mut bytes = ByteCounter::default();
    serde_json::to_writer(&mut bytes, value)
        .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?;
    if bytes.bytes > limits.max_bytes {
        return Err(error("SEMANTIC_LIMIT", "document byte limit exceeded"));
    }
    let mut nodes = 0_usize;
    walk_limits(value, 0, &mut nodes, limits)?;
    Ok(bytes.bytes)
}

fn walk_limits(
    value: &Value,
    depth: usize,
    nodes: &mut usize,
    limits: SemanticLimits,
) -> Result<()> {
    *nodes = nodes
        .checked_add(1)
        .ok_or_else(|| error("SEMANTIC_LIMIT", "node count overflow"))?;
    if depth > limits.max_depth || *nodes > limits.max_nodes {
        return Err(error("SEMANTIC_LIMIT", "depth or node limit exceeded"));
    }
    match value {
        Value::Object(object) => {
            for (key, child) in object {
                if key.len() > 4_096 {
                    return Err(error("SEMANTIC_LIMIT", "object key is too long"));
                }
                walk_limits(child, depth + 1, nodes, limits)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                walk_limits(item, depth + 1, nodes, limits)?;
            }
        }
        Value::String(text) if text.len() > 64 * 1024 => {
            return Err(error("SEMANTIC_LIMIT", "string is too long"));
        }
        _ => {}
    }
    Ok(())
}

fn write_canonical(value: &Value, output: &mut impl Write) -> Result<()> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            serde_json::to_writer(output, value)
                .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?;
        }
        Value::Array(items) => {
            output.write_all(b"[").map_err(canonical_io_error)?;
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    output.write_all(b",").map_err(canonical_io_error)?;
                }
                write_canonical(item, &mut *output)?;
            }
            output.write_all(b"]").map_err(canonical_io_error)?;
        }
        Value::Object(object) => {
            output.write_all(b"{").map_err(canonical_io_error)?;
            let mut entries = Vec::new();
            entries
                .try_reserve_exact(object.len())
                .map_err(allocation_error)?;
            entries.extend(object.iter());
            entries.sort_by(|(left, _), (right, _)| left.as_bytes().cmp(right.as_bytes()));
            for (index, (key, item)) in entries.into_iter().enumerate() {
                if index > 0 {
                    output.write_all(b",").map_err(canonical_io_error)?;
                }
                serde_json::to_writer(&mut *output, key)
                    .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?;
                output.write_all(b":").map_err(canonical_io_error)?;
                write_canonical(item, &mut *output)?;
            }
            output.write_all(b"}").map_err(canonical_io_error)?;
        }
    }
    Ok(())
}

#[derive(Debug, Default)]
struct ByteCounter {
    bytes: usize,
}

impl Write for ByteCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("semantic byte count overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn allocation_error(error: std::collections::TryReserveError) -> StableError {
    let mut stable = StableError::new(
        "MEMORY_ALLOCATION_FAILED",
        format!("canonical JSON allocation failed: {error}"),
    );
    stable.retryable = true;
    stable
}

fn canonical_io_error(error: io::Error) -> StableError {
    StableError::new("INVALID_JSON", error.to_string())
}

fn optional_string(value: Option<&Value>, name: &str) -> Result<Option<String>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.len() <= 4_096 => Ok(Some(value.clone())),
        _ => Err(error(
            "INVALID_CONTEXT",
            format!("{name} must be a string or null"),
        )),
    }
}

fn optional_absolute_iri(value: Option<&Value>, name: &str) -> Result<Option<String>> {
    let value = optional_string(value, name)?;
    if value.as_deref().is_some_and(|iri| !is_absolute_iri(iri)) {
        return Err(error(
            "INVALID_CONTEXT",
            format!("{name} must be an absolute IRI"),
        ));
    }
    value.map(|iri| reject_blank_node(&iri)).transpose()
}

fn validate_iri_mapping(value: &str) -> Result<String> {
    if value.starts_with('@') {
        if matches!(value, "@id" | "@type" | "@value" | "@language" | "@graph") {
            return Ok(value.into());
        }
        return Err(error("INVALID_TERM_DEFINITION", "unknown keyword alias"));
    }
    if !is_absolute_iri(value) {
        return Err(error(
            "INVALID_TERM_DEFINITION",
            "term @id must be an absolute IRI or supported keyword",
        ));
    }
    reject_blank_node(value)
}

fn validate_term_name(term: &str) -> Result<()> {
    if term.is_empty() || term.len() > 256 || term.chars().any(char::is_whitespace) {
        Err(error("INVALID_TERM", "term name is invalid"))
    } else {
        Ok(())
    }
}

fn is_security_term(term: &str) -> bool {
    matches!(term, "tenant_id" | "security_labels" | "acl" | "purpose")
}

fn valid_named_iri(path: &str) -> bool {
    is_absolute_iri(path)
        && !path.chars().any(|ch| {
            ch.is_whitespace()
                || ch.is_control()
                || matches!(ch, '<' | '>' | '"' | '{' | '}' | '|' | '\\' | '^' | '`')
        })
}

fn is_absolute_iri(value: &str) -> bool {
    let Some((scheme, rest)) = value.split_once(':') else {
        return false;
    };
    !scheme.is_empty()
        && scheme.chars().enumerate().all(|(index, character)| {
            character.is_ascii_alphabetic()
                || (index > 0
                    && (character.is_ascii_digit() || matches!(character, '+' | '-' | '.')))
        })
        && !rest.is_empty()
}

fn reject_blank_node(value: &str) -> Result<String> {
    if value.starts_with("_:") {
        Err(error(
            "BLANK_NODE_UNSUPPORTED",
            "blank nodes are not accepted",
        ))
    } else {
        Ok(value.into())
    }
}

fn contains_key(value: &Value, key: &str) -> bool {
    match value {
        Value::Object(object) => {
            object.contains_key(key) || object.values().any(|child| contains_key(child, key))
        }
        Value::Array(items) => items.iter().any(|item| contains_key(item, key)),
        _ => false,
    }
}

fn remote_context() -> StableError {
    error(
        "REMOTE_CONTEXT_FORBIDDEN",
        "remote context loading is disabled",
    )
}

fn error(code: impl Into<String>, message: impl Into<String>) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn context() -> ActiveContext {
        compile_context(
            &serde_json::json!({
                "@context": {
                    "@version": 1.1,
                    "@vocab": "https://schema.example/",
                    "ex": {"@id": "https://example.test/", "@prefix": true},
                    "name": "https://schema.example/name",
                    "knows": {"@id": "https://schema.example/knows", "@type": "@id"},
                    "age": {"@id": "https://schema.example/age", "@type": "https://www.w3.org/2001/XMLSchema#integer"}
                }
            }),
            SemanticLimits::default(),
        )
        .unwrap()
    }

    #[test]
    fn canonical_json_is_independent_of_input_key_order() {
        let first = serde_json::json!({"b": 2, "a": {"d": 4, "c": 3}});
        let second = serde_json::json!({"a": {"c": 3, "d": 4}, "b": 2});
        assert_eq!(
            canonical_json(&first, SemanticLimits::default()).unwrap(),
            canonical_json(&second, SemanticLimits::default()).unwrap()
        );
    }

    #[test]
    fn streaming_canonical_digest_matches_retained_canonical_json() {
        let value = serde_json::json!({
            "z": [true, null, {"nested":"escaped\nvalue"}],
            "a": 1.25,
        });
        let limits = SemanticLimits::default();
        let retained = canonical_json(&value, limits).unwrap();
        assert_eq!(
            canonical_json_digest(&value, limits).unwrap(),
            Digest::blake3(retained.as_bytes())
        );
    }

    #[test]
    fn streaming_limit_counter_preserves_exact_serialized_boundary() {
        let value = serde_json::json!({"unicode":"知识\n图谱","array":[1,2,3]});
        let bytes = serde_json::to_vec(&value).unwrap().len();
        let mut limits = SemanticLimits {
            max_bytes: bytes,
            ..SemanticLimits::default()
        };
        canonical_json(&value, limits).unwrap();
        canonical_json_digest(&value, limits).unwrap();
        limits.max_bytes -= 1;
        assert_eq!(
            canonical_json(&value, limits).unwrap_err().code,
            "SEMANTIC_LIMIT"
        );
        assert_eq!(
            canonical_json_digest(&value, limits).unwrap_err().code,
            "SEMANTIC_LIMIT"
        );
    }

    #[test]
    fn context_compiles_and_expands_typed_named_nodes_deterministically() {
        let context = context();
        let document = serde_json::json!({
            "@id": "ex:alice",
            "@type": "Person",
            "name": "Alice",
            "knows": "ex:bob",
            "age": 42
        });
        let processed = process_document(
            &document,
            &context,
            SemanticLimits::default(),
            Deadline::after(Duration::from_secs(1)),
        )
        .unwrap();
        assert_eq!(processed.expanded["@id"], "https://example.test/alice");
        assert_eq!(
            processed.expanded["https://schema.example/knows"][0]["@id"],
            "https://example.test/bob"
        );
        assert_eq!(
            processed.expanded["https://schema.example/age"][0]["@type"],
            "https://www.w3.org/2001/XMLSchema#integer"
        );
        assert_eq!(
            processed.dataset_digest,
            Digest::blake3(processed.canonical_json.as_bytes())
        );
    }

    #[test]
    fn remote_inline_blank_and_security_contexts_fail_closed() {
        let limits = SemanticLimits::default();
        assert!(
            compile_context(
                &serde_json::json!({"@context": "https://remote.test/context"}),
                limits
            )
            .is_err()
        );
        assert!(
            compile_context(
                &serde_json::json!({"@context": {"acl": "https://evil.test/acl"}}),
                limits
            )
            .is_err()
        );
        let context = context();
        assert!(
            process_document(
                &serde_json::json!({"@context": {}, "name": "x"}),
                &context,
                limits,
                Deadline::after(Duration::from_secs(1))
            )
            .is_err()
        );
        assert!(
            process_document(
                &serde_json::json!({"@id": "_:blank", "name": "x"}),
                &context,
                limits,
                Deadline::after(Duration::from_secs(1))
            )
            .is_err()
        );
    }

    #[test]
    fn shape_direct_paths_distinguish_iri_dots_from_nested_local_paths() {
        let document = |path| {
            serde_json::json!({"shapes":[{"shape_id":"s","target":"observation",
            "properties":[{"path":path,"min_count":1}]}]})
        };
        for path in ["name", "https://schema.example/name", "urn:vocab:full.name"] {
            assert!(compile_shapes(&document(path), SemanticLimits::default()).is_ok());
        }
        for path in ["parent.name", "urn:vocab:a b.c", "@not.a.property"] {
            assert_eq!(
                compile_shapes(&document(path), SemanticLimits::default())
                    .unwrap_err()
                    .code,
                "UNSUPPORTED_SHAPE_PATH"
            );
        }
    }

    #[test]
    fn shape_profile_validates_cardinality_datatype_range_and_closed_nodes() {
        let document = serde_json::json!({
            "shapes": [{
                "shape_id": "service-shape",
                "target": "entity",
                "closed": true,
                "ignored_properties": ["id"],
                "properties": [
                    {"path": "name", "min_count": 1, "max_count": 1, "datatype": "string", "min_length": 2},
                    {"path": "replicas", "datatype": "integer", "min_inclusive": 1.0, "max_inclusive": 100.0},
                    {"path": "state", "in": ["ready", "degraded"]}
                ]
            }]
        });
        let shapes = compile_shapes(&document, SemanticLimits::default()).unwrap();
        let valid = validate_node(
            &shapes,
            ShapeTarget::Entity,
            &serde_json::json!({"id": "e1", "name": "api", "replicas": 3, "state": "ready"}),
            SemanticLimits::default(),
            Deadline::after(Duration::from_secs(1)),
        )
        .unwrap();
        assert!(valid.conforms);
        let invalid = validate_node(
            &shapes,
            ShapeTarget::Entity,
            &serde_json::json!({"name": "x", "replicas": 0, "state": "unknown", "secret": true}),
            SemanticLimits::default(),
            Deadline::after(Duration::from_secs(1)),
        )
        .unwrap();
        assert!(!invalid.conforms);
        assert!(invalid.violations.len() >= 4);
    }

    #[test]
    fn shape_digest_is_stable_across_shape_and_property_order() {
        let first = serde_json::json!({
            "shapes": [
                {"shape_id": "b", "target": "resource", "properties": [{"path": "z"}, {"path": "a"}]},
                {"shape_id": "a", "target": "entity", "properties": [{"path": "state"}]}
            ]
        });
        let second = serde_json::json!({
            "shapes": [
                {"shape_id": "a", "target": "entity", "properties": [{"path": "state"}]},
                {"shape_id": "b", "target": "resource", "properties": [{"path": "a"}, {"path": "z"}]}
            ]
        });
        assert_eq!(
            compile_shapes(&first, SemanticLimits::default())
                .unwrap()
                .digest,
            compile_shapes(&second, SemanticLimits::default())
                .unwrap()
                .digest
        );
    }

    fn ontology_document() -> Value {
        serde_json::json!({
            "axioms": [
                {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
                {"kind": "subclass", "subject": "urn:type:Person", "object": "urn:type:Agent"},
                {"kind": "subproperty", "subject": "urn:worksFor", "object": "urn:memberOf"},
                {"kind": "domain", "subject": "urn:memberOf", "object": "urn:type:Person"},
                {"kind": "range", "subject": "urn:memberOf", "object": "urn:type:Organization"},
                {"kind": "alias", "subject": "urn:legacyName", "object": "urn:name"},
                {"kind": "same_as", "subject": "urn:employee:alternate", "object": "urn:employee:1"}
            ]
        })
    }

    fn expanded_document() -> ProcessedDocument {
        let expanded = serde_json::json!({
            "@id": "urn:employee:alternate",
            "@type": ["urn:type:Employee"],
            "urn:legacyName": [{"@value": "Ada"}],
            "urn:worksFor": [{"@id": "urn:org:1"}]
        });
        let canonical = canonical_json(&expanded, SemanticLimits::default()).unwrap();
        ProcessedDocument {
            profile: SEMANTIC_PROFILE.into(),
            context_digest: Digest::blake3(b"context"),
            expanded: expanded.clone(),
            flattened: vec![expanded],
            canonical_json: canonical.clone(),
            dataset_digest: Digest::blake3(canonical.as_bytes()),
        }
    }

    #[test]
    fn ontology_closure_inference_and_proofs_are_deterministic() {
        let limits = SemanticLimits::default();
        let ontology = compile_ontology(
            &ontology_document(),
            limits,
            Deadline::after(Duration::from_secs(1)),
        )
        .unwrap();
        assert_eq!(
            ontology.superclasses["urn:type:Employee"],
            vec!["urn:type:Agent", "urn:type:Person"]
        );
        assert_eq!(ontology.same_as["urn:employee:alternate"], "urn:employee:1");
        let derived = infer_document(
            &expanded_document(),
            &ontology,
            limits,
            Deadline::after(Duration::from_secs(1)),
        )
        .unwrap();
        assert!(derived.iter().any(|statement| {
            statement.subject == "urn:employee:1"
                && statement.predicate == RDF_TYPE
                && statement.object == "urn:type:Agent"
                && statement.rule == "subclass"
        }));
        assert!(derived.iter().any(|statement| {
            statement.subject == "urn:org:1"
                && statement.object == "urn:type:Organization"
                && statement.rule == "range"
        }));
        assert!(
            derived
                .windows(2)
                .all(|pair| pair[0].statement_id < pair[1].statement_id)
        );
    }

    #[test]
    fn ontology_digest_is_order_independent_and_cycles_fail_closed() {
        let limits = SemanticLimits::default();
        let first = ontology_document();
        let mut second = ontology_document();
        second["axioms"].as_array_mut().unwrap().reverse();
        let deadline = || Deadline::after(Duration::from_secs(1));
        assert_eq!(
            compile_ontology(&first, limits, deadline()).unwrap().digest,
            compile_ontology(&second, limits, deadline())
                .unwrap()
                .digest
        );
        let cyclic = serde_json::json!({"axioms": [
            {"kind": "subclass", "subject": "urn:A", "object": "urn:B"},
            {"kind": "subclass", "subject": "urn:B", "object": "urn:A"}
        ]});
        assert_eq!(
            compile_ontology(&cyclic, limits, deadline())
                .unwrap_err()
                .code,
            "ONTOLOGY_CYCLE"
        );
    }

    #[test]
    fn projection_uses_inherited_type_alias_and_typed_cardinality() {
        let limits = SemanticLimits::default();
        let ontology = compile_ontology(
            &ontology_document(),
            limits,
            Deadline::after(Duration::from_secs(1)),
        )
        .unwrap();
        let projection_document = serde_json::json!({"rules": [{
            "rule_id": "person-v1",
            "target_type": "urn:type:Person",
            "target_kind": "entity",
            "fields": [
                {"source": "@id", "target": "canonical_id", "datatype": "iri", "cardinality": "one", "required": true},
                {"source": "urn:legacyName", "target": "name", "datatype": "string", "cardinality": "one", "required": true},
                {"source": "urn:worksFor", "target": "organizations", "datatype": "iri", "cardinality": "many"}
            ]
        }]});
        let projection = compile_projection(&projection_document, limits).unwrap();
        let rows = execute_projection(
            &expanded_document(),
            Some(&ontology),
            &projection,
            limits,
            Deadline::after(Duration::from_secs(1)),
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fields["name"], "Ada");
        assert_eq!(
            rows[0].fields["organizations"],
            serde_json::json!(["urn:org:1"])
        );
    }

    #[test]
    fn projection_failure_returns_no_partial_rows() {
        let limits = SemanticLimits::default();
        let projection = compile_projection(
            &serde_json::json!({"rules": [{
                "rule_id": "required-v1",
                "target_kind": "entity",
                "fields": [
                    {"source": "@id", "target": "id", "datatype": "iri", "cardinality": "one", "required": true},
                    {"source": "urn:missing", "target": "required", "datatype": "string", "cardinality": "one", "required": true}
                ]
            }]}),
            limits,
        )
        .unwrap();
        assert_eq!(
            execute_projection(
                &expanded_document(),
                None,
                &projection,
                limits,
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap_err()
            .code,
            "PROJECTION_FAILED"
        );
    }
}
