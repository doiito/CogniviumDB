#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use cognivium_common::{Deadline, Digest, Result, StableError, stream_io::DigestWriter};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

mod export;
pub use export::{
    SEMANTIC_EXPORT_PROFILE, compact_document, export_compacted_json_ld, export_nquads,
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
    pub protected: bool,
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
    validate_limits(document, limits)?;
    let canonical_document = canonical_json(document, limits)?;
    let root = document
        .as_object()
        .ok_or_else(|| error("INVALID_CONTEXT", "context document must be an object"))?;
    let local = root
        .get("@context")
        .ok_or_else(|| error("INVALID_CONTEXT", "context document requires @context"))?;
    let mut builder = ContextBuilder::default();
    builder.apply(local, limits)?;
    if builder.terms.len() > limits.max_terms {
        return Err(error("CONTEXT_LIMIT", "context term budget exceeded"));
    }
    validate_context_graph(&builder)?;
    let digest = Digest::blake3(canonical_document.as_bytes());
    Ok(ActiveContext {
        terms: builder.terms,
        vocab: builder.vocab,
        base: builder.base,
        default_language: builder.default_language,
        protected: builder.protected,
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
    let mut values = 0_usize;
    let expanded = expand_value(document, context, None, 0, &mut values, limits, deadline)?;
    let flattened = match &expanded {
        Value::Array(items) => items.clone(),
        Value::Null => Vec::new(),
        value => vec![value.clone()],
    };
    let canonical_json = canonical_json(&expanded, limits)?;
    Ok(ProcessedDocument {
        profile: SEMANTIC_PROFILE.into(),
        context_digest: context.digest.clone(),
        expanded,
        flattened,
        dataset_digest: Digest::blake3(canonical_json.as_bytes()),
        canonical_json,
    })
}

#[derive(Debug, Default)]
struct ContextBuilder {
    terms: BTreeMap<String, TermDefinition>,
    vocab: Option<String>,
    base: Option<String>,
    default_language: Option<String>,
    protected: bool,
}

impl ContextBuilder {
    fn apply(&mut self, local: &Value, limits: SemanticLimits) -> Result<()> {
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
                    if value.is_string() {
                        return Err(remote_context());
                    }
                    self.apply(value, limits)?;
                }
                Ok(())
            }
            Value::String(_) => Err(remote_context()),
            Value::Object(definitions) => self.apply_map(definitions),
            _ => Err(error(
                "INVALID_CONTEXT",
                "@context must be an object, array or null",
            )),
        }
    }

    fn apply_map(&mut self, definitions: &Map<String, Value>) -> Result<()> {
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
        if let Some(direction) = definitions.get("@direction")
            && !matches!(direction.as_str(), Some("ltr" | "rtl"))
        {
            return Err(error("INVALID_CONTEXT", "@direction must be ltr or rtl"));
        }
        if let Some(protected) = definitions.get("@protected") {
            self.protected = protected
                .as_bool()
                .ok_or_else(|| error("INVALID_CONTEXT", "@protected must be boolean"))?;
        }
        for (term, definition) in definitions {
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
            let compiled = compile_term(definition, self.protected)?;
            if self
                .terms
                .get(term)
                .is_some_and(|current| current.protected && current != &compiled)
            {
                return Err(error("PROTECTED_TERM", "protected term cannot be changed"));
            }
            self.terms.insert(term.clone(), compiled);
        }
        Ok(())
    }
}

fn compile_term(value: &Value, inherited_protected: bool) -> Result<TermDefinition> {
    if let Some(iri) = value.as_str() {
        return Ok(TermDefinition {
            iri: validate_iri_mapping(iri)?,
            type_mapping: None,
            language: None,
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
        if !matches!(
            key.as_str(),
            "@id" | "@type" | "@language" | "@container" | "@prefix" | "@protected"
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
    if type_mapping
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

fn validate_context_graph(builder: &ContextBuilder) -> Result<()> {
    let mut iris = BTreeMap::<&str, &str>::new();
    for (term, definition) in &builder.terms {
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
    values: &mut usize,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<Value> {
    deadline.check()?;
    if depth > limits.max_depth {
        return Err(error("SEMANTIC_LIMIT", "expansion depth exceeded"));
    }
    *values = values
        .checked_add(1)
        .ok_or_else(|| error("SEMANTIC_LIMIT", "expanded value count overflow"))?;
    if *values > limits.max_values {
        return Err(error("SEMANTIC_LIMIT", "expanded value budget exceeded"));
    }
    match value {
        Value::Null => Ok(Value::Null),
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
        scalar => expand_scalar(scalar, active_property, context),
    }
}

fn expand_object(
    object: &Map<String, Value>,
    context: &ActiveContext,
    depth: usize,
    values: &mut usize,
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
                expand_value(value, context, term, depth + 1, values, limits, deadline)?
            }
        };
        merge_expanded(&mut result, expanded_key, expanded_value)?;
    }
    if result.contains_key("@value")
        && result
            .keys()
            .any(|key| !matches!(key.as_str(), "@value" | "@type" | "@language"))
    {
        return Err(error(
            "INVALID_JSONLD",
            "value objects may contain only @value, @type and @language",
        ));
    }
    Ok(Value::Object(result.into_iter().collect()))
}

fn expand_scalar(
    value: &Value,
    term: Option<&TermDefinition>,
    context: &ActiveContext,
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
    } else if let Some(language) = term
        .and_then(|definition| definition.language.as_ref())
        .or(context.default_language.as_ref())
        && value.is_string()
    {
        object.insert(
            "@language".into(),
            Value::String(language.to_ascii_lowercase()),
        );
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
    deadline.check()?;
    let mut derived = BTreeMap::<String, DerivedStatement>::new();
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
            .cloned()
            .unwrap_or_else(|| subject.to_owned());
        for explicit_type in string_values(object.get("@type"))? {
            if let Some(superclasses) = ontology.superclasses.get(explicit_type) {
                for superclass in superclasses {
                    insert_derived(
                        &mut derived,
                        &canonical_subject,
                        RDF_TYPE,
                        Value::String(superclass.clone()),
                        "subclass",
                        vec![fact_digest(
                            subject,
                            RDF_TYPE,
                            &Value::String(explicit_type.into()),
                        )?],
                        ontology,
                        limits,
                    )?;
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
                    insert_derived(
                        &mut derived,
                        &canonical_subject,
                        predicate,
                        (*value).clone(),
                        "alias",
                        vec![fact_digest(subject, raw_predicate, value)?],
                        ontology,
                        limits,
                    )?;
                }
            }
            if let Some(properties) = ontology.superproperties.get(predicate) {
                for property in properties {
                    for value in &values {
                        insert_derived(
                            &mut derived,
                            &canonical_subject,
                            property,
                            (*value).clone(),
                            "subproperty",
                            vec![fact_digest(subject, raw_predicate, value)?],
                            ontology,
                            limits,
                        )?;
                    }
                }
            }
            if let Some(domains) = ontology.domains.get(predicate) {
                for domain in domains {
                    insert_derived(
                        &mut derived,
                        &canonical_subject,
                        RDF_TYPE,
                        Value::String(domain.clone()),
                        "domain",
                        vec![fact_digest(subject, raw_predicate, raw_values)?],
                        ontology,
                        limits,
                    )?;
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
                        insert_derived(
                            &mut derived,
                            target,
                            RDF_TYPE,
                            Value::String(range.clone()),
                            "range",
                            vec![fact_digest(subject, raw_predicate, value)?],
                            ontology,
                            limits,
                        )?;
                    }
                }
            }
            deadline.check()?;
        }
    }
    Ok(derived.into_values().collect())
}

pub fn compile_projection(
    document: &Value,
    limits: SemanticLimits,
) -> Result<CompiledProjectionSet> {
    validate_limits(document, limits)?;
    let parsed: ProjectionDocument = serde_json::from_value(document.clone())
        .map_err(|err| error("INVALID_PROJECTION", err.to_string()))?;
    if parsed.rules.len() > 1_024 {
        return Err(error("PROJECTION_LIMIT", "projection rule budget exceeded"));
    }
    let mut rules = parsed.rules;
    let mut rule_ids = BTreeSet::new();
    for rule in &mut rules {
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
    rules.sort_by(|left, right| left.rule_id.cmp(&right.rule_id));
    let normalized = serde_json::json!({"rules": rules});
    let digest = Digest::blake3(canonical_json(&normalized, limits)?.as_bytes());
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

#[allow(clippy::too_many_arguments)]
fn insert_derived(
    output: &mut BTreeMap<String, DerivedStatement>,
    subject: &str,
    predicate: &str,
    object: Value,
    rule: &str,
    premises: Vec<String>,
    ontology: &CompiledOntology,
    limits: SemanticLimits,
) -> Result<()> {
    if output.len() >= limits.max_values {
        return Err(error("ONTOLOGY_LIMIT", "derived statement budget exceeded"));
    }
    let identity = serde_json::json!({
        "subject": subject,
        "predicate": predicate,
        "object": object,
        "rule": rule,
        "premises": premises,
        "ontology": ontology.digest,
    });
    let statement_id = digest_text(&Digest::blake3(
        canonical_json(&identity, limits)?.as_bytes(),
    ));
    output
        .entry(statement_id.clone())
        .or_insert(DerivedStatement {
            statement_id,
            subject: subject.into(),
            predicate: predicate.into(),
            object,
            rule: rule.into(),
            premises,
            ontology_digest: ontology.digest.clone(),
        });
    Ok(())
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

pub fn compile_shapes(document: &Value, limits: SemanticLimits) -> Result<CompiledShapeSet> {
    validate_limits(document, limits)?;
    let mut shapes: Vec<NodeShape> = serde_json::from_value(
        document
            .get("shapes")
            .cloned()
            .ok_or_else(|| error("INVALID_SHAPE", "shape document requires shapes"))?,
    )
    .map_err(|error| StableError::new("INVALID_SHAPE", error.to_string()))?;
    if shapes.is_empty() || shapes.len() > 1_024 {
        return Err(error("SHAPE_LIMIT", "shape count must be within 1..1024"));
    }
    shapes.sort_by(|left, right| left.shape_id.cmp(&right.shape_id));
    let mut ids = BTreeSet::new();
    for shape in &mut shapes {
        shape
            .properties
            .sort_by(|left, right| left.path.cmp(&right.path));
        validate_shape(shape)?;
        if !ids.insert(&shape.shape_id) {
            return Err(error("INVALID_SHAPE", "shape IDs must be unique"));
        }
    }
    let normalized = serde_json::json!({"shapes": shapes});
    let canonical_document = canonical_json(&normalized, limits)?;
    let shapes = serde_json::from_value(
        normalized
            .get("shapes")
            .cloned()
            .ok_or_else(|| error("INVALID_SHAPE", "normalized shapes are missing"))?,
    )
    .map_err(|error| StableError::new("INVALID_SHAPE", error.to_string()))?;
    Ok(CompiledShapeSet {
        profile: "cognivium-shape-core-1".into(),
        shapes,
        digest: Digest::blake3(canonical_document.as_bytes()),
        canonical_document,
    })
}

pub fn validate_node(
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    node: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<ValidationReport> {
    validate_limits(node, limits)?;
    let object = node
        .as_object()
        .ok_or_else(|| error("INVALID_FOCUS_NODE", "focus node must be an object"))?;
    let mut report = ValidationReport {
        conforms: true,
        checked_values: 0,
        violations: Vec::new(),
    };
    for shape in shapes.shapes.iter().filter(|shape| shape.target == target) {
        deadline.check()?;
        if shape.closed {
            let allowed: BTreeSet<_> = shape
                .properties
                .iter()
                .map(|property| property.path.as_str())
                .chain(shape.ignored_properties.iter().map(String::as_str))
                .collect();
            for key in object.keys().filter(|key| !allowed.contains(key.as_str())) {
                add_violation(
                    &mut report,
                    shape,
                    key,
                    "closed",
                    "property is not allowed by the closed shape",
                );
            }
        }
        for property in &shape.properties {
            deadline.check()?;
            let values = property_values(object.get(&property.path));
            report.checked_values = report
                .checked_values
                .checked_add(values.len())
                .ok_or_else(|| error("SHAPE_LIMIT", "checked value count overflow"))?;
            if report.checked_values > limits.max_values {
                return Err(error("SHAPE_LIMIT", "checked value budget exceeded"));
            }
            validate_property(&mut report, shape, property, &values);
        }
    }
    report.conforms = report.violations.is_empty();
    Ok(report)
}

fn validate_shape(shape: &NodeShape) -> Result<()> {
    if shape.shape_id.trim().is_empty() || shape.shape_id.len() > 1_024 {
        return Err(error(
            "INVALID_SHAPE",
            "shape_id must contain 1..1024 bytes",
        ));
    }
    if shape.properties.len() > 4_096 {
        return Err(error("SHAPE_LIMIT", "property shape count exceeded"));
    }
    let mut paths = BTreeSet::new();
    for property in &shape.properties {
        if property.path.is_empty()
            || property.path.len() > 1_024
            || property.path.contains('.')
            || property.path.starts_with('@')
        {
            return Err(error(
                "UNSUPPORTED_SHAPE_PATH",
                "only direct property paths are supported",
            ));
        }
        if !paths.insert(&property.path) {
            return Err(error("INVALID_SHAPE", "property paths must be unique"));
        }
        if property
            .min_count
            .zip(property.max_count)
            .is_some_and(|(min, max)| min > max)
            || property
                .min_length
                .zip(property.max_length)
                .is_some_and(|(min, max)| min > max)
            || property
                .min_inclusive
                .zip(property.max_inclusive)
                .is_some_and(|(min, max)| !min.is_finite() || !max.is_finite() || min > max)
            || property
                .min_inclusive
                .is_some_and(|value| !value.is_finite())
            || property
                .max_inclusive
                .is_some_and(|value| !value.is_finite())
            || property.allowed_values.len() > 4_096
            || property
                .message
                .as_ref()
                .is_some_and(|value| value.len() > 4_096)
        {
            return Err(error(
                "INVALID_SHAPE",
                "property constraint is inconsistent",
            ));
        }
    }
    Ok(())
}

fn property_values(value: Option<&Value>) -> Vec<&Value> {
    match value {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(values)) => values.iter().collect(),
        Some(value) => vec![value],
    }
}

fn validate_property(
    report: &mut ValidationReport,
    shape: &NodeShape,
    property: &PropertyShape,
    values: &[&Value],
) {
    if property.min_count.is_some_and(|min| values.len() < min) {
        add_property_violation(report, shape, property, "min_count", "too few values");
    }
    if property.max_count.is_some_and(|max| values.len() > max) {
        add_property_violation(report, shape, property, "max_count", "too many values");
    }
    for value in values {
        if property
            .datatype
            .is_some_and(|datatype| !matches_datatype(value, datatype))
        {
            add_property_violation(
                report,
                shape,
                property,
                "datatype",
                "value has wrong datatype",
            );
        }
        if property
            .node_kind
            .is_some_and(|kind| !matches_node_kind(value, kind))
        {
            add_property_violation(
                report,
                shape,
                property,
                "node_kind",
                "value has wrong node kind",
            );
        }
        if property
            .min_length
            .is_some_and(|min| value.as_str().is_none_or(|text| text.chars().count() < min))
        {
            add_property_violation(report, shape, property, "min_length", "string is too short");
        }
        if property
            .max_length
            .is_some_and(|max| value.as_str().is_none_or(|text| text.chars().count() > max))
        {
            add_property_violation(report, shape, property, "max_length", "string is too long");
        }
        if property
            .min_inclusive
            .is_some_and(|min| value.as_f64().is_none_or(|number| number < min))
        {
            add_property_violation(
                report,
                shape,
                property,
                "min_inclusive",
                "number is below minimum",
            );
        }
        if property
            .max_inclusive
            .is_some_and(|max| value.as_f64().is_none_or(|number| number > max))
        {
            add_property_violation(
                report,
                shape,
                property,
                "max_inclusive",
                "number is above maximum",
            );
        }
        if !property.allowed_values.is_empty() && !property.allowed_values.contains(value) {
            add_property_violation(
                report,
                shape,
                property,
                "in",
                "value is not in the allowed set",
            );
        }
    }
    if property
        .has_value
        .as_ref()
        .is_some_and(|required| !values.contains(&required))
    {
        add_property_violation(
            report,
            shape,
            property,
            "has_value",
            "required value is missing",
        );
    }
}

fn matches_datatype(value: &Value, datatype: ValueDatatype) -> bool {
    match datatype {
        ValueDatatype::String => value.is_string(),
        ValueDatatype::Integer => value.as_i64().is_some() || value.as_u64().is_some(),
        ValueDatatype::Number => value.is_number(),
        ValueDatatype::Boolean => value.is_boolean(),
        ValueDatatype::Object => value.is_object(),
        ValueDatatype::Array => value.is_array(),
        ValueDatatype::Iri => value.as_str().is_some_and(is_absolute_iri),
    }
}

fn matches_node_kind(value: &Value, kind: NodeKind) -> bool {
    let iri = value.as_str().is_some_and(is_absolute_iri)
        || value
            .as_object()
            .and_then(|object| object.get("@id"))
            .and_then(Value::as_str)
            .is_some_and(is_absolute_iri);
    match kind {
        NodeKind::Iri => iri,
        NodeKind::Literal => !iri && !value.is_object() && !value.is_array(),
        NodeKind::IriOrLiteral => iri || (!value.is_object() && !value.is_array()),
    }
}

fn add_property_violation(
    report: &mut ValidationReport,
    shape: &NodeShape,
    property: &PropertyShape,
    constraint: &str,
    fallback: &str,
) {
    add_violation(
        report,
        shape,
        &property.path,
        constraint,
        property.message.as_deref().unwrap_or(fallback),
    );
}

fn add_violation(
    report: &mut ValidationReport,
    shape: &NodeShape,
    path: &str,
    constraint: &str,
    message: &str,
) {
    report.violations.push(ValidationViolation {
        shape_id: shape.shape_id.clone(),
        path: path.into(),
        constraint: constraint.into(),
        severity: "violation".into(),
        message: message.into(),
    });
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
