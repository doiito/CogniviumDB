#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Deadline, Digest, Result, StableError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const SEMANTIC_PROFILE: &str = "cognivium-jsonld-safe-1";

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
    validate_limits(value, limits)?;
    let mut output = String::new();
    write_canonical(value, &mut output)?;
    Ok(output)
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

fn validate_limits(value: &Value, limits: SemanticLimits) -> Result<()> {
    let bytes = serde_json::to_vec(value)
        .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?;
    if bytes.len() > limits.max_bytes {
        return Err(error("SEMANTIC_LIMIT", "document byte limit exceeded"));
    }
    let mut nodes = 0_usize;
    walk_limits(value, 0, &mut nodes, limits)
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

fn write_canonical(value: &Value, output: &mut String) -> Result<()> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => output.push_str(
            &serde_json::to_string(value)
                .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?,
        ),
        Value::Array(items) => {
            output.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_canonical(item, output)?;
            }
            output.push(']');
        }
        Value::Object(object) => {
            output.push('{');
            let mut entries: Vec<_> = object.iter().collect();
            entries.sort_by(|(left, _), (right, _)| left.as_bytes().cmp(right.as_bytes()));
            for (index, (key, item)) in entries.into_iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                output.push_str(
                    &serde_json::to_string(key)
                        .map_err(|error| StableError::new("INVALID_JSON", error.to_string()))?,
                );
                output.push(':');
                write_canonical(item, output)?;
            }
            output.push('}');
        }
    }
    Ok(())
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
}
