use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use cognivium_common::{Deadline, Digest, Result, StableError};
use serde_json::{Map, Value};

use super::{
    ActiveContext, ProcessedDocument, ProcessingProfile, SemanticLimits, TermDefinition,
    canonical_json, compile_registered_context, expand_identifier, expand_key, expand_vocab,
    is_absolute_iri, process_document_for_profile, validate_limits,
};

use super::{
    DATATYPE_EXPORT_PROFILE, DATATYPE_PROFILE, DIRECTION_EXPORT_PROFILE, DIRECTION_PROFILE,
    LANGUAGE_EXPORT_PROFILE, LANGUAGE_PROFILE, SEMANTIC_PROFILE, contains_key,
};

mod container;
pub(super) mod numeric;
pub use numeric::NUMERIC_EXPORT_PROFILE;

pub const CONTAINER_EXPORT_PROFILE: &str = "cognivium-semantic-safe-export-2";
pub const SEMANTIC_EXPORT_PROFILE: &str = "cognivium-semantic-safe-export-1";

const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
const XSD_BOOLEAN: &str = "http://www.w3.org/2001/XMLSchema#boolean";
const XSD_DOUBLE: &str = "http://www.w3.org/2001/XMLSchema#double";
const XSD_INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";

pub fn semantic_export_profile(
    document: &ProcessedDocument,
    context: &ActiveContext,
    compacted: bool,
) -> &'static str {
    if !compacted && any_literal(&document.expanded, &numeric::needs_numeric_profile) {
        NUMERIC_EXPORT_PROFILE
    } else if compacted
        && document.profile == DATATYPE_PROFILE
        && any_literal(&document.expanded, &|obj| obj.contains_key("@type"))
    {
        DATATYPE_EXPORT_PROFILE
    } else if compacted
        && (context.legacy_protected_language_conflict
            || context.terms.values().any(|term| term.language_reset))
    {
        LANGUAGE_EXPORT_PROFILE
    } else if (matches!(
        document.profile.as_str(),
        DIRECTION_PROFILE | LANGUAGE_PROFILE | DATATYPE_PROFILE
    ) && contains_key(&document.expanded, "@direction"))
        || (compacted
            && (context.default_direction.value().is_some()
                || context
                    .terms
                    .values()
                    .any(|term| term.direction.value().is_some())))
    {
        DIRECTION_EXPORT_PROFILE
    } else if compacted
        && document.profile != SEMANTIC_PROFILE
        && context.terms.values().any(|term| term.container.is_some())
    {
        CONTAINER_EXPORT_PROFILE
    } else {
        SEMANTIC_EXPORT_PROFILE
    }
}

fn any_literal(value: &Value, predicate: &impl Fn(&Map<String, Value>) -> bool) -> bool {
    match value {
        Value::Object(obj) if obj.contains_key("@value") => predicate(obj),
        Value::Object(obj) => obj.values().any(|value| any_literal(value, predicate)),
        Value::Array(items) => items.iter().any(|value| any_literal(value, predicate)),
        _ => false,
    }
}

/// Compacts one already-processed document and proves exact safe-profile
/// round-trip equivalence before returning it.
pub fn compact_document(
    processed: &ProcessedDocument,
    context: &ActiveContext,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<Value> {
    let profile = validate_source(processed, context, limits, deadline)?;
    let compacted = compact_value(&processed.expanded, context, None, profile, deadline)?;
    validate_limits(&compacted, limits)?;
    let reproduced = process_document_for_profile(&compacted, context, limits, deadline, profile)?;
    if reproduced.canonical_json != processed.canonical_json
        || reproduced.dataset_digest != processed.dataset_digest
    {
        return Err(export_error(
            "SEMANTIC_EXPORT_ROUND_TRIP",
            "compacted document does not reproduce the canonical dataset",
        ));
    }
    Ok(compacted)
}

/// Emits deterministic compacted JSON-LD with the pinned local context
/// embedded. The ingest profile remains hash-pinned and continues to reject
/// inline contexts.
pub fn export_compacted_json_ld(
    processed: &ProcessedDocument,
    context: &ActiveContext,
    context_document: &Value,
    limits: SemanticLimits,
    maximum_output_bytes: usize,
    deadline: Deadline,
) -> Result<String> {
    require_output_limit(maximum_output_bytes)?;
    let compiled_context =
        compile_registered_context(context_document, limits, &processed.profile)?;
    if compiled_context != *context {
        return Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "registered context does not reproduce the complete pinned active context",
        ));
    }
    let mut local_context = context_document
        .as_object()
        .and_then(|document| document.get("@context"))
        .cloned()
        .ok_or_else(|| {
            export_error(
                "SEMANTIC_EXPORT_PROOF",
                "registered context document is missing @context",
            )
        })?;
    if context.legacy_protected_language_conflict {
        super::language::normalize_legacy_context(&mut local_context, deadline)?;
    }
    let compacted = compact_document(processed, context, limits, deadline)?;
    let output = match compacted {
        Value::Object(mut document) => {
            if document.insert("@context".into(), local_context).is_some() {
                return Err(export_error(
                    "SEMANTIC_EXPORT_PROOF",
                    "compacted document unexpectedly contains @context",
                ));
            }
            Value::Object(document)
        }
        Value::Array(graph) => {
            let mut document = Map::new();
            document.insert("@context".into(), local_context);
            document.insert("@graph".into(), Value::Array(graph));
            Value::Object(document)
        }
        _ => {
            return Err(export_error(
                "SEMANTIC_EXPORT_PROOF",
                "compacted document root is not an object or array",
            ));
        }
    };
    deadline.check()?;
    let encoded =
        canonical_json(&output, output_limits(limits, maximum_output_bytes)?).map_err(|error| {
            if error.code == "SEMANTIC_LIMIT" {
                export_limit()
            } else {
                error
            }
        })?;
    enforce_output_bytes(encoded.len(), maximum_output_bytes)?;
    Ok(encoded)
}

/// Serializes the named-node safe profile as sorted, duplicate-free N-Quads.
pub fn export_nquads(
    processed: &ProcessedDocument,
    context: &ActiveContext,
    limits: SemanticLimits,
    maximum_output_bytes: usize,
    deadline: Deadline,
) -> Result<String> {
    render_quads(
        processed,
        context,
        None,
        limits,
        maximum_output_bytes,
        deadline,
    )
}

/// Exact RDF terms scoped to one graph in a single expanded document.
/// Omit graph for the default graph. Omit subject or predicate for a wildcard.
#[derive(Clone, Copy, Debug, Default)]
pub struct GraphPattern<'a> {
    pub graph: Option<&'a str>,
    pub subject: Option<&'a str>,
    pub predicate: Option<&'a str>,
}

/// Return matching statements as sorted, duplicate-free N-Quads.
pub fn query_graph(
    processed: &ProcessedDocument,
    context: &ActiveContext,
    pattern: GraphPattern<'_>,
    limits: SemanticLimits,
    maximum_output_bytes: usize,
    deadline: Deadline,
) -> Result<String> {
    validate_graph_pattern(pattern, limits)?;
    render_quads(
        processed,
        context,
        Some(pattern),
        limits,
        maximum_output_bytes,
        deadline,
    )
}

/// Validate the exact graph and optional named-IRI restrictions before scanning.
pub fn validate_graph_pattern(pattern: GraphPattern<'_>, limits: SemanticLimits) -> Result<()> {
    for value in [pattern.graph, pattern.subject, pattern.predicate]
        .into_iter()
        .flatten()
    {
        if value.len() > limits.max_bytes
            || validate_named_iri(value).is_err()
            || value.chars().any(|ch| {
                ch.is_whitespace()
                    || ch.is_control()
                    || matches!(ch, '<' | '>' | '"' | '{' | '}' | '|' | '^' | '`' | '\\')
            })
        {
            return Err(export_error(
                "INVALID_GRAPH_TERM",
                "graph lookup requires absolute named IRIs",
            ));
        }
    }
    Ok(())
}

/// A named RDF edge in one graph. The lexical term preserves literal type and
/// language. Only actual node references populate object_iri.
#[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Ord)]
pub struct GraphEdge {
    pub subject: String,
    pub predicate: String,
    pub object_term: String,
    pub object_iri: Option<String>,
}

/// The caller supplies the document and graph provenance. The output budget
/// also counts per-edge allocation overhead, including the ordered set.
pub fn graph_edges(
    processed: &ProcessedDocument,
    context: &ActiveContext,
    pattern: GraphPattern<'_>,
    limits: SemanticLimits,
    maximum_output_bytes: usize,
    deadline: Deadline,
) -> Result<BTreeSet<GraphEdge>> {
    validate_graph_pattern(pattern, limits)?;
    let mut writer = QuadWriter::new(maximum_output_bytes, deadline, Some(pattern));
    writer.edges = Some(BTreeSet::new());
    writer.collect_source(processed, context, limits)?;
    Ok(writer.edges.unwrap_or_default())
}

fn render_quads(
    processed: &ProcessedDocument,
    context: &ActiveContext,
    pattern: Option<GraphPattern<'_>>,
    limits: SemanticLimits,
    maximum_output_bytes: usize,
    deadline: Deadline,
) -> Result<String> {
    let mut writer = QuadWriter::new(maximum_output_bytes, deadline, pattern);
    writer.collect_source(processed, context, limits)?;
    writer.finish()
}

fn validate_source(
    processed: &ProcessedDocument,
    context: &ActiveContext,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<ProcessingProfile> {
    deadline.check()?;
    let profile = ProcessingProfile::registered(&processed.profile, context)
        .ok()
        .filter(|profile| {
            profile.name() == processed.profile && processed.context_digest == context.digest
        });
    let Some(profile) = profile else {
        return Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "semantic profile or context digest differs from the canonical document proof",
        ));
    };
    validate_limits(&processed.expanded, limits)?;
    let canonical = canonical_json(&processed.expanded, limits)?;
    if canonical != processed.canonical_json
        || Digest::blake3(canonical.as_bytes()) != processed.dataset_digest
    {
        return Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "canonical document bytes or dataset digest do not reproduce",
        ));
    }
    Ok(profile)
}

fn compact_value(
    value: &Value,
    context: &ActiveContext,
    active_property: Option<&TermDefinition>,
    profile: ProcessingProfile,
    deadline: Deadline,
) -> Result<Value> {
    deadline.check()?;
    match value {
        // Historical processed documents can retain null array members.
        Value::Null => Ok(Value::Null),
        Value::Array(items) => items
            .iter()
            .map(|item| compact_value(item, context, active_property, profile, deadline))
            .collect::<Result<Vec<_>>>()
            .map(Value::Array),
        Value::Object(object) if object.contains_key("@value") => {
            compact_value_object(object, context, active_property, profile)
        }
        Value::Object(object) => {
            compact_node_object(object, context, active_property, profile, deadline)
        }
        _ => Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "expanded document contains a scalar outside a value object",
        )),
    }
}

fn compact_node_object(
    object: &Map<String, Value>,
    context: &ActiveContext,
    active_property: Option<&TermDefinition>,
    profile: ProcessingProfile,
    deadline: Deadline,
) -> Result<Value> {
    if object.len() == 1
        && let Some(identifier) = object.get("@id").and_then(Value::as_str)
        && let Some(definition) = active_property
    {
        if definition.type_mapping.as_deref() == Some("@id") {
            return Ok(Value::String(compact_identifier(identifier, context)?));
        }
        if definition.type_mapping.as_deref() == Some("@vocab") {
            return Ok(Value::String(compact_vocab_iri(identifier, context)?));
        }
    }

    let mut compacted = BTreeMap::<String, Value>::new();
    for (key, value) in object {
        deadline.check()?;
        match key.as_str() {
            "@id" => {
                let identifier = value.as_str().ok_or_else(|| {
                    export_error("SEMANTIC_EXPORT_PROOF", "expanded @id is not a string")
                })?;
                insert_unique(
                    &mut compacted,
                    "@id".into(),
                    Value::String(compact_identifier(identifier, context)?),
                )?;
            }
            "@type" => {
                let types = value.as_array().ok_or_else(|| {
                    export_error("SEMANTIC_EXPORT_PROOF", "expanded @type is not an array")
                })?;
                let mut values = Vec::with_capacity(types.len());
                for item in types {
                    values.push(Value::String(compact_vocab_iri(
                        item.as_str().ok_or_else(|| {
                            export_error(
                                "SEMANTIC_EXPORT_PROOF",
                                "expanded @type member is not a string",
                            )
                        })?,
                        context,
                    )?));
                }
                insert_unique(&mut compacted, "@type".into(), collapse(values))?;
            }
            "@graph" => {
                insert_unique(
                    &mut compacted,
                    "@graph".into(),
                    compact_value(value, context, None, profile, deadline)?,
                )?;
            }
            keyword if keyword.starts_with('@') => {
                return Err(export_error(
                    "SEMANTIC_EXPORT_PROOF",
                    format!("unsupported expanded keyword {keyword}"),
                ));
            }
            iri => {
                let values = value.as_array().ok_or_else(|| {
                    export_error(
                        "SEMANTIC_EXPORT_PROOF",
                        "expanded property value is not an array",
                    )
                })?;
                let (key, output) = compact_property(iri, values, context, profile, deadline)?;
                insert_unique(&mut compacted, key, output)?;
            }
        }
    }
    Ok(Value::Object(compacted.into_iter().collect()))
}

fn compact_value_object(
    object: &Map<String, Value>,
    context: &ActiveContext,
    active_property: Option<&TermDefinition>,
    profile: ProcessingProfile,
) -> Result<Value> {
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "@value" | "@type" | "@language" | "@direction"
        )
    }) {
        return Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "expanded value object contains an unsupported member",
        ));
    }
    let value = object.get("@value").ok_or_else(|| {
        export_error(
            "SEMANTIC_EXPORT_PROOF",
            "expanded value object is missing @value",
        )
    })?;
    let datatype = optional_type(object.get("@type"))?;
    let language = object
        .get("@language")
        .map(|language| {
            language.as_str().ok_or_else(|| {
                export_error(
                    "SEMANTIC_EXPORT_PROOF",
                    "expanded @language is not a string",
                )
            })
        })
        .transpose()?;
    if datatype.is_some() && language.is_some() {
        return Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "expanded value object has both datatype and language",
        ));
    }

    // Historical explicit datatype arrays must retain their wrapped spelling.
    if !value.is_null()
        && !object.get("@type").is_some_and(Value::is_array)
        && (!value.is_string()
            || datatype.is_some()
            || object.get("@direction").and_then(Value::as_str)
                == super::direction::effective(context, active_property))
        && can_collapse_value(value, datatype, language, active_property, context, profile)
    {
        return Ok(value.clone());
    }

    let mut output = BTreeMap::<String, Value>::new();
    output.insert("@value".into(), value.clone());
    if let Some(datatype) = datatype {
        output.insert(
            "@type".into(),
            Value::String(if profile == ProcessingProfile::Typed {
                choose_iri_candidate(datatype, context, IriPosition::Datatype)?
            } else {
                compact_vocab_iri(datatype, context)?
            }),
        );
    }
    if let Some(language) = language {
        output.insert("@language".into(), Value::String(language.into()));
    }
    if let Some(direction) = object.get("@direction") {
        output.insert("@direction".into(), direction.clone());
    }
    Ok(Value::Object(output.into_iter().collect()))
}

fn can_collapse_value(
    value: &Value,
    datatype: Option<&str>,
    language: Option<&str>,
    active_property: Option<&TermDefinition>,
    context: &ActiveContext,
    profile: ProcessingProfile,
) -> bool {
    let definition_type = active_property.and_then(|definition| definition.type_mapping.as_deref());
    if let Some(datatype) = datatype {
        return definition_type == Some(datatype);
    }
    if definition_type.is_some() || !value.is_string() {
        return definition_type.is_none() && language.is_none();
    }
    let pinned = super::language::effective(context, active_property, profile);
    let external =
        super::language::effective(context, active_property, ProcessingProfile::LanguageReset);
    pinned == language && external == language
}

pub(super) fn optional_type(value: Option<&Value>) -> Result<Option<&str>> {
    match value {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(Value::Array(values)) if values.len() == 1 => values[0]
            .as_str()
            .map(Some)
            .ok_or_else(|| export_error("SEMANTIC_EXPORT_PROOF", "expanded datatype is invalid")),
        Some(_) => Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "expanded datatype is not one named IRI",
        )),
    }
}

fn compact_vocab_iri(iri: &str, context: &ActiveContext) -> Result<String> {
    choose_iri_candidate(iri, context, IriPosition::Vocabulary)
}

fn compact_property(
    iri: &str,
    values: &[Value],
    context: &ActiveContext,
    profile: ProcessingProfile,
    deadline: Deadline,
) -> Result<(String, Value)> {
    if !is_absolute_iri(iri) || iri.starts_with("_:") {
        return Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "expanded property is not an absolute named IRI",
        ));
    }
    let mut candidates = BTreeSet::<String>::new();
    candidates.insert(iri.into());
    for (term, definition) in &context.terms {
        deadline.check()?;
        if definition.iri == iri {
            if profile.uses_containers()
                && let Some(output) =
                    container::compact(values, definition, context, profile, deadline)?
            {
                return Ok((term.clone(), output));
            }
            candidates.insert(term.clone());
        }
        if (definition.prefix || definition.iri.ends_with('/') || definition.iri.ends_with('#'))
            && let Some(suffix) = iri.strip_prefix(&definition.iri)
            && !suffix.is_empty()
        {
            candidates.insert(format!("{term}:{suffix}"));
        }
    }
    if let Some(prefix) = &context.vocab
        && let Some(suffix) = iri.strip_prefix(prefix)
        && !suffix.is_empty()
    {
        candidates.insert(suffix.into());
    }
    let key = candidates
        .into_iter()
        .filter(|candidate| {
            context
                .terms
                .get(candidate)
                .is_none_or(|term| term.container.is_none())
                && expand_key(candidate, context).as_deref() == Ok(iri)
        })
        .min_by(|left, right| {
            left.len()
                .cmp(&right.len())
                .then_with(|| left.as_bytes().cmp(right.as_bytes()))
        })
        .ok_or_else(|| {
            export_error(
                "SEMANTIC_EXPORT_PROOF",
                "no reversible compact property representation exists",
            )
        })?;
    let definition = context.terms.get(&key);
    let mut output = Vec::with_capacity(values.len());
    for item in values {
        output.push(compact_value(item, context, definition, profile, deadline)?);
    }
    Ok((key, collapse(output)))
}

fn compact_identifier(iri: &str, context: &ActiveContext) -> Result<String> {
    choose_iri_candidate(iri, context, IriPosition::Identifier)
}

#[derive(Clone, Copy)]
enum IriPosition {
    Identifier,
    Vocabulary,
    Datatype,
}

fn choose_iri_candidate(
    iri: &str,
    context: &ActiveContext,
    position: IriPosition,
) -> Result<String> {
    if !is_absolute_iri(iri) || iri.starts_with("_:") {
        return Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "expanded identifier is not an absolute named IRI",
        ));
    }
    let mut candidates = BTreeSet::<String>::new();
    candidates.insert(iri.into());
    if !matches!(position, IriPosition::Identifier) {
        for (term, definition) in &context.terms {
            if definition.iri == iri {
                candidates.insert(term.clone());
            }
        }
        if let Some(prefix) = &context.vocab
            && let Some(suffix) = iri.strip_prefix(prefix)
            && !suffix.is_empty()
        {
            candidates.insert(suffix.into());
        }
    } else if let Some(base) = &context.base
        && let Some(suffix) = iri.strip_prefix(base)
        && !suffix.is_empty()
    {
        candidates.insert(suffix.into());
    }
    for (term, definition) in &context.terms {
        if (definition.prefix || definition.iri.ends_with('/') || definition.iri.ends_with('#'))
            && let Some(suffix) = iri.strip_prefix(&definition.iri)
            && !suffix.is_empty()
        {
            candidates.insert(format!("{term}:{suffix}"));
        }
    }
    let expands = |candidate: &str| match position {
        IriPosition::Vocabulary => expand_vocab(candidate, context),
        IriPosition::Identifier => expand_identifier(candidate, context),
        IriPosition::Datatype => {
            super::datatype::Vocabulary::from(context).resolve(candidate, true, iri.len(), 1)
        }
    };
    candidates
        .into_iter()
        .filter(|candidate| expands(candidate).as_deref() == Ok(iri))
        .min_by(|left, right| {
            left.len()
                .cmp(&right.len())
                .then_with(|| left.as_bytes().cmp(right.as_bytes()))
        })
        .ok_or_else(|| {
            export_error(
                "SEMANTIC_EXPORT_PROOF",
                "no reversible compact IRI representation exists",
            )
        })
}

fn collapse(mut values: Vec<Value>) -> Value {
    if values.len() == 1 {
        values.pop().expect("length checked")
    } else {
        Value::Array(values)
    }
}

fn insert_unique(output: &mut BTreeMap<String, Value>, key: String, value: Value) -> Result<()> {
    if output.insert(key, value).is_some() {
        Err(export_error(
            "SEMANTIC_EXPORT_PROOF",
            "compacted keys collide",
        ))
    } else {
        Ok(())
    }
}

struct QuadWriter<'a> {
    pattern: Option<GraphPattern<'a>>,
    lines: BTreeSet<String>,
    edges: Option<BTreeSet<GraphEdge>>,
    encoded_bytes: usize,
    maximum_output_bytes: usize,
    deadline: Deadline,
}

impl<'a> QuadWriter<'a> {
    fn new(
        maximum_output_bytes: usize,
        deadline: Deadline,
        pattern: Option<GraphPattern<'a>>,
    ) -> Self {
        Self {
            pattern,
            lines: BTreeSet::new(),
            edges: None,
            encoded_bytes: 0,
            maximum_output_bytes,
            deadline,
        }
    }

    fn collect_source(
        &mut self,
        processed: &ProcessedDocument,
        context: &ActiveContext,
        limits: SemanticLimits,
    ) -> Result<()> {
        require_output_limit(self.maximum_output_bytes)?;
        validate_source(processed, context, limits, self.deadline)?;
        // Only the document root may wrap the default graph in a lone @graph entry.
        let dataset = processed
            .expanded
            .as_object()
            .filter(|root| root.len() == 1)
            .and_then(|root| root.get("@graph"))
            .unwrap_or(&processed.expanded);
        self.collect_dataset(dataset, None)
    }
    fn collect_dataset(&mut self, value: &Value, graph: Option<&str>) -> Result<()> {
        self.deadline.check()?;
        match value {
            Value::Array(values) => {
                for value in values {
                    self.collect_dataset(value, graph)?;
                }
                Ok(())
            }
            Value::Object(object) => self.collect_node(object, graph),
            _ => Err(nquads_unsupported(
                "dataset contains a scalar outside a named node",
            )),
        }
    }

    fn collect_node(&mut self, node: &Map<String, Value>, graph: Option<&str>) -> Result<()> {
        self.deadline.check()?;
        if node.contains_key("@value") {
            return Err(nquads_unsupported(
                "value object cannot appear as a dataset node",
            ));
        }
        let identifier = node
            .get("@id")
            .map(|value| {
                value
                    .as_str()
                    .ok_or_else(|| nquads_unsupported("node @id is not a string"))
                    .and_then(validate_named_iri)
            })
            .transpose()?;
        let has_statement = node.keys().any(|key| key != "@id" && key != "@graph");
        if has_statement && identifier.is_none() {
            return Err(nquads_unsupported(
                "property-bearing anonymous nodes are not exportable",
            ));
        }
        if let Some(subject) = identifier {
            if let Some(types) = node.get("@type") {
                for object in array_or_one(types) {
                    let object = object
                        .as_str()
                        .ok_or_else(|| nquads_unsupported("node @type is not a string"))?;
                    self.insert_quad(subject, RDF_TYPE, &iri_term(object)?, Some(object), graph)?;
                }
            }
            for (predicate, values) in node {
                if matches!(predicate.as_str(), "@id" | "@type" | "@graph") {
                    continue;
                }
                if predicate.starts_with('@') {
                    return Err(nquads_unsupported("dataset contains an unknown keyword"));
                }
                validate_named_iri(predicate)?;
                let values = values
                    .as_array()
                    .ok_or_else(|| nquads_unsupported("expanded property value is not an array"))?;
                for value in values {
                    let object = self.object_term(value, graph)?;
                    let reference = value.get("@id").and_then(Value::as_str);
                    self.insert_quad(subject, predicate, &object, reference, graph)?;
                }
            }
        }
        if let Some(contents) = node.get("@graph") {
            let name = identifier
                .ok_or_else(|| nquads_unsupported("embedded graph requires a named IRI"))?;
            self.collect_dataset(contents, Some(name))?;
        }
        Ok(())
    }

    fn object_term(&mut self, value: &Value, graph: Option<&str>) -> Result<String> {
        let object = value
            .as_object()
            .ok_or_else(|| nquads_unsupported("expanded RDF object is not an object"))?;
        if object.contains_key("@value") {
            return literal_term(object);
        }
        let identifier = object
            .get("@id")
            .and_then(Value::as_str)
            .ok_or_else(|| nquads_unsupported("RDF object is not a named node"))?;
        validate_named_iri(identifier)?;
        self.collect_node(object, graph)?;
        iri_term(identifier)
    }

    fn insert_quad(
        &mut self,
        subject: &str,
        predicate: &str,
        object: &str,
        reference: Option<&str>,
        graph: Option<&str>,
    ) -> Result<()> {
        self.deadline.check()?;
        // Descendants may enter a different graph. Never prune the traversal
        // of a parent node solely because its own statements do not match.
        if let Some(pattern) = self.pattern
            && (graph != pattern.graph
                || pattern.subject.is_some_and(|id| id != subject)
                || pattern.predicate.is_some_and(|id| id != predicate))
        {
            return Ok(());
        }
        if let Some(edges) = &mut self.edges {
            let edge = GraphEdge {
                subject: subject.to_owned(),
                predicate: predicate.to_owned(),
                object_term: object.to_owned(),
                object_iri: reference.map(str::to_owned),
            };
            if !edges.contains(&edge) {
                let next = [
                    384,
                    subject.len(),
                    predicate.len(),
                    object.len(),
                    reference.map_or(0, str::len),
                ]
                .into_iter()
                .try_fold(self.encoded_bytes, usize::checked_add)
                .ok_or_else(export_limit)?;
                enforce_output_bytes(next, self.maximum_output_bytes)?;
                edges.insert(edge);
                self.encoded_bytes = next;
            }
            return Ok(());
        }
        let mut line = String::new();
        write!(
            line,
            "{} {} {}",
            iri_term(subject)?,
            iri_term(predicate)?,
            object
        )
        .map_err(|_| export_error("SEMANTIC_EXPORT_LIMIT", "N-Quads allocation failed"))?;
        if let Some(graph) = graph {
            write!(line, " {}", iri_term(graph)?)
                .map_err(|_| export_error("SEMANTIC_EXPORT_LIMIT", "N-Quads allocation failed"))?;
        }
        line.push_str(" .");
        if !self.lines.contains(&line) {
            let next = self
                .encoded_bytes
                .checked_add(line.len())
                .and_then(|bytes| bytes.checked_add(1))
                .ok_or_else(export_limit)?;
            enforce_output_bytes(next, self.maximum_output_bytes)?;
            self.lines.insert(line);
            self.encoded_bytes = next;
        }
        Ok(())
    }

    fn finish(self) -> Result<String> {
        let mut output = String::new();
        output
            .try_reserve_exact(self.encoded_bytes)
            .map_err(|_| export_limit())?;
        for line in self.lines {
            output.push_str(&line);
            output.push('\n');
        }
        debug_assert_eq!(output.len(), self.encoded_bytes);
        Ok(output)
    }
}

fn literal_term(object: &Map<String, Value>) -> Result<String> {
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "@value" | "@type" | "@language" | "@direction"
        )
    }) {
        return Err(nquads_unsupported(
            "value object contains an unsupported member",
        ));
    }
    let value = object
        .get("@value")
        .ok_or_else(|| nquads_unsupported("value object is missing @value"))?;
    let datatype = optional_type(object.get("@type"))?;
    let language = object
        .get("@language")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| nquads_unsupported("language tag is not a string"))
        })
        .transpose()?;
    if datatype.is_some() && language.is_some() {
        return Err(nquads_unsupported(
            "literal cannot have both datatype and language",
        ));
    }
    let (lexical, implicit_datatype) = match value {
        Value::String(value) => (value.clone(), None),
        Value::Bool(value) => (value.to_string(), Some(XSD_BOOLEAN)),
        Value::Number(value) => {
            let (lexical, implicit) = numeric::lexical(value, datatype)?;
            (lexical, Some(implicit))
        }
        Value::Null => return Err(nquads_unsupported("null literal is not RDF-representable")),
        _ => return Err(nquads_unsupported("literal value is not scalar")),
    };
    let mut output = escape_literal(&lexical);
    if language.is_some_and(|language| !valid_language_tag(language)) {
        return Err(nquads_unsupported(
            "language tag is not valid N-Quads syntax",
        ));
    }
    if let Some(direction) = object.get("@direction") {
        let direction = direction
            .as_str()
            .filter(|dir| super::direction::valid(dir))
            .filter(|_| datatype.is_none() && value.is_string())
            .ok_or_else(|| nquads_unsupported("invalid directional literal"))?;
        write!(
            output,
            "^^<https://www.w3.org/ns/i18n#{}_{}>",
            language.unwrap_or_default().to_ascii_lowercase(),
            direction
        )
        .expect("writing to String");
    } else if let Some(language) = language {
        output.push('@');
        output.push_str(language);
    } else if let Some(datatype) = datatype.or(implicit_datatype) {
        output.push_str("^^");
        output.push_str(&iri_term(datatype)?);
    }
    Ok(output)
}

fn iri_term(value: &str) -> Result<String> {
    validate_named_iri(value)?;
    let mut output = String::with_capacity(value.len().saturating_add(2));
    output.push('<');
    for character in value.chars() {
        if character <= '\u{20}'
            || character.is_control()
            || matches!(
                character,
                '<' | '>' | '"' | '{' | '}' | '|' | '^' | '`' | '\\'
            )
        {
            write_unicode_escape(&mut output, character);
        } else {
            output.push(character);
        }
    }
    output.push('>');
    Ok(output)
}

fn escape_literal(value: &str) -> String {
    let mut output = String::with_capacity(value.len().saturating_add(2));
    output.push('"');
    for character in value.chars() {
        match character {
            '\t' => output.push_str("\\t"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            character if character.is_control() => write_unicode_escape(&mut output, character),
            character => output.push(character),
        }
    }
    output.push('"');
    output
}

fn write_unicode_escape(output: &mut String, character: char) {
    let value = character as u32;
    if value <= u16::MAX.into() {
        let _ = write!(output, "\\u{value:04X}");
    } else {
        let _ = write!(output, "\\U{value:08X}");
    }
}

fn validate_named_iri(value: &str) -> Result<&str> {
    if !is_absolute_iri(value) || value.starts_with("_:") {
        Err(nquads_unsupported("RDF term is not an absolute named IRI"))
    } else {
        Ok(value)
    }
}

pub(super) fn valid_language_tag(value: &str) -> bool {
    let mut parts = value.split('-');
    parts
        .next()
        .is_some_and(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphabetic()))
        && parts
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphanumeric()))
}

fn array_or_one(value: &Value) -> Vec<&Value> {
    match value {
        Value::Array(values) => values.iter().collect(),
        value => vec![value],
    }
}

fn output_limits(limits: SemanticLimits, maximum_output_bytes: usize) -> Result<SemanticLimits> {
    Ok(SemanticLimits {
        max_bytes: maximum_output_bytes,
        max_depth: limits.max_depth.checked_add(2).ok_or_else(export_limit)?,
        max_nodes: limits.max_nodes.checked_mul(2).ok_or_else(export_limit)?,
        max_terms: limits.max_terms,
        max_values: limits.max_values.checked_mul(2).ok_or_else(export_limit)?,
    })
}

fn require_output_limit(maximum_output_bytes: usize) -> Result<()> {
    if maximum_output_bytes == 0 {
        Err(export_error(
            "SEMANTIC_EXPORT_LIMIT",
            "semantic export maximum output bytes must be non-zero",
        ))
    } else {
        Ok(())
    }
}

fn enforce_output_bytes(actual: usize, maximum: usize) -> Result<()> {
    if actual > maximum {
        Err(export_limit())
    } else {
        Ok(())
    }
}

fn export_limit() -> StableError {
    StableError {
        code: "SEMANTIC_EXPORT_LIMIT".into(),
        message: "semantic export exceeds the configured output byte limit".into(),
        retryable: true,
    }
}

fn nquads_unsupported(message: impl Into<String>) -> StableError {
    export_error("NQUADS_UNSUPPORTED", message)
}

fn export_error(code: impl Into<String>, message: impl Into<String>) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests {
    use crate::process_document;
    use std::time::Duration;

    use super::*;

    fn fixture() -> (Value, ActiveContext, ProcessedDocument) {
        let context_document = serde_json::json!({
            "@context": {
                "@version": 1.1,
                "@vocab": "https://schema.example/",
                "@base": "https://id.example/",
                "ex": {"@id": "https://example.test/", "@prefix": true},
                "name": {"@id": "https://schema.example/name", "@language": "en"},
                "knows": {"@id": "https://schema.example/knows", "@type": "@id"},
                "age": {"@id": "https://schema.example/age", "@type": "http://www.w3.org/2001/XMLSchema#integer"}
            }
        });
        let context = crate::compile_context(&context_document, SemanticLimits::default()).unwrap();
        let document = serde_json::json!({
            "@id": "alice",
            "@type": "Person",
            "name": "Alice",
            "knows": {"@id": "bob", "name": {"@value": "Bob", "@language": "en"}},
            "age": 42,
            "ex:note": "line\n\"quoted\""
        });
        let processed =
            process_document(&document, &context, SemanticLimits::default(), deadline()).unwrap();
        (context_document, context, processed)
    }

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(1))
    }

    #[test]
    fn compaction_preserves_stored_null_and_explicit_datatype_shapes() {
        use serde_json::json;
        let (_, context, _) = fixture();
        let limits = SemanticLimits::default();
        let source = json!({"@id":"alice","ex:note":[null,{"@value":null},{"@value":null,"@language":"en"}],
            "age":[5,{"@value":null,"@type":XSD_INTEGER},{"@value":6,"@type":XSD_INTEGER}]});
        let doc = process_document_for_profile(
            &source,
            &context,
            limits,
            deadline(),
            ProcessingProfile::Legacy,
        )
        .unwrap();
        let compacted = compact_document(&doc, &context, limits, deadline()).unwrap();
        assert_eq!(compacted["ex:note"], source["ex:note"]);
        assert_eq!(compacted["age"][0], 5);
        assert!(
            compacted["age"][1]["@value"].is_null() && compacted["age"][1].get("@type").is_some()
        );
        assert_eq!(compacted["age"][2]["@value"], 6);
    }

    #[test]
    fn compacted_export_embeds_context_and_round_trips_exactly() {
        let (context_document, context, processed) = fixture();
        let compacted =
            compact_document(&processed, &context, SemanticLimits::default(), deadline()).unwrap();
        assert_eq!(compacted["@id"], "alice");
        assert_eq!(compacted["@type"], "Person");
        assert_eq!(compacted["name"], "Alice");
        assert_eq!(compacted["age"], 42);
        assert_eq!(compacted["knows"]["@id"], "bob");
        assert_eq!(compacted["ex:note"], "line\n\"quoted\"");

        let encoded = export_compacted_json_ld(
            &processed,
            &context,
            &context_document,
            SemanticLimits::default(),
            4 * 1024 * 1024,
            deadline(),
        )
        .unwrap();
        let exported: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(exported["@context"], context_document["@context"]);
        assert_eq!(exported["knows"]["name"], "Bob");
    }

    #[test]
    fn nquads_are_sorted_deduplicated_typed_and_escaped() {
        let (_, context, processed) = fixture();
        let output = export_nquads(
            &processed,
            &context,
            SemanticLimits::default(),
            4 * 1024 * 1024,
            deadline(),
        )
        .unwrap();
        assert!(output.lines().is_sorted());
        assert!(output.contains(
            "<https://id.example/alice> <https://schema.example/knows> <https://id.example/bob> ."
        ));
        assert!(output.contains("\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>"));
        assert!(output.contains("\"Alice\"@en"));
        assert!(output.contains("line\\n\\\"quoted\\\""));
    }

    #[test]
    fn named_graph_uses_the_graph_iri_and_remains_deterministic() {
        let (_, context, _) = fixture();
        let source = serde_json::json!({
            "@id": "ex:graph",
            "@graph": [{"@id": "alice", "name": "Alice"}]
        });
        let processed =
            process_document(&source, &context, SemanticLimits::default(), deadline()).unwrap();
        let first = export_nquads(
            &processed,
            &context,
            SemanticLimits::default(),
            4096,
            deadline(),
        )
        .unwrap();
        let second = export_nquads(
            &processed,
            &context,
            SemanticLimits::default(),
            4096,
            deadline(),
        )
        .unwrap();
        assert_eq!(first, second);
        assert!(first.contains(
            "<https://id.example/alice> <https://schema.example/name> \"Alice\"@en <https://example.test/graph> ."
        ));
    }

    #[test]
    fn quad_selection_distinguishes_named_default_nested_and_empty() {
        let (_, context, _) = fixture();
        let limits = SemanticLimits::default();
        let source = serde_json::json!({"@graph":[
            {"@id":"urn:x","urn:p":"value"},
            {"@id":"urn:one","urn:p":"description","@graph":[
                {"@id":"urn:x","urn:p":["value","value"]},
                {"@id":"urn:two","urn:p":"nested","@graph":[
                    {"@id":"urn:x","urn:p":"value"}
                ]}
            ]}
        ]});
        let processed = process_document(&source, &context, limits, deadline()).unwrap();
        let select = |graph, subject, predicate, cap| {
            let pattern = GraphPattern {
                graph,
                subject,
                predicate,
            };
            query_graph(&processed, &context, pattern, limits, cap, deadline())
        };
        let value = "<urn:x> <urn:p> \"value\" <urn:one> .\n";
        assert_eq!(
            select(Some("urn:one"), Some("urn:x"), Some("urn:p"), value.len()).unwrap(),
            value
        );
        assert!(select(Some("urn:one"), Some("urn:x"), None, value.len() - 1).is_err());
        assert_eq!(
            select(Some("urn:two"), None, None, 1024).unwrap(),
            "<urn:x> <urn:p> \"value\" <urn:two> .\n"
        );
        assert_eq!(
            select(None, Some("urn:x"), None, 1024).unwrap(),
            "<urn:x> <urn:p> \"value\" .\n"
        );
        assert_eq!(
            select(Some("urn:one"), Some("urn:two"), None, 1024).unwrap(),
            "<urn:two> <urn:p> \"nested\" <urn:one> .\n"
        );
        assert_eq!(select(Some("urn:absent"), None, None, 1).unwrap(), "");
        assert_eq!(
            select(Some("urn:one"), None, Some("urn:absent"), 1).unwrap(),
            ""
        );
        for bad in ["", "_:blank", "relative"] {
            assert!(select(Some(bad), None, None, 1024).is_err());
            assert!(select(None, Some(bad), None, 1024).is_err());
            assert!(select(None, None, Some(bad), 1024).is_err());
        }
    }

    #[test]
    fn graph_edges_keep_reference_identity_and_literal_language_separate() {
        let (_, context, _) = fixture();
        let limits = SemanticLimits::default();
        let doc = serde_json::json!({"@id":"urn:g","urn:label":"outside","@graph":[
            {"@id":"urn:a","urn:p":[{"@id":"urn:b"},{"@id":"urn:b"},{"@value":"urn:b","@language":"en"}]}
        ]});
        let processed = process_document(&doc, &context, limits, deadline()).unwrap();
        let scope = GraphPattern {
            graph: Some("urn:g"),
            ..Default::default()
        };
        let select = |max| graph_edges(&processed, &context, scope, limits, max, deadline());
        let edges = select(4096).unwrap();
        assert_eq!(edges.len(), 2);
        assert!(
            edges
                .iter()
                .any(|e| e.object_iri.as_deref() == Some("urn:b") && e.object_term == "<urn:b>")
        );
        assert!(
            edges
                .iter()
                .any(|e| e.object_iri.is_none() && e.object_term == r#""urn:b"@en"#)
        );
        assert!(select(10).is_err());
    }

    fn graph_export(source: &Value) -> Result<String> {
        let (_, context, _) = fixture();
        let limits = SemanticLimits::default();
        let processed = process_document(source, &context, limits, deadline())?;
        export_nquads(&processed, &context, limits, 4096, deadline())
    }

    #[test]
    fn graph_scope_preserves_each_named_graph_and_root_default_graph() {
        use serde_json::json;
        let nodes = json!([
            {"@id": "urn:person", "urn:label": "default"},
            {"@id": "urn:outer", "urn:label": "outer description", "@graph": [
                {"@id": "urn:person", "urn:label": "outer"},
                {"@id": "urn:inner", "urn:label": "inner description", "@graph": [
                    {"@id": "urn:person", "urn:label": "inner"}
                ]}
            ]}
        ]);
        let expected = concat!(
            "<urn:inner> <urn:label> \"inner description\" <urn:outer> .\n",
            "<urn:outer> <urn:label> \"outer description\" .\n",
            "<urn:person> <urn:label> \"default\" .\n",
            "<urn:person> <urn:label> \"inner\" <urn:inner> .\n",
            "<urn:person> <urn:label> \"outer\" <urn:outer> .\n",
        );
        assert_eq!(graph_export(&nodes).unwrap(), expected);
        assert_eq!(graph_export(&json!({"@graph": nodes})).unwrap(), expected);
    }

    #[test]
    fn graph_scope_rejects_anonymous_embedded_graphs_without_reassigning_facts() {
        use serde_json::json;
        let anonymous = json!({"@graph": [{"@id":"urn:person","urn:label":"ambiguous"}]});
        let named = json!({"@id":"urn:outer","@graph":[anonymous]});
        for source in [
            named,
            json!([anonymous]),
            json!({"@graph": [anonymous]}),
            json!({"@id":"urn:parent","urn:property": anonymous}),
        ] {
            assert_eq!(
                graph_export(&source).unwrap_err().code,
                "NQUADS_UNSUPPORTED"
            );
        }
    }

    #[test]
    fn nquads_reject_anonymous_null_and_invalid_language_without_partial_output() {
        let (_, context, _) = fixture();
        for source in [
            serde_json::json!({"name": "anonymous"}),
            serde_json::json!({"@id": "alice", "ex:note": null}),
            serde_json::json!({"@id": "alice", "ex:note": {"@value": "x", "@language": "bad_tag"}}),
        ] {
            let processed = process_document_for_profile(
                &source,
                &context,
                SemanticLimits::default(),
                deadline(),
                ProcessingProfile::Legacy,
            )
            .unwrap();
            assert_eq!(
                export_nquads(
                    &processed,
                    &context,
                    SemanticLimits::default(),
                    4096,
                    deadline(),
                )
                .unwrap_err()
                .code,
                "NQUADS_UNSUPPORTED"
            );
        }
    }

    #[test]
    fn output_limit_and_proof_drift_fail_closed() {
        let (context_document, context, processed) = fixture();
        assert_eq!(
            export_nquads(
                &processed,
                &context,
                SemanticLimits::default(),
                1,
                deadline(),
            )
            .unwrap_err()
            .code,
            "SEMANTIC_EXPORT_LIMIT"
        );
        let encoded = export_compacted_json_ld(
            &processed,
            &context,
            &context_document,
            SemanticLimits::default(),
            4 * 1024 * 1024,
            deadline(),
        )
        .unwrap();
        assert_eq!(
            export_compacted_json_ld(
                &processed,
                &context,
                &context_document,
                SemanticLimits::default(),
                encoded.len() - 1,
                deadline(),
            )
            .unwrap_err()
            .code,
            "SEMANTIC_EXPORT_LIMIT"
        );

        let mut damaged_context = context.clone();
        damaged_context.terms.get_mut("name").unwrap().iri = "https://tampered.example/name".into();
        assert_eq!(
            export_compacted_json_ld(
                &processed,
                &damaged_context,
                &context_document,
                SemanticLimits::default(),
                4 * 1024 * 1024,
                deadline(),
            )
            .unwrap_err()
            .code,
            "SEMANTIC_EXPORT_PROOF"
        );

        let mut damaged = processed;
        damaged.dataset_digest = Digest::blake3(b"different");
        assert_eq!(
            export_nquads(
                &damaged,
                &context,
                SemanticLimits::default(),
                4096,
                deadline(),
            )
            .unwrap_err()
            .code,
            "SEMANTIC_EXPORT_PROOF"
        );
        assert_eq!(
            export_nquads(
                &damaged,
                &context,
                SemanticLimits::default(),
                4096,
                Deadline::after(Duration::ZERO),
            )
            .unwrap_err()
            .code,
            "DEADLINE_EXCEEDED"
        );
    }
}
