use super::*;

/// Durable ShapeSet compiler identity. Historical registrations retain their semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShapeProfile {
    Legacy,
    ExpandedValues,
    StrictFields,
    RdfProperties,
    RdfTerms,
}

impl ShapeProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "cognivium-shape-core-1",
            Self::ExpandedValues => "cognivium-shape-core-2",
            Self::StrictFields => "cognivium-shape-core-3",
            Self::RdfProperties => "cognivium-shape-core-4",
            Self::RdfTerms => "cognivium-shape-core-5",
        }
    }

    pub fn parse(profile: &str) -> Result<Self> {
        match profile {
            "cognivium-shape-core-1" => Ok(Self::Legacy),
            "cognivium-shape-core-2" => Ok(Self::ExpandedValues),
            "cognivium-shape-core-3" => Ok(Self::StrictFields),
            "cognivium-shape-core-4" => Ok(Self::RdfProperties),
            "cognivium-shape-core-5" => Ok(Self::RdfTerms),
            _ => Err(error(
                "UNSUPPORTED_SHAPE_PROFILE",
                "unknown ShapeSet compiler profile",
            )),
        }
    }
}

pub fn compile_shapes(document: &Value, limits: SemanticLimits) -> Result<CompiledShapeSet> {
    compile_shapes_for_profile(document, limits, ShapeProfile::RdfTerms)
}

pub fn compile_shapes_for_profile(
    document: &Value,
    limits: SemanticLimits,
    profile: ShapeProfile,
) -> Result<CompiledShapeSet> {
    compile_shapes_at_deadline(document, limits, Deadline::unbounded(), profile)
}

pub(super) fn compile_shapes_at_deadline(
    document: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    profile: ShapeProfile,
) -> Result<CompiledShapeSet> {
    deadline.check()?;
    validate_limits(document, limits)?;
    deadline.check()?;
    if matches!(
        profile,
        ShapeProfile::StrictFields | ShapeProfile::RdfProperties | ShapeProfile::RdfTerms
    ) {
        shape_schema::validate(document, deadline)?;
    }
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
        deadline.check()?;
        shape
            .properties
            .sort_by(|left, right| left.path.cmp(&right.path));
        validate_shape(shape)?;
        if profile == ShapeProfile::RdfTerms {
            shape_terms::validate_constraints(shape, deadline)?;
        }
        if !ids.insert(&shape.shape_id) {
            return Err(error("INVALID_SHAPE", "shape IDs must be unique"));
        }
    }
    deadline.check()?;
    let normalized = serde_json::json!({"shapes": &shapes});
    let canonical_document = canonical_json(&normalized, limits)?;
    deadline.check()?;
    Ok(CompiledShapeSet {
        profile: profile.as_str().into(),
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
    validate_node_with_input(shapes, target, node, limits, deadline, ShapeInput::Json)
}

/// Validate expanded JSON-LD values under the durable ShapeSet profile.
pub fn validate_semantic_node(
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    node: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
) -> Result<ValidationReport> {
    validate_node_with_input(
        shapes,
        target,
        node,
        limits,
        deadline,
        ShapeInput::for_semantic(shapes)?,
    )
}

fn validate_node_with_input(
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    node: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    input: ShapeInput,
) -> Result<ValidationReport> {
    let mut report = ValidationReport {
        conforms: true,
        checked_values: 0,
        violations: Vec::new(),
    };
    report.checked_values = visit_node_violations(
        shapes,
        target,
        node,
        limits,
        deadline,
        input,
        &mut |shape, path, constraint, message| {
            push_violation(&mut report.violations, shape, path, constraint, message);
        },
    )?;
    report.conforms = report.violations.is_empty();
    Ok(report)
}

pub(super) fn visit_node_violations(
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    node: &Value,
    limits: SemanticLimits,
    deadline: Deadline,
    input: ShapeInput,
    violation: &mut impl FnMut(&NodeShape, &str, &str, &str),
) -> Result<usize> {
    validate_limits(node, limits)?;
    let object = node
        .as_object()
        .ok_or_else(|| error("INVALID_FOCUS_NODE", "focus node must be an object"))?;
    let properties = if input == ShapeInput::RdfProperties
        && shapes.shapes.iter().any(|shape| shape.target == target)
    {
        Some(shape_properties::RdfProperties::new(object, deadline)?)
    } else {
        None
    };
    let terms = if input == ShapeInput::RdfTerms
        && shapes.shapes.iter().any(|shape| shape.target == target)
    {
        Some(shape_terms::RdfProperties::new(object, deadline)?)
    } else {
        None
    };
    let mut checked_values = 0_usize;
    for shape in shapes.shapes.iter().filter(|shape| shape.target == target) {
        deadline.check()?;
        if shape.closed {
            let allowed: BTreeSet<_> = shape
                .properties
                .iter()
                .map(|property| property.path.as_str())
                .chain(shape.ignored_properties.iter().map(|key| {
                    if matches!(input, ShapeInput::RdfProperties | ShapeInput::RdfTerms) {
                        shape_properties::predicate_name(key)
                    } else {
                        key.as_str()
                    }
                }))
                .collect();
            let keys = match (&properties, &terms) {
                (_, Some(terms)) => shape_properties::PropertyKeys::Canonical(terms.keys()),
                (Some(properties), _) => properties.keys(),
                _ => shape_properties::PropertyKeys::Json(object.keys()),
            };
            for key in keys.filter(|key| !allowed.contains(key)) {
                deadline.check()?;
                violation(
                    shape,
                    key,
                    "closed",
                    "property is not allowed by the closed shape",
                );
            }
        }
        for property in &shape.properties {
            deadline.check()?;
            let values = match (&properties, &terms) {
                (_, Some(terms)) => terms
                    .get(&property.path)
                    .map_or(PropertyValues::Empty, PropertyValues::Canonical),
                (Some(properties), _) => PropertyValues::Rdf(properties.get(&property.path)),
                _ => PropertyValues::new(object.get(&property.path)),
            };
            checked_values = checked_values
                .checked_add(values.checked_len())
                .ok_or_else(|| error("SHAPE_LIMIT", "checked value count overflow"))?;
            if checked_values > limits.max_values {
                return Err(error("SHAPE_LIMIT", "checked value budget exceeded"));
            }
            visit_property_violations(shape, property, values, input, deadline, violation)?;
        }
    }
    Ok(checked_values)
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
            || (property.path.contains('.') && !valid_named_iri(&property.path))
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

#[derive(Clone, Copy)]
enum PropertyValues<'a> {
    Empty,
    One(&'a Value),
    Many(&'a [Value]),
    Rdf(&'a [ShapeValue<'a>]),
    Canonical(&'a shape_terms::Values<'a>),
}

impl<'a> PropertyValues<'a> {
    fn new(value: Option<&'a Value>) -> Self {
        match value {
            None | Some(Value::Null) => Self::Empty,
            Some(Value::Array(values)) => Self::Many(values),
            Some(value) => Self::One(value),
        }
    }

    fn len(self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(values) => values.len(),
            Self::Rdf(values) => values.len(),
            Self::Canonical(values) => values.len(),
        }
    }

    fn checked_len(self) -> usize {
        match self {
            Self::Canonical(values) => values.ordered.len(),
            _ => self.len(),
        }
    }

    fn contains(self, expected: &Value, input: ShapeInput, deadline: Deadline) -> Result<bool> {
        Ok(match self {
            Self::Empty => false,
            Self::One(value) => ShapeValue::new(value, input).equals(expected),
            Self::Many(values) => values
                .iter()
                .any(|value| ShapeValue::new(value, input).equals(expected)),
            Self::Rdf(values) => {
                for value in values {
                    deadline.check()?;
                    if value.equals(expected) {
                        return Ok(true);
                    }
                }
                false
            }
            Self::Canonical(values) => return values.contains(expected, deadline),
        })
    }

    fn visit(
        self,
        input: ShapeInput,
        deadline: Deadline,
        mut visit: impl FnMut(ShapeValue<'a>),
    ) -> Result<()> {
        match self {
            Self::Empty => {}
            Self::One(value) => {
                visit(ShapeValue::new(value, input));
            }
            Self::Many(values) => {
                for value in values {
                    visit(ShapeValue::new(value, input));
                }
            }
            Self::Rdf(values) => {
                for value in values {
                    deadline.check()?;
                    visit(*value);
                }
            }
            Self::Canonical(values) => {
                for value in &values.ordered {
                    deadline.check()?;
                    visit(*value);
                }
            }
        }
        Ok(())
    }
}

fn visit_property_violations(
    shape: &NodeShape,
    property: &PropertyShape,
    values: PropertyValues<'_>,
    input: ShapeInput,
    deadline: Deadline,
    violation: &mut impl FnMut(&NodeShape, &str, &str, &str),
) -> Result<()> {
    if property.min_count.is_some_and(|min| values.len() < min) {
        property_violation(shape, property, "min_count", "too few values", violation);
    }
    if property.max_count.is_some_and(|max| values.len() > max) {
        property_violation(shape, property, "max_count", "too many values", violation);
    }
    values.visit(input, deadline, |value| {
        if property
            .datatype
            .is_some_and(|datatype| !value.matches_datatype(datatype))
        {
            property_violation(
                shape,
                property,
                "datatype",
                "value has wrong datatype",
                violation,
            );
        }
        if property
            .node_kind
            .is_some_and(|kind| !value.matches_node_kind(kind))
        {
            property_violation(
                shape,
                property,
                "node_kind",
                "value has wrong node kind",
                violation,
            );
        }
        if property
            .min_length
            .is_some_and(|min| value.as_str().is_none_or(|text| text.chars().count() < min))
        {
            property_violation(
                shape,
                property,
                "min_length",
                "string is too short",
                violation,
            );
        }
        if property
            .max_length
            .is_some_and(|max| value.as_str().is_none_or(|text| text.chars().count() > max))
        {
            property_violation(
                shape,
                property,
                "max_length",
                "string is too long",
                violation,
            );
        }
        if property
            .min_inclusive
            .is_some_and(|min| value.as_f64().is_none_or(|number| number < min))
        {
            property_violation(
                shape,
                property,
                "min_inclusive",
                "number is below minimum",
                violation,
            );
        }
        if property
            .max_inclusive
            .is_some_and(|max| value.as_f64().is_none_or(|number| number > max))
        {
            property_violation(
                shape,
                property,
                "max_inclusive",
                "number is above maximum",
                violation,
            );
        }
        if input != ShapeInput::RdfTerms
            && !property.allowed_values.is_empty()
            && !property
                .allowed_values
                .iter()
                .any(|expected| value.equals(expected))
        {
            property_violation(
                shape,
                property,
                "in",
                "value is not in the allowed set",
                violation,
            );
        }
    })?;
    if let PropertyValues::Canonical(values) = values
        && !property.allowed_values.is_empty()
        && !values.all_allowed(&property.allowed_values, deadline)?
    {
        property_violation(
            shape,
            property,
            "in",
            "value is not in the allowed set",
            violation,
        );
    }
    if let Some(required) = &property.has_value
        && !values.contains(required, input, deadline)?
    {
        property_violation(
            shape,
            property,
            "has_value",
            "required value is missing",
            violation,
        );
    }
    Ok(())
}

pub(super) fn matches_datatype(value: &Value, datatype: ValueDatatype) -> bool {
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

pub(super) fn matches_node_kind(value: &Value, kind: NodeKind) -> bool {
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

fn property_violation(
    shape: &NodeShape,
    property: &PropertyShape,
    constraint: &str,
    fallback: &str,
    violation: &mut impl FnMut(&NodeShape, &str, &str, &str),
) {
    violation(
        shape,
        &property.path,
        constraint,
        property.message.as_deref().unwrap_or(fallback),
    );
}

fn push_violation(
    violations: &mut Vec<ValidationViolation>,
    shape: &NodeShape,
    path: &str,
    constraint: &str,
    message: &str,
) {
    violations.push(ValidationViolation {
        shape_id: shape.shape_id.clone(),
        path: path.into(),
        constraint: constraint.into(),
        severity: "violation".into(),
        message: message.into(),
    });
}

#[cfg(test)]
mod tests;
