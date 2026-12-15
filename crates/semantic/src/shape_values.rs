//! Borrowed Shape values keep literal and node identities without copying the document.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShapeInput {
    Json,
    Expanded,
    RdfProperties,
    RdfTerms,
}

impl ShapeInput {
    pub(super) fn for_semantic(shapes: &CompiledShapeSet) -> Result<Self> {
        Ok(match ShapeProfile::parse(&shapes.profile)? {
            ShapeProfile::Legacy => Self::Json,
            ShapeProfile::ExpandedValues | ShapeProfile::StrictFields => Self::Expanded,
            ShapeProfile::RdfProperties => Self::RdfProperties,
            ShapeProfile::RdfTerms => Self::RdfTerms,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) enum ShapeValue<'a> {
    Json(&'a Value),
    Literal {
        scalar: &'a Value,
        source: &'a Value,
    },
    Iri(&'a str),
    Blank(&'a str),
    Other,
}

impl<'a> ShapeValue<'a> {
    pub(super) fn new(value: &'a Value, input: ShapeInput) -> Self {
        if input == ShapeInput::Json {
            return Self::Json(value);
        }
        if value.is_string() || value.is_number() || value.is_boolean() {
            return Self::Literal {
                scalar: value,
                source: value,
            };
        }
        if let Some(scalar) = value.get("@value") {
            if (scalar.is_string() || scalar.is_number() || scalar.is_boolean())
                && value.as_object().is_some_and(|object| {
                    object.keys().all(|key| {
                        matches!(
                            key.as_str(),
                            "@value" | "@type" | "@language" | "@direction"
                        )
                    })
                })
            {
                return Self::Literal {
                    scalar,
                    source: value,
                };
            }
            return Self::Other;
        }
        if let Some(id) = value.get("@id").and_then(Value::as_str) {
            if id.starts_with("_:") && id.len() > 2 {
                return Self::Blank(id);
            }
            if valid_named_iri(id) {
                return Self::Iri(id);
            }
        }
        Self::Other
    }

    pub(super) fn as_str(self) -> Option<&'a str> {
        match self {
            Self::Json(value) | Self::Literal { scalar: value, .. } => value.as_str(),
            Self::Iri(id) => Some(id),
            Self::Blank(_) | Self::Other => None,
        }
    }

    pub(super) fn as_f64(self) -> Option<f64> {
        match self {
            Self::Json(value) | Self::Literal { scalar: value, .. } => value.as_f64(),
            _ => None,
        }
    }

    pub(super) fn matches_datatype(self, datatype: ValueDatatype) -> bool {
        match self {
            Self::Json(value) => matches_datatype(value, datatype),
            Self::Literal { scalar, .. } => {
                datatype != ValueDatatype::Iri && matches_datatype(scalar, datatype)
            }
            Self::Iri(_) => datatype == ValueDatatype::Iri,
            _ => false,
        }
    }

    pub(super) fn matches_node_kind(self, kind: NodeKind) -> bool {
        match self {
            Self::Json(value) => matches_node_kind(value, kind),
            Self::Literal { .. } => matches!(kind, NodeKind::Literal | NodeKind::IriOrLiteral),
            Self::Iri(_) => matches!(kind, NodeKind::Iri | NodeKind::IriOrLiteral),
            Self::Blank(_) | Self::Other => false,
        }
    }

    pub(super) fn equals(self, expected: &Value) -> bool {
        if let ShapeValue::Json(value) = self {
            return value == expected;
        }
        match (self, ShapeValue::new(expected, ShapeInput::Expanded)) {
            (
                ShapeValue::Literal {
                    scalar: a,
                    source: am,
                },
                ShapeValue::Literal {
                    scalar: b,
                    source: bm,
                },
            ) => {
                a == b
                    && literal_type(am, a) == literal_type(bm, b)
                    && language_equal(am.get("@language"), bm.get("@language"))
                    && am.get("@direction") == bm.get("@direction")
            }
            (ShapeValue::Iri(a), ShapeValue::Iri(b))
            | (ShapeValue::Blank(a), ShapeValue::Blank(b)) => a == b,
            _ => false,
        }
    }
}

pub(super) fn literal_type<'a>(source: &'a Value, scalar: &Value) -> Option<&'a str> {
    if let Some(ty) = source.get("@type") {
        return ty
            .as_str()
            .or_else(|| ty.as_array().filter(|v| v.len() == 1)?.first()?.as_str());
    }
    Some(if source.get("@language").is_some() {
        "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString"
    } else if scalar.is_string() {
        "http://www.w3.org/2001/XMLSchema#string"
    } else if scalar.is_boolean() {
        "http://www.w3.org/2001/XMLSchema#boolean"
    } else if scalar.as_i64().is_some() || scalar.as_u64().is_some() {
        "http://www.w3.org/2001/XMLSchema#integer"
    } else {
        "http://www.w3.org/2001/XMLSchema#double"
    })
}

fn language_equal(a: Option<&Value>, b: Option<&Value>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(Value::String(a)), Some(Value::String(b))) => a.eq_ignore_ascii_case(b),
        _ => false,
    }
}
