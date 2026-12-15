//! RDF term identity uses the same lexical conversion as N-Quads.
use std::hash::{Hash, Hasher};

use super::*;
use crate::export::numeric::{NumericLexical, lexical_inline};
use crate::export::valid_language_tag;

const XSD_STRING: &str = "http://www.w3.org/2001/XMLSchema#string";
const XSD_BOOLEAN: &str = "http://www.w3.org/2001/XMLSchema#boolean";
const LANG_STRING: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString";
const I18N: &str = "https://www.w3.org/ns/i18n#";

#[derive(Clone, Copy)]
enum Lexical<'a> {
    Borrowed(&'a str),
    Numeric(NumericLexical),
}

impl Lexical<'_> {
    fn text(&self) -> &str {
        match self {
            Self::Borrowed(text) => text,
            Self::Numeric(text) => text.as_str(),
        }
    }
}
impl PartialEq for Lexical<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.text() == other.text()
    }
}
impl Eq for Lexical<'_> {}
impl Hash for Lexical<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.text().hash(state);
    }
}

#[derive(Clone, Copy)]
struct Language<'a>(&'a str);
impl PartialEq for Language<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(other.0)
    }
}
impl Eq for Language<'_> {}
impl Hash for Language<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for byte in self.0.bytes() {
            byte.to_ascii_lowercase().hash(state);
        }
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum Direction {
    Ltr,
    Rtl,
}
impl Direction {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "ltr" => Some(Self::Ltr),
            "rtl" => Some(Self::Rtl),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum Datatype<'a> {
    Iri(&'a str),
    Directional(Language<'a>, Direction),
}
impl<'a> Datatype<'a> {
    fn iri(iri: &'a str) -> Self {
        if let Some((language, direction)) = iri.strip_prefix(I18N).and_then(|s| s.rsplit_once('_'))
            && !language.bytes().any(|byte| byte.is_ascii_uppercase())
            && (language.is_empty() || valid_language_tag(language))
            && let Some(direction) = Direction::parse(direction)
        {
            return Self::Directional(Language(language), direction);
        }
        Self::Iri(iri)
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub(super) struct Literal<'a> {
    lexical: Lexical<'a>,
    datatype: Datatype<'a>,
    language: Option<Language<'a>>,
}

impl<'a> Literal<'a> {
    fn new(scalar: &'a Value, source: &'a Value) -> Result<Self> {
        let datatype =
            crate::export::optional_type(source.get("@type")).map_err(|_| unsupported())?;
        if datatype.is_some_and(|value| !valid_named_iri(value)) {
            return Err(unsupported());
        }
        let language = source
            .get("@language")
            .map(|value| {
                value
                    .as_str()
                    .filter(|value| valid_language_tag(value))
                    .ok_or_else(unsupported)
            })
            .transpose()?;
        if language.is_some() && (datatype.is_some() || !scalar.is_string()) {
            return Err(unsupported());
        }
        let (lexical, implicit) = match scalar {
            Value::String(value) => (Lexical::Borrowed(value), None),
            Value::Bool(value) => (
                Lexical::Borrowed(if *value { "true" } else { "false" }),
                Some(XSD_BOOLEAN),
            ),
            Value::Number(value) => {
                let (lexical, datatype) =
                    lexical_inline(value, datatype).map_err(|_| unsupported())?;
                (Lexical::Numeric(lexical), Some(datatype))
            }
            _ => return Err(unsupported()),
        };
        if let Some(direction) = source.get("@direction") {
            let direction = direction
                .as_str()
                .and_then(Direction::parse)
                .ok_or_else(unsupported)?;
            if datatype.is_some() || !scalar.is_string() {
                return Err(unsupported());
            }
            return Ok(Self {
                lexical,
                datatype: Datatype::Directional(Language(language.unwrap_or_default()), direction),
                language: None,
            });
        }
        Ok(Self {
            lexical,
            datatype: Datatype::iri(datatype.or(implicit).unwrap_or(if language.is_some() {
                LANG_STRING
            } else {
                XSD_STRING
            })),
            language: language.map(Language),
        })
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub(super) enum Term<'a> {
    Iri(&'a str),
    Blank(&'a str),
    Literal(Literal<'a>),
}
impl<'a> Term<'a> {
    pub(super) fn value(value: &'a Value) -> Result<Self> {
        Self::new(ShapeValue::new(value, ShapeInput::Expanded))
    }
    pub(super) fn new(value: ShapeValue<'a>) -> Result<Self> {
        match value {
            ShapeValue::Iri(iri) => Ok(Self::Iri(iri)),
            ShapeValue::Blank(id) => Ok(Self::Blank(id)),
            ShapeValue::Literal { scalar, source } => {
                Literal::new(scalar, source).map(Self::Literal)
            }
            ShapeValue::Json(_) | ShapeValue::Other => Err(unsupported()),
        }
    }
}

fn unsupported() -> StableError {
    error("SHAPE_RDF_TERM", "value is not a supported RDF term")
}
