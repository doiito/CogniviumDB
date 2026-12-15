//! Borrowed RDF predicate/value sets. The validation plan admits their complete scratch space.
use std::{
    collections::{HashSet, btree_map},
    hash::{Hash, Hasher},
    mem::size_of,
};

use super::*;
use crate::shape_values::literal_type;

#[derive(Default)]
pub(super) struct RdfProperties<'a> {
    properties: BTreeMap<&'a str, Values<'a>>,
}

#[derive(Default)]
pub(super) struct Values<'a> {
    ordered: Vec<ShapeValue<'a>>,
    seen: HashSet<Term<'a>>,
}

#[derive(Hash, PartialEq, Eq)]
enum Term<'a> {
    Iri(&'a str),
    Blank(&'a str),
    Literal {
        scalar: &'a Value,
        datatype: Option<&'a str>,
        language: Option<Language<'a>>,
        direction: Option<&'a Value>,
    },
    Raw(&'a Value),
}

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

impl<'a> Term<'a> {
    fn new(raw: &'a Value, value: ShapeValue<'a>) -> Self {
        match value {
            ShapeValue::Iri(id) => Self::Iri(id),
            ShapeValue::Blank(id) => Self::Blank(id),
            ShapeValue::Literal { scalar, source } => {
                let datatype = literal_type(source, scalar);
                let language = source.get("@language");
                if (source.get("@type").is_some() && datatype.is_none())
                    || language.is_some_and(|value| !value.is_string())
                {
                    return Self::Raw(raw);
                }
                Self::Literal {
                    scalar,
                    datatype,
                    language: language.and_then(Value::as_str).map(Language),
                    direction: source.get("@direction"),
                }
            }
            ShapeValue::Json(_) | ShapeValue::Other => Self::Raw(raw),
        }
    }
}

impl<'a> RdfProperties<'a> {
    pub(super) fn new(object: &'a Map<String, Value>, deadline: Deadline) -> Result<Self> {
        let mut result = Self::default();
        visit_values(object, deadline, |predicate, raw_value, value| {
            let values = result.properties.entry(predicate).or_default();
            if values.seen.insert(Term::new(raw_value, value)) {
                values.ordered.push(value);
            }
            Ok(())
        })?;
        Ok(result)
    }

    pub(super) fn get(&self, predicate: &str) -> &[ShapeValue<'a>] {
        self.properties
            .get(predicate)
            .map_or(&[], |values| values.ordered.as_slice())
    }

    pub(super) fn keys(&self) -> PropertyKeys<'_> {
        PropertyKeys::Rdf(self.properties.keys())
    }
}

pub(super) fn predicate_name(key: &str) -> &str {
    if key == "@type" { RDF_TYPE } else { key }
}

pub(super) enum PropertyKeys<'a> {
    Json(serde_json::map::Keys<'a>),
    Rdf(btree_map::Keys<'a, &'a str, Values<'a>>),
    Canonical(btree_map::Keys<'a, &'a str, shape_terms::Values<'a>>),
}

impl<'a> Iterator for PropertyKeys<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Json(keys) => keys.next().map(String::as_str),
            Self::Rdf(keys) => keys.next().copied(),
            Self::Canonical(keys) => keys.next().copied(),
        }
    }
}

pub(super) fn scratch_bytes(node: &Value, deadline: Deadline) -> Result<usize> {
    let object = node
        .as_object()
        .ok_or_else(|| error("INVALID_FOCUS_NODE", "focus node must be an object"))?;
    // Include both old and new buffers during growth: Vec needs at most 3*n
    // slots and hash tables <4*n buckets plus control bytes. The per-property
    // reserve covers minimum allocations, tree nodes and container headers.
    // Terms and values contain only borrows.
    let value_bytes = size_of::<ShapeValue<'_>>()
        .checked_mul(3)
        .and_then(|bytes| {
            (size_of::<Term<'_>>() + 16)
                .checked_mul(4)
                .and_then(|table| bytes.checked_add(table))
        })
        .ok_or_else(scratch_overflow)?;
    let mut total = 0_usize;
    for (key, values) in object {
        deadline.check()?;
        if matches!(key.as_str(), "@id" | "@graph") {
            continue;
        }
        let count = values.as_array().map_or(1, Vec::len);
        total = count
            .checked_mul(value_bytes)
            .and_then(|bytes| bytes.checked_add(2048))
            .and_then(|bytes| bytes.checked_add(total))
            .ok_or_else(scratch_overflow)?;
    }
    Ok(total)
}

fn scratch_overflow() -> StableError {
    error("SHAPE_MEMORY_PLAN", "Shape RDF property scratch overflows")
}

#[cfg(test)]
mod tests;

pub(super) fn visit_values<'a>(
    object: &'a Map<String, Value>,
    deadline: Deadline,
    mut visit: impl FnMut(&'a str, &'a Value, ShapeValue<'a>) -> Result<()>,
) -> Result<()> {
    for (key, raw) in object {
        deadline.check()?;
        let predicate = match key.as_str() {
            "@id" | "@graph" => continue,
            "@type" => predicate_name(key),
            keyword if keyword.starts_with('@') => {
                return Err(error(
                    "INVALID_FOCUS_NODE",
                    "unsupported JSON-LD keyword in Shape focus node",
                ));
            }
            predicate => predicate,
        };
        let values = raw
            .as_array()
            .map_or(std::slice::from_ref(raw), Vec::as_slice);
        for raw_value in values {
            deadline.check()?;
            if raw_value.is_null() {
                continue;
            }
            let value = if key == "@type" {
                let id = raw_value
                    .as_str()
                    .filter(|id| valid_named_iri(id))
                    .ok_or_else(|| {
                        error("INVALID_FOCUS_NODE", "Shape @type must contain named IRIs")
                    })?;
                ShapeValue::Iri(id)
            } else {
                ShapeValue::new(raw_value, ShapeInput::Expanded)
            };
            visit(predicate, raw_value, value)?;
        }
    }
    Ok(())
}
