//! Canonical item sets and source-representation checks have separate counts.
use super::*;
use crate::rdf_literal::Term;
use std::{
    collections::{HashSet, btree_map},
    mem::size_of,
};

#[derive(Default)]
pub(super) struct RdfProperties<'a> {
    properties: BTreeMap<&'a str, Values<'a>>,
}
#[derive(Default)]
pub(super) struct Values<'a> {
    pub(super) ordered: Vec<ShapeValue<'a>>,
    seen: HashSet<Term<'a>>,
}
impl<'a> Values<'a> {
    pub(super) fn len(&self) -> usize {
        self.seen.len()
    }
    pub(super) fn contains(&self, expected: &Value, deadline: Deadline) -> Result<bool> {
        deadline.check()?;
        Ok(self.seen.contains(&Term::value(expected)?))
    }
    pub(super) fn all_allowed(&self, expected: &[Value], deadline: Deadline) -> Result<bool> {
        let mut allowed = HashSet::new();
        for value in expected {
            deadline.check()?;
            allowed.insert(Term::value(value)?);
        }
        for value in &self.seen {
            deadline.check()?;
            if !allowed.contains(value) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}
impl<'a> RdfProperties<'a> {
    pub(super) fn new(object: &'a Map<String, Value>, deadline: Deadline) -> Result<Self> {
        let mut result = Self::default();
        shape_properties::visit_values(object, deadline, |predicate, _, value| {
            let term = Term::new(value)?;
            let values = result.properties.entry(predicate).or_default();
            values.seen.insert(term);
            values.ordered.push(value);
            Ok(())
        })?;
        Ok(result)
    }
    pub(super) fn get(&self, key: &str) -> Option<&Values<'a>> {
        self.properties.get(key)
    }
    pub(super) fn keys(&self) -> btree_map::Keys<'_, &'a str, Values<'a>> {
        self.properties.keys()
    }
}

pub(super) fn validate_constraints(shape: &NodeShape, deadline: Deadline) -> Result<()> {
    if shape.target != ShapeTarget::Observation {
        return Ok(());
    }
    for property in &shape.properties {
        for value in property
            .allowed_values
            .iter()
            .chain(property.has_value.iter())
        {
            deadline.check()?;
            Term::value(value)?;
        }
    }
    Ok(())
}

pub(super) fn scratch_bytes(
    node: &Value,
    shapes: &CompiledShapeSet,
    target: ShapeTarget,
    deadline: Deadline,
) -> Result<usize> {
    let object = node
        .as_object()
        .ok_or_else(|| error("INVALID_FOCUS_NODE", "focus node must be an object"))?;
    let per_value = size_of::<ShapeValue<'_>>()
        .checked_mul(3)
        .and_then(|bytes| {
            (size_of::<Term<'_>>() + 16)
                .checked_mul(4)
                .and_then(|table| bytes.checked_add(table))
        })
        .ok_or_else(overflow)?;
    let mut bytes = 0usize;
    for (key, values) in object {
        deadline.check()?;
        if matches!(key.as_str(), "@id" | "@graph") {
            continue;
        }
        bytes = values
            .as_array()
            .map_or(1, Vec::len)
            .checked_mul(per_value)
            .and_then(|n| n.checked_add(2048))
            .and_then(|n| n.checked_add(bytes))
            .ok_or_else(overflow)?;
    }
    let mut maximum_allowed = 0;
    for shape in &shapes.shapes {
        deadline.check()?;
        if shape.target == target {
            for property in &shape.properties {
                deadline.check()?;
                maximum_allowed = maximum_allowed.max(property.allowed_values.len());
            }
        }
    }
    if maximum_allowed > 0 {
        let allowed = maximum_allowed
            .checked_mul(4)
            .and_then(|n| n.checked_mul(size_of::<Term<'_>>() + 16))
            .and_then(|n| n.checked_add(2048))
            .ok_or_else(overflow)?;
        bytes = bytes.checked_add(allowed).ok_or_else(overflow)?;
    }
    Ok(bytes)
}
fn overflow() -> StableError {
    error("SHAPE_MEMORY_PLAN", "canonical RDF item scratch overflows")
}

#[cfg(test)]
mod tests;
