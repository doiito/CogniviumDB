//! Check schema structure without reinterpreting JSON values used as constraints.
use super::*;
use std::fmt;

const DOCUMENT: &[&str] = &["shapes"];
const NODE: &[&str] = &[
    "shape_id",
    "target",
    "closed",
    "ignored_properties",
    "properties",
];
const PROPERTY: &[&str] = &[
    "path",
    "min_count",
    "max_count",
    "datatype",
    "node_kind",
    "min_length",
    "max_length",
    "min_inclusive",
    "max_inclusive",
    "in",
    "has_value",
    "message",
];

#[derive(Clone, Copy)]
enum Location {
    Document,
    Node(usize),
    Property(usize, usize),
}

impl fmt::Display for Location {
    fn fmt(&self, writer: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Document => writer.write_str("document"),
            Self::Node(node) => write!(writer, "shapes[{node}]"),
            Self::Property(node, property) => {
                write!(writer, "shapes[{node}].properties[{property}]")
            }
        }
    }
}

pub(super) fn validate(document: &Value, deadline: Deadline) -> Result<()> {
    fields(document, DOCUMENT, Location::Document, deadline)?;
    if let Some(nodes) = document.get("shapes").and_then(Value::as_array) {
        for (node_index, node) in nodes.iter().enumerate() {
            fields(node, NODE, Location::Node(node_index), deadline)?;
            if let Some(properties) = node.get("properties").and_then(Value::as_array) {
                for (property_index, property) in properties.iter().enumerate() {
                    fields(
                        property,
                        PROPERTY,
                        Location::Property(node_index, property_index),
                        deadline,
                    )?;
                }
            }
        }
    }
    Ok(())
}

fn fields(value: &Value, allowed: &[&str], location: Location, deadline: Deadline) -> Result<()> {
    deadline.check()?;
    if let Some(object) = value.as_object() {
        for key in object.keys() {
            deadline.check()?;
            if !allowed.contains(&key.as_str()) {
                return Err(error(
                    "UNSUPPORTED_SHAPE_FIELD",
                    format!("unsupported Shape field {key:?} at {location}"),
                ));
            }
        }
    }
    // Existing typed deserialization remains authoritative for non-object values.
    Ok(())
}

#[cfg(test)]
mod tests;
