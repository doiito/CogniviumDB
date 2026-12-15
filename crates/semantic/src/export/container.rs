//! Encode container terms only when their expansion reproduces the entire property.
use super::*;

pub(super) fn compact(
    values: &[Value],
    definition: &TermDefinition,
    context: &ActiveContext,
    profile: ProcessingProfile,
    deadline: Deadline,
) -> Result<Option<Value>> {
    match definition.container.as_deref() {
        Some("@language") => language_map(
            values,
            super::super::direction::effective(context, Some(definition)),
            deadline,
        ),
        Some("@graph") => {
            // Check every wrapper before recursing. A fallback must not repeat
            // recursive compaction of a partially matched sequence of graphs.
            for value in values {
                deadline.check()?;
                if graph_member(value).is_none() {
                    return Ok(None);
                }
            }
            let mut members = Vec::with_capacity(values.len());
            for value in values {
                members.push(compact_value(
                    graph_member(value).expect("wrapper checked"),
                    context,
                    Some(definition),
                    profile,
                    deadline,
                )?);
            }
            Ok(Some(collapse(members)))
        }
        _ => Ok(None),
    }
}

fn graph_member(value: &Value) -> Option<&Value> {
    let graph = value
        .as_object()
        .filter(|object| object.len() == 1)?
        .get("@graph")?
        .as_array()?;
    let [member] = graph.as_slice() else {
        return None;
    };
    member
        .as_object()
        .filter(|node| !node.contains_key("@value"))?;
    Some(member)
}

fn language_map(
    values: &[Value],
    direction: Option<&str>,
    deadline: Deadline,
) -> Result<Option<Value>> {
    let mut map = Map::new();
    let mut previous = None;
    let mut group = Vec::new();
    for value in values {
        deadline.check()?;
        let Some(object) = value.as_object() else {
            return Ok(None);
        };
        let Some(text) = object.get("@value").filter(|text| text.is_string()) else {
            return Ok(None);
        };
        if object.get("@direction").and_then(Value::as_str) != direction {
            return Ok(None);
        }
        let literal_keys = 1 + usize::from(direction.is_some());
        let language = match object.get("@language") {
            None if object.len() == literal_keys => "@none",
            Some(Value::String(tag))
                if object.len() == literal_keys + 1 && valid_language_tag(tag) =>
            {
                tag
            }
            _ => return Ok(None),
        };
        if let Some(last) = previous {
            // The canonical map is written in lexical key order.
            if last > language {
                return Ok(None);
            }
            if last != language {
                map.insert(String::from(last), collapse(std::mem::take(&mut group)));
            }
        }
        previous = Some(language);
        group.push(text.clone());
    }
    if let Some(last) = previous {
        map.insert(last.into(), collapse(group));
    }
    Ok(Some(Value::Object(map)))
}
