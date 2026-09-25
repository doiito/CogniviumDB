use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ValidationError {
    #[error("request JSON exceeds the configured maximum depth")]
    Depth,
    #[error("request JSON exceeds the configured node limit")]
    Nodes,
    #[error("request JSON contains a non-object payload")]
    RequestObject,
}

pub fn validate_json(
    value: &Value,
    max_depth: usize,
    max_nodes: usize,
) -> Result<(), ValidationError> {
    let mut nodes = 0usize;
    let mut stack = vec![(value, 1usize)];
    while let Some((current, depth)) = stack.pop() {
        if depth > max_depth {
            return Err(ValidationError::Depth);
        }
        nodes = nodes.checked_add(1).ok_or(ValidationError::Nodes)?;
        if nodes > max_nodes {
            return Err(ValidationError::Nodes);
        }
        match current {
            Value::Array(items) => {
                stack.extend(items.iter().map(|item| (item, depth + 1)));
            }
            Value::Object(entries) => {
                stack.extend(entries.values().map(|item| (item, depth + 1)));
            }
            _ => {}
        }
    }
    Ok(())
}

pub fn request_object(value: Value) -> Result<Value, ValidationError> {
    if value.is_object() {
        Ok(value)
    } else {
        Err(ValidationError::RequestObject)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn iterative_validator_bounds_depth_and_nodes() {
        let value = json!({"a": [{"b": 1}, 2]});
        validate_json(&value, 4, 6).unwrap();
        assert_eq!(validate_json(&value, 3, 6), Err(ValidationError::Depth));
        assert_eq!(validate_json(&value, 4, 4), Err(ValidationError::Nodes));
    }
}
