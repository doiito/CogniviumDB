//! Narrow, feature-gated entry points for external coverage-guided fuzz targets.

use serde_json::Value;

use crate::framing::LineLengthGuard;
use crate::validation::{ValidationError, request_object, validate_json};

const MAXIMUM_FUZZ_BYTES: usize = 64 * 1024;
const MAXIMUM_LINE_LIMIT: usize = 4 * 1024;
const MAXIMUM_JSON_DEPTH: usize = 128;
const MAXIMUM_JSON_NODES: usize = 4 * 1024;

/// Exercises the production line-length state machine against a chunk-independent oracle.
pub fn exercise_framing(data: &[u8]) {
    if data.len() < 2 || data.len() > MAXIMUM_FUZZ_BYTES {
        return;
    }
    let limit = usize::from(u16::from_le_bytes([data[0], data[1]])) % MAXIMUM_LINE_LIMIT + 1;
    let payload = &data[2..];
    let expected = maximum_line_bytes(payload) <= limit;
    let widths = [1, 2, 7, 31, payload.len().max(1)];
    for width in widths {
        let mut guard = LineLengthGuard::new(limit);
        let accepted = payload
            .chunks(width)
            .try_for_each(|chunk| guard.observe(chunk))
            .is_ok();
        assert_eq!(accepted, expected);
    }
}

/// Exercises the production JSON shape validator against exact independent boundaries.
pub fn exercise_json_validation(data: &[u8]) {
    if data.len() > MAXIMUM_FUZZ_BYTES {
        return;
    }
    let Ok(value) = serde_json::from_slice::<Value>(data) else {
        return;
    };
    let (actual_depth, actual_nodes) = json_shape(&value);
    let selector = data.iter().fold(0usize, |state, byte| {
        state.rotate_left(5) ^ usize::from(*byte)
    });
    let maximum_depth = selector % MAXIMUM_JSON_DEPTH + 1;
    let maximum_nodes = selector.rotate_left(11) % MAXIMUM_JSON_NODES + 1;
    // Exercise predecode before the Value-based oracle: duplicates may have
    // already been erased by that oracle, so only acceptance implies shape.
    if crate::json_frame::validate_fuzz_frame(data, maximum_depth, maximum_nodes) {
        assert!(actual_depth <= maximum_depth && actual_nodes <= maximum_nodes);
    }
    match validate_json(&value, maximum_depth, maximum_nodes) {
        Ok(()) => {
            assert!(actual_depth <= maximum_depth);
            assert!(actual_nodes <= maximum_nodes);
        }
        Err(ValidationError::Depth) => assert!(actual_depth > maximum_depth),
        Err(ValidationError::Nodes) => assert!(actual_nodes > maximum_nodes),
        Err(ValidationError::RequestObject) => unreachable!(),
    }

    validate_json(&value, actual_depth, actual_nodes).unwrap();
    if actual_depth > 1 {
        assert_eq!(
            validate_json(&value, actual_depth - 1, actual_nodes),
            Err(ValidationError::Depth)
        );
    }
    if actual_nodes > 1 {
        assert_eq!(
            validate_json(&value, actual_depth, actual_nodes - 1),
            Err(ValidationError::Nodes)
        );
    }
    let is_object = value.is_object();
    assert_eq!(request_object(value).is_ok(), is_object);
}

fn maximum_line_bytes(bytes: &[u8]) -> usize {
    let mut current = 0usize;
    let mut maximum = 0usize;
    for byte in bytes {
        if *byte == b'\n' {
            current = 0;
        } else {
            current += 1;
            maximum = maximum.max(current);
        }
    }
    maximum
}

fn json_shape(value: &Value) -> (usize, usize) {
    let mut maximum_depth = 0usize;
    let mut nodes = 0usize;
    let mut stack = vec![(value, 1usize)];
    while let Some((current, depth)) = stack.pop() {
        maximum_depth = maximum_depth.max(depth);
        nodes = nodes.checked_add(1).expect("bounded fuzz value node count");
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
    (maximum_depth, nodes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fuzz_harnesses_accept_seed_shapes() {
        exercise_framing(b"\x03\0abcd\nabcde");
        for input in [
            br#"{}"#.as_slice(),
            br#"{"a":[1,2,{"b":true}]}"#.as_slice(),
            br#"not-json"#.as_slice(),
        ] {
            exercise_json_validation(input);
        }
    }
}
