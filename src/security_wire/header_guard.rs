//! Zero-allocation lexical boundaries for the subsequent Serde header pass.
//! This does not replace JSON syntax/UTF-8 validation. Only envelope/op member
//! names and op.type are bounded; document and business strings remain untouched.
use super::*;
const MAXIMUM_DEPTH: usize = 128;
const MAXIMUM_HEADER_TOKEN: usize = 2 + 6 * 128;

pub(super) fn check(raw: &[u8]) -> Result<()> {
    let mut i = 0;
    let mut depth = 0_usize;
    let mut previous = 0_u8;
    let mut root_operation = false;
    let mut in_operation = false;
    let mut operation_type = false;
    while i < raw.len() {
        let byte = raw[i];
        match byte {
            b' ' | b'\t' | b'\r' | b'\n' => {
                i += 1;
                continue;
            }
            b'"' => {
                let start = i;
                i += 1;
                loop {
                    let byte = *raw.get(i).ok_or_else(invalid)?;
                    i += 1;
                    if byte == b'"' {
                        break;
                    }
                    if byte == b'\\' {
                        if i == raw.len() {
                            return Err(invalid());
                        }
                        i += 1;
                    }
                }
                let token = &raw[start..i];
                if depth == 1 && matches!(previous, b'{' | b',') {
                    if token.len() > MAXIMUM_HEADER_TOKEN {
                        return Err(invalid());
                    }
                    root_operation = ascii_name(token, b"operation");
                } else if depth == 2 && in_operation {
                    if matches!(previous, b'{' | b',') {
                        if token.len() > MAXIMUM_HEADER_TOKEN {
                            return Err(invalid());
                        }
                        operation_type = ascii_name(token, b"type");
                    } else if previous == b':'
                        && operation_type
                        && token.len() > MAXIMUM_HEADER_TOKEN
                    {
                        return Err(invalid());
                    }
                }
                previous = b'"';
                continue;
            }
            b'{' | b'[' => {
                if depth == 1 && previous == b':' && root_operation && byte == b'{' {
                    in_operation = true;
                    operation_type = false;
                }
                depth = depth.checked_add(1).ok_or_else(invalid)?;
                if depth > MAXIMUM_DEPTH {
                    return Err(invalid());
                }
            }
            b'}' | b']' => {
                if depth == 2 && in_operation {
                    in_operation = false;
                    operation_type = false;
                }
                depth = depth.checked_sub(1).ok_or_else(invalid)?;
            }
            _ => {}
        }
        previous = byte;
        i += 1;
    }
    if depth != 0 {
        return Err(invalid());
    }
    Ok(())
}
fn ascii_name(raw: &[u8], expected: &[u8]) -> bool {
    let raw = &raw[1..raw.len() - 1];
    let mut i = 0;
    let mut n = 0;
    while i < raw.len() {
        let mut value = raw[i];
        i += 1;
        if value == b'\\' {
            let Some(escape) = raw.get(i).copied() else {
                return false;
            };
            i += 1;
            value = match escape {
                b'u' => {
                    let Some(hex) = raw.get(i..i + 4) else {
                        return false;
                    };
                    i += 4;
                    let mut value = 0_u16;
                    for byte in hex {
                        let digit = match byte {
                            b'0'..=b'9' => byte - b'0',
                            b'a'..=b'f' => byte - b'a' + 10,
                            b'A'..=b'F' => byte - b'A' + 10,
                            _ => return false,
                        };
                        value = value * 16 + u16::from(digit);
                    }
                    if value > 127 {
                        return false;
                    }
                    value as u8
                }
                b'"' => b'"',
                b'\\' => b'\\',
                b'/' => b'/',
                b'b' => 8,
                b'f' => 12,
                b'n' => 10,
                b'r' => 13,
                b't' => 9,
                _ => return false,
            };
        }
        if expected.get(n) != Some(&value) {
            return false;
        }
        n += 1;
    }
    n == expected.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn bounded_header_guard_preserves_serde_tags_with_nested_ignored_values_and_large_strings() {
        let mut ignored = json!("unicode 中文 \\ \" [] {} , : \\u0061");
        for depth in 0..60 {
            let value = json!({"format_version":1,"ignored":ignored,"operation":{"application":{"value":"[not nesting]"},"type":"bind_object_security_anchor"}});
            let bytes = serde_json::to_vec(&value).unwrap();
            check(&bytes).unwrap();
            let header: Header = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                header.operation.unwrap().kind.0,
                "bind_object_security_anchor"
            );
            ignored = if depth % 2 == 0 {
                json!([ignored])
            } else {
                json!({"a\"quoted\\key中文":ignored})
            };
        }
        let raw=serde_json::to_vec(&json!({"format_version":1,"operation":{"type":"upsert_resource","object":{"large":"[ { \" \\ ] }".repeat(64*1024)}}})).unwrap();
        check(&raw).unwrap();
        assert!(super::super::preflight(&raw).unwrap().owned_bytes.is_none());
    }
    #[test]
    fn invalid_utf8_escapes_duplicate_tags_and_imbalanced_input_do_not_escape_serde_validation() {
        for raw in [br#"{"format_version":1,"operation":{"type":"bind_object_security_anchor","type":"update_object_labels"}}"#.as_slice(),br#"{"format_version":1,"operation":{"type":"\uD800"}}"#.as_slice(),br#"{"format_version":1,"operation":[]}"#.as_slice(),br#"{"format_version":1,"operation":{"type":"bind_object_security_anchor"}]"#.as_slice(),b"{\"format_version\":1,\"operation\":{\"type\":\"\xff\"}}".as_slice(),b"{\"format_version\":1,\"operation\":{\"type\":\"trailing\\".as_slice()] {
            assert!(super::super::preflight(raw).is_err());
        }
        let mut seed = 0x725ac1_u64;
        for length in 0..1024 {
            let mut raw = Vec::new();
            for _ in 0..length {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                raw.push(seed as u8);
            }
            let _ = check(&raw); // arbitrary bytes may fail, but never panic/allocate a JSON tree
        }
    }

    #[test]
    fn unsupported_durable_version_is_rejected_before_owned_security_decode() {
        use cognivium_common::SharedMemoryBudget;

        for kind in [
            "upsert_resource",
            "update_object_labels",
            "publish_linked_object_policy",
            "bind_object_security_anchor",
        ] {
            let raw = serde_json::to_vec(&json!({
                "format_version": 2,
                "operation": {"type": kind, "application": {"proof": "x".repeat(16 * 1024)}}
            }))
            .unwrap();
            assert!(super::super::preflight(&raw).is_err(), "{kind}");
            let memory = SharedMemoryBudget::new(super::super::HEADER_OWNER_BYTES);
            assert!(
                super::super::decode_with(&raw, |bytes| memory.reserve(bytes)).is_err(),
                "{kind}"
            );
            assert_eq!(memory.usage().peak, super::super::HEADER_OWNER_BYTES);
            assert_eq!(memory.usage().used, 0);
        }
        for version in [json!(0), json!(65535), json!("1"), json!(null)] {
            let raw = serde_json::to_vec(&json!({
                "format_version":version,
                "operation":{"type":"upsert_resource"}
            }))
            .unwrap();
            assert!(super::super::preflight(&raw).is_err(), "{version}");
        }
        let legacy_three = serde_json::to_vec(&json!({
            "format_version": 3,
            "operation": {"type": "upsert_resource"}
        }))
        .unwrap();
        assert!(
            super::super::preflight(&legacy_three)
                .unwrap()
                .owned_bytes
                .is_none()
        );
        let memory = SharedMemoryBudget::new(super::super::HEADER_OWNER_BYTES);
        assert!(super::super::decode_with(&legacy_three, |bytes| memory.reserve(bytes)).is_err());
        assert_eq!(memory.usage().used, 0);
        assert!(super::super::preflight(br#"{"operation":{"type":"upsert_resource"}}"#).is_err());
        assert!(super::super::preflight(br#"{"format_version":1,"format_version":2,"operation":{"type":"upsert_resource"}}"#).is_err());
        assert!(
            super::super::preflight(
                br#"{"format_version":1,"operation":{"type":"create_labeled_resource"}}"#
            )
            .is_err()
        );
        let format_two = super::super::preflight(
            br#"{"format_version":2,"operation":{"type":"create_labeled_resource"}}"#,
        )
        .unwrap();
        assert!(format_two.owned_bytes.is_some());
    }
}
