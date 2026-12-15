//! Ephemeral authenticated locator, never a serialized native capability.
use crate::RetentionCatchUpResponse;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RetentionCatchUpSessionId([u8; 16]);

impl RetentionCatchUpSessionId {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }
}

impl std::fmt::Debug for RetentionCatchUpSessionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetentionCatchUpSessionId([redacted])")
    }
}

impl Serialize for RetentionCatchUpSessionId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut hex = [0; 32];
        for (index, byte) in self.0.iter().enumerate() {
            hex[index * 2] = b"0123456789abcdef"[(byte >> 4) as usize];
            hex[index * 2 + 1] = b"0123456789abcdef"[(byte & 15) as usize];
        }
        serializer.serialize_str(std::str::from_utf8(&hex).expect("fixed ASCII hex"))
    }
}

impl<'de> Deserialize<'de> for RetentionCatchUpSessionId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl serde::de::Visitor<'_> for Visitor {
            type Value = RetentionCatchUpSessionId;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("32 lowercase hexadecimal characters")
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                let digit = |byte| match byte {
                    b'0'..=b'9' => Some(byte - b'0'),
                    b'a'..=b'f' => Some(byte - b'a' + 10),
                    _ => None,
                };
                if value.len() != 32 {
                    return Err(E::custom("invalid retention session"));
                }
                let mut bytes = [0; 16];
                for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
                    bytes[index] = (digit(pair[0])
                        .ok_or_else(|| E::custom("invalid retention session"))?
                        << 4)
                        | digit(pair[1]).ok_or_else(|| E::custom("invalid retention session"))?;
                }
                Ok(RetentionCatchUpSessionId(bytes))
            }
        }
        deserializer.deserialize_str(Visitor)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatchUpSessionRequest {
    pub session: RetentionCatchUpSessionId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatchUpSessionSwitchRequest {
    pub session: RetentionCatchUpSessionId,
    #[serde(deserialize_with = "crate::switch::required_optional_generation")]
    pub expected_active: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatchUpSessionResponse {
    pub session: RetentionCatchUpSessionId,
    pub observation: RetentionCatchUpResponse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatchUpCancelled {
    pub released: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn id_is_fixed_lowercase_lossless_and_debug_redacted() {
        let id = RetentionCatchUpSessionId::from_bytes([255; 16]);
        let text = serde_json::to_string(&id).unwrap();
        assert_eq!(text, format!("\"{}\"", "f".repeat(32)));
        assert_eq!(
            serde_json::from_str::<RetentionCatchUpSessionId>(&text).unwrap(),
            id
        );
        assert!(!format!("{id:?}").contains(&"f".repeat(32)));
        for invalid in [
            "null",
            "1",
            "[]",
            "\"\"",
            "\"a\"",
            "\"FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF\"",
            "\"gggggggggggggggggggggggggggggggg\"",
        ] {
            assert!(
                serde_json::from_str::<RetentionCatchUpSessionId>(invalid).is_err(),
                "{invalid}"
            );
        }
    }
    #[test]
    fn continuations_are_closed_and_cannot_replenish_limits() {
        let token = "a".repeat(32);
        for text in [
            "{}".into(),
            format!(r#"{{"session":"{token}","session":"{token}"}}"#),
            format!(r#"{{"session":"{token}","sessio\u006e":"{token}"}}"#),
            format!(r#"{{"session":"{token}","limits":{{}}}}"#),
            format!(r#"{{"session":"{token}","deadline_ms":30000}}"#),
        ] {
            assert!(serde_json::from_str::<RetentionCatchUpSessionRequest>(&text).is_err());
        }
    }
    #[test]
    fn switch_requires_explicit_exact_cas_and_closed_original_session() {
        let token = "a".repeat(32);
        for cas in ["null", "18446744073709551615"] {
            let text = format!(r#"{{"session":"{token}","expected_active":{cas}}}"#);
            let request: RetentionCatchUpSessionSwitchRequest =
                serde_json::from_str(&text).unwrap();
            assert_eq!(serde_json::to_string(&request).unwrap(), text);
        }
        for extra in [
            "",
            ",\"expected_active\":1.0",
            ",\"expected_active\":-1",
            ",\"expected_active\":18446744073709551616",
            ",\"expected_active\":null,\"generation\":1",
            ",\"expected_active\":null,\"expected_active\":2",
        ] {
            let text = format!(r#"{{"session":"{token}"{extra}}}"#);
            assert!(serde_json::from_str::<RetentionCatchUpSessionSwitchRequest>(&text).is_err());
        }
    }
}
