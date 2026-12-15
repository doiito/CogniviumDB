#![forbid(unsafe_code)]

//! Duplicate-safe JSON decoding with byte, depth and node boundaries.

use std::error::Error;
use std::fmt;

use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StrictJsonErrorKind {
    ByteBoundary,
    Malformed,
    TrailingContent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StrictJsonError {
    kind: StrictJsonErrorKind,
}

impl StrictJsonError {
    #[must_use]
    pub const fn kind(&self) -> StrictJsonErrorKind {
        self.kind
    }
}

impl fmt::Display for StrictJsonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.kind {
            StrictJsonErrorKind::ByteBoundary => "JSON input violates its byte boundary",
            StrictJsonErrorKind::Malformed => {
                "JSON input is malformed, structurally excessive, or duplicated"
            }
            StrictJsonErrorKind::TrailingContent => "JSON input has trailing content",
        })
    }
}

impl Error for StrictJsonError {}

/// Parses one JSON value while rejecting duplicate object names before a
/// later value can replace an earlier security-relevant member.
pub fn parse_strict_json(
    bytes: &[u8],
    maximum_bytes: usize,
    maximum_depth: usize,
    maximum_nodes: usize,
) -> Result<Value, StrictJsonError> {
    if bytes.is_empty()
        || bytes.len() > maximum_bytes
        || bytes.starts_with(&[0xef, 0xbb, 0xbf])
        || maximum_depth == 0
        || maximum_nodes == 0
    {
        return Err(failure(StrictJsonErrorKind::ByteBoundary));
    }
    let mut budget = ParseBudget {
        maximum_depth,
        maximum_nodes,
        nodes: 0,
    };
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let value = StrictValue {
        budget: &mut budget,
        depth: 1,
    }
    .deserialize(&mut deserializer)
    .map_err(|_| failure(StrictJsonErrorKind::Malformed))?;
    deserializer
        .end()
        .map_err(|_| failure(StrictJsonErrorKind::TrailingContent))?;
    Ok(value)
}

const fn failure(kind: StrictJsonErrorKind) -> StrictJsonError {
    StrictJsonError { kind }
}

struct ParseBudget {
    maximum_depth: usize,
    maximum_nodes: usize,
    nodes: usize,
}

struct StrictValue<'a> {
    budget: &'a mut ParseBudget,
    depth: usize,
}

impl<'de> DeserializeSeed<'de> for StrictValue<'_> {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        self.budget.nodes = self
            .budget
            .nodes
            .checked_add(1)
            .ok_or_else(|| D::Error::custom("JSON node count overflow"))?;
        if self.depth > self.budget.maximum_depth || self.budget.nodes > self.budget.maximum_nodes {
            return Err(D::Error::custom("JSON structural budget exceeded"));
        }
        deserializer.deserialize_any(StrictVisitor {
            budget: self.budget,
            depth: self.depth,
        })
    }
}

struct StrictVisitor<'a> {
    budget: &'a mut ParseBudget,
    depth: usize,
}

impl<'de> Visitor<'de> for StrictVisitor<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value without duplicate object members")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(Value::Number(Number::from(value)))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(Value::Number(Number::from(value)))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
        Ok(Value::String(value))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(Value::Null)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Value::Null)
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        StrictValue {
            budget: self.budget,
            depth: self.depth,
        }
        .deserialize(deserializer)
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(StrictValue {
            budget: self.budget,
            depth: self.depth + 1,
        })? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut values = Map::new();
        while let Some(name) = map.next_key::<String>()? {
            if values.contains_key(&name) {
                return Err(A::Error::custom("duplicate JSON object member"));
            }
            let value = map.next_value_seed(StrictValue {
                budget: self.budget,
                depth: self.depth + 1,
            })?;
            values.insert(name, value);
        }
        Ok(Value::Object(values))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_input_and_persisted_numbers_round_trip_bit_for_bit() {
        for input in [
            "3.633421936766886e+205",
            "-1.6419438535851415e-243",
            "9.954186431916453e+141",
            "5.978596531528405e+242",
            "-0.0",
            "5e-324",
        ] {
            let expected = input.parse::<f64>().unwrap().to_bits();
            let value = parse_strict_json(input.as_bytes(), 64, 1, 1).unwrap();
            assert_eq!(value.as_f64().unwrap().to_bits(), expected, "{input}");
            let bytes = serde_json::to_vec(&value).unwrap();
            let restored: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(restored.as_f64().unwrap().to_bits(), expected, "{input}");
        }
    }

    #[test]
    fn exact_budgets_and_structural_failures_are_enforced() {
        let source = br#"{"items":[1,2,{"value":true}]}"#;
        assert!(parse_strict_json(source, source.len(), 4, 6).is_ok());
        assert_eq!(
            parse_strict_json(source, source.len() - 1, 4, 6)
                .unwrap_err()
                .kind(),
            StrictJsonErrorKind::ByteBoundary
        );
        assert_eq!(
            parse_strict_json(source, source.len(), 3, 6)
                .unwrap_err()
                .kind(),
            StrictJsonErrorKind::Malformed
        );
        assert!(parse_strict_json(source, source.len(), 4, 5).is_err());
        assert!(parse_strict_json(b"{}", 2, 0, 1).is_err());
        assert!(parse_strict_json(b"{}", 2, 1, 0).is_err());
    }

    #[test]
    fn escaped_duplicates_bom_and_trailing_values_are_rejected() {
        assert_eq!(
            parse_strict_json(br#"{"a":1,"\u0061":2}"#, 64, 8, 16)
                .unwrap_err()
                .kind(),
            StrictJsonErrorKind::Malformed
        );
        assert_eq!(
            parse_strict_json(b"\xef\xbb\xbf{}", 64, 8, 16)
                .unwrap_err()
                .kind(),
            StrictJsonErrorKind::ByteBoundary
        );
        assert_eq!(
            parse_strict_json(b"{} true", 64, 8, 16).unwrap_err().kind(),
            StrictJsonErrorKind::TrailingContent
        );
    }
}
