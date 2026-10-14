use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

use crate::error::{TokenError, malformed};

pub(crate) fn parse_strict_json(
    bytes: &[u8],
    maximum_bytes: usize,
    maximum_depth: usize,
    maximum_nodes: usize,
) -> Result<Value, TokenError> {
    if bytes.is_empty() || bytes.len() > maximum_bytes || bytes.starts_with(&[0xef, 0xbb, 0xbf]) {
        return Err(malformed("JSON input violates its byte boundary"));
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
    .map_err(|_| malformed("JSON input is malformed or contains duplicate members"))?;
    deserializer
        .end()
        .map_err(|_| malformed("JSON input has trailing content"))?;
    Ok(value)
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

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
    fn budgets_are_enforced_at_exact_boundaries_during_decoding() {
        let source = br#"{"items":[1,2,{"value":true}]}"#;
        assert!(parse_strict_json(source, source.len(), 4, 6).is_ok());
        assert!(parse_strict_json(source, source.len() - 1, 4, 6).is_err());
        assert!(parse_strict_json(source, source.len(), 3, 6).is_err());
        assert!(parse_strict_json(source, source.len(), 4, 5).is_err());
        assert!(parse_strict_json(b"{}", 2, 0, 1).is_err());
        assert!(parse_strict_json(b"{}", 2, 1, 0).is_err());
        // A tiny budget must stop before reaching the malformed suffix.
        let source = br#"[1,2,3,4,5,not-json]"#;
        let mut budget = ParseBudget {
            maximum_depth: 2,
            maximum_nodes: 3,
            nodes: 0,
        };
        let mut decoder = serde_json::Deserializer::from_slice(source);
        let error = StrictValue {
            budget: &mut budget,
            depth: 1,
        }
        .deserialize(&mut decoder)
        .unwrap_err();
        assert!(error.to_string().contains("structural budget"));
        assert_eq!(budget.nodes, 4);
    }

    #[test]
    fn escaped_duplicate_members_bom_and_trailing_values_are_rejected() {
        for source in [
            br#"{"a":1,"\u0061":2}"#.as_slice(),
            b"\xef\xbb\xbf{}".as_slice(),
            b"{} true".as_slice(),
        ] {
            assert!(parse_strict_json(source, 64, 8, 16).is_err());
        }
    }
}
