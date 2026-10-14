use std::collections::BTreeSet;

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
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let value = StrictValue
        .deserialize(&mut deserializer)
        .map_err(|_| malformed("JSON input is malformed or contains duplicate members"))?;
    deserializer
        .end()
        .map_err(|_| malformed("JSON input has trailing content"))?;
    let mut nodes = 0_usize;
    validate_shape(&value, 1, maximum_depth, maximum_nodes, &mut nodes)?;
    Ok(value)
}

fn validate_shape(
    value: &Value,
    depth: usize,
    maximum_depth: usize,
    maximum_nodes: usize,
    nodes: &mut usize,
) -> Result<(), TokenError> {
    *nodes = nodes
        .checked_add(1)
        .ok_or_else(|| malformed("JSON node count overflow"))?;
    if depth > maximum_depth || *nodes > maximum_nodes {
        return Err(malformed("JSON input exceeds its structural boundary"));
    }
    match value {
        Value::Array(values) => {
            for value in values {
                validate_shape(value, depth + 1, maximum_depth, maximum_nodes, nodes)?;
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                validate_shape(value, depth + 1, maximum_depth, maximum_nodes, nodes)?;
            }
        }
        _ => {}
    }
    Ok(())
}

struct StrictValue;

impl<'de> DeserializeSeed<'de> for StrictValue {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(StrictVisitor)
    }
}

struct StrictVisitor;

impl<'de> Visitor<'de> for StrictVisitor {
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
        StrictValue.deserialize(deserializer)
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(StrictValue)? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut values = Map::new();
        let mut names = BTreeSet::new();
        while let Some(name) = map.next_key::<String>()? {
            if !names.insert(name.clone()) {
                return Err(A::Error::custom("duplicate JSON object member"));
            }
            let value = map.next_value_seed(StrictValue)?;
            values.insert(name, value);
        }
        Ok(Value::Object(values))
    }
}
