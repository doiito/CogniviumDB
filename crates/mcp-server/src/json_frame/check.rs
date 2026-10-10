//! Shape-only predecode: no Value tree or retained scalar values.
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use std::{collections::BTreeSet, fmt};

pub(super) fn validate(
    bytes: &[u8],
    maximum_depth: usize,
    maximum_nodes: usize,
) -> Result<(), serde_json::Error> {
    let mut nodes = 0;
    let mut parser = serde_json::Deserializer::from_slice(bytes);
    Shape {
        depth: 1,
        nodes: &mut nodes,
        maximum_depth,
        maximum_nodes,
    }
    .deserialize(&mut parser)?;
    parser.end()
}

struct Shape<'a> {
    depth: usize,
    nodes: &'a mut usize,
    maximum_depth: usize,
    maximum_nodes: usize,
}

impl<'de> DeserializeSeed<'de> for Shape<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, parser: D) -> Result<(), D::Error> {
        if self.depth > self.maximum_depth || *self.nodes >= self.maximum_nodes {
            return Err(de::Error::custom("JSON shape limit exceeded"));
        }
        *self.nodes += 1;
        parser.deserialize_any(self)
    }
}

impl Shape<'_> {
    fn child(&mut self) -> Shape<'_> {
        Shape {
            depth: self.depth.saturating_add(1),
            nodes: self.nodes,
            maximum_depth: self.maximum_depth,
            maximum_nodes: self.maximum_nodes,
        }
    }
}

impl<'de> Visitor<'de> for Shape<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("bounded unambiguous JSON")
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Ok(())
    }
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut sequence: A) -> Result<(), A::Error> {
        while sequence.next_element_seed(self.child())?.is_some() {}
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        let mut keys = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(de::Error::custom("duplicate JSON object key"));
            }
            map.next_value_seed(self.child())?;
        }
        Ok(())
    }
}
