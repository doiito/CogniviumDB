//! Concrete wire collections stop at their limits without a generic JSON tree.
use super::*;
use serde::de::{Error, MapAccess, SeqAccess, Visitor};
use std::collections::BTreeSet;

struct BoundedVec<T, const N: usize>(Vec<T>);
impl<'de, T: Deserialize<'de>, const N: usize> Deserialize<'de> for BoundedVec<T, N> {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        struct Bounded<T, const N: usize>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>, const N: usize> Visitor<'de> for Bounded<T, N> {
            type Value = BoundedVec<T, N>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("bounded label array")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while let Some(value) = seq.next_element()? {
                    if out.len() == N {
                        return Err(A::Error::custom("label array exceeds its bound"));
                    }
                    out.push(value);
                }
                Ok(BoundedVec(out))
            }
        }
        decoder.deserialize_seq(Bounded::<T, N>(std::marker::PhantomData))
    }
}
pub(super) fn targets<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<Vec<ObjectLabelTarget>>, D::Error> {
    Option::<BoundedVec<ObjectLabelTarget, 256>>::deserialize(decoder).map(|v| v.map(|v| v.0))
}
pub(super) fn set<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<BTreeSet<String>>, D::Error> {
    let Some(values) = Option::<BoundedVec<String, 32>>::deserialize(decoder)? else {
        return Ok(None);
    };
    let mut set = BTreeSet::new();
    for value in values.0 {
        if value.len() > 256 || !set.insert(value) {
            return Err(D::Error::custom(
                "label constraint is excessive or duplicated",
            ));
        }
    }
    Ok(Some(set))
}
pub(super) fn proof<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Vec<String>, D::Error> {
    let values = BoundedVec::<String, 257>::deserialize(decoder)?.0;
    if values.iter().any(|v| v.len() > 22_000)
        || values.iter().map(String::len).sum::<usize>() > 64 * 1024
    {
        return Err(D::Error::custom("label proof exceeds its bound"));
    }
    Ok(values)
}
pub(super) fn resource_list_values<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Vec<String>, D::Error> {
    let values = BoundedVec::<String, MAX_HOOK_RESOURCE_LIST_VALUES>::deserialize(decoder)?.0;
    let mut total = 0usize;
    for value in &values {
        if value.trim().is_empty() || value.len() > super::super::MAX_IDENTIFIER_BYTES {
            return Err(D::Error::custom(
                "Hook Resource list value is invalid or excessive",
            ));
        }
        total = total
            .checked_add(value.len())
            .ok_or_else(|| D::Error::custom("Hook Resource list size overflow"))?;
        if total > MAX_HOOK_RESOURCE_LIST_BYTES {
            return Err(D::Error::custom(
                "Hook Resource list proof exceeds its byte bound",
            ));
        }
    }
    Ok(values)
}
pub(super) fn labels<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<BTreeMap<String, String>, D::Error> {
    struct Labels;
    impl<'de> Visitor<'de> for Labels {
        type Value = BTreeMap<String, String>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("bounded unique label map")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut out = BTreeMap::new();
            while let Some(key) = map.next_key::<String>()? {
                if out.len() == 32 || key.len() > 128 || out.contains_key(&key) {
                    return Err(A::Error::custom("label key is excessive or duplicated"));
                }
                let value = map.next_value::<String>()?;
                if value.len() > 256 {
                    return Err(A::Error::custom("label value exceeds its bound"));
                }
                out.insert(key, value);
            }
            Ok(out)
        }
    }
    decoder.deserialize_map(Labels)
}
