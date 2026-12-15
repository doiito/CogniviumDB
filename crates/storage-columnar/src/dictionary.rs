use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};

pub(crate) fn build<'a>(values: impl Iterator<Item = &'a str> + Clone) -> (Vec<String>, Vec<u32>) {
    let dictionary = values.clone().collect::<BTreeSet<_>>();
    let ordinals = dictionary
        .iter()
        .enumerate()
        .map(|(ordinal, value)| ((*value).to_owned(), ordinal as u32))
        .collect::<BTreeMap<_, _>>();
    let encoded_values = dictionary
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let encoded_ordinals = values
        .map(|value| {
            ordinals
                .get(value)
                .copied()
                .expect("dictionary is complete")
        })
        .collect();
    (encoded_values, encoded_ordinals)
}

pub(crate) fn encode(values: &[String]) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    push_u32(
        &mut bytes,
        u32::try_from(values.len()).map_err(|_| limit())?,
    );
    for value in values {
        push_u32(&mut bytes, u32::try_from(value.len()).map_err(|_| limit())?);
        bytes.extend_from_slice(value.as_bytes());
    }
    Ok(bytes)
}

pub(crate) fn decode(
    bytes: &[u8],
    max_values: usize,
    max_value_bytes: usize,
) -> Result<Vec<String>> {
    let mut cursor = 0;
    let count = read_u32(bytes, &mut cursor)? as usize;
    if count > max_values {
        return Err(limit());
    }
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let length = read_u32(bytes, &mut cursor)? as usize;
        if length == 0 || length > max_value_bytes {
            return Err(corrupt("dictionary string length is invalid"));
        }
        let end = cursor
            .checked_add(length)
            .ok_or_else(|| corrupt("dictionary offset overflow"))?;
        let value = std::str::from_utf8(
            bytes
                .get(cursor..end)
                .ok_or_else(|| corrupt("dictionary string is truncated"))?,
        )
        .map_err(|_| corrupt("dictionary string is not UTF-8"))?
        .to_owned();
        if values.last().is_some_and(|previous| previous >= &value) {
            return Err(corrupt("dictionary is not in canonical order"));
        }
        values.push(value);
        cursor = end;
    }
    if cursor != bytes.len() {
        return Err(corrupt("dictionary has trailing bytes"));
    }
    Ok(values)
}

pub(crate) fn find_ordinal(
    bytes: &[u8],
    needle: &str,
    max_values: usize,
    max_value_bytes: usize,
) -> Result<(usize, Option<u32>)> {
    let mut cursor = 0;
    let count = read_u32(bytes, &mut cursor)? as usize;
    if count > max_values {
        return Err(limit());
    }
    let mut found = None;
    let mut previous = None;
    for ordinal in 0..count {
        let value = read_value(bytes, &mut cursor, max_value_bytes)?;
        if previous.is_some_and(|prior| prior >= value) {
            return Err(corrupt("dictionary is not in canonical order"));
        }
        if value == needle {
            found = Some(u32::try_from(ordinal).map_err(|_| limit())?);
        }
        previous = Some(value);
    }
    if cursor != bytes.len() {
        return Err(corrupt("dictionary has trailing bytes"));
    }
    Ok((count, found))
}

/// Allocation-free shape validation, including entries unused by row ordinals.
pub(crate) fn maximum_value_bytes(
    bytes: &[u8],
    max_values: usize,
    max_value_bytes: usize,
) -> Result<usize> {
    let mut cursor = 0;
    let count = read_u32(bytes, &mut cursor)? as usize;
    if count > max_values {
        return Err(limit());
    }
    let mut previous = None;
    let mut maximum = 0;
    for _ in 0..count {
        let value = read_value(bytes, &mut cursor, max_value_bytes)?;
        if previous.is_some_and(|prior| prior >= value) {
            return Err(corrupt("dictionary is not in canonical order"));
        }
        previous = Some(value);
        maximum = maximum.max(value.len());
    }
    if cursor != bytes.len() {
        return Err(corrupt("dictionary has trailing bytes"));
    }
    Ok(maximum)
}

/// Returns only matched (dictionary ordinal, request index) pairs in order.
/// The dictionary is validated through its last byte even for an empty match.
pub(crate) fn find_ordinals<'a>(
    bytes: &[u8],
    needles: impl Iterator<Item = &'a str> + Clone,
    max_values: usize,
    max_value_bytes: usize,
) -> Result<(usize, Vec<(u32, usize)>)> {
    if !needles.clone().is_sorted_by(|a, b| a < b) {
        return Err(corrupt("dictionary batch needles are not strictly ordered"));
    }
    let mut cursor = 0;
    let count = read_u32(bytes, &mut cursor)? as usize;
    if count > max_values {
        return Err(limit());
    }
    let mut found = Vec::new();
    let mut requests = needles.enumerate().peekable();
    let mut previous = None;
    for ordinal in 0..count {
        let value = read_value(bytes, &mut cursor, max_value_bytes)?;
        if previous.is_some_and(|prior| prior >= value) {
            return Err(corrupt("dictionary is not in canonical order"));
        }
        while requests.peek().is_some_and(|(_, key)| *key < value) {
            requests.next();
        }
        if let Some((index, _)) = requests.next_if(|(_, key)| *key == value) {
            found.push((u32::try_from(ordinal).map_err(|_| limit())?, index));
        }
        previous = Some(value);
    }
    if cursor != bytes.len() {
        return Err(corrupt("dictionary has trailing bytes"));
    }
    Ok((count, found))
}

/// Selects dictionary values by ordinal while validating the whole dictionary.
pub(crate) fn values_at(
    bytes: &[u8],
    ordinals: &[u32],
    max_values: usize,
    max_value_bytes: usize,
) -> Result<Vec<String>> {
    let mut indexed = ordinals
        .iter()
        .copied()
        .enumerate()
        .map(|(output, ordinal)| (ordinal, output))
        .collect::<Vec<_>>();
    indexed.sort_unstable();
    let mut cursor = 0;
    let count = read_u32(bytes, &mut cursor)? as usize;
    if count > max_values
        || indexed
            .last()
            .is_some_and(|(ordinal, _)| *ordinal as usize >= count)
    {
        return Err(limit());
    }
    let mut selected = vec![None; ordinals.len()];
    let mut requested = 0usize;
    let mut previous = None;
    for ordinal in 0..count {
        let value = read_value(bytes, &mut cursor, max_value_bytes)?;
        if previous.is_some_and(|prior| prior >= value) {
            return Err(corrupt("dictionary is not in canonical order"));
        }
        while requested < indexed.len() && indexed[requested].0 as usize == ordinal {
            selected[indexed[requested].1] = Some(value.to_owned());
            requested += 1;
        }
        previous = Some(value);
    }
    if cursor != bytes.len() {
        return Err(corrupt("dictionary has trailing bytes"));
    }
    selected
        .into_iter()
        .map(|value| value.ok_or_else(limit))
        .collect()
}

pub(crate) fn value_at(
    bytes: &[u8],
    ordinal: u32,
    max_values: usize,
    max_value_bytes: usize,
) -> Result<String> {
    let mut cursor = 0;
    let count = read_u32(bytes, &mut cursor)? as usize;
    let ordinal = ordinal as usize;
    if count > max_values || ordinal >= count {
        return Err(limit());
    }
    let mut selected = None;
    let mut previous = None;
    for index in 0..count {
        let value = read_value(bytes, &mut cursor, max_value_bytes)?;
        if previous.is_some_and(|prior| prior >= value) {
            return Err(corrupt("dictionary is not in canonical order"));
        }
        if index == ordinal {
            selected = Some(value.to_owned());
        }
        previous = Some(value);
    }
    if cursor != bytes.len() {
        return Err(corrupt("dictionary has trailing bytes"));
    }
    selected.ok_or_else(limit)
}

/// Validate the entire dictionary for a one-row group without copying its value.
/// An empty dictionary is legal here. The ordinal decoder will reject it.
pub(crate) fn single_value(bytes: &[u8], max_value_bytes: usize) -> Result<Option<&str>> {
    let mut cursor = 0;
    let value = match read_u32(bytes, &mut cursor)? {
        0 => None,
        1 => Some(read_value(bytes, &mut cursor, max_value_bytes)?),
        _ => return Err(limit()),
    };
    if cursor != bytes.len() {
        return Err(corrupt("dictionary has trailing bytes"));
    }
    Ok(value)
}

pub(crate) fn entry_count(bytes: &[u8], max_values: usize) -> Result<usize> {
    let mut cursor = 0;
    let count = read_u32(bytes, &mut cursor)? as usize;
    if count > max_values {
        return Err(limit());
    }
    Ok(count)
}

#[inline(always)]
fn read_value<'a>(bytes: &'a [u8], cursor: &mut usize, max_value_bytes: usize) -> Result<&'a str> {
    let length = read_u32(bytes, cursor)? as usize;
    if length == 0 || length > max_value_bytes {
        return Err(corrupt("dictionary string length is invalid"));
    }
    let end = cursor
        .checked_add(length)
        .ok_or_else(|| corrupt("dictionary offset overflow"))?;
    let value = std::str::from_utf8(
        bytes
            .get(*cursor..end)
            .ok_or_else(|| corrupt("dictionary string is truncated"))?,
    )
    .map_err(|_| corrupt("dictionary string is not UTF-8"))?;
    *cursor = end;
    Ok(value)
}

fn push_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn read_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
    let end = cursor
        .checked_add(4)
        .ok_or_else(|| corrupt("dictionary offset overflow"))?;
    let value = u32::from_le_bytes(
        bytes
            .get(*cursor..end)
            .ok_or_else(|| corrupt("dictionary is truncated"))?
            .try_into()
            .expect("slice length checked"),
    );
    *cursor = end;
    Ok(value)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn limit() -> StableError {
    StableError::new("COLUMNAR_LIMIT", "columnar dictionary exceeds limits")
}
