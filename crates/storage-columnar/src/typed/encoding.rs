use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};

use super::contract::{FiniteF64, TypedColumnValue, TypedValueKind, corrupt, invalid};

const MAGIC: &[u8; 8] = b"CVTPCV01";
const FOOTER_MAGIC: &[u8; 8] = b"CVTPCF01";
const LEGACY_VERSION: u16 = 1;
const VERSION: u16 = 2;
const HEADER_BYTES: usize = 64;
const FOOTER_BYTES: usize = 44;
type EncodedParts = (Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedColumnEncodingLimits {
    pub max_rows: usize,
    pub max_value_bytes: usize,
    pub max_dictionary_entries: usize,
    pub max_dictionary_bytes: usize,
    pub max_encoded_bytes: usize,
    pub integer_encoding: TypedIntegerEncoding,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TypedIntegerEncoding {
    #[default]
    FixedWidth,
    ForBitpack,
}

impl Default for TypedColumnEncodingLimits {
    fn default() -> Self {
        Self {
            max_rows: 65_536,
            max_value_bytes: 1024 * 1024,
            max_dictionary_entries: 65_536,
            max_dictionary_bytes: 64 * 1024 * 1024,
            max_encoded_bytes: 128 * 1024 * 1024,
            integer_encoding: TypedIntegerEncoding::FixedWidth,
        }
    }
}

impl TypedColumnEncodingLimits {
    fn validate(&self) -> Result<()> {
        if self.max_rows == 0
            || self.max_value_bytes == 0
            || self.max_dictionary_entries == 0
            || self.max_dictionary_bytes == 0
            || self.max_encoded_bytes < HEADER_BYTES + FOOTER_BYTES
        {
            return Err(invalid("typed column encoding limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedTypedColumn {
    pub kind: TypedValueKind,
    pub rows: usize,
    pub present: usize,
    pub logical_value_bytes: usize,
    pub minimum: Option<Vec<u8>>,
    pub maximum: Option<Vec<u8>>,
    pub bytes: Vec<u8>,
    pub crc32: u32,
    pub decoded_crc32: u32,
    pub digest: [u8; 32],
}

pub fn encode_typed_column(
    kind: TypedValueKind,
    values: &[Option<TypedColumnValue>],
    limits: &TypedColumnEncodingLimits,
) -> Result<EncodedTypedColumn> {
    limits.validate()?;
    if values.len() > limits.max_rows || values.len() > u32::MAX as usize {
        return Err(limit("typed column row count exceeds its hard limit"));
    }
    validate_values(kind, values, limits)?;
    let presence = encode_presence(values);
    let present = values.iter().filter(|value| value.is_some()).count();
    let logical_value_bytes =
        values
            .iter()
            .filter_map(Option::as_ref)
            .try_fold(0usize, |total, value| {
                total
                    .checked_add(value.value_bytes())
                    .ok_or_else(|| limit("typed logical byte count overflow"))
            })?;
    let (mut data, minimum, maximum) = match kind {
        TypedValueKind::Boolean => encode_booleans(values),
        TypedValueKind::SignedInteger
        | TypedValueKind::UnsignedInteger
        | TypedValueKind::TimestampMillis => encode_integers(kind, values)?,
        TypedValueKind::FiniteFloat => encode_floats(values)?,
        TypedValueKind::Utf8String | TypedValueKind::ResourceReference => {
            encode_strings(kind, values, limits)?
        }
    };
    let mut integer_codec = None;
    if limits.integer_encoding == TypedIntegerEncoding::ForBitpack
        && matches!(
            kind,
            TypedValueKind::SignedInteger
                | TypedValueKind::UnsignedInteger
                | TypedValueKind::TimestampMillis
        )
        && !data.is_empty()
    {
        let ordered = ordered_integer_values(kind, values);
        let codec_limits = cognivium_integer_codec::IntegerCodecLimits {
            max_values: values.len().max(1),
            max_blocks: values.len().div_ceil(128).max(1),
            max_encoded_bytes: limits.max_encoded_bytes,
        };
        if let Ok(encoded) = cognivium_integer_codec::encode_integer_column(&ordered, &codec_limits)
        {
            let required_saving = 64_usize.max(data.len() / 16);
            if encoded.bytes.len().saturating_add(required_saving) <= data.len() {
                data = encoded.bytes;
                integer_codec = Some(cognivium_integer_codec::IntegerCodecKey::for_bitpack());
            }
        }
    }
    let statistics_minimum = minimum.clone();
    let statistics_maximum = maximum.clone();
    let minimum = minimum.unwrap_or_default();
    let maximum = maximum.unwrap_or_default();
    let body_len = presence
        .len()
        .checked_add(minimum.len())
        .and_then(|value| value.checked_add(maximum.len()))
        .and_then(|value| value.checked_add(data.len()))
        .ok_or_else(|| limit("typed column body length overflow"))?;
    let total_len = HEADER_BYTES
        .checked_add(body_len)
        .and_then(|value| value.checked_add(FOOTER_BYTES))
        .ok_or_else(|| limit("typed column length overflow"))?;
    if total_len > limits.max_encoded_bytes {
        return Err(limit("typed column encoded bytes exceed their hard limit"));
    }
    let decoded_crc32 = decoded_crc(kind, values)?;
    let data_crc32 = cognivium_common::checksum::hash(&data);
    let mut header = [0_u8; HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    put_u16(
        &mut header,
        8,
        if integer_codec.is_some() {
            VERSION
        } else {
            LEGACY_VERSION
        },
    );
    header[10] = kind as u8;
    put_u32(&mut header, 12, to_u32(values.len())?);
    put_u32(&mut header, 16, to_u32(present)?);
    put_u32(&mut header, 20, to_u32(presence.len())?);
    put_u64(&mut header, 24, to_u64(data.len())?);
    put_u64(&mut header, 32, to_u64(logical_value_bytes)?);
    put_u32(&mut header, 40, data_crc32);
    put_u32(&mut header, 44, decoded_crc32);
    put_u32(&mut header, 48, to_u32(minimum.len())?);
    put_u32(&mut header, 52, to_u32(maximum.len())?);
    let header_crc = cognivium_common::checksum::hash(&header[..56]);
    put_u32(&mut header, 56, header_crc);
    if let Some(key) = integer_codec {
        put_u16(&mut header, 60, key.id);
        put_u16(&mut header, 62, key.version);
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(total_len)
        .map_err(|_| limit("typed column output allocation failed"))?;
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&presence);
    bytes.extend_from_slice(&minimum);
    bytes.extend_from_slice(&maximum);
    bytes.extend_from_slice(&data);
    let digest = *blake3::hash(&bytes).as_bytes();
    bytes.extend_from_slice(FOOTER_MAGIC);
    bytes.extend_from_slice(&digest);
    let footer_crc = cognivium_common::checksum::hash(&bytes[total_len - FOOTER_BYTES..]);
    bytes.extend_from_slice(&footer_crc.to_le_bytes());
    debug_assert_eq!(bytes.len(), total_len);
    let crc32 = cognivium_common::checksum::hash(&bytes);
    Ok(EncodedTypedColumn {
        kind,
        rows: values.len(),
        present,
        logical_value_bytes,
        minimum: statistics_minimum,
        maximum: statistics_maximum,
        bytes,
        crc32,
        decoded_crc32,
        digest,
    })
}

pub fn decode_typed_column(
    bytes: &[u8],
    limits: &TypedColumnEncodingLimits,
) -> Result<Vec<Option<TypedColumnValue>>> {
    limits.validate()?;
    if bytes.len() < HEADER_BYTES + FOOTER_BYTES || bytes.len() > limits.max_encoded_bytes {
        return Err(corrupt("typed column envelope length is invalid"));
    }
    let header = &bytes[..HEADER_BYTES];
    let version = read_u16(header, 8)?;
    if &header[..8] != MAGIC
        || !matches!(version, LEGACY_VERSION | VERSION)
        || header[11] != 0
        || read_u32(header, 56)? != cognivium_common::checksum::hash(&header[..56])
    {
        return Err(corrupt("typed column header is invalid"));
    }
    let kind = TypedValueKind::from_tag(header[10])?;
    let integer_codec = if version == VERSION {
        if !matches!(
            kind,
            TypedValueKind::SignedInteger
                | TypedValueKind::UnsignedInteger
                | TypedValueKind::TimestampMillis
        ) {
            return Err(corrupt(
                "typed v2 integer codec is attached to a non-integer kind",
            ));
        }
        Some(cognivium_integer_codec::IntegerCodecKey {
            id: read_u16(header, 60)?,
            version: read_u16(header, 62)?,
        })
    } else {
        if header[60..].iter().any(|byte| *byte != 0) {
            return Err(corrupt("typed v1 reserved header bytes are non-zero"));
        }
        None
    };
    let rows = to_usize(read_u32(header, 12)?.into())?;
    let present = to_usize(read_u32(header, 16)?.into())?;
    let presence_len = to_usize(read_u32(header, 20)?.into())?;
    let data_len = to_usize(read_u64(header, 24)?)?;
    let logical_value_bytes = to_usize(read_u64(header, 32)?)?;
    let data_crc = read_u32(header, 40)?;
    let expected_decoded_crc = read_u32(header, 44)?;
    let minimum_len = to_usize(read_u32(header, 48)?.into())?;
    let maximum_len = to_usize(read_u32(header, 52)?.into())?;
    if rows > limits.max_rows
        || presence_len != bitmap_len(rows)?
        || present > rows
        || logical_value_bytes > limits.max_rows.saturating_mul(limits.max_value_bytes)
    {
        return Err(corrupt("typed column declared bounds are invalid"));
    }
    let body_end = HEADER_BYTES
        .checked_add(presence_len)
        .and_then(|value| value.checked_add(minimum_len))
        .and_then(|value| value.checked_add(maximum_len))
        .and_then(|value| value.checked_add(data_len))
        .filter(|value| *value + FOOTER_BYTES == bytes.len())
        .ok_or_else(|| corrupt("typed column sections do not cover the envelope"))?;
    let footer = &bytes[body_end..];
    if &footer[..8] != FOOTER_MAGIC
        || cognivium_common::checksum::hash(&footer[..40]) != read_u32(footer, 40)?
        || blake3::hash(&bytes[..body_end]).as_bytes() != &footer[8..40]
    {
        return Err(corrupt("typed column footer or digest is invalid"));
    }
    let presence = &bytes[HEADER_BYTES..HEADER_BYTES + presence_len];
    validate_presence(presence, rows, present)?;
    let minimum_start = HEADER_BYTES + presence_len;
    let maximum_start = minimum_start + minimum_len;
    let data_start = maximum_start + maximum_len;
    let minimum = &bytes[minimum_start..maximum_start];
    let maximum = &bytes[maximum_start..data_start];
    let data = &bytes[data_start..body_end];
    if cognivium_common::checksum::hash(data) != data_crc {
        return Err(corrupt("typed column data checksum is invalid"));
    }
    validate_stat_bounds(kind, minimum, maximum, present, limits)?;
    let values = match kind {
        TypedValueKind::Boolean => decode_booleans(presence, rows, present, data)?,
        TypedValueKind::SignedInteger
        | TypedValueKind::UnsignedInteger
        | TypedValueKind::TimestampMillis => match integer_codec {
            Some(key) => decode_compact_integers(kind, present, data, key, limits)?,
            None => decode_integers(kind, presence, rows, present, data)?,
        },
        TypedValueKind::FiniteFloat => decode_floats(presence, rows, present, data)?,
        TypedValueKind::Utf8String | TypedValueKind::ResourceReference => {
            decode_strings(kind, presence, rows, present, data, limits)?
        }
    };
    let values = if integer_codec.is_some() {
        restore_integer_presence(values, presence, rows, present)?
    } else {
        values
    };
    if values
        .iter()
        .filter_map(Option::as_ref)
        .try_fold(0usize, |total, value| {
            total.checked_add(value.value_bytes())
        })
        != Some(logical_value_bytes)
        || decoded_crc(kind, &values)? != expected_decoded_crc
        || encoded_bounds(&values) != (minimum.to_vec(), maximum.to_vec())
    {
        return Err(corrupt(
            "typed column decoded values or statistics are inconsistent",
        ));
    }
    Ok(values)
}

fn validate_values(
    kind: TypedValueKind,
    values: &[Option<TypedColumnValue>],
    limits: &TypedColumnEncodingLimits,
) -> Result<()> {
    for value in values.iter().filter_map(Option::as_ref) {
        if value.kind() != kind || value.value_bytes() > limits.max_value_bytes {
            return Err(invalid(
                "typed column contains an incompatible or oversized value",
            ));
        }
        if matches!(value, TypedColumnValue::ResourceReference(value) if value.trim().is_empty()) {
            return Err(invalid("typed resource reference cannot be empty"));
        }
    }
    Ok(())
}

fn encode_presence(values: &[Option<TypedColumnValue>]) -> Vec<u8> {
    let mut bitmap = vec![0_u8; values.len().div_ceil(8)];
    for (index, value) in values.iter().enumerate() {
        if value.is_some() {
            bitmap[index / 8] |= 1 << (index % 8);
        }
    }
    bitmap
}

fn validate_presence(bitmap: &[u8], rows: usize, expected_present: usize) -> Result<()> {
    let present: usize = bitmap.iter().map(|byte| byte.count_ones() as usize).sum();
    let trailing = rows % 8;
    if present != expected_present
        || trailing != 0
            && bitmap
                .last()
                .is_some_and(|byte| byte & !((1_u8 << trailing) - 1) != 0)
    {
        return Err(corrupt("typed column presence bitmap is non-canonical"));
    }
    Ok(())
}

fn present_at(bitmap: &[u8], row: usize) -> bool {
    bitmap[row / 8] & (1 << (row % 8)) != 0
}

fn encode_booleans(
    values: &[Option<TypedColumnValue>],
) -> (Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>) {
    let mut data = vec![0_u8; values.len().div_ceil(8)];
    let mut any_false = false;
    let mut any_true = false;
    for (index, value) in values.iter().enumerate() {
        match value {
            Some(TypedColumnValue::Boolean(true)) => {
                data[index / 8] |= 1 << (index % 8);
                any_true = true;
            }
            Some(TypedColumnValue::Boolean(false)) => any_false = true,
            _ => {}
        }
    }
    let minimum = any_false
        .then_some(vec![0])
        .or_else(|| any_true.then_some(vec![1]));
    let maximum = any_true
        .then_some(vec![1])
        .or_else(|| any_false.then_some(vec![0]));
    (data, minimum, maximum)
}

fn decode_booleans(
    presence: &[u8],
    rows: usize,
    _: usize,
    data: &[u8],
) -> Result<Vec<Option<TypedColumnValue>>> {
    if data.len() != bitmap_len(rows)? {
        return Err(corrupt("typed boolean bitmap length is invalid"));
    }
    let mut values = result_slots(rows)?;
    for row in 0..rows {
        values.push(
            present_at(presence, row)
                .then(|| TypedColumnValue::Boolean(data[row / 8] & (1 << (row % 8)) != 0)),
        );
    }
    Ok(values)
}

fn ordered_i64(value: i64) -> u64 {
    (value as u64) ^ (1_u64 << 63)
}

fn ordered_integer_values(kind: TypedValueKind, values: &[Option<TypedColumnValue>]) -> Vec<u64> {
    values
        .iter()
        .filter_map(Option::as_ref)
        .map(|value| match (kind, value) {
            (TypedValueKind::SignedInteger, TypedColumnValue::SignedInteger(value))
            | (TypedValueKind::TimestampMillis, TypedColumnValue::TimestampMillis(value)) => {
                ordered_i64(*value)
            }
            (TypedValueKind::UnsignedInteger, TypedColumnValue::UnsignedInteger(value)) => *value,
            _ => unreachable!("validated typed integer kind"),
        })
        .collect()
}

fn decode_compact_integers(
    kind: TypedValueKind,
    present: usize,
    data: &[u8],
    key: cognivium_integer_codec::IntegerCodecKey,
    limits: &TypedColumnEncodingLimits,
) -> Result<Vec<Option<TypedColumnValue>>> {
    let codec_limits = cognivium_integer_codec::IntegerCodecLimits {
        max_values: present.max(1),
        max_blocks: present.div_ceil(128).max(1),
        max_encoded_bytes: limits.max_encoded_bytes,
    };
    let registry = cognivium_integer_codec::IntegerCodecRegistry::with_builtins();
    let (ordered, _) = registry.require(key)?.decode(data, &codec_limits)?;
    if ordered.len() != present {
        return Err(corrupt(
            "typed integer codec value count disagrees with presence",
        ));
    }
    ordered
        .into_iter()
        .map(|ordered| {
            Ok(Some(match kind {
                TypedValueKind::SignedInteger => {
                    TypedColumnValue::SignedInteger((ordered ^ (1_u64 << 63)) as i64)
                }
                TypedValueKind::TimestampMillis => {
                    TypedColumnValue::TimestampMillis((ordered ^ (1_u64 << 63)) as i64)
                }
                TypedValueKind::UnsignedInteger => TypedColumnValue::UnsignedInteger(ordered),
                _ => unreachable!("validated typed integer kind"),
            }))
        })
        .collect()
}

fn restore_integer_presence(
    packed: Vec<Option<TypedColumnValue>>,
    presence: &[u8],
    rows: usize,
    present: usize,
) -> Result<Vec<Option<TypedColumnValue>>> {
    if packed.len() != present || packed.iter().any(Option::is_none) {
        return Err(corrupt("typed compact integer output is inconsistent"));
    }
    let mut packed = packed.into_iter();
    let mut values = result_slots(rows)?;
    for row in 0..rows {
        values.push(if present_at(presence, row) {
            packed.next().flatten()
        } else {
            None
        });
    }
    if packed.next().is_some() {
        return Err(corrupt("typed compact integer output has trailing values"));
    }
    Ok(values)
}

fn encode_integers(
    kind: TypedValueKind,
    values: &[Option<TypedColumnValue>],
) -> Result<EncodedParts> {
    let capacity = values
        .iter()
        .filter(|value| value.is_some())
        .count()
        .checked_mul(8)
        .ok_or_else(|| limit("typed integer encoding length overflow"))?;
    let mut data = Vec::new();
    data.try_reserve_exact(capacity)
        .map_err(|_| limit("typed integer encoding allocation failed"))?;
    let mut bounds = None::<(u64, u64)>;
    for value in values.iter().filter_map(Option::as_ref) {
        let value = match (kind, value) {
            (TypedValueKind::SignedInteger, TypedColumnValue::SignedInteger(value))
            | (TypedValueKind::TimestampMillis, TypedColumnValue::TimestampMillis(value)) => *value,
            (TypedValueKind::UnsignedInteger, TypedColumnValue::UnsignedInteger(value)) => {
                data.extend_from_slice(&value.to_be_bytes());
                bounds = Some(bounds.map_or((*value, *value), |(min, max)| {
                    (min.min(*value), max.max(*value))
                }));
                continue;
            }
            _ => unreachable!("validated typed integer kind"),
        };
        let ordered = ordered_i64(value);
        data.extend_from_slice(&ordered.to_be_bytes());
        bounds = Some(bounds.map_or((ordered, ordered), |(min, max)| {
            (min.min(ordered), max.max(ordered))
        }));
    }
    let (minimum, maximum) = bounds.map_or((None, None), |(min, max)| {
        (
            Some(min.to_be_bytes().to_vec()),
            Some(max.to_be_bytes().to_vec()),
        )
    });
    Ok((data, minimum, maximum))
}

fn decode_integers(
    kind: TypedValueKind,
    presence: &[u8],
    rows: usize,
    present: usize,
    data: &[u8],
) -> Result<Vec<Option<TypedColumnValue>>> {
    if data.len()
        != present
            .checked_mul(8)
            .ok_or_else(|| corrupt("integer length overflow"))?
    {
        return Err(corrupt("typed integer data length is invalid"));
    }
    let mut cursor = 0;
    let mut values = result_slots(rows)?;
    for row in 0..rows {
        if present_at(presence, row) {
            let ordered = u64::from_be_bytes(data[cursor..cursor + 8].try_into().unwrap());
            let signed = (ordered ^ (1_u64 << 63)) as i64;
            cursor += 8;
            values.push(Some(match kind {
                TypedValueKind::SignedInteger => TypedColumnValue::SignedInteger(signed),
                TypedValueKind::TimestampMillis => TypedColumnValue::TimestampMillis(signed),
                TypedValueKind::UnsignedInteger => TypedColumnValue::UnsignedInteger(ordered),
                _ => unreachable!("typed integer decoder kind"),
            }));
        } else {
            values.push(None);
        }
    }
    Ok(values)
}

fn encode_floats(values: &[Option<TypedColumnValue>]) -> Result<EncodedParts> {
    let capacity = values
        .iter()
        .filter(|value| value.is_some())
        .count()
        .checked_mul(8)
        .ok_or_else(|| limit("typed float encoding length overflow"))?;
    let mut data = Vec::new();
    data.try_reserve_exact(capacity)
        .map_err(|_| limit("typed float encoding allocation failed"))?;
    let mut bounds = None::<(u64, u64)>;
    for value in values.iter().filter_map(Option::as_ref) {
        let TypedColumnValue::FiniteFloat(value) = value else {
            unreachable!("validated typed float kind")
        };
        let ordered = value.ordered_bits();
        data.extend_from_slice(&ordered.to_be_bytes());
        bounds = Some(bounds.map_or((ordered, ordered), |(min, max)| {
            (min.min(ordered), max.max(ordered))
        }));
    }
    let (minimum, maximum) = bounds.map_or((None, None), |(min, max)| {
        (
            Some(min.to_be_bytes().to_vec()),
            Some(max.to_be_bytes().to_vec()),
        )
    });
    Ok((data, minimum, maximum))
}

fn decode_floats(
    presence: &[u8],
    rows: usize,
    present: usize,
    data: &[u8],
) -> Result<Vec<Option<TypedColumnValue>>> {
    if data.len()
        != present
            .checked_mul(8)
            .ok_or_else(|| corrupt("float length overflow"))?
    {
        return Err(corrupt("typed float data length is invalid"));
    }
    let mut cursor = 0;
    let mut values = result_slots(rows)?;
    for row in 0..rows {
        if present_at(presence, row) {
            let ordered = u64::from_be_bytes(data[cursor..cursor + 8].try_into().unwrap());
            let value = FiniteF64::from_ordered_bits(ordered);
            if !value.get().is_finite() {
                return Err(corrupt("typed float decodes to a non-finite value"));
            }
            cursor += 8;
            values.push(Some(TypedColumnValue::FiniteFloat(value)));
        } else {
            values.push(None);
        }
    }
    Ok(values)
}

fn encode_strings(
    kind: TypedValueKind,
    values: &[Option<TypedColumnValue>],
    limits: &TypedColumnEncodingLimits,
) -> Result<EncodedParts> {
    let strings = values.iter().filter_map(|value| match (kind, value) {
        (TypedValueKind::Utf8String, Some(TypedColumnValue::Utf8String(value)))
        | (TypedValueKind::ResourceReference, Some(TypedColumnValue::ResourceReference(value))) => {
            Some(value.as_str())
        }
        _ => None,
    });
    let dictionary = strings.clone().collect::<BTreeSet<_>>();
    if dictionary.len() > limits.max_dictionary_entries || dictionary.len() > u32::MAX as usize {
        return Err(limit("typed string dictionary entry limit exceeded"));
    }
    let dictionary_bytes = dictionary.iter().try_fold(0usize, |total, value| {
        total
            .checked_add(value.len())
            .ok_or_else(|| limit("typed string dictionary byte count overflow"))
    })?;
    if dictionary_bytes > limits.max_dictionary_bytes {
        return Err(limit("typed string dictionary byte limit exceeded"));
    }
    let ordinals = dictionary
        .iter()
        .enumerate()
        .map(|(index, value)| (*value, index as u32))
        .collect::<BTreeMap<_, _>>();
    let offsets_bytes = dictionary
        .len()
        .checked_add(1)
        .and_then(|count| count.checked_mul(8))
        .ok_or_else(|| limit("typed string dictionary offset size overflow"))?;
    let ordinal_bytes = values
        .iter()
        .filter(|value| value.is_some())
        .count()
        .checked_mul(4)
        .ok_or_else(|| limit("typed string ordinal size overflow"))?;
    let capacity = 8usize
        .checked_add(offsets_bytes)
        .and_then(|value| value.checked_add(dictionary_bytes))
        .and_then(|value| value.checked_add(ordinal_bytes))
        .ok_or_else(|| limit("typed string data size overflow"))?;
    let mut data = Vec::new();
    data.try_reserve_exact(capacity)
        .map_err(|_| limit("typed string encoding allocation failed"))?;
    data.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
    data.extend_from_slice(&0_u32.to_le_bytes());
    let mut offset = 0_u64;
    data.extend_from_slice(&offset.to_le_bytes());
    for value in &dictionary {
        offset = offset
            .checked_add(value.len() as u64)
            .ok_or_else(|| limit("typed dictionary offset overflow"))?;
        data.extend_from_slice(&offset.to_le_bytes());
    }
    for value in &dictionary {
        data.extend_from_slice(value.as_bytes());
    }
    for value in values.iter().filter_map(Option::as_ref) {
        let value = match value {
            TypedColumnValue::Utf8String(value) | TypedColumnValue::ResourceReference(value) => {
                value.as_str()
            }
            _ => unreachable!("validated typed string kind"),
        };
        data.extend_from_slice(&ordinals[value].to_le_bytes());
    }
    let minimum = dictionary.first().map(|value| value.as_bytes().to_vec());
    let maximum = dictionary.last().map(|value| value.as_bytes().to_vec());
    Ok((data, minimum, maximum))
}

fn decode_strings(
    kind: TypedValueKind,
    presence: &[u8],
    rows: usize,
    present: usize,
    data: &[u8],
    limits: &TypedColumnEncodingLimits,
) -> Result<Vec<Option<TypedColumnValue>>> {
    if data.len() < 16 || read_u32(data, 4)? != 0 {
        return Err(corrupt("typed string dictionary header is invalid"));
    }
    let count = to_usize(read_u32(data, 0)?.into())?;
    if count == 0 && present != 0 || count > limits.max_dictionary_entries || count > present {
        return Err(corrupt("typed string dictionary count is invalid"));
    }
    let offsets_end = 8usize
        .checked_add(
            count
                .checked_add(1)
                .and_then(|value| value.checked_mul(8))
                .ok_or_else(|| corrupt("typed dictionary offset size overflow"))?,
        )
        .ok_or_else(|| corrupt("typed dictionary offset range overflow"))?;
    let dictionary_bytes = to_usize(read_u64(data, offsets_end - 8)?)?;
    let dictionary_end = offsets_end
        .checked_add(dictionary_bytes)
        .filter(|end| {
            end.checked_add(present.saturating_mul(4)) == Some(data.len())
                && dictionary_bytes <= limits.max_dictionary_bytes
        })
        .ok_or_else(|| corrupt("typed string dictionary sections are invalid"))?;
    let mut dictionary = Vec::new();
    dictionary
        .try_reserve_exact(count)
        .map_err(|_| corrupt("typed dictionary allocation failed"))?;
    let mut previous = 0usize;
    for index in 0..count {
        let start = to_usize(read_u64(data, 8 + index * 8)?)?;
        let end = to_usize(read_u64(data, 8 + (index + 1) * 8)?)?;
        if start != previous || end < start || end > dictionary_bytes {
            return Err(corrupt("typed dictionary offsets are non-canonical"));
        }
        let value = std::str::from_utf8(&data[offsets_end + start..offsets_end + end])
            .map_err(|_| corrupt("typed dictionary contains invalid UTF-8"))?
            .to_owned();
        if value.len() > limits.max_value_bytes
            || dictionary
                .last()
                .is_some_and(|prior: &String| prior >= &value)
        {
            return Err(corrupt("typed dictionary values are non-canonical"));
        }
        previous = end;
        dictionary.push(value);
    }
    let mut ordinal_cursor = dictionary_end;
    let mut values = result_slots(rows)?;
    for row in 0..rows {
        if present_at(presence, row) {
            let ordinal = to_usize(read_u32(data, ordinal_cursor)?.into())?;
            ordinal_cursor += 4;
            let value = dictionary
                .get(ordinal)
                .ok_or_else(|| corrupt("typed string ordinal is outside the dictionary"))?
                .clone();
            if kind == TypedValueKind::ResourceReference && value.trim().is_empty() {
                return Err(corrupt("typed resource reference cannot be empty"));
            }
            values.push(Some(match kind {
                TypedValueKind::Utf8String => TypedColumnValue::Utf8String(value),
                TypedValueKind::ResourceReference => TypedColumnValue::ResourceReference(value),
                _ => unreachable!("typed string decoder kind"),
            }));
        } else {
            values.push(None);
        }
    }
    Ok(values)
}

fn validate_stat_bounds(
    kind: TypedValueKind,
    minimum: &[u8],
    maximum: &[u8],
    present: usize,
    limits: &TypedColumnEncodingLimits,
) -> Result<()> {
    let lengths_valid = match kind {
        TypedValueKind::Boolean => minimum.len() == 1 && maximum.len() == 1,
        TypedValueKind::SignedInteger
        | TypedValueKind::UnsignedInteger
        | TypedValueKind::TimestampMillis
        | TypedValueKind::FiniteFloat => minimum.len() == 8 && maximum.len() == 8,
        TypedValueKind::Utf8String | TypedValueKind::ResourceReference => {
            minimum.len() <= limits.max_value_bytes && maximum.len() <= limits.max_value_bytes
        }
    };
    if present == 0 {
        if !minimum.is_empty() || !maximum.is_empty() {
            return Err(corrupt("empty typed column has non-empty statistics"));
        }
    } else if !lengths_valid || minimum > maximum {
        return Err(corrupt("typed column statistics are invalid"));
    }
    Ok(())
}

fn encoded_bounds(values: &[Option<TypedColumnValue>]) -> (Vec<u8>, Vec<u8>) {
    let mut bounds = values.iter().filter_map(Option::as_ref).map(encoded_value);
    let Some(first) = bounds.next() else {
        return (Vec::new(), Vec::new());
    };
    bounds.fold((first.clone(), first), |(min, max), value| {
        (min.min(value.clone()), max.max(value))
    })
}

fn encoded_value(value: &TypedColumnValue) -> Vec<u8> {
    match value {
        TypedColumnValue::Boolean(value) => vec![u8::from(*value)],
        TypedColumnValue::SignedInteger(value) | TypedColumnValue::TimestampMillis(value) => {
            ordered_i64(*value).to_be_bytes().to_vec()
        }
        TypedColumnValue::UnsignedInteger(value) => value.to_be_bytes().to_vec(),
        TypedColumnValue::FiniteFloat(value) => value.ordered_bits().to_be_bytes().to_vec(),
        TypedColumnValue::Utf8String(value) | TypedColumnValue::ResourceReference(value) => {
            value.as_bytes().to_vec()
        }
    }
}

fn decoded_crc(kind: TypedValueKind, values: &[Option<TypedColumnValue>]) -> Result<u32> {
    let mut hasher = cognivium_common::checksum::Hasher::new();
    hasher.update(&[kind as u8]);
    hasher.update(&to_u64(values.len())?.to_le_bytes());
    for value in values {
        match value {
            None => hasher.update(&[0]),
            Some(value) => {
                let encoded = encoded_value(value);
                hasher.update(&[1]);
                hasher.update(&to_u64(encoded.len())?.to_le_bytes());
                hasher.update(&encoded);
            }
        }
    }
    Ok(hasher.finalize())
}

fn bitmap_len(rows: usize) -> Result<usize> {
    rows.checked_add(7)
        .map(|value| value / 8)
        .ok_or_else(|| corrupt("typed bitmap length overflow"))
}

fn result_slots(rows: usize) -> Result<Vec<Option<TypedColumnValue>>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(rows)
        .map_err(|_| limit("typed column decoded result allocation failed"))?;
    Ok(values)
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    bytes
        .get(offset..offset + 2)
        .map(|value| u16::from_le_bytes(value.try_into().unwrap()))
        .ok_or_else(|| corrupt("typed column integer is truncated"))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset + 4)
        .map(|value| u32::from_le_bytes(value.try_into().unwrap()))
        .ok_or_else(|| corrupt("typed column integer is truncated"))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset + 8)
        .map(|value| u64::from_le_bytes(value.try_into().unwrap()))
        .ok_or_else(|| corrupt("typed column integer is truncated"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("typed column integer exceeds u32"))
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("typed column integer exceeds u64"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| corrupt("typed column integer exceeds address space"))
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_COLUMN_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(kind: TypedValueKind, values: Vec<Option<TypedColumnValue>>) {
        let encoded = encode_typed_column(kind, &values, &Default::default()).unwrap();
        assert_eq!(
            decode_typed_column(&encoded.bytes, &Default::default()).unwrap(),
            values
        );
        assert_eq!(
            encoded.crc32,
            cognivium_common::checksum::hash(&encoded.bytes)
        );
    }

    #[test]
    fn compressible_integer_columns_use_v2_and_preserve_null_ordinals() {
        let values = (0..2_048)
            .map(|index| {
                (index % 11 != 0)
                    .then_some(TypedColumnValue::TimestampMillis(1_700_000_000_000 + index))
            })
            .collect::<Vec<_>>();
        let encoded = encode_typed_column(
            TypedValueKind::TimestampMillis,
            &values,
            &TypedColumnEncodingLimits {
                integer_encoding: TypedIntegerEncoding::ForBitpack,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(read_u16(&encoded.bytes, 8).unwrap(), VERSION);
        assert_eq!(
            read_u16(&encoded.bytes, 60).unwrap(),
            cognivium_integer_codec::CODEC_FOR_BITPACK
        );
        assert!(encoded.bytes.len() < values.len() * 8 / 2);
        assert_eq!(
            decode_typed_column(&encoded.bytes, &Default::default()).unwrap(),
            values
        );
    }

    #[test]
    fn high_entropy_integer_column_keeps_legacy_fixed_width() {
        let values = (0..256)
            .map(|index| {
                Some(TypedColumnValue::UnsignedInteger(
                    (index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15),
                ))
            })
            .collect::<Vec<_>>();
        let encoded = encode_typed_column(
            TypedValueKind::UnsignedInteger,
            &values,
            &TypedColumnEncodingLimits {
                integer_encoding: TypedIntegerEncoding::ForBitpack,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(read_u16(&encoded.bytes, 8).unwrap(), LEGACY_VERSION);
        assert!(encoded.bytes[60..64].iter().all(|byte| *byte == 0));
        assert_eq!(
            decode_typed_column(&encoded.bytes, &Default::default()).unwrap(),
            values
        );
    }

    #[test]
    fn all_portable_value_kinds_round_trip_with_nulls_and_boundaries() {
        round_trip(
            TypedValueKind::Boolean,
            vec![
                None,
                Some(TypedColumnValue::Boolean(false)),
                Some(TypedColumnValue::Boolean(true)),
            ],
        );
        round_trip(
            TypedValueKind::SignedInteger,
            vec![
                Some(TypedColumnValue::SignedInteger(i64::MIN)),
                None,
                Some(TypedColumnValue::SignedInteger(-1)),
                Some(TypedColumnValue::SignedInteger(i64::MAX)),
            ],
        );
        round_trip(
            TypedValueKind::TimestampMillis,
            vec![
                Some(TypedColumnValue::TimestampMillis(-1)),
                None,
                Some(TypedColumnValue::TimestampMillis(1)),
            ],
        );
        round_trip(
            TypedValueKind::UnsignedInteger,
            vec![
                Some(TypedColumnValue::UnsignedInteger(0)),
                None,
                Some(TypedColumnValue::UnsignedInteger(u64::MAX)),
            ],
        );
        round_trip(
            TypedValueKind::FiniteFloat,
            vec![
                Some(TypedColumnValue::FiniteFloat(
                    FiniteF64::new(f64::MIN).unwrap(),
                )),
                Some(TypedColumnValue::FiniteFloat(FiniteF64::new(-0.0).unwrap())),
                None,
                Some(TypedColumnValue::FiniteFloat(FiniteF64::new(0.0).unwrap())),
                Some(TypedColumnValue::FiniteFloat(
                    FiniteF64::new(f64::MAX).unwrap(),
                )),
            ],
        );
        round_trip(
            TypedValueKind::Utf8String,
            vec![
                Some(TypedColumnValue::Utf8String("中文".into())),
                None,
                Some(TypedColumnValue::Utf8String("alpha".into())),
                Some(TypedColumnValue::Utf8String("中文".into())),
            ],
        );
        round_trip(
            TypedValueKind::ResourceReference,
            vec![
                None,
                Some(TypedColumnValue::ResourceReference("tenant:kind:1".into())),
            ],
        );
    }

    #[test]
    fn encoding_is_deterministic_and_golden_locked() {
        let values = vec![
            Some(TypedColumnValue::SignedInteger(i64::MIN)),
            None,
            Some(TypedColumnValue::SignedInteger(0)),
            Some(TypedColumnValue::SignedInteger(i64::MAX)),
        ];
        let first =
            encode_typed_column(TypedValueKind::SignedInteger, &values, &Default::default())
                .unwrap();
        let second =
            encode_typed_column(TypedValueKind::SignedInteger, &values, &Default::default())
                .unwrap();
        assert_eq!(first.bytes, second.bytes);
        assert_eq!(
            blake3::hash(&first.bytes).to_hex().as_str(),
            "e0e3b6c34c1af1ca06bed7a89c4f5dfdf4cda6dbe94f1d9b8e624fb130c02c7f"
        );
    }

    #[test]
    fn corruption_and_non_finite_or_oversized_values_fail_closed() {
        assert_eq!(
            FiniteF64::new(f64::NAN).unwrap_err().code,
            "INVALID_TYPED_PROJECTION"
        );
        let values = vec![Some(TypedColumnValue::Utf8String("too large".into()))];
        let limits = TypedColumnEncodingLimits {
            max_value_bytes: 2,
            ..Default::default()
        };
        assert_eq!(
            encode_typed_column(TypedValueKind::Utf8String, &values, &limits)
                .unwrap_err()
                .code,
            "INVALID_TYPED_PROJECTION"
        );
        let encoded = encode_typed_column(
            TypedValueKind::Boolean,
            &[Some(TypedColumnValue::Boolean(true))],
            &Default::default(),
        )
        .unwrap();
        let mut damaged = encoded.bytes;
        damaged[HEADER_BYTES + 1] ^= 1;
        assert_eq!(
            decode_typed_column(&damaged, &Default::default())
                .unwrap_err()
                .code,
            "TYPED_COLUMN_CORRUPT"
        );
    }
}
