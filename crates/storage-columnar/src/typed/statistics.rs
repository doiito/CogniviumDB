use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};

use super::format::schema_set_digest;
use super::{DecodedProjectionPack, FiniteF64, TypedColumnValue, TypedValueKind};

const MAGIC: &[u8; 8] = b"CVTPST01";
const FOOTER_MAGIC: &[u8; 8] = b"CVTPSF01";
const VERSION: u16 = 1;
const HEADER_BYTES: usize = 64;
const ENTRY_BYTES: usize = 96;
const FOOTER_BYTES: usize = 44;
const MINIMUM_PRESENT: u8 = 1;
const MAXIMUM_PRESENT: u8 = 2;
const MAX_BOUND_BYTES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedColumnStatistics {
    pub kind: TypedValueKind,
    pub rows: usize,
    pub present: usize,
    pub minimum: Option<TypedColumnValue>,
    pub maximum: Option<TypedColumnValue>,
}

impl TypedColumnStatistics {
    pub fn null_count(&self) -> usize {
        self.rows.saturating_sub(self.present)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.rows == 0
            || self.present > self.rows
            || self
                .minimum
                .as_ref()
                .is_some_and(|value| value.kind() != self.kind)
            || self
                .maximum
                .as_ref()
                .is_some_and(|value| value.kind() != self.kind)
            || self.minimum.is_some() != self.maximum.is_some()
            || self
                .minimum
                .as_ref()
                .zip(self.maximum.as_ref())
                .is_some_and(|(minimum, maximum)| minimum > maximum)
            || (self.present == 0 && self.minimum.is_some())
        {
            return Err(corrupt("typed column statistics are inconsistent"));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct ProjectionStatisticsSource<'a> {
    pub schema_id: u32,
    pub schema_version: u16,
    pub generation: u64,
    pub schema_digest: [u8; 32],
    pub field_id: u32,
    pub kind: TypedValueKind,
    pub present: usize,
    pub minimum: Option<&'a [u8]>,
    pub maximum: Option<&'a [u8]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProjectionFieldStatistics {
    pub schema_id: u32,
    pub schema_version: u16,
    pub generation: u64,
    pub schema_digest: [u8; 32],
    pub field_id: u32,
    pub statistics: TypedColumnStatistics,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedProjectionStatistics {
    pub rows: usize,
    pub schema_set_digest: [u8; 32],
    pub fields: Vec<ProjectionFieldStatistics>,
}

pub(crate) fn encode_projection_statistics<'a>(
    rows: usize,
    expected_schema_set: [u8; 32],
    fields: impl ExactSizeIterator<Item = ProjectionStatisticsSource<'a>>,
    maximum_bytes: usize,
) -> Result<Vec<u8>> {
    let count = fields.len();
    if rows == 0 || count == 0 || count > u32::MAX as usize {
        return Err(limit("typed statistics counts are invalid"));
    }
    let directory_bytes = count
        .checked_mul(ENTRY_BYTES)
        .ok_or_else(|| limit("typed statistics directory size overflows"))?;
    let data_start = HEADER_BYTES
        .checked_add(directory_bytes)
        .ok_or_else(|| limit("typed statistics data offset overflows"))?;
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(count)
        .map_err(|_| limit("typed statistics entry allocation failed"))?;
    let mut data_bytes = 0usize;
    let mut identities = Vec::new();
    identities
        .try_reserve_exact(count)
        .map_err(|_| limit("typed statistics identity allocation failed"))?;
    let mut prior = None;
    for field in fields {
        let key = (field.schema_id, field.schema_version, field.field_id);
        if field.schema_id == 0
            || field.schema_version == 0
            || field.generation == 0
            || field.field_id == 0
            || field.present > rows
            || prior.is_some_and(|prior| prior >= key)
        {
            return Err(limit(
                "typed statistics field identity or ordering is invalid",
            ));
        }
        if field.minimum.is_some() != field.maximum.is_some()
            || field.present == 0 && field.minimum.is_some()
        {
            return Err(limit("typed statistics bounds are inconsistent"));
        }
        let keep_bounds = field
            .minimum
            .zip(field.maximum)
            .is_some_and(|(minimum, maximum)| {
                minimum.len() <= MAX_BOUND_BYTES && maximum.len() <= MAX_BOUND_BYTES
            });
        let (minimum, maximum) = if keep_bounds {
            (field.minimum, field.maximum)
        } else {
            (None, None)
        };
        data_bytes = data_bytes
            .checked_add(minimum.map_or(0, <[u8]>::len))
            .and_then(|bytes| bytes.checked_add(maximum.map_or(0, <[u8]>::len)))
            .ok_or_else(|| limit("typed statistics bound bytes overflow"))?;
        identities.push((
            field.schema_id,
            field.schema_version,
            field.generation,
            field.schema_digest,
        ));
        entries.push((field, minimum, maximum));
        prior = Some(key);
    }
    if checked_schema_set_digest(identities.into_iter())? != expected_schema_set {
        return Err(limit("typed statistics schema-set digest is inconsistent"));
    }
    let total = data_start
        .checked_add(data_bytes)
        .and_then(|bytes| bytes.checked_add(FOOTER_BYTES))
        .filter(|bytes| *bytes <= maximum_bytes)
        .ok_or_else(|| limit("typed statistics pack exceeds its hard limit"))?;
    let mut directory = Vec::new();
    directory
        .try_reserve_exact(directory_bytes)
        .map_err(|_| limit("typed statistics directory allocation failed"))?;
    let mut data = Vec::new();
    data.try_reserve_exact(data_bytes)
        .map_err(|_| limit("typed statistics data allocation failed"))?;
    let mut cursor = data_start;
    for (field, minimum, maximum) in entries {
        let mut entry = [0_u8; ENTRY_BYTES];
        put_u32(&mut entry, 0, field.schema_id);
        put_u16(&mut entry, 4, field.schema_version);
        entry[6] = field.kind as u8;
        entry[7] = (u8::from(minimum.is_some()) * MINIMUM_PRESENT)
            | (u8::from(maximum.is_some()) * MAXIMUM_PRESENT);
        put_u64(&mut entry, 8, field.generation);
        put_u32(&mut entry, 16, field.field_id);
        put_u32(&mut entry, 20, to_u32(field.present)?);
        entry[24..56].copy_from_slice(&field.schema_digest);
        put_u64(&mut entry, 56, to_u64(cursor)?);
        put_u32(&mut entry, 64, to_u32(minimum.map_or(0, <[u8]>::len))?);
        let maximum_offset = cursor
            .checked_add(minimum.map_or(0, <[u8]>::len))
            .ok_or_else(|| limit("typed statistics maximum offset overflows"))?;
        put_u32(&mut entry, 68, to_u32(maximum.map_or(0, <[u8]>::len))?);
        put_u64(&mut entry, 72, to_u64(maximum_offset)?);
        let bound_start = data.len();
        let mut hasher = cognivium_common::checksum::Hasher::new();
        if let Some(minimum) = minimum {
            hasher.update(minimum);
            data.extend_from_slice(minimum);
        }
        if let Some(maximum) = maximum {
            hasher.update(maximum);
            data.extend_from_slice(maximum);
        }
        put_u32(&mut entry, 80, hasher.finalize());
        let mut strong = blake3::Hasher::new();
        strong.update(b"cognivium.typed-statistics.bounds.v1\0");
        strong.update(&data[bound_start..]);
        entry[88..96].copy_from_slice(&strong.finalize().as_bytes()[..8]);
        cursor = maximum_offset
            .checked_add(maximum.map_or(0, <[u8]>::len))
            .ok_or_else(|| limit("typed statistics field end overflows"))?;
        directory.extend_from_slice(&entry);
    }
    let mut header = [0_u8; HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    put_u16(&mut header, 8, VERSION);
    put_u32(&mut header, 12, to_u32(rows)?);
    put_u32(&mut header, 16, to_u32(count)?);
    header[20..52].copy_from_slice(&expected_schema_set);
    put_u32(&mut header, 52, to_u32(directory_bytes)?);
    let header_crc = cognivium_common::checksum::hash(&header[..56]);
    put_u32(&mut header, 56, header_crc);
    put_u32(
        &mut header,
        60,
        cognivium_common::checksum::hash(&directory),
    );
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(total)
        .map_err(|_| limit("typed statistics pack allocation failed"))?;
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&directory);
    bytes.extend_from_slice(&data);
    let digest = *blake3::hash(&bytes).as_bytes();
    bytes.extend_from_slice(FOOTER_MAGIC);
    bytes.extend_from_slice(&digest);
    let footer_crc = cognivium_common::checksum::hash(&bytes[total - FOOTER_BYTES..]);
    bytes.extend_from_slice(&footer_crc.to_le_bytes());
    debug_assert_eq!(bytes.len(), total);
    projection_statistics_decode_memory_bound(&bytes, count, maximum_bytes)?;
    Ok(bytes)
}

pub(crate) fn decode_projection_statistics(
    bytes: &[u8],
    maximum_rows: usize,
    maximum_fields: usize,
    maximum_bytes: usize,
) -> Result<DecodedProjectionStatistics> {
    if bytes.len() < HEADER_BYTES + ENTRY_BYTES + FOOTER_BYTES || bytes.len() > maximum_bytes {
        return Err(corrupt("typed statistics envelope length is invalid"));
    }
    let header = &bytes[..HEADER_BYTES];
    if &header[..8] != MAGIC
        || read_u16(header, 8)? != VERSION
        || read_u16(header, 10)? != 0
        || read_u32(header, 56)? != cognivium_common::checksum::hash(&header[..56])
    {
        return Err(corrupt("typed statistics header is invalid"));
    }
    let rows = to_usize(read_u32(header, 12)?.into())?;
    let count = to_usize(read_u32(header, 16)?.into())?;
    let directory_bytes = to_usize(read_u32(header, 52)?.into())?;
    if rows == 0
        || rows > maximum_rows
        || count == 0
        || count > maximum_fields
        || directory_bytes != count.saturating_mul(ENTRY_BYTES)
    {
        return Err(corrupt("typed statistics counts exceed configured limits"));
    }
    let data_start = HEADER_BYTES
        .checked_add(directory_bytes)
        .ok_or_else(|| corrupt("typed statistics data offset overflows"))?;
    let footer_start = bytes.len() - FOOTER_BYTES;
    if data_start > footer_start
        || read_u32(header, 60)?
            != cognivium_common::checksum::hash(&bytes[HEADER_BYTES..data_start])
    {
        return Err(corrupt("typed statistics directory is invalid"));
    }
    let footer = &bytes[footer_start..];
    if &footer[..8] != FOOTER_MAGIC
        || read_u32(footer, 40)? != cognivium_common::checksum::hash(&footer[..40])
        || blake3::hash(&bytes[..footer_start]).as_bytes() != &footer[8..40]
    {
        return Err(corrupt("typed statistics footer or digest is invalid"));
    }
    let mut fields = Vec::new();
    fields
        .try_reserve_exact(count)
        .map_err(|_| limit("typed statistics decoded allocation failed"))?;
    let mut prior = None;
    let mut cursor = data_start;
    let mut identities = Vec::new();
    identities
        .try_reserve_exact(count)
        .map_err(|_| limit("typed statistics identity allocation failed"))?;
    for index in 0..count {
        let entry = &bytes[HEADER_BYTES + index * ENTRY_BYTES..][..ENTRY_BYTES];
        let schema_id = read_u32(entry, 0)?;
        let schema_version = read_u16(entry, 4)?;
        let kind = TypedValueKind::from_tag(entry[6])?;
        let flags = entry[7];
        let generation = read_u64(entry, 8)?;
        let field_id = read_u32(entry, 16)?;
        let present = to_usize(read_u32(entry, 20)?.into())?;
        let schema_digest: [u8; 32] = entry[24..56].try_into().unwrap();
        let minimum_offset = to_usize(read_u64(entry, 56)?)?;
        let minimum_len = to_usize(read_u32(entry, 64)?.into())?;
        let maximum_len = to_usize(read_u32(entry, 68)?.into())?;
        let maximum_offset = to_usize(read_u64(entry, 72)?)?;
        let key = (schema_id, schema_version, field_id);
        if schema_id == 0
            || schema_version == 0
            || generation == 0
            || field_id == 0
            || present > rows
            || flags & !(MINIMUM_PRESENT | MAXIMUM_PRESENT) != 0
            || entry[84..88] != [0; 4]
            || prior.is_some_and(|prior| prior >= key)
            || minimum_offset != cursor
            || maximum_offset != minimum_offset.saturating_add(minimum_len)
            || flags & MINIMUM_PRESENT == 0 && minimum_len != 0
            || flags & MAXIMUM_PRESENT == 0 && maximum_len != 0
            || minimum_len > MAX_BOUND_BYTES
            || maximum_len > MAX_BOUND_BYTES
        {
            return Err(corrupt("typed statistics directory entry is non-canonical"));
        }
        let end = maximum_offset
            .checked_add(maximum_len)
            .filter(|end| *end <= footer_start)
            .ok_or_else(|| corrupt("typed statistics bounds range is invalid"))?;
        let minimum_bytes = &bytes[minimum_offset..maximum_offset];
        let maximum_bytes = &bytes[maximum_offset..end];
        let mut checksum = cognivium_common::checksum::Hasher::new();
        checksum.update(minimum_bytes);
        checksum.update(maximum_bytes);
        let mut strong = blake3::Hasher::new();
        strong.update(b"cognivium.typed-statistics.bounds.v1\0");
        strong.update(minimum_bytes);
        strong.update(maximum_bytes);
        if checksum.finalize() != read_u32(entry, 80)?
            || strong.finalize().as_bytes()[..8] != entry[88..96]
        {
            return Err(corrupt("typed statistics bounds checksum is invalid"));
        }
        let minimum = (flags & MINIMUM_PRESENT != 0)
            .then(|| decode_bound(kind, minimum_bytes))
            .transpose()?;
        let maximum = (flags & MAXIMUM_PRESENT != 0)
            .then(|| decode_bound(kind, maximum_bytes))
            .transpose()?;
        let statistics = TypedColumnStatistics {
            kind,
            rows,
            present,
            minimum,
            maximum,
        };
        statistics.validate()?;
        fields.push(ProjectionFieldStatistics {
            schema_id,
            schema_version,
            generation,
            schema_digest,
            field_id,
            statistics,
        });
        identities.push((schema_id, schema_version, generation, schema_digest));
        prior = Some(key);
        cursor = end;
    }
    let expected_schema_set: [u8; 32] = header[20..52].try_into().unwrap();
    if cursor != footer_start
        || checked_schema_set_digest(identities.into_iter())? != expected_schema_set
    {
        return Err(corrupt("typed statistics bounds do not cover the pack"));
    }
    Ok(DecodedProjectionStatistics {
        rows,
        schema_set_digest: expected_schema_set,
        fields,
    })
}

pub(crate) fn projection_statistics_decode_memory_bound(
    bytes: &[u8],
    maximum_fields: usize,
    maximum_bytes: usize,
) -> Result<usize> {
    let header = bytes
        .get(..HEADER_BYTES)
        .ok_or_else(|| corrupt("typed statistics header is truncated"))?;
    let count = to_usize(read_u32(header, 16)?.into())?;
    if bytes.len() > maximum_bytes || count == 0 || count > maximum_fields {
        return Err(limit(
            "typed statistics decode bound exceeds configured limits",
        ));
    }
    bytes
        .len()
        .checked_mul(2)
        .and_then(|bound| {
            count
                .checked_mul(std::mem::size_of::<ProjectionFieldStatistics>())
                .and_then(|fields| bound.checked_add(fields))
        })
        .filter(|bound| *bound <= maximum_bytes)
        .ok_or_else(|| limit("typed statistics decoded memory exceeds its hard limit"))
}

pub(crate) fn validate_statistics_against_pack(
    statistics: &DecodedProjectionStatistics,
    pack: &DecodedProjectionPack,
) -> Result<()> {
    if statistics.rows != pack.rows
        || statistics.schema_set_digest != pack.schema_set_digest
        || statistics.fields.len() != pack.columns.len()
    {
        return Err(corrupt("typed statistics do not match the value pack"));
    }
    for (field, column) in statistics.fields.iter().zip(&pack.columns) {
        let expected = statistics_from_values(column.kind, &column.values)?;
        if field.schema_id != column.schema_id
            || field.schema_version != column.schema_version
            || field.generation != column.generation
            || field.schema_digest != column.schema_digest
            || field.field_id != column.field_id
            || field.statistics != expected
        {
            return Err(corrupt(
                "typed statistics field does not match its value column",
            ));
        }
    }
    Ok(())
}

fn statistics_from_values(
    kind: TypedValueKind,
    values: &[Option<TypedColumnValue>],
) -> Result<TypedColumnStatistics> {
    let count = values.iter().filter(|value| value.is_some()).count();
    let mut present = values.iter().filter_map(Option::as_ref);
    let first = present.next().cloned();
    let (minimum, maximum) = if let Some(first) = first {
        let (minimum, maximum) = present
            .fold((first.clone(), first), |(minimum, maximum), value| {
                (minimum.min(value.clone()), maximum.max(value.clone()))
            });
        let minimum = (minimum.value_bytes() <= MAX_BOUND_BYTES).then_some(minimum);
        let maximum = (maximum.value_bytes() <= MAX_BOUND_BYTES).then_some(maximum);
        if minimum.is_some() != maximum.is_some() {
            (None, None)
        } else {
            (minimum, maximum)
        }
    } else {
        (None, None)
    };
    let statistics = TypedColumnStatistics {
        kind,
        rows: values.len(),
        present: count,
        minimum,
        maximum,
    };
    statistics.validate()?;
    Ok(statistics)
}

fn checked_schema_set_digest(
    entries: impl Iterator<Item = (u32, u16, u64, [u8; 32])>,
) -> Result<[u8; 32]> {
    let mut identities = BTreeMap::new();
    for (schema_id, schema_version, generation, digest) in entries {
        match identities.entry((schema_id, schema_version)) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((generation, digest));
            }
            std::collections::btree_map::Entry::Occupied(entry)
                if *entry.get() != (generation, digest) =>
            {
                return Err(corrupt(
                    "typed statistics fields disagree on schema identity",
                ));
            }
            std::collections::btree_map::Entry::Occupied(_) => {}
        }
    }
    Ok(schema_set_digest(
        identities
            .into_iter()
            .map(|((id, version), (_, digest))| (id, version, digest)),
    ))
}

fn decode_bound(kind: TypedValueKind, bytes: &[u8]) -> Result<TypedColumnValue> {
    Ok(match kind {
        TypedValueKind::Boolean if bytes.len() == 1 && bytes[0] <= 1 => {
            TypedColumnValue::Boolean(bytes[0] != 0)
        }
        TypedValueKind::SignedInteger | TypedValueKind::TimestampMillis if bytes.len() == 8 => {
            let ordered = u64::from_be_bytes(bytes.try_into().unwrap());
            let value = (ordered ^ (1_u64 << 63)) as i64;
            if kind == TypedValueKind::SignedInteger {
                TypedColumnValue::SignedInteger(value)
            } else {
                TypedColumnValue::TimestampMillis(value)
            }
        }
        TypedValueKind::UnsignedInteger if bytes.len() == 8 => {
            TypedColumnValue::UnsignedInteger(u64::from_be_bytes(bytes.try_into().unwrap()))
        }
        TypedValueKind::FiniteFloat if bytes.len() == 8 => {
            let value = FiniteF64::from_ordered_bits(u64::from_be_bytes(bytes.try_into().unwrap()));
            if !value.get().is_finite() {
                return Err(corrupt("typed statistics float is non-finite"));
            }
            TypedColumnValue::FiniteFloat(value)
        }
        TypedValueKind::Utf8String => TypedColumnValue::Utf8String(
            std::str::from_utf8(bytes)
                .map_err(|_| corrupt("typed statistics bound is invalid UTF-8"))?
                .to_owned(),
        ),
        TypedValueKind::ResourceReference => {
            let value = std::str::from_utf8(bytes)
                .map_err(|_| corrupt("typed statistics reference is invalid UTF-8"))?
                .to_owned();
            if value.trim().is_empty() {
                return Err(corrupt("typed statistics reference is empty"));
            }
            TypedColumnValue::ResourceReference(value)
        }
        _ => return Err(corrupt("typed statistics bound encoding is invalid")),
    })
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
        .ok_or_else(|| corrupt("typed statistics integer is truncated"))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset + 4)
        .map(|value| u32::from_le_bytes(value.try_into().unwrap()))
        .ok_or_else(|| corrupt("typed statistics integer is truncated"))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset + 8)
        .map(|value| u64::from_le_bytes(value.try_into().unwrap()))
        .ok_or_else(|| corrupt("typed statistics integer is truncated"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("typed statistics integer exceeds u32"))
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("typed statistics integer exceeds u64"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| corrupt("typed statistics integer exceeds address space"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_STATISTICS_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_STATISTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::typed::format::DecodedProjectionColumn;
    use crate::{TypedColumnEncodingLimits, encode_typed_column};

    fn artifacts(
        values: &[Option<TypedColumnValue>],
        kind: TypedValueKind,
    ) -> (Vec<u8>, DecodedProjectionPack) {
        let encoded =
            encode_typed_column(kind, values, &TypedColumnEncodingLimits::default()).unwrap();
        let digest = [9; 32];
        let schema_set = schema_set_digest(std::iter::once((7, 1, digest)));
        let statistics = encode_projection_statistics(
            values.len(),
            schema_set,
            std::iter::once(ProjectionStatisticsSource {
                schema_id: 7,
                schema_version: 1,
                generation: 3,
                schema_digest: digest,
                field_id: 4,
                kind,
                present: encoded.present,
                minimum: encoded.minimum.as_deref(),
                maximum: encoded.maximum.as_deref(),
            }),
            1_000_000,
        )
        .unwrap();
        let pack = DecodedProjectionPack {
            rows: values.len(),
            schema_set_digest: schema_set,
            columns: vec![DecodedProjectionColumn {
                schema_id: 7,
                schema_version: 1,
                generation: 3,
                schema_digest: digest,
                field_id: 4,
                kind,
                values: values.to_vec(),
            }],
        };
        (statistics, pack)
    }

    #[test]
    fn statistics_round_trip_and_cross_validate_all_scalar_shapes() {
        for (kind, values) in [
            (
                TypedValueKind::Boolean,
                vec![None, Some(TypedColumnValue::Boolean(false))],
            ),
            (
                TypedValueKind::SignedInteger,
                vec![
                    Some(TypedColumnValue::SignedInteger(-9)),
                    None,
                    Some(TypedColumnValue::SignedInteger(8)),
                ],
            ),
            (
                TypedValueKind::UnsignedInteger,
                vec![
                    Some(TypedColumnValue::UnsignedInteger(0)),
                    Some(TypedColumnValue::UnsignedInteger(u64::MAX)),
                ],
            ),
            (
                TypedValueKind::TimestampMillis,
                vec![Some(TypedColumnValue::TimestampMillis(-1)), None],
            ),
            (
                TypedValueKind::FiniteFloat,
                vec![
                    Some(TypedColumnValue::FiniteFloat(FiniteF64::new(-0.0).unwrap())),
                    Some(TypedColumnValue::FiniteFloat(FiniteF64::new(3.5).unwrap())),
                ],
            ),
            (
                TypedValueKind::Utf8String,
                vec![
                    Some(TypedColumnValue::Utf8String("alpha".into())),
                    Some(TypedColumnValue::Utf8String("中文".into())),
                ],
            ),
            (
                TypedValueKind::ResourceReference,
                vec![
                    None,
                    Some(TypedColumnValue::ResourceReference("resource:1".into())),
                ],
            ),
        ] {
            let (bytes, pack) = artifacts(&values, kind);
            let decoded = decode_projection_statistics(&bytes, 100, 10, 1_000_000).unwrap();
            assert_eq!(decoded.fields[0].statistics.rows, values.len());
            assert_eq!(
                decoded.fields[0].statistics.null_count(),
                values.iter().filter(|value| value.is_none()).count()
            );
            validate_statistics_against_pack(&decoded, &pack).unwrap();
        }
    }

    #[test]
    fn long_string_bounds_are_explicitly_unavailable() {
        let values = vec![Some(TypedColumnValue::Utf8String("x".repeat(300)))];
        let (bytes, pack) = artifacts(&values, TypedValueKind::Utf8String);
        let decoded = decode_projection_statistics(&bytes, 10, 10, 1_000_000).unwrap();
        assert_eq!(decoded.fields[0].statistics.minimum, None);
        assert_eq!(decoded.fields[0].statistics.maximum, None);
        validate_statistics_against_pack(&decoded, &pack).unwrap();
    }

    #[test]
    fn empty_string_is_a_present_exact_bound() {
        let values = vec![Some(TypedColumnValue::Utf8String(String::new())), None];
        let (bytes, pack) = artifacts(&values, TypedValueKind::Utf8String);
        let decoded = decode_projection_statistics(&bytes, 10, 10, 1_000_000).unwrap();
        assert_eq!(
            decoded.fields[0].statistics.minimum,
            Some(TypedColumnValue::Utf8String(String::new()))
        );
        assert_eq!(
            decoded.fields[0].statistics.maximum,
            Some(TypedColumnValue::Utf8String(String::new()))
        );
        validate_statistics_against_pack(&decoded, &pack).unwrap();
    }

    #[test]
    fn all_null_column_has_counts_without_bounds() {
        let values = vec![None, None, None];
        let (bytes, pack) = artifacts(&values, TypedValueKind::UnsignedInteger);
        let decoded = decode_projection_statistics(&bytes, 10, 10, 1_000_000).unwrap();
        assert_eq!(decoded.fields[0].statistics.present, 0);
        assert_eq!(decoded.fields[0].statistics.null_count(), values.len());
        assert_eq!(decoded.fields[0].statistics.minimum, None);
        assert_eq!(decoded.fields[0].statistics.maximum, None);
        validate_statistics_against_pack(&decoded, &pack).unwrap();
    }

    #[test]
    fn corruption_and_value_mismatch_fail_closed() {
        let values = vec![Some(TypedColumnValue::UnsignedInteger(4)), None];
        let (bytes, mut pack) = artifacts(&values, TypedValueKind::UnsignedInteger);
        let mut damaged = bytes.clone();
        damaged[HEADER_BYTES + 20] ^= 1;
        assert_eq!(
            decode_projection_statistics(&damaged, 10, 10, 1_000_000)
                .unwrap_err()
                .code,
            "TYPED_STATISTICS_CORRUPT"
        );
        let decoded = decode_projection_statistics(&bytes, 10, 10, 1_000_000).unwrap();
        pack.columns[0].values[0] = Some(TypedColumnValue::UnsignedInteger(5));
        assert_eq!(
            validate_statistics_against_pack(&decoded, &pack)
                .unwrap_err()
                .code,
            "TYPED_STATISTICS_CORRUPT"
        );
    }

    #[test]
    fn encoder_rejects_fields_that_disagree_on_schema_generation() {
        let digest = [7; 32];
        let schema_set = schema_set_digest(std::iter::once((4, 1, digest)));
        let bound = 3_u64.to_be_bytes();
        let error = encode_projection_statistics(
            1,
            schema_set,
            [
                ProjectionStatisticsSource {
                    schema_id: 4,
                    schema_version: 1,
                    generation: 1,
                    schema_digest: digest,
                    field_id: 1,
                    kind: TypedValueKind::UnsignedInteger,
                    present: 1,
                    minimum: Some(&bound),
                    maximum: Some(&bound),
                },
                ProjectionStatisticsSource {
                    schema_id: 4,
                    schema_version: 1,
                    generation: 2,
                    schema_digest: digest,
                    field_id: 2,
                    kind: TypedValueKind::UnsignedInteger,
                    present: 1,
                    minimum: Some(&bound),
                    maximum: Some(&bound),
                },
            ]
            .into_iter(),
            1_000_000,
        )
        .unwrap_err();
        assert_eq!(error.code, "TYPED_STATISTICS_CORRUPT");
    }

    #[test]
    fn statistics_encoding_is_golden() {
        let values = vec![Some(TypedColumnValue::SignedInteger(-1)), None];
        let (bytes, _) = artifacts(&values, TypedValueKind::SignedInteger);
        assert_eq!(
            blake3::hash(&bytes).to_hex().as_str(),
            "29ebde8f171d7943da7589bdb83dc73d208c0ed730b077384288de747977fe69"
        );
    }
}
