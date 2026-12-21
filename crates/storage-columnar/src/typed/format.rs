use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};

use crate::{PhysicalRow, RowOperation};

use super::{
    EncodedTypedColumn, TypedColumnEncodingLimits, TypedColumnValue, TypedProjectionRegistry,
    TypedProjectionSource, TypedValueKind, decode_typed_column, encode_projection_statistics,
    encode_typed_column,
};
use crate::typed::ProjectionStatisticsSource;

const MAGIC: &[u8; 8] = b"CVTPPK01";
const FOOTER_MAGIC: &[u8; 8] = b"CVTPPF01";
const LEGACY_VERSION: u16 = 1;
const VERSION: u16 = 2;
pub(crate) const HEADER_BYTES: usize = 64;
const ENTRY_BYTES: usize = 96;
const FOOTER_BYTES: usize = 44;
pub(crate) const MIN_PACK_BYTES: usize = HEADER_BYTES + ENTRY_BYTES + FOOTER_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProjectionPackVersion {
    LegacyV1,
    SelectiveV2,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FieldKey {
    schema_id: u32,
    schema_version: u16,
    field_id: u32,
}

#[derive(Debug)]
struct FieldBuilder {
    generation: u64,
    schema_digest: [u8; 32],
    kind: TypedValueKind,
    values: Vec<Option<TypedColumnValue>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedProjectionColumn {
    pub schema_id: u32,
    pub schema_version: u16,
    pub generation: u64,
    pub schema_digest: [u8; 32],
    pub field_id: u32,
    pub kind: TypedValueKind,
    pub values: Vec<Option<TypedColumnValue>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedProjectionPack {
    pub rows: usize,
    pub schema_set_digest: [u8; 32],
    pub columns: Vec<DecodedProjectionColumn>,
}

#[derive(Debug)]
pub(crate) struct EncodedProjectionArtifacts {
    pub pack: Vec<u8>,
    pub statistics: Vec<u8>,
    pub projected_value_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProjectionDirectoryEntry {
    pub schema_id: u32,
    pub schema_version: u16,
    pub generation: u64,
    pub schema_digest: [u8; 32],
    pub field_id: u32,
    pub kind: TypedValueKind,
    pub offset: usize,
    pub length: usize,
    pub logical_bytes: usize,
    pub crc32: u32,
    pub decoded_crc32: u32,
    pub digest_prefix: [u8; 8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedProjectionDirectory {
    pub version: ProjectionPackVersion,
    pub rows: usize,
    pub schema_set_digest: [u8; 32],
    pub entries: Vec<ProjectionDirectoryEntry>,
}

#[cfg(test)]
pub(crate) fn encode_projection_pack(
    rows: &[PhysicalRow],
    registry: &TypedProjectionRegistry,
    max_fields: usize,
    max_encoded_bytes: usize,
) -> Result<Option<Vec<u8>>> {
    Ok(
        encode_projection_artifacts(rows, registry, max_fields, max_encoded_bytes)?
            .map(|artifacts| artifacts.pack),
    )
}

pub(crate) fn encode_projection_artifacts(
    rows: &[PhysicalRow],
    registry: &TypedProjectionRegistry,
    max_fields: usize,
    max_encoded_bytes: usize,
) -> Result<Option<EncodedProjectionArtifacts>> {
    if max_fields == 0 {
        return Err(limit("typed projection pack limits are invalid"));
    }
    let mut builders = BTreeMap::<FieldKey, FieldBuilder>::new();
    let mut projected_value_bytes = 0_usize;
    for (row_index, row) in rows.iter().enumerate() {
        if row.operation == RowOperation::Delete {
            continue;
        }
        let Some(schema) = registry.schema_for(&row.type_url, row.schema_version) else {
            continue;
        };
        if builders.is_empty()
            || !builders.keys().any(|key| {
                key.schema_id == schema.schema_id && key.schema_version == schema.version
            })
        {
            if builders.len().saturating_add(schema.fields.len()) > max_fields {
                return Err(limit("typed projection field count exceeds its hard limit"));
            }
            for field in &schema.fields {
                let mut values = Vec::new();
                values
                    .try_reserve_exact(rows.len())
                    .map_err(|_| limit("typed projection row slots allocation failed"))?;
                values.resize(rows.len(), None);
                builders.insert(
                    FieldKey {
                        schema_id: schema.schema_id,
                        schema_version: schema.version,
                        field_id: field.field_id,
                    },
                    FieldBuilder {
                        generation: schema.generation,
                        schema_digest: schema.digest(),
                        kind: field.kind,
                        values,
                    },
                );
            }
        }
        let projected = registry
            .project(TypedProjectionSource {
                type_url: &row.type_url,
                schema_version: row.schema_version,
                payload: &row.payload,
            })?
            .ok_or_else(|| corrupt("selected typed schema disappeared during projection"))?;
        if projected.schema_digest != schema.digest() {
            return Err(corrupt(
                "typed projector returned a different schema digest",
            ));
        }
        let row_value_bytes = projected
            .values
            .iter()
            .filter_map(Option::as_ref)
            .try_fold(0_usize, |total, value| {
                total
                    .checked_add(value.value_bytes())
                    .ok_or_else(|| limit("typed projected value bytes overflow"))
            })?;
        projected_value_bytes = projected_value_bytes
            .checked_add(row_value_bytes)
            .filter(|bytes| *bytes <= max_encoded_bytes)
            .ok_or_else(|| limit("typed projected values exceed their memory hard limit"))?;
        for (field, value) in schema.fields.iter().zip(projected.values) {
            let key = FieldKey {
                schema_id: schema.schema_id,
                schema_version: schema.version,
                field_id: field.field_id,
            };
            let builder = builders
                .get_mut(&key)
                .ok_or_else(|| corrupt("typed projection field builder is missing"))?;
            builder.values[row_index] = value;
        }
    }
    if builders.is_empty() {
        return Ok(None);
    }
    if max_encoded_bytes < HEADER_BYTES + FOOTER_BYTES {
        return Err(limit("typed projection pack byte limit is too small"));
    }
    let encoding_limits = TypedColumnEncodingLimits {
        max_rows: rows.len().max(1),
        max_value_bytes: max_encoded_bytes,
        max_dictionary_entries: rows.len().max(1),
        max_dictionary_bytes: max_encoded_bytes,
        max_encoded_bytes,
        integer_encoding: super::TypedIntegerEncoding::FixedWidth,
    };
    let mut columns = Vec::new();
    columns
        .try_reserve_exact(builders.len())
        .map_err(|_| limit("typed encoded column list allocation failed"))?;
    for (key, builder) in builders {
        let encoded = encode_typed_column(builder.kind, &builder.values, &encoding_limits)?;
        columns.push((key, builder, encoded));
    }
    encode_pack(
        rows.len(),
        columns,
        max_encoded_bytes,
        projected_value_bytes,
    )
    .map(Some)
}

fn encode_pack(
    rows: usize,
    columns: Vec<(FieldKey, FieldBuilder, EncodedTypedColumn)>,
    maximum: usize,
    projected_value_bytes: usize,
) -> Result<EncodedProjectionArtifacts> {
    let directory_bytes = columns
        .len()
        .checked_mul(ENTRY_BYTES)
        .ok_or_else(|| limit("typed pack directory size overflow"))?;
    let data_start = HEADER_BYTES
        .checked_add(directory_bytes)
        .ok_or_else(|| limit("typed pack data offset overflow"))?;
    let data_bytes = columns.iter().try_fold(0usize, |total, (_, _, column)| {
        total
            .checked_add(column.bytes.len())
            .ok_or_else(|| limit("typed pack data size overflow"))
    })?;
    let total = data_start
        .checked_add(data_bytes)
        .and_then(|value| value.checked_add(FOOTER_BYTES))
        .ok_or_else(|| limit("typed pack size overflow"))?;
    if total > maximum || columns.len() > u32::MAX as usize {
        return Err(limit("typed pack exceeds its encoded hard limit"));
    }
    let schema_set_digest = schema_set_digest(
        columns
            .iter()
            .map(|(key, builder, _)| (key.schema_id, key.schema_version, builder.schema_digest)),
    );
    let statistics = encode_projection_statistics(
        rows,
        schema_set_digest,
        columns
            .iter()
            .map(|(key, builder, column)| ProjectionStatisticsSource {
                schema_id: key.schema_id,
                schema_version: key.schema_version,
                generation: builder.generation,
                schema_digest: builder.schema_digest,
                field_id: key.field_id,
                kind: builder.kind,
                present: column.present,
                minimum: column.minimum.as_deref(),
                maximum: column.maximum.as_deref(),
            }),
        maximum,
    )?;
    if total
        .checked_add(statistics.len())
        .is_none_or(|combined| combined > maximum)
    {
        return Err(limit(
            "typed projection pack and statistics exceed their encoded hard limit",
        ));
    }
    let mut directory = Vec::new();
    directory
        .try_reserve_exact(directory_bytes)
        .map_err(|_| limit("typed pack directory allocation failed"))?;
    let mut data_offset = data_start;
    for (key, builder, column) in &columns {
        let mut entry = [0_u8; ENTRY_BYTES];
        put_u32(&mut entry, 0, key.schema_id);
        put_u16(&mut entry, 4, key.schema_version);
        entry[6] = builder.kind as u8;
        put_u64(&mut entry, 8, builder.generation);
        put_u32(&mut entry, 16, key.field_id);
        entry[24..56].copy_from_slice(&builder.schema_digest);
        put_u64(&mut entry, 56, to_u64(data_offset)?);
        put_u64(&mut entry, 64, to_u64(column.bytes.len())?);
        put_u64(&mut entry, 72, to_u64(column.logical_value_bytes)?);
        put_u32(&mut entry, 80, column.crc32);
        put_u32(&mut entry, 84, column.decoded_crc32);
        entry[88..].copy_from_slice(&column.digest[..8]);
        directory.extend_from_slice(&entry);
        data_offset = data_offset
            .checked_add(column.bytes.len())
            .ok_or_else(|| limit("typed pack column offset overflow"))?;
    }
    let mut header = [0_u8; HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    put_u16(&mut header, 8, VERSION);
    put_u32(&mut header, 12, to_u32(rows)?);
    put_u32(&mut header, 16, to_u32(columns.len())?);
    header[20..52].copy_from_slice(&schema_set_digest);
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
        .map_err(|_| limit("typed pack output allocation failed"))?;
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&directory);
    for (_, _, column) in columns {
        bytes.extend_from_slice(&column.bytes);
    }
    let digest = *blake3::hash(&bytes).as_bytes();
    bytes.extend_from_slice(FOOTER_MAGIC);
    bytes.extend_from_slice(&digest);
    let footer_crc = cognivium_common::checksum::hash(&bytes[total - FOOTER_BYTES..]);
    bytes.extend_from_slice(&footer_crc.to_le_bytes());
    debug_assert_eq!(bytes.len(), total);
    Ok(EncodedProjectionArtifacts {
        pack: bytes,
        statistics,
        projected_value_bytes,
    })
}

pub(crate) fn decode_projection_pack(
    bytes: &[u8],
    maximum_rows: usize,
    maximum_fields: usize,
    maximum_bytes: usize,
) -> Result<DecodedProjectionPack> {
    projection_pack_decode_memory_bound(bytes, maximum_rows, maximum_fields, maximum_bytes)?;
    let footer_start = bytes.len() - FOOTER_BYTES;
    let footer = &bytes[footer_start..];
    if &footer[..8] != FOOTER_MAGIC
        || cognivium_common::checksum::hash(&footer[..40]) != read_u32(footer, 40)?
        || blake3::hash(&bytes[..footer_start]).as_bytes() != &footer[8..40]
    {
        return Err(corrupt("typed projection pack footer or digest is invalid"));
    }
    let prefix_len = projection_directory_prefix_len(
        &bytes[..HEADER_BYTES],
        bytes.len(),
        maximum_rows,
        maximum_fields,
        maximum_bytes,
    )?;
    let directory = decode_projection_directory(
        &bytes[..prefix_len],
        bytes.len(),
        maximum_rows,
        maximum_fields,
        maximum_bytes,
    )?;
    let mut columns = Vec::new();
    columns
        .try_reserve_exact(directory.entries.len())
        .map_err(|_| limit("typed projection decoded directory allocation failed"))?;
    for entry in &directory.entries {
        let end = entry
            .offset
            .checked_add(entry.length)
            .ok_or_else(|| corrupt("typed projection column range overflows"))?;
        columns.push(decode_projection_column(
            entry,
            &bytes[entry.offset..end],
            directory.rows,
            maximum_bytes,
        )?);
    }
    Ok(DecodedProjectionPack {
        rows: directory.rows,
        schema_set_digest: directory.schema_set_digest,
        columns,
    })
}

pub(crate) fn projection_directory_prefix_len(
    header: &[u8],
    pack_length: usize,
    maximum_rows: usize,
    maximum_fields: usize,
    maximum_bytes: usize,
) -> Result<usize> {
    if header.len() != HEADER_BYTES
        || pack_length < HEADER_BYTES + FOOTER_BYTES
        || pack_length > maximum_bytes
        || &header[..8] != MAGIC
        || read_u16(header, 10)? != 0
        || read_u32(header, 56)? != cognivium_common::checksum::hash(&header[..56])
    {
        return Err(corrupt("typed projection pack header is invalid"));
    }
    match read_u16(header, 8)? {
        LEGACY_VERSION if read_u32(header, 60)? == 0 => {}
        VERSION => {}
        _ => return Err(corrupt("typed projection pack version is unsupported")),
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
        return Err(corrupt(
            "typed projection pack counts exceed configured limits",
        ));
    }
    HEADER_BYTES
        .checked_add(directory_bytes)
        .filter(|end| *end <= pack_length - FOOTER_BYTES)
        .ok_or_else(|| corrupt("typed projection pack directory is truncated"))
}

pub(crate) fn decode_projection_directory(
    prefix: &[u8],
    pack_length: usize,
    maximum_rows: usize,
    maximum_fields: usize,
    maximum_bytes: usize,
) -> Result<DecodedProjectionDirectory> {
    let header = prefix
        .get(..HEADER_BYTES)
        .ok_or_else(|| corrupt("typed projection pack header is truncated"))?;
    let prefix_len = projection_directory_prefix_len(
        header,
        pack_length,
        maximum_rows,
        maximum_fields,
        maximum_bytes,
    )?;
    if prefix.len() != prefix_len {
        return Err(corrupt(
            "typed projection directory prefix length is invalid",
        ));
    }
    let version = match read_u16(header, 8)? {
        LEGACY_VERSION => ProjectionPackVersion::LegacyV1,
        VERSION => ProjectionPackVersion::SelectiveV2,
        _ => unreachable!("header version was validated"),
    };
    let directory_bytes = &prefix[HEADER_BYTES..];
    if version == ProjectionPackVersion::SelectiveV2
        && cognivium_common::checksum::hash(directory_bytes) != read_u32(header, 60)?
    {
        return Err(corrupt("typed projection directory checksum is invalid"));
    }
    let rows = to_usize(read_u32(header, 12)?.into())?;
    let count = to_usize(read_u32(header, 16)?.into())?;
    let expected_schema_set: [u8; 32] = header[20..52].try_into().unwrap();
    let footer_start = pack_length - FOOTER_BYTES;
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(count)
        .map_err(|_| limit("typed projection directory allocation failed"))?;
    let mut expected_offset = prefix_len;
    let mut prior = None;
    let mut schema_identities = BTreeMap::new();
    let mut schema_entries = Vec::new();
    schema_entries
        .try_reserve_exact(count)
        .map_err(|_| limit("typed schema digest allocation failed"))?;
    for index in 0..count {
        let raw = &directory_bytes[index * ENTRY_BYTES..][..ENTRY_BYTES];
        let schema_id = read_u32(raw, 0)?;
        let schema_version = read_u16(raw, 4)?;
        let kind = TypedValueKind::from_tag(raw[6])?;
        let generation = read_u64(raw, 8)?;
        let field_id = read_u32(raw, 16)?;
        let schema_digest: [u8; 32] = raw[24..56].try_into().unwrap();
        let offset = to_usize(read_u64(raw, 56)?)?;
        let length = to_usize(read_u64(raw, 64)?)?;
        let logical_bytes = to_usize(read_u64(raw, 72)?)?;
        let key = (schema_id, schema_version, field_id);
        if schema_id == 0
            || schema_version == 0
            || generation == 0
            || field_id == 0
            || raw[7] != 0
            || raw[20..24] != [0; 4]
            || prior.is_some_and(|prior| prior >= key)
            || offset != expected_offset
        {
            return Err(corrupt("typed projection directory entry is non-canonical"));
        }
        match schema_identities.entry((schema_id, schema_version)) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((generation, schema_digest));
            }
            std::collections::btree_map::Entry::Occupied(entry)
                if *entry.get() != (generation, schema_digest) =>
            {
                return Err(corrupt(
                    "typed projection fields disagree on schema identity",
                ));
            }
            std::collections::btree_map::Entry::Occupied(_) => {}
        }
        let end = offset
            .checked_add(length)
            .filter(|end| *end <= footer_start)
            .ok_or_else(|| corrupt("typed projection column range is invalid"))?;
        entries.push(ProjectionDirectoryEntry {
            schema_id,
            schema_version,
            generation,
            schema_digest,
            field_id,
            kind,
            offset,
            length,
            logical_bytes,
            crc32: read_u32(raw, 80)?,
            decoded_crc32: read_u32(raw, 84)?,
            digest_prefix: raw[88..96].try_into().unwrap(),
        });
        schema_entries.push((schema_id, schema_version, schema_digest));
        prior = Some(key);
        expected_offset = end;
    }
    if expected_offset != footer_start
        || schema_set_digest(schema_entries.into_iter()) != expected_schema_set
    {
        return Err(corrupt(
            "typed projection pack coverage or schema digest is invalid",
        ));
    }
    Ok(DecodedProjectionDirectory {
        version,
        rows,
        schema_set_digest: expected_schema_set,
        entries,
    })
}

pub(crate) fn projection_column_decode_memory_bound(
    entry: &ProjectionDirectoryEntry,
    rows: usize,
    maximum_bytes: usize,
) -> Result<usize> {
    let slots = rows
        .checked_mul(std::mem::size_of::<Option<TypedColumnValue>>())
        .ok_or_else(|| limit("typed decoded value slot estimate overflows"))?;
    slots
        .checked_add(
            entry
                .logical_bytes
                .checked_mul(3)
                .ok_or_else(|| limit("typed decoded string estimate overflows"))?,
        )
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<DecodedProjectionColumn>()))
        .filter(|bytes| *bytes <= maximum_bytes)
        .ok_or_else(|| limit("typed decoded column exceeds its memory hard limit"))
}

pub(crate) fn decode_projection_column(
    entry: &ProjectionDirectoryEntry,
    encoded: &[u8],
    rows: usize,
    maximum_bytes: usize,
) -> Result<DecodedProjectionColumn> {
    if encoded.len() != entry.length || encoded.len() > maximum_bytes {
        return Err(corrupt("typed projection column length is invalid"));
    }
    let inner_digest_start = encoded
        .len()
        .checked_sub(FOOTER_BYTES - 8)
        .ok_or_else(|| corrupt("typed projection inner footer is truncated"))?;
    if cognivium_common::checksum::hash(encoded) != entry.crc32
        || encoded[inner_digest_start..inner_digest_start + 8] != entry.digest_prefix
    {
        return Err(corrupt("typed projection column checksum is invalid"));
    }
    let column_limits = TypedColumnEncodingLimits {
        max_rows: rows,
        max_value_bytes: maximum_bytes,
        max_dictionary_entries: rows,
        max_dictionary_bytes: maximum_bytes,
        max_encoded_bytes: maximum_bytes,
        integer_encoding: super::TypedIntegerEncoding::FixedWidth,
    };
    let values = decode_typed_column(encoded, &column_limits)?;
    if values.len() != rows
        || values
            .iter()
            .filter_map(Option::as_ref)
            .any(|value| value.kind() != entry.kind)
        || decoded_value_bytes(&values)? != entry.logical_bytes
        || decoded_crc(encoded)? != entry.decoded_crc32
    {
        return Err(corrupt(
            "typed projection column declarations are inconsistent",
        ));
    }
    Ok(DecodedProjectionColumn {
        schema_id: entry.schema_id,
        schema_version: entry.schema_version,
        generation: entry.generation,
        schema_digest: entry.schema_digest,
        field_id: entry.field_id,
        kind: entry.kind,
        values,
    })
}

pub(crate) fn projection_pack_decode_memory_bound(
    bytes: &[u8],
    maximum_rows: usize,
    maximum_fields: usize,
    maximum_bytes: usize,
) -> Result<usize> {
    let header = bytes
        .get(..HEADER_BYTES)
        .ok_or_else(|| corrupt("typed projection pack envelope length is invalid"))?;
    let prefix_len = projection_directory_prefix_len(
        header,
        bytes.len(),
        maximum_rows,
        maximum_fields,
        maximum_bytes,
    )?;
    let directory = decode_projection_directory(
        bytes
            .get(..prefix_len)
            .ok_or_else(|| corrupt("typed projection directory is truncated"))?,
        bytes.len(),
        maximum_rows,
        maximum_fields,
        maximum_bytes,
    )?;
    let mut logical = 0_usize;
    for entry in &directory.entries {
        logical = logical
            .checked_add(entry.logical_bytes)
            .ok_or_else(|| limit("typed decoded logical byte estimate overflows"))?;
    }
    let slots = directory
        .rows
        .checked_mul(directory.entries.len())
        .and_then(|values| values.checked_mul(std::mem::size_of::<Option<TypedColumnValue>>()))
        .ok_or_else(|| limit("typed decoded value slot estimate overflows"))?;
    let column_slots = directory
        .entries
        .len()
        .checked_mul(std::mem::size_of::<DecodedProjectionColumn>())
        .ok_or_else(|| limit("typed decoded column slot estimate overflows"))?;
    slots
        .checked_add(
            logical
                .checked_mul(3)
                .ok_or_else(|| limit("typed decoded string estimate overflows"))?,
        )
        .and_then(|bytes| bytes.checked_add(column_slots))
        .filter(|bytes| *bytes <= maximum_bytes)
        .ok_or_else(|| limit("typed decoded pack exceeds its memory hard limit"))
}

pub(crate) fn schema_set_digest(entries: impl Iterator<Item = (u32, u16, [u8; 32])>) -> [u8; 32] {
    let mut unique = BTreeMap::new();
    for (id, version, digest) in entries {
        unique.insert((id, version), digest);
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.typed-projection-pack.schemas.v1\0");
    hasher.update(&(unique.len() as u32).to_le_bytes());
    for ((id, version), digest) in unique {
        hasher.update(&id.to_le_bytes());
        hasher.update(&version.to_le_bytes());
        hasher.update(&digest);
    }
    *hasher.finalize().as_bytes()
}

fn decoded_value_bytes(values: &[Option<TypedColumnValue>]) -> Result<usize> {
    values
        .iter()
        .filter_map(Option::as_ref)
        .try_fold(0usize, |total, value| {
            total
                .checked_add(value.value_bytes())
                .ok_or_else(|| corrupt("typed decoded logical bytes overflow"))
        })
}

fn decoded_crc(encoded: &[u8]) -> Result<u32> {
    // The inner encoding binds this value at a stable header offset. Full
    // decode above has already recomputed and verified it.
    read_u32(encoded, 44)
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
        .ok_or_else(|| corrupt("typed projection integer is truncated"))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset + 4)
        .map(|value| u32::from_le_bytes(value.try_into().unwrap()))
        .ok_or_else(|| corrupt("typed projection integer is truncated"))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset + 8)
        .map(|value| u64::from_le_bytes(value.try_into().unwrap()))
        .ok_or_else(|| corrupt("typed projection integer is truncated"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("typed projection integer exceeds u32"))
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("typed projection integer exceeds u64"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| corrupt("typed projection integer exceeds address space"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_COLUMN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_COLUMN_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;
    use crate::{TypedColumnProjector, TypedField, TypedProjectionSchema, TypedProjectorKey};

    #[derive(Debug)]
    struct Projector;

    impl TypedColumnProjector for Projector {
        fn key(&self) -> TypedProjectorKey {
            TypedProjectorKey::new(9, 1)
        }

        fn project(
            &self,
            source: TypedProjectionSource<'_>,
            _: &TypedProjectionSchema,
            output: &mut Vec<Option<TypedColumnValue>>,
        ) -> Result<()> {
            output.push(Some(TypedColumnValue::Utf8String(
                String::from_utf8(source.payload.to_vec()).unwrap(),
            )));
            output.push(Some(TypedColumnValue::UnsignedInteger(
                source.schema_version.into(),
            )));
            Ok(())
        }
    }

    fn registry() -> TypedProjectionRegistry {
        let mut registry = TypedProjectionRegistry::new();
        registry.register_projector(Arc::new(Projector)).unwrap();
        registry
            .register_schema(
                TypedProjectionSchema::new(
                    4,
                    1,
                    3,
                    TypedProjectorKey::new(9, 1),
                    "typed.test",
                    1,
                    1,
                    vec![
                        TypedField {
                            field_id: 1,
                            name: "name".into(),
                            kind: TypedValueKind::Utf8String,
                            nullable: false,
                            max_value_bytes: 32,
                        },
                        TypedField {
                            field_id: 2,
                            name: "version".into(),
                            kind: TypedValueKind::UnsignedInteger,
                            nullable: false,
                            max_value_bytes: 8,
                        },
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        registry
    }

    fn row(id: &str, operation: RowOperation, payload: &[u8]) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "typed.test".into(),
            schema_version: 1,
            operation,
            payload: payload.to_vec(),
        }
    }

    #[test]
    fn mixed_put_delete_rows_keep_physical_ordinal_alignment() {
        let rows = vec![
            row("a", RowOperation::Put, b"alpha"),
            row("b", RowOperation::Delete, b""),
            row("c", RowOperation::Put, b"gamma"),
        ];
        let encoded = encode_projection_pack(&rows, &registry(), 16, 1_000_000)
            .unwrap()
            .unwrap();
        let decoded = decode_projection_pack(&encoded, 10, 16, 1_000_000).unwrap();
        assert_eq!(decoded.rows, 3);
        assert_eq!(decoded.columns.len(), 2);
        assert_eq!(
            decoded.columns[0].values,
            vec![
                Some(TypedColumnValue::Utf8String("alpha".into())),
                None,
                Some(TypedColumnValue::Utf8String("gamma".into()))
            ]
        );
    }

    #[test]
    fn pack_is_deterministic_and_all_integrity_layers_fail_closed() {
        let rows = vec![row("a", RowOperation::Put, b"alpha")];
        assert_eq!(
            encode_projection_pack(&rows, &registry(), 16, 4)
                .unwrap_err()
                .code,
            "TYPED_COLUMN_LIMIT"
        );
        let first = encode_projection_pack(&rows, &registry(), 16, 1_000_000)
            .unwrap()
            .unwrap();
        let second = encode_projection_pack(&rows, &registry(), 16, 1_000_000)
            .unwrap()
            .unwrap();
        assert_eq!(first, second);
        let mut damaged = first;
        damaged[HEADER_BYTES + ENTRY_BYTES + 8] ^= 1;
        assert_eq!(
            decode_projection_pack(&damaged, 10, 16, 1_000_000)
                .unwrap_err()
                .code,
            "TYPED_COLUMN_CORRUPT"
        );

        let mut non_canonical = second;
        non_canonical[HEADER_BYTES + 7] = 1;
        reseal(&mut non_canonical);
        assert_eq!(
            decode_projection_pack(&non_canonical, 10, 16, 1_000_000)
                .unwrap_err()
                .code,
            "TYPED_COLUMN_CORRUPT"
        );
    }

    #[test]
    fn v2_directory_supports_independent_extent_validation() {
        let rows = vec![row("a", RowOperation::Put, b"alpha")];
        let encoded = encode_projection_pack(&rows, &registry(), 16, 1_000_000)
            .unwrap()
            .unwrap();
        let prefix_len = projection_directory_prefix_len(
            &encoded[..HEADER_BYTES],
            encoded.len(),
            10,
            16,
            1_000_000,
        )
        .unwrap();
        let directory =
            decode_projection_directory(&encoded[..prefix_len], encoded.len(), 10, 16, 1_000_000)
                .unwrap();
        assert_eq!(directory.version, ProjectionPackVersion::SelectiveV2);
        assert_eq!(directory.entries.len(), 2);

        let selected = &directory.entries[0];
        let selected_end = selected.offset + selected.length;
        assert_eq!(
            decode_projection_column(
                selected,
                &encoded[selected.offset..selected_end],
                directory.rows,
                1_000_000,
            )
            .unwrap()
            .values,
            vec![Some(TypedColumnValue::Utf8String("alpha".into()))]
        );

        let unrequested = &directory.entries[1];
        let mut damaged = encoded.clone();
        damaged[unrequested.offset + 8] ^= 1;
        assert!(
            decode_projection_column(
                selected,
                &damaged[selected.offset..selected_end],
                directory.rows,
                1_000_000,
            )
            .is_ok()
        );
        assert_eq!(
            decode_projection_column(
                unrequested,
                &damaged[unrequested.offset..unrequested.offset + unrequested.length],
                directory.rows,
                1_000_000,
            )
            .unwrap_err()
            .code,
            "TYPED_COLUMN_CORRUPT"
        );
        assert_eq!(
            decode_projection_pack(&damaged, 10, 16, 1_000_000)
                .unwrap_err()
                .code,
            "TYPED_COLUMN_CORRUPT"
        );

        let mut damaged_directory = encoded;
        damaged_directory[HEADER_BYTES + 7] ^= 1;
        assert_eq!(
            decode_projection_directory(
                &damaged_directory[..prefix_len],
                damaged_directory.len(),
                10,
                16,
                1_000_000,
            )
            .unwrap_err()
            .code,
            "TYPED_COLUMN_CORRUPT"
        );
    }

    #[test]
    fn legacy_v1_pack_remains_fully_decodable() {
        let rows = vec![row("a", RowOperation::Put, b"alpha")];
        let mut encoded = encode_projection_pack(&rows, &registry(), 16, 1_000_000)
            .unwrap()
            .unwrap();
        put_u16(&mut encoded, 8, LEGACY_VERSION);
        put_u32(&mut encoded, 60, 0);
        let header_crc = cognivium_common::checksum::hash(&encoded[..56]);
        put_u32(&mut encoded, 56, header_crc);
        reseal(&mut encoded);
        let decoded = decode_projection_pack(&encoded, 10, 16, 1_000_000).unwrap();
        assert_eq!(decoded.rows, 1);
        assert_eq!(decoded.columns.len(), 2);
        let prefix_len = projection_directory_prefix_len(
            &encoded[..HEADER_BYTES],
            encoded.len(),
            10,
            16,
            1_000_000,
        )
        .unwrap();
        assert_eq!(
            decode_projection_directory(&encoded[..prefix_len], encoded.len(), 10, 16, 1_000_000,)
                .unwrap()
                .version,
            ProjectionPackVersion::LegacyV1
        );
    }

    fn reseal(bytes: &mut [u8]) {
        let footer_start = bytes.len() - FOOTER_BYTES;
        let digest = blake3::hash(&bytes[..footer_start]);
        bytes[footer_start + 8..footer_start + 40].copy_from_slice(digest.as_bytes());
        let footer_crc = cognivium_common::checksum::hash(&bytes[footer_start..footer_start + 40]);
        put_u32(bytes, footer_start + 40, footer_crc);
    }
}
