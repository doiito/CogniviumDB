use super::*;

#[cfg(test)]
pub(super) fn parse_block(
    block: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    absolute_offset: usize,
    first_row: usize,
    memory: Option<&ReadMemoryPool>,
) -> Result<crate::parse_memory::ParsedBlock> {
    assert!(
        memory.is_none(),
        "standalone metadata parser is an unbounded test fixture"
    );
    parse_admitted(
        block,
        limits,
        codecs,
        absolute_offset,
        first_row,
        crate::parse_memory::ParseAdmission::unbounded(),
    )
}

#[cfg(test)]
pub(crate) fn decode_group(
    block: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    absolute_offset: usize,
    first_row: usize,
    memory: Option<&ReadMemoryPool>,
) -> Result<(
    GroupMetadata<crate::model::OwnedFenceStrings>,
    Vec<PhysicalRow>,
    PayloadCodecUsage,
)> {
    let parsed = parse_block(block, limits, codecs, absolute_offset, first_row, memory)?;
    Ok((
        parsed.metadata.expect("fixture metadata").into_raw()?,
        parsed.rows,
        parsed.payload_codec_usage,
    ))
}

pub(crate) fn decode_rows(
    block: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    absolute_offset: usize,
    first_row: usize,
    memory: &ReadMemoryPool,
) -> Result<(Vec<PhysicalRow>, PayloadCodecUsage)> {
    let parsed = parse_admitted(
        block,
        limits,
        codecs,
        absolute_offset,
        first_row,
        crate::parse_memory::ParseAdmission::query(memory),
    )?;
    Ok((parsed.rows, parsed.payload_codec_usage))
}

pub(crate) fn parse_admitted(
    block: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    absolute_offset: usize,
    first_row: usize,
    mut admission: crate::parse_memory::ParseAdmission<'_, '_>,
) -> Result<crate::parse_memory::ParsedBlock> {
    let memory = admission.memory;
    let metadata_prefix_bytes = validate_group_header(block, block.len(), limits)?;
    let row_count = to_usize(read_u32_at(block, 20)?.into())?;
    if row_count == 0 || row_count > limits.row_group_rows {
        return Err(corrupt("v3 row group row count is invalid"));
    }
    let column_count = to_usize(read_u32_at(block, 24)?.into())?;
    if column_count < AUTHORITY_COLUMN_COUNT || column_count > limits.max_columns_per_group {
        return Err(limit("v3 row group column count exceeds configured limits"));
    }
    let descriptor_len = to_usize(read_u32_at(block, 28)?.into())?;
    if descriptor_len
        != column_count
            .checked_mul(COLUMN_DESCRIPTOR_LEN)
            .ok_or_else(|| corrupt("v3 descriptor length overflow"))?
        || to_usize(read_u64_at(block, 48)?)? != block.len()
    {
        return Err(corrupt("v3 row group descriptor length is invalid"));
    }
    let min_commit = CommitSeq(read_u64_at(block, 32)?);
    let max_commit = CommitSeq(read_u64_at(block, 40)?);
    if min_commit > max_commit {
        return Err(corrupt("v3 row group commit range is invalid"));
    }
    let footer_start = block
        .len()
        .checked_sub(BLOCK_FOOTER_LEN)
        .ok_or_else(|| corrupt("v3 row group footer is truncated"))?;
    let footer = &block[footer_start..];
    let descriptors_end = BLOCK_HEADER_LEN
        .checked_add(descriptor_len)
        .ok_or_else(|| corrupt("v3 descriptor range overflow"))?;
    let descriptors = block
        .get(BLOCK_HEADER_LEN..descriptors_end)
        .ok_or_else(|| corrupt("v3 descriptors are truncated"))?;
    if footer.get(..8) != Some(BLOCK_FOOTER_MAGIC.as_slice())
        || to_usize(read_u64_at(footer, 8)?)? != block.len()
        || footer.get(16..48) != Some(blake3::hash(descriptors).as_bytes())
        || read_u32_at(footer, 48)? != cognivium_common::checksum::hash(&block[..footer_start])
        || read_u32_at(footer, 52)? != cognivium_common::checksum::hash(&footer[..52])
    {
        return Err(corrupt("v3 row group footer or checksum is invalid"));
    }

    let _column_scratch = admission.columns(column_count)?;
    let mut locations = Vec::new();
    locations
        .try_reserve_exact(column_count)
        .map_err(|_| limit("v3 column directory allocation exceeds address space"))?;
    let mut expected_offset = descriptors_end;
    let mut previous_column_id = 0u16;
    for index in 0..column_count {
        let base = index * COLUMN_DESCRIPTOR_LEN;
        let column_id = read_u16_at(descriptors, base)?;
        let codec_id = read_u16_at(descriptors, base + 2)?;
        let flags = read_u32_at(descriptors, base + 4)?;
        let start = to_usize(read_u64_at(descriptors, base + 8)?)?;
        let length = to_usize(read_u64_at(descriptors, base + 16)?)?;
        let logical_values = to_usize(read_u64_at(descriptors, base + 24)?)?;
        let logical_bytes = to_usize(read_u64_at(descriptors, base + 32)?)?;
        let crc32 = read_u32_at(descriptors, base + 40)?;
        let reserved = read_u32_at(descriptors, base + 44)?;
        if column_id == 0
            || column_id <= previous_column_id
            || flags & !KNOWN_COLUMN_FLAGS != 0
            || start != expected_offset
            || length > limits.max_column_bytes
            || logical_values != row_count
            || reserved != 0
        {
            return Err(corrupt("v3 column descriptor is non-canonical"));
        }
        if index < AUTHORITY_COLUMN_COUNT {
            let expected_flags = REQUIRED_COLUMN_FLAG
                | if index == AUTHORITY_COLUMN_COUNT - 1 {
                    PAGED_COLUMN_FLAG
                } else {
                    0
                };
            if usize::from(column_id) != index + 1
                || codec_id != AUTHORITY_CODECS[index]
                || flags != expected_flags
            {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "v3 authority column or codec is unsupported",
                ));
            }
            codecs.require(codec_id, AUTHORITY_CAPABILITIES[index])?;
        } else {
            if flags & REQUIRED_COLUMN_FLAG != 0 {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    format!("required v3 column {column_id} is not supported"),
                ));
            }
            if flags & PAGED_COLUMN_FLAG != 0 {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "unknown paged v3 column is not supported",
                ));
            }
            if let Some(codec) = codecs.codec(codec_id) {
                codec.validate_parameters(&[])?;
            }
        }
        let end = start
            .checked_add(length)
            .filter(|end| *end <= footer_start)
            .ok_or_else(|| corrupt("v3 column range is invalid"))?;
        locations.push(V3ColumnLocation {
            column_id,
            codec_id,
            flags,
            range: absolute_offset + start..absolute_offset + end,
            logical_values,
            logical_bytes,
            crc32,
        });
        expected_offset = end;
        previous_column_id = column_id;
    }
    if expected_offset != footer_start {
        return Err(corrupt("v3 columns do not cover the row group"));
    }

    let mut typed_decode_memory = None;
    let mut typed_statistics_memory = None;
    let mut typed_pack = None;
    let mut typed_statistics = None;
    for location in &locations[AUTHORITY_COLUMN_COUNT..] {
        let relative = location.range.start - absolute_offset..location.range.end - absolute_offset;
        let bytes = block
            .get(relative)
            .ok_or_else(|| corrupt("v3 optional column is truncated"))?;
        if cognivium_common::checksum::hash(bytes) != location.crc32 {
            return Err(corrupt("v3 optional column checksum is invalid"));
        }
        if location.column_id == TYPED_PACK_COLUMN_ID {
            if location.codec_id != CODEC_TYPED_PROJECTION_PACK {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "typed projection pack uses an unsupported codec",
                ));
            }
            let decoded_bound = crate::typed::projection_pack_decode_memory_bound(
                bytes,
                row_count,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?;
            typed_decode_memory = memory
                .map(|memory| memory.reserve_lazy_decode(decoded_bound))
                .transpose()?;
            let decoded = crate::typed::decode_projection_pack(
                bytes,
                row_count,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?;
            if decoded.rows != row_count {
                return Err(corrupt("typed projection pack row count is inconsistent"));
            }
            typed_pack = Some(decoded);
        } else if location.column_id == TYPED_STATISTICS_COLUMN_ID {
            if location.codec_id != CODEC_TYPED_STATISTICS {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "typed statistics use an unsupported codec",
                ));
            }
            let decoded_bound = crate::typed::projection_statistics_decode_memory_bound(
                bytes,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?;
            typed_statistics_memory = memory
                .map(|memory| memory.reserve_lazy_decode(decoded_bound))
                .transpose()?;
            typed_statistics = Some(crate::typed::decode_projection_statistics(
                bytes,
                row_count,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?);
        }
    }

    let mut column_slices = [&[][..]; AUTHORITY_COLUMN_COUNT - 1];
    for (index, location) in locations[..8].iter().enumerate() {
        let relative = location.range.start - absolute_offset..location.range.end - absolute_offset;
        let bytes = block
            .get(relative)
            .ok_or_else(|| corrupt("v3 authority column is truncated"))?;
        if cognivium_common::checksum::hash(bytes) != location.crc32 {
            return Err(corrupt("v3 authority column checksum is invalid"));
        }
        column_slices[index] = bytes;
    }
    let payload_location = &locations[8];
    let payload_relative = payload_location.range.start - absolute_offset
        ..payload_location.range.end - absolute_offset;
    let payload_column = block
        .get(payload_relative)
        .ok_or_else(|| corrupt("v3 payload column is truncated"))?;
    let copies = if admission.rows_prepaid { 1 } else { 2 };
    let (header_memory, scratch) = admission.authority(
        column_slices[0],
        column_slices[2],
        row_count,
        payload_location.logical_bytes,
        copies,
        payload_location
            .logical_bytes
            .min(limits.payload_page_bytes),
        limits,
    )?;
    let (pages, directory_len, payload, payload_codec_usage) = parse_payload_pages_admitted(
        payload_column,
        payload_location.range.start,
        payload_location.logical_bytes,
        limits,
        codecs,
        memory,
        admission.keep_metadata,
    )?;
    if cognivium_common::checksum::hash(&payload_column[..directory_len]) != payload_location.crc32
    {
        return Err(corrupt("v3 payload directory checksum is invalid"));
    }
    validate_metadata_prefix(
        metadata_prefix_bytes,
        payload_location
            .range
            .start
            .checked_sub(absolute_offset)
            .and_then(|start| start.checked_add(directory_len))
            .ok_or_else(|| corrupt("v3 metadata prefix length overflow"))?,
    )?;
    let columns = [
        column_slices[0],
        column_slices[1],
        column_slices[2],
        column_slices[3],
        column_slices[4],
        column_slices[5],
        column_slices[6],
        column_slices[7],
        payload.as_slice(),
    ];
    let rows = decode_authority_columns(columns, row_count, limits)?;
    if let Some(pack) = typed_pack.as_ref() {
        validate_registered_typed_pack(pack, &rows, codecs)?;
        if let Some(statistics) = typed_statistics.as_ref() {
            crate::typed::validate_statistics_against_pack(statistics, pack)?;
        }
    } else if typed_statistics.is_some() {
        return Err(corrupt("typed statistics exist without a typed value pack"));
    }
    drop(typed_pack);
    drop(typed_statistics);
    drop(typed_decode_memory);
    drop(typed_statistics_memory);
    let membership_digest =
        crate::point_filter::verify(block, absolute_offset, &locations, &rows, codecs)?;
    let actual_min = rows
        .iter()
        .map(|row| row.commit_seq)
        .min()
        .unwrap_or_default();
    let actual_max = rows
        .iter()
        .map(|row| row.commit_seq)
        .max()
        .unwrap_or_default();
    if actual_min != min_commit || actual_max != max_commit {
        return Err(corrupt("v3 row group commit range is inconsistent"));
    }
    let decoded_estimated_bytes = decoded_rows_estimate(&rows)?;
    if decoded_estimated_bytes > limits.max_decoded_row_group_bytes {
        return Err(limit(
            "decoded v3 row group exceeds configured memory maximum",
        ));
    }
    let metadata = if admission.keep_metadata {
        let unique_resource_ids = rows
            .windows(2)
            .all(|pair| pair[0].resource_id != pair[1].resource_id);
        Some(
            admission.metadata_from_rows(&rows, Some(locations.len()), || {
                crate::model::GroupMetadataFields {
                    offset: absolute_offset,
                    length: block.len(),
                    first_row,
                    row_count,
                    decoded_estimated_bytes,
                    governed_header_memory: Some(header_memory),
                    min_commit,
                    max_commit,
                    unique_resource_ids,
                    storage: GroupStorage::V3(Box::new(V3GroupLayout {
                        columns: locations.into_boxed_slice(),
                        payload_pages: pages.expect("retained source page directory"),
                        payload_logical_bytes: payload.len(),
                        membership_digest,
                    })),
                }
            })?,
        )
    } else {
        None
    };
    Ok(crate::parse_memory::ParsedBlock {
        metadata,
        rows,
        payload_codec_usage,
        _scratch: scratch,
    })
}
