//! Retain identical query-local group bytes; copy only complete open metadata.
use super::*;
use crate::column_codec::CODEC_MEMBERSHIP;
use crate::metadata_tail::{FOOTER_BYTES, METADATA_HEADER_BYTES, RECORD_HEADER_BYTES, TailSpool};

#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_group_into_tail<S: Read + Write + Seek>(
    sink: &mut S,
    spool: &mut TailSpool,
    entries: &mut Vec<EncodedGroupEntry>,
    rows: &[PhysicalRow],
    first_row: usize,
    region_start: u64,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<GroupEncodeUsage> {
    if spool.io.len() != spool.records_bytes {
        return Err(limit("metadata spool length changed before group"));
    }
    let offset = relative_position(sink, region_start)?;
    let (block, usage) = prepare_group(rows, limits, codecs)?;
    let prefix = read_u32_at(&block.header, 60)? as usize;
    if prefix < BLOCK_HEADER_LEN + block.descriptors.len()
        || prefix > block.total_len - BLOCK_FOOTER_LEN
    {
        return Err(corrupt("encoded metadata prefix is invalid"));
    }
    let membership = block
        .columns
        .iter()
        .enumerate()
        .find(|(_, column)| column.codec_id == CODEC_MEMBERSHIP);
    let (membership_offset, membership_bytes) = if let Some((index, column)) = membership {
        let at = to_usize(read_u64_at(
            &block.descriptors,
            index * COLUMN_DESCRIPTOR_LEN + 8,
        )?)?;
        if at < prefix
            || at
                .checked_add(column.bytes.len())
                .is_none_or(|end| end > block.total_len - BLOCK_FOOTER_LEN)
        {
            return Err(corrupt("encoded membership copy overlaps another region"));
        }
        (at, column.bytes.as_slice())
    } else {
        (0, &[][..])
    };
    let record_len = RECORD_HEADER_BYTES
        .checked_add(prefix)
        .and_then(|bytes| bytes.checked_add(membership_bytes.len()))
        .and_then(|bytes| bytes.checked_add(BLOCK_FOOTER_LEN))
        .ok_or_else(|| limit("metadata record length overflow"))?;
    let next_spool = spool
        .records_bytes
        .checked_add(to_u64(record_len)?)
        .ok_or_else(|| limit("metadata spool length overflow"))?;
    let final_size = to_u64(offset)?
        .checked_add(to_u64(block.total_len)?)
        .and_then(|bytes| bytes.checked_add(METADATA_HEADER_BYTES as u64))
        .and_then(|bytes| bytes.checked_add(next_spool))
        .and_then(|bytes| bytes.checked_add(FOOTER_BYTES as u64))
        .ok_or_else(|| limit("metadata-tail encoded size overflow"))?;
    if final_size > to_u64(limits.max_segment_bytes)? {
        return Err(limit(
            "metadata-tail encoded segment exceeds configured maximum",
        ));
    }
    let mut record = [0; RECORD_HEADER_BYTES];
    put_u64(&mut record, 0, to_u64(offset)?);
    put_u64(&mut record, 8, to_u64(block.total_len)?);
    put_u64(&mut record, 16, to_u64(first_row)?);
    put_u32(&mut record, 24, to_u32(rows.len())?);
    put_u32(&mut record, 28, block.block_crc);
    put_u32(&mut record, 32, to_u32(prefix)?);
    put_u32(&mut record, 36, u32::from(membership.is_some()));
    put_u64(&mut record, 40, to_u64(membership_offset)?);
    put_u64(&mut record, 48, to_u64(membership_bytes.len())?);
    put_u64(&mut record, 56, to_u64(record_len)?);
    spool.io.append(&record).map_err(io_error)?;
    let mut remaining = prefix;
    for bytes in std::iter::once(block.header.as_slice())
        .chain(std::iter::once(block.descriptors.as_slice()))
        .chain(block.columns.iter().map(|column| column.bytes.as_slice()))
    {
        let length = remaining.min(bytes.len());
        if length != 0 {
            spool.io.append(&bytes[..length]).map_err(io_error)?;
        }
        remaining -= length;
        if remaining == 0 {
            break;
        }
    }
    if remaining != 0 {
        return Err(corrupt("metadata prefix copy is truncated"));
    }
    spool.io.append(membership_bytes).map_err(io_error)?;
    spool.io.append(&block.footer).map_err(io_error)?;
    if spool.io.len() != next_spool {
        return Err(limit("metadata spool append length mismatch"));
    }
    let entry = EncodedGroupEntry {
        offset,
        length: block.total_len,
        first_row,
        row_count: rows.len(),
        block_crc: block.block_crc,
        minor: block.minor,
    };
    block.write_into(sink)?;
    spool.records_bytes = next_spool;
    entries.push(entry);
    Ok(usage)
}
