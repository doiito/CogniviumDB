//! Adjacent, complete groups for eager scans on opt-in byte sources.
use super::*;
use crate::parse_memory::{authority_scratch_bytes, column_scratch_bytes};
use crate::read_memory::ReadMemoryPool;

const MAX_SCAN_BYTES: usize = 64 * 1024;

#[cfg(test)]
mod tests;

// Mirror the overlapping query reservations in format_v3::decode_rows.
// Extended columns (e.g. typed packs) can require additional decode memory.
fn decode_peak(
    group: &GroupMetadata,
    limits: &ColumnarLimits,
    memory: &ReadMemoryPool,
) -> Option<usize> {
    let GroupStorage::V3(layout) = &group.storage else {
        return None;
    };
    if layout.columns.len() != crate::codec::AUTHORITY_COLUMN_COUNT {
        return None;
    }
    let columns = column_scratch_bytes(layout.columns.len())?;
    let payload = layout.payload_logical_bytes;
    let scratch = authority_scratch_bytes(
        group.governed_header_memory?,
        payload,
        1,
        payload.min(limits.payload_page_bytes),
    )?;
    group
        .decoded_estimated_bytes
        .checked_add(memory.parse_reservation_bytes(columns).ok()?)?
        .checked_add(memory.parse_reservation_bytes(scratch).ok()?)
}

impl SegmentReader {
    pub(super) fn append_uncached_scan(&self, output: &mut Vec<PhysicalRow>) -> Result<()> {
        let limit = self
            .source
            .contiguous_scan_limit()
            .min(self.limits.max_read_extent_bytes)
            .min(MAX_SCAN_BYTES);
        let mut remaining = self.groups.as_ref();
        if limit != 0 {
            while remaining.len() >= 2 {
                if let Some((count, bytes)) = self.scan_window(remaining, limit) {
                    let (groups, rest) = remaining.split_at(count);
                    self.append_window(groups, bytes, output)?;
                    remaining = rest;
                } else {
                    output.extend(self.decode_owned_rows(&remaining[0])?);
                    remaining = &remaining[1..];
                }
            }
        }
        for group in remaining {
            output.extend(self.decode_owned_rows(group)?);
        }
        Ok(())
    }

    fn scan_window(&self, groups: &[GroupMetadata], limit: usize) -> Option<(usize, usize)> {
        let start = groups.first()?.offset;
        let mut end = start;
        let memory = self.decoded_groups.read_memory();
        let available = memory.available_source_bytes();
        let mut peak = 0;
        let mut count = 0;
        for group in groups {
            if group.offset != end || group.length == 0 {
                break;
            }
            let next = end.checked_add(group.length)?;
            let bytes = next.checked_sub(start)?;
            if bytes > limit {
                break;
            }
            let Some(cost) = decode_peak(group, &self.limits, memory) else {
                break;
            };
            peak = peak.max(cost);
            if bytes.checked_add(peak)? > available {
                break;
            }
            end = next;
            count += 1;
        }
        (count >= 2).then_some((count, end - start))
    }

    fn append_window(
        &self,
        groups: &[GroupMetadata],
        bytes: usize,
        output: &mut Vec<PhysicalRow>,
    ) -> Result<()> {
        let start = groups[0].offset;
        let mut window = None;
        for group in groups {
            let rows =
                self.decoded_groups
                    .decode_transient(group.decoded_estimated_bytes, || {
                        // Admission precedes the first physical read. Keep the source
                        // reservation until every borrowed block has been consumed.
                        let data = match &window {
                            None => window.insert(self.block_inner(start, bytes, None)?),
                            Some(data) => {
                                self.source
                                    .check_buffered_scan_group()
                                    .map_err(crate::source::source_io_error)
                                    .map_err(columnar_source_error)?;
                                data
                            }
                        };
                        let block = group
                            .offset
                            .checked_sub(start)
                            .and_then(|offset| data.get(offset..))
                            .and_then(|tail| tail.get(..group.length))
                            .ok_or_else(|| corrupt("scan group is outside its read window"))?;
                        self.decode_block(group, block)
                    })?;
            output.extend(rows);
        }
        Ok(())
    }
}
