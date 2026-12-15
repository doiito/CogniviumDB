//! Reuse the original group parser without cross-group Data prefetch.
use super::*;
use crate::metadata_tail::wire::Record;

pub(crate) fn parse_group(
    source: &dyn ByteSource,
    region: &Range<u64>,
    record: &Record,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    admission: &mut crate::parse_memory::ParseAdmission<'_, '_>,
) -> Result<DeferredGroup> {
    let mut boundary = boundary::BoundaryReads::new(source, region, memory);
    parse_group_deferred(
        source,
        region,
        record.data_offset,
        record.block_bytes,
        record.first_row,
        record.rows,
        record.block_crc32,
        limits,
        codecs,
        memory,
        &mut boundary,
        admission,
    )
}
