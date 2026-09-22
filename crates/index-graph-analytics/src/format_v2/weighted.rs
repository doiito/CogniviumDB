use std::cmp::Ordering;

use cognivium_common::Result;

use super::bytes::{put_u16, put_u32, put_u64, read_u16, read_u32, read_u64, reserved_zero};
use super::envelope::FILE_HEADER_BYTES;
use super::{corrupt, limit};

const DATA_MAGIC: &[u8; 8] = b"CGAWGTD2";
const ROOT_MAGIC: &[u8; 8] = b"CGAWGTR2";
const LOGICAL_VERSION: u16 = 1;
const DATA_HEADER_BYTES: usize = 64;
const RECORD_BYTES: usize = 16;
const ROOT_HEADER_BYTES: usize = 64;
const ROUTE_BYTES: usize = 48;
const CONTINUES_FROM_PREVIOUS: u16 = 1;
const CONTINUES_TO_NEXT: u16 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct WeightedLevelRecord {
    pub(crate) source: u32,
    pub(crate) destination: u32,
    pub(crate) weight: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WeightedPageShape {
    pub(crate) continues_from_previous: bool,
    pub(crate) continues_to_next: bool,
    pub(crate) record_count: u32,
    pub(crate) first_source: u32,
    pub(crate) last_source: u32,
    pub(crate) first_record_ordinal: u64,
    pub(crate) weight_sum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WeightedDataPage {
    pub(crate) shape: WeightedPageShape,
    pub(crate) records: Vec<WeightedLevelRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WeightedRoute {
    pub(crate) continues_from_previous: bool,
    pub(crate) continues_to_next: bool,
    pub(crate) first_source: u32,
    pub(crate) last_source: u32,
    pub(crate) page_id: u32,
    pub(crate) offset: u64,
    pub(crate) span_bytes: u32,
    pub(crate) record_count: u32,
    pub(crate) first_record_ordinal: u64,
    pub(crate) weight_sum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WeightedRoot {
    pub(crate) vertices: u32,
    pub(crate) records: u64,
    pub(crate) total_weight: u64,
    pub(crate) routes: Vec<WeightedRoute>,
}

impl WeightedRoot {
    pub(crate) fn route_range(&self, source: u32) -> std::ops::Range<usize> {
        let start = self
            .routes
            .partition_point(|route| route.last_source < source);
        let mut end = start;
        while self
            .routes
            .get(end)
            .is_some_and(|route| route.first_source <= source && source <= route.last_source)
        {
            end += 1;
        }
        start..end
    }
}

pub(crate) fn weighted_fence(source: u32, destination: u32) -> [u8; 32] {
    let mut output = [0_u8; 32];
    output[0] = 1;
    output[1..5].copy_from_slice(&source.to_be_bytes());
    output[5..9].copy_from_slice(&destination.to_be_bytes());
    output
}

pub(crate) fn encode_data_page(
    records: &[WeightedLevelRecord],
    vertices: u32,
    first_record_ordinal: u64,
    continues_from_previous: bool,
    continues_to_next: bool,
    maximum_page_bytes: u32,
) -> Result<Vec<u8>> {
    validate_records(records, vertices, None)?;
    if records.is_empty() {
        return Err(corrupt("weighted data page is empty"));
    }
    let records_bytes = records
        .len()
        .checked_mul(RECORD_BYTES)
        .ok_or_else(|| limit("weighted page record bytes overflow"))?;
    let total = DATA_HEADER_BYTES
        .checked_add(records_bytes)
        .filter(|bytes| *bytes <= maximum_page_bytes as usize)
        .ok_or_else(|| limit("weighted decoded data page exceeds page bound"))?;
    let record_count = to_u32(records.len(), "weighted page record count exceeds u32")?;
    let weight_sum = records.iter().try_fold(0_u64, |sum, record| {
        sum.checked_add(record.weight)
            .ok_or_else(|| limit("weighted page weight sum overflow"))
    })?;
    first_record_ordinal
        .checked_add(u64::from(record_count) - 1)
        .ok_or_else(|| limit("weighted page record ordinal overflow"))?;

    let mut output = vec![0_u8; total];
    output[..8].copy_from_slice(DATA_MAGIC);
    put_u16(&mut output, 8, LOGICAL_VERSION)?;
    put_u16(
        &mut output,
        10,
        flags(continues_from_previous, continues_to_next),
    )?;
    put_u32(&mut output, 12, DATA_HEADER_BYTES as u32)?;
    put_u32(&mut output, 16, record_count)?;
    put_u32(&mut output, 20, records[0].source)?;
    put_u32(&mut output, 24, records[records.len() - 1].source)?;
    put_u64(&mut output, 32, first_record_ordinal)?;
    put_u64(&mut output, 40, weight_sum)?;
    put_u32(
        &mut output,
        48,
        to_u32(records_bytes, "weighted record bytes exceed u32")?,
    )?;
    for (index, record) in records.iter().enumerate() {
        let offset = DATA_HEADER_BYTES + index * RECORD_BYTES;
        put_u32(&mut output, offset, record.source)?;
        put_u32(&mut output, offset + 4, record.destination)?;
        put_u64(&mut output, offset + 8, record.weight)?;
    }
    Ok(output)
}

pub(crate) fn decode_data_page(bytes: &[u8], vertices: u32) -> Result<WeightedDataPage> {
    if bytes.len() < DATA_HEADER_BYTES
        || bytes.get(..8) != Some(DATA_MAGIC)
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || read_u32(bytes, 12)? != DATA_HEADER_BYTES as u32
    {
        return Err(corrupt("weighted data page header is incompatible"));
    }
    let raw_flags = read_u16(bytes, 10)?;
    if raw_flags & !(CONTINUES_FROM_PREVIOUS | CONTINUES_TO_NEXT) != 0 {
        return Err(corrupt("weighted data page flags are invalid"));
    }
    reserved_zero(bytes, 28, 32)?;
    reserved_zero(bytes, 52, DATA_HEADER_BYTES)?;
    let record_count = read_u32(bytes, 16)?;
    let record_bytes = read_u32(bytes, 48)? as usize;
    if record_count == 0
        || usize::try_from(record_count)
            .ok()
            .and_then(|count| count.checked_mul(RECORD_BYTES))
            != Some(record_bytes)
        || DATA_HEADER_BYTES.checked_add(record_bytes) != Some(bytes.len())
    {
        return Err(corrupt("weighted data page record area differs"));
    }
    let mut records = Vec::new();
    records
        .try_reserve_exact(record_count as usize)
        .map_err(|_| limit("weighted page record allocation failed"))?;
    for entry in bytes[DATA_HEADER_BYTES..].as_chunks::<RECORD_BYTES>().0 {
        records.push(WeightedLevelRecord {
            source: read_u32(entry, 0)?,
            destination: read_u32(entry, 4)?,
            weight: read_u64(entry, 8)?,
        });
    }
    validate_records(&records, vertices, None)?;
    let weight_sum = records.iter().try_fold(0_u64, |sum, record| {
        sum.checked_add(record.weight)
            .ok_or_else(|| corrupt("weighted page weight sum overflow"))
    })?;
    let first_record_ordinal = read_u64(bytes, 32)?;
    first_record_ordinal
        .checked_add(u64::from(record_count) - 1)
        .ok_or_else(|| corrupt("weighted page record ordinal overflow"))?;
    if read_u32(bytes, 20)? != records[0].source
        || read_u32(bytes, 24)? != records[records.len() - 1].source
        || read_u64(bytes, 40)? != weight_sum
    {
        return Err(corrupt("weighted data page summary differs"));
    }
    Ok(WeightedDataPage {
        shape: WeightedPageShape {
            continues_from_previous: raw_flags & CONTINUES_FROM_PREVIOUS != 0,
            continues_to_next: raw_flags & CONTINUES_TO_NEXT != 0,
            record_count,
            first_source: records[0].source,
            last_source: records[records.len() - 1].source,
            first_record_ordinal,
            weight_sum,
        },
        records,
    })
}

pub(crate) fn encode_root(root: &WeightedRoot, maximum_root_bytes: u32) -> Result<Vec<u8>> {
    validate_root(root, None)?;
    let route_bytes = root
        .routes
        .len()
        .checked_mul(ROUTE_BYTES)
        .ok_or_else(|| limit("weighted route bytes overflow"))?;
    let total = ROOT_HEADER_BYTES
        .checked_add(route_bytes)
        .filter(|bytes| *bytes <= maximum_root_bytes as usize)
        .ok_or_else(|| limit("weighted root exceeds resident bound"))?;
    let mut output = vec![0_u8; total];
    output[..8].copy_from_slice(ROOT_MAGIC);
    put_u16(&mut output, 8, LOGICAL_VERSION)?;
    put_u16(&mut output, 10, ROUTE_BYTES as u16)?;
    put_u32(&mut output, 12, root.vertices)?;
    put_u32(
        &mut output,
        16,
        to_u32(root.routes.len(), "weighted route count exceeds u32")?,
    )?;
    put_u64(&mut output, 24, root.records)?;
    put_u64(&mut output, 32, root.total_weight)?;
    put_u64(&mut output, 40, route_bytes as u64)?;
    for (index, route) in root.routes.iter().enumerate() {
        let offset = ROOT_HEADER_BYTES + index * ROUTE_BYTES;
        output[offset] = flags(route.continues_from_previous, route.continues_to_next) as u8;
        put_u32(&mut output, offset + 4, route.first_source)?;
        put_u32(&mut output, offset + 8, route.last_source)?;
        put_u32(&mut output, offset + 12, route.page_id)?;
        put_u64(&mut output, offset + 16, route.offset)?;
        put_u32(&mut output, offset + 24, route.span_bytes)?;
        put_u32(&mut output, offset + 28, route.record_count)?;
        put_u64(&mut output, offset + 32, route.first_record_ordinal)?;
        put_u64(&mut output, offset + 40, route.weight_sum)?;
    }
    Ok(output)
}

pub(crate) fn decode_root(
    bytes: &[u8],
    maximum_root_bytes: u32,
    expected_root_offset: u64,
) -> Result<WeightedRoot> {
    if bytes.len() < ROOT_HEADER_BYTES
        || bytes.len() > maximum_root_bytes as usize
        || bytes.get(..8) != Some(ROOT_MAGIC)
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || read_u16(bytes, 10)? != ROUTE_BYTES as u16
    {
        return Err(corrupt("weighted root header is incompatible"));
    }
    reserved_zero(bytes, 20, 24)?;
    reserved_zero(bytes, 48, ROOT_HEADER_BYTES)?;
    let route_count = read_u32(bytes, 16)? as usize;
    let route_bytes = route_count
        .checked_mul(ROUTE_BYTES)
        .ok_or_else(|| corrupt("weighted root route bytes overflow"))?;
    if read_u64(bytes, 40)? != route_bytes as u64
        || ROOT_HEADER_BYTES.checked_add(route_bytes) != Some(bytes.len())
    {
        return Err(corrupt("weighted root route area differs"));
    }
    let mut routes = Vec::new();
    routes
        .try_reserve_exact(route_count)
        .map_err(|_| limit("weighted route allocation failed"))?;
    for entry in bytes[ROOT_HEADER_BYTES..].as_chunks::<ROUTE_BYTES>().0 {
        if entry[0] & !3 != 0 {
            return Err(corrupt("weighted route flags are invalid"));
        }
        reserved_zero(entry, 1, 4)?;
        routes.push(WeightedRoute {
            continues_from_previous: entry[0] & CONTINUES_FROM_PREVIOUS as u8 != 0,
            continues_to_next: entry[0] & CONTINUES_TO_NEXT as u8 != 0,
            first_source: read_u32(entry, 4)?,
            last_source: read_u32(entry, 8)?,
            page_id: read_u32(entry, 12)?,
            offset: read_u64(entry, 16)?,
            span_bytes: read_u32(entry, 24)?,
            record_count: read_u32(entry, 28)?,
            first_record_ordinal: read_u64(entry, 32)?,
            weight_sum: read_u64(entry, 40)?,
        });
    }
    let root = WeightedRoot {
        vertices: read_u32(bytes, 12)?,
        records: read_u64(bytes, 24)?,
        total_weight: read_u64(bytes, 32)?,
        routes,
    };
    validate_root(&root, Some(expected_root_offset))?;
    Ok(root)
}

fn validate_records(
    records: &[WeightedLevelRecord],
    vertices: u32,
    previous: Option<WeightedLevelRecord>,
) -> Result<()> {
    let mut previous = previous;
    for record in records {
        if record.source >= vertices || record.destination >= vertices || record.weight == 0 {
            return Err(corrupt(
                "weighted record exceeds its vertex fence or has zero weight",
            ));
        }
        if previous.is_some_and(|prior| compare_key(prior, *record) != Ordering::Less) {
            return Err(corrupt("weighted records are not strictly key ordered"));
        }
        previous = Some(*record);
    }
    Ok(())
}

fn validate_root(root: &WeightedRoot, expected_root_offset: Option<u64>) -> Result<()> {
    if root.vertices == 0 || (root.records == 0) != root.routes.is_empty() {
        return Err(corrupt(
            "weighted root vertex, record, or route shape is invalid",
        ));
    }
    let mut records = 0_u64;
    let mut weight = 0_u64;
    let mut expected_offset = Some(FILE_HEADER_BYTES as u64);
    let mut previous: Option<&WeightedRoute> = None;
    for (index, route) in root.routes.iter().enumerate() {
        if route.first_source > route.last_source
            || route.last_source >= root.vertices
            || route.record_count == 0
            || route.span_bytes <= 128
            || route.page_id as usize != index
            || route.first_record_ordinal != records
            || expected_offset.is_some_and(|offset| route.offset != offset)
        {
            return Err(corrupt("weighted route identity or range is invalid"));
        }
        if let Some(prior) = previous {
            let same_source = prior.last_source == route.first_source;
            if prior.last_source > route.first_source
                || prior.continues_to_next != route.continues_from_previous
                || prior.continues_to_next != same_source
            {
                return Err(corrupt("weighted route continuation is inconsistent"));
            }
        } else if route.continues_from_previous {
            return Err(corrupt(
                "first weighted route continues from an absent page",
            ));
        }
        records = records
            .checked_add(u64::from(route.record_count))
            .ok_or_else(|| corrupt("weighted root record count overflow"))?;
        weight = weight
            .checked_add(route.weight_sum)
            .ok_or_else(|| corrupt("weighted root weight sum overflow"))?;
        expected_offset = Some(
            route
                .offset
                .checked_add(u64::from(route.span_bytes))
                .ok_or_else(|| corrupt("weighted route physical range overflow"))?,
        );
        previous = Some(route);
    }
    if previous.is_some_and(|route| route.continues_to_next)
        || records != root.records
        || weight != root.total_weight
        || expected_root_offset.is_some_and(|root_offset| expected_offset != Some(root_offset))
    {
        return Err(corrupt("weighted root totals or terminal route differ"));
    }
    Ok(())
}

fn compare_key(left: WeightedLevelRecord, right: WeightedLevelRecord) -> Ordering {
    match left.source.cmp(&right.source) {
        Ordering::Equal => left.destination.cmp(&right.destination),
        order => order,
    }
}

const fn flags(from: bool, to: bool) -> u16 {
    (from as u16) | ((to as u16) << 1)
}

fn to_u32(value: usize, message: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(message))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn records() -> Vec<WeightedLevelRecord> {
        vec![
            WeightedLevelRecord {
                source: 0,
                destination: 0,
                weight: 2,
            },
            WeightedLevelRecord {
                source: 0,
                destination: 3,
                weight: 7,
            },
            WeightedLevelRecord {
                source: 2,
                destination: 1,
                weight: 5,
            },
        ]
    }

    #[test]
    fn data_page_is_fixed_width_canonical_and_rejects_damage() {
        let encoded = encode_data_page(&records(), 4, 9, false, true, 32 * 1024).unwrap();
        assert_eq!(encoded.len(), DATA_HEADER_BYTES + 3 * RECORD_BYTES);
        let decoded = decode_data_page(&encoded, 4).unwrap();
        assert!(weighted_fence(0, 3) < weighted_fence(2, 1));
        assert_eq!(decoded.records, records());
        assert_eq!(decoded.shape.record_count, 3);
        assert_eq!(decoded.shape.first_record_ordinal, 9);
        assert_eq!(decoded.shape.weight_sum, 14);
        assert!(decoded.shape.continues_to_next);

        let mut zero_weight = encoded.clone();
        zero_weight[DATA_HEADER_BYTES + 8..DATA_HEADER_BYTES + 16].fill(0);
        assert!(decode_data_page(&zero_weight, 4).is_err());
        let mut duplicate = encoded;
        let first = duplicate[DATA_HEADER_BYTES..DATA_HEADER_BYTES + RECORD_BYTES].to_vec();
        duplicate[DATA_HEADER_BYTES + RECORD_BYTES..DATA_HEADER_BYTES + 2 * RECORD_BYTES]
            .copy_from_slice(&first);
        assert!(decode_data_page(&duplicate, 4).is_err());
    }

    #[test]
    fn root_routes_sparse_sources_and_rejects_broken_continuation() {
        let root = WeightedRoot {
            vertices: 7,
            records: 5,
            total_weight: 19,
            routes: vec![
                WeightedRoute {
                    continues_from_previous: false,
                    continues_to_next: true,
                    first_source: 0,
                    last_source: 2,
                    page_id: 0,
                    offset: 128,
                    span_bytes: 1_000,
                    record_count: 3,
                    first_record_ordinal: 0,
                    weight_sum: 11,
                },
                WeightedRoute {
                    continues_from_previous: true,
                    continues_to_next: false,
                    first_source: 2,
                    last_source: 5,
                    page_id: 1,
                    offset: 1_128,
                    span_bytes: 900,
                    record_count: 2,
                    first_record_ordinal: 3,
                    weight_sum: 8,
                },
            ],
        };
        let encoded = encode_root(&root, 64 * 1024).unwrap();
        let decoded = decode_root(&encoded, 64 * 1024, 2_028).unwrap();
        assert_eq!(decoded, root);
        assert_eq!(decoded.route_range(2), 0..2);
        assert_eq!(decoded.route_range(4), 1..2);
        assert_eq!(decoded.route_range(6), 2..2);

        let mut broken = encoded;
        broken[ROOT_HEADER_BYTES + ROUTE_BYTES] = 0;
        assert!(decode_root(&broken, 64 * 1024, 2_028).is_err());
    }

    #[test]
    fn empty_edge_level_has_an_explicit_root() {
        let root = WeightedRoot {
            vertices: 3,
            records: 0,
            total_weight: 0,
            routes: Vec::new(),
        };
        let encoded = encode_root(&root, 64 * 1024).unwrap();
        assert_eq!(decode_root(&encoded, 64 * 1024, 128).unwrap(), root);
    }
}
