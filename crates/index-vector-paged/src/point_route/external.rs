use std::fmt::Debug;
use std::io::{Read, Seek, Write};
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_external_sort::{DuplicatePolicy, RunCompression, SortPlan, SortRecord, SourceShape};
use cognivium_index_api::{ArtifactByteSource, ArtifactReadWriteSeek, ArtifactSeekableFileEmitter};
use cognivium_types::{ResourceId, TenantId};

use super::{
    PointLocator, PointRouteBuildPlan, PointRouteFileIdentity, PointRoutePipelineShape,
    PointRouteRecord, PointRouteStreamOutput, PointRouteStreamWriter, corrupt, limit,
};
use crate::artifact_sort::{BufferedSortRunReader, open_buffered_sort_run};

const KEY_MAGIC: &[u8; 8] = b"CGVPSK01";
const VALUE_MAGIC: &[u8; 8] = b"CGVPSV01";
pub(crate) const POINT_ROUTE_SORT_VALUE_BYTES: usize = 48;
const VALUE_CRC_OFFSET: usize = 40;
const MAJOR: u16 = 1;
const MINOR: u16 = 0;

pub(crate) fn point_route_sort_source_shape(shape: PointRoutePipelineShape) -> Result<SourceShape> {
    shape.validate()?;
    let fixed_key_bytes = u64::try_from(KEY_MAGIC.len() + 2)
        .map_err(|_| limit("point-route sort key envelope exceeds u64"))?;
    let key_bytes = shape
        .record_count
        .checked_mul(fixed_key_bytes)
        .and_then(|bytes| {
            shape
                .tenant_bytes
                .checked_add(shape.resource_id_bytes)
                .and_then(|components| components.checked_mul(2))
                .and_then(|components| bytes.checked_add(components))
        })
        .ok_or_else(|| limit("point-route sort key bytes overflow"))?;
    let maximum_key_bytes = if shape.record_count == 0 {
        0
    } else {
        u64::from(shape.maximum_tuple_bytes)
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(fixed_key_bytes))
            .and_then(|bytes| u32::try_from(bytes).ok())
            .ok_or_else(|| limit("point-route maximum sort key bytes overflow"))?
    };
    SourceShape {
        records: shape.record_count,
        key_bytes,
        value_bytes: shape
            .record_count
            .checked_mul(POINT_ROUTE_SORT_VALUE_BYTES as u64)
            .ok_or_else(|| limit("point-route sort value bytes overflow"))?,
        maximum_key_bytes,
        maximum_value_bytes: if shape.record_count == 0 {
            0
        } else {
            POINT_ROUTE_SORT_VALUE_BYTES as u32
        },
    }
    .validate()
}

pub trait PointRouteSortedCursor: Debug {
    fn advance(&mut self) -> Result<bool>;
    fn current(&self) -> Result<(&[u8], &[u8])>;
}

impl<T> PointRouteSortedCursor for Box<T>
where
    T: PointRouteSortedCursor + ?Sized,
{
    fn advance(&mut self) -> Result<bool> {
        self.as_mut().advance()
    }

    fn current(&self) -> Result<(&[u8], &[u8])> {
        self.as_ref().current()
    }
}

#[derive(Debug)]
pub struct PointRouteExternalRunCursor {
    reader: BufferedSortRunReader,
    current: Option<SortRecord>,
}

impl PointRouteExternalRunCursor {
    pub fn open(source: Arc<dyn ArtifactByteSource>, plan: SortPlan) -> Result<Self> {
        let plan = validate_point_route_sort_plan(plan, false)?;
        Ok(Self {
            reader: open_buffered_sort_run(source, plan)?,
            current: None,
        })
    }

    pub fn record_count(&self) -> u64 {
        self.reader.record_count()
    }
}

impl PointRouteSortedCursor for PointRouteExternalRunCursor {
    fn advance(&mut self) -> Result<bool> {
        self.current = self.reader.next_record()?;
        Ok(self.current.is_some())
    }

    fn current(&self) -> Result<(&[u8], &[u8])> {
        let record = self
            .current
            .as_ref()
            .ok_or_else(|| corrupt("point-route external run cursor has no current record"))?;
        Ok((record.key(), record.value()))
    }
}

#[derive(Debug)]
pub struct PointRouteSeekableEmitter<C> {
    cursor: C,
    maximum_node_bytes: usize,
    identity: PointRouteFileIdentity,
    plan: PointRouteBuildPlan,
    summary: Option<super::PointRouteFileSummary>,
    consumed: bool,
}

impl<C: PointRouteSortedCursor> PointRouteSeekableEmitter<C> {
    pub fn new(
        cursor: C,
        maximum_node_bytes: usize,
        identity: PointRouteFileIdentity,
        plan: PointRouteBuildPlan,
    ) -> Result<Self> {
        if plan != super::plan_point_route_build(plan.shape, maximum_node_bytes)? {
            return Err(corrupt(
                "point-route seekable emitter plan is not canonical",
            ));
        }
        Ok(Self {
            cursor,
            maximum_node_bytes,
            identity,
            plan,
            summary: None,
            consumed: false,
        })
    }

    pub const fn summary(&self) -> Option<super::PointRouteFileSummary> {
        self.summary
    }
}

impl<C: PointRouteSortedCursor> ArtifactSeekableFileEmitter for PointRouteSeekableEmitter<C> {
    fn maximum_bytes(&self) -> u64 {
        self.plan.final_bytes_upper_bound
    }

    fn maximum_rewrite_lag_bytes(&self) -> Option<u64> {
        u64::from(self.plan.maximum_height)
            .checked_add(2)
            .and_then(|nodes| nodes.checked_mul(self.maximum_node_bytes as u64))
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        if self.consumed {
            return Err(corrupt(
                "point-route seekable emitter cannot be consumed twice",
            ));
        }
        self.consumed = true;
        let result = write_point_route_sorted_cursor(
            output,
            &mut self.cursor,
            self.maximum_node_bytes,
            self.identity,
            self.plan,
        )?;
        self.summary = Some(result.summary);
        Ok(())
    }
}

pub fn encode_point_route_sort_record(
    record: &PointRouteRecord,
    identity: PointRouteFileIdentity,
) -> Result<(Vec<u8>, [u8; POINT_ROUTE_SORT_VALUE_BYTES])> {
    record.key.validate()?;
    record.locator.validate(
        crate::partition_data::PARTITION_DATA_FILE_HEADER_BYTES as u64,
        identity.fp32_data_file_bytes,
    )?;
    let tenant = record.key.tenant.as_str().as_bytes();
    let resource = record.key.resource_id.as_str().as_bytes();
    let capacity = KEY_MAGIC
        .len()
        .checked_add(tenant.len().saturating_mul(2))
        .and_then(|value| value.checked_add(1))
        .and_then(|value| value.checked_add(resource.len().saturating_mul(2)))
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| limit("point-route sort key length overflows"))?;
    let mut key = Vec::new();
    key.try_reserve_exact(capacity)
        .map_err(|_| limit("point-route sort key allocation failed"))?;
    key.extend_from_slice(KEY_MAGIC);
    encode_component(&mut key, tenant);
    encode_component(&mut key, resource);

    let mut value = [0_u8; POINT_ROUTE_SORT_VALUE_BYTES];
    value[..8].copy_from_slice(VALUE_MAGIC);
    value[8..10].copy_from_slice(&MAJOR.to_le_bytes());
    value[10..12].copy_from_slice(&MINOR.to_le_bytes());
    value[12..16].copy_from_slice(&record.locator.partition_ordinal.to_le_bytes());
    value[16..24].copy_from_slice(&record.locator.fp32_page_offset.to_le_bytes());
    value[24..28].copy_from_slice(&record.locator.fp32_page_bytes.to_le_bytes());
    value[28..32].copy_from_slice(&record.locator.record_ordinal.to_le_bytes());
    value[32..36].copy_from_slice(&record.locator.page_header_crc32.to_le_bytes());
    let crc = value_crc(&value);
    value[VALUE_CRC_OFFSET..VALUE_CRC_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    Ok((key, value))
}

pub fn decode_point_route_sort_record(
    key: &[u8],
    value: &[u8],
    identity: PointRouteFileIdentity,
) -> Result<PointRouteRecord> {
    let maximum_key_bytes = maximum_sort_key_bytes()?;
    if key.len() > maximum_key_bytes || !key.starts_with(KEY_MAGIC) {
        return Err(corrupt("point-route sort key envelope is invalid"));
    }
    let mut offset = KEY_MAGIC.len();
    let tenant = decode_component(key, &mut offset)?;
    let resource = decode_component(key, &mut offset)?;
    if offset != key.len() {
        return Err(corrupt("point-route sort key has trailing bytes"));
    }
    let record = PointRouteRecord {
        key: super::PointRouteKey::new(
            TenantId::parse(
                String::from_utf8(tenant)
                    .map_err(|_| corrupt("point-route sort tenant is not UTF-8"))?,
            )
            .map_err(type_error)?,
            ResourceId::parse(
                String::from_utf8(resource)
                    .map_err(|_| corrupt("point-route sort resource ID is not UTF-8"))?,
            )
            .map_err(type_error)?,
        ),
        locator: decode_value(value)?,
    };
    record.key.validate()?;
    record.locator.validate(
        crate::partition_data::PARTITION_DATA_FILE_HEADER_BYTES as u64,
        identity.fp32_data_file_bytes,
    )?;
    let (canonical_key, canonical_value) = encode_point_route_sort_record(&record, identity)?;
    if canonical_key != key || canonical_value.as_slice() != value {
        return Err(corrupt("point-route sort record is not canonical"));
    }
    Ok(record)
}

pub(crate) fn maximum_sort_key_bytes() -> Result<usize> {
    KEY_MAGIC
        .len()
        .checked_add(crate::config::MAX_STRING_BYTES.saturating_mul(4))
        .and_then(|length| length.checked_add(2))
        .ok_or_else(|| limit("point-route sort key limit overflows"))
}

pub(super) fn validate_point_route_sort_plan(
    plan: SortPlan,
    allow_empty: bool,
) -> Result<SortPlan> {
    let plan = plan.validate()?;
    if plan.policy.duplicate_policy != DuplicatePolicy::Reject
        || plan.policy.run_compression != RunCompression::Raw
    {
        return Err(corrupt("point-route external run policy is incompatible"));
    }
    if plan.shape.records == 0 {
        if allow_empty {
            return Ok(plan);
        }
        return Err(corrupt("point-route external run plan is empty"));
    }
    let expected_value_bytes = plan
        .shape
        .records
        .checked_mul(POINT_ROUTE_SORT_VALUE_BYTES as u64)
        .ok_or_else(|| limit("point-route external run value bytes overflow"))?;
    if plan.shape.maximum_value_bytes as usize != POINT_ROUTE_SORT_VALUE_BYTES
        || plan.shape.value_bytes != expected_value_bytes
        || plan.shape.maximum_key_bytes as usize > maximum_sort_key_bytes()?
    {
        return Err(corrupt(
            "point-route external run plan has an incompatible wire shape",
        ));
    }
    Ok(plan)
}

pub fn write_point_route_sorted_cursor<W: Read + Write + Seek>(
    output: W,
    cursor: &mut dyn PointRouteSortedCursor,
    maximum_node_bytes: usize,
    identity: PointRouteFileIdentity,
    plan: PointRouteBuildPlan,
) -> Result<PointRouteStreamOutput<W>> {
    let mut writer = PointRouteStreamWriter::new(output, maximum_node_bytes, identity, plan)?;
    while cursor.advance()? {
        let (key, value) = cursor.current()?;
        writer.push(decode_point_route_sort_record(key, value, identity)?)?;
    }
    writer.finish()
}

fn encode_component(output: &mut Vec<u8>, component: &[u8]) {
    for byte in component {
        output.push(1);
        output.push(*byte);
    }
    output.push(0);
}

fn decode_component(bytes: &[u8], offset: &mut usize) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let remaining = bytes.len().saturating_sub(*offset) / 2;
    output
        .try_reserve_exact(remaining.min(crate::config::MAX_STRING_BYTES))
        .map_err(|_| limit("point-route sort key allocation failed"))?;
    loop {
        let tag = *bytes
            .get(*offset)
            .ok_or_else(|| corrupt("point-route sort key component is truncated"))?;
        *offset = offset
            .checked_add(1)
            .ok_or_else(|| corrupt("point-route sort key offset overflows"))?;
        if tag == 0 {
            break;
        }
        if tag != 1 {
            return Err(corrupt("point-route sort key escape tag is invalid"));
        }
        let byte = *bytes
            .get(*offset)
            .ok_or_else(|| corrupt("point-route sort key escape is truncated"))?;
        *offset = offset
            .checked_add(1)
            .ok_or_else(|| corrupt("point-route sort key offset overflows"))?;
        output.push(byte);
        if output.len() > crate::config::MAX_STRING_BYTES {
            return Err(limit("point-route sort key component exceeds its limit"));
        }
    }
    Ok(output)
}

fn decode_value(bytes: &[u8]) -> Result<PointLocator> {
    if bytes.len() != POINT_ROUTE_SORT_VALUE_BYTES || bytes[..8] != VALUE_MAGIC[..] {
        return Err(corrupt("point-route sort value envelope is invalid"));
    }
    if read_u16(bytes, 8)? != MAJOR || read_u16(bytes, 10)? != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "point-route sort value version is unsupported",
        ));
    }
    if bytes[36..40].iter().any(|byte| *byte != 0)
        || bytes[44..48].iter().any(|byte| *byte != 0)
        || read_u32(bytes, VALUE_CRC_OFFSET)? != value_crc(bytes)
    {
        return Err(corrupt("point-route sort value integrity is invalid"));
    }
    Ok(PointLocator {
        partition_ordinal: read_u32(bytes, 12)?,
        fp32_page_offset: read_u64(bytes, 16)?,
        fp32_page_bytes: read_u32(bytes, 24)?,
        record_ordinal: read_u32(bytes, 28)?,
        page_header_crc32: read_u32(bytes, 32)?,
    })
}

fn value_crc(bytes: &[u8]) -> u32 {
    let mut copy = [0_u8; POINT_ROUTE_SORT_VALUE_BYTES];
    copy.copy_from_slice(bytes);
    copy[VALUE_CRC_OFFSET..VALUE_CRC_OFFSET + 4].fill(0);
    checksum::hash(&copy)
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(
        bytes
            .get(offset..offset + 2)
            .ok_or_else(|| corrupt("point-route sort value is truncated"))?
            .try_into()
            .unwrap(),
    ))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or_else(|| corrupt("point-route sort value is truncated"))?
            .try_into()
            .unwrap(),
    ))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        bytes
            .get(offset..offset + 8)
            .ok_or_else(|| corrupt("point-route sort value is truncated"))?
            .try_into()
            .unwrap(),
    ))
}

fn type_error(error: impl std::fmt::Display) -> StableError {
    corrupt(format!(
        "point-route sort key has an invalid typed value: {error}"
    ))
}
