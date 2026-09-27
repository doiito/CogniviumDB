use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;

use crate::point_route::{
    POINT_ROUTE_SORT_VALUE_BYTES, PointRouteFileIdentity, PointRouteRecord, PointRouteRecordSource,
    decode_point_route_sort_record, encode_point_route_sort_record, maximum_sort_key_bytes,
};

use super::{corrupt, limit};

const MAGIC: &[u8; 8] = b"CGVPRS01";
const FRAME_MAGIC: &[u8; 8] = b"CGVPRF01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub const POINT_ROUTE_SPOOL_HEADER_BYTES: usize = 128;
const FRAME_HEADER_BYTES: usize = 32;
const HEADER_CRC_OFFSET: usize = 120;
const FRAME_CRC_OFFSET: usize = 28;
const IDENTITY_DOMAIN: &[u8] = b"cognivium.point-route-spool.identity.v1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointRouteSpoolSummary {
    pub record_count: u64,
    pub body_bytes: u64,
    pub file_bytes: u64,
    pub maximum_key_bytes: u32,
    pub maximum_value_bytes: u32,
    pub maximum_frame_bytes: u32,
    pub body_digest: [u8; 32],
}

impl PointRouteSpoolSummary {
    pub fn validate(self) -> Result<Self> {
        let expected_file = (POINT_ROUTE_SPOOL_HEADER_BYTES as u64)
            .checked_add(self.body_bytes)
            .ok_or_else(|| limit("point-route spool file bytes overflow"))?;
        let empty = self.record_count == 0;
        let minimum_body_bytes = self
            .record_count
            .checked_mul(FRAME_HEADER_BYTES as u64)
            .ok_or_else(|| limit("point-route spool minimum body bytes overflow"))?;
        let maximum_key_bytes = u32::try_from(maximum_sort_key_bytes()?)
            .map_err(|_| limit("point-route spool key limit exceeds u32"))?;
        let maximum_canonical_frame = (FRAME_HEADER_BYTES as u32)
            .checked_add(maximum_key_bytes)
            .and_then(|bytes| bytes.checked_add(POINT_ROUTE_SORT_VALUE_BYTES as u32))
            .ok_or_else(|| limit("point-route spool maximum frame bytes overflow"))?;
        if self.file_bytes != expected_file
            || empty
                != (self.body_bytes == 0
                    && self.maximum_key_bytes == 0
                    && self.maximum_value_bytes == 0
                    && self.maximum_frame_bytes == 0)
            || (empty && self.body_digest != *blake3::hash(&[]).as_bytes())
            || (!empty
                && (self.body_bytes < minimum_body_bytes
                    || self.maximum_key_bytes == 0
                    || self.maximum_value_bytes == 0
                    || self.maximum_key_bytes > maximum_key_bytes
                    || self.maximum_value_bytes != POINT_ROUTE_SORT_VALUE_BYTES as u32
                    || self.maximum_frame_bytes > maximum_canonical_frame
                    || self.maximum_frame_bytes
                        < (FRAME_HEADER_BYTES as u32)
                            .checked_add(self.maximum_key_bytes)
                            .ok_or_else(|| limit("point-route spool key frame bytes overflow"))?
                    || self.maximum_frame_bytes
                        < (FRAME_HEADER_BYTES as u32)
                            .checked_add(self.maximum_value_bytes)
                            .ok_or_else(|| {
                                limit("point-route spool value frame bytes overflow")
                            })?
                    || u64::from(self.maximum_frame_bytes) > self.body_bytes))
        {
            return Err(corrupt("point-route spool summary is invalid"));
        }
        Ok(self)
    }
}

pub fn encode_point_route_spool_header(
    identity: PointRouteFileIdentity,
    fp32_file_digest: [u8; 32],
    summary: PointRouteSpoolSummary,
) -> Result<[u8; POINT_ROUTE_SPOOL_HEADER_BYTES]> {
    let summary = summary.validate()?;
    let mut header = [0_u8; POINT_ROUTE_SPOOL_HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    put_u16(&mut header, 8, MAJOR);
    put_u16(&mut header, 10, MINOR);
    put_u32(&mut header, 12, POINT_ROUTE_SPOOL_HEADER_BYTES as u32);
    put_u64(&mut header, 16, summary.file_bytes);
    put_u64(&mut header, 24, summary.record_count);
    put_u64(&mut header, 32, summary.body_bytes);
    put_u32(&mut header, 40, summary.maximum_key_bytes);
    put_u32(&mut header, 44, summary.maximum_value_bytes);
    put_u32(&mut header, 48, summary.maximum_frame_bytes);
    header[56..88].copy_from_slice(&identity_digest(identity, fp32_file_digest));
    header[88..120].copy_from_slice(&summary.body_digest);
    let crc = checksum::hash(&header);
    put_u32(&mut header, HEADER_CRC_OFFSET, crc);
    Ok(header)
}

pub fn inspect_point_route_spool_header(
    header: &[u8],
    identity: PointRouteFileIdentity,
    fp32_file_digest: [u8; 32],
) -> Result<PointRouteSpoolSummary> {
    if header.len() != POINT_ROUTE_SPOOL_HEADER_BYTES || header[..8] != MAGIC[..] {
        return Err(corrupt(
            "point-route spool header magic or length is invalid",
        ));
    }
    let stored_crc = u32_at(header, HEADER_CRC_OFFSET)?;
    let mut protected = [0_u8; POINT_ROUTE_SPOOL_HEADER_BYTES];
    protected.copy_from_slice(header);
    put_u32(&mut protected, HEADER_CRC_OFFSET, 0);
    if u16_at(header, 8)? != MAJOR
        || u16_at(header, 10)? != MINOR
        || u32_at(header, 12)? as usize != POINT_ROUTE_SPOOL_HEADER_BYTES
        || header[52..56].iter().any(|byte| *byte != 0)
        || header[124..].iter().any(|byte| *byte != 0)
        || header[56..88] != identity_digest(identity, fp32_file_digest)
        || stored_crc != checksum::hash(&protected)
    {
        return Err(corrupt("point-route spool header identity is invalid"));
    }
    PointRouteSpoolSummary {
        file_bytes: u64_at(header, 16)?,
        record_count: u64_at(header, 24)?,
        body_bytes: u64_at(header, 32)?,
        maximum_key_bytes: u32_at(header, 40)?,
        maximum_value_bytes: u32_at(header, 44)?,
        maximum_frame_bytes: u32_at(header, 48)?,
        body_digest: array_at(header, 88)?,
    }
    .validate()
}

pub struct PointRouteSpoolBodyWriter<'a> {
    output: &'a mut dyn Write,
    encoder: PointRouteFrameEncoder,
}

impl std::fmt::Debug for PointRouteSpoolBodyWriter<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PointRouteSpoolBodyWriter")
            .field("encoder", &self.encoder)
            .finish_non_exhaustive()
    }
}

impl<'a> PointRouteSpoolBodyWriter<'a> {
    pub fn new(output: &'a mut dyn Write, identity: PointRouteFileIdentity) -> Self {
        Self {
            output,
            encoder: PointRouteFrameEncoder::new(identity),
        }
    }

    pub fn push(&mut self, record: &PointRouteRecord) -> Result<()> {
        self.encoder.push(self.output, record)
    }

    pub fn finish(self) -> Result<PointRouteSpoolSummary> {
        self.encoder.finish()
    }
}

#[derive(Debug)]
pub(super) struct PointRouteFrameEncoder {
    identity: PointRouteFileIdentity,
    record_count: u64,
    body_bytes: u64,
    maximum_key_bytes: u32,
    maximum_value_bytes: u32,
    maximum_frame_bytes: u32,
    hasher: blake3::Hasher,
}

impl PointRouteFrameEncoder {
    pub(super) fn new(identity: PointRouteFileIdentity) -> Self {
        Self {
            identity,
            record_count: 0,
            body_bytes: 0,
            maximum_key_bytes: 0,
            maximum_value_bytes: 0,
            maximum_frame_bytes: 0,
            hasher: blake3::Hasher::new(),
        }
    }

    pub(super) fn push(&mut self, output: &mut dyn Write, record: &PointRouteRecord) -> Result<()> {
        let (key, value) = encode_point_route_sort_record(record, self.identity)?;
        let key_bytes = u32::try_from(key.len())
            .map_err(|_| limit("point-route spool key bytes exceed u32"))?;
        let value_bytes = u32::try_from(value.len())
            .map_err(|_| limit("point-route spool value bytes exceed u32"))?;
        let frame_bytes = (FRAME_HEADER_BYTES as u32)
            .checked_add(key_bytes)
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .ok_or_else(|| limit("point-route spool frame bytes overflow"))?;
        let mut frame_header = [0_u8; FRAME_HEADER_BYTES];
        frame_header[..8].copy_from_slice(FRAME_MAGIC);
        put_u32(&mut frame_header, 8, frame_bytes);
        put_u32(&mut frame_header, 12, key_bytes);
        put_u32(&mut frame_header, 16, value_bytes);
        put_u32(&mut frame_header, 20, checksum::hash(&key));
        put_u32(&mut frame_header, 24, checksum::hash(&value));
        let frame_crc = checksum::hash(&frame_header);
        put_u32(&mut frame_header, FRAME_CRC_OFFSET, frame_crc);
        output.write_all(&frame_header).map_err(stream_io)?;
        output.write_all(&key).map_err(stream_io)?;
        output.write_all(&value).map_err(stream_io)?;
        self.hasher.update(&frame_header);
        self.hasher.update(&key);
        self.hasher.update(&value);
        self.record_count = self
            .record_count
            .checked_add(1)
            .ok_or_else(|| limit("point-route spool record count overflows"))?;
        self.body_bytes = self
            .body_bytes
            .checked_add(u64::from(frame_bytes))
            .ok_or_else(|| limit("point-route spool body bytes overflow"))?;
        self.maximum_key_bytes = self.maximum_key_bytes.max(key_bytes);
        self.maximum_value_bytes = self.maximum_value_bytes.max(value_bytes);
        self.maximum_frame_bytes = self.maximum_frame_bytes.max(frame_bytes);
        Ok(())
    }

    pub(super) fn summary(&self) -> Result<PointRouteSpoolSummary> {
        PointRouteSpoolSummary {
            record_count: self.record_count,
            body_bytes: self.body_bytes,
            file_bytes: (POINT_ROUTE_SPOOL_HEADER_BYTES as u64)
                .checked_add(self.body_bytes)
                .ok_or_else(|| limit("point-route spool file bytes overflow"))?,
            maximum_key_bytes: self.maximum_key_bytes,
            maximum_value_bytes: self.maximum_value_bytes,
            maximum_frame_bytes: self.maximum_frame_bytes,
            body_digest: *self.hasher.finalize().as_bytes(),
        }
        .validate()
    }

    pub(super) fn finish(self) -> Result<PointRouteSpoolSummary> {
        self.summary()
    }
}

#[derive(Debug)]
pub struct PointRouteSpoolCursor {
    source: Arc<dyn ArtifactByteSource>,
    identity: PointRouteFileIdentity,
    base_offset: u64,
    summary: PointRouteSpoolSummary,
    body_offset: u64,
    emitted: u64,
    hasher: blake3::Hasher,
    ended: bool,
}

impl PointRouteSpoolCursor {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        base_offset: u64,
        spool_bytes: u64,
        identity: PointRouteFileIdentity,
        fp32_file_digest: [u8; 32],
    ) -> Result<Self> {
        let end = base_offset
            .checked_add(spool_bytes)
            .ok_or_else(|| corrupt("point-route spool source range overflows"))?;
        if spool_bytes < POINT_ROUTE_SPOOL_HEADER_BYTES as u64 || end > source.len() {
            return Err(corrupt("point-route spool source range is invalid"));
        }
        let mut header = [0_u8; POINT_ROUTE_SPOOL_HEADER_BYTES];
        source
            .read_exact_at(base_offset, &mut header)
            .map_err(source_io)?;
        let summary = inspect_point_route_spool_header(&header, identity, fp32_file_digest)?;
        if summary.file_bytes != spool_bytes {
            return Err(corrupt(
                "point-route spool range length disagrees with header",
            ));
        }
        Ok(Self {
            source,
            identity,
            base_offset,
            summary,
            body_offset: 0,
            emitted: 0,
            hasher: blake3::Hasher::new(),
            ended: false,
        })
    }

    pub const fn summary(&self) -> PointRouteSpoolSummary {
        self.summary
    }

    fn finish(&mut self) -> Result<()> {
        if self.body_offset != self.summary.body_bytes
            || self.emitted != self.summary.record_count
            || *self.hasher.finalize().as_bytes() != self.summary.body_digest
        {
            return Err(corrupt("point-route spool body summary is invalid"));
        }
        self.ended = true;
        Ok(())
    }
}

impl PointRouteRecordSource for PointRouteSpoolCursor {
    fn next_record(&mut self) -> Result<Option<PointRouteRecord>> {
        if self.ended {
            return Ok(None);
        }
        if self.emitted == self.summary.record_count {
            self.finish()?;
            return Ok(None);
        }
        let frame_offset = self
            .base_offset
            .checked_add(POINT_ROUTE_SPOOL_HEADER_BYTES as u64)
            .and_then(|offset| offset.checked_add(self.body_offset))
            .ok_or_else(|| corrupt("point-route spool frame offset overflows"))?;
        let mut header = [0_u8; FRAME_HEADER_BYTES];
        self.source
            .read_exact_at(frame_offset, &mut header)
            .map_err(source_io)?;
        let stored_crc = u32_at(&header, FRAME_CRC_OFFSET)?;
        put_u32(&mut header, FRAME_CRC_OFFSET, 0);
        let frame_bytes = u32_at(&header, 8)?;
        let key_bytes = u32_at(&header, 12)?;
        let value_bytes = u32_at(&header, 16)?;
        if header[..8] != FRAME_MAGIC[..]
            || stored_crc != checksum::hash(&header)
            || frame_bytes
                != (FRAME_HEADER_BYTES as u32)
                    .checked_add(key_bytes)
                    .and_then(|bytes| bytes.checked_add(value_bytes))
                    .ok_or_else(|| corrupt("point-route spool frame length overflows"))?
            || key_bytes == 0
            || value_bytes != POINT_ROUTE_SORT_VALUE_BYTES as u32
            || key_bytes as usize > maximum_sort_key_bytes()?
            || key_bytes > self.summary.maximum_key_bytes
            || value_bytes > self.summary.maximum_value_bytes
            || frame_bytes > self.summary.maximum_frame_bytes
            || self
                .body_offset
                .checked_add(u64::from(frame_bytes))
                .is_none_or(|end| end > self.summary.body_bytes)
        {
            return Err(corrupt("point-route spool frame header is invalid"));
        }
        put_u32(&mut header, FRAME_CRC_OFFSET, stored_crc);
        let key_len = key_bytes as usize;
        let value_len = value_bytes as usize;
        let mut bytes = vec![0_u8; key_len + value_len];
        self.source
            .read_exact_at(frame_offset + FRAME_HEADER_BYTES as u64, &mut bytes)
            .map_err(source_io)?;
        let (key, value) = bytes.split_at(key_len);
        if checksum::hash(key) != u32_at(&header, 20)?
            || checksum::hash(value) != u32_at(&header, 24)?
        {
            return Err(corrupt(
                "point-route spool frame payload checksum is invalid",
            ));
        }
        self.hasher.update(&header);
        self.hasher.update(&bytes);
        self.body_offset = self
            .body_offset
            .checked_add(u64::from(frame_bytes))
            .ok_or_else(|| corrupt("point-route spool body offset overflows"))?;
        self.emitted = self
            .emitted
            .checked_add(1)
            .ok_or_else(|| corrupt("point-route spool emitted count overflows"))?;
        decode_point_route_sort_record(key, value, self.identity).map(Some)
    }
}

pub(super) fn decode_point_route_frames(
    mut bytes: &[u8],
    identity: PointRouteFileIdentity,
    expected_count: u32,
    maximum_key_bytes: u32,
    maximum_frame_bytes: u32,
) -> Result<Vec<PointRouteRecord>> {
    let capacity = usize::try_from(expected_count)
        .map_err(|_| corrupt("point-route frame count exceeds usize"))?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(capacity)
        .map_err(|_| limit("point-route frame result allocation failed"))?;
    while !bytes.is_empty() {
        let header = bytes
            .get(..FRAME_HEADER_BYTES)
            .ok_or_else(|| corrupt("point-route spool frame header is truncated"))?;
        let frame_bytes = u32_at(header, 8)?;
        let frame_len = frame_bytes as usize;
        let frame = bytes
            .get(..frame_len)
            .ok_or_else(|| corrupt("point-route spool frame is truncated"))?;
        let key_bytes = u32_at(header, 12)?;
        let value_bytes = u32_at(header, 16)?;
        let mut protected = [0_u8; FRAME_HEADER_BYTES];
        protected.copy_from_slice(header);
        let stored_crc = u32_at(&protected, FRAME_CRC_OFFSET)?;
        put_u32(&mut protected, FRAME_CRC_OFFSET, 0);
        if header[..8] != FRAME_MAGIC[..]
            || stored_crc != checksum::hash(&protected)
            || frame_bytes
                != (FRAME_HEADER_BYTES as u32)
                    .checked_add(key_bytes)
                    .and_then(|value| value.checked_add(value_bytes))
                    .ok_or_else(|| corrupt("point-route spool frame length overflows"))?
            || key_bytes == 0
            || key_bytes > maximum_key_bytes
            || key_bytes as usize > maximum_sort_key_bytes()?
            || value_bytes != POINT_ROUTE_SORT_VALUE_BYTES as u32
            || frame_bytes > maximum_frame_bytes
        {
            return Err(corrupt("point-route spool frame header is invalid"));
        }
        let key_start = FRAME_HEADER_BYTES;
        let value_start = key_start
            .checked_add(key_bytes as usize)
            .ok_or_else(|| corrupt("point-route spool key range overflows"))?;
        let key = &frame[key_start..value_start];
        let value = &frame[value_start..];
        if checksum::hash(key) != u32_at(header, 20)?
            || checksum::hash(value) != u32_at(header, 24)?
        {
            return Err(corrupt(
                "point-route spool frame payload checksum is invalid",
            ));
        }
        records.push(decode_point_route_sort_record(key, value, identity)?);
        if records.len() > capacity {
            return Err(corrupt(
                "point-route spool emitted more frames than declared",
            ));
        }
        bytes = &bytes[frame_len..];
    }
    if records.len() != capacity {
        return Err(corrupt(
            "point-route spool frame count disagrees with its block",
        ));
    }
    Ok(records)
}

fn identity_digest(identity: PointRouteFileIdentity, fp32_file_digest: [u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(IDENTITY_DOMAIN);
    hasher.update(&identity.fp32_data_file_bytes.to_le_bytes());
    hasher.update(&identity.partition_model_digest);
    hasher.update(&identity.locality_layout_digest);
    hasher.update(&fp32_file_digest);
    *hasher.finalize().as_bytes()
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

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(array_at(bytes, offset)?))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(array_at(bytes, offset)?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(array_at(bytes, offset)?))
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("point-route spool field is truncated"))
}

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new(
        "PAGED_VECTOR_POINT_ROUTE_SPOOL_STREAM_IO",
        error.to_string(),
    )
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new(
        "PAGED_VECTOR_POINT_ROUTE_SPOOL_SOURCE_IO",
        error.to_string(),
    )
}
