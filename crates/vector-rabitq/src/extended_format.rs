use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::quantization::{QuantizedArtifactShape, VectorQuantizationSpec};

use crate::bitplanes;
use crate::math::{FACTOR_BYTES, Factors};

const MAGIC: &[u8; 8] = b"CGRBQX01";
const FORMAT_MAJOR: u16 = 1;
const FORMAT_MINOR: u16 = 0;
const HEADER_BYTES: usize = 144;
const PAYLOAD_DIGEST_OFFSET: usize = 96;
const HEADER_CRC_OFFSET: usize = 128;

#[derive(Debug, Clone)]
pub(crate) struct Layout {
    pub shape: QuantizedArtifactShape,
    pub bits: u8,
    pub centroid: std::ops::Range<usize>,
    pub flips: std::ops::Range<usize>,
    pub records: std::ops::Range<usize>,
    pub record_bytes: usize,
}

pub(crate) fn encode(
    spec: VectorQuantizationSpec,
    bits: u8,
    padded_dimension: usize,
    centroid: &[f32],
    flips: &[u8],
    records: &[u8],
    vector_count: u64,
) -> Result<Vec<u8>> {
    let code_bytes = bitplanes::encoded_bytes(padded_dimension, bits)?;
    let record_bytes = code_bytes.checked_add(FACTOR_BYTES).ok_or_else(limit)?;
    let count = usize::try_from(vector_count).map_err(|_| limit())?;
    if centroid.len() != padded_dimension
        || flips.len() != padded_dimension.checked_div(2).ok_or_else(limit)?
        || records.len() != record_bytes.checked_mul(count).ok_or_else(limit)?
    {
        return Err(corrupt(
            "extended artifact sections do not match their shape",
        ));
    }
    let centroid_bytes = floats_to_bytes(centroid);
    let payload_bytes = centroid_bytes
        .len()
        .checked_add(flips.len())
        .and_then(|value| value.checked_add(records.len()))
        .ok_or_else(limit)?;
    let total_bytes = HEADER_BYTES.checked_add(payload_bytes).ok_or_else(limit)?;
    let mut output = Vec::with_capacity(total_bytes);
    output.resize(HEADER_BYTES, 0);
    output.extend_from_slice(&centroid_bytes);
    output.extend_from_slice(flips);
    output.extend_from_slice(records);

    output[0..8].copy_from_slice(MAGIC);
    put_u16(&mut output, 8, FORMAT_MAJOR);
    put_u16(&mut output, 10, FORMAT_MINOR);
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    output[16] = metric_byte(spec.metric);
    output[17] = u8::from(spec.metric == VectorMetric::Cosine);
    output[18] = bits;
    output[19] = 1;
    put_u32(&mut output, 24, spec.dimension);
    put_u32(
        &mut output,
        28,
        u32::try_from(padded_dimension).map_err(|_| limit())?,
    );
    put_u64(&mut output, 32, vector_count);
    put_u64(&mut output, 40, spec.build_seed);
    put_u64(&mut output, 48, centroid_bytes.len() as u64);
    put_u64(&mut output, 56, flips.len() as u64);
    put_u64(&mut output, 64, records.len() as u64);
    put_u32(&mut output, 72, checksum::hash(&centroid_bytes));
    put_u32(&mut output, 76, checksum::hash(flips));
    put_u32(&mut output, 80, checksum::hash(records));
    put_u32(
        &mut output,
        84,
        u32::try_from(record_bytes).map_err(|_| limit())?,
    );
    put_u32(
        &mut output,
        88,
        u32::try_from(code_bytes).map_err(|_| limit())?,
    );
    let digest = blake3::hash(&output[HEADER_BYTES..]);
    output[PAYLOAD_DIGEST_OFFSET..PAYLOAD_DIGEST_OFFSET + 32].copy_from_slice(digest.as_bytes());
    let header_crc = checksum::hash(&output[..HEADER_CRC_OFFSET]);
    put_u32(&mut output, HEADER_CRC_OFFSET, header_crc);
    Ok(output)
}

pub(crate) fn inspect(spec: VectorQuantizationSpec, bits: u8, bytes: &[u8]) -> Result<Layout> {
    if bytes.len() < HEADER_BYTES
        || &bytes[..8] != MAGIC
        || u16_at(bytes, 8)? != FORMAT_MAJOR
        || u16_at(bytes, 10)? != FORMAT_MINOR
        || u32_at(bytes, 12)? != HEADER_BYTES as u32
        || bytes[20..24] != [0; 4]
        || bytes[92..96] != [0; 4]
        || bytes[132..144] != [0; 12]
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != u32_at(bytes, HEADER_CRC_OFFSET)?
    {
        return Err(corrupt(
            "extended artifact header, version or CRC is invalid",
        ));
    }
    let metric = parse_metric(bytes[16])?;
    if metric != spec.metric
        || bytes[17] != u8::from(metric == VectorMetric::Cosine)
        || bytes[18] != bits
        || bytes[19] != 1
        || u32_at(bytes, 24)? != spec.dimension
        || u64_at(bytes, 40)? != spec.build_seed
    {
        return Err(corrupt(
            "extended artifact identity does not match the spec",
        ));
    }
    let padded = usize::try_from(u32_at(bytes, 28)?).map_err(|_| limit())?;
    let count = u64_at(bytes, 32)?;
    let centroid_len = to_usize(u64_at(bytes, 48)?)?;
    let flip_len = to_usize(u64_at(bytes, 56)?)?;
    let records_len = to_usize(u64_at(bytes, 64)?)?;
    let code_bytes = bitplanes::encoded_bytes(padded, bits)?;
    let record_bytes = code_bytes.checked_add(FACTOR_BYTES).ok_or_else(limit)?;
    if padded < spec.dimension as usize
        || !padded.is_multiple_of(64)
        || centroid_len != padded.checked_mul(4).ok_or_else(limit)?
        || flip_len != padded.checked_div(2).ok_or_else(limit)?
        || records_len
            != record_bytes
                .checked_mul(usize::try_from(count).map_err(|_| limit())?)
                .ok_or_else(limit)?
        || u32_at(bytes, 84)? != u32::try_from(record_bytes).map_err(|_| limit())?
        || u32_at(bytes, 88)? != u32::try_from(code_bytes).map_err(|_| limit())?
    {
        return Err(corrupt("extended artifact section shape is invalid"));
    }
    let centroid_start = HEADER_BYTES;
    let flip_start = centroid_start.checked_add(centroid_len).ok_or_else(limit)?;
    let records_start = flip_start.checked_add(flip_len).ok_or_else(limit)?;
    let end = records_start.checked_add(records_len).ok_or_else(limit)?;
    if end != bytes.len() {
        return Err(corrupt(
            "extended artifact is truncated or has trailing bytes",
        ));
    }
    let centroid = centroid_start..flip_start;
    let flips = flip_start..records_start;
    let records = records_start..end;
    if checksum::hash(&bytes[centroid.clone()]) != u32_at(bytes, 72)?
        || checksum::hash(&bytes[flips.clone()]) != u32_at(bytes, 76)?
        || checksum::hash(&bytes[records.clone()]) != u32_at(bytes, 80)?
        || blake3::hash(&bytes[HEADER_BYTES..]).as_bytes()
            != &bytes[PAYLOAD_DIGEST_OFFSET..PAYLOAD_DIGEST_OFFSET + 32]
    {
        return Err(corrupt("extended artifact section integrity is invalid"));
    }
    validate_floats(&bytes[centroid.clone()])?;
    for record in bytes[records.clone()].chunks_exact(record_bytes) {
        let factors = factors(record, code_bytes)?;
        if factors.error < 0.0 {
            return Err(corrupt("extended artifact has a negative error factor"));
        }
    }
    let shape = QuantizedArtifactShape {
        vector_count: count,
        dimension: spec.dimension,
        padded_dimension: u32::try_from(padded).map_err(|_| limit())?,
        code_bytes_per_vector: u32::try_from(code_bytes).map_err(|_| limit())?,
        artifact_bytes: bytes.len() as u64,
    };
    shape.validate(spec)?;
    Ok(Layout {
        shape,
        bits,
        centroid,
        flips,
        records,
        record_bytes,
    })
}

pub(crate) fn centroid(bytes: &[u8], layout: &Layout) -> Result<Vec<f32>> {
    bytes[layout.centroid.clone()]
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| {
            let value = f32::from_bits(u32::from_le_bytes(*chunk));
            value
                .is_finite()
                .then_some(value)
                .ok_or_else(|| corrupt("extended artifact centroid is non-finite"))
        })
        .collect()
}

pub(crate) fn record<'a>(
    bytes: &'a [u8],
    layout: &Layout,
    index: u64,
) -> Result<(&'a [u8], Factors)> {
    if index >= layout.shape.vector_count {
        return Err(StableError::new(
            "RABITQ_VECTOR_INDEX",
            "quantized vector index is out of bounds",
        ));
    }
    let start = layout
        .records
        .start
        .checked_add(
            usize::try_from(index)
                .map_err(|_| limit())?
                .checked_mul(layout.record_bytes)
                .ok_or_else(limit)?,
        )
        .ok_or_else(limit)?;
    let record = bytes
        .get(start..start + layout.record_bytes)
        .ok_or_else(|| corrupt("extended record is truncated"))?;
    let code_bytes = layout.shape.code_bytes_per_vector as usize;
    Ok((&record[..code_bytes], factors(record, code_bytes)?))
}

pub(crate) fn append_record(output: &mut Vec<u8>, code: &[u8], factors: Factors) {
    output.extend_from_slice(code);
    output.extend_from_slice(&factors.add.to_bits().to_le_bytes());
    output.extend_from_slice(&factors.rescale.to_bits().to_le_bytes());
    output.extend_from_slice(&factors.error.to_bits().to_le_bytes());
}

fn factors(record: &[u8], offset: usize) -> Result<Factors> {
    let factors = Factors {
        add: f32_at(record, offset)?,
        rescale: f32_at(record, offset + 4)?,
        error: f32_at(record, offset + 8)?,
    };
    if [factors.add, factors.rescale, factors.error]
        .iter()
        .any(|value| !value.is_finite())
    {
        return Err(corrupt("extended artifact contains a non-finite factor"));
    }
    Ok(factors)
}

fn floats_to_bytes(values: &[f32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(values.len() * 4);
    for value in values {
        bytes.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    bytes
}

fn validate_floats(bytes: &[u8]) -> Result<()> {
    if !bytes.len().is_multiple_of(4) {
        return Err(corrupt("extended float section is misaligned"));
    }
    for chunk in bytes.as_chunks::<4>().0 {
        if !f32::from_bits(u32::from_le_bytes(*chunk)).is_finite() {
            return Err(corrupt(
                "extended float section contains a non-finite value",
            ));
        }
    }
    Ok(())
}

fn metric_byte(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::L2 => 1,
        VectorMetric::Cosine => 2,
        _ => 0,
    }
}

fn parse_metric(value: u8) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::L2),
        2 => Ok(VectorMetric::Cosine),
        _ => Err(corrupt("extended artifact metric is unknown")),
    }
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
    Ok(u16::from_le_bytes(
        take(bytes, offset, 2)?.try_into().map_err(|_| limit())?,
    ))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        take(bytes, offset, 4)?.try_into().map_err(|_| limit())?,
    ))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        take(bytes, offset, 8)?.try_into().map_err(|_| limit())?,
    ))
}

fn f32_at(bytes: &[u8], offset: usize) -> Result<f32> {
    Ok(f32::from_bits(u32_at(bytes, offset)?))
}

fn take(bytes: &[u8], offset: usize, length: usize) -> Result<&[u8]> {
    bytes
        .get(offset..offset.checked_add(length).ok_or_else(limit)?)
        .ok_or_else(|| corrupt("extended artifact is truncated"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value)
        .ok()
        .filter(|value| *value <= isize::MAX as usize)
        .ok_or_else(limit)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_EXTENDED_ARTIFACT_CORRUPT", message)
}

fn limit() -> StableError {
    StableError::new(
        "RABITQ_MEMORY_LIMIT",
        "RaBitQ memory or artifact size exceeds supported limits",
    )
}
