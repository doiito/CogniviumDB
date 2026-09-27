use std::ops::Range;

use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::segmented_quantization::{
    QuantizedVectorPageShape, SegmentedQuantizationModelShape,
};

use crate::bitplanes;
use crate::math::{FACTOR_BYTES, Factors};

const MODEL_MAGIC: &[u8; 8] = b"CGRBQM01";
const PAGE_MAGIC: &[u8; 8] = b"CGRBQP01";
const FORMAT_MAJOR: u16 = 1;
const FORMAT_MINOR: u16 = 0;
const HEADER_BYTES: usize = 144;

#[derive(Debug, Clone)]
pub(crate) struct ModelLayout {
    pub shape: SegmentedQuantizationModelShape,
    pub bits: u8,
    pub centroid: Range<usize>,
    pub flips: Range<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct PageLayout {
    pub shape: QuantizedVectorPageShape,
    pub bits: u8,
    pub records: Range<usize>,
    pub record_bytes: usize,
}

pub(crate) fn encode_model(
    spec: VectorQuantizationSpec,
    bits: u8,
    padded_dimension: usize,
    centroid: &[f32],
    flips: &[u8],
    training_vector_count: u64,
) -> Result<Vec<u8>> {
    validate_bits(bits)?;
    if centroid.len() != padded_dimension
        || flips.len() != padded_dimension.checked_div(2).ok_or_else(limit)?
    {
        return Err(corrupt("segmented model sections do not match their shape"));
    }
    let centroid_bytes = floats_to_bytes(centroid);
    let total = HEADER_BYTES
        .checked_add(centroid_bytes.len())
        .and_then(|value| value.checked_add(flips.len()))
        .ok_or_else(limit)?;
    let mut output = vec![0_u8; HEADER_BYTES];
    output.reserve(total - HEADER_BYTES);
    output.extend_from_slice(&centroid_bytes);
    output.extend_from_slice(flips);
    output[..8].copy_from_slice(MODEL_MAGIC);
    put_u16(&mut output, 8, FORMAT_MAJOR);
    put_u16(&mut output, 10, FORMAT_MINOR);
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    output[16] = metric_byte(spec.metric);
    output[17] = u8::from(spec.metric == VectorMetric::Cosine);
    output[18] = bits;
    output[19] = 1;
    put_u32(&mut output, 20, spec.dimension);
    put_u32(
        &mut output,
        24,
        u32::try_from(padded_dimension).map_err(|_| limit())?,
    );
    put_u64(&mut output, 32, training_vector_count);
    put_u64(&mut output, 40, spec.build_seed);
    put_u64(&mut output, 48, centroid_bytes.len() as u64);
    put_u64(&mut output, 56, flips.len() as u64);
    put_u32(&mut output, 64, checksum::hash(&centroid_bytes));
    put_u32(&mut output, 68, checksum::hash(flips));
    let digest = blake3::hash(&output[HEADER_BYTES..]);
    output[72..104].copy_from_slice(digest.as_bytes());
    let header_crc = checksum::hash(&output[..104]);
    put_u32(&mut output, 104, header_crc);
    Ok(output)
}

pub(crate) fn inspect_model(
    spec: VectorQuantizationSpec,
    bits: u8,
    bytes: &[u8],
) -> Result<ModelLayout> {
    validate_bits(bits)?;
    if bytes.len() < HEADER_BYTES
        || &bytes[..8] != MODEL_MAGIC
        || u16_at(bytes, 8)? != FORMAT_MAJOR
        || u16_at(bytes, 10)? != FORMAT_MINOR
        || u32_at(bytes, 12)? != HEADER_BYTES as u32
        || bytes[28..32] != [0; 4]
        || bytes[108..HEADER_BYTES] != [0; HEADER_BYTES - 108]
        || checksum::hash(&bytes[..104]) != u32_at(bytes, 104)?
    {
        return Err(corrupt("segmented model header or CRC is invalid"));
    }
    validate_identity(spec, bits, bytes)?;
    if u64_at(bytes, 40)? != spec.build_seed {
        return Err(corrupt("segmented model seed does not match the spec"));
    }
    let padded = usize::try_from(u32_at(bytes, 24)?).map_err(|_| limit())?;
    let centroid_len = to_usize(u64_at(bytes, 48)?)?;
    let flips_len = to_usize(u64_at(bytes, 56)?)?;
    if padded < spec.dimension as usize
        || !padded.is_multiple_of(64)
        || centroid_len != padded.checked_mul(4).ok_or_else(limit)?
        || flips_len != padded.checked_div(2).ok_or_else(limit)?
    {
        return Err(corrupt("segmented model section shape is invalid"));
    }
    let centroid = HEADER_BYTES..HEADER_BYTES + centroid_len;
    let flips = centroid.end..centroid.end.checked_add(flips_len).ok_or_else(limit)?;
    if flips.end != bytes.len()
        || checksum::hash(&bytes[centroid.clone()]) != u32_at(bytes, 64)?
        || checksum::hash(&bytes[flips.clone()]) != u32_at(bytes, 68)?
        || blake3::hash(&bytes[HEADER_BYTES..]).as_bytes() != take(bytes, 72, 32)?
    {
        return Err(corrupt("segmented model section integrity is invalid"));
    }
    validate_floats(&bytes[centroid.clone()])?;
    let shape = SegmentedQuantizationModelShape {
        training_vector_count: u64_at(bytes, 32)?,
        dimension: spec.dimension,
        padded_dimension: u32::try_from(padded).map_err(|_| limit())?,
        artifact_bytes: bytes.len() as u64,
        model_digest: Digest::blake3(bytes),
    };
    shape.clone().validate(spec)?;
    Ok(ModelLayout {
        shape,
        bits,
        centroid,
        flips,
    })
}

pub(crate) fn model_centroid(bytes: &[u8], layout: &ModelLayout) -> Result<Vec<f32>> {
    bytes[layout.centroid.clone()]
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| {
            let value = f32::from_bits(u32::from_le_bytes(*chunk));
            value
                .is_finite()
                .then_some(value)
                .ok_or_else(|| corrupt("segmented model centroid is non-finite"))
        })
        .collect()
}

pub(crate) fn encode_page(
    spec: VectorQuantizationSpec,
    bits: u8,
    padded_dimension: usize,
    model_digest: &Digest,
    records: &[u8],
    vector_count: u64,
) -> Result<Vec<u8>> {
    validate_bits(bits)?;
    let code_bytes = bitplanes::encoded_bytes(padded_dimension, bits)?;
    let record_bytes = code_bytes.checked_add(FACTOR_BYTES).ok_or_else(limit)?;
    let count = usize::try_from(vector_count).map_err(|_| limit())?;
    if records.len() != record_bytes.checked_mul(count).ok_or_else(limit)? {
        return Err(corrupt("segmented page records do not match their shape"));
    }
    let digest_bytes = digest_bytes(model_digest)?;
    let total = HEADER_BYTES.checked_add(records.len()).ok_or_else(limit)?;
    let mut output = vec![0_u8; HEADER_BYTES];
    output.reserve(total - HEADER_BYTES);
    output.extend_from_slice(records);
    output[..8].copy_from_slice(PAGE_MAGIC);
    put_u16(&mut output, 8, FORMAT_MAJOR);
    put_u16(&mut output, 10, FORMAT_MINOR);
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    output[16] = metric_byte(spec.metric);
    output[17] = u8::from(spec.metric == VectorMetric::Cosine);
    output[18] = bits;
    output[19] = 1;
    put_u32(&mut output, 20, spec.dimension);
    put_u32(
        &mut output,
        24,
        u32::try_from(padded_dimension).map_err(|_| limit())?,
    );
    put_u32(
        &mut output,
        28,
        u32::try_from(code_bytes).map_err(|_| limit())?,
    );
    put_u64(&mut output, 32, vector_count);
    put_u32(
        &mut output,
        40,
        u32::try_from(record_bytes).map_err(|_| limit())?,
    );
    put_u64(&mut output, 48, records.len() as u64);
    output[56..88].copy_from_slice(&digest_bytes);
    put_u32(&mut output, 88, checksum::hash(records));
    let payload_digest = blake3::hash(records);
    output[92..124].copy_from_slice(payload_digest.as_bytes());
    let header_crc = checksum::hash(&output[..124]);
    put_u32(&mut output, 124, header_crc);
    Ok(output)
}

pub(crate) fn inspect_page(
    spec: VectorQuantizationSpec,
    bits: u8,
    model_digest: &Digest,
    bytes: &[u8],
) -> Result<PageLayout> {
    validate_bits(bits)?;
    if bytes.len() < HEADER_BYTES
        || &bytes[..8] != PAGE_MAGIC
        || u16_at(bytes, 8)? != FORMAT_MAJOR
        || u16_at(bytes, 10)? != FORMAT_MINOR
        || u32_at(bytes, 12)? != HEADER_BYTES as u32
        || bytes[44..48] != [0; 4]
        || bytes[128..HEADER_BYTES] != [0; HEADER_BYTES - 128]
        || checksum::hash(&bytes[..124]) != u32_at(bytes, 124)?
    {
        return Err(corrupt("segmented page header or CRC is invalid"));
    }
    validate_identity(spec, bits, bytes)?;
    let padded = usize::try_from(u32_at(bytes, 24)?).map_err(|_| limit())?;
    let code_bytes = bitplanes::encoded_bytes(padded, bits)?;
    let record_bytes = code_bytes.checked_add(FACTOR_BYTES).ok_or_else(limit)?;
    let count = u64_at(bytes, 32)?;
    let records_len = to_usize(u64_at(bytes, 48)?)?;
    if padded < spec.dimension as usize
        || !padded.is_multiple_of(64)
        || u32_at(bytes, 28)? != u32::try_from(code_bytes).map_err(|_| limit())?
        || u32_at(bytes, 40)? != u32::try_from(record_bytes).map_err(|_| limit())?
        || records_len
            != record_bytes
                .checked_mul(usize::try_from(count).map_err(|_| limit())?)
                .ok_or_else(limit)?
        || take(bytes, 56, 32)? != digest_bytes(model_digest)?
    {
        return Err(corrupt("segmented page identity or shape is invalid"));
    }
    let records = HEADER_BYTES..HEADER_BYTES + records_len;
    if records.end != bytes.len()
        || checksum::hash(&bytes[records.clone()]) != u32_at(bytes, 88)?
        || blake3::hash(&bytes[records.clone()]).as_bytes() != take(bytes, 92, 32)?
    {
        return Err(corrupt("segmented page record integrity is invalid"));
    }
    for record in bytes[records.clone()].chunks_exact(record_bytes) {
        let factors = factors(record, code_bytes)?;
        if factors.error < 0.0 {
            return Err(corrupt("segmented page has a negative error factor"));
        }
    }
    let shape = QuantizedVectorPageShape {
        vector_count: count,
        dimension: spec.dimension,
        padded_dimension: u32::try_from(padded).map_err(|_| limit())?,
        code_bytes_per_vector: u32::try_from(code_bytes).map_err(|_| limit())?,
        artifact_bytes: bytes.len() as u64,
        model_digest: model_digest.clone(),
    };
    shape.clone().validate(spec, model_digest)?;
    Ok(PageLayout {
        shape,
        bits,
        records,
        record_bytes,
    })
}

pub(crate) fn append_record(output: &mut Vec<u8>, code: &[u8], factors: Factors) {
    output.extend_from_slice(code);
    output.extend_from_slice(&factors.add.to_bits().to_le_bytes());
    output.extend_from_slice(&factors.rescale.to_bits().to_le_bytes());
    output.extend_from_slice(&factors.error.to_bits().to_le_bytes());
}

pub(crate) fn page_record<'a>(
    bytes: &'a [u8],
    layout: &PageLayout,
    vector_index: u64,
) -> Result<(&'a [u8], Factors)> {
    if vector_index >= layout.shape.vector_count {
        return Err(StableError::new(
            "RABITQ_SEGMENTED_VECTOR_INDEX",
            "segmented vector page index is out of bounds",
        ));
    }
    let start = layout
        .records
        .start
        .checked_add(
            usize::try_from(vector_index)
                .map_err(|_| limit())?
                .checked_mul(layout.record_bytes)
                .ok_or_else(limit)?,
        )
        .ok_or_else(limit)?;
    let record = bytes
        .get(start..start + layout.record_bytes)
        .ok_or_else(|| corrupt("segmented page record is truncated"))?;
    let code_bytes = layout.shape.code_bytes_per_vector as usize;
    Ok((&record[..code_bytes], factors(record, code_bytes)?))
}

pub(crate) fn fixed_width_record(record: &[u8], code_bytes: usize) -> Result<(&[u8], Factors)> {
    if record.len() != code_bytes.checked_add(FACTOR_BYTES).ok_or_else(limit)? {
        return Err(corrupt("fixed-width segmented record length is invalid"));
    }
    let values = factors(record, code_bytes)?;
    if values.error < 0.0 {
        return Err(corrupt(
            "fixed-width segmented record has a negative error factor",
        ));
    }
    Ok((&record[..code_bytes], values))
}

fn validate_identity(spec: VectorQuantizationSpec, bits: u8, bytes: &[u8]) -> Result<()> {
    if parse_metric(bytes[16])? != spec.metric
        || bytes[17] != u8::from(spec.metric == VectorMetric::Cosine)
        || bytes[18] != bits
        || bytes[19] != 1
        || u32_at(bytes, 20)? != spec.dimension
    {
        return Err(corrupt(
            "segmented artifact identity does not match the spec",
        ));
    }
    Ok(())
}

fn factors(record: &[u8], offset: usize) -> Result<Factors> {
    let values = Factors {
        add: f32_at(record, offset)?,
        rescale: f32_at(record, offset + 4)?,
        error: f32_at(record, offset + 8)?,
    };
    if [values.add, values.rescale, values.error]
        .iter()
        .any(|value| !value.is_finite())
    {
        return Err(corrupt("segmented page contains a non-finite factor"));
    }
    Ok(values)
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt("segmented model digest is invalid"));
    }
    let mut output = [0_u8; 32];
    for (index, byte) in output.iter_mut().enumerate() {
        let start = index * 2;
        *byte = u8::from_str_radix(&digest.value[start..start + 2], 16)
            .map_err(|_| corrupt("segmented model digest is invalid"))?;
    }
    Ok(output)
}

fn floats_to_bytes(values: &[f32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(values.len() * 4);
    for value in values {
        bytes.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    bytes
}

fn validate_floats(bytes: &[u8]) -> Result<()> {
    if !bytes.len().is_multiple_of(4)
        || bytes
            .as_chunks::<4>()
            .0
            .iter()
            .any(|chunk| !f32::from_bits(u32::from_le_bytes(*chunk)).is_finite())
    {
        return Err(corrupt("segmented model float section is invalid"));
    }
    Ok(())
}

fn validate_bits(bits: u8) -> Result<()> {
    if matches!(bits, 4 | 7) {
        Ok(())
    } else {
        Err(corrupt("segmented artifact bit width is unsupported"))
    }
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
        _ => Err(corrupt("segmented artifact metric is unknown")),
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
        .ok_or_else(|| corrupt("segmented artifact is truncated"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value)
        .ok()
        .filter(|value| *value <= isize::MAX as usize)
        .ok_or_else(limit)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_SEGMENTED_ARTIFACT_CORRUPT", message)
}

fn limit() -> StableError {
    StableError::new(
        "RABITQ_MEMORY_LIMIT",
        "RaBitQ memory or artifact size exceeds supported limits",
    )
}
