use cognivium_common::Result;

use crate::error::{corrupt, invalid};
use crate::event::{Coverage, OperationCounts, ResourceObservation, SoakEvent};
use crate::plan::{
    Architecture, CertificationTier, ControlLimits, CoverageMinimums, PLAN_FORMAT_MAJOR,
    PLAN_FORMAT_MINOR, SoakPlan,
};

pub(crate) const PLAN_BYTES: usize = 512;
pub(crate) const EVENT_BYTES: usize = 640;
const PLAN_HEADER_BYTES: usize = 128;
const EVENT_HEADER_BYTES: usize = 256;
const PLAN_MAGIC: [u8; 8] = *b"CVSOAKP1";
const EVENT_MAGIC: [u8; 8] = *b"CVSOAKE1";
const PLAN_FILE_DIGEST: std::ops::Range<usize> = 52..84;
const PLAN_HEADER_CRC: usize = 88;
const EVENT_FILE_DIGEST: std::ops::Range<usize> = 120..152;
const EVENT_HEADER_CRC: usize = 188;

pub(crate) fn encode_plan(plan: &SoakPlan) -> Result<Vec<u8>> {
    let mut output = vec![0_u8; PLAN_BYTES];
    output[..8].copy_from_slice(&PLAN_MAGIC);
    put_u16(&mut output, 8, PLAN_FORMAT_MAJOR);
    put_u16(&mut output, 10, PLAN_FORMAT_MINOR);
    put_u32(&mut output, 12, PLAN_HEADER_BYTES as u32);
    put_u32(&mut output, 16, PLAN_BYTES as u32);
    let payload = &mut output[PLAN_HEADER_BYTES..];
    payload[..16].copy_from_slice(&plan.run_id);
    payload[16..48].copy_from_slice(&plan.revision);
    payload[48] = plan.revision_bytes;
    payload[49] = u8::from(plan.dirty);
    payload[50] = plan.architecture as u8;
    payload[51] = plan.tier as u8;
    put_u64(payload, 56, plan.seed);
    put_u64(payload, 64, plan.window_target_ns);
    put_u64(payload, 72, plan.max_window_gap_ns);
    put_u64(payload, 80, plan.min_windows);
    payload[88..120].copy_from_slice(&plan.expected_formats_digest);
    put_u64(payload, 120, plan.limits.max_events);
    put_u32(payload, 128, plan.limits.max_attempts_per_event);
    put_u64(payload, 136, plan.limits.max_control_bytes);
    put_u64(payload, 144, plan.limits.max_diagnostic_bytes);
    put_array_u64(payload, 152, plan.coverage.as_array());
    let payload_digest = blake3::hash(payload);
    output[20..52].copy_from_slice(payload_digest.as_bytes());
    let payload_crc = crc32fast::hash(&output[PLAN_HEADER_BYTES..]);
    put_u32(&mut output, 84, payload_crc);
    let digest = canonical_digest(&output, PLAN_FILE_DIGEST.clone(), PLAN_HEADER_CRC)?;
    output[PLAN_FILE_DIGEST].copy_from_slice(&digest);
    let header_crc = header_crc(&output, PLAN_HEADER_BYTES, PLAN_HEADER_CRC)?;
    put_u32(&mut output, PLAN_HEADER_CRC, header_crc);
    Ok(output)
}

pub(crate) fn decode_plan(bytes: &[u8]) -> Result<SoakPlan> {
    if bytes.len() != PLAN_BYTES {
        return Err(corrupt("soak plan length is not exact"));
    }
    if bytes[..8] != PLAN_MAGIC
        || read_u16(bytes, 8)? != PLAN_FORMAT_MAJOR
        || read_u16(bytes, 10)? != PLAN_FORMAT_MINOR
        || read_u32(bytes, 12)? != PLAN_HEADER_BYTES as u32
        || read_u32(bytes, 16)? != PLAN_BYTES as u32
    {
        return Err(corrupt("soak plan magic or format is invalid"));
    }
    if bytes[92..PLAN_HEADER_BYTES].iter().any(|value| *value != 0) {
        return Err(corrupt("soak plan header reserved bytes are nonzero"));
    }
    let payload = &bytes[PLAN_HEADER_BYTES..];
    if payload[52..56].iter().any(|value| *value != 0)
        || payload[132..136].iter().any(|value| *value != 0)
        || payload[248..].iter().any(|value| *value != 0)
    {
        return Err(corrupt("soak plan payload reserved bytes are nonzero"));
    }
    verify_integrity(
        bytes,
        PLAN_HEADER_BYTES,
        20..52,
        84,
        PLAN_FILE_DIGEST.clone(),
        PLAN_HEADER_CRC,
    )?;
    let dirty = match payload[49] {
        0 => false,
        1 => true,
        _ => return Err(corrupt("soak plan dirty flag is noncanonical")),
    };
    let plan = SoakPlan {
        run_id: array::<16>(payload, 0)?,
        revision: array::<32>(payload, 16)?,
        revision_bytes: payload[48],
        dirty,
        architecture: Architecture::from_tag(payload[50])?,
        tier: CertificationTier::from_tag(payload[51])?,
        seed: read_u64(payload, 56)?,
        window_target_ns: read_u64(payload, 64)?,
        max_window_gap_ns: read_u64(payload, 72)?,
        min_windows: read_u64(payload, 80)?,
        expected_formats_digest: array::<32>(payload, 88)?,
        limits: ControlLimits {
            max_events: read_u64(payload, 120)?,
            max_attempts_per_event: read_u32(payload, 128)?,
            max_control_bytes: read_u64(payload, 136)?,
            max_diagnostic_bytes: read_u64(payload, 144)?,
        },
        coverage: CoverageMinimums::from_array(read_array_u64(payload, 152)?),
    };
    plan.validate()
        .map_err(|_| corrupt("soak plan semantic contract is invalid"))?;
    Ok(plan)
}

pub(crate) fn encode_event(event: &SoakEvent) -> Result<Vec<u8>> {
    let mut output = vec![0_u8; EVENT_BYTES];
    output[..8].copy_from_slice(&EVENT_MAGIC);
    put_u16(&mut output, 8, 1);
    put_u16(&mut output, 10, 0);
    put_u32(&mut output, 12, EVENT_HEADER_BYTES as u32);
    put_u32(&mut output, 16, EVENT_BYTES as u32);
    output[24..40].copy_from_slice(&event.run_id);
    output[40..72].copy_from_slice(&event.plan_digest);
    put_u64(&mut output, 72, event.sequence);
    output[80..112].copy_from_slice(&event.previous_event_digest);
    put_u32(&mut output, 112, event.attempt);
    let payload = &mut output[EVENT_HEADER_BYTES..];
    put_u64(payload, 0, event.database_head_before);
    put_u64(payload, 8, event.database_head_after);
    put_u64(payload, 16, event.started_unix_ms);
    put_u64(payload, 24, event.finished_unix_ms);
    put_u64(payload, 32, event.active_ns);
    put_u64(payload, 40, event.preceding_gap_ns);
    put_array_u64(payload, 48, event.operations.as_array());
    put_array_u64(payload, 144, event.resources.as_array());
    put_u64(payload, 240, event.coverage.0);
    payload[256..288].copy_from_slice(&event.oracle_digest);
    payload[288..320].copy_from_slice(&event.metrics_digest);
    payload[320..352].copy_from_slice(&event.database_identity_digest);
    let payload_digest = blake3::hash(payload);
    output[152..184].copy_from_slice(payload_digest.as_bytes());
    let payload_crc = crc32fast::hash(&output[EVENT_HEADER_BYTES..]);
    put_u32(&mut output, 184, payload_crc);
    let digest = canonical_digest(&output, EVENT_FILE_DIGEST.clone(), EVENT_HEADER_CRC)?;
    output[EVENT_FILE_DIGEST].copy_from_slice(&digest);
    let header_crc = header_crc(&output, EVENT_HEADER_BYTES, EVENT_HEADER_CRC)?;
    put_u32(&mut output, EVENT_HEADER_CRC, header_crc);
    Ok(output)
}

pub(crate) fn decode_event(bytes: &[u8]) -> Result<(SoakEvent, [u8; 32])> {
    if bytes.len() != EVENT_BYTES {
        return Err(corrupt("soak event length is not exact"));
    }
    if bytes[..8] != EVENT_MAGIC
        || read_u16(bytes, 8)? != 1
        || read_u16(bytes, 10)? != 0
        || read_u32(bytes, 12)? != EVENT_HEADER_BYTES as u32
        || read_u32(bytes, 16)? != EVENT_BYTES as u32
    {
        return Err(corrupt("soak event magic or format is invalid"));
    }
    if bytes[20..24].iter().any(|value| *value != 0)
        || bytes[116..120].iter().any(|value| *value != 0)
        || bytes[192..EVENT_HEADER_BYTES]
            .iter()
            .any(|value| *value != 0)
    {
        return Err(corrupt("soak event header reserved bytes are nonzero"));
    }
    let payload = &bytes[EVENT_HEADER_BYTES..];
    if payload[248..256].iter().any(|value| *value != 0)
        || payload[352..].iter().any(|value| *value != 0)
    {
        return Err(corrupt("soak event payload reserved bytes are nonzero"));
    }
    verify_integrity(
        bytes,
        EVENT_HEADER_BYTES,
        152..184,
        184,
        EVENT_FILE_DIGEST.clone(),
        EVENT_HEADER_CRC,
    )?;
    let operations = OperationCounts::from_array(read_array_u64(payload, 48)?);
    let resources = ResourceObservation::from_array(read_array_u64(payload, 144)?);
    let digest = array::<32>(bytes, EVENT_FILE_DIGEST.start)?;
    Ok((
        SoakEvent {
            run_id: array::<16>(bytes, 24)?,
            plan_digest: array::<32>(bytes, 40)?,
            sequence: read_u64(bytes, 72)?,
            previous_event_digest: array::<32>(bytes, 80)?,
            attempt: read_u32(bytes, 112)?,
            database_head_before: read_u64(payload, 0)?,
            database_head_after: read_u64(payload, 8)?,
            started_unix_ms: read_u64(payload, 16)?,
            finished_unix_ms: read_u64(payload, 24)?,
            active_ns: read_u64(payload, 32)?,
            preceding_gap_ns: read_u64(payload, 40)?,
            operations,
            resources,
            coverage: Coverage(read_u64(payload, 240)?),
            oracle_digest: array::<32>(payload, 256)?,
            metrics_digest: array::<32>(payload, 288)?,
            database_identity_digest: array::<32>(payload, 320)?,
        },
        digest,
    ))
}

fn verify_integrity(
    bytes: &[u8],
    header_bytes: usize,
    payload_digest: std::ops::Range<usize>,
    payload_crc: usize,
    file_digest: std::ops::Range<usize>,
    header_crc_offset: usize,
) -> Result<()> {
    if read_u32(bytes, header_crc_offset)? != header_crc(bytes, header_bytes, header_crc_offset)? {
        return Err(corrupt("soak header CRC is invalid"));
    }
    let payload = &bytes[header_bytes..];
    if read_u32(bytes, payload_crc)? != crc32fast::hash(payload)
        || bytes[payload_digest] != *blake3::hash(payload).as_bytes()
    {
        return Err(corrupt("soak payload integrity is invalid"));
    }
    if bytes[file_digest.clone()] != canonical_digest(bytes, file_digest, header_crc_offset)? {
        return Err(corrupt("soak file digest is invalid"));
    }
    Ok(())
}

fn canonical_digest(
    bytes: &[u8],
    digest_range: std::ops::Range<usize>,
    header_crc_offset: usize,
) -> Result<[u8; 32]> {
    if digest_range.end > bytes.len() || header_crc_offset + 4 > bytes.len() {
        return Err(corrupt("soak digest region is out of bounds"));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-soak-wire-v1");
    hasher.update(&bytes[..digest_range.start]);
    hasher.update(&[0_u8; 32]);
    hasher.update(&bytes[digest_range.end..header_crc_offset]);
    hasher.update(&[0_u8; 4]);
    hasher.update(&bytes[header_crc_offset + 4..]);
    Ok(*hasher.finalize().as_bytes())
}

fn header_crc(bytes: &[u8], header_bytes: usize, offset: usize) -> Result<u32> {
    let header = bytes
        .get(..header_bytes)
        .ok_or_else(|| corrupt("soak header is truncated"))?;
    if offset + 4 > header.len() {
        return Err(corrupt("soak header CRC offset is invalid"));
    }
    let mut canonical = header.to_vec();
    canonical[offset..offset + 4].fill(0);
    Ok(crc32fast::hash(&canonical))
}

fn put_array_u64<const N: usize>(output: &mut [u8], offset: usize, values: [u64; N]) {
    for (index, value) in values.into_iter().enumerate() {
        put_u64(output, offset + index * 8, value);
    }
}

fn read_array_u64<const N: usize>(input: &[u8], offset: usize) -> Result<[u64; N]> {
    let mut values = [0_u64; N];
    for (index, value) in values.iter_mut().enumerate() {
        *value = read_u64(input, offset + index * 8)?;
    }
    Ok(values)
}

fn array<const N: usize>(input: &[u8], offset: usize) -> Result<[u8; N]> {
    input
        .get(offset..offset + N)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("soak fixed-width field is truncated"))
}

fn put_u16(output: &mut [u8], offset: usize, value: u16) {
    output[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut [u8], offset: usize, value: u32) {
    output[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut [u8], offset: usize, value: u64) {
    output[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn read_u16(input: &[u8], offset: usize) -> Result<u16> {
    input
        .get(offset..offset + 2)
        .and_then(|value| value.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("soak u16 field is truncated"))
}

fn read_u32(input: &[u8], offset: usize) -> Result<u32> {
    input
        .get(offset..offset + 4)
        .and_then(|value| value.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("soak u32 field is truncated"))
}

fn read_u64(input: &[u8], offset: usize) -> Result<u64> {
    input
        .get(offset..offset + 8)
        .and_then(|value| value.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("soak u64 field is truncated"))
}

pub(crate) fn parse_revision_hex(value: &str) -> Result<([u8; 32], u8)> {
    if !matches!(value.len(), 40 | 64)
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid(
            "soak revision must be 40 or 64 lowercase hexadecimal characters",
        ));
    }
    let mut output = [0_u8; 32];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        output[index] = (hex(pair[0])? << 4) | hex(pair[1])?;
    }
    Ok((output, (value.len() / 2) as u8))
}

fn hex(value: u8) -> Result<u8> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err(invalid("soak revision contains non-hexadecimal data")),
    }
}
