use cognivium_common::Result;

use crate::error::{corrupt, invalid};
use crate::event::{Coverage, OperationCounts, ResourceObservation, SoakEvent};
use crate::fixed_wire::{
    IntegrityLayout, array, put_array_u64, put_u16, put_u32, put_u64, read_array_u64, read_u16,
    read_u32, read_u64,
};
use crate::plan::{
    Architecture, AuthorityStatePolicy, CertificationTier, ControlLimits, CoverageMinimums,
    PLAN_FORMAT_MAJOR, PLAN_FORMAT_MINOR, SoakPlan,
};

pub(crate) const PLAN_BYTES: usize = crate::formats::PLAN.fixed_bytes();
pub const EVENT_BYTES: usize = crate::formats::EVENT.fixed_bytes();
const EVENT_FORMAT_MAJOR: u16 = crate::formats::EVENT.major();
const EVENT_FORMAT_MINOR: u16 = crate::formats::EVENT
    .minor()
    .expect("event has a minor version");
const PLAN_HEADER_BYTES: usize = 128;
const EVENT_HEADER_BYTES: usize = 256;
const PLAN_MAGIC: [u8; 8] = *b"CVSOAKP1";
const EVENT_MAGIC: [u8; 8] = *b"CVSOAKE1";
const PLAN_FILE_DIGEST: std::ops::Range<usize> = 52..84;
const PLAN_HEADER_CRC: usize = 88;
const EVENT_FILE_DIGEST: std::ops::Range<usize> = 120..152;
const EVENT_HEADER_CRC: usize = 188;
const PLAN_WIRE_DOMAIN: &[u8] = b"cognivium-soak-wire-v1";
const EVENT_WIRE_DOMAIN: &[u8] = b"cognivium-soak-event-v1-2";

fn plan_integrity() -> IntegrityLayout {
    IntegrityLayout {
        header_bytes: PLAN_HEADER_BYTES,
        payload_digest: 20..52,
        payload_crc: 84,
        file_digest: PLAN_FILE_DIGEST.clone(),
        header_crc: PLAN_HEADER_CRC,
        domain: PLAN_WIRE_DOMAIN,
    }
}

fn event_integrity() -> IntegrityLayout {
    IntegrityLayout {
        header_bytes: EVENT_HEADER_BYTES,
        payload_digest: 152..184,
        payload_crc: 184,
        file_digest: EVENT_FILE_DIGEST.clone(),
        header_crc: EVENT_HEADER_CRC,
        domain: EVENT_WIRE_DOMAIN,
    }
}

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
    payload[248..280].copy_from_slice(&plan.workload_digest);
    payload[280..312].copy_from_slice(&plan.database_config_digest);
    put_u64(payload, 312, plan.authority_state.max_tail_records);
    put_u64(payload, 320, plan.authority_state.full_rescan_records);
    put_u64(payload, 328, plan.authority_state.full_rescan_active_ns);
    crate::fixed_wire::seal(&mut output, &plan_integrity())?;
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
        || payload[336..].iter().any(|value| *value != 0)
    {
        return Err(corrupt("soak plan payload reserved bytes are nonzero"));
    }
    crate::fixed_wire::verify(bytes, &plan_integrity())?;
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
        workload_digest: array::<32>(payload, 248)?,
        database_config_digest: array::<32>(payload, 280)?,
        limits: ControlLimits {
            max_events: read_u64(payload, 120)?,
            max_attempts_per_event: read_u32(payload, 128)?,
            max_control_bytes: read_u64(payload, 136)?,
            max_diagnostic_bytes: read_u64(payload, 144)?,
        },
        authority_state: AuthorityStatePolicy {
            max_tail_records: read_u64(payload, 312)?,
            full_rescan_records: read_u64(payload, 320)?,
            full_rescan_active_ns: read_u64(payload, 328)?,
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
    put_u16(&mut output, 8, EVENT_FORMAT_MAJOR);
    put_u16(&mut output, 10, EVENT_FORMAT_MINOR);
    put_u32(&mut output, 12, EVENT_HEADER_BYTES as u32);
    put_u32(&mut output, 16, EVENT_BYTES as u32);
    output[24..40].copy_from_slice(&event.run_id);
    output[40..72].copy_from_slice(&event.plan_digest);
    put_u64(&mut output, 72, event.sequence);
    output[80..112].copy_from_slice(&event.previous_event_digest);
    put_u32(&mut output, 112, event.attempt);
    output[192..224].copy_from_slice(&event.request_digest);
    put_u64(&mut output, 224, event.degradation_mask);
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
    payload[352..384].copy_from_slice(&event.result_distribution_digest);
    crate::latency_wire::encode(payload, 384, &event.operation_latency);
    crate::fixed_wire::seal(&mut output, &event_integrity())?;
    Ok(output)
}

pub(crate) fn decode_event(bytes: &[u8]) -> Result<(SoakEvent, [u8; 32])> {
    if bytes.len() != EVENT_BYTES {
        return Err(corrupt("soak event length is not exact"));
    }
    if bytes[..8] != EVENT_MAGIC
        || read_u16(bytes, 8)? != EVENT_FORMAT_MAJOR
        || read_u16(bytes, 10)? != EVENT_FORMAT_MINOR
        || read_u32(bytes, 12)? != EVENT_HEADER_BYTES as u32
        || read_u32(bytes, 16)? != EVENT_BYTES as u32
    {
        return Err(corrupt("soak event magic or format is invalid"));
    }
    if bytes[20..24].iter().any(|value| *value != 0)
        || bytes[116..120].iter().any(|value| *value != 0)
        || bytes[232..EVENT_HEADER_BYTES]
            .iter()
            .any(|value| *value != 0)
    {
        return Err(corrupt("soak event header reserved bytes are nonzero"));
    }
    let payload = &bytes[EVENT_HEADER_BYTES..];
    let reserved_offset = 384 + crate::latency_wire::LATENCY_SET_BYTES;
    if payload[248..256].iter().any(|value| *value != 0)
        || payload[reserved_offset..].iter().any(|value| *value != 0)
    {
        return Err(corrupt("soak event payload reserved bytes are nonzero"));
    }
    crate::fixed_wire::verify(bytes, &event_integrity())?;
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
            request_digest: array::<32>(bytes, 192)?,
            degradation_mask: read_u64(bytes, 224)?,
            database_head_before: read_u64(payload, 0)?,
            database_head_after: read_u64(payload, 8)?,
            started_unix_ms: read_u64(payload, 16)?,
            finished_unix_ms: read_u64(payload, 24)?,
            active_ns: read_u64(payload, 32)?,
            preceding_gap_ns: read_u64(payload, 40)?,
            operations,
            operation_latency: crate::latency_wire::decode(payload, 384)?,
            resources,
            coverage: Coverage(read_u64(payload, 240)?),
            oracle_digest: array::<32>(payload, 256)?,
            metrics_digest: array::<32>(payload, 288)?,
            database_identity_digest: array::<32>(payload, 320)?,
            result_distribution_digest: array::<32>(payload, 352)?,
        },
        digest,
    ))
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
