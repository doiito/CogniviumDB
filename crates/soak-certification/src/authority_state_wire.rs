use cognivium_common::Result;

use crate::aggregate::derive_decision;
use crate::authority_progress::{AuthorityProgress, FullRescanPoint};
use crate::authority_state::{AuthorityState, DirectoryStamp, VerifiedAuthorityState};
use crate::error::corrupt;
use crate::fixed_wire::{
    IntegrityLayout, array, put_array_u64, put_u16, put_u32, put_u64, read_array_u64, read_u16,
    read_u32, read_u64,
};
use crate::{Coverage, OperationCounts, SoakAggregate, SoakPlan, WorkloadPlan};

pub const AUTHORITY_STATE_BYTES: usize = crate::formats::AUTHORITY_STATE.fixed_bytes();
const HEADER_BYTES: usize = 256;
const MAGIC: [u8; 8] = *b"CVSOAKS1";
const FORMAT_MAJOR: u16 = crate::formats::AUTHORITY_STATE.major();
const FORMAT_MINOR: u16 = crate::formats::AUTHORITY_STATE
    .minor()
    .expect("state has a minor version");
const HAS_EVENT: u32 = 1 << 0;
const HAS_DIAGNOSTIC: u32 = 1 << 1;
const KNOWN_FLAGS: u32 = HAS_EVENT | HAS_DIAGNOSTIC;
const FILE_DIGEST: std::ops::Range<usize> = 144..176;

fn integrity() -> IntegrityLayout {
    IntegrityLayout {
        header_bytes: HEADER_BYTES,
        payload_digest: 176..208,
        payload_crc: 208,
        file_digest: FILE_DIGEST.clone(),
        header_crc: 212,
        domain: b"cognivium-soak-authority-state-v1",
    }
}

pub(crate) fn encode(
    state: &AuthorityState,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
) -> Result<Vec<u8>> {
    state.validate(plan, workload)?;
    let mut output = vec![0_u8; AUTHORITY_STATE_BYTES];
    output[..8].copy_from_slice(&MAGIC);
    put_u16(&mut output, 8, FORMAT_MAJOR);
    put_u16(&mut output, 10, FORMAT_MINOR);
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    put_u32(&mut output, 16, AUTHORITY_STATE_BYTES as u32);
    output[24..40].copy_from_slice(&state.run_id);
    output[40..72].copy_from_slice(&state.plan_digest);
    output[72..104].copy_from_slice(&state.workload_digest);
    put_u64(&mut output, 104, state.generation);
    output[112..144].copy_from_slice(&state.previous_state_digest);

    let progress = &state.progress;
    let aggregate = &progress.aggregate;
    let payload = &mut output[HEADER_BYTES..];
    put_u64(payload, 0, aggregate.event_count);
    put_u64(payload, 8, progress.diagnostic_count);
    put_u32(payload, 16, progress.current_failed_attempts);
    let flags = (u32::from(aggregate.event_count != 0) * HAS_EVENT)
        | (u32::from(progress.diagnostic_count != 0) * HAS_DIAGNOSTIC);
    put_u32(payload, 20, flags);
    payload[24..56].copy_from_slice(&aggregate.final_event_digest);
    payload[56..88].copy_from_slice(&progress.last_diagnostic_digest);
    put_u64(payload, 88, aggregate.final_database_head);
    if let Some(identity) = progress.last_database_identity_digest {
        payload[96..128].copy_from_slice(&identity);
    }
    put_u64(payload, 128, progress.last_finished_unix_ms.unwrap_or(0));
    put_u64(payload, 136, aggregate.active_ns);
    put_u64(payload, 144, aggregate.maximum_gap_ns);
    put_array_u64(payload, 152, aggregate.operations.as_array());
    put_u64(payload, 248, aggregate.coverage.0);
    put_u64(payload, 256, aggregate.peak_rss_bytes);
    put_u64(payload, 264, aggregate.peak_database_bytes);
    put_u64(payload, 272, aggregate.peak_control_bytes);
    put_u64(payload, 280, aggregate.peak_maintenance_debt_bytes);
    if let Some((sequence, attempt)) = progress.last_diagnostic_identity {
        put_u64(payload, 288, sequence);
        put_u32(payload, 296, attempt);
    }
    put_u64(payload, 304, progress.full_rescan.event_count);
    put_u64(payload, 312, progress.full_rescan.diagnostic_count);
    put_u64(payload, 320, progress.full_rescan.active_ns);
    payload[328..360].copy_from_slice(&progress.full_rescan.final_event_digest);
    payload[360..392].copy_from_slice(&progress.full_rescan.final_diagnostic_digest);
    encode_stamp(payload, 392, state.events_stamp);
    encode_stamp(payload, 448, state.diagnostics_stamp);
    crate::fixed_wire::seal(&mut output, &integrity())?;
    Ok(output)
}

pub(crate) fn decode(
    bytes: &[u8],
    plan: &SoakPlan,
    workload: &WorkloadPlan,
) -> Result<VerifiedAuthorityState> {
    if bytes.len() != AUTHORITY_STATE_BYTES {
        return Err(corrupt("soak authority state length is not exact"));
    }
    if bytes[..8] != MAGIC
        || read_u16(bytes, 8)? != FORMAT_MAJOR
        || read_u16(bytes, 10)? != FORMAT_MINOR
        || read_u32(bytes, 12)? != HEADER_BYTES as u32
        || read_u32(bytes, 16)? != AUTHORITY_STATE_BYTES as u32
    {
        return Err(corrupt("soak authority state magic or format is invalid"));
    }
    if bytes[20..24].iter().any(|value| *value != 0)
        || bytes[216..HEADER_BYTES].iter().any(|value| *value != 0)
    {
        return Err(corrupt(
            "soak authority state header reserved bytes are nonzero",
        ));
    }
    let payload = &bytes[HEADER_BYTES..];
    if payload[300..304].iter().any(|value| *value != 0)
        || payload[504..].iter().any(|value| *value != 0)
    {
        return Err(corrupt(
            "soak authority state payload reserved bytes are nonzero",
        ));
    }
    crate::fixed_wire::verify(bytes, &integrity())?;
    let event_count = read_u64(payload, 0)?;
    let diagnostic_count = read_u64(payload, 8)?;
    let flags = read_u32(payload, 20)?;
    let expected_flags = (u32::from(event_count != 0) * HAS_EVENT)
        | (u32::from(diagnostic_count != 0) * HAS_DIAGNOSTIC);
    if flags & !KNOWN_FLAGS != 0 || flags != expected_flags {
        return Err(corrupt("soak authority state flags are noncanonical"));
    }
    let operations = OperationCounts::from_array(read_array_u64(payload, 152)?);
    let active_ns = read_u64(payload, 136)?;
    let maximum_gap_ns = read_u64(payload, 144)?;
    let aggregate = SoakAggregate {
        event_count,
        active_ns,
        maximum_gap_ns,
        operations,
        coverage: Coverage(read_u64(payload, 248)?),
        peak_rss_bytes: read_u64(payload, 256)?,
        peak_database_bytes: read_u64(payload, 264)?,
        peak_control_bytes: read_u64(payload, 272)?,
        peak_maintenance_debt_bytes: read_u64(payload, 280)?,
        final_database_head: read_u64(payload, 88)?,
        final_event_digest: array(payload, 24)?,
        decision: derive_decision(plan, event_count, active_ns, maximum_gap_ns, operations),
    };
    let last_database_identity_digest = if flags & HAS_EVENT != 0 {
        Some(array(payload, 96)?)
    } else {
        if payload[88..136].iter().any(|value| *value != 0) {
            return Err(corrupt("empty soak authority event tail is nonzero"));
        }
        None
    };
    let last_finished_unix_ms = if flags & HAS_EVENT != 0 {
        Some(read_u64(payload, 128)?)
    } else {
        None
    };
    let last_diagnostic_identity = if flags & HAS_DIAGNOSTIC != 0 {
        Some((read_u64(payload, 288)?, read_u32(payload, 296)?))
    } else {
        if payload[56..88].iter().any(|value| *value != 0)
            || payload[288..300].iter().any(|value| *value != 0)
        {
            return Err(corrupt("empty soak authority diagnostic tail is nonzero"));
        }
        None
    };
    let state = AuthorityState {
        run_id: array(bytes, 24)?,
        plan_digest: array(bytes, 40)?,
        workload_digest: array(bytes, 72)?,
        generation: read_u64(bytes, 104)?,
        previous_state_digest: array(bytes, 112)?,
        progress: AuthorityProgress {
            aggregate,
            last_database_identity_digest,
            last_finished_unix_ms,
            diagnostic_count,
            current_failed_attempts: read_u32(payload, 16)?,
            last_diagnostic_digest: array(payload, 56)?,
            last_diagnostic_identity,
            full_rescan: FullRescanPoint {
                event_count: read_u64(payload, 304)?,
                diagnostic_count: read_u64(payload, 312)?,
                active_ns: read_u64(payload, 320)?,
                final_event_digest: array(payload, 328)?,
                final_diagnostic_digest: array(payload, 360)?,
            },
        },
        events_stamp: decode_stamp(payload, 392)?,
        diagnostics_stamp: decode_stamp(payload, 448)?,
    };
    state.validate(plan, workload)?;
    Ok(VerifiedAuthorityState {
        state,
        digest: array(bytes, FILE_DIGEST.start)?,
    })
}

fn encode_stamp(output: &mut [u8], offset: usize, value: DirectoryStamp) {
    put_array_u64(
        output,
        offset,
        [
            value.device,
            value.inode,
            value.length,
            value.modified_seconds,
            value.modified_nanoseconds,
            value.changed_seconds,
            value.changed_nanoseconds,
        ],
    );
}

fn decode_stamp(input: &[u8], offset: usize) -> Result<DirectoryStamp> {
    let values = read_array_u64::<7>(input, offset)?;
    let value = DirectoryStamp {
        device: values[0],
        inode: values[1],
        length: values[2],
        modified_seconds: values[3],
        modified_nanoseconds: values[4],
        changed_seconds: values[5],
        changed_nanoseconds: values[6],
    };
    value.validate()?;
    Ok(value)
}
