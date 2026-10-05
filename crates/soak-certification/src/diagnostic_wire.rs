use cognivium_common::Result;

use crate::diagnostic::MAX_DIAGNOSTIC_ERROR_CODE_BYTES;
use crate::error::corrupt;
use crate::fixed_wire::{
    IntegrityLayout, array, put_i32, put_u16, put_u32, put_u64, read_i32, read_u16, read_u32,
    read_u64,
};
use crate::{AttemptDiagnostic, FailureStage};

pub const DIAGNOSTIC_BYTES: usize = crate::formats::DIAGNOSTIC.fixed_bytes();
const MAJOR: u16 = crate::formats::DIAGNOSTIC.major();
const MINOR: u16 = crate::formats::DIAGNOSTIC
    .minor()
    .expect("diagnostic has a minor version");
const HEADER_BYTES: usize = 128;
const MAGIC: [u8; 8] = *b"CVSOAKD1";
const EXIT_CODE_PRESENT: u16 = 1 << 0;
const SIGNAL_PRESENT: u16 = 1 << 1;
const TIMED_OUT: u16 = 1 << 2;
const STDERR_TRUNCATED: u16 = 1 << 3;
const KNOWN_FLAGS: u16 = EXIT_CODE_PRESENT | SIGNAL_PRESENT | TIMED_OUT | STDERR_TRUNCATED;

fn integrity() -> IntegrityLayout {
    IntegrityLayout {
        header_bytes: HEADER_BYTES,
        payload_digest: 20..52,
        payload_crc: 84,
        file_digest: 52..84,
        header_crc: 88,
        domain: b"cognivium-soak-diagnostic-v1",
    }
}

pub(crate) fn encode(diagnostic: &AttemptDiagnostic) -> Result<Vec<u8>> {
    let mut output = vec![0_u8; DIAGNOSTIC_BYTES];
    output[..8].copy_from_slice(&MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    put_u32(&mut output, 16, DIAGNOSTIC_BYTES as u32);
    let payload = &mut output[HEADER_BYTES..];
    payload[0..16].copy_from_slice(&diagnostic.run_id);
    payload[16..48].copy_from_slice(&diagnostic.plan_digest);
    payload[48..80].copy_from_slice(&diagnostic.request_digest);
    payload[80..112].copy_from_slice(&diagnostic.previous_diagnostic_digest);
    put_u64(payload, 112, diagnostic.sequence);
    put_u32(payload, 120, diagnostic.attempt);
    put_u16(payload, 124, diagnostic.stage as u16);
    let mut flags = 0_u16;
    flags |= u16::from(diagnostic.exit_code.is_some()) * EXIT_CODE_PRESENT;
    flags |= u16::from(diagnostic.terminating_signal.is_some()) * SIGNAL_PRESENT;
    flags |= u16::from(diagnostic.timed_out) * TIMED_OUT;
    flags |= u16::from(diagnostic.stderr_truncated) * STDERR_TRUNCATED;
    put_u16(payload, 126, flags);
    put_i32(payload, 128, diagnostic.exit_code.unwrap_or(0));
    put_i32(payload, 132, diagnostic.terminating_signal.unwrap_or(0));
    put_u64(payload, 136, diagnostic.started_unix_ms);
    put_u64(payload, 144, diagnostic.finished_unix_ms);
    put_u64(payload, 152, diagnostic.stderr_observed_bytes);
    payload[160..192].copy_from_slice(&diagnostic.stderr_digest);
    put_u16(payload, 192, diagnostic.error_code.len() as u16);
    payload[200..200 + diagnostic.error_code.len()]
        .copy_from_slice(diagnostic.error_code.as_bytes());
    crate::fixed_wire::seal(&mut output, &integrity())?;
    Ok(output)
}

pub(crate) fn decode(bytes: &[u8]) -> Result<(AttemptDiagnostic, [u8; 32])> {
    if bytes.len() != DIAGNOSTIC_BYTES
        || bytes[..8] != MAGIC
        || read_u16(bytes, 8)? != MAJOR
        || read_u16(bytes, 10)? != MINOR
        || read_u32(bytes, 12)? != HEADER_BYTES as u32
        || read_u32(bytes, 16)? != DIAGNOSTIC_BYTES as u32
        || bytes[92..HEADER_BYTES].iter().any(|value| *value != 0)
    {
        return Err(corrupt(
            "soak diagnostic magic, version, length, or header is invalid",
        ));
    }
    let payload = &bytes[HEADER_BYTES..];
    let flags = read_u16(payload, 126)?;
    let code_length = usize::from(read_u16(payload, 192)?);
    if flags & !KNOWN_FLAGS != 0
        || code_length == 0
        || code_length > MAX_DIAGNOSTIC_ERROR_CODE_BYTES
        || payload[194..200].iter().any(|value| *value != 0)
        || payload[200 + code_length..264]
            .iter()
            .any(|value| *value != 0)
        || payload[264..].iter().any(|value| *value != 0)
    {
        return Err(corrupt(
            "soak diagnostic flags or reserved bytes are invalid",
        ));
    }
    crate::fixed_wire::verify(bytes, &integrity())?;
    let has_exit = flags & EXIT_CODE_PRESENT != 0;
    let has_signal = flags & SIGNAL_PRESENT != 0;
    let raw_exit = read_i32(payload, 128)?;
    let raw_signal = read_i32(payload, 132)?;
    if (!has_exit && raw_exit != 0) || (!has_signal && raw_signal != 0) {
        return Err(corrupt(
            "soak diagnostic optional exit fact is noncanonical",
        ));
    }
    let error_code = std::str::from_utf8(&payload[200..200 + code_length])
        .map_err(|_| corrupt("soak diagnostic error code is not UTF-8"))?
        .to_owned();
    Ok((
        AttemptDiagnostic {
            run_id: array::<16>(payload, 0)?,
            plan_digest: array::<32>(payload, 16)?,
            request_digest: array::<32>(payload, 48)?,
            previous_diagnostic_digest: array::<32>(payload, 80)?,
            sequence: read_u64(payload, 112)?,
            attempt: read_u32(payload, 120)?,
            stage: FailureStage::from_u16(read_u16(payload, 124)?)?,
            error_code,
            exit_code: has_exit.then_some(raw_exit),
            terminating_signal: has_signal.then_some(raw_signal),
            timed_out: flags & TIMED_OUT != 0,
            started_unix_ms: read_u64(payload, 136)?,
            finished_unix_ms: read_u64(payload, 144)?,
            stderr_observed_bytes: read_u64(payload, 152)?,
            stderr_digest: array::<32>(payload, 160)?,
            stderr_truncated: flags & STDERR_TRUNCATED != 0,
        },
        array::<32>(bytes, 52)?,
    ))
}
