use cognivium_common::Result;

use crate::error::corrupt;
use crate::fixed_wire::{
    IntegrityLayout, array, put_array_u64, put_u16, put_u32, put_u64, read_array_u64, read_u16,
    read_u32, read_u64,
};
use crate::formats::{ControlFormatDescriptor, RECEIPT, REQUEST};
use crate::{OperationCounts, ResourceObservation, WindowReceipt, WindowRequest};

pub const REQUEST_BYTES: usize = REQUEST.fixed_bytes();
pub const RECEIPT_BYTES: usize = RECEIPT.fixed_bytes();
const HEADER_BYTES: usize = 128;
const REQUEST_MAGIC: [u8; 8] = *b"CVSOAKQ1";
const RECEIPT_MAGIC: [u8; 8] = *b"CVSOAKR1";

fn integrity(domain: &'static [u8]) -> IntegrityLayout {
    IntegrityLayout {
        header_bytes: HEADER_BYTES,
        payload_digest: 20..52,
        payload_crc: 84,
        file_digest: 52..84,
        header_crc: 88,
        domain,
    }
}

pub(crate) fn encode_request(request: &WindowRequest) -> Result<Vec<u8>> {
    let mut output = header(REQUEST, REQUEST_MAGIC);
    let payload = &mut output[HEADER_BYTES..];
    payload[0..16].copy_from_slice(&request.run_id);
    payload[16..48].copy_from_slice(&request.plan_digest);
    payload[48..80].copy_from_slice(&request.workload_digest);
    payload[80..112].copy_from_slice(&request.database_config_digest);
    put_u64(payload, 112, request.sequence);
    put_u32(payload, 120, request.attempt);
    payload[124] = u8::from(request.expected_database_head.is_some());
    payload[125] = u8::from(request.expected_database_identity_digest.is_some());
    payload[128..160].copy_from_slice(&request.previous_event_digest);
    put_u64(payload, 160, request.expected_database_head.unwrap_or(0));
    put_u64(payload, 168, request.window_seed);
    put_u64(payload, 176, request.issued_unix_ms);
    put_u64(payload, 184, request.deadline_unix_ms);
    payload[192..224]
        .copy_from_slice(&request.expected_database_identity_digest.unwrap_or([0; 32]));
    crate::fixed_wire::seal(&mut output, &integrity(b"cognivium-soak-request-v1"))?;
    Ok(output)
}

pub(crate) fn decode_request(bytes: &[u8]) -> Result<WindowRequest> {
    validate_header(bytes, REQUEST, REQUEST_MAGIC)?;
    let payload = &bytes[HEADER_BYTES..];
    if payload[126..128].iter().any(|value| *value != 0)
        || payload[224..].iter().any(|value| *value != 0)
    {
        return Err(corrupt("soak window request reserved bytes are nonzero"));
    }
    crate::fixed_wire::verify(bytes, &integrity(b"cognivium-soak-request-v1"))?;
    let has_head = decode_bool(payload[124])?;
    let has_identity = decode_bool(payload[125])?;
    let raw_head = read_u64(payload, 160)?;
    let raw_identity = array::<32>(payload, 192)?;
    if (!has_head && raw_head != 0) || (!has_identity && raw_identity != [0; 32]) {
        return Err(corrupt(
            "soak window request optional field is noncanonical",
        ));
    }
    Ok(WindowRequest {
        run_id: array::<16>(payload, 0)?,
        plan_digest: array::<32>(payload, 16)?,
        workload_digest: array::<32>(payload, 48)?,
        database_config_digest: array::<32>(payload, 80)?,
        sequence: read_u64(payload, 112)?,
        attempt: read_u32(payload, 120)?,
        previous_event_digest: array::<32>(payload, 128)?,
        expected_database_head: has_head.then_some(raw_head),
        expected_database_identity_digest: has_identity.then_some(raw_identity),
        window_seed: read_u64(payload, 168)?,
        issued_unix_ms: read_u64(payload, 176)?,
        deadline_unix_ms: read_u64(payload, 184)?,
    })
}

pub(crate) fn encode_receipt(receipt: &WindowReceipt) -> Result<Vec<u8>> {
    let mut output = header(RECEIPT, RECEIPT_MAGIC);
    let payload = &mut output[HEADER_BYTES..];
    payload[0..32].copy_from_slice(&receipt.request_digest);
    put_u64(payload, 32, receipt.database_head_before);
    put_u64(payload, 40, receipt.database_head_after);
    put_u64(payload, 48, receipt.started_unix_ms);
    put_u64(payload, 56, receipt.finished_unix_ms);
    put_u64(payload, 64, receipt.active_ns);
    put_array_u64(payload, 72, receipt.operations.as_array());
    put_array_u64(payload, 168, receipt.resources.as_array());
    payload[264..296].copy_from_slice(&receipt.oracle_digest);
    payload[296..328].copy_from_slice(&receipt.metrics_digest);
    payload[328..360].copy_from_slice(&receipt.database_identity_digest);
    payload[360..392].copy_from_slice(&receipt.result_distribution_digest);
    put_u64(payload, 392, receipt.degradation_mask);
    crate::latency_wire::encode(payload, 400, &receipt.operation_latency);
    crate::fixed_wire::seal(&mut output, &integrity(b"cognivium-soak-receipt-v1-1"))?;
    Ok(output)
}

pub(crate) fn decode_receipt(bytes: &[u8]) -> Result<WindowReceipt> {
    validate_header(bytes, RECEIPT, RECEIPT_MAGIC)?;
    let payload = &bytes[HEADER_BYTES..];
    let reserved_offset = 400 + crate::latency_wire::LATENCY_SET_BYTES;
    if payload[reserved_offset..].iter().any(|value| *value != 0) {
        return Err(corrupt("soak window receipt reserved bytes are nonzero"));
    }
    crate::fixed_wire::verify(bytes, &integrity(b"cognivium-soak-receipt-v1-1"))?;
    Ok(WindowReceipt {
        request_digest: array::<32>(payload, 0)?,
        database_head_before: read_u64(payload, 32)?,
        database_head_after: read_u64(payload, 40)?,
        started_unix_ms: read_u64(payload, 48)?,
        finished_unix_ms: read_u64(payload, 56)?,
        active_ns: read_u64(payload, 64)?,
        operations: OperationCounts::from_array(read_array_u64(payload, 72)?),
        operation_latency: crate::latency_wire::decode(payload, 400)?,
        resources: ResourceObservation::from_array(read_array_u64(payload, 168)?),
        oracle_digest: array::<32>(payload, 264)?,
        metrics_digest: array::<32>(payload, 296)?,
        database_identity_digest: array::<32>(payload, 328)?,
        result_distribution_digest: array::<32>(payload, 360)?,
        degradation_mask: read_u64(payload, 392)?,
    })
}

fn header(format: ControlFormatDescriptor, magic: [u8; 8]) -> Vec<u8> {
    let bytes = format.fixed_bytes();
    let mut output = vec![0_u8; bytes];
    output[..8].copy_from_slice(&magic);
    put_u16(&mut output, 8, format.major());
    put_u16(
        &mut output,
        10,
        format.minor().expect("protocol has a minor version"),
    );
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    put_u32(&mut output, 16, bytes as u32);
    output
}

fn validate_header(bytes: &[u8], format: ControlFormatDescriptor, magic: [u8; 8]) -> Result<()> {
    let expected = format.fixed_bytes();
    if bytes.len() != expected
        || bytes[..8] != magic
        || read_u16(bytes, 8)? != format.major()
        || Some(read_u16(bytes, 10)?) != format.minor()
        || read_u32(bytes, 12)? != HEADER_BYTES as u32
        || read_u32(bytes, 16)? != expected as u32
        || bytes[92..HEADER_BYTES].iter().any(|value| *value != 0)
    {
        return Err(corrupt(
            "soak process protocol magic, version, length, or reserved bytes are invalid",
        ));
    }
    Ok(())
}

fn decode_bool(value: u8) -> Result<bool> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(corrupt("soak process protocol boolean is noncanonical")),
    }
}
