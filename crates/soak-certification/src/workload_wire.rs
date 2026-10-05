use cognivium_common::Result;

use crate::error::corrupt;
use crate::fixed_wire::{
    IntegrityLayout, put_array_u32, put_u16, put_u32, put_u64, read_array_u32, read_u16, read_u32,
    read_u64,
};
use crate::{WorkloadKey, WorkloadPlan};

pub(crate) const WORKLOAD_BYTES: usize = crate::formats::WORKLOAD.fixed_bytes();
const HEADER_BYTES: usize = 128;
const MAGIC: [u8; 8] = *b"CVSOAKW1";
const MAJOR: u16 = crate::formats::WORKLOAD.major();
const MINOR: u16 = crate::formats::WORKLOAD
    .minor()
    .expect("workload has a minor version");

fn integrity() -> IntegrityLayout {
    IntegrityLayout {
        header_bytes: HEADER_BYTES,
        payload_digest: 20..52,
        payload_crc: 84,
        file_digest: 52..84,
        header_crc: 88,
        domain: b"cognivium-soak-workload-v1",
    }
}

pub(crate) fn encode(plan: &WorkloadPlan) -> Result<Vec<u8>> {
    let mut output = vec![0_u8; WORKLOAD_BYTES];
    output[..8].copy_from_slice(&MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    put_u32(&mut output, 16, WORKLOAD_BYTES as u32);
    let payload = &mut output[HEADER_BYTES..];
    payload[0] = plan.key.id.len() as u8;
    payload[1..1 + plan.key.id.len()].copy_from_slice(plan.key.id.as_bytes());
    put_u16(payload, 66, plan.key.major);
    put_u16(payload, 68, plan.key.minor);
    put_u16(payload, 70, plan.tenant_count);
    put_u16(payload, 72, plan.embedding_dimensions);
    put_u16(payload, 74, plan.max_backup_generations);
    put_array_u32(payload, 80, plan.operation_counts());
    put_array_u32(payload, 112, plan.periods());
    put_u32(payload, 144, plan.max_results_per_operation);
    put_u32(payload, 148, plan.max_text_bytes);
    put_u64(payload, 152, plan.max_query_scan_rows);
    put_u64(payload, 160, plan.max_query_join_rows);
    put_u64(payload, 168, plan.max_window_operations);
    put_u64(payload, 176, plan.window_deadline_ms);
    put_u64(payload, 184, plan.allowed_degradation_mask);
    crate::fixed_wire::seal(&mut output, &integrity())?;
    Ok(output)
}

pub(crate) fn decode(bytes: &[u8]) -> Result<WorkloadPlan> {
    if bytes.len() != WORKLOAD_BYTES
        || bytes[..8] != MAGIC
        || read_u16(bytes, 8)? != MAJOR
        || read_u16(bytes, 10)? != MINOR
        || read_u32(bytes, 12)? != HEADER_BYTES as u32
        || read_u32(bytes, 16)? != WORKLOAD_BYTES as u32
    {
        return Err(corrupt(
            "soak workload magic, version, or length is invalid",
        ));
    }
    if bytes[92..HEADER_BYTES].iter().any(|value| *value != 0) {
        return Err(corrupt("soak workload header reserved bytes are nonzero"));
    }
    let payload = &bytes[HEADER_BYTES..];
    let id_length = usize::from(payload[0]);
    if !(1..=64).contains(&id_length)
        || payload[1 + id_length..66].iter().any(|value| *value != 0)
        || payload[76..80].iter().any(|value| *value != 0)
        || payload[104..112].iter().any(|value| *value != 0)
        || payload[192..].iter().any(|value| *value != 0)
    {
        return Err(corrupt(
            "soak workload reserved or padded bytes are noncanonical",
        ));
    }
    crate::fixed_wire::verify(bytes, &integrity())?;
    let id = std::str::from_utf8(&payload[1..1 + id_length])
        .map_err(|_| corrupt("soak workload provider ID is not UTF-8"))?
        .to_owned();
    let counts = read_array_u32::<6>(payload, 80)?;
    let periods = read_array_u32::<8>(payload, 112)?;
    let plan = WorkloadPlan {
        key: WorkloadKey {
            id,
            major: read_u16(payload, 66)?,
            minor: read_u16(payload, 68)?,
        },
        tenant_count: read_u16(payload, 70)?,
        embedding_dimensions: read_u16(payload, 72)?,
        max_backup_generations: read_u16(payload, 74)?,
        ingests_per_window: counts[0],
        current_queries_per_window: counts[1],
        historical_queries_per_window: counts[2],
        retrieval_queries_per_window: counts[3],
        memory_operations_per_window: counts[4],
        graph_queries_per_window: counts[5],
        verify_every_windows: periods[0],
        checkpoint_every_windows: periods[1],
        backup_every_windows: periods[2],
        restore_every_windows: periods[3],
        index_every_windows: periods[4],
        memory_maintenance_every_windows: periods[5],
        graph_maintenance_every_windows: periods[6],
        fault_every_windows: periods[7],
        max_results_per_operation: read_u32(payload, 144)?,
        max_text_bytes: read_u32(payload, 148)?,
        max_query_scan_rows: read_u64(payload, 152)?,
        max_query_join_rows: read_u64(payload, 160)?,
        max_window_operations: read_u64(payload, 168)?,
        window_deadline_ms: read_u64(payload, 176)?,
        allowed_degradation_mask: read_u64(payload, 184)?,
    };
    plan.validate()
        .map_err(|_| corrupt("soak workload semantic contract is invalid"))?;
    Ok(plan)
}
