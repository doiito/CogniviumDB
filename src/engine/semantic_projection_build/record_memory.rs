//! Original row owners plus admission before record-envelope allocations.
use super::*;

pub(in crate::engine) struct ProjectionRecordMemory {
    _rows: ProjectionBuildMemory,
    _envelope: MemoryReservation,
}
impl ProjectionRecordMemory {
    pub(in crate::engine) fn new(rows: ProjectionBuildMemory, envelope: MemoryReservation) -> Self {
        Self {
            _rows: rows,
            _envelope: envelope,
        }
    }
}

pub(in crate::engine) fn reserve_record_envelope(
    memory: &SharedMemoryBudget,
    tenant: &str,
    key: &str,
    actor: &str,
    projection_set_id: &str,
) -> Result<MemoryReservation> {
    let mut bytes = allocation(mul(size_of::<ManagementRecord>(), 2)?)?;
    for (len, copies) in [
        (tenant.len(), 8),
        (key.len(), 3),
        (actor.len(), 1),
        (projection_set_id.len(), 5),
    ] {
        bytes = add(bytes, mul(string(len)?, copies)?)?;
    }
    for kind in ["audit", "outbox"] {
        bytes = add(bytes, string(add(add(tenant.len(), kind.len())?, 41)?)?)?;
    }
    for len in [
        "projection_set.build".len(),
        "projection_set.built".len(),
        "committed".len(),
        "blake3:".len() + 64,
        cognivium_hook_ir::MAX_ROUTE_BYTES,
    ] {
        bytes = add(bytes, string(len)?)?;
    }
    bytes = add(bytes, allocation(mul(size_of::<String>(), 2)?)?)?;
    memory.reserve(bytes).map_err(projection_memory_error)
}

fn string(len: usize) -> Result<usize> {
    allocation(mul(len, 2)?)
}
fn allocation(bytes: usize) -> Result<usize> {
    if bytes == 0 { Ok(0) } else { add(bytes, 64) }
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
fn mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(overflow)
}
fn overflow() -> Error {
    Error::InvalidInput("ProjectionSet record envelope size overflows".into())
}

#[cfg(test)]
mod tests;
