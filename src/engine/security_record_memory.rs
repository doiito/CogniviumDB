//! Combined Storage publication/replay-clone ownership for concrete security
//! records. This is separate from each operation's prepared catalog/tree owner.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
const OWNED_BYTES: usize = 8 * 1024 * 1024;

pub(super) fn reserve(
    record: &DurableRecord,
    memory: &SharedMemoryBudget,
) -> Result<Option<MemoryReservation>> {
    let DurableRecord::Integration(record) = record else {
        return Ok(None);
    };
    if !record.operation.uses_owned_security_decoder() {
        return Ok(None);
    }
    let label = matches!(
        record.operation,
        IntegrationOperation::UpdateObjectLabels { .. }
    );
    memory
        .reserve(OWNED_BYTES)
        .map(Some)
        .map_err(|_| Error::Backpressure {
            code: if label {
                "OBJECT_LABEL_MEMORY"
            } else {
                "OBJECT_SECURITY_RECORD_MEMORY"
            }
            .into(),
            message: "security record shared memory capacity exhausted".into(),
        })
}
