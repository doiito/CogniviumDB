//! A live database identity is distinct from any shared memory/device account.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};

pub(super) struct DatabaseInstance {
    _owner: MemoryReservation,
}
impl std::fmt::Debug for DatabaseInstance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DatabaseInstance([REDACTED])")
    }
}
impl DatabaseInstance {
    pub(super) fn new(parent: &SharedMemoryBudget) -> Result<Arc<Self>> {
        let owner = parent.reserve(256).map_err(resource_error)?;
        Ok(Arc::new(Self { _owner: owner }))
    }
}
