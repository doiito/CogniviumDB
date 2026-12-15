use crate::{FloorError, SecurityStateFloor};
use cognivium_common::{MemoryReservation, SharedMemoryBudget};

#[path = "manifest_wire.rs"]
mod wire;

pub(super) const TRANSIENT_BYTES: usize = 32 * 1024 * 1024;
pub(super) const RETAINED_BYTES: usize = 6 * 1024 * 1024;

pub(super) struct Entry {
    pub tenant: String,
    pub policy_generation: u64,
    pub policy_digest: [u8; 32],
    pub security: Option<SecurityStateFloor>,
}

pub(super) struct Catalog {
    pub generation: u64,
    pub digest: [u8; 32],
    entries: Vec<Entry>,
    _ownership: MemoryReservation,
}

impl Catalog {
    pub fn compile(
        bytes: &[u8],
        authority: &str,
        budget: &SharedMemoryBudget,
    ) -> Result<Self, FloorError> {
        // Caller owns the entire transient shape before reading the source.
        let decoded = wire::decode(bytes, authority)?;
        let ownership = budget
            .reserve(RETAINED_BYTES)
            .map_err(|_| FloorError::MemoryBudgetExceeded)?;
        Ok(Self {
            generation: decoded.generation,
            digest: decoded.digest,
            entries: decoded.entries,
            _ownership: ownership,
        })
    }

    pub fn entry(&self, tenant: &str) -> Option<&Entry> {
        self.entries
            .binary_search_by(|e| e.tenant.as_str().cmp(tenant))
            .ok()
            .map(|index| &self.entries[index])
    }

    pub fn validate_successor(&self, next: &Self) -> Result<(), FloorError> {
        if next.generation == self.generation && next.digest == self.digest {
            return Ok(());
        }
        if next.generation <= self.generation
            || self.entries.iter().any(|old| {
                next.entry(&old.tenant)
                    .is_none_or(|new| !valid_successor(old, new))
            })
        {
            return Err(FloorError::SuccessionRejected);
        }
        Ok(())
    }
}

fn valid_successor(old: &Entry, new: &Entry) -> bool {
    if new.policy_generation < old.policy_generation
        || (new.policy_generation == old.policy_generation
            && new.policy_digest != old.policy_digest)
    {
        return false;
    }
    match (old.security, new.security) {
        (Some(_), None) => false,
        (Some(previous), Some(next)) => {
            next.generation >= previous.generation
                && if next.generation == previous.generation {
                    next.digest == previous.digest && new.policy_generation == old.policy_generation
                } else {
                    next.digest != previous.digest
                }
        }
        _ => true,
    }
}
