//! Keep the complete source allocation paid until its backing is destroyed.
use super::{Error, MemoryReservation, Result, SharedMemoryBudget, memory_error};

pub(in crate::engine) struct AdmittedSources<T> {
    rows: Vec<(T, usize)>,
    owner: MemoryReservation,
    #[cfg(test)]
    memory: SharedMemoryBudget,
}

impl<T> AdmittedSources<T> {
    pub(in crate::engine) fn new(memory: &SharedMemoryBudget) -> Result<Self> {
        Ok(Self {
            rows: Vec::new(),
            owner: memory.reserve(0).map_err(memory_error)?,
            #[cfg(test)]
            memory: memory.clone(),
        })
    }

    pub(in crate::engine) fn push(&mut self, value: T, owner: MemoryReservation) -> Result<()> {
        self.push_with(value, owner, |rows| {
            rows.try_reserve(1).map_err(|error| Error::Backpressure {
                code: "RETRIEVAL_QUERY_MEMORY".into(),
                message: format!("retrieval source allocation failed: {error}"),
            })
        })
    }

    fn push_with(
        &mut self,
        value: T,
        owner: MemoryReservation,
        reserve: impl FnOnce(&mut Vec<(T, usize)>) -> Result<()>,
    ) -> Result<()> {
        let mut owned = (value, owner);
        let bytes = owned.1.bytes();
        if bytes < minimum_entry_fee::<T>()? {
            return Err(contract("source fee cannot fund its vector growth"));
        }
        // Validate actual account lineage before any source-container growth.
        self.owner
            .absorb_from(&mut owned.1)
            .map_err(|_| contract("source fee belongs to a different memory account"))?;
        // Error/unwind keeps this fee until the source scope drops. Even a
        // partially successful reserve can leave a live backing allocation.
        reserve(&mut self.rows)?;
        self.rows.push((owned.0, bytes));
        Ok(())
    }

    pub(in crate::engine) fn values(&self) -> impl Iterator<Item = &T> {
        self.rows.iter().map(|(value, _)| value)
    }

    pub(super) fn release_to(
        self,
        mut selected: impl FnMut(&T) -> bool,
        result_owner: &mut MemoryReservation,
    ) -> Result<()> {
        // Declare the owner before the data, including on predicate unwind.
        let mut source_owner = self.owner;
        let rows = self.rows;
        let mut selected_bytes = 0usize;
        #[cfg(test)]
        let mut selected_count = 0;
        for (value, bytes) in &rows {
            if selected(value) {
                selected_bytes = selected_bytes
                    .checked_add(*bytes)
                    .ok_or_else(|| contract("selected source fee overflows"))?;
                #[cfg(test)]
                {
                    selected_count += 1;
                }
            }
        }
        #[cfg(test)]
        if !rows.is_empty() {
            super::source_probe::observe_live(
                rows.len(),
                rows.capacity() * std::mem::size_of::<(T, usize)>(),
                selected_count,
                self.memory.usage(),
            );
        }
        // Includes the backing allocation, not just each row's payload.
        drop(rows);
        if selected_bytes != 0 {
            let mut selected_owner = source_owner
                .split_off(selected_bytes)
                .map_err(memory_error)?;
            result_owner
                .absorb_from(&mut selected_owner)
                .map_err(memory_error)?;
        }
        // Unselected fees are refunded only after the entire source is gone.
        Ok(())
    }
}

fn minimum_entry_fee<T>() -> Result<usize> {
    // Pinned Vec growth: the first allocation can contain four entries; later
    // old+new backing during growth also fits four entries per admitted row.
    // Actual payload/decoded-object ownership remains the provider's envelope.
    std::mem::size_of::<(T, usize)>()
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(64))
        .ok_or_else(|| contract("source entry layout overflows"))
}

fn contract(message: &str) -> Error {
    Error::Conflict(format!("RETRIEVAL_SOURCE_MEMORY_CONTRACT: {message}"))
}

#[cfg(test)]
mod tests;
