//! Per-member original I/O authority, sponsored by the plan's existing parent.
use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget};
use cognivium_resource_governor::DeviceIoGovernor;
use std::{collections::BTreeMap, mem::size_of};

pub(crate) struct SourceIoBindings {
    entries: BTreeMap<String, DeviceIoGovernor>,
    maximum: usize,
    // Covers the header, all names and the complete map; it drops last.
    memory: MemoryReservation,
}

impl SourceIoBindings {
    pub(crate) fn new(parent: &SharedMemoryBudget, maximum: usize) -> Result<Self> {
        Ok(Self {
            entries: BTreeMap::new(),
            maximum,
            memory: parent.reserve(size_of::<Self>())?,
        })
    }

    pub(crate) fn push(&mut self, name: &str, governor: &DeviceIoGovernor) -> Result<()> {
        if self.entries.len() >= self.maximum || self.entries.contains_key(name) {
            return Err(crate::limit("backup source I/O binding count or duplicate"));
        }
        let governor = governor.for_source_operation(governor)?;
        let nodes = node_count(self.entries.len() + 1) - node_count(self.entries.len());
        let bytes = nodes
            .checked_mul(12 * size_of::<(String, DeviceIoGovernor)>() + 512)
            .and_then(|bytes| bytes.checked_add(name.len()))
            .ok_or_else(|| crate::limit("backup source I/O metadata overflows"))?;
        self.memory.grow(bytes)?;
        let mut owned = String::new();
        if owned.try_reserve_exact(name.len()).is_err() {
            self.memory.shrink(bytes)?;
            return Err(crate::limit("backup source I/O name allocation failed"));
        }
        let extra = owned.capacity() - name.len();
        if let Err(error) = self.memory.grow(extra) {
            drop(owned);
            self.memory.shrink(bytes)?;
            return Err(error);
        }
        owned.push_str(name);
        self.entries.insert(owned, governor);
        Ok(())
    }

    pub(crate) fn select(
        bindings: Option<&Self>,
        name: &str,
        fallback: &DeviceIoGovernor,
    ) -> Result<DeviceIoGovernor> {
        match bindings.and_then(|bindings| bindings.entries.get(name)) {
            Some(original) => fallback.for_source_operation(original),
            None => Ok(fallback.clone()),
        }
    }
}

// Fixed Rust1.98 BTree: <=11 keys per node, >=5 in every non-root. Insertions
// never free existing nodes. Pay the complete monotone upper bound, including
// root splits, before allocating; no max_files-sized allocation or N² scan.
fn node_count(entries: usize) -> usize {
    if entries == 0 {
        0
    } else {
        1 + (entries - 1) / 5
    }
}

impl std::fmt::Debug for SourceIoBindings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupSourceIoBindings")
            .field("members", &self.entries.len())
            .finish_non_exhaustive()
    }
}
