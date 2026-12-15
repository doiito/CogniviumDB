//! One paid sorted index validates both names in the original open scan.
use super::*;
use crate::encrypted_manifest::retired::{RetirementCatalog, RetirementPhase};

struct Observed<'a> {
    record: &'a RetirementRecord,
    names: u8,
}

pub(in crate::encrypted_manifest::files) struct RetiredNamespace<'a> {
    records: Vec<Observed<'a>>,
    _memory: MemoryReservation,
}

impl<'a> RetiredNamespace<'a> {
    pub(in crate::encrypted_manifest::files) fn new(
        catalog: &'a RetirementCatalog,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        let bytes = catalog
            .len()
            .checked_mul(size_of::<Observed<'a>>())
            .and_then(|bytes| bytes.checked_add(128))
            .ok_or_else(limit)?;
        let charge = reserve_memory(memory, bytes)?;
        let mut records = Vec::new();
        records
            .try_reserve_exact(catalog.len())
            .map_err(|_| super::super::super::allocation_failed())?;
        records.extend(catalog.iter().map(|record| Observed { record, names: 0 }));
        records.sort_unstable_by(|a, b| a.record.name.cmp(&b.record.name));
        Ok(Self {
            records,
            _memory: charge,
        })
    }

    pub(in crate::encrypted_manifest::files) fn observe(&mut self, name: &str) -> bool {
        let (original, quarantine_generation) = match quarantine_parts(name) {
            Some((generation, original)) => (original, Some(generation)),
            None => (name, None),
        };
        let Ok(index) = self
            .records
            .binary_search_by(|row| row.record.name.as_str().cmp(original))
        else {
            return quarantine_generation.is_none();
        };
        let row = &mut self.records[index];
        if let Some(generation) = quarantine_generation {
            if row.record.retired_generation != generation
                || row.record.phase == RetirementPhase::Published
            {
                return false;
            }
            row.names |= 2;
        } else {
            row.names |= 1;
        }
        true
    }

    pub(in crate::encrypted_manifest::files) fn finish(self) -> Result<()> {
        if self.records.iter().any(|row| {
            row.names == 3
                || row.names == 1 && matches!(row.record.phase, RetirementPhase::Quarantined { .. })
        }) {
            return Err(corrupt());
        }
        Ok(())
    }
}
