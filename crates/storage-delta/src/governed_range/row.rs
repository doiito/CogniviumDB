use super::*;
use crate::SharedDeltaRow;
use cognivium_common::Retained;
use cognivium_storage_columnar::{GovernedLazyPhysicalRow, PhysicalRow, RowOperation};

enum Data {
    Columnar(GovernedLazyPhysicalRow),
    Delta(SharedDeltaRow),
}

/// No Clone or owned payload escape. Delta headers borrow the original row
/// instead of cloning strings before admission; Columnar retains its group.
pub struct GovernedRangeRow {
    data: Data,
    work: SharedResourceBudget,
    memory: SharedMemoryBudget,
}
impl std::fmt::Debug for GovernedRangeRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedRangeRow").finish_non_exhaustive()
    }
}
impl GovernedRangeRow {
    pub(super) fn columnar(
        row: GovernedLazyPhysicalRow,
        work: SharedResourceBudget,
        memory: SharedMemoryBudget,
    ) -> Self {
        Self {
            data: Data::Columnar(row),
            work,
            memory,
        }
    }
    pub(super) fn delta(
        row: SharedDeltaRow,
        work: SharedResourceBudget,
        memory: SharedMemoryBudget,
    ) -> Self {
        Self {
            data: Data::Delta(row),
            work,
            memory,
        }
    }
    pub fn resource_id(&self) -> &ResourceId {
        match &self.data {
            Data::Columnar(row) => &row.header().resource_id,
            Data::Delta(row) => &row.resource_id,
        }
    }
    pub fn commit_seq(&self) -> CommitSeq {
        match &self.data {
            Data::Columnar(row) => row.header().commit_seq,
            Data::Delta(row) => row.commit_seq,
        }
    }
    pub fn payload_len(&self) -> usize {
        match &self.data {
            Data::Columnar(row) => row.payload_len(),
            Data::Delta(row) => row.payload.len(),
        }
    }
    /// Delta materialization copies an already-retained resident row. File
    /// payloads report their own source/backend work during materialization.
    pub fn is_delta(&self) -> bool {
        matches!(&self.data, Data::Delta(_))
    }
    pub fn estimated_materialized_bytes(&self) -> Result<usize> {
        match &self.data {
            Data::Columnar(row) => row.estimated_materialized_bytes(),
            Data::Delta(row) => size_of::<PhysicalRow>()
                .checked_add(row.resource_id.as_str().len())
                .and_then(|n| n.checked_add(row.type_url.len()))
                .and_then(|n| n.checked_add(row.payload.len()))
                .ok_or_else(limit),
        }
    }
    pub(super) fn key(&self) -> (&ResourceId, CommitSeq) {
        (self.resource_id(), self.commit_seq())
    }
    pub(super) fn is_put(&self) -> bool {
        match &self.data {
            Data::Columnar(row) => row.header().operation == RowOperation::Put,
            Data::Delta(row) => row.operation == RowOperation::Put,
        }
    }
    pub fn materialize(&self) -> Result<Retained<PhysicalRow>> {
        self.materialize_with(|row| row)
    }
    /// The mapper may only move original fields, as in the Columnar contract.
    pub fn materialize_with<T>(&self, map: impl FnOnce(PhysicalRow) -> T) -> Result<Retained<T>> {
        match &self.data {
            Data::Columnar(row) => row.materialize_with(map),
            Data::Delta(row) => {
                self.work.with_budget(|budget| budget.check_deadline())?;
                Retained::try_new(&self.memory, self.estimated_materialized_bytes()?, || {
                    self.work
                        .with_budget(|budget| budget.consume_io(self.payload_len() as u64))?;
                    let output = map((***row).clone());
                    self.work.with_budget(|budget| budget.check_deadline())?;
                    Ok(output)
                })
            }
        }
    }
}
