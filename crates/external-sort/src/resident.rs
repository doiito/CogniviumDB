//! Opt-in no-scratch sort for an exact input that fits the original run plan.
use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget};
use cognivium_page_codec::PageCodecRuntime;

use crate::buffer::{BufferedRecord, SourceProgress, sort_and_compact};
use crate::{
    ExternalSortAdmissionPlan, ExternalSortIoTelemetry, SortPlan, SortRecord, invalid, limit,
};

#[derive(Debug)]
pub struct ResidentSorter {
    plan: SortPlan,
    deadline: Deadline,
    records: Vec<BufferedRecord>,
    owned_bytes: usize,
    progress: SourceProgress,
    telemetry: ExternalSortIoTelemetry,
    memory: MemoryReservation,
}

/// Borrows retain the reservation through this owner; cloning whole batches is
/// deliberately not part of this API. Callers can share the owner with an Arc.
#[derive(Debug)]
pub struct ResidentSortedOutput {
    records: Vec<BufferedRecord>,
    _memory: MemoryReservation,
}

impl ResidentSorter {
    /// Selection only. Construction still rebuilds the complete admission.
    pub const fn supports(plan: SortPlan) -> bool {
        plan.initial_runs <= 1
    }

    pub fn create_with_runtime(
        admission: ExternalSortAdmissionPlan,
        runtime: &PageCodecRuntime,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Self> {
        deadline.check()?;
        let admission = admission.validate(Some(runtime))?;
        let plan = admission.sort;
        if !Self::supports(plan) {
            return Err(invalid("resident sort requires a frozen single-run plan"));
        }
        let bytes = usize::try_from(admission.main_memory_bytes)
            .map_err(|_| limit("resident sort memory plan exceeds address space"))?;
        let memory = memory.reserve(bytes)?;
        let slots = usize::try_from(plan.shape.records)
            .map_err(|_| limit("resident sort record count exceeds address space"))?;
        let mut records = Vec::new();
        records
            .try_reserve_exact(slots)
            .map_err(|_| limit("resident sort record slot allocation failed"))?;
        Ok(Self {
            plan,
            deadline,
            records,
            owned_bytes: 0,
            progress: SourceProgress::default(),
            telemetry: ExternalSortIoTelemetry::new(),
            memory,
        })
    }

    pub fn push(&mut self, record: SortRecord) -> Result<()> {
        self.deadline.check()?;
        let progress = self.progress.admit(&record, self.plan)?;
        let owned_bytes = self
            .owned_bytes
            .checked_add(record.owned_memory_bytes()?)
            .ok_or_else(|| limit("resident sort owned bytes overflow"))?;
        if owned_bytes > self.plan.policy.run_memory_bytes
            || self.records.len() >= self.plan.policy.maximum_records_per_run as usize
        {
            return Err(limit("resident sort exceeds its frozen run bound"));
        }
        // Exact frozen count was reserved once; admit() rejects count drift.
        // Do not reallocate/copy the vector at each input row.
        self.records.push(BufferedRecord {
            ordinal: progress.records,
            record,
        });
        self.owned_bytes = owned_bytes;
        self.progress = progress;
        Ok(())
    }

    pub fn finish(mut self) -> Result<ResidentSortedOutput> {
        self.deadline.check()?;
        self.progress.finish(self.plan)?;
        sort_and_compact(&mut self.records, self.plan.policy.duplicate_policy)?;
        self.deadline.check()?;
        Ok(ResidentSortedOutput {
            records: self.records,
            _memory: self.memory,
        })
    }

    /// No workspace, codec encoding, file or directory I/O occurs here.
    pub fn io_telemetry(&self) -> ExternalSortIoTelemetry {
        self.telemetry.clone()
    }
}

impl ResidentSortedOutput {
    pub fn len(&self) -> usize {
        self.records.len()
    }
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
    pub fn get(&self, index: usize) -> Option<&SortRecord> {
        self.records.get(index).map(|record| &record.record)
    }
}

#[cfg(test)]
mod tests;
