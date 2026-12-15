//! Pre-allocation admission shared by full and metadata-only segment parsers.
use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_types::CommitSeq;

use crate::cursor_memory::{HeaderMemoryPlan, header_memory_plan};
use crate::fence_directory::GroupDirectoryBuilder;
#[cfg(test)]
use crate::model::GroupMetadata;
use crate::model::{
    ColumnarLimits, PhysicalRow, RowHeader, RowOperation, V3ColumnLocation, V3GroupLayout,
};
use crate::read_memory::ReadMemoryPool;
use crate::source_schema_summary::{SchemaPlan, SourceSchemaSummary};

mod consumed;
mod metadata;
mod owned_bounds;
mod pending;
pub(crate) use metadata::{AdmittedMetadataParts, ParsedGroupMetadata};
pub(crate) use owned_bounds::OwnedGroupMetadata;

const ALLOCATION_OVERHEAD: usize = 2 * size_of::<usize>();

pub(crate) fn column_scratch_bytes(count: usize) -> Option<usize> {
    count.checked_mul(2 * size_of::<V3ColumnLocation>())
}

pub(crate) fn authority_scratch_bytes(
    plan: HeaderMemoryPlan,
    payload: usize,
    copies: usize,
    page_output: usize,
) -> Option<usize> {
    payload
        .checked_mul(copies)?
        .checked_add(page_output)?
        .checked_add(plan.peak_bytes())
}

#[derive(Debug)]
pub(crate) struct ParsedBlock {
    pub metadata: Option<ParsedGroupMetadata>,
    pub rows: Vec<PhysicalRow>,
    pub payload_codec_usage: crate::PayloadCodecUsage,
    // A source builder owns reusable scratch; standalone/query decode uses this
    // local token. Final query rows have their separate original cache owner.
    pub _scratch: Option<MemoryReservation>,
}

pub(crate) struct ParseAdmission<'a, 'memory> {
    pub memory: Option<&'a ReadMemoryPool>,
    directory: Option<&'a mut GroupDirectoryBuilder<'memory>>,
    pub keep_metadata: bool,
    pub rows_prepaid: bool,
    columns_bytes: usize,
}

impl<'a, 'memory> ParseAdmission<'a, 'memory> {
    pub(crate) fn source(
        memory: &'a ReadMemoryPool,
        directory: &'a mut GroupDirectoryBuilder<'memory>,
    ) -> Self {
        Self {
            memory: Some(memory),
            directory: Some(directory),
            keep_metadata: true,
            rows_prepaid: false,
            columns_bytes: 0,
        }
    }
    pub(crate) fn query(memory: &'a ReadMemoryPool) -> Self {
        Self {
            memory: Some(memory),
            directory: None,
            keep_metadata: false,
            rows_prepaid: true,
            columns_bytes: 0,
        }
    }
    #[cfg(test)]
    pub(crate) fn unbounded() -> Self {
        Self {
            memory: None,
            directory: None,
            keep_metadata: true,
            rows_prepaid: false,
            columns_bytes: 0,
        }
    }

    pub(crate) fn columns(&mut self, count: usize) -> Result<Option<MemoryReservation>> {
        self.columns_bytes = column_scratch_bytes(count).ok_or_else(overflow)?;
        self.scratch(self.columns_bytes)
    }

    fn scratch(&mut self, bytes: usize) -> Result<Option<MemoryReservation>> {
        if let Some(directory) = &mut self.directory {
            directory.ensure_parse_scratch(bytes)?;
            Ok(None)
        } else {
            self.memory
                .map(|m| m.reserve_parse_scratch(bytes))
                .transpose()
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn authority(
        &mut self,
        ids: &[u8],
        types: &[u8],
        rows: usize,
        payload: usize,
        copies: usize,
        page_output: usize,
        limits: &ColumnarLimits,
    ) -> Result<(HeaderMemoryPlan, Option<MemoryReservation>)> {
        let plan = header_memory_plan(ids, types, rows, limits)?;
        let columns = if self.directory.is_some() {
            self.columns_bytes
        } else {
            0
        };
        let bytes = authority_scratch_bytes(plan, payload, copies, page_output)
            .and_then(|n| n.checked_add(columns))
            .ok_or_else(overflow)?;
        Ok((plan, self.scratch(bytes)?))
    }

    pub(crate) fn metadata(
        &mut self,
        plan: &MetadataPlan<'_>,
        columns: Option<usize>,
    ) -> Result<()> {
        if let Some(directory) = &mut self.directory {
            directory.admit_metadata(plan.heap_bytes(columns)?, plan.raw_fence_bytes()?)?;
        }
        Ok(())
    }

    pub(crate) fn materialize_metadata(
        &mut self,
        plan: &MetadataPlan<'_>,
        columns: Option<usize>,
    ) -> Result<AdmittedMetadataParts> {
        if let Some(directory) = &mut self.directory
            && directory.is_single_group()
        {
            let bytes = plan
                .heap_bytes(columns)?
                .checked_sub(plan.raw_fence_bytes()?)
                .ok_or_else(overflow)?;
            let fences = directory.materialize_single_fences(plan.min, plan.max, bytes)?;
            let (hint, schema) = plan.materialize_fields()?;
            return Ok(AdmittedMetadataParts::single(fences, hint, schema));
        }
        self.metadata(plan, columns)?;
        Ok(AdmittedMetadataParts::raw(plan.materialize()?))
    }
}

pub(crate) trait OwnedMetadataRow: MetadataRow {
    fn into_owned_parts(self) -> (cognivium_types::ResourceId, String);
}

pub(crate) trait MetadataRow {
    fn parts(&self) -> (&str, &str, u32, RowOperation);
}
macro_rules! metadata_row {
    ($kind:ty) => {
        impl MetadataRow for $kind {
            fn parts(&self) -> (&str, &str, u32, RowOperation) {
                (
                    self.resource_id.as_str(),
                    &self.type_url,
                    self.schema_version,
                    self.operation,
                )
            }
        }
        impl OwnedMetadataRow for $kind {
            fn into_owned_parts(self) -> (cognivium_types::ResourceId, String) {
                (self.resource_id, self.type_url)
            }
        }
    };
}
metadata_row!(PhysicalRow);
metadata_row!(RowHeader);

pub(crate) struct MetadataPlan<'a> {
    min: &'a str,
    max: &'a str,
    hint: Option<&'a str>,
    schema: SchemaPlan<'a>,
}
pub(crate) struct MetadataParts {
    pub min_id: String,
    pub max_id: String,
    pub homogeneous_put_type: Option<Box<str>>,
    pub source_schema_summary: SourceSchemaSummary,
}

impl<'a> MetadataPlan<'a> {
    pub(crate) fn with_rows<R: MetadataRow, T>(
        rows: &'a [R],
        operation: impl FnOnce(&Self) -> Result<T>,
    ) -> Result<T> {
        let first = rows
            .first()
            .ok_or_else(|| StableError::new("COLUMNAR_CORRUPT", "metadata group is empty"))?
            .parts();
        let last = rows.last().expect("nonempty group").parts();
        let single = rows.len() == 1;
        let hint = (first.3 == RowOperation::Put
            && (single
                || rows.iter().all(|r| {
                    let p = r.parts();
                    p.1 == first.1 && p.3 == RowOperation::Put
                })))
        .then_some(first.1);
        let mut plan = Self {
            min: first.0,
            max: last.0,
            hint,
            schema: SchemaPlan::empty(),
        };
        if single {
            plan.schema
                .populate_single(first.1, first.2, hint.is_some());
        } else {
            plan.schema.populate(rows.iter().map(|r| {
                let p = r.parts();
                (p.1, p.2)
            }));
            plan.schema.reuse_uniform_hint(plan.hint);
        }
        operation(&plan)
    }
    pub(crate) fn raw_fence_bytes(&self) -> Result<usize> {
        raw_fence_bytes(self.min.len(), self.max.len())
    }
    pub(crate) fn heap_bytes(&self, columns: Option<usize>) -> Result<usize> {
        let mut bytes = self
            .raw_fence_bytes()?
            .checked_add(self.schema.heap_bytes())
            .and_then(|n| n.checked_add(self.schema.allocations() * ALLOCATION_OVERHEAD))
            .ok_or_else(overflow)?;
        if let Some(hint) = self.hint {
            bytes = bytes
                .checked_add(hint.len())
                .and_then(|n| n.checked_add(ALLOCATION_OVERHEAD))
                .ok_or_else(overflow)?;
        }
        if let Some(columns) = columns {
            bytes = columns
                .checked_mul(size_of::<V3ColumnLocation>())
                .and_then(|n| n.checked_add(size_of::<V3GroupLayout>()))
                .and_then(|n| n.checked_add(2 * ALLOCATION_OVERHEAD))
                .and_then(|n| n.checked_add(bytes))
                .ok_or_else(overflow)?;
        }
        Ok(bytes)
    }
    pub(crate) fn materialize(&self) -> Result<MetadataParts> {
        let min_id = copy_text(self.min)?;
        let max_id = copy_text(self.max)?;
        let (homogeneous_put_type, source_schema_summary) = self.materialize_fields()?;
        Ok(MetadataParts {
            min_id,
            max_id,
            homogeneous_put_type,
            source_schema_summary,
        })
    }

    #[inline(always)]
    fn materialize_fields(&self) -> Result<(Option<Box<str>>, SourceSchemaSummary)> {
        Ok((
            self.hint
                .map(copy_text)
                .transpose()?
                .map(String::into_boxed_str),
            self.schema.materialize()?,
        ))
    }
}

pub(crate) fn raw_fence_bytes(min: usize, max: usize) -> Result<usize> {
    min.checked_add(max)
        .and_then(|n| n.checked_add(2 * ALLOCATION_OVERHEAD))
        .ok_or_else(overflow)
}

pub(crate) fn copy_text(text: &str) -> Result<String> {
    let mut result = String::new();
    result
        .try_reserve_exact(text.len())
        .map_err(|_| overflow())?;
    if result.capacity() != text.len() {
        return Err(overflow());
    }
    result.push_str(text);
    Ok(result)
}

#[derive(Debug, Default)]
pub(crate) struct PreviousKey {
    value: String,
    commit: CommitSeq,
    present: bool,
    reservation: Option<MemoryReservation>,
}
impl PreviousKey {
    pub(crate) fn precedes(&self, id: &str, commit: CommitSeq) -> bool {
        !self.present || (self.value.as_str(), self.commit) < (id, commit)
    }
    pub(crate) fn update(
        &mut self,
        id: &str,
        commit: CommitSeq,
        memory: &ReadMemoryPool,
    ) -> Result<()> {
        let capacity = self.value.capacity();
        if id.len() > capacity || self.reservation.is_none() {
            let peak = id
                .len()
                .checked_mul(2)
                .and_then(|n| n.checked_add(ALLOCATION_OVERHEAD))
                .ok_or_else(overflow)?;
            if let Some(reservation) = &mut self.reservation {
                memory.grow_directory_scratch(
                    reservation,
                    peak.checked_sub(capacity + ALLOCATION_OVERHEAD)
                        .ok_or_else(overflow)?,
                )?;
            } else {
                self.reservation = Some(memory.reserve_directory_scratch(peak)?);
            }
            self.value
                .try_reserve_exact(id.len().saturating_sub(self.value.len()))
                .map_err(|_| overflow())?;
            let release = id
                .len()
                .checked_mul(2)
                .and_then(|n| n.checked_sub(self.value.capacity()))
                .ok_or_else(overflow)?;
            self.reservation
                .as_mut()
                .expect("admitted boundary")
                .shrink(release)?;
        }
        self.value.clear();
        self.value.push_str(id);
        self.commit = commit;
        self.present = true;
        Ok(())
    }
}

fn overflow() -> StableError {
    StableError::new(
        "COLUMNAR_LIMIT",
        "metadata materialization plan exceeds address space",
    )
}

#[cfg(test)]
mod direct_tests;
#[cfg(test)]
mod tests;
