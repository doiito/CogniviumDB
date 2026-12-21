use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{io, mem};

use cognivium_common::{MemoryReservation, MemoryUsage, SharedMemoryBudget, StableError};
use cognivium_query::BoundQuery;
use serde::Serialize;

use crate::model::{QueryPageResponse, QueryResponse, QueryResultLease};
use crate::{Error, Result};

const ALLOCATION_POLICY_BYTES: usize = 4 * mem::size_of::<usize>();
const OBJECT_ENTRY_POLICY_BYTES: usize = 256;
const PROJECTION_WIRE_MULTIPLIER: usize = 64;
const RESERVATION_CHUNK_ROWS: usize = 256;

pub(super) fn effective_ordered_rows(
    max_sort_rows: usize,
    max_scan_rows: usize,
    candidate_count: usize,
) -> usize {
    max_sort_rows.min(max_scan_rows).min(candidate_count)
}

#[derive(Debug, Clone)]
pub(in crate::engine) struct QueryResultMemory {
    budget: SharedMemoryBudget,
    counters: Arc<Counters>,
}

#[derive(Debug, Default)]
struct Counters {
    admissions: AtomicU64,
    rejections: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct QueryResultMemorySnapshot {
    pub(in crate::engine) memory: MemoryUsage,
    pub(in crate::engine) admissions: u64,
    pub(in crate::engine) rejections: u64,
}

#[derive(Debug)]
pub(super) struct QueryResultSession {
    reservation: MemoryReservation,
    counters: Arc<Counters>,
    admitted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ProjectionUpperBound {
    bytes: usize,
}

pub(super) struct GovernedRows {
    rows: Vec<(String, serde_json::Value)>,
    charges: Vec<usize>,
    memory: QueryResultSession,
    maximum: usize,
}

pub(super) struct QueryRowCollector {
    mode: CollectorMode,
    projection: Option<ProjectionShape>,
}

/// Page-bounded collector used by logical-order streaming queries. The caller
/// proves source order, so this collector never sorts or retains skipped rows.
pub(super) struct QueryPageRowCollector {
    #[cfg(feature = "sql")]
    count_only: Option<usize>,
    #[cfg(feature = "sql")]
    direct: Option<crate::engine::query_batch::DirectBatch>,
    rows: GovernedRows,
    projection: ProjectionShape,
}

enum CollectorMode {
    Count { count: usize, rows: GovernedRows },
    LogicalTop { capacity: usize, rows: GovernedRows },
    Ordered { maximum: usize, rows: GovernedRows },
}

#[derive(Clone, Copy)]
struct ProjectionShape {
    wire_bytes: usize,
    repetitions: usize,
}

impl QueryResultMemory {
    pub(in crate::engine) fn bounded_child(&self, limit: usize) -> Result<SharedMemoryBudget> {
        if limit == 0 || limit > self.budget.usage().limit {
            return Err(Error::InvalidInput(
                "query memory limit exceeds process pool".into(),
            ));
        }
        Ok(self.budget.child(limit))
    }
    pub(in crate::engine) fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            counters: Arc::new(Counters::default()),
        }
    }

    pub(super) fn begin(&self) -> Result<QueryResultSession> {
        let request = self.budget.child(self.budget.usage().limit);
        let reservation = request.reserve(0).map_err(memory_error)?;
        Ok(QueryResultSession {
            reservation,
            counters: Arc::clone(&self.counters),
            admitted: false,
        })
    }

    pub(in crate::engine) fn snapshot(&self) -> QueryResultMemorySnapshot {
        QueryResultMemorySnapshot {
            memory: self.budget.usage(),
            admissions: self.counters.admissions.load(Ordering::Relaxed),
            rejections: self.counters.rejections.load(Ordering::Relaxed),
        }
    }

    pub(super) fn retain_serialized<T: Serialize>(&self, value: &T) -> Result<QueryResultLease> {
        self.retain_projection(value).map(|(lease, _)| lease)
    }

    pub(in crate::engine) fn retain_projection<T: Serialize>(
        &self,
        value: &T,
    ) -> Result<(QueryResultLease, usize)> {
        let encoded_bytes = encoded_len(value)?;
        let retained = mem::size_of::<T>()
            .checked_add(
                encoded_bytes
                    .checked_mul(PROJECTION_WIRE_MULTIPLIER)
                    .ok_or_else(memory_size_error)?,
            )
            .ok_or_else(memory_size_error)?;
        let mut memory = self.begin()?;
        memory.grow(retained)?;
        Ok((memory.finish(), encoded_bytes))
    }

    pub(in crate::engine) fn retain_encoded_payload(
        &self,
        payload_bytes: usize,
    ) -> Result<QueryResultLease> {
        let bytes = payload_bytes
            .checked_mul(PROJECTION_WIRE_MULTIPLIER)
            .ok_or_else(memory_size_error)?;
        self.retain_bytes(bytes)
    }

    pub(in crate::engine) fn retain_bytes(&self, bytes: usize) -> Result<QueryResultLease> {
        let mut memory = self.begin()?;
        memory.grow(bytes)?;
        Ok(memory.finish())
    }
}

pub(super) fn clone_response_rows(
    source: &[serde_json::Value],
    result_memory: &QueryResultMemory,
) -> Result<(Vec<serde_json::Value>, QueryResultSession)> {
    let slots = source
        .len()
        .checked_mul(mem::size_of::<serde_json::Value>())
        .ok_or_else(memory_size_error)?;
    let admitted =
        source
            .iter()
            .try_fold(allocation_bytes(slots)?, |total, value| -> Result<usize> {
                total
                    .checked_add(owned_json_heap_upper_bytes(value)?)
                    .ok_or_else(memory_size_error)
            })?;
    let mut memory = result_memory.begin()?;
    memory.grow(admitted)?;
    let mut page_rows = Vec::new();
    if page_rows.try_reserve_exact(source.len()).is_err() {
        memory.counters.rejections.fetch_add(1, Ordering::Relaxed);
        return Err(allocation_error());
    }
    page_rows.extend_from_slice(source);
    let retained_slots = page_rows
        .capacity()
        .checked_mul(mem::size_of::<serde_json::Value>())
        .ok_or_else(memory_size_error)?;
    let retained = page_rows.iter().try_fold(
        allocation_bytes(retained_slots)?,
        |total, value| -> Result<usize> {
            total
                .checked_add(owned_json_heap_upper_bytes(value)?)
                .ok_or_else(memory_size_error)
        },
    )?;
    if retained > admitted {
        return Err(memory_contract(
            "cloned query page rows exceeded their admitted upper bound",
        ));
    }
    memory.reconcile(retained)?;
    Ok((page_rows, memory))
}

impl QueryResultSession {
    pub(super) fn admit_query_response(&mut self, response: &QueryResponse) -> Result<usize> {
        self.grow(query_response_metadata_upper_bytes(response)?)?;
        Ok(self.bytes())
    }

    pub(super) fn admit_page_response(&mut self, response: &QueryPageResponse) -> Result<usize> {
        self.grow(page_response_metadata_upper_bytes(response)?)?;
        Ok(self.bytes())
    }

    fn reserve_container(&mut self, maximum_rows: usize) -> Result<()> {
        self.grow(container_reservation_bytes(maximum_rows)?)
    }

    fn materialize_row(
        &mut self,
        logical_id: &str,
        upper: ProjectionUpperBound,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<(String, serde_json::Value, usize)> {
        self.grow(upper.bytes)?;
        let mut owned_id = String::new();
        if owned_id.try_reserve_exact(logical_id.len()).is_err() {
            self.counters.rejections.fetch_add(1, Ordering::Relaxed);
            self.shrink(upper.bytes)?;
            return Err(allocation_error());
        }
        owned_id.push_str(logical_id);
        let value = match project() {
            Ok(value) => value,
            Err(error) => {
                self.shrink(upper.bytes)?;
                return Err(error);
            }
        };
        let retained = governed_row_heap_bytes(&owned_id, &value)?;
        if retained > upper.bytes {
            drop(value);
            self.shrink(upper.bytes)?;
            return Err(Error::Corruption {
                offset: 0,
                reason: "query projection exceeded its pre-admission upper bound".into(),
            });
        }
        self.shrink(upper.bytes - retained)?;
        Ok((owned_id, value, retained))
    }

    fn release_row(&mut self, bytes: usize) -> Result<()> {
        self.shrink(bytes)
    }

    pub(super) fn grow(&mut self, additional: usize) -> Result<()> {
        if additional == 0 {
            return Ok(());
        }
        if let Err(error) = self.reservation.grow(additional) {
            self.counters.rejections.fetch_add(1, Ordering::Relaxed);
            return Err(memory_error(error));
        }
        if !self.admitted {
            self.admitted = true;
            self.counters.admissions.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn shrink(&mut self, bytes: usize) -> Result<()> {
        self.reservation
            .shrink(bytes)
            .map_err(memory_contract_error)
    }

    fn reconcile(&mut self, retained: usize) -> Result<()> {
        match retained.cmp(&self.bytes()) {
            std::cmp::Ordering::Greater => self.grow(retained - self.bytes()),
            std::cmp::Ordering::Less => self.shrink(self.bytes() - retained),
            std::cmp::Ordering::Equal => Ok(()),
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.reservation.bytes()
    }

    pub(super) fn finish(self) -> QueryResultLease {
        QueryResultLease::new(self.reservation)
    }
}

fn container_reservation_bytes(maximum_rows: usize) -> Result<usize> {
    let row_slots = maximum_rows
        .checked_mul(mem::size_of::<(String, serde_json::Value)>())
        .ok_or_else(memory_size_error)?;
    let charge_slots = maximum_rows
        .checked_mul(mem::size_of::<usize>())
        .ok_or_else(memory_size_error)?;
    let overhead = if maximum_rows == 0 {
        0
    } else {
        2 * ALLOCATION_POLICY_BYTES
    };
    row_slots
        .checked_add(charge_slots)
        .and_then(|bytes| bytes.checked_add(overhead))
        .ok_or_else(memory_size_error)
}

impl ProjectionUpperBound {
    #[cfg(test)]
    pub(super) fn for_source(
        logical_id: &str,
        query: &BoundQuery,
        source: &impl Serialize,
    ) -> Result<Self> {
        let shape = ProjectionShape::new(query)?;
        Self::for_source_with_shape(logical_id, shape, source)
    }

    fn for_source_with_shape(
        logical_id: &str,
        shape: ProjectionShape,
        source: &impl Serialize,
    ) -> Result<Self> {
        let source_wire = encoded_len(source)?;
        Self::for_source_wire(logical_id, shape, source_wire)
    }

    fn for_pair_with_shape(
        logical_id: &str,
        shape: ProjectionShape,
        left: &impl Serialize,
        right: &impl Serialize,
    ) -> Result<Self> {
        let source_wire = encoded_len(left)?
            .checked_add(encoded_len(right)?)
            .ok_or_else(memory_size_error)?;
        Self::for_source_wire(logical_id, shape, source_wire)
    }

    fn for_source_wire(
        logical_id: &str,
        shape: ProjectionShape,
        source_wire: usize,
    ) -> Result<Self> {
        let projected_wire = source_wire
            .checked_mul(shape.repetitions)
            .and_then(|bytes| bytes.checked_add(shape.wire_bytes))
            .and_then(|bytes| bytes.checked_add(logical_id.len()))
            .and_then(|bytes| bytes.checked_add(16))
            .ok_or_else(memory_size_error)?;
        let bytes = projected_wire
            .checked_mul(PROJECTION_WIRE_MULTIPLIER)
            .and_then(|bytes| bytes.checked_add(ALLOCATION_POLICY_BYTES))
            .ok_or_else(memory_size_error)?;
        Ok(Self { bytes })
    }

    const fn count() -> Self {
        Self { bytes: 4 * 1024 }
    }

    #[cfg(test)]
    const fn from_bytes(bytes: usize) -> Self {
        Self { bytes }
    }
}

impl ProjectionShape {
    fn new(query: &BoundQuery) -> Result<Self> {
        Ok(Self {
            wire_bytes: encoded_len(&query.output)?,
            repetitions: query.output.len().max(1),
        })
    }
}

impl GovernedRows {
    pub(super) fn new(result_memory: &QueryResultMemory, maximum: usize) -> Result<Self> {
        let mut memory = result_memory.begin()?;
        memory.reserve_container(maximum)?;
        let mut rows = Self {
            rows: Vec::new(),
            charges: Vec::new(),
            memory,
            maximum,
        };
        rows.reserve_next_chunk()?;
        Ok(rows)
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn binary_search(&self, logical_id: &str) -> std::result::Result<usize, usize> {
        self.rows
            .binary_search_by(|entry| entry.0.as_str().cmp(logical_id))
    }

    pub(super) fn insert(
        &mut self,
        index: usize,
        logical_id: &str,
        upper: ProjectionUpperBound,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        if self.rows.len() == self.maximum || index > self.rows.len() {
            return Err(memory_contract("governed result insert exceeds its shape"));
        }
        self.reserve_next_chunk()?;
        let (logical_id, value, charge) =
            self.memory.materialize_row(logical_id, upper, project)?;
        self.rows.insert(index, (logical_id, value));
        self.charges.insert(index, charge);
        Ok(())
    }

    pub(super) fn push(
        &mut self,
        logical_id: &str,
        upper: ProjectionUpperBound,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        let index = self.rows.len();
        self.insert(index, logical_id, upper, project)
    }

    pub(super) fn replace_last(
        &mut self,
        index: usize,
        logical_id: &str,
        upper: ProjectionUpperBound,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        if self.rows.is_empty() || index >= self.rows.len() {
            return Err(memory_contract(
                "governed result replacement is outside rows",
            ));
        }
        let (logical_id, value, charge) =
            self.memory.materialize_row(logical_id, upper, project)?;
        let removed = self
            .rows
            .pop()
            .ok_or_else(|| memory_contract("governed result row vanished during replacement"))?;
        let released = self
            .charges
            .pop()
            .ok_or_else(|| memory_contract("governed result charge vanished during replacement"))?;
        self.memory.release_row(released)?;
        drop(removed);
        self.rows.insert(index, (logical_id, value));
        self.charges.insert(index, charge);
        Ok(())
    }

    pub(super) fn into_parts(self) -> (Vec<(String, serde_json::Value)>, QueryResultSession) {
        debug_assert_eq!(self.rows.len(), self.charges.len());
        (self.rows, self.memory)
    }

    fn reserve_next_chunk(&mut self) -> Result<()> {
        if self.rows.len() < self.rows.capacity() || self.rows.len() == self.maximum {
            if self.rows.len() != self.charges.len() {
                return Err(memory_contract(
                    "governed result row and charge lengths diverged",
                ));
            }
            return Ok(());
        }
        let additional = self
            .maximum
            .saturating_sub(self.rows.len())
            .min(RESERVATION_CHUNK_ROWS);
        self.rows
            .try_reserve_exact(additional)
            .map_err(|_| allocation_error())?;
        self.charges
            .try_reserve_exact(additional)
            .map_err(|_| allocation_error())?;
        Ok(())
    }
}

impl QueryRowCollector {
    pub(super) fn new(
        query: &BoundQuery,
        max_sort_rows: usize,
        result_memory: &QueryResultMemory,
    ) -> Result<Self> {
        let (mode, projection) = if query.aggregate_count {
            (
                CollectorMode::Count {
                    count: 0,
                    rows: GovernedRows::new(result_memory, 1)?,
                },
                None,
            )
        } else if query.order_by.is_empty() {
            let capacity = query
                .skip
                .checked_add(query.limit)
                .ok_or_else(memory_size_error)?;
            (
                CollectorMode::LogicalTop {
                    capacity,
                    rows: GovernedRows::new(result_memory, capacity)?,
                },
                Some(ProjectionShape::new(query)?),
            )
        } else {
            (
                CollectorMode::Ordered {
                    maximum: max_sort_rows,
                    rows: GovernedRows::new(result_memory, max_sort_rows)?,
                },
                Some(ProjectionShape::new(query)?),
            )
        };
        Ok(Self { mode, projection })
    }

    pub(super) fn increment_count(&mut self) -> Result<()> {
        let CollectorMode::Count { count, .. } = &mut self.mode else {
            return Err(memory_contract("row collector received a count increment"));
        };
        *count = count.checked_add(1).ok_or_else(query_counter_overflow)?;
        Ok(())
    }

    pub(super) fn buffered_rows(&self) -> usize {
        match &self.mode {
            CollectorMode::Count { count, .. } => *count,
            CollectorMode::LogicalTop { rows, .. } | CollectorMode::Ordered { rows, .. } => {
                rows.len()
            }
        }
    }

    pub(super) fn push_source<T: Serialize>(
        &mut self,
        logical_id: &str,
        source: &T,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        if matches!(&self.mode, CollectorMode::Count { .. }) {
            return self.increment_count();
        }
        let shape = self
            .projection
            .ok_or_else(|| memory_contract("row collector has no projection shape"))?;
        self.push_with_bound(
            logical_id,
            || ProjectionUpperBound::for_source_with_shape(logical_id, shape, source),
            project,
        )
    }

    pub(super) fn push_pair<L: Serialize, R: Serialize>(
        &mut self,
        logical_id: &str,
        left: &L,
        right: &R,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        if matches!(&self.mode, CollectorMode::Count { .. }) {
            return self.increment_count();
        }
        let shape = self
            .projection
            .ok_or_else(|| memory_contract("row collector has no projection shape"))?;
        self.push_with_bound(
            logical_id,
            || ProjectionUpperBound::for_pair_with_shape(logical_id, shape, left, right),
            project,
        )
    }

    pub(super) fn finish(
        mut self,
    ) -> Result<(Vec<(String, serde_json::Value)>, QueryResultSession)> {
        if let CollectorMode::Count { count, rows } = &mut self.mode {
            rows.push("count", ProjectionUpperBound::count(), || {
                Ok(serde_json::json!({ "count": *count }))
            })?;
        }
        Ok(match self.mode {
            CollectorMode::Count { rows, .. }
            | CollectorMode::LogicalTop { rows, .. }
            | CollectorMode::Ordered { rows, .. } => rows.into_parts(),
        })
    }

    fn push_with_bound(
        &mut self,
        logical_id: &str,
        upper: impl FnOnce() -> Result<ProjectionUpperBound>,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        match &mut self.mode {
            CollectorMode::Count { .. } => Err(memory_contract(
                "count collector reached row projection materialization",
            )),
            CollectorMode::LogicalTop { capacity, rows } => {
                if *capacity == 0 {
                    return Ok(());
                }
                match rows.binary_search(logical_id) {
                    Ok(_) => Err(memory_contract(
                        "query result collector received a duplicate logical identity",
                    )),
                    Err(index) if rows.len() < *capacity => {
                        rows.insert(index, logical_id, upper()?, project)
                    }
                    Err(index) if index < rows.len() => {
                        rows.replace_last(index, logical_id, upper()?, project)
                    }
                    Err(_) => Ok(()),
                }
            }
            CollectorMode::Ordered { maximum, rows } => {
                if rows.len() == *maximum {
                    return Err(super::query_budget_exceeded());
                }
                rows.push(logical_id, upper()?, project)
            }
        }
    }
}

impl QueryPageRowCollector {
    pub(super) fn new(
        query: &BoundQuery,
        page_rows: usize,
        result_memory: &QueryResultMemory,
    ) -> Result<Self> {
        Ok(Self {
            #[cfg(feature = "sql")]
            count_only: None,
            #[cfg(feature = "sql")]
            direct: None,
            rows: GovernedRows::new(result_memory, page_rows)?,
            projection: ProjectionShape::new(query)?,
        })
    }

    #[cfg(feature = "sql")]
    pub(super) fn count_visible(&mut self) {
        self.count_only = Some(0);
    }

    #[cfg(feature = "sql")]
    pub(super) fn start_direct(
        &mut self,
        schema: &crate::engine::query_batch::QueryBatchSchema,
        capacity: usize,
    ) -> Result<()> {
        self.direct = crate::engine::query_batch::DirectBatch::new(schema, capacity, |bytes| {
            self.rows.memory.grow(bytes)
        })?;
        Ok(())
    }
    #[cfg(feature = "sql")]
    pub(super) fn take_direct(&mut self) -> Result<Option<arrow_array::RecordBatch>> {
        self.direct.take().map(|b| b.finish()).transpose()
    }
    pub(super) fn len(&self) -> usize {
        #[cfg(feature = "sql")]
        if let Some(batch) = &self.direct {
            return batch.len();
        }
        #[cfg(feature = "sql")]
        if let Some(count) = self.count_only {
            return count;
        }
        self.rows.len()
    }

    pub(super) fn push_source<T: Serialize>(
        &mut self,
        logical_id: &str,
        source: &T,
        #[cfg(feature = "sql")] attributes: &std::collections::BTreeMap<String, serde_json::Value>,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        #[cfg(feature = "sql")]
        if let Some(count) = &mut self.count_only {
            *count = count.checked_add(1).ok_or_else(query_counter_overflow)?;
            return Ok(());
        }
        #[cfg(feature = "sql")]
        if let Some(batch) = &mut self.direct {
            return batch.push(logical_id, attributes, |bytes| self.rows.memory.grow(bytes));
        }
        let upper =
            ProjectionUpperBound::for_source_with_shape(logical_id, self.projection, source)?;
        self.rows.push(logical_id, upper, project)
    }

    pub(super) fn push_pair<L: Serialize, R: Serialize>(
        &mut self,
        logical_id: &str,
        left: &L,
        right: &R,
        project: impl FnOnce() -> Result<serde_json::Value>,
    ) -> Result<()> {
        let upper =
            ProjectionUpperBound::for_pair_with_shape(logical_id, self.projection, left, right)?;
        self.rows.push(logical_id, upper, project)
    }

    pub(super) fn finish(self) -> (Vec<serde_json::Value>, QueryResultSession) {
        let (rows, memory) = self.rows.into_parts();
        (rows.into_iter().map(|(_, value)| value).collect(), memory)
    }
}

fn memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "QUERY_RESULT_MEMORY".into(),
        message: error.message,
    }
}

fn memory_contract_error(error: StableError) -> Error {
    Error::Corruption {
        offset: 0,
        reason: format!("query result memory contract failed: {}", error.message),
    }
}

fn memory_contract(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

fn allocation_error() -> Error {
    Error::Backpressure {
        code: "QUERY_RESULT_MEMORY".into(),
        message: "query result allocation could not be reserved".into(),
    }
}

fn query_counter_overflow() -> Error {
    super::query_budget_exceeded()
}

fn governed_row_heap_bytes(logical_id: &String, value: &serde_json::Value) -> Result<usize> {
    allocation_bytes(logical_id.capacity())?
        .checked_add(owned_json_heap_upper_bytes(value)?)
        .ok_or_else(memory_size_error)
}

fn allocation_bytes(capacity: usize) -> Result<usize> {
    if capacity == 0 {
        Ok(0)
    } else {
        capacity
            .checked_add(ALLOCATION_POLICY_BYTES)
            .ok_or_else(memory_size_error)
    }
}

fn owned_json_heap_upper_bytes(value: &serde_json::Value) -> Result<usize> {
    match value {
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            Ok(0)
        }
        serde_json::Value::String(value) => allocation_bytes(value.capacity()),
        serde_json::Value::Array(values) => {
            let slots = values
                .capacity()
                .checked_mul(mem::size_of::<serde_json::Value>())
                .ok_or_else(memory_size_error)?;
            values
                .iter()
                .try_fold(allocation_bytes(slots)?, |total, value| -> Result<usize> {
                    total
                        .checked_add(owned_json_heap_upper_bytes(value)?)
                        .ok_or_else(memory_size_error)
                })
        }
        serde_json::Value::Object(values) => {
            values
                .iter()
                .try_fold(0usize, |total, (key, value)| -> Result<usize> {
                    let entry = mem::size_of::<String>()
                        .checked_add(mem::size_of::<serde_json::Value>())
                        .and_then(|bytes| bytes.checked_add(OBJECT_ENTRY_POLICY_BYTES))
                        .and_then(|bytes| bytes.checked_add(allocation_bytes(key.capacity()).ok()?))
                        .and_then(|bytes| {
                            bytes.checked_add(owned_json_heap_upper_bytes(value).ok()?)
                        })
                        .ok_or_else(memory_size_error)?;
                    total.checked_add(entry).ok_or_else(memory_size_error)
                })
        }
    }
}

fn memory_size_error() -> Error {
    Error::Backpressure {
        code: "QUERY_RESULT_MEMORY".into(),
        message: "query result allocation upper bound exceeds address space".into(),
    }
}

#[derive(Default)]
struct EncodedLength {
    bytes: usize,
}

impl io::Write for EncodedLength {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("encoded query result length overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encoded_len(value: &impl serde::Serialize) -> Result<usize> {
    let mut length = EncodedLength::default();
    serde_json::to_writer(&mut length, value).map_err(Error::Serialization)?;
    Ok(length.bytes)
}

fn page_response_metadata_upper_bytes(response: &QueryPageResponse) -> Result<usize> {
    let metadata = (
        &response.mode,
        response.snapshot_seq,
        response.valid_time,
        &response.continuation,
        response.complete,
        &response.receipt,
        &response._predecessor,
    );
    mem::size_of::<QueryPageResponse>()
        .checked_add(
            encoded_len(&metadata)?
                .checked_mul(PROJECTION_WIRE_MULTIPLIER)
                .ok_or_else(memory_size_error)?,
        )
        .ok_or_else(memory_size_error)
}

fn query_response_metadata_upper_bytes(response: &QueryResponse) -> Result<usize> {
    let metadata = (
        &response.mode,
        response.snapshot_seq,
        response.valid_time,
        &response.plan,
    );
    mem::size_of::<QueryResponse>()
        .checked_add(
            encoded_len(&metadata)?
                .checked_mul(PROJECTION_WIRE_MULTIPLIER)
                .ok_or_else(memory_size_error)?,
        )
        .ok_or_else(memory_size_error)
}

#[cfg(test)]
mod bench;

#[cfg(test)]
mod tests {
    use super::*;

    struct CountedSource<'a> {
        serializations: &'a std::cell::Cell<usize>,
        value: &'a str,
    }

    impl Serialize for CountedSource<'_> {
        fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            self.serializations
                .set(self.serializations.get().saturating_add(1));
            serializer.serialize_str(self.value)
        }
    }

    fn entity_query() -> BoundQuery {
        BoundQuery {
            explain: cognivium_query::ExplainMode::Execute,
            primary_alias: "r".into(),
            entity: cognivium_query::EntityKind::Resource,
            relationship: None,
            valid_time: 0,
            snapshot: 0,
            predicates: Vec::new(),
            projections: Vec::new(),
            return_entity: true,
            output: vec![cognivium_query::BoundProjection::Entity { alias: "r".into() }],
            aggregate_count: false,
            order_by: Vec::new(),
            skip: 0,
            limit: 1,
        }
    }

    fn field_query(aggregate_count: bool, ordered: bool) -> BoundQuery {
        let mut query = entity_query();
        query.return_entity = false;
        query.projections = vec!["id".into()];
        query.output = if aggregate_count {
            vec![cognivium_query::BoundProjection::Count]
        } else {
            vec![cognivium_query::BoundProjection::Field {
                alias: "r".into(),
                field: "id".into(),
            }]
        };
        query.aggregate_count = aggregate_count;
        if ordered {
            query.order_by = vec![cognivium_query::BoundSortKey {
                alias: "r".into(),
                field: "id".into(),
                direction: cognivium_query::SortDirection::Ascending,
            }];
        }
        query.limit = 3;
        query
    }

    #[test]
    fn effective_ordered_rows_uses_each_reachable_bound_without_arithmetic() {
        assert_eq!(effective_ordered_rows(0, 7, 9), 0);
        assert_eq!(effective_ordered_rows(7, 0, 9), 0);
        assert_eq!(effective_ordered_rows(7, 9, 0), 0);
        assert_eq!(effective_ordered_rows(7, 7, 7), 7);
        assert_eq!(effective_ordered_rows(3, 7, 9), 3);
        assert_eq!(effective_ordered_rows(7, 3, 9), 3);
        assert_eq!(effective_ordered_rows(7, 9, 3), 3);
        assert_eq!(
            effective_ordered_rows(usize::MAX, usize::MAX, usize::MAX),
            usize::MAX
        );
    }

    #[test]
    fn ordered_container_admission_is_exact_and_overflow_releases() {
        let query = field_query(false, true);
        let maximum = 4_096;
        let exact = container_reservation_bytes(maximum).unwrap();

        let rejected_memory = QueryResultMemory::new(SharedMemoryBudget::new(exact - 1));
        let error = match QueryRowCollector::new(&query, maximum, &rejected_memory) {
            Ok(_) => panic!("one byte short unexpectedly admitted the ordered container"),
            Err(error) => error,
        };
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_RESULT_MEMORY")
        );
        assert_eq!(rejected_memory.snapshot().memory.used, 0);

        let accepted_memory = QueryResultMemory::new(SharedMemoryBudget::new(exact));
        let accepted = QueryRowCollector::new(&query, maximum, &accepted_memory).unwrap();
        assert_eq!(accepted_memory.snapshot().memory.used, exact);
        drop(accepted);
        assert_eq!(accepted_memory.snapshot().memory.used, 0);

        assert!(container_reservation_bytes(usize::MAX).is_err());
    }

    #[test]
    fn sixteen_effective_ordered_containers_share_the_default_pool_and_release() {
        const CONCURRENT: usize = 16;
        const REACHABLE: usize = 4_096;
        const DEFAULT_POOL: usize = 256 * 1024 * 1024;

        let query = field_query(false, true);
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(DEFAULT_POOL));
        let effective = effective_ordered_rows(100_000, REACHABLE, REACHABLE);
        let per_collector = container_reservation_bytes(effective).unwrap();
        let mut collectors = Vec::new();
        collectors.try_reserve_exact(CONCURRENT).unwrap();
        for _ in 0..CONCURRENT {
            collectors.push(QueryRowCollector::new(&query, effective, &memory).unwrap());
        }
        assert_eq!(
            memory.snapshot().memory.used,
            per_collector.checked_mul(CONCURRENT).unwrap()
        );
        assert!(memory.snapshot().memory.used < DEFAULT_POOL);
        drop(collectors);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn sessions_share_parent_and_lease_owns_the_charge() {
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(100));
        let mut first = memory.begin().unwrap();
        let mut second = memory.begin().unwrap();
        first.grow(60).unwrap();
        let error = second.grow(41).unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_RESULT_MEMORY")
        );
        second.grow(40).unwrap();
        let lease = first.finish();
        drop(second);
        assert_eq!(memory.snapshot().memory.used, 60);
        assert_eq!(lease.bytes(), 60);
        drop(lease);
        let snapshot = memory.snapshot();
        assert_eq!(snapshot.memory.used, 0);
        assert_eq!(snapshot.admissions, 2);
        assert_eq!(snapshot.rejections, 1);
    }

    #[test]
    fn query_child_competes_with_an_independent_parented_owner_and_retries() {
        let parent = SharedMemoryBudget::new(100);
        let memory = QueryResultMemory::new(parent.child(100));
        let competitor_pool = parent.child(100);
        let competitor = competitor_pool.reserve(60).unwrap();
        let mut query = memory.begin().unwrap();
        let error = query.grow(41).unwrap_err();
        assert!(matches!(error, Error::Backpressure { .. }));
        assert_eq!(query.bytes(), 0);
        assert_eq!(parent.usage().used, 60);
        drop(competitor);
        query.grow(41).unwrap();
        assert_eq!(parent.usage().used, 41);
        drop(query);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn shrink_and_error_drop_are_exact() {
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(10));
        let mut session = memory.begin().unwrap();
        session.grow(10).unwrap();
        session.shrink(4).unwrap();
        assert_eq!(session.bytes(), 6);
        assert!(session.grow(5).is_err());
        drop(session);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn encoded_length_counter_matches_real_json_without_allocating_output() {
        let rows = vec![serde_json::json!({
            "unicode": "证据",
            "nested": [null, true, 42, {"escaped": "a\nb"}]
        })];
        let encoded = serde_json::to_vec(&rows).unwrap();
        assert_eq!(encoded_len(&rows).unwrap(), encoded.len());
    }

    #[test]
    fn query_page_row_clone_is_parent_governed_and_releases_exactly() {
        let source = vec![serde_json::json!({
            "unicode": "分页结果",
            "nested": [1, 2, {"value": "owned"}]
        })];
        let rejected = QueryResultMemory::new(SharedMemoryBudget::new(1));
        let error = clone_response_rows(&source, &rejected).unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_RESULT_MEMORY")
        );
        assert_eq!(rejected.snapshot().memory.used, 0);

        let accepted = QueryResultMemory::new(SharedMemoryBudget::new(1024 * 1024));
        let (rows, session) = clone_response_rows(&source, &accepted).unwrap();
        assert_eq!(rows, source);
        assert!(session.bytes() > 0);
        assert_eq!(accepted.snapshot().memory.used, session.bytes());
        drop(rows);
        drop(session);
        assert_eq!(accepted.snapshot().memory.used, 0);
    }

    #[test]
    fn wide_page_reuses_owned_row_ledger_and_metadata_boundary_is_exact() {
        let source: Vec<_> = (0..64)
            .map(|index| {
                serde_json::json!({
                    "id": format!("resource-{index:04}"),
                    "wide": "x".repeat(4096),
                })
            })
            .collect();
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(4 * 1024 * 1024));
        let (rows, mut session) = clone_response_rows(&source, &memory).unwrap();
        let row_bytes = session.bytes();
        let mut response = query_page_response(rows, Some("predecessor-token".to_owned()));
        let metadata_bytes = page_response_metadata_upper_bytes(&response).unwrap();
        assert!(encoded_len(&response).unwrap() * PROJECTION_WIRE_MULTIPLIER > 4 * 1024 * 1024);
        let retained = session.admit_page_response(&response).unwrap();
        assert_eq!(retained, row_bytes + metadata_bytes);
        response._result_memory = Some(session.finish());
        assert_eq!(memory.snapshot().memory.used, retained);
        drop(response);
        assert_eq!(memory.snapshot().memory.used, 0);

        let response = query_page_response(Vec::new(), Some("predecessor-token".to_owned()));
        let exact_bytes = page_response_metadata_upper_bytes(&response).unwrap();
        let exact_memory = QueryResultMemory::new(SharedMemoryBudget::new(exact_bytes));
        let mut exact = exact_memory.begin().unwrap();
        assert_eq!(exact.admit_page_response(&response).unwrap(), exact_bytes);
        drop(exact);
        assert_eq!(exact_memory.snapshot().memory.used, 0);

        let short_memory = QueryResultMemory::new(SharedMemoryBudget::new(exact_bytes - 1));
        let mut short = short_memory.begin().unwrap();
        assert!(matches!(
            short.admit_page_response(&response),
            Err(Error::Backpressure { ref code, .. }) if code == "QUERY_RESULT_MEMORY"
        ));
        assert_eq!(short.bytes(), 0);
        drop(short);
        assert_eq!(short_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn wide_query_response_reuses_owned_row_ledger_and_metadata_boundary_is_exact() {
        let source: Vec<_> = (0..64)
            .map(|index| {
                serde_json::json!({
                    "id": format!("resource-{index:04}"),
                    "wide": "x".repeat(4096),
                })
            })
            .collect();
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(4 * 1024 * 1024));
        let (rows, mut session) = clone_response_rows(&source, &memory).unwrap();
        let row_bytes = session.bytes();
        let mut response = query_response(rows);
        let metadata_bytes = query_response_metadata_upper_bytes(&response).unwrap();
        assert!(encoded_len(&response).unwrap() * PROJECTION_WIRE_MULTIPLIER > 4 * 1024 * 1024);
        let retained = session.admit_query_response(&response).unwrap();
        assert_eq!(retained, row_bytes + metadata_bytes);
        response._result_memory = Some(session.finish());
        assert_eq!(memory.snapshot().memory.used, retained);
        drop(response);
        assert_eq!(memory.snapshot().memory.used, 0);

        let response = query_response(Vec::new());
        let exact_bytes = query_response_metadata_upper_bytes(&response).unwrap();
        let exact_memory = QueryResultMemory::new(SharedMemoryBudget::new(exact_bytes));
        let mut exact = exact_memory.begin().unwrap();
        assert_eq!(exact.admit_query_response(&response).unwrap(), exact_bytes);
        drop(exact);
        assert_eq!(exact_memory.snapshot().memory.used, 0);

        let short_memory = QueryResultMemory::new(SharedMemoryBudget::new(exact_bytes - 1));
        let mut short = short_memory.begin().unwrap();
        assert!(matches!(
            short.admit_query_response(&response),
            Err(Error::Backpressure { ref code, .. }) if code == "QUERY_RESULT_MEMORY"
        ));
        assert_eq!(short.bytes(), 0);
        drop(short);
        assert_eq!(short_memory.snapshot().memory.used, 0);
    }

    fn query_response(rows: Vec<serde_json::Value>) -> QueryResponse {
        QueryResponse {
            mode: cognivium_query::ExplainMode::Execute,
            snapshot_seq: 7,
            valid_time: 11,
            rows,
            plan: crate::model::QueryPlanTrace {
                plan_digest: "blake3:plan".to_owned(),
                physical_plan_digest: "blake3:physical".to_owned(),
                planner_profile: "cognivium-cost-v1".to_owned(),
                operators: vec![cognivium_query::LogicalOperator::ResourceScan],
                physical_operators: vec![cognivium_query::PhysicalOperator::AuthorityResourceScan],
                estimated_rows: 4096,
                estimated_cost: 4096,
                statistics_snapshot: 7,
                statistics_stale: false,
                statistics_source: cognivium_query::StatisticsSource::IncrementalCatalog,
                actual_rows: Some(64),
                filtered_rows: Some(0),
                actual_access_operator: Some(
                    cognivium_query::PhysicalOperator::AuthorityResourceScan,
                ),
                candidate_rows: None,
                candidate_rows_by_path: Vec::new(),
                scanned_rows: Some(4096),
                join_build_rows: Some(0),
                join_probe_rows: Some(0),
                path_frontier_rows: Some(0),
                expanded_edges: Some(0),
                sort_rows: Some(4096),
                result_admitted_bytes: Some(usize::MAX),
                result_retained_bytes: Some(usize::MAX),
                storage_typed_scan: None,
                elapsed_micros: Some(1),
                claim_index_generation: 0,
                claim_vector_index_generation: 0,
                resource_index_generation: 0,
                index_watermarks: std::collections::BTreeMap::new(),
                degraded: false,
                degradation_reason: None,
            },
            _result_memory: None,
        }
    }

    fn query_page_response(
        rows: Vec<serde_json::Value>,
        predecessor: Option<String>,
    ) -> QueryPageResponse {
        QueryPageResponse {
            mode: cognivium_query::ExplainMode::Execute,
            snapshot_seq: 7,
            valid_time: 11,
            rows,
            continuation: Some("00000000-0000-4000-8000-000000000000".to_owned()),
            complete: false,
            receipt: crate::model::QueryPageReceipt {
                ordinal: 3,
                row_offset: 192,
                next_row_offset: 256,
                total_rows: Some(4096),
                source_plan_digest: "blake3:plan".to_owned(),
                source_physical_plan_digest: "blake3:physical".to_owned(),
                source_scanned_rows: Some(4096),
                storage_typed_scan: None,
                result_admitted_bytes: usize::MAX,
                result_retained_bytes: usize::MAX,
                execution: crate::model::QueryPageExecution::Materialized,
                source_complete: true,
                ordered_identity_candidates: 0,
                authority_point_reads: 0,
                authority_point_batch_calls: 0,
            },
            _result_memory: None,
            _continuation_newly_published: true,
            _predecessor: predecessor,
        }
    }

    #[test]
    fn projection_rejects_before_running_and_success_shrinks_to_owned_policy() {
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(512));
        let mut rejected = memory.begin().unwrap();
        let mut projected = false;
        let error = rejected
            .materialize_row("id", ProjectionUpperBound::from_bytes(513), || {
                projected = true;
                Ok(serde_json::json!({"value": "never"}))
            })
            .unwrap_err();
        assert!(matches!(error, Error::Backpressure { .. }));
        assert!(!projected);
        drop(rejected);

        let mut accepted = memory.begin().unwrap();
        let upper = ProjectionUpperBound::from_bytes(512);
        let (logical_id, value, retained) = accepted
            .materialize_row("id", upper, || Ok(serde_json::json!({"value": "ok"})))
            .unwrap();
        assert!(retained < 512);
        assert_eq!(accepted.bytes(), retained);
        accepted.release_row(retained).unwrap();
        assert_eq!(accepted.bytes(), 0);
        drop(logical_id);
        drop(value);
    }

    #[test]
    fn nested_owned_json_policy_is_content_and_capacity_monotonic() {
        let small = serde_json::json!({"a": [null, true, "短"]});
        let large = serde_json::json!({"a": [null, true, "更长的 Unicode 字符串"]});
        let small_bytes = owned_json_heap_upper_bytes(&small).unwrap();
        let large_bytes = owned_json_heap_upper_bytes(&large).unwrap();
        assert!(small_bytes >= OBJECT_ENTRY_POLICY_BYTES);
        assert!(large_bytes > small_bytes);
        assert_eq!(mem::size_of::<serde_json::Value>(), 32);
        assert_eq!(
            mem::size_of::<serde_json::Map<String, serde_json::Value>>(),
            24
        );
    }

    #[test]
    fn source_projection_bound_is_an_exact_admission_boundary() {
        let source = serde_json::json!({
            "empty": [null, {}, []],
            "escaped": "line\nquote\"",
            "unicode": "跨架构账本",
            "number": 18446744073709551615_u64
        });
        let query = entity_query();
        let upper = ProjectionUpperBound::for_source("logical-id", &query, &source).unwrap();

        let rejected_memory = QueryResultMemory::new(SharedMemoryBudget::new(upper.bytes - 1));
        let mut rejected = rejected_memory.begin().unwrap();
        let mut projected = false;
        let error = rejected
            .materialize_row("logical-id", upper, || {
                projected = true;
                Ok(serde_json::json!({"r": source.clone()}))
            })
            .unwrap_err();
        assert!(matches!(error, Error::Backpressure { .. }));
        assert!(!projected);
        assert_eq!(rejected_memory.snapshot().memory.used, 0);

        let accepted_memory = QueryResultMemory::new(SharedMemoryBudget::new(upper.bytes));
        let mut accepted = accepted_memory.begin().unwrap();
        let (_, value, retained) = accepted
            .materialize_row("logical-id", upper, || Ok(serde_json::json!({"r": source})))
            .unwrap();
        assert!(retained <= upper.bytes);
        assert_eq!(accepted.bytes(), retained);
        drop(value);
    }

    #[test]
    fn projection_error_rolls_back_the_complete_pre_admission() {
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(1024));
        let mut session = memory.begin().unwrap();
        let error = session
            .materialize_row("logical-id", ProjectionUpperBound::from_bytes(1024), || {
                serde_json::from_str::<serde_json::Value>("{").map_err(Error::Serialization)
            })
            .unwrap_err();
        assert!(matches!(error, Error::Serialization(_)));
        assert_eq!(session.bytes(), 0);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn governed_top_replacement_keeps_the_old_set_until_the_new_row_is_admitted() {
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(1024 * 1024));
        let mut rows = GovernedRows::new(&memory, 2).unwrap();
        rows.push("m", ProjectionUpperBound::from_bytes(512), || {
            Ok(serde_json::json!({"id": "m"}))
        })
        .unwrap();
        rows.push("z", ProjectionUpperBound::from_bytes(512), || {
            Ok(serde_json::json!({"id": "z"}))
        })
        .unwrap();
        let before = memory.snapshot().memory.used;
        let mut projected = false;
        let error = rows
            .replace_last(
                0,
                "a",
                ProjectionUpperBound::from_bytes(1024 * 1024),
                || {
                    projected = true;
                    Ok(serde_json::json!({"id": "a"}))
                },
            )
            .unwrap_err();
        assert!(matches!(error, Error::Backpressure { .. }));
        assert!(!projected);
        assert_eq!(memory.snapshot().memory.used, before);
        assert_eq!(rows.binary_search("m"), Ok(0));
        assert_eq!(rows.binary_search("z"), Ok(1));

        rows.replace_last(0, "a", ProjectionUpperBound::from_bytes(512), || {
            Ok(serde_json::json!({"id": "a"}))
        })
        .unwrap();
        let (rows, session) = rows.into_parts();
        assert_eq!(
            rows.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(),
            ["a", "m"]
        );
        drop(rows);
        drop(session);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn collector_logical_top_is_global_and_does_not_project_discarded_rows() {
        let query = field_query(false, false);
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(1024 * 1024));
        let mut collector = QueryRowCollector::new(&query, 3, &memory).unwrap();
        let projected = std::cell::Cell::new(0);
        let serializations = std::cell::Cell::new(0);
        for id in ["z", "a", "m", "zz", "x", "b"] {
            let source = CountedSource {
                serializations: &serializations,
                value: id,
            };
            collector
                .push_source(id, &source, || {
                    projected.set(projected.get() + 1);
                    Ok(serde_json::json!({"id": id}))
                })
                .unwrap();
        }
        assert_eq!(projected.get(), 5);
        assert_eq!(serializations.get(), projected.get());
        let (rows, session) = collector.finish().unwrap();
        assert_eq!(
            rows.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(),
            ["a", "b", "m"]
        );
        drop(rows);
        drop(session);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn collector_count_and_ordered_limits_precede_projection() {
        let count_query = field_query(true, false);
        let memory = QueryResultMemory::new(SharedMemoryBudget::new(1024 * 1024));
        let mut count = QueryRowCollector::new(&count_query, 1, &memory).unwrap();
        count
            .push_source("a", &"a", || panic!("count must not project"))
            .unwrap();
        let (rows, session) = count.finish().unwrap();
        assert_eq!(rows[0].1, serde_json::json!({"count": 1}));
        drop(rows);
        drop(session);

        let ordered_query = field_query(false, true);
        let mut ordered = QueryRowCollector::new(&ordered_query, 1, &memory).unwrap();
        ordered
            .push_source("a", &"a", || Ok(serde_json::json!({"id": "a"})))
            .unwrap();
        let mut projected = false;
        let error = ordered
            .push_source("b", &"b", || {
                projected = true;
                Ok(serde_json::json!({"id": "b"}))
            })
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
        assert!(!projected);
        drop(ordered);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
}
