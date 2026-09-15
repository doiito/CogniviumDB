use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{io, mem};

use cognivium_common::{MemoryReservation, MemoryUsage, SharedMemoryBudget, StableError};
use cognivium_query::BoundQuery;
use serde::Serialize;

use crate::model::QueryResponse;
use crate::model::QueryResultLease;
use crate::{Error, Result};

const ALLOCATION_POLICY_BYTES: usize = 4 * mem::size_of::<usize>();
const OBJECT_ENTRY_POLICY_BYTES: usize = 256;
const PROJECTION_WIRE_MULTIPLIER: usize = 64;
const RESERVATION_CHUNK_ROWS: usize = 256;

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

impl QueryResultMemory {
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
}

impl QueryResultSession {
    pub(super) fn admit_response(&mut self, response: &QueryResponse) -> Result<usize> {
        let encoded_bytes = encoded_len(response)?;
        let retained = mem::size_of::<QueryResponse>()
            .checked_add(
                encoded_bytes
                    .checked_mul(64)
                    .ok_or_else(memory_size_error)?,
            )
            .ok_or_else(memory_size_error)?;
        self.reconcile(retained)?;
        Ok(retained)
    }

    fn reserve_container(&mut self, maximum_rows: usize) -> Result<()> {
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
        let bytes = row_slots
            .checked_add(charge_slots)
            .and_then(|bytes| bytes.checked_add(overhead))
            .ok_or_else(memory_size_error)?;
        self.grow(bytes)
    }

    fn materialize_row(
        &mut self,
        logical_id: &str,
        upper: ProjectionUpperBound,
        project: impl FnOnce() -> serde_json::Result<serde_json::Value>,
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
                return Err(Error::Serialization(error));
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

impl ProjectionUpperBound {
    pub(super) fn for_source(
        logical_id: &str,
        query: &BoundQuery,
        source: &impl Serialize,
    ) -> Result<Self> {
        let source_wire = encoded_len(source)?;
        let shape_wire = encoded_len(&query.output)?;
        let repetitions = query.output.len().max(1);
        let projected_wire = source_wire
            .checked_mul(repetitions)
            .and_then(|bytes| bytes.checked_add(shape_wire))
            .and_then(|bytes| bytes.checked_add(logical_id.len()))
            .and_then(|bytes| bytes.checked_add(16))
            .ok_or_else(memory_size_error)?;
        let bytes = projected_wire
            .checked_mul(PROJECTION_WIRE_MULTIPLIER)
            .and_then(|bytes| bytes.checked_add(ALLOCATION_POLICY_BYTES))
            .ok_or_else(memory_size_error)?;
        Ok(Self { bytes })
    }

    #[cfg(test)]
    const fn from_bytes(bytes: usize) -> Self {
        Self { bytes }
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
        project: impl FnOnce() -> serde_json::Result<serde_json::Value>,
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
        project: impl FnOnce() -> serde_json::Result<serde_json::Value>,
    ) -> Result<()> {
        let index = self.rows.len();
        self.insert(index, logical_id, upper, project)
    }

    pub(super) fn replace_last(
        &mut self,
        index: usize,
        logical_id: &str,
        upper: ProjectionUpperBound,
        project: impl FnOnce() -> serde_json::Result<serde_json::Value>,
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

#[cfg(test)]
mod tests {
    use super::*;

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
                serde_json::from_str::<serde_json::Value>("{")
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
}
