use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{io, mem};

use cognivium_common::{MemoryReservation, MemoryUsage, SharedMemoryBudget, StableError};

use crate::model::QueryResponse;
use crate::model::QueryResultLease;
use crate::{Error, Result};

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
        self.grow(retained)?;
        Ok(retained)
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

    #[cfg(test)]
    fn shrink(&mut self, bytes: usize) -> Result<()> {
        self.reservation
            .shrink(bytes)
            .map_err(memory_contract_error)
    }

    pub(super) fn bytes(&self) -> usize {
        self.reservation.bytes()
    }

    pub(super) fn finish(self) -> QueryResultLease {
        QueryResultLease::new(self.reservation)
    }
}

fn memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "QUERY_RESULT_MEMORY".into(),
        message: error.message,
    }
}

#[cfg(test)]
fn memory_contract_error(error: StableError) -> Error {
    Error::Corruption {
        offset: 0,
        reason: format!("query result memory contract failed: {}", error.message),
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
}
