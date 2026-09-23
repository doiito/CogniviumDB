use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use cognivium_common::{MemoryReservation, MemoryUsage, SharedMemoryBudget, StableError};
use serde::Serialize;

use crate::model::{QueryPageResponse, QueryResponse};
use crate::{Error, Result};

const OWNER_POLICY_BYTES: usize = 256;
const ALLOCATION_MULTIPLIER: usize = 2;

#[derive(Debug, Clone)]
pub(super) struct QueryWireMemory {
    budget: SharedMemoryBudget,
    counters: Arc<Counters>,
}

#[derive(Debug, Default)]
struct Counters {
    admissions: AtomicU64,
    rejections: AtomicU64,
    encoded_responses: AtomicU64,
    encoded_bytes: AtomicU64,
    allocation_failures: AtomicU64,
    serialization_failures: AtomicU64,
    contract_failures: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct QueryWireMemorySnapshot {
    pub(super) memory: MemoryUsage,
    pub(super) admissions: u64,
    pub(super) rejections: u64,
    pub(super) encoded_responses: u64,
    pub(super) encoded_bytes: u64,
    pub(super) allocation_failures: u64,
    pub(super) serialization_failures: u64,
    pub(super) contract_failures: u64,
}

struct QueryWireBufferOwner {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}

impl AsRef<[u8]> for QueryWireBufferOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl QueryWireMemory {
    pub(super) fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            counters: Arc::new(Counters::default()),
        }
    }

    pub(super) fn encode<T: Serialize>(&self, value: &T) -> Result<Bytes> {
        let encoded = encoded_len(value)?;
        let upper = allocation_upper_bound(encoded)?;
        let mut reservation = match self.budget.reserve(upper) {
            Ok(reservation) => reservation,
            Err(error) => {
                increment(&self.counters.rejections, 1);
                return Err(memory_error(error));
            }
        };
        increment(&self.counters.admissions, 1);

        let mut bytes = Vec::new();
        if bytes.try_reserve_exact(encoded).is_err() {
            increment(&self.counters.allocation_failures, 1);
            increment(&self.counters.rejections, 1);
            return Err(allocation_error());
        }
        if bytes.capacity() > upper.saturating_sub(OWNER_POLICY_BYTES) {
            increment(&self.counters.contract_failures, 1);
            return Err(contract_error(
                "query wire allocation capacity exceeded its admitted upper bound",
            ));
        }
        bytes.resize(encoded, 0);
        let mut writer = FixedSliceWriter::new(&mut bytes);
        if let Err(error) = serde_json::to_writer(&mut writer, value) {
            if writer.overflowed {
                increment(&self.counters.contract_failures, 1);
                return Err(contract_error(
                    "query wire serialization exceeded its counted length",
                ));
            }
            increment(&self.counters.serialization_failures, 1);
            return Err(Error::Serialization(error));
        }
        if writer.position != encoded {
            increment(&self.counters.contract_failures, 1);
            return Err(contract_error(
                "query wire serialization did not reproduce its counted length",
            ));
        }
        let retained = bytes
            .capacity()
            .checked_add(OWNER_POLICY_BYTES)
            .ok_or_else(memory_size_error)?;
        reservation
            .shrink(upper - retained)
            .map_err(memory_contract_error)?;
        increment(&self.counters.encoded_responses, 1);
        increment(
            &self.counters.encoded_bytes,
            u64::try_from(encoded).unwrap_or(u64::MAX),
        );
        Ok(Bytes::from_owner(QueryWireBufferOwner {
            bytes,
            _reservation: reservation,
        }))
    }

    pub(super) fn snapshot(&self) -> QueryWireMemorySnapshot {
        QueryWireMemorySnapshot {
            memory: self.budget.usage(),
            admissions: self.counters.admissions.load(Ordering::Relaxed),
            rejections: self.counters.rejections.load(Ordering::Relaxed),
            encoded_responses: self.counters.encoded_responses.load(Ordering::Relaxed),
            encoded_bytes: self.counters.encoded_bytes.load(Ordering::Relaxed),
            allocation_failures: self.counters.allocation_failures.load(Ordering::Relaxed),
            serialization_failures: self.counters.serialization_failures.load(Ordering::Relaxed),
            contract_failures: self.counters.contract_failures.load(Ordering::Relaxed),
        }
    }
}

impl super::Database {
    pub(crate) fn encode_query_response(&self, response: QueryResponse) -> Result<Bytes> {
        self.query_wire_memory.encode(&response)
    }

    pub(crate) fn encode_query_page_response(&self, response: &QueryPageResponse) -> Result<Bytes> {
        self.query_wire_memory.encode(response)
    }
}

fn allocation_upper_bound(encoded: usize) -> Result<usize> {
    encoded
        .checked_mul(ALLOCATION_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(OWNER_POLICY_BYTES))
        .ok_or_else(memory_size_error)
}

fn encoded_len(value: &impl Serialize) -> Result<usize> {
    let mut writer = CountingWriter::default();
    serde_json::to_writer(&mut writer, value).map_err(Error::Serialization)?;
    Ok(writer.bytes)
}

#[derive(Default)]
struct CountingWriter {
    bytes: usize,
}

impl io::Write for CountingWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("query wire encoded length overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct FixedSliceWriter<'a> {
    bytes: &'a mut [u8],
    position: usize,
    overflowed: bool,
}

impl<'a> FixedSliceWriter<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self {
            bytes,
            position: 0,
            overflowed: false,
        }
    }
}

impl io::Write for FixedSliceWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let Some(end) = self.position.checked_add(buffer.len()) else {
            self.overflowed = true;
            return Err(io::Error::other("query wire position overflow"));
        };
        let Some(destination) = self.bytes.get_mut(self.position..end) else {
            self.overflowed = true;
            return Err(io::Error::other("query wire exceeded fixed buffer"));
        };
        destination.copy_from_slice(buffer);
        self.position = end;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "QUERY_WIRE_MEMORY".into(),
        message: error.message,
    }
}

fn allocation_error() -> Error {
    Error::Backpressure {
        code: "QUERY_WIRE_MEMORY".into(),
        message: "query wire allocation could not be reserved".into(),
    }
}

fn memory_size_error() -> Error {
    Error::Backpressure {
        code: "QUERY_WIRE_MEMORY".into(),
        message: "query wire allocation upper bound exceeds address space".into(),
    }
}

fn memory_contract_error(error: StableError) -> Error {
    contract_error(&format!(
        "query wire memory reservation failed: {}",
        error.message
    ))
}

fn contract_error(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

fn increment(counter: &AtomicU64, amount: u64) {
    if amount == 0 {
        return;
    }
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

#[cfg(test)]
mod bench;

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn bytes_are_exact_and_last_owner_holds_the_reservation() {
        let memory = QueryWireMemory::new(SharedMemoryBudget::new(1024));
        let value = serde_json::json!({"message":"知识", "values":[1, null, true]});
        let expected = serde_json::to_vec(&value).unwrap();
        let bytes = memory.encode(&value).unwrap();
        assert_eq!(bytes.as_ref(), expected);
        let active = memory.snapshot();
        assert!(active.memory.used >= bytes.len() + OWNER_POLICY_BYTES);
        assert_eq!(active.admissions, 1);
        assert_eq!(active.encoded_responses, 1);
        assert_eq!(active.encoded_bytes, bytes.len() as u64);
        let clone = bytes.clone();
        drop(bytes);
        assert_eq!(memory.snapshot().memory.used, active.memory.used);
        drop(clone);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn one_byte_short_rejects_before_second_serialization_and_retries() {
        struct Counted<'a> {
            calls: &'a Cell<usize>,
        }
        impl Serialize for Counted<'_> {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                self.calls.set(self.calls.get() + 1);
                serializer.serialize_str("payload")
            }
        }
        let calls = Cell::new(0);
        let value = Counted { calls: &calls };
        let encoded = encoded_len(&value).unwrap();
        assert_eq!(calls.get(), 1);
        let exact = allocation_upper_bound(encoded).unwrap();
        let too_small = QueryWireMemory::new(SharedMemoryBudget::new(exact - 1));
        let error = too_small.encode(&value).unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_WIRE_MEMORY")
        );
        assert_eq!(calls.get(), 2);
        assert_eq!(too_small.snapshot().memory.used, 0);

        let exact_memory = QueryWireMemory::new(SharedMemoryBudget::new(exact));
        let bytes = exact_memory.encode(&value).unwrap();
        assert_eq!(calls.get(), 4);
        drop(bytes);
        assert_eq!(exact_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn changed_second_pass_fails_contract_and_releases() {
        struct Drifting<'a>(Cell<bool>, &'a str);
        impl Serialize for Drifting<'_> {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                let second = self.0.replace(true);
                serializer.serialize_str(if second { self.1 } else { "x" })
            }
        }
        let memory = QueryWireMemory::new(SharedMemoryBudget::new(1024));
        let error = memory
            .encode(&Drifting(
                Cell::new(false),
                "a much longer second serialization",
            ))
            .unwrap_err();
        assert!(matches!(error, Error::Corruption { .. }));
        let snapshot = memory.snapshot();
        assert_eq!(snapshot.memory.used, 0);
        assert_eq!(snapshot.contract_failures, 1);
        assert_eq!(snapshot.encoded_responses, 0);
    }

    #[test]
    fn serialization_failure_releases_admission_and_is_counted() {
        struct FailsSecondPass(Cell<bool>);
        impl Serialize for FailsSecondPass {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                if self.0.replace(true) {
                    return Err(serde::ser::Error::custom("injected second-pass failure"));
                }
                serializer.serialize_str("stable first pass")
            }
        }
        let memory = QueryWireMemory::new(SharedMemoryBudget::new(1024));
        assert!(matches!(
            memory.encode(&FailsSecondPass(Cell::new(false))),
            Err(Error::Serialization(_))
        ));
        let snapshot = memory.snapshot();
        assert_eq!(snapshot.memory.used, 0);
        assert_eq!(snapshot.admissions, 1);
        assert_eq!(snapshot.serialization_failures, 1);
        assert_eq!(snapshot.encoded_responses, 0);
    }

    #[test]
    fn process_parent_competition_rejects_then_retries_after_release() {
        let value = serde_json::json!({"payload":"parent competition"});
        let upper = allocation_upper_bound(encoded_len(&value).unwrap()).unwrap();
        let parent = SharedMemoryBudget::new(upper);
        let memory = QueryWireMemory::new(parent.child(upper));
        let competitor = parent.reserve(1).unwrap();
        assert!(matches!(
            memory.encode(&value),
            Err(Error::Backpressure { ref code, .. }) if code == "QUERY_WIRE_MEMORY"
        ));
        assert_eq!(memory.snapshot().memory.used, 0);
        drop(competitor);
        let bytes = memory.encode(&value).unwrap();
        drop(bytes);
        assert_eq!(memory.snapshot().memory.used, 0);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn metrics_increment_saturates() {
        let counter = AtomicU64::new(u64::MAX - 1);
        increment(&counter, 10);
        assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
    }

    #[test]
    fn allocation_upper_bound_is_checked_and_cross_architecture_stable() {
        assert_eq!(OWNER_POLICY_BYTES, 256);
        assert_eq!(allocation_upper_bound(0).unwrap(), 256);
        assert_eq!(allocation_upper_bound(4096).unwrap(), 8448);
        assert!(allocation_upper_bound(usize::MAX).is_err());
    }
}
