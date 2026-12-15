use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use cognivium_common::{Deadline, MemoryReservation, MemoryUsage, SharedMemoryBudget, StableError};
use serde::Serialize;

use super::schema_page::SchemaPageSource;
use super::semantic_page::SemanticPageSource;
use crate::model::{QueryPageResponse, QueryResponse};
use crate::wire_json::{FixedSliceWriter, encoded_len};
use crate::{Error, Result};

const OWNER_POLICY_BYTES: usize = 256;
const ALLOCATION_MULTIPLIER: usize = 2;

#[derive(Debug, Clone)]
pub(in crate::engine) struct QueryWireMemory {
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
pub(in crate::engine) struct QueryWireMemorySnapshot {
    pub(in crate::engine) memory: MemoryUsage,
    pub(in crate::engine) admissions: u64,
    pub(in crate::engine) rejections: u64,
    pub(in crate::engine) encoded_responses: u64,
    pub(in crate::engine) encoded_bytes: u64,
    pub(in crate::engine) allocation_failures: u64,
    pub(in crate::engine) serialization_failures: u64,
    pub(in crate::engine) contract_failures: u64,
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
    pub(in crate::engine) fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            counters: Arc::new(Counters::default()),
        }
    }

    pub(super) fn reserve_frame(&self, bytes: usize) -> Result<MemoryReservation> {
        self.budget.reserve(bytes).map_err(memory_error)
    }

    /// Transfers an already governed native output without copying or JSON encoding.
    pub(super) fn own_content(&self, content: String) -> Result<Bytes> {
        let bytes = content.into_bytes();
        let retained = bytes
            .capacity()
            .checked_add(OWNER_POLICY_BYTES)
            .ok_or_else(memory_size_error)?;
        let owner = self
            .reserve_frame(retained)
            .inspect_err(|_| increment(&self.counters.rejections, 1))?;
        increment(&self.counters.admissions, 1);
        increment(&self.counters.encoded_responses, 1);
        increment(&self.counters.encoded_bytes, bytes.len() as u64);
        Ok(Bytes::from_owner(QueryWireBufferOwner {
            bytes,
            _reservation: owner,
        }))
    }

    pub(in crate::engine) fn encode<T: Serialize>(&self, value: &T) -> Result<Bytes> {
        self.encode_bounded(value, usize::MAX, Deadline::unbounded())
    }

    pub(super) fn encode_bounded<T: Serialize>(
        &self,
        value: &T,
        maximum_bytes: usize,
        deadline: Deadline,
    ) -> Result<Bytes> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let encoded = encoded_len(value)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if encoded > maximum_bytes {
            increment(&self.counters.rejections, 1);
            return Err(response_limit_error());
        }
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
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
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

    pub(in crate::engine) fn snapshot(&self) -> QueryWireMemorySnapshot {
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

    pub(crate) fn encode_semantic_process_response(
        &self,
        tenant: &str,
        request: &crate::model::SemanticProcessRequest,
    ) -> Result<Bytes> {
        let deadline = super::semantic_process::request_deadline(tenant, request)?;
        let response = self.process_semantic_document_with_deadline(tenant, request, deadline)?;
        let maximum_bytes = response.encoded_upper_bytes();
        self.query_wire_memory
            .encode_bounded(&response, maximum_bytes, deadline)
    }

    pub(crate) fn encode_semantic_derived_response(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<Bytes> {
        let deadline = super::semantic_read::deadline();
        let response = self.semantic_derived_with_deadline(tenant, id, snapshot_seq, deadline)?;
        self.query_wire_memory.encode_bounded(
            &response,
            super::semantic_read::MAX_SEMANTIC_READ_RESPONSE_BYTES,
            deadline,
        )
    }

    pub(crate) fn encode_projection_rows_response(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: Option<u64>,
    ) -> Result<Bytes> {
        let deadline = super::semantic_read::deadline();
        let response =
            self.projection_rows_with_deadline(tenant, projection_set_id, generation, deadline)?;
        self.query_wire_memory.encode_bounded(
            &response,
            super::semantic_read::MAX_SEMANTIC_READ_RESPONSE_BYTES,
            deadline,
        )
    }

    pub(crate) fn encode_semantic_derived_page_response(
        &self,
        tenant: &str,
        id: &str,
        scope: &super::SemanticReadScope,
        request: &crate::model::SemanticDerivedPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let response =
            self.semantic_derived_page_with_deadline(tenant, id, scope, request, deadline)?;
        self.query_wire_memory
            .encode_bounded(&response, request.maximum_output_bytes, deadline)
    }

    pub(crate) fn encode_projection_rows_page_response(
        &self,
        tenant: &str,
        projection_set_id: &str,
        scope: &super::SchemaReadScope,
        request: &crate::model::ProjectionRowsPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let response = self.projection_rows_page_with_deadline(
            tenant,
            projection_set_id,
            scope,
            request,
            deadline,
        )?;
        self.query_wire_memory
            .encode_bounded(&response, request.maximum_output_bytes, deadline)
    }

    pub(crate) fn encode_contexts_response(&self, tenant: &str) -> Result<Bytes> {
        let deadline = super::schema_list::deadline();
        let response = self.contexts_with_deadline(tenant, deadline)?;
        self.encode_schema_list_response(&response, deadline)
    }

    pub(crate) fn encode_shape_sets_response(&self, tenant: &str) -> Result<Bytes> {
        let deadline = super::schema_list::deadline();
        let response = self.shape_sets_with_deadline(tenant, deadline)?;
        self.encode_schema_list_response(&response, deadline)
    }

    pub(crate) fn encode_ontologies_response(&self, tenant: &str) -> Result<Bytes> {
        let deadline = super::schema_list::deadline();
        let response = self.ontologies_with_deadline(tenant, deadline)?;
        self.encode_schema_list_response(&response, deadline)
    }

    pub(crate) fn encode_projection_sets_response(&self, tenant: &str) -> Result<Bytes> {
        let deadline = super::schema_list::deadline();
        let response = self.projection_sets_with_deadline(tenant, deadline)?;
        self.encode_schema_list_response(&response, deadline)
    }

    pub(crate) fn encode_context_page_response(
        &self,
        tenant: &str,
        scope: &super::SchemaReadScope,
        request: &crate::model::SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let response = self.context_page_with_deadline(tenant, scope, request, deadline)?;
        self.query_wire_memory
            .encode_bounded(&response, request.maximum_output_bytes, deadline)
    }

    pub(crate) fn encode_shape_set_page_response(
        &self,
        tenant: &str,
        scope: &super::SchemaReadScope,
        request: &crate::model::SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let response = self.shape_set_page_with_deadline(tenant, scope, request, deadline)?;
        self.query_wire_memory
            .encode_bounded(&response, request.maximum_output_bytes, deadline)
    }

    pub(crate) fn encode_ontology_page_response(
        &self,
        tenant: &str,
        scope: &super::SchemaReadScope,
        request: &crate::model::SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let response = self.ontology_page_with_deadline(tenant, scope, request, deadline)?;
        self.query_wire_memory
            .encode_bounded(&response, request.maximum_output_bytes, deadline)
    }

    pub(crate) fn encode_projection_set_page_response(
        &self,
        tenant: &str,
        scope: &super::SchemaReadScope,
        request: &crate::model::SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<Bytes> {
        let response = self.projection_set_page_with_deadline(tenant, scope, request, deadline)?;
        self.query_wire_memory
            .encode_bounded(&response, request.maximum_output_bytes, deadline)
    }

    fn encode_schema_list_response<T: Serialize>(
        &self,
        response: &crate::model::SchemaListResponse<T>,
        deadline: Deadline,
    ) -> Result<Bytes> {
        self.query_wire_memory.encode_bounded(
            response,
            super::schema_list::MAX_SCHEMA_LIST_RESPONSE_BYTES,
            deadline,
        )
    }
}

fn allocation_upper_bound(encoded: usize) -> Result<usize> {
    encoded
        .checked_mul(ALLOCATION_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(OWNER_POLICY_BYTES))
        .ok_or_else(memory_size_error)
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

fn response_limit_error() -> Error {
    Error::Backpressure {
        code: "QUERY_WIRE_MEMORY".into(),
        message: "query wire response exceeds its encoded byte limit".into(),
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
    use std::time::Duration;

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

    #[test]
    fn bounded_encoding_checks_deadline_and_limit_before_admission() {
        struct BoundedCounted<'a> {
            calls: &'a Cell<usize>,
        }
        impl Serialize for BoundedCounted<'_> {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                self.calls.set(self.calls.get() + 1);
                serializer.serialize_str("payload")
            }
        }
        let calls = Cell::new(0);
        let value = BoundedCounted { calls: &calls };
        let memory = QueryWireMemory::new(SharedMemoryBudget::new(1024));
        assert!(matches!(
            memory.encode_bounded(&value, 100, Deadline::after(Duration::ZERO)),
            Err(Error::DeadlineExceeded)
        ));
        assert_eq!(calls.get(), 0);

        let encoded = encoded_len(&value).unwrap();
        assert_eq!(calls.get(), 1);
        assert!(matches!(
            memory.encode_bounded(&value, encoded - 1, Deadline::unbounded()),
            Err(Error::Backpressure { ref code, .. }) if code == "QUERY_WIRE_MEMORY"
        ));
        assert_eq!(calls.get(), 2);
        let snapshot = memory.snapshot();
        assert_eq!(snapshot.memory.used, 0);
        assert_eq!(snapshot.admissions, 0);
        assert_eq!(snapshot.rejections, 1);
    }

    #[test]
    fn all_schema_list_wire_entrypoints_are_transparent_and_owned() {
        let directory = tempfile::tempdir().unwrap();
        let database =
            super::super::Database::open(super::super::DatabaseConfig::new(directory.path()))
                .unwrap();
        let responses = [
            database.encode_contexts_response("tenant-a").unwrap(),
            database.encode_shape_sets_response("tenant-a").unwrap(),
            database.encode_ontologies_response("tenant-a").unwrap(),
            database
                .encode_projection_sets_response("tenant-a")
                .unwrap(),
        ];
        for response in &responses {
            assert_eq!(response.as_ref(), b"[]");
        }
        let active = database.metrics().unwrap();
        assert!(active.query_wire_memory.used > 0);
        assert_eq!(active.query_wire_memory_admissions_total, 4);
        assert_eq!(active.query_wire_encoded_responses_total, 4);
        assert_eq!(active.query_wire_encoded_bytes_total, 8);
        drop(responses);
        assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    }

    #[test]
    fn semantic_process_wire_is_exact_owned_and_uses_the_plan_bound() {
        let directory = tempfile::tempdir().unwrap();
        let database =
            super::super::Database::open(super::super::DatabaseConfig::new(directory.path()))
                .unwrap();
        let context_hash = database
            .register_context(
                "tenant-a",
                "semantic-process-query-wire",
                &crate::model::ContextRegistrationRequest {
                    context_id: "urn:cognivium:semantic-process:query-wire:v1".into(),
                    document: serde_json::json!({
                        "@context": {"name": "https://schema.example/name"}
                    }),
                    actor: "schema-admin".into(),
                    deadline_ms: 30_000,
                },
            )
            .unwrap()
            .resource_id;
        let request = crate::model::SemanticProcessRequest {
            context_hash,
            document: serde_json::json!({
                "@id": "urn:document:query-wire",
                "name": "Alice"
            }),
            deadline_ms: 30_000,
        };
        let response = database
            .process_semantic_document("tenant-a", &request)
            .unwrap();
        let expected = serde_json::to_vec(&response).unwrap();
        assert!(expected.len() <= response.encoded_upper_bytes());
        drop(response);

        let bytes = database
            .encode_semantic_process_response("tenant-a", &request)
            .unwrap();
        assert_eq!(bytes.as_ref(), expected);
        let active = database.metrics().unwrap();
        assert!(active.query_wire_memory.used > 0);
        assert_eq!(active.query_wire_memory_admissions_total, 1);
        assert_eq!(active.query_wire_encoded_responses_total, 1);
        assert_eq!(active.query_wire_encoded_bytes_total, bytes.len() as u64);
        let clone = bytes.clone();
        drop(bytes);
        assert_eq!(
            database.metrics().unwrap().query_wire_memory.used,
            active.query_wire_memory.used
        );
        drop(clone);
        assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    }
}
