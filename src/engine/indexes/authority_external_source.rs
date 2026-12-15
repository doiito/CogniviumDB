//! Owned authenticated Storage source for lock-free encrypted index builds.

use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;

use cognivium_common::{
    Deadline, MemoryReservation, Result as CommonResult, SharedMemoryBudget, SharedResourceBudget,
    StableError,
};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    DeltaOperation, ExternalBuildProfiler, ExternalBuildProjection, ExternalBuildSourceShape,
    IndexDelta, IndexDeltaSource,
};
use cognivium_storage_api::TypeScanOptions;
use cognivium_types::{CommitSeq, IndexId};

use super::{claim_index_delta, memory_index_delta, resource_index_delta};
use crate::engine::authority::AuthorityReadSnapshot;
use crate::engine::{Error, Result};
use crate::model::{ClaimStatus, MemoryRecord};

#[derive(Clone, Copy, Debug)]
enum SourceKind {
    Claims,
    Resources,
    Memories,
}

enum Event {
    Delta(Box<IndexDelta>, MemoryReservation),
    Error(StableError),
    Done,
}

/// Two-pass source over one owned authenticated authority snapshot. The first
/// pass computes exact shape/projection. The second starts only on `next`, so
/// provider and artifact capacity admission still precede record emission.
pub(in crate::engine) struct AuthorityExternalDeltaSource {
    shape: ExternalBuildSourceShape,
    projection: Option<ExternalBuildProjection>,
    kind: SourceKind,
    authority: Option<Arc<dyn AuthorityReadSnapshot>>,
    options: Option<TypeScanOptions>,
    memory: SharedMemoryBudget,
    receiver: Option<mpsc::Receiver<Event>>,
    worker: Option<JoinHandle<()>>,
    retained: Option<MemoryReservation>,
}

impl std::fmt::Debug for AuthorityExternalDeltaSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthorityExternalDeltaSource")
            .field("shape", &self.shape)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl AuthorityExternalDeltaSource {
    pub(in crate::engine) fn new(
        authority: Arc<dyn AuthorityReadSnapshot>,
        index_id: &IndexId,
        profiler: Option<Box<dyn ExternalBuildProfiler>>,
        snapshot: CommitSeq,
        work: SharedResourceBudget,
        memory: SharedMemoryBudget,
        deadline: Deadline,
    ) -> CommonResult<Self> {
        if work.snapshot()?.deadline != deadline || !work.shares_parent_memory(&memory) {
            return Err(contract(
                "index source budget parent or deadline differs from capture",
            ));
        }
        Self::from_scan_options(
            authority,
            index_id,
            profiler,
            snapshot,
            Some(TypeScanOptions { deadline, work }),
            memory,
        )
    }

    /// A compatibility request has no total deadline or cumulative scan cap.
    /// It still owns the same fixed snapshot and original decoder account.
    pub(in crate::engine) fn new_compatibility(
        authority: Arc<dyn AuthorityReadSnapshot>,
        index_id: &IndexId,
        profiler: Option<Box<dyn ExternalBuildProfiler>>,
        snapshot: CommitSeq,
        memory: SharedMemoryBudget,
    ) -> CommonResult<Self> {
        Self::from_scan_options(authority, index_id, profiler, snapshot, None, memory)
    }

    fn from_scan_options(
        authority: Arc<dyn AuthorityReadSnapshot>,
        index_id: &IndexId,
        mut profiler: Option<Box<dyn ExternalBuildProfiler>>,
        snapshot: CommitSeq,
        options: Option<TypeScanOptions>,
        memory: SharedMemoryBudget,
    ) -> CommonResult<Self> {
        let kind = source_kind(index_id)?;
        let mut shape = ShapeAccumulator::new(snapshot);
        scan(
            authority.as_ref(),
            kind,
            snapshot,
            options.as_ref(),
            &memory,
            &mut |delta, _reservation| {
                if let Some(profiler) = profiler.as_deref_mut() {
                    profiler.observe(&delta).map_err(engine_error)?;
                }
                shape.observe(&delta).map_err(engine_error)?;
                Ok(true)
            },
        )
        .map_err(common_error)?;
        let shape = shape.finish()?;
        let projection = profiler
            .map(|profiler| profiler.finish(shape))
            .transpose()?;
        Ok(Self {
            shape,
            projection,
            kind,
            authority: Some(authority),
            options,
            memory,
            receiver: None,
            worker: None,
            retained: None,
        })
    }

    fn start(&mut self) -> CommonResult<()> {
        if self.receiver.is_some() {
            return Ok(());
        }
        let authority = self
            .authority
            .take()
            .ok_or_else(|| contract("index source authority disappeared before emission"))?;
        let kind = self.kind;
        let options = self.options.clone();
        let memory = self.memory.clone();
        let snapshot = self.shape.snapshot;
        let (sender, receiver) = mpsc::sync_channel(1);
        let worker = std::thread::Builder::new()
            .name("cognivium-index-source".into())
            .spawn(move || {
                let result = scan(
                    authority.as_ref(),
                    kind,
                    snapshot,
                    options.as_ref(),
                    &memory,
                    &mut |delta, reservation| {
                        Ok(sender
                            .send(Event::Delta(Box::new(delta), reservation))
                            .is_ok())
                    },
                );
                let terminal = match result {
                    Ok(()) => Event::Done,
                    Err(error) => Event::Error(common_error(error)),
                };
                let _ = sender.send(terminal);
            })
            .map_err(|error| {
                StableError::new(
                    "INDEX_EXTERNAL_SOURCE_THREAD",
                    format!("cannot start index source worker: {error}"),
                )
            })?;
        self.receiver = Some(receiver);
        self.worker = Some(worker);
        Ok(())
    }

    fn join_worker(&mut self) -> CommonResult<()> {
        let Some(worker) = self.worker.take() else {
            return Ok(());
        };
        worker.join().map_err(|_| {
            StableError::new(
                "INDEX_EXTERNAL_SOURCE_THREAD",
                "index source worker panicked",
            )
        })
    }
}

impl IndexDeltaSource for AuthorityExternalDeltaSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.projection.as_ref()
    }

    fn next(&mut self) -> CommonResult<Option<IndexDelta>> {
        self.retained.take();
        self.start()?;
        let event = self
            .receiver
            .as_ref()
            .expect("source receiver installed")
            .recv()
            .map_err(|_| {
                StableError::new(
                    "INDEX_EXTERNAL_SOURCE_THREAD",
                    "index source worker disconnected",
                )
            })?;
        match event {
            Event::Delta(delta, reservation) => {
                self.retained = Some(reservation);
                Ok(Some(*delta))
            }
            Event::Error(error) => {
                self.join_worker()?;
                Err(error)
            }
            Event::Done => {
                self.join_worker()?;
                Ok(None)
            }
        }
    }
}

impl Drop for AuthorityExternalDeltaSource {
    fn drop(&mut self) {
        self.receiver.take();
        self.retained.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn source_kind(index_id: &IndexId) -> CommonResult<SourceKind> {
    match index_id.as_str() {
        "claim-current"
        | "claim-fulltext"
        | "claim-vector"
        | "claim-graph"
        | "claim-graph-analytics" => Ok(SourceKind::Claims),
        "resource-current" => Ok(SourceKind::Resources),
        "memory-fulltext" | "memory-temporal" => Ok(SourceKind::Memories),
        _ => Err(contract(
            "logical index has no authenticated external projection",
        )),
    }
}

fn scan(
    authority: &dyn AuthorityReadSnapshot,
    kind: SourceKind,
    snapshot: CommitSeq,
    options: Option<&TypeScanOptions>,
    memory: &SharedMemoryBudget,
    emit: &mut dyn FnMut(IndexDelta, MemoryReservation) -> Result<bool>,
) -> Result<()> {
    match kind {
        SourceKind::Claims => {
            authority.visit_index_claims(options, memory, &mut |claim, reservation| {
                if !matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested) {
                    return Ok(true);
                }
                let delta = claim_index_delta(&claim, snapshot.0, DeltaOperation::Upsert)?;
                emit(delta, reservation)
            })
        }
        SourceKind::Resources => {
            authority.visit_index_resources(options, memory, &mut |resource, reservation| {
                if resource.deleted {
                    return Ok(true);
                }
                let delta = resource_index_delta(&resource, snapshot.0, DeltaOperation::Upsert)?;
                emit(delta, reservation)
            })
        }
        SourceKind::Memories => {
            authority.visit_index_memories(options, memory, &mut |record, reservation| {
                if record.deleted {
                    return Ok(true);
                }
                let delta = memory_delta(&record, snapshot)?;
                emit(delta, reservation)
            })
        }
    }
}

fn memory_delta(memory: &MemoryRecord, snapshot: CommitSeq) -> Result<IndexDelta> {
    memory_index_delta(memory, snapshot.0, DeltaOperation::Upsert)
}

struct ShapeAccumulator {
    snapshot: CommitSeq,
    records: u64,
    input_bytes: u64,
    record_bytes: u64,
    text_bytes: u64,
}

impl ShapeAccumulator {
    fn new(snapshot: CommitSeq) -> Self {
        Self {
            snapshot,
            records: 0,
            input_bytes: 0,
            record_bytes: 0,
            text_bytes: 0,
        }
    }

    fn observe(&mut self, delta: &IndexDelta) -> CommonResult<()> {
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("external source record count overflow"))?;
        let bytes = index_delta_memory_bytes(delta)?;
        self.input_bytes = self
            .input_bytes
            .checked_add(bytes)
            .ok_or_else(|| limit("external source byte count overflow"))?;
        self.record_bytes = self.record_bytes.max(bytes);
        self.text_bytes = self.text_bytes.max(
            delta
                .text
                .as_ref()
                .map_or(0, |text| u64::try_from(text.len()).unwrap_or(u64::MAX)),
        );
        Ok(())
    }

    fn finish(self) -> CommonResult<ExternalBuildSourceShape> {
        ExternalBuildSourceShape {
            snapshot: self.snapshot,
            maximum_records: self.records,
            maximum_input_bytes: self.input_bytes,
            maximum_record_bytes: self.record_bytes,
            maximum_text_bytes: self.text_bytes,
        }
        .validate()
    }
}

fn common_error(error: Error) -> StableError {
    match error {
        Error::DeadlineExceeded => StableError::new("DEADLINE_EXCEEDED", "deadline exceeded"),
        Error::Backpressure { code, message } => StableError {
            code,
            message,
            retryable: true,
        },
        Error::CodedConflict { code, message } => StableError::new(code, message),
        error => StableError::new("INDEX_EXTERNAL_SOURCE", error.to_string()),
    }
}

fn engine_error(error: StableError) -> Error {
    Error::CodedConflict {
        code: error.code,
        message: error.message,
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_EXTERNAL_SOURCE_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_EXTERNAL_SOURCE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::{ResourceBudget, SharedResourceBudget};

    use crate::engine::{Database, DatabaseConfig};
    use crate::model::{DeleteRequest, MemoryKind, MemoryWriteRequest};

    fn memory(id: &str, text: &str) -> MemoryWriteRequest {
        MemoryWriteRequest {
            id: Some(id.into()),
            kind: MemoryKind::Episodic,
            agent_id: "agent-source".into(),
            content: serde_json::json!({"text": text}),
            text: text.into(),
            source_digest: Some("sha256:memory-source".into()),
            provenance_ids: Vec::new(),
            event_time: Some(100),
            expires_at: None,
            expected_version: None,
        }
    }

    fn budgets(
        memory: &SharedMemoryBudget,
        deadline: Deadline,
        io_bytes: u64,
    ) -> SharedResourceBudget {
        SharedResourceBudget::new(ResourceBudget::new(1_000, io_bytes, deadline), memory).unwrap()
    }

    #[test]
    fn memory_sources_are_current_owned_bounded_and_identical_for_both_indexes() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.upsert_memory(
            "tenant-source",
            "source-a",
            &memory("memory-a", "removed source marker"),
        )
        .unwrap();
        db.upsert_memory(
            "tenant-source",
            "source-b",
            &memory("memory-b", "保留 current source marker"),
        )
        .unwrap();
        db.delete_memory(
            "tenant-source",
            "memory-a",
            "delete-a",
            &DeleteRequest {
                expected_version: 1,
                reason: "source tombstone".into(),
            },
        )
        .unwrap();
        let head = CommitSeq(3);

        for logical_id in ["memory-fulltext", "memory-temporal"] {
            let authority: Arc<dyn AuthorityReadSnapshot> = Arc::from(
                crate::engine::authority::AuthorityRepository::capture_authority(
                    &db.storage,
                    head.0,
                    head.0,
                )
                .unwrap(),
            );
            let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
            let deadline = Deadline::after(std::time::Duration::from_secs(5));
            let work = budgets(&memory, deadline, 64 * 1024 * 1024);
            let baseline = memory.usage().used;
            let mut source = AuthorityExternalDeltaSource::new(
                authority,
                &IndexId::parse(logical_id).unwrap(),
                None,
                head,
                work.clone(),
                memory.clone(),
                deadline,
            )
            .unwrap();
            assert_eq!(source.shape().maximum_records, 1);
            let delta = source.next().unwrap().unwrap();
            assert_eq!(delta.resource_id.as_str(), "memory-b");
            assert_eq!(delta.commit_seq, head);
            assert!(memory.usage().used > baseline);
            assert!(source.next().unwrap().is_none());
            assert_eq!(memory.usage().used, baseline);
            drop((source, work));
            assert_eq!(memory.usage().used, 0);
        }

        let authority: Arc<dyn AuthorityReadSnapshot> = Arc::from(
            crate::engine::authority::AuthorityRepository::capture_authority(
                &db.storage,
                head.0,
                head.0,
            )
            .unwrap(),
        );
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let deadline = Deadline::after(std::time::Duration::from_secs(5));
        let work = budgets(&memory, deadline, 1);
        assert!(
            AuthorityExternalDeltaSource::new(
                authority,
                &IndexId::parse("memory-fulltext").unwrap(),
                None,
                head,
                work.clone(),
                memory.clone(),
                deadline,
            )
            .is_err()
        );
        drop(work);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn compatibility_source_keeps_original_parent_snapshot_and_refunds_early_drop() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        for id in ["memory-a", "memory-b", "memory-c"] {
            db.upsert_memory("tenant-source", id, &memory(id, "original source payload"))
                .unwrap();
        }
        let head = CommitSeq(3);
        let authority: Arc<dyn AuthorityReadSnapshot> = Arc::from(
            crate::engine::authority::AuthorityRepository::capture_authority(&db.storage, 3, 3)
                .unwrap(),
        );
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let original = parent.child(8 * 1024 * 1024);
        let runtime = cognivium_index_runtime::IndexMemoryRuntime::new(original.clone());
        let account = runtime.source_memory_budget().clone();
        assert!(account.shares_account(&original) && account.charges_to(&parent));
        let index_id = IndexId::parse("memory-fulltext").unwrap();
        let source = || {
            AuthorityExternalDeltaSource::new_compatibility(
                authority.clone(),
                &index_id,
                None,
                head,
                account.clone(),
            )
        };

        // The original parent can refuse the first pass before decoding.
        let pressure = parent.reserve(parent.usage().limit - 1).unwrap();
        assert_eq!(source().unwrap_err().code, "AUTHORITY_RETRIEVAL_MEMORY");
        assert_eq!(account.usage().used, 0);
        drop(pressure);
        let mut captured = source().unwrap();
        assert!(captured.options.is_none());
        assert_eq!(captured.shape().maximum_records, 3);
        assert_eq!(account.usage().used, 0);

        // The second pass must keep the captured winner after a real writer.
        db.delete_memory(
            "tenant-source",
            "memory-a",
            "delete-a",
            &DeleteRequest {
                expected_version: 1,
                reason: "after source capture".into(),
            },
        )
        .unwrap();
        db.upsert_memory(
            "tenant-source",
            "new-after-capture",
            &memory("memory-new", "new payload"),
        )
        .unwrap();
        let delta = captured.next().unwrap().unwrap();
        assert_eq!(delta.commit_seq, head);
        assert_ne!(delta.resource_id.as_str(), "memory-new");
        assert!(account.usage().used > 0);
        // Includes a retained caller record, one queued record and a producer;
        // closing and joining an unfinished source must refund all of them.
        drop(captured);
        assert_eq!(account.usage().used, 0);
        assert_eq!(parent.usage().used, 0);

        // The same parent can also refuse emission after a successful profile.
        let mut captured = source().unwrap();
        let pressure = parent.reserve(parent.usage().limit - 1).unwrap();
        assert_eq!(
            captured.next().unwrap_err().code,
            "AUTHORITY_RETRIEVAL_MEMORY"
        );
        drop(captured);
        assert_eq!(account.usage().used, 0);
        assert_eq!(parent.usage().used, parent.usage().limit - 1);
        drop(pressure);
        let mut captured = source().unwrap();
        let mut ids = Vec::new();
        while let Some(delta) = captured.next().unwrap() {
            ids.push(delta.resource_id.as_str().to_owned());
        }
        ids.sort();
        assert_eq!(ids, ["memory-a", "memory-b", "memory-c"]);
        drop(captured);
        assert_eq!(account.usage().used, 0);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn governed_source_never_downgrades_expired_or_foreign_caller_accounts() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.upsert_memory("tenant-source", "memory-a", &memory("memory-a", "payload"))
            .unwrap();
        let authority: Arc<dyn AuthorityReadSnapshot> = Arc::from(
            crate::engine::authority::AuthorityRepository::capture_authority(&db.storage, 1, 1)
                .unwrap(),
        );
        let account = SharedMemoryBudget::new(16 * 1024 * 1024);
        let other = SharedMemoryBudget::new(16 * 1024 * 1024);
        let id = IndexId::parse("memory-fulltext").unwrap();
        let expired = Deadline::after(std::time::Duration::from_secs(1));
        let work = budgets(&account, expired, 64 * 1024 * 1024);
        // Admit a genuine caller account, then let its original endpoint pass.
        // An already-expired account is rejected by SharedResourceBudget::new.
        std::thread::sleep(expired.remaining());
        assert!(expired.check().is_err());
        let error = AuthorityExternalDeltaSource::new(
            authority.clone(),
            &id,
            None,
            CommitSeq(1),
            work,
            account.clone(),
            expired,
        )
        .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert_eq!(account.usage().used, 0);
        let deadline = Deadline::after(std::time::Duration::from_secs(5));
        let work = budgets(&other, deadline, 64 * 1024 * 1024);
        let error = AuthorityExternalDeltaSource::new(
            authority.clone(),
            &id,
            None,
            CommitSeq(1),
            work,
            account.clone(),
            deadline,
        )
        .unwrap_err();
        assert_eq!(error.code, "INDEX_EXTERNAL_SOURCE_CONTRACT");
        let work = budgets(&account, deadline, 64 * 1024 * 1024);
        let error = AuthorityExternalDeltaSource::new(
            authority,
            &id,
            None,
            CommitSeq(1),
            work,
            account.clone(),
            expired,
        )
        .unwrap_err();
        assert_eq!(error.code, "INDEX_EXTERNAL_SOURCE_CONTRACT");
        assert_eq!(account.usage().used, 0);
        assert_eq!(other.usage().used, 0);
    }
}
