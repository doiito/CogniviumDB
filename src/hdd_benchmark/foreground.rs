//! Bounded foreground workload lifecycle for HDD interference scenarios.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use cognivium_common::Digest;

use crate::engine::{Database, DatabaseConfig};
use crate::model::{EvidenceInput, ObservationInput, QueryRequest, QueryResponse, TypedValue};
use crate::{Error, Result};

const MAX_OPERATIONS: u64 = 1_000_000;
const MAX_QUERY_SET: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForegroundReceipt {
    pub workload: &'static str,
    pub elapsed_ns: u64,
    pub operations: u64,
    pub errors: u64,
    pub deadline_misses: u64,
    pub latency_ns: Vec<u64>,
    pub correctness_digest: Digest,
    pub result_rows: u64,
    pub source_calls: u64,
    pub source_bytes: u64,
    pub pages: u64,
    pub extents: u64,
    pub first_commit_seq: Option<u64>,
    pub last_commit_seq: Option<u64>,
}

pub trait ForegroundSession: fmt::Debug + Send {
    fn finish(self: Box<Self>) -> Result<ForegroundReceipt>;
}

pub trait ForegroundWorkload: fmt::Debug + Send + Sync {
    fn workload_id(&self) -> &'static str;
    fn start(&self) -> Result<Box<dyn ForegroundSession>>;
}

#[derive(Debug, Default)]
pub struct IdleQd1Workload;

impl ForegroundWorkload for IdleQd1Workload {
    fn workload_id(&self) -> &'static str {
        "idle_qd1_v1"
    }

    fn start(&self) -> Result<Box<dyn ForegroundSession>> {
        Ok(Box::new(IdleSession))
    }
}

#[derive(Debug)]
struct IdleSession;

impl ForegroundSession for IdleSession {
    fn finish(self: Box<Self>) -> Result<ForegroundReceipt> {
        Ok(ForegroundReceipt {
            workload: "idle_qd1_v1",
            elapsed_ns: 0,
            operations: 0,
            errors: 0,
            deadline_misses: 0,
            latency_ns: Vec::new(),
            correctness_digest: Digest::blake3(b"cognivium:hdd-foreground:idle:v1"),
            result_rows: 0,
            source_calls: 0,
            source_bytes: 0,
            pages: 0,
            extents: 0,
            first_commit_seq: None,
            last_commit_seq: None,
        })
    }
}

#[derive(Debug, Clone)]
pub struct VerifiedQuery {
    request: QueryRequest,
    expected_digest: Digest,
}

impl VerifiedQuery {
    pub fn capture(database: &Database, tenant: &str, request: QueryRequest) -> Result<Self> {
        let response = database.query(tenant, &request)?;
        Ok(Self {
            request,
            expected_digest: query_correctness_digest(&response)?,
        })
    }

    pub fn from_expected(request: QueryRequest, expected_digest: Digest) -> Result<Self> {
        validate_digest(&expected_digest)?;
        Ok(Self {
            request,
            expected_digest,
        })
    }

    pub fn expected_digest(&self) -> &Digest {
        &self.expected_digest
    }
}

#[derive(Debug)]
pub struct QueryReadWorkload {
    database: Arc<Database>,
    tenant: String,
    queries: Arc<[VerifiedQuery]>,
    maximum_operations: u64,
}

impl QueryReadWorkload {
    pub fn new(
        database: Arc<Database>,
        tenant: impl Into<String>,
        queries: Vec<VerifiedQuery>,
        maximum_operations: u64,
    ) -> Result<Self> {
        let tenant = tenant.into();
        if tenant.trim().is_empty()
            || queries.is_empty()
            || queries.len() > MAX_QUERY_SET
            || maximum_operations == 0
            || maximum_operations > MAX_OPERATIONS
        {
            return Err(invalid("query workload shape is outside hard bounds"));
        }
        for query in &queries {
            validate_digest(&query.expected_digest)?;
            if query.request.deadline_ms == 0 || query.request.deadline_ms > 30_000 {
                return Err(invalid("query workload deadline is outside hard bounds"));
            }
        }
        Ok(Self {
            database,
            tenant,
            queries: queries.into(),
            maximum_operations,
        })
    }
}

impl ForegroundWorkload for QueryReadWorkload {
    fn workload_id(&self) -> &'static str {
        "foreground_query_read_v1"
    }

    fn start(&self) -> Result<Box<dyn ForegroundSession>> {
        let database = Arc::clone(&self.database);
        let tenant = self.tenant.clone();
        let queries = Arc::clone(&self.queries);
        let maximum_operations = self.maximum_operations;
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let handle = thread::Builder::new()
            .name("cognivium-hdd-query".into())
            .spawn(move || {
                ready_tx
                    .send(())
                    .map_err(|_| invalid("query workload ready barrier was abandoned"))?;
                run_query_worker(
                    &database,
                    &tenant,
                    &queries,
                    maximum_operations,
                    &worker_stop,
                )
            })?;
        ready_rx
            .recv()
            .map_err(|_| invalid("query workload failed before its ready barrier"))?;
        Ok(Box::new(ThreadSession {
            stop,
            handle: Some(handle),
        }))
    }
}

#[derive(Debug)]
struct ThreadSession {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<Result<ForegroundReceipt>>>,
}

impl ForegroundSession for ThreadSession {
    fn finish(mut self: Box<Self>) -> Result<ForegroundReceipt> {
        self.stop.store(true, Ordering::Release);
        join_worker(self.handle.take())
    }
}

impl Drop for ThreadSession {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn run_query_worker(
    database: &Database,
    tenant: &str,
    queries: &[VerifiedQuery],
    maximum_operations: u64,
    stop: &AtomicBool,
) -> Result<ForegroundReceipt> {
    let started = Instant::now();
    let mut receipt = ForegroundAccumulator::new(maximum_operations)?;
    let mut query_index = 0_usize;
    while !stop.load(Ordering::Acquire) {
        if receipt.operations == maximum_operations {
            return Err(invalid(
                "query workload exceeded its operation receipt bound",
            ));
        }
        let query = &queries[query_index];
        let operation_started = Instant::now();
        let response = match database.query(tenant, &query.request) {
            Ok(response) => response,
            Err(Error::DeadlineExceeded) => {
                receipt.deadline_misses += 1;
                receipt.errors += 1;
                return Err(Error::DeadlineExceeded);
            }
            Err(error) => {
                receipt.errors += 1;
                return Err(error);
            }
        };
        let latency = elapsed_ns(operation_started).max(1);
        let actual_digest = query_correctness_digest(&response)?;
        if actual_digest != query.expected_digest {
            receipt.errors += 1;
            return Err(Error::Corruption {
                offset: receipt.operations,
                reason: "foreground query result differs from its oracle".into(),
            });
        }
        receipt.record(query_index, latency, &actual_digest, &response)?;
        query_index = (query_index + 1) % queries.len();
    }
    receipt.finish(elapsed_ns(started))
}

#[derive(Debug)]
struct ForegroundAccumulator {
    operations: u64,
    errors: u64,
    deadline_misses: u64,
    latency_ns: Vec<u64>,
    digest: blake3::Hasher,
    result_rows: u64,
    source_calls: u64,
    source_bytes: u64,
    pages: u64,
    extents: u64,
}

impl ForegroundAccumulator {
    fn new(maximum_operations: u64) -> Result<Self> {
        let capacity = usize::try_from(maximum_operations)
            .map_err(|_| invalid("query workload operation bound exceeds this platform"))?;
        let mut digest = blake3::Hasher::new();
        digest.update(b"cognivium:hdd-foreground-query:v1\0");
        Ok(Self {
            operations: 0,
            errors: 0,
            deadline_misses: 0,
            latency_ns: Vec::with_capacity(capacity.min(4096)),
            digest,
            result_rows: 0,
            source_calls: 0,
            source_bytes: 0,
            pages: 0,
            extents: 0,
        })
    }

    fn record(
        &mut self,
        query_index: usize,
        latency_ns: u64,
        digest: &Digest,
        response: &QueryResponse,
    ) -> Result<()> {
        self.operations = self
            .operations
            .checked_add(1)
            .ok_or_else(|| invalid("query workload operation count overflows"))?;
        self.latency_ns.push(latency_ns);
        self.digest.update(&(query_index as u64).to_le_bytes());
        self.digest.update(digest.value.as_bytes());
        self.result_rows = add_usize(self.result_rows, response.rows.len(), "query result rows")?;
        if let Some(trace) = &response.plan.storage_typed_scan {
            self.pages = self
                .pages
                .checked_add(trace.pages)
                .ok_or_else(|| invalid("query workload page count overflows"))?;
            self.extents = self
                .extents
                .checked_add(trace.authority_payload_read_extents)
                .ok_or_else(|| invalid("query workload extent count overflows"))?;
            for source in [
                &trace.candidate_source,
                &trace.authority_source,
                &trace.closure_source,
            ] {
                self.source_calls = self
                    .source_calls
                    .checked_add(source.source_calls)
                    .ok_or_else(|| invalid("query workload source calls overflow"))?;
                self.source_bytes = self
                    .source_bytes
                    .checked_add(source.source_completed_bytes)
                    .ok_or_else(|| invalid("query workload source bytes overflow"))?;
            }
        }
        Ok(())
    }

    fn finish(self, elapsed_ns: u64) -> Result<ForegroundReceipt> {
        if self.operations == 0 || self.latency_ns.len() as u64 != self.operations {
            return Err(invalid(
                "query workload made no complete foreground progress",
            ));
        }
        Ok(ForegroundReceipt {
            workload: "foreground_query_read_v1",
            elapsed_ns: elapsed_ns.max(1),
            operations: self.operations,
            errors: self.errors,
            deadline_misses: self.deadline_misses,
            latency_ns: self.latency_ns,
            correctness_digest: Digest::from_blake3_bytes(*self.digest.finalize().as_bytes()),
            result_rows: self.result_rows,
            source_calls: self.source_calls,
            source_bytes: self.source_bytes,
            pages: self.pages,
            extents: self.extents,
            first_commit_seq: None,
            last_commit_seq: None,
        })
    }
}

#[derive(Debug, Clone)]
pub struct CheckpointWriteConfig {
    pub data_dir: std::path::PathBuf,
    pub tenant: String,
    pub idempotency_prefix: String,
    pub payload_bytes: usize,
    pub maximum_operations: u64,
}

impl CheckpointWriteConfig {
    fn validate(&self) -> Result<()> {
        if !self.data_dir.is_absolute()
            || self.tenant.trim().is_empty()
            || self.idempotency_prefix.is_empty()
            || self.idempotency_prefix.len() > 96
            || self.payload_bytes == 0
            || self.payload_bytes > 1024 * 1024
            || self.maximum_operations == 0
            || self.maximum_operations > MAX_OPERATIONS
        {
            return Err(invalid("checkpoint workload shape is outside hard bounds"));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct CheckpointWriteWorkload {
    config: CheckpointWriteConfig,
    session_sequence: AtomicU64,
}

impl CheckpointWriteWorkload {
    pub fn new(config: CheckpointWriteConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            session_sequence: AtomicU64::new(0),
        })
    }
}

impl ForegroundWorkload for CheckpointWriteWorkload {
    fn workload_id(&self) -> &'static str {
        "checkpoint_write_v1"
    }

    fn start(&self) -> Result<Box<dyn ForegroundSession>> {
        let session = self
            .session_sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| invalid("checkpoint workload session sequence overflows"))?
            + 1;
        let mut config = self.config.clone();
        config.idempotency_prefix = format!("{}-{session:020}", config.idempotency_prefix);
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let handle = thread::Builder::new()
            .name("cognivium-hdd-checkpoint".into())
            .spawn(move || run_checkpoint_worker(config, &worker_stop, ready_tx))?;
        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Box::new(ThreadSession {
                stop,
                handle: Some(handle),
            })),
            Ok(Err(message)) => {
                let result = handle.join().map_err(|_| Error::CodedConflict {
                    code: "HDD_FOREGROUND_PANIC".into(),
                    message: "checkpoint workload worker panicked during startup".into(),
                })?;
                match result {
                    Err(error) => Err(error),
                    Ok(_) => Err(invalid(&message)),
                }
            }
            Err(_) => match handle.join() {
                Ok(Err(error)) => Err(error),
                Ok(Ok(_)) => Err(invalid("checkpoint workload omitted its ready barrier")),
                Err(_) => Err(Error::CodedConflict {
                    code: "HDD_FOREGROUND_PANIC".into(),
                    message: "checkpoint workload worker panicked during startup".into(),
                }),
            },
        }
    }
}

fn run_checkpoint_worker(
    config: CheckpointWriteConfig,
    stop: &AtomicBool,
    ready: mpsc::SyncSender<std::result::Result<(), String>>,
) -> Result<ForegroundReceipt> {
    let database = match Database::open(DatabaseConfig::new(&config.data_dir)) {
        Ok(database) => database,
        Err(error) => {
            let _ = ready.send(Err(error.to_string()));
            return Err(error);
        }
    };
    let initial = database.verify()?;
    ready
        .send(Ok(()))
        .map_err(|_| invalid("checkpoint workload ready barrier was abandoned"))?;
    let started = Instant::now();
    let mut latency_ns = Vec::with_capacity(
        usize::try_from(config.maximum_operations)
            .unwrap_or(usize::MAX)
            .min(4096),
    );
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium:hdd-checkpoint-write:v1\0");
    digest.update(&initial.commit_seq.to_le_bytes());
    let mut operations = 0_u64;
    let mut first_commit_seq = None;
    let mut last_commit_seq = None;
    while !stop.load(Ordering::Acquire) {
        if operations == config.maximum_operations {
            return Err(invalid(
                "checkpoint workload exceeded its operation receipt bound",
            ));
        }
        let ordinal = operations
            .checked_add(1)
            .ok_or_else(|| invalid("checkpoint workload ordinal overflows"))?;
        let operation_started = Instant::now();
        let ingest = database.ingest(
            &config.tenant,
            &format!("{}-{ordinal:012}", config.idempotency_prefix),
            checkpoint_observation(ordinal, config.payload_bytes)?,
        )?;
        if ingest.idempotent_replay || ingest.commit_seq <= initial.commit_seq {
            return Err(Error::Corruption {
                offset: ingest.commit_seq,
                reason: "checkpoint workload write did not advance a fresh transaction".into(),
            });
        }
        let checkpoint = database.checkpoint()?;
        if checkpoint.commit_seq != ingest.commit_seq || checkpoint.manifest_digest.is_empty() {
            return Err(Error::Corruption {
                offset: ingest.commit_seq,
                reason: "checkpoint receipt disagrees with the committed transaction".into(),
            });
        }
        let latency = elapsed_ns(operation_started).max(1);
        latency_ns.push(latency);
        operations += 1;
        first_commit_seq.get_or_insert(ingest.commit_seq);
        last_commit_seq = Some(ingest.commit_seq);
        digest.update(&ordinal.to_le_bytes());
        digest.update(&ingest.commit_seq.to_le_bytes());
        digest.update(&(checkpoint.manifest_digest.len() as u64).to_le_bytes());
        digest.update(checkpoint.manifest_digest.as_bytes());
        digest.update(&checkpoint.retention_anchor.to_le_bytes());
        digest.update(&checkpoint.recovery_pack_bytes.to_le_bytes());
    }
    if operations == 0 {
        return Err(invalid(
            "checkpoint workload made no complete foreground progress",
        ));
    }
    let expected_last = initial
        .commit_seq
        .checked_add(operations)
        .ok_or_else(|| invalid("checkpoint workload final head overflows"))?;
    if last_commit_seq != Some(expected_last) {
        return Err(Error::Corruption {
            offset: expected_last,
            reason: "checkpoint workload commit sequence is not contiguous".into(),
        });
    }
    let verified = database.verify()?;
    if verified.commit_seq != expected_last {
        return Err(Error::Corruption {
            offset: verified.commit_seq,
            reason: "checkpoint workload live verification head differs".into(),
        });
    }
    drop(database);
    let reopened = Database::open(DatabaseConfig::new(&config.data_dir))?;
    let reopened_verified = reopened.verify()?;
    if reopened_verified.commit_seq != expected_last {
        return Err(Error::Corruption {
            offset: reopened_verified.commit_seq,
            reason: "checkpoint workload reopened verification head differs".into(),
        });
    }
    digest.update(&verified.commit_seq.to_le_bytes());
    digest.update(&reopened_verified.commit_seq.to_le_bytes());
    Ok(ForegroundReceipt {
        workload: "checkpoint_write_v1",
        elapsed_ns: elapsed_ns(started).max(1),
        operations,
        errors: 0,
        deadline_misses: 0,
        latency_ns,
        correctness_digest: Digest::from_blake3_bytes(*digest.finalize().as_bytes()),
        result_rows: 0,
        source_calls: 0,
        source_bytes: 0,
        pages: 0,
        extents: 0,
        first_commit_seq,
        last_commit_seq,
    })
}

fn checkpoint_observation(ordinal: u64, payload_bytes: usize) -> Result<ObservationInput> {
    let payload = "x".repeat(payload_bytes);
    Ok(ObservationInput {
        subject: format!("hdd-checkpoint-entity-{ordinal:012}"),
        predicate: "contains-payload".into(),
        object: TypedValue::String(payload.clone()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.0,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:cognivium:hdd-checkpoint:{ordinal}"),
            content_hash: Digest::blake3(payload.as_bytes()).value,
            locator: format!("record:{ordinal}"),
            trust: 1.0,
        },
        text: payload,
        embedding: Vec::new(),
        context_hash: None,
        attributes: std::collections::BTreeMap::new(),
    })
}

pub fn query_correctness_digest(response: &QueryResponse) -> Result<Digest> {
    let rows = serde_json::to_vec(&response.rows)?;
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium:hdd-query-result:v1\0");
    digest.update(&response.snapshot_seq.to_le_bytes());
    digest.update(&response.valid_time.to_le_bytes());
    digest.update(&(response.rows.len() as u64).to_le_bytes());
    digest.update(&(rows.len() as u64).to_le_bytes());
    digest.update(&rows);
    Ok(Digest::from_blake3_bytes(*digest.finalize().as_bytes()))
}

fn join_worker(handle: Option<JoinHandle<Result<ForegroundReceipt>>>) -> Result<ForegroundReceipt> {
    handle
        .ok_or_else(|| invalid("foreground workload session was already finished"))?
        .join()
        .map_err(|_| Error::CodedConflict {
            code: "HDD_FOREGROUND_PANIC".into(),
            message: "foreground workload worker panicked".into(),
        })?
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn add_usize(value: u64, increment: usize, field: &str) -> Result<u64> {
    value
        .checked_add(
            u64::try_from(increment)
                .map_err(|_| invalid(&format!("{field} exceeds this platform")))?,
        )
        .ok_or_else(|| invalid(&format!("{field} overflows")))
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest.value.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(invalid("query workload digest is invalid"));
    }
    Ok(())
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::DatabaseConfig;
    use crate::model::{EvidenceInput, ObservationInput, TypedValue};
    use std::collections::BTreeMap;
    use std::time::Duration;

    #[test]
    fn idle_receipt_is_canonical_and_empty() {
        let receipt = IdleQd1Workload.start().unwrap().finish().unwrap();
        assert_eq!(receipt.operations, 0);
        assert_eq!(receipt.elapsed_ns, 0);
        assert_eq!(receipt.correctness_digest.algorithm, "blake3");
    }

    #[test]
    fn query_worker_uses_real_database_path_and_checks_oracle() {
        let directory = tempfile::tempdir().unwrap();
        let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
        for ordinal in 0..32 {
            database
                .ingest(
                    "tenant-a",
                    &format!("fixture-{ordinal}"),
                    observation(ordinal),
                )
                .unwrap();
        }
        database.checkpoint().unwrap();
        let request = QueryRequest {
            cypher: "MATCH (c:Claim) WHERE c.status = 'verified' RETURN c.id, c.subject LIMIT 32"
                .into(),
            parameters: BTreeMap::new(),
            valid_time: Some(1),
            max_rows: 32,
            max_scan_rows: 10_000,
            max_join_build_rows: 1_000,
            max_path_frontier: 1_000,
            max_expanded_edges: 10_000,
            max_sort_rows: 1_000,
            deadline_ms: 5_000,
            consistency: "strict".into(),
        };
        let query = VerifiedQuery::capture(&database, "tenant-a", request).unwrap();
        let workload = QueryReadWorkload::new(database, "tenant-a", vec![query], 10_000).unwrap();
        let session = workload.start().unwrap();
        thread::sleep(Duration::from_millis(10));
        let receipt = session.finish().unwrap();
        assert!(receipt.operations > 0);
        assert_eq!(receipt.operations as usize, receipt.latency_ns.len());
        assert_eq!(receipt.errors, 0);
        assert!(receipt.result_rows >= 32);
    }

    #[test]
    fn wrong_query_oracle_fails_closed() {
        let directory = tempfile::tempdir().unwrap();
        let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
        database
            .ingest("tenant-a", "fixture", observation(1))
            .unwrap();
        let request = QueryRequest {
            cypher: "MATCH (c:Claim) RETURN c LIMIT 1".into(),
            parameters: BTreeMap::new(),
            valid_time: Some(1),
            max_rows: 1,
            max_scan_rows: 100,
            max_join_build_rows: 100,
            max_path_frontier: 100,
            max_expanded_edges: 100,
            max_sort_rows: 100,
            deadline_ms: 5_000,
            consistency: "strict".into(),
        };
        let query = VerifiedQuery::from_expected(request, Digest::blake3(b"wrong")).unwrap();
        let workload = QueryReadWorkload::new(database, "tenant-a", vec![query], 100).unwrap();
        let session = workload.start().unwrap();
        thread::sleep(Duration::from_millis(10));
        assert!(matches!(
            session.finish(),
            Err(Error::Corruption { reason, .. }) if reason.contains("oracle")
        ));
    }

    #[test]
    fn checkpoint_worker_commits_checkpoints_and_reopens_cleanly() {
        let directory = tempfile::tempdir().unwrap();
        let workload = CheckpointWriteWorkload::new(CheckpointWriteConfig {
            data_dir: directory.path().to_path_buf(),
            tenant: "tenant-checkpoint".into(),
            idempotency_prefix: "hdd-checkpoint".into(),
            payload_bytes: 512,
            maximum_operations: 100,
        })
        .unwrap();
        let session = workload.start().unwrap();
        thread::sleep(Duration::from_millis(30));
        let receipt = session.finish().unwrap();
        assert!(receipt.operations > 0);
        assert_eq!(receipt.operations as usize, receipt.latency_ns.len());
        assert_eq!(receipt.first_commit_seq, Some(1));
        assert_eq!(receipt.last_commit_seq, Some(receipt.operations));
        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert_eq!(reopened.verify().unwrap().commit_seq, receipt.operations);
        drop(reopened);

        let second_session = workload.start().unwrap();
        thread::sleep(Duration::from_millis(30));
        let second = second_session.finish().unwrap();
        assert!(second.operations > 0);
        assert_eq!(second.first_commit_seq, Some(receipt.operations + 1));
        assert_eq!(
            second.last_commit_seq,
            Some(receipt.operations + second.operations)
        );
    }

    fn observation(ordinal: u64) -> ObservationInput {
        ObservationInput {
            subject: format!("entity-{ordinal:04}"),
            predicate: "has-state".into(),
            object: TypedValue::String(format!("state-{ordinal:04}")),
            valid_from: 0,
            valid_to: None,
            confidence: 1.0,
            evidence: EvidenceInput {
                artifact_id: None,
                artifact_uri: format!("urn:hdd-fixture:{ordinal}"),
                content_hash: format!("sha256:{ordinal:064x}"),
                locator: format!("record:{ordinal}"),
                trust: 1.0,
            },
            text: format!("deterministic HDD query payload {ordinal:04}"),
            embedding: vec![ordinal as f32, 1.0],
            context_hash: None,
            attributes: BTreeMap::new(),
        }
    }
}
