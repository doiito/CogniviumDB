//! Metadata-only point resolution of original ingest idempotency receipts.
use super::indexed_candidates::{candidate_error, read_before};
use super::*;
use serde::{Deserialize, Serialize};

const MAX_KEYS: usize = 64;
const MAX_ID_BYTES: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestReceiptRequest {
    pub keys: Vec<String>,
    pub deadline_ms: u64,
}

/// The original response, NOT the current observation or Claim state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IngestReceipt {
    pub status: ObservationStatus,
    pub external_observation_id: String,
    pub claim_ids: Vec<String>,
    pub commit_seq: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IngestReceiptResponse {
    pub snapshot_seq: u64,
    pub requested_keys: usize,
    pub resolved_receipts: usize,
    pub tenant_identity_checked: bool,
    /// Caller order, duplicates and missing slots are preserved.
    pub receipts: Vec<Option<IngestReceipt>>,
    pub elapsed_micros: u64,
    #[serde(skip)]
    _result_memory: Vec<QueryResultLease>,
}

impl Database {
    pub fn ingest_receipts(
        &self,
        tenant: &str,
        request: &IngestReceiptRequest,
    ) -> Result<IngestReceiptResponse> {
        let started = Instant::now();
        TenantId::parse(tenant).map_err(candidate_error)?;
        if request.keys.is_empty()
            || request.keys.len() > MAX_KEYS
            || !(1..=1000).contains(&request.deadline_ms)
            || request.keys.iter().any(|key| {
                key.is_empty()
                    || key.len() > 512
                    || key.starts_with(observation_quarantine::internal_idempotency_prefix())
            })
        {
            return Err(Error::InvalidInput(
                "ingest receipts require 1..64 keys of 1..512 bytes and deadline 1..1000 ms".into(),
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        // Two bounded IDs, container overhead and temporary tenant/key lookup
        // allocation are admitted BEFORE copying any retained result data.
        let bytes = request.keys.len() * (2 * MAX_ID_BYTES + 1024) + 4096;
        let memory = self.query_result_memory.retain_bytes(bytes)?;
        let _commit_guard = self
            .commit_activity
            .consistent_reads
            .before(&self.commit_lock, deadline)?;
        self.wal_health.ensure_healthy().map_err(wal::map_error)?;
        self.storage.ensure_write_healthy().map_err(storage_error)?;
        let wal_head = mutex_before(&self.wal, deadline)?.durable_head();
        let state = read_before(&self.state, deadline)?;
        if wal_head != state.commit_seq {
            return Err(Error::RecoveryRequired {
                code: "INGEST_RECEIPT_RECOVERY_REQUIRED".into(),
                message: "durable WAL and replayed ingest receipts disagree; reopen required"
                    .into(),
            });
        }
        let snapshot = state.commit_seq;
        let mut receipts = Vec::new();
        receipts
            .try_reserve_exact(request.keys.len())
            .map_err(|_| Error::Backpressure {
                code: "QUERY_RESULT_MEMORY".into(),
                message: "ingest receipt container allocation failed".into(),
            })?;
        for key in &request.keys {
            deadline.check().map_err(candidate_error)?;
            let receipt = state
                .knowledge
                .idempotency
                .get(&(tenant.to_owned(), key.clone()));
            receipts.push(
                receipt
                    .map(|value| {
                        if value.external_observation_id.is_empty()
                            || value.external_observation_id.len() > MAX_ID_BYTES
                            || value.claim_ids.len() > 1
                            || value
                                .claim_ids
                                .iter()
                                .any(|id| id.is_empty() || id.len() > MAX_ID_BYTES)
                            || value.commit_seq == 0
                            || value.commit_seq > snapshot
                        {
                            return Err(Error::Corruption {
                                offset: 0,
                                reason:
                                    "ingest receipt exceeds its durable identity/sequence contract"
                                        .into(),
                            });
                        }
                        Ok(IngestReceipt {
                            status: value.status,
                            external_observation_id: value.external_observation_id.clone(),
                            claim_ids: value.claim_ids.clone(),
                            commit_seq: value.commit_seq,
                        })
                    })
                    .transpose()?,
            );
        }
        deadline.check().map_err(candidate_error)?;
        let resolved = receipts.iter().flatten().count();
        self.metrics.queries.fetch_add(1, Ordering::Relaxed);
        Ok(IngestReceiptResponse {
            snapshot_seq: snapshot,
            requested_keys: request.keys.len(),
            resolved_receipts: resolved,
            tenant_identity_checked: true,
            receipts,
            elapsed_micros: started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
            _result_memory: vec![memory],
        })
    }
}

pub(super) fn mutex_before<T>(
    lock: &Mutex<T>,
    deadline: Deadline,
) -> Result<std::sync::MutexGuard<'_, T>> {
    mutex_before_observed(lock, deadline, || {})
}

pub(super) fn mutex_before_observed<T>(
    lock: &Mutex<T>,
    deadline: Deadline,
    mut contended: impl FnMut(),
) -> Result<std::sync::MutexGuard<'_, T>> {
    loop {
        deadline.check().map_err(candidate_error)?;
        match lock.try_lock() {
            Ok(guard) => return Ok(guard),
            Err(std::sync::TryLockError::Poisoned(error)) => return Err(lock_error(error)),
            Err(std::sync::TryLockError::WouldBlock) => {
                contended();
                std::thread::sleep(Duration::from_millis(1))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> IngestReceiptRequest {
        IngestReceiptRequest {
            keys: vec!["missing".into()],
            deadline_ms: 1,
        }
    }

    #[test]
    fn commit_wal_and_state_waits_share_the_deadline_and_release_memory() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
        let initial = db.metrics().unwrap().query_result_memory.used;
        let commit = db.commit_lock.lock().unwrap();
        assert!(matches!(
            db.ingest_receipts("tenant-a", &request()),
            Err(Error::DeadlineExceeded)
        ));
        drop(commit);
        let wal = db.wal.lock().unwrap();
        assert!(matches!(
            db.ingest_receipts("tenant-a", &request()),
            Err(Error::DeadlineExceeded)
        ));
        drop(wal);
        let state = db.state.write().unwrap();
        assert!(matches!(
            db.ingest_receipts("tenant-a", &request()),
            Err(Error::DeadlineExceeded)
        ));
        drop(state);
        assert_eq!(db.metrics().unwrap().query_result_memory.used, initial);
        assert_eq!(
            db.ingest_receipts(
                "tenant-a",
                &IngestReceiptRequest {
                    deadline_ms: 1000,
                    ..request()
                }
            )
            .unwrap()
            .receipts,
            [None]
        );
    }

    #[test]
    fn derived_not_ready_does_not_hide_receipts_but_wal_state_gap_does() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
        let request = IngestReceiptRequest {
            deadline_ms: 1000,
            ..request()
        };
        db.metrics.ready.store(false, Ordering::Release);
        assert_eq!(
            db.ingest_receipts("tenant-a", &request)
                .unwrap()
                .snapshot_seq,
            0
        );
        db.state.write().unwrap().commit_seq = 1;
        assert!(matches!(
            db.ingest_receipts("tenant-a", &request),
            Err(Error::RecoveryRequired { .. })
        ));
        db.state.write().unwrap().commit_seq = 0;
        db.metrics.ready.store(true, Ordering::Release);
    }

    #[test]
    fn oversized_durable_receipt_is_rejected_and_memory_released() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
        db.state.write().unwrap().knowledge.idempotency.insert(
            ("tenant-a".into(), "missing".into()),
            IngestResponse {
                status: ObservationStatus::Committed,
                external_observation_id: "x".repeat(MAX_ID_BYTES + 1),
                claim_ids: vec![],
                commit_seq: 1,
                violations: vec![],
                trace_id: "fixture".into(),
                idempotent_replay: false,
            },
        );
        let initial = db.metrics().unwrap().query_result_memory.used;
        assert!(matches!(
            db.ingest_receipts(
                "tenant-a",
                &IngestReceiptRequest {
                    deadline_ms: 1000,
                    ..request()
                }
            ),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(db.metrics().unwrap().query_result_memory.used, initial);
    }
}
