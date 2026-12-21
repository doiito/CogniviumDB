use super::*;
use cognivium_storage_api::PointBatchOptions;
use serde::{Deserialize, Serialize};

const TYPE: &str = "cognivium.knowledge-batch.receipt.v1";
fn read_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        storage_error(error)
    }
}
#[derive(Debug, Serialize)]
pub struct ObservationBatchReceiptRead {
    pub snapshot_seq: u64,
    pub receipt: Option<ObservationBatchReceipt>,
    pub context: Option<ObservationBatchContext>,
    #[serde(skip)]
    _memory: Vec<QueryResultLease>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    version: u16,
    item_count: usize,
    resource_count: usize,
    context: ObservationBatchContext,
    context_digest: String,
    receipt: ObservationBatchReceipt,
}
pub(super) fn key_digest(tenant: &str, key: &str) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.knowledge-batch.key.v1\0");
    for value in [tenant, key] {
        hash.update(&(value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    hash.finalize().to_hex().to_string()
}
fn physical_key(tenant: &str, key: &str) -> ResourceId {
    ResourceId::parse(format!(
        "system:knowledge-batch:1:{}",
        key_digest(tenant, key)
    ))
    .expect("fixed internal key")
}
pub(in crate::engine) fn receipt_mutation(p: &ObservationBatchPublication) -> Result<Mutation> {
    let receipt = &p.receipt;
    let context = ObservationBatchContext {
        binding: p.binding.clone(),
        actor: p.actor.clone(),
        reason: p.reason.clone(),
    };
    let context_digest = preparation::context_digest(&context, Deadline::unbounded())?;
    let stored = Stored {
        version: 1,
        item_count: receipt.items.len(),
        resource_count: receipt.resources.len(),
        context,
        context_digest,
        receipt: receipt.clone(),
    };
    Ok(Mutation {
        resource_id: physical_key(&receipt.tenant_id, &receipt.batch_key),
        type_url: TYPE.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: serde_json::to_vec(&stored)?,
    })
}
impl Database {
    pub(super) fn read_batch_receipt_locked(
        &self,
        tenant: &str,
        key: &str,
        deadline: Deadline,
    ) -> Result<ObservationBatchReceiptRead> {
        check(deadline)?;
        let (head, snapshot) = self
            .storage
            .head_snapshot_before(deadline)
            .map_err(read_error)?;
        let id = physical_key(tenant, key);
        let mut rows = snapshot
            .get_rows_with_options(
                std::slice::from_ref(&id),
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(read_error)?;
        if rows.len() != 1 {
            return Err(corrupt_message("batch receipt point read lost its slot"));
        }
        let row = rows.pop().unwrap();
        if let Some(row) = row {
            if row.resource_id != id
                || row.type_url != TYPE
                || row.schema_version != 1
                || row.commit_seq.0 == 0
                || row.commit_seq > head
                || row.payload.len() > cognivium_wal::MAX_FRAME_PAYLOAD_BYTES
            {
                return Err(corrupt_message(
                    "batch receipt physical identity is invalid",
                ));
            }
            // The generic application context can contain nested JSON. Use
            // the SDK's existing pre-decode policy instead of assuming that
            // four wire bytes always cover one byte of decoded ownership.
            let memory = self
                .query_result_memory
                .retain_encoded_payload(row.payload.len())?;
            let stored: Stored = serde_json::from_slice(&row.payload)
                .map_err(|_| corrupt_message("batch receipt JSON is invalid"))?;
            let receipt = stored.receipt;
            if stored.version != 1
                || stored.item_count != receipt.items.len()
                || stored.resource_count != receipt.resources.len()
                || receipt.commit_seq != row.commit_seq.0
            {
                return Err(corrupt_message(
                    "batch receipt original counts/sequence differ",
                ));
            }
            let context = stored.context;
            if preparation::context_digest(&context, deadline).map_err(|error| match error {
                Error::DeadlineExceeded => Error::DeadlineExceeded,
                _ => corrupt_message("batch receipt context is invalid"),
            })? != stored.context_digest
            {
                return Err(corrupt_message("batch receipt context digest mismatch"));
            }
            preparation::validate_original_receipt(tenant, key, &receipt, head.0, deadline)?;
            return Ok(ObservationBatchReceiptRead {
                snapshot_seq: head.0,
                receipt: Some(receipt),
                context: Some(context),
                _memory: vec![memory],
            });
        }
        // No receipt is NOT rollback proof while any durable/cache boundary is
        // uncertain. A known persisted receipt above needs no ready index.
        self.wal_health.ensure_healthy().map_err(wal::map_error)?;
        self.storage.ensure_write_healthy().map_err(storage_error)?;
        let wal_head = ingest_receipts::mutex_before(&self.wal, deadline)?.durable_head();
        let state = indexed_candidates::read_before(&self.state, deadline)?;
        if !self.metrics.ready.load(Ordering::Acquire)
            || wal_head != head.0
            || state.commit_seq != head.0
        {
            return Err(recovering());
        }
        check(deadline)?;
        Ok(ObservationBatchReceiptRead {
            snapshot_seq: head.0,
            receipt: None,
            context: None,
            _memory: vec![],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{counts, deadline, request, resources};
    use super::*;
    use serde_json::json;

    #[test]
    fn original_application_context_survives_review_reopen_and_conflicting_scope() {
        let root = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(root.path());
        let db = Database::open(config.clone()).unwrap();
        let mut req = request(ObservationBatchDisposition::ReviewRequired);
        req.binding.insert("project".into(), json!("project-a"));
        req.binding
            .insert("scope".into(), json!({"revision":0,"enabled":false}));
        let expected = ObservationBatchContext {
            binding: req.binding.clone(),
            actor: req.actor.clone(),
            reason: req.reason.clone(),
        };
        let original = db
            .ingest_observations_batch("tenant", "context", req.clone(), deadline(), resources)
            .unwrap();
        db.promote(
            "tenant",
            &original.items[0].external_observation_id,
            "review",
            &PromotionRequest {
                expected_commit_seq: 1,
                reviewer: "human".into(),
                reason: "checked".into(),
            },
        )
        .unwrap();
        drop(db);
        let db = Database::open(config).unwrap();
        let read = db
            .observation_batch_receipt("tenant", "context", deadline())
            .unwrap();
        assert_eq!(read.context.as_ref(), Some(&expected));
        assert_eq!(read.receipt.as_ref().unwrap().commit_seq, 1);
        assert_eq!(
            read.receipt.as_ref().unwrap().items[0].status,
            ObservationStatus::ReviewRequired
        );
        drop(read);
        let mut other = req.clone();
        other.binding.insert("project".into(), json!("project-b"));
        assert!(matches!(
            db.ingest_observations_batch("tenant", "context", other, deadline(), resources),
            Err(Error::Conflict(_))
        ));
        assert!(
            db.ingest_observations_batch("tenant", "context", req, deadline(), resources)
                .unwrap()
                .idempotent_replay
        );
        assert_eq!(counts(&db), (2, 5, 1, 1));
        assert_eq!(
            db.observation_batch_receipt("tenant", "context", deadline())
                .unwrap()
                .context
                .as_ref(),
            Some(&expected)
        );
        let absent = db
            .observation_batch_receipt("tenant", "absent", deadline())
            .unwrap();
        assert!(absent.receipt.is_none() && absent.context.is_none());
    }

    #[test]
    fn corrupted_context_is_not_accepted_as_a_valid_receipt_scope() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
        db.ingest_observations_batch(
            "tenant",
            "context",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            resources,
        )
        .unwrap();
        let key = physical_key("tenant", "context");
        let snapshot = db.storage.snapshot(CommitSeq(1)).unwrap();
        let row = snapshot.get_row(&key).unwrap().unwrap();
        let mut stored: Stored = serde_json::from_slice(&row.payload).unwrap();
        stored
            .context
            .binding
            .insert("target".into(), json!("wrong-target"));
        // Keep valid physical/logical sequence metadata, so the assertion
        // reaches the specific context check rather than an earlier guard.
        stored.receipt.commit_seq = 2;
        for item in &mut stored.receipt.items {
            item.commit_seq = 2;
        }
        let batch = MutationBatch {
            mutations: vec![Mutation {
                resource_id: key,
                type_url: TYPE.into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: serde_json::to_vec(&stored).unwrap(),
            }],
        };
        let prepared = db.storage.prepare(&batch).unwrap();
        db.storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(2),
                    durable_lsn: 2,
                },
            )
            .unwrap();
        let error = db
            .observation_batch_receipt("tenant", "context", deadline())
            .unwrap_err();
        assert!(
            matches!(error, Error::Corruption { ref reason, .. } if reason == "batch receipt context digest mismatch"),
            "{error:?}"
        );
    }

    #[test]
    fn receipt_decode_obeys_the_existing_result_memory_contract_and_releases_admission() {
        let root = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(root.path());
        config.resources.query_result_memory_hard_bytes = 128;
        let db = Database::open(config).unwrap();
        db.ingest_observations_batch(
            "tenant",
            "memory",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            resources,
        )
        .unwrap();
        let before = db.metrics().unwrap().query_result_memory.used;
        let error = db
            .observation_batch_receipt("tenant", "memory", deadline())
            .unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_RESULT_MEMORY"),
            "{error:?}"
        );
        assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
        assert_eq!(counts(&db), (1, 5, 5, 1));
    }
}
