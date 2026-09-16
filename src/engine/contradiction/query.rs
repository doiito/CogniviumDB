use super::*;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_storage_api::{IdRangePageRequest, PointBatchOptions, StorageReadReceipt};

const MAX_PAGE_ROWS: usize = 256;
const MAX_PAGE_BYTES: usize = 16 * 1024 * 1024;
const MAX_DEADLINE_MS: u64 = 30_000;
const POINT_BATCH_ROWS: usize = 16;

impl Database {
    pub fn contradiction_relation(
        &self,
        tenant: &str,
        relation_id: &str,
        snapshot: Option<u64>,
    ) -> Result<ContradictionRelation> {
        validate_lookup_identity(tenant, relation_id)?;
        let (head, requested, reader) = self.contradiction_snapshot(snapshot)?;
        let row = reader
            .get_row(&format::relation_key(tenant, relation_id))
            .map_err(storage_error)?
            .ok_or(Error::NotFound)?;
        let relation = format::decode_relation(&row, tenant, relation_id)?;
        if relation.system_from > requested || requested > head {
            return Err(corrupt_message(
                "contradiction relation escaped its requested snapshot",
            ));
        }
        Ok(relation)
    }

    pub fn contradictions_for_claim(
        &self,
        tenant: &str,
        request: &ContradictionPageRequest,
    ) -> Result<ContradictionPage> {
        validate_page_request(tenant, request, &self.config.storage)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let (head, snapshot_seq, reader) = self.contradiction_snapshot(request.snapshot_seq)?;
        let (lower, upper) = format::endpoint_range(tenant, &request.claim_id);
        let after = request
            .after
            .as_ref()
            .map(|value| ResourceId::parse(value.clone()).map_err(integration_corruption))
            .transpose()?;
        if after
            .as_ref()
            .is_some_and(|value| value < &lower || value >= &upper)
        {
            return Err(Error::InvalidInput(
                "contradiction continuation is outside the Claim endpoint range".into(),
            ));
        }
        let slots = request
            .max_rows
            .checked_mul(
                std::mem::size_of::<format::EndpointEntry>()
                    + std::mem::size_of::<ContradictionRelation>()
                    + 2 * std::mem::size_of::<ResourceId>(),
            )
            .and_then(|bytes| bytes.checked_add(request.max_materialized_bytes))
            .ok_or_else(|| query_limit("contradiction query memory plan overflow"))?;
        let _memory = self
            .resource_governor
            .retained_memory()
            .reserve(slots)
            .map_err(|error| Error::Backpressure {
                code: "CONTRADICTION_QUERY_MEMORY".into(),
                message: error.message,
            })?;
        let observer = ReadOperationObserver::new();
        let endpoint_page = reader
            .scan_id_range_page(&IdRangePageRequest {
                lower_inclusive: lower,
                upper_exclusive: upper,
                after,
                max_rows: request.max_rows,
                max_materialized_bytes: request.max_materialized_bytes,
                deadline: Some(deadline),
                observer: Some(observer.clone()),
            })
            .map_err(query_storage_error)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(endpoint_page.rows.len())
            .map_err(|_| query_limit("contradiction endpoint result allocation failed"))?;
        for row in &endpoint_page.rows {
            deadline.check().map_err(query_storage_error)?;
            let entry = format::decode_endpoint(row)?;
            if entry.tenant_id != tenant || entry.claim_id != request.claim_id {
                return Err(corrupt_message(
                    "contradiction endpoint escaped its tenant or Claim range",
                ));
            }
            entries.push(entry);
        }
        let unique = entries
            .iter()
            .map(|entry| entry.relation_id.as_str())
            .collect::<BTreeSet<_>>();
        if unique.len() != entries.len() {
            return Err(corrupt_message(
                "contradiction endpoint page contains a duplicate relation",
            ));
        }

        let mut relations = Vec::new();
        relations
            .try_reserve_exact(entries.len())
            .map_err(|_| query_limit("contradiction relation result allocation failed"))?;
        let mut materialized = endpoint_page.rows.iter().try_fold(0_usize, |total, row| {
            total
                .checked_add(row.payload.len())
                .ok_or_else(|| query_limit("contradiction query materialized bytes overflow"))
        })?;
        for batch in entries.chunks(POINT_BATCH_ROWS) {
            deadline.check().map_err(query_storage_error)?;
            let keys = batch
                .iter()
                .map(|entry| format::relation_key(tenant, &entry.relation_id))
                .collect::<Vec<_>>();
            let rows = reader
                .get_rows_with_options(
                    &keys,
                    PointBatchOptions {
                        deadline: Some(deadline),
                        observer: Some(observer.clone()),
                    },
                )
                .map_err(query_storage_error)?;
            for (entry, row) in batch.iter().zip(rows) {
                let row = row.ok_or_else(|| {
                    corrupt_message("contradiction endpoint relation target is missing")
                })?;
                materialized = materialized.checked_add(row.payload.len()).ok_or_else(|| {
                    query_limit("contradiction query materialized bytes overflow")
                })?;
                if materialized > request.max_materialized_bytes {
                    return Err(query_limit(
                        "contradiction query exceeds its materialized byte limit",
                    ));
                }
                let relation = format::decode_relation(&row, tenant, &entry.relation_id)?;
                if relation.system_from != entry.relation_system_from
                    || (relation.left_claim_id != request.claim_id
                        && relation.right_claim_id != request.claim_id)
                    || relation.system_from > snapshot_seq
                {
                    return Err(corrupt_message(
                        "contradiction endpoint disagrees with its relation",
                    ));
                }
                if request.include_resolved || relation.status == ContradictionStatus::Open {
                    relations.push(relation);
                }
            }
        }
        let mut read: StorageReadReceipt = endpoint_page.read;
        read.operation = observer.receipt();
        debug_assert!(snapshot_seq <= head);
        Ok(ContradictionPage {
            snapshot_seq,
            relations,
            next_after: endpoint_page
                .next_after
                .map(|value| value.as_str().to_owned()),
            read,
        })
    }

    fn contradiction_snapshot(
        &self,
        requested: Option<u64>,
    ) -> Result<(u64, u64, Box<dyn cognivium_storage_api::SnapshotReader>)> {
        let _commit_guard = self.lock_consistent_read()?;
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        if self.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "contradiction authority requires recovery".into(),
            ));
        }
        let requested = requested.unwrap_or(head);
        if requested > head {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        let reader = self
            .storage
            .snapshot(CommitSeq(requested))
            .map_err(storage_error)?;
        Ok((head, requested, reader))
    }
}

fn validate_lookup_identity(tenant: &str, relation_id: &str) -> Result<()> {
    if tenant.trim().is_empty()
        || relation_id.trim().is_empty()
        || relation_id.len() > 128
        || !relation_id.starts_with("contradiction:")
    {
        Err(Error::InvalidInput(
            "tenant or contradiction relation ID is invalid".into(),
        ))
    } else {
        Ok(())
    }
}

fn validate_page_request(
    tenant: &str,
    request: &ContradictionPageRequest,
    storage: &LocalStorageConfig,
) -> Result<()> {
    if tenant.trim().is_empty()
        || request.claim_id.trim().is_empty()
        || request.claim_id.len() > 4_096
        || request.max_rows == 0
        || request.max_rows > MAX_PAGE_ROWS
        || request.max_rows > storage.max_range_page_rows
        || request.max_materialized_bytes == 0
        || request.max_materialized_bytes > MAX_PAGE_BYTES
        || request.max_materialized_bytes > storage.max_range_page_materialized_bytes
        || request.deadline_ms == 0
        || request.deadline_ms > MAX_DEADLINE_MS
    {
        Err(Error::InvalidInput(
            "contradiction query bounds are invalid".into(),
        ))
    } else {
        Ok(())
    }
}

fn query_limit(message: &str) -> Error {
    Error::Backpressure {
        code: "CONTRADICTION_QUERY_LIMIT".into(),
        message: message.into(),
    }
}

fn query_storage_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.code.contains("LIMIT") {
        query_limit(&error.message)
    } else {
        storage_error(error)
    }
}
