use super::*;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_storage_api::{
    IdRangePageRequest, PointBatchOptions, SnapshotReader, StorageReadReceipt,
};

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
        let snapshot = {
            let _commit_guard = self.lock_consistent_read()?;
            let state = self.state.read().map_err(lock_error)?;
            capture_contradiction_snapshot(&self.storage, &state, tenant, snapshot)?
        };
        read_contradiction_relation(snapshot, tenant, relation_id)
    }

    pub fn contradictions_for_claim(
        &self,
        tenant: &str,
        request: &ContradictionPageRequest,
    ) -> Result<ContradictionPage> {
        let started = Instant::now();
        let plan = prepare_contradiction_page(
            &self.config.storage,
            self.resource_governor.retained_memory(),
            tenant,
            request,
            started,
        )?;
        let snapshot = {
            let _commit_guard = self.lock_consistent_read()?;
            let state = self.state.read().map_err(lock_error)?;
            capture_contradiction_snapshot(&self.storage, &state, tenant, request.snapshot_seq)?
        };
        plan.scan(snapshot)
    }
}

pub(in crate::engine) struct CapturedContradictionSnapshot {
    head: u64,
    requested: u64,
    reader: Box<dyn SnapshotReader>,
}

pub(in crate::engine) struct ContradictionPagePlan {
    tenant: String,
    claim_id: String,
    include_resolved: bool,
    after: Option<ResourceId>,
    lower: ResourceId,
    upper: ResourceId,
    max_rows: usize,
    max_materialized_bytes: usize,
    deadline: Deadline,
    memory: MemoryReservation,
}

pub(in crate::engine) fn prepare_contradiction_page(
    storage: &LocalStorageConfig,
    memory: &SharedMemoryBudget,
    tenant: &str,
    request: &ContradictionPageRequest,
    started: Instant,
) -> Result<ContradictionPagePlan> {
    validate_page_request(tenant, request, storage)?;
    let expires_at = started
        .checked_add(Duration::from_millis(request.deadline_ms))
        .ok_or_else(|| query_limit("contradiction query deadline overflow"))?;
    let deadline = Deadline::at(expires_at);
    deadline.check().map_err(query_storage_error)?;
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
    let memory = memory.reserve(slots).map_err(|error| Error::Backpressure {
        code: "CONTRADICTION_QUERY_MEMORY".into(),
        message: error.message,
    })?;
    Ok(ContradictionPagePlan {
        tenant: tenant.to_owned(),
        claim_id: request.claim_id.clone(),
        include_resolved: request.include_resolved,
        after,
        lower,
        upper,
        max_rows: request.max_rows,
        max_materialized_bytes: request.max_materialized_bytes,
        deadline,
        memory,
    })
}

pub(in crate::engine) fn capture_contradiction_snapshot(
    storage: &LocalStorage,
    state: &State,
    tenant: &str,
    requested: Option<u64>,
) -> Result<CapturedContradictionSnapshot> {
    if state.object_policies.anchor_authority(tenant)?.is_some() {
        return Err(Error::Forbidden);
    }
    let head = state.commit_seq;
    if storage.head().map_err(storage_error)?.0 != head {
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
    let reader = storage
        .snapshot(CommitSeq(requested))
        .map_err(storage_error)?;
    Ok(CapturedContradictionSnapshot {
        head,
        requested,
        reader,
    })
}

pub(in crate::engine) fn read_contradiction_relation(
    snapshot: CapturedContradictionSnapshot,
    tenant: &str,
    relation_id: &str,
) -> Result<ContradictionRelation> {
    let row = snapshot
        .reader
        .get_row_with_payload_limit(
            &format::relation_key(tenant, relation_id),
            MAX_PAGE_BYTES,
            PointBatchOptions::default(),
        )
        .map_err(query_storage_error)?
        .ok_or(Error::NotFound)?;
    let relation = format::decode_relation(&row, tenant, relation_id)?;
    if relation.system_from > snapshot.requested || snapshot.requested > snapshot.head {
        return Err(corrupt_message(
            "contradiction relation escaped its requested snapshot",
        ));
    }
    Ok(relation)
}

impl ContradictionPagePlan {
    pub(in crate::engine) fn scan(
        self,
        snapshot: CapturedContradictionSnapshot,
    ) -> Result<ContradictionPage> {
        let observer = ReadOperationObserver::new();
        let endpoint_page = snapshot
            .reader
            .scan_id_range_page(&IdRangePageRequest {
                lower_inclusive: self.lower,
                upper_exclusive: self.upper,
                after: self.after,
                max_rows: self.max_rows,
                max_materialized_bytes: self.max_materialized_bytes,
                deadline: Some(self.deadline),
                observer: Some(observer.clone()),
            })
            .map_err(query_storage_error)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(endpoint_page.rows.len())
            .map_err(|_| query_limit("contradiction endpoint result allocation failed"))?;
        for row in &endpoint_page.rows {
            self.deadline.check().map_err(query_storage_error)?;
            let entry = format::decode_endpoint(row)?;
            if entry.tenant_id != self.tenant || entry.claim_id != self.claim_id {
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
            self.deadline.check().map_err(query_storage_error)?;
            let keys = batch
                .iter()
                .map(|entry| format::relation_key(&self.tenant, &entry.relation_id))
                .collect::<Vec<_>>();
            let rows = snapshot
                .reader
                .get_rows_with_options(
                    &keys,
                    PointBatchOptions {
                        deadline: Some(self.deadline),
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
                if materialized > self.max_materialized_bytes {
                    return Err(query_limit(
                        "contradiction query exceeds its materialized byte limit",
                    ));
                }
                let relation = format::decode_relation(&row, &self.tenant, &entry.relation_id)?;
                if relation.system_from != entry.relation_system_from
                    || (relation.left_claim_id != self.claim_id
                        && relation.right_claim_id != self.claim_id)
                    || relation.system_from > snapshot.requested
                {
                    return Err(corrupt_message(
                        "contradiction endpoint disagrees with its relation",
                    ));
                }
                if self.include_resolved || relation.status == ContradictionStatus::Open {
                    relations.push(relation);
                }
            }
        }
        let mut read: StorageReadReceipt = endpoint_page.read;
        read.operation = observer.receipt();
        debug_assert!(snapshot.requested <= snapshot.head);
        Ok(ContradictionPage {
            snapshot_seq: snapshot.requested,
            relations,
            next_after: endpoint_page
                .next_after
                .map(|value| value.as_str().to_owned()),
            read,
            _memory: Some(self.memory),
        })
    }
}

pub(in crate::engine) fn validate_lookup_identity(tenant: &str, relation_id: &str) -> Result<()> {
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
