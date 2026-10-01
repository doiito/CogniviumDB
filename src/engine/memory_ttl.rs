use std::ops::Bound;
use std::time::{Duration, Instant};

use super::*;

const INTERNAL_TTL_IDEMPOTENCY_PREFIX: &str = "__cognivium_internal/memory_ttl/v1/";
const REQUEST_DIGEST_DOMAIN: &[u8] = b"cognivium.memory.ttl.request.v2\0";
const CANDIDATE_DIGEST_DOMAIN: &[u8] = b"cognivium.memory.ttl.candidates.v2\0";
const BATCH_ID_DOMAIN: &[u8] = b"cognivium.memory.ttl.batch.v2\0";

#[derive(Debug, Clone)]
pub(super) struct ExpiryCandidate {
    pub(super) expires_at: TimestampMillis,
    pub(super) memory_id: String,
    pub(super) version: u64,
}

impl ExpiryCandidate {
    fn cursor(&self) -> MemoryExpiryCursor {
        MemoryExpiryCursor {
            expires_at: self.expires_at,
            memory_id: self.memory_id.clone(),
        }
    }

    fn transition(&self) -> MemoryExpiryTransition {
        MemoryExpiryTransition {
            memory_id: self.memory_id.clone(),
            expected_version: self.version,
            expected_expires_at: self.expires_at,
        }
    }
}

impl Database {
    pub fn reap_expired_memories(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryTtlReapRequest,
    ) -> Result<MemoryTtlReapResponse> {
        saturating_add(&self.metrics.memory_ttl_reaper_runs, 1);
        let result = self.reap_expired_memories_inner(tenant, idempotency_key, request);
        if result.is_err() {
            saturating_add(&self.metrics.memory_ttl_reaper_failures, 1);
        }
        result
    }

    fn reap_expired_memories_inner(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryTtlReapRequest,
    ) -> Result<MemoryTtlReapResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let now = now_millis();
        request.validate(now).map_err(resource_error)?;
        let request_digest = request_digest(tenant, request);
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);
        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;

        let replay_key = (tenant.to_owned(), idempotency_key.to_owned());
        if let Some(receipt) = state.resource.memory_ttl_idempotency.get(&replay_key) {
            if receipt.request_digest != request_digest {
                return Err(Error::Conflict(
                    "memory TTL idempotency key was used with a different request".into(),
                ));
            }
            let mut response = receipt.response.clone();
            response.idempotent_replay = true;
            return Ok(response);
        }
        if state
            .resource
            .integration_idempotency
            .contains_key(&replay_key)
        {
            return Err(Error::Conflict(
                "memory TTL idempotency key belongs to another operation".into(),
            ));
        }
        if started.elapsed() >= deadline {
            return Err(Error::DeadlineExceeded);
        }

        let cutoff = request.cutoff.unwrap_or(now);
        let (candidates, has_more) = select_expired_memory_candidates_from_state(
            &state,
            tenant,
            cutoff,
            request.after.as_ref(),
            request.max_items,
        )?;
        let transitions = candidates
            .iter()
            .map(ExpiryCandidate::transition)
            .collect::<Vec<_>>();
        let next_after = has_more
            .then(|| candidates.last().map(ExpiryCandidate::cursor))
            .flatten();
        let candidate_digest = candidate_digest(cutoff, &transitions);
        let batch_id = batch_id(
            tenant,
            idempotency_key,
            &request_digest,
            &candidate_digest,
            cutoff,
            next_after.as_ref(),
        );
        let seq = next_sequence(&state)?;
        let max_items = u32::try_from(request.max_items)
            .map_err(|_| Error::InvalidInput("memory TTL max_items exceeds u32".into()))?;
        drop(state);

        let committed_at = now_millis().max(cutoff);
        let batch = MemoryExpiryBatch {
            batch_id: batch_id.clone(),
            request_digest: request_digest.clone(),
            candidate_digest: candidate_digest.clone(),
            requested_cutoff: request.cutoff,
            cutoff,
            after: request.after.clone(),
            max_items,
            deadline_ms: request.deadline_ms,
            transitions,
            next_after,
        };
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "memory.ttl_batch_reap".into(),
            subject: "memory-ttl-reaper".into(),
            object_ids: batch
                .transitions
                .iter()
                .map(|transition| transition.memory_id.clone())
                .collect(),
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "memory.expiry_batch_committed".into(),
            aggregate_id: batch_id,
            commit_seq: seq,
            created_at: committed_at,
        };
        let record = IntegrationRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            request_digest: None,
            operation: IntegrationOperation::ExpireMemoryBatch {
                batch: Box::new(batch.clone()),
            },
            audit: audit.clone(),
            outbox: Some(outbox),
        };
        validate_batch_envelope(&record)?;
        {
            let mut state = self.state.write().map_err(lock_error)?;
            prevalidate_expiry_batch(&mut state, tenant, &batch)?;
        }
        let response = response_from_batch(&record, &batch);
        let durable = DurableRecord::Integration(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        if started.elapsed() >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_integration_record(&mut state, record)?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }

        let count = u64::try_from(batch.transitions.len()).unwrap_or(u64::MAX);
        saturating_add(&self.metrics.memory_ttl_reaper_candidates, count);
        saturating_add(&self.metrics.memory_ttl_reaper_reaped, count);
        self.metrics
            .memory_ttl_reaper_last_cutoff
            .store(cutoff, Ordering::Relaxed);
        self.metrics
            .memory_ttl_reaper_last_commit_seq
            .store(seq, Ordering::Relaxed);
        Ok(response)
    }

    #[cfg(test)]
    pub(super) fn select_expired_memory_candidates(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        after: Option<&MemoryExpiryCursor>,
        max_items: usize,
    ) -> Result<(Vec<ExpiryCandidate>, bool)> {
        let state = self.state.read().map_err(lock_error)?;
        select_expired_memory_candidates_from_state(&state, tenant, cutoff, after, max_items)
    }
}

fn select_expired_memory_candidates_from_state(
    state: &State,
    tenant: &str,
    cutoff: TimestampMillis,
    after: Option<&MemoryExpiryCursor>,
    max_items: usize,
) -> Result<(Vec<ExpiryCandidate>, bool)> {
    let start = after.map_or_else(
        || Bound::Included((tenant.to_owned(), i64::MIN, String::new())),
        |cursor| {
            Bound::Excluded((
                tenant.to_owned(),
                cursor.expires_at,
                cursor.memory_id.clone(),
            ))
        },
    );
    let take = max_items
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput("memory TTL candidate limit overflow".into()))?;
    let candidate_upper_bytes = std::mem::size_of::<ExpiryCandidate>()
        .checked_add(MAX_IDENTIFIER_BYTES)
        .and_then(|per_item| per_item.checked_mul(take))
        .ok_or_else(|| candidate_memory_rejection(usize::MAX))?;
    let mut candidates = Vec::new();
    candidates
        .try_reserve_exact(take)
        .map_err(|_| candidate_memory_rejection(candidate_upper_bytes))?;
    let mut materialized_bytes = 0_usize;
    for ((candidate_tenant, expires_at, memory_id), version) in state
        .resource
        .memory_expirations
        .range((start, Bound::Unbounded))
    {
        if candidate_tenant != tenant || *expires_at > cutoff {
            break;
        }
        if memory_id.len() > MAX_IDENTIFIER_BYTES {
            return Err(expiration_corruption(format!(
                "memory {memory_id} expiry directory ID exceeds the supported bound"
            )));
        }
        materialized_bytes = materialized_bytes
            .checked_add(std::mem::size_of::<ExpiryCandidate>())
            .and_then(|bytes| bytes.checked_add(memory_id.len()))
            .ok_or_else(|| candidate_memory_rejection(candidate_upper_bytes))?;
        if materialized_bytes > candidate_upper_bytes {
            return Err(candidate_memory_rejection(candidate_upper_bytes));
        }
        let mut candidate_id = String::new();
        candidate_id
            .try_reserve_exact(memory_id.len())
            .map_err(|_| candidate_memory_rejection(candidate_upper_bytes))?;
        candidate_id.push_str(memory_id);
        candidates.push(ExpiryCandidate {
            expires_at: *expires_at,
            memory_id: candidate_id,
            version: *version,
        });
        if candidates.len() == take {
            break;
        }
    }
    let has_more = candidates.len() > max_items;
    candidates.truncate(max_items);
    Ok((candidates, has_more))
}

pub(super) fn validate_batch_envelope(record: &IntegrationRecord) -> Result<()> {
    let IntegrationOperation::ExpireMemoryBatch { batch } = &record.operation else {
        return Err(expiration_corruption(
            "integration operation is not a memory TTL batch",
        ));
    };
    validate_batch_shape(batch)?;
    let expected_request_digest = request_digest_from_batch(&record.tenant_id, batch);
    let expected_candidate_digest = candidate_digest(batch.cutoff, &batch.transitions);
    let expected_batch_id = batch_id(
        &record.tenant_id,
        &record.idempotency_key,
        &expected_request_digest,
        &expected_candidate_digest,
        batch.cutoff,
        batch.next_after.as_ref(),
    );
    let expected_object_ids = batch
        .transitions
        .iter()
        .map(|transition| transition.memory_id.clone())
        .collect::<Vec<_>>();
    let Some(outbox) = &record.outbox else {
        return Err(expiration_corruption(
            "memory TTL batch is missing its outbox event",
        ));
    };
    if record.format_version != 1
        || record.tenant_id.trim().is_empty()
        || record.idempotency_key.trim().is_empty()
        || record.idempotency_key.len() > 512
        || record
            .idempotency_key
            .starts_with(INTERNAL_TTL_IDEMPOTENCY_PREFIX)
        || record.committed_at < batch.cutoff
        || batch.request_digest != expected_request_digest
        || batch.candidate_digest != expected_candidate_digest
        || batch.batch_id != expected_batch_id
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != "memory.ttl_batch_reap"
        || record.audit.subject != "memory-ttl-reaper"
        || record.audit.object_ids != expected_object_ids
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != "memory.expiry_batch_committed"
        || outbox.aggregate_id != batch.batch_id
        || outbox.created_at != record.committed_at
        || outbox.commit_seq != record.commit_seq
    {
        return Err(expiration_corruption(
            "memory TTL batch durable envelope is inconsistent",
        ));
    }
    Ok(())
}

fn validate_batch_shape(batch: &MemoryExpiryBatch) -> Result<()> {
    let max_items = usize::try_from(batch.max_items)
        .map_err(|_| expiration_corruption("memory TTL max_items does not fit usize"))?;
    let ordered = batch
        .transitions
        .windows(2)
        .all(|pair| transition_key(&pair[0]) < transition_key(&pair[1]));
    let after_valid = batch
        .after
        .as_ref()
        .zip(batch.transitions.first())
        .is_none_or(|(after, first)| cursor_key(after) < transition_key(first));
    let next_valid = match (&batch.next_after, batch.transitions.last()) {
        (None, _) => true,
        (Some(next), Some(last)) => {
            cursor_key(next) == transition_key(last) && batch.transitions.len() == max_items
        }
        (Some(_), None) => false,
    };
    let invalid_transition = batch.transitions.iter().any(|transition| {
        transition.memory_id.trim().is_empty()
            || transition.memory_id.len() > MAX_IDENTIFIER_BYTES
            || transition.expected_version == 0
            || transition.expected_expires_at > batch.cutoff
    });
    if !(1..=1_000).contains(&max_items)
        || batch.deadline_ms == 0
        || batch.deadline_ms > 60_000
        || batch
            .requested_cutoff
            .is_some_and(|value| value != batch.cutoff)
        || batch.transitions.len() > max_items
        || !ordered
        || !after_valid
        || !next_valid
        || invalid_transition
    {
        return Err(expiration_corruption(
            "memory TTL batch shape, order or bounds are invalid",
        ));
    }
    Ok(())
}

pub(super) fn apply_expiry_batch(
    state: &mut State,
    tenant: &str,
    commit_seq: u64,
    batch: &MemoryExpiryBatch,
) -> Result<()> {
    prevalidate_expiry_batch(state, tenant, batch)?;

    for transition in &batch.transitions {
        let mut next = state
            .resource
            .memories
            .get(&transition.memory_id)
            .expect("memory TTL batch was fully validated")
            .clone();
        next.version += 1;
        next.system_from = commit_seq;
        next.system_to = None;
        next.deleted = true;
        let open = state
            .resource
            .memory_versions
            .iter()
            .rposition(|version| version.id == transition.memory_id && version.system_to.is_none())
            .expect("memory TTL history was fully validated");
        state.resource.memory_versions[open].system_to = Some(commit_seq);
        state.resource.memory_expirations.remove(&(
            tenant.to_owned(),
            transition.expected_expires_at,
            transition.memory_id.clone(),
        ));
        state.resource.memory_versions.push(next.clone());
        state
            .resource
            .memories
            .insert(transition.memory_id.clone(), next);
    }
    Ok(())
}

fn prevalidate_expiry_batch(
    state: &mut State,
    tenant: &str,
    batch: &MemoryExpiryBatch,
) -> Result<()> {
    validate_batch_shape(batch)?;
    state
        .resource
        .memory_versions
        .try_reserve(batch.transitions.len())
        .map_err(|_| expiration_corruption("memory TTL history reservation failed"))?;

    for transition in &batch.transitions {
        let current = state
            .resource
            .memories
            .get(&transition.memory_id)
            .filter(|memory| {
                memory.tenant_id == tenant
                    && memory.kind == MemoryKind::Working
                    && !memory.deleted
                    && memory.version == transition.expected_version
                    && memory.expires_at == Some(transition.expected_expires_at)
                    && transition.expected_expires_at <= batch.cutoff
            })
            .ok_or_else(|| {
                expiration_corruption(format!(
                    "memory TTL batch target {} does not match current authority",
                    transition.memory_id
                ))
            })?;
        current.version.checked_add(1).ok_or_else(|| {
            expiration_corruption(format!(
                "memory {} version is exhausted",
                transition.memory_id
            ))
        })?;
        let expiry_key = (
            tenant.to_owned(),
            transition.expected_expires_at,
            transition.memory_id.clone(),
        );
        if state.resource.memory_expirations.get(&expiry_key) != Some(&transition.expected_version)
        {
            return Err(expiration_corruption(format!(
                "memory {} expiry directory does not match the batch",
                transition.memory_id
            )));
        }
        let open = state
            .resource
            .memory_versions
            .iter()
            .rposition(|version| version.id == transition.memory_id && version.system_to.is_none())
            .ok_or_else(|| {
                expiration_corruption(format!(
                    "memory {} has no open history version",
                    transition.memory_id
                ))
            })?;
        if &state.resource.memory_versions[open] != current {
            return Err(expiration_corruption(format!(
                "memory {} current and history authority disagree",
                transition.memory_id
            )));
        }
    }
    Ok(())
}

pub(super) fn response_from_batch(
    record: &IntegrationRecord,
    batch: &MemoryExpiryBatch,
) -> MemoryTtlReapResponse {
    let count = batch.transitions.len();
    MemoryTtlReapResponse {
        batch_id: batch.batch_id.clone(),
        request_digest: batch.request_digest.clone(),
        candidate_digest: batch.candidate_digest.clone(),
        cutoff: batch.cutoff,
        scanned: count,
        reaped: count,
        concurrent_skips: 0,
        commit_seq: record.commit_seq,
        last_commit_seq: Some(record.commit_seq),
        next_after: batch.next_after.clone(),
        deadline_exhausted: false,
        idempotent_replay: false,
    }
}

pub(super) fn validate_expiration_transition(state: &State, next: &MemoryRecord) -> Result<()> {
    if next.kind == MemoryKind::Working && !next.deleted && next.expires_at.is_none() {
        return Err(expiration_corruption(format!(
            "working memory {} has no expiry",
            next.id
        )));
    }
    if let Some(current) = state.resource.memories.get(&next.id)
        && let Some(key) = expiration_key(current)
        && state.resource.memory_expirations.get(&key) != Some(&current.version)
    {
        return Err(expiration_corruption(format!(
            "memory {} expiry directory does not match current version",
            current.id
        )));
    }
    let old_key = state
        .resource
        .memories
        .get(&next.id)
        .and_then(expiration_key);
    if let Some(new_key) = expiration_key(next)
        && Some(&new_key) != old_key.as_ref()
        && state.resource.memory_expirations.contains_key(&new_key)
    {
        return Err(expiration_corruption(format!(
            "memory {} expiry directory key is duplicated",
            next.id
        )));
    }
    Ok(())
}

pub(super) fn apply_expiration_transition(state: &mut State, next: &MemoryRecord) {
    if let Some(key) = state
        .resource
        .memories
        .get(&next.id)
        .and_then(expiration_key)
    {
        state.resource.memory_expirations.remove(&key);
    }
    if let Some(key) = expiration_key(next) {
        state.resource.memory_expirations.insert(key, next.version);
    }
}

pub(super) fn verify_expiration_projection(state: &State) -> Result<()> {
    let expected = state
        .resource
        .memories
        .values()
        .filter_map(|memory| expiration_key(memory).map(|key| (key, memory.version)))
        .collect::<BTreeMap<_, _>>();
    if expected != state.resource.memory_expirations {
        return Err(expiration_corruption(
            "memory expiry directory does not equal current authority",
        ));
    }
    Ok(())
}

pub(super) fn internal_ttl_idempotency_prefix() -> &'static str {
    INTERNAL_TTL_IDEMPOTENCY_PREFIX
}

fn expiration_key(memory: &MemoryRecord) -> Option<(String, TimestampMillis, String)> {
    (memory.kind == MemoryKind::Working && !memory.deleted).then(|| {
        memory
            .expires_at
            .map(|expires_at| (memory.tenant_id.clone(), expires_at, memory.id.clone()))
    })?
}

fn request_digest(tenant: &str, request: &MemoryTtlReapRequest) -> String {
    request_digest_fields(
        tenant,
        request.cutoff,
        request.after.as_ref(),
        u64::try_from(request.max_items).unwrap_or(u64::MAX),
        request.deadline_ms,
    )
}

fn request_digest_from_batch(tenant: &str, batch: &MemoryExpiryBatch) -> String {
    request_digest_fields(
        tenant,
        batch.requested_cutoff,
        batch.after.as_ref(),
        u64::from(batch.max_items),
        batch.deadline_ms,
    )
}

fn request_digest_fields(
    tenant: &str,
    cutoff: Option<TimestampMillis>,
    after: Option<&MemoryExpiryCursor>,
    max_items: u64,
    deadline_ms: u64,
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(REQUEST_DIGEST_DOMAIN);
    hash_field(&mut hasher, tenant.as_bytes());
    hash_optional_i64(&mut hasher, cutoff);
    hash_cursor(&mut hasher, after);
    hasher.update(&max_items.to_le_bytes());
    hasher.update(&deadline_ms.to_le_bytes());
    hasher.finalize().to_hex().to_string()
}

fn candidate_digest(cutoff: TimestampMillis, transitions: &[MemoryExpiryTransition]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(CANDIDATE_DIGEST_DOMAIN);
    hasher.update(&cutoff.to_le_bytes());
    hasher.update(
        &u64::try_from(transitions.len())
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    for transition in transitions {
        hasher.update(&transition.expected_expires_at.to_le_bytes());
        hash_field(&mut hasher, transition.memory_id.as_bytes());
        hasher.update(&transition.expected_version.to_le_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

fn batch_id(
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
    candidate_digest: &str,
    cutoff: TimestampMillis,
    next_after: Option<&MemoryExpiryCursor>,
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(BATCH_ID_DOMAIN);
    hash_field(&mut hasher, tenant.as_bytes());
    hash_field(&mut hasher, idempotency_key.as_bytes());
    hash_field(&mut hasher, request_digest.as_bytes());
    hash_field(&mut hasher, candidate_digest.as_bytes());
    hasher.update(&cutoff.to_le_bytes());
    hash_cursor(&mut hasher, next_after);
    format!("memory-expiry-batch:{}", hasher.finalize().to_hex())
}

fn transition_key(transition: &MemoryExpiryTransition) -> (TimestampMillis, &str) {
    (
        transition.expected_expires_at,
        transition.memory_id.as_str(),
    )
}

fn cursor_key(cursor: &MemoryExpiryCursor) -> (TimestampMillis, &str) {
    (cursor.expires_at, cursor.memory_id.as_str())
}

fn hash_optional_i64(hasher: &mut blake3::Hasher, value: Option<i64>) {
    match value {
        Some(value) => {
            hasher.update(&[1]);
            hasher.update(&value.to_le_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

fn hash_cursor(hasher: &mut blake3::Hasher, cursor: Option<&MemoryExpiryCursor>) {
    match cursor {
        Some(cursor) => {
            hasher.update(&[1]);
            hasher.update(&cursor.expires_at.to_le_bytes());
            hash_field(hasher, cursor.memory_id.as_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

fn hash_field(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&u64::try_from(value.len()).unwrap_or(u64::MAX).to_le_bytes());
    hasher.update(value);
}

fn expiration_corruption(reason: impl Into<String>) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

fn candidate_memory_rejection(estimated_bytes: usize) -> Error {
    Error::Backpressure {
        code: "MEMORY_TTL_CANDIDATE_MEMORY".into(),
        message: format!(
            "memory TTL candidate metadata allocation rejected at {estimated_bytes} bytes"
        ),
    }
}

fn saturating_add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}
