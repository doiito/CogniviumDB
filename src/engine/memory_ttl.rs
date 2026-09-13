use std::ops::Bound;
use std::time::{Duration, Instant};

use super::*;

const INTERNAL_TTL_IDEMPOTENCY_PREFIX: &str = "__cognivium_internal/memory_ttl/v1/";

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
}

impl Database {
    pub fn reap_expired_memories(
        &self,
        tenant: &str,
        request: &MemoryTtlReapRequest,
    ) -> Result<MemoryTtlReapResponse> {
        saturating_add(&self.metrics.memory_ttl_reaper_runs, 1);
        let result = self.reap_expired_memories_inner(tenant, request);
        if result.is_err() {
            saturating_add(&self.metrics.memory_ttl_reaper_failures, 1);
        }
        result
    }

    fn reap_expired_memories_inner(
        &self,
        tenant: &str,
        request: &MemoryTtlReapRequest,
    ) -> Result<MemoryTtlReapResponse> {
        let now = now_millis();
        request.validate(now).map_err(resource_error)?;
        validate_integration_identity(tenant, "ttl-reaper-request")?;
        let cutoff = request.cutoff.unwrap_or(now);
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);
        let (candidates, has_more) = self.select_expired_memory_candidates(
            tenant,
            cutoff,
            request.after.as_ref(),
            request.max_items,
        )?;
        saturating_add(
            &self.metrics.memory_ttl_reaper_candidates,
            u64::try_from(candidates.len()).unwrap_or(u64::MAX),
        );

        let mut scanned = 0_usize;
        let mut reaped = 0_usize;
        let mut concurrent_skips = 0_usize;
        let mut last_commit_seq = None;
        let mut last_processed = None;
        let mut deadline_exhausted = false;
        for candidate in &candidates {
            if started.elapsed() >= deadline {
                deadline_exhausted = true;
                break;
            }
            scanned = scanned.saturating_add(1);
            match self.reap_expired_memory_candidate(tenant, cutoff, candidate)? {
                Some(response) => {
                    reaped = reaped.saturating_add(1);
                    last_commit_seq = Some(response.commit_seq);
                }
                None => concurrent_skips = concurrent_skips.saturating_add(1),
            }
            last_processed = Some(candidate.cursor());
        }

        saturating_add(
            &self.metrics.memory_ttl_reaper_reaped,
            u64::try_from(reaped).unwrap_or(u64::MAX),
        );
        saturating_add(
            &self.metrics.memory_ttl_reaper_concurrent_skips,
            u64::try_from(concurrent_skips).unwrap_or(u64::MAX),
        );
        if deadline_exhausted {
            saturating_add(&self.metrics.memory_ttl_reaper_deadline_exhausted, 1);
        }
        self.metrics
            .memory_ttl_reaper_last_cutoff
            .store(cutoff, Ordering::Relaxed);
        if let Some(seq) = last_commit_seq {
            self.metrics
                .memory_ttl_reaper_last_commit_seq
                .store(seq, Ordering::Relaxed);
        }

        let next_after = if deadline_exhausted {
            last_processed.or_else(|| request.after.clone())
        } else if has_more {
            candidates.last().map(ExpiryCandidate::cursor)
        } else {
            None
        };
        Ok(MemoryTtlReapResponse {
            cutoff,
            scanned,
            reaped,
            concurrent_skips,
            last_commit_seq,
            next_after,
            deadline_exhausted,
        })
    }

    pub(super) fn select_expired_memory_candidates(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        after: Option<&MemoryExpiryCursor>,
        max_items: usize,
    ) -> Result<(Vec<ExpiryCandidate>, bool)> {
        let state = self.state.read().map_err(lock_error)?;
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
            .ok_or_else(|| Error::Backpressure {
                code: "MEMORY_TTL_CANDIDATE_MEMORY".into(),
                message: "memory TTL candidate metadata size overflow".into(),
            })?;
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
                    "memory {} expiry directory ID exceeds the supported bound",
                    memory_id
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

    pub(super) fn reap_expired_memory_candidate(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        candidate: &ExpiryCandidate,
    ) -> Result<Option<ManagedWriteResponse>> {
        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        let Some(current) = state
            .resource
            .memories
            .get(&candidate.memory_id)
            .filter(|memory| {
                memory.tenant_id == tenant
                    && memory.kind == MemoryKind::Working
                    && !memory.deleted
                    && memory.version == candidate.version
                    && memory.expires_at == Some(candidate.expires_at)
                    && candidate.expires_at <= cutoff
            })
        else {
            return Ok(None);
        };
        let seq = next_sequence(&state)?;
        let memory = MemoryRecord {
            version: current
                .version
                .checked_add(1)
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("memory {} version exhausted", current.id),
                })?,
            system_from: seq,
            system_to: None,
            deleted: true,
            ..current.clone()
        };
        let idempotency_key = ttl_idempotency_key(tenant, candidate);
        drop(state);
        self.commit_integration(
            tenant,
            &idempotency_key,
            IntegrationOperation::DeleteMemory { memory },
            "memory.ttl_reap",
            "memory.expired",
            &candidate.memory_id,
            candidate.version.saturating_add(1),
        )
        .map(Some)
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

fn ttl_idempotency_key(tenant: &str, candidate: &ExpiryCandidate) -> String {
    let mut hasher = blake3::Hasher::new();
    hash_field(&mut hasher, b"cognivium-memory-ttl-reaper-v1");
    hash_field(&mut hasher, tenant.as_bytes());
    hash_field(&mut hasher, candidate.memory_id.as_bytes());
    hasher.update(&candidate.version.to_le_bytes());
    hasher.update(&candidate.expires_at.to_le_bytes());
    format!(
        "{INTERNAL_TTL_IDEMPOTENCY_PREFIX}{}",
        hasher.finalize().to_hex()
    )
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
