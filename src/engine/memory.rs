use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_index_api::Analyzer;
use cognivium_types::ProviderId;

use super::*;

impl Database {
    pub fn upsert_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let now = now_millis();
        request.validate(now).map_err(resource_error)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let deadline = Deadline::after(Duration::from_secs(30));
        let state = self.state.read().map_err(lock_error)?;
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "memory"));
        let seq = next_sequence(&state)?;
        let plan = memory_authority::plan_upsert(&state, tenant, id, request, seq)?;
        drop(state);
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            plan.operation,
            plan.action,
            plan.event_type,
            &plan.id,
            plan.version,
            tenant,
            None,
            Some(deadline),
        )
        .map(|(response, _)| response)
    }

    pub fn memories(&self, tenant: &str, agent_id: Option<&str>) -> Result<Vec<MemoryRecord>> {
        let now = now_millis();
        let state = self.state.read().map_err(lock_error)?;
        let mut values: Vec<_> = state
            .resource
            .memories
            .values()
            .filter(|item| {
                item.tenant_id == tenant
                    && !item.deleted
                    && item.expires_at.is_none_or(|expiry| now < expiry)
                    && agent_id.is_none_or(|expected| item.agent_id == expected)
            })
            .cloned()
            .collect();
        values.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(values)
    }

    pub fn search_memories(
        &self,
        tenant: &str,
        request: &MemorySearchRequest,
    ) -> Result<MemorySearchResponse> {
        saturating_atomic_add(&self.metrics.memory_searches, 1);
        let result = self.search_memories_inner(tenant, request);
        match &result {
            Err(Error::DeadlineExceeded) => {
                saturating_atomic_add(&self.metrics.memory_deadline_rejections, 1);
            }
            Err(Error::Backpressure { code, .. })
                if matches!(
                    code.as_str(),
                    "MEMORY_CANDIDATE_BUDGET" | "MEMORY_INDEX_CANDIDATE_BUDGET"
                ) =>
            {
                saturating_atomic_add(&self.metrics.memory_budget_rejections, 1);
            }
            _ => {}
        }
        result
    }

    fn search_memories_inner(
        &self,
        tenant: &str,
        request: &MemorySearchRequest,
    ) -> Result<MemorySearchResponse> {
        request.validate().map_err(resource_error)?;
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);
        let effective_at = request.effective_at.unwrap_or_else(now_millis);
        let analyzer = UnicodeAnalyzer::standard(
            ProviderId::parse("builtin.analyzer.unicode").map_err(index_error)?,
        )
        .map_err(index_error)?;
        let query_terms = request
            .text
            .as_deref()
            .map(|text| analyze_terms(&analyzer, text))
            .transpose()?;
        if query_terms.as_ref().is_some_and(BTreeSet::is_empty) {
            return Err(Error::InvalidInput(
                "memory search text produces no searchable terms".into(),
            ));
        }
        if started.elapsed() >= deadline {
            return Err(Error::DeadlineExceeded);
        }

        let state = self.state.read().map_err(lock_error)?;
        let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "memory snapshot exceeds the durable head".into(),
            ));
        }
        let (candidate_ids, index_plan, fallback_reason) = if snapshot == state.commit_seq {
            match self.plan_memory_candidates(
                tenant,
                request,
                query_terms.as_ref(),
                snapshot,
                started,
                deadline,
            )? {
                MemoryIndexAttempt::NotApplicable => (None, None, None),
                MemoryIndexAttempt::Planned(plan) => {
                    saturating_atomic_add(&self.metrics.memory_index_plans, 1);
                    saturating_atomic_add(&self.metrics.memory_index_candidates, plan.ids.len());
                    let ids = plan.ids.clone();
                    (Some(ids), Some(plan), None)
                }
                MemoryIndexAttempt::Fallback(reason) => {
                    saturating_atomic_add(&self.metrics.memory_index_fallbacks, 1);
                    (None, None, Some(reason))
                }
            }
        } else {
            (None, None, Some("HISTORICAL_SNAPSHOT".into()))
        };
        let mut selected = BTreeMap::new();
        let mut examined = 0_usize;
        if let Some(candidate_ids) = candidate_ids {
            for id in candidate_ids {
                examined = examined.saturating_add(1);
                if examined > request.max_candidates {
                    return Err(memory_candidate_budget());
                }
                let Some(memory) = state.resource.memories.get(&id) else {
                    continue;
                };
                if memory.tenant_id != tenant {
                    continue;
                }
                if memory.system_from > snapshot || memory.system_to.is_some() {
                    return Err(Error::Corruption {
                        offset: 0,
                        reason: format!("memory {id} current projection is not an open version"),
                    });
                }
                selected.insert(id, memory);
            }
        } else {
            examined = memory_authority::visit_authority_versions(
                &state,
                tenant,
                snapshot,
                request.max_candidates,
                || {
                    if started.elapsed() >= deadline {
                        Err(Error::DeadlineExceeded)
                    } else {
                        Ok(())
                    }
                },
                |memory| {
                    if selected.insert(memory.id.clone(), memory).is_some() {
                        return Err(Error::Corruption {
                            offset: 0,
                            reason: format!(
                                "memory {} has overlapping versions at snapshot {snapshot}",
                                memory.id
                            ),
                        });
                    }
                    Ok(())
                },
            )?;
        }

        let mut expired_filtered = 0_usize;
        let mut records = Vec::new();
        for memory in selected.into_values() {
            if started.elapsed() >= deadline {
                return Err(Error::DeadlineExceeded);
            }
            if memory.deleted {
                continue;
            }
            if memory
                .expires_at
                .is_some_and(|expiry| effective_at >= expiry)
            {
                expired_filtered = expired_filtered.saturating_add(1);
                continue;
            }
            if request
                .agent_id
                .as_ref()
                .is_some_and(|agent| &memory.agent_id != agent)
                || (!request.kinds.is_empty() && !request.kinds.contains(&memory.kind))
                || !event_matches(memory.event_time, request.event_from, request.event_to)
            {
                continue;
            }
            if let Some(query_terms) = &query_terms {
                let document_terms = analyze_terms(&analyzer, &memory.text)?;
                if started.elapsed() >= deadline {
                    return Err(Error::DeadlineExceeded);
                }
                let matched = match request.text_mode {
                    MemoryTextMode::Any => {
                        query_terms.iter().any(|term| document_terms.contains(term))
                    }
                    MemoryTextMode::All => {
                        query_terms.iter().all(|term| document_terms.contains(term))
                    }
                };
                if !matched {
                    continue;
                }
            }
            records.push(memory.clone());
        }
        drop(state);
        records.sort_by(|left, right| {
            match (left.event_time, right.event_time) {
                (Some(left), Some(right)) => right.cmp(&left),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            }
            .then_with(|| left.id.cmp(&right.id))
            .then_with(|| left.version.cmp(&right.version))
        });
        let authority_matched = records.len();
        saturating_atomic_add(&self.metrics.memory_authority_examined, examined);
        saturating_atomic_add(&self.metrics.memory_authority_matched, authority_matched);
        saturating_atomic_add(&self.metrics.memory_expired_filtered, expired_filtered);
        records.truncate(request.limit);
        let access_operator = if index_plan.is_some() {
            "memory_index_intersection"
        } else {
            "authority_version_scan"
        };
        Ok(MemorySearchResponse {
            snapshot_seq: snapshot,
            effective_at,
            records,
            trace: request.trace.then(|| MemorySearchTrace {
                access_operator: access_operator.into(),
                fulltext_generation: index_plan.as_ref().map(|plan| plan.fulltext_generation),
                fulltext_watermark: index_plan.as_ref().map(|plan| plan.fulltext_watermark),
                temporal_generation: index_plan.as_ref().map(|plan| plan.temporal_generation),
                temporal_watermark: index_plan.as_ref().map(|plan| plan.temporal_watermark),
                fulltext_candidates: index_plan
                    .as_ref()
                    .and_then(|plan| plan.fulltext_candidates),
                attribute_candidates: index_plan
                    .as_ref()
                    .and_then(|plan| plan.attribute_candidates),
                temporal_candidates: index_plan
                    .as_ref()
                    .and_then(|plan| plan.temporal_candidates),
                intersection_candidates: index_plan.as_ref().map(|plan| plan.ids.len()),
                authority_examined: examined,
                authority_matched,
                expired_filtered,
                fallback_reason,
            }),
        })
    }

    pub fn delete_memory(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let deadline = Deadline::after(Duration::from_secs(30));
        let state = self.state.read().map_err(lock_error)?;
        let seq = next_sequence(&state)?;
        let plan = memory_authority::plan_delete(&state, tenant, id, request, seq)?;
        drop(state);
        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            plan.operation,
            plan.action,
            plan.event_type,
            &plan.id,
            plan.version,
            tenant,
            None,
            Some(deadline),
        )
        .map(|(response, _)| response)
    }
}

fn memory_candidate_budget() -> Error {
    Error::Backpressure {
        code: "MEMORY_CANDIDATE_BUDGET".into(),
        message: "memory authority scan exceeded max_candidates".into(),
    }
}

fn saturating_atomic_add(counter: &AtomicU64, value: usize) {
    let value = u64::try_from(value).unwrap_or(u64::MAX);
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn analyze_terms(analyzer: &dyn Analyzer, text: &str) -> Result<BTreeSet<String>> {
    analyzer
        .analyze(text)
        .map_err(index_error)
        .map(|tokens| tokens.into_iter().map(|token| token.term).collect())
}

fn event_matches(
    event_time: Option<TimestampMillis>,
    from: Option<TimestampMillis>,
    to: Option<TimestampMillis>,
) -> bool {
    if from.is_none() && to.is_none() {
        return true;
    }
    event_time.is_some_and(|event| {
        from.is_none_or(|start| start <= event) && to.is_none_or(|end| event < end)
    })
}
