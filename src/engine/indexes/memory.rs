use super::*;

#[derive(Debug)]
pub(in crate::engine) struct MemoryCandidatePlan {
    pub ids: BTreeSet<String>,
    pub fulltext_generation: u64,
    pub fulltext_watermark: u64,
    pub temporal_generation: u64,
    pub temporal_watermark: u64,
    pub fulltext_candidates: Option<usize>,
    pub attribute_candidates: Option<usize>,
    pub temporal_candidates: Option<usize>,
}

#[derive(Debug)]
pub(in crate::engine) enum MemoryIndexAttempt {
    NotApplicable,
    Planned(MemoryCandidatePlan),
    Fallback(String),
}

#[derive(Clone, Copy)]
struct MemoryIndexQueryContext {
    snapshot: u64,
    max_candidates: usize,
    started: Instant,
    deadline: Duration,
}

impl Database {
    pub(in crate::engine) fn plan_memory_candidates(
        &self,
        tenant: &str,
        request: &MemorySearchRequest,
        query_terms: Option<&BTreeSet<String>>,
        snapshot: u64,
        started: Instant,
        deadline: Duration,
    ) -> Result<MemoryIndexAttempt> {
        if request.agent_id.is_none()
            && request.kinds.is_empty()
            && query_terms.is_none()
            && request.event_from.is_none()
            && request.event_to.is_none()
        {
            return Ok(MemoryIndexAttempt::NotApplicable);
        }
        let fulltext = self
            .memory_fulltext_index
            .read()
            .map_err(lock_error)?
            .clone();
        let temporal = self
            .memory_temporal_index
            .read()
            .map_err(lock_error)?
            .clone();
        let fulltext_watermark = fulltext.watermark().delta_seq.0;
        let temporal_watermark = temporal.watermark().delta_seq.0;
        if fulltext.descriptor().domain != Domain::Memory
            || temporal.descriptor().domain != Domain::Memory
            || fulltext_watermark != snapshot
            || temporal_watermark != snapshot
        {
            return Ok(MemoryIndexAttempt::Fallback(
                "MEMORY_INDEX_CONTRACT_MISMATCH".into(),
            ));
        }

        if deadline.saturating_sub(started.elapsed()).is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        let tenant_id = TenantId::parse(tenant).map_err(index_error)?;
        let context = MemoryIndexQueryContext {
            snapshot,
            max_candidates: request.max_candidates,
            started,
            deadline,
        };
        let selective_shortcut = match fulltext.statistics() {
            Ok(statistics) => {
                fulltext.descriptor().provider.as_str() == "builtin.bm25"
                    && statistics.entries >= 10_000
            }
            Err(error) => return Ok(MemoryIndexAttempt::Fallback(error.code)),
        };
        let mut total_candidates = 0_usize;
        let mut selections = Vec::new();
        let mut fulltext_candidates = None;
        let mut attribute_candidates = None;
        let mut temporal_candidates = None;

        if let Some(terms) = query_terms {
            let mut text_ids: Option<BTreeSet<String>> = None;
            let term_groups: Vec<Vec<String>> = match request.text_mode {
                MemoryTextMode::Any => vec![terms.iter().cloned().collect()],
                MemoryTextMode::All => terms.iter().cloned().map(|term| vec![term]).collect(),
            };
            for group in term_groups {
                let query = IndexQuery::FullText {
                    tenant: tenant_id.clone(),
                    terms: group,
                    mode: FullTextMode::Any,
                    limit: request.max_candidates,
                    snapshot: CommitSeq(snapshot),
                };
                let ids = match search_memory_index(fulltext.as_ref(), &query, context) {
                    Ok(ids) => ids,
                    Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
                };
                if let Err(code) = consume_memory_plan_candidates(
                    &mut total_candidates,
                    ids.len(),
                    request.max_candidates,
                ) {
                    return Ok(MemoryIndexAttempt::Fallback(code));
                }
                text_ids = Some(match text_ids {
                    Some(current) => current.intersection(&ids).cloned().collect(),
                    None => ids,
                });
            }
            let ids = text_ids.unwrap_or_default();
            fulltext_candidates = Some(ids.len());
            if selective_shortcut && ids.len() <= selective_candidate_cutoff(request.max_candidates)
            {
                return Ok(MemoryIndexAttempt::Planned(MemoryCandidatePlan {
                    ids,
                    fulltext_generation: fulltext.descriptor().generation.0,
                    fulltext_watermark,
                    temporal_generation: temporal.descriptor().generation.0,
                    temporal_watermark,
                    fulltext_candidates,
                    attribute_candidates,
                    temporal_candidates,
                }));
            }
            selections.push(ids);
        }

        let mut attribute_ids: Option<BTreeSet<String>> = None;
        if let Some(agent_id) = &request.agent_id {
            let ids = match exact_memory_candidates(
                temporal.as_ref(),
                tenant_id.clone(),
                "agent_id",
                agent_id,
                context,
            ) {
                Ok(ids) => ids,
                Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
            };
            if let Err(code) = consume_memory_plan_candidates(
                &mut total_candidates,
                ids.len(),
                request.max_candidates,
            ) {
                return Ok(MemoryIndexAttempt::Fallback(code));
            }
            attribute_ids = Some(ids);
        }
        if !request.kinds.is_empty() {
            let mut kind_ids = BTreeSet::new();
            for kind in &request.kinds {
                let ids = match exact_memory_candidates(
                    temporal.as_ref(),
                    tenant_id.clone(),
                    "kind",
                    memory_kind_name(*kind),
                    context,
                ) {
                    Ok(ids) => ids,
                    Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
                };
                if let Err(code) = consume_memory_plan_candidates(
                    &mut total_candidates,
                    ids.len(),
                    request.max_candidates,
                ) {
                    return Ok(MemoryIndexAttempt::Fallback(code));
                }
                kind_ids.extend(ids);
                if kind_ids.len() > request.max_candidates {
                    return Ok(MemoryIndexAttempt::Fallback(
                        "MEMORY_INDEX_CANDIDATE_BUDGET".into(),
                    ));
                }
            }
            attribute_ids = Some(match attribute_ids {
                Some(current) => current.intersection(&kind_ids).cloned().collect(),
                None => kind_ids,
            });
        }
        if let Some(ids) = attribute_ids {
            attribute_candidates = Some(ids.len());
            selections.push(ids);
        }

        if request.event_from.is_some() || request.event_to.is_some() {
            let query = IndexQuery::Range {
                tenant: tenant_id,
                field: "event_time".into(),
                lower: request.event_from.map(ordered_time).transpose()?,
                upper: request.event_to.map(ordered_time).transpose()?,
                include_lower: true,
                include_upper: false,
                limit: request.max_candidates,
                snapshot: CommitSeq(snapshot),
            };
            let ids = match search_memory_index(temporal.as_ref(), &query, context) {
                Ok(ids) => ids,
                Err(code) => return Ok(MemoryIndexAttempt::Fallback(code)),
            };
            if let Err(code) = consume_memory_plan_candidates(
                &mut total_candidates,
                ids.len(),
                request.max_candidates,
            ) {
                return Ok(MemoryIndexAttempt::Fallback(code));
            }
            temporal_candidates = Some(ids.len());
            selections.push(ids);
        }

        selections.sort_by_key(BTreeSet::len);
        let mut selections = selections.into_iter();
        let Some(mut ids) = selections.next() else {
            return Ok(MemoryIndexAttempt::NotApplicable);
        };
        for selection in selections {
            ids = ids.intersection(&selection).cloned().collect();
        }
        Ok(MemoryIndexAttempt::Planned(MemoryCandidatePlan {
            ids,
            fulltext_generation: fulltext.descriptor().generation.0,
            fulltext_watermark,
            temporal_generation: temporal.descriptor().generation.0,
            temporal_watermark,
            fulltext_candidates,
            attribute_candidates,
            temporal_candidates,
        }))
    }
}

fn selective_candidate_cutoff(max_candidates: usize) -> usize {
    (max_candidates / 100).clamp(1, 1_024)
}

fn exact_memory_candidates(
    index: &dyn Index,
    tenant: TenantId,
    field: &str,
    value: &str,
    context: MemoryIndexQueryContext,
) -> std::result::Result<BTreeSet<String>, String> {
    let query = IndexQuery::Exact {
        tenant,
        field: field.into(),
        value: value.into(),
        snapshot: CommitSeq(context.snapshot),
    };
    search_memory_index(index, &query, context)
}

fn search_memory_index(
    index: &dyn Index,
    query: &IndexQuery,
    context: MemoryIndexQueryContext,
) -> std::result::Result<BTreeSet<String>, String> {
    let remaining = context.deadline.saturating_sub(context.started.elapsed());
    if remaining.is_zero() {
        return Err("DEADLINE_EXCEEDED".into());
    }
    let mut budget = ResourceBudget::new(
        context.max_candidates,
        8 * 1024 * 1024,
        Deadline::after(remaining),
    );
    let candidates = index
        .search(query, &mut budget)
        .map_err(|error| error.code)?;
    if candidates.domain != Domain::Memory {
        return Err("MEMORY_INDEX_WRONG_DOMAIN".into());
    }
    if candidates.ids.len() >= context.max_candidates {
        return Err("MEMORY_INDEX_POSSIBLY_TRUNCATED".into());
    }
    candidates
        .ids
        .iter()
        .map(|id| Ok(id.as_str().to_owned()))
        .collect()
}

fn consume_memory_plan_candidates(
    total: &mut usize,
    count: usize,
    maximum: usize,
) -> std::result::Result<(), String> {
    *total = total
        .checked_add(count)
        .ok_or_else(|| "MEMORY_INDEX_CANDIDATE_OVERFLOW".to_owned())?;
    if *total > maximum {
        return Err("MEMORY_INDEX_CANDIDATE_BUDGET".into());
    }
    Ok(())
}

fn ordered_time(value: i64) -> Result<cognivium_index_api::OrderedScalar> {
    Ok(cognivium_index_api::OrderedScalar::Number(
        cognivium_index_api::OrderedNumber::parse(&value.to_string()).map_err(index_error)?,
    ))
}

fn memory_kind_name(kind: MemoryKind) -> &'static str {
    match kind {
        MemoryKind::Working => "working",
        MemoryKind::Episodic => "episodic",
        MemoryKind::Procedural => "procedural",
        MemoryKind::Reflective => "reflective",
    }
}

pub(super) fn memory_index_delta(
    memory: &MemoryRecord,
    seq: u64,
    operation: DeltaOperation,
) -> Result<IndexDelta> {
    let kind = memory_kind_name(memory.kind);
    let fields = BTreeMap::from([
        ("agent_id".into(), memory.agent_id.clone()),
        ("kind".into(), kind.into()),
        ("valid_from".into(), i64::MIN.to_string()),
    ]);
    let mut ordered_fields = BTreeMap::from([(
        "valid_from".into(),
        cognivium_index_api::OrderedScalar::Number(
            cognivium_index_api::OrderedNumber::parse(&i64::MIN.to_string())
                .map_err(index_error)?,
        ),
    )]);
    if let Some(event_time) = memory.event_time {
        ordered_fields.insert(
            "event_time".into(),
            cognivium_index_api::OrderedScalar::Number(
                cognivium_index_api::OrderedNumber::parse(&event_time.to_string())
                    .map_err(index_error)?,
            ),
        );
    }
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse(&memory.tenant_id).map_err(index_error)?,
        resource_id: ResourceId::parse(&memory.id).map_err(index_error)?,
        operation,
        fields,
        ordered_fields,
        text: Some(memory.text.clone()),
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    })
}

pub(in crate::engine) fn build_memory_fallback(
    state: &State,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
    logical_id: &str,
) -> Result<Arc<dyn MutableIndex>> {
    let (provider_id, capabilities) = match logical_id {
        "memory-fulltext" => {
            let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
            let capabilities = registry
                .provider(&provider_id)
                .map_err(index_error)?
                .capabilities();
            (provider_id, capabilities)
        }
        "memory-temporal" => {
            let provider_id = ProviderId::parse("builtin.scalar").map_err(index_error)?;
            let capabilities = registry
                .provider(&provider_id)
                .map_err(index_error)?
                .capabilities();
            (provider_id, capabilities)
        }
        _ => return Err(Error::InvalidInput("unknown memory logical index".into())),
    };
    let descriptor = IndexDescriptor {
        id: IndexId::parse(logical_id).map_err(index_error)?,
        provider: provider_id,
        domain: Domain::Memory,
        capabilities,
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    };
    build_shadow_index(state, registry, index_memory, descriptor, b"{}")?
        .into_non_persistent()
        .map(|(index, _)| index)
        .map_err(index_error)
}
