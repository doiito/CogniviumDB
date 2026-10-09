use super::*;

mod retention;

pub(super) fn storage_record_batch(
    record: &DurableRecord,
    history_complete: bool,
    authority: &dyn authority::AuthorityReadSnapshot,
) -> Result<MutationBatch> {
    let seq = record.commit_seq();
    let mut batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse(format!("system:wal-record:{seq}"))
                .map_err(storage_error)?,
            type_url: "cognivium.durable_record".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: serde_json::to_vec(record)?,
        }],
    };
    let coverage_source = if history_complete {
        let mut source = authority.projection_source()?;
        source.append_record(record)?;
        Some(source.digest())
    } else {
        None
    };
    authority::append_projection(record, authority, &mut batch.mutations, coverage_source)?;
    Ok(batch)
}

pub(super) fn publish_storage_record(
    storage: &LocalStorage,
    record: &DurableRecord,
    history_complete: bool,
    read_only: bool,
) -> Result<()> {
    let seq = record.commit_seq();
    let head = storage.head().map_err(storage_error)?.0;
    let authority = authority::AuthorityRepository::capture_authority(storage, head, head)?;
    let batch = storage_record_batch(record, history_complete, authority.as_ref())?;
    if read_only {
        return storage
            .replay_read_only_verified(
                &batch,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .map_err(storage_error);
    }
    let prepared = storage.prepare(&batch).map_err(storage_error)?;
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .map_err(storage_error)
}

#[cfg(test)]
pub(super) fn load_checkpoint_records(
    storage: &LocalStorage,
    head: u64,
) -> Result<Vec<DurableRecord>> {
    if head == 0 {
        return Ok(Vec::new());
    }
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    let mut records: Vec<DurableRecord> = snapshot
        .scan_type("cognivium.durable_record")
        .map_err(storage_error)?
        .into_iter()
        .map(|(_, payload)| {
            serde_json::from_slice(&payload).map_err(|error| Error::Corruption {
                offset: 0,
                reason: format!("checkpoint contains an invalid durable record: {error}"),
            })
        })
        .collect::<Result<_>>()?;
    records.sort_by_key(DurableRecord::commit_seq);
    Ok(records)
}

pub(super) fn storage_error(error: cognivium_common::StableError) -> Error {
    if error.code == "STORAGE_RECOVERY_REQUIRED" {
        return Error::RecoveryRequired {
            code: error.code,
            message: error.message,
        };
    }
    if error.retryable {
        return Error::Backpressure {
            code: error.code,
            message: error.message,
        };
    }
    Error::Corruption {
        offset: 0,
        reason: format!("storage {}: {}", error.code, error.message),
    }
}

pub(super) fn resource_error(error: cognivium_common::StableError) -> Error {
    Error::InvalidInput(format!("{}: {}", error.code, error.message))
}

pub(super) fn integration_corruption(error: cognivium_common::StableError) -> Error {
    corrupt_message(format!("{}: {}", error.code, error.message))
}

pub(super) fn as_corruption(error: Error) -> Error {
    corrupt_message(error.to_string())
}

pub(super) fn corrupt_message(reason: impl Into<String>) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

pub(super) fn next_sequence(state: &State) -> Result<u64> {
    state
        .commit_seq
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))
}

pub(super) fn statistics_value(value: &serde_json::Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".into())
}

pub(super) fn claim_statistics_document(claim: &Claim) -> Option<StatisticsDocument> {
    if claim.system_to.is_some()
        || !matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested)
    {
        return None;
    }
    let fields = [
        "id",
        "subject",
        "predicate",
        "object",
        "status",
        "valid_from",
        "valid_to",
        "system_from",
        "system_to",
    ]
    .into_iter()
    .filter_map(|field| {
        claim_field(claim, field).map(|value| (field.into(), statistics_value(&value)))
    })
    .collect();
    Some(StatisticsDocument {
        fields,
        identities: claim_relationship_identities(claim).into_iter().collect(),
        valid_time: Some(ValidTimeInterval {
            start: claim.valid_from,
            end: claim.valid_to,
        }),
    })
}

pub(super) fn resource_statistics_document(
    resource: &ResourceObject,
) -> Option<StatisticsDocument> {
    if resource.deleted || resource.system_to.is_some() {
        return None;
    }
    let mut fields = BTreeMap::new();
    for field in [
        "id",
        "kind",
        "version",
        "system_from",
        "system_to",
        "deleted",
    ] {
        if let Some(value) = resource_field(resource, field) {
            fields.insert(field.into(), statistics_value(&value));
        }
    }
    let valid_from = resource
        .attributes
        .get("valid_from")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(i64::MIN);
    fields.insert(
        "valid_from".into(),
        statistics_value(&serde_json::json!(valid_from)),
    );
    if let Some(valid_to) = resource.attributes.get("valid_to") {
        fields.insert("valid_to".into(), statistics_value(valid_to));
    }
    for (name, value) in &resource.attributes {
        fields.insert(format!("attr.{name}"), statistics_value(value));
    }
    Some(StatisticsDocument {
        fields,
        identities: BTreeSet::new(),
        valid_time: Some(ValidTimeInterval {
            start: valid_from,
            end: resource
                .attributes
                .get("valid_to")
                .and_then(serde_json::Value::as_i64),
        }),
    })
}

pub(super) fn evidence_statistics_document(evidence: &Evidence) -> StatisticsDocument {
    let fields = [
        "id",
        "artifact_id",
        "artifact_version",
        "artifact_system_from",
        "artifact_uri",
        "content_hash",
        "locator",
        "trust",
        "commit_seq",
    ]
    .into_iter()
    .filter_map(|field| {
        evidence_field(evidence, field).map(|value| (field.into(), statistics_value(&value)))
    })
    .collect();
    StatisticsDocument {
        fields,
        identities: BTreeSet::new(),
        valid_time: None,
    }
}

#[cfg(test)]
pub(super) fn apply_durable_record(state: &mut State, record: DurableRecord) -> Result<()> {
    apply_durable_record_with_replay_memory(state, record, None)
}

pub(super) fn apply_durable_record_with_replay_memory(
    state: &mut State,
    record: DurableRecord,
    replay_memory: Option<&memory_consolidation_memory::MemoryConsolidationMemory>,
) -> Result<()> {
    match record {
        DurableRecord::Knowledge(record) => apply_record(state, *record),
        DurableRecord::Management(record) => apply_management_record(state, *record),
        DurableRecord::Integration(record) => {
            apply_integration_record_with_replay_memory(state, *record, replay_memory)
        }
    }
}

fn advance_replayable_index_catalog(state: &State, commit_seq: CommitSeq) -> Result<()> {
    // Delta-aware providers reconstruct their overlay from the durable authority on open.
    // Eventually consistent derived results must never inherit this coverage watermark.
    state
        .catalog
        .index_catalog
        .advance_replayable(commit_seq)
        .map_err(integration_corruption)
}

fn advance_lifecycle_target(
    state: &State,
    index_id: &IndexId,
    generation: Generation,
    commit_seq: CommitSeq,
) -> Result<()> {
    advance_replayable_index_catalog(state, commit_seq)?;
    state
        .catalog
        .index_catalog
        .advance_generation(index_id, generation, commit_seq)
        .map_err(integration_corruption)?;
    Ok(())
}

pub(super) fn validate_next_sequence(
    state: &State,
    format_version: u16,
    commit_seq: u64,
) -> Result<()> {
    if format_version != 1 {
        return Err(Error::IncompatibleFormat(format!(
            "transaction version {format_version}"
        )));
    }
    if commit_seq != state.commit_seq + 1 {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!(
                "non-contiguous commit sequence: expected {}, got {commit_seq}",
                state.commit_seq + 1
            ),
        });
    }
    Ok(())
}

pub(super) fn apply_record(state: &mut State, record: TransactionRecord) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
    observation_quarantine::validate_observation_shape(&record.observation)?;
    artifact_evidence::validate_record(state, &record)?;
    let claim_ids = record.claim.iter().map(|item| item.id.clone()).collect();
    let response = IngestResponse {
        status: record.observation.status,
        external_observation_id: record.observation.id.clone(),
        claim_ids,
        commit_seq: record.commit_seq,
        violations: record.observation.violations.clone(),
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state.knowledge.idempotency.insert(
        (
            record.observation.tenant_id.clone(),
            record.observation.idempotency_key.clone(),
        ),
        response,
    );
    state
        .knowledge
        .observations
        .insert(record.observation.id.clone(), record.observation);
    if let Some(evidence) = &record.evidence {
        let document = evidence_statistics_document(evidence);
        state
            .catalog
            .statistics
            .replace(
                &evidence.tenant_id,
                StatisticsDomain::Evidence,
                None,
                Some(&document),
            )
            .map_err(integration_corruption)?;
    }
    if let Some(evidence) = record.evidence {
        state
            .knowledge
            .evidence
            .insert(evidence.id.clone(), evidence);
    }
    if let Some(claim) = &record.claim
        && let Some(document) = claim_statistics_document(claim)
    {
        state
            .catalog
            .statistics
            .replace(
                &claim.tenant_id,
                StatisticsDomain::Claim,
                None,
                Some(&document),
            )
            .map_err(integration_corruption)?;
    }
    if let Some(claim) = record.claim {
        state.knowledge.claim_versions.push(claim.clone());
        state.knowledge.claims.insert(claim.id.clone(), claim);
    }
    state.delivery.audits.push(record.audit);
    if let Some(outbox) = record.outbox {
        state.delivery.outbox.push(outbox);
    }
    state
        .catalog
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    advance_replayable_index_catalog(state, CommitSeq(record.commit_seq))
}

pub(super) fn apply_management_record(state: &mut State, record: ManagementRecord) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
    match &record.operation {
        ManagementOperation::ExpireObservation {
            observation_id,
            expected_commit_seq,
            expected_status,
            expected_expires_at,
            expected_policy_version,
        } => {
            observation_quarantine::validate_expiration_envelope(&record)?;
            let previous = state
                .knowledge
                .observations
                .get(observation_id)
                .filter(|observation| observation.tenant_id == record.tenant_id)
                .ok_or_else(|| {
                    corrupt_message(format!(
                        "observation expiration target {observation_id} does not exist"
                    ))
                })?;
            let next = observation_quarantine::expire_observation(
                previous,
                *expected_commit_seq,
                *expected_status,
                *expected_expires_at,
                *expected_policy_version,
                record.commit_seq,
            )?;
            state
                .knowledge
                .observations
                .insert(observation_id.clone(), next);
        }
        ManagementOperation::ExpireObservationBatch {
            cutoff,
            transitions,
        } => {
            observation_quarantine::validate_batch_envelope(&record)?;
            observation_quarantine::apply_expiry_batch(
                state,
                &record.tenant_id,
                record.commit_seq,
                *cutoff,
                transitions,
            )?;
        }
        ManagementOperation::ApplyContradiction { .. } => {
            contradiction::apply_durable(state, &record)?;
        }
        ManagementOperation::ClaimBatchTransition {
            transitions,
            new_status,
            reason,
        } => {
            claim_batch_transition::validate_durable_envelope(&record)?;
            claim_batch_transition::apply_durable(
                state,
                &record.tenant_id,
                record.commit_seq,
                transitions,
                *new_status,
                reason,
            )?;
        }
        ManagementOperation::ClaimTransition {
            claim_id,
            expected_system_from,
            new_status,
            superseded_by,
            ..
        } => {
            let current = state
                .knowledge
                .claims
                .get(claim_id)
                .filter(|claim| claim.tenant_id == record.tenant_id)
                .cloned()
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} does not exist"),
                })?;
            contradiction::ensure_claim_transition_is_unblocked(state, claim_id, *new_status)
                .map_err(|error| corrupt_message(error.to_string()))?;
            if current.system_from != *expected_system_from || current.system_to.is_some() {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} version mismatch"),
                });
            }
            claim_lifecycle::validate_transition(
                current.status,
                *new_status,
                superseded_by.as_deref(),
            )
            .map_err(|violation| corrupt_message(violation.message(current.status, *new_status)))?;
            let before_statistics = claim_statistics_document(&current);
            let previous = state
                .knowledge
                .claim_versions
                .iter_mut()
                .rev()
                .find(|claim| claim.id == *claim_id && claim.system_to.is_none())
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} has no open history version"),
                })?;
            previous.system_to = Some(record.commit_seq);
            let mut next = current;
            next.status = *new_status;
            next.system_from = record.commit_seq;
            next.system_to = None;
            next.superseded_by.clone_from(superseded_by);
            let after_statistics = claim_statistics_document(&next);
            state
                .catalog
                .statistics
                .replace(
                    &record.tenant_id,
                    StatisticsDomain::Claim,
                    before_statistics.as_ref(),
                    after_statistics.as_ref(),
                )
                .map_err(integration_corruption)?;
            state.knowledge.claim_versions.push(next.clone());
            state.knowledge.claims.insert(claim_id.clone(), next);
        }
        ManagementOperation::RegisterContext { context } => {
            if context.tenant_id != record.tenant_id {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "context tenant does not match transaction tenant".into(),
                });
            }
            validate_context_record(context)?;
            state.semantic.active_contexts.insert(
                (record.tenant_id.clone(), context.context_id.clone()),
                context.content_hash.clone(),
            );
            state.semantic.contexts.insert(
                (record.tenant_id.clone(), context.content_hash.clone()),
                context.clone(),
            );
        }
        ManagementOperation::RegisterShapeSet { shape_set } => {
            if shape_set.tenant_id != record.tenant_id
                || shape_set.shape_set_id.trim().is_empty()
                || shape_set.generation == 0
                || shape_set.active
            {
                return Err(corrupt_message(
                    "ShapeSet registration metadata is inconsistent",
                ));
            }
            let compiled = compile_shapes(&shape_set.document, SemanticLimits::default())
                .map_err(integration_corruption)?;
            let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
            if actual_digest != shape_set.content_hash
                || actual_digest != shape_set.compiled_digest
                || compiled.profile != shape_set.processing_profile
            {
                return Err(corrupt_message(
                    "ShapeSet compiler proof does not match durable metadata",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                shape_set.shape_set_id.clone(),
                shape_set.generation,
            );
            if state.semantic.shape_sets.contains_key(&key)
                || state
                    .semantic
                    .shape_sets
                    .keys()
                    .filter(|(owner, id, _)| {
                        owner == &record.tenant_id && id == &shape_set.shape_set_id
                    })
                    .any(|(_, _, generation)| *generation >= shape_set.generation)
            {
                return Err(corrupt_message(
                    "ShapeSet generation is duplicate or non-monotonic",
                ));
            }
            state.semantic.compiled_shapes.insert(key.clone(), compiled);
            state.semantic.shape_sets.insert(key, shape_set.clone());
        }
        ManagementOperation::ActivateShapeSet {
            shape_set_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), shape_set_id.clone());
            let actual_active = state.semantic.active_shape_sets.get(&active_key).copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "ShapeSet activation expectation does not match durable state",
                ));
            }
            let target_key = (record.tenant_id.clone(), shape_set_id.clone(), *generation);
            if !state.semantic.compiled_shapes.contains_key(&target_key) {
                return Err(corrupt_message(
                    "ShapeSet activation target has no compiled program",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .semantic
                    .shape_sets
                    .get_mut(&(record.tenant_id.clone(), shape_set_id.clone(), previous))
                    .ok_or_else(|| corrupt_message("active ShapeSet generation record is missing"))?
                    .active = false;
            }
            state
                .semantic
                .shape_sets
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("ShapeSet activation target is missing"))?
                .active = true;
            state
                .semantic
                .active_shape_sets
                .insert(active_key, *generation);
        }
        ManagementOperation::RegisterOntology { ontology } => {
            if ontology.tenant_id != record.tenant_id
                || ontology.ontology_id.trim().is_empty()
                || ontology.generation == 0
                || ontology.active
            {
                return Err(corrupt_message(
                    "Ontology registration metadata is inconsistent",
                ));
            }
            let compiled = compile_ontology(
                &ontology.document,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            )
            .map_err(integration_corruption)?;
            let actual_digest = digest_string(&compiled.digest);
            if actual_digest != ontology.content_hash
                || actual_digest != ontology.compiled_digest
                || compiled.profile != ontology.processing_profile
            {
                return Err(corrupt_message(
                    "Ontology compiler proof does not match durable metadata",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                ontology.ontology_id.clone(),
                ontology.generation,
            );
            validate_new_schema_generation(
                state.semantic.ontologies.keys(),
                &key,
                "Ontology generation is duplicate or non-monotonic",
            )?;
            state
                .semantic
                .compiled_ontologies
                .insert(key.clone(), compiled);
            state.semantic.ontologies.insert(key, ontology.clone());
        }
        ManagementOperation::ActivateOntology {
            ontology_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), ontology_id.clone());
            let actual_active = state.semantic.active_ontologies.get(&active_key).copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "Ontology activation expectation does not match durable state",
                ));
            }
            let target_key = (record.tenant_id.clone(), ontology_id.clone(), *generation);
            if !state.semantic.compiled_ontologies.contains_key(&target_key) {
                return Err(corrupt_message(
                    "Ontology activation target has no compiled program",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .semantic
                    .ontologies
                    .get_mut(&(record.tenant_id.clone(), ontology_id.clone(), previous))
                    .ok_or_else(|| corrupt_message("active Ontology generation is missing"))?
                    .active = false;
            }
            state
                .semantic
                .ontologies
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("Ontology activation target is missing"))?
                .active = true;
            state
                .semantic
                .active_ontologies
                .insert(active_key, *generation);
        }
        ManagementOperation::RegisterProjectionSet { projection_set } => {
            if projection_set.tenant_id != record.tenant_id
                || projection_set.projection_set_id.trim().is_empty()
                || projection_set.generation == 0
                || projection_set.status != ProjectionGenerationStatus::Registered
                || projection_set.build_snapshot.is_some()
                || projection_set.row_count != 0
                || projection_set.failure_count != 0
                || projection_set.result_digest.is_some()
            {
                return Err(corrupt_message(
                    "ProjectionSet registration metadata is inconsistent",
                ));
            }
            let compiled = compile_projection(&projection_set.document, SemanticLimits::default())
                .map_err(integration_corruption)?;
            let actual_digest = digest_string(&compiled.digest);
            if actual_digest != projection_set.content_hash
                || actual_digest != projection_set.compiled_digest
                || compiled.profile != projection_set.processing_profile
            {
                return Err(corrupt_message(
                    "ProjectionSet compiler proof does not match durable metadata",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                projection_set.projection_set_id.clone(),
                projection_set.generation,
            );
            validate_new_schema_generation(
                state.semantic.projection_sets.keys(),
                &key,
                "ProjectionSet generation is duplicate or non-monotonic",
            )?;
            state
                .semantic
                .compiled_projection_sets
                .insert(key.clone(), compiled);
            state
                .semantic
                .projection_sets
                .insert(key, projection_set.clone());
        }
        ManagementOperation::BuildProjectionSet {
            projection_set_id,
            generation,
            snapshot_seq,
            rows,
            failure_count,
            result_digest,
        } => {
            if *snapshot_seq != state.commit_seq {
                return Err(corrupt_message(
                    "ProjectionSet build snapshot does not match durable head",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                projection_set_id.clone(),
                *generation,
            );
            let compiled = state
                .semantic
                .compiled_projection_sets
                .get(&key)
                .ok_or_else(|| corrupt_message("ProjectionSet build target is missing"))?;
            if state
                .semantic
                .projection_sets
                .get(&key)
                .is_none_or(|value| value.status != ProjectionGenerationStatus::Registered)
            {
                return Err(corrupt_message(
                    "ProjectionSet build target is not registered",
                ));
            }
            let (expected_rows, expected_failures) = project_snapshot(
                state,
                &record.tenant_id,
                projection_set_id,
                *generation,
                compiled,
                record.commit_seq,
                Deadline::after(Duration::from_secs(30)),
            )?;
            if expected_failures != *failure_count
                || projection_result_digest(&expected_rows)? != *result_digest
                || projection_result_digest(rows)? != *result_digest
            {
                return Err(corrupt_message(
                    "ProjectionSet build proof does not match canonical snapshot",
                ));
            }
            let target = state
                .semantic
                .projection_sets
                .get_mut(&key)
                .ok_or_else(|| corrupt_message("ProjectionSet build target is missing"))?;
            target.build_snapshot = Some(*snapshot_seq);
            target.row_count = rows.len();
            target.failure_count = *failure_count;
            target.result_digest = Some(result_digest.clone());
            target.status = if *failure_count == 0 {
                ProjectionGenerationStatus::Ready
            } else {
                ProjectionGenerationStatus::Failed
            };
            if *failure_count == 0 {
                state.semantic.projection_rows.extend(rows.iter().cloned());
            } else if !rows.is_empty() {
                return Err(corrupt_message(
                    "failed ProjectionSet build contains partial rows",
                ));
            }
        }
        ManagementOperation::ActivateProjectionSet {
            projection_set_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), projection_set_id.clone());
            let actual_active = state
                .semantic
                .active_projection_sets
                .get(&active_key)
                .copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "ProjectionSet activation expectation does not match durable state",
                ));
            }
            let target_key = (
                record.tenant_id.clone(),
                projection_set_id.clone(),
                *generation,
            );
            let target_status = state
                .semantic
                .projection_sets
                .get(&target_key)
                .map(|value| value.status)
                .ok_or_else(|| corrupt_message("ProjectionSet activation target is missing"))?;
            if !matches!(
                target_status,
                ProjectionGenerationStatus::Ready | ProjectionGenerationStatus::Retired
            ) {
                return Err(corrupt_message(
                    "ProjectionSet activation target is not ready",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .semantic
                    .projection_sets
                    .get_mut(&(
                        record.tenant_id.clone(),
                        projection_set_id.clone(),
                        previous,
                    ))
                    .ok_or_else(|| corrupt_message("active ProjectionSet is missing"))?
                    .status = ProjectionGenerationStatus::Retired;
            }
            state
                .semantic
                .projection_sets
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("ProjectionSet activation target is missing"))?
                .status = ProjectionGenerationStatus::Active;
            state
                .semantic
                .active_projection_sets
                .insert(active_key, *generation);
        }
    }
    let response = ManagementResponse {
        commit_seq: record.commit_seq,
        resource_id: record.outbox.aggregate_id.clone(),
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state
        .knowledge
        .management_idempotency
        .insert((record.tenant_id.clone(), record.idempotency_key), response);
    state.delivery.audits.push(record.audit);
    state.delivery.outbox.push(record.outbox);
    state
        .catalog
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    advance_replayable_index_catalog(state, CommitSeq(record.commit_seq))
}

pub(super) fn apply_integration_record(state: &mut State, record: IntegrationRecord) -> Result<()> {
    apply_integration_record_with_replay_memory(state, record, None)
}

fn apply_integration_record_with_replay_memory(
    state: &mut State,
    record: IntegrationRecord,
    replay_memory: Option<&memory_consolidation_memory::MemoryConsolidationMemory>,
) -> Result<()> {
    apply_integration_record_inner(state, record, replay_memory, None)
}

pub(super) fn apply_integration_record_with_retention_admission(
    state: &mut State,
    record: IntegrationRecord,
    admission: Option<retention_catalog_admission::CatalogAdmission>,
) -> Result<()> {
    apply_integration_record_inner(state, record, None, admission)
}

fn apply_integration_record_inner(
    state: &mut State,
    record: IntegrationRecord,
    replay_memory: Option<&memory_consolidation_memory::MemoryConsolidationMemory>,
    mut admission: Option<retention_catalog_admission::CatalogAdmission>,
) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
    if let Some(admission) = &admission {
        admission.validate(&record.operation, record.commit_seq)?;
    }
    let replay_key = (record.tenant_id.clone(), record.idempotency_key.clone());
    if state
        .resource
        .integration_idempotency
        .contains_key(&replay_key)
        || state
            .resource
            .integration_request_digests
            .contains_key(&replay_key)
    {
        return Err(corrupt_message(
            "integration record repeats a durable idempotency key",
        ));
    }
    if record.request_digest.as_deref().is_some_and(|digest| {
        digest.len() != 64
            || !digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }) {
        return Err(corrupt_message(
            "integration request digest is not canonical lowercase hexadecimal",
        ));
    }
    let (id, version) = match &record.operation {
        IntegrationOperation::UpsertSemanticDocument {
            document,
            derived,
            rows,
        } => {
            apply_semantic_document(
                state,
                &record.tenant_id,
                document,
                derived,
                rows,
                record.commit_seq,
            )?;
            (document.id.clone(), document.version)
        }
        IntegrationOperation::UpsertResource { object }
        | IntegrationOperation::DeleteResource { object } => {
            validate_owned(&record.tenant_id, &object.tenant_id, &object.id)?;
            object
                .payload
                .validate_persisted()
                .map_err(integration_corruption)?;
            if !object.deleted {
                validate_resource_references(state, &record.tenant_id, &object.payload)
                    .map_err(as_corruption)?;
            }
            validate_entity_identity(state, &record.tenant_id, &object.id, &object.payload)
                .map_err(as_corruption)?;
            let before_statistics = state
                .resource
                .resources
                .get(&object.id)
                .and_then(resource_statistics_document);
            let after_statistics = resource_statistics_document(object);
            close_resource_version(state, object, record.commit_seq)?;
            state.resource.resource_versions.push(object.clone());
            state
                .resource
                .resources
                .insert(object.id.clone(), object.clone());
            state
                .catalog
                .statistics
                .replace(
                    &record.tenant_id,
                    StatisticsDomain::Resource,
                    before_statistics.as_ref(),
                    after_statistics.as_ref(),
                )
                .map_err(integration_corruption)?;
            (object.id.clone(), object.version)
        }
        IntegrationOperation::ApplyArtifactRetention { application } => {
            retention::apply(state, &record.tenant_id, record.commit_seq, application)?
        }
        IntegrationOperation::ApplyDeletionRevision { application } => {
            deletion_ledger::revision::validate_shape(
                &record.tenant_id,
                record.commit_seq,
                application,
            )?;
            (
                application.record.deletion_id.clone(),
                application.record.revision,
            )
        }
        IntegrationOperation::ApplyDeletionRetry { application } => {
            deletion_ledger::retry::validate_shape(
                &record.tenant_id,
                record.commit_seq,
                application,
            )?;
            (
                application.deletion_id.clone(),
                u64::from(application.attempt),
            )
        }
        IntegrationOperation::UpsertMemory { memory }
        | IntegrationOperation::DeleteMemory { memory } => {
            validate_owned(&record.tenant_id, &memory.tenant_id, &memory.id)?;
            for id in &memory.provenance_ids {
                if state
                    .resource
                    .provenance
                    .get(id)
                    .is_none_or(|item| item.tenant_id != record.tenant_id)
                {
                    return Err(corrupt_message(format!(
                        "memory {} has an invalid provenance reference",
                        memory.id
                    )));
                }
            }
            memory_ttl::validate_expiration_transition(state, memory)?;
            close_memory_version(state, memory, record.commit_seq)?;
            memory_ttl::apply_expiration_transition(state, memory);
            state.resource.memory_versions.push(memory.clone());
            state
                .resource
                .memories
                .insert(memory.id.clone(), memory.clone());
            (memory.id.clone(), memory.version)
        }
        IntegrationOperation::ExpireMemoryBatch { batch } => {
            memory_ttl::validate_batch_envelope(&record)?;
            let replay_key = (record.tenant_id.clone(), record.idempotency_key.clone());
            if state
                .resource
                .memory_ttl_idempotency
                .contains_key(&replay_key)
                || state
                    .resource
                    .integration_idempotency
                    .contains_key(&replay_key)
            {
                return Err(corrupt_message(
                    "memory TTL batch repeats a durable idempotency key",
                ));
            }
            memory_ttl::apply_expiry_batch(state, &record.tenant_id, record.commit_seq, batch)?;
            let response = memory_ttl::response_from_batch(&record, batch);
            state.resource.memory_ttl_idempotency.insert(
                replay_key,
                MemoryTtlReplayReceipt {
                    request_digest: batch.request_digest.clone(),
                    response,
                },
            );
            (
                batch.batch_id.clone(),
                u64::try_from(batch.transitions.len()).unwrap_or(u64::MAX),
            )
        }
        IntegrationOperation::RecordMemoryFeedback { feedback } => {
            memory_feedback::validate_feedback_transition(
                state,
                &record.tenant_id,
                record.commit_seq,
                feedback,
            )?;
            memory_feedback::apply_feedback_transition(state, feedback)?;
            (feedback.id.clone(), 1)
        }
        IntegrationOperation::ConsolidateMemory {
            consolidation,
            memory,
        } => {
            if let Some(replay_memory) = replay_memory {
                memory_consolidation::validate_consolidation_transition_with_replay_memory(
                    state,
                    &record.tenant_id,
                    record.commit_seq,
                    consolidation,
                    memory,
                    replay_memory,
                )?;
            } else {
                memory_consolidation::validate_consolidation_transition(
                    state,
                    &record.tenant_id,
                    record.commit_seq,
                    consolidation,
                    memory,
                )?;
            }
            memory_consolidation::apply_consolidation_transition(
                state,
                consolidation,
                memory,
                record.commit_seq,
            )?;
            (consolidation.id.clone(), 1)
        }
        IntegrationOperation::RegisterProvenance { reference } => {
            validate_owned(&record.tenant_id, &reference.tenant_id, &reference.id)?;
            if state.resource.provenance.contains_key(&reference.id) {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("duplicate provenance reference {}", reference.id),
                });
            }
            if state.resource.provenance.values().any(|item| {
                item.tenant_id == reference.tenant_id
                    && item.kind == reference.kind
                    && item.external_id == reference.external_id
                    && item.version == reference.version
            }) {
                return Err(corrupt_message("duplicate provenance identity"));
            }
            state
                .resource
                .provenance
                .insert(reference.id.clone(), reference.clone());
            (reference.id.clone(), 1)
        }
        IntegrationOperation::RecordExecution { receipt } => {
            validate_owned(&record.tenant_id, &receipt.tenant_id, &receipt.id)?;
            if state.resource.receipts.contains_key(&receipt.id) {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("duplicate execution receipt {}", receipt.id),
                });
            }
            if receipt.finished_at < receipt.started_at
                || receipt
                    .knowledge_snapshot
                    .is_some_and(|snapshot| snapshot >= record.commit_seq)
                || receipt.external_provenance_ids.iter().any(|id| {
                    state
                        .resource
                        .provenance
                        .get(id)
                        .is_none_or(|item| item.tenant_id != record.tenant_id)
                })
            {
                return Err(corrupt_message(format!(
                    "execution receipt {} has invalid time, snapshot or provenance",
                    receipt.id
                )));
            }
            state
                .resource
                .receipts
                .insert(receipt.id.clone(), receipt.clone());
            (receipt.id.clone(), 1)
        }
        IntegrationOperation::AckOutbox {
            consumer,
            acknowledged_seq,
        } => {
            let previous = state
                .delivery
                .outbox_cursors
                .get(&(record.tenant_id.clone(), consumer.clone()))
                .map_or(0, |item| item.acknowledged_seq);
            if *acknowledged_seq < previous || *acknowledged_seq >= record.commit_seq {
                return Err(corrupt_message("outbox cursor is not monotonic"));
            }
            let cursor = OutboxCursor {
                consumer: consumer.clone(),
                acknowledged_seq: *acknowledged_seq,
                commit_seq: record.commit_seq,
            };
            state
                .delivery
                .outbox_cursors
                .insert((record.tenant_id.clone(), consumer.clone()), cursor);
            (format!("outbox-cursor:{consumer}"), *acknowledged_seq)
        }
        IntegrationOperation::PublishIndexGeneration { generation } => {
            validate_index_generation(generation)?;
            state
                .catalog
                .index_catalog
                .publish_ready(generation.clone())
                .map_err(integration_corruption)?;
            (
                generation.descriptor.id.as_str().to_owned(),
                generation.descriptor.generation.0,
            )
        }
        IntegrationOperation::ActivateIndexGeneration { activation } => {
            advance_lifecycle_target(
                state,
                &activation.index_id,
                activation.current,
                CommitSeq(record.commit_seq),
            )?;
            let actual = state
                .catalog
                .index_catalog
                .activate(
                    &activation.index_id,
                    activation.current,
                    activation.previous,
                    CommitSeq(record.commit_seq),
                )
                .map_err(integration_corruption)?;
            if actual != *activation {
                return Err(corrupt_message("index activation payload is inconsistent"));
            }
            (
                activation.index_id.as_str().to_owned(),
                activation.current.0,
            )
        }
        IntegrationOperation::RollbackIndexGeneration { activation } => {
            let previous = activation.previous.ok_or_else(|| {
                corrupt_message("index rollback must declare the previous active generation")
            })?;
            advance_lifecycle_target(
                state,
                &activation.index_id,
                activation.current,
                CommitSeq(record.commit_seq),
            )?;
            let actual = state
                .catalog
                .index_catalog
                .rollback(
                    &activation.index_id,
                    activation.current,
                    previous,
                    CommitSeq(record.commit_seq),
                )
                .map_err(integration_corruption)?;
            if actual != *activation {
                return Err(corrupt_message("index rollback payload is inconsistent"));
            }
            (
                activation.index_id.as_str().to_owned(),
                activation.current.0,
            )
        }
        IntegrationOperation::ReclaimIndexGenerations { reclamation } => {
            if reclamation.commit_seq != CommitSeq(record.commit_seq) {
                return Err(corrupt_message(
                    "index reclamation payload has an invalid commit sequence",
                ));
            }
            advance_replayable_index_catalog(state, CommitSeq(record.commit_seq))?;
            if let Some(active) = state
                .catalog
                .index_catalog
                .active(&reclamation.index_id)
                .map_err(integration_corruption)?
            {
                state
                    .catalog
                    .index_catalog
                    .advance_generation(
                        &reclamation.index_id,
                        active.descriptor.generation,
                        CommitSeq(record.commit_seq),
                    )
                    .map_err(integration_corruption)?;
            }
            let actual = state
                .catalog
                .index_catalog
                .reclaim(
                    &reclamation.index_id,
                    &reclamation.generations,
                    CommitSeq(record.commit_seq),
                )
                .map_err(integration_corruption)?;
            if actual != *reclamation {
                return Err(corrupt_message("index reclamation payload is inconsistent"));
            }
            (
                reclamation.index_id.as_str().to_owned(),
                u64::try_from(reclamation.generations.len()).unwrap_or(u64::MAX),
            )
        }
        IntegrationOperation::RegisterRetentionGeneration { generation } => {
            if let Some(admission) = admission.take() {
                admission.apply(
                    &state.catalog.retention_catalog,
                    &record.operation,
                    record.commit_seq,
                )?
            } else {
                retention_catalog::register(
                    &state.catalog.retention_catalog,
                    generation,
                    record.commit_seq,
                )?
            }
        }
        IntegrationOperation::PublishRetentionGeneration { generation } => {
            if let Some(admission) = admission.take() {
                admission.apply(
                    &state.catalog.retention_catalog,
                    &record.operation,
                    record.commit_seq,
                )?
            } else {
                retention_catalog::publish_ready(
                    &state.catalog.retention_catalog,
                    generation,
                    record.commit_seq,
                )?
            }
        }
        IntegrationOperation::FailRetentionGeneration {
            generation,
            failure_code,
        } => {
            if let Some(admission) = admission.take() {
                admission.apply(
                    &state.catalog.retention_catalog,
                    &record.operation,
                    record.commit_seq,
                )?
            } else {
                retention_catalog::fail(
                    &state.catalog.retention_catalog,
                    *generation,
                    failure_code,
                )?
            }
        }
        IntegrationOperation::ActivateRetentionGeneration { activation } => {
            retention_catalog::activate(
                &state.catalog.retention_catalog,
                activation,
                record.commit_seq,
            )?
        }
        IntegrationOperation::RollbackRetentionGeneration { activation } => {
            retention_catalog::rollback(
                &state.catalog.retention_catalog,
                activation,
                record.commit_seq,
            )?
        }
        IntegrationOperation::ReclaimRetentionGenerations { reclamation } => {
            retention_catalog::reclaim(
                &state.catalog.retention_catalog,
                reclamation,
                record.commit_seq,
            )?
        }
        IntegrationOperation::DiscardFailedRetentionGenerations { discard } => {
            retention_catalog::discard_failed(
                &state.catalog.retention_catalog,
                discard,
                record.commit_seq,
            )?
        }
    };
    let response = ManagedWriteResponse {
        id,
        version,
        commit_seq: record.commit_seq,
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state
        .resource
        .integration_idempotency
        .insert(replay_key.clone(), response);
    if let Some(request_digest) = record.request_digest {
        state
            .resource
            .integration_request_digests
            .insert(replay_key, request_digest);
    }
    state.delivery.audits.push(record.audit);
    if let Some(outbox) = record.outbox {
        state.delivery.outbox.push(outbox);
    }
    state
        .catalog
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    advance_replayable_index_catalog(state, CommitSeq(record.commit_seq))
}

pub(super) fn validate_owned(tenant: &str, object_tenant: &str, id: &str) -> Result<()> {
    if tenant != object_tenant {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("object {id} tenant does not match transaction tenant"),
        });
    }
    Ok(())
}

pub(super) fn close_resource_version(
    state: &mut State,
    next: &ResourceObject,
    seq: u64,
) -> Result<()> {
    let current = state.resource.resources.get(&next.id);
    let expected_version = current.map_or(1, |item| item.version + 1);
    if next.version != expected_version || next.system_from != seq || next.system_to.is_some() {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("resource {} version interval is invalid", next.id),
        });
    }
    if current.is_some() {
        let previous = state
            .resource
            .resource_versions
            .iter_mut()
            .rev()
            .find(|item| item.id == next.id && item.system_to.is_none())
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: format!("resource {} has no open version", next.id),
            })?;
        previous.system_to = Some(seq);
    }
    Ok(())
}

pub(super) fn close_memory_version(state: &mut State, next: &MemoryRecord, seq: u64) -> Result<()> {
    let current = state.resource.memories.get(&next.id);
    let expected_version = current.map_or(1, |item| item.version + 1);
    if next.version != expected_version || next.system_from != seq || next.system_to.is_some() {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("memory {} version interval is invalid", next.id),
        });
    }
    if current.is_some() {
        let previous = state
            .resource
            .memory_versions
            .iter_mut()
            .rev()
            .find(|item| item.id == next.id && item.system_to.is_none())
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: format!("memory {} has no open version", next.id),
            })?;
        previous.system_to = Some(seq);
    }
    Ok(())
}
