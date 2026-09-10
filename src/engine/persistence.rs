use super::*;

pub(super) fn storage_record_batch(
    state: &State,
    record: &DurableRecord,
    history_complete: bool,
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
    authority::append_projection(state, record, &mut batch.mutations, history_complete)?;
    Ok(batch)
}

pub(super) fn publish_storage_record(
    storage: &LocalStorage,
    state: &State,
    record: &DurableRecord,
    history_complete: bool,
) -> Result<()> {
    let seq = record.commit_seq();
    let batch = storage_record_batch(state, record, history_complete)?;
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

pub(super) fn initialize_directory(path: &Path) -> Result<()> {
    fs::create_dir_all(path)?;
    let format_path = path.join("FORMAT");
    if !format_path.exists() {
        let temporary = path.join("FORMAT.tmp");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(FORMAT_CONTENT.as_bytes())?;
        file.sync_all()?;
        fs::rename(temporary, &format_path)?;
        fs::write(path.join("CURRENT"), b"wal/MANIFEST.json\n")?;
        OpenOptions::new().read(true).open(path)?.sync_all()?;
    }
    Ok(())
}

pub(super) fn validate_format(path: &Path) -> Result<()> {
    let actual = fs::read_to_string(path.join("FORMAT"))?;
    if actual != FORMAT_CONTENT {
        return Err(Error::IncompatibleFormat(actual));
    }
    Ok(())
}

pub(super) fn apply_durable_record(state: &mut State, record: DurableRecord) -> Result<()> {
    let seq = record.commit_seq();
    match record {
        DurableRecord::Knowledge(record) => apply_record(state, *record),
        DurableRecord::Management(record) => apply_management_record(state, *record),
        DurableRecord::Integration(record) => apply_integration_record(state, *record),
    }?;
    state
        .index_catalog
        .advance_all(CommitSeq(seq))
        .map_err(integration_corruption)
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
    state.idempotency.insert(
        (
            record.observation.tenant_id.clone(),
            record.observation.idempotency_key.clone(),
        ),
        response,
    );
    state
        .observations
        .insert(record.observation.id.clone(), record.observation);
    if let Some(evidence) = &record.evidence {
        let document = evidence_statistics_document(evidence);
        state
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
        state.evidence.insert(evidence.id.clone(), evidence);
    }
    if let Some(claim) = &record.claim
        && let Some(document) = claim_statistics_document(claim)
    {
        state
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
        state.claim_versions.push(claim.clone());
        state.claims.insert(claim.id.clone(), claim);
    }
    state.audits.push(record.audit);
    if let Some(outbox) = record.outbox {
        state.outbox.push(outbox);
    }
    state
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    Ok(())
}

pub(super) fn apply_management_record(state: &mut State, record: ManagementRecord) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
    match &record.operation {
        ManagementOperation::ClaimTransition {
            claim_id,
            expected_system_from,
            new_status,
            superseded_by,
            ..
        } => {
            let current = state
                .claims
                .get(claim_id)
                .filter(|claim| claim.tenant_id == record.tenant_id)
                .cloned()
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} does not exist"),
                })?;
            if current.system_from != *expected_system_from || current.system_to.is_some() {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} version mismatch"),
                });
            }
            let before_statistics = claim_statistics_document(&current);
            let previous = state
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
                .statistics
                .replace(
                    &record.tenant_id,
                    StatisticsDomain::Claim,
                    before_statistics.as_ref(),
                    after_statistics.as_ref(),
                )
                .map_err(integration_corruption)?;
            state.claim_versions.push(next.clone());
            state.claims.insert(claim_id.clone(), next);
        }
        ManagementOperation::RegisterContext { context } => {
            if context.tenant_id != record.tenant_id {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "context tenant does not match transaction tenant".into(),
                });
            }
            validate_context_record(context)?;
            state.active_contexts.insert(
                (record.tenant_id.clone(), context.context_id.clone()),
                context.content_hash.clone(),
            );
            state.contexts.insert(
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
            if state.shape_sets.contains_key(&key)
                || state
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
            state.compiled_shapes.insert(key.clone(), compiled);
            state.shape_sets.insert(key, shape_set.clone());
        }
        ManagementOperation::ActivateShapeSet {
            shape_set_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), shape_set_id.clone());
            let actual_active = state.active_shape_sets.get(&active_key).copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "ShapeSet activation expectation does not match durable state",
                ));
            }
            let target_key = (record.tenant_id.clone(), shape_set_id.clone(), *generation);
            if !state.compiled_shapes.contains_key(&target_key) {
                return Err(corrupt_message(
                    "ShapeSet activation target has no compiled program",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .shape_sets
                    .get_mut(&(record.tenant_id.clone(), shape_set_id.clone(), previous))
                    .ok_or_else(|| corrupt_message("active ShapeSet generation record is missing"))?
                    .active = false;
            }
            state
                .shape_sets
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("ShapeSet activation target is missing"))?
                .active = true;
            state.active_shape_sets.insert(active_key, *generation);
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
                state.ontologies.keys(),
                &key,
                "Ontology generation is duplicate or non-monotonic",
            )?;
            state.compiled_ontologies.insert(key.clone(), compiled);
            state.ontologies.insert(key, ontology.clone());
        }
        ManagementOperation::ActivateOntology {
            ontology_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), ontology_id.clone());
            let actual_active = state.active_ontologies.get(&active_key).copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "Ontology activation expectation does not match durable state",
                ));
            }
            let target_key = (record.tenant_id.clone(), ontology_id.clone(), *generation);
            if !state.compiled_ontologies.contains_key(&target_key) {
                return Err(corrupt_message(
                    "Ontology activation target has no compiled program",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .ontologies
                    .get_mut(&(record.tenant_id.clone(), ontology_id.clone(), previous))
                    .ok_or_else(|| corrupt_message("active Ontology generation is missing"))?
                    .active = false;
            }
            state
                .ontologies
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("Ontology activation target is missing"))?
                .active = true;
            state.active_ontologies.insert(active_key, *generation);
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
                state.projection_sets.keys(),
                &key,
                "ProjectionSet generation is duplicate or non-monotonic",
            )?;
            state.compiled_projection_sets.insert(key.clone(), compiled);
            state.projection_sets.insert(key, projection_set.clone());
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
                .compiled_projection_sets
                .get(&key)
                .ok_or_else(|| corrupt_message("ProjectionSet build target is missing"))?;
            if state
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
                state.projection_rows.extend(rows.iter().cloned());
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
            let actual_active = state.active_projection_sets.get(&active_key).copied();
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
                .projection_sets
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("ProjectionSet activation target is missing"))?
                .status = ProjectionGenerationStatus::Active;
            state.active_projection_sets.insert(active_key, *generation);
        }
    }
    let response = ManagementResponse {
        commit_seq: record.commit_seq,
        resource_id: record.outbox.aggregate_id.clone(),
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state
        .management_idempotency
        .insert((record.tenant_id.clone(), record.idempotency_key), response);
    state.audits.push(record.audit);
    state.outbox.push(record.outbox);
    state
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    Ok(())
}

pub(super) fn apply_integration_record(state: &mut State, record: IntegrationRecord) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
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
            object.payload.validate().map_err(integration_corruption)?;
            if !object.deleted {
                validate_resource_references(state, &record.tenant_id, &object.payload)
                    .map_err(as_corruption)?;
            }
            validate_entity_identity(state, &record.tenant_id, &object.id, &object.payload)
                .map_err(as_corruption)?;
            let before_statistics = state
                .resources
                .get(&object.id)
                .and_then(resource_statistics_document);
            let after_statistics = resource_statistics_document(object);
            close_resource_version(state, object, record.commit_seq)?;
            state.resource_versions.push(object.clone());
            state.resources.insert(object.id.clone(), object.clone());
            state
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
        IntegrationOperation::UpsertMemory { memory }
        | IntegrationOperation::DeleteMemory { memory } => {
            validate_owned(&record.tenant_id, &memory.tenant_id, &memory.id)?;
            for id in &memory.provenance_ids {
                if state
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
            close_memory_version(state, memory, record.commit_seq)?;
            state.memory_versions.push(memory.clone());
            state.memories.insert(memory.id.clone(), memory.clone());
            (memory.id.clone(), memory.version)
        }
        IntegrationOperation::RegisterProvenance { reference } => {
            validate_owned(&record.tenant_id, &reference.tenant_id, &reference.id)?;
            if state.provenance.contains_key(&reference.id) {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("duplicate provenance reference {}", reference.id),
                });
            }
            if state.provenance.values().any(|item| {
                item.tenant_id == reference.tenant_id
                    && item.kind == reference.kind
                    && item.external_id == reference.external_id
                    && item.version == reference.version
            }) {
                return Err(corrupt_message("duplicate provenance identity"));
            }
            state
                .provenance
                .insert(reference.id.clone(), reference.clone());
            (reference.id.clone(), 1)
        }
        IntegrationOperation::RecordExecution { receipt } => {
            validate_owned(&record.tenant_id, &receipt.tenant_id, &receipt.id)?;
            if state.receipts.contains_key(&receipt.id) {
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
            state.receipts.insert(receipt.id.clone(), receipt.clone());
            (receipt.id.clone(), 1)
        }
        IntegrationOperation::AckOutbox {
            consumer,
            acknowledged_seq,
        } => {
            let previous = state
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
                .outbox_cursors
                .insert((record.tenant_id.clone(), consumer.clone()), cursor);
            (format!("outbox-cursor:{consumer}"), *acknowledged_seq)
        }
        IntegrationOperation::PublishIndexGeneration { generation } => {
            validate_index_generation(generation)?;
            state
                .index_catalog
                .publish_ready(generation.clone())
                .map_err(integration_corruption)?;
            (
                generation.descriptor.id.as_str().to_owned(),
                generation.descriptor.generation.0,
            )
        }
        IntegrationOperation::ActivateIndexGeneration { activation } => {
            state
                .index_catalog
                .advance_all(CommitSeq(record.commit_seq))
                .map_err(integration_corruption)?;
            let actual = state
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
            state
                .index_catalog
                .advance_all(CommitSeq(record.commit_seq))
                .map_err(integration_corruption)?;
            let actual = state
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
            state
                .index_catalog
                .advance_all(CommitSeq(record.commit_seq))
                .map_err(integration_corruption)?;
            let actual = state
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
    };
    let response = ManagedWriteResponse {
        id,
        version,
        commit_seq: record.commit_seq,
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state
        .integration_idempotency
        .insert((record.tenant_id.clone(), record.idempotency_key), response);
    state.audits.push(record.audit);
    if let Some(outbox) = record.outbox {
        state.outbox.push(outbox);
    }
    state
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    Ok(())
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
    let current = state.resources.get(&next.id);
    let expected_version = current.map_or(1, |item| item.version + 1);
    if next.version != expected_version || next.system_from != seq || next.system_to.is_some() {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("resource {} version interval is invalid", next.id),
        });
    }
    if current.is_some() {
        let previous = state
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
    let current = state.memories.get(&next.id);
    let expected_version = current.map_or(1, |item| item.version + 1);
    if next.version != expected_version || next.system_from != seq || next.system_to.is_some() {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("memory {} version interval is invalid", next.id),
        });
    }
    if current.is_some() {
        let previous = state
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

pub(super) fn verify_records(records: &[DurableRecord]) -> Result<VerificationReport> {
    let mut state = State::default();
    for record in records.iter().cloned() {
        if let DurableRecord::Knowledge(knowledge) = &record
            && let Some(claim) = &knowledge.claim
        {
            let item = knowledge
                .evidence
                .as_ref()
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("claim {} has no evidence transaction", claim.id),
                })?;
            if !claim.evidence_ids.contains(&item.id) || claim.tenant_id != item.tenant_id {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("claim {} evidence linkage invalid", claim.id),
                });
            }
        }
        apply_durable_record(&mut state, record)?;
    }
    Ok(VerificationReport {
        valid: true,
        transaction_count: records.len(),
        commit_seq: records.last().map_or(0, DurableRecord::commit_seq),
        claims: state.claims.len(),
        evidence: state.evidence.len(),
    })
}
