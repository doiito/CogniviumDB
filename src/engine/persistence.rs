use super::*;

mod retention;

#[cfg(test)]
pub(super) fn storage_record_batch(
    record: &DurableRecord,
    history_complete: bool,
    authority: &dyn authority::AuthorityReadSnapshot,
) -> Result<MutationBatch> {
    let fixture_memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
    let mut owned =
        owned_storage_record_batch(record, history_complete, authority, &fixture_memory)?;
    owned.batch()?;
    Ok(std::mem::take(&mut owned.batch))
}

pub(super) struct OwnedStorageRecordBatch {
    batch: MutationBatch,
    _ownership: Option<cognivium_common::MemoryReservation>,
    review: Option<authority::WriteProjection>,
    _review_ownership: Option<cognivium_common::MemoryReservation>,
    sealed: bool,
    failed: bool,
}
impl std::fmt::Debug for OwnedStorageRecordBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedStorageRecordBatch")
            .field("mutations", &self.batch.mutations.len())
            .finish_non_exhaustive()
    }
}
impl OwnedStorageRecordBatch {
    /// Core/security appenders may mutate only before publication admission.
    pub(super) fn batch_mut(&mut self) -> Result<&mut MutationBatch> {
        if self.sealed || self.failed {
            return Err(Error::Conflict(
                "storage record batch is already sealed or failed".into(),
            ));
        }
        Ok(&mut self.batch)
    }
    /// Finalize after every core/security append, before the provider clones.
    /// Taking pending state also fences retries after errors or unwind.
    pub(super) fn batch(&mut self) -> Result<&MutationBatch> {
        if self.failed {
            return Err(Error::Conflict(
                "storage record batch is closed after failed admission".into(),
            ));
        }
        if !self.sealed {
            self.failed = true;
            if let Some(review) = self.review.take() {
                self._review_ownership = Some(review.finish(&mut self.batch.mutations)?);
            }
            self.sealed = true;
            self.failed = false;
        }
        Ok(&self.batch)
    }
}
pub(super) fn owned_storage_record_batch(
    record: &DurableRecord,
    history_complete: bool,
    authority: &dyn authority::AuthorityReadSnapshot,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<OwnedStorageRecordBatch> {
    owned_storage_record_batch_until(record, history_complete, authority, memory, None)
}

pub(super) fn owned_storage_record_batch_until(
    record: &DurableRecord,
    history_complete: bool,
    authority: &dyn authority::AuthorityReadSnapshot,
    memory: &cognivium_common::SharedMemoryBudget,
    deadline: Option<Deadline>,
) -> Result<OwnedStorageRecordBatch> {
    let ownership = security_record_memory::reserve(record, memory)?;
    let (batch, review) =
        storage_record_batch_inner(record, history_complete, authority, Some(memory), deadline)?;
    Ok(OwnedStorageRecordBatch {
        batch,
        _ownership: ownership,
        review,
        _review_ownership: None,
        sealed: false,
        failed: false,
    })
}

fn storage_record_batch_inner(
    record: &DurableRecord,
    history_complete: bool,
    authority: &dyn authority::AuthorityReadSnapshot,
    label_memory: Option<&cognivium_common::SharedMemoryBudget>,
    deadline: Option<Deadline>,
) -> Result<(MutationBatch, Option<authority::WriteProjection>)> {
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
    let (coverage_source, directory_coverage) = if history_complete {
        let mut source = authority.projection_source()?;
        let directory_prefix = authority.review_directory_prefix(source)?;
        source.append_record(record)?;
        let directory_coverage = directory_prefix
            .map(|prefix| prefix.advance(source))
            .transpose()?;
        (Some(source.digest()), directory_coverage)
    } else {
        (None, None)
    };
    let review = authority::append_projection(
        record,
        authority,
        &mut batch.mutations,
        coverage_source,
        directory_coverage,
        label_memory,
        deadline,
    )?;
    Ok((batch, review))
}

#[cfg(test)]
pub(super) fn publish_storage_record(
    storage: &LocalStorage,
    record: &DurableRecord,
    history_complete: bool,
    read_only: bool,
) -> Result<()> {
    let fixture_memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
    publish_storage_record_inner(
        storage,
        record,
        history_complete,
        read_only,
        Some(&fixture_memory),
        None,
    )
}
pub(super) fn publish_storage_record_with_memory(
    storage: &LocalStorage,
    record: &DurableRecord,
    history_complete: bool,
    read_only: bool,
    memory: &cognivium_common::SharedMemoryBudget,
    history_link: Option<authority::SecurityHistoryLink>,
) -> Result<()> {
    publish_storage_record_inner(
        storage,
        record,
        history_complete,
        read_only,
        Some(memory),
        history_link,
    )
}
fn publish_storage_record_inner(
    storage: &LocalStorage,
    record: &DurableRecord,
    history_complete: bool,
    read_only: bool,
    memory: Option<&cognivium_common::SharedMemoryBudget>,
    history_link: Option<authority::SecurityHistoryLink>,
) -> Result<()> {
    let seq = record.commit_seq();
    let head = storage.head().map_err(storage_error)?.0;
    let authority = authority::AuthorityRepository::capture_authority(storage, head, head)?;
    let memory = memory
        .ok_or_else(|| corrupt_message("storage record replay requires a parent memory account"))?;
    let _history_owner = if history_link.is_some() {
        Some(memory.reserve(4096).map_err(storage_error)?)
    } else {
        None
    };
    let mut batch =
        owned_storage_record_batch(record, history_complete, authority.as_ref(), memory)?;
    if let Some(link) = history_link {
        authority::append_security_history(batch.batch_mut()?, link, None)?;
    }
    if read_only {
        return storage
            .replay_read_only_verified(
                batch.batch()?,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .map_err(storage_error);
    }
    let prepared = storage.prepare(batch.batch()?).map_err(storage_error)?;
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

pub(super) fn validate_record_recovery_memory(
    record: &DurableRecord,
    encoded: usize,
    recovery_memory_hard_bytes: usize,
) -> Result<()> {
    let security_shape = crate::security_wire::record_decoder_shape(record, encoded)?;
    let decoder_bytes = security_shape.unwrap_or(crate::security_wire::HEADER_OWNER_BYTES);
    let required = cognivium_wal::WalRecoveryMemory::adapter_recovery_bytes(encoded, decoder_bytes)
        .map_err(storage_error)?;
    if required <= recovery_memory_hard_bytes {
        return Ok(());
    }
    Err(Error::Backpressure {
        code: match record {
            DurableRecord::Integration(record)
                if matches!(
                    record.operation,
                    IntegrationOperation::UpdateObjectLabels { .. }
                ) =>
            {
                "OBJECT_LABEL_RECOVERY_LIMIT"
            }
            _ if security_shape.is_some() => "OBJECT_SECURITY_RECOVERY_LIMIT",
            _ => "WAL_RECORD_RECOVERY_LIMIT",
        }
        .into(),
        message: "security record cannot fit configured recovery memory".into(),
    })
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
    validate_sequence(state, commit_seq)
}

fn validate_sequence(state: &State, commit_seq: u64) -> Result<()> {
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
    apply_record_with_knowledge_predecessor(state, record, None)
}

pub(super) fn apply_record_with_knowledge_predecessor(
    state: &mut State,
    record: TransactionRecord,
    predecessor: Option<&Observation>,
) -> Result<()> {
    apply_knowledge_entry(state, &record, predecessor)?;
    state
        .catalog
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    advance_replayable_index_catalog(state, CommitSeq(record.commit_seq))
}

// All children in a publication share the parent head. Advance the catalog
// and statistics watermark exactly once, in the caller.
pub(super) fn apply_knowledge_entry(
    state: &mut State,
    record: &TransactionRecord,
    predecessor: Option<&Observation>,
) -> Result<()> {
    validate_knowledge_sequence(state, record)?;
    if state.knowledge.idempotency.contains_key(&(
        record.observation.tenant_id.clone(),
        record.observation.idempotency_key.clone(),
    )) {
        return Err(corrupt_message(
            "knowledge record repeats a durable idempotency key",
        ));
    }
    observation_quarantine::validate_observation_shape(&record.observation)?;
    let observation_admission = state
        .knowledge
        .observations
        .prepare_apply(state.commit_seq, record)?;
    hook_rules::validate_knowledge_promotion_with_projection(
        state,
        record,
        predecessor,
        observation_admission.candidate_equality(),
    )?;
    artifact_evidence::validate_record(state, record)?;
    let evidence_admission = state
        .knowledge
        .evidence
        .prepare_apply(state.commit_seq, record)?;
    state.knowledge.observations.finish(observation_admission)?;
    if let Some(admission) = evidence_admission {
        state.knowledge.evidence.finish(admission)?;
    }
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
    if let Some(claim) = &record.claim {
        state.knowledge.install_claim(claim.clone())?;
    }
    state.delivery.audits.push(record.audit.clone());
    if let Some(outbox) = &record.outbox {
        state.delivery.outbox.push(outbox.clone());
    }
    Ok(())
}

fn validate_knowledge_sequence(state: &State, record: &TransactionRecord) -> Result<()> {
    if !record.supported_format_pair() {
        return Err(Error::IncompatibleFormat(format!(
            "knowledge transaction version {} does not match its Hook proof",
            record.format_version
        )));
    }
    validate_sequence(state, record.commit_seq)
}

pub(super) fn apply_management_record(state: &mut State, record: ManagementRecord) -> Result<()> {
    apply_management_record_with_admissions(state, record, ManagementApplyAdmissions::default())
}

#[derive(Default)]
pub(super) struct ManagementApplyAdmissions {
    pub context_catalog: Option<state::ContextCatalogAdmission>,
    pub context_prevalidated: bool,
    pub shape_set_catalog: Option<state::ShapeSetCatalogAdmission>,
    pub shape_set_prevalidated: bool,
    pub shape_set_active_catalog: Option<state::ShapeSetActiveCatalogAdmission>,
    pub ontology_catalog: Option<state::OntologyCatalogAdmission>,
    pub ontology_prevalidated: bool,
    pub ontology_active_catalog: Option<state::OntologyActiveCatalogAdmission>,
    pub projection_set_catalog: Option<state::ProjectionSetCatalogAdmission>,
    pub projection_set_prevalidated: bool,
    pub projection_set_active_catalog: Option<state::ProjectionSetActiveCatalogAdmission>,
    pub projection_rows: Option<state::ProjectionRowsAdmission>,
    pub projection_proof: Option<ProjectionBuildApplyProof>,
}

pub(super) fn apply_management_record_with_admissions(
    state: &mut State,
    mut record: ManagementRecord,
    admissions: ManagementApplyAdmissions,
) -> Result<()> {
    let advances_schema_catalog = matches!(
        &record.operation,
        ManagementOperation::RegisterContext { .. }
            | ManagementOperation::RegisterShapeSet { .. }
            | ManagementOperation::ActivateShapeSet { .. }
            | ManagementOperation::RegisterOntology { .. }
            | ManagementOperation::ActivateOntology { .. }
            | ManagementOperation::RegisterProjectionSet { .. }
            | ManagementOperation::BuildProjectionSet { .. }
            | ManagementOperation::ActivateProjectionSet { .. }
    );
    let ManagementApplyAdmissions {
        context_catalog,
        context_prevalidated,
        shape_set_catalog,
        shape_set_prevalidated,
        shape_set_active_catalog,
        ontology_catalog,
        ontology_prevalidated,
        ontology_active_catalog,
        projection_set_catalog,
        projection_set_prevalidated,
        projection_set_active_catalog,
        projection_rows,
        projection_proof,
    } = admissions;
    if !record.supported_format_pair() {
        return Err(Error::IncompatibleFormat(format!(
            "management transaction version {} does not match its Hook proof",
            record.format_version
        )));
    }
    validate_sequence(state, record.commit_seq)?;
    if state
        .knowledge
        .management_idempotency
        .contains_key(&(record.tenant_id.clone(), record.idempotency_key.clone()))
    {
        return Err(corrupt_message(
            "management record repeats a durable idempotency key",
        ));
    }
    if let Some(proof) = &projection_proof {
        proof.validate(&record)?;
    }
    hook_rules::validate_management_outbox_route(state, &record)?;
    let projection_prevalidated = projection_proof.is_some();
    match &record.operation {
        ManagementOperation::RegisterContext { context } => {
            semantic::validate_context_registration_envelope_fields(&record)?;
            if !context_prevalidated {
                semantic::validate_context_record_bounded(
                    context,
                    Deadline::after(Duration::from_secs(30)),
                    state.semantic.catalog_memory()?,
                )?;
            }
        }
        _ if context_prevalidated => {
            return Err(corrupt_message(
                "non-Context record carried a Context compiler proof",
            ));
        }
        _ => {}
    }
    let mut context_catalog = match &record.operation {
        ManagementOperation::RegisterContext { context } => {
            let admission = match context_catalog {
                Some(admission) => admission,
                None => state.semantic.prepare_context_catalog_admission(
                    &record.tenant_id,
                    context,
                    record.commit_seq,
                )?,
            };
            state.semantic.validate_context_catalog_admission(
                &admission,
                &record.tenant_id,
                context,
                record.commit_seq,
            )?;
            Some(admission)
        }
        _ if context_catalog.is_some() => {
            return Err(corrupt_message(
                "unexpected Context catalog memory admission",
            ));
        }
        _ => None,
    };
    let mut shape_set_catalog = match &record.operation {
        ManagementOperation::RegisterShapeSet { .. } => {
            semantic::validate_shape_set_registration_envelope_fields(&record)?;
            let admission = match shape_set_catalog {
                Some(admission) => admission,
                None if !shape_set_prevalidated => {
                    let compiled = shape_set_registration_memory::recovery_compiled_admission(
                        &record,
                        Deadline::after(Duration::from_secs(30)),
                        state.semantic.catalog_memory()?,
                    )?;
                    state
                        .semantic
                        .prepare_shape_set_catalog_admission(&record, compiled)?
                }
                None => {
                    return Err(corrupt_message(
                        "prevalidated ShapeSet registration is missing its catalog admission",
                    ));
                }
            };
            state
                .semantic
                .validate_shape_set_catalog_admission(&admission, &record)?;
            Some(admission)
        }
        _ if shape_set_catalog.is_some() || shape_set_prevalidated => {
            return Err(corrupt_message(
                "non-ShapeSet record carried ShapeSet compiler or catalog proof",
            ));
        }
        _ => None,
    };
    let mut shape_set_active_catalog = match &record.operation {
        ManagementOperation::ActivateShapeSet { .. } => {
            let admission = match shape_set_active_catalog {
                Some(admission) => admission,
                None => state
                    .semantic
                    .prepare_shape_set_active_catalog_admission(&record)?,
            };
            state
                .semantic
                .validate_shape_set_active_catalog_admission(&admission, &record)?;
            Some(admission)
        }
        _ if shape_set_active_catalog.is_some() => {
            return Err(corrupt_message(
                "non-ShapeSet activation carried an active catalog admission",
            ));
        }
        _ => None,
    };
    let mut ontology_catalog = match &record.operation {
        ManagementOperation::RegisterOntology { .. } => {
            if ontology_prevalidated {
                semantic::validate_ontology_registration_envelope_fields(&record)?;
            }
            let admission = match ontology_catalog {
                Some(admission) => admission,
                None if !ontology_prevalidated => {
                    let compiled = ontology_registration_memory::recovery_compiled_admission(
                        &record,
                        Deadline::after(Duration::from_secs(30)),
                        state.semantic.catalog_memory()?,
                    )?;
                    state
                        .semantic
                        .prepare_ontology_catalog_admission(&record, compiled)?
                }
                None => {
                    return Err(corrupt_message(
                        "prevalidated Ontology registration is missing its catalog admission",
                    ));
                }
            };
            state
                .semantic
                .validate_ontology_catalog_admission(&admission, &record)?;
            Some(admission)
        }
        _ if ontology_catalog.is_some() || ontology_prevalidated => {
            return Err(corrupt_message(
                "non-Ontology record carried Ontology compiler or catalog proof",
            ));
        }
        _ => None,
    };
    let mut ontology_active_catalog = match &record.operation {
        ManagementOperation::ActivateOntology { .. } => {
            let admission = match ontology_active_catalog {
                Some(admission) => admission,
                None => state
                    .semantic
                    .prepare_ontology_active_catalog_admission(&record)?,
            };
            state
                .semantic
                .validate_ontology_active_catalog_admission(&admission, &record)?;
            Some(admission)
        }
        _ if ontology_active_catalog.is_some() => {
            return Err(corrupt_message(
                "non-Ontology activation carried an active catalog admission",
            ));
        }
        _ => None,
    };
    let mut projection_set_catalog = match &record.operation {
        ManagementOperation::RegisterProjectionSet { .. } => {
            semantic::validate_projection_set_registration_envelope_fields(&record)?;
            let admission = match projection_set_catalog {
                Some(admission) => admission,
                None if !projection_set_prevalidated => {
                    let compiled = projection_set_registration_memory::recovery_compiled_admission(
                        &record,
                        Deadline::after(Duration::from_secs(30)),
                        state.semantic.catalog_memory()?,
                    )?;
                    state
                        .semantic
                        .prepare_projection_set_catalog_admission(&record, compiled)?
                }
                None => {
                    return Err(corrupt_message(
                        "prevalidated ProjectionSet registration is missing its catalog admission",
                    ));
                }
            };
            state
                .semantic
                .validate_projection_set_catalog_admission(&admission, &record)?;
            Some(admission)
        }
        _ if projection_set_catalog.is_some() || projection_set_prevalidated => {
            return Err(corrupt_message(
                "non-ProjectionSet registration carried compiler or catalog proof",
            ));
        }
        _ => None,
    };
    let mut projection_set_active_catalog = match &record.operation {
        ManagementOperation::ActivateProjectionSet { .. } => {
            let admission = match projection_set_active_catalog {
                Some(admission) => admission,
                None => state
                    .semantic
                    .prepare_projection_set_active_catalog_admission(&record)?,
            };
            state
                .semantic
                .validate_projection_set_active_catalog_admission(&admission, &record)?;
            Some(admission)
        }
        _ if projection_set_active_catalog.is_some() => {
            return Err(corrupt_message(
                "non-ProjectionSet activation carried an active catalog admission",
            ));
        }
        _ => None,
    };
    let mut projection_admission = match &record.operation {
        ManagementOperation::BuildProjectionSet {
            projection_set_id,
            generation,
            rows,
            failure_count,
            ..
        } if *failure_count == 0 && !rows.is_empty() => {
            let expected_bytes = typed_projection_rows_retained_bytes(rows)?;
            match projection_rows {
                Some(admission) => {
                    admission.validate(
                        &record.tenant_id,
                        projection_set_id,
                        *generation,
                        expected_bytes,
                    )?;
                    Some(admission)
                }
                None => state.semantic.prepare_projection_rows_admission(
                    &record.tenant_id,
                    projection_set_id,
                    *generation,
                    rows,
                )?,
            }
        }
        _ if projection_rows.is_some() => {
            return Err(corrupt_message(
                "unexpected ProjectionSet State memory admission",
            ));
        }
        _ => None,
    };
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
            observation_quarantine::validate_expiration_predecessor(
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
                .get_mut(observation_id)
                .expect("expiry predecessor validated under exclusive State access")
                .expire(record.commit_seq);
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
            let previous = state.knowledge.open_claim_ordinal(
                &record.tenant_id,
                claim_id,
                *expected_system_from,
            )?;
            state.knowledge.claim_versions[previous].system_to = Some(record.commit_seq);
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
            state.knowledge.install_claim(next)?;
        }
        ManagementOperation::RegisterContext { context } => {
            state.semantic.active_contexts.insert(
                (record.tenant_id.clone(), context.context_id.clone()),
                context.content_hash.clone(),
            );
            let replaced = state.semantic.contexts.insert(
                (record.tenant_id.clone(), context.content_hash.clone()),
                context.clone(),
            );
            state.semantic.install_context_catalog_admission(
                context_catalog.take().ok_or_else(|| {
                    corrupt_message("Context catalog owner is missing after proof validation")
                })?,
                replaced,
            )?;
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
            let (admitted_key, compiled, owner) =
                state.semantic.consume_shape_set_catalog_admission(
                    shape_set_catalog.take().ok_or_else(|| {
                        corrupt_message("ShapeSet catalog owner is missing after proof validation")
                    })?,
                    &record,
                )?;
            if admitted_key != key {
                return Err(corrupt_message(
                    "ShapeSet catalog admission key does not match durable generation",
                ));
            }
            state.semantic.compiled_shapes.insert(key.clone(), compiled);
            state
                .semantic
                .shape_sets
                .insert(key.clone(), shape_set.clone());
            state.semantic.install_shape_set_catalog_owner(key, owner);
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
            if !state.semantic.shape_sets.contains_key(&target_key) {
                return Err(corrupt_message("ShapeSet activation target is missing"));
            }
            if let Some(previous) = actual_active
                && !state.semantic.shape_sets.contains_key(&(
                    record.tenant_id.clone(),
                    shape_set_id.clone(),
                    previous,
                ))
            {
                return Err(corrupt_message(
                    "active ShapeSet generation record is missing",
                ));
            }
            let (admitted_key, active_owner) =
                state.semantic.consume_shape_set_active_catalog_admission(
                    shape_set_active_catalog.take().ok_or_else(|| {
                        corrupt_message(
                            "ShapeSet active catalog owner is missing after proof validation",
                        )
                    })?,
                    &record,
                )?;
            if admitted_key != active_key {
                return Err(corrupt_message(
                    "ShapeSet active catalog admission key does not match durable activation",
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
                .insert(active_key.clone(), *generation);
            state
                .semantic
                .install_shape_set_active_catalog_owner(active_key, active_owner)?;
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
            let (admitted_key, compiled, owner) =
                state.semantic.consume_ontology_catalog_admission(
                    ontology_catalog.take().ok_or_else(|| {
                        corrupt_message("Ontology catalog owner is missing after proof validation")
                    })?,
                    &record,
                )?;
            if admitted_key != key {
                return Err(corrupt_message(
                    "Ontology catalog admission key does not match durable generation",
                ));
            }
            state
                .semantic
                .compiled_ontologies
                .insert(key.clone(), compiled);
            state
                .semantic
                .ontologies
                .insert(key.clone(), ontology.clone());
            state.semantic.install_ontology_catalog_owner(key, owner);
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
            if !state.semantic.ontologies.contains_key(&target_key) {
                return Err(corrupt_message("Ontology activation target is missing"));
            }
            if let Some(previous) = actual_active
                && !state.semantic.ontologies.contains_key(&(
                    record.tenant_id.clone(),
                    ontology_id.clone(),
                    previous,
                ))
            {
                return Err(corrupt_message(
                    "active Ontology generation record is missing",
                ));
            }
            let (admitted_key, active_owner) =
                state.semantic.consume_ontology_active_catalog_admission(
                    ontology_active_catalog.take().ok_or_else(|| {
                        corrupt_message(
                            "Ontology active catalog owner is missing after proof validation",
                        )
                    })?,
                    &record,
                )?;
            if admitted_key != active_key {
                return Err(corrupt_message(
                    "Ontology active catalog admission key does not match durable activation",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .semantic
                    .ontologies
                    .get_mut(&(record.tenant_id.clone(), ontology_id.clone(), previous))
                    .ok_or_else(|| corrupt_message("active Ontology generation record is missing"))?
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
                .insert(active_key.clone(), *generation);
            state
                .semantic
                .install_ontology_active_catalog_owner(active_key, active_owner)?;
        }
        ManagementOperation::RegisterProjectionSet { projection_set } => {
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
            let (admitted_key, compiled, owner) =
                state.semantic.consume_projection_set_catalog_admission(
                    projection_set_catalog.take().ok_or_else(|| {
                        corrupt_message(
                            "ProjectionSet catalog owner is missing after proof validation",
                        )
                    })?,
                    &record,
                )?;
            if admitted_key != key {
                return Err(corrupt_message(
                    "ProjectionSet catalog admission key does not match durable registration",
                ));
            }
            state
                .semantic
                .compiled_projection_sets
                .insert(key.clone(), compiled);
            state
                .semantic
                .projection_sets
                .insert(key.clone(), projection_set.clone());
            state
                .semantic
                .install_projection_set_catalog_owner(key, owner);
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
            state.semantic.validate_projection_set_catalog_owner(&key)?;
            if !projection_prevalidated {
                let catalog_memory = state.semantic.catalog_memory()?.clone();
                let replay_deadline = Deadline::after(Duration::from_secs(30));
                let expected = project_snapshot(
                    state,
                    &record.tenant_id,
                    projection_set_id,
                    *generation,
                    compiled,
                    record.commit_seq,
                    replay_deadline,
                    &catalog_memory,
                )?;
                if expected.failure_count() != *failure_count
                    || projection_result_digest_bounded(
                        expected.rows(),
                        replay_deadline,
                        &catalog_memory,
                    )? != *result_digest
                    || projection_result_digest_bounded(rows, replay_deadline, &catalog_memory)?
                        != *result_digest
                {
                    return Err(corrupt_message(
                        "ProjectionSet build proof does not match canonical snapshot",
                    ));
                }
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
            if *failure_count != 0 && !rows.is_empty() {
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
                .map(|value| (value.status, value.build_snapshot))
                .ok_or_else(|| corrupt_message("ProjectionSet activation target is missing"))?;
            if !matches!(
                target_status.0,
                ProjectionGenerationStatus::Ready | ProjectionGenerationStatus::Retired
            ) {
                return Err(corrupt_message(
                    "ProjectionSet activation target is not ready",
                ));
            }
            if target_status.1.is_none() {
                return Err(corrupt_message(
                    "ProjectionSet activation target has no build snapshot",
                ));
            }
            if !state
                .semantic
                .compiled_projection_sets
                .contains_key(&target_key)
            {
                return Err(corrupt_message(
                    "ProjectionSet activation target has no compiled program",
                ));
            }
            if let Some(previous) = actual_active
                && !state.semantic.projection_sets.contains_key(&(
                    record.tenant_id.clone(),
                    projection_set_id.clone(),
                    previous,
                ))
            {
                return Err(corrupt_message("active ProjectionSet is missing"));
            }
            let (admitted_key, active_owner) = state
                .semantic
                .consume_projection_set_active_catalog_admission(
                    projection_set_active_catalog.take().ok_or_else(|| {
                        corrupt_message(
                            "ProjectionSet active catalog owner is missing after proof validation",
                        )
                    })?,
                    &record,
                )?;
            if admitted_key != active_key {
                return Err(corrupt_message(
                    "ProjectionSet active catalog admission key does not match durable activation",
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
                .insert(active_key.clone(), *generation);
            state
                .semantic
                .install_projection_set_active_catalog_owner(active_key, active_owner)?;
        }
    }
    if let ManagementOperation::BuildProjectionSet {
        rows,
        failure_count,
        ..
    } = &mut record.operation
        && *failure_count == 0
        && !rows.is_empty()
    {
        let admission = projection_admission.take().ok_or_else(|| {
            corrupt_message("ProjectionSet State row owner is missing after proof validation")
        })?;
        state
            .semantic
            .install_projection_rows_admission(admission)?;
        state.semantic.projection_rows.append(rows);
    }
    if projection_admission.is_some() {
        return Err(corrupt_message(
            "ProjectionSet State row owner was not installed",
        ));
    }
    if projection_set_catalog.is_some() {
        return Err(corrupt_message(
            "ProjectionSet catalog owner was not installed",
        ));
    }
    if context_catalog.is_some() {
        return Err(corrupt_message("Context catalog owner was not installed"));
    }
    if shape_set_catalog.is_some() {
        return Err(corrupt_message("ShapeSet catalog owner was not installed"));
    }
    if shape_set_active_catalog.is_some() {
        return Err(corrupt_message(
            "ShapeSet active catalog owner was not installed",
        ));
    }
    if ontology_catalog.is_some() {
        return Err(corrupt_message("Ontology catalog owner was not installed"));
    }
    if projection_set_active_catalog.is_some() {
        return Err(corrupt_message(
            "ProjectionSet active catalog owner was not installed",
        ));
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
    advance_replayable_index_catalog(state, CommitSeq(record.commit_seq))?;
    if advances_schema_catalog {
        state
            .semantic
            .advance_schema_catalog_revision(record.commit_seq)?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn apply_integration_record(state: &mut State, record: IntegrationRecord) -> Result<()> {
    apply_integration_record_with_replay_memory(state, record, None)
}

#[derive(Default)]
pub(super) struct IntegrationApplyAdmissions {
    pub(super) batch_admissions: Option<knowledge_batch::BatchAdmissions>,
    pub(super) retention: Option<retention_catalog_admission::CatalogAdmission>,
    pub(super) policy: Option<object_policy::SecurityAdmission>,
    pub(super) resource_write: Option<object_policy::ResourceWriteAdmission>,
    pub(super) hook: Option<cognivium_hook_ir::PreparedChange>,
    pub(super) hook_trust: Option<cognivium_hook_ir::PreparedTrustTransition>,
    pub(super) semantic_document: Option<state::SemanticDocumentStateAdmission>,
    pub(super) projection_rows: Option<state::ProjectionRowsDeltaAdmission>,
    pub(super) memory_state: Option<Vec<state::MemoryStateAdmission>>,
    pub(super) resource_catalog: Option<state::ResourceCatalogAdmission>,
    pub(super) consolidation_prevalidated: bool,
}

pub(super) fn prepare_memory_state_admissions(
    state: &State,
    record: &IntegrationRecord,
) -> Result<Option<Vec<state::MemoryStateAdmission>>> {
    match &record.operation {
        IntegrationOperation::UpsertMemory { memory }
        | IntegrationOperation::DeleteMemory { memory } => {
            Ok(Some(vec![state.resource.prepare_memory_state_admission(
                memory,
                record.commit_seq,
            )?]))
        }
        IntegrationOperation::ConsolidateMemory { memory, .. } => {
            Ok(Some(vec![state.resource.prepare_memory_state_admission(
                memory.as_ref(),
                record.commit_seq,
            )?]))
        }
        IntegrationOperation::ExpireMemoryBatch { batch } => {
            memory_ttl::prepare_state_admissions(state, &record.tenant_id, record.commit_seq, batch)
                .map(Some)
        }
        _ => Ok(None),
    }
}

pub(super) fn prepare_resource_catalog_admission(
    state: &State,
    record: &IntegrationRecord,
) -> Result<Option<state::ResourceCatalogAdmission>> {
    state
        .resource
        .prepare_resource_catalog_admission(&record.operation, record.commit_seq)
}

pub(super) fn prepare_semantic_document_state_admission(
    state: &State,
    record: &IntegrationRecord,
) -> Result<Option<state::SemanticDocumentStateAdmission>> {
    match &record.operation {
        IntegrationOperation::UpsertSemanticDocument {
            document, derived, ..
        } => state
            .semantic
            .prepare_semantic_document_state_admission(
                &record.tenant_id,
                document,
                derived,
                record.commit_seq,
            )
            .map(Some),
        _ => Ok(None),
    }
}

pub(super) fn prepare_projection_rows_delta_admission(
    state: &State,
    record: &IntegrationRecord,
) -> Result<Option<state::ProjectionRowsDeltaAdmission>> {
    match &record.operation {
        IntegrationOperation::UpsertSemanticDocument { document, rows, .. } if !rows.is_empty() => {
            state.semantic.prepare_projection_rows_delta_admission(
                &record.tenant_id,
                document,
                rows,
                record.commit_seq,
            )
        }
        _ => Ok(None),
    }
}

fn apply_integration_record_with_replay_memory(
    state: &mut State,
    record: IntegrationRecord,
    replay_memory: Option<&memory_consolidation_memory::MemoryConsolidationMemory>,
) -> Result<()> {
    apply_integration_record_inner(
        state,
        record,
        replay_memory,
        IntegrationApplyAdmissions::default(),
    )
}

#[cfg(test)]
pub(super) fn apply_integration_record_with_retention_admission(
    state: &mut State,
    record: IntegrationRecord,
    admission: Option<retention_catalog_admission::CatalogAdmission>,
) -> Result<()> {
    apply_integration_record_inner(
        state,
        record,
        None,
        IntegrationApplyAdmissions {
            retention: admission,
            ..IntegrationApplyAdmissions::default()
        },
    )
}

pub(super) fn apply_integration_record_with_admissions(
    state: &mut State,
    record: IntegrationRecord,
    admissions: IntegrationApplyAdmissions,
) -> Result<()> {
    apply_integration_record_inner(state, record, None, admissions)
}

fn apply_integration_record_inner(
    state: &mut State,
    mut record: IntegrationRecord,
    replay_memory: Option<&memory_consolidation_memory::MemoryConsolidationMemory>,
    admissions: IntegrationApplyAdmissions,
) -> Result<()> {
    let advances_replayable_indexes = !matches!(
        &record.operation,
        IntegrationOperation::RebindIndexGenerationArtifact { .. }
    );
    let IntegrationApplyAdmissions {
        batch_admissions,
        retention: mut admission,
        policy: mut policy_admission,
        resource_write: mut resource_write_admission,
        hook: mut hook_admission,
        hook_trust: hook_trust_admission,
        semantic_document: semantic_document_admission,
        projection_rows: projection_rows_admission,
        memory_state: memory_state_admission,
        resource_catalog: resource_catalog_admission,
        consolidation_prevalidated,
    } = admissions;
    if !record.supported_format_pair() {
        return Err(Error::IncompatibleFormat(
            "integration operation and format version differ".into(),
        ));
    }
    match (&record.operation, record.format_version) {
        (
            IntegrationOperation::RegisterRetentionGeneration { .. }
            | IntegrationOperation::PublishRetentionGeneration { .. },
            ENCRYPTED_RETENTION_RECORD_FORMAT,
        ) => validate_sequence(state, record.commit_seq)?,
        (IntegrationOperation::RotateHookTrust { .. }, 14) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (IntegrationOperation::RotateHookTrust { .. }, _) | (_, 14) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::UpsertSemanticDocument { .. }, 13) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (_, 13) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (
            IntegrationOperation::RegisterProvenance { .. }
            | IntegrationOperation::RecordExecution { .. },
            12,
        ) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (_, 12) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::AdjudicateMemoryFeedback { .. }, 11) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (_, 11) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::RecordMemoryFeedback { .. }, 10) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (_, 10) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::ConsolidateMemory { .. }, 9) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (_, 9) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (
            IntegrationOperation::UpsertMemory { .. } | IntegrationOperation::DeleteMemory { .. },
            8,
        ) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (_, 8) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::ExpireMemoryBatch { .. }, 7) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (_, 7) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::RebindIndexGenerationArtifact { .. }, 5) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (IntegrationOperation::RebindIndexGenerationArtifact { .. }, _) | (_, 5) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::RecordQueryAudit { .. }, 4) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (IntegrationOperation::RecordQueryAudit { .. }, _) | (_, 4) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (IntegrationOperation::PublishHookRule { .. }, 3) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (IntegrationOperation::PublishHookRule { .. }, _) | (_, 3) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (
            IntegrationOperation::CreateLabeledResource { .. }
            | IntegrationOperation::WriteAuthorizedResource { .. },
            2 | 6,
        ) => {
            validate_sequence(state, record.commit_seq)?;
        }
        (
            IntegrationOperation::CreateLabeledResource { .. }
            | IntegrationOperation::WriteAuthorizedResource { .. },
            _,
        )
        | (_, 2 | 6) => {
            return Err(Error::IncompatibleFormat(
                "integration operation and format version differ".into(),
            ));
        }
        (_, _) => validate_next_sequence(state, record.format_version, record.commit_seq)?,
    }
    if matches!(
        &record.operation,
        IntegrationOperation::ConsolidateMemory { .. }
    ) {
        memory_consolidation::validate_consolidation_envelope(&record, &record.audit.subject)?;
    }
    if matches!(
        &record.operation,
        IntegrationOperation::RecordMemoryFeedback { .. }
    ) {
        memory_feedback::validate_feedback_envelope(&record)?;
    }
    if matches!(
        &record.operation,
        IntegrationOperation::AdjudicateMemoryFeedback { .. }
    ) {
        memory_feedback_adjudication::validate_envelope(&record)?;
    }
    if matches!(
        &record.operation,
        IntegrationOperation::RegisterProvenance { .. }
            | IntegrationOperation::RecordExecution { .. }
    ) {
        provenance_execution::validate_envelope(&record)?;
    }
    if matches!(
        &record.operation,
        IntegrationOperation::UpsertSemanticDocument { .. }
    ) {
        encrypted_semantic::validate_envelope(&record)?;
    }
    hook_trust::validate_envelope(&record)?;
    hook_rules::validate_record_stamp(state, &record)?;
    hook_rules::validate_business_outbox_route(state, &record)?;
    hook_rules::validate_trigger_audit(state, &record)?;
    let security_outbox = match &record.operation {
        IntegrationOperation::CreateLabeledResource {
            security_outbox, ..
        } => Some(security_outbox.clone()),
        _ => None,
    };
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
    let mut semantic_document_admission = match (&record.operation, semantic_document_admission) {
        (
            IntegrationOperation::UpsertSemanticDocument {
                document, derived, ..
            },
            admission,
        ) => {
            let admission =
                match admission {
                    Some(admission) => admission,
                    None => prepare_semantic_document_state_admission(state, &record)?.ok_or_else(
                        || corrupt_message("semantic document State admission is missing"),
                    )?,
                };
            admission.validate(&record.tenant_id, document, derived, record.commit_seq)?;
            Some(admission)
        }
        (_, None) => None,
        (_, Some(_)) => {
            return Err(corrupt_message(
                "unexpected semantic document State admission",
            ));
        }
    };
    let mut projection_rows_admission = match (&record.operation, projection_rows_admission) {
        (IntegrationOperation::UpsertSemanticDocument { document, rows, .. }, admission)
            if !rows.is_empty() =>
        {
            let admission = match admission {
                Some(admission) => admission,
                None => {
                    prepare_projection_rows_delta_admission(state, &record)?.ok_or_else(|| {
                        corrupt_message("semantic document ProjectionSet delta owner is missing")
                    })?
                }
            };
            admission.validate(&record.tenant_id, document, rows, record.commit_seq)?;
            Some(admission)
        }
        (IntegrationOperation::UpsertSemanticDocument { .. }, None) => None,
        (_, None) => None,
        (_, Some(_)) => {
            return Err(corrupt_message(
                "unexpected semantic ProjectionSet delta admission",
            ));
        }
    };
    let direct_memory_state = match &record.operation {
        IntegrationOperation::UpsertMemory { memory }
        | IntegrationOperation::DeleteMemory { memory } => Some(memory),
        IntegrationOperation::ConsolidateMemory { memory, .. } => Some(memory.as_ref()),
        _ => None,
    };
    let mut memory_state_admission = if let Some(memory) = direct_memory_state {
        let admissions = match memory_state_admission {
            Some(admissions) => admissions,
            None => prepare_memory_state_admissions(state, &record)?
                .ok_or_else(|| corrupt_message("Memory State admission is missing"))?,
        };
        if admissions.len() != 1 {
            return Err(corrupt_message(
                "Memory State admission count differs from durable operation",
            ));
        }
        state.resource.validate_memory_state_admission(
            &admissions[0],
            memory,
            record.commit_seq,
        )?;
        Some(admissions)
    } else {
        match (&record.operation, memory_state_admission) {
            (IntegrationOperation::ExpireMemoryBatch { .. }, admission) => Some(match admission {
                Some(admissions) => admissions,
                None => prepare_memory_state_admissions(state, &record)?
                    .ok_or_else(|| corrupt_message("memory TTL State admissions are missing"))?,
            }),
            (_, None) => None,
            (_, Some(_)) => {
                return Err(corrupt_message("unexpected Memory State admission"));
            }
        }
    };
    let mut resource_catalog_admission = match (&record.operation, resource_catalog_admission) {
        (
            IntegrationOperation::RegisterProvenance { .. }
            | IntegrationOperation::RecordExecution { .. }
            | IntegrationOperation::AdjudicateMemoryFeedback { .. },
            admission,
        ) => Some(match admission {
            Some(admission) => admission,
            None => prepare_resource_catalog_admission(state, &record)?.ok_or_else(|| {
                corrupt_message("provenance/receipt State catalog admission is missing")
            })?,
        }),
        (_, None) => None,
        (_, Some(_)) => {
            return Err(corrupt_message(
                "unexpected provenance/receipt State catalog admission",
            ));
        }
    };
    let mut hook_trust_admission = match (&record.operation, hook_trust_admission) {
        (IntegrationOperation::RotateHookTrust { .. }, Some(admission)) => Some(admission),
        (IntegrationOperation::RotateHookTrust { .. }, None) => Some(
            hook_trust::prepare_replay(state, &record)?
                .ok_or_else(|| corrupt_message("Hook trust transition admission is missing"))?,
        ),
        (_, None) => None,
        (_, Some(_)) => {
            return Err(corrupt_message(
                "unexpected Hook trust transition admission",
            ));
        }
    };
    let (id, version) = match &record.operation {
        IntegrationOperation::IngestObservationBatch { publication } => {
            knowledge_batch::apply(state, &record, publication, batch_admissions)?;
            (publication.receipt.batch_key.clone(), 1)
        }
        IntegrationOperation::RecordQueryAudit { page } => {
            query_audit::validate(state, &record, page)?;
            (page.execution_id.clone(), u64::from(page.page_ordinal))
        }
        IntegrationOperation::PublishHookRule { change } => {
            let prepared = match hook_admission.take() {
                Some(prepared) => prepared,
                None => hook_rules::prepare_change(state, &record)?
                    .ok_or_else(|| corrupt_message("Hook admission is missing"))?,
            };
            let stamp = state
                .hooks
                .apply(prepared)
                .map_err(|_| corrupt_message("Hook predecessor differs"))?;
            (
                format!("hook:{}:{:?}", record.tenant_id, change.stage),
                stamp.generation,
            )
        }
        IntegrationOperation::RotateHookTrust { .. } => {
            let prepared = hook_trust_admission.take().ok_or_else(|| {
                corrupt_message("Hook trust transition admission is missing after proof")
            })?;
            let head = state
                .hooks
                .apply_trust_transition(prepared)
                .map_err(|_| corrupt_message("Hook trust transition predecessor differs"))?;
            (hook_trust::identity(&record.tenant_id), head.generation())
        }
        IntegrationOperation::CreateLabeledResource { object, .. } => {
            let prepared = match policy_admission.take() {
                Some(prepared) => prepared,
                None => state.object_policies.prepare_security(&record)?,
            };
            validate_owned(&record.tenant_id, &object.tenant_id, &object.id)?;
            object
                .payload
                .validate_persisted()
                .map_err(integration_corruption)?;
            validate_resource_references(state, &record.tenant_id, &object.payload)
                .map_err(as_corruption)?;
            validate_entity_identity(state, &record.tenant_id, &object.id, &object.payload)
                .map_err(as_corruption)?;
            if state.resource.resources.contains_key(&object.id)
                || object.version != 1
                || object.system_from != record.commit_seq
                || object.system_to.is_some()
                || object.deleted
            {
                return Err(corrupt_message(
                    "atomic creation resource predecessor differs",
                ));
            }
            state.object_policies.apply_security(prepared, &record)?;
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
                    None,
                    resource_statistics_document(object).as_ref(),
                )
                .map_err(integration_corruption)?;
            (object.id.clone(), 1)
        }
        IntegrationOperation::PublishObjectPolicy { .. }
        | IntegrationOperation::PublishLinkedObjectPolicy { .. }
        | IntegrationOperation::BindObjectSecurityAnchor { .. }
        | IntegrationOperation::UpdateObjectLabels { .. } => {
            let prepared = match policy_admission.take() {
                Some(prepared) => prepared,
                None => state.object_policies.prepare_security(&record)?,
            };
            state.object_policies.apply_security(prepared, &record)?
        }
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
            let admission = semantic_document_admission.take().ok_or_else(|| {
                corrupt_message("semantic document State admission is missing after proof")
            })?;
            state
                .semantic
                .install_semantic_document_state_admission(admission)?;
            (document.id.clone(), document.version)
        }
        IntegrationOperation::UpsertResource { object }
        | IntegrationOperation::DeleteResource { object }
        | IntegrationOperation::WriteAuthorizedResource { object, .. } => {
            if matches!(
                &record.operation,
                IntegrationOperation::WriteAuthorizedResource { .. }
            ) {
                let prepared = match resource_write_admission.take() {
                    Some(prepared) => prepared,
                    None => state.object_policies.prepare_resource_write(&record)?,
                };
                state
                    .object_policies
                    .verify_resource_write(prepared, &record)?;
                let IntegrationOperation::WriteAuthorizedResource { authorization, .. } =
                    &record.operation
                else {
                    unreachable!("matched authorized resource operation")
                };
                let current = state
                    .resource
                    .resources
                    .get(&object.id)
                    .filter(|current| current.tenant_id == record.tenant_id && !current.deleted)
                    .ok_or_else(|| corrupt_message("authorized resource predecessor is missing"))?;
                if current.version != authorization.expected_object_version
                    || current.system_from != authorization.expected_object_commit
                    || ObjectLabelTarget::for_resource(&current.id, &current.payload)
                        != authorization.target
                {
                    return Err(corrupt_message(
                        "authorized resource business predecessor differs",
                    ));
                }
            }
            install_resource_version(state, &record.tenant_id, record.commit_seq, object)?;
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
            let mut admissions = memory_state_admission
                .take()
                .ok_or_else(|| corrupt_message("Memory State admission is missing after proof"))?;
            let admission = admissions
                .pop()
                .ok_or_else(|| corrupt_message("Memory State admission is missing after proof"))?;
            state
                .resource
                .install_memory_state(memory, admission, record.commit_seq)?;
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
            let admissions = memory_state_admission.take().ok_or_else(|| {
                corrupt_message("memory TTL State admissions are missing after proof")
            })?;
            memory_ttl::apply_expiry_batch_with_admissions(
                state,
                &record.tenant_id,
                record.commit_seq,
                batch,
                admissions,
            )?;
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
        IntegrationOperation::AdjudicateMemoryFeedback { adjudication } => {
            memory_feedback_adjudication::validate_transition(
                state,
                &record.tenant_id,
                record.commit_seq,
                adjudication,
            )?;
            state.resource.install_resource_catalog_entry(
                &record.operation,
                resource_catalog_admission.take().ok_or_else(|| {
                    corrupt_message(
                        "feedback adjudication State catalog admission is missing after proof",
                    )
                })?,
                record.commit_seq,
            )?;
            (adjudication.id.clone(), adjudication.revision)
        }
        IntegrationOperation::ConsolidateMemory {
            consolidation,
            memory,
        } => {
            if consolidation_prevalidated {
                if replay_memory.is_some() {
                    return Err(corrupt_message(
                        "prevalidated consolidation unexpectedly carried replay memory",
                    ));
                }
            } else if let Some(replay_memory) = replay_memory {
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
            let mut admissions = memory_state_admission.take().ok_or_else(|| {
                corrupt_message("consolidated Memory State admission is missing after proof")
            })?;
            let admission = admissions.pop().ok_or_else(|| {
                corrupt_message("consolidated Memory State admission is missing after proof")
            })?;
            memory_consolidation::apply_consolidation_transition(
                state,
                consolidation,
                memory,
                record.commit_seq,
                admission,
            )?;
            (consolidation.id.clone(), 1)
        }
        IntegrationOperation::RegisterProvenance { reference } => {
            provenance_execution::validate_transition(state, &record).map_err(as_corruption)?;
            state.resource.install_resource_catalog_entry(
                &record.operation,
                resource_catalog_admission.take().ok_or_else(|| {
                    corrupt_message("provenance State catalog admission is missing after proof")
                })?,
                record.commit_seq,
            )?;
            (reference.id.clone(), 1)
        }
        IntegrationOperation::RecordExecution { receipt } => {
            provenance_execution::validate_transition(state, &record).map_err(as_corruption)?;
            state.resource.install_resource_catalog_entry(
                &record.operation,
                resource_catalog_admission.take().ok_or_else(|| {
                    corrupt_message("receipt State catalog admission is missing after proof")
                })?,
                record.commit_seq,
            )?;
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
        IntegrationOperation::RebindIndexGenerationArtifact { rebinding } => {
            if rebinding.commit_seq != CommitSeq(record.commit_seq) {
                return Err(corrupt_message(
                    "index artifact rebinding payload has an invalid commit sequence",
                ));
            }
            state
                .catalog
                .index_catalog
                .rebind_artifact(rebinding)
                .map_err(integration_corruption)?;
            (
                rebinding.index_id.as_str().to_owned(),
                rebinding.generation.0,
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
            // Legacy writers serialized policy order (newest first). The
            // catalog has already rejected duplicates and illegal transitions.
            let mut expected = reclamation.clone();
            expected.generations.sort_unstable();
            if actual != expected {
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
            if let Some(admission) = admission.take() {
                admission.apply(
                    &state.catalog.retention_catalog,
                    &record.operation,
                    record.commit_seq,
                )?
            } else {
                retention_catalog::activate(
                    &state.catalog.retention_catalog,
                    activation,
                    record.commit_seq,
                )?
            }
        }
        IntegrationOperation::RollbackRetentionGeneration { activation } => {
            if let Some(admission) = admission.take() {
                admission.apply(
                    &state.catalog.retention_catalog,
                    &record.operation,
                    record.commit_seq,
                )?
            } else {
                retention_catalog::rollback(
                    &state.catalog.retention_catalog,
                    activation,
                    record.commit_seq,
                )?
            }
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
    if let IntegrationOperation::UpsertSemanticDocument { rows, .. } = &mut record.operation
        && !rows.is_empty()
    {
        let admission = projection_rows_admission.take().ok_or_else(|| {
            corrupt_message("semantic document ProjectionSet delta owner is missing after proof")
        })?;
        state
            .semantic
            .install_projection_rows_delta_admission(admission);
        state.semantic.projection_rows.append(rows);
    }
    if projection_rows_admission.is_some() {
        return Err(corrupt_message(
            "semantic ProjectionSet delta owner was not installed",
        ));
    }
    if semantic_document_admission.is_some() {
        return Err(corrupt_message(
            "semantic document State admission was not installed",
        ));
    }
    if memory_state_admission.is_some() {
        return Err(corrupt_message("Memory State admission was not installed"));
    }
    if resource_catalog_admission.is_some() {
        return Err(corrupt_message(
            "resource authority State catalog admission was not installed",
        ));
    }
    if hook_trust_admission.is_some() {
        return Err(corrupt_message(
            "Hook trust transition admission was not installed",
        ));
    }
    let response = ManagedWriteResponse {
        id,
        version,
        commit_seq: record.commit_seq,
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    if !matches!(
        record.operation,
        IntegrationOperation::RecordQueryAudit { .. }
    ) {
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
    }
    if let Some(outbox) = record.outbox {
        state.delivery.outbox.push(outbox);
    }
    if let Some(outbox) = security_outbox {
        state.delivery.outbox.push(outbox);
    }
    state
        .catalog
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    if advances_replayable_indexes {
        advance_replayable_index_catalog(state, CommitSeq(record.commit_seq))
    } else {
        Ok(())
    }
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

pub(super) fn install_resource_version(
    state: &mut State,
    tenant: &str,
    seq: u64,
    object: &ResourceObject,
) -> Result<()> {
    validate_owned(tenant, &object.tenant_id, &object.id)?;
    object
        .payload
        .validate_persisted()
        .map_err(integration_corruption)?;
    if !object.deleted {
        validate_resource_references(state, tenant, &object.payload).map_err(as_corruption)?;
    }
    validate_entity_identity(state, tenant, &object.id, &object.payload).map_err(as_corruption)?;
    let before_statistics = state
        .resource
        .resources
        .get(&object.id)
        .and_then(resource_statistics_document);
    let after_statistics = resource_statistics_document(object);
    close_resource_version(state, object, seq)?;
    state.resource.resource_versions.push(object.clone());
    state
        .resource
        .resources
        .insert(object.id.clone(), object.clone());
    state
        .catalog
        .statistics
        .replace(
            tenant,
            StatisticsDomain::Resource,
            before_statistics.as_ref(),
            after_statistics.as_ref(),
        )
        .map_err(integration_corruption)?;
    Ok(())
}
