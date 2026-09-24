use super::*;

impl Database {
    pub fn register_context(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
    ) -> Result<ManagementResponse> {
        if tenant.is_empty() || idempotency_key.is_empty() || request.actor.trim().is_empty() {
            return Err(Error::InvalidInput(
                "tenant, idempotency key and actor are required".into(),
            ));
        }
        validate_context_document(&request.context_id, &request.document)?;
        let compiled = compile_context(&request.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        let content_hash = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        let compiled_digest = content_hash.clone();
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .knowledge
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let now = now_millis();
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let context = ContextRecord {
            context_id: request.context_id.clone(),
            tenant_id: tenant.to_owned(),
            content_hash: content_hash.clone(),
            document: request.document.clone(),
            compiled_digest,
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation: seq,
            registered_at: now,
            active: true,
        };
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "context.register".into(),
            subject: request.actor.clone(),
            object_ids: vec![request.context_id.clone(), content_hash.clone()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "context.registered".into(),
            aggregate_id: content_hash.clone(),
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::RegisterContext { context },
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagementResponse {
            commit_seq: seq,
            resource_id: content_hash,
            trace_id: audit.id,
            idempotent_replay: false,
        })
    }

    pub fn contexts(&self, tenant: &str) -> Result<Vec<ContextRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        let mut contexts: Vec<_> = state
            .semantic
            .contexts
            .values()
            .filter(|context| context.tenant_id == tenant)
            .cloned()
            .collect();
        contexts.sort_by_key(|context| context.generation);
        Ok(contexts)
    }

    pub fn process_semantic_document(
        &self,
        tenant: &str,
        request: &SemanticProcessRequest,
    ) -> Result<ProcessedDocument> {
        if tenant.trim().is_empty() {
            return Err(Error::Unauthorized);
        }
        if request.deadline_ms == 0 || request.deadline_ms > 30_000 {
            return Err(Error::InvalidInput(
                "deadline_ms must be within 1..30000".into(),
            ));
        }
        let state = self.state.read().map_err(lock_error)?;
        let context = state
            .semantic
            .contexts
            .get(&(tenant.to_owned(), request.context_hash.clone()))
            .filter(|context| context.active)
            .ok_or(Error::NotFound)?;
        let compiled = compile_context(&context.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        if actual_digest != context.content_hash
            || (!context.compiled_digest.is_empty() && actual_digest != context.compiled_digest)
            || (!context.processing_profile.is_empty()
                && context.processing_profile != cognivium_semantic::SEMANTIC_PROFILE)
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "registered Context compiler proof does not match durable metadata".into(),
            });
        }
        process_document(
            &request.document,
            &compiled,
            SemanticLimits::default(),
            Deadline::after(Duration::from_millis(request.deadline_ms)),
        )
        .map_err(semantic_error)
    }

    pub fn register_shape_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(
            tenant,
            idempotency_key,
            &request.shape_set_id,
            &request.actor,
        )?;
        let compiled =
            compile_shapes(&request.document, SemanticLimits::default()).map_err(semantic_error)?;
        let content_hash = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .knowledge
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let state = self.state.read().map_err(lock_error)?;
        let generation = state
            .semantic
            .shape_sets
            .keys()
            .filter(|(owner, id, _)| owner == tenant && id == &request.shape_set_id)
            .map(|(_, _, generation)| *generation)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("ShapeSet generation exhausted".into()))?;
        drop(state);
        let shape_set = ShapeSetRecord {
            shape_set_id: request.shape_set_id.clone(),
            tenant_id: tenant.to_owned(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile,
            generation,
            registered_at: now_millis(),
            active: false,
        };
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::RegisterShapeSet { shape_set },
            "shape_set.register",
            "shape_set.registered",
            &request.shape_set_id,
        )
    }

    pub fn activate_shape_set(
        &self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, shape_set_id, &request.actor)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .knowledge
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (
            tenant.to_owned(),
            shape_set_id.to_owned(),
            request.generation,
        );
        if !state.semantic.shape_sets.contains_key(&key) {
            return Err(Error::NotFound);
        }
        let active = state
            .semantic
            .active_shape_sets
            .get(&(tenant.to_owned(), shape_set_id.to_owned()))
            .copied();
        if active != request.expected_active_generation {
            return Err(Error::Conflict("active ShapeSet generation changed".into()));
        }
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::ActivateShapeSet {
                shape_set_id: shape_set_id.to_owned(),
                generation: request.generation,
                expected_active_generation: request.expected_active_generation,
            },
            "shape_set.activate",
            "shape_set.activated",
            shape_set_id,
        )
    }

    pub fn shape_sets(&self, tenant: &str) -> Result<Vec<ShapeSetRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .semantic
            .shape_sets
            .values()
            .filter(|shape_set| shape_set.tenant_id == tenant)
            .cloned()
            .collect())
    }

    pub fn register_ontology(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(
            tenant,
            idempotency_key,
            &request.ontology_id,
            &request.actor,
        )?;
        validate_semantic_deadline(request.deadline_ms)?;
        let compiled = compile_ontology(
            &request.document,
            SemanticLimits::default(),
            Deadline::after(Duration::from_millis(request.deadline_ms)),
        )
        .map_err(semantic_error)?;
        let content_hash = digest_string(&compiled.digest);
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let generation = next_schema_generation(
            state
                .semantic
                .ontologies
                .keys()
                .filter(|(owner, id, _)| owner == tenant && id == &request.ontology_id)
                .map(|(_, _, generation)| *generation),
            "Ontology",
        )?;
        drop(state);
        let ontology = OntologyRecord {
            ontology_id: request.ontology_id.clone(),
            tenant_id: tenant.into(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile,
            generation,
            registered_at: now_millis(),
            active: false,
        };
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::RegisterOntology { ontology },
            "ontology.register",
            "ontology.registered",
            &request.ontology_id,
        )
    }

    pub fn activate_ontology(
        &self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, ontology_id, &request.actor)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (tenant.into(), ontology_id.into(), request.generation);
        if !state.semantic.ontologies.contains_key(&key) {
            return Err(Error::NotFound);
        }
        let active = state
            .semantic
            .active_ontologies
            .get(&(tenant.into(), ontology_id.into()))
            .copied();
        if active != request.expected_active_generation {
            return Err(Error::Conflict("active Ontology generation changed".into()));
        }
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::ActivateOntology {
                ontology_id: ontology_id.into(),
                generation: request.generation,
                expected_active_generation: request.expected_active_generation,
            },
            "ontology.activate",
            "ontology.activated",
            ontology_id,
        )
    }

    pub fn ontologies(&self, tenant: &str) -> Result<Vec<OntologyRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .semantic
            .ontologies
            .values()
            .filter(|record| record.tenant_id == tenant)
            .cloned()
            .collect())
    }

    pub fn register_projection_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(
            tenant,
            idempotency_key,
            &request.projection_set_id,
            &request.actor,
        )?;
        let compiled = compile_projection(&request.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        let content_hash = digest_string(&compiled.digest);
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let generation = next_schema_generation(
            state
                .semantic
                .projection_sets
                .keys()
                .filter(|(owner, id, _)| owner == tenant && id == &request.projection_set_id)
                .map(|(_, _, generation)| *generation),
            "ProjectionSet",
        )?;
        drop(state);
        let projection_set = ProjectionSetRecord {
            projection_set_id: request.projection_set_id.clone(),
            tenant_id: tenant.into(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile,
            generation,
            registered_at: now_millis(),
            status: ProjectionGenerationStatus::Registered,
            build_snapshot: None,
            row_count: 0,
            failure_count: 0,
            result_digest: None,
        };
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::RegisterProjectionSet { projection_set },
            "projection_set.register",
            "projection_set.registered",
            &request.projection_set_id,
        )
    }

    pub fn projection_sets(&self, tenant: &str) -> Result<Vec<ProjectionSetRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .semantic
            .projection_sets
            .values()
            .filter(|record| record.tenant_id == tenant)
            .cloned()
            .collect())
    }

    pub fn build_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetBuildRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, projection_set_id, &request.actor)?;
        validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (tenant.into(), projection_set_id.into(), request.generation);
        let metadata = state
            .semantic
            .projection_sets
            .get(&key)
            .ok_or(Error::NotFound)?;
        if metadata.status != ProjectionGenerationStatus::Registered {
            return Err(Error::Conflict(
                "ProjectionSet generation is not registered".into(),
            ));
        }
        let compiled = state
            .semantic
            .compiled_projection_sets
            .get(&key)
            .ok_or_else(|| corrupt_message("ProjectionSet compiled program is missing"))?;
        let snapshot_seq = state.commit_seq;
        let seq = next_sequence(&state)?;
        let (rows, failure_count) = project_snapshot(
            &state,
            tenant,
            projection_set_id,
            request.generation,
            compiled,
            seq,
            deadline,
        )?;
        let result_digest = projection_result_digest(&rows)?;
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::BuildProjectionSet {
                projection_set_id: projection_set_id.into(),
                generation: request.generation,
                snapshot_seq,
                rows,
                failure_count,
                result_digest,
            },
            "projection_set.build",
            "projection_set.built",
            projection_set_id,
        )
    }

    pub fn activate_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, projection_set_id, &request.actor)?;
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (tenant.into(), projection_set_id.into(), request.generation);
        let target = state
            .semantic
            .projection_sets
            .get(&key)
            .ok_or(Error::NotFound)?;
        if !matches!(
            target.status,
            ProjectionGenerationStatus::Ready | ProjectionGenerationStatus::Retired
        ) {
            return Err(Error::Conflict(
                "ProjectionSet generation is not ready".into(),
            ));
        }
        let active = state
            .semantic
            .active_projection_sets
            .get(&(tenant.into(), projection_set_id.into()))
            .copied();
        if active != request.expected_active_generation {
            return Err(Error::Conflict(
                "active ProjectionSet generation changed".into(),
            ));
        }
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::ActivateProjectionSet {
                projection_set_id: projection_set_id.into(),
                generation: request.generation,
                expected_active_generation: request.expected_active_generation,
            },
            "projection_set.activate",
            "projection_set.activated",
            projection_set_id,
        )
    }

    pub fn upsert_semantic_document(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &SemanticDocumentWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "semantic-document"));
        if id.trim().is_empty() || id.len() > 1_024 {
            return Err(Error::InvalidInput(
                "semantic document ID must contain 1..1024 bytes".into(),
            ));
        }
        let existing = state
            .semantic
            .semantic_documents
            .get(&id)
            .filter(|record| record.tenant_id == tenant);
        if state
            .semantic
            .semantic_documents
            .get(&id)
            .is_some_and(|record| record.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let version = next_object_version(
            existing.map(|record| record.version),
            request.expected_version,
        )?;
        let context_record = state
            .semantic
            .contexts
            .get(&(tenant.into(), request.context_hash.clone()))
            .filter(|record| record.active)
            .ok_or(Error::NotFound)?;
        let context = compile_context(&context_record.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        if digest_string(&context.digest) != context_record.compiled_digest {
            return Err(corrupt_message("Context compiler proof changed"));
        }
        let processed = process_document(
            &request.document,
            &context,
            SemanticLimits::default(),
            deadline,
        )
        .map_err(semantic_error)?;
        let shape_generations = validate_semantic_shapes(&state, tenant, &processed, deadline)?;
        let ontology_entry = active_ontology(&state, tenant, request.ontology_id.as_deref())?;
        let derived_kernel = ontology_entry
            .as_ref()
            .map(|(_, _, compiled)| {
                infer_document(&processed, compiled, SemanticLimits::default(), deadline)
                    .map_err(semantic_error)
            })
            .transpose()?
            .unwrap_or_default();
        let projection_entry =
            active_projection(&state, tenant, request.projection_set_id.as_deref())?;
        let (projected_kernel, projection_error_code) =
            if let Some((_, _, compiled)) = projection_entry.as_ref() {
                match execute_projection(
                    &processed,
                    ontology_entry.as_ref().map(|(_, _, value)| *value),
                    compiled,
                    SemanticLimits::default(),
                    deadline,
                ) {
                    Ok(rows) => (rows, None),
                    Err(error) => (Vec::new(), Some(error.code)),
                }
            } else {
                (Vec::new(), None)
            };
        let seq = next_sequence(&state)?;
        let derived = ontology_entry
            .as_ref()
            .map_or_else(Vec::new, |(record, _, _)| {
                derived_kernel
                    .into_iter()
                    .map(|statement| DerivedSemanticRecord {
                        tenant_id: tenant.into(),
                        semantic_document_id: id.clone(),
                        semantic_document_version: version,
                        ontology_id: record.ontology_id.clone(),
                        ontology_generation: record.generation,
                        statement,
                        system_from: seq,
                        system_to: None,
                    })
                    .collect()
            });
        let rows = projection_entry
            .as_ref()
            .map_or_else(Vec::new, |(record, _, _)| {
                projected_kernel
                    .into_iter()
                    .map(|row| TypedProjectionRecord {
                        tenant_id: tenant.into(),
                        semantic_document_id: id.clone(),
                        semantic_document_version: version,
                        projection_set_id: record.projection_set_id.clone(),
                        projection_generation: record.generation,
                        row,
                        system_from: seq,
                        system_to: None,
                    })
                    .collect()
            });
        let document = SemanticDocumentRecord {
            id: id.clone(),
            tenant_id: tenant.into(),
            source_document: request.document.clone(),
            context_hash: request.context_hash.clone(),
            context_generation: context_record.generation,
            processed,
            shape_generations,
            ontology_id: ontology_entry
                .as_ref()
                .map(|(record, _, _)| record.ontology_id.clone()),
            ontology_generation: ontology_entry
                .as_ref()
                .map(|(record, _, _)| record.generation),
            ontology_digest: ontology_entry
                .as_ref()
                .map(|(_, compiled, _)| digest_string(compiled)),
            projection_set_id: projection_entry
                .as_ref()
                .map(|(record, _, _)| record.projection_set_id.clone()),
            projection_generation: projection_entry
                .as_ref()
                .map(|(record, _, _)| record.generation),
            projection_digest: projection_entry
                .as_ref()
                .map(|(_, compiled, _)| digest_string(compiled)),
            projection_status: if projection_entry.is_none() {
                SemanticProjectionStatus::NotRequested
            } else if projection_error_code.is_some() {
                SemanticProjectionStatus::Failed
            } else {
                SemanticProjectionStatus::Succeeded
            },
            projection_error_code,
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        drop(state);
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::UpsertSemanticDocument {
                document: Box::new(document),
                derived,
                rows,
            },
            "semantic_document.upsert",
            "semantic_document.changed",
            &id,
            version,
        )
    }

    pub fn semantic_document(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<SemanticDocumentRecord> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        state
            .semantic
            .semantic_document_versions
            .iter()
            .rev()
            .find(|record| {
                record.tenant_id == tenant
                    && record.id == id
                    && record.system_from <= snapshot
                    && record.system_to.is_none_or(|end| snapshot < end)
                    && !record.deleted
            })
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn export_semantic_document(
        &self,
        tenant: &str,
        id: &str,
        request: &SemanticExportRequest,
    ) -> Result<SemanticDocumentExport> {
        if tenant.trim().is_empty() {
            return Err(Error::Unauthorized);
        }
        validate_semantic_deadline(request.deadline_ms)?;
        if request.maximum_bytes == 0 || request.maximum_bytes > MAX_SEMANTIC_EXPORT_MAXIMUM_BYTES {
            return Err(Error::InvalidInput(format!(
                "maximum_bytes must be within 1..{MAX_SEMANTIC_EXPORT_MAXIMUM_BYTES}"
            )));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let (document, context_record, snapshot) = {
            let state = self.state.read().map_err(lock_error)?;
            let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
            if snapshot > state.commit_seq {
                return Err(Error::InvalidInput(
                    "snapshot is newer than durable head".into(),
                ));
            }
            let document = state
                .semantic
                .semantic_document_versions
                .iter()
                .rev()
                .find(|record| {
                    record.tenant_id == tenant
                        && record.id == id
                        && record.system_from <= snapshot
                        && record.system_to.is_none_or(|end| snapshot < end)
                        && !record.deleted
                })
                .cloned()
                .ok_or(Error::NotFound)?;
            let context = state
                .semantic
                .contexts
                .get(&(tenant.to_owned(), document.context_hash.clone()))
                .filter(|context| context.generation == document.context_generation)
                .cloned()
                .ok_or_else(|| {
                    corrupt_message("semantic document pinned Context record is missing")
                })?;
            (document, context, snapshot)
        };

        deadline.check().map_err(semantic_export_error)?;
        let context = compile_verified_context_record(&context_record)?;
        deadline.check().map_err(semantic_export_error)?;
        let content = match request.format {
            SemanticExportFormat::CompactedJsonLd => export_compacted_json_ld(
                &document.processed,
                &context,
                &context_record.document,
                SemanticLimits::default(),
                request.maximum_bytes,
                deadline,
            ),
            SemanticExportFormat::NQuads => export_nquads(
                &document.processed,
                &context,
                SemanticLimits::default(),
                request.maximum_bytes,
                deadline,
            ),
        }
        .map_err(semantic_export_error)?;
        let content_digest = Digest::blake3(content.as_bytes());
        Ok(SemanticDocumentExport {
            profile: SEMANTIC_EXPORT_PROFILE.into(),
            format: request.format,
            media_type: match request.format {
                SemanticExportFormat::CompactedJsonLd => {
                    "application/ld+json; charset=utf-8".into()
                }
                SemanticExportFormat::NQuads => "application/n-quads; charset=utf-8".into(),
            },
            semantic_document_id: document.id,
            semantic_document_version: document.version,
            snapshot_seq: snapshot,
            context_hash: document.context_hash,
            context_generation: document.context_generation,
            dataset_digest: digest_string(&document.processed.dataset_digest),
            content_digest: digest_string(&content_digest),
            content_bytes: content.len(),
            content,
        })
    }

    pub fn semantic_derived(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<Vec<DerivedSemanticRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        if !state
            .semantic
            .semantic_document_versions
            .iter()
            .any(|record| {
                record.tenant_id == tenant
                    && record.id == id
                    && record.system_from <= snapshot
                    && record.system_to.is_none_or(|end| snapshot < end)
                    && !record.deleted
            })
        {
            return Err(Error::NotFound);
        }
        Ok(state
            .semantic
            .derived_semantics
            .iter()
            .filter(|record| {
                record.tenant_id == tenant
                    && record.semantic_document_id == id
                    && record.system_from <= snapshot
                    && record.system_to.is_none_or(|end| snapshot < end)
            })
            .cloned()
            .collect())
    }

    pub fn projection_rows(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: Option<u64>,
    ) -> Result<Vec<TypedProjectionRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        let generation = generation.or_else(|| {
            state
                .semantic
                .active_projection_sets
                .get(&(tenant.into(), projection_set_id.into()))
                .copied()
        });
        let generation = generation.ok_or(Error::NotFound)?;
        if !state.semantic.projection_sets.contains_key(&(
            tenant.into(),
            projection_set_id.into(),
            generation,
        )) {
            return Err(Error::NotFound);
        }
        Ok(state
            .semantic
            .projection_rows
            .iter()
            .filter(|record| {
                record.tenant_id == tenant
                    && record.projection_set_id == projection_set_id
                    && record.projection_generation == generation
                    && record.system_to.is_none()
            })
            .cloned()
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_schema_management(
        &self,
        tenant: &str,
        idempotency_key: &str,
        actor: &str,
        operation: ManagementOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
    ) -> Result<ManagementResponse> {
        let state = self.state.read().map_err(lock_error)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let now = now_millis();
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: action.into(),
            subject: actor.into(),
            object_ids: vec![aggregate_id.into()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: event_type.into(),
            aggregate_id: aggregate_id.into(),
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation,
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagementResponse {
            commit_seq: seq,
            resource_id: aggregate_id.into(),
            trace_id: audit.id,
            idempotent_replay: false,
        })
    }
}

pub(super) fn apply_semantic_document(
    state: &mut State,
    tenant: &str,
    document: &SemanticDocumentRecord,
    derived: &[DerivedSemanticRecord],
    rows: &[TypedProjectionRecord],
    seq: u64,
) -> Result<()> {
    validate_owned(tenant, &document.tenant_id, &document.id)?;
    if document.system_from != seq || document.system_to.is_some() || document.deleted {
        return Err(corrupt_message(
            "semantic document version interval is inconsistent",
        ));
    }
    let current = state.semantic.semantic_documents.get(&document.id);
    let actual_next = current
        .map_or(0, |value| value.version)
        .checked_add(1)
        .ok_or_else(|| corrupt_message("semantic document version exhausted"))?;
    if document.version != actual_next
        || current.is_some_and(|value| value.tenant_id != tenant || value.deleted)
    {
        return Err(corrupt_message(
            "semantic document version is duplicate or non-monotonic",
        ));
    }
    let context_record = state
        .semantic
        .contexts
        .get(&(tenant.into(), document.context_hash.clone()))
        .filter(|record| record.generation == document.context_generation)
        .ok_or_else(|| corrupt_message("semantic document Context proof is missing"))?;
    let context = compile_context(&context_record.document, SemanticLimits::default())
        .map_err(integration_corruption)?;
    let processed = process_document(
        &document.source_document,
        &context,
        SemanticLimits::default(),
        Deadline::after(Duration::from_secs(30)),
    )
    .map_err(integration_corruption)?;
    if processed != document.processed {
        return Err(corrupt_message(
            "semantic document canonical proof does not reproduce",
        ));
    }
    let active_shapes: BTreeMap<_, _> = state
        .semantic
        .active_shape_sets
        .iter()
        .filter(|((owner, _), _)| owner == tenant)
        .map(|((_, id), generation)| (id.clone(), *generation))
        .collect();
    if active_shapes != document.shape_generations {
        return Err(corrupt_message(
            "semantic document ShapeSet proof does not match active generations",
        ));
    }
    validate_semantic_shapes(
        state,
        tenant,
        &processed,
        Deadline::after(Duration::from_secs(30)),
    )
    .map_err(as_corruption)?;
    let ontology = match (
        document.ontology_id.as_deref(),
        document.ontology_generation,
        document.ontology_digest.as_deref(),
    ) {
        (None, None, None) => None,
        (Some(id), Some(generation), Some(digest)) => {
            if state
                .semantic
                .active_ontologies
                .get(&(tenant.into(), id.into()))
                .copied()
                != Some(generation)
            {
                return Err(corrupt_message(
                    "semantic document Ontology generation was not active",
                ));
            }
            let compiled = state
                .semantic
                .compiled_ontologies
                .get(&(tenant.into(), id.into(), generation))
                .ok_or_else(|| corrupt_message("semantic document Ontology is missing"))?;
            if digest_string(&compiled.digest) != digest {
                return Err(corrupt_message(
                    "semantic document Ontology digest does not match",
                ));
            }
            Some((id, generation, compiled))
        }
        _ => {
            return Err(corrupt_message(
                "semantic document Ontology proof is incomplete",
            ));
        }
    };
    let expected_derived = ontology
        .map(|(id, generation, compiled)| {
            infer_document(
                &processed,
                compiled,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            )
            .map_err(integration_corruption)
            .map(|statements| {
                statements
                    .into_iter()
                    .map(|statement| DerivedSemanticRecord {
                        tenant_id: tenant.into(),
                        semantic_document_id: document.id.clone(),
                        semantic_document_version: document.version,
                        ontology_id: id.into(),
                        ontology_generation: generation,
                        statement,
                        system_from: seq,
                        system_to: None,
                    })
                    .collect::<Vec<_>>()
            })
        })
        .transpose()?
        .unwrap_or_default();
    if semantic_value_digest(&expected_derived)? != semantic_value_digest(derived)? {
        return Err(corrupt_message(
            "semantic document derived proof does not reproduce",
        ));
    }
    match (
        document.projection_set_id.as_deref(),
        document.projection_generation,
        document.projection_digest.as_deref(),
        document.projection_status,
    ) {
        (None, None, None, SemanticProjectionStatus::NotRequested) if rows.is_empty() => {}
        (Some(id), Some(generation), Some(digest), status) => {
            if state
                .semantic
                .active_projection_sets
                .get(&(tenant.into(), id.into()))
                .copied()
                != Some(generation)
            {
                return Err(corrupt_message(
                    "semantic document ProjectionSet generation was not active",
                ));
            }
            let compiled = state
                .semantic
                .compiled_projection_sets
                .get(&(tenant.into(), id.into(), generation))
                .ok_or_else(|| corrupt_message("semantic document ProjectionSet is missing"))?;
            if digest_string(&compiled.digest) != digest {
                return Err(corrupt_message(
                    "semantic document ProjectionSet digest does not match",
                ));
            }
            let result = execute_projection(
                &processed,
                ontology.map(|(_, _, compiled)| compiled),
                compiled,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            );
            match (status, result) {
                (SemanticProjectionStatus::Succeeded, Ok(projected)) => {
                    let expected_rows: Vec<_> = projected
                        .into_iter()
                        .map(|row| TypedProjectionRecord {
                            tenant_id: tenant.into(),
                            semantic_document_id: document.id.clone(),
                            semantic_document_version: document.version,
                            projection_set_id: id.into(),
                            projection_generation: generation,
                            row,
                            system_from: seq,
                            system_to: None,
                        })
                        .collect();
                    if projection_result_digest(&expected_rows)? != projection_result_digest(rows)?
                        || document.projection_error_code.is_some()
                    {
                        return Err(corrupt_message(
                            "semantic document projection proof does not reproduce",
                        ));
                    }
                }
                (SemanticProjectionStatus::Failed, Err(error))
                    if rows.is_empty()
                        && document.projection_error_code.as_deref() == Some(&error.code) => {}
                _ => {
                    return Err(corrupt_message(
                        "semantic document projection status is inconsistent",
                    ));
                }
            }
        }
        _ => {
            return Err(corrupt_message(
                "semantic document ProjectionSet proof is incomplete",
            ));
        }
    }
    if current.is_some() {
        state
            .semantic
            .semantic_document_versions
            .iter_mut()
            .rev()
            .find(|value| value.id == document.id && value.system_to.is_none())
            .ok_or_else(|| corrupt_message("semantic document open history is missing"))?
            .system_to = Some(seq);
        for value in
            state.semantic.derived_semantics.iter_mut().filter(|value| {
                value.semantic_document_id == document.id && value.system_to.is_none()
            })
        {
            value.system_to = Some(seq);
        }
        for value in
            state.semantic.projection_rows.iter_mut().filter(|value| {
                value.semantic_document_id == document.id && value.system_to.is_none()
            })
        {
            value.system_to = Some(seq);
        }
    }
    state
        .semantic
        .semantic_document_versions
        .push(document.clone());
    state
        .semantic
        .semantic_documents
        .insert(document.id.clone(), document.clone());
    state
        .semantic
        .derived_semantics
        .extend(derived.iter().cloned());
    state.semantic.projection_rows.extend(rows.iter().cloned());
    Ok(())
}

pub(super) fn semantic_value_digest<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let value = serde_json::to_value(value)?;
    let canonical = canonical_json(&value, derived_result_limits()).map_err(semantic_error)?;
    Ok(digest_string(&Digest::blake3(canonical.as_bytes())))
}

pub(super) fn derived_result_limits() -> SemanticLimits {
    SemanticLimits {
        max_bytes: 60 * 1024 * 1024,
        max_depth: 64,
        max_nodes: 2_000_000,
        max_terms: 4_096,
        max_values: 1_000_000,
    }
}

pub(super) fn validate_schema_identity(
    tenant: &str,
    idempotency_key: &str,
    schema_id: &str,
    actor: &str,
) -> Result<()> {
    if tenant.trim().is_empty()
        || idempotency_key.trim().is_empty()
        || idempotency_key.len() > 512
        || schema_id.trim().is_empty()
        || schema_id.len() > 1_024
        || actor.trim().is_empty()
        || actor.len() > 1_024
    {
        return Err(Error::InvalidInput(
            "tenant, bounded idempotency key, schema ID and actor are required".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_semantic_deadline(deadline_ms: u64) -> Result<()> {
    if deadline_ms == 0 || deadline_ms > 30_000 {
        Err(Error::InvalidInput(
            "deadline_ms must be within 1..30000".into(),
        ))
    } else {
        Ok(())
    }
}

fn semantic_export_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if matches!(
        error.code.as_str(),
        "SEMANTIC_EXPORT_PROOF" | "SEMANTIC_EXPORT_ROUND_TRIP"
    ) {
        Error::Corruption {
            offset: 0,
            reason: format!("{}: {}", error.code, error.message),
        }
    } else if error.code == "NQUADS_UNSUPPORTED" {
        Error::CodedConflict {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(format!("semantic {}: {}", error.code, error.message))
    }
}

pub(super) fn digest_string(digest: &Digest) -> String {
    format!("{}:{}", digest.algorithm, digest.value)
}

pub(super) fn next_schema_generation(
    generations: impl Iterator<Item = u64>,
    schema_kind: &str,
) -> Result<u64> {
    generations
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::Conflict(format!("{schema_kind} generation exhausted")))
}

pub(super) fn validate_new_schema_generation<'a>(
    mut keys: impl Iterator<Item = &'a (String, String, u64)>,
    candidate: &(String, String, u64),
    message: &str,
) -> Result<()> {
    if keys.any(|(tenant, schema_id, generation)| {
        tenant == &candidate.0 && schema_id == &candidate.1 && generation >= &candidate.2
    }) {
        Err(corrupt_message(message))
    } else {
        Ok(())
    }
}

pub(super) fn management_replay(
    state: &RwLock<State>,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<ManagementResponse>> {
    Ok(state
        .read()
        .map_err(lock_error)?
        .knowledge
        .management_idempotency
        .get(&(tenant.into(), idempotency_key.into()))
        .cloned()
        .map(|mut response| {
            response.idempotent_replay = true;
            response
        }))
}

pub(super) fn next_object_version(current: Option<u64>, expected: Option<u64>) -> Result<u64> {
    match (current, expected) {
        (None, None) => Ok(1),
        (Some(actual), Some(expected)) if actual == expected => actual
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("object version exhausted".into())),
        (None, Some(_)) => Err(Error::NotFound),
        _ => Err(Error::Conflict("expected_version mismatch".into())),
    }
}

pub(super) fn active_ontology<'a>(
    state: &'a State,
    tenant: &str,
    ontology_id: Option<&str>,
) -> Result<Option<(&'a OntologyRecord, &'a Digest, &'a CompiledOntology)>> {
    let Some(ontology_id) = ontology_id else {
        return Ok(None);
    };
    let generation = state
        .semantic
        .active_ontologies
        .get(&(tenant.into(), ontology_id.into()))
        .copied()
        .ok_or(Error::NotFound)?;
    let key = (tenant.into(), ontology_id.into(), generation);
    let record = state
        .semantic
        .ontologies
        .get(&key)
        .ok_or_else(|| corrupt_message("active Ontology generation record is missing"))?;
    let compiled = state
        .semantic
        .compiled_ontologies
        .get(&key)
        .ok_or_else(|| corrupt_message("active Ontology compiled program is missing"))?;
    Ok(Some((record, &compiled.digest, compiled)))
}

pub(super) fn active_projection<'a>(
    state: &'a State,
    tenant: &str,
    projection_set_id: Option<&str>,
) -> Result<
    Option<(
        &'a ProjectionSetRecord,
        &'a Digest,
        &'a CompiledProjectionSet,
    )>,
> {
    let Some(projection_set_id) = projection_set_id else {
        return Ok(None);
    };
    let generation = state
        .semantic
        .active_projection_sets
        .get(&(tenant.into(), projection_set_id.into()))
        .copied()
        .ok_or(Error::NotFound)?;
    let key = (tenant.into(), projection_set_id.into(), generation);
    let record = state
        .semantic
        .projection_sets
        .get(&key)
        .ok_or_else(|| corrupt_message("active ProjectionSet generation record is missing"))?;
    let compiled = state
        .semantic
        .compiled_projection_sets
        .get(&key)
        .ok_or_else(|| corrupt_message("active ProjectionSet compiled program is missing"))?;
    Ok(Some((record, &compiled.digest, compiled)))
}

pub(super) fn validate_semantic_shapes(
    state: &State,
    tenant: &str,
    processed: &ProcessedDocument,
    deadline: Deadline,
) -> Result<BTreeMap<String, u64>> {
    let mut generations = BTreeMap::new();
    for ((owner, shape_set_id), generation) in &state.semantic.active_shape_sets {
        if owner != tenant {
            continue;
        }
        let compiled = state
            .semantic
            .compiled_shapes
            .get(&(owner.clone(), shape_set_id.clone(), *generation))
            .ok_or_else(|| corrupt_message("active ShapeSet compiled program is missing"))?;
        for node in &processed.flattened {
            let report = validate_node(
                compiled,
                ShapeTarget::Observation,
                node,
                SemanticLimits::default(),
                deadline,
            )
            .map_err(semantic_error)?;
            if let Some(violation) = report.violations.first() {
                return Err(Error::InvalidInput(format!(
                    "ShapeSet validation failed at {} ({})",
                    violation.path, violation.constraint
                )));
            }
        }
        generations.insert(shape_set_id.clone(), *generation);
    }
    Ok(generations)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn project_snapshot(
    state: &State,
    tenant: &str,
    projection_set_id: &str,
    projection_generation: u64,
    compiled: &CompiledProjectionSet,
    system_from: u64,
    deadline: Deadline,
) -> Result<(Vec<TypedProjectionRecord>, usize)> {
    let mut rows = Vec::new();
    let mut failure_count = 0_usize;
    for document in state
        .semantic
        .semantic_documents
        .values()
        .filter(|document| document.tenant_id == tenant && !document.deleted)
    {
        deadline.check().map_err(semantic_error)?;
        let ontology = match (&document.ontology_id, document.ontology_generation) {
            (Some(ontology_id), Some(generation)) => state.semantic.compiled_ontologies.get(&(
                tenant.into(),
                ontology_id.clone(),
                generation,
            )),
            _ => None,
        };
        match execute_projection(
            &document.processed,
            ontology,
            compiled,
            SemanticLimits::default(),
            deadline,
        ) {
            Ok(projected) => rows.extend(projected.into_iter().map(|row| TypedProjectionRecord {
                tenant_id: tenant.into(),
                semantic_document_id: document.id.clone(),
                semantic_document_version: document.version,
                projection_set_id: projection_set_id.into(),
                projection_generation,
                row,
                system_from,
                system_to: None,
            })),
            Err(_) => {
                failure_count = failure_count.checked_add(1).ok_or_else(|| {
                    Error::InvalidInput("projection failure count overflow".into())
                })?;
            }
        }
        if rows.len() > 10_000 {
            return Err(Error::InvalidInput(
                "ProjectionSet shadow row budget exceeded".into(),
            ));
        }
    }
    if failure_count > 0 {
        rows.clear();
    }
    rows.sort_by(|left, right| left.row.row_id.cmp(&right.row.row_id));
    Ok((rows, failure_count))
}

pub(super) fn projection_result_digest(rows: &[TypedProjectionRecord]) -> Result<String> {
    let value = serde_json::to_value(rows)?;
    let canonical = canonical_json(&value, derived_result_limits()).map_err(semantic_error)?;
    Ok(digest_string(&Digest::blake3(canonical.as_bytes())))
}

pub(super) fn validate_resource_shapes(
    state: &State,
    tenant: &str,
    resource_id: &str,
    request: &ResourceWriteRequest,
) -> Result<()> {
    if state
        .semantic
        .active_shape_sets
        .keys()
        .all(|(owner, _)| owner != tenant)
    {
        return Ok(());
    }
    let (node, specific_target) = resource_shape_node(resource_id, request);
    for ((owner, shape_set_id), generation) in &state.semantic.active_shape_sets {
        if owner != tenant {
            continue;
        }
        let compiled = state
            .semantic
            .compiled_shapes
            .get(&(owner.clone(), shape_set_id.clone(), *generation))
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "active ShapeSet compiled program is missing".into(),
            })?;
        let targets = if specific_target == ShapeTarget::Resource {
            vec![ShapeTarget::Resource]
        } else {
            vec![ShapeTarget::Resource, specific_target]
        };
        for target in targets {
            let report = validate_node(
                compiled,
                target,
                &node,
                SemanticLimits::default(),
                Deadline::after(Duration::from_millis(100)),
            )
            .map_err(semantic_error)?;
            if let Some(violation) = report.violations.first() {
                return Err(Error::InvalidInput(format!(
                    "ShapeSet validation failed at {} ({})",
                    violation.path, violation.constraint
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn resource_shape_node(
    resource_id: &str,
    request: &ResourceWriteRequest,
) -> (serde_json::Value, ShapeTarget) {
    let mut node = serde_json::Map::from_iter([
        ("id".into(), serde_json::Value::String(resource_id.into())),
        (
            "kind".into(),
            serde_json::Value::String(request.payload.type_name().into()),
        ),
    ]);
    let target = match &request.payload {
        ResourcePayload::Resource { iri, types, scope } => {
            node.insert("iri".into(), iri.clone().into());
            node.insert(
                "types".into(),
                serde_json::Value::Array(types.iter().cloned().map(Into::into).collect()),
            );
            node.insert("scope".into(), scope.clone().into());
            ShapeTarget::Resource
        }
        ResourcePayload::Entity {
            canonical_id,
            entity_type,
            state,
            aliases,
        } => {
            node.insert("canonical_id".into(), canonical_id.clone().into());
            node.insert("entity_type".into(), entity_type.clone().into());
            node.insert("state".into(), state.clone().into());
            node.insert(
                "aliases".into(),
                serde_json::Value::Array(aliases.iter().cloned().map(Into::into).collect()),
            );
            ShapeTarget::Entity
        }
        ResourcePayload::Artifact {
            uri,
            content_digest,
            mime_type,
            license,
            retention_class,
            retention_until,
            legal_hold,
        } => {
            node.insert("uri".into(), uri.clone().into());
            node.insert("content_digest".into(), content_digest.clone().into());
            node.insert("mime_type".into(), mime_type.clone().into());
            node.insert("legal_hold".into(), (*legal_hold).into());
            if let Some(value) = license {
                node.insert("license".into(), value.clone().into());
            }
            if let Some(value) = retention_class {
                node.insert("retention_class".into(), value.clone().into());
            }
            if let Some(value) = retention_until {
                node.insert("retention_until".into(), (*value).into());
            }
            ShapeTarget::Artifact
        }
        ResourcePayload::Chunk {
            artifact_id,
            locator,
            text,
            content_digest,
        } => {
            node.insert("artifact_id".into(), artifact_id.clone().into());
            node.insert("locator".into(), locator.clone().into());
            node.insert("text".into(), text.clone().into());
            if let Some(value) = content_digest {
                node.insert("content_digest".into(), value.clone().into());
            }
            ShapeTarget::Chunk
        }
    };
    for (key, value) in &request.attributes {
        node.entry(key.clone()).or_insert_with(|| value.clone());
    }
    (serde_json::Value::Object(node), target)
}

pub(super) fn validate_context_document(
    context_id: &str,
    document: &serde_json::Value,
) -> Result<()> {
    if context_id.trim().is_empty() || context_id.len() > 1024 {
        return Err(Error::InvalidInput(
            "context_id must contain 1..1024 bytes".into(),
        ));
    }
    let bytes = serde_json::to_vec(document)?;
    if bytes.len() > 1024 * 1024 {
        return Err(Error::InvalidInput("context document exceeds 1 MiB".into()));
    }
    let object = document
        .as_object()
        .ok_or_else(|| Error::InvalidInput("context document must be an object".into()))?;
    let context = object
        .get("@context")
        .ok_or_else(|| Error::InvalidInput("context document requires @context".into()))?;
    if context.as_str().is_some()
        || context
            .as_array()
            .is_some_and(|values| values.iter().any(serde_json::Value::is_string))
    {
        return Err(Error::InvalidInput(
            "remote context references are not allowed in a registered document".into(),
        ));
    }
    if let Some(definitions) = context.as_object() {
        for protected in ["tenant_id", "security_labels", "acl", "purpose"] {
            if definitions.contains_key(protected) {
                return Err(Error::InvalidInput(format!(
                    "security-critical term {protected} cannot be redefined"
                )));
            }
        }
    }
    let mut nodes = 0_usize;
    validate_json_limits(document, 0, &mut nodes)
}

pub(super) fn validate_context_record(context: &ContextRecord) -> Result<()> {
    compile_verified_context_record(context).map(|_| ())
}

fn compile_verified_context_record(
    context: &ContextRecord,
) -> Result<cognivium_semantic::ActiveContext> {
    let compiled = compile_context(&context.document, SemanticLimits::default())
        .map_err(integration_corruption)?;
    let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    if actual_digest != context.content_hash
        || (!context.compiled_digest.is_empty() && actual_digest != context.compiled_digest)
        || (!context.processing_profile.is_empty()
            && context.processing_profile != cognivium_semantic::SEMANTIC_PROFILE)
    {
        return Err(corrupt_message(
            "Context compiler proof does not match durable metadata",
        ));
    }
    Ok(compiled)
}

pub(super) fn validate_json_limits(
    value: &serde_json::Value,
    depth: usize,
    nodes: &mut usize,
) -> Result<()> {
    *nodes = nodes
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput("context node count overflow".into()))?;
    if depth > 64 || *nodes > 100_000 {
        return Err(Error::InvalidInput(
            "context exceeds depth or node-count limit".into(),
        ));
    }
    match value {
        serde_json::Value::Object(map) => {
            if map.contains_key("@import") {
                return Err(Error::InvalidInput(
                    "@import is not allowed in registered contexts".into(),
                ));
            }
            for (key, child) in map {
                if key.len() > 4096 {
                    return Err(Error::InvalidInput("context key exceeds 4096 bytes".into()));
                }
                validate_json_limits(child, depth + 1, nodes)?;
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                validate_json_limits(child, depth + 1, nodes)?;
            }
        }
        serde_json::Value::String(value) if value.len() > 64 * 1024 => {
            return Err(Error::InvalidInput("context string exceeds 64 KiB".into()));
        }
        _ => {}
    }
    Ok(())
}
