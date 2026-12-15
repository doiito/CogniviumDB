//! Original native semantic producers, retaining one deadline and owned plan.
use super::*;
use crate::engine::encrypted_index_commit::{CommitFault, OwnedSemanticRecord};
use std::time::Instant;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn register_context(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.register_context_using(
            tenant,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_context_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.register_context_using(tenant, idempotency_key, request, fault, Instant::now())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_context_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_context_registration_request(
            tenant,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        deadline.check().map_err(crate::engine::semantic_error)?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "context.register",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let seq = next_sequence(&inner.replayed.state)?;
        let now = crate::engine::now_millis();
        let event = crate::engine::hook_rules::route_context_registration_outbox(
            &inner.replayed.state,
            tenant,
            deadline,
            now,
        )?;
        let plan = crate::engine::semantic::prepare_context_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            &inner.transaction_memory,
        )?;
        let (record, operation_admission) =
            plan.into_record(tenant, idempotency_key, request, seq, now, event)?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_context_registration(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn register_shape_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.register_shape_set_using(
            tenant,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_shape_set_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.register_shape_set_using(tenant, idempotency_key, request, fault, Instant::now())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_shape_set_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_shape_set_registration_request(
            tenant,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        deadline.check().map_err(crate::engine::semantic_error)?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "shape_set.register",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let now = crate::engine::now_millis();
        let (seq, generation, event) = {
            let state = &inner.replayed.state;
            let generation = crate::engine::semantic::next_schema_generation(
                state
                    .semantic
                    .shape_sets
                    .keys()
                    .filter(|(owner, id, _)| owner == tenant && id == &request.shape_set_id)
                    .map(|(_, _, generation)| *generation),
                "ShapeSet",
            )?;
            let event = crate::engine::hook_rules::route_shape_set_outbox(
                state,
                tenant,
                "shape_set.registered",
                deadline,
                now,
            )?;
            (next_sequence(state)?, generation, event)
        };
        let plan = crate::engine::semantic::prepare_shape_set_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            &inner.transaction_memory,
        )?;
        let (record, operation_admission) = plan.into_record(
            tenant,
            idempotency_key,
            request,
            generation,
            seq,
            now,
            event,
        )?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_shape_set_registration(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn activate_shape_set(
        &self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
    ) -> Result<ManagementResponse> {
        self.activate_shape_set_using(
            tenant,
            shape_set_id,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_shape_set_with_fault(
        &self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.activate_shape_set_using(
            tenant,
            shape_set_id,
            idempotency_key,
            request,
            fault,
            Instant::now(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_shape_set_using(
        &self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_shape_set_activation_request(
            tenant,
            shape_set_id,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        deadline
            .check()
            .map_err(crate::engine::indexes::semantic_error)?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "shape_set.activate",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let now = crate::engine::now_millis();
        let event = crate::engine::hook_rules::route_shape_set_outbox(
            &inner.replayed.state,
            tenant,
            "shape_set.activated",
            deadline,
            now,
        )?;
        let plan = crate::engine::semantic::prepare_shape_set_activation(
            &inner.replayed.state,
            tenant,
            shape_set_id,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            &inner.transaction_memory,
        )?;
        let (record, operation_admission) =
            plan.into_record(tenant, shape_set_id, idempotency_key, request, now, event)?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_shape_set_activation(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn register_ontology(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.register_ontology_using(
            tenant,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_ontology_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.register_ontology_using(tenant, idempotency_key, request, fault, Instant::now())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_ontology_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_ontology_registration_request(
            tenant,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        deadline.check().map_err(crate::engine::semantic_error)?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "ontology.register",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let now = crate::engine::now_millis();
        let (seq, generation, event) = {
            let state = &inner.replayed.state;
            let generation = crate::engine::semantic::next_schema_generation(
                state
                    .semantic
                    .ontologies
                    .keys()
                    .filter(|(owner, id, _)| owner == tenant && id == &request.ontology_id)
                    .map(|(_, _, generation)| *generation),
                "Ontology",
            )?;
            let event = crate::engine::hook_rules::route_ontology_outbox(
                state,
                tenant,
                "ontology.registered",
                deadline,
                now,
            )?;
            (next_sequence(state)?, generation, event)
        };
        let plan = crate::engine::semantic::prepare_ontology_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            &inner.transaction_memory,
        )?;
        let (record, operation_admission) = plan.into_record(
            tenant,
            idempotency_key,
            request,
            generation,
            seq,
            now,
            event,
        )?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_ontology_registration(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn activate_ontology(
        &self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
    ) -> Result<ManagementResponse> {
        self.activate_ontology_using(
            tenant,
            ontology_id,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_ontology_with_fault(
        &self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.activate_ontology_using(
            tenant,
            ontology_id,
            idempotency_key,
            request,
            fault,
            Instant::now(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_ontology_using(
        &self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_ontology_activation_request(
            tenant,
            ontology_id,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        deadline
            .check()
            .map_err(crate::engine::indexes::semantic_error)?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "ontology.activate",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let now = crate::engine::now_millis();
        let event = crate::engine::hook_rules::route_ontology_outbox(
            &inner.replayed.state,
            tenant,
            "ontology.activated",
            deadline,
            now,
        )?;
        let plan = crate::engine::semantic::prepare_ontology_activation(
            &inner.replayed.state,
            tenant,
            ontology_id,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            &inner.transaction_memory,
        )?;
        let (record, operation_admission) =
            plan.into_record(tenant, ontology_id, idempotency_key, request, now, event)?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_ontology_activation(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn register_projection_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        self.register_projection_set_using(
            tenant,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_projection_set_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.register_projection_set_using(tenant, idempotency_key, request, fault, Instant::now())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn register_projection_set_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_projection_set_registration_request(
            tenant,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        deadline.check().map_err(semantic_error)?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "projection_set.register",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let now = crate::engine::now_millis();
        let (seq, generation, event) = {
            let state = &inner.replayed.state;
            let generation = crate::engine::semantic::next_schema_generation(
                state
                    .semantic
                    .projection_sets
                    .keys()
                    .filter(|(owner, id, _)| owner == tenant && id == &request.projection_set_id)
                    .map(|(_, _, generation)| *generation),
                "ProjectionSet",
            )?;
            let event = crate::engine::hook_rules::route_projection_set_outbox(
                state,
                tenant,
                "projection_set.registered",
                deadline,
                now,
            )?;
            (next_sequence(state)?, generation, event)
        };
        let plan = crate::engine::semantic::prepare_projection_set_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            &inner.transaction_memory,
        )?;
        let (record, operation_admission) = plan.into_record(
            tenant,
            idempotency_key,
            request,
            generation,
            seq,
            now,
            event,
        )?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_projection_set_registration(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn build_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetBuildRequest,
    ) -> Result<ManagementResponse> {
        self.build_projection_set_using(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn build_projection_set_with_fault(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetBuildRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.build_projection_set_using(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            fault,
            Instant::now(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn build_projection_set_using(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetBuildRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_schema_identity(
            tenant,
            idempotency_key,
            projection_set_id,
            &request.actor,
        )?;
        crate::engine::semantic::validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let mut inner = self.lock_business_admission(Some(deadline))?;
        deadline.check().map_err(crate::engine::semantic_error)?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "projection_set.build",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let envelope_owner = crate::engine::semantic_projection_build::reserve_record_envelope(
            &inner.transaction_memory,
            tenant,
            idempotency_key,
            &request.actor,
            projection_set_id,
        )?;
        let now = crate::engine::now_millis();
        let (snapshot_seq, commit_seq, output, event) = {
            let state = &inner.replayed.state;
            let event = crate::engine::hook_rules::route_projection_set_outbox(
                state,
                tenant,
                "projection_set.built",
                deadline,
                now,
            )?;
            let key = (
                tenant.to_owned(),
                projection_set_id.to_owned(),
                request.generation,
            );
            let metadata = state
                .semantic
                .projection_sets
                .get(&key)
                .ok_or(Error::NotFound)?;
            if metadata.status != crate::model::ProjectionGenerationStatus::Registered {
                return Err(Error::Conflict(
                    "ProjectionSet generation is not registered".into(),
                ));
            }
            let compiled = state
                .semantic
                .compiled_projection_sets
                .get(&key)
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: "ProjectionSet compiled program is missing".into(),
                })?;
            let snapshot_seq = state.commit_seq;
            let commit_seq = next_sequence(state)?;
            let output = crate::engine::project_snapshot(
                state,
                tenant,
                projection_set_id,
                request.generation,
                compiled,
                commit_seq,
                deadline,
                &inner.transaction_memory,
            )?;
            (snapshot_seq, commit_seq, output, event)
        };
        let result_digest = output.result_digest(deadline, &inner.transaction_memory)?;
        let proof_memory_bytes = output.proof_memory_bytes();
        let output_parts = output.into_parts();
        let operation_admission =
            crate::engine::semantic_projection_build::ProjectionRecordMemory::new(
                output_parts.2,
                envelope_owner,
            );
        let rows = output_parts.0;
        let failure_count = output_parts.1;
        let record =
            crate::engine::projection_set_build_record(crate::engine::ProjectionBuildRecordInput {
                tenant,
                idempotency_key,
                actor: &request.actor,
                projection_set_id,
                generation: request.generation,
                snapshot_seq,
                commit_seq,
                committed_at: now,
                rows,
                failure_count,
                result_digest,
                event,
            });
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &mut *inner;
        let prepared = coordinator.prepare_projection_build(
            &*replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            &original_memory,
            owned,
            proof_memory_bytes,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn activate_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
    ) -> Result<ManagementResponse> {
        self.activate_projection_set_using(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_projection_set_with_fault(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.activate_projection_set_using(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            fault,
            Instant::now(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_projection_set_using(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagementResponse> {
        crate::engine::semantic::validate_projection_set_activation_request(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        deadline
            .check()
            .map_err(crate::engine::indexes::semantic_error)?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_management(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            "projection_set.activate",
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let now = crate::engine::now_millis();
        let event = crate::engine::hook_rules::route_projection_set_outbox(
            &inner.replayed.state,
            tenant,
            "projection_set.activated",
            deadline,
            now,
        )?;
        let plan = crate::engine::semantic::prepare_projection_set_activation(
            &inner.replayed.state,
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            &inner.transaction_memory,
        )?;
        let (record, operation_admission) = plan.into_record(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            now,
            event,
        )?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_projection_set_activation(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_management_plan(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn upsert_semantic_document(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &SemanticDocumentWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.upsert_semantic_document_using(
            tenant,
            idempotency_key,
            request,
            CommitFault::None,
            Instant::now(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn upsert_semantic_document_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &SemanticDocumentWriteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.upsert_semantic_document_using(tenant, idempotency_key, request, fault, Instant::now())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn upsert_semantic_document_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &SemanticDocumentWriteRequest,
        fault: CommitFault,
        started: Instant,
    ) -> Result<ManagedWriteResponse> {
        crate::engine::resources::validate_integration_identity(tenant, idempotency_key)?;
        crate::engine::semantic::validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::at(started + Duration::from_millis(request.deadline_ms));
        let inner = self.lock_business_admission(Some(deadline))?;
        deadline.check().map_err(crate::engine::semantic_error)?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = crate::engine::encrypted_semantic::replay_document(
            &inner.replayed.state,
            tenant,
            idempotency_key,
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let prepared = crate::engine::semantic::prepare_semantic_write(
            &inner.replayed.state,
            tenant,
            request,
            deadline,
            &inner.transaction_memory,
        )?;
        let committed_at = crate::engine::now_millis();
        let event = hook_rules::route_semantic_document_outbox(
            &inner.replayed.state,
            tenant,
            deadline,
            committed_at,
        )?;
        let (record, operation_admission) = crate::engine::encrypted_semantic::into_record(
            tenant,
            idempotency_key,
            prepared,
            committed_at,
            event,
        )?;
        let owned = OwnedSemanticRecord::new(record, deadline, operation_admission);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &*inner;
        let prepared = coordinator.prepare_semantic_document(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_semantic_document_plan(inner, prepared, original_memory, fault)
    }
}
