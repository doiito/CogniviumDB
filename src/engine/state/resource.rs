use super::*;

#[derive(Debug)]
pub(in crate::engine) struct MemoryStateAdmission {
    plan: memory_state_memory::MemoryStatePlan,
    history_owner: Option<cognivium_common::MemoryReservation>,
    current_owner: Option<cognivium_common::MemoryReservation>,
}

#[derive(Debug)]
pub(in crate::engine) struct ResourceCatalogAdmission {
    plan: resource_catalog_memory::ResourceCatalogPlan,
    owner: Option<cognivium_common::MemoryReservation>,
}

impl ResourceCatalogAdmission {
    fn validate(&self, operation: &IntegrationOperation, commit_seq: u64) -> Result<()> {
        let expected = resource_catalog_memory::plan(operation, commit_seq)?
            .ok_or_else(|| corrupt_message("resource catalog admission has no durable row"))?;
        if self.plan != expected
            || self
                .owner
                .as_ref()
                .is_some_and(|owner| owner.bytes() != expected.bytes)
        {
            return Err(corrupt_message(
                "resource catalog admission does not match durable content",
            ));
        }
        Ok(())
    }
}

impl MemoryStateAdmission {
    pub(in crate::engine) fn validate(&self, record: &MemoryRecord, commit_seq: u64) -> Result<()> {
        let expected = memory_state_memory::plan(record, commit_seq)?;
        let owner_bytes_match = match (&self.history_owner, &self.current_owner) {
            (Some(history), Some(current)) => {
                history.bytes() == expected.history_bytes
                    && current.bytes() == expected.current_bytes
            }
            (None, None) => true,
            _ => false,
        };
        if self.plan != expected || !owner_bytes_match {
            return Err(corrupt_message(
                "Memory State admission does not match durable content",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub(crate) struct ResourceState {
    pub resources: HashMap<String, ResourceObject>,
    pub resource_versions: Vec<ResourceObject>,
    pub memories: HashMap<String, MemoryRecord>,
    pub memory_versions: Vec<MemoryRecord>,
    pub memory_expirations: BTreeMap<(String, TimestampMillis, String), u64>,
    pub memory_ttl_idempotency: HashMap<(String, String), MemoryTtlReplayReceipt>,
    pub memory_feedback: HashMap<String, MemoryFeedbackRecord>,
    pub memory_feedback_by_target: BTreeMap<(String, MemoryFeedbackTarget, u64, String), String>,
    pub memory_feedback_by_actor: BTreeMap<(String, MemoryFeedbackTarget, String), String>,
    pub memory_feedback_adjudications: HashMap<String, MemoryFeedbackAdjudicationRecord>,
    pub memory_feedback_adjudications_by_feedback: BTreeMap<(String, String, u64), String>,
    pub memory_feedback_latest_adjudication: HashMap<(String, String), String>,
    pub memory_consolidations: HashMap<String, MemoryConsolidationRecord>,
    pub provenance: HashMap<String, ExternalProvenanceRef>,
    pub receipts: HashMap<String, ExecutionReceipt>,
    pub integration_idempotency: HashMap<(String, String), ManagedWriteResponse>,
    pub integration_request_digests: HashMap<(String, String), String>,
    memory_history_owners: Vec<cognivium_common::MemoryReservation>,
    memory_current_owners: HashMap<String, cognivium_common::MemoryReservation>,
    provenance_catalog_owners: HashMap<String, cognivium_common::MemoryReservation>,
    receipt_catalog_owners: HashMap<String, cognivium_common::MemoryReservation>,
    feedback_adjudication_catalog_owners: HashMap<String, cognivium_common::MemoryReservation>,
    memory_catalog_memory: Option<cognivium_common::SharedMemoryBudget>,
}

impl ResourceState {
    pub(in crate::engine) fn with_catalog_memory(
        memory: &cognivium_common::SharedMemoryBudget,
    ) -> Self {
        Self {
            memory_catalog_memory: Some(memory.clone()),
            ..Self::default()
        }
    }

    pub(in crate::engine) fn prepare_memory_state_admission(
        &self,
        record: &MemoryRecord,
        commit_seq: u64,
    ) -> Result<MemoryStateAdmission> {
        let plan = memory_state_memory::plan(record, commit_seq)?;
        let (history_owner, current_owner) = match &self.memory_catalog_memory {
            Some(memory) => {
                let mut history =
                    memory
                        .reserve(plan.total_bytes()?)
                        .map_err(|error| Error::Backpressure {
                            code: "MEMORY_STATE_MEMORY".into(),
                            message: format!(
                                "Memory State retained memory is exhausted: {}",
                                error.message
                            ),
                        })?;
                let current = history
                    .split_off(plan.current_bytes)
                    .map_err(storage_error)?;
                (Some(history), Some(current))
            }
            None => (None, None),
        };
        Ok(MemoryStateAdmission {
            plan,
            history_owner,
            current_owner,
        })
    }

    pub(in crate::engine) fn prepare_resource_catalog_admission(
        &self,
        operation: &IntegrationOperation,
        commit_seq: u64,
    ) -> Result<Option<ResourceCatalogAdmission>> {
        let Some(plan) = resource_catalog_memory::plan(operation, commit_seq)? else {
            return Ok(None);
        };
        let owner = self
            .memory_catalog_memory
            .as_ref()
            .map(|memory| {
                memory
                    .reserve(plan.bytes)
                    .map_err(|error| Error::Backpressure {
                        code: "RESOURCE_CATALOG_MEMORY".into(),
                        message: format!(
                            "provenance/receipt State retained memory is exhausted: {}",
                            error.message
                        ),
                    })
            })
            .transpose()?;
        Ok(Some(ResourceCatalogAdmission { plan, owner }))
    }

    pub(in crate::engine) fn install_resource_catalog_entry(
        &mut self,
        operation: &IntegrationOperation,
        admission: ResourceCatalogAdmission,
        commit_seq: u64,
    ) -> Result<()> {
        admission.validate(operation, commit_seq)?;
        let ResourceCatalogAdmission { plan, owner } = admission;
        let governed = self.memory_catalog_memory.is_some();
        if governed != owner.is_some() {
            return Err(corrupt_message(
                "resource catalog admission has the wrong retained-memory parent",
            ));
        }
        match operation {
            IntegrationOperation::RegisterProvenance { reference }
                if plan.kind == resource_catalog_memory::ResourceCatalogKind::Provenance =>
            {
                self.provenance
                    .insert(reference.id.clone(), reference.clone());
                if let Some(owner) = owner {
                    self.provenance_catalog_owners
                        .insert(reference.id.clone(), owner);
                }
            }
            IntegrationOperation::RecordExecution { receipt }
                if plan.kind == resource_catalog_memory::ResourceCatalogKind::ExecutionReceipt =>
            {
                self.receipts.insert(receipt.id.clone(), receipt.clone());
                if let Some(owner) = owner {
                    self.receipt_catalog_owners
                        .insert(receipt.id.clone(), owner);
                }
            }
            IntegrationOperation::AdjudicateMemoryFeedback { adjudication }
                if plan.kind
                    == resource_catalog_memory::ResourceCatalogKind::MemoryFeedbackAdjudication =>
            {
                let history_key = (
                    adjudication.tenant_id.clone(),
                    adjudication.feedback_id.clone(),
                    adjudication.revision,
                );
                let latest_key = (
                    adjudication.tenant_id.clone(),
                    adjudication.feedback_id.clone(),
                );
                self.memory_feedback_adjudications_by_feedback
                    .insert(history_key, adjudication.id.clone());
                self.memory_feedback_latest_adjudication
                    .insert(latest_key, adjudication.id.clone());
                self.memory_feedback_adjudications
                    .insert(adjudication.id.clone(), adjudication.clone());
                if let Some(owner) = owner {
                    self.feedback_adjudication_catalog_owners
                        .insert(adjudication.id.clone(), owner);
                }
            }
            _ => {
                return Err(corrupt_message(
                    "resource catalog admission kind differs from durable operation",
                ));
            }
        }
        Ok(())
    }

    pub(in crate::engine) fn install_memory_state(
        &mut self,
        record: &MemoryRecord,
        admission: MemoryStateAdmission,
        commit_seq: u64,
    ) -> Result<()> {
        self.validate_memory_state_admission(&admission, record, commit_seq)?;
        self.memory_versions.push(record.clone());
        self.memories.insert(record.id.clone(), record.clone());
        if let Some(owner) = admission.history_owner {
            self.memory_history_owners.push(owner);
        }
        if let Some(owner) = admission.current_owner {
            self.memory_current_owners.insert(record.id.clone(), owner);
        }
        Ok(())
    }

    pub(in crate::engine) fn validate_memory_state_admission(
        &self,
        admission: &MemoryStateAdmission,
        record: &MemoryRecord,
        commit_seq: u64,
    ) -> Result<()> {
        admission.validate(record, commit_seq)?;
        let governed = self.memory_catalog_memory.is_some();
        if governed != admission.history_owner.is_some()
            || governed != admission.current_owner.is_some()
        {
            return Err(corrupt_message(
                "Memory State admission has the wrong retained-memory parent",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine) fn memory_history_owner_bytes(&self) -> Vec<usize> {
        self.memory_history_owners
            .iter()
            .map(cognivium_common::MemoryReservation::bytes)
            .collect()
    }

    #[cfg(test)]
    pub(in crate::engine) fn memory_current_owner_bytes(&self, id: &str) -> usize {
        self.memory_current_owners
            .get(id)
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn provenance_catalog_owner_bytes(&self, id: &str) -> usize {
        self.provenance_catalog_owners
            .get(id)
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn receipt_catalog_owner_bytes(&self, id: &str) -> usize {
        self.receipt_catalog_owners
            .get(id)
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn feedback_adjudication_catalog_owner_bytes(&self, id: &str) -> usize {
        self.feedback_adjudication_catalog_owners
            .get(id)
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory(version: u64, commit_seq: u64, deleted: bool) -> MemoryRecord {
        MemoryRecord {
            id: "memory-a".into(),
            tenant_id: "tenant-a".into(),
            kind: MemoryKind::Working,
            agent_id: "agent-a".into(),
            content: serde_json::json!({"value": "alpha"}),
            text: "alpha memory".into(),
            source_digest: None,
            provenance_ids: Vec::new(),
            event_time: Some(10),
            expires_at: Some(100),
            version,
            system_from: commit_seq,
            system_to: None,
            deleted,
            derivation: None,
        }
    }

    #[test]
    fn memory_state_admission_rejects_short_budget_and_content_tamper() {
        let record = memory(1, 1, false);
        let required = memory_state_memory::plan(&record, 1)
            .unwrap()
            .total_bytes()
            .unwrap();
        let short = cognivium_common::SharedMemoryBudget::new(required - 1);
        let state = ResourceState::with_catalog_memory(&short);
        let error = state
            .prepare_memory_state_admission(&record, 1)
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. } if code == "MEMORY_STATE_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = cognivium_common::SharedMemoryBudget::new(required);
        let state = ResourceState::with_catalog_memory(&exact);
        let admission = state.prepare_memory_state_admission(&record, 1).unwrap();
        let mut tampered = record.clone();
        tampered.text = "omega memory".into();
        assert!(admission.validate(&tampered, 1).is_err());
        assert_eq!(exact.usage().used, required);
        drop(admission);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn memory_state_owners_retain_history_and_replace_current() {
        let first = memory(1, 1, false);
        let second = memory(2, 2, true);
        let first_plan = memory_state_memory::plan(&first, 1).unwrap();
        let second_plan = memory_state_memory::plan(&second, 2).unwrap();
        let peak = first_plan
            .total_bytes()
            .unwrap()
            .checked_add(second_plan.total_bytes().unwrap())
            .unwrap();
        let parent = cognivium_common::SharedMemoryBudget::new(peak);
        let mut state = ResourceState::with_catalog_memory(&parent);

        let first_admission = state.prepare_memory_state_admission(&first, 1).unwrap();
        state
            .install_memory_state(&first, first_admission, 1)
            .unwrap();
        assert_eq!(parent.usage().used, first_plan.total_bytes().unwrap());
        assert_eq!(
            state.memory_history_owner_bytes(),
            vec![first_plan.history_bytes]
        );
        assert_eq!(
            state.memory_current_owner_bytes(&first.id),
            first_plan.current_bytes
        );

        let second_admission = state.prepare_memory_state_admission(&second, 2).unwrap();
        assert_eq!(parent.usage().used, peak);
        state
            .install_memory_state(&second, second_admission, 2)
            .unwrap();
        assert_eq!(
            parent.usage().used,
            first_plan.history_bytes + second_plan.history_bytes + second_plan.current_bytes
        );
        assert_eq!(
            state.memory_history_owner_bytes(),
            vec![first_plan.history_bytes, second_plan.history_bytes]
        );
        assert_eq!(
            state.memory_current_owner_bytes(&second.id),
            second_plan.current_bytes
        );
        assert_eq!(state.memories[&second.id], second);
    }

    #[test]
    fn provenance_catalog_admission_is_exact_bound_and_content_bound() {
        let reference = ExternalProvenanceRef {
            id: "provenance-a".into(),
            tenant_id: "tenant-a".into(),
            kind: "tool".into(),
            external_id: "runner".into(),
            version: "1".into(),
            digest: "sha256:12345678".into(),
            uri: Some("urn:tool:runner".into()),
            producer_system: "runtime-a".into(),
            commit_seq: 1,
        };
        let operation = IntegrationOperation::RegisterProvenance {
            reference: reference.clone(),
        };
        let required = resource_catalog_memory::plan(&operation, 1)
            .unwrap()
            .unwrap()
            .bytes;
        let short = cognivium_common::SharedMemoryBudget::new(required - 1);
        let short_state = ResourceState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_resource_catalog_admission(&operation, 1),
            Err(Error::Backpressure { ref code, .. }) if code == "RESOURCE_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = cognivium_common::SharedMemoryBudget::new(required);
        let mut state = ResourceState::with_catalog_memory(&exact);
        let admission = state
            .prepare_resource_catalog_admission(&operation, 1)
            .unwrap()
            .unwrap();
        assert_eq!(exact.usage().used, required);
        let mut tampered = operation.clone();
        let IntegrationOperation::RegisterProvenance {
            reference: tampered_reference,
        } = &mut tampered
        else {
            unreachable!()
        };
        tampered_reference.version = "2".into();
        assert!(admission.validate(&tampered, 1).is_err());
        state
            .install_resource_catalog_entry(&operation, admission, 1)
            .unwrap();
        assert_eq!(state.provenance["provenance-a"], reference.clone());
        assert_eq!(
            state.provenance_catalog_owner_bytes("provenance-a"),
            required
        );
        assert_eq!(state.receipt_catalog_owner_bytes("receipt-a"), 0);
        assert_eq!(exact.usage().used, required);
    }
}
