//! Runtime-neutral planning for policy, security anchors and signed Hook Rules.

use super::*;
use cognivium_common::MemoryReservation;
use cognivium_hook_ir::{MAX_RULE_BYTES, Rule};
use cognivium_policy::PolicySnapshot;

pub(in crate::engine) struct PreparedPolicyPublication {
    deadline: Deadline,
    publication: ObjectPolicyPublication,
    snapshot: PolicySnapshot,
    tenant: String,
    subject: String,
    idempotency_key: String,
    request_digest: String,
    ownership: MemoryReservation,
}

pub(in crate::engine) struct PreparedHookRulePublication {
    deadline: Deadline,
    change: HookRuleChange,
    generation: u64,
    tenant: String,
    subject: String,
    idempotency_key: String,
    request_digest: String,
    ownership: MemoryReservation,
}

pub(in crate::engine) struct PlannedPolicyIntegration {
    pub(in crate::engine) tenant: String,
    pub(in crate::engine) idempotency_key: String,
    pub(in crate::engine) operation: IntegrationOperation,
    pub(in crate::engine) action: &'static str,
    pub(in crate::engine) event_type: &'static str,
    pub(in crate::engine) aggregate_id: String,
    pub(in crate::engine) version: u64,
    pub(in crate::engine) audit_subject: String,
    pub(in crate::engine) request_digest: String,
    pub(in crate::engine) deadline: Deadline,
    pub(in crate::engine) _ownership: MemoryReservation,
}

pub(in crate::engine) struct OwnedPolicyIntegrationRecord {
    pub(in crate::engine) record: IntegrationRecord,
    pub(in crate::engine) deadline: Deadline,
    _ownership: MemoryReservation,
}

impl OwnedPolicyIntegrationRecord {
    /// Intact tuple drop destroys the record before its charge. A consumer
    /// binding these parts separately must declare the owner before the data.
    pub(in crate::engine) fn into_parts(self) -> (IntegrationRecord, Deadline, MemoryReservation) {
        (self.record, self.deadline, self._ownership)
    }
}

pub(in crate::engine) fn prepare_policy_publication(
    memory: &cognivium_common::SharedMemoryBudget,
    principal: &ObjectPolicyPrincipal,
    idempotency_key: &str,
    request: &ObjectPolicyPublishRequest,
) -> Result<PreparedPolicyPublication> {
    let deadline = deadline(request.deadline_ms)?;
    validate_integration_identity(&principal.tenant, idempotency_key)?;
    if !validation::valid_auxiliary(idempotency_key) {
        return Err(Error::InvalidInput(
            "object-policy idempotency key must contain 1..=512 canonical bytes".into(),
        ));
    }
    let ownership = validation::reserve(memory, request.document.len())?;
    let snapshot = PolicySnapshot::from_json(request.document.as_bytes())
        .map_err(|_| Error::InvalidInput("object-policy source is invalid".into()))?;
    if snapshot.tenant() != principal.tenant {
        return Err(Error::Forbidden);
    }
    let publication = ObjectPolicyPublication {
        decode_owner: None,
        document: request.document.clone(),
        generation: snapshot.generation(),
        expected_generation: request.expected_generation,
        digest: Digest::from_blake3_bytes(snapshot.digest()),
        identity_generation: principal.identity_generation,
        context_digest: principal.context_digest.clone(),
        bootstrap_authority: principal.bootstrap,
        request_agent: principal.agent.clone(),
        request_purpose: principal.purpose.clone(),
        request_workspace: principal.workspace.clone(),
    };
    let request_digest =
        validation::request_digest(&principal.tenant, &principal.subject, &publication)?;
    Ok(PreparedPolicyPublication {
        deadline,
        publication,
        snapshot,
        tenant: principal.tenant.clone(),
        subject: principal.subject.clone(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest,
        ownership,
    })
}

pub(in crate::engine) fn prepare_hook_rule_publication(
    memory: &cognivium_common::SharedMemoryBudget,
    principal: &ObjectPolicyPrincipal,
    idempotency_key: &str,
    request: &HookRulePublishRequest,
) -> Result<PreparedHookRulePublication> {
    let deadline = deadline(request.deadline_ms)?;
    validate_integration_identity(&principal.tenant, idempotency_key)?;
    if request.change.document.len() > MAX_RULE_BYTES || request.change.document.is_empty() {
        return Err(Error::InvalidInput("Hook rule length is invalid".into()));
    }
    let ownership = validation::reserve(memory, request.change.document.len())?;
    let rule: Rule = serde_json::from_str(&request.change.document)
        .map_err(|_| Error::InvalidInput("Hook rule JSON is invalid".into()))?;
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(
        &mut writer,
        &(
            "cognivium.hook.publish.v1",
            &principal.tenant,
            &principal.subject,
            principal.identity_generation,
            &principal.context_digest,
            &request.change,
        ),
    )?;
    let request_digest = Digest::from_blake3_bytes(writer.finish().0).value;
    Ok(PreparedHookRulePublication {
        deadline,
        change: request.change.clone(),
        generation: rule.generation,
        tenant: principal.tenant.clone(),
        subject: principal.subject.clone(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest,
        ownership,
    })
}

impl PreparedPolicyPublication {
    pub(in crate::engine) fn authorize(
        &self,
        principal: &ObjectPolicyPrincipal,
        current: Option<&ObjectPolicyLease>,
    ) -> Result<()> {
        if self.tenant != principal.tenant || self.subject != principal.subject {
            return Err(Error::Forbidden);
        }
        if let Some(current) = current {
            current.authorize_management(principal, self.deadline)
        } else if principal.bootstrap && principal.workspace.is_none() {
            Ok(())
        } else {
            Err(Error::Forbidden)
        }
    }

    pub(in crate::engine) fn request_digest(&self) -> &str {
        &self.request_digest
    }

    pub(in crate::engine) fn tenant(&self) -> &str {
        &self.tenant
    }

    pub(in crate::engine) fn idempotency_key(&self) -> &str {
        &self.idempotency_key
    }

    pub(in crate::engine) fn deadline(&self) -> Deadline {
        self.deadline
    }

    pub(in crate::engine) fn finish(
        self,
        current: Option<&ObjectPolicyLease>,
        catalog: &PolicyCatalog,
    ) -> Result<PlannedPolicyIntegration> {
        if self.publication.expected_generation != current.map(ObjectPolicyLease::generation)
            || current.is_some_and(|policy| self.snapshot.generation() <= policy.generation())
        {
            return Err(Error::Conflict(
                "object-policy generation or expected predecessor differs".into(),
            ));
        }
        let operation = if catalog.anchor_authority(&self.tenant)?.is_some() {
            let predecessor = catalog
                .security_state(&self.tenant)?
                .ok_or(Error::Forbidden)?
                .predecessor();
            IntegrationOperation::PublishLinkedObjectPolicy {
                publication: Box::new(LinkedObjectPolicyPublication {
                    decode_owner: None,
                    policy: self.publication,
                    predecessor,
                }),
            }
        } else {
            IntegrationOperation::PublishObjectPolicy {
                publication: Box::new(self.publication),
            }
        };
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(PlannedPolicyIntegration {
            aggregate_id: identity(&self.tenant),
            version: self.snapshot.generation(),
            operation,
            action: "security.policy.publish",
            event_type: "security.policy.published",
            tenant: self.tenant,
            idempotency_key: self.idempotency_key,
            audit_subject: self.subject,
            request_digest: self.request_digest,
            deadline: self.deadline,
            _ownership: self.ownership,
        })
    }
}

impl PreparedHookRulePublication {
    pub(in crate::engine) fn authorize(
        &self,
        principal: &ObjectPolicyPrincipal,
        current: Option<&ObjectPolicyLease>,
    ) -> Result<()> {
        if self.tenant != principal.tenant || self.subject != principal.subject {
            return Err(Error::Forbidden);
        }
        current
            .ok_or(Error::Forbidden)?
            .authorize_management(principal, self.deadline)
    }

    pub(in crate::engine) fn request_digest(&self) -> &str {
        &self.request_digest
    }

    pub(in crate::engine) fn tenant(&self) -> &str {
        &self.tenant
    }

    pub(in crate::engine) fn idempotency_key(&self) -> &str {
        &self.idempotency_key
    }

    pub(in crate::engine) fn deadline(&self) -> Deadline {
        self.deadline
    }

    pub(in crate::engine) fn generation(&self) -> u64 {
        self.generation
    }

    pub(in crate::engine) fn stage(&self) -> cognivium_hook_ir::Stage {
        self.change.stage
    }

    pub(in crate::engine) fn finish(self) -> Result<PlannedPolicyIntegration> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let aggregate_id = format!("hook:{}:{:?}", self.tenant, self.change.stage);
        Ok(PlannedPolicyIntegration {
            tenant: self.tenant,
            idempotency_key: self.idempotency_key,
            operation: IntegrationOperation::PublishHookRule {
                change: Box::new(self.change),
            },
            action: "security.hook.publish",
            event_type: "security.hook.changed",
            aggregate_id,
            version: self.generation,
            audit_subject: self.subject,
            request_digest: self.request_digest,
            deadline: self.deadline,
            _ownership: self.ownership,
        })
    }
}

impl PlannedPolicyIntegration {
    pub(in crate::engine) fn into_record(
        self,
        state: &State,
    ) -> Result<OwnedPolicyIntegrationRecord> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let commit_seq = next_sequence(state)?;
        let committed_at = now_millis();
        let format_version = match &self.operation {
            IntegrationOperation::PublishObjectPolicy { .. }
            | IntegrationOperation::PublishLinkedObjectPolicy { .. }
            | IntegrationOperation::BindObjectSecurityAnchor { .. } => 1,
            IntegrationOperation::PublishHookRule { .. } => 3,
            _ => {
                return Err(Error::InvalidInput(
                    "policy planner produced an unsupported operation".into(),
                ));
            }
        };
        let audit = AuditEvent {
            id: resource_id(&self.tenant, "audit"),
            tenant_id: self.tenant.clone(),
            action: self.action.into(),
            subject: self.audit_subject,
            object_ids: vec![self.aggregate_id.clone()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq,
            hook: None,
        };
        let outbox = OutboxEvent {
            id: resource_id(&self.tenant, "outbox"),
            tenant_id: self.tenant.clone(),
            event_type: self.event_type.into(),
            aggregate_id: self.aggregate_id,
            commit_seq,
            created_at: committed_at,
            hook: None,
        };
        Ok(OwnedPolicyIntegrationRecord {
            record: IntegrationRecord {
                decoded_memory: None,
                format_version,
                commit_seq,
                committed_at,
                tenant_id: self.tenant,
                idempotency_key: self.idempotency_key,
                request_digest: Some(self.request_digest),
                hook_stamp: None,
                operation: self.operation,
                audit,
                outbox: Some(outbox),
            },
            deadline: self.deadline,
            _ownership: self._ownership,
        })
    }
}
