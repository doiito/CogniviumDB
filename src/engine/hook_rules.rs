//! Hook admission is part of the existing integration commit and replay path.
use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    FailurePolicy, HookError, HookInput, KnowledgePromotionDecision, PreparedChange,
    ResourceListField, ResourceWriteDecision, RuleStamp, Stage,
};

const DERIVED_RESOURCE_ID_DOMAIN: &[u8] = b"cognivium-hook-derived-resource-id-v1\0";

pub(super) struct ResourceIdSelection<'a> {
    pub(super) tenant: &'a str,
    pub(super) audit_subject: &'a str,
    pub(super) payload: &'a ResourcePayload,
    pub(super) request_id_implicit: bool,
    pub(super) existing: bool,
    pub(super) identity_verifier: Option<&'a dyn QueryIdentityVerifier>,
    pub(super) deadline: Option<Deadline>,
    pub(super) now: i64,
}

#[derive(Default)]
pub(super) struct ResourceWriteEffect {
    pub(super) derived_id: Option<String>,
    pub(super) list_field: Option<ResourceListField>,
}

pub(super) struct ManagementEventAdmission {
    pub(super) committed_at: TimestampMillis,
    pub(super) event: Option<OutboxHookRoute>,
}

pub(super) fn admission_error(error: HookError) -> Error {
    match error {
        HookError::Deadline => Error::DeadlineExceeded,
        HookError::Exhausted => Error::Backpressure {
            code: "HOOK_BUDGET".into(),
            message: "Hook resource budget exhausted".into(),
        },
        HookError::Invalid | HookError::Signature => {
            Error::InvalidInput("Hook rule or signature is invalid".into())
        }
        HookError::Expired | HookError::Rejected | HookError::Revoked => Error::Forbidden,
    }
}

fn record_time(record: &IntegrationRecord) -> Result<u64> {
    u64::try_from(record.committed_at).map_err(|_| corrupt_message("Hook commit time is invalid"))
}

pub(super) fn prepare_change(
    state: &State,
    record: &IntegrationRecord,
) -> Result<Option<PreparedChange>> {
    let IntegrationOperation::PublishHookRule { change } = &record.operation else {
        return Ok(None);
    };
    let signature = STANDARD_NO_PAD
        .decode(change.signature_base64.as_bytes())
        .map_err(|_| corrupt_message("Hook signature encoding is invalid"))?;
    if signature.len() != 64 {
        return Err(corrupt_message("Hook signature length is invalid"));
    }
    state
        .hooks
        .prepare(
            change.document.as_bytes(),
            &signature,
            &record.tenant_id,
            &change.key_id,
            change.stage,
            record_time(record)?,
        )
        .map(Some)
        .map_err(admission_error)
}

fn resource_object(operation: &IntegrationOperation) -> Option<&ResourceObject> {
    match operation {
        IntegrationOperation::CreateLabeledResource { object, .. }
        | IntegrationOperation::UpsertResource { object }
        | IntegrationOperation::DeleteResource { object }
        | IntegrationOperation::WriteAuthorizedResource { object, .. } => Some(object),
        _ => None,
    }
}

fn authenticated_resource_operation(operation: &IntegrationOperation) -> bool {
    matches!(
        operation,
        IntegrationOperation::CreateLabeledResource { .. }
            | IntegrationOperation::WriteAuthorizedResource { .. }
    )
}

fn memory_mutation_event(operation: &IntegrationOperation) -> Option<&'static str> {
    match operation {
        IntegrationOperation::UpsertMemory { .. } => Some("memory.changed"),
        IntegrationOperation::DeleteMemory { .. } => Some("memory.deleted"),
        _ => None,
    }
}

fn provenance_execution_event(operation: &IntegrationOperation) -> Option<&'static str> {
    match operation {
        IntegrationOperation::RegisterProvenance { .. } => Some("provenance.registered"),
        IntegrationOperation::RecordExecution { .. } => Some("execution.recorded"),
        _ => None,
    }
}

pub(super) fn select_resource_write_effect(
    state: &State,
    selection: ResourceIdSelection<'_>,
) -> Result<ResourceWriteEffect> {
    let now = u64::try_from(selection.now).map_err(|_| Error::Forbidden)?;
    let Some(rule) = state
        .hooks
        .current(selection.tenant, Stage::ResourceWrite, now)
        .map_err(admission_error)?
    else {
        return Ok(ResourceWriteEffect::default());
    };
    let (identity_verifier, deadline) = selection
        .identity_verifier
        .zip(selection.deadline)
        .ok_or(Error::Forbidden)?;
    identity_verifier.verify(deadline)?;
    let input = resource_write_input(selection.tenant, selection.audit_subject, selection.payload);
    let mut fuel = 65;
    match rule
        .resource_write_decision(&input, deadline, now, &mut fuel)
        .map_err(admission_error)?
    {
        ResourceWriteDecision::Allow => Ok(ResourceWriteEffect::default()),
        ResourceWriteDecision::Reject => Err(admission_error(HookError::Rejected)),
        ResourceWriteDecision::DeriveResourceId { prefix: _ } if selection.existing => {
            Ok(ResourceWriteEffect::default())
        }
        ResourceWriteDecision::DeriveResourceId { .. } if !selection.request_id_implicit => {
            Err(Error::Forbidden)
        }
        ResourceWriteDecision::DeriveResourceId { prefix } => Ok(ResourceWriteEffect {
            derived_id: Some(derived_resource_id(
                selection.tenant,
                selection.payload,
                prefix,
            )?),
            list_field: None,
        }),
        ResourceWriteDecision::CanonicalizeResourceList { field } => Ok(ResourceWriteEffect {
            derived_id: None,
            list_field: Some(field),
        }),
    }
}

fn resource_write_input<'a>(
    tenant: &'a str,
    audit_subject: &'a str,
    payload: &'a ResourcePayload,
) -> HookInput<'a> {
    let mut input = HookInput::new(tenant);
    input.subject = Some(audit_subject);
    input.resource_kind = Some(payload.type_name());
    input
}

fn knowledge_promotion_input<'a>(tenant: &'a str, observation: &'a Observation) -> HookInput<'a> {
    let mut input = HookInput::new(tenant);
    input.knowledge_subject = Some(&observation.input.subject);
    input.knowledge_predicate = Some(&observation.input.predicate);
    input
}

pub(super) fn select_knowledge_promotion(
    state: &State,
    tenant: &str,
    observation: &Observation,
    deadline: Deadline,
    now: i64,
) -> Result<Option<RuleStamp>> {
    let now = u64::try_from(now).map_err(|_| Error::Forbidden)?;
    let Some(rule) = state
        .hooks
        .current(tenant, Stage::KnowledgePromotion, now)
        .map_err(admission_error)?
    else {
        return Ok(None);
    };
    if observation.tenant_id != tenant {
        return Err(Error::NotFound);
    }
    if observation.status != ObservationStatus::ReviewRequired {
        return Err(Error::Conflict(
            "only review-required observations can be promoted".into(),
        ));
    }
    let input = knowledge_promotion_input(tenant, observation);
    let mut fuel = 65;
    let decision = match rule.knowledge_promotion_decision(&input, deadline, now, &mut fuel) {
        Ok(decision) => decision,
        Err(_) if rule.failure_policy() == FailurePolicy::Quarantine => {
            return governed_quarantine(observation);
        }
        Err(error) => return Err(admission_error(error)),
    };
    match decision {
        KnowledgePromotionDecision::Allow => state
            .hooks
            .stamp(tenant, Stage::KnowledgePromotion)
            .map(Some)
            .ok_or(Error::Forbidden),
        KnowledgePromotionDecision::Reject => Err(admission_error(HookError::Rejected)),
        KnowledgePromotionDecision::Quarantine => governed_quarantine(observation),
    }
}

fn governed_quarantine(observation: &Observation) -> Result<Option<RuleStamp>> {
    if observation.quarantine.is_none() {
        return Err(Error::Forbidden);
    }
    Err(Error::Conflict(
        "observation remains in governed quarantine".into(),
    ))
}

fn derived_resource_id(tenant: &str, payload: &ResourcePayload, prefix: &str) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(DERIVED_RESOURCE_ID_DOMAIN);
    hash_field(&mut hasher, tenant.as_bytes())?;
    hash_field(&mut hasher, payload.type_name().as_bytes())?;
    match payload {
        ResourcePayload::Resource { iri, .. } => hash_field(&mut hasher, iri.as_bytes())?,
        ResourcePayload::Entity { canonical_id, .. } => {
            hash_field(&mut hasher, canonical_id.as_bytes())?;
        }
        ResourcePayload::Artifact { uri, .. } => hash_field(&mut hasher, uri.as_bytes())?,
        ResourcePayload::Chunk {
            artifact_id,
            locator,
            ..
        } => {
            hash_field(&mut hasher, artifact_id.as_bytes())?;
            hash_field(&mut hasher, locator.as_bytes())?;
        }
    }
    let encoded = hasher.finalize().to_hex();
    let capacity = prefix
        .len()
        .checked_add(encoded.len())
        .ok_or_else(hook_budget)?;
    let mut id = String::new();
    id.try_reserve_exact(capacity).map_err(|_| hook_budget())?;
    id.push_str(prefix);
    id.push_str(encoded.as_str());
    Ok(id)
}

fn hash_field(hasher: &mut blake3::Hasher, bytes: &[u8]) -> Result<()> {
    let length = u64::try_from(bytes.len()).map_err(|_| hook_budget())?;
    hasher.update(&length.to_le_bytes());
    hasher.update(bytes);
    Ok(())
}

pub(super) fn hook_budget() -> Error {
    Error::Backpressure {
        code: "HOOK_BUDGET".into(),
        message: "Hook resource budget exhausted".into(),
    }
}

fn resource_list_transformation(
    operation: &IntegrationOperation,
) -> Option<&ResourceListTransformation> {
    match operation {
        IntegrationOperation::CreateLabeledResource { application, .. } => {
            application.resource_list_transformation.as_ref()
        }
        IntegrationOperation::WriteAuthorizedResource { authorization, .. } => {
            authorization.resource_list_transformation.as_ref()
        }
        _ => None,
    }
}

fn canonicalized_write_matches(
    operation: &IntegrationOperation,
    object: &ResourceObject,
    field: ResourceListField,
) -> Result<bool> {
    if object.deleted {
        return Ok(resource_list_transformation(operation).is_none());
    }
    let Some(proof) = resource_list_transformation(operation) else {
        return Ok(false);
    };
    if proof.field != field {
        return Ok(false);
    }
    resource_hook_transform::restore_original(&object.payload, proof)?;
    Ok(true)
}

fn derived_create_matches(
    operation: &IntegrationOperation,
    tenant: &str,
    object: &ResourceObject,
    prefix: &str,
) -> Result<bool> {
    let IntegrationOperation::CreateLabeledResource { application, .. } = operation else {
        return Ok(true);
    };
    Ok(application.request_id_implicit
        && object.id == derived_resource_id(tenant, &object.payload, prefix)?)
}

pub(super) fn check_resource_write(
    state: &State,
    operation: &IntegrationOperation,
    tenant: &str,
    audit_subject: &str,
    identity_verifier: Option<&dyn QueryIdentityVerifier>,
    deadline: Option<Deadline>,
    now: i64,
) -> Result<Option<RuleStamp>> {
    let Some(object) = resource_object(operation) else {
        return Ok(None);
    };
    let now = u64::try_from(now).map_err(|_| Error::Forbidden)?;
    let Some(rule) = state
        .hooks
        .current(tenant, Stage::ResourceWrite, now)
        .map_err(admission_error)?
    else {
        return Ok(None);
    };
    if !authenticated_resource_operation(operation) || identity_verifier.is_none() {
        return Err(Error::Forbidden);
    }
    let deadline = deadline.ok_or(Error::Forbidden)?;
    identity_verifier.expect("checked above").verify(deadline)?;
    let input = resource_write_input(tenant, audit_subject, &object.payload);
    let mut fuel = 65;
    match rule
        .resource_write_decision(&input, deadline, now, &mut fuel)
        .map_err(admission_error)?
    {
        ResourceWriteDecision::Allow => {
            if resource_list_transformation(operation).is_some() {
                return Err(Error::Forbidden);
            }
        }
        ResourceWriteDecision::Reject => return Err(admission_error(HookError::Rejected)),
        ResourceWriteDecision::DeriveResourceId { prefix } => {
            if resource_list_transformation(operation).is_some() {
                return Err(Error::Forbidden);
            }
            if !derived_create_matches(operation, tenant, object, prefix)? {
                return Err(Error::Forbidden);
            }
        }
        ResourceWriteDecision::CanonicalizeResourceList { field } => {
            if !canonicalized_write_matches(operation, object, field)? {
                return Err(Error::Forbidden);
            }
        }
    }
    Ok(state.hooks.stamp(tenant, Stage::ResourceWrite))
}

/// Route only the existing business Outbox event. This never publishes a
/// third event or invokes an external callback inside the transaction.
pub(super) fn route_business_outbox(
    state: &State,
    operation: &IntegrationOperation,
    outbox: &OutboxEvent,
    tenant: &str,
    audit_subject: &str,
    identity_verifier: Option<&dyn QueryIdentityVerifier>,
    deadline: Option<Deadline>,
) -> Result<Option<OutboxHookRoute>> {
    if let Some(event_type) = memory_mutation_event(operation) {
        if outbox.tenant_id != tenant || outbox.event_type != event_type {
            return Err(Error::InvalidInput(
                "Memory Event Hook context differs from its operation".into(),
            ));
        }
        return route_durable_outbox(
            state,
            tenant,
            event_type,
            deadline.ok_or(Error::Forbidden)?,
            outbox.created_at,
        );
    }
    if matches!(operation, IntegrationOperation::ConsolidateMemory { .. }) {
        if outbox.tenant_id != tenant || outbox.event_type != "memory.consolidated" {
            return Err(Error::InvalidInput(
                "Memory consolidation Event Hook context differs from its operation".into(),
            ));
        }
        return route_memory_consolidation_outbox(
            state,
            tenant,
            deadline.ok_or(Error::Forbidden)?,
            outbox.created_at,
        );
    }
    if matches!(operation, IntegrationOperation::RecordMemoryFeedback { .. }) {
        if outbox.tenant_id != tenant || outbox.event_type != "memory.feedback.recorded" {
            return Err(Error::InvalidInput(
                "Memory feedback Event Hook context differs from its operation".into(),
            ));
        }
        return route_memory_feedback_outbox(
            state,
            tenant,
            deadline.ok_or(Error::Forbidden)?,
            outbox.created_at,
        );
    }
    if matches!(
        operation,
        IntegrationOperation::AdjudicateMemoryFeedback { .. }
    ) {
        if outbox.tenant_id != tenant || outbox.event_type != "memory.feedback.adjudicated" {
            return Err(Error::InvalidInput(
                "Memory feedback adjudication Event Hook context differs from its operation".into(),
            ));
        }
        return route_memory_feedback_adjudication_outbox(
            state,
            tenant,
            deadline.ok_or(Error::Forbidden)?,
            outbox.created_at,
        );
    }
    if let Some(event_type) = provenance_execution_event(operation) {
        if outbox.tenant_id != tenant || outbox.event_type != event_type {
            return Err(Error::InvalidInput(
                "Provenance Event Hook context differs from its operation".into(),
            ));
        }
        return route_provenance_execution_outbox(
            state,
            tenant,
            operation,
            deadline.ok_or(Error::Forbidden)?,
            outbox.created_at,
        );
    }
    if matches!(
        operation,
        IntegrationOperation::UpsertSemanticDocument { .. }
    ) {
        if outbox.tenant_id != tenant || outbox.event_type != "semantic_document.changed" {
            return Err(Error::InvalidInput(
                "Semantic document Event Hook context differs from its operation".into(),
            ));
        }
        return route_semantic_document_outbox(
            state,
            tenant,
            deadline.ok_or(Error::Forbidden)?,
            outbox.created_at,
        );
    }
    if resource_object(operation).is_none() {
        return Ok(None);
    }
    let now = u64::try_from(outbox.created_at).map_err(|_| Error::Forbidden)?;
    let Some(rule) = state
        .hooks
        .current(tenant, Stage::Event, now)
        .map_err(admission_error)?
    else {
        return Ok(None);
    };
    if !authenticated_resource_operation(operation) || identity_verifier.is_none() {
        return Err(Error::Forbidden);
    }
    let deadline = deadline.ok_or(Error::Forbidden)?;
    identity_verifier.expect("checked above").verify(deadline)?;
    let mut input = HookInput::new(tenant);
    input.subject = Some(audit_subject);
    input.event_type = Some(&outbox.event_type);
    let mut fuel = 65;
    let route = rule
        .route_outbox(&input, deadline, now, &mut fuel)
        .map_err(admission_error)?
        .map(str::to_owned);
    Ok(Some(OutboxHookRoute {
        stamp: state
            .hooks
            .stamp(tenant, Stage::Event)
            .ok_or(Error::Forbidden)?,
        route,
    }))
}

/// Route the existing knowledge-promotion event from durable fields only.
/// The request reviewer is audit text, not an authenticated Event subject.
pub(super) fn route_knowledge_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "claim.verified", deadline, now)
}

/// Route the existing single-Claim transition event from durable fields only.
/// The request actor and reason are audit text, not an authenticated selector.
pub(super) fn route_claim_transition_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "claim.transitioned", deadline, now)
}

/// Route the existing atomic Claim-batch event without exposing request text
/// or the individual Claim identifiers as authenticated selector fields.
pub(super) fn route_claim_batch_transition_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "claim.batch_transitioned", deadline, now)
}

/// Route one existing contradiction lifecycle event. Request authors,
/// resolvers and relation contents are not authenticated Event subjects.
pub(super) fn route_contradiction_outbox(
    state: &State,
    tenant: &str,
    status: ContradictionStatus,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    let event_type = match status {
        ContradictionStatus::Open => "contradiction.opened",
        ContradictionStatus::Resolved => "contradiction.resolved",
    };
    route_durable_outbox(state, tenant, event_type, deadline, now)
}

/// Route the one durable event emitted by an atomic Observation expiry batch.
/// Cutoff, members, predecessor fields and the derived aggregate are not
/// authenticated Event selectors.
pub(super) fn route_observation_expiry_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "observation.batch_expired", deadline, now)
}

/// Route the existing Context registration event from durable tenant and fixed
/// event identity only. Actor, Context identity, content and digest are not
/// authenticated Event selectors.
pub(super) fn route_context_registration_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "context.registered", deadline, now)
}

/// Route one existing ShapeSet lifecycle event from durable tenant and fixed
/// operation identity only. Actor, schema, generation and CAS are untrusted.
pub(super) fn route_shape_set_outbox(
    state: &State,
    tenant: &str,
    event_type: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    if !matches!(event_type, "shape_set.registered" | "shape_set.activated") {
        return Err(Error::InvalidInput(
            "ShapeSet Event Hook requires a lifecycle event".into(),
        ));
    }
    route_durable_outbox(state, tenant, event_type, deadline, now)
}

/// Route one existing Ontology lifecycle event from durable tenant and fixed
/// operation identity only. Actor, document, generation and CAS are untrusted.
pub(super) fn route_ontology_outbox(
    state: &State,
    tenant: &str,
    event_type: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    if !matches!(event_type, "ontology.registered" | "ontology.activated") {
        return Err(Error::InvalidInput(
            "Ontology Event Hook requires a lifecycle event".into(),
        ));
    }
    route_durable_outbox(state, tenant, event_type, deadline, now)
}

/// Route one existing ProjectionSet lifecycle event from durable tenant and
/// fixed operation identity only. Build inputs, rows, actor and CAS are untrusted.
pub(super) fn route_projection_set_outbox(
    state: &State,
    tenant: &str,
    event_type: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    if !matches!(
        event_type,
        "projection_set.registered" | "projection_set.built" | "projection_set.activated"
    ) {
        return Err(Error::InvalidInput(
            "ProjectionSet Event Hook requires a lifecycle event".into(),
        ));
    }
    route_durable_outbox(state, tenant, event_type, deadline, now)
}

/// Route the one durable event emitted by an atomic Memory TTL batch. Request
/// shape, batch identity, candidates and the internal reaper subject are not
/// authenticated Event selectors.
pub(super) fn route_memory_expiry_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(
        state,
        tenant,
        "memory.expiry_batch_committed",
        deadline,
        now,
    )
}

/// Route an existing Memory mutation event from durable tenant and operation
/// identity only. Memory contents, version and request identity are untrusted.
pub(super) fn route_memory_mutation_outbox(
    state: &State,
    tenant: &str,
    operation: &IntegrationOperation,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    let event_type = memory_mutation_event(operation).ok_or_else(|| {
        Error::InvalidInput("Memory Event Hook requires an upsert or delete".into())
    })?;
    route_durable_outbox(state, tenant, event_type, deadline, now)
}

/// Route the existing atomic Memory consolidation event from durable tenant
/// and event identity only. Consolidation inputs, proof and actor are not
/// authenticated Event selectors.
pub(super) fn route_memory_consolidation_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "memory.consolidated", deadline, now)
}

/// Route the existing immutable Memory feedback event from durable tenant and
/// event identity only. Target, actor, signal and evidence are not trusted
/// Event selectors.
pub(super) fn route_memory_feedback_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "memory.feedback.recorded", deadline, now)
}

/// Route the existing immutable Memory feedback adjudication event from
/// durable tenant and event identity only. Reviewer, disposition, revision,
/// reason, evidence and request digest are not trusted Event selectors.
pub(super) fn route_memory_feedback_adjudication_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "memory.feedback.adjudicated", deadline, now)
}

/// Route the existing provenance or execution receipt event from durable
/// tenant and operation identity only. All source/receipt fields and the
/// request digest are untrusted Event selectors.
pub(super) fn route_provenance_execution_outbox(
    state: &State,
    tenant: &str,
    operation: &IntegrationOperation,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    let event_type = provenance_execution_event(operation).ok_or_else(|| {
        Error::InvalidInput(
            "Provenance Event Hook requires provenance or execution operation".into(),
        )
    })?;
    route_durable_outbox(state, tenant, event_type, deadline, now)
}

/// Route the existing semantic-document change from durable tenant and fixed
/// event identity only. Document, derived and projection fields are untrusted.
pub(super) fn route_semantic_document_outbox(
    state: &State,
    tenant: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    route_durable_outbox(state, tenant, "semantic_document.changed", deadline, now)
}

fn route_durable_outbox(
    state: &State,
    tenant: &str,
    event_type: &str,
    deadline: Deadline,
    now: i64,
) -> Result<Option<OutboxHookRoute>> {
    let now = u64::try_from(now).map_err(|_| Error::Forbidden)?;
    let Some(rule) = state
        .hooks
        .current(tenant, Stage::Event, now)
        .map_err(admission_error)?
    else {
        return Ok(None);
    };
    let mut input = HookInput::new(tenant);
    input.event_type = Some(event_type);
    let mut fuel = 65;
    let route = rule
        .route_outbox(&input, deadline, now, &mut fuel)
        .map_err(admission_error)?
        .map(str::to_owned);
    Ok(Some(OutboxHookRoute {
        stamp: state
            .hooks
            .stamp(tenant, Stage::Event)
            .ok_or(Error::Forbidden)?,
        route,
    }))
}

fn replay_durable_outbox(
    state: &State,
    tenant: &str,
    event_type: &str,
    now: u64,
) -> Result<OutboxHookRoute> {
    let rule = state
        .hooks
        .current(tenant, Stage::Event, now)
        .map_err(|_| corrupt_message("durable Event Hook is unavailable at commit"))?
        .ok_or_else(|| corrupt_message("durable Event Hook rule is missing"))?;
    let mut input = HookInput::new(tenant);
    input.event_type = Some(event_type);
    let mut fuel = 65;
    let route = rule
        .route_outbox_replay(&input, now, &mut fuel)
        .map_err(|_| corrupt_message("durable Event Hook route cannot be replayed"))?
        .map(str::to_owned);
    Ok(OutboxHookRoute {
        stamp: state
            .hooks
            .stamp(tenant, Stage::Event)
            .ok_or_else(|| corrupt_message("durable Event Hook stamp is missing"))?,
        route,
    })
}

pub(super) fn validate_management_outbox_route(
    state: &State,
    record: &ManagementRecord,
) -> Result<()> {
    if !record.supported_format_pair() {
        return Err(corrupt_message(
            "Management Event Hook format and proof do not match",
        ));
    }
    let actual = record.outbox.hook.as_ref();
    if record.format_version == 1 {
        return Ok(());
    }
    let expected_event_type = match (&record.operation, record.format_version) {
        (ManagementOperation::ClaimTransition { .. }, 2) => "claim.transitioned",
        (ManagementOperation::ClaimBatchTransition { .. }, 3) => "claim.batch_transitioned",
        (ManagementOperation::ApplyContradiction { relation, .. }, 4) => match relation.status {
            ContradictionStatus::Open => "contradiction.opened",
            ContradictionStatus::Resolved => "contradiction.resolved",
        },
        (ManagementOperation::ExpireObservationBatch { .. }, 5) => "observation.batch_expired",
        (ManagementOperation::RegisterContext { .. }, 6) => "context.registered",
        (ManagementOperation::RegisterShapeSet { .. }, 7) => "shape_set.registered",
        (ManagementOperation::ActivateShapeSet { .. }, 7) => "shape_set.activated",
        (ManagementOperation::RegisterOntology { .. }, 8) => "ontology.registered",
        (ManagementOperation::ActivateOntology { .. }, 8) => "ontology.activated",
        (ManagementOperation::RegisterProjectionSet { .. }, 9) => "projection_set.registered",
        (ManagementOperation::BuildProjectionSet { .. }, 9) => "projection_set.built",
        (ManagementOperation::ActivateProjectionSet { .. }, 9) => "projection_set.activated",
        _ => {
            return Err(corrupt_message(
                "Management Event Hook operation and format do not match",
            ));
        }
    };
    if record.outbox.tenant_id != record.tenant_id
        || record.outbox.event_type != expected_event_type
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
    {
        return Err(corrupt_message("Management Event Hook context is invalid"));
    }
    let rule = state
        .hooks
        .current(
            &record.tenant_id,
            Stage::Event,
            record_time_management(record)?,
        )
        .map_err(|_| corrupt_message("Management Event Hook is unavailable at commit"))?
        .ok_or_else(|| corrupt_message("Management Event Hook rule is missing"))?;
    let mut input = HookInput::new(&record.tenant_id);
    input.event_type = Some(&record.outbox.event_type);
    let mut fuel = 65;
    let route = rule
        .route_outbox_replay(&input, record_time_management(record)?, &mut fuel)
        .map_err(|_| corrupt_message("Management Event Hook route cannot be replayed"))?
        .map(str::to_owned);
    let expected = OutboxHookRoute {
        stamp: state
            .hooks
            .stamp(&record.tenant_id, Stage::Event)
            .ok_or_else(|| corrupt_message("Management Event Hook stamp is missing"))?,
        route,
    };
    (actual == Some(&expected))
        .then_some(())
        .ok_or_else(|| corrupt_message("Management Event Hook route differs from signed rule"))
}

fn record_time_management(record: &ManagementRecord) -> Result<u64> {
    u64::try_from(record.committed_at)
        .map_err(|_| corrupt_message("Management Hook commit time is invalid"))
}

/// Annotate the existing audit event before the resource commit is durable.
pub(super) fn tag_resource_audit(
    state: &State,
    operation: &IntegrationOperation,
    audit: &AuditEvent,
    identity_verifier: Option<&dyn QueryIdentityVerifier>,
    deadline: Option<Deadline>,
) -> Result<Option<AuditHookTag>> {
    let Some(object) = resource_object(operation) else {
        return Ok(None);
    };
    let now = u64::try_from(audit.timestamp).map_err(|_| Error::Forbidden)?;
    let Some(rule) = state
        .hooks
        .current(&audit.tenant_id, Stage::ResourceTrigger, now)
        .map_err(admission_error)?
    else {
        return Ok(None);
    };
    if !authenticated_resource_operation(operation) || identity_verifier.is_none() {
        return Err(Error::Forbidden);
    }
    let deadline = deadline.ok_or(Error::Forbidden)?;
    identity_verifier.expect("checked above").verify(deadline)?;
    let mut input = HookInput::new(&audit.tenant_id);
    input.subject = Some(&audit.subject);
    input.resource_kind = Some(object.payload.type_name());
    let mut fuel = 65;
    let tag = rule
        .tag_audit(&input, deadline, now, &mut fuel)
        .map_err(admission_error)?
        .map(str::to_owned);
    Ok(Some(AuditHookTag {
        stamp: state
            .hooks
            .stamp(&audit.tenant_id, Stage::ResourceTrigger)
            .ok_or(Error::Forbidden)?,
        tag,
    }))
}

pub(super) fn validate_trigger_audit(state: &State, record: &IntegrationRecord) -> Result<()> {
    let expected = if let Some(object) = resource_object(&record.operation) {
        let rule = state
            .hooks
            .current(
                &record.tenant_id,
                Stage::ResourceTrigger,
                record_time(record)?,
            )
            .map_err(|_| corrupt_message("Resource Trigger is expired or revoked at commit"))?;
        match rule {
            None => None,
            Some(rule) => {
                if !authenticated_resource_operation(&record.operation)
                    || record.audit.tenant_id != record.tenant_id
                    || record.audit.timestamp != record.committed_at
                {
                    return Err(corrupt_message(
                        "Resource Trigger audit lacks trusted context",
                    ));
                }
                let mut input = HookInput::new(&record.tenant_id);
                input.subject = Some(&record.audit.subject);
                input.resource_kind = Some(object.payload.type_name());
                let mut fuel = 65;
                let tag = rule
                    .tag_audit_replay(&input, record_time(record)?, &mut fuel)
                    .map_err(|_| corrupt_message("Resource Trigger tag cannot be replayed"))?
                    .map(str::to_owned);
                Some(AuditHookTag {
                    stamp: state
                        .hooks
                        .stamp(&record.tenant_id, Stage::ResourceTrigger)
                        .ok_or_else(|| corrupt_message("Resource Trigger stamp is missing"))?,
                    tag,
                })
            }
        }
    } else {
        None
    };
    if record.audit.hook != expected {
        return Err(corrupt_message(
            "audit Resource Trigger tag differs from signed rule",
        ));
    }
    Ok(())
}

pub(super) fn validate_business_outbox_route(
    state: &State,
    record: &IntegrationRecord,
) -> Result<()> {
    let expected = if let Some(event_type) = memory_mutation_event(&record.operation) {
        match record.format_version {
            1 => None,
            8 => {
                let outbox = record
                    .outbox
                    .as_ref()
                    .ok_or_else(|| corrupt_message("Memory Event Hook outbox is missing"))?;
                if outbox.tenant_id != record.tenant_id
                    || outbox.event_type != event_type
                    || outbox.commit_seq != record.commit_seq
                    || outbox.created_at != record.committed_at
                {
                    return Err(corrupt_message("Memory Event Hook context is invalid"));
                }
                Some(replay_durable_outbox(
                    state,
                    &record.tenant_id,
                    event_type,
                    record_time(record)?,
                )?)
            }
            _ => {
                return Err(corrupt_message(
                    "Memory Event Hook operation and format do not match",
                ));
            }
        }
    } else if matches!(
        &record.operation,
        IntegrationOperation::RecordMemoryFeedback { .. }
    ) {
        match record.format_version {
            1 => None,
            10 => {
                let outbox = record.outbox.as_ref().ok_or_else(|| {
                    corrupt_message("Memory feedback Event Hook outbox is missing")
                })?;
                if outbox.tenant_id != record.tenant_id
                    || outbox.event_type != "memory.feedback.recorded"
                    || outbox.commit_seq != record.commit_seq
                    || outbox.created_at != record.committed_at
                {
                    return Err(corrupt_message(
                        "Memory feedback Event Hook context is invalid",
                    ));
                }
                Some(replay_durable_outbox(
                    state,
                    &record.tenant_id,
                    "memory.feedback.recorded",
                    record_time(record)?,
                )?)
            }
            _ => {
                return Err(corrupt_message(
                    "Memory feedback Event Hook operation and format do not match",
                ));
            }
        }
    } else if matches!(
        &record.operation,
        IntegrationOperation::AdjudicateMemoryFeedback { .. }
    ) {
        match record.format_version {
            1 => None,
            11 => {
                let outbox = record.outbox.as_ref().ok_or_else(|| {
                    corrupt_message("Memory feedback adjudication Event Hook outbox is missing")
                })?;
                if outbox.tenant_id != record.tenant_id
                    || outbox.event_type != "memory.feedback.adjudicated"
                    || outbox.commit_seq != record.commit_seq
                    || outbox.created_at != record.committed_at
                {
                    return Err(corrupt_message(
                        "Memory feedback adjudication Event Hook context is invalid",
                    ));
                }
                Some(replay_durable_outbox(
                    state,
                    &record.tenant_id,
                    "memory.feedback.adjudicated",
                    record_time(record)?,
                )?)
            }
            _ => {
                return Err(corrupt_message(
                    "Memory feedback adjudication Event Hook operation and format do not match",
                ));
            }
        }
    } else if let Some(event_type) = provenance_execution_event(&record.operation) {
        match record.format_version {
            1 => None,
            12 => {
                let outbox = record
                    .outbox
                    .as_ref()
                    .ok_or_else(|| corrupt_message("Provenance Event Hook outbox is missing"))?;
                if outbox.tenant_id != record.tenant_id
                    || outbox.event_type != event_type
                    || outbox.commit_seq != record.commit_seq
                    || outbox.created_at != record.committed_at
                {
                    return Err(corrupt_message("Provenance Event Hook context is invalid"));
                }
                Some(replay_durable_outbox(
                    state,
                    &record.tenant_id,
                    event_type,
                    record_time(record)?,
                )?)
            }
            _ => {
                return Err(corrupt_message(
                    "Provenance Event Hook operation and format do not match",
                ));
            }
        }
    } else if matches!(
        &record.operation,
        IntegrationOperation::UpsertSemanticDocument { .. }
    ) {
        match record.format_version {
            1 => None,
            13 => {
                let outbox = record.outbox.as_ref().ok_or_else(|| {
                    corrupt_message("Semantic document Event Hook outbox is missing")
                })?;
                if outbox.tenant_id != record.tenant_id
                    || outbox.event_type != "semantic_document.changed"
                    || outbox.commit_seq != record.commit_seq
                    || outbox.created_at != record.committed_at
                {
                    return Err(corrupt_message(
                        "Semantic document Event Hook context is invalid",
                    ));
                }
                Some(replay_durable_outbox(
                    state,
                    &record.tenant_id,
                    "semantic_document.changed",
                    record_time(record)?,
                )?)
            }
            _ => {
                return Err(corrupt_message(
                    "Semantic document Event Hook operation and format do not match",
                ));
            }
        }
    } else if matches!(
        &record.operation,
        IntegrationOperation::ConsolidateMemory { .. }
    ) {
        match record.format_version {
            1 => None,
            9 => {
                let outbox = record.outbox.as_ref().ok_or_else(|| {
                    corrupt_message("Memory consolidation Event Hook outbox is missing")
                })?;
                if outbox.tenant_id != record.tenant_id
                    || outbox.event_type != "memory.consolidated"
                    || outbox.commit_seq != record.commit_seq
                    || outbox.created_at != record.committed_at
                {
                    return Err(corrupt_message(
                        "Memory consolidation Event Hook context is invalid",
                    ));
                }
                Some(replay_durable_outbox(
                    state,
                    &record.tenant_id,
                    "memory.consolidated",
                    record_time(record)?,
                )?)
            }
            _ => {
                return Err(corrupt_message(
                    "Memory consolidation Event Hook operation and format do not match",
                ));
            }
        }
    } else if matches!(
        &record.operation,
        IntegrationOperation::ExpireMemoryBatch { .. }
    ) {
        match record.format_version {
            1 => None,
            7 => {
                let outbox = record
                    .outbox
                    .as_ref()
                    .ok_or_else(|| corrupt_message("Memory TTL Event Hook outbox is missing"))?;
                if outbox.tenant_id != record.tenant_id
                    || outbox.event_type != "memory.expiry_batch_committed"
                    || outbox.commit_seq != record.commit_seq
                    || outbox.created_at != record.committed_at
                {
                    return Err(corrupt_message("Memory TTL Event Hook context is invalid"));
                }
                Some(replay_durable_outbox(
                    state,
                    &record.tenant_id,
                    "memory.expiry_batch_committed",
                    record_time(record)?,
                )?)
            }
            _ => {
                return Err(corrupt_message(
                    "Memory TTL Event Hook operation and format do not match",
                ));
            }
        }
    } else if resource_object(&record.operation).is_some() {
        match &record.outbox {
            Some(outbox) => {
                let rule = state
                    .hooks
                    .current(&record.tenant_id, Stage::Event, record_time(record)?)
                    .map_err(|_| corrupt_message("Event Hook is expired or revoked at commit"))?;
                match rule {
                    None => None,
                    Some(rule) => {
                        if !authenticated_resource_operation(&record.operation) {
                            return Err(corrupt_message("Event Hook write lacks authentication"));
                        }
                        let mut input = HookInput::new(&record.tenant_id);
                        input.subject = Some(&record.audit.subject);
                        input.event_type = Some(&outbox.event_type);
                        let mut fuel = 65;
                        let route = rule
                            .route_outbox_replay(&input, record_time(record)?, &mut fuel)
                            .map_err(|_| corrupt_message("Event Hook route cannot be replayed"))?
                            .map(str::to_owned);
                        Some(OutboxHookRoute {
                            stamp: state
                                .hooks
                                .stamp(&record.tenant_id, Stage::Event)
                                .ok_or_else(|| corrupt_message("Event Hook stamp is missing"))?,
                            route,
                        })
                    }
                }
            }
            None => None,
        }
    } else {
        None
    };
    if record
        .outbox
        .as_ref()
        .and_then(|outbox| outbox.hook.as_ref())
        != expected.as_ref()
    {
        return Err(corrupt_message(
            "business Outbox Event Hook route differs from signed rule",
        ));
    }
    Ok(())
}

pub(super) fn validate_record_stamp(state: &State, record: &IntegrationRecord) -> Result<()> {
    let Some(_) = resource_object(&record.operation) else {
        if record.hook_stamp.is_some() {
            return Err(corrupt_message("non-resource record carries Hook stamp"));
        }
        return Ok(());
    };
    let expected = state.hooks.stamp(&record.tenant_id, Stage::ResourceWrite);
    if record.hook_stamp != expected {
        return Err(corrupt_message(
            "resource Hook stamp differs from active generation",
        ));
    }
    if expected.is_none() && resource_list_transformation(&record.operation).is_some() {
        return Err(corrupt_message(
            "Resource Hook transformation lacks a signed rule stamp",
        ));
    }
    if expected.is_some() {
        if !authenticated_resource_operation(&record.operation) {
            return Err(corrupt_message(
                "Hook-governed resource write lacks authenticated operation",
            ));
        }
        let rule = state
            .hooks
            .current(
                &record.tenant_id,
                Stage::ResourceWrite,
                record_time(record)?,
            )
            .map_err(|_| corrupt_message("Hook-governed resource write is expired or revoked"))?
            .ok_or_else(|| corrupt_message("Hook-governed resource rule is missing"))?;
        let object = resource_object(&record.operation)
            .ok_or_else(|| corrupt_message("Hook-governed resource object is missing"))?;
        let input = resource_write_input(&record.tenant_id, &record.audit.subject, &object.payload);
        let mut fuel = 65;
        match rule
            .resource_write_decision_replay(&input, record_time(record)?, &mut fuel)
            .map_err(|_| corrupt_message("Resource Hook action cannot be replayed"))?
        {
            ResourceWriteDecision::Allow => {
                if resource_list_transformation(&record.operation).is_some() {
                    return Err(corrupt_message(
                        "allow-only Resource Hook record carries a transformation",
                    ));
                }
            }
            ResourceWriteDecision::Reject => {
                return Err(corrupt_message(
                    "rejected Resource Hook action was committed",
                ));
            }
            ResourceWriteDecision::DeriveResourceId { prefix } => {
                if resource_list_transformation(&record.operation).is_some() {
                    return Err(corrupt_message(
                        "derived-ID Resource Hook record carries a transformation",
                    ));
                }
                if !derived_create_matches(&record.operation, &record.tenant_id, object, prefix)? {
                    return Err(corrupt_message(
                        "derived Resource Hook ID differs from signed rule",
                    ));
                }
            }
            ResourceWriteDecision::CanonicalizeResourceList { field } => {
                if !canonicalized_write_matches(&record.operation, object, field)? {
                    return Err(corrupt_message(
                        "Resource Hook list transformation differs from signed rule",
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn validate_knowledge_promotion(
    state: &State,
    record: &TransactionRecord,
) -> Result<()> {
    validate_knowledge_promotion_with_predecessor(state, record, None)
}

pub(super) fn validate_knowledge_promotion_with_predecessor(
    state: &State,
    record: &TransactionRecord,
    predecessor: Option<&Observation>,
) -> Result<()> {
    validate_knowledge_promotion_with_projection(state, record, predecessor, None)
}

pub(super) fn validate_knowledge_promotion_with_projection(
    state: &State,
    record: &TransactionRecord,
    predecessor: Option<&Observation>,
    candidate_equality: Option<knowledge::PromotionEquality>,
) -> Result<()> {
    if record.audit.action != "knowledge.promote" {
        if record.knowledge_promotion_hook.is_some()
            || record
                .outbox
                .as_ref()
                .is_some_and(|outbox| outbox.hook.is_some())
        {
            return Err(corrupt_message(
                "non-promotion knowledge record carries Hook metadata",
            ));
        }
        return Ok(());
    }
    let tenant = &record.observation.tenant_id;
    let (prior_status, agrees, prior) = match predecessor {
        Some(observation)
            if observation.id == record.observation.id && observation.tenant_id == *tenant =>
        {
            (
                observation.status,
                observation.input == record.observation.input
                    && observation.violations == record.observation.violations
                    && observation.created_at == record.observation.created_at
                    && observation.artifact_ref == record.observation.artifact_ref,
                observation,
            )
        }
        Some(_) => {
            return Err(corrupt_message(
                "knowledge promotion explicit predecessor identity differs",
            ));
        }
        None => {
            let directory = &state.knowledge.observations;
            let metadata = directory
                .get(&record.observation.id)
                .filter(|observation| observation.tenant_id == *tenant)
                .ok_or_else(|| corrupt_message("knowledge promotion predecessor is missing"))?;
            let candidate = match candidate_equality {
                Some(proof) => proof,
                None => directory.capture_equality(&record.observation, None)?,
            };
            // The original fields are equal before using the new durable
            // object's subject/predicate to replay the predecessor Hook input.
            (
                metadata.status,
                metadata.agrees(candidate),
                &record.observation,
            )
        }
    };
    if prior_status != ObservationStatus::ReviewRequired
        || record.observation.status != ObservationStatus::Committed
        || record.observation.quarantine.is_some()
        || !agrees
        || record.evidence.is_none()
        || record.claim.is_none()
        || record.outbox.is_none()
    {
        return Err(corrupt_message(
            "knowledge promotion differs from its review predecessor",
        ));
    }
    let expected = state.hooks.stamp(tenant, Stage::KnowledgePromotion);
    if record.knowledge_promotion_hook != expected {
        return Err(corrupt_message(
            "knowledge promotion Hook stamp differs from active generation",
        ));
    }
    validate_knowledge_outbox_route(state, record)?;
    let Some(_) = expected else {
        return Ok(());
    };
    let rule = state
        .hooks
        .current(
            tenant,
            Stage::KnowledgePromotion,
            record_time_knowledge(record)?,
        )
        .map_err(|_| corrupt_message("knowledge promotion Hook is unavailable at commit"))?
        .ok_or_else(|| corrupt_message("knowledge promotion Hook rule is missing"))?;
    let input = knowledge_promotion_input(tenant, prior);
    let mut fuel = 65;
    if rule
        .knowledge_promotion_decision_replay(&input, record_time_knowledge(record)?, &mut fuel)
        .map_err(|_| corrupt_message("knowledge promotion Hook cannot be replayed"))?
        != KnowledgePromotionDecision::Allow
    {
        return Err(corrupt_message(
            "non-allowing knowledge promotion Hook was committed",
        ));
    }
    Ok(())
}

fn validate_knowledge_outbox_route(state: &State, record: &TransactionRecord) -> Result<()> {
    let actual = record
        .outbox
        .as_ref()
        .and_then(|outbox| outbox.hook.as_ref());
    if record.format_version != 3 {
        return actual
            .is_none()
            .then_some(())
            .ok_or_else(|| corrupt_message("legacy knowledge format carries an Event Hook route"));
    }
    let outbox = record
        .outbox
        .as_ref()
        .ok_or_else(|| corrupt_message("knowledge Event Hook Outbox is missing"))?;
    if outbox.tenant_id != record.observation.tenant_id
        || outbox.event_type != "claim.verified"
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
    {
        return Err(corrupt_message(
            "knowledge Event Hook Outbox context is invalid",
        ));
    }
    let tenant = &record.observation.tenant_id;
    let rule = state
        .hooks
        .current(tenant, Stage::Event, record_time_knowledge(record)?)
        .map_err(|_| corrupt_message("knowledge Event Hook is unavailable at commit"))?
        .ok_or_else(|| corrupt_message("knowledge Event Hook rule is missing"))?;
    let mut input = HookInput::new(tenant);
    input.event_type = Some(&outbox.event_type);
    let mut fuel = 65;
    let route = rule
        .route_outbox_replay(&input, record_time_knowledge(record)?, &mut fuel)
        .map_err(|_| corrupt_message("knowledge Event Hook route cannot be replayed"))?
        .map(str::to_owned);
    let expected = OutboxHookRoute {
        stamp: state
            .hooks
            .stamp(tenant, Stage::Event)
            .ok_or_else(|| corrupt_message("knowledge Event Hook stamp is missing"))?,
        route,
    };
    (actual == Some(&expected))
        .then_some(())
        .ok_or_else(|| corrupt_message("knowledge Event Hook route differs from signed rule"))
}

fn record_time_knowledge(record: &TransactionRecord) -> Result<u64> {
    u64::try_from(record.committed_at)
        .map_err(|_| corrupt_message("knowledge Hook commit time is invalid"))
}

/// A Query rule is part of the authorization witness. A revoked or expired
/// entry must fail before any result or page token can be published.
pub(super) fn query_stamp(state: &State, tenant: &str) -> Result<Option<RuleStamp>> {
    let now = u64::try_from(now_millis()).map_err(|_| Error::Forbidden)?;
    state
        .hooks
        .current(tenant, Stage::Query, now)
        .map_err(admission_error)?;
    Ok(state.hooks.stamp(tenant, Stage::Query))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_resource_ids_frame_tenant_kind_and_natural_key_fields() {
        let resource = ResourcePayload::Resource {
            iri: "urn:shared".into(),
            types: Vec::new(),
            scope: "test".into(),
        };
        let artifact = ResourcePayload::Artifact {
            uri: "urn:shared".into(),
            content_digest: "sha256:12345678".into(),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: None,
            retention_until: None,
            legal_hold: false,
        };
        let chunk_left = ResourcePayload::Chunk {
            artifact_id: "ab".into(),
            locator: "c".into(),
            text: String::new(),
            content_digest: None,
        };
        let chunk_right = ResourcePayload::Chunk {
            artifact_id: "a".into(),
            locator: "bc".into(),
            text: String::new(),
            content_digest: None,
        };
        let first = derived_resource_id("tenant-a", &resource, "hook-").unwrap();
        assert_eq!(
            first,
            derived_resource_id("tenant-a", &resource, "hook-").unwrap()
        );
        assert_eq!(first.len(), 69);
        assert!(first.starts_with("hook-"));
        assert!(!first.contains("urn:shared"));
        assert_ne!(
            first,
            derived_resource_id("tenant-b", &resource, "hook-").unwrap()
        );
        assert_ne!(
            first,
            derived_resource_id("tenant-a", &artifact, "hook-").unwrap()
        );
        assert_ne!(
            derived_resource_id("tenant-a", &chunk_left, "hook-").unwrap(),
            derived_resource_id("tenant-a", &chunk_right, "hook-").unwrap()
        );
    }
}
