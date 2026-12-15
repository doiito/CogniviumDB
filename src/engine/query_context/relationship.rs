//! Governed reads of durable contradiction relationships. Candidate selection
//! sees only authority metadata until the relationship and both real endpoints
//! have passed one policy decision.
use super::*;
use cognivium_common::MemoryReservation;
use cognivium_policy::{RelationshipDirection, RelationshipView};

const RELATIONSHIP_TYPE: &str = "contradiction";
const MAXIMUM_RELATION_BYTES: usize = 1024 * 1024;

#[derive(Clone, PartialEq, Eq)]
struct Candidate {
    left: String,
    right: String,
    system_from: u64,
    system_to: Option<u64>,
    status: ContradictionStatus,
    current_head: bool,
}

#[must_use]
pub struct AuthorizedContradictionRelation {
    relation: ContradictionRelation,
    witness: Arc<Witness>,
    _owner: MemoryReservation,
}

impl std::fmt::Debug for AuthorizedContradictionRelation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthorizedContradictionRelation([REDACTED])")
    }
}

impl AuthorizedContradictionRelation {
    pub fn value<'a>(&'a self, db: &Database) -> Result<&'a ContradictionRelation> {
        scoped(&self.witness.io, || self.witness.verify(db))?;
        Ok(&self.relation)
    }
}

#[must_use]
pub enum QueryRelationshipDecision {
    Authorized(Box<AuthorizedContradictionRelation>),
    Denied,
}

/// A fixed-size, exact-field receipt; it does not contain relationship data.
#[must_use]
pub struct AuthorizedQueryRelationship {
    witness: Arc<Witness>,
    candidate_binding: [u8; 32],
    request_binding: [u8; 32],
}

impl std::fmt::Debug for AuthorizedQueryRelationship {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthorizedQueryRelationship([REDACTED])")
    }
}

impl AuthorizedQueryRelationship {
    pub fn permits(&self, db: &Database, relation_id: &str, fields: &[&str]) -> Result<()> {
        object::validate_fields(fields)?;
        if relationship_request_binding(
            self.candidate_binding,
            &self.witness.principal.tenant,
            relation_id,
            fields,
        ) != self.request_binding
        {
            return Err(Error::Forbidden);
        }
        scoped(&self.witness.io, || self.witness.verify(db))
    }
}

#[must_use]
pub enum QueryRelationshipAuthorizationDecision {
    Authorized(AuthorizedQueryRelationship),
    Denied,
}

impl std::fmt::Debug for QueryRelationshipAuthorizationDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authorized(_) => f.write_str("Authorized([REDACTED])"),
            Self::Denied => f.write_str("Denied"),
        }
    }
}

impl std::fmt::Debug for QueryRelationshipDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authorized(_) => f.write_str("Authorized([REDACTED])"),
            Self::Denied => f.write_str("Denied"),
        }
    }
}

impl Database {
    /// Authorizes precisely the fields observed by a caller without returning
    /// any business payload. Fields must be unique and lexically ordered.
    pub fn authorize_contradiction_relation_fields(
        &self,
        context: &mut SecurityQueryContext,
        relation_id: &str,
        fields: &[&str],
    ) -> Result<AuthorizedQueryRelationship> {
        match self.decide_contradiction_relation_fields(context, relation_id, fields)? {
            QueryRelationshipAuthorizationDecision::Authorized(value) => Ok(value),
            QueryRelationshipAuthorizationDecision::Denied => Err(Error::Forbidden),
        }
    }

    pub fn decide_contradiction_relation_fields(
        &self,
        context: &mut SecurityQueryContext,
        relation_id: &str,
        fields: &[&str],
    ) -> Result<QueryRelationshipAuthorizationDecision> {
        object::validate_fields(fields)?;
        validate_relation_id(relation_id)?;
        let witness = context.witness.clone();
        scoped(&witness.io, || {
            witness.verify(self)?;
            context.work.consume_candidates(1).map_err(budget_error)?;
            let candidate = context.work.with(|work| {
                self.contradiction_candidate(
                    &witness.principal.tenant,
                    relation_id,
                    context.snapshot,
                    work,
                )
            })?;
            let decision = if let Some(candidate) = candidate {
                if context.authorize_contradiction(self, relation_id, &candidate, Some(fields))? {
                    #[cfg(test)]
                    after_policy_hook(self);
                    context.work.with(|work| {
                        self.with_authorized_contradiction_version(
                            &witness.principal.tenant,
                            relation_id,
                            context.snapshot,
                            &candidate,
                            work,
                            |_| Ok(()),
                        )
                    })?;
                    let candidate_binding = relationship_candidate_binding(relation_id, &candidate);
                    QueryRelationshipAuthorizationDecision::Authorized(
                        AuthorizedQueryRelationship {
                            request_binding: relationship_request_binding(
                                candidate_binding,
                                &witness.principal.tenant,
                                relation_id,
                                fields,
                            ),
                            candidate_binding,
                            witness: witness.clone(),
                        },
                    )
                } else {
                    QueryRelationshipAuthorizationDecision::Denied
                }
            } else {
                QueryRelationshipAuthorizationDecision::Denied
            };
            witness.verify(self)?;
            Ok(decision)
        })
    }

    /// Strict whole-object read of one persisted contradiction relationship.
    /// The tenant and system snapshot are taken only from the original context.
    pub fn contradiction_relation_with_security_context(
        &self,
        context: &mut SecurityQueryContext,
        relation_id: &str,
    ) -> Result<AuthorizedContradictionRelation> {
        match self.decide_contradiction_relation_with_security_context(context, relation_id)? {
            QueryRelationshipDecision::Authorized(value) => Ok(*value),
            QueryRelationshipDecision::Denied => Err(Error::Forbidden),
        }
    }

    /// A candidate-local denial is filterable; context and budget failures abort.
    pub fn decide_contradiction_relation_with_security_context(
        &self,
        context: &mut SecurityQueryContext,
        relation_id: &str,
    ) -> Result<QueryRelationshipDecision> {
        validate_relation_id(relation_id)?;
        let witness = context.witness.clone();
        scoped(&witness.io, || {
            witness.verify(self)?;
            context.work.consume_candidates(1).map_err(budget_error)?;
            if context.remaining_rows == 0 {
                return Err(Error::Backpressure {
                    code: "SECURITY_QUERY_ROWS".into(),
                    message: "query row allowance exhausted".into(),
                });
            }
            let tenant = &witness.principal.tenant;
            let candidate = context.work.with(|work| {
                self.contradiction_candidate(tenant, relation_id, context.snapshot, work)
            })?;
            let result = if let Some(candidate) = candidate {
                if !context.authorize_contradiction(self, relation_id, &candidate, None)? {
                    QueryRelationshipDecision::Denied
                } else {
                    #[cfg(test)]
                    after_policy_hook(self);
                    let _scratch = context
                        .memory
                        .reserve(MAXIMUM_RELATION_BYTES)
                        .map_err(budget_error)?;
                    let relation = context.work.with(|work| {
                        self.contradiction_authorized_version(
                            tenant,
                            relation_id,
                            context.snapshot,
                            &candidate,
                            work,
                        )
                    })?;
                    let encoded_len = serde_json::to_vec(&relation)?.len();
                    if encoded_len > context.maximum_payload_bytes {
                        return Err(Error::Backpressure {
                            code: "SECURITY_QUERY_PAYLOAD".into(),
                            message: "relationship exceeds query payload allowance".into(),
                        });
                    }
                    let owner = context.memory.reserve(encoded_len).map_err(budget_error)?;
                    QueryRelationshipDecision::Authorized(Box::new(
                        AuthorizedContradictionRelation {
                            relation,
                            witness: witness.clone(),
                            _owner: owner,
                        },
                    ))
                }
            } else {
                QueryRelationshipDecision::Denied
            };
            witness.verify(self)?;
            if matches!(result, QueryRelationshipDecision::Authorized(_)) {
                context.remaining_rows -= 1;
            }
            Ok(result)
        })
    }

    fn contradiction_candidate(
        &self,
        tenant: &str,
        relation_id: &str,
        snapshot: u64,
        work: &mut ResourceBudget,
    ) -> Result<Option<Candidate>> {
        let state = self.state.read().map_err(lock_error)?;
        if snapshot == state.commit_seq {
            work.consume_candidates(1).map_err(budget_error)?;
            let Some(version) = state.knowledge.contradictions.get(relation_id) else {
                return Ok(None);
            };
            if version.tenant_id != tenant {
                return Ok(None);
            }
            if version.id != relation_id
                || version.system_from > snapshot
                || version.system_to.is_some()
            {
                return Err(corrupt_message(
                    "current contradiction version is inconsistent",
                ));
            }
            let candidate = Candidate {
                left: version.left_claim_id.clone(),
                right: version.right_claim_id.clone(),
                system_from: version.system_from,
                system_to: version.system_to,
                status: version.status,
                current_head: true,
            };
            validate_candidate_identity(tenant, relation_id, &candidate)?;
            for id in [&candidate.left, &candidate.right] {
                work.consume_candidates(1).map_err(budget_error)?;
                let Some(claim) = state.knowledge.claims.get(id) else {
                    return Ok(None);
                };
                if claim.id != *id
                    || claim.tenant_id != tenant
                    || claim.system_from > snapshot
                    || claim.system_to.is_some_and(|end| snapshot >= end)
                {
                    return Ok(None);
                }
            }
            return Ok(Some(candidate));
        }
        work.consume_candidates(1).map_err(budget_error)?;
        let Some(version) =
            state
                .knowledge
                .contradiction_version_at(tenant, relation_id, snapshot)?
        else {
            return Ok(None);
        };
        let candidate = Candidate {
            left: version.left_claim_id.clone(),
            right: version.right_claim_id.clone(),
            system_from: version.system_from,
            system_to: version.system_to,
            status: version.status,
            current_head: false,
        };
        validate_candidate_identity(tenant, relation_id, &candidate)?;
        for id in [&candidate.left, &candidate.right] {
            work.consume_candidates(1).map_err(budget_error)?;
            if state
                .knowledge
                .claim_version_at(tenant, id, snapshot)?
                .is_none()
            {
                return Ok(None);
            }
        }
        Ok(Some(candidate))
    }

    fn contradiction_authorized_version(
        &self,
        tenant: &str,
        relation_id: &str,
        snapshot: u64,
        candidate: &Candidate,
        work: &mut ResourceBudget,
    ) -> Result<ContradictionRelation> {
        self.with_authorized_contradiction_version(
            tenant,
            relation_id,
            snapshot,
            candidate,
            work,
            |relation| Ok(relation.clone()),
        )
    }

    fn with_authorized_contradiction_version<T>(
        &self,
        tenant: &str,
        relation_id: &str,
        snapshot: u64,
        candidate: &Candidate,
        work: &mut ResourceBudget,
        consume: impl FnOnce(&ContradictionRelation) -> Result<T>,
    ) -> Result<T> {
        let state = self.state.read().map_err(lock_error)?;
        let relation = if candidate.current_head {
            if state.commit_seq != snapshot {
                return Err(Error::Conflict("relationship current head changed".into()));
            }
            work.consume_candidates(1).map_err(budget_error)?;
            state
                .knowledge
                .contradictions
                .get(relation_id)
                .ok_or_else(|| Error::Conflict("relationship version changed".into()))?
        } else {
            work.consume_candidates(1).map_err(budget_error)?;
            state
                .knowledge
                .contradiction_version_from(tenant, relation_id, candidate.system_from)?
                .ok_or_else(|| Error::Conflict("relationship version changed".into()))?
        };
        if relation.tenant_id != tenant
            || relation.id != relation_id
            || relation.system_from != candidate.system_from
            || relation.system_to != candidate.system_to
            || relation.status != candidate.status
            || relation.left_claim_id != candidate.left
            || relation.right_claim_id != candidate.right
        {
            return Err(Error::Conflict("relationship version changed".into()));
        }
        consume(relation)
    }
}

fn validate_candidate_identity(
    tenant: &str,
    relation_id: &str,
    candidate: &Candidate,
) -> Result<()> {
    if candidate.left >= candidate.right
        || crate::engine::contradiction::format::relation_id(
            tenant,
            &candidate.left,
            &candidate.right,
        ) != relation_id
    {
        return Err(corrupt_message(
            "contradiction relationship identity is inconsistent",
        ));
    }
    Ok(())
}

impl SecurityQueryContext {
    fn authorize_contradiction(
        &mut self,
        db: &Database,
        relation_id: &str,
        candidate: &Candidate,
        fields: Option<&[&str]>,
    ) -> Result<bool> {
        let witness = &self.witness;
        let tenant = &witness.principal.tenant;
        let targets = [
            ObjectLabelTarget {
                kind: ObjectKind::Relationship,
                id: relation_id.into(),
            },
            ObjectLabelTarget {
                kind: ObjectKind::Claim,
                id: candidate.left.clone(),
            },
            ObjectLabelTarget {
                kind: ObjectKind::Claim,
                id: candidate.right.clone(),
            },
        ];
        if targets.iter().any(|target| target.id.len() > 256)
            || witness
                .principal
                .grant
                .targets
                .as_ref()
                .is_some_and(|allowed| {
                    targets
                        .iter()
                        .any(|target| allowed.binary_search(target).is_err())
                })
        {
            return Ok(false);
        }
        let mut labels = Vec::with_capacity(3);
        for target in &targets {
            let Some(value) = self.work.with(|work| {
                object_labels::query_labels(
                    db,
                    tenant,
                    target,
                    witness.authorization_head,
                    witness.security,
                    &self.memory,
                    work,
                )
            })?
            else {
                return Ok(false);
            };
            if !trusted_metadata_allowed(&witness.principal.grant, &value.value.metadata) {
                return Ok(false);
            }
            labels.push(value);
        }
        let grant = &witness.principal.grant;
        let request = RequestContext {
            tenant,
            subject: &witness.principal.subject,
            agent: grant.agent.as_deref(),
            purpose: grant.purpose.as_deref(),
            workspace: grant.workspace.as_deref(),
            action: "resource.read",
            capabilities: &grant.capabilities,
            policy_generation: witness.policy.generation(),
        };
        let mut resources = targets
            .iter()
            .zip(&labels)
            .map(|(target, labels)| {
                let metadata = &labels.value.metadata;
                ResourceView {
                    tenant,
                    id: &target.id,
                    kind: target.kind,
                    workspace: metadata.workspace.as_deref(),
                    owner: metadata.owner.as_deref(),
                    classification: metadata.classification.as_deref(),
                    source: metadata.source.as_deref(),
                    labels: &metadata.labels,
                }
            })
            .collect::<Vec<_>>();
        let relationship = RelationshipView {
            object: resources.remove(0),
            relationship_type: RELATIONSHIP_TYPE,
            direction: RelationshipDirection::Outgoing,
            traversal_from: (ObjectKind::Claim, &candidate.left),
            source: (ObjectKind::Claim, &candidate.left),
            target: (ObjectKind::Claim, &candidate.right),
        };
        match witness.policy.authorize_relationship_data(
            &request,
            &relationship,
            &resources[0],
            &resources[1],
            fields,
            &mut self.evaluation,
        ) {
            Ok(()) => Ok(true),
            Err(Error::Forbidden) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

fn validate_relation_id(relation_id: &str) -> Result<()> {
    if relation_id.len() <= 128 && relation_id.starts_with("contradiction:") {
        Ok(())
    } else {
        Err(Error::InvalidInput(
            "contradiction relation ID is invalid".into(),
        ))
    }
}

fn relationship_candidate_binding(relation_id: &str, candidate: &Candidate) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.query-relationship-candidate.v2\0");
    for value in [
        RELATIONSHIP_TYPE,
        "outgoing",
        relation_id,
        &candidate.left,
        &candidate.right,
    ] {
        hash.update(&(value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    hash.update(&candidate.system_from.to_le_bytes());
    hash.update(&candidate.system_to.unwrap_or(0).to_le_bytes());
    hash.update(&[u8::from(candidate.current_head)]);
    hash.update(&[match candidate.status {
        ContradictionStatus::Open => 1,
        ContradictionStatus::Resolved => 2,
    }]);
    *hash.finalize().as_bytes()
}

fn relationship_request_binding(
    candidate: [u8; 32],
    tenant: &str,
    relation_id: &str,
    fields: &[&str],
) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.query-relationship-fields.v1\0");
    hash.update(&candidate);
    for value in [tenant, relation_id] {
        hash.update(&(value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    hash.update(&(fields.len() as u64).to_le_bytes());
    for field in fields {
        hash.update(&(field.len() as u64).to_le_bytes());
        hash.update(field.as_bytes());
    }
    *hash.finalize().as_bytes()
}

pub(super) fn trusted_metadata_allowed(
    grant: &QueryIdentityGrant,
    value: &ObjectLabelMetadata,
) -> bool {
    !value.denied
        && !grant
            .workspace
            .as_ref()
            .is_some_and(|workspace| value.workspace.as_ref() != Some(workspace))
        && !grant.sources.as_ref().is_some_and(|sources| {
            value
                .source
                .as_ref()
                .is_none_or(|source| !sources.contains(source))
        })
        && !grant.classifications.as_ref().is_some_and(|classes| {
            value
                .classification
                .as_ref()
                .is_none_or(|class| !classes.contains(class))
        })
}

#[cfg(test)]
type AfterPolicyHook = Box<dyn FnOnce(&Database)>;
#[cfg(test)]
thread_local! { static AFTER_POLICY: std::cell::RefCell<Option<AfterPolicyHook>> = std::cell::RefCell::new(None); }
#[cfg(test)]
pub(super) fn set_after_policy_hook(hook: AfterPolicyHook) {
    AFTER_POLICY.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
fn after_policy_hook(db: &Database) {
    let hook = AFTER_POLICY.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(db);
    }
}
