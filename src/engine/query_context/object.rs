use super::*;
use cognivium_policy::{MAXIMUM_POLICY_FIELD_NAMES, valid_field_name};

#[derive(Clone, Copy)]
pub(super) enum ObjectAccess<'a> {
    EntireObject,
    Fields(&'a [&'a str]),
}

/// Fixed-size proof that one query context authorized one exact object/field
/// binding. It carries no payload and must be revalidated before use.
#[must_use]
pub struct AuthorizedQueryObject {
    witness: Arc<Witness>,
    binding: [u8; 32],
}

/// A candidate-local deny is safe to filter only after the original query
/// witness has been revalidated. Context, budget, integrity and database
/// failures are returned as errors instead of this decision.
#[must_use]
pub enum QueryObjectAuthorizationDecision {
    Authorized(AuthorizedQueryObject),
    Denied,
}

fn corruption_context(error: Error, context: &'static str) -> Error {
    match error {
        Error::Corruption { offset, reason } => Error::Corruption {
            offset,
            reason: format!("{context}: {reason}"),
        },
        error => error,
    }
}

impl std::fmt::Debug for QueryObjectAuthorizationDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authorized(_) => f.write_str("Authorized([REDACTED])"),
            Self::Denied => f.write_str("Denied"),
        }
    }
}

impl std::fmt::Debug for AuthorizedQueryObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthorizedQueryObject([REDACTED])")
    }
}

impl AuthorizedQueryObject {
    /// Revalidates this receipt for the exact target and canonical field set.
    pub fn permits(
        &self,
        db: &Database,
        target: &ObjectLabelTarget,
        fields: &[&str],
    ) -> Result<()> {
        validate_fields(fields)?;
        if binding(
            &self.witness.principal.tenant,
            target,
            ObjectAccess::Fields(fields),
        )? != self.binding
        {
            return Err(Error::Forbidden);
        }
        scoped(&self.witness.io, || self.witness.verify(db))
    }

    /// Revalidates an exact whole-object receipt. A row-only or field receipt
    /// cannot be replayed through this method.
    pub fn permits_entire_object(&self, db: &Database, target: &ObjectLabelTarget) -> Result<()> {
        if binding(
            &self.witness.principal.tenant,
            target,
            ObjectAccess::EntireObject,
        )? != self.binding
        {
            return Err(Error::Forbidden);
        }
        scoped(&self.witness.io, || self.witness.verify(db))
    }
}

impl SecurityQueryContext {
    pub(super) fn decide_target(
        &mut self,
        db: &Database,
        target: &ObjectLabelTarget,
        access: ObjectAccess<'_>,
    ) -> Result<bool> {
        let witness = &self.witness;
        let principal = &witness.principal;
        let Some(labels) = self
            .work
            .with(|work| {
                object_labels::query_labels(
                    db,
                    &principal.tenant,
                    target,
                    witness.authorization_head,
                    witness.security,
                    &self.memory,
                    work,
                )
            })
            .map_err(|error| corruption_context(error, "query object label verification"))?
        else {
            return Ok(false);
        };
        self.decide_target_labels(target, access, &labels.value)
    }

    fn decide_target_labels(
        &mut self,
        target: &ObjectLabelTarget,
        access: ObjectAccess<'_>,
        labels: &StoredObjectLabels,
    ) -> Result<bool> {
        let witness = &self.witness;
        let principal = &witness.principal;
        let value = &labels.metadata;
        let grant = &principal.grant;
        if !labels_match_grant(grant, value) {
            return Ok(false);
        }
        let request = RequestContext {
            tenant: &principal.tenant,
            subject: &principal.subject,
            agent: grant.agent.as_deref(),
            purpose: grant.purpose.as_deref(),
            workspace: grant.workspace.as_deref(),
            action: "resource.read",
            capabilities: &grant.capabilities,
            policy_generation: witness.policy.generation(),
        };
        let resource = ResourceView {
            tenant: &principal.tenant,
            id: &target.id,
            kind: target.kind,
            workspace: value.workspace.as_deref(),
            owner: value.owner.as_deref(),
            classification: value.classification.as_deref(),
            source: value.source.as_deref(),
            labels: &value.labels,
        };
        let result = match access {
            ObjectAccess::EntireObject => {
                witness
                    .policy
                    .authorize_data(&request, &resource, &mut self.evaluation)
            }
            ObjectAccess::Fields(fields) => witness.policy.authorize_data_fields(
                &request,
                &resource,
                fields,
                &mut self.evaluation,
            ),
        };
        match result {
            Ok(()) => Ok(true),
            Err(Error::Forbidden) => Ok(false),
            Err(error) => Err(corruption_context(error, "query object policy evaluation")),
        }
    }

    fn decide_targets(
        &mut self,
        db: &Database,
        targets: &[ObjectLabelTarget],
        access: ObjectAccess<'_>,
    ) -> Result<Vec<bool>> {
        if targets.len() > cognivium_authenticated_map::MAXIMUM_BATCH_KEYS {
            return Err(Error::InvalidInput(
                "query authorization target batch exceeds its bound".into(),
            ));
        }
        let planning_bytes = targets
            .len()
            .checked_mul(4 * std::mem::size_of::<usize>())
            .ok_or_else(|| {
                Error::InvalidInput("query authorization target batch overflows".into())
            })?;
        let _planning = self.memory.reserve(planning_bytes).map_err(budget_error)?;
        let witness = self.witness.clone();
        scoped(&witness.io, || {
            witness.verify(db).map_err(|error| {
                corruption_context(error, "query witness batch pre-verification")
            })?;
            self.work
                .consume_candidates(targets.len())
                .map_err(budget_error)?;
            let mut decisions = Vec::new();
            decisions
                .try_reserve_exact(targets.len())
                .map_err(|_| Error::Backpressure {
                    code: "OBJECT_LABEL_MEMORY".into(),
                    message: "query authorization decision batch allocation failed".into(),
                })?;
            decisions.resize(targets.len(), false);
            let mut eligible = Vec::new();
            eligible
                .try_reserve_exact(targets.len())
                .map_err(|_| Error::Backpressure {
                    code: "OBJECT_LABEL_MEMORY".into(),
                    message: "query authorization target batch allocation failed".into(),
                })?;
            for (index, target) in targets.iter().enumerate() {
                if target.kind != ObjectKind::SecurityPolicy
                    && target.kind != ObjectKind::Relationship
                    && !witness
                        .principal
                        .grant
                        .targets
                        .as_ref()
                        .is_some_and(|allowed| allowed.binary_search(target).is_err())
                {
                    eligible.push(index);
                }
            }
            if !eligible.is_empty() {
                let mut batch_targets = Vec::new();
                batch_targets
                    .try_reserve_exact(eligible.len())
                    .map_err(|_| Error::Backpressure {
                        code: "OBJECT_LABEL_MEMORY".into(),
                        message: "query label target batch allocation failed".into(),
                    })?;
                batch_targets.extend(eligible.iter().map(|index| &targets[*index]));
                let labels = self
                    .work
                    .with(|work| {
                        object_labels::query_labels_batch(
                            db,
                            &witness.principal.tenant,
                            &batch_targets,
                            witness.authorization_head,
                            witness.security,
                            &self.memory,
                            work,
                        )
                    })
                    .map_err(|error| {
                        corruption_context(error, "query object label batch verification")
                    })?;
                let principal = &witness.principal;
                let grant = &principal.grant;
                let request = RequestContext {
                    tenant: &principal.tenant,
                    subject: &principal.subject,
                    agent: grant.agent.as_deref(),
                    purpose: grant.purpose.as_deref(),
                    workspace: grant.workspace.as_deref(),
                    action: "resource.read",
                    capabilities: &grant.capabilities,
                    policy_generation: witness.policy.generation(),
                };
                let prepared = witness
                    .policy
                    .prepare_data_authorization(&request, &mut self.evaluation)
                    .map_err(|error| {
                        corruption_context(error, "query object policy batch preparation")
                    })?;
                for (batch_index, target_index) in eligible.iter().copied().enumerate() {
                    let target = &targets[target_index];
                    let Some(value) = labels
                        .decode(batch_index, &witness.principal.tenant, target)
                        .map_err(|error| {
                            corruption_context(error, "query object label batch decoding")
                        })?
                    else {
                        continue;
                    };
                    let value = &value.value.metadata;
                    if !labels_match_grant(grant, value) {
                        continue;
                    }
                    let resource = ResourceView {
                        tenant: &principal.tenant,
                        id: &target.id,
                        kind: target.kind,
                        workspace: value.workspace.as_deref(),
                        owner: value.owner.as_deref(),
                        classification: value.classification.as_deref(),
                        source: value.source.as_deref(),
                        labels: &value.labels,
                    };
                    let result = match access {
                        ObjectAccess::EntireObject => {
                            prepared.authorize_entire_object(&resource, &mut self.evaluation)
                        }
                        ObjectAccess::Fields(fields) => {
                            prepared.authorize_fields(&resource, fields, &mut self.evaluation)
                        }
                    };
                    decisions[target_index] = match result {
                        Ok(()) => true,
                        Err(cognivium_policy::PolicyError::AccessDenied) => false,
                        Err(error) => {
                            return Err(corruption_context(
                                object_policy::policy_error(error),
                                "query object policy batch evaluation",
                            ));
                        }
                    };
                }
            }
            #[cfg(test)]
            decision_hook(db);
            witness.verify(db).map_err(|error| {
                corruption_context(error, "query witness batch post-verification")
            })?;
            Ok(decisions)
        })
    }
}

impl Database {
    pub(in crate::engine) fn decide_query_object_fields_batch(
        &self,
        context: &mut SecurityQueryContext,
        targets: &[ObjectLabelTarget],
        fields: &[&str],
    ) -> Result<Vec<bool>> {
        validate_fields(fields)?;
        context.decide_targets(self, targets, ObjectAccess::Fields(fields))
    }

    pub(in crate::engine) fn decide_query_entire_objects_batch(
        &self,
        context: &mut SecurityQueryContext,
        targets: &[ObjectLabelTarget],
    ) -> Result<Vec<bool>> {
        context.decide_targets(self, targets, ObjectAccess::EntireObject)
    }

    /// Authorizes one query candidate without reading its business payload.
    /// `fields` must contain every field observed by filtering, joining,
    /// ordering, aggregation, and projection, in strict lexical order.
    pub fn authorize_query_object_fields(
        &self,
        context: &mut SecurityQueryContext,
        target: &ObjectLabelTarget,
        fields: &[&str],
    ) -> Result<AuthorizedQueryObject> {
        match self.decide_query_object_fields(context, target, fields)? {
            QueryObjectAuthorizationDecision::Authorized(authorization) => Ok(authorization),
            QueryObjectAuthorizationDecision::Denied => Err(Error::Forbidden),
        }
    }

    /// Decides whether one candidate may participate in field-based query
    /// evaluation. Only an authenticated candidate-local denial returns
    /// `Denied`; invalidated query state and resource failures remain errors.
    pub fn decide_query_object_fields(
        &self,
        context: &mut SecurityQueryContext,
        target: &ObjectLabelTarget,
        fields: &[&str],
    ) -> Result<QueryObjectAuthorizationDecision> {
        validate_fields(fields)?;
        self.decide_query_object(context, target, ObjectAccess::Fields(fields))
    }

    /// Strict whole-object authorization for entity projections and trusted
    /// adapters that require every field.
    pub fn authorize_query_entire_object(
        &self,
        context: &mut SecurityQueryContext,
        target: &ObjectLabelTarget,
    ) -> Result<AuthorizedQueryObject> {
        match self.decide_query_entire_object(context, target)? {
            QueryObjectAuthorizationDecision::Authorized(authorization) => Ok(authorization),
            QueryObjectAuthorizationDecision::Denied => Err(Error::Forbidden),
        }
    }

    /// Candidate-filtering counterpart to `authorize_query_entire_object`.
    pub fn decide_query_entire_object(
        &self,
        context: &mut SecurityQueryContext,
        target: &ObjectLabelTarget,
    ) -> Result<QueryObjectAuthorizationDecision> {
        self.decide_query_object(context, target, ObjectAccess::EntireObject)
    }

    fn decide_query_object(
        &self,
        context: &mut SecurityQueryContext,
        target: &ObjectLabelTarget,
        access: ObjectAccess<'_>,
    ) -> Result<QueryObjectAuthorizationDecision> {
        let witness = context.witness.clone();
        scoped(&witness.io, || {
            witness
                .verify(self)
                .map_err(|error| corruption_context(error, "query witness pre-verification"))?;
            context.work.consume_candidates(1).map_err(budget_error)?;
            let allowed = target.kind != ObjectKind::SecurityPolicy
                // A relationship data read also needs its own relation type,
                // direction and both endpoints. The generic object ticket
                // cannot prove those bindings.
                && target.kind != ObjectKind::Relationship
                && !witness
                    .principal
                    .grant
                    .targets
                    .as_ref()
                    .is_some_and(|targets| targets.binary_search(target).is_err())
                && context.decide_target(self, target, access)?;
            let decision = if allowed {
                QueryObjectAuthorizationDecision::Authorized(AuthorizedQueryObject {
                    binding: binding(&witness.principal.tenant, target, access).map_err(
                        |error| corruption_context(error, "query object authorization binding"),
                    )?,
                    witness: witness.clone(),
                })
            } else {
                QueryObjectAuthorizationDecision::Denied
            };
            #[cfg(test)]
            decision_hook(self);
            witness
                .verify(self)
                .map_err(|error| corruption_context(error, "query witness post-verification"))?;
            Ok(decision)
        })
    }
}

fn labels_match_grant(grant: &QueryIdentityGrant, value: &ObjectLabelMetadata) -> bool {
    !value.denied
        && grant
            .workspace
            .as_ref()
            .is_none_or(|workspace| value.workspace.as_ref() == Some(workspace))
        && grant
            .sources
            .as_ref()
            .is_none_or(|sources| value.source.as_ref().is_some_and(|v| sources.contains(v)))
        && grant.classifications.as_ref().is_none_or(|classes| {
            value
                .classification
                .as_ref()
                .is_some_and(|v| classes.contains(v))
        })
}

pub(super) fn validate_fields(fields: &[&str]) -> Result<()> {
    if fields.len() > MAXIMUM_POLICY_FIELD_NAMES
        || fields.iter().any(|field| !valid_field_name(field))
        || fields.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(Error::InvalidInput(
            "query authorization fields are invalid or excessive".into(),
        ));
    }
    Ok(())
}

fn binding(tenant: &str, target: &ObjectLabelTarget, access: ObjectAccess<'_>) -> Result<[u8; 32]> {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.query-object-authorization.v2\0");
    hash.update(&object_labels::label_key(tenant, target)?);
    match access {
        ObjectAccess::EntireObject => {
            hash.update(&[1]);
        }
        ObjectAccess::Fields(fields) => {
            hash.update(&[0]);
            hash.update(&(fields.len() as u64).to_le_bytes());
            for field in fields {
                hash.update(&(field.len() as u64).to_le_bytes());
                hash.update(field.as_bytes());
            }
        }
    }
    Ok(*hash.finalize().as_bytes())
}

#[cfg(test)]
type DecisionHook = Box<dyn FnOnce(&Database)>;
#[cfg(test)]
thread_local! { static DECISION_HOOK:std::cell::RefCell<Option<DecisionHook>>=std::cell::RefCell::new(None); }
#[cfg(test)]
pub(super) fn set_decision_hook(hook: DecisionHook) {
    DECISION_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
pub(super) fn decision_hook(db: &Database) {
    let callback = DECISION_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(callback) = callback {
        callback(db);
    }
}
