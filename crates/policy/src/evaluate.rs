use std::collections::BTreeSet;
use std::fmt;

use crate::model::{Effect, Rule, valid_action, valid_identifier};
use crate::snapshot::{MAXIMUM_LABELS, MAXIMUM_SELECTOR_VALUES};
use crate::{
    EvaluationBudget, ObjectKind, PolicyError, PolicySnapshot, RelationshipDirection,
    RequestContext, ResourceView,
};

#[derive(Clone, Copy)]
pub(crate) struct RelationshipScope<'a> {
    pub(crate) relationship_type: &'a str,
    pub(crate) direction: RelationshipDirection,
}

/// A borrowed grant binds every subsequent field check to the same immutable
/// policy, request and authoritative resource. It is not a mutation permit.
pub struct ObjectGrant<'a> {
    policy: &'a PolicySnapshot,
    request: &'a RequestContext<'a>,
    resource: &'a ResourceView<'a>,
    relationship: Option<RelationshipScope<'a>>,
}

impl fmt::Debug for ObjectGrant<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectGrant")
            .field("policy_generation", &self.policy.generation())
            .finish_non_exhaustive()
    }
}

impl PolicySnapshot {
    pub fn authorize<'a>(
        &'a self,
        request: &'a RequestContext<'a>,
        resource: &'a ResourceView<'a>,
        budget: &mut EvaluationBudget,
    ) -> Result<ObjectGrant<'a>, PolicyError> {
        self.authorize_with_relationship(request, resource, None, budget)
    }

    pub(crate) fn authorize_with_relationship<'a>(
        &'a self,
        request: &'a RequestContext<'a>,
        resource: &'a ResourceView<'a>,
        relationship: Option<RelationshipScope<'a>>,
        budget: &mut EvaluationBudget,
    ) -> Result<ObjectGrant<'a>, PolicyError> {
        validate_context(self, request, resource, budget)?;
        if resource.kind != ObjectKind::Relationship && relationship.is_some() {
            return Err(PolicyError::InvalidContext);
        }
        evaluate(self, request, resource, relationship, Target::Row, budget)?;
        Ok(ObjectGrant {
            policy: self,
            request,
            resource,
            relationship,
        })
    }
}

impl ObjectGrant<'_> {
    pub fn policy_generation(&self) -> u64 {
        self.policy.generation()
    }
    pub fn policy_digest(&self) -> [u8; 32] {
        self.policy.digest()
    }

    pub fn authorize_field(
        &self,
        field: &str,
        budget: &mut EvaluationBudget,
    ) -> Result<(), PolicyError> {
        budget.charge(1)?;
        if !valid_identifier(field) {
            return Err(PolicyError::InvalidContext);
        }
        evaluate(
            self.policy,
            self.request,
            self.resource,
            self.relationship,
            Target::Field(field),
            budget,
        )
    }

    /// Whole-object mutations require a matching allow-all and no matching
    /// deny, including a deny of a single field. Partial writes must instead
    /// check every changed field and preserve the rest in the atomic adapter.
    pub fn authorize_entire_object(
        &self,
        budget: &mut EvaluationBudget,
    ) -> Result<(), PolicyError> {
        evaluate(
            self.policy,
            self.request,
            self.resource,
            self.relationship,
            Target::EntireObject,
            budget,
        )
    }
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Row,
    Field(&'a str),
    EntireObject,
}

fn evaluate(
    policy: &PolicySnapshot,
    request: &RequestContext<'_>,
    resource: &ResourceView<'_>,
    relationship: Option<RelationshipScope<'_>>,
    target: Target<'_>,
    budget: &mut EvaluationBudget,
) -> Result<(), PolicyError> {
    budget.charge(1)?;
    let mut allowed = false;
    for rule in &policy.configuration.rules {
        if !matches(rule, request, resource, relationship, budget)? {
            continue;
        }
        let applies = match target {
            Target::Row => rule.effect == Effect::Allow || rule.fields.all,
            Target::Field(field) => rule.fields.all || rule.fields.names.contains(field),
            Target::EntireObject => rule.effect == Effect::Deny || rule.fields.all,
        };
        if applies {
            match rule.effect {
                Effect::Deny => return Err(PolicyError::AccessDenied),
                Effect::Allow => allowed = true,
            }
        }
    }
    if allowed {
        Ok(())
    } else {
        Err(PolicyError::AccessDenied)
    }
}

fn matches(
    rule: &Rule,
    q: &RequestContext<'_>,
    r: &ResourceView<'_>,
    relationship: Option<RelationshipScope<'_>>,
    budget: &mut EvaluationBudget,
) -> Result<bool, PolicyError> {
    // Fixed selector probes plus every configured label are charged even when
    // a cheap selector fails. Work accounting is deterministic and bounded.
    budget.charge(
        11 + rule.selector.labels.len() as u64
            + u64::from(!rule.selector.relationship_types.is_empty())
            + u64::from(!rule.selector.relationship_directions.is_empty()),
    )?;
    let s = &rule.selector;
    Ok(rule.actions.contains(q.action)
        && selected(&s.ids, Some(r.id))
        && selected(&s.subjects, Some(q.subject))
        && selected(&s.agents, q.agent)
        && selected(&s.purposes, q.purpose)
        && selected(&s.workspaces, q.workspace)
        && (s.workspaces.is_empty() || selected(&s.workspaces, r.workspace))
        && (s.kinds.is_empty() || s.kinds.contains(&r.kind))
        && (s.relationship_types.is_empty()
            || relationship
                .is_some_and(|value| s.relationship_types.contains(value.relationship_type)))
        && (s.relationship_directions.is_empty()
            || relationship
                .is_some_and(|value| s.relationship_directions.contains(&value.direction)))
        && selected(&s.classifications, r.classification)
        && selected(&s.sources, r.source)
        && selected(&s.owners, r.owner)
        && s.labels
            .iter()
            .all(|(key, value)| r.labels.get(key) == Some(value)))
}

fn selected(allowed: &BTreeSet<String>, actual: Option<&str>) -> bool {
    allowed.is_empty() || actual.is_some_and(|value| allowed.contains(value))
}

fn validate_context(
    policy: &PolicySnapshot,
    q: &RequestContext<'_>,
    r: &ResourceView<'_>,
    budget: &mut EvaluationBudget,
) -> Result<(), PolicyError> {
    budget.charge(1)?;
    // Tenant checks precede even object-id validation, so foreign metadata
    // cannot change the outward denial into a more informative input error.
    if q.tenant != policy.configuration.tenant || q.tenant != r.tenant {
        return Err(PolicyError::TenantMismatch);
    }
    if q.policy_generation != policy.generation() {
        return Err(PolicyError::StaleGeneration);
    }
    if q.capabilities.len() > MAXIMUM_SELECTOR_VALUES || r.labels.len() > MAXIMUM_LABELS {
        return Err(PolicyError::InvalidContext);
    }
    budget.charge(12 + q.capabilities.len() as u64 + r.labels.len() as u64)?;
    if [q.tenant, q.subject, r.id]
        .iter()
        .any(|v| !valid_identifier(v))
        || [
            q.agent,
            q.purpose,
            q.workspace,
            r.workspace,
            r.owner,
            r.classification,
            r.source,
        ]
        .into_iter()
        .flatten()
        .any(|v| !valid_identifier(v))
        || !valid_action(q.action)
        || q.capabilities.iter().any(|v| !valid_action(v))
        || r.labels
            .iter()
            .any(|(k, v)| !valid_identifier(k) || !valid_identifier(v))
    {
        return Err(PolicyError::InvalidContext);
    }
    if !q.capabilities.contains(q.action) {
        return Err(PolicyError::CapabilityDenied);
    }
    if q.workspace.is_some() && q.workspace != r.workspace {
        return Err(PolicyError::AccessDenied);
    }
    Ok(())
}
