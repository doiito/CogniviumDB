use crate::{
    EvaluationBudget, ObjectGrant, ObjectKind, PolicyError, PolicySnapshot, RelationshipDirection,
    RelationshipView, RequestContext, ResourceView, evaluate::RelationshipScope,
    model::valid_identifier,
};

/// Relation authorization is useful only together with both endpoint grants.
/// All three borrow the same snapshot and context; no partially checked grant
/// escapes if an endpoint or the shared deadline/work budget is denied.
#[derive(Debug)]
pub struct RelationshipGrant<'a> {
    relationship: ObjectGrant<'a>,
    _source: ObjectGrant<'a>,
    _target: ObjectGrant<'a>,
}

impl PolicySnapshot {
    pub fn authorize_relationship<'a>(
        &'a self,
        request: &'a RequestContext<'a>,
        relationship: &'a RelationshipView<'a>,
        source: &'a ResourceView<'a>,
        target: &'a ResourceView<'a>,
        budget: &mut EvaluationBudget,
    ) -> Result<RelationshipGrant<'a>, PolicyError> {
        budget.charge(1)?;
        if request.tenant != self.tenant()
            || request.tenant != relationship.object.tenant
            || request.tenant != source.tenant
            || request.tenant != target.tenant
        {
            return Err(PolicyError::TenantMismatch);
        }
        if relationship.object.kind != ObjectKind::Relationship
            || !valid_identifier(relationship.relationship_type)
            || relationship.source != (source.kind, source.id)
            || relationship.target != (target.kind, target.id)
            || relationship.traversal_from
                != match relationship.direction {
                    RelationshipDirection::Outgoing => relationship.source,
                    RelationshipDirection::Incoming => relationship.target,
                }
        {
            return Err(PolicyError::InvalidContext);
        }
        let relation_grant = self.authorize_with_relationship(
            request,
            &relationship.object,
            Some(RelationshipScope {
                relationship_type: relationship.relationship_type,
                direction: relationship.direction,
            }),
            budget,
        )?;
        let source_grant = self.authorize(request, source, budget)?;
        let target_grant = self.authorize(request, target, budget)?;
        Ok(RelationshipGrant {
            relationship: relation_grant,
            _source: source_grant,
            _target: target_grant,
        })
    }
}

impl RelationshipGrant<'_> {
    pub fn policy_generation(&self) -> u64 {
        self.relationship.policy_generation()
    }

    pub fn authorize_field(
        &self,
        field: &str,
        budget: &mut EvaluationBudget,
    ) -> Result<(), PolicyError> {
        self.relationship.authorize_field(field, budget)
    }

    pub fn authorize_entire_object(
        &self,
        budget: &mut EvaluationBudget,
    ) -> Result<(), PolicyError> {
        self.relationship.authorize_entire_object(budget)
    }
}
