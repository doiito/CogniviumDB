use std::fmt;

use crate::model::{Effect, Rule, valid_action, valid_identifier};
use crate::snapshot::{MAXIMUM_LABELS, MAXIMUM_POLICY_FIELD_NAMES, MAXIMUM_RULES};
use crate::{EvaluationBudget, PolicyError, PolicySnapshot, RequestContext, ResourceView};

const RULE_WORDS: usize = MAXIMUM_RULES.div_ceil(u64::BITS as usize);

/// Request-scoped work prepared once for a bounded batch of authoritative
/// resources. It contains only rule eligibility bits, never labels or results.
pub struct PreparedObjectAuthorization<'policy, 'request> {
    policy: &'policy PolicySnapshot,
    request_tenant: &'request str,
    request_workspace: Option<&'request str>,
    eligible_rules: [u64; RULE_WORDS],
}

impl fmt::Debug for PreparedObjectAuthorization<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedObjectAuthorization")
            .field("policy_generation", &self.policy.generation())
            .finish_non_exhaustive()
    }
}

impl PolicySnapshot {
    /// Validates one authenticated request and prepares its request-side rule
    /// selectors without retaining any candidate-local authority.
    pub fn prepare_object_authorization<'policy, 'request>(
        &'policy self,
        request: &RequestContext<'request>,
        budget: &mut EvaluationBudget,
    ) -> Result<PreparedObjectAuthorization<'policy, 'request>, PolicyError> {
        validate_request(self, request, budget)?;
        let mut eligible_rules = [0_u64; RULE_WORDS];
        for (index, rule) in self.configuration.rules.iter().enumerate() {
            budget.charge(7)?;
            let selector = &rule.selector;
            if rule.actions.contains(request.action)
                && selected(&selector.subjects, Some(request.subject))
                && selected(&selector.agents, request.agent)
                && selected(&selector.purposes, request.purpose)
                && selected(&selector.workspaces, request.workspace)
                && selector.relationship_types.is_empty()
                && selector.relationship_directions.is_empty()
            {
                eligible_rules[index / u64::BITS as usize] |= 1_u64 << (index % u64::BITS as usize);
            }
        }
        Ok(PreparedObjectAuthorization {
            policy: self,
            request_tenant: request.tenant,
            request_workspace: request.workspace,
            eligible_rules,
        })
    }
}

impl PreparedObjectAuthorization<'_, '_> {
    /// Preserves the existing row-then-entire-object truth table in one rule
    /// pass: any matching deny rejects, and only allow-all grants.
    pub fn authorize_entire_object(
        &self,
        resource: &ResourceView<'_>,
        budget: &mut EvaluationBudget,
    ) -> Result<(), PolicyError> {
        self.validate_resource(resource, budget)?;
        let mut allowed = false;
        let mut denied = false;
        self.visit_matching_rules(resource, budget, |rule, budget| {
            budget.charge(1)?;
            match rule.effect {
                Effect::Deny => denied = true,
                Effect::Allow if rule.fields.all => allowed = true,
                Effect::Allow => {}
            }
            Ok(())
        })?;
        if allowed && !denied {
            Ok(())
        } else {
            Err(PolicyError::AccessDenied)
        }
    }

    /// Preserves the existing row grant followed by every requested field
    /// grant while sharing request validation and resource selector probes.
    pub fn authorize_fields(
        &self,
        resource: &ResourceView<'_>,
        fields: &[&str],
        budget: &mut EvaluationBudget,
    ) -> Result<(), PolicyError> {
        if fields.len() > MAXIMUM_POLICY_FIELD_NAMES
            || fields.iter().any(|field| !valid_identifier(field))
        {
            return Err(PolicyError::InvalidContext);
        }
        self.validate_resource(resource, budget)?;
        let required = if fields.len() == u64::BITS as usize {
            u64::MAX
        } else {
            (1_u64 << fields.len()) - 1
        };
        let mut row_allowed = false;
        let mut row_denied = false;
        let mut allowed_fields = 0_u64;
        let mut denied_fields = 0_u64;
        self.visit_matching_rules(resource, budget, |rule, budget| {
            let field_steps = if rule.fields.all {
                0
            } else {
                fields.len() as u64
            };
            budget.charge(
                1_u64
                    .checked_add(field_steps)
                    .ok_or(PolicyError::WorkBudgetExceeded)?,
            )?;
            match rule.effect {
                Effect::Allow => {
                    row_allowed = true;
                    if rule.fields.all {
                        allowed_fields = required;
                    } else {
                        for (index, field) in fields.iter().enumerate() {
                            if rule.fields.names.contains(*field) {
                                allowed_fields |= 1_u64 << index;
                            }
                        }
                    }
                }
                Effect::Deny => {
                    if rule.fields.all {
                        row_denied = true;
                        denied_fields = required;
                    } else {
                        for (index, field) in fields.iter().enumerate() {
                            if rule.fields.names.contains(*field) {
                                denied_fields |= 1_u64 << index;
                            }
                        }
                    }
                }
            }
            Ok(())
        })?;
        if row_allowed
            && !row_denied
            && allowed_fields & required == required
            && denied_fields & required == 0
        {
            Ok(())
        } else {
            Err(PolicyError::AccessDenied)
        }
    }

    fn validate_resource(
        &self,
        resource: &ResourceView<'_>,
        budget: &mut EvaluationBudget,
    ) -> Result<(), PolicyError> {
        let label_steps = u64::try_from(resource.labels.len())
            .ok()
            .and_then(|labels| labels.checked_mul(2))
            .ok_or(PolicyError::WorkBudgetExceeded)?;
        budget.charge(
            8_u64
                .checked_add(label_steps)
                .ok_or(PolicyError::WorkBudgetExceeded)?,
        )?;
        if resource.tenant != self.request_tenant {
            return Err(PolicyError::TenantMismatch);
        }
        if resource.labels.len() > MAXIMUM_LABELS
            || !valid_identifier(resource.id)
            || [
                resource.workspace,
                resource.owner,
                resource.classification,
                resource.source,
            ]
            .into_iter()
            .flatten()
            .any(|value| !valid_identifier(value))
            || resource
                .labels
                .iter()
                .any(|(key, value)| !valid_identifier(key) || !valid_identifier(value))
        {
            return Err(PolicyError::InvalidContext);
        }
        if self.request_workspace.is_some() && self.request_workspace != resource.workspace {
            return Err(PolicyError::AccessDenied);
        }
        Ok(())
    }

    fn visit_matching_rules(
        &self,
        resource: &ResourceView<'_>,
        budget: &mut EvaluationBudget,
        mut visitor: impl FnMut(&Rule, &mut EvaluationBudget) -> Result<(), PolicyError>,
    ) -> Result<(), PolicyError> {
        for (word_index, eligible) in self.eligible_rules.iter().copied().enumerate() {
            let mut remaining = eligible;
            while remaining != 0 {
                let bit = remaining.trailing_zeros() as usize;
                remaining &= remaining - 1;
                let index = word_index * u64::BITS as usize + bit;
                let rule = self
                    .policy
                    .configuration
                    .rules
                    .get(index)
                    .ok_or(PolicyError::InvalidContext)?;
                budget.charge(
                    6_u64
                        .checked_add(rule.selector.labels.len() as u64)
                        .ok_or(PolicyError::WorkBudgetExceeded)?,
                )?;
                let selector = &rule.selector;
                if selected(&selector.ids, Some(resource.id))
                    && (selector.workspaces.is_empty()
                        || selected(&selector.workspaces, resource.workspace))
                    && (selector.kinds.is_empty() || selector.kinds.contains(&resource.kind))
                    && selected(&selector.classifications, resource.classification)
                    && selected(&selector.sources, resource.source)
                    && selected(&selector.owners, resource.owner)
                    && selector
                        .labels
                        .iter()
                        .all(|(key, value)| resource.labels.get(key) == Some(value))
                {
                    visitor(rule, budget)?;
                }
            }
        }
        Ok(())
    }
}

fn validate_request(
    policy: &PolicySnapshot,
    request: &RequestContext<'_>,
    budget: &mut EvaluationBudget,
) -> Result<(), PolicyError> {
    budget.charge(
        7_u64
            .checked_add(request.capabilities.len() as u64)
            .ok_or(PolicyError::WorkBudgetExceeded)?,
    )?;
    if request.tenant != policy.configuration.tenant {
        return Err(PolicyError::TenantMismatch);
    }
    if request.policy_generation != policy.generation() {
        return Err(PolicyError::StaleGeneration);
    }
    if request.capabilities.len() > crate::snapshot::MAXIMUM_SELECTOR_VALUES
        || !valid_identifier(request.tenant)
        || !valid_identifier(request.subject)
        || [request.agent, request.purpose, request.workspace]
            .into_iter()
            .flatten()
            .any(|value| !valid_identifier(value))
        || !valid_action(request.action)
        || request
            .capabilities
            .iter()
            .any(|capability| !valid_action(capability))
    {
        return Err(PolicyError::InvalidContext);
    }
    if !request.capabilities.contains(request.action) {
        return Err(PolicyError::CapabilityDenied);
    }
    Ok(())
}

fn selected(allowed: &std::collections::BTreeSet<String>, actual: Option<&str>) -> bool {
    allowed.is_empty() || actual.is_some_and(|value| allowed.contains(value))
}
