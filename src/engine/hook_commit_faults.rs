//! Test-only Hook commit boundaries for real-process recovery matrices.

use serde::{Deserialize, Serialize};

use crate::model::{IntegrationOperation, IntegrationRecord};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookCommitFaultPoint {
    BeforeWal,
    AfterWal,
    AfterState,
}

pub type HookCommitFaultController =
    cognivium_testkit::fault::FaultController<HookCommitFaultPoint>;
pub type HookTrustCommitFaultController = HookCommitFaultController;
pub type HookTrustCommitFaultPoint = HookCommitFaultPoint;
pub type HookRuleCommitFaultController = HookCommitFaultController;
pub type HookedResourceCommitFaultController = HookCommitFaultController;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HookCommitFaultTarget {
    TrustTransition,
    RulePublication,
    HookedResourceWrite,
}

pub(super) fn target_for_record(
    record: &IntegrationRecord,
    has_rule_admission: bool,
    has_trust_admission: bool,
) -> Option<HookCommitFaultTarget> {
    target_from_facts(
        has_rule_admission,
        has_trust_admission,
        matches!(
            record.operation,
            IntegrationOperation::CreateLabeledResource { .. }
                | IntegrationOperation::WriteAuthorizedResource { .. }
        ),
        record.hook_stamp.is_some()
            || record.audit.hook.is_some()
            || record
                .outbox
                .as_ref()
                .is_some_and(|event| event.hook.is_some()),
    )
}

fn target_from_facts(
    has_rule_admission: bool,
    has_trust_admission: bool,
    is_authenticated_resource_write: bool,
    has_business_hook_proof: bool,
) -> Option<HookCommitFaultTarget> {
    match (has_rule_admission, has_trust_admission) {
        (false, true) => Some(HookCommitFaultTarget::TrustTransition),
        (true, false) => Some(HookCommitFaultTarget::RulePublication),
        (false, false) if is_authenticated_resource_write && has_business_hook_proof => {
            Some(HookCommitFaultTarget::HookedResourceWrite)
        }
        // Both admissions on one record are invalid and must not pick one
        // fault owner nondeterministically. The admission validators reject
        // that record independently.
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_facts_are_mutually_exclusive_and_require_a_real_resource_proof() {
        assert_eq!(
            target_from_facts(false, true, false, false),
            Some(HookCommitFaultTarget::TrustTransition)
        );
        assert_eq!(
            target_from_facts(true, false, false, false),
            Some(HookCommitFaultTarget::RulePublication)
        );
        assert_eq!(
            target_from_facts(false, false, true, true),
            Some(HookCommitFaultTarget::HookedResourceWrite)
        );
        assert_eq!(target_from_facts(false, false, true, false), None);
        assert_eq!(target_from_facts(false, false, false, true), None);
        assert_eq!(target_from_facts(true, true, true, true), None);
    }
}
