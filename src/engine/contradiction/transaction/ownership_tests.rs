use super::*;
mod legacy {
    use super::*;
    #[allow(clippy::too_many_arguments)]
    pub(super) fn contradiction_record(
        tenant: &str,
        idempotency_key: &str,
        subject: String,
        expected_relation_system_from: Option<u64>,
        relation: ContradictionRelation,
        claim_expectations: [ContradictionClaimRef; 2],
        claim_transitions: Vec<ContradictionClaimTransition>,
        seq: u64,
        admission: hook_rules::ManagementEventAdmission,
    ) -> Result<ManagementRecord> {
        let hook_rules::ManagementEventAdmission {
            committed_at,
            event,
        } = admission;
        let (action, event_type, outcome) = match relation.status {
            ContradictionStatus::Open => (
                "contradiction.open",
                "contradiction.opened",
                relation.reason_code.clone(),
            ),
            ContradictionStatus::Resolved => {
                let resolution = relation
                    .resolution
                    .as_ref()
                    .ok_or_else(|| Error::InvalidInput("resolution is required".into()))?;
                (
                    "contradiction.resolve",
                    "contradiction.resolved",
                    resolution.reason_code.clone(),
                )
            }
        };
        let object_ids = vec![
            relation.id.clone(),
            relation.left_claim_id.clone(),
            relation.right_claim_id.clone(),
        ];
        Ok(ManagementRecord {
            format_version: if event.is_some() { 4 } else { 1 },
            commit_seq: seq,
            committed_at,
            tenant_id: tenant.into(),
            idempotency_key: idempotency_key.into(),
            operation: ManagementOperation::ApplyContradiction {
                expected_relation_system_from,
                relation: Box::new(relation.clone()),
                claim_expectations,
                claim_transitions,
            },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.into(),
                action: action.into(),
                subject,
                object_ids,
                outcome,
                timestamp: committed_at,
                commit_seq: seq,
                hook: None,
            },
            outbox: OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.into(),
                event_type: event_type.into(),
                aggregate_id: relation.id,
                commit_seq: seq,
                created_at: committed_at,
                hook: event,
            },
        })
    }
}
#[test]
fn relation_record_moves_original_tree_and_preserves_the_legacy_wire_for_both_states() {
    for resolved in [false, true] {
        for routed in [false, true] {
            let mut links = (0..64)
                .map(|i| ContradictionEvidenceLink {
                    claim_id: if i % 2 == 0 { "a".into() } else { "b".into() },
                    evidence_id: format!("e{i:03}"),
                    polarity: if i == 63 {
                        ContradictionEvidencePolarity::Refute
                    } else {
                        ContradictionEvidencePolarity::Support
                    },
                })
                .collect::<Vec<_>>();
            links.sort();
            let relation = ContradictionRelation {
                id: format::relation_id("tenant", "a", "b"),
                tenant_id: "tenant".into(),
                left_claim_id: "a".into(),
                right_claim_id: "b".into(),
                status: if resolved {
                    ContradictionStatus::Resolved
                } else {
                    ContradictionStatus::Open
                },
                evidence_links: links,
                reason_code: "conflict".into(),
                reason: "r".repeat(4096),
                created_commit_seq: if resolved { 1 } else { 3 },
                opened_commit_seq: if resolved { 2 } else { 3 },
                system_from: 3,
                system_to: None,
                resolution: resolved.then(|| ContradictionResolution {
                    kind: ContradictionResolutionKind::ContextDependent,
                    dominant_claim_id: None,
                    resolver: ContradictionResolver {
                        kind: ContradictionResolverKind::Reviewer,
                        id: "reviewer".into(),
                        version: None,
                    },
                    reason_code: "resolved".into(),
                    reason: "s".repeat(4096),
                }),
                resolved_commit_seq: resolved.then_some(3),
            };
            let claims = [
                ContradictionClaimRef {
                    claim_id: "a".into(),
                    expected_system_from: 1,
                },
                ContradictionClaimRef {
                    claim_id: "b".into(),
                    expected_system_from: 2,
                },
            ];
            let event = routed.then(|| OutboxHookRoute {
                stamp: cognivium_hook_ir::RuleStamp {
                    generation: 1,
                    digest: [7; 32],
                },
                route: Some("r".repeat(cognivium_hook_ir::MAX_ROUTE_BYTES)),
            });
            let admission = || hook_rules::ManagementEventAdmission {
                committed_at: 100,
                event: event.clone(),
            };
            let mut original = legacy::contradiction_record(
                "tenant",
                "key",
                "actor".into(),
                resolved.then_some(2),
                relation.clone(),
                claims.clone(),
                Vec::new(),
                3,
                admission(),
            )
            .unwrap();
            let data = relation.evidence_links.as_ptr();
            let reason = relation.reason.as_ptr();
            let mut current = contradiction_record(
                "tenant",
                "key",
                "actor".into(),
                resolved.then_some(2),
                relation,
                claims,
                Vec::new(),
                3,
                admission(),
            )
            .unwrap();
            let ManagementOperation::ApplyContradiction { relation, .. } = &current.operation
            else {
                unreachable!()
            };
            assert_eq!(relation.evidence_links.as_ptr(), data);
            assert_eq!(relation.reason.as_ptr(), reason);
            // The two UUID fields are independently generated metadata in both builders.
            assert!(!original.audit.id.is_empty() && !current.audit.id.is_empty());
            assert!(!original.outbox.id.is_empty() && !current.outbox.id.is_empty());
            original.audit.id = "audit".into();
            current.audit.id = "audit".into();
            original.outbox.id = "outbox".into();
            current.outbox.id = "outbox".into();
            assert_eq!(
                serde_json::to_vec(&current).unwrap(),
                serde_json::to_vec(&original).unwrap()
            );
        }
    }
}
