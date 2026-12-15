use super::*;
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::time::Duration;

const SEED: [u8; 32] = [17; 32];

fn bytes(stage: Stage, action: Action) -> Vec<u8> {
    serde_json::to_vec(&Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        generation: 7,
        expected_previous_generation: None,
        expected_previous_digest: None,
        stage,
        expires_at_unix_ms: 2000,
        failure: FailurePolicy::Reject,
        clauses: vec![Clause {
            field: match stage {
                Stage::ResourceWrite => Field::ResourceKind,
                Stage::ResourceTrigger => Field::ResourceKind,
                Stage::KnowledgePromotion => Field::KnowledgePredicate,
                Stage::Query => Field::Subject,
                Stage::Event => Field::EventType,
            },
            equals: match stage {
                Stage::ResourceWrite => "resource",
                Stage::ResourceTrigger => "resource",
                Stage::KnowledgePromotion => "predicate-a",
                Stage::Query => "agent",
                Stage::Event => "resource.created",
            }
            .into(),
        }],
        action,
    })
    .unwrap()
}

fn signed(bytes: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let key = Ed25519KeyPair::from_seed_unchecked(&SEED).unwrap();
    let mut message = SIGNING_DOMAIN.to_vec();
    message.extend_from_slice(bytes);
    (
        key.public_key().as_ref().to_vec(),
        key.sign(&message).as_ref().to_vec(),
    )
}

fn verify_rule(
    bytes: &[u8],
    key: &[u8],
    signature: &[u8],
    tenant: &str,
    stage: Stage,
    now_unix_ms: u64,
) -> Result<VerifiedRule, HookError> {
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: tenant.into(),
        key_id: "key-1".into(),
        public_key: key.try_into().unwrap(),
    }])?;
    roots.verify_rule(bytes, signature, tenant, "key-1", stage, now_unix_ms)
}

fn hook_input<'a>(tenant: &'a str, kind: &'a str) -> HookInput<'a> {
    let mut input = HookInput::new(tenant);
    input.subject = Some("agent");
    input.resource_kind = Some(kind);
    input.event_type = Some("resource.created");
    input.knowledge_subject = Some("entity-a");
    input.knowledge_predicate = Some("predicate-a");
    input
}

#[test]
fn signed_resource_trigger_tags_audit_with_bounded_trusted_input() {
    let bytes = bytes(
        Stage::ResourceTrigger,
        Action::TagAudit {
            tag: "policy-reviewed".into(),
        },
    );
    let (key, signature) = signed(&bytes);
    let rule = verify_rule(
        &bytes,
        &key,
        &signature,
        "tenant-a",
        Stage::ResourceTrigger,
        1000,
    )
    .unwrap();
    let input = hook_input("tenant-a", "resource");
    let deadline = Deadline::after(Duration::from_secs(1));
    assert_eq!(
        rule.tag_audit(&input, deadline, 1000, &mut 2),
        Ok(Some("policy-reviewed"))
    );
    assert_eq!(
        rule.tag_audit_replay(&input, 1000, &mut 2),
        Ok(Some("policy-reviewed"))
    );
    let mut unmatched = input;
    unmatched.resource_kind = Some("claim");
    assert_eq!(rule.tag_audit(&unmatched, deadline, 1000, &mut 1), Ok(None));
    assert_eq!(
        rule.tag_audit(&input, deadline, 1000, &mut 1),
        Err(HookError::Exhausted)
    );
    assert_eq!(
        rule.tag_audit(&input, deadline, 2000, &mut 2),
        Err(HookError::Expired)
    );
    assert_eq!(
        verify_rule(&bytes, &key, &signature, "tenant-a", Stage::Event, 1000).err(),
        Some(HookError::Invalid)
    );
    for invalid in [
        "",
        "bad/path",
        "x y",
        "Upper",
        "-hidden",
        &"x".repeat(MAX_AUDIT_TAG_BYTES + 1),
    ] {
        let mut rule: Rule = serde_json::from_slice(&bytes).unwrap();
        rule.action = Action::TagAudit {
            tag: invalid.into(),
        };
        let encoded = serde_json::to_vec(&rule).unwrap();
        let (key, signature) = signed(&encoded);
        assert!(matches!(
            verify_rule(
                &encoded,
                &key,
                &signature,
                "tenant-a",
                Stage::ResourceTrigger,
                1000
            ),
            Err(HookError::Invalid)
        ));
    }
    for field in [
        Field::Classification,
        Field::Purpose,
        Field::Workspace,
        Field::EventType,
    ] {
        let mut rule: Rule = serde_json::from_slice(&bytes).unwrap();
        rule.clauses[0].field = field;
        let encoded = serde_json::to_vec(&rule).unwrap();
        let (key, signature) = signed(&encoded);
        assert!(matches!(
            verify_rule(
                &encoded,
                &key,
                &signature,
                "tenant-a",
                Stage::ResourceTrigger,
                1000
            ),
            Err(HookError::Invalid)
        ));
    }
}

#[test]
fn signed_event_route_is_bounded_and_only_reads_trusted_event_fields() {
    let bytes = bytes(
        Stage::Event,
        Action::RouteOutbox {
            route: "search-index".into(),
        },
    );
    let (key, signature) = signed(&bytes);
    let rule = verify_rule(&bytes, &key, &signature, "tenant-a", Stage::Event, 1000).unwrap();
    let input = hook_input("tenant-a", "resource");
    let deadline = Deadline::after(Duration::from_secs(1));
    let mut fuel = 2;
    assert_eq!(
        rule.route_outbox(&input, deadline, 1000, &mut fuel),
        Ok(Some("search-index"))
    );
    assert_eq!(fuel, 0);
    assert_eq!(
        rule.route_outbox_replay(&input, 1000, &mut 2),
        Ok(Some("search-index"))
    );
    assert_eq!(
        rule.route_outbox_replay(&input, 1000, &mut 1),
        Err(HookError::Exhausted)
    );
    let mut unmatched = input;
    unmatched.event_type = Some("resource.updated");
    assert_eq!(
        rule.route_outbox(&unmatched, deadline, 1000, &mut 1),
        Ok(None)
    );
    assert_eq!(
        rule.route_outbox(&input, deadline, 1000, &mut 1),
        Err(HookError::Exhausted)
    );
    assert_eq!(
        rule.route_outbox(&input, deadline, 2000, &mut 2),
        Err(HookError::Expired)
    );
    assert_eq!(
        verify_rule(&bytes, &key, &signature, "tenant-a", Stage::Query, 1000).err(),
        Some(HookError::Invalid)
    );
    for invalid in [
        "",
        "bad/path",
        "x y",
        "Upper",
        "-hidden",
        &"x".repeat(MAX_ROUTE_BYTES + 1),
    ] {
        let mut rule: Rule = serde_json::from_slice(&bytes).unwrap();
        rule.action = Action::RouteOutbox {
            route: invalid.into(),
        };
        let encoded = serde_json::to_vec(&rule).unwrap();
        let (key, signature) = signed(&encoded);
        assert!(matches!(
            verify_rule(&encoded, &key, &signature, "tenant-a", Stage::Event, 1000),
            Err(HookError::Invalid)
        ));
    }
    for field in [Field::ResourceKind, Field::Classification, Field::Purpose] {
        let mut rule: Rule = serde_json::from_slice(&bytes).unwrap();
        rule.clauses[0].field = field;
        let encoded = serde_json::to_vec(&rule).unwrap();
        let (key, signature) = signed(&encoded);
        assert!(matches!(
            verify_rule(&encoded, &key, &signature, "tenant-a", Stage::Event, 1000),
            Err(HookError::Invalid)
        ));
    }
}

#[test]
fn signed_reject_is_deterministic_and_charges_each_instruction() {
    let bytes = bytes(Stage::ResourceWrite, Action::Reject);
    let (key, signature) = signed(&bytes);
    let rule = verify_rule(
        &bytes,
        &key,
        &signature,
        "tenant-a",
        Stage::ResourceWrite,
        1000,
    )
    .unwrap();
    assert_eq!(rule.generation(), 7);
    assert_eq!(rule.stage(), Stage::ResourceWrite);
    let same = verify_rule(
        &bytes,
        &key,
        &signature,
        "tenant-a",
        Stage::ResourceWrite,
        1000,
    )
    .unwrap();
    assert_eq!(rule.digest(), same.digest());
    let mut fuel = 2;
    assert_eq!(
        rule.reject_write(
            &hook_input("tenant-a", "resource"),
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut fuel,
        ),
        Err(HookError::Rejected)
    );
    assert_eq!(fuel, 0);
    assert_eq!(
        rule.reject_write(
            &hook_input("tenant-a", "claim"),
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut 1,
        ),
        Ok(())
    );
}

#[test]
fn signed_resource_id_derivation_is_typed_bounded_and_replayable() {
    let encoded = bytes(
        Stage::ResourceWrite,
        Action::DeriveResourceId {
            prefix: "resource-".into(),
        },
    );
    let (key, signature) = signed(&encoded);
    let rule = verify_rule(
        &encoded,
        &key,
        &signature,
        "tenant-a",
        Stage::ResourceWrite,
        1000,
    )
    .unwrap();
    let input = hook_input("tenant-a", "resource");
    let deadline = Deadline::after(Duration::from_secs(1));
    assert_eq!(
        rule.resource_write_decision(&input, deadline, 1000, &mut 2),
        Ok(ResourceWriteDecision::DeriveResourceId {
            prefix: "resource-",
        })
    );
    assert_eq!(
        rule.resource_write_decision_replay(&input, 1000, &mut 2),
        Ok(ResourceWriteDecision::DeriveResourceId {
            prefix: "resource-",
        })
    );
    assert_eq!(
        rule.reject_write(&input, deadline, 1000, &mut 2),
        Err(HookError::Invalid)
    );
    let mut unmatched = input;
    unmatched.resource_kind = Some("entity");
    assert_eq!(
        rule.resource_write_decision(&unmatched, deadline, 1000, &mut 1),
        Ok(ResourceWriteDecision::Allow)
    );
    assert_eq!(
        rule.resource_write_decision(&input, deadline, 1000, &mut 1),
        Err(HookError::Exhausted)
    );
    for invalid in [
        "",
        "Upper",
        "-hidden",
        "bad/path",
        "bad value",
        &"x".repeat(MAX_DERIVED_ID_PREFIX_BYTES + 1),
    ] {
        let invalid = bytes(
            Stage::ResourceWrite,
            Action::DeriveResourceId {
                prefix: invalid.into(),
            },
        );
        let (key, signature) = signed(&invalid);
        assert!(matches!(
            verify_rule(
                &invalid,
                &key,
                &signature,
                "tenant-a",
                Stage::ResourceWrite,
                1000,
            ),
            Err(HookError::Invalid)
        ));
    }
    let wrong_stage = bytes(
        Stage::Event,
        Action::DeriveResourceId {
            prefix: "resource-".into(),
        },
    );
    let (key, signature) = signed(&wrong_stage);
    assert!(matches!(
        verify_rule(
            &wrong_stage,
            &key,
            &signature,
            "tenant-a",
            Stage::Event,
            1000,
        ),
        Err(HookError::Invalid)
    ));
}

#[test]
fn signed_resource_list_canonicalization_is_typed_and_replayable() {
    for field in [ResourceListField::Types, ResourceListField::Aliases] {
        let encoded = bytes(
            Stage::ResourceWrite,
            Action::CanonicalizeResourceList { field },
        );
        let (key, signature) = signed(&encoded);
        let rule = verify_rule(
            &encoded,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000,
        )
        .unwrap();
        let input = hook_input("tenant-a", "resource");
        let deadline = Deadline::after(Duration::from_secs(1));
        assert_eq!(
            rule.resource_write_decision(&input, deadline, 1000, &mut 2),
            Ok(ResourceWriteDecision::CanonicalizeResourceList { field })
        );
        assert_eq!(
            rule.resource_write_decision_replay(&input, 1000, &mut 2),
            Ok(ResourceWriteDecision::CanonicalizeResourceList { field })
        );
        assert_eq!(
            rule.reject_write(&input, deadline, 1000, &mut 2),
            Err(HookError::Invalid)
        );
        let mut unmatched = input;
        unmatched.resource_kind = Some("entity");
        assert_eq!(
            rule.resource_write_decision(&unmatched, deadline, 1000, &mut 1),
            Ok(ResourceWriteDecision::Allow)
        );
        assert_eq!(
            rule.resource_write_decision(&input, deadline, 1000, &mut 1),
            Err(HookError::Exhausted)
        );
    }

    let wrong_stage = bytes(
        Stage::Event,
        Action::CanonicalizeResourceList {
            field: ResourceListField::Types,
        },
    );
    let (key, signature) = signed(&wrong_stage);
    assert!(matches!(
        verify_rule(
            &wrong_stage,
            &key,
            &signature,
            "tenant-a",
            Stage::Event,
            1000,
        ),
        Err(HookError::Invalid)
    ));
}

#[test]
fn signed_knowledge_promotion_is_typed_bounded_and_replayable() {
    let encoded = bytes(Stage::KnowledgePromotion, Action::AllowKnowledgePromotion);
    let (key, signature) = signed(&encoded);
    let rule = verify_rule(
        &encoded,
        &key,
        &signature,
        "tenant-a",
        Stage::KnowledgePromotion,
        1000,
    )
    .unwrap();
    let input = hook_input("tenant-a", "resource");
    let deadline = Deadline::after(Duration::from_secs(1));
    assert_eq!(
        rule.knowledge_promotion_decision(&input, deadline, 1000, &mut 2),
        Ok(KnowledgePromotionDecision::Allow)
    );
    assert_eq!(
        rule.knowledge_promotion_decision_replay(&input, 1000, &mut 2),
        Ok(KnowledgePromotionDecision::Allow)
    );
    let mut unmatched = input;
    unmatched.knowledge_predicate = Some("predicate-b");
    assert_eq!(
        rule.knowledge_promotion_decision(&unmatched, deadline, 1000, &mut 1),
        Ok(KnowledgePromotionDecision::Allow)
    );
    assert_eq!(
        rule.knowledge_promotion_decision(&input, deadline, 1000, &mut 1),
        Err(HookError::Exhausted)
    );
    assert_eq!(
        rule.resource_write_decision(&input, deadline, 1000, &mut 2),
        Err(HookError::Invalid)
    );
    assert_eq!(
        rule.query_decision(&input, 5, deadline, 1000, &mut 2),
        Err(HookError::Invalid)
    );
    assert_eq!(
        rule.tag_audit(&input, deadline, 1000, &mut 2),
        Err(HookError::Invalid)
    );
    assert_eq!(
        rule.route_outbox(&input, deadline, 1000, &mut 2),
        Err(HookError::Invalid)
    );

    for (action, expected) in [
        (
            Action::QuarantineKnowledgePromotion,
            KnowledgePromotionDecision::Quarantine,
        ),
        (Action::Reject, KnowledgePromotionDecision::Reject),
    ] {
        let encoded = bytes(Stage::KnowledgePromotion, action);
        let (key, signature) = signed(&encoded);
        let rule = verify_rule(
            &encoded,
            &key,
            &signature,
            "tenant-a",
            Stage::KnowledgePromotion,
            1000,
        )
        .unwrap();
        assert_eq!(
            rule.knowledge_promotion_decision(&input, deadline, 1000, &mut 2),
            Ok(expected)
        );
    }

    let mut invalid_field: Rule = serde_json::from_slice(&encoded).unwrap();
    invalid_field.clauses[0].field = Field::Subject;
    let invalid_field = serde_json::to_vec(&invalid_field).unwrap();
    let (key, signature) = signed(&invalid_field);
    assert_eq!(
        verify_rule(
            &invalid_field,
            &key,
            &signature,
            "tenant-a",
            Stage::KnowledgePromotion,
            1000,
        )
        .err(),
        Some(HookError::Invalid)
    );
    let wrong_stage = bytes(Stage::Event, Action::AllowKnowledgePromotion);
    let (key, signature) = signed(&wrong_stage);
    assert_eq!(
        verify_rule(
            &wrong_stage,
            &key,
            &signature,
            "tenant-a",
            Stage::Event,
            1000,
        )
        .err(),
        Some(HookError::Invalid)
    );

    let mut quarantining: Rule = serde_json::from_slice(&bytes(
        Stage::KnowledgePromotion,
        Action::QuarantineKnowledgePromotion,
    ))
    .unwrap();
    quarantining.failure = FailurePolicy::Quarantine;
    let quarantining = serde_json::to_vec(&quarantining).unwrap();
    let (key, signature) = signed(&quarantining);
    let rule = verify_rule(
        &quarantining,
        &key,
        &signature,
        "tenant-a",
        Stage::KnowledgePromotion,
        1000,
    )
    .unwrap();
    assert_eq!(rule.failure_policy(), FailurePolicy::Quarantine);

    let mut invalid_policy: Rule =
        serde_json::from_slice(&bytes(Stage::ResourceWrite, Action::Reject)).unwrap();
    invalid_policy.failure = FailurePolicy::Quarantine;
    let invalid_policy = serde_json::to_vec(&invalid_policy).unwrap();
    let (key, signature) = signed(&invalid_policy);
    assert_eq!(
        verify_rule(
            &invalid_policy,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000,
        )
        .err(),
        Some(HookError::Invalid)
    );
}

#[test]
fn query_budget_can_only_tighten_and_never_be_zero() {
    let query_bytes = bytes(Stage::Query, Action::TightenQueryRows { maximum: 9 });
    let (key, signature) = signed(&query_bytes);
    let rule = verify_rule(
        &query_bytes,
        &key,
        &signature,
        "tenant-a",
        Stage::Query,
        1000,
    )
    .unwrap();
    assert_eq!(
        rule.tighten_query_rows(
            &hook_input("tenant-a", "resource"),
            20,
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut 2,
        ),
        Ok(9)
    );
    assert_eq!(
        rule.tighten_query_rows(
            &hook_input("tenant-a", "resource"),
            4,
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut 2,
        ),
        Ok(4)
    );
    assert_eq!(
        rule.tighten_query_rows(
            &hook_input("tenant-a", "resource"),
            0,
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut 2,
        ),
        Err(HookError::Invalid)
    );
    assert_eq!(
        rule.reject_write(
            &hook_input("tenant-a", "resource"),
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut 2,
        ),
        Err(HookError::Invalid)
    );
    let zero = bytes(Stage::Query, Action::TightenQueryRows { maximum: 0 });
    let (key, signature) = signed(&zero);
    assert!(matches!(
        verify_rule(&zero, &key, &signature, "tenant-a", Stage::Query, 1000),
        Err(HookError::Invalid)
    ));
}

#[test]
fn signed_query_rewrite_conjoins_bounded_prefix_and_preserves_old_consumer_fence() {
    let rule_bytes = bytes(
        Stage::Query,
        Action::ConstrainQuery {
            maximum: 3,
            primary_id_prefix: "tenant:approved/".into(),
        },
    );
    let (key, signature) = signed(&rule_bytes);
    let rule = verify_rule(
        &rule_bytes,
        &key,
        &signature,
        "tenant-a",
        Stage::Query,
        1000,
    )
    .unwrap();
    let input = hook_input("tenant-a", "resource");
    let deadline = Deadline::after(Duration::from_secs(1));
    assert_eq!(
        rule.query_decision(&input, 10, deadline, 1000, &mut 2),
        Ok(QueryDecision::Execute {
            maximum_rows: 3,
            primary_id_prefix: Some("tenant:approved/"),
        })
    );
    assert_eq!(
        rule.query_decision(&input, 2, deadline, 1000, &mut 2),
        Ok(QueryDecision::Execute {
            maximum_rows: 2,
            primary_id_prefix: Some("tenant:approved/"),
        })
    );
    assert_eq!(
        rule.tighten_query_rows(&input, 10, deadline, 1000, &mut 2),
        Err(HookError::Invalid)
    );
    let mut unmatched = input;
    unmatched.subject = Some("someone-else");
    assert_eq!(
        rule.query_decision(&unmatched, 10, deadline, 1000, &mut 1),
        Ok(QueryDecision::Execute {
            maximum_rows: 10,
            primary_id_prefix: None,
        })
    );
    assert_eq!(
        rule.query_decision(&input, 10, deadline, 1000, &mut 1),
        Err(HookError::Exhausted)
    );
    assert_eq!(
        rule.query_decision(&input, 10, deadline, 2000, &mut 2),
        Err(HookError::Expired)
    );
    for invalid in [
        "",
        " bad",
        "bad ",
        "bad\nvalue",
        &"x".repeat(MAX_QUERY_ID_PREFIX_BYTES + 1),
    ] {
        let mut rule: Rule = serde_json::from_slice(&rule_bytes).unwrap();
        rule.action = Action::ConstrainQuery {
            maximum: 3,
            primary_id_prefix: invalid.into(),
        };
        let encoded = serde_json::to_vec(&rule).unwrap();
        let (key, signature) = signed(&encoded);
        assert!(matches!(
            verify_rule(&encoded, &key, &signature, "tenant-a", Stage::Query, 1000),
            Err(HookError::Invalid)
        ));
    }
    let zero = bytes(
        Stage::Query,
        Action::ConstrainQuery {
            maximum: 0,
            primary_id_prefix: "valid".into(),
        },
    );
    let (zero_key, zero_signature) = signed(&zero);
    assert!(matches!(
        verify_rule(
            &zero,
            &zero_key,
            &zero_signature,
            "tenant-a",
            Stage::Query,
            1000
        ),
        Err(HookError::Invalid)
    ));
    assert_eq!(
        verify_rule(
            &rule_bytes,
            &key,
            &signature,
            "tenant-a",
            Stage::Event,
            1000
        )
        .err(),
        Some(HookError::Invalid)
    );
}

#[test]
fn signed_query_audit_intent_is_bounded_and_cannot_be_ignored_by_old_consumers() {
    let encoded = bytes(
        Stage::Query,
        Action::AuditQuery {
            maximum: 4,
            primary_id_prefix: Some("approved:".into()),
        },
    );
    let (key, signature) = signed(&encoded);
    let rule = verify_rule(&encoded, &key, &signature, "tenant-a", Stage::Query, 1000).unwrap();
    let input = hook_input("tenant-a", "resource");
    let deadline = Deadline::after(Duration::from_secs(1));
    assert_eq!(
        rule.query_decision(&input, 9, deadline, 1000, &mut 2),
        Ok(QueryDecision::AuditRequired {
            maximum_rows: 4,
            primary_id_prefix: Some("approved:"),
        })
    );
    assert_eq!(
        rule.tighten_query_rows(&input, 9, deadline, 1000, &mut 2),
        Err(HookError::Invalid)
    );
    let mut unmatched = input;
    unmatched.subject = Some("other");
    assert_eq!(
        rule.query_decision(&unmatched, 9, deadline, 1000, &mut 1),
        Ok(QueryDecision::Execute {
            maximum_rows: 9,
            primary_id_prefix: None,
        })
    );
    assert_eq!(
        rule.query_decision(&input, 9, deadline, 1000, &mut 1),
        Err(HookError::Exhausted)
    );
    assert_eq!(
        rule.query_decision(&input, 9, deadline, 2000, &mut 2),
        Err(HookError::Expired)
    );
    let without_prefix = bytes(
        Stage::Query,
        Action::AuditQuery {
            maximum: 4,
            primary_id_prefix: None,
        },
    );
    let (key, signature) = signed(&without_prefix);
    let audit_only = verify_rule(
        &without_prefix,
        &key,
        &signature,
        "tenant-a",
        Stage::Query,
        1000,
    )
    .unwrap();
    assert_eq!(
        audit_only.query_decision(&input, 9, deadline, 1000, &mut 2),
        Ok(QueryDecision::AuditRequired {
            maximum_rows: 4,
            primary_id_prefix: None,
        })
    );
    for invalid in ["", " leading", "trailing ", "bad\nvalue", &"x".repeat(129)] {
        let invalid = bytes(
            Stage::Query,
            Action::AuditQuery {
                maximum: 4,
                primary_id_prefix: Some(invalid.into()),
            },
        );
        let (key, signature) = signed(&invalid);
        assert!(matches!(
            verify_rule(&invalid, &key, &signature, "tenant-a", Stage::Query, 1000),
            Err(HookError::Invalid)
        ));
    }
    for (stage, maximum) in [(Stage::Query, 0), (Stage::Event, 4)] {
        let invalid = bytes(
            stage,
            Action::AuditQuery {
                maximum,
                primary_id_prefix: None,
            },
        );
        let (key, signature) = signed(&invalid);
        assert!(matches!(
            verify_rule(&invalid, &key, &signature, "tenant-a", stage, 1000),
            Err(HookError::Invalid)
        ));
    }
}

#[test]
fn signature_stage_tenant_and_expiry_fail_closed() {
    let bytes = bytes(Stage::ResourceWrite, Action::Reject);
    let (key, mut signature) = signed(&bytes);
    signature[0] ^= 1;
    assert!(matches!(
        verify_rule(
            &bytes,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Signature)
    ));
    let (_, signature) = signed(&bytes);
    for (tenant, stage, now, expected) in [
        ("tenant-b", Stage::ResourceWrite, 1000, HookError::Invalid),
        ("tenant-a", Stage::Query, 1000, HookError::Invalid),
        ("tenant-a", Stage::ResourceWrite, 2000, HookError::Expired),
    ] {
        assert_eq!(
            verify_rule(&bytes, &key, &signature, tenant, stage, now).unwrap_err(),
            expected
        );
    }
    let rule = verify_rule(
        &bytes,
        &key,
        &signature,
        "tenant-a",
        Stage::ResourceWrite,
        1000,
    )
    .unwrap();
    let input = hook_input("tenant-b", "resource");
    assert_eq!(
        rule.reject_write(
            &input,
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut 2
        ),
        Err(HookError::Invalid)
    );
    let input = hook_input("tenant-a", "resource");
    assert_eq!(
        rule.reject_write(
            &input,
            Deadline::after(Duration::from_secs(1)),
            2000,
            &mut 2
        ),
        Err(HookError::Expired)
    );
}

#[test]
fn fuel_and_deadline_fail_before_action() {
    let bytes = bytes(Stage::ResourceWrite, Action::Reject);
    let (key, signature) = signed(&bytes);
    let rule = verify_rule(
        &bytes,
        &key,
        &signature,
        "tenant-a",
        Stage::ResourceWrite,
        1000,
    )
    .unwrap();
    let input = hook_input("tenant-a", "resource");
    let mut fuel = 1;
    assert_eq!(
        rule.reject_write(
            &input,
            Deadline::after(Duration::from_secs(1)),
            1000,
            &mut fuel
        ),
        Err(HookError::Exhausted)
    );
    assert_eq!(fuel, 0);
    assert_eq!(
        rule.reject_write(&input, Deadline::after(Duration::ZERO), 1000, &mut 2),
        Err(HookError::Deadline)
    );
}

#[test]
fn signed_unknown_or_duplicate_fields_and_oversize_are_rejected() {
    let unknown = br#"{"format":"cognivium-hook-ir.v1","tenant":"tenant-a","key_id":"key-1","generation":7,"stage":"resource_write","expires_at_unix_ms":2000,"failure":"reject","clauses":[],"action":{"kind":"reject"},"network":true}"#;
    let (key, signature) = signed(unknown);
    assert!(matches!(
        verify_rule(
            unknown,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Invalid)
    ));
    let duplicate = br#"{"format":"cognivium-hook-ir.v1","tenant":"tenant-a","tenant":"tenant-b","key_id":"key-1","generation":7,"stage":"resource_write","expires_at_unix_ms":2000,"failure":"reject","clauses":[],"action":{"kind":"reject"}}"#;
    let (key, signature) = signed(duplicate);
    assert!(matches!(
        verify_rule(
            duplicate,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Invalid)
    ));
    assert!(matches!(
        verify_rule(
            &vec![b' '; MAX_RULE_BYTES + 1],
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Invalid)
    ));
}

#[test]
fn clause_count_and_signed_action_are_bounded() {
    let many = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        generation: 7,
        expected_previous_generation: None,
        expected_previous_digest: None,
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: 2000,
        failure: FailurePolicy::Reject,
        clauses: vec![
            Clause {
                field: Field::ResourceKind,
                equals: "resource".into(),
            };
            MAX_CLAUSES + 1
        ],
        action: Action::Reject,
    };
    let encoded = serde_json::to_vec(&many).unwrap();
    let (key, signature) = signed(&encoded);
    assert!(matches!(
        verify_rule(
            &encoded,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Invalid)
    ));
    let mut tampered = bytes(Stage::ResourceWrite, Action::Reject);
    let (key, signature) = signed(&tampered);
    let position = tampered.windows(8).position(|w| w == b"resource").unwrap();
    tampered[position] = b'R';
    assert!(matches!(
        verify_rule(
            &tampered,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Signature)
    ));
}

#[test]
fn write_rule_rejects_fields_without_a_trusted_write_adapter() {
    let mut rule: Rule =
        serde_json::from_slice(&bytes(Stage::ResourceWrite, Action::Reject)).unwrap();
    rule.clauses[0].field = Field::Classification;
    let encoded = serde_json::to_vec(&rule).unwrap();
    let (key, signature) = signed(&encoded);
    assert!(matches!(
        verify_rule(
            &encoded,
            &key,
            &signature,
            "tenant-a",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Invalid)
    ));
}

#[test]
fn query_rule_rejects_fields_without_a_trusted_query_adapter() {
    for field in [Field::ResourceKind, Field::Classification] {
        let mut rule: Rule = serde_json::from_slice(&bytes(
            Stage::Query,
            Action::TightenQueryRows { maximum: 9 },
        ))
        .unwrap();
        rule.clauses[0].field = field;
        let encoded = serde_json::to_vec(&rule).unwrap();
        let (key, signature) = signed(&encoded);
        assert!(matches!(
            verify_rule(&encoded, &key, &signature, "tenant-a", Stage::Query, 1000),
            Err(HookError::Invalid)
        ));
    }
}

#[test]
fn operator_trust_root_is_required_and_key_id_is_signed() {
    let bytes = bytes(Stage::ResourceWrite, Action::Reject);
    let (key, signature) = signed(&bytes);
    assert!(matches!(
        TrustedKeys::default().verify_rule(
            &bytes,
            &signature,
            "tenant-a",
            "key-1",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Signature)
    ));
    assert!(matches!(
        TrustedKeys::default().verify_rule(
            &bytes,
            &signature,
            "tenant-a",
            &"x".repeat(MAX_KEY_ID_BYTES + 1),
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Invalid)
    ));
    let wrong_id = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-2".into(),
        public_key: key.as_slice().try_into().unwrap(),
    }])
    .unwrap();
    assert!(matches!(
        wrong_id.verify_rule(
            &bytes,
            &signature,
            "tenant-a",
            "key-2",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Invalid)
    ));
    let duplicate = TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        public_key: key.as_slice().try_into().unwrap(),
    };
    assert!(matches!(
        TrustedKeys::from_operator_roots([duplicate.clone(), duplicate]),
        Err(HookError::Invalid)
    ));
}
