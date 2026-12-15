use super::*;

fn principal() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "operator",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: Some("adapter"),
            purpose: Some("management"),
            workspace: None,
        },
    )
    .unwrap()
}
fn authority() -> ObjectSecurityAnchorAuthority {
    ObjectSecurityAnchorAuthority::trusted_host("control-a").unwrap()
}

#[test]
fn binding_plan_parent_exact_one_short_and_invalid_requests_do_not_leak_owner() {
    let parent = SharedMemoryBudget::new(OWNED_BYTES);
    let prepared =
        prepare_anchor_binding(&parent, &principal(), &authority(), "bind", 30_000).unwrap();
    assert_eq!(parent.usage().used, OWNED_BYTES);
    drop(prepared);
    assert_eq!(parent.usage().used, 0);
    let short = SharedMemoryBudget::new(OWNED_BYTES - 1);
    assert!(
        matches!(prepare_anchor_binding(&short, &principal(), &authority(), "bind", 30_000), Err(Error::Backpressure { code, .. }) if code == "OBJECT_SECURITY_ANCHOR_MEMORY")
    );
    assert_eq!(short.usage().used, 0);
    for millis in [0, 30_001] {
        assert!(
            prepare_anchor_binding(&parent, &principal(), &authority(), "bind", millis).is_err()
        );
    }
    assert!(
        prepare_anchor_binding(
            &parent,
            &principal(),
            &authority(),
            &"x".repeat(513),
            30_000
        )
        .is_err()
    );
    let mut scoped = principal();
    scoped.workspace = Some("restricted".into());
    assert!(matches!(
        prepare_anchor_binding(&parent, &scoped, &authority(), "bind", 30_000),
        Err(Error::Forbidden)
    ));
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn binding_plan_keeps_original_deadline_and_rejects_substituted_principal_fields() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let request = ObjectPolicyPublishRequest {
        document: serde_json::json!({
            "format":"cognivium.object-policy.v1", "tenant":"tenant-a", "generation":1,
            "rules":[{"id":"manage", "effect":"allow", "actions":[MANAGE_ACTION],
                "selector":{"subjects":["operator"],"kinds":["security_policy"]},
                "fields":{"all":true,"names":[]}}]
        })
        .to_string(),
        expected_generation: None,
        deadline_ms: 30_000,
    };
    db.publish_object_policy(&principal(), "policy", &request)
        .unwrap();
    let current = db
        .load_current_object_policy("tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap()
        .unwrap();
    let parent = db.resource_governor.retained_memory();
    let before = parent.usage().used;
    let mut expired =
        prepare_anchor_binding(parent, &principal(), &authority(), "bind", 30_000).unwrap();
    expired.deadline = Deadline::after(Duration::ZERO);
    assert!(matches!(
        expired.authorize_and_plan(&principal(), &current),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(parent.usage().used, before);
    for field in 0..7 {
        let prepared =
            prepare_anchor_binding(parent, &principal(), &authority(), "bind", 30_000).unwrap();
        let mut other = principal();
        match field {
            0 => other.tenant = "tenant-b".into(),
            1 => other.subject = "outsider".into(),
            2 => other.identity_generation += 1,
            3 => other.context_digest = Digest::from_blake3_bytes([0x52; 32]),
            4 => other.agent = None,
            5 => other.purpose = None,
            6 => other.workspace = Some("restricted".into()),
            _ => unreachable!(),
        }
        assert!(matches!(
            prepared.authorize_and_plan(&other, &current),
            Err(Error::Forbidden)
        ));
        assert_eq!(parent.usage().used, before);
    }
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
}
