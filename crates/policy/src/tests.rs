use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::*;

fn budget() -> EvaluationBudget {
    EvaluationBudget::new(100_000, Instant::now() + Duration::from_secs(5))
}

fn rule(id: &str, effect: &str, names: Option<&[&str]>) -> Value {
    json!({"id":id,"effect":effect,"actions":["knowledge.read"],"selector":{},
        "fields":{"all":names.is_none(),"names":names.unwrap_or(&[])}})
}

fn document(rules: Vec<Value>) -> Value {
    json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":7,"rules":rules})
}

fn snapshot(rules: Vec<Value>) -> PolicySnapshot {
    PolicySnapshot::from_json(&serde_json::to_vec(&document(rules)).unwrap()).unwrap()
}

#[test]
fn published_policy_accepts_trusted_creation_defaults() {
    let mut value = document(vec![]);
    value["create_defaults"] = json!({
        "classification":"internal",
        "source":"tenant-config",
        "labels":{"review":"pending"}
    });
    let policy = PolicySnapshot::from_json(&serde_json::to_vec(&value).unwrap()).unwrap();
    let labels = policy
        .derive_create_labels("agent-a", Some("workspace-a"))
        .unwrap();
    assert_eq!(labels.owner(), "agent-a");
    assert_eq!(labels.workspace(), Some("workspace-a"));
    assert_eq!(labels.classification(), "internal");
    assert_eq!(labels.source(), "tenant-config");
    assert_eq!(
        labels.labels().get("review").map(String::as_str),
        Some("pending")
    );
    assert_eq!(policy.generation(), 7);
    assert_eq!(policy.tenant(), "tenant-a");
    assert_eq!(
        policy.creation_defaults_digest(),
        Some(creation_defaults_digest(
            labels.classification(),
            labels.source(),
            labels.labels(),
        ))
    );
    assert_eq!(
        policy
            .derive_create_labels("agent-a", None)
            .unwrap()
            .workspace(),
        None
    );
}

#[test]
fn creation_defaults_preserve_legacy_digest_and_pin_profile_changes() {
    let old = document(vec![]);
    let legacy = PolicySnapshot::from_json(&serde_json::to_vec(&old).unwrap()).unwrap();
    let mut explicit_null = old.clone();
    explicit_null["create_defaults"] = Value::Null;
    let null = PolicySnapshot::from_json(&serde_json::to_vec(&explicit_null).unwrap()).unwrap();
    assert_eq!(legacy.digest(), null.digest());
    assert_eq!(legacy.creation_defaults_digest(), None);
    let canonical = serde_json::to_value(&legacy.configuration).unwrap();
    assert_eq!(canonical, old);
    assert_eq!(
        legacy.derive_create_labels("agent-a", Some("workspace-a")),
        Err(PolicyError::AccessDenied)
    );

    let mut configured = old;
    configured["create_defaults"] = json!({
        "classification":"internal", "source":"tenant-config", "labels":{}
    });
    let first = PolicySnapshot::from_json(&serde_json::to_vec(&configured).unwrap()).unwrap();
    configured["create_defaults"]["source"] = json!("new-source");
    let second = PolicySnapshot::from_json(&serde_json::to_vec(&configured).unwrap()).unwrap();
    assert_ne!(first.digest(), legacy.digest());
    assert_ne!(first.digest(), second.digest());
    assert_ne!(
        first.creation_defaults_digest(),
        second.creation_defaults_digest()
    );
}

#[test]
fn creation_defaults_reject_untrusted_or_excessive_fields_and_context() {
    let mut value = document(vec![]);
    let valid = json!({"classification":"internal","source":"tenant-config","labels":{}});
    for invalid in [
        json!({"source":"tenant-config"}),
        json!({"classification":"internal"}),
        json!({"classification":"","source":"tenant-config"}),
        json!({"classification":"internal","source":" tenant-config"}),
        json!({"classification":"internal","source":"tenant-config","owner":"attacker"}),
        json!({"classification":"internal","source":"tenant-config","workspace":"forged"}),
        json!({"classification":"internal","source":"tenant-config","labels":{"":"value"}}),
        json!({"classification":"internal","source":"tenant-config","labels":{"key":"x".repeat(257)}}),
        json!({"classification":"internal","source":"tenant-config","labels":
            (0..33).map(|index| (format!("key-{index}"), "value")).collect::<BTreeMap<_,_>>()
        }),
    ] {
        value["create_defaults"] = invalid;
        assert_eq!(
            PolicySnapshot::from_json(&serde_json::to_vec(&value).unwrap()).err(),
            Some(PolicyError::InvalidPolicy)
        );
    }
    value["create_defaults"] = valid;
    let policy = PolicySnapshot::from_json(&serde_json::to_vec(&value).unwrap()).unwrap();
    for (subject, workspace) in [
        ("", None),
        (" agent-a", None),
        ("agent-a", Some("")),
        ("agent-a", Some("forged\nworkspace")),
    ] {
        assert_eq!(
            policy.derive_create_labels(subject, workspace),
            Err(PolicyError::InvalidContext)
        );
    }
}

struct Fixture {
    capabilities: BTreeSet<String>,
    labels: BTreeMap<String, String>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            capabilities: BTreeSet::from(["knowledge.read".to_owned()]),
            labels: BTreeMap::new(),
        }
    }

    fn request(&self) -> RequestContext<'_> {
        RequestContext {
            tenant: "tenant-a",
            subject: "subject-a",
            agent: Some("agent-a"),
            purpose: Some("answer"),
            workspace: Some("workspace-a"),
            action: "knowledge.read",
            capabilities: &self.capabilities,
            policy_generation: 7,
        }
    }

    fn resource(&self) -> ResourceView<'_> {
        ResourceView {
            tenant: "tenant-a",
            id: "object-a",
            kind: ObjectKind::Claim,
            workspace: Some("workspace-a"),
            owner: Some("subject-a"),
            classification: Some("internal"),
            source: Some("source-a"),
            labels: &self.labels,
        }
    }
}

#[test]
fn no_matching_allow_is_denied_and_deny_wins_in_either_input_order() {
    let f = Fixture::new();
    let q = f.request();
    let r = f.resource();
    assert_eq!(
        snapshot(vec![])
            .authorize(&q, &r, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
    let allow = rule("allow", "allow", None);
    let deny = rule("deny", "deny", None);
    for rules in [vec![allow.clone(), deny.clone()], vec![deny, allow]] {
        assert_eq!(
            snapshot(rules)
                .authorize(&q, &r, &mut budget())
                .unwrap_err(),
            PolicyError::AccessDenied
        );
    }
}

#[test]
fn tenant_generation_and_capability_upper_bound_cannot_be_overridden_by_allow() {
    let f = Fixture::new();
    let mut q = f.request();
    let mut r = f.resource();
    let p = snapshot(vec![rule("all", "allow", None)]);
    r.tenant = "tenant-b";
    r.id = "";
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::TenantMismatch
    );
    r = f.resource();
    q.tenant = "tenant-b";
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::TenantMismatch
    );
    q = f.request();
    q.policy_generation = 6;
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::StaleGeneration
    );
    q = f.request();
    q.action = "knowledge.delete";
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::CapabilityDenied
    );
}

#[test]
fn workspace_scope_does_not_allow_cross_workspace_even_with_two_selected_workspaces() {
    let f = Fixture::new();
    let q = f.request();
    let mut r = f.resource();
    let mut allow = rule("all", "allow", None);
    allow["selector"] = json!({"workspaces":["workspace-a","workspace-b"]});
    let p = snapshot(vec![allow]);
    r.workspace = Some("workspace-b");
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::AccessDenied
    );
    r.workspace = None;
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::AccessDenied
    );
}

#[test]
fn every_attribute_selector_requires_its_matching_value() {
    let mut f = Fixture::new();
    f.labels.insert("review".into(), "approved".into());
    let q = f.request();
    let r = f.resource();
    let selectors = json!({"ids":["object-a"],"subjects":["subject-a"],"agents":["agent-a"],"purposes":["answer"],
        "workspaces":["workspace-a"],"kinds":["claim"],"classifications":["internal"],
        "sources":["source-a"],"owners":["subject-a"],"labels":{"review":"approved"}});
    let mut allow = rule("selected", "allow", None);
    allow["selector"] = selectors.clone();
    snapshot(vec![allow.clone()])
        .authorize(&q, &r, &mut budget())
        .unwrap();
    for key in [
        "ids",
        "subjects",
        "agents",
        "purposes",
        "workspaces",
        "classifications",
        "sources",
        "owners",
    ] {
        let mut wrong = allow.clone();
        wrong["selector"][key] = json!(["wrong"]);
        assert_eq!(
            snapshot(vec![wrong])
                .authorize(&q, &r, &mut budget())
                .unwrap_err(),
            PolicyError::AccessDenied,
            "{key}"
        );
    }
    let mut wrong = allow.clone();
    wrong["selector"]["kinds"] = json!(["evidence"]);
    assert_eq!(
        snapshot(vec![wrong])
            .authorize(&q, &r, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
    let mut wrong = allow;
    wrong["selector"]["labels"] = json!({"missing":"approved"});
    assert_eq!(
        snapshot(vec![wrong])
            .authorize(&q, &r, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
}

#[test]
fn missing_optional_attributes_never_match_nonempty_selectors() {
    let f = Fixture::new();
    let mut q = f.request();
    let mut r = f.resource();
    q.agent = None;
    q.purpose = None;
    q.workspace = None;
    r.workspace = None;
    r.owner = None;
    r.classification = None;
    r.source = None;
    for key in [
        "agents",
        "purposes",
        "workspaces",
        "classifications",
        "sources",
        "owners",
    ] {
        let mut allow = rule("selected", "allow", None);
        allow["selector"][key] = json!(["required"]);
        assert_eq!(
            snapshot(vec![allow])
                .authorize(&q, &r, &mut budget())
                .unwrap_err(),
            PolicyError::AccessDenied,
            "{key}"
        );
    }
}

#[test]
fn field_denial_overrides_allow_all_without_denying_permitted_fields_or_row() {
    let f = Fixture::new();
    let q = f.request();
    let r = f.resource();
    let p = snapshot(vec![
        rule("all", "allow", None),
        rule("hide", "deny", Some(&["secret"])),
    ]);
    let mut b = budget();
    let grant = p.authorize(&q, &r, &mut b).unwrap();
    grant.authorize_field("title", &mut b).unwrap();
    assert_eq!(
        grant.authorize_field("secret", &mut b),
        Err(PolicyError::AccessDenied)
    );
    assert_eq!(
        grant.authorize_entire_object(&mut b),
        Err(PolicyError::AccessDenied)
    );
    assert_eq!(grant.policy_generation(), 7);
    assert_eq!(grant.policy_digest(), p.digest());
}

#[test]
fn partial_field_allow_does_not_grant_unlisted_fields_or_entire_object() {
    let f = Fixture::new();
    let q = f.request();
    let r = f.resource();
    let p = snapshot(vec![
        rule("title", "allow", Some(&["title"])),
        rule("body", "allow", Some(&["body"])),
    ]);
    let mut b = budget();
    let g = p.authorize(&q, &r, &mut b).unwrap();
    g.authorize_field("title", &mut b).unwrap();
    g.authorize_field("body", &mut b).unwrap();
    assert_eq!(
        g.authorize_field("secret", &mut b),
        Err(PolicyError::AccessDenied)
    );
    assert_eq!(
        g.authorize_entire_object(&mut b),
        Err(PolicyError::AccessDenied)
    );
    let p = snapshot(vec![rule("all", "allow", None)]);
    p.authorize(&q, &r, &mut b)
        .unwrap()
        .authorize_entire_object(&mut b)
        .unwrap();
}

#[test]
fn budgets_are_shared_exact_and_exhaustion_never_returns_partial_allow() {
    let f = Fixture::new();
    let q = f.request();
    let r = f.resource();
    let p = snapshot(vec![rule("a", "allow", None), rule("z", "allow", None)]);
    let mut count = budget();
    p.authorize(&q, &r, &mut count).unwrap();
    let used = 100_000 - count.remaining_steps();
    let deadline = Instant::now() + Duration::from_secs(5);
    p.authorize(&q, &r, &mut EvaluationBudget::new(used, deadline))
        .unwrap();
    let mut short = EvaluationBudget::new(used - 1, deadline);
    assert_eq!(
        p.authorize(&q, &r, &mut short).unwrap_err(),
        PolicyError::WorkBudgetExceeded
    );
    assert_eq!(short.remaining_steps(), 0);
    let mut exact = EvaluationBudget::new(used, deadline);
    let g = p.authorize(&q, &r, &mut exact).unwrap();
    assert_eq!(
        g.authorize_field("title", &mut exact),
        Err(PolicyError::WorkBudgetExceeded)
    );
}

#[test]
fn prepared_object_authorization_matches_legacy_row_field_and_entire_truth_tables() {
    let fixture = Fixture::new();
    let request = fixture.request();
    let resource = fixture.resource();
    let policies = [
        vec![rule("all", "allow", None)],
        vec![
            rule("all", "allow", None),
            rule("secret", "deny", Some(&["secret"])),
        ],
        vec![
            rule("title", "allow", Some(&["title"])),
            rule("body", "allow", Some(&["body"])),
        ],
        vec![
            rule("title", "allow", Some(&["title"])),
            rule("all", "deny", None),
        ],
    ];
    let field_sets: [&[&str]; 5] = [
        &[],
        &["title"],
        &["secret"],
        &["body", "title"],
        &["body", "secret", "title"],
    ];
    for rules in policies {
        let policy = snapshot(rules);
        for fields in field_sets {
            let mut legacy_budget = budget();
            let legacy = policy
                .authorize(&request, &resource, &mut legacy_budget)
                .and_then(|grant| {
                    for field in fields {
                        grant.authorize_field(field, &mut legacy_budget)?;
                    }
                    Ok(())
                });
            let mut prepared_budget = budget();
            let prepared = policy
                .prepare_object_authorization(&request, &mut prepared_budget)
                .and_then(|prepared| {
                    prepared.authorize_fields(&resource, fields, &mut prepared_budget)
                });
            assert_eq!(prepared, legacy, "fields={fields:?}");
        }

        let mut legacy_budget = budget();
        let legacy = policy
            .authorize(&request, &resource, &mut legacy_budget)
            .and_then(|grant| grant.authorize_entire_object(&mut legacy_budget));
        let mut prepared_budget = budget();
        let prepared = policy
            .prepare_object_authorization(&request, &mut prepared_budget)
            .and_then(|prepared| prepared.authorize_entire_object(&resource, &mut prepared_budget));
        assert_eq!(prepared, legacy);
    }
}

#[test]
fn prepared_object_authorization_has_exact_shared_work_and_deadline_bounds() {
    let fixture = Fixture::new();
    let request = fixture.request();
    let resource = fixture.resource();
    let policy = snapshot(vec![rule("all", "allow", None)]);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut measured = EvaluationBudget::new(100_000, deadline);
    policy
        .prepare_object_authorization(&request, &mut measured)
        .unwrap()
        .authorize_entire_object(&resource, &mut measured)
        .unwrap();
    let used = 100_000 - measured.remaining_steps();
    let mut exact = EvaluationBudget::new(used, deadline);
    policy
        .prepare_object_authorization(&request, &mut exact)
        .unwrap()
        .authorize_entire_object(&resource, &mut exact)
        .unwrap();
    assert_eq!(exact.remaining_steps(), 0);
    let mut short = EvaluationBudget::new(used - 1, deadline);
    let prepared = policy
        .prepare_object_authorization(&request, &mut short)
        .unwrap();
    assert_eq!(
        prepared.authorize_entire_object(&resource, &mut short),
        Err(PolicyError::WorkBudgetExceeded)
    );
    assert_eq!(short.remaining_steps(), 0);
    assert_eq!(
        policy
            .prepare_object_authorization(
                &request,
                &mut EvaluationBudget::new(100_000, Instant::now()),
            )
            .unwrap_err(),
        PolicyError::DeadlineExceeded
    );
}

#[test]
fn prepared_fixture_shaped_maximum_batch_fits_default_policy_work() {
    let capabilities = BTreeSet::from([
        "audit.read".to_owned(),
        "metrics.read".to_owned(),
        "query.execute".to_owned(),
        "resource.read".to_owned(),
    ]);
    let labels = BTreeMap::new();
    let request = RequestContext {
        tenant: "tenant-a",
        subject: "reader",
        agent: None,
        purpose: Some("research"),
        workspace: Some("space-a"),
        action: "resource.read",
        capabilities: &capabilities,
        policy_generation: 7,
    };
    let mut manage = rule("manage", "allow", None);
    manage["actions"] = json!([
        "security.labels.manage",
        "security.labels.read",
        "security.policy.manage"
    ]);
    manage["selector"] = json!({"subjects":["admin"]});
    let mut read = rule("read", "allow", None);
    read["actions"] = json!(["resource.read"]);
    read["selector"] = json!({
        "subjects":["reader"],
        "workspaces":["space-a"],
        "purposes":["research"],
        "classifications":["internal"],
        "sources":["fixture"]
    });
    let policy = snapshot(vec![manage, read]);
    let mut work = EvaluationBudget::new(65_536, Instant::now() + Duration::from_secs(30));
    let prepared = policy
        .prepare_object_authorization(&request, &mut work)
        .unwrap();
    let fields = ["attr.small", "id"];
    for index in 0..4096 {
        let id = format!("resource-{index:04}");
        let resource = ResourceView {
            tenant: "tenant-a",
            id: &id,
            kind: ObjectKind::Resource,
            workspace: Some("space-a"),
            owner: Some("reader"),
            classification: Some("internal"),
            source: Some("fixture"),
            labels: &labels,
        };
        prepared
            .authorize_fields(&resource, &fields, &mut work)
            .unwrap();
    }
    assert!(work.remaining_steps() > 0);
}

#[test]
fn prepared_maximum_rule_policy_exhausts_work_without_partial_allow() {
    let fixture = Fixture::new();
    let request = fixture.request();
    let resource = fixture.resource();
    let rules = (0..MAXIMUM_RULES)
        .map(|index| rule(&format!("allow-{index:03}"), "allow", None))
        .collect();
    let policy = snapshot(rules);
    let mut work = EvaluationBudget::new(65_536, Instant::now() + Duration::from_secs(30));
    let prepared = policy
        .prepare_object_authorization(&request, &mut work)
        .unwrap();
    let mut completed = 0;
    loop {
        match prepared.authorize_entire_object(&resource, &mut work) {
            Ok(()) => completed += 1,
            Err(PolicyError::WorkBudgetExceeded) => break,
            Err(error) => panic!("unexpected prepared evaluation error: {error}"),
        }
    }
    assert!(completed > 0);
    assert!(completed < 4096);
    assert_eq!(work.remaining_steps(), 0);
}

#[test]
fn expired_absolute_deadline_rejects_row_and_existing_field_grants() {
    let f = Fixture::new();
    let q = f.request();
    let r = f.resource();
    let p = snapshot(vec![rule("all", "allow", None)]);
    let expired = Instant::now();
    assert_eq!(
        p.authorize(&q, &r, &mut EvaluationBudget::new(100_000, expired))
            .unwrap_err(),
        PolicyError::DeadlineExceeded
    );
    let g = p.authorize(&q, &r, &mut budget()).unwrap();
    assert_eq!(
        g.authorize_field("title", &mut EvaluationBudget::new(100_000, expired)),
        Err(PolicyError::DeadlineExceeded)
    );
}

#[test]
fn canonical_digest_ignores_rule_and_set_order_but_binds_generation_and_selectors() {
    let a = rule("a", "allow", Some(&["title", "body"]));
    let b = rule("b", "deny", Some(&["secret"]));
    let p = snapshot(vec![a.clone(), b.clone()]);
    let mut reordered = a.clone();
    reordered["fields"]["names"] = json!(["body", "title"]);
    assert_eq!(p.digest(), snapshot(vec![b, reordered]).digest());
    let mut doc = document(vec![a]);
    doc["generation"] = json!(8);
    assert_ne!(
        p.digest(),
        PolicySnapshot::from_json(&serde_json::to_vec(&doc).unwrap())
            .unwrap()
            .digest()
    );
    doc["generation"] = json!(7);
    doc["rules"][0]["selector"]["subjects"] = json!(["other"]);
    assert_ne!(
        snapshot(vec![rule("a", "allow", Some(&["body", "title"]))]).digest(),
        PolicySnapshot::from_json(&serde_json::to_vec(&doc).unwrap())
            .unwrap()
            .digest()
    );
}

#[test]
fn invalid_configuration_variants_are_closed_and_bounded() {
    let base = document(vec![rule("all", "allow", None)]);
    let mut variants = Vec::new();
    for (key, value) in [
        ("generation", json!(0)),
        ("tenant", json!("")),
        ("format", json!("unknown")),
        ("extra", json!(true)),
    ] {
        let mut v = base.clone();
        v[key] = value;
        variants.push(v);
    }
    for (key, value) in [
        ("actions", json!([])),
        ("actions", json!(["bad action"])),
        ("effect", json!("permit")),
        ("id", json!(" padded")),
        ("extra", json!(true)),
        ("fields", json!({"all":false,"names":[]})),
        ("fields", json!({"all":true,"names":["title"]})),
    ] {
        let mut v = base.clone();
        v["rules"][0][key] = value;
        variants.push(v);
    }
    let mut v = base.clone();
    v["rules"][0]["selector"]["unknown"] = json!([]);
    variants.push(v);
    let mut v = base.clone();
    v["rules"][0]["selector"]["subjects"] = json!(vec!["a".repeat(257)]);
    variants.push(v);
    let mut v = base.clone();
    v["rules"][0]["selector"]["sources"] =
        json!((0..65).map(|i| format!("s{i}")).collect::<Vec<_>>());
    variants.push(v);
    let mut v = base.clone();
    let duplicate_rule = v["rules"][0].clone();
    v["rules"].as_array_mut().unwrap().push(duplicate_rule);
    variants.push(v);
    let mut v = base.clone();
    v["rules"] = json!(
        (0..257)
            .map(|i| rule(&format!("r{i}"), "allow", None))
            .collect::<Vec<_>>()
    );
    variants.push(v);
    for v in variants {
        assert_eq!(
            PolicySnapshot::from_json(&serde_json::to_vec(&v).unwrap()).unwrap_err(),
            PolicyError::InvalidPolicy
        );
    }
    assert_eq!(
        PolicySnapshot::from_json(&vec![b' '; MAXIMUM_POLICY_BYTES + 1]).unwrap_err(),
        PolicyError::InvalidPolicy
    );
    let duplicate = serde_json::to_string(&base).unwrap().replacen(
        "\"generation\":7",
        "\"generation\":7,\"generation\":8",
        1,
    );
    assert_eq!(
        PolicySnapshot::from_json(duplicate.as_bytes()).unwrap_err(),
        PolicyError::InvalidPolicy
    );
}

#[test]
fn excessive_or_invalid_request_metadata_is_rejected_and_debug_is_redacted() {
    let mut f = Fixture::new();
    f.labels.insert("bad".into(), "\n".into());
    let q = f.request();
    let r = f.resource();
    let p = snapshot(vec![rule("secret-policy", "allow", None)]);
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::InvalidContext
    );
    for text in [
        format!("{p:?}"),
        format!("{q:?}"),
        format!("{r:?}"),
        format!("{}", PolicyError::AccessDenied),
    ] {
        assert!(
            !text.contains("secret-policy")
                && !text.contains("subject-a")
                && !text.contains("object-a")
        );
    }
    let f = Fixture::new();
    let mut q = f.request();
    let r = f.resource();
    q.purpose = Some("");
    assert_eq!(
        p.authorize(&q, &r, &mut budget()).unwrap_err(),
        PolicyError::InvalidContext
    );
}

#[test]
fn relation_allow_cannot_bypass_either_endpoint_or_tenant() {
    let f = Fixture::new();
    let q = f.request();
    let mut object = f.resource();
    object.id = "relation-a";
    object.kind = ObjectKind::Relationship;
    let mut relation = RelationshipView {
        object,
        relationship_type: "related",
        direction: RelationshipDirection::Outgoing,
        traversal_from: (ObjectKind::Claim, "object-a"),
        source: (ObjectKind::Claim, "object-a"),
        target: (ObjectKind::Claim, "object-b"),
    };
    let source = f.resource();
    let mut target = f.resource();
    target.id = "object-b";
    let mut allow = rule("relation-only", "allow", None);
    allow["selector"]["kinds"] = json!(["relationship"]);
    let p = snapshot(vec![allow]);
    assert_eq!(
        p.authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
    let mut deny = rule("hidden-endpoint", "deny", None);
    deny["selector"]["ids"] = json!(["object-b"]);
    let p = snapshot(vec![rule("all", "allow", None), deny]);
    assert_eq!(
        p.authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
    let p = snapshot(vec![rule("all", "allow", None)]);
    let g = p
        .authorize_relationship(&q, &relation, &source, &target, &mut budget())
        .unwrap();
    assert_eq!(g.policy_generation(), 7);
    g.authorize_field("predicate", &mut budget()).unwrap();
    target.id = "wrong-endpoint";
    assert_eq!(
        p.authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::InvalidContext
    );
    target.id = "object-b";
    target.tenant = "tenant-b";
    assert_eq!(
        p.authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::TenantMismatch
    );
    relation.object.kind = ObjectKind::Claim;
    assert_eq!(
        p.authorize_relationship(&q, &relation, &source, &source, &mut budget())
            .unwrap_err(),
        PolicyError::InvalidContext
    );
}

#[test]
fn relationship_type_direction_and_field_grants_share_one_scope() {
    let f = Fixture::new();
    let q = f.request();
    let mut object = f.resource();
    object.id = "relation-a";
    object.kind = ObjectKind::Relationship;
    let mut relation = RelationshipView {
        object,
        relationship_type: "subject",
        direction: RelationshipDirection::Outgoing,
        traversal_from: (ObjectKind::Claim, "object-a"),
        source: (ObjectKind::Claim, "object-a"),
        target: (ObjectKind::Claim, "object-b"),
    };
    let source = f.resource();
    let mut target = f.resource();
    target.id = "object-b";
    let mut endpoint_allow = rule("endpoints", "allow", None);
    endpoint_allow["selector"]["kinds"] = json!(["claim"]);
    let mut relation_allow = rule("subject-outgoing", "allow", Some(&["predicate"]));
    relation_allow["selector"]["kinds"] = json!(["relationship"]);
    relation_allow["selector"]["relationship_types"] = json!(["subject"]);
    relation_allow["selector"]["relationship_directions"] = json!(["outgoing"]);
    let policy = snapshot(vec![endpoint_allow.clone(), relation_allow.clone()]);

    assert_eq!(
        policy
            .authorize(&q, &relation.object, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
    let grant = policy
        .authorize_relationship(&q, &relation, &source, &target, &mut budget())
        .unwrap();
    grant.authorize_field("predicate", &mut budget()).unwrap();
    assert_eq!(
        grant.authorize_field("secret", &mut budget()),
        Err(PolicyError::AccessDenied)
    );
    let mut field_deny = rule("deny-subject-predicate", "deny", Some(&["predicate"]));
    field_deny["selector"]["kinds"] = json!(["relationship"]);
    field_deny["selector"]["relationship_types"] = json!(["subject"]);
    field_deny["selector"]["relationship_directions"] = json!(["outgoing"]);
    for rules in [
        vec![
            endpoint_allow.clone(),
            relation_allow.clone(),
            field_deny.clone(),
        ],
        vec![field_deny, relation_allow, endpoint_allow],
    ] {
        let denied = snapshot(rules);
        let grant = denied
            .authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap();
        assert_eq!(
            grant.authorize_field("predicate", &mut budget()),
            Err(PolicyError::AccessDenied)
        );
    }

    relation.relationship_type = "object";
    assert_eq!(
        policy
            .authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
    relation.relationship_type = "subject";
    relation.direction = RelationshipDirection::Incoming;
    assert_eq!(
        policy
            .authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::InvalidContext
    );
    relation.traversal_from = relation.target;
    assert_eq!(
        policy
            .authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::AccessDenied
    );
    relation.relationship_type = "bad\nkind";
    assert_eq!(
        policy
            .authorize_relationship(&q, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        PolicyError::InvalidContext
    );
}

#[test]
fn relationship_selectors_preserve_old_digest_and_reject_invalid_scope() {
    let old = snapshot(vec![rule("all", "allow", None)]);
    let digest = old
        .digest()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        digest,
        "fa12cd128a2b11e635c859eae46836ece9536554c2aed12b857d2f1c53053a87"
    );
    let mut explicit_empty = rule("all", "allow", None);
    explicit_empty["selector"]["relationship_types"] = json!([]);
    explicit_empty["selector"]["relationship_directions"] = json!([]);
    assert_eq!(old.digest(), snapshot(vec![explicit_empty]).digest());

    let mut scoped = rule("typed", "allow", None);
    scoped["selector"]["relationship_types"] = json!(["subject"]);
    scoped["selector"]["relationship_directions"] = json!(["outgoing"]);
    let subject = snapshot(vec![scoped.clone()]);
    scoped["selector"]["relationship_types"] = json!(["object"]);
    assert_ne!(subject.digest(), snapshot(vec![scoped.clone()]).digest());
    scoped["selector"]["kinds"] = json!(["claim"]);
    assert_eq!(
        PolicySnapshot::from_json(&serde_json::to_vec(&document(vec![scoped])).unwrap())
            .unwrap_err(),
        PolicyError::InvalidPolicy
    );
}

#[test]
fn maximum_rule_count_is_supported_without_loosening_input_boundaries() {
    let f = Fixture::new();
    let q = f.request();
    let r = f.resource();
    let rules = (0..MAXIMUM_RULES)
        .map(|i| rule(&format!("r{i:03}"), "allow", None))
        .collect();
    snapshot(rules).authorize(&q, &r, &mut budget()).unwrap();
    let mut f = Fixture::new();
    for i in 0..33 {
        f.labels.insert(format!("key{i}"), "value".into());
    }
    let q = f.request();
    let r = f.resource();
    assert_eq!(
        snapshot(vec![rule("all", "allow", None)])
            .authorize(&q, &r, &mut budget())
            .unwrap_err(),
        PolicyError::InvalidContext
    );
}

#[test]
fn field_permission_truth_table_covers_all_sixty_four_allow_deny_combinations() {
    let f = Fixture::new();
    let q = f.request();
    let r = f.resource();
    for mask in 0_u32..64 {
        let has = |bit: u32| (mask & (1_u32 << bit)) != 0_u32;
        let mut rules = Vec::new();
        for (bit, id, effect, fields) in [
            (0, "allow-title", "allow", Some(&["title"][..])),
            (1, "allow-secret", "allow", Some(&["secret"][..])),
            (2, "deny-title", "deny", Some(&["title"][..])),
            (3, "deny-secret", "deny", Some(&["secret"][..])),
            (4, "allow-all", "allow", None),
            (5, "deny-all", "deny", None),
        ] {
            if has(bit) {
                rules.push(rule(id, effect, fields));
            }
        }
        let p = snapshot(rules);
        let row = p.authorize(&q, &r, &mut budget());
        let visible = !has(5) && (has(0) || has(1) || has(4));
        assert_eq!(row.is_ok(), visible, "row mask={mask}");
        if let Ok(grant) = row {
            assert_eq!(
                grant.authorize_field("title", &mut budget()).is_ok(),
                (has(0) || has(4)) && !has(2),
                "title mask={mask}"
            );
            assert_eq!(
                grant.authorize_field("secret", &mut budget()).is_ok(),
                (has(1) || has(4)) && !has(3),
                "secret mask={mask}"
            );
            assert_eq!(
                grant.authorize_field("unlisted", &mut budget()).is_ok(),
                has(4),
                "unlisted mask={mask}"
            );
            assert_eq!(
                grant.authorize_entire_object(&mut budget()).is_ok(),
                has(4) && !has(2) && !has(3),
                "entire mask={mask}"
            );
        }
    }
}

#[test]
fn documented_policy_example_allows_only_its_reviewed_claim_fields() {
    let example = include_bytes!("../testdata/reviewed-claims.json");
    let p = PolicySnapshot::from_json(example).unwrap();
    let mut f = Fixture::new();
    f.labels.insert("review".into(), "approved".into());
    let q = f.request();
    let r = f.resource();
    let g = p.authorize(&q, &r, &mut budget()).unwrap();
    g.authorize_field("title", &mut budget()).unwrap();
    g.authorize_field("body", &mut budget()).unwrap();
    assert_eq!(
        g.authorize_field("secret", &mut budget()),
        Err(PolicyError::AccessDenied)
    );
    assert_eq!(
        g.authorize_entire_object(&mut budget()),
        Err(PolicyError::AccessDenied)
    );
}
