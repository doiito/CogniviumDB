use super::*;

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

fn target<'a>(plan: &'a QueryAuthorizationPlan, alias: &str) -> &'a QueryAuthorizationTarget {
    plan.targets()
        .iter()
        .find(|target| target.alias() == alias)
        .unwrap()
}

#[test]
fn authorization_manifest_unions_predicate_projection_sort_and_stable_identity() {
    let (query, _) = compile(
        "MATCH (r:Resource) WHERE r.attr.rank > 1 RETURN r.attr.name, r.id ORDER BY r.id LIMIT 5",
        &BTreeMap::new(),
        7,
        0,
        10,
    )
    .unwrap();
    let plan = query.authorization_plan().unwrap();
    assert_eq!(plan.profile(), QUERY_AUTHORIZATION_PROFILE);
    assert_eq!(plan.targets().len(), 1);
    assert_eq!(target(&plan, "r").entity(), EntityKind::Resource);
    assert!(!target(&plan, "r").requires_entire_object());
    assert_eq!(
        target(&plan, "r").fields(),
        strings(&["attr.name", "attr.rank", "id"])
    );
    assert!(plan.relationship().is_none());

    let (equivalent, _) = compile(
        "match (r:Resource) where r.attr.rank > 1 return r.attr.name, r.id order by r.id limit 5",
        &BTreeMap::new(),
        7,
        0,
        10,
    )
    .unwrap();
    assert_eq!(
        plan.digest(),
        equivalent.authorization_plan().unwrap().digest()
    );
}

#[test]
fn authorization_manifest_distinguishes_row_only_count_and_entire_object() {
    let (count, _) = compile(
        "MATCH (c:Claim) RETURN COUNT(*) LIMIT 1",
        &BTreeMap::new(),
        7,
        0,
        10,
    )
    .unwrap();
    let count = count.authorization_plan().unwrap();
    assert!(!target(&count, "c").requires_entire_object());
    assert!(target(&count, "c").fields().is_empty());

    let (entity, _) = compile(
        "MATCH (c:Claim) WHERE c.status = 'verified' RETURN c LIMIT 5",
        &BTreeMap::new(),
        7,
        0,
        10,
    )
    .unwrap();
    let entity = entity.authorization_plan().unwrap();
    assert!(target(&entity, "c").requires_entire_object());
    assert_eq!(target(&entity, "c").fields(), strings(&["id", "status"]));
    assert_ne!(count.digest(), entity.digest());
}

#[test]
fn claim_confidence_projection_and_numeric_predicate_enter_authorization_manifest() {
    let parameters = BTreeMap::from([("minimum".to_owned(), serde_json::json!(0.8))]);
    let (query, _) = compile(
        "MATCH (c:Claim) WHERE c.confidence >= $minimum RETURN c.id, c.confidence LIMIT 5",
        &parameters,
        7,
        1,
        10,
    )
    .unwrap();
    assert_eq!(query.projections, strings(&["id", "confidence"]));
    let manifest = query.authorization_plan().unwrap();
    assert_eq!(
        target(&manifest, "c").fields(),
        strings(&["confidence", "id"])
    );
    assert!(!target(&manifest, "c").requires_entire_object());

    let invalid = BTreeMap::from([("minimum".to_owned(), serde_json::json!("0.8"))]);
    assert!(matches!(
        compile(
            "MATCH (c:Claim) WHERE c.confidence >= $minimum RETURN c.id LIMIT 5",
            &invalid,
            7,
            1,
            10,
        ),
        Err(error) if error.code == "PARAMETER_TYPE"
    ));
}

#[test]
fn authorization_manifest_adds_authoritative_fields_for_every_derived_edge() {
    let cases = [
        (
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1",
            RelationshipKind::Subject,
            "r",
            EntityKind::Resource,
            strings(&["subject"]),
            strings(&["canonical_id", "id"]),
        ),
        (
            "MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1",
            RelationshipKind::Object,
            "r",
            EntityKind::Resource,
            strings(&["object"]),
            strings(&["canonical_id", "id"]),
        ),
        (
            "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN COUNT(*) LIMIT 1",
            RelationshipKind::EvidencedBy,
            "e",
            EntityKind::Evidence,
            strings(&["evidence_ids"]),
            strings(&["id"]),
        ),
        (
            "MATCH (c:Claim)-[:RELATED*1..3]->(n:Claim) RETURN COUNT(*) LIMIT 1",
            RelationshipKind::Related,
            "n",
            EntityKind::Claim,
            strings(&["object", "subject"]),
            strings(&["object", "subject"]),
        ),
    ];
    for (text, kind, right_alias, right_entity, left_fields, right_fields) in cases {
        let (query, _) = compile(text, &BTreeMap::new(), 7, 0, 10).unwrap();
        let plan = query.authorization_plan().unwrap();
        assert_eq!(target(&plan, "c").fields(), left_fields, "{text}");
        assert_eq!(target(&plan, right_alias).entity(), right_entity, "{text}");
        assert_eq!(target(&plan, right_alias).fields(), right_fields, "{text}");
        let relationship = plan.relationship().unwrap();
        assert_eq!(relationship.kind(), kind, "{text}");
        assert_eq!(
            relationship.direction(),
            QueryRelationshipDirection::Outgoing,
            "{text}"
        );
        assert_eq!(relationship.source_alias(), "c", "{text}");
        assert_eq!(relationship.target_alias(), right_alias, "{text}");
    }
}

#[test]
fn authorization_manifest_rejects_tampering_and_more_than_sixty_four_fields() {
    let (mut query, _) = compile(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 5",
        &BTreeMap::new(),
        7,
        0,
        10,
    )
    .unwrap();
    query.relationship.as_mut().unwrap().alias = query.primary_alias.clone();
    assert!(query.authorization_plan().is_err());

    let (mut wrong_entity, _) = compile(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 5",
        &BTreeMap::new(),
        7,
        0,
        10,
    )
    .unwrap();
    wrong_entity.relationship.as_mut().unwrap().entity = EntityKind::Evidence;
    assert!(wrong_entity.authorization_plan().is_err());

    let (mut widened_execution, _) = compile(
        "MATCH (c:Claim) RETURN c.id LIMIT 5",
        &BTreeMap::new(),
        7,
        0,
        10,
    )
    .unwrap();
    widened_execution
        .projections
        .push("unsupported_claim_field".into());
    assert!(widened_execution.authorization_plan().is_err());

    let projections = (0..MAX_QUERY_AUTHORIZATION_FIELDS)
        .map(|index| format!("r.attr.f{index:02}"))
        .collect::<Vec<_>>()
        .join(", ");
    let excessive = format!("MATCH (r:Resource) RETURN {projections} LIMIT 5");
    assert!(compile(&excessive, &BTreeMap::new(), 7, 0, 100).is_err());
}

#[test]
fn authorization_manifest_digest_binds_edge_kind_aliases_and_observed_fields() {
    let compile_plan = |text| {
        compile(text, &BTreeMap::new(), 7, 0, 10)
            .unwrap()
            .0
            .authorization_plan()
            .unwrap()
    };
    let subject =
        compile_plan("MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 5");
    let object = compile_plan("MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 5");
    let renamed = compile_plan(
        "MATCH (claim:Claim)-[:SUBJECT]->(resource:Resource) RETURN claim.id, resource.id LIMIT 5",
    );
    let observed = compile_plan(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.status = 'verified' RETURN c.id, r.id LIMIT 5",
    );
    assert_ne!(subject.digest(), object.digest());
    assert_ne!(subject.digest(), renamed.digest());
    assert_ne!(subject.digest(), observed.digest());
}
