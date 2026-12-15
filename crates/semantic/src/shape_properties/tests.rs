use super::*;
use cognivium_common::SharedMemoryBudget;
use serde_json::json;

fn shapes(properties: Value, closed: bool, ignored: Value) -> CompiledShapeSet {
    compile_shapes_for_profile(
        &json!({"shapes":[{"shape_id":"s","target":"observation","closed":closed,
        "ignored_properties":ignored,"properties":properties}]}),
        SemanticLimits::default(),
        ShapeProfile::RdfProperties,
    )
    .unwrap()
}

fn report(shapes: &CompiledShapeSet, node: &Value) -> ValidationReport {
    validate_semantic_node(
        shapes,
        ShapeTarget::Observation,
        node,
        SemanticLimits::default(),
        Deadline::unbounded(),
    )
    .unwrap()
}

#[test]
fn rdf_predicate_view_closes_subjects_and_recognizes_type_constraints() {
    let node = json!({"@id":"urn:s","@type":["urn:Person"],"urn:p":[{"@value":"abc"}]});
    let shape = shapes(
        json!([{"path":"urn:p","min_count":1,"datatype":"string"},
        {"path":RDF_TYPE,"min_count":1,"max_count":1,"datatype":"iri","node_kind":"iri",
        "in":[{"@id":"urn:Person"}],"has_value":{"@id":"urn:Person"}}]),
        true,
        json!([]),
    );
    let actual = report(&shape, &node);
    assert!(actual.conforms, "{actual:?}");
    assert_eq!(actual.checked_values, 2);
    let ignored = shapes(json!([{"path":"urn:p"}]), true, json!([RDF_TYPE]));
    assert!(report(&ignored, &node).conforms);
    let denied_type = shapes(json!([{"path":"urn:p"}]), true, json!([]));
    let denied = report(&denied_type, &node);
    assert_eq!(denied.violations[0].path, RDF_TYPE);
    let mut extra = node;
    extra["urn:q"] = json!([{"@value":"unexpected"}]);
    assert!(!report(&shape, &extra).conforms);
}

#[test]
fn explicit_and_keyword_type_values_merge_as_iri_sets() {
    let node = json!({"@type":["urn:Person","urn:Person"],
    (RDF_TYPE):[{"@id":"urn:Person"},{"@id":"urn:Agent"},{"@id":"urn:Agent"}]});
    let shape = shapes(
        json!([{"path":RDF_TYPE,"min_count":2,"max_count":2,"node_kind":"iri",
        "in":[{"@id":"urn:Person"},{"@id":"urn:Agent"}],"has_value":{"@id":"urn:Agent"}}]),
        true,
        json!([]),
    );
    let actual = report(&shape, &node);
    assert!(actual.conforms, "{actual:?}");
    assert_eq!(actual.checked_values, 2);
    for constraint in [
        json!({"path":RDF_TYPE,"max_count":1}),
        json!({"path":RDF_TYPE,"datatype":"string"}),
        json!({"path":RDF_TYPE,"in":["urn:Person","urn:Agent"]}),
        json!({"path":RDF_TYPE,"has_value":"urn:Person"}),
    ] {
        assert!(!report(&shapes(json!([constraint]), false, json!([])), &node).conforms);
    }
}

#[test]
fn rdf_set_identity_keeps_literal_metadata_and_first_occurrence_borrows() {
    let node = json!({"urn:p":[
        {"@value":"x"},
        {"@value":"x","@type":"http://www.w3.org/2001/XMLSchema#string"},
        {"@value":"x","@language":"ZH"},
        {"@value":"x","@language":"zh"},
        {"@value":"x","@language":"zh","@direction":"ltr"},
        {"@value":"x","@language":"ZH","@direction":"ltr"},
        {"@value":"x","@language":"zh","@direction":"rtl"},
        {"@id":"urn:x"}, {"@id":"urn:x"}, {"@value":"urn:x"},
        {"@value":"x","@type":"urn:custom"}
    ]});
    let properties = RdfProperties::new(node.as_object().unwrap(), Deadline::unbounded()).unwrap();
    assert_eq!(properties.get("urn:p").len(), 7);
    let ShapeValue::Literal { scalar, .. } = properties.get("urn:p")[0] else {
        panic!("first occurrence must be a borrowed literal")
    };
    assert!(std::ptr::eq(scalar, &node["urn:p"][0]["@value"]));
    let shape = shapes(
        json!([{"path":"urn:p","min_count":7,"max_count":7,
        "has_value":{"@value":"x","@language":"zh","@direction":"ltr"}}]),
        true,
        json!([]),
    );
    assert!(report(&shape, &node).conforms);
}

#[test]
fn old_profiles_and_json_entry_keep_key_and_array_semantics() {
    let document = json!({"shapes":[{"shape_id":"s","target":"observation","closed":true,
    "properties":[{"path":"urn:p","max_count":1}]}]});
    let node = json!({"@id":"urn:s","urn:p":[{"@value":"x"},{"@value":"x"}]});
    let current = compile_shapes_for_profile(
        &document,
        SemanticLimits::default(),
        ShapeProfile::RdfProperties,
    )
    .unwrap();
    assert_eq!(current.profile, "cognivium-shape-core-4");
    assert!(report(&current, &node).conforms);
    for profile in [
        ShapeProfile::Legacy,
        ShapeProfile::ExpandedValues,
        ShapeProfile::StrictFields,
    ] {
        let old =
            compile_shapes_for_profile(&document, SemanticLimits::default(), profile).unwrap();
        assert_eq!(old.digest, current.digest);
        let old_report = report(&old, &node);
        assert!(!old_report.conforms);
        assert!(
            old_report
                .violations
                .iter()
                .any(|v| v.path == "@id" && v.constraint == "closed")
        );
        assert!(
            old_report
                .violations
                .iter()
                .any(|v| v.constraint == "max_count")
        );
    }
    let ordinary = validate_node(
        &current,
        ShapeTarget::Observation,
        &node,
        SemanticLimits::default(),
        Deadline::unbounded(),
    )
    .unwrap();
    assert!(!ordinary.conforms);
    assert!(ordinary.violations.iter().any(|v| v.path == "@id"));
    assert!(
        ordinary
            .violations
            .iter()
            .any(|v| v.constraint == "max_count")
    );
}

#[test]
fn empty_values_and_graph_metadata_do_not_invent_predicates_or_merge_graphs() {
    let node = json!({"@id":"urn:s","@type":[],"urn:p":[{"@value":"x"}],
    "urn:empty":[],"urn:null":[null],"@graph":[{"@id":"urn:s","urn:p":[{"@value":"other"}],"urn:q":[{"@value":1}]}]});
    let shape = shapes(
        json!([{"path":"urn:p","min_count":1,"max_count":1,"has_value":"x"}]),
        true,
        json!([]),
    );
    assert!(report(&shape, &node).conforms);
    assert!(!report(&shape, &node["@graph"][0]).conforms);
}

#[test]
fn ignored_type_alias_is_normalized_for_rdf_and_keeps_json_and_legacy_contracts() {
    let shape = shapes(json!([{"path":"urn:p"}]), true, json!(["@id", "@type"]));
    let keyword = json!({"@id":"urn:s","@type":["urn:Person"],"urn:p":[{"@value":"x"}]});
    let explicit =
        json!({"@id":"urn:s",(RDF_TYPE):[{"@id":"urn:Person"}],"urn:p":[{"@value":"x"}]});
    assert!(report(&shape, &keyword).conforms);
    assert!(report(&shape, &explicit).conforms);
    let limits = SemanticLimits::default();
    let deadline = Deadline::unbounded();
    assert!(
        validate_node(&shape, ShapeTarget::Observation, &keyword, limits, deadline)
            .unwrap()
            .conforms
    );
    assert!(
        !validate_node(
            &shape,
            ShapeTarget::Observation,
            &explicit,
            limits,
            deadline
        )
        .unwrap()
        .conforms
    );
    let mut old = shape.clone();
    old.profile = ShapeProfile::StrictFields.as_str().into();
    assert!(report(&old, &keyword).conforms);
    assert!(!report(&old, &explicit).conforms);
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let rdf_plan = plan_semantic_shape_validation(
        &shape,
        ShapeTarget::Observation,
        &keyword,
        limits,
        deadline,
        &memory,
    )
    .unwrap();
    let json_plan = plan_shape_validation(
        &shape,
        ShapeTarget::Observation,
        &keyword,
        limits,
        deadline,
        &memory,
    )
    .unwrap();
    assert_ne!(rdf_plan, json_plan);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn unsupported_focus_keywords_and_non_iri_types_fail_explicitly() {
    let shape = shapes(json!([]), false, json!([]));
    for node in [
        json!({"@reverse":{}}),
        json!({"@unknown":"private"}),
        json!({"@type":[42]}),
        json!({"@type":["_:blank"]}),
        json!({"@type":["relative"]}),
        json!({"@type":[{"@id":"urn:t"}]}),
    ] {
        let error = validate_semantic_node(
            &shape,
            ShapeTarget::Observation,
            &node,
            SemanticLimits::default(),
            Deadline::unbounded(),
        )
        .unwrap_err();
        assert_eq!(error.code, "INVALID_FOCUS_NODE");
        assert!(!error.message.contains("private"));
    }
}

#[test]
fn bounded_rdf_property_views_admit_exact_scratch_and_refund_errors() {
    let shape = shapes(
        json!([{"path":RDF_TYPE,"min_count":1,"max_count":1}]),
        true,
        json!([]),
    );
    for node in [
        json!({"@id":"urn:s","@type":["urn:t","urn:t"]}),
        json!({"@id":"urn:s","@type":["urn:t"],"urn:extra":[{"@value":"v"}]}),
    ] {
        let budget = SharedMemoryBudget::new(64 * 1024 * 1024);
        let limits = SemanticLimits::default();
        let deadline = Deadline::unbounded();
        let plan = plan_semantic_shape_validation(
            &shape,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline,
            &budget,
        )
        .unwrap();
        assert_eq!(budget.usage().used, 0);
        let expected = report(&shape, &node);
        let exact = SharedMemoryBudget::new(plan.required_memory_bytes().unwrap());
        let result = plan
            .execute(
                &shape,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline,
                &exact,
            )
            .unwrap();
        assert_eq!(result.violation(), expected.violations.first());
        assert_eq!(result.checked_values(), expected.checked_values);
        drop(result);
        assert_eq!(exact.usage().used, 0);
        let short = SharedMemoryBudget::new(plan.required_memory_bytes().unwrap() - 1);
        assert_eq!(
            plan.execute(
                &shape,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline,
                &short
            )
            .unwrap_err()
            .code,
            "SHAPE_MEMORY"
        );
        assert_eq!(short.usage().used, 0);
        let mut old = shape.clone();
        old.profile = ShapeProfile::StrictFields.as_str().into();
        assert_eq!(
            plan.execute(
                &old,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline,
                &budget
            )
            .unwrap_err()
            .code,
            "SHAPE_MEMORY_PLAN"
        );
        assert_eq!(budget.usage().used, 0);
        assert_eq!(
            plan_semantic_shape_validation(
                &shape,
                ShapeTarget::Observation,
                &node,
                limits,
                Deadline::after(std::time::Duration::ZERO),
                &budget
            )
            .unwrap_err()
            .code,
            "DEADLINE_EXCEEDED"
        );
        assert_eq!(budget.usage().used, 0);
    }
}

#[test]
fn rdf_view_limits_and_large_duplicate_type_sets_remain_bounded() {
    let shape = shapes(json!([{"path":RDF_TYPE,"max_count":1}]), true, json!([]));
    let node = json!({"@type":vec!["urn:t";8192]});
    let budget = SharedMemoryBudget::new(64 * 1024 * 1024);
    let limits = SemanticLimits::default();
    let deadline = Deadline::unbounded();
    let plan = plan_semantic_shape_validation(
        &shape,
        ShapeTarget::Observation,
        &node,
        limits,
        deadline,
        &budget,
    )
    .unwrap();
    assert_eq!(plan.checked_values(), 1);
    let result = plan
        .execute(
            &shape,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline,
            &budget,
        )
        .unwrap();
    assert!(result.violation().is_none());
    drop(result);
    assert_eq!(budget.usage().used, 0);
    let node = json!({"@type":["urn:a","urn:b"]});
    assert_eq!(
        plan_semantic_shape_validation(
            &shape,
            ShapeTarget::Observation,
            &node,
            SemanticLimits {
                max_values: 1,
                ..limits
            },
            deadline,
            &budget
        )
        .unwrap_err()
        .code,
        "SHAPE_LIMIT"
    );
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn distinct_type_sets_cross_container_growth_boundaries_with_exact_admission() {
    for count in [0, 1, 4, 8, 1024, 4097] {
        let node =
            json!({"@type":(0..count).map(|index|format!("urn:type:{index}")).collect::<Vec<_>>()});
        let shape = shapes(
            json!([{"path":RDF_TYPE,"min_count":count,"max_count":count,"node_kind":"iri"}]),
            true,
            json!([]),
        );
        let limits = SemanticLimits::default();
        let deadline = Deadline::unbounded();
        let planning = SharedMemoryBudget::new(64 * 1024 * 1024);
        let plan = plan_semantic_shape_validation(
            &shape,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline,
            &planning,
        )
        .unwrap();
        assert_eq!(plan.checked_values(), count);
        assert_eq!(planning.usage().used, 0);
        let exact = SharedMemoryBudget::new(plan.required_memory_bytes().unwrap());
        let result = plan
            .execute(
                &shape,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline,
                &exact,
            )
            .unwrap();
        assert!(result.violation().is_none());
        drop(result);
        assert_eq!(exact.usage().used, 0);
    }
}
