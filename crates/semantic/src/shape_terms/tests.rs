use super::*;
use cognivium_common::SharedMemoryBudget;
use serde_json::json;

const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

fn shapes(constraints: Value) -> CompiledShapeSet {
    let mut property = constraints.as_object().unwrap().clone();
    property.insert("path".into(), json!("urn:p"));
    compile_shapes(
        &json!({"shapes":[{"shape_id":"s","target":"observation","properties":[property]}]}),
        SemanticLimits::default(),
    )
    .unwrap()
}
fn report(shapes: &CompiledShapeSet, node: &Value) -> Result<ValidationReport> {
    validate_semantic_node(
        shapes,
        ShapeTarget::Observation,
        node,
        SemanticLimits::default(),
        Deadline::unbounded(),
    )
}

#[test]
fn canonical_literal_identity_closes_all_six_http_counterexamples() {
    for values in [
        json!([1, 1.0]),
        json!([0, -0.0]),
        json!([{"@value":1,"@type":format!("{XSD}double")},{"@value":1.0,"@type":format!("{XSD}double")},{"@value":"1.0E0","@type":format!("{XSD}double")}]),
        serde_json::from_str("[1.2345678901234567,1.2345678901234569]").unwrap(),
        json!([true,{"@value":"true","@type":format!("{XSD}boolean")}]),
    ] {
        let source_count = values.as_array().unwrap().len();
        let node = json!({"urn:p":values});
        let result = report(&shapes(json!({"min_count":1,"max_count":1})), &node).unwrap();
        assert!(result.conforms, "{node}: {result:?}");
        assert_eq!(result.checked_values, source_count);
    }
    let shape = shapes(json!({"has_value":{"@value":"1.0E0","@type":format!("{XSD}double")}}));
    assert!(
        report(
            &shape,
            &json!({"urn:p":[{"@value":1.0,"@type":format!("{XSD}double")}]})
        )
        .unwrap()
        .conforms
    );
}

#[test]
fn membership_and_required_values_use_exact_rdf_items() {
    for (actual, expected) in [
        (json!(1.0), json!(1)),
        (
            json!(true),
            json!({"@value":"true","@type":format!("{XSD}boolean")}),
        ),
        (
            json!({"@value":1,"@type":format!("{XSD}double")}),
            json!({"@value":"1.0E0","@type":format!("{XSD}double")}),
        ),
        (
            json!({"@value":"x","@language":"ZH","@direction":"ltr"}),
            json!({"@value":"x","@type":"https://www.w3.org/ns/i18n#zh_ltr"}),
        ),
    ] {
        let shape = shapes(json!({"in":[expected.clone()],"has_value":expected}));
        assert!(report(&shape, &json!({"urn:p":[actual]})).unwrap().conforms);
    }
    for (actual, expected) in [
        (
            json!({"@value":"01","@type":format!("{XSD}integer")}),
            json!({"@value":"1","@type":format!("{XSD}integer")}),
        ),
        (json!({"@id":"urn:x"}), json!("urn:x")),
        (
            json!({"@value":"x","@language":"zh"}),
            json!({"@value":"x","@language":"en"}),
        ),
        (
            json!({"@value":"x","@language":"zh","@direction":"ltr"}),
            json!({"@value":"x","@type":"https://www.w3.org/ns/i18n#ZH_ltr"}),
        ),
    ] {
        let shape = shapes(json!({"in":[expected.clone()],"has_value":expected}));
        assert!(!report(&shape, &json!({"urn:p":[actual]})).unwrap().conforms);
    }
}

#[test]
fn different_lexical_forms_and_different_numbers_keep_distinct_cardinality() {
    for values in [
        json!([1, 2]),
        json!([{"@value":"01","@type":format!("{XSD}integer")},{"@value":"1","@type":format!("{XSD}integer")}]),
    ] {
        assert!(
            !report(&shapes(json!({"max_count":1})), &json!({"urn:p":values}))
                .unwrap()
                .conforms
        );
    }
}

#[test]
fn scalar_extensions_check_every_representation_independently_of_order() {
    for values in [json!([1, 1.0]), json!([1.0, 1])] {
        let result = report(
            &shapes(json!({"datatype":"integer","max_count":1})),
            &json!({"urn:p":values}),
        )
        .unwrap();
        assert!(!result.conforms);
        assert_eq!(result.checked_values, 2);
        assert!(result.violations.iter().all(|v| v.constraint == "datatype"));
    }
}

#[test]
fn old_four_profiles_and_json_do_not_gain_canonical_term_comparison() {
    let current = shapes(json!({"max_count":1}));
    assert_eq!(current.profile, "cognivium-shape-core-5");
    let node = json!({"urn:p":[{"@value":1},{"@value":1.0}]});
    assert!(report(&current, &node).unwrap().conforms);
    let document: Value = serde_json::from_str(&current.canonical_document).unwrap();
    for profile in [
        ShapeProfile::Legacy,
        ShapeProfile::ExpandedValues,
        ShapeProfile::StrictFields,
        ShapeProfile::RdfProperties,
    ] {
        let old =
            compile_shapes_for_profile(&document, SemanticLimits::default(), profile).unwrap();
        assert_eq!(old.digest, current.digest);
        assert!(!report(&old, &node).unwrap().conforms);
    }
    assert!(
        !validate_node(
            &current,
            ShapeTarget::Observation,
            &node,
            SemanticLimits::default(),
            Deadline::unbounded()
        )
        .unwrap()
        .conforms
    );
}

#[test]
fn canonical_terms_and_allowed_sets_have_exact_admission_and_release() {
    let shape = shapes(json!({"max_count":1,"in":[1,1.0],"has_value":1}));
    let node = json!({"urn:p":[1,1.0]});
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
    assert_eq!(planning.usage().used, 0);
    assert_eq!(plan.checked_values(), 2);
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
    old.profile = ShapeProfile::RdfProperties.as_str().into();
    assert_eq!(
        plan.execute(
            &old,
            ShapeTarget::Observation,
            &node,
            limits,
            deadline,
            &planning
        )
        .unwrap_err()
        .code,
        "SHAPE_MEMORY_PLAN"
    );
    assert_eq!(planning.usage().used, 0);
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
            &planning
        )
        .unwrap_err()
        .code,
        "SHAPE_LIMIT"
    );
    assert_eq!(planning.usage().used, 0);
    assert_eq!(
        plan_semantic_shape_validation(
            &shape,
            ShapeTarget::Observation,
            &node,
            limits,
            Deadline::after(std::time::Duration::ZERO),
            &planning
        )
        .unwrap_err()
        .code,
        "DEADLINE_EXCEEDED"
    );
}

#[test]
fn unsupported_expected_terms_are_rejected_at_compile_for_semantic_targets() {
    let document = json!({"shapes":[{"shape_id":"s","target":"observation","properties":[{"path":"urn:p","has_value":{"arbitrary":"object"}}]}]});
    assert_eq!(
        compile_shapes(&document, SemanticLimits::default())
            .unwrap_err()
            .code,
        "SHAPE_RDF_TERM"
    );
    assert!(
        compile_shapes_for_profile(
            &document,
            SemanticLimits::default(),
            ShapeProfile::RdfProperties
        )
        .is_ok()
    );
}

#[test]
fn literal_metadata_and_identifier_variants_keep_rdf_identity() {
    for values in [
        json!(["x",{"@value":"x","@type":format!("{XSD}string")}]),
        json!([{"@value":"x","@language":"ZH-cn"},{"@value":"x","@language":"zh-CN"}]),
        json!([{"@value":"x","@direction":"rtl"},{"@value":"x","@type":"https://www.w3.org/ns/i18n#_rtl"}]),
        json!([{"@id":"_:a"},{"@id":"_:a"}]),
    ] {
        assert!(
            report(&shapes(json!({"max_count":1})), &json!({"urn:p":values}))
                .unwrap()
                .conforms
        );
    }
    for values in [
        json!([{"@id":"urn:a"},"urn:a"]),
        json!([{"@id":"_:a"},{"@id":"_:b"}]),
        json!([{"@value":"x","@direction":"rtl"},{"@value":"x","@direction":"ltr"}]),
        json!(["x",{"@value":"x","@type":"urn:custom"}]),
    ] {
        assert!(
            !report(&shapes(json!({"max_count":1})), &json!({"urn:p":values}))
                .unwrap()
                .conforms
        );
    }
    for expected in [
        json!({"@value":true,"@language":"en"}),
        json!({"@value":1,"@language":"en"}),
    ] {
        let document = json!({"shapes":[{"shape_id":"s","target":"observation","properties":[{"path":"urn:p","has_value":expected}]}]});
        assert_eq!(
            compile_shapes(&document, SemanticLimits::default())
                .unwrap_err()
                .code,
            "SHAPE_RDF_TERM"
        );
    }
}

#[test]
fn growing_duplicate_sets_count_source_values_and_bind_original_input() {
    let shape = shapes(json!({"min_count":1,"max_count":1,"in":[1,1.0],"has_value":1.0}));
    for n in [1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 33] {
        let values: Vec<Value> = (0..n)
            .map(|i| if i % 2 == 0 { json!(1) } else { json!(1.0) })
            .collect();
        let node = json!({"urn:p":values});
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
        assert_eq!(result.checked_values(), n);
        drop(result);
        assert_eq!(exact.usage().used, 0);
        let changed = json!({"urn:p":[2]});
        assert_eq!(
            plan.execute(
                &shape,
                ShapeTarget::Observation,
                &changed,
                limits,
                deadline,
                &exact
            )
            .unwrap_err()
            .code,
            "SHAPE_MEMORY_PLAN"
        );
        assert_eq!(exact.usage().used, 0);
    }
}

#[test]
fn only_largest_matching_allowed_set_is_reserved_at_a_time() {
    let node = json!({"urn:p":[1]});
    let short = shapes(json!({"in":[1]}));
    let values: Vec<Value> = (0..257).map(|i| json!(i)).collect();
    let long = shapes(json!({"in":values}));
    let deadline = Deadline::unbounded();
    let short_bytes = scratch_bytes(&node, &short, ShapeTarget::Observation, deadline).unwrap();
    let long_bytes = scratch_bytes(&node, &long, ShapeTarget::Observation, deadline).unwrap();
    assert_eq!(
        long_bytes - short_bytes,
        256 * 4 * (size_of::<Term<'_>>() + 16)
    );
    let mut twice = long.clone();
    let mut second = twice.shapes[0].clone();
    second.shape_id = "second".into();
    twice.shapes.push(second);
    assert_eq!(
        scratch_bytes(&node, &twice, ShapeTarget::Observation, deadline).unwrap(),
        long_bytes
    );
    let budget = SharedMemoryBudget::new(64 * 1024 * 1024);
    let plan = plan_semantic_shape_validation(
        &long,
        ShapeTarget::Observation,
        &node,
        SemanticLimits::default(),
        deadline,
        &budget,
    )
    .unwrap();
    let exact = SharedMemoryBudget::new(plan.required_memory_bytes().unwrap());
    let result = plan
        .execute(
            &long,
            ShapeTarget::Observation,
            &node,
            SemanticLimits::default(),
            deadline,
            &exact,
        )
        .unwrap();
    assert!(result.violation().is_none());
    drop(result);
    assert_eq!(exact.usage().used, 0);
}
