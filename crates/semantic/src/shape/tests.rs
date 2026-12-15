use super::*;
use cognivium_common::SharedMemoryBudget;
use serde_json::json;

fn shapes(constraints: Value, profile: ShapeProfile) -> CompiledShapeSet {
    let mut property = constraints.as_object().unwrap().clone();
    property.insert("path".into(), json!("urn:p"));
    compile_shapes_for_profile(
        &json!({"shapes":[{"shape_id":"value","target":"observation",
        "properties":[property]}]}),
        SemanticLimits::default(),
        profile,
    )
    .unwrap()
}

fn semantic_conforms(shapes: &CompiledShapeSet, value: Value) -> bool {
    validate_semantic_node(
        shapes,
        ShapeTarget::Observation,
        &json!({"urn:p":[value]}),
        SemanticLimits::default(),
        Deadline::unbounded(),
    )
    .unwrap()
    .conforms
}

#[test]
fn expanded_values_validate_types_lengths_numbers_and_membership() {
    for (constraint, value, expected) in [
        (
            json!({"datatype":"string"}),
            json!({"@value":"Alice"}),
            true,
        ),
        (json!({"datatype":"string"}), json!({"@value":17}), false),
        (
            json!({"min_length":2,"max_length":3}),
            json!({"@value":"猫咪"}),
            true,
        ),
        (
            json!({"min_length":2,"max_length":3}),
            json!({"@value":"猫"}),
            false,
        ),
        (
            json!({"min_length":2,"max_length":3}),
            json!({"@value":"猫咪猫咪"}),
            false,
        ),
        (
            json!({"min_inclusive":1,"max_inclusive":4}),
            json!({"@value":3}),
            true,
        ),
        (
            json!({"min_inclusive":1,"max_inclusive":4}),
            json!({"@value":0}),
            false,
        ),
        (json!({"in":["Alice"]}), json!({"@value":"Alice"}), true),
        (json!({"in":["Alice"]}), json!({"@value":"Bob"}), false),
        (
            json!({"has_value":"Alice"}),
            json!({"@value":"Alice"}),
            true,
        ),
        (json!({"has_value":"Alice"}), json!({"@value":"Bob"}), false),
        (
            json!({"node_kind":"literal"}),
            json!({"@value":"urn:friend"}),
            true,
        ),
        (
            json!({"datatype":"iri","node_kind":"iri"}),
            json!({"@id":"urn:friend"}),
            true,
        ),
        (
            json!({"datatype":"iri","node_kind":"iri"}),
            json!({"@value":"urn:friend"}),
            false,
        ),
        (
            json!({"node_kind":"iri_or_literal"}),
            json!({"@id":"_:blank"}),
            false,
        ),
    ] {
        for profile in [
            ShapeProfile::ExpandedValues,
            ShapeProfile::StrictFields,
            ShapeProfile::RdfProperties,
            ShapeProfile::RdfTerms,
        ] {
            let compiled = shapes(constraint.clone(), profile);
            assert_eq!(
                semantic_conforms(&compiled, value.clone()),
                expected,
                "{profile:?} {constraint} {value}"
            );
        }
    }
}

#[test]
fn explicit_literal_identity_keeps_datatype_language_direction_and_node_kind() {
    for (expected, actual, matches) in [
        (json!("x"), json!({"@value":"x"}), true),
        (
            json!("x"),
            json!({"@value":"x","@type":"http://www.w3.org/2001/XMLSchema#string"}),
            true,
        ),
        (
            json!("x"),
            json!({"@value":"x","@type":"urn:datatype"}),
            false,
        ),
        (
            json!({"@value":"x","@type":"urn:datatype"}),
            json!({"@value":"x","@type":"urn:datatype"}),
            true,
        ),
        (json!("x"), json!({"@value":"x","@language":"zh"}), false),
        (
            json!({"@value":"x","@language":"ZH"}),
            json!({"@value":"x","@language":"zh"}),
            true,
        ),
        (
            json!({"@value":"x","@language":"zh"}),
            json!({"@value":"x","@language":"en"}),
            false,
        ),
        (
            json!({"@value":"x","@direction":"ltr"}),
            json!({"@value":"x","@direction":"rtl"}),
            false,
        ),
        (json!({"@id":"urn:x"}), json!({"@id":"urn:x"}), true),
        (json!({"@id":"urn:x"}), json!({"@value":"urn:x"}), false),
    ] {
        for profile in [
            ShapeProfile::ExpandedValues,
            ShapeProfile::StrictFields,
            ShapeProfile::RdfProperties,
            ShapeProfile::RdfTerms,
        ] {
            let compiled = shapes(
                json!({"in":[expected.clone()],"has_value":expected.clone()}),
                profile,
            );
            assert_eq!(
                semantic_conforms(&compiled, actual.clone()),
                matches,
                "{profile:?} {actual}"
            );
        }
    }
}

#[test]
fn compiler_versions_preserve_the_real_core1_digest_and_json_contract() {
    let legacy = shapes(json!({"datatype":"object"}), ShapeProfile::Legacy);
    let current = shapes(json!({"datatype":"object"}), ShapeProfile::ExpandedValues);
    assert_eq!(
        legacy.digest.value,
        "190358fdc051cc3d1f7dde1cd418cbfc39373441281d3cb1a61a273ef9a85a2c"
    );
    assert_eq!(legacy.digest, current.digest);
    assert_eq!(legacy.canonical_document, current.canonical_document);
    assert_ne!(
        serde_json::to_value(&legacy).unwrap(),
        serde_json::to_value(&current).unwrap()
    );
    assert!(semantic_conforms(&legacy, json!({"@value":"Alice"})));
    assert!(!semantic_conforms(&current, json!({"@value":"Alice"})));
    for compiled in [&legacy, &current] {
        assert!(
            validate_node(
                compiled,
                ShapeTarget::Observation,
                &json!({"urn:p":{"@value":"Alice"}}),
                SemanticLimits::default(),
                Deadline::unbounded()
            )
            .unwrap()
            .conforms
        );
    }
    let iri = shapes(json!({"node_kind":"iri"}), ShapeProfile::ExpandedValues);
    assert!(
        validate_node(
            &iri,
            ShapeTarget::Observation,
            &json!({"urn:p":"urn:literal"}),
            SemanticLimits::default(),
            Deadline::unbounded()
        )
        .unwrap()
        .conforms
    );
    assert!(!semantic_conforms(&iri, json!({"@value":"urn:literal"})));
    let mut unknown = current;
    unknown.profile = "cognivium-shape-core-999".into();
    assert_eq!(
        validate_semantic_node(
            &unknown,
            ShapeTarget::Observation,
            &json!({}),
            SemanticLimits::default(),
            Deadline::unbounded()
        )
        .unwrap_err()
        .code,
        "UNSUPPORTED_SHAPE_PROFILE"
    );
}

#[test]
fn bounded_validation_binds_input_mode_and_profile_and_releases_denied_memory() {
    let compiled = shapes(json!({"datatype":"string"}), ShapeProfile::ExpandedValues);
    let node = json!({"urn:p":[{"@value":"Alice"}]});
    let limits = SemanticLimits::default();
    let deadline = Deadline::unbounded();
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let semantic = plan_semantic_shape_validation(
        &compiled,
        ShapeTarget::Observation,
        &node,
        limits,
        deadline,
        &memory,
    )
    .unwrap();
    let ordinary = plan_shape_validation(
        &compiled,
        ShapeTarget::Observation,
        &node,
        limits,
        deadline,
        &memory,
    )
    .unwrap();
    assert_ne!(semantic, ordinary);
    assert!(
        semantic
            .execute(
                &compiled,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline,
                &memory
            )
            .unwrap()
            .violation()
            .is_none()
    );
    assert!(
        ordinary
            .execute(
                &compiled,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline,
                &memory
            )
            .unwrap()
            .violation()
            .is_some()
    );
    let short = SharedMemoryBudget::new(semantic.required_memory_bytes().unwrap() - 1);
    assert_eq!(
        semantic
            .execute(
                &compiled,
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
    let mut legacy = compiled.clone();
    legacy.profile = ShapeProfile::Legacy.as_str().into();
    assert_eq!(
        semantic
            .execute(
                &legacy,
                ShapeTarget::Observation,
                &node,
                limits,
                deadline,
                &memory
            )
            .unwrap_err()
            .code,
        "SHAPE_MEMORY_PLAN"
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn compilation_plans_bind_profile_and_release_every_owner() {
    let limits = SemanticLimits::default();
    let document = json!({"shapes":[{"shape_id":"s","target":"resource","properties":[]}]});
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    for profile in [
        ShapeProfile::Legacy,
        ShapeProfile::ExpandedValues,
        ShapeProfile::StrictFields,
        ShapeProfile::RdfProperties,
        ShapeProfile::RdfTerms,
    ] {
        let plan = plan_shape_compilation_for_profile(
            &document,
            limits,
            Deadline::unbounded(),
            &memory,
            profile,
        )
        .unwrap();
        let bounded = plan
            .execute(&document, limits, Deadline::unbounded(), &memory)
            .unwrap();
        assert_eq!(bounded.compiled().profile, profile.as_str());
        assert_eq!(
            bounded.compiled().digest,
            compile_shapes(&document, limits).unwrap().digest
        );
        drop(bounded);
        assert_eq!(memory.usage().used, 0);
    }
}
